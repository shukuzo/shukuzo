use core::{error, fmt};

use crate::archive;
use crate::archive::Db;
use hash_db::Prefix;
use shukuzo_core::merkle::{EMPTY_TRIE_ROOT, StorageBytes};
use shukuzo_store::{Parents, SeedableRandomState};
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::{StorageKey, StorageValue};
use sp_storage::{ChildInfo, ChildType, PrefixedStorageKey, well_known_keys};
use sp_trie::{LayoutV1, NodePlan};
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;
use trie_db::nibble_ops::NIBBLE_LENGTH;
use trie_db::node::OwnedNode;
use trie_db::{ChildReference, NibbleSlice, NibbleVec, NodeCodec as _};

type Layout = LayoutV1<BlakeTwo256>;
type Codec = sp_trie::NodeCodec<BlakeTwo256>;
type Node<'source> = OwnedNode<Cow<'source, [u8]>>;
/// Verified nodes by hash. The keys are hashes of bytes the archive supplies, so the table is
/// seeded, with the store's hasher for its node tables.
type Fetched<'source> = Option<(Cow<'source, [u8]>, bool)>;
type Nodes<'source> = HashMap<H256, Arc<Node<'source>>, SeedableRandomState>;

/// A key of a trie that differs between two roots, with its value after, or none when removed.
#[derive(Debug, PartialEq, Eq)]
pub struct Row {
    pub child: Option<ChildInfo>,
    pub key: StorageKey,
    pub value: Option<StorageBytes<StorageValue>>,
}

/// Which trie of a diff a node is read for.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Before,
    After,
}

const ROOT_LENGTH: usize = size_of::<H256>();

// Upper estimate of MemoryDB's fixed allocation, including the hash table's trailing
// control group and alignment.
const PARENT_FIXED_BYTES: usize = size_of::<(H256, (Vec<u8>, i32))>() + 1;

/// Reasons the changes between two archive state roots are not read.
#[derive(Debug)]
pub enum DiffError {
    /// A child-storage identity or a child root is invalid.
    Child,
    /// A node or value read under the key `expected` hashes to another hash.
    Hash {
        /// The key the bytes were read under.
        expected: H256,
    },
    /// The archive refused a read; the inner error says why.
    Source(archive::ReadError),
    /// The trie refused a node; the inner error says why.
    Trie(Box<sp_trie::TrieError<Layout>>),
}

impl fmt::Display for DiffError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Child => f.write_str("invalid archive child-storage identity or root"),
            Self::Hash { expected } => {
                write!(f, "archive node or value hash differs from its key {expected:#x}")
            }
            Self::Source(source) => fmt::Display::fmt(source, f),
            Self::Trie(_) => f.write_str("archive trie failed"),
        }
    }
}

impl error::Error for DiffError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::Child | Self::Hash { expected: _ } => None,
            Self::Source(source) => error::Error::source(source),
            Self::Trie(source) => Some(&**source),
        }
    }
}

impl From<archive::ReadError> for DiffError {
    fn from(source: archive::ReadError) -> Self {
        Self::Source(source)
    }
}

impl From<Box<sp_trie::TrieError<Layout>>> for DiffError {
    fn from(source: Box<sp_trie::TrieError<Layout>>) -> Self {
        Self::Trie(source)
    }
}

/// The changed rows between two state roots.
///
/// It reads by descending both tries together and skipping every subtrie whose reference is
/// equal on both sides. The verified nodes of the `before` trie it reads are kept for the
/// commit that updates that state.
pub struct Diff<'source> {
    hasher: SeedableRandomState,
    source: &'source Db,
    root: H256,
    pairs: Vec<Pair<'source>>,
    parents: Parents,
    parents_bytes: usize,
    /// The verified nodes the previous diff read of its `after` trie, this diff's `before` trie,
    /// decoded and as the commit takes them.
    known: (Nodes<'source>, Parents),
    /// The verified `after` nodes read, kept for the next diff unless this diff reads a whole
    /// state.
    read: Option<(Nodes<'source>, Parents)>,
}

/// A decoded node, `skip` nibbles of whose partial key the path already holds.
struct Loaded<'source> {
    node: Arc<Node<'source>>,
    skip: usize,
}

enum Side<'source> {
    Reference(ChildReference<H256>),
    Loaded(Loaded<'source>),
}

/// Two subtries at one position of one trie; an absent side holds no key there.
struct Pair<'source> {
    child: Option<ChildInfo>,
    path: NibbleVec,
    before: Option<Side<'source>>,
    after: Option<Side<'source>>,
}

impl<'source> Diff<'source> {
    pub fn new(
        source: &'source Db,
        before: &H256,
        after: &H256,
        hasher: SeedableRandomState,
    ) -> Self {
        let mut diff = Self {
            hasher,
            source,
            root: *after,
            pairs: Vec::new(),
            parents: Parents::seeded(hasher),
            parents_bytes: PARENT_FIXED_BYTES,
            known: (Nodes::with_hasher(hasher), Parents::seeded(hasher)),
            read: None,
        };
        diff.push(None, &NibbleVec::new(), None, root(before), root(after));
        diff
    }

    /// The diff from this diff's `after` root to `after`. Consecutive blocks change mostly the
    /// same paths, so the nodes this diff verified of its `after` trie are read again by the
    /// next diff's `before` side; it takes them instead of fetching and hashing them again.
    pub fn then(self, after: &H256) -> Self {
        let before = self.root;
        let hasher = self.hasher;
        let known = match self.read {
            Some(read) => read,
            None => (Nodes::with_hasher(hasher), Parents::seeded(hasher)),
        };
        let mut diff = Self {
            hasher,
            source: self.source,
            root: *after,
            pairs: Vec::new(),
            parents: Parents::seeded(hasher),
            parents_bytes: PARENT_FIXED_BYTES,
            known,
            read: Some((Nodes::with_hasher(hasher), Parents::seeded(hasher))),
        };
        diff.push(None, &NibbleVec::new(), None, root(&before), root(after));
        diff
    }

    /// Takes the verified `before` nodes read, with an upper estimate of their `MemoryDB`
    /// allocation: charged >= allocated for the pinned memory-db/hashbrown layout, including
    /// parent payloads and hash-map growth.
    pub fn parents(&mut self) -> (Parents, usize) {
        let charged = core::mem::replace(&mut self.parents_bytes, PARENT_FIXED_BYTES);
        (core::mem::replace(&mut self.parents, Parents::seeded(self.hasher)), charged)
    }

    /// Charges a `before` node of `length` bytes newly held for the commit.
    fn charge(&mut self, length: usize) {
        // reason: four buckets per entry cover the small table and old/new tables during
        // growth; each bucket owns its tuple and control byte. The fixed part covers the
        // extra control bytes and the null-node allocation.
        self.parents_bytes += length + 4 * (size_of::<(H256, (Vec<u8>, i32))>() + 1);
    }

    /// Queues the position at `path` and its next nibble unless both sides reference one
    /// subtrie, which most of a branch's children do, so only a queued position copies its path.
    fn push(
        &mut self,
        child: Option<&ChildInfo>,
        path: &NibbleVec,
        nibble: Option<u8>,
        before: Option<Side<'source>>,
        after: Option<Side<'source>>,
    ) {
        let equal = match (&before, &after) {
            (Some(Side::Reference(before)), Some(Side::Reference(after))) => same(before, after),
            (None, None) => true,
            (Some(_), _) | (None, Some(_)) => false,
        };
        if !equal {
            let mut path = path.clone();
            if let Some(nibble) = nibble {
                path.push(nibble);
            }
            self.pairs.push(Pair { child: child.cloned(), path, before, after });
        }
    }

    fn step(&mut self, pair: Pair<'source>) -> Result<Option<Row>, DiffError> {
        let Pair { child, path, before, after } = pair;
        let before =
            before.map(|side| self.load(child.as_ref(), &path, side, Phase::Before)).transpose()?;
        let after =
            after.map(|side| self.load(child.as_ref(), &path, side, Phase::After)).transpose()?;
        let rests = [&before, &after].map(|side| side.as_ref().map(rest));
        if let [Some(left), Some(right)] = &rests {
            let common = left.common_prefix(right);
            if common < left.len() && common < right.len() {
                // reason: diverging partial keys hold disjoint keys, removed on one side and
                // inserted on the other, pushed so the smaller keys come first.
                let removed_smaller = left.at(common) < right.at(common);
                let removed = before.map(Side::Loaded);
                let inserted = after.map(Side::Loaded);
                if removed_smaller {
                    self.push(child.as_ref(), &path, None, None, inserted);
                    self.push(child.as_ref(), &path, None, removed, None);
                } else {
                    self.push(child.as_ref(), &path, None, removed, None);
                    self.push(child.as_ref(), &path, None, None, inserted);
                }
                return Ok(None);
            }
        }
        // reason: one remaining partial key is a prefix of the other, so the shorter side's node
        // sits at `position` and the longer side continues below it; `push` queues no pair
        // whose sides are both absent.
        let depth =
            rests.iter().flatten().map(NibbleSlice::len).min().expect("a queued pair has a side");
        let mut position = path;
        if let Some(shared) = rests.iter().flatten().next() {
            for index in 0..depth {
                position.push(shared.at(index));
            }
        }
        let [before_rest, after_rest] = &rests;
        let (before_value, before_children) = expand(before.as_ref(), before_rest.as_ref(), depth)?;
        let (after_value, after_children) = expand(after.as_ref(), after_rest.as_ref(), depth)?;
        // reason: both sides are `[_; NIBBLE_LENGTH]`, so `zip` visits every child position.
        for (nibble, (before_child, after_child)) in
            before_children.into_iter().zip(after_children).enumerate().rev()
        {
            let nibble = u8::try_from(nibble).expect("a child position is below NIBBLE_LENGTH");
            self.push(child.as_ref(), &position, Some(nibble), before_child, after_child);
        }
        if before_value == after_value {
            return Ok(None);
        }
        let (key, nibble) = position.as_prefix();
        if let Some(nibble) = nibble {
            return Err(DiffError::from(Box::new(
                sp_trie::TrieError::<Layout>::ValueAtIncompleteKey(Vec::from(key), nibble),
            )));
        }
        let key = Vec::from(key);
        if child.is_none() && well_known_keys::is_child_storage_key(&key) {
            let (ChildType::ParentKeyId, storage) =
                ChildType::from_prefixed_key(PrefixedStorageKey::new_ref(&key))
                    .ok_or(DiffError::Child)?;
            let [before_root, after_root] =
                [before_value.as_ref(), after_value.as_ref()].map(child_root);
            self.push(
                Some(&ChildInfo::new_default(storage)),
                &NibbleVec::new(),
                None,
                root(&before_root?),
                root(&after_root?),
            );
        }
        let value = after_value
            .as_ref()
            .map(|value| self.value(child.as_ref(), &key, value))
            .transpose()?;
        Ok(Some(Row { child, key, value }))
    }

    /// Fetches a hash reference, verified against its hash, or decodes an inline one.
    fn load(
        &mut self,
        child: Option<&ChildInfo>,
        path: &NibbleVec,
        side: Side<'source>,
        phase: Phase,
    ) -> Result<Loaded<'source>, DiffError> {
        let reference = match side {
            Side::Loaded(loaded) => return Ok(loaded),
            Side::Reference(reference) => reference,
        };
        if phase == Phase::Before
            && let ChildReference::Hash(hash) = reference
            && let Some(node) = self.known.0.get(&hash).cloned()
        {
            // reason: the previous diff verified the node by holding it; a node it holds no
            // more was taken earlier in this diff, which holds it already.
            if let Some((length, true)) = self.parents.take(&mut self.known.1, &hash) {
                self.charge(length);
            }
            return Ok(Loaded { node, skip: 0 });
        }
        let bytes = match reference {
            ChildReference::Inline(data, length) => Cow::Owned(Vec::from(&data[..length])),
            ChildReference::Hash(hash) => {
                // reason: a `before` node is held for the commit and an `after` one for the next
                // diff, and holding a node is its hash; a whole state read keeps no `after` node.
                let held = match (phase, &mut self.read) {
                    (Phase::Before, _) => Some(&mut self.parents),
                    (Phase::After, Some((_, read))) => Some(read),
                    (Phase::After, None) => None,
                };
                let fetched = Self::fetch(self.source, child, &hash, &path.as_prefix(), held)?;
                let missing = if path.is_empty() {
                    sp_trie::TrieError::<Layout>::InvalidStateRoot(hash)
                } else {
                    sp_trie::TrieError::<Layout>::IncompleteDatabase(hash)
                };
                let Some((bytes, new)) = fetched else {
                    return Err(DiffError::from(Box::new(missing)));
                };
                if phase == Phase::Before && new {
                    self.charge(bytes.len());
                }
                bytes
            }
        };
        let node = match OwnedNode::new::<Codec>(bytes) {
            Ok(node) => Arc::new(node),
            Err(error) => {
                let hash = match reference {
                    ChildReference::Hash(hash) => hash,
                    ChildReference::Inline(data, length) => BlakeTwo256::hash(&data[..length]),
                };
                return Err(DiffError::from(Box::new(sp_trie::TrieError::<Layout>::DecoderError(
                    hash, error,
                ))));
            }
        };
        if phase == Phase::After
            && let ChildReference::Hash(hash) = reference
            && let Some((read, _)) = &mut self.read
        {
            let _ = read.insert(hash, Arc::clone(&node));
        }
        Ok(Loaded { node, skip: 0 })
    }

    fn value(
        &self,
        child: Option<&ChildInfo>,
        key: &[u8],
        value: &trie_db::node::Value<'_>,
    ) -> Result<StorageBytes<StorageValue>, DiffError> {
        match value {
            trie_db::node::Value::Inline(bytes) => Ok(StorageBytes::inline(Vec::from(*bytes))),
            trie_db::node::Value::Node(hash) => {
                let hash = H256::from_slice(hash);
                let fetched = Self::fetch(self.source, child, &hash, &(key, None), None)?;
                let missing = sp_trie::TrieError::<Layout>::IncompleteDatabase(hash);
                let Some((bytes, _)) = fetched else {
                    return Err(DiffError::from(Box::new(missing)));
                };
                Ok(StorageBytes::hashed(bytes.into_owned()))
            }
        }
    }

    /// Fetches the node or value under `hash`, verified against it by hashing it once: by
    /// holding it in `held`, which reports whether it was not held before, or alone.
    fn fetch(
        source: &'source Db,
        child: Option<&ChildInfo>,
        hash: &H256,
        prefix: &Prefix<'_>,
        held: Option<&mut Parents>,
    ) -> Result<Fetched<'source>, DiffError> {
        if hash == &EMPTY_TRIE_ROOT {
            return Ok(Some((Cow::Borrowed(Codec::empty_node()), false)));
        }
        let keyspace = match child {
            Some(child) => child.keyspace(),
            None => &[],
        };
        let Some(value) = source.node(hash, keyspace, prefix)? else { return Ok(None) };
        let (actual, new) = match held {
            Some(held) => held.insert(&value),
            None => (BlakeTwo256::hash(&value), false),
        };
        if actual != *hash {
            return Err(DiffError::Hash { expected: *hash });
        }
        Ok(Some((value, new)))
    }
}

impl Iterator for Diff<'_> {
    type Item = Result<Row, DiffError>;

    fn next(&mut self) -> Option<Self::Item> {
        while let Some(pair) = self.pairs.pop() {
            match self.step(pair) {
                Ok(Some(row)) => return Some(Ok(row)),
                Ok(None) => {}
                Err(error) => {
                    self.pairs.clear();
                    return Some(Err(error));
                }
            }
        }
        None
    }
}

/// Whether two references name one subtrie; upstream `ChildReference` has no equality.
fn same(left: &ChildReference<H256>, right: &ChildReference<H256>) -> bool {
    match (left, right) {
        (ChildReference::Hash(left), ChildReference::Hash(right)) => left == right,
        (
            ChildReference::Inline(left, left_length),
            ChildReference::Inline(right, right_length),
        ) => left[..*left_length] == right[..*right_length],
        (ChildReference::Hash(_), ChildReference::Inline(..))
        | (ChildReference::Inline(..), ChildReference::Hash(_)) => false,
    }
}

fn root(hash: &H256) -> Option<Side<'static>> {
    if *hash != EMPTY_TRIE_ROOT { Some(Side::Reference(ChildReference::Hash(*hash))) } else { None }
}

/// The nibbles of a node's partial key below its path; a node is loaded below its path only
/// within its partial key, so `skip` never passes its end.
fn rest<'loaded>(loaded: &'loaded Loaded<'_>) -> NibbleSlice<'loaded> {
    let partial = match loaded.node.node_plan() {
        NodePlan::Leaf { partial, value: _ }
        | NodePlan::NibbledBranch { partial, value: _, children: _ }
        | NodePlan::Extension { partial, child: _ } => partial.build(loaded.node.data()),
        NodePlan::Empty | NodePlan::Branch { value: _, children: _ } => NibbleSlice::new(&[]),
    };
    partial.mid(loaded.skip)
}

/// The value and the children a side holds at the position `depth` nibbles below the path: its
/// own when its partial key ends there, else one child that continues the partial key.
fn expand<'side, 'source>(
    side: Option<&'side Loaded<'source>>,
    rest: Option<&NibbleSlice<'_>>,
    depth: usize,
) -> Result<(Option<trie_db::node::Value<'side>>, [Option<Side<'source>>; NIBBLE_LENGTH]), DiffError>
{
    let (Some(side), Some(rest)) = (side, rest) else { return Ok((None, Default::default())) };
    if rest.len() == depth {
        let value = side.node.node_plan().value_plan().map(|plan| plan.build(side.node.data()));
        let children = references(&side.node)?.map(|reference| reference.map(Side::Reference));
        return Ok((value, children));
    }
    let mut children: [Option<Side<'source>>; NIBBLE_LENGTH] = Default::default();
    let child =
        children.get_mut(usize::from(rest.at(depth))).expect("a nibble is below NIBBLE_LENGTH");
    *child =
        Some(Side::Loaded(Loaded { node: Arc::clone(&side.node), skip: side.skip + depth + 1 }));
    Ok((None, children))
}

fn references(node: &Node<'_>) -> Result<[Option<ChildReference<H256>>; NIBBLE_LENGTH], DiffError> {
    let mut references = [None; NIBBLE_LENGTH];
    match node.node_plan() {
        NodePlan::Branch { children, value: _ }
        | NodePlan::NibbledBranch { children, partial: _, value: _ } => {
            // reason: both sides are `[_; NIBBLE_LENGTH]`, so `zip` visits every child position.
            for (reference, plan) in references.iter_mut().zip(children) {
                let Some(plan) = plan else { continue };
                let Ok(child) = ChildReference::try_from(plan.build(node.data())) else {
                    return Err(DiffError::from(Box::new(invalid(node))));
                };
                *reference = Some(child);
            }
        }
        NodePlan::Empty | NodePlan::Leaf { partial: _, value: _ } => {}
        // reason: the no-extension layout never encodes an extension node.
        NodePlan::Extension { partial: _, child: _ } => {
            return Err(DiffError::from(Box::new(invalid(node))));
        }
    }
    Ok(references)
}

fn invalid(node: &Node<'_>) -> sp_trie::TrieError<Layout> {
    sp_trie::TrieError::<Layout>::DecoderError(
        BlakeTwo256::hash(node.data()),
        sp_trie::Error::BadFormat,
    )
}

/// A child trie's root, stored inline as 32 bytes in its parent's value.
fn child_root(value: Option<&trie_db::node::Value<'_>>) -> Result<H256, DiffError> {
    match value {
        None => Ok(EMPTY_TRIE_ROOT),
        Some(trie_db::node::Value::Inline(bytes)) => {
            let Ok(root) = <[u8; ROOT_LENGTH]>::try_from(*bytes) else {
                return Err(DiffError::Child);
            };
            Ok(H256::from(root))
        }
        Some(trie_db::node::Value::Node(_)) => Err(DiffError::Child),
    }
}

#[cfg(test)]
mod tests;
