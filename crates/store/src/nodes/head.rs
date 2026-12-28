//! The trie of the head state in memory. Each branch keeps its partial key, its value, its own
//! reference and its leaves' references, so an update re-encodes the nodes on its writes' paths
//! and no others, and reads no node from anywhere. A leaf keeps only its reference: its key and
//! value are the state's rows, read where an update or a proof needs them. A version shares every
//! node it did not change with the version it was updated from.

use core::cmp::Ordering;
use core::ops::Bound;
use std::sync::Arc;

use hash_db::Prefix;
use parking_lot::Mutex;
use rayon::iter::{IntoParallelIterator as _, ParallelIterator as _};
use shukuzo_core::merkle::{self, Element, Entry, Key, MerkleValues, StorageBytes};
use shukuzo_kernel::limits::Depth;
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::ChildInfo;
use trie_db::{ChildReference, NodeCodec as _};

use crate::StoreError;
use crate::nodes::stored::Position;

type Codec = sp_trie::NodeCodec<BlakeTwo256>;

/// An empty set of nibble-indexed child nodes.
const EMPTY_NODES: [Option<Node>; crate::nodes::stored::CHILDREN] =
    [const { None }; crate::nodes::stored::CHILDREN];

/// The length a reference records for a node it holds by its hash: a hash's, which no inline node
/// reaches.
const HASHED: u8 = 32;

/// How the store keeps its head trie in memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeadTrie {
    /// Keep every inner branch in memory so updates, proofs and key walks read no collapsed
    /// subtree from the state database.
    Full,
    /// Collapse inner subtrees of at most 64 rows to their reference and rebuild them on demand,
    /// keeping the head trie in a few megabytes on tight-memory hosts.
    Compact,
}

impl HeadTrie {
    /// Whether an inner branch with `rows` rows collapses to its reference alone.
    fn collapses(self, rows: u16) -> bool {
        matches!(self, Self::Compact) && rows <= u16::from(COLLAPSE_ROWS)
    }
}

/// An inner subtree with at most this many rows is stored by its reference alone under
/// [`HeadTrie::Compact`] and rebuilt from the state's rows when an update, proof or key lookup
/// enters it.
const COLLAPSE_ROWS: u8 = 64;

/// The most branches an update's walk enters on its way down, one for each level. Each level takes
/// at least one nibble of a key, and Finney's state is a few dozen levels deep.
pub(crate) const MAX_LEVELS: u16 = 512;

/// The levels below a trie's top and the top's own.
const ROOT: Depth = Depth(MAX_LEVELS);

/// A node's reference as its parent's encoding holds it: the node itself where it is shorter than
/// a hash, else its hash.
#[derive(Clone, Copy, PartialEq, Eq)]
struct Reference {
    length: u8,
    bytes: H256,
}

impl Reference {
    fn of(encoded: &[u8], position: Position) -> Self {
        match crate::nodes::stored::inline(encoded, position) {
            Some(ChildReference::Inline(bytes, length)) => Self {
                length: u8::try_from(length).expect("an inline node is shorter than a hash"),
                bytes,
            },
            Some(ChildReference::Hash(_)) | None => {
                Self { length: HASHED, bytes: BlakeTwo256::hash(encoded) }
            }
        }
    }

    fn child(self) -> ChildReference<H256> {
        if self.length == HASHED {
            ChildReference::Hash(self.bytes)
        } else {
            ChildReference::Inline(self.bytes, usize::from(self.length))
        }
    }

    /// The hash a read asks for, where the node is not inline.
    fn hash(self) -> Option<H256> {
        if self.length == HASHED { Some(self.bytes) } else { None }
    }
}

/// A collapsed subtree in a branch: its reference, and the count of rows below it (`1` for a single
/// leaf, `2..=COLLAPSE_ROWS` for a collapsed inner branch).
#[derive(Clone, Copy, PartialEq, Eq)]
struct Leaf {
    reference: Reference,
    rows: u8,
}

/// A value as the trie holds it: inline, or the hash its value node is stored under.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Payload {
    Inline(Box<[u8]>),
    Hashed(H256),
}

impl Payload {
    fn len(&self) -> usize {
        match self {
            Self::Inline(bytes) => bytes.len(),
            Self::Hashed(_) => H256::len_bytes(),
        }
    }

    fn node(&self) -> trie_db::node::Value<'_> {
        match self {
            Self::Inline(bytes) => trie_db::node::Value::Inline(bytes),
            Self::Hashed(hash) => trie_db::node::Value::Node(hash.as_bytes()),
        }
    }
}

/// The state's rows as an update or a read of this trie needs them.
pub(crate) trait Rows {
    /// Reserve the copies and encoded node the caller will keep through its reply.
    fn admit(&self, _bytes: usize) -> Result<(), StoreError> {
        Ok(())
    }

    /// The first key after `after`, or the first where it is `None`, whose first `nibbles`
    /// nibbles are those of `path`, with its value.
    fn first(
        &self,
        path: &[u8],
        nibbles: usize,
        after: Option<&[u8]>,
    ) -> Result<Option<(Vec<u8>, Payload)>, StoreError>;

    /// The bytes of the value `key` holds hashed.
    fn value(&self, key: &[u8]) -> Result<Vec<u8>, StoreError>;

    /// The one key whose first `nibbles` nibbles are those of `path`, where the trie holds a leaf:
    /// rows without it disagree with the trie.
    fn only(&self, path: &[u8], nibbles: usize) -> Result<(Vec<u8>, Payload), StoreError> {
        self.first(path, nibbles, None)?.ok_or(StoreError::MissingRecord)
    }

    /// The value `key` holds as the trie holds it, or `None` where the rows hold no such key.
    fn payload(&self, key: &[u8]) -> Result<Option<Payload>, StoreError> {
        let found = self.first(key, nibbles(key), None)?;
        Ok(found.filter(|(found, _)| found.as_slice() == key).map(|(_, payload)| payload))
    }

    /// Whether the rows lack `key` and hold a key that extends it.
    fn extends_absent(&self, key: &[u8]) -> Result<bool, StoreError> {
        Ok(self.first(key, nibbles(key), None)?.is_some_and(|(found, _)| found != key))
    }

    /// All rows whose first `nibbles` nibbles are those of `path`, in ascending key order.
    fn collect(&self, path: &[u8], nibbles: usize) -> Result<Vec<(Vec<u8>, Payload)>, StoreError> {
        let mut collected = Vec::new();
        let mut after: Option<Vec<u8>> = None;
        // Bound: each step advances strictly past the previous key until the prefix has none left.
        while let Some((key, payload)) = self.first(path, nibbles, after.as_deref())? {
            after = Some(key.clone());
            collected.push((key, payload));
        }
        Ok(collected)
    }
}

/// Whether the first `nibbles` nibbles of `key` are those of `path`.
fn begins(key: &[u8], path: &[u8], nibbles: usize) -> bool {
    let whole = nibbles / 2;
    key.get(..whole).is_some_and(|start| Some(start) == path.get(..whole))
        && (nibbles == whole * 2 || nibble(key, nibbles - 1) == nibble(path, nibbles - 1))
}

/// The least key whose first `nibbles` nibbles are those of `path`.
pub(crate) fn lowest(path: &[u8], nibbles: usize) -> Vec<u8> {
    let mut lower: Vec<u8> = path.iter().copied().take(nibbles.div_ceil(2)).collect();
    if !nibbles.is_multiple_of(2)
        && let Some(last) = lower.last_mut()
    {
        *last &= 0xF0;
    }
    lower
}

/// The keys whose first `nibbles` nibbles are those of `path`, after `after` where given.
pub(crate) fn bounds(
    path: &[u8],
    nibbles: usize,
    after: Option<&[u8]>,
) -> (Bound<Vec<u8>>, Bound<Vec<u8>>) {
    let lower = lowest(path, nibbles);
    let whole = lower.get(..nibbles / 2).unwrap_or(&[]);
    let odd = if nibbles.is_multiple_of(2) { None } else { lower.last().copied() };
    let (_, end) = crate::state::node_bounds(&(whole, odd));
    let start = match after {
        Some(after) if after >= lower.as_slice() => Bound::Excluded(Vec::from(after)),
        Some(_) | None => Bound::Included(lower),
    };
    (start, end)
}

/// The trie's form of a value whose stored form `stored` gives.
pub(crate) fn stored(value: &StorageBytes<&[u8]>) -> Payload {
    if value.hashed {
        Payload::Hashed(BlakeTwo256::hash(value.bytes))
    } else {
        Payload::Inline(Box::from(value.bytes))
    }
}

/// A value's form in the trie under `version`.
pub(crate) fn form(version: sp_storage::StateVersion, bytes: &[u8]) -> Payload {
    if crate::state::hashed(version, bytes.len()) {
        Payload::Hashed(BlakeTwo256::hash(bytes))
    } else {
        Payload::Inline(Box::from(bytes))
    }
}

/// The content of a write: its bytes, and its form in the trie.
pub(crate) trait Content {
    fn bytes(&self) -> &[u8];

    /// The value's form in a trie of `version`; a value that records its form ignores `version`.
    fn payload(&self, version: sp_storage::StateVersion) -> Payload;
}

impl Content for Vec<u8> {
    fn bytes(&self) -> &[u8] {
        self
    }

    fn payload(&self, version: sp_storage::StateVersion) -> Payload {
        form(version, self)
    }
}

impl Content for StorageBytes<Vec<u8>> {
    fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    fn payload(&self, _: sp_storage::StateVersion) -> Payload {
        stored(&self.as_slice())
    }
}

/// The rows of a state after `writes`, sorted and distinct, over its parent's `rows`.
pub(crate) struct Written<'rows, R, V> {
    pub writes: &'rows [(Vec<u8>, Option<V>)],
    pub version: sp_storage::StateVersion,
    pub rows: &'rows R,
}

impl<R: Rows, V: Content> Written<'_, R, V> {
    fn write(&self, key: &[u8]) -> Option<&Option<V>> {
        let at = self.writes.binary_search_by(|(other, _)| other.as_slice().cmp(key)).ok()?;
        self.writes.get(at).map(|(_, value)| value)
    }
}

impl<R: Rows, V: Content> Rows for Written<'_, R, V> {
    fn first(
        &self,
        path: &[u8],
        nibbles: usize,
        after: Option<&[u8]>,
    ) -> Result<Option<(Vec<u8>, Payload)>, StoreError> {
        let lower = lowest(path, nibbles);
        let from = self.writes.partition_point(|(key, _)| key.as_slice() < lower.as_slice());
        let pending = self.writes.get(from..).unwrap_or(&[]);
        let written = pending
            .iter()
            .filter(|(key, _)| after.is_none_or(|after| key.as_slice() > after))
            .take_while(|(key, _)| begins(key, path, nibbles))
            .filter_map(|(key, value)| value.as_ref().map(|value| (key, value)))
            .next();
        let mut kept = after.map(Vec::from);
        // Bound: skip one overwritten key until an untouched row, exhaustion or error.
        let held = loop {
            let Some((key, value)) = self.rows.first(path, nibbles, kept.as_deref())? else {
                break None;
            };
            if self.write(&key).is_none() {
                break Some((key, value));
            }
            kept = Some(key);
        };
        Ok(match (written, held) {
            (Some((key, _)), Some(held)) if held.0.as_slice() < key.as_slice() => Some(held),
            (Some((key, value)), _) => Some((key.clone(), value.payload(self.version))),
            (None, held) => held,
        })
    }

    fn value(&self, key: &[u8]) -> Result<Vec<u8>, StoreError> {
        match self.write(key) {
            Some(Some(value)) => Ok(Vec::from(value.bytes())),
            Some(None) => Err(StoreError::MissingRecord),
            None => self.rows.value(key),
        }
    }

    fn payload(&self, key: &[u8]) -> Result<Option<Payload>, StoreError> {
        match self.write(key) {
            Some(value) => Ok(value.as_ref().map(|value| value.payload(self.version))),
            None => self.rows.payload(key),
        }
    }

    fn collect(&self, path: &[u8], nibbles: usize) -> Result<Vec<(Vec<u8>, Payload)>, StoreError> {
        let lower = lowest(path, nibbles);
        let from = self.writes.partition_point(|(key, _)| key.as_slice() < lower.as_slice());
        let pending = self.writes.get(from..).unwrap_or(&[]);
        let mut written =
            pending.iter().take_while(|(key, _)| begins(key, path, nibbles)).peekable();
        let mut held = self.rows.collect(path, nibbles)?.into_iter().peekable();
        let mut merged = Vec::new();
        // Bound: each iteration consumes from `written`, `held`, or both until both are empty.
        loop {
            match (written.peek(), held.peek()) {
                (Some((written_key, _)), Some((held_key, _)))
                    if written_key.as_slice() < held_key.as_slice() =>
                {
                    if let Some((key, Some(value))) = written.next() {
                        merged.push((key.clone(), value.payload(self.version)));
                    }
                }
                (Some((written_key, _)), Some((held_key, _)))
                    if written_key.as_slice() == held_key.as_slice() =>
                {
                    let _ = held.next();
                    if let Some((key, Some(value))) = written.next() {
                        merged.push((key.clone(), value.payload(self.version)));
                    }
                }
                (Some(_) | None, Some(_)) => {
                    if let Some(row) = held.next() {
                        merged.push(row);
                    }
                }
                (Some(_), None) => {
                    if let Some((key, Some(value))) = written.next() {
                        merged.push((key.clone(), value.payload(self.version)));
                    }
                }
                (None, None) => return Ok(merged),
            }
        }
    }
}

/// Where a state's rows are read, for its main trie or for one child trie.
pub(crate) trait Source {
    type Rows<'source>: Rows
    where
        Self: 'source;

    fn rows<'source>(&'source self, child: Option<&'source ChildInfo>) -> Self::Rows<'source>;
}

/// The tries of one state: the main trie and each child trie by its unprefixed storage key.
#[derive(Clone)]
pub(crate) struct Head {
    pub main: Trie,
    pub children: Arc<std::collections::BTreeMap<Vec<u8>, Trie>>,
}

impl Head {
    /// SDK node lookups carry a prefix but no separate child identifier.
    pub(crate) fn node<S: Source>(
        &self,
        source: &S,
        hash: &H256,
        prefix: &Prefix<'_>,
    ) -> Result<Option<Vec<u8>>, StoreError> {
        if let Some(node) = self.main.node(hash, prefix, &source.rows(None))? {
            return Ok(Some(node));
        }
        // reason: the SDK reads a child's nodes under its keyspace with no delimiter, so each
        // child whose keyspace begins the prefix is a candidate; the hash selects the node.
        for (key, trie) in self.children.iter() {
            let info = ChildInfo::new_default(key);
            if let Some(rest) = prefix.0.strip_prefix(info.keyspace())
                && let Some(node) = trie.node(hash, &(rest, prefix.1), &source.rows(Some(&info)))?
            {
                return Ok(Some(node));
            }
        }
        Ok(None)
    }
}

/// A branch node: its partial key in nibbles, its value, its reference at its place in the trie,
/// and its children in nibble order, each collapsed subtree by its reference and row count and each
/// larger branch by its node.
struct Branch {
    partial: Box<[u8]>,
    value: Option<Box<Payload>>,
    reference: Reference,
    present: u16,
    nested: u16,
    /// Saturated count of rows in this subtree; exact whenever `<= u16::MAX`.
    rows: u16,
    leaves: Box<[Leaf]>,
    branches: Box<[Arc<Self>]>,
}

/// A child of a branch, or the top of a trie.
#[derive(Clone)]
enum Node {
    Leaf(Leaf),
    Branch(Arc<Branch>),
}

/// A borrowed child of a branch, or the top of a trie.
#[derive(Clone, Copy)]
enum NodeRef<'node> {
    Leaf(&'node Leaf),
    Branch(&'node Branch),
}

impl Node {
    fn as_ref(&self) -> NodeRef<'_> {
        match self {
            Self::Leaf(leaf) => NodeRef::Leaf(leaf),
            Self::Branch(branch) => NodeRef::Branch(branch),
        }
    }

    fn reference(&self) -> Reference {
        match self {
            Self::Leaf(leaf) => leaf.reference,
            Self::Branch(branch) => branch.reference,
        }
    }

    fn rows(&self) -> u16 {
        match self {
            Self::Leaf(leaf) => u16::from(leaf.rows),
            Self::Branch(branch) => branch.rows,
        }
    }
}

/// The bit of `nibble` in a mask of a branch's children. A nibble is below the mask's 16 bits, so
/// the shift never wraps.
fn bit(nibble: u8) -> u16 {
    1_u16.wrapping_shl(u32::from(nibble))
}

/// The bits of the nibbles below `at`.
fn below(at: u8) -> u16 {
    bit(at) - 1
}

/// The bits of the nibbles above `at`.
fn above(at: u8) -> u16 {
    !below(at) & !bit(at)
}

impl Branch {
    fn count(bits: u16) -> usize {
        usize::try_from(bits.count_ones()).expect("a count of sixteen bits fits in usize")
    }

    fn slot(bits: u16, nibble: u8) -> usize {
        Self::count(bits & below(nibble))
    }

    fn child(&self, nibble: u8) -> Option<NodeRef<'_>> {
        if self.nested & bit(nibble) != 0 {
            let branch = self
                .branches
                .get(Self::slot(self.nested, nibble))
                .expect("a nested child has its branch");
            return Some(NodeRef::Branch(branch));
        }
        if self.present & bit(nibble) == 0 {
            return None;
        }
        let reference = self
            .leaves
            .get(Self::slot(self.present & !self.nested, nibble))
            .expect("a present child that is no branch has its reference");
        Some(NodeRef::Leaf(reference))
    }

    fn child_owned(&self, nibble: u8) -> Option<Node> {
        if self.nested & bit(nibble) != 0 {
            let branch = self
                .branches
                .get(Self::slot(self.nested, nibble))
                .expect("a nested child has its branch");
            return Some(Node::Branch(Arc::clone(branch)));
        }
        if self.present & bit(nibble) == 0 {
            return None;
        }
        let leaf = self
            .leaves
            .get(Self::slot(self.present & !self.nested, nibble))
            .expect("a present child that is no branch has its reference");
        Some(Node::Leaf(*leaf))
    }

    /// The branch of `partial`, `value` and the children `child` yields by nibble, at `position`.
    fn sealed<F: FnMut(u8) -> Option<Node>>(
        partial: Box<[u8]>,
        value: Option<Box<Payload>>,
        capacities: (usize, usize),
        mut child: F,
        position: Position,
    ) -> Arc<Self> {
        let mut references = [None; crate::nodes::stored::CHILDREN];
        let (mut present, mut nested) = (0_u16, 0_u16);
        let mut rows = u16::from(value.is_some());
        let mut leaves = Vec::with_capacity(capacities.0);
        let mut branches = Vec::with_capacity(capacities.1);
        for (nibble, slot) in (0_u8..).zip(references.iter_mut()) {
            let Some(node) = child(nibble) else { continue };
            present |= bit(nibble);
            rows = rows.saturating_add(node.rows());
            *slot = Some(node.reference());
            match node {
                Node::Leaf(leaf) => leaves.push(leaf),
                Node::Branch(branch) => {
                    nested |= bit(nibble);
                    branches.push(branch);
                }
            }
        }
        let encoded = encoded(&partial, value.as_deref(), &references);
        Arc::new(Self {
            partial,
            value,
            reference: Reference::of(&encoded, position),
            present,
            nested,
            rows,
            leaves: leaves.into_boxed_slice(),
            branches: branches.into_boxed_slice(),
        })
    }

    /// This branch's children under `partial`, with `value`, at `position`.
    fn reshaped(
        &self,
        partial: Box<[u8]>,
        value: Option<Box<Payload>>,
        position: Position,
    ) -> Arc<Self> {
        let encoded = encoded(&partial, value.as_deref(), &self.references());
        let rows = self
            .rows
            .saturating_sub(u16::from(self.value.is_some()))
            .saturating_add(u16::from(value.is_some()));
        Arc::new(Self {
            partial,
            value,
            reference: Reference::of(&encoded, position),
            present: self.present,
            nested: self.nested,
            rows,
            leaves: self.leaves.clone(),
            branches: self.branches.clone(),
        })
    }

    /// The references of the children, by nibble.
    fn references(&self) -> [Option<Reference>; crate::nodes::stored::CHILDREN] {
        let mut references = [None; crate::nodes::stored::CHILDREN];
        let (mut leaves, mut branches) = (self.leaves.iter(), self.branches.iter());
        for (nibble, slot) in (0_u8..).zip(references.iter_mut()) {
            if self.nested & bit(nibble) != 0 {
                *slot = branches.next().map(|branch| branch.reference);
            } else if self.present & bit(nibble) != 0 {
                *slot = leaves.next().map(|leaf| leaf.reference);
            }
        }
        references
    }

    fn encode(&self) -> Vec<u8> {
        encoded(&self.partial, self.value.as_deref(), &self.references())
    }
}

/// The encoding of the branch of `partial`, `value` and the children whose references
/// `children` holds by nibble.
fn encoded(
    partial: &[u8],
    value: Option<&Payload>,
    children: &[Option<Reference>; crate::nodes::stored::CHILDREN],
) -> Vec<u8> {
    let children = children.map(|child| child.map(Reference::child));
    Codec::branch_node_nibbled(
        packed(partial),
        partial.len(),
        children.iter(),
        value.map(Payload::node),
    )
}

/// Nibble `at` of `key`, none past its end.
fn nibble(key: &[u8], at: usize) -> Option<u8> {
    let byte = key.get(at / 2)?;
    Some(if at & 1 == 0 { byte >> 4 } else { byte & 0x0F })
}

fn nibbles(key: &[u8]) -> usize {
    key.len() * 2
}

/// `nibbles`, one to a byte, packed as the codec takes a partial key: an odd count's first
/// nibble alone, then pairs.
fn packed(nibbles: &[u8]) -> impl Iterator<Item = u8> {
    let (first, pairs) = match nibbles.len() & 1 {
        1 => (nibbles.first().copied(), nibbles.get(1..).unwrap_or(&[])),
        _ => (None, nibbles),
    };
    let (pairs, _) = pairs.as_chunks::<2>();
    first.into_iter().chain(pairs.iter().map(|[high, low]| (high << 4_u32) | low))
}

/// Nibbles `from..to` of `key`, one to a byte.
fn span(key: &[u8], from: usize, to: usize) -> Box<[u8]> {
    (from..to).map(|at| nibble(key, at).expect("a span lies within its key")).collect()
}

fn leaf(key: &[u8], start: usize, value: &Payload, position: Position) -> Reference {
    let partial = trie_db::NibbleSlice::new_offset(key, start);
    let encoded = Codec::leaf_node(partial.right_iter(), partial.len(), value.node());
    Reference::of(&encoded, position)
}

/// A subtree an update or a build made: none, a single leaf whose row it knows, or a branch.
enum Made {
    Empty,
    Leaf(Box<LeafRow>),
    Branch(Arc<Branch>),
}

/// A leaf an update or a build made, with the row it holds.
struct LeafRow {
    reference: Reference,
    key: Vec<u8>,
    value: Payload,
}

impl Made {
    fn node(self) -> Option<Node> {
        match self {
            Self::Empty => None,
            Self::Leaf(leaf) => Some(Node::Leaf(Leaf { reference: leaf.reference, rows: 1 })),
            Self::Branch(branch) => Some(Node::Branch(branch)),
        }
    }

    /// Converts an inner child into a stored `Node`, collapsing branches admitted by `mode`.
    fn child_node(self, mode: HeadTrie) -> Option<Node> {
        match self {
            Self::Branch(branch) if mode.collapses(branch.rows) => {
                let rows =
                    u8::try_from(branch.rows).expect("a collapsed row count fits in COLLAPSE_ROWS");
                Some(Node::Leaf(Leaf { reference: branch.reference, rows }))
            }
            Self::Empty => None,
            Self::Leaf(leaf) => Some(Node::Leaf(Leaf { reference: leaf.reference, rows: 1 })),
            Self::Branch(branch) => Some(Node::Branch(branch)),
        }
    }
}

/// A branch a build has opened: the nibble that selects its children, a key below it, its value,
/// its saturated row count and the children it has so far.
struct Frame {
    depth: usize,
    path: Vec<u8>,
    value: Option<Box<Payload>>,
    rows: u16,
    children: [Option<Node>; crate::nodes::stored::CHILDREN],
}

impl Frame {
    fn adopt(&mut self, path: &[u8], node: Node) {
        let at = nibble(path, self.depth).expect("a child's key goes past its branch");
        self.rows = self.rows.saturating_add(node.rows());
        if let Some(slot) = self.children.get_mut(usize::from(at)) {
            *slot = Some(node);
        }
    }

    fn sealed(mut self, start: usize, position: Position) -> Arc<Branch> {
        let branches =
            self.children.iter().flatten().filter(|node| matches!(node, Node::Branch(_))).count();
        let leaves = self.children.iter().flatten().count() - branches;
        Branch::sealed(
            span(&self.path, start, self.depth),
            self.value,
            (leaves, branches),
            |at| self.children.get_mut(usize::from(at)).and_then(Option::take),
            position,
        )
    }

    fn into_child(self, start: usize, mode: HeadTrie) -> Node {
        if mode.collapses(self.rows) {
            let mut references = [None; crate::nodes::stored::CHILDREN];
            // reason: both arrays hold one slot for each nibble.
            for (slot, child) in references.iter_mut().zip(self.children.iter()) {
                *slot = child.as_ref().map(Node::reference);
            }
            let partial = span(&self.path, start, self.depth);
            let encoded = encoded(&partial, self.value.as_deref(), &references);
            let rows =
                u8::try_from(self.rows).expect("a collapsed row count fits in COLLAPSE_ROWS");
            return Node::Leaf(Leaf { reference: Reference::of(&encoded, Position::Inner), rows });
        }
        Node::Branch(self.sealed(start, Position::Inner))
    }
}

/// Builds the trie of `rows`, sorted and distinct, whose keys share their first `start` nibbles.
/// Proper inner descendants collapse according to `mode`.
fn subtrie<I: Iterator<Item = Result<(Vec<u8>, Payload), StoreError>>>(
    rows: I,
    start: usize,
    position: Position,
    mode: HeadTrie,
) -> Result<Made, StoreError> {
    let mut stack: Vec<Frame> = Vec::new();
    let mut last: Option<(Vec<u8>, Payload)> = None;
    for row in rows {
        let (key, value) = row?;
        if let Some((previous, held)) = last.take() {
            let shared = trie_db::NibbleSlice::new(&previous)
                .common_prefix(&trie_db::NibbleSlice::new(&key));
            if shared == nibbles(&previous) {
                stack.push(Frame {
                    depth: shared,
                    path: previous,
                    value: Some(Box::new(held)),
                    rows: 1,
                    children: EMPTY_NODES,
                });
            } else {
                let parent = open(&mut stack, shared, &previous);
                let reference = leaf(&previous, parent.depth + 1, &held, Position::Inner);
                parent.adopt(&previous, Node::Leaf(Leaf { reference, rows: 1 }));
                close(&mut stack, shared, mode);
            }
        }
        last = Some((key, value));
    }
    let Some((previous, held)) = last else {
        assert!(stack.is_empty(), "every frame holds a key");
        return Ok(Made::Empty);
    };
    let Some(top) = stack.last_mut() else {
        let reference = leaf(&previous, start, &held, position);
        return Ok(Made::Leaf(Box::new(LeafRow { reference, key: previous, value: held })));
    };
    let reference = leaf(&previous, top.depth + 1, &held, Position::Inner);
    top.adopt(&previous, Node::Leaf(Leaf { reference, rows: 1 }));
    let mut frame = stack.pop().expect("a frame took the last key");
    // Bound: pop one parent per pass until the stack is empty.
    while let Some(parent) = stack.last_mut() {
        let path = frame.path.clone();
        let child = frame.into_child(parent.depth + 1, mode);
        parent.adopt(&path, child);
        frame = stack.pop().expect("the loop saw a frame");
    }
    Ok(Made::Branch(frame.sealed(start, position)))
}

/// The most rows a build reads one after the other, about a hundred pages of them.
pub(crate) const RUN: usize = 4096;

/// The levels worth dividing: on Finney 17 branches on one path have more than [`RUN`] rows below
/// them. This bounds no stack, since a thread that waits for one level may build others on top.
const DIVISIONS: Depth = Depth(19);

/// The first and the last of `rows` where they are more than [`RUN`]. It ends at the first row that
/// cannot be read.
fn ends<T, I: DoubleEndedIterator<Item = Result<T, redb::StorageError>>>(
    mut rows: I,
) -> Result<Option<(T, T)>, redb::StorageError> {
    let Some(first) = rows.next().transpose()? else { return Ok(None) };
    for row in rows.by_ref().take(RUN - 1) {
        let _ = row?;
    }
    let Some(next) = rows.next().transpose()? else { return Ok(None) };
    Ok(Some((first, rows.next_back().transpose()?.unwrap_or(next))))
}

/// A build of the trie of the rows `rows` finds between two bounds, which `row` reads.
struct Division<R, F> {
    rows: R,
    row: F,
    mode: HeadTrie,
    /// The first failure: a database answers the reads after it with one that names no cause.
    failed: Mutex<Option<StoreError>>,
}

impl<
    T,
    I: DoubleEndedIterator<Item = Result<T, redb::StorageError>>,
    R: Fn(Bound<Vec<u8>>, Bound<Vec<u8>>) -> Result<I, StoreError> + Sync,
    F: Fn(I::Item) -> Result<(Vec<u8>, Payload), StoreError> + Sync,
> Division<R, F>
{
    /// Builds the trie of the rows whose keys begin with `prefix`, a path and the count of its
    /// nibbles, or none after a failure, which it leaves in `failed`.
    fn made(&self, prefix: (Vec<u8>, usize), position: Position, levels: Depth) -> Option<Made> {
        match self.divided(prefix, position, levels) {
            Ok(made) => made,
            Err(error) => {
                let _ = self.failed.lock().get_or_insert(error);
                None
            }
        }
    }

    /// More than [`RUN`] rows divide at the branch they share, whose children build beside each
    /// other, so only the pages of one run are read one after the other. Rows below the last of
    /// `levels` stay one run.
    fn divided(
        &self,
        prefix: (Vec<u8>, usize),
        position: Position,
        levels: Depth,
    ) -> Result<Option<Made>, StoreError> {
        let (path, start) = prefix;
        let (from, to) = bounds(&path, start, None);
        let ends = match levels.descend() {
            Some(left) => ends((self.rows)(from.clone(), to.clone())?)?.map(|ends| (left, ends)),
            None => None,
        };
        let Some((left, (first, last))) = ends else {
            let rows = (self.rows)(from, to)?.map(&self.row);
            return Ok(Some(subtrie(rows, start, position, self.mode)?));
        };
        let ((first, value), (last, _)) = ((self.row)(Ok(first))?, (self.row)(Ok(last))?);
        let depth =
            trie_db::NibbleSlice::new(&first).common_prefix(&trie_db::NibbleSlice::new(&last));
        let divided: Option<Vec<_>> = (0_u8..16)
            .into_par_iter()
            .map(|digit| self::path(&first, depth, &[], Some(digit)))
            .map(|below| self.made(below, Position::Inner, left))
            .collect();
        let Some(divided) = divided else { return Ok(None) };
        let mut children = EMPTY_NODES;
        let value = if depth == nibbles(&first) { Some(Box::new(value)) } else { None };
        let mut rows = u16::from(value.is_some());
        // reason: both sides hold one item for each nibble.
        for (child, made) in children.iter_mut().zip(divided) {
            let node = made.child_node(self.mode);
            if let Some(node) = &node {
                rows = rows.saturating_add(node.rows());
            }
            *child = node;
        }
        let frame = Frame { depth, path: first, value, rows, children };
        Ok(Some(Made::Branch(frame.sealed(start, position))))
    }
}

/// The frame on top of `stack` where it is `depth` or more deep, else one opened there at `depth`
/// over the key `path`.
fn open<'stack>(stack: &'stack mut Vec<Frame>, depth: usize, path: &[u8]) -> &'stack mut Frame {
    if stack.last().is_none_or(|top| top.depth < depth) {
        stack.push(Frame {
            depth,
            path: Vec::from(path),
            value: None,
            rows: 0,
            children: EMPTY_NODES,
        });
    }
    stack.last_mut().expect("a frame was there or was pushed")
}

/// Seals each frame deeper than `depth` into the frame above it, opening one at `depth` where
/// none is.
fn close(stack: &mut Vec<Frame>, depth: usize, mode: HeadTrie) {
    // Bound: pop one deeper frame until the top is at the requested depth.
    while stack.last().is_some_and(|top| top.depth > depth) {
        let frame = stack.pop().expect("the loop saw a frame");
        let parent = open(stack, depth, &frame.path);
        let path = frame.path.clone();
        let node = frame.into_child(parent.depth + 1, mode);
        parent.adopt(&path, node);
    }
}

/// One write of an update: its key and its new value, or its removal.
pub(crate) struct Write<'key> {
    pub key: &'key [u8],
    pub value: Option<Payload>,
}

/// What an update's writes replaced: each write's old value, and each removal of an absent key
/// that took the value of a key below it as trie-db 0.30 does, by the write's index with the key
/// whose value it took.
pub(crate) struct Replaced {
    pub old: Vec<Option<Payload>>,
    pub taken: Vec<(usize, Vec<u8>)>,
}

/// The nibbles of `key` from `start` that begin `partial`.
fn shared(key: &[u8], start: usize, partial: &[u8]) -> usize {
    (start..).zip(partial).take_while(|(at, expected)| nibble(key, *at) == Some(**expected)).count()
}

/// How `key` from nibble `start` compares to `partial`: shorter or an earlier differing nibble is
/// less, matching `partial` is equal, and a greater differing nibble is greater.
fn cmp_partial(key: &[u8], start: usize, partial: &[u8]) -> Ordering {
    for (at, expected) in (start..).zip(partial) {
        match nibble(key, at) {
            None => return Ordering::Less,
            Some(actual) => match actual.cmp(expected) {
                Ordering::Equal => {}
                order @ (Ordering::Less | Ordering::Greater) => return order,
            },
        }
    }
    Ordering::Equal
}

/// The contiguous slice of sorted `writes` sharing `0..start` whose nibbles from `start` begin
/// with `partial`, paired with its starting offset in `writes`.
fn below_partial<'writes, 'key>(
    writes: &'writes [Write<'key>],
    start: usize,
    partial: &[u8],
) -> (usize, &'writes [Write<'key>]) {
    if partial.is_empty() {
        return (0, writes);
    }
    let from = writes.partition_point(|write| cmp_partial(write.key, start, partial).is_lt());
    let tail = writes.get(from..).unwrap_or(&[]);
    let len = tail.partition_point(|write| cmp_partial(write.key, start, partial).is_eq());
    (from, tail.get(..len).unwrap_or(&[]))
}

/// The first `start` nibbles of `base`, then `partial` and `next`, packed into bytes, an odd
/// count's last nibble high; with the count.
fn path(base: &[u8], start: usize, partial: &[u8], next: Option<u8>) -> (Vec<u8>, usize) {
    let total = start + partial.len() + usize::from(next.is_some());
    let mut bytes = Vec::with_capacity(total.div_ceil(2));
    bytes.extend(base.iter().copied().take(start.div_ceil(2)));
    if !start.is_multiple_of(2)
        && let Some(last) = bytes.last_mut()
    {
        *last &= 0xF0;
    }
    let mut count = start;
    push_nibbles(&mut bytes, &mut count, partial);
    if let Some(digit) = next {
        push_nibbles(&mut bytes, &mut count, &[digit]);
    }
    (bytes, count)
}

/// Appends `extra` nibbles (one per byte) onto packed `(bytes, count)`.
fn push_nibbles(bytes: &mut Vec<u8>, count: &mut usize, extra: &[u8]) {
    for &digit in extra {
        if count.is_multiple_of(2) {
            bytes.push(digit << 4_u32);
        } else {
            *bytes.last_mut().expect("an odd nibble count has a trailing byte") |= digit;
        }
        *count += 1;
    }
}

/// The least key in a trie subtree known to lie strictly after a search key.
pub(crate) enum NextStrict {
    /// A branch value, whose exact key the trie already knows.
    Exact(Vec<u8>),
    /// A leaf, whose unique key is at or above this packed nibble prefix.
    Leaf(Vec<u8>),
}

/// Where the least key strictly after a search key lies in a head trie.
pub(crate) enum NextKey {
    /// Strictly after the search key, without probing any leaf containing the search key.
    Strict(NextStrict),
    /// The search key reached a leaf or collapsed subtree at `(path, nibbles)`. The trie keeps no
    /// leaf keys, so its keys are read from its range; if none lies past the search key, the
    /// answer is `successor`. `single` is true only when this prefix holds exactly one key.
    UnresolvedLeaf { path: Vec<u8>, nibbles: usize, single: bool, successor: Option<NextStrict> },
}

/// The least key in `node`, whose path begins with the first `count` nibbles packed in `bytes`.
fn leftmost(mut node: NodeRef<'_>, mut bytes: Vec<u8>, mut count: usize) -> NextStrict {
    // Bound: descend one child at a time to a leaf or a branch with a value.
    loop {
        match node {
            NodeRef::Leaf(_) => return NextStrict::Leaf(bytes),
            NodeRef::Branch(branch) => {
                push_nibbles(&mut bytes, &mut count, &branch.partial);
                if branch.value.is_some() {
                    assert!(count.is_multiple_of(2), "a branch value's key has whole bytes");
                    return NextStrict::Exact(bytes);
                }
                let least = u8::try_from(branch.present.trailing_zeros())
                    .expect("a valueless branch has a child");
                push_nibbles(&mut bytes, &mut count, &[least]);
                node = branch.child(least).expect("a present nibble has a child");
            }
        }
    }
}

/// The least key in `branch`'s child `least`, where `after` matches `0..start`.
fn next_branch(after: &[u8], branch: &Branch, start: usize, least: u8) -> NextStrict {
    let (bytes, count) = path(after, start, &branch.partial, Some(least));
    let child = branch.child(least).expect("a present nibble has a child");
    leftmost(child, bytes, count)
}

/// An update's walk: the rows it reads leaves from, the trie's layout, and what its writes replaced.
struct Walk<'rows, R> {
    rows: &'rows R,
    mode: HeadTrie,
    replaced: Replaced,
}

impl<R: Rows> Walk<'_, R> {
    /// The subtree at `old`, at `at`, after `writes`, whose keys share the nibbles above it and
    /// whose first is the update's write `at.first`; `None` where it is unchanged.
    fn update(
        &mut self,
        old: Option<NodeRef<'_>>,
        writes: &[Write<'_>],
        at: &Place,
    ) -> Result<Option<Made>, StoreError> {
        match old {
            None if writes.iter().all(|write| write.value.is_none()) => Ok(None),
            None => Ok(Some(subtrie(inserted(writes), at.start, at.position, self.mode)?)),
            Some(NodeRef::Leaf(leaf)) if leaf.rows == 1 => self.at_leaf(writes, at),
            Some(NodeRef::Leaf(_)) => self.at_collapsed(writes, at),
            Some(NodeRef::Branch(branch)) => self.at_branch(branch, writes, at),
        }
    }

    fn at_collapsed(
        &mut self,
        writes: &[Write<'_>],
        at: &Place,
    ) -> Result<Option<Made>, StoreError> {
        let base = writes.first().expect("an update has a write").key;
        let existing = self.rows.collect(base, at.start)?;
        match subtrie(existing.into_iter().map(Ok), at.start, at.position, HeadTrie::Full)? {
            Made::Branch(branch) => self.at_branch(&branch, writes, at),
            Made::Leaf(_) => self.at_leaf(writes, at),
            Made::Empty => Err(StoreError::MissingRecord),
        }
    }

    fn at_leaf(&mut self, writes: &[Write<'_>], at: &Place) -> Result<Option<Made>, StoreError> {
        let (key, held) = self.leaf_row(writes, at)?;
        let index = writes.partition_point(|write| write.key < key.as_slice());
        let (before, after) = writes.split_at_checked(index).expect("a partition point splits");
        let replaced = after.first().filter(|write| write.key == key.as_slice());
        if let Some(old) = replaced.and_then(|_| self.replaced.old.get_mut(at.first + index)) {
            *old = Some(held.clone());
        }
        if writes.iter().all(|write| unchanged(write, &key, &held)) {
            return Ok(None);
        }
        if let ([], [Write { key: _, value }]) = (before, after)
            && replaced.is_some()
        {
            return Ok(Some(match value {
                Some(value) => Made::Leaf(Box::new(LeafRow {
                    reference: leaf(&key, at.start, value, at.position),
                    key,
                    value: value.clone(),
                })),
                None => Made::Empty,
            }));
        }
        let kept = match replaced {
            Some(_) => None,
            None => Some(Ok((key, held))),
        };
        let rows = inserted(before).chain(kept).chain(inserted(after));
        subtrie(rows, at.start, at.position, self.mode).map(Some)
    }

    /// The row of the leaf at `at`. A written key the rows hold is the leaf's, as the leaf's is
    /// the only key below it; only a leaf none of `writes` names takes a read of a range.
    fn leaf_row(&self, writes: &[Write<'_>], at: &Place) -> Result<(Vec<u8>, Payload), StoreError> {
        for write in writes {
            if let Some(held) = self.rows.payload(write.key)? {
                return Ok((Vec::from(write.key), held));
            }
        }
        let base = writes.first().expect("an update has a write").key;
        self.rows.only(base, at.start)
    }

    fn at_branch(
        &mut self,
        branch: &Branch,
        mut writes: &[Write<'_>],
        at: &Place,
    ) -> Result<Option<Made>, StoreError> {
        let depth = at.depth.descend().ok_or(StoreError::TrieTooDeep)?;
        let base = writes.first().expect("an update has a write").key;
        let mut first = at.first;
        let mut owned: Option<Arc<Branch>> = None;
        // trie-db's removal of an absent key ending where a branch with a non-empty partial
        // starts takes that branch's value. Every other write extends the key, so comes after it.
        if !branch.partial.is_empty()
            && let Some((removal, after)) = writes.split_first()
            && removal.value.is_none()
            && nibbles(removal.key) == at.start
        {
            if at.boundary
                && let Some(held) = &branch.value
            {
                if let Some(old) = self.replaced.old.get_mut(first) {
                    *old = Some(Payload::clone(held));
                }
                let (taken, _) = path(base, at.start, &branch.partial, None);
                self.replaced.taken.push((first, taken));
                owned = Some(branch.reshaped(branch.partial.clone(), None, at.position));
            }
            writes = after;
            first += 1;
        }
        if !branch.partial.is_empty()
            && let Some(diverged) = writes
                .iter()
                .filter(|write| write.value.is_some())
                .map(|write| shared(write.key, at.start, &branch.partial))
                .min()
                .filter(|shared| *shared < branch.partial.len())
        {
            owned = Some(split(owned.as_deref().unwrap_or(branch), diverged, at.position));
        }
        let node = owned.as_deref().unwrap_or(branch);
        let (offset, mut rest) = below_partial(writes, at.start, &node.partial);
        if rest.is_empty() && owned.is_none() {
            return Ok(None);
        }
        let end = at.start + node.partial.len();
        let mut value = node.value.clone();
        let mut next_first = first + offset;
        if let Some((write, after)) = rest.split_first()
            && nibbles(write.key) == end
        {
            if let Some(old) = self.replaced.old.get_mut(next_first) {
                *old = value.as_deref().cloned();
            }
            value = write.value.clone().map(Box::new);
            rest = after;
            next_first += 1;
        }
        let mut made = [const { None }; crate::nodes::stored::CHILDREN];
        let below = Place {
            start: end,
            first: next_first,
            boundary: value.is_some(),
            position: Position::Inner,
            depth,
        };
        let deltas = self.children(node, rest, &below, &mut made)?;
        if (deltas.0 | deltas.1 | deltas.2) == 0 && owned.is_none() && value == node.value {
            return Ok(None);
        }
        self.rebuilt(node, value, deltas, &mut made, base, at).map(Some)
    }

    /// Updates the children that `writes` reach below `node`, placing each changed child in `made`
    /// and returning `(emptied, made_leaves, made_branches)`.
    fn children(
        &mut self,
        node: &Branch,
        mut writes: &[Write<'_>],
        below: &Place,
        made: &mut [Option<Made>; crate::nodes::stored::CHILDREN],
    ) -> Result<(u16, u16, u16), StoreError> {
        let (mut emptied, mut leaves, mut branches) = (0_u16, 0_u16, 0_u16);
        let mut first = below.first;
        // Bound: consume one nibble group until writes run out or an update fails.
        while let Some(lead) = writes.first() {
            let nibble =
                nibble(lead.key, below.start).expect("a write below a branch goes past it");
            let count = writes
                .iter()
                .take_while(|other| self::nibble(other.key, below.start) == Some(nibble))
                .count();
            let (group, after) =
                writes.split_at_checked(count).expect("a group lies within its writes");
            let index = first;
            writes = after;
            first += count;
            let present = (node.present & !emptied) | leaves | branches;
            let boundary = below.boundary
                || present & self::below(nibble) != 0
                || node.present & above(nibble) != 0;
            let at = Place {
                start: below.start + 1,
                first: index,
                boundary,
                position: Position::Inner,
                depth: below.depth,
            };
            let Some(child) = self.update(node.child(nibble), group, &at)? else { continue };
            match &child {
                Made::Empty => emptied |= bit(nibble),
                Made::Leaf(_) => leaves |= bit(nibble),
                Made::Branch(branch) if self.mode.collapses(branch.rows) => {
                    leaves |= bit(nibble);
                }
                Made::Branch(_) => branches |= bit(nibble),
            }
            if let Some(slot) = made.get_mut(usize::from(nibble)) {
                *slot = Some(child);
            }
        }
        Ok((emptied, leaves, branches))
    }

    /// The branch `node` at `at` with `value` and the children `made` replacing its own.
    fn rebuilt(
        &self,
        node: &Branch,
        value: Option<Box<Payload>>,
        deltas: (u16, u16, u16),
        made: &mut [Option<Made>; crate::nodes::stored::CHILDREN],
        base: &[u8],
        at: &Place,
    ) -> Result<Made, StoreError> {
        let (emptied, made_leaves, made_branches) = deltas;
        let present = (node.present & !emptied) | made_leaves | made_branches;
        let nested = (node.nested & !(emptied | made_leaves)) | made_branches;
        match (present.count_ones(), value) {
            (0, None) => Ok(Made::Empty),
            (0, Some(value)) => {
                let (key, _) = path(base, at.start, &node.partial, None);
                let reference = leaf(&key, at.start, &value, at.position);
                Ok(Made::Leaf(Box::new(LeafRow { reference, key, value: *value })))
            }
            (1, None) => {
                let only = u8::try_from(present.trailing_zeros())
                    .expect("a nibble mask holds at most sixteen bits");
                let child = made.get_mut(usize::from(only)).and_then(Option::take);
                self.merged(node, only, child, base, at)
            }
            (_, value) => {
                let capacities = (Branch::count(present & !nested), Branch::count(nested));
                let (mut old_leaves, mut old_branches) = (node.leaves.iter(), node.branches.iter());
                Ok(Made::Branch(Branch::sealed(
                    node.partial.clone(),
                    value,
                    capacities,
                    |nibble| {
                        let mask = bit(nibble);
                        let old_branch =
                            if node.nested & mask != 0 { old_branches.next() } else { None };
                        let old_leaf = if node.present & !node.nested & mask != 0 {
                            old_leaves.next()
                        } else {
                            None
                        };
                        let created = made.get_mut(usize::from(nibble)).and_then(Option::take);
                        match (created, old_branch) {
                            (Some(created), _) => created.child_node(self.mode),
                            (None, Some(branch)) if self.mode.collapses(branch.rows) => {
                                let rows = u8::try_from(branch.rows)
                                    .expect("a collapsed row count fits in COLLAPSE_ROWS");
                                Some(Node::Leaf(Leaf { reference: branch.reference, rows }))
                            }
                            (None, Some(branch)) => Some(Node::Branch(Arc::clone(branch))),
                            (None, None) => old_leaf.copied().map(Node::Leaf),
                        }
                    },
                    at.position,
                )))
            }
        }
    }

    /// The one child at `nibble` of the branch `node` at `at`, moved up into its place.
    fn merged(
        &self,
        node: &Branch,
        nibble: u8,
        made: Option<Made>,
        base: &[u8],
        at: &Place,
    ) -> Result<Made, StoreError> {
        let lower: Option<&Branch> = match &made {
            Some(Made::Branch(lower)) => Some(lower),
            None => match node.child(nibble) {
                Some(NodeRef::Branch(lower)) => Some(lower),
                Some(NodeRef::Leaf(_)) | None => None,
            },
            Some(Made::Empty | Made::Leaf(_)) => None,
        };
        if let Some(lower) = lower {
            let mut partial = Vec::from(&*node.partial);
            partial.push(nibble);
            partial.extend_from_slice(&lower.partial);
            let branch = if lower.nested != 0 && self.mode.collapses(lower.rows) {
                let leaf_count = usize::try_from(lower.present.count_ones())
                    .expect("a branch has at most sixteen children");
                Branch::sealed(
                    partial.into_boxed_slice(),
                    lower.value.clone(),
                    (leaf_count, 0),
                    |child| match lower.child(child)? {
                        NodeRef::Leaf(leaf) => Some(Node::Leaf(*leaf)),
                        NodeRef::Branch(branch) => {
                            let rows = u8::try_from(branch.rows)
                                .expect("a collapsed row count fits in COLLAPSE_ROWS");
                            Some(Node::Leaf(Leaf { reference: branch.reference, rows }))
                        }
                    },
                    at.position,
                )
            } else {
                lower.reshaped(partial.into_boxed_slice(), lower.value.clone(), at.position)
            };
            return Ok(Made::Branch(branch));
        }
        let (key, held) = match made {
            Some(Made::Leaf(leaf)) => (leaf.key, leaf.value),
            None => {
                let (prefix, count) = path(base, at.start, &node.partial, Some(nibble));
                if matches!(node.child(nibble), Some(NodeRef::Leaf(leaf)) if leaf.rows > 1) {
                    let existing = self.rows.collect(&prefix, count)?;
                    return subtrie(existing.into_iter().map(Ok), at.start, at.position, self.mode);
                }
                self.rows.only(&prefix, count)?
            }
            Some(Made::Empty | Made::Branch(_)) => {
                unreachable!("an emptied child is not merged as a leaf")
            }
        };
        let reference = leaf(&key, at.start, &held, at.position);
        Ok(Made::Leaf(Box::new(LeafRow { reference, key, value: held })))
    }
}

/// Whether `write` leaves a leaf holding `held` at `key` as it is: a write of the value a key
/// holds and a removal of an absent key change nothing.
fn unchanged(write: &Write<'_>, key: &[u8], held: &Payload) -> bool {
    if write.key == key { write.value.as_ref() == Some(held) } else { write.value.is_none() }
}

/// Where a walk is: the depth its node starts at, the index of its first write, whether the trie
/// holds a branch just above it, whether it is the root, and the levels it may still enter.
struct Place {
    start: usize,
    first: usize,
    boundary: bool,
    position: Position,
    depth: Depth,
}

impl Place {
    /// A walk at the top of a trie, at an update's first write.
    const ROOT: Self =
        Self { start: 0, first: 0, boundary: true, position: Position::Root, depth: ROOT };
}

/// The rows `writes` insert.
fn inserted(writes: &[Write<'_>]) -> impl Iterator<Item = Result<(Vec<u8>, Payload), StoreError>> {
    writes
        .iter()
        .filter_map(|write| write.value.clone().map(|value| Ok((Vec::from(write.key), value))))
}

/// `node` at `position` with its partial cut at `at` nibbles: a branch holding only `node`,
/// below it.
fn split(node: &Branch, at: usize, position: Position) -> Arc<Branch> {
    let nibble = *node.partial.get(at).expect("a split lies within the partial");
    let mut lower = Some(Node::Branch(node.reshaped(
        Box::from(node.partial.get(at + 1..).unwrap_or(&[])),
        node.value.clone(),
        Position::Inner,
    )));
    Branch::sealed(
        Box::from(node.partial.get(..at).unwrap_or(&[])),
        None,
        (0, 1),
        |slot| if slot == nibble { lower.take() } else { None },
        position,
    )
}

/// A trie at one version: its root, its top node unless it is empty, and its inner-branch layout.
#[derive(Clone)]
pub(crate) struct Trie {
    root: H256,
    top: Option<Node>,
    mode: HeadTrie,
}

impl Trie {
    /// The trie that holds no key under `mode`.
    pub(crate) const fn empty(mode: HeadTrie) -> Self {
        Self { root: merkle::EMPTY_TRIE_ROOT, top: None, mode }
    }

    /// The trie of `rows`, sorted and distinct, under `mode`.
    pub(crate) fn build<I: Iterator<Item = Result<(Vec<u8>, Payload), StoreError>>>(
        rows: I,
        mode: HeadTrie,
    ) -> Result<Self, StoreError> {
        Ok(Self::of(subtrie(rows, 0, Position::Root, mode)?, mode))
    }

    /// [`Self::build`] of the rows `rows` finds between two bounds, which `row` reads, on every
    /// thread of the pool.
    pub(crate) fn divided<
        T,
        I: DoubleEndedIterator<Item = Result<T, redb::StorageError>>,
        R: Fn(Bound<Vec<u8>>, Bound<Vec<u8>>) -> Result<I, StoreError> + Sync,
        F: Fn(I::Item) -> Result<(Vec<u8>, Payload), StoreError> + Sync,
    >(
        rows: R,
        row: F,
        mode: HeadTrie,
    ) -> Result<Self, StoreError> {
        let build = Division { rows, row, mode, failed: Mutex::new(None) };
        let Some(made) = build.made((Vec::new(), 0), Position::Root, DIVISIONS) else {
            return Err(build.failed.into_inner().expect("a build that made nothing failed"));
        };
        Ok(Self::of(made, mode))
    }

    /// How this trie stores inner subtrees.
    pub(crate) const fn mode(&self) -> HeadTrie {
        self.mode
    }

    pub(crate) const fn root(&self) -> &H256 {
        &self.root
    }

    /// This trie after `writes`, sorted by key and distinct, whose leaves `rows` holds; and what
    /// the writes replaced, as trie-db 0.30's insertions and removals in key order return it.
    pub(crate) fn update<R: Rows>(
        &self,
        writes: &[Write<'_>],
        rows: &R,
    ) -> Result<(Self, Replaced), StoreError> {
        let replaced = Replaced { old: vec![None; writes.len()], taken: Vec::new() };
        let mut walk = Walk { rows, mode: self.mode, replaced };
        let trie = if writes.is_empty() {
            None
        } else {
            walk.update(self.top.as_ref().map(Node::as_ref), writes, &Place::ROOT)?
        };
        let trie = match trie {
            Some(made) => Self::of(made, self.mode),
            None => self.clone(),
        };
        Ok((trie, walk.replaced))
    }

    /// The node or hashed value at `hash` whose path is `prefix`, as the SDK reads one; `None`
    /// where this trie holds none there.
    pub(crate) fn node<R: Rows>(
        &self,
        hash: &H256,
        prefix: &Prefix<'_>,
        rows: &R,
    ) -> Result<Option<Vec<u8>>, StoreError> {
        let (bytes, odd) = *prefix;
        let at_root = bytes.is_empty() && odd.is_none();
        if at_root && self.top.is_none() && *hash == merkle::EMPTY_TRIE_ROOT {
            rows.admit(Codec::empty_node().len())?;
            return Ok(Some(Vec::from(Codec::empty_node())));
        }
        let count = nibbles(bytes) + usize::from(odd.is_some());
        let path = [bytes, odd.as_slice()].concat();
        match node_in(self.top.as_ref().map(Node::as_ref), 0, hash, &path, prefix, count, rows)? {
            Lookup::Done(found) => Ok(found),
            Lookup::Collapsed(start) => {
                let subtree = rows.collect(&path, start)?;
                let expanded =
                    subtrie(subtree.into_iter().map(Ok), start, Position::Inner, HeadTrie::Full)?
                        .node();
                match node_in(
                    expanded.as_ref().map(Node::as_ref),
                    start,
                    hash,
                    &path,
                    prefix,
                    count,
                    rows,
                )? {
                    Lookup::Done(found) => Ok(found),
                    Lookup::Collapsed(_) => Err(StoreError::MissingRecord),
                }
            }
        }
    }

    /// The encoded node whose subtree holds exactly the keys beginning with `key`, with the depth
    /// its partial starts at; `None` where no key begins with it.
    pub(crate) fn closest<R: Rows>(
        &self,
        key: &[u8],
        rows: &R,
    ) -> Result<Option<(Vec<u8>, usize)>, StoreError> {
        let count = nibbles(key);
        match closest_in(self.top.as_ref().map(Node::as_ref), 0, key, count, rows)? {
            Lookup::Done(found) => Ok(found),
            Lookup::Collapsed(start) => {
                let subtree = rows.collect(key, start)?;
                let expanded =
                    subtrie(subtree.into_iter().map(Ok), start, Position::Inner, HeadTrie::Full)?
                        .node();
                match closest_in(expanded.as_ref().map(Node::as_ref), start, key, count, rows)? {
                    Lookup::Done(found) => Ok(found),
                    Lookup::Collapsed(_) => Err(StoreError::MissingRecord),
                }
            }
        }
    }

    /// Where the least key strictly greater than `after` lies in this trie, or `None` where no
    /// key lies after it.
    pub(crate) fn next_after(&self, after: &[u8]) -> Option<NextKey> {
        let mut node = self.top.as_ref()?.as_ref();
        let mut start = 0;
        // Deepest branch passed on the way down that has a child greater than `after`'s nibble.
        let mut successor: Option<(&Branch, usize, u8)> = None;
        // Bound: follow one nibble until a leaf, mismatch, missing child or end of key.
        loop {
            let branch = match node {
                NodeRef::Leaf(leaf) => {
                    return Some(NextKey::UnresolvedLeaf {
                        path: lowest(after, start),
                        nibbles: start,
                        single: leaf.rows == 1,
                        successor: successor
                            .map(|(ancestor, at, least)| next_branch(after, ancestor, at, least)),
                    });
                }
                NodeRef::Branch(branch) => branch,
            };
            match cmp_partial(after, start, &branch.partial) {
                Ordering::Less => {
                    return Some(NextKey::Strict(leftmost(
                        NodeRef::Branch(branch),
                        lowest(after, start),
                        start,
                    )));
                }
                Ordering::Greater => break,
                Ordering::Equal => {}
            }
            let end = start + branch.partial.len();
            let Some(next) = nibble(after, end) else {
                if branch.present != 0 {
                    let least = u8::try_from(branch.present.trailing_zeros())
                        .expect("a non-zero mask has a set bit");
                    return Some(NextKey::Strict(next_branch(after, branch, start, least)));
                }
                break;
            };
            let higher = branch.present & above(next);
            if higher != 0 {
                let least =
                    u8::try_from(higher.trailing_zeros()).expect("a non-zero mask has a set bit");
                successor = Some((branch, start, least));
            }
            match branch.child(next) {
                Some(child) => {
                    node = child;
                    start = end + 1;
                }
                None => break,
            }
        }
        successor
            .map(|(ancestor, at, least)| NextKey::Strict(next_branch(after, ancestor, at, least)))
    }

    /// The Merkle values of this main trie, whose leaves `rows` holds: the node at the top of
    /// each region `Entry::of` names, encoded where its partial starts, and each short key's
    /// value as the trie holds it.
    pub(crate) fn merkle<R: Rows>(&self, rows: &R) -> Result<MerkleValues, StoreError> {
        let mut elements = Vec::new();
        let mut pending: Vec<(Node, Vec<u8>, usize)> =
            self.top.iter().map(|top| (top.clone(), Vec::new(), 0)).collect();
        // Bound: visit each node once, queuing only children, until empty or error.
        while let Some((node, base, start)) = pending.pop() {
            let branch = match node {
                Node::Leaf(leaf) if leaf.rows > 1 => {
                    let subtree = rows.collect(&base, start)?;
                    let position = if start == 0 { Position::Root } else { Position::Inner };
                    if let Some(expanded) =
                        subtrie(subtree.into_iter().map(Ok), start, position, HeadTrie::Full)?
                            .node()
                    {
                        pending.push((expanded, base, start));
                    }
                    continue;
                }
                Node::Leaf(_) => {
                    let (key, value) = rows.only(&base, start)?;
                    let entry = Entry::of(&key).into_owned();
                    let value = if matches!(entry, Key::Short(_)) {
                        short(&value)
                    } else {
                        let partial = trie_db::NibbleSlice::new_offset(&key, start);
                        StorageBytes::inline(Codec::leaf_node(
                            partial.right_iter(),
                            partial.len(),
                            value.node(),
                        ))
                    };
                    elements.push(Element::try_new(entry, value)?);
                    continue;
                }
                Node::Branch(branch) => branch,
            };
            let (key, end) = path(&base, start, &branch.partial, None);
            let entry = Entry::of(&key);
            let whole = match entry {
                Key::ChildRoots => {
                    end >= nibbles(sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX)
                }
                Key::Prefix(prefix) => end >= nibbles(&prefix),
                Key::Short(_) => false,
            };
            if whole {
                let encoded = StorageBytes::inline(branch.encode());
                elements.push(Element::try_new(entry.into_owned(), encoded)?);
                continue;
            }
            if let Some(value) = branch.value.as_deref() {
                elements.push(Element::try_new(entry.into_owned(), short(value))?);
            }
            for next in (0_u8..).take(crate::nodes::stored::CHILDREN) {
                if let Some(owned) = branch.child_owned(next) {
                    let (base, _) = path(&base, start, &branch.partial, Some(next));
                    pending.push((owned, base, end + 1));
                }
            }
        }
        Ok(MerkleValues::try_from_elements(elements)?)
    }

    fn of(made: Made, mode: HeadTrie) -> Self {
        let top = made.node();
        let root = match &top {
            None => merkle::EMPTY_TRIE_ROOT,
            Some(top) => top.reference().hash().expect("a root is held by its hash"),
        };
        Self { root, top, mode }
    }
}

/// Result of walking a trie for a read: resolved directly or paused at a collapsed inner subtree.
enum Lookup<T> {
    Done(Option<T>),
    Collapsed(usize),
}

/// The node or hashed value at `hash` under `node` starting at `start` nibbles.
fn node_in<R: Rows>(
    mut node: Option<NodeRef<'_>>,
    mut start: usize,
    hash: &H256,
    path: &[u8],
    prefix: &Prefix<'_>,
    count: usize,
    rows: &R,
) -> Result<Lookup<Vec<u8>>, StoreError> {
    let (bytes, odd) = *prefix;
    // Bound: each descent consumes a nibble until a hit, miss, leaf or error.
    while let Some(current) = node {
        let branch = match current {
            NodeRef::Leaf(leaf) if leaf.rows > 1 => return Ok(Lookup::Collapsed(start)),
            NodeRef::Leaf(leaf) => {
                let (key, value) = rows.only(path, start)?;
                if start == count && leaf.reference.hash() == Some(*hash) {
                    rows.admit(
                        crate::verify::node_bytes(key.len(), value.len())
                            .ok_or(StoreError::SizeOverflow)?,
                    )?;
                    let partial = trie_db::NibbleSlice::new_offset(&key, start);
                    let encoded =
                        Codec::leaf_node(partial.right_iter(), partial.len(), value.node());
                    return Ok(Lookup::Done(Some(encoded)));
                }
                if nibbles(&key) == count && key.as_slice() == bytes && odd.is_none() {
                    return hashed(&key, &value, hash, rows).map(Lookup::Done);
                }
                return Ok(Lookup::Done(None));
            }
            NodeRef::Branch(branch) => {
                if start == count && branch.reference.hash() == Some(*hash) {
                    let value = branch.value.as_deref().map(Payload::len).unwrap_or(0);
                    rows.admit(
                        crate::verify::node_bytes(branch.partial.len().div_ceil(2), value)
                            .ok_or(StoreError::SizeOverflow)?,
                    )?;
                    return Ok(Lookup::Done(Some(branch.encode())));
                }
                branch
            }
        };
        let end = start + branch.partial.len();
        if shared(path, start, &branch.partial) != branch.partial.len() || end > count {
            return Ok(Lookup::Done(None));
        }
        if end == count {
            return match (odd, branch.value.as_deref()) {
                (None, Some(value)) => hashed(bytes, value, hash, rows).map(Lookup::Done),
                (Some(_), _) | (None, None) => Ok(Lookup::Done(None)),
            };
        }
        let next = nibble(path, end).expect("the path goes past the branch");
        node = branch.child(next);
        start = end + 1;
    }
    Ok(Lookup::Done(None))
}

/// The encoded node under `node` starting at `start` nibbles whose subtree holds `key`.
fn closest_in<R: Rows>(
    mut node: Option<NodeRef<'_>>,
    mut start: usize,
    key: &[u8],
    count: usize,
    rows: &R,
) -> Result<Lookup<(Vec<u8>, usize)>, StoreError> {
    // Bound: follow a nibble until the prefix ends, diverges or hits a leaf, gap or error.
    while let Some(current) = node {
        let branch = match current {
            NodeRef::Leaf(leaf) if leaf.rows > 1 => return Ok(Lookup::Collapsed(start)),
            NodeRef::Leaf(_) => {
                let (found, value) = rows.only(key, start)?;
                if !found.starts_with(key) {
                    return Ok(Lookup::Done(None));
                }
                let partial = trie_db::NibbleSlice::new_offset(&found, start);
                let encoded = Codec::leaf_node(partial.right_iter(), partial.len(), value.node());
                return Ok(Lookup::Done(Some((encoded, start))));
            }
            NodeRef::Branch(branch) => branch,
        };
        let matched = shared(key, start, &branch.partial);
        if start + matched == count {
            return Ok(Lookup::Done(Some((branch.encode(), start))));
        }
        if matched < branch.partial.len() {
            return Ok(Lookup::Done(None));
        }
        let end = start + matched;
        let next = nibble(key, end).expect("the key goes past the branch");
        node = branch.child(next);
        start = end + 1;
    }
    Ok(Lookup::Done(None))
}

/// A short key's Merkle value: the value the trie holds inline, or its hash.
fn short(value: &Payload) -> StorageBytes<Vec<u8>> {
    match value {
        Payload::Inline(bytes) => StorageBytes::inline(Vec::from(&**bytes)),
        Payload::Hashed(hash) => StorageBytes::hashed(Vec::from(hash.as_bytes())),
    }
}

/// The value node at `hash` of `key`, whose value is `value`, where it is stored hashed.
fn hashed<R: Rows>(
    key: &[u8],
    value: &Payload,
    hash: &H256,
    rows: &R,
) -> Result<Option<Vec<u8>>, StoreError> {
    match value {
        Payload::Hashed(held) if held == hash => rows.value(key).map(Some),
        Payload::Hashed(_) | Payload::Inline(_) => Ok(None),
    }
}

#[cfg(test)]
pub(crate) mod tests;
