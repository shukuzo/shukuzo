//! The trie of the head state in memory. Each branch keeps its partial key, its value, its own
//! reference and its leaves' references, so an update re-encodes the nodes on its writes' paths
//! and no others, and reads no node from anywhere. A leaf keeps only its reference: its key and
//! value are the state's rows, read where an update or a proof needs them. A version shares every
//! node it did not change with the version it was updated from.

use std::sync::Arc;

use hash_db::Prefix;
use shukuzo_core::merkle::EMPTY_TRIE_ROOT;
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::ChildInfo;
use trie_db::{ChildReference, NodeCodec as _};

use crate::StoreError;
use crate::nodes::stored::{CHILDREN, Position};

type Codec = sp_trie::NodeCodec<BlakeTwo256>;

/// The length a reference records for a node it holds by its hash: a hash's, which no inline node
/// reaches.
const HASHED: u8 = 32;

/// The most branches an update's walk enters on its way down, one for each level. Each level takes
/// at least one nibble of a key, and Finney's state is a few dozen levels deep.
pub(crate) const MAX_LEVELS: u16 = 512;

/// The levels of branches that an update's walk may still enter.
#[derive(Clone, Copy)]
struct Depth {
    remaining: u16,
}

impl Depth {
    /// The levels below a trie's top and the top's own.
    const ROOT: Self = Self { remaining: MAX_LEVELS };

    /// Enters one level, or returns none where every level has been entered.
    const fn descend(self) -> Option<Self> {
        match self.remaining.checked_sub(1) {
            Some(remaining) => Some(Self { remaining }),
            None => None,
        }
    }
}

/// A node's reference as its parent's encoding holds it: the node itself where it is shorter than
/// a hash, else its hash.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Reference {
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

/// A value as the trie holds it: inline, or the hash its value node is stored under.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Payload {
    Inline(Box<[u8]>),
    Hashed(H256),
}

impl Payload {
    fn node(&self) -> trie_db::node::Value<'_> {
        match self {
            Self::Inline(bytes) => trie_db::node::Value::Inline(bytes),
            Self::Hashed(hash) => trie_db::node::Value::Node(hash.as_bytes()),
        }
    }
}

/// The state's rows as an update or a read of this trie needs them.
pub(crate) trait Rows {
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
}

/// Whether the first `nibbles` nibbles of `key` are those of `path`.
pub(crate) fn begins(key: &[u8], path: &[u8], nibbles: usize) -> bool {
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
) -> (core::ops::Bound<Vec<u8>>, core::ops::Bound<Vec<u8>>) {
    use core::ops::Bound;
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
pub(crate) fn stored(value: &shukuzo_core::merkle::StorageBytes<impl AsRef<[u8]>>) -> Payload {
    if value.hashed {
        Payload::Hashed(BlakeTwo256::hash(value.bytes.as_ref()))
    } else {
        Payload::Inline(Box::from(value.bytes.as_ref()))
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

/// The rows of a state after `writes`, sorted and distinct, over its parent's `rows`.
pub(crate) struct Written<'rows, R> {
    pub writes: &'rows [(Vec<u8>, Option<Vec<u8>>)],
    pub version: sp_storage::StateVersion,
    pub rows: &'rows R,
}

impl<R: Rows> Written<'_, R> {
    fn write(&self, key: &[u8]) -> Option<&Option<Vec<u8>>> {
        let at = self.writes.binary_search_by(|(other, _)| other.as_slice().cmp(key)).ok()?;
        self.writes.get(at).map(|(_, value)| value)
    }
}

impl<R: Rows> Rows for Written<'_, R> {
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
            .find_map(|(key, value)| value.as_deref().map(|value| (key, value)));
        let mut kept = after.map(Vec::from);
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
            (Some((key, value)), _) => Some((key.clone(), form(self.version, value))),
            (None, held) => held,
        })
    }

    fn value(&self, key: &[u8]) -> Result<Vec<u8>, StoreError> {
        match self.write(key) {
            Some(Some(value)) => Ok(value.clone()),
            Some(None) => Err(StoreError::MissingRecord),
            None => self.rows.value(key),
        }
    }

    fn payload(&self, key: &[u8]) -> Result<Option<Payload>, StoreError> {
        match self.write(key) {
            Some(value) => Ok(value.as_deref().map(|value| form(self.version, value))),
            None => self.rows.payload(key),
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
#[derive(Clone, Default)]
pub(crate) struct Head {
    pub main: Trie,
    pub children: Arc<std::collections::BTreeMap<Vec<u8>, Trie>>,
}

/// A branch node: its partial key in nibbles, its value, its reference at its place in the trie,
/// and its children in nibble order, each leaf by its reference and each branch by its node.
pub(crate) struct Branch {
    partial: Box<[u8]>,
    value: Option<Box<Payload>>,
    reference: Reference,
    present: u16,
    nested: u16,
    leaves: Box<[Reference]>,
    branches: Box<[Arc<Self>]>,
}

/// A child of a branch, or the top of a trie.
#[derive(Clone)]
enum Node {
    Leaf(Reference),
    Branch(Arc<Branch>),
}

impl Node {
    fn reference(&self) -> Reference {
        match self {
            Self::Leaf(reference) => *reference,
            Self::Branch(branch) => branch.reference,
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
    fn slot(bits: u16, nibble: u8) -> usize {
        let before = bits & below(nibble);
        usize::try_from(before.count_ones()).expect("a count of sixteen bits fits in usize")
    }

    fn child(&self, nibble: u8) -> Option<Node> {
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
        let reference = *self
            .leaves
            .get(Self::slot(self.present & !self.nested, nibble))
            .expect("a present child that is no branch has its reference");
        Some(Node::Leaf(reference))
    }

    /// The branch of `partial`, `value` and `children`, in nibble order, at `position`.
    fn sealed(
        partial: Box<[u8]>,
        value: Option<Box<Payload>>,
        children: Vec<(u8, Node)>,
        position: Position,
    ) -> Arc<Self> {
        let mut references = [None; CHILDREN];
        let (mut present, mut nested) = (0, 0);
        let mut leaves = Vec::with_capacity(children.len());
        let mut branches = Vec::new();
        for (nibble, node) in children {
            present |= bit(nibble);
            if let Some(slot) = references.get_mut(usize::from(nibble)) {
                *slot = Some(node.reference());
            }
            match node {
                Node::Leaf(reference) => leaves.push(reference),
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
        Arc::new(Self {
            partial,
            value,
            reference: Reference::of(&encoded, position),
            present: self.present,
            nested: self.nested,
            leaves: self.leaves.clone(),
            branches: self.branches.clone(),
        })
    }

    /// The references of the children, by nibble.
    fn references(&self) -> [Option<Reference>; CHILDREN] {
        let mut references = [None; CHILDREN];
        let (mut leaves, mut branches) = (self.leaves.iter(), self.branches.iter());
        for (nibble, slot) in (0_u8..).zip(references.iter_mut()) {
            if self.nested & bit(nibble) != 0 {
                *slot = branches.next().map(|branch| branch.reference);
            } else if self.present & bit(nibble) != 0 {
                *slot = leaves.next().copied();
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
    children: &[Option<Reference>; CHILDREN],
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

/// The nibbles `left` and `right` share.
fn common(left: &[u8], right: &[u8]) -> usize {
    // reason: the shorter key bounds the loop on purpose: no byte past its end is shared.
    let bytes = left.iter().zip(right).take_while(|(one, other)| one == other).count();
    match (left.get(bytes), right.get(bytes)) {
        (Some(one), Some(other)) if one >> 4 == other >> 4 => 2 * bytes + 1,
        _ => 2 * bytes,
    }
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

/// A subtree an update or a build made: none, a leaf whose row it knows, or a branch.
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
            Self::Leaf(leaf) => Some(Node::Leaf(leaf.reference)),
            Self::Branch(branch) => Some(Node::Branch(branch)),
        }
    }

    fn of(node: Node) -> Self {
        match node {
            Node::Leaf(_) => unreachable!("a leaf is made with its row"),
            Node::Branch(branch) => Self::Branch(branch),
        }
    }
}

/// A branch a build has opened: the nibble that selects its children, a key below it, its value
/// and the children it has so far.
struct Frame {
    depth: usize,
    path: Vec<u8>,
    value: Option<Box<Payload>>,
    children: Vec<(u8, Node)>,
}

impl Frame {
    fn adopt(&mut self, path: &[u8], node: Node) {
        let at = nibble(path, self.depth).expect("a child's key goes past its branch");
        self.children.push((at, node));
    }

    fn sealed(self, start: usize, position: Position) -> Node {
        let partial = span(&self.path, start, self.depth);
        Node::Branch(Branch::sealed(partial, self.value, self.children, position))
    }
}

/// Builds the trie of `rows`, sorted and distinct, whose keys share their first `start` nibbles.
fn subtrie(
    rows: impl Iterator<Item = Result<(Vec<u8>, Payload), StoreError>>,
    start: usize,
    position: Position,
) -> Result<Made, StoreError> {
    let mut stack: Vec<Frame> = Vec::new();
    let mut last: Option<(Vec<u8>, Payload)> = None;
    for row in rows {
        let (key, value) = row?;
        if let Some((previous, held)) = last.take() {
            let shared = common(&previous, &key);
            if shared == nibbles(&previous) {
                stack.push(Frame {
                    depth: shared,
                    path: previous,
                    value: Some(Box::new(held)),
                    children: Vec::new(),
                });
            } else {
                let parent = open(&mut stack, shared, &previous);
                let reference = leaf(&previous, parent.depth + 1, &held, Position::Inner);
                parent.adopt(&previous, Node::Leaf(reference));
                close(&mut stack, shared);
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
    top.adopt(&previous, Node::Leaf(reference));
    let mut frame = stack.pop().expect("a frame took the last key");
    while let Some(parent) = stack.last_mut() {
        let path = frame.path.clone();
        parent.adopt(&path, frame.sealed(parent.depth + 1, Position::Inner));
        frame = stack.pop().expect("the loop saw a frame");
    }
    Ok(Made::of(frame.sealed(start, position)))
}

/// The frame on top of `stack` where it is `depth` or more deep, else one opened there at `depth`
/// over the key `path`.
fn open<'stack>(stack: &'stack mut Vec<Frame>, depth: usize, path: &[u8]) -> &'stack mut Frame {
    if stack.last().is_none_or(|top| top.depth < depth) {
        stack.push(Frame { depth, path: Vec::from(path), value: None, children: Vec::new() });
    }
    stack.last_mut().expect("a frame was there or was pushed")
}

/// Seals each frame deeper than `depth` into the frame above it, opening one at `depth` where
/// none is.
fn close(stack: &mut Vec<Frame>, depth: usize) {
    while stack.last().is_some_and(|top| top.depth > depth) {
        let frame = stack.pop().expect("the loop saw a frame");
        let parent = open(stack, depth, &frame.path);
        let path = frame.path.clone();
        let node = frame.sealed(parent.depth + 1, Position::Inner);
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

/// A branch's child as an update leaves it: untouched, or made by the update.
enum Child {
    Kept(Node),
    Made(Made),
}

impl Child {
    fn node(self) -> Option<Node> {
        match self {
            Self::Kept(kept) => Some(kept),
            Self::Made(made) => made.node(),
        }
    }
}

/// The nibbles of `key` from `start` that begin `partial`.
fn shared(key: &[u8], start: usize, partial: &[u8]) -> usize {
    (start..).zip(partial).take_while(|(at, expected)| nibble(key, *at) == Some(**expected)).count()
}

/// The first `start` nibbles of `base`, then `partial` and `next`, packed into bytes, an odd
/// count's last nibble high; with the count.
fn path(base: &[u8], start: usize, partial: &[u8], next: Option<u8>) -> (Vec<u8>, usize) {
    let mut nibbles = Vec::from(span(base, 0, start));
    nibbles.extend_from_slice(partial);
    nibbles.extend(next);
    let (pairs, odd) = nibbles.as_chunks::<2>();
    let mut bytes: Vec<u8> = pairs.iter().map(|[high, low]| (high << 4_u32) | low).collect();
    bytes.extend(odd.first().map(|high| high << 4_u32));
    (bytes, nibbles.len())
}

/// An update's walk: the rows it reads leaves from, and what its writes replaced.
struct Walk<'rows, R> {
    rows: &'rows R,
    replaced: Replaced,
}

impl<R: Rows> Walk<'_, R> {
    /// The subtree at `old`, at `at`, after `writes`, whose keys share the nibbles above it and
    /// whose first is the update's write `at.first`; `None` where it is unchanged.
    fn update(
        &mut self,
        old: Option<&Node>,
        writes: &[Write<'_>],
        at: &Place,
    ) -> Result<Option<Made>, StoreError> {
        match old {
            None if writes.iter().all(|write| write.value.is_none()) => Ok(None),
            None => Ok(Some(subtrie(inserted(writes), at.start, at.position)?)),
            Some(Node::Leaf(_)) => self.at_leaf(writes, at),
            Some(Node::Branch(branch)) => self.at_branch(branch, writes, at),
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
        subtrie(rows, at.start, at.position).map(Some)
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
        branch: &Arc<Branch>,
        mut writes: &[Write<'_>],
        at: &Place,
    ) -> Result<Option<Made>, StoreError> {
        let depth = at.depth.descend().ok_or(StoreError::TrieTooDeep)?;
        let base = writes.first().expect("an update has a write").key;
        let mut first = at.first;
        let mut node = Arc::clone(branch);
        let mut changed = false;
        // trie-db's removal of an absent key ending where a branch with a non-empty partial
        // starts takes that branch's value. Every other write extends the key, so comes after it.
        if let Some((removal, rest)) = writes.split_first()
            && removal.value.is_none()
            && nibbles(removal.key) == at.start
            && !node.partial.is_empty()
        {
            if at.boundary
                && let Some(held) = &node.value
            {
                if let Some(old) = self.replaced.old.get_mut(first) {
                    *old = Some(Payload::clone(held));
                }
                let (taken, _) = path(base, at.start, &node.partial, None);
                self.replaced.taken.push((first, taken));
                node = node.reshaped(node.partial.clone(), None, at.position);
                changed = true;
            }
            writes = rest;
            first += 1;
        }
        // Every insertion shares the partial up to the first that leaves it, so one split there
        // leaves every insertion below the partial.
        let diverged = writes
            .iter()
            .filter(|write| write.value.is_some())
            .map(|write| shared(write.key, at.start, &node.partial))
            .min()
            .filter(|shared| *shared < node.partial.len());
        if let Some(diverged) = diverged {
            node = split(&node, diverged, at.position);
        }
        let below_partial: Vec<(usize, &Write<'_>)> = (first..)
            .zip(writes)
            .filter(|(_, write)| shared(write.key, at.start, &node.partial) == node.partial.len())
            .collect();
        if below_partial.is_empty() && !changed {
            return Ok(None);
        }
        let end = at.start + node.partial.len();
        let mut value = node.value.clone();
        let mut rest = below_partial.as_slice();
        if let Some((&(index, write), after)) = rest.split_first()
            && nibbles(write.key) == end
        {
            if let Some(old) = self.replaced.old.get_mut(index) {
                *old = value.as_deref().cloned();
            }
            value = write.value.clone().map(Box::new);
            rest = after;
        }
        let made = self.children(&node, rest, value.as_deref(), end, depth)?;
        let same_children = made.is_empty() && diverged.is_none();
        if same_children && !changed && value == node.value {
            return Ok(None);
        }
        self.rebuilt(&node, value, made, base, at).map(Some)
    }

    /// The children that `writes`, each by its index, make below `node`, whose partial ends at
    /// nibble `end`, which holds `value` after them; `depth` is the levels below `node`.
    fn children(
        &mut self,
        node: &Branch,
        mut writes: &[(usize, &Write<'_>)],
        value: Option<&Payload>,
        end: usize,
        depth: Depth,
    ) -> Result<Vec<(u8, Made)>, StoreError> {
        let mut made = Vec::new();
        let (mut emptied, mut filled) = (0_u16, 0_u16);
        while let Some(&(index, lead)) = writes.first() {
            let nibble = nibble(lead.key, end).expect("a write below a branch goes past it");
            let count = writes
                .iter()
                .take_while(|(_, other)| self::nibble(other.key, end) == Some(nibble))
                .count();
            let (group, after) =
                writes.split_at_checked(count).expect("a group lies within its writes");
            writes = after;
            let present = (node.present & !emptied) | filled;
            let boundary = value.is_some()
                || present & below(nibble) != 0
                || node.present & above(nibble) != 0;
            let group: Vec<Write<'_>> = group
                .iter()
                .map(|(_, write)| Write { key: write.key, value: write.value.clone() })
                .collect();
            let old = node.child(nibble);
            let at =
                Place { start: end + 1, first: index, boundary, position: Position::Inner, depth };
            let Some(child) = self.update(old.as_ref(), &group, &at)? else { continue };
            match child {
                Made::Empty => emptied |= bit(nibble),
                Made::Leaf(_) | Made::Branch(_) => {
                    filled |= bit(nibble);
                }
            }
            made.push((nibble, child));
        }
        Ok(made)
    }

    /// The branch `node` at `at` with `value` and the children `made` replacing its own.
    fn rebuilt(
        &self,
        node: &Branch,
        value: Option<Box<Payload>>,
        made: Vec<(u8, Made)>,
        base: &[u8],
        at: &Place,
    ) -> Result<Made, StoreError> {
        let mut made = made.into_iter().peekable();
        let mut children = Vec::with_capacity(CHILDREN);
        for nibble in (0_u8..).take(CHILDREN) {
            match made.next_if(|(made, _)| *made == nibble) {
                Some((_, Made::Empty)) => {}
                Some((_, child)) => children.push((nibble, Child::Made(child))),
                None => {
                    if let Some(kept) = node.child(nibble) {
                        children.push((nibble, Child::Kept(kept)));
                    }
                }
            }
        }
        match (children.as_slice(), value) {
            ([], None) => Ok(Made::Empty),
            ([], Some(value)) => {
                let (key, _) = path(base, at.start, &node.partial, None);
                let reference = leaf(&key, at.start, &value, at.position);
                Ok(Made::Leaf(Box::new(LeafRow { reference, key, value: *value })))
            }
            ([_], None) => {
                let (nibble, child) = children.pop().expect("the pattern matched one child");
                self.merged(node, nibble, child, base, at)
            }
            (_, value) => {
                let children = children
                    .into_iter()
                    .filter_map(|(nibble, child)| child.node().map(|kept| (nibble, kept)))
                    .collect();
                Ok(Made::Branch(Branch::sealed(node.partial.clone(), value, children, at.position)))
            }
        }
    }

    /// The one `child` at `nibble` of the branch `node` at `at`, which goes with its value, moved
    /// up into its place.
    fn merged(
        &self,
        node: &Branch,
        nibble: u8,
        child: Child,
        base: &[u8],
        at: &Place,
    ) -> Result<Made, StoreError> {
        let (key, held) = match child {
            Child::Kept(Node::Branch(lower)) | Child::Made(Made::Branch(lower)) => {
                let mut partial = Vec::from(&*node.partial);
                partial.push(nibble);
                partial.extend_from_slice(&lower.partial);
                let value = lower.value.clone();
                return Ok(Made::Branch(lower.reshaped(
                    partial.into_boxed_slice(),
                    value,
                    at.position,
                )));
            }
            Child::Made(Made::Leaf(leaf)) => (leaf.key, leaf.value),
            Child::Kept(Node::Leaf(_)) => {
                let (prefix, count) = path(base, at.start, &node.partial, Some(nibble));
                self.rows.only(&prefix, count)?
            }
            Child::Made(Made::Empty) => unreachable!("an emptied child is no child"),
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
        Self { start: 0, first: 0, boundary: true, position: Position::Root, depth: Depth::ROOT };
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
    let lower = node.reshaped(
        Box::from(node.partial.get(at + 1..).unwrap_or(&[])),
        node.value.clone(),
        Position::Inner,
    );
    Branch::sealed(
        Box::from(node.partial.get(..at).unwrap_or(&[])),
        None,
        vec![(nibble, Node::Branch(lower))],
        position,
    )
}

/// A trie at one version: its root, and its top node unless it is empty.
#[derive(Clone)]
pub(crate) struct Trie {
    root: H256,
    top: Option<Node>,
}

impl Default for Trie {
    fn default() -> Self {
        Self::EMPTY
    }
}

impl Trie {
    /// The trie that holds no key.
    pub(crate) const EMPTY: Self = Self { root: EMPTY_TRIE_ROOT, top: None };

    pub(crate) const fn root(&self) -> &H256 {
        &self.root
    }

    fn of(made: Made) -> Self {
        let top = made.node();
        let root = match &top {
            None => EMPTY_TRIE_ROOT,
            Some(top) => top.reference().hash().expect("a root is held by its hash"),
        };
        Self { root, top }
    }

    /// The trie of `rows`, sorted and distinct.
    pub(crate) fn build(
        rows: impl Iterator<Item = Result<(Vec<u8>, Payload), StoreError>>,
    ) -> Result<Self, StoreError> {
        Ok(Self::of(subtrie(rows, 0, Position::Root)?))
    }

    /// This trie after `writes`, sorted by key and distinct, whose leaves `rows` holds; and what
    /// the writes replaced, as trie-db 0.30's insertions and removals in key order return it.
    pub(crate) fn update<R: Rows>(
        &self,
        writes: &[Write<'_>],
        rows: &R,
    ) -> Result<(Self, Replaced), StoreError> {
        let replaced = Replaced { old: vec![None; writes.len()], taken: Vec::new() };
        let mut walk = Walk { rows, replaced };
        let trie = if writes.is_empty() {
            None
        } else {
            walk.update(self.top.as_ref(), writes, &Place::ROOT)?
        };
        let trie = match trie {
            Some(made) => Self::of(made),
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
        if at_root && self.top.is_none() && *hash == EMPTY_TRIE_ROOT {
            return Ok(Some(Vec::from(Codec::empty_node())));
        }
        let count = nibbles(bytes) + usize::from(odd.is_some());
        let path = [bytes, odd.as_slice()].concat();
        let mut node = self.top.clone();
        let mut start = 0;
        while let Some(current) = node {
            let branch = match current {
                Node::Leaf(reference) => {
                    let (key, value) = rows.only(&path, start)?;
                    if start == count && reference.hash() == Some(*hash) {
                        let partial = trie_db::NibbleSlice::new_offset(&key, start);
                        let encoded =
                            Codec::leaf_node(partial.right_iter(), partial.len(), value.node());
                        return Ok(Some(encoded));
                    }
                    if nibbles(&key) == count && key.as_slice() == bytes && odd.is_none() {
                        return hashed(&key, &value, hash, rows);
                    }
                    return Ok(None);
                }
                Node::Branch(branch) => {
                    if start == count && branch.reference.hash() == Some(*hash) {
                        return Ok(Some(branch.encode()));
                    }
                    branch
                }
            };
            let end = start + branch.partial.len();
            if shared(&path, start, &branch.partial) != branch.partial.len() || end > count {
                return Ok(None);
            }
            if end == count {
                return match (odd, branch.value.as_deref()) {
                    (None, Some(value)) => hashed(bytes, value, hash, rows),
                    (Some(_), _) | (None, None) => Ok(None),
                };
            }
            let next = nibble(&path, end).expect("the path goes past the branch");
            node = branch.child(next);
            start = end + 1;
        }
        Ok(None)
    }

    /// The encoded node whose subtree holds exactly the keys beginning with `key`, with the depth
    /// its partial starts at; `None` where no key begins with it.
    pub(crate) fn closest<R: Rows>(
        &self,
        key: &[u8],
        rows: &R,
    ) -> Result<Option<(Vec<u8>, usize)>, StoreError> {
        let count = nibbles(key);
        let mut node = self.top.clone();
        let mut start = 0;
        while let Some(current) = node {
            let branch = match current {
                Node::Leaf(_) => {
                    let (found, value) = rows.only(key, start)?;
                    if !found.starts_with(key) {
                        return Ok(None);
                    }
                    let partial = trie_db::NibbleSlice::new_offset(&found, start);
                    let encoded =
                        Codec::leaf_node(partial.right_iter(), partial.len(), value.node());
                    return Ok(Some((encoded, start)));
                }
                Node::Branch(branch) => branch,
            };
            let matched = shared(key, start, &branch.partial);
            if start + matched == count {
                return Ok(Some((branch.encode(), start)));
            }
            if matched < branch.partial.len() {
                return Ok(None);
            }
            let end = start + matched;
            let next = nibble(key, end).expect("the key goes past the branch");
            node = branch.child(next);
            start = end + 1;
        }
        Ok(None)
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
