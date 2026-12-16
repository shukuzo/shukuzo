//! The held blocks over one drained block, and the newest write each one's branch made above it.
//!
//! Every held block has one immutable ordered map. Three operations make another [`HeldBlocks`]:
//! a commit puts a block's rows into its parent's map, a drain moves the base and brings every
//! other block's map to it, and a block that left goes. A drain sweeps a node that several maps
//! share once. Nothing a value holds changes, so no reader meets a write at or below the base it
//! reads over, and a reader keeps what it took.

use core::cmp::Ordering;
use core::num::NonZeroU32;
use core::ops::{Bound, Range};
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use foldhash::fast::FixedState;
use rpds::RedBlackTreeMapSync;
use shukuzo_kernel::limits::Depth;
use sp_core::H256;

use crate::changes::{Changes, StorageRows};
use crate::nodes::head::Head;
use crate::{block, generation, limits};

/// The most items of a node. Over the writes of Finney blocks 3,317,760 to 3,318,783, nodes of 8
/// and of 16 items take 1.59 and 1.17 times the instructions of 32 to drain, up to 6 % more to
/// commit, read and walk, and 177 and 156 MiB for maps and links against 150. Over 161 blocks that
/// each write 2,048 keys spread evenly across 262,144, no part takes more instructions at 32, and
/// maps and links take 225 MiB against 202 at 16 and 184 at 8.
const WIDTH: usize = 32;

/// The most levels of inner nodes in a trie. A node splits where it holds more than [`WIDTH`]
/// items, into nodes of at least half that, so a level takes 16 times the insertions of the one
/// below it, and these levels take 2^64.
const MAX_LEVELS: u16 = 16;

/// The levels below a trie's root and the root's own.
const ROOT: Depth = Depth(MAX_LEVELS);

/// The trie a key lies in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Trie<'name> {
    /// The main trie.
    Main,
    /// The child trie under this storage key.
    Child(&'name [u8]),
}

impl<'name> Trie<'name> {
    /// The child trie under `child`, or the main trie where a storage key names none.
    pub(crate) const fn of(child: Option<&'name [u8]>) -> Self {
        match child {
            Some(name) => Self::Child(name),
            None => Self::Main,
        }
    }
}

/// Where a held write is on its branch. It keeps nothing alive.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Place {
    /// The height of the block that wrote it, from that block's payload.
    number: NonZeroU32,
    /// Its row in that payload.
    item: u32,
}

const _: () = assert!(size_of::<Option<Place>>() == 8, "a link occupies eight bytes");

impl Place {
    /// The height of the block that wrote it.
    pub(crate) const fn number(self) -> u32 {
        self.number.get()
    }

    /// Its row in that block's changes.
    pub(crate) const fn item(self) -> u32 {
        self.item
    }
}

/// The newest held write of a key. The key is shared by every map that holds it and by each later
/// write of it.
#[derive(Clone)]
struct Write {
    key: Arc<Box<[u8]>>,
    place: Place,
}

const _: () = assert!(size_of::<Write>() == 16, "a held write occupies sixteen bytes");

/// A node of a map, shared by every map that reaches it.
#[derive(Clone)]
enum Node {
    Leaf(Arc<[Write]>),
    Inner(Arc<[Slot]>),
}

impl Node {
    /// The node's address, which names it for as long as anything holds it.
    fn address(&self) -> usize {
        match self {
            Self::Leaf(writes) => writes.as_ptr().addr(),
            Self::Inner(slots) => slots.as_ptr().addr(),
        }
    }
}

/// A child of an inner node under its least write, whose key is compared without reading the
/// child.
#[derive(Clone)]
struct Slot {
    least: Write,
    node: Node,
}

/// How the key of `write` orders against `key`.
fn order(write: &Write, key: &[u8]) -> Ordering {
    (**write.key).cmp(key)
}

/// `slots` around the child whose keys `key` lies among: the last that starts at or before it, or
/// the first where none does.
fn around<'slots>(
    slots: &'slots [Slot],
    key: &[u8],
) -> (&'slots [Slot], &'slots Slot, &'slots [Slot]) {
    let starting = slots.partition_point(|slot| order(&slot.least, key).is_le());
    let (before, from) = slots
        .split_at_checked(starting.saturating_sub(1))
        .expect("a partition point lies within its slots");
    let (slot, after) = from.split_first().expect("`nodes` makes every node of one item or more");
    (before, slot, after)
}

/// The first of `rows`, rows of `changes`, whose key is at or after that of `write`.
fn rows_before(changes: &Changes, rows: &Range<u32>, write: &Write) -> u32 {
    let (mut low, mut high) = (rows.start, rows.end);
    // Bound: each comparison shrinks the row range until its ends meet.
    while low < high {
        let middle = low.midpoint(high);
        if order(write, changes.storage_key(middle)).is_gt() {
            low = middle + 1;
        } else {
            high = middle;
        }
    }
    low
}

/// Pushes onto `output` the nodes of at most [`WIDTH`] of `items`, as even as they can be.
fn nodes<T>(
    items: Vec<T>,
    least: fn(&T) -> &Write,
    node: fn(Arc<[T]>) -> Node,
    output: &mut Vec<Slot>,
) {
    let total = items.len();
    let pieces = total.div_ceil(WIDTH);
    let mut rest = items.into_iter();
    for piece in 0..pieces {
        let size = total / pieces + usize::from(piece < total % pieces);
        let taken = rest.by_ref().take(size).collect();
        output.push(
            slot(taken, least, node).expect("as many pieces as items or fewer leave none empty"),
        );
    }
}

/// The node of `items` under its least write, or none where there are no items.
fn slot<T>(items: Arc<[T]>, least: fn(&T) -> &Write, node: fn(Arc<[T]>) -> Node) -> Option<Slot> {
    Some(Slot { least: least(items.first()?).clone(), node: node(items) })
}

/// Pushes the leaves of `writes` onto `output`.
fn leaves(writes: Vec<Write>, output: &mut Vec<Slot>) {
    nodes(writes, |write| write, Node::Leaf, output);
}

/// Pushes the nodes above `slots` onto `output`.
fn inner(slots: Vec<Slot>, output: &mut Vec<Slot>) {
    nodes(slots, |slot| &slot.least, Node::Inner, output);
}

/// The one node above `slots`, or none where there are no slots.
fn rooted(mut slots: Vec<Slot>) -> Option<Node> {
    // Bound: each level groups up to WIDTH slots until only the root remains.
    while slots.len() > 1 {
        let mut above = Vec::with_capacity(slots.len().div_ceil(WIDTH));
        inner(slots, &mut above);
        slots = above;
    }
    slots.pop().map(|slot| slot.node)
}

/// One block's rows on their way into its parent's map.
struct Insertion<'changes> {
    number: NonZeroU32,
    changes: &'changes Changes,
    /// The place each row's key was written before, so far, in row order, which is the order of
    /// the rows' keys.
    links: Vec<Option<Place>>,
}

impl Insertion<'_> {
    /// The trie at `root` with `rows` put in. Without rows it is the same trie.
    fn trie(&mut self, root: Option<&Node>, rows: Range<u32>) -> Option<Node> {
        if rows.is_empty() {
            return root.cloned();
        }
        let mut slots = Vec::new();
        match root {
            Some(node) => self.put(node, rows, ROOT, &mut slots),
            None => self.merge(&[], rows, &mut slots),
        }
        rooted(slots)
    }

    /// Pushes onto `output` the nodes that take the place of `node` once `rows`, whose keys lie
    /// among its own, are put into it.
    fn put(&mut self, node: &Node, mut rows: Range<u32>, depth: Depth, output: &mut Vec<Slot>) {
        let mut rest = match node {
            Node::Leaf(writes) => return self.merge(writes, rows, output),
            Node::Inner(slots) => &**slots,
        };
        let below = depth.descend().expect("`MAX_LEVELS` levels take 2^64 insertions");
        let mut above = Vec::with_capacity(rest.len() + 1);
        // Bound: each child takes its run of rows until none remain.
        while !rows.is_empty() {
            let (before, slot, after) = around(rest, self.changes.storage_key(rows.start));
            above.extend_from_slice(before);
            let end = match after.first() {
                Some(next) => rows_before(self.changes, &rows, &next.least),
                None => rows.end,
            };
            self.put(&slot.node, rows.start..end, below, &mut above);
            rows.start = end;
            rest = after;
        }
        above.extend_from_slice(rest);
        inner(above, output);
    }

    /// Pushes onto `output` the leaves of `writes` and `rows`, each row in the place of the previous
    /// write of its key.
    fn merge(&mut self, writes: &[Write], rows: Range<u32>, output: &mut Vec<Slot>) {
        let mut merged = Vec::with_capacity(writes.len() + rows.len());
        let mut rest = writes;
        for item in rows {
            let name = self.changes.storage_key(item);
            let found = rest.binary_search_by(|write| order(write, name));
            let (Ok(at) | Err(at)) = found;
            let (before, from) =
                rest.split_at_checked(at).expect("a search ends within what it searched");
            merged.extend_from_slice(before);
            let (key, link) = if found.is_ok() {
                let (previous, after) =
                    from.split_first().expect("a found write follows the writes before it");
                rest = after;
                (Arc::clone(&previous.key), Some(previous.place))
            } else {
                rest = from;
                (Arc::new(Box::from(name)), None)
            };
            merged.push(Write { key, place: Place { number: self.number, item } });
            self.links.push(link);
        }
        merged.extend_from_slice(rest);
        leaves(merged, output);
    }
}

/// What a sweep makes of one node.
#[derive(Clone)]
enum Swept {
    /// The node holds no write to drop and stays as it is.
    Kept,
    /// The node of the writes it keeps, or none where it keeps none.
    Left(Option<Slot>),
}

/// The nodes of one drain's maps brought to one base, each swept once: every map that shares a
/// node shares what takes its place.
struct Sweep {
    base: u32,
    /// What takes the place of each swept node, by the node's address. The blocks being drained
    /// hold those nodes, so no address names two of them.
    swept: HashMap<usize, Swept, FixedState>,
    /// What is left of each run that the base cuts, by the run's address, likewise.
    cut: HashMap<usize, Run, FixedState>,
}

impl Sweep {
    /// The sweep that drops every write at or below `base`.
    fn new(base: u32) -> Self {
        Self {
            base,
            swept: HashMap::with_hasher(FixedState::default()),
            cut: HashMap::with_hasher(FixedState::default()),
        }
    }

    /// `run` without its first `below` blocks, those at or below the base: one run for every path
    /// that shares `run`.
    fn cut(&mut self, run: &Run, below: usize) -> Run {
        if below == 0 {
            return Arc::clone(run);
        }
        let address = run.as_ptr().addr();
        if let Some(cut) = self.cut.get(&address) {
            return Arc::clone(cut);
        }
        let cut: Run = run.iter().skip(below).cloned().collect();
        let _ = self.cut.insert(address, Arc::clone(&cut));
        cut
    }

    /// The trie at `root` without the writes at or below the base.
    fn trie(&mut self, root: &Node) -> Option<Node> {
        match self.node(root, ROOT) {
            Swept::Kept => Some(root.clone()),
            Swept::Left(slot) => slot.map(|slot| slot.node),
        }
    }

    /// What takes the place of `node`.
    fn node(&mut self, node: &Node, depth: Depth) -> Swept {
        if let Some(swept) = self.swept.get(&node.address()) {
            return swept.clone();
        }
        let swept = match node {
            Node::Leaf(writes) => self.kept_leaf(writes),
            Node::Inner(slots) => {
                let levels = depth.descend().expect("`MAX_LEVELS` levels take 2^64 insertions");
                let mut below = Vec::with_capacity(slots.len());
                for slot in &**slots {
                    below.push(self.node(&slot.node, levels));
                }
                Self::kept_inner(slots, below)
            }
        };
        let _ = self.swept.insert(node.address(), swept.clone());
        swept
    }

    /// Whether a drain to the base keeps `write`.
    fn keeps(&self, write: &Write) -> bool {
        write.place.number() > self.base
    }

    /// What takes the place of the leaf of `writes`.
    fn kept_leaf(&self, writes: &[Write]) -> Swept {
        if writes.iter().all(|write| self.keeps(write)) {
            return Swept::Kept;
        }
        let kept = writes.iter().filter(|write| self.keeps(write)).cloned().collect();
        Swept::Left(slot(kept, |write| write, Node::Leaf))
    }

    /// What takes the place of the inner node of `slots`, `below` being what takes the place of
    /// each child.
    fn kept_inner(slots: &[Slot], below: Vec<Swept>) -> Swept {
        if below.iter().all(|swept| matches!(swept, Swept::Kept)) {
            return Swept::Kept;
        }
        // reason: the caller pushed one item to `below` for each slot of `slots`.
        let left = slots
            .iter()
            .zip(below)
            .filter_map(|(slot, swept)| match swept {
                Swept::Kept => Some(slot.clone()),
                Swept::Left(left) => left,
            })
            .collect();
        Swept::Left(slot(left, |slot| &slot.least, Node::Inner))
    }
}

/// The items of `rows` in their payload.
fn items(rows: &StorageRows<'_>) -> Range<u32> {
    let first = rows.item(0);
    let count = u32::try_from(rows.len()).expect("`Changes` numbers its rows in 32 bits");
    first..first + count
}

/// The newest write of every key that a branch wrote above its base. Each trie has its own root,
/// so ordering two keys never asks which trie they are of.
#[derive(Clone, Default)]
struct Map {
    main: Option<Node>,
    /// The child tries with a write, in the order of their storage keys.
    children: Arc<[(Arc<[u8]>, Node)]>,
}

impl Map {
    /// This map with the rows of `changes`, the changes of a child at `number`, and where each
    /// row's key was written before. The deletions that remove a child trie are ordinary rows.
    fn with(&self, number: NonZeroU32, changes: &Changes) -> (Self, Box<[Option<Place>]>) {
        let rows = generation::storage_indices(changes).len();
        let mut insertion = Insertion { number, changes, links: Vec::with_capacity(rows) };
        let main = insertion.trie(self.main.as_ref(), items(&changes.main()));
        let children = if changes.children_len() == 0 {
            Arc::clone(&self.children)
        } else {
            self.children_with(&mut insertion)
        };
        (Self { main, children }, insertion.links.into_boxed_slice())
    }

    /// The child tries with the child rows of the block of `insertion`.
    fn children_with(&self, insertion: &mut Insertion<'_>) -> Arc<[(Arc<[u8]>, Node)]> {
        let changes = insertion.changes;
        let mut children = Vec::with_capacity(self.children.len() + changes.children_len());
        let mut held = self.children.iter().peekable();
        for (name, written) in changes.children() {
            // Bound: take held children until a name reaches this one or none remain.
            while let Some(before) = held.next_if(|(other, _)| **other < *name) {
                children.push(before.clone());
            }
            let (name, root) = match held.next_if(|(other, _)| **other == *name) {
                Some((shared, root)) => (Arc::clone(shared), Some(root)),
                None => (Arc::from(name), None),
            };
            if let Some(node) = insertion.trie(root, items(&written)) {
                children.push((name, node));
            }
        }
        children.extend(held.cloned());
        Arc::from(children)
    }

    /// This map at the base of `sweep`.
    fn swept(&self, sweep: &mut Sweep) -> Self {
        let main = self.main.as_ref().and_then(|root| sweep.trie(root));
        if self.children.is_empty() {
            return Self { main, children: Arc::clone(&self.children) };
        }
        let mut children = Vec::with_capacity(self.children.len());
        for (name, root) in &*self.children {
            if let Some(node) = sweep.trie(root) {
                children.push((Arc::clone(name), node));
            }
        }
        Self { main, children: Arc::from(children) }
    }

    /// The root of `trie`, or none where the branch wrote nothing in it.
    fn root(&self, trie: Trie<'_>) -> Option<&Node> {
        match trie {
            Trie::Main => self.main.as_ref(),
            Trie::Child(name) => {
                let at = self.children.binary_search_by(|(child, _)| (**child).cmp(name)).ok()?;
                self.children.get(at).map(|(_, root)| root)
            }
        }
    }

    /// The newest write of `key` in `trie`, a deletion included, found by one descent.
    fn get(&self, trie: Trie<'_>, key: &[u8]) -> Option<&Write> {
        let mut node = self.root(trie)?;
        // Bound: descend one level at a time until the leaf search returns a match or none.
        loop {
            match node {
                Node::Leaf(writes) => {
                    let at = writes.binary_search_by(|write| order(write, key)).ok()?;
                    return writes.get(at);
                }
                Node::Inner(slots) => {
                    let (_, slot, _) = around(slots, key);
                    node = &slot.node;
                }
            }
        }
    }

    /// A position at the first write of `trie` within the start bound `from`.
    fn cursor(&self, trie: Trie<'_>, from: &Bound<&[u8]>) -> Cursor {
        let (key, last_before): (&[u8], _) = match *from {
            Bound::Included(key) => (key, Ordering::Less),
            Bound::Excluded(key) => (key, Ordering::Equal),
            Bound::Unbounded => (&[], Ordering::Less),
        };
        let mut cursor = Cursor { path: Vec::new(), leaf: None };
        let Some(root) = self.root(trie) else { return cursor };
        cursor.path.reserve_exact(usize::from(MAX_LEVELS));
        let mut node = root.clone();
        // Bound: each step descends one level toward the leaf containing the search position.
        let writes = loop {
            match node {
                Node::Leaf(writes) => break writes,
                Node::Inner(slots) => {
                    let (before, slot, _) = around(&slots, key);
                    let at = before.len();
                    node = slot.node.clone();
                    cursor.path.push(Step { slots, at });
                }
            }
        };
        let at = writes.partition_point(|write| order(write, key) <= last_before);
        cursor.enter(writes, at);
        cursor
    }
}

/// An inner node on a cursor's path and the position of the child the path takes.
struct Step {
    slots: Arc<[Slot]>,
    at: usize,
}

const _: () = assert!(size_of::<Step>() == 24, "a cursor step occupies twenty-four bytes");

/// A position among the writes of one trie. It owns the nodes on its path, so it stays where it
/// is for as long as its holder keeps it.
pub(crate) struct Cursor {
    /// The inner nodes from the root down, at most [`MAX_LEVELS`].
    path: Vec<Step>,
    /// The leaf and the position in it, or none past the trie's last write.
    leaf: Option<(Arc<[Write]>, usize)>,
}

impl Cursor {
    /// The most bytes a cursor allocates.
    pub(crate) fn bytes() -> usize {
        usize::from(MAX_LEVELS) * size_of::<Step>()
    }

    /// The key at the position and its newest held write, a deletion included, or none past the
    /// trie's last.
    pub(crate) fn write(&self) -> Option<(&[u8], Place)> {
        let (writes, at) = self.leaf.as_ref()?;
        writes.get(*at).map(|write| (&**write.key, write.place))
    }

    /// Moves to the next key. Past the last key it stays there.
    pub(crate) fn advance(&mut self) {
        if let Some((writes, at)) = self.leaf.take() {
            self.enter(writes, at + 1);
        }
    }

    /// Stands at `at` in `writes`, or at the first write of the next leaf where that is past its
    /// last.
    fn enter(&mut self, writes: Arc<[Write]>, at: usize) {
        self.leaf = if at < writes.len() { Some((writes, at)) } else { self.next_leaf() };
    }

    /// The leaf after the path's and its first position, with the path moved to it.
    fn next_leaf(&mut self) -> Option<(Arc<[Write]>, usize)> {
        // Bound: pop exhausted ancestors until a sibling supplies a leaf or the path ends.
        while let Some(step) = self.path.last_mut() {
            step.at += 1;
            let Some(next) = step.slots.get(step.at) else {
                let _ = self.path.pop();
                continue;
            };
            let mut node = next.node.clone();
            // Bound: follow the first child down one level at a time to a leaf.
            loop {
                match node {
                    Node::Leaf(writes) => return Some((writes, 0)),
                    Node::Inner(slots) => {
                        let first = slots.first().expect("`nodes` makes no empty node");
                        node = first.node.clone();
                        self.path.push(Step { slots, at: 0 });
                    }
                }
            }
        }
        None
    }
}

/// A held block's changes and, for each of its storage rows, where its key was written before.
struct Payload {
    at: Arc<block::Key>,
    changes: Arc<Changes>,
    links: Box<[Option<Place>]>,
}

/// Consecutive blocks of a branch.
type Run = Arc<[Arc<Payload>]>;

/// A drained block and the blocks above it on one branch, in runs. The first run starts above the
/// base and each other run at a multiple of [`limits::SEGMENT_BLOCKS`], where a generation starts.
/// A child shares every run but its parent's last.
#[derive(Clone)]
struct Path {
    base: Arc<block::Key>,
    runs: Arc<[Run]>,
}

impl Path {
    /// The block at `number`, or none where the path holds no block of that height.
    fn get(&self, number: u32) -> Option<&Arc<Payload>> {
        let (first, segment) = (self.base.number + 1, number / limits::SEGMENT_BLOCKS);
        let passed = segment.checked_sub(first / limits::SEGMENT_BLOCKS)?;
        let start = first.max(segment * limits::SEGMENT_BLOCKS);
        let run = self.runs.get(crate::state::widen(passed))?;
        run.get(crate::state::widen(number.checked_sub(start)?))
    }

    /// The last block, or the base where the path holds no block.
    fn last(&self) -> &Arc<block::Key> {
        match self.runs.last().and_then(|run| run.last()) {
            Some(block) => &block.at,
            None => &self.base,
        }
    }

    /// This path and `block`, the one above its last.
    fn with(&self, block: Arc<Payload>) -> Self {
        let above = self.last().number + 1;
        assert_eq!(block.at.number, above, "a child lies one block above its parent");
        let starts_run = block.at.number.is_multiple_of(limits::SEGMENT_BLOCKS);
        let mut runs = Vec::with_capacity(self.runs.len() + 1);
        runs.extend_from_slice(&self.runs);
        match runs.last_mut() {
            Some(last) if !starts_run => *last = last.iter().cloned().chain([block]).collect(),
            Some(_) | None => runs.push(Arc::from([block])),
        }
        Self { base: Arc::clone(&self.base), runs: Arc::from(runs) }
    }

    /// This path over `base`, a block of it below its last, whose drain `sweep` is.
    fn over(&self, base: &Arc<block::Key>, sweep: &mut Sweep) -> Self {
        let (first, above) = (self.base.number + 1, base.number + 1);
        let segment = above / limits::SEGMENT_BLOCKS;
        let start = first.max(segment * limits::SEGMENT_BLOCKS);
        let left = self.runs.get(crate::state::widen(segment - first / limits::SEGMENT_BLOCKS)..);
        let Some([cut, rest @ ..]) = left else {
            unreachable!("a path keeps the run of the block above a base below its last");
        };
        let mut runs = Vec::with_capacity(rest.len() + 1);
        runs.push(sweep.cut(cut, crate::state::widen(above - start)));
        runs.extend_from_slice(rest);
        Self { base: Arc::clone(base), runs: Arc::from(runs) }
    }

    /// The newest block through `through` of both this path and `other`, or the base, which both
    /// start from.
    fn newest_shared(&self, other: &Self, through: u32) -> &Arc<block::Key> {
        let mut newest = &self.base;
        for number in self.base.number + 1..=through {
            match (self.get(number), other.get(number)) {
                (Some(own), Some(shared)) if own.at == shared.at => newest = &own.at,
                (_, _) => break,
            }
        }
        newest
    }
}

/// The held part of the state after one block: what its branch wrote above its base, the newest
/// block of the branch that has drained. The part of a base itself is empty.
pub(crate) struct Branch {
    path: Path,
    map: Map,
    /// The tries of the state after the branch's block, where the store keeps them: from the
    /// drained block up.
    head: Option<Head>,
}

impl Branch {
    /// The held part of the state after `at`, which has drained.
    pub(crate) fn drained(at: Arc<block::Key>, head: Option<Head>) -> Self {
        Self { path: Path { base: at, runs: Arc::from([]) }, map: Map::default(), head }
    }

    /// The tries of the state after this part's block, where the store keeps them.
    pub(crate) const fn head(&self) -> Option<&Head> {
        self.head.as_ref()
    }

    /// The held part of the state after `hash`, a child of this part's block that wrote `changes`.
    pub(crate) fn child(&self, hash: &H256, changes: &Arc<Changes>, head: Option<Head>) -> Self {
        let number = NonZeroU32::new(changes.number()).expect("block 0 is no block's child");
        let (map, links) = self.map.with(number, changes);
        let at = Arc::new(block::Key { number: number.get(), hash: hash.0 });
        let payload = Payload { at, changes: Arc::clone(changes), links };
        Self { path: self.path.with(Arc::new(payload)), map, head }
    }

    /// The block whose state lies beneath this part.
    pub(crate) fn base(&self) -> &block::Key {
        &self.path.base
    }

    /// The changes that `place`, a place of this branch, is in.
    pub(crate) fn changes(&self, place: Place) -> &Arc<Changes> {
        &self.payload(place).changes
    }

    /// The newest held write of `key` in `trie`, a deletion included, or none where the base's
    /// files answer.
    pub(crate) fn get(&self, trie: Trie<'_>, key: &[u8]) -> Option<Place> {
        self.map.get(trie, key).map(|write| write.place)
    }

    /// The writes of one key from `newest`, a place of this branch, back to block `first`, newest
    /// first. The base's files hold every earlier one.
    pub(crate) fn history(&self, newest: Place, first: u32) -> impl Iterator<Item = Place> {
        core::iter::successors(Some(newest), |place| self.previous(*place))
            .take_while(move |place| place.number() >= first)
    }

    /// Whether this part wrote any key of `trie`.
    pub(crate) fn wrote(&self, trie: Trie<'_>) -> bool {
        self.map.root(trie).is_some()
    }

    /// A walk of the keys of `trie` that this part wrote, from the start bound `from`.
    pub(crate) fn cursor(&self, trie: Trie<'_>, from: &Bound<&[u8]>) -> Cursor {
        self.map.cursor(trie, from)
    }

    /// The payload that `place`, a place of this branch, is in.
    fn payload(&self, place: Place) -> &Payload {
        self.path
            .get(place.number())
            .expect("`child` and `drain` keep a payload for every height a branch's reads return")
    }

    /// The write of the same key before `place`, a place of this branch, or none where the base's
    /// files hold every earlier one.
    fn previous(&self, place: Place) -> Option<Place> {
        let row = usize::try_from(place.item).expect("a pointer holds at least 32 bits");
        let link = self.payload(place).links.get(row);
        let link = link.expect("`child` makes one link for each storage row");
        link.filter(|previous| previous.number() > self.path.base.number)
    }
}

/// Held blocks by height, then hash.
type ByBlock = RedBlackTreeMapSync<Arc<block::Key>, Arc<Branch>>;

/// The held blocks over one drained block. Nothing in it changes: each operation makes another.
#[derive(Clone)]
pub(crate) struct HeldBlocks {
    base: Arc<Branch>,
    /// The blocks that descend from the base, each over it.
    tree: ByBlock,
    /// The blocks a drain displaced, each over the newest block of its branch that has drained.
    displaced: ByBlock,
}

impl HeldBlocks {
    /// No block over `base`, whose state's tries are `head` where the store keeps them.
    pub(crate) fn new(base: &block::Key, head: Option<Head>) -> Self {
        let (tree, displaced) = (ByBlock::new_sync(), ByBlock::new_sync());
        let base = Arc::new(Branch::drained(Arc::new(*base), head));
        Self { base, tree, displaced }
    }

    /// A capture that owns only the existing drained branch.
    pub(crate) fn only_base(&self) -> Self {
        Self {
            base: Arc::clone(&self.base),
            tree: ByBlock::new_sync(),
            displaced: ByBlock::new_sync(),
        }
    }

    /// The drained block beneath every block of the tree.
    pub(crate) fn base(&self) -> &block::Key {
        self.base.base()
    }

    /// The held part of the state after `at`, or none where no held block and not the base is
    /// `at`.
    pub(crate) fn branch(&self, at: &block::Key) -> Option<&Arc<Branch>> {
        match self.extendable(at) {
            Some(branch) => Some(branch),
            None => self.displaced.get(at),
        }
    }

    /// The held part of the state after a drained block: nothing.
    pub(crate) const fn drained(&self) -> &Arc<Branch> {
        &self.base
    }

    /// The held part of the state after the block at `number`, above the base, on the branch of
    /// `head`, a block of the tree.
    pub(crate) fn ancestor(&self, head: &block::Key, number: u32) -> &Arc<Branch> {
        let branch = self.tree.get(head).expect("the finalized head above the base is held");
        let block = branch.path.get(number).expect("a block through the head is on its path");
        self.tree.get(&block.at).expect("the tree holds every block on the path of one it holds")
    }

    /// These blocks and the child `hash` of the block `parent`, which wrote `changes`, or none
    /// where the parent is neither the base nor a block of the tree: a stored row may name a
    /// parent that reopening does not hold. The height of `changes` is the child's, and the parent
    /// is looked up one below it.
    pub(crate) fn commit(
        &self,
        parent: &H256,
        hash: &H256,
        changes: &Arc<Changes>,
        head: Head,
    ) -> Option<Self> {
        let number = changes.number().checked_sub(1).expect("block 0 is no block's child");
        let branch = self.extendable(&block::Key { number, hash: parent.0 })?;
        let child = Arc::new(branch.child(hash, changes, Some(head)));
        let at = Arc::clone(child.path.last());
        Some(Self {
            base: Arc::clone(&self.base),
            tree: self.tree.insert(at, child),
            displaced: self.displaced.clone(),
        })
    }

    /// These blocks once the branch of `head`, the base or a block of the tree, has drained
    /// through its block at `through`. That block is the base afterwards, and every other block
    /// is brought to the newest drained block of its own branch.
    pub(crate) fn drain(&self, head: &block::Key, through: u32) -> Self {
        let branch =
            self.extendable(head).expect("a drain follows the base or a block of the tree");
        let drained = if through == branch.path.base.number {
            &branch.path.base
        } else {
            &branch.path.get(through).expect("a drain ends between the base and the head").at
        };
        let mut sweeps = BTreeMap::new();
        let (mut tree, mut displaced) = (ByBlock::new_sync(), self.displaced.clone());
        for (at, held) in &self.tree {
            let base = held.path.newest_shared(&branch.path, through);
            if base == at {
                continue;
            }
            let moved = if *base == held.path.base {
                Arc::clone(held)
            } else {
                let sweep = match sweeps.entry(base) {
                    Entry::Occupied(made) => made.into_mut(),
                    Entry::Vacant(first) => first.insert(Sweep::new(base.number)),
                };
                let path = held.path.over(base, sweep);
                Arc::new(Branch { path, map: held.map.swept(sweep), head: held.head.clone() })
            };
            let blocks = if base == drained { &mut tree } else { &mut displaced };
            blocks.insert_mut(Arc::clone(at), moved);
        }
        let tries = self.extendable(drained).and_then(|extended| extended.head.clone());
        let base = Arc::new(Branch::drained(Arc::clone(drained), tries));
        Self { base, tree, displaced }
    }

    /// These blocks without `at`. No other block needs it.
    pub(crate) fn without(&self, at: &block::Key) -> Self {
        Self {
            base: Arc::clone(&self.base),
            tree: self.tree.remove(at),
            displaced: self.displaced.remove(at),
        }
    }

    /// The part of the base or of a block that descends from it.
    fn extendable(&self, at: &block::Key) -> Option<&Arc<Branch>> {
        if at == self.base() { Some(&self.base) } else { self.tree.get(at) }
    }
}

#[cfg(test)]
pub(crate) mod tests;
