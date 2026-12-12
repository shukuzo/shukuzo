//! Held blocks against a record of what each block wrote, which reads no held block.

use std::collections::BTreeSet;

use sp_storage::StateVersion;

use super::*;

/// A key of the main trie, or of the named child's.
type Name = (Option<Vec<u8>>, Vec<u8>);
type Writes = BTreeMap<Name, Option<Vec<u8>>>;
/// A block that wrote a key and the value it wrote, or none where it deleted the key.
type Version<'value> = (u32, Option<&'value [u8]>);
/// A row as `Changes` takes one: its key and its value, or none where the key is deleted.
type Pair = (Vec<u8>, Option<Vec<u8>>);

const CHILDREN: [&[u8]; 3] =
    [b":child_storage:default:a", b":child_storage:default:ab", b":child_storage:default:b"];
const GENESIS: block::Key = block::Key { number: 0, hash: [0; 32] };

/// No block over a drained block at `number`.
pub(crate) fn over(number: u32) -> HeldBlocks {
    HeldBlocks::new(&block::Key { number, hash: [0; 32] }, None)
}

/// The held blocks of a publication that has drained through `number` and whose finalized head is
/// `head`: each finalized block above it, with its changes where `written` has them. They are one
/// generation's blocks, at most a segment.
pub(crate) fn undrained(
    number: u32,
    head: Option<&crate::store::CommittedHead>,
    written: &[Arc<Changes>],
) -> HeldBlocks {
    let mut held = over(number);
    let Some((head, hash)) = head.map(|head| (head.number(), head.hash())) else { return held };
    assert!(head.saturating_sub(number) <= SEGMENT_BLOCKS, "{number} to {head} is no generation");
    let mut parent = H256::zero();
    for above in number + 1..=head {
        let hash = if above == head { hash } else { H256::from_low_u64_be(u64::from(above)) };
        let changes = match written.iter().find(|changes| changes.number() == above) {
            Some(changes) => Arc::clone(changes),
            None => changes(above, &Writes::new()),
        };
        held = held.commit(&parent, &hash, &changes, Head::default()).unwrap();
        parent = hash;
    }
    held
}

impl HeldBlocks {
    /// Every held block but the base.
    pub(crate) fn blocks(&self) -> BTreeSet<block::Key> {
        self.tree.keys().chain(self.displaced.keys()).map(|at| **at).collect()
    }
}

/// A generator whose runs repeat.
struct Random(u32);

impl Random {
    fn below(&mut self, bound: usize) -> usize {
        self.0 ^= self.0 << 13_u32;
        self.0 ^= self.0 >> 17_u32;
        self.0 ^= self.0 << 5_u32;
        usize::try_from(self.0).unwrap() % bound
    }
}

fn changes(number: u32, writes: &Writes) -> Arc<Changes> {
    let mut main = Vec::new();
    let mut children: Vec<(Vec<u8>, Vec<Pair>)> = Vec::new();
    for ((child, key), value) in writes {
        let row = (key.clone(), value.clone());
        match (child, children.last_mut()) {
            (None, _) => main.push(row),
            (Some(name), Some((last, rows))) if last == name => rows.push(row),
            (Some(name), _) => children.push((name.clone(), vec![row])),
        }
    }
    Arc::new(Changes::new(number, StateVersion::V1, main, children, Vec::new()).unwrap())
}

/// Every block ever made, with its parent and what it wrote, and every block that has drained.
#[derive(Clone)]
struct Record {
    made: BTreeMap<block::Key, (block::Key, Writes)>,
    drained: BTreeSet<block::Key>,
}

impl Record {
    fn new() -> Self {
        Self { made: BTreeMap::new(), drained: BTreeSet::from([GENESIS]) }
    }

    /// Checks every read of `branch`, the part of `at`, for `names`: each key's writes from the
    /// newest back to the base, and walks of each trie.
    fn check_reads(
        &self,
        at: &block::Key,
        branch: &Branch,
        names: &BTreeSet<Name>,
        random: &mut Random,
    ) {
        let mut written: BTreeMap<&Name, Vec<Version<'_>>> = BTreeMap::new();
        let path = self.path(at);
        for block in path.iter().rev().filter(|block| block.number > branch.base().number) {
            for (name, value) in &self.made[block].1 {
                let versions = written.entry(name).or_insert(Vec::new());
                versions.push((block.number, value.as_deref()));
            }
        }
        let span = usize::try_from(at.number - branch.base().number).unwrap() + 2;
        for name in names {
            let first = branch.base().number + u32::try_from(random.below(span)).unwrap();
            let newest = branch.get(Trie::of(name.0.as_deref()), &name.1);
            assert_eq!(newest.map(Place::number), written.get(name).map(|all| all[0].0));
            let found = newest.into_iter().flat_map(|newest| branch.history(newest, first));
            let found = found.map(|place| {
                let changes = branch.changes(place);
                assert_eq!(changes.number(), place.number());
                assert_eq!(changes.storage_key(place.item()), name.1);
                (place.number(), changes.storage_row(place.item()).1)
            });
            let wanted = match written.get(name) {
                Some(versions) => versions.as_slice(),
                None => &[],
            };
            let wanted = wanted.iter().copied();
            assert!(found.eq(wanted.filter(|(number, _)| *number >= first)));
        }
        let newest: Vec<_> = written.iter().map(|(name, all)| (*name, all[0].0)).collect();
        for child in [None, Some(CHILDREN[0]), Some(CHILDREN[1]), Some(CHILDREN[2])] {
            check_walks(branch, child, &newest, names, random);
        }
    }

    /// The blocks above the genesis block up to `at`.
    fn path(&self, at: &block::Key) -> Vec<block::Key> {
        let mut path = vec![*at];
        while let Some((parent, _)) = self.made.get(path.last().unwrap()) {
            path.push(*parent);
        }
        assert_eq!(path.pop(), Some(GENESIS));
        path.reverse();
        path
    }

    /// `held` with a child of `parent` that wrote `writes`, recorded here.
    fn commit(
        &mut self,
        held: &HeldBlocks,
        parent: &block::Key,
        writes: &Writes,
    ) -> (HeldBlocks, block::Key) {
        let hash = sp_core::hashing::blake2_256(&self.made.len().to_le_bytes());
        let at = block::Key { number: parent.number + 1, hash };
        let next = held
            .commit(&H256(parent.hash), &H256(hash), &changes(at.number, writes), Head::default())
            .unwrap();
        assert!(self.made.insert(at, (*parent, writes.clone())).is_none());
        (next, at)
    }

    /// `held` drained through the block at `through` on the branch of `head`, recorded here.
    fn drain(&mut self, held: &HeldBlocks, head: &block::Key, through: u32) -> HeldBlocks {
        let path = self.path(head);
        self.drained.extend(path.into_iter().filter(|at| at.number <= through));
        held.drain(head, through)
    }

    /// The newest block of the branch of `at` that has drained.
    fn base(&self, at: &block::Key) -> block::Key {
        let path = self.path(at);
        path.into_iter().rev().find(|block| self.drained.contains(block)).unwrap_or(GENESIS)
    }

    /// Checks that `held` holds each block over the base of its branch, with exactly the newest
    /// writer of every key above that base in its map.
    fn check(&self, held: &HeldBlocks) {
        assert!(held.base.path.runs.is_empty() && written(&held.base.map).is_empty());
        assert!(held.tree.values().all(|branch| branch.base() == held.base()));
        assert!(held.displaced.values().all(|branch| branch.base() != held.base()));
        for (at, branch) in held.tree.iter().chain(held.displaced.iter()) {
            assert_eq!(*branch.base(), self.base(at), "the base of {at:?}");
            let path = self.path(at);
            let above: Vec<_> =
                path.into_iter().filter(|block| block.number > branch.base().number).collect();
            assert_eq!(blocks_of(&branch.path), above);
            let mut newest = BTreeMap::new();
            for block in &above {
                for name in self.made[block].1.keys() {
                    let _ = newest.insert(name.clone(), block.number);
                }
            }
            assert_eq!(written(&branch.map), newest, "the map of {at:?}");
        }
    }
}

/// Checks walks of one trie of `branch` from a random key against `newest`, each name the branch
/// wrote and its newest writer's height, in order.
fn check_walks(
    branch: &Branch,
    child: Option<&[u8]>,
    newest: &[(&Name, u32)],
    names: &BTreeSet<Name>,
    random: &mut Random,
) {
    let from = &names.iter().nth(random.below(names.len())).unwrap().1;
    for start in [Bound::Unbounded, Bound::Included(&**from), Bound::Excluded(&**from)] {
        let mut cursor = branch.cursor(Trie::of(child), &start);
        for (name, number) in newest.iter().filter(|(name, _)| {
            name.0.as_deref() == child
                && match start {
                    Bound::Unbounded => true,
                    Bound::Included(first) => name.1.as_slice() >= first,
                    Bound::Excluded(last) => name.1.as_slice() > last,
                }
        }) {
            let (key, place) = cursor.write().unwrap();
            assert_eq!((key, place.number()), (name.1.as_slice(), *number));
            cursor.advance();
        }
        assert!(cursor.write().is_none());
        cursor.advance();
        assert!(cursor.write().is_none());
    }
}

/// The blocks of `path`. Its runs follow one another, and every one but the first starts at a
/// multiple of [`SEGMENT_BLOCKS`].
fn blocks_of(path: &Path) -> Vec<block::Key> {
    let mut blocks: Vec<block::Key> = Vec::new();
    for (at, run) in path.runs.iter().enumerate() {
        let first = run.first().unwrap().at.number;
        assert!(at == 0 || first % SEGMENT_BLOCKS == 0);
        for payload in &**run {
            let below = blocks.last().unwrap_or(&*path.base).number;
            assert_eq!(payload.at.number, below + 1);
            assert!(Arc::ptr_eq(path.get(payload.at.number).unwrap(), payload));
            blocks.push(*payload.at);
        }
    }
    blocks
}

/// Each key of `map` and its writer's height. Every trie is in key order, its leaves lie at one
/// depth, its nodes hold one to [`WIDTH`] items, and each slot's least write is the first below.
fn written(map: &Map) -> BTreeMap<Name, u32> {
    fn visit(node: &Node, child: Option<&[u8]>, found: &mut Vec<(Name, u32)>) -> usize {
        match node {
            Node::Leaf(writes) => {
                assert!((1..=WIDTH).contains(&writes.len()));
                for write in &**writes {
                    let name = (child.map(Vec::from), Vec::from(&**write.key));
                    found.push((name, write.place.number()));
                }
                1
            }
            Node::Inner(slots) => {
                assert!((1..=WIDTH).contains(&slots.len()));
                let mut depths = BTreeSet::new();
                for slot in &**slots {
                    let first = found.len();
                    let _ = depths.insert(visit(&slot.node, child, found));
                    assert_eq!(found[first].0.1, **slot.least.key);
                }
                assert_eq!(depths.len(), 1);
                depths.into_iter().next().unwrap() + 1
            }
        }
    }
    assert!(map.children.is_sorted_by(|(left, _), (right, _)| left < right));
    let mut found = Vec::new();
    if let Some(root) = &map.main {
        let _ = visit(root, None, &mut found);
    }
    for (name, root) in &*map.children {
        let _ = visit(root, Some(name.as_ref()), &mut found);
    }
    assert!(found.is_sorted_by(|(left, _), (right, _)| left < right));
    found.into_iter().collect()
}

/// A name among short keys, keys that extend another, keys past a one-byte compact length and
/// the empty key, in the main trie or a child's.
fn name(random: &mut Random) -> Name {
    let child = CHILDREN.get(random.below(6)).map(|name| Vec::from(*name));
    let byte = u8::try_from(random.below(240)).unwrap();
    let key = match byte % 4 {
        0 if byte == 0 => Vec::new(),
        0 => vec![byte],
        1 => vec![byte - 1, 7],
        2 => [vec![0x50; 70], vec![byte]].concat(),
        _ => vec![byte / 8, byte],
    };
    (child, key)
}

/// What a block writes: nothing, or up to sixty values and deletions.
fn writes(random: &mut Random) -> Writes {
    let count = if random.below(8) == 0 { 0 } else { random.below(60) };
    let mut made = Writes::new();
    for _ in 0..count {
        let value = if random.below(3) == 0 { None } else { Some(vec![1; 3]) };
        let _ = made.insert(name(random), value);
    }
    made
}

fn one_of(blocks: &ByBlock, random: &mut Random) -> Option<block::Key> {
    if blocks.size() == 0 {
        None
    } else {
        blocks.keys().nth(random.below(blocks.size())).map(|at| **at)
    }
}

/// The keys from `first` up to `end` in the main trie.
fn main(first: u16, end: u16) -> Writes {
    (first..end).map(|key| ((None, Vec::from(key.to_be_bytes())), Some(vec![1]))).collect()
}

/// Commits, drains and blocks that leave, in any order, leave what the record says, and what
/// they were made from as it was.
fn recorded(seed: u32) {
    let mut random = Random(seed);
    let mut record = Record::new();
    let mut names: BTreeSet<Name> =
        core::iter::repeat_with(|| name(&mut random)).take(120).collect();
    let mut held = HeldBlocks::new(&GENESIS, None);
    let mut earlier = Vec::new();
    let (mut drains, mut displaced) = (0, 0);
    for _ in 0..160_u32 {
        let base = *held.base();
        let some = one_of(&held.tree, &mut random).unwrap_or(base);
        let tip = held.tree.keys().next_back().map(|at| **at).unwrap_or(base);
        held = match random.below(10) {
            0 => {
                let above = usize::try_from(some.number - held.base().number).unwrap();
                let through = held.base().number + u32::try_from(random.below(above + 1)).unwrap();
                drains += u32::from(through != held.base().number);
                record.drain(&held, &some, through)
            }
            1 => held.without(&one_of(&held.tree, &mut random).unwrap_or(GENESIS)),
            2 => held.without(&one_of(&held.displaced, &mut random).unwrap_or(GENESIS)),
            kind => {
                let parent = if kind < 5 { some } else { tip };
                let made = writes(&mut random);
                names.extend(made.keys().cloned());
                record.commit(&held, &parent, &made).0
            }
        };
        displaced = displaced.max(held.displaced.size());
        record.check(&held);
        if random.below(6) == 0 {
            earlier.push((held.clone(), record.clone()));
        }
        for (at, branch) in held.tree.iter().chain(held.displaced.iter()) {
            record.check_reads(at, branch, &names, &mut random);
        }
    }
    assert!(drains > 4 && displaced > 1, "{drains} drains, {displaced} displaced");
    for (older, then) in &earlier {
        then.check(older);
        for (at, branch) in older.tree.iter().chain(older.displaced.iter()) {
            then.check_reads(at, branch, &names, &mut random);
        }
    }
}

#[test]
fn every_value_holds_the_newest_writers_above_each_base() {
    for seed in [0x2545_F491, 0x9E37_79B9, 0x0BAD_CAFE, 0x1234_5678] {
        recorded(seed);
    }
}

/// Only the base and the blocks over it are extended.
#[test]
fn commit_refuses_a_parent_it_does_not_extend() {
    let mut record = Record::new();
    let (held, shared) = record.commit(&HeldBlocks::new(&GENESIS, None), &GENESIS, &main(0, 2));
    let (held, kept) = record.commit(&held, &shared, &main(0, 2));
    let (held, fork) = record.commit(&held, &shared, &main(1, 3));
    let held = record.drain(&held, &kept, kept.number);
    record.check(&held);
    let child = |parent: &block::Key, number| {
        held.commit(
            &H256(parent.hash),
            &H256([9; 32]),
            &changes(number, &main(0, 1)),
            Head::default(),
        )
    };
    assert!(child(&kept, 3).is_some());
    assert!(child(&kept, 4).is_none(), "the parent lies one block below the changes");
    assert!(child(&fork, 3).is_none(), "a displaced block is not extended");
    assert!(child(&shared, 2).is_none(), "a block below the base is not extended");
}

#[test]
#[should_panic(expected = "block 0 is no block's child")]
fn block_0_is_no_child() {
    let held = HeldBlocks::new(&GENESIS, None);
    let _ = held.commit(&H256::zero(), &H256([9; 32]), &changes(0, &main(0, 1)), Head::default());
}

/// A block whose branch left below the new base keeps its own writes over the block its branch
/// left, and later drains leave its value as it was.
#[test]
fn a_displaced_block_keeps_the_base_of_its_branch() {
    let mut record = Record::new();
    let (held, shared) = record.commit(&HeldBlocks::new(&GENESIS, None), &GENESIS, &main(0, 40));
    let (held, kept) = record.commit(&held, &shared, &main(0, 10));
    let (held, fork) = record.commit(&held, &shared, &main(5, 15));
    let (held, above) = record.commit(&held, &fork, &main(20, 25));
    let (held, next) = record.commit(&held, &kept, &main(0, 3));
    let first = record.drain(&held, &next, kept.number);
    record.check(&first);
    let displaced = first.displaced.get(&above).unwrap();
    assert_eq!(*displaced.base(), shared);
    assert_eq!(written(&displaced.map).len(), 15);
    let second = record.drain(&first, &next, next.number);
    record.check(&second);
    assert!(Arc::ptr_eq(displaced, second.displaced.get(&above).unwrap()));
    assert!(second.without(&fork).displaced.get(&above).is_some());
}

/// A drain sweeps a node that several maps share once, so they share what takes its place, and
/// keeps every node it drops nothing from.
#[test]
fn a_drain_keeps_what_maps_share() {
    let mut record = Record::new();
    let (held, first) = record.commit(&HeldBlocks::new(&GENESIS, None), &GENESIS, &main(0, 4000));
    let (held, second) = record.commit(&held, &first, &main(10, 4000));
    let (held, third) = record.commit(&held, &second, &Writes::new());
    let (held, fourth) = record.commit(&held, &third, &main(7, 8));
    let root =
        |blocks: &HeldBlocks, at| blocks.tree.get(at).unwrap().map.main.as_ref().unwrap().address();
    let nodes = |blocks: &HeldBlocks, at| {
        let mut found = BTreeSet::new();
        let mut rest = vec![blocks.tree.get(at).unwrap().map.main.clone().unwrap()];
        while let Some(node) = rest.pop() {
            let _ = found.insert(node.address());
            if let Node::Inner(slots) = node {
                rest.extend(slots.iter().map(|slot| slot.node.clone()));
            }
        }
        found
    };
    let drained = record.drain(&held, &fourth, first.number);
    record.check(&drained);
    assert_eq!(root(&drained, &second), root(&drained, &third));
    let (before, after) = (nodes(&held, &second), nodes(&drained, &second));
    assert!(after.difference(&before).count() <= 4, "only the path to the ten writes is made");
    let path = nodes(&drained, &fourth);
    assert!(path.difference(&after).count() <= 4, "the fourth map shares all but its path");
    let same = record.drain(&drained, &fourth, first.number);
    assert_eq!(root(&same, &fourth), root(&drained, &fourth));
}

/// One drain through three segments leaves every held block, its base, its path and its map as
/// draining them one segment at a time does, forks that leave in each of them included.
#[test]
fn one_drain_equals_successive_drains() {
    let mut random = Random(0x0BAD_F00D);
    let mut record = Record::new();
    let mut names = BTreeSet::new();
    let mut held = HeldBlocks::new(&GENESIS, None);
    let mut commit = |parent: &block::Key| {
        let made = writes(&mut random);
        names.extend(made.keys().cloned());
        let (next, at) = record.commit(&held, parent, &made);
        held = next;
        at
    };
    let mut chain = vec![GENESIS];
    for _ in 0..100_u32 {
        let at = commit(chain.last().unwrap());
        chain.push(at);
    }
    for (from, length) in [(29, 5), (60, 6), (90, 8), (97, 2)] {
        let mut parent = chain[from];
        for _ in 0..length {
            parent = commit(&parent);
        }
    }
    let tip = chain[100];
    let mut successive = held.clone();
    for end in [31, 63, 95] {
        successive = record.drain(&successive, &tip, end);
    }
    let once = held.drain(&tip, 95);
    record.check(&once);
    record.check(&successive);
    assert!(once.tree.keys().eq(successive.tree.keys()));
    assert!(once.displaced.keys().eq(successive.displaced.keys()));
    assert_eq!(once.displaced.size(), 5 + 6 + 8);
    for at in once.blocks() {
        let (one, each) = (once.branch(&at).unwrap(), successive.branch(&at).unwrap());
        assert_eq!(one.base(), each.base());
        assert_eq!(blocks_of(&one.path), blocks_of(&each.path));
        assert_eq!(written(&one.map), written(&each.map));
        record.check_reads(&at, one, &names, &mut Random(at.number));
        record.check_reads(&at, each, &names, &mut Random(at.number));
    }
}

/// A path finds the block at every height above its base and at no other. A child shares every
/// run but its parent's last, and a drain cuts the run its base lies in once for all paths.
#[test]
fn a_path_finds_its_blocks_across_runs_and_drains() {
    let mut record = Record::new();
    let mut held = HeldBlocks::new(&GENESIS, None);
    let mut chain = vec![GENESIS];
    for _ in 0..100_u32 {
        let (next, at) = record.commit(&held, chain.last().unwrap(), &main(0, 1));
        held = next;
        chain.push(at);
    }
    let (parent, tip) = (chain[99], chain[100]);
    let path = |blocks: &HeldBlocks, at| blocks.tree.get(at).unwrap().path.clone();
    let shares =
        |left: &Path, right: &Path, run: usize| Arc::ptr_eq(&left.runs[run], &right.runs[run]);
    let (above, below) = (path(&held, &tip), path(&held, &parent));
    assert_eq!(above.runs.len(), 4);
    assert!((0..3).all(|run| shares(&above, &below, run)) && !shares(&above, &below, 3));
    for through in [10, 33, 70] {
        held = record.drain(&held, &tip, through);
        record.check(&held);
        for end in [&parent, &tip] {
            let found = path(&held, end);
            // reason: `chain` holds the block at each height from 0, and no block is at 101.
            for (number, block) in (0..).zip(&chain).chain([(101, &tip)]) {
                let wanted = through < number && number <= end.number;
                let there = found.get(number).map(|payload| *payload.at);
                assert_eq!(there, if wanted { Some(*block) } else { None });
                if wanted {
                    let held_part = held.branch(block).unwrap();
                    assert!(Arc::ptr_eq(held.ancestor(end, number), held_part));
                }
            }
        }
        assert!(shares(&path(&held, &parent), &path(&held, &tip), 0));
    }
}

/// A removed and recreated key keeps each of its writes until they drain, and a link made before
/// a drain ends at the base after it.
#[test]
fn a_removed_key_keeps_its_history_above_the_base() {
    let at = |key: u8| (Some(Vec::from(CHILDREN[0])), vec![key]);
    let mut record = Record::new();
    let names = BTreeSet::from([at(1), at(2)]);
    let mut held = HeldBlocks::new(&GENESIS, None);
    let mut chain = vec![GENESIS];
    for writes in [
        Writes::from([(at(1), Some(vec![1]))]),
        Writes::from([(at(1), None), (at(2), None)]),
        Writes::from([(at(1), Some(vec![3]))]),
        Writes::from([(at(1), None)]),
        Writes::from([(at(1), Some(vec![5]))]),
    ] {
        let (next, block) = record.commit(&held, chain.last().unwrap(), &writes);
        held = next;
        chain.push(block);
    }
    let tip = chain[5];
    let heights = |blocks: &HeldBlocks| {
        let branch = blocks.branch(&tip).unwrap();
        let newest = branch.get(Trie::Child(CHILDREN[0]), &[1]).unwrap();
        branch.history(newest, 0).map(Place::number).collect::<Vec<_>>()
    };
    assert_eq!(heights(&held), [5, 4, 3, 2, 1]);
    for (block, branch) in &held.tree {
        record.check_reads(block, branch, &names, &mut Random(7));
    }
    let held = record.drain(&held, &tip, 3);
    record.check(&held);
    assert_eq!(heights(&held), [5, 4]);
}

/// A payload goes with the last value that holds its block, no sooner and no later.
#[test]
fn a_drained_payload_goes_with_the_last_value_that_held_it() {
    let mut record = Record::new();
    let (one, first) = record.commit(&HeldBlocks::new(&GENESIS, None), &GENESIS, &main(0, 100));
    let (two, second) = record.commit(&one, &first, &main(0, 50));
    drop(one);
    let branch = two.branch(&second).unwrap();
    let place = branch.get(Trie::Main, &99_u16.to_be_bytes()).unwrap();
    let gone = Arc::downgrade(branch.changes(place));
    let drained = record.drain(&two, &second, first.number);
    let reader = two.clone();
    drop(two);
    assert!(gone.upgrade().is_some(), "a reader of the older value keeps it");
    drop(reader);
    assert!(gone.upgrade().is_none());
    assert!(drained.branch(&second).unwrap().get(Trie::Main, &99_u16.to_be_bytes()).is_none());
}
