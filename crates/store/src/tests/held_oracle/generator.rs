//! Deterministic chain-history generator and failure minimizer for held-block
//! verification.
//!
//! Random choices come from Sebastiano Vigna's `SplitMix64` algorithm seeded
//! with a constant `u64`, so every failure replays identically.

use core::fmt::Write as _;
use std::collections::{BTreeMap, BTreeSet};

use sp_storage::StateVersion;

use crate::tests::held_oracle::comparison;
use crate::tests::held_oracle::model::{BlockOp, ChildEntries, KeyValueList};

const GOLDEN_GAMMA: u64 = 0x9E37_79B9_7F4A_7C15;
const MIX_FIRST: u64 = 0xBF58_476D_1CE4_E5B9;
const MIX_SECOND: u64 = 0x94D0_49BB_1331_11EB;
const SHIFT_FIRST: u32 = 30;
const SHIFT_SECOND: u32 = 27;
const SHIFT_LAST: u32 = 31;
const MAX_MINIMIZE_ATTEMPTS: usize = 64;

/// Deterministic pseudorandom number generator (`SplitMix64`).
#[derive(Debug, Clone)]
pub(crate) struct SplitMix64 {
    state: u64,
}

impl SplitMix64 {
    pub(crate) const fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    pub(crate) const fn draw(&mut self) -> u64 {
        self.state = self.state.wrapping_add(GOLDEN_GAMMA);
        let mut mixed = self.state;
        mixed = (mixed ^ (mixed >> SHIFT_FIRST)).wrapping_mul(MIX_FIRST);
        mixed = (mixed ^ (mixed >> SHIFT_SECOND)).wrapping_mul(MIX_SECOND);
        mixed ^ (mixed >> SHIFT_LAST)
    }

    pub(crate) fn range(&mut self, bound: usize) -> usize {
        if bound <= 1 {
            return 0;
        }
        usize::try_from(self.draw() % u64::try_from(bound).unwrap()).unwrap()
    }

    pub(crate) fn choose<'items, T>(&mut self, items: &'items [T]) -> Option<&'items T> {
        if items.is_empty() {
            return None;
        }
        let index = self.range(items.len());
        items.get(index)
    }
}

/// Logical block identifier within a generated [`History`] (`0` is bootstrap).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct BlockId(pub usize);

/// Named child tries exercised by generated histories.
pub(crate) const CHILD_NAMES: [&[u8]; 4] = [b"alpha", b"beta", b"gamma", b"delta"];

/// Child trie that no block ever populates, used to check absent-child queries.
pub(crate) const ABSENT_CHILD: &[u8] = b"never";

/// One step of a generated chain history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Step {
    Import { id: BlockId, parent: BlockId, ops: Vec<BlockOp>, version: StateVersion, is_best: bool },
    Finalize { target: BlockId },
    Drain { all: bool },
    Close,
    Pin { block: BlockId },
    Unpin { block: BlockId },
    HoldState { block: BlockId },
    ReleaseHeldStates,
    Reopen,
    Check { full: bool },
}

/// Complete reproducible history starting from an initial bootstrap state.
#[derive(Debug, Clone)]
pub(crate) struct History {
    pub seed: u64,
    pub blocks_per_file: u32,
    pub initial_main: KeyValueList,
    pub initial_children: ChildEntries,
    pub steps: Vec<Step>,
}

/// Workload profile controlling the shape of a generated history.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Shape {
    /// Rich fork tree with competing branches, empty blocks, hot rewrites,
    /// deletions/re-insertions, child tries, prefix removals, drains, pins,
    /// displaced forks, held states, and reopen.
    RandomTree { blocks_per_file: u32, steps: usize },
    /// Deep held-block workload up to 512 held blocks with competing forks,
    /// multi-hundred finality jumps, partial drains, and reopen.
    DeepHeld,
    /// Focused pinned displaced fork trees across finality, drains, unpins,
    /// held states, and reopen.
    PinnedDisplacement,
    /// Focused child trie creation, partial/full kills, recreations, and
    /// limited/unlimited prefix removals across all held layers.
    ChildAndPrefix,
    /// Focused zero-row, one-row, tombstone-only, and upper-bounded range
    /// edge cases across drained, finalized-held, and unfinalized layers.
    BoundaryRanges,
}

/// Key universe covering short keys, exact 32-byte keys, shared 32-byte
/// prefixes, hot keys, and `0xFF`-prefixed boundary keys.
pub(crate) struct KeyUniverse {
    pub main_short: Vec<Vec<u8>>,
    pub main_prefix_a: Vec<Vec<u8>>,
    pub main_prefix_b: Vec<Vec<u8>>,
    pub main_hot: Vec<Vec<u8>>,
    pub main_max_prefix: Vec<Vec<u8>>,
    pub main_prefixes: Vec<Vec<u8>>,
    pub child_keys: Vec<Vec<u8>>,
    pub child_prefixes: Vec<Vec<u8>>,
}

impl KeyUniverse {
    pub(crate) fn standard() -> Self {
        let mut main_short = Vec::new();
        for tag in 0_u8..12 {
            main_short.push(vec![0x10, tag]);
            if tag % 3 == 0 {
                main_short.push(vec![0x10, tag, 0x01]);
            }
        }
        main_short.push(vec![0x30; 31]);

        let mut main_prefix_a = Vec::new();
        for index in 0_u8..12 {
            let mut key = vec![0x50; 32];
            key.extend_from_slice(&[0x00, index]);
            main_prefix_a.push(key);
        }

        let mut main_prefix_b = Vec::new();
        for index in 0_u8..10 {
            let mut key = vec![0x51; 32];
            if index % 2 == 0 {
                key.extend_from_slice(&[index; 32]);
            } else {
                key.extend_from_slice(&[index; 52]);
            }
            main_prefix_b.push(key);
        }

        let mut main_hot = Vec::new();
        for index in 0_u8..8 {
            let mut key = vec![0x60; 32];
            key.extend_from_slice(&[0xAA, index]);
            main_hot.push(key);
        }

        let mut main_max_prefix = vec![vec![0xFF; 32]];
        for index in 0_u8..4 {
            let mut key = vec![0xFF; 32];
            key.push(index);
            main_max_prefix.push(key);
        }

        let main_prefixes = vec![
            vec![0x10],
            vec![0x50; 32],
            vec![0x51; 32],
            vec![0x60; 32],
            vec![0xFF; 32],
            vec![0x77; 32],
        ];

        let mut child_keys = Vec::new();
        for group in 0_u8..3 {
            for index in 0_u8..6 {
                child_keys.push(vec![0x20 + group, index]);
            }
        }
        for index in 0_u8..4 {
            let mut key = vec![0x44; 47];
            key.push(index);
            child_keys.push(key);
        }
        let child_prefixes = vec![vec![0x20], vec![0x21], vec![0x22], vec![0x44; 47]];

        Self {
            main_short,
            main_prefix_a,
            main_prefix_b,
            main_hot,
            main_max_prefix,
            main_prefixes,
            child_keys,
            child_prefixes,
        }
    }

    fn all_main(&self) -> Vec<Vec<u8>> {
        let mut keys = Vec::new();
        keys.extend(self.main_short.iter().cloned());
        keys.extend(self.main_prefix_a.iter().cloned());
        keys.extend(self.main_prefix_b.iter().cloned());
        keys.extend(self.main_hot.iter().cloned());
        keys.extend(self.main_max_prefix.iter().cloned());
        keys
    }
}

/// Generates a valid, deterministic [`History`] for `(seed, shape)`.
pub(crate) fn generate(seed: u64, shape: Shape) -> History {
    match shape {
        Shape::RandomTree { blocks_per_file, steps } => {
            generate_random_tree(seed, blocks_per_file, steps)
        }
        Shape::DeepHeld => generate_deep_held(seed),
        Shape::PinnedDisplacement => generate_pinned_displacement(seed),
        Shape::ChildAndPrefix => generate_child_and_prefix(seed),
        Shape::BoundaryRanges => generate_boundary_ranges(seed),
    }
}

/// Logical tracker used by the generator so every emitted step obeys Store
/// lifecycle preconditions (valid parents, non-empty finality routes, etc.).
struct TreeTracker {
    parent: BTreeMap<BlockId, BlockId>,
    height: BTreeMap<BlockId, u32>,
    finalized_head: BlockId,
    canonical: BTreeSet<BlockId>,
    active_unfinalized: Vec<BlockId>,
    pins: BTreeMap<BlockId, usize>,
    displaced: BTreeSet<BlockId>,
    next_id: usize,
    undrained_blocks: usize,
    held_states: usize,
}

impl TreeTracker {
    fn new() -> Self {
        let genesis = BlockId(0);
        Self {
            parent: BTreeMap::new(),
            height: BTreeMap::from([(genesis, 0)]),
            finalized_head: genesis,
            canonical: BTreeSet::from([genesis]),
            active_unfinalized: Vec::new(),
            pins: BTreeMap::new(),
            displaced: BTreeSet::new(),
            next_id: 1,
            undrained_blocks: 0,
            held_states: 0,
        }
    }

    fn alloc_child(&mut self, parent: BlockId) -> BlockId {
        let id = BlockId(self.next_id);
        self.next_id += 1;
        let parent_height = self.height[&parent];
        let _ = self.parent.insert(id, parent);
        let _ = self.height.insert(id, parent_height + 1);
        self.active_unfinalized.push(id);
        id
    }

    fn route_from_finalized(&self, target: BlockId) -> Vec<BlockId> {
        let mut route = Vec::new();
        let mut cursor = target;
        while cursor != self.finalized_head {
            route.push(cursor);
            cursor = self.parent[&cursor];
        }
        route.reverse();
        route
    }

    fn is_ancestor(&self, ancestor: BlockId, descendant: BlockId) -> bool {
        let mut cursor = descendant;
        loop {
            if cursor == ancestor {
                return true;
            }
            match self.parent.get(&cursor) {
                Some(&parent) => cursor = parent,
                None => return false,
            }
        }
    }

    fn apply_finalize(&mut self, target: BlockId) {
        let route = self.route_from_finalized(target);
        self.undrained_blocks += route.len();
        for block in &route {
            let _ = self.canonical.insert(*block);
        }
        self.finalized_head = target;
        let previous = core::mem::take(&mut self.active_unfinalized);
        let mut displaced_candidates = Vec::new();
        for block in previous {
            if self.canonical.contains(&block) {
                continue;
            }
            if self.is_ancestor(target, block) {
                self.active_unfinalized.push(block);
            } else {
                displaced_candidates.push(block);
            }
        }
        displaced_candidates.sort_by_key(|block| core::cmp::Reverse(self.height[block]));
        for block in displaced_candidates {
            let pinned = self.pins.get(&block).copied().unwrap_or(0) > 0;
            let has_displaced_child =
                self.displaced.iter().any(|child| self.parent.get(child) == Some(&block));
            if pinned || has_displaced_child {
                let _ = self.displaced.insert(block);
            }
        }
    }

    fn apply_pin(&mut self, block: BlockId) {
        *self.pins.entry(block).or_insert(0) += 1;
    }

    fn apply_unpin(&mut self, block: BlockId) {
        if let Some(count) = self.pins.get_mut(&block) {
            if *count <= 1 {
                let _ = self.pins.remove(&block);
            } else {
                *count -= 1;
            }
        }
        let mut current = block;
        while self.displaced.contains(&current) {
            let pinned = self.pins.get(&current).copied().unwrap_or(0) > 0;
            let has_displaced_child =
                self.displaced.iter().any(|child| self.parent.get(child) == Some(&current));
            if pinned || has_displaced_child {
                break;
            }
            let _ = self.displaced.remove(&current);
            match self.parent.get(&current) {
                Some(&parent) => current = parent,
                None => break,
            }
        }
    }

    fn apply_reopen(&mut self) {
        self.pins.clear();
        self.displaced.clear();
        self.held_states = 0;
    }

    fn readable_blocks(&self) -> Vec<BlockId> {
        let mut blocks: Vec<BlockId> = self.canonical.iter().copied().collect();
        blocks.extend(self.active_unfinalized.iter().copied());
        blocks.extend(self.displaced.iter().copied());
        blocks.sort();
        blocks.dedup();
        blocks
    }

    fn extendible_parents(&self) -> Vec<BlockId> {
        let mut parents = vec![self.finalized_head];
        parents.extend(self.active_unfinalized.iter().copied());
        parents
    }
}

fn draw_value(rng: &mut SplitMix64, tag: u8) -> Vec<u8> {
    match rng.range(10) {
        0 => Vec::new(),
        1..=5 => {
            let len = 1 + rng.range(32);
            make_bytes(len, tag, rng)
        }
        6..=8 => {
            let len = 33 + rng.range(96);
            make_bytes(len, tag, rng)
        }
        _ => make_bytes(1100, tag, rng),
    }
}

fn make_bytes(len: usize, tag: u8, rng: &mut SplitMix64) -> Vec<u8> {
    let salt = (rng.draw() & 0xFF) as u8;
    let mut bytes = Vec::with_capacity(len);
    for index in 0..len {
        bytes.push(tag.wrapping_add(salt).wrapping_add((index & 0xFF) as u8));
    }
    bytes
}

fn draw_block_ops(
    rng: &mut SplitMix64,
    universe: &KeyUniverse,
    all_main: &[Vec<u8>],
    step_tag: u8,
) -> Vec<BlockOp> {
    // About 15% of blocks change nothing.
    if rng.range(7) == 0 {
        return Vec::new();
    }
    let mut ops = Vec::new();
    // Prefix removals and child kills run first in the block on distinct targets.
    if rng.range(5) == 0 {
        let prefix = rng.choose(&universe.main_prefixes).unwrap().clone();
        let limit = match rng.range(5) {
            0 => None,
            1 => Some(0),
            2 => Some(1),
            3 => Some(2),
            _ => Some(4),
        };
        ops.push(BlockOp::ClearMainPrefix { prefix, limit });
    }
    for &child in &CHILD_NAMES {
        match rng.range(12) {
            0 => {
                let limit = match rng.range(4) {
                    0 => None,
                    1 => Some(0),
                    2 => Some(2),
                    _ => Some(4),
                };
                ops.push(BlockOp::KillChild { child: child.to_vec(), limit });
            }
            1 => {
                let prefix = rng.choose(&universe.child_prefixes).unwrap().clone();
                let limit = match rng.range(3) {
                    0 => None,
                    1 => Some(1),
                    _ => Some(3),
                };
                ops.push(BlockOp::ClearChildPrefix { child: child.to_vec(), prefix, limit });
            }
            _ => {}
        }
    }

    // Main point writes and deletions (heavily exercising hot keys).
    let main_count = 1 + rng.range(8);
    for _ in 0..main_count {
        let key = if rng.range(3) == 0 {
            rng.choose(&universe.main_hot).unwrap().clone()
        } else {
            rng.choose(all_main).unwrap().clone()
        };
        if rng.range(4) == 0 {
            ops.push(BlockOp::DeleteMain { key });
        } else {
            ops.push(BlockOp::SetMain { key, value: draw_value(rng, step_tag) });
        }
    }

    // Child point writes and deletions (including recreating a just-killed child).
    let child_count = rng.range(6);
    for _ in 0..child_count {
        let child = rng.choose(&CHILD_NAMES).unwrap().to_vec();
        let key = rng.choose(&universe.child_keys).unwrap().clone();
        if rng.range(4) == 0 {
            ops.push(BlockOp::DeleteChild { child, key });
        } else {
            ops.push(BlockOp::SetChild { child, key, value: draw_value(rng, step_tag) });
        }
    }
    ops
}

fn initial_bootstrap(rng: &mut SplitMix64, universe: &KeyUniverse) -> (KeyValueList, ChildEntries) {
    let mut main = Vec::new();
    for (index, key) in universe.all_main().into_iter().enumerate() {
        if index % 2 == 0 {
            main.push((key, draw_value(rng, (index & 0xFF) as u8)));
        }
    }
    let mut children = Vec::new();
    for (child_index, &child_name) in CHILD_NAMES.iter().take(2).enumerate() {
        let mut entries = Vec::new();
        for (key_index, key) in universe.child_keys.iter().enumerate() {
            if (key_index + child_index) % 2 == 0 {
                entries.push((
                    key.clone(),
                    draw_value(rng, ((child_index * 31 + key_index) & 0xFF) as u8),
                ));
            }
        }
        children.push((child_name.to_vec(), entries));
    }
    (main, children)
}

fn generate_random_tree(seed: u64, blocks_per_file: u32, step_budget: usize) -> History {
    let mut rng = SplitMix64::new(seed);
    let universe = KeyUniverse::standard();
    let all_main = universe.all_main();
    let (initial_main, initial_children) = initial_bootstrap(&mut rng, &universe);
    let mut tracker = TreeTracker::new();
    let mut steps = Vec::new();

    for index in 0..step_budget {
        let roll = rng.range(100);
        if roll < 52 || tracker.active_unfinalized.is_empty() {
            let parents = tracker.extendible_parents();
            let parent = if parents.len() > 1 && rng.range(3) == 0 {
                // Deliberately fork from finalized head or an older branch node.
                parents[rng.range(parents.len())]
            } else {
                *parents.last().unwrap()
            };
            let id = tracker.alloc_child(parent);
            let ops = draw_block_ops(&mut rng, &universe, &all_main, (index & 0xFF) as u8);
            let is_best = rng.range(3) != 0;
            steps.push(Step::Import { id, parent, ops, version: StateVersion::V1, is_best });
        } else if roll < 64 && !tracker.active_unfinalized.is_empty() {
            // Advance finality by 1 block or by a whole branch tip.
            let target = if rng.range(2) == 0 {
                let first_children: Vec<BlockId> = tracker
                    .active_unfinalized
                    .iter()
                    .copied()
                    .filter(|block| tracker.parent.get(block) == Some(&tracker.finalized_head))
                    .collect();
                *rng.choose(&first_children).unwrap()
            } else {
                *rng.choose(&tracker.active_unfinalized).unwrap()
            };
            tracker.apply_finalize(target);
            steps.push(Step::Finalize { target });
        } else if roll < 73 && tracker.undrained_blocks > 0 {
            let all = rng.range(2) == 0;
            if all {
                tracker.undrained_blocks = 0;
            } else {
                tracker.undrained_blocks = tracker.undrained_blocks.saturating_sub(1);
            }
            steps.push(Step::Drain { all });
        } else if roll < 79 {
            let readable = tracker.readable_blocks();
            if let Some(&block) = rng.choose(&readable) {
                tracker.apply_pin(block);
                steps.push(Step::Pin { block });
            }
        } else if roll < 84 && !tracker.pins.is_empty() {
            let pinned: Vec<BlockId> = tracker.pins.keys().copied().collect();
            let block = *rng.choose(&pinned).unwrap();
            tracker.apply_unpin(block);
            steps.push(Step::Unpin { block });
        } else if roll < 89 && tracker.held_states < 4 {
            let readable = tracker.readable_blocks();
            if let Some(&block) = rng.choose(&readable) {
                tracker.held_states += 1;
                steps.push(Step::HoldState { block });
            }
        } else if roll < 92 && tracker.held_states > 0 {
            tracker.held_states = 0;
            steps.push(Step::ReleaseHeldStates);
        } else if roll < 96 {
            tracker.apply_reopen();
            steps.push(Step::Reopen);
        } else {
            steps.push(Step::Close);
        }

        if index % 9 == 8 {
            steps.push(Step::Check { full: true });
        }
    }
    steps.push(Step::Check { full: true });

    History { seed, blocks_per_file, initial_main, initial_children, steps }
}

fn generate_deep_held(seed: u64) -> History {
    let mut rng = SplitMix64::new(seed);
    let universe = KeyUniverse::standard();
    let all_main = universe.all_main();
    let (initial_main, initial_children) = initial_bootstrap(&mut rng, &universe);
    let mut tracker = TreeTracker::new();
    let mut steps = Vec::new();

    // Build a 512-block main branch with side forks of differing lengths,
    // empty blocks, hot-key rewrites, deletions, re-insertions, child tries,
    // and prefix removals.
    let mut main_tip = BlockId(0);
    let mut fork_tips: Vec<BlockId> = Vec::new();
    let mut finalize_160 = BlockId(0);

    for depth in 1_usize..=512 {
        let id = tracker.alloc_child(main_tip);
        let ops = if depth % 17 == 0 {
            Vec::new()
        } else {
            let mut ops = Vec::new();
            // Prefix removal every 64 blocks.
            if depth % 64 == 0 {
                let prefix =
                    universe.main_prefixes[depth / 64 % universe.main_prefixes.len()].clone();
                let limit = if depth % 128 == 0 { None } else { Some(2) };
                ops.push(BlockOp::ClearMainPrefix { prefix, limit });
            }
            // Rewrite hot keys every block to accumulate hundreds of versions.
            let hot_key = universe.main_hot[depth % universe.main_hot.len()].clone();
            if depth % 19 == 0 {
                ops.push(BlockOp::DeleteMain { key: hot_key });
            } else {
                ops.push(BlockOp::SetMain {
                    key: hot_key,
                    value: draw_value(&mut rng, (depth & 0xFF) as u8),
                });
            }
            // Touch one additional main key.
            let extra = all_main[(depth * 7) % all_main.len()].clone();
            if depth % 11 == 0 {
                ops.push(BlockOp::DeleteMain { key: extra });
            } else {
                ops.push(BlockOp::SetMain {
                    key: extra,
                    value: draw_value(&mut rng, ((depth ^ 0x5A) & 0xFF) as u8),
                });
            }
            // Touch a child trie periodically, including full kill and recreate.
            if depth % 23 == 0 {
                let child = CHILD_NAMES[(depth / 23) % CHILD_NAMES.len()].to_vec();
                ops.push(BlockOp::KillChild { child: child.clone(), limit: None });
                if depth % 46 == 0 {
                    ops.push(BlockOp::SetChild {
                        child,
                        key: universe.child_keys[depth % universe.child_keys.len()].clone(),
                        value: draw_value(&mut rng, (depth & 0xFF) as u8),
                    });
                }
            } else if depth % 5 == 0 {
                let child = CHILD_NAMES[depth % CHILD_NAMES.len()].to_vec();
                let key = universe.child_keys[(depth * 3) % universe.child_keys.len()].clone();
                if depth % 15 == 0 {
                    ops.push(BlockOp::DeleteChild { child, key });
                } else {
                    ops.push(BlockOp::SetChild {
                        child,
                        key,
                        value: draw_value(&mut rng, (depth & 0xFF) as u8),
                    });
                }
            }
            ops
        };
        steps.push(Step::Import {
            id,
            parent: main_tip,
            ops,
            version: StateVersion::V1,
            is_best: true,
        });
        main_tip = id;

        if depth == 160 {
            finalize_160 = id;
        }
        // Create competing forks at heights 1, 32, 128, 256.
        if matches!(depth, 1 | 32 | 128 | 256) {
            let fork_base = tracker.parent[&main_tip];
            let mut fork_parent = fork_base;
            let fork_len = match depth {
                1 => 3,
                32 => 5,
                128 => 2,
                _ => 4,
            };
            for fork_step in 0..fork_len {
                let fork_id = tracker.alloc_child(fork_parent);
                let ops = draw_block_ops(
                    &mut rng,
                    &universe,
                    &all_main,
                    ((depth + fork_step + 100) & 0xFF) as u8,
                );
                steps.push(Step::Import {
                    id: fork_id,
                    parent: fork_parent,
                    ops,
                    version: StateVersion::V1,
                    is_best: false,
                });
                fork_parent = fork_id;
            }
            fork_tips.push(fork_parent);
        }
        if matches!(depth, 1 | 32 | 128 | 512) {
            steps.push(Step::Check { full: false });
        }
    }

    // Pin the first fork tip so it becomes a pinned displaced branch when finality
    // advances by 160 blocks in one shot (producing 5 finalized generations + 352
    // unfinalized blocks = 512 held blocks).
    let pinned_fork = fork_tips[0];
    tracker.apply_pin(pinned_fork);
    steps.push(Step::Pin { block: pinned_fork });
    steps.push(Step::HoldState { block: main_tip });
    tracker.held_states += 1;

    tracker.apply_finalize(finalize_160);
    steps.push(Step::Finalize { target: finalize_160 });
    steps.push(Step::Check { full: false });

    // Drain two generations, leaving 3 frozen generations + 352 unfinalized blocks.
    steps.push(Step::Drain { all: false });
    steps.push(Step::Drain { all: false });
    steps.push(Step::Check { full: false });

    // Unpin the displaced fork; remaining finalized + unfinalized blocks stay exact.
    tracker.apply_unpin(pinned_fork);
    steps.push(Step::Unpin { block: pinned_fork });
    steps.push(Step::Check { full: false });

    // Drain down to at most one frozen generation so finality admission accepts
    // the next multi-hundred-block jump without blocking on a background drainer.
    steps.push(Step::Drain { all: false });
    steps.push(Step::Drain { all: false });
    steps.push(Step::Check { full: false });

    // Advance finality by 352 blocks in a single shot (11 frozen generations).
    tracker.apply_finalize(main_tip);
    steps.push(Step::Finalize { target: main_tip });
    steps.push(Step::Check { full: false });

    // Reopen while finalized generations are still undrained, then drain all and verify.
    tracker.apply_reopen();
    steps.push(Step::Reopen);
    steps.push(Step::Check { full: false });
    steps.push(Step::Drain { all: true });
    steps.push(Step::Check { full: false });

    History { seed, blocks_per_file: 4096, initial_main, initial_children, steps }
}

fn generate_pinned_displacement(seed: u64) -> History {
    let mut rng = SplitMix64::new(seed);
    let universe = KeyUniverse::standard();
    let all_main = universe.all_main();
    let (initial_main, initial_children) = initial_bootstrap(&mut rng, &universe);
    let mut tracker = TreeTracker::new();
    let mut steps = Vec::new();

    // Common unfinalized trunk of 3 blocks.
    let mut trunk = BlockId(0);
    for step in 0_u8..3 {
        let id = tracker.alloc_child(trunk);
        let ops = draw_block_ops(&mut rng, &universe, &all_main, step);
        steps.push(Step::Import {
            id,
            parent: trunk,
            ops,
            version: StateVersion::V1,
            is_best: true,
        });
        trunk = id;
    }

    // Three competing branches from `trunk` of lengths 6, 4, and 1.
    let mut canonical_tip = trunk;
    for step in 0_u8..6 {
        let id = tracker.alloc_child(canonical_tip);
        let ops = if step == 2 {
            Vec::new()
        } else {
            draw_block_ops(&mut rng, &universe, &all_main, 20 + step)
        };
        steps.push(Step::Import {
            id,
            parent: canonical_tip,
            ops,
            version: StateVersion::V1,
            is_best: true,
        });
        canonical_tip = id;
    }

    let mut fork_a_nodes = Vec::new();
    let mut fork_a = trunk;
    for step in 0_u8..4 {
        let id = tracker.alloc_child(fork_a);
        let ops = draw_block_ops(&mut rng, &universe, &all_main, 40 + step);
        steps.push(Step::Import {
            id,
            parent: fork_a,
            ops,
            version: StateVersion::V1,
            is_best: false,
        });
        fork_a = id;
        fork_a_nodes.push(id);
    }

    let fork_b = tracker.alloc_child(trunk);
    steps.push(Step::Import {
        id: fork_b,
        parent: trunk,
        ops: draw_block_ops(&mut rng, &universe, &all_main, 60),
        version: StateVersion::V1,
        is_best: false,
    });

    // Pin tip of fork_a and hold a live State handle on an intermediate fork_a node;
    // leave fork_b unpinned so it is immediately discarded on finality.
    tracker.apply_pin(fork_a);
    steps.push(Step::Pin { block: fork_a });
    steps.push(Step::HoldState { block: fork_a_nodes[1] });
    steps.push(Step::HoldState { block: fork_b });
    tracker.held_states += 2;
    steps.push(Step::Check { full: true });

    // Finalize canonical_tip: fork_a becomes displaced-pinned, fork_b is discarded.
    tracker.apply_finalize(canonical_tip);
    steps.push(Step::Finalize { target: canonical_tip });
    steps.push(Step::Check { full: true });

    // Drain past the common ancestor and verify pinned displaced fork and held states.
    steps.push(Step::Drain { all: true });
    steps.push(Step::Check { full: true });

    // Extend canonical_tip after drain and finalize one more block.
    let extra = tracker.alloc_child(canonical_tip);
    steps.push(Step::Import {
        id: extra,
        parent: canonical_tip,
        ops: draw_block_ops(&mut rng, &universe, &all_main, 80),
        version: StateVersion::V1,
        is_best: true,
    });
    tracker.apply_finalize(extra);
    steps.push(Step::Finalize { target: extra });
    steps.push(Step::Check { full: true });

    // Unpin fork_a: displaced blocks become unreadable via state_at, while the held
    // State handles captured earlier must still answer identically to the model.
    tracker.apply_unpin(fork_a);
    steps.push(Step::Unpin { block: fork_a });
    steps.push(Step::Check { full: true });

    // Release held states, reopen, and check again.
    tracker.apply_reopen();
    steps.push(Step::ReleaseHeldStates);
    steps.push(Step::Reopen);
    steps.push(Step::Check { full: true });

    History { seed, blocks_per_file: 32, initial_main, initial_children, steps }
}

fn generate_child_and_prefix(seed: u64) -> History {
    let mut rng = SplitMix64::new(seed);
    let universe = KeyUniverse::standard();
    let (initial_main, initial_children) = initial_bootstrap(&mut rng, &universe);
    let mut tracker = TreeTracker::new();
    let mut steps = Vec::new();
    let mut tip = BlockId(0);

    let child_alpha = b"alpha".to_vec();
    let child_gamma = b"gamma".to_vec();
    let prefix_a = vec![0x50; 32];
    let prefix_child = vec![0x20];

    let scripts: Vec<Vec<BlockOp>> = vec![
        // 1: Populate prefix_a and brand-new child_gamma.
        vec![
            BlockOp::SetMain { key: universe.main_prefix_a[0].clone(), value: vec![1; 8] },
            BlockOp::SetMain { key: universe.main_prefix_a[1].clone(), value: vec![2; 40] },
            BlockOp::SetMain { key: universe.main_prefix_a[2].clone(), value: Vec::new() },
            BlockOp::SetMain { key: universe.main_prefix_a[3].clone(), value: vec![4; 64] },
            BlockOp::SetChild {
                child: child_gamma.clone(),
                key: vec![0x20, 0],
                value: vec![10; 12],
            },
            BlockOp::SetChild {
                child: child_gamma.clone(),
                key: vec![0x20, 1],
                value: vec![11; 48],
            },
            BlockOp::SetChild {
                child: child_gamma.clone(),
                key: vec![0x20, 2],
                value: vec![12; 4],
            },
            BlockOp::SetChild {
                child: child_gamma.clone(),
                key: vec![0x21, 0],
                value: vec![13; 40],
            },
        ],
        // 2: Clear prefix with limit 0 (no keys removed, cursor points at first key).
        vec![
            BlockOp::ClearMainPrefix { prefix: prefix_a.clone(), limit: Some(0) },
            BlockOp::ClearChildPrefix {
                child: child_gamma.clone(),
                prefix: prefix_child.clone(),
                limit: Some(0),
            },
        ],
        // 3: Partial clear with limit 2 in main and limit 1 in child_gamma.
        vec![
            BlockOp::ClearMainPrefix { prefix: prefix_a.clone(), limit: Some(2) },
            BlockOp::ClearChildPrefix {
                child: child_gamma.clone(),
                prefix: prefix_child.clone(),
                limit: Some(1),
            },
        ],
        // 4: Partial kill of child_alpha (limit 2) and full clear of prefix_a.
        vec![
            BlockOp::ClearMainPrefix { prefix: prefix_a.clone(), limit: None },
            BlockOp::KillChild { child: child_alpha.clone(), limit: Some(2) },
        ],
        // 5: Full kill of child_gamma, then recreate it in the same block.
        vec![
            BlockOp::KillChild { child: child_gamma.clone(), limit: None },
            BlockOp::SetChild {
                child: child_gamma.clone(),
                key: vec![0x20, 9],
                value: vec![99; 40],
            },
            BlockOp::SetMain { key: universe.main_prefix_a[1].clone(), value: vec![77; 16] },
        ],
        // 6: Delete the single remaining key in child_gamma so it disappears via point delete.
        vec![BlockOp::DeleteChild { child: child_gamma.clone(), key: vec![0x20, 9] }],
        // 7: Kill already-absent child_gamma and recreate child_alpha after full kill.
        vec![
            BlockOp::KillChild { child: child_gamma.clone(), limit: None },
            BlockOp::KillChild { child: child_alpha.clone(), limit: None },
            BlockOp::SetChild {
                child: child_alpha.clone(),
                key: vec![0x22, 5],
                value: vec![55; 64],
            },
        ],
        // 8: Empty block.
        Vec::new(),
    ];

    for (index, ops) in scripts.into_iter().enumerate() {
        let id = tracker.alloc_child(tip);
        steps.push(Step::Import { id, parent: tip, ops, version: StateVersion::V1, is_best: true });
        // Also add a competing fork that performs a full kill on child_alpha.
        if index == 2 {
            let fork_id = tracker.alloc_child(tip);
            steps.push(Step::Import {
                id: fork_id,
                parent: tip,
                ops: vec![
                    BlockOp::KillChild { child: child_alpha.clone(), limit: None },
                    BlockOp::ClearMainPrefix { prefix: prefix_a.clone(), limit: None },
                ],
                version: StateVersion::V1,
                is_best: false,
            });
        }
        tip = id;
        if index == 2 {
            tracker.apply_finalize(tip);
            steps.push(Step::Finalize { target: tip });
            steps.push(Step::Check { full: true });
            steps.push(Step::Drain { all: false });
        } else if index == 5 {
            tracker.apply_finalize(tip);
            steps.push(Step::Finalize { target: tip });
            steps.push(Step::Check { full: true });
            tracker.apply_reopen();
            steps.push(Step::Reopen);
        }
        steps.push(Step::Check { full: true });
    }
    tracker.apply_finalize(tip);
    steps.push(Step::Finalize { target: tip });
    steps.push(Step::Drain { all: true });
    steps.push(Step::Check { full: true });

    History { seed, blocks_per_file: 32, initial_main, initial_children, steps }
}

fn generate_boundary_ranges(seed: u64) -> History {
    let universe = KeyUniverse::standard();
    let child_alpha = b"alpha".to_vec();
    let initial_main = vec![
        (Vec::new(), vec![1; 4]),
        (vec![0x10, 0], vec![2; 8]),
        (vec![0x10, 2], vec![3; 40]),
        (universe.main_prefix_a[0].clone(), vec![4; 16]),
        (universe.main_prefix_a[2].clone(), vec![5; 40]),
        (universe.main_prefix_a[4].clone(), Vec::new()),
        (universe.main_max_prefix[0].clone(), vec![6; 32]),
        (universe.main_max_prefix[2].clone(), vec![7; 64]),
    ];
    let initial_children = vec![(
        child_alpha.clone(),
        vec![
            (vec![0x20, 0], vec![10; 4]),
            (vec![0x20, 2], vec![11; 40]),
            (vec![0x20, 4], Vec::new()),
        ],
    )];

    let mut tracker = TreeTracker::new();
    let mut steps = Vec::new();
    let mut tip = BlockId(0);

    // Block 1 (finalized and drained): deletes key [0x10, 2] and prefix_a[2], inserts prefix_a[1] and max_prefix[1].
    let b1 = tracker.alloc_child(tip);
    steps.push(Step::Import {
        id: b1,
        parent: tip,
        ops: vec![
            BlockOp::DeleteMain { key: vec![0x10, 2] },
            BlockOp::DeleteMain { key: universe.main_prefix_a[2].clone() },
            BlockOp::SetMain { key: universe.main_prefix_a[1].clone(), value: vec![21; 40] },
            BlockOp::SetMain { key: universe.main_max_prefix[1].clone(), value: vec![22; 8] },
            BlockOp::DeleteChild { child: child_alpha.clone(), key: vec![0x20, 2] },
        ],
        version: StateVersion::V1,
        is_best: true,
    });
    tip = b1;
    tracker.apply_finalize(tip);
    steps.push(Step::Finalize { target: tip });
    steps.push(Step::Drain { all: true });

    // Block 2 (finalized, undrained): deletes prefix_a[0] and prefix_a[1] (creating a tombstone-only region),
    // writes a key strictly past upper-bound test regions (prefix_a[11]).
    let b2 = tracker.alloc_child(tip);
    steps.push(Step::Import {
        id: b2,
        parent: tip,
        ops: vec![
            BlockOp::DeleteMain { key: universe.main_prefix_a[0].clone() },
            BlockOp::DeleteMain { key: universe.main_prefix_a[1].clone() },
            BlockOp::SetMain { key: universe.main_prefix_a[11].clone(), value: vec![31; 40] },
            BlockOp::SetChild {
                child: child_alpha.clone(),
                key: vec![0x20, 5],
                value: vec![32; 4],
            },
        ],
        version: StateVersion::V1,
        is_best: true,
    });
    tip = b2;
    tracker.apply_finalize(tip);
    steps.push(Step::Finalize { target: tip });

    // Block 3 (unfinalized): deletes empty key and max_prefix[2], inserts exactly one key in prefix_b.
    let b3 = tracker.alloc_child(tip);
    steps.push(Step::Import {
        id: b3,
        parent: tip,
        ops: vec![
            BlockOp::DeleteMain { key: Vec::new() },
            BlockOp::DeleteMain { key: universe.main_max_prefix[2].clone() },
            BlockOp::SetMain { key: universe.main_prefix_b[3].clone(), value: vec![41; 64] },
            BlockOp::DeleteChild { child: child_alpha.clone(), key: vec![0x20, 0] },
            BlockOp::DeleteChild { child: child_alpha.clone(), key: vec![0x20, 4] },
        ],
        version: StateVersion::V1,
        is_best: true,
    });

    // Competing fork at height 3 writing many keys inside the empty/tombstone ranges of b3.
    let fork = tracker.alloc_child(tip);
    steps.push(Step::Import {
        id: fork,
        parent: tip,
        ops: vec![
            BlockOp::SetMain { key: Vec::new(), value: vec![99; 4] },
            BlockOp::SetMain { key: universe.main_prefix_a[0].clone(), value: vec![98; 40] },
            BlockOp::SetMain { key: universe.main_prefix_a[1].clone(), value: vec![97; 40] },
            BlockOp::SetMain { key: universe.main_prefix_a[2].clone(), value: vec![96; 40] },
            BlockOp::SetMain { key: universe.main_prefix_b[0].clone(), value: vec![95; 40] },
            BlockOp::SetChild {
                child: child_alpha.clone(),
                key: vec![0x20, 1],
                value: vec![94; 40],
            },
        ],
        version: StateVersion::V1,
        is_best: false,
    });

    // Block 4 extending b3: re-inserts empty key with empty value and deletes prefix_b[3].
    let b4 = tracker.alloc_child(b3);
    steps.push(Step::Import {
        id: b4,
        parent: b3,
        ops: vec![
            BlockOp::SetMain { key: Vec::new(), value: Vec::new() },
            BlockOp::DeleteMain { key: universe.main_prefix_b[3].clone() },
        ],
        version: StateVersion::V1,
        is_best: true,
    });

    steps.push(Step::Check { full: true });
    steps.push(Step::Reopen);
    steps.push(Step::Check { full: true });

    History { seed, blocks_per_file: 32, initial_main, initial_children, steps }
}

/// Runs `history` against the Store and asserts that every step matches the
/// reference model (and the SDK backend when `with_sdk` is true). On any
/// discrepancy, minimizes the history and panics with the seed and minimal trace.
pub(crate) fn assert_history_matches(history: &History, with_sdk: bool) {
    if let Err(first_error) = comparison::run_history(history, with_sdk) {
        let mut best = history.clone();
        let mut best_error = match comparison::run_history(&best, with_sdk) {
            Ok(()) => panic!(
                "held-state oracle mismatch: {first_error}\nnot reproduced\n{}",
                format_history(history)
            ),
            Err(error) => error,
        };
        let mut attempts = 0_usize;

        // 1. Binary search for the shortest failing prefix.
        let mut low = 1_usize;
        let mut high = best.steps.len();
        // Bound: each prefix test halves the search interval.
        while low < high && attempts < MAX_MINIMIZE_ATTEMPTS {
            let mid = low + (high - low) / 2;
            let mut candidate = best.clone();
            candidate.steps.truncate(mid);
            attempts += 1;
            match comparison::run_history(&candidate, with_sdk) {
                Err(error) => {
                    best = candidate;
                    best_error = error;
                    high = mid;
                }
                Ok(()) => {
                    low = mid + 1;
                }
            }
        }

        // 2. Remove individual steps (plus any dependent steps) from the back.
        let mut index = best.steps.len();
        // Bound: each pass moves one step back or shortens the history.
        while index > 0 && attempts < MAX_MINIMIZE_ATTEMPTS {
            index -= 1;
            let candidate = remove_step_with_dependents(&best, index);
            if candidate.steps.len() == best.steps.len() || !is_valid_history(&candidate) {
                continue;
            }
            attempts += 1;
            if let Err(error) = comparison::run_history(&candidate, with_sdk) {
                best = candidate;
                best_error = error;
                index = index.min(best.steps.len());
            }
        }

        // 3. Remove individual operations inside remaining Import steps.
        let mut step_idx = 0_usize;
        // Bound: one remaining step is checked per pass.
        while step_idx < best.steps.len() && attempts < MAX_MINIMIZE_ATTEMPTS {
            let op_count = match &best.steps[step_idx] {
                Step::Import { ops, id: _, parent: _, version: _, is_best: _ } => ops.len(),
                _ => 0,
            };
            let mut op_idx = op_count;
            // Bound: each pass removes one operation from consideration.
            while op_idx > 0 && attempts < MAX_MINIMIZE_ATTEMPTS {
                op_idx -= 1;
                let mut candidate = best.clone();
                if let Step::Import { ops, id: _, parent: _, version: _, is_best: _ } =
                    &mut candidate.steps[step_idx]
                {
                    let _ = ops.remove(op_idx);
                }
                attempts += 1;
                if let Err(error) = comparison::run_history(&candidate, with_sdk) {
                    best = candidate;
                    best_error = error;
                }
            }
            step_idx += 1;
        }

        panic!(
            "held-state oracle mismatch\n\
             original error: {first_error}\n\
             minimized error ({} -> {} steps): {best_error}\n\
             {}",
            history.steps.len(),
            best.steps.len(),
            format_history(&best),
        );
    }
}

fn remove_step_with_dependents(history: &History, drop_index: usize) -> History {
    let mut dropped_blocks = BTreeSet::new();
    let mut drop_pin_for = None;
    match &history.steps[drop_index] {
        Step::Import { id, parent: _, ops: _, version: _, is_best: _ } => {
            let _ = dropped_blocks.insert(*id);
        }
        Step::Pin { block } => {
            drop_pin_for = Some(*block);
        }
        _ => {}
    }

    // Transitive closure over descendants of any dropped block.
    loop {
        let before = dropped_blocks.len();
        for step in &history.steps {
            if let Step::Import { id, parent, ops: _, version: _, is_best: _ } = step
                && dropped_blocks.contains(parent)
            {
                let _ = dropped_blocks.insert(*id);
            }
        }
        if dropped_blocks.len() == before {
            break;
        }
    }

    let mut steps = Vec::with_capacity(history.steps.len());
    let mut unpin_dropped = false;
    for (index, step) in history.steps.iter().enumerate() {
        if index == drop_index {
            continue;
        }
        if !unpin_dropped
            && let Some(block) = drop_pin_for
            && matches!(step, Step::Unpin { block: target } if *target == block)
        {
            unpin_dropped = true;
            continue;
        }
        let references_dropped = match step {
            Step::Import { id, parent, ops: _, version: _, is_best: _ } => {
                dropped_blocks.contains(id) || dropped_blocks.contains(parent)
            }
            Step::Finalize { target } => dropped_blocks.contains(target),
            Step::Pin { block } | Step::Unpin { block } | Step::HoldState { block } => {
                dropped_blocks.contains(block)
            }
            Step::Drain { all: _ }
            | Step::Close
            | Step::ReleaseHeldStates
            | Step::Reopen
            | Step::Check { full: _ } => false,
        };
        if !references_dropped {
            steps.push(step.clone());
        }
    }
    History {
        seed: history.seed,
        blocks_per_file: history.blocks_per_file,
        initial_main: history.initial_main.clone(),
        initial_children: history.initial_children.clone(),
        steps,
    }
}

fn is_valid_history(history: &History) -> bool {
    let mut tracker = TreeTracker::new();
    let mut known = BTreeSet::from([BlockId(0)]);
    for step in &history.steps {
        match step {
            Step::Import { id, parent, ops: _, version: _, is_best: _ } => {
                if known.contains(id) || !tracker.extendible_parents().contains(parent) {
                    return false;
                }
                let _ = known.insert(*id);
                let parent_height = tracker.height[parent];
                let _ = tracker.parent.insert(*id, *parent);
                let _ = tracker.height.insert(*id, parent_height + 1);
                tracker.active_unfinalized.push(*id);
            }
            Step::Finalize { target } => {
                if !tracker.active_unfinalized.contains(target) {
                    return false;
                }
                tracker.apply_finalize(*target);
            }
            Step::Pin { block } => {
                if !tracker.readable_blocks().contains(block) {
                    return false;
                }
                tracker.apply_pin(*block);
            }
            Step::Unpin { block } => {
                if tracker.pins.get(block).copied().unwrap_or(0) == 0 {
                    return false;
                }
                tracker.apply_unpin(*block);
            }
            Step::HoldState { block } => {
                if !tracker.readable_blocks().contains(block) {
                    return false;
                }
                tracker.held_states += 1;
            }
            Step::ReleaseHeldStates => {
                tracker.held_states = 0;
            }
            Step::Reopen => {
                tracker.apply_reopen();
            }
            Step::Drain { all: _ } | Step::Close | Step::Check { full: _ } => {}
        }
    }
    true
}

/// Formats a [`History`] and its seed for test failure diagnostics.
fn format_history(history: &History) -> String {
    let mut output = String::new();
    let _ = writeln!(
        output,
        "seed=0x{:016x} blocks_per_file={} initial_main={} initial_children={} steps={}",
        history.seed,
        history.blocks_per_file,
        history.initial_main.len(),
        history.initial_children.len(),
        history.steps.len(),
    );
    for (index, step) in history.steps.iter().enumerate() {
        let _ = writeln!(output, "  [{index}] {step:?}");
    }
    output
}
