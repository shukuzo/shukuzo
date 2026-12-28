use std::collections::BTreeMap;

use hash_db::HashDB as _;
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::StateVersion;
use sp_trie::{LayoutV0, LayoutV1, MemoryDB, TrieDBMutBuilder, TrieMut as _};
use trie_db::triedbmut;

use crate::StoreError;
use crate::nodes::head::{Head, HeadTrie, Payload, Rows, Trie, Write};

/// An empty head trie pair for tests that do not exercise trie state.
pub(crate) fn empty() -> Head {
    Head { main: Trie::empty(HeadTrie::Full), children: std::sync::Arc::default() }
}

/// xorshift64 test values.
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }
}

/// The state's rows: each key's bytes and its stored form.
#[derive(Clone, Default)]
pub(crate) struct Table(BTreeMap<Vec<u8>, (Vec<u8>, Payload)>);

impl Table {
    /// The table of `rows`.
    pub(crate) const fn new(rows: BTreeMap<Vec<u8>, (Vec<u8>, Payload)>) -> Self {
        Self(rows)
    }

    /// Each key with its bytes and its stored form, in key order.
    pub(crate) const fn held(&self) -> &BTreeMap<Vec<u8>, (Vec<u8>, Payload)> {
        &self.0
    }
}

fn form(version: StateVersion, bytes: &[u8]) -> Payload {
    if crate::state::hashed(version, bytes.len()) {
        Payload::Hashed(BlakeTwo256::hash(bytes))
    } else {
        Payload::Inline(Box::from(bytes))
    }
}

fn begins(key: &[u8], path: &[u8], nibbles: usize) -> bool {
    (0..nibbles)
        .all(|at| crate::nodes::head::nibble(key, at) == crate::nodes::head::nibble(path, at))
}

impl Rows for Table {
    fn first(
        &self,
        path: &[u8],
        nibbles: usize,
        after: Option<&[u8]>,
    ) -> Result<Option<(Vec<u8>, Payload)>, StoreError> {
        Ok(self
            .0
            .iter()
            .filter(|(key, _)| after.is_none_or(|after| key.as_slice() > after))
            .find(|(key, _)| begins(key, path, nibbles))
            .map(|(key, (_, value))| (key.clone(), value.clone())))
    }

    fn only(&self, path: &[u8], nibbles: usize) -> Result<(Vec<u8>, Payload), StoreError> {
        let mut found = self.0.iter().filter(|(key, _)| begins(key, path, nibbles));
        let (key, (_, value)) = found.next().expect("a leaf's key is held");
        assert!(found.next().is_none(), "a leaf's prefix holds one key");
        Ok((key.clone(), value.clone()))
    }

    fn value(&self, key: &[u8]) -> Result<Vec<u8>, StoreError> {
        Ok(self.0.get(key).expect("a hashed value's key is held").0.clone())
    }
}

fn apply<L: sp_trie::TrieLayout<Hash = BlakeTwo256>>(
    db: &mut MemoryDB<BlakeTwo256>,
    root: &mut H256,
    writes: &[(Vec<u8>, Option<Vec<u8>>)],
) -> Vec<Option<Payload>> {
    let mut trie = TrieDBMutBuilder::<L>::from_existing(db, root).build();
    let old = writes
        .iter()
        .map(|(key, value)| match value {
            Some(value) => trie.insert(key, value).unwrap(),
            None => trie.remove(key).unwrap(),
        })
        .map(|old| {
            old.map(|old| match old {
                triedbmut::Value::Inline(bytes) => Payload::Inline(Box::from(&bytes[..])),
                triedbmut::Value::Node(hash) => Payload::Hashed(hash),
                triedbmut::Value::NewNode(..) => {
                    panic!("a fresh update replaces stored values only")
                }
            })
        })
        .collect();
    drop(trie);
    old
}
/// The SDK's trie over `db` at `root`, after `writes` under `version`, with the values its
/// insertions and removals returned.
fn sdk(
    db: &mut MemoryDB<BlakeTwo256>,
    root: &mut H256,
    writes: &[(Vec<u8>, Option<Vec<u8>>)],
    version: StateVersion,
) -> Vec<Option<Payload>> {
    match version {
        StateVersion::V0 => apply::<LayoutV0<BlakeTwo256>>(db, root, writes),
        StateVersion::V1 => apply::<LayoutV1<BlakeTwo256>>(db, root, writes),
    }
}

fn key(random: &mut Random) -> Vec<u8> {
    // Few distinct bytes and lengths make shared prefixes, keys that prefix others and splits
    // inside partials common.
    let length = random.below(5);
    (0..length).map(|_| [0x00, 0x01, 0x10, 0x11, 0xF0][random.below(5) as usize]).collect()
}

fn value(random: &mut Random) -> Vec<u8> {
    let length = [0, 1, 2, 31, 32, 33, 40][random.below(7) as usize];
    (0..length).map(|_| random.below(256) as u8).collect()
}

fn version(random: &mut Random) -> StateVersion {
    if random.below(2) == 0 { StateVersion::V0 } else { StateVersion::V1 }
}

/// Every node and hashed value of the SDK's trie at `root`, read from `trie` by its hash and
/// prefix, and the closest node to each key.
fn reads(db: &MemoryDB<BlakeTwo256>, root: &H256, trie: &Trie, state: &Table, keys: &[Vec<u8>]) {
    let sdk = sp_trie::TrieDBBuilder::<LayoutV1<BlakeTwo256>>::new(db, root).build();
    for item in trie_db::TrieDBNodeIterator::new(&sdk).unwrap() {
        let (prefix, hash, node) = item.unwrap();
        if let Some(hash) = hash {
            let read = trie.node(&hash, &prefix.as_prefix(), state).unwrap();
            assert_eq!(read.as_deref(), Some(node.data()), "node at {prefix:?}");
        }
    }
    for (key, (bytes, stored)) in &state.0 {
        if let Payload::Hashed(hash) = stored {
            let read = trie.node(hash, &(key, None), state).unwrap();
            assert_eq!(read.as_ref(), Some(bytes), "value of {key:?}");
            assert_eq!(db.get(hash, (key, None)).as_ref(), Some(bytes));
        }
    }
    for key in keys {
        let transaction = sp_state_machine::BackendTransaction::<BlakeTwo256>::default();
        let read = |hash: &H256, prefix: hash_db::Prefix<'_>| Ok(db.get(hash, prefix));
        let expected = crate::state::FlatStorage::closest_merkle_value::<LayoutV1<BlakeTwo256>, _>(
            &transaction,
            &read,
            root,
            key,
        )
        .unwrap();
        let actual = trie.closest(key, state).unwrap().map(|(encoded, start)| {
            shukuzo_core::merkle::closest_descendant(key, start, key.len() * 2, &encoded).unwrap()
        });
        assert_eq!(actual, expected, "closest to {key:?}");
    }
}

#[test]
fn updates_match_sdk_roots_old_values_and_reads() {
    let mut random = Random(0x9E37_79B9_7F4A_7C15);
    for round in 0..400 {
        let mut db = MemoryDB::<BlakeTwo256>::default();
        let mut root = shukuzo_core::merkle::EMPTY_TRIE_ROOT;
        let mut state = Table::default();
        let built = version(&mut random);
        let mut rows = Vec::new();
        for _ in 0..random.below(24) {
            rows.push((key(&mut random), Some(value(&mut random))));
        }
        let (rows, _) = crate::nodes::update::normalized(rows, Vec::new());
        let _ = sdk(&mut db, &mut root, &rows, built);
        for (key, value) in &rows {
            let value = value.clone().unwrap();
            let stored = form(built, &value);
            let _ = state.0.insert(key.clone(), (value, stored));
        }
        let mode = if round % 2 == 0 { HeadTrie::Full } else { HeadTrie::Compact };
        let built_rows = state.0.iter().map(|(key, (_, stored))| Ok((key.clone(), stored.clone())));
        let mut trie = Trie::build(built_rows, mode).unwrap();
        assert_eq!(*trie.root(), root, "round {round}: built root");
        assert_canonical_layout(&trie);
        for _ in 0..6 {
            let version = version(&mut random);
            let mut writes = Vec::new();
            for _ in 0..random.below(8) {
                let value = match random.below(3) {
                    0 => None,
                    _ => Some(value(&mut random)),
                };
                writes.push((key(&mut random), value));
            }
            let (writes, _) = crate::nodes::update::normalized(writes, Vec::new());
            // trie-db panics where an absent key's removal takes the value of a branch left with
            // one child; no SDK node can produce such a block, so the round ends there.
            let Some(next) = block(&mut db, &mut root, &trie, &mut state, &writes, version) else {
                break;
            };
            assert_canonical_layout(&next);
            trie = next;
        }
    }
}

/// Applies `writes` under `version` to the SDK's trie and to `trie` over `state`, checking the
/// root, the old values, the values the removals took, the written rows' first keys and every
/// read against the SDK's; `state` becomes the rows after it. None where trie-db panics.
fn block(
    db: &mut MemoryDB<BlakeTwo256>,
    root: &mut H256,
    trie: &Trie,
    state: &mut Table,
    writes: &[(Vec<u8>, Option<Vec<u8>>)],
    version: StateVersion,
) -> Option<Trie> {
    #[expect(
        clippy::disallowed_methods,
        reason = "the test catches trie-db's known removal panic in-process"
    )]
    let expected_old =
        std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| sdk(db, root, writes, version)))
            .ok()?;
    let ours: Vec<_> = writes
        .iter()
        .map(|(key, value)| Write {
            key,
            value: value.as_deref().map(|value| form(version, value)),
        })
        .collect();
    let (next, replaced) = trie.update(&ours, state).unwrap();
    let parent = state.clone();
    assert_eq!(
        *next.root(),
        *root,
        "root of {:?} after {writes:?} under {version:?}",
        state.0.iter().map(|(key, (value, _))| (key, value.len())).collect::<Vec<_>>()
    );
    assert_eq!(replaced.old, expected_old, "old values after {writes:?}");
    for (index, taken) in &replaced.taken {
        assert!(!state.0.contains_key(&writes[*index].0), "a taking removal is absent");
        let _ = state.0.remove(taken).expect("a taken value was held");
    }
    for (key, value) in writes {
        match value {
            Some(value) => {
                let stored = form(version, value);
                let _ = state.0.insert(key.clone(), (value.clone(), stored));
            }
            None => {
                let _ = state.0.remove(key);
            }
        }
    }
    let keys: Vec<_> = writes.iter().map(|(key, _)| key.clone()).collect();
    let mut effective = writes.to_vec();
    effective.extend(replaced.taken.iter().map(|(_, key)| (key.clone(), None)));
    effective.sort();
    let written = crate::nodes::head::Written { writes: &effective, version, rows: &parent };
    for key in &keys {
        for nibbles in 0..=key.len() * 2 {
            assert_eq!(
                written.first(key, nibbles, None).unwrap(),
                state.first(key, nibbles, None).unwrap(),
                "first after {key:?} at {nibbles}"
            );
        }
    }
    reads(db, root, &next, state, &keys);
    Some(next)
}

/// Branch values at nibble 64 and beyond, a branch value over 32 bytes, which V0 keeps inside its
/// branch, partials over 255 nibbles, which take a second length byte, and branches under 32
/// bytes, which their parents hold inline, match the SDK across both versions and a change of
/// version over surviving rows.
#[test]
fn long_keys_branch_values_and_partials_match_sdk() {
    let entry = [0xAB_u8; 32];
    let at = |suffix: &[u8]| [&entry[..], suffix].concat();
    let long = [0x11_u8; 140];
    let beyond = |suffix: &[u8]| [&long[..], suffix].concat();
    let rows: Vec<(Vec<u8>, Vec<u8>)> = vec![
        (at(&[]), vec![1; 40]),
        (at(&[0x01]), vec![2; 40]),
        (at(&[0x02]), vec![3]),
        ([&[0xAB_u8; 31][..], &[0xAC]].concat(), vec![4; 33]),
        (long.to_vec(), vec![5; 40]),
        (beyond(&[0x01]), vec![6; 32]),
        (beyond(&[0x02]), vec![7; 31]),
        (vec![0x22; 200], vec![8; 40]),
        (vec![0x30], vec![9]),
        (vec![0x30, 0x01], vec![10]),
        (vec![0x30, 0x02], vec![11]),
    ];
    let blocks: Vec<sp_state_machine::StorageCollection> = vec![
        // The branch at nibble 64 loses its value, then a child; the 280-nibble branch a child.
        vec![(at(&[]), None), (beyond(&[0x01]), None), (vec![0x30, 0x02], None)],
        vec![(at(&[0x01]), None), (at(&[]), Some(vec![12; 40]))],
        // Leaves split inside partials over 255 nibbles, at and past a branch value.
        vec![
            (vec![0x22; 199], Some(vec![13; 40])),
            ([&[0x22_u8; 150][..], &[0x23]].concat(), Some(vec![14])),
            (beyond(&[0x01, 0x02]), Some(vec![15; 40])),
            (vec![0x30, 0x01], Some(vec![16; 40])),
        ],
        // Removals that merge a branch value's node with its one child, and absent removals.
        vec![
            (long.to_vec(), None),
            (at(&[0x03]), None),
            (vec![0x22; 199], None),
            ([&[0x11_u8; 139][..], &[0x12]].concat(), None),
        ],
        // Rewrites of every surviving row under the block's version.
        vec![
            (at(&[]), Some(vec![17; 40])),
            (at(&[0x02]), Some(vec![18; 40])),
            (vec![0x22; 200], Some(vec![19; 40])),
            (beyond(&[0x02]), Some(vec![20; 40])),
        ],
    ];
    for (base, next, mode) in [
        (StateVersion::V0, StateVersion::V0, HeadTrie::Full),
        (StateVersion::V0, StateVersion::V1, HeadTrie::Compact),
        (StateVersion::V1, StateVersion::V0, HeadTrie::Full),
        (StateVersion::V1, StateVersion::V1, HeadTrie::Compact),
    ] {
        let mut db = MemoryDB::<BlakeTwo256>::default();
        let mut root = shukuzo_core::merkle::EMPTY_TRIE_ROOT;
        let writes: Vec<_> =
            rows.iter().map(|(key, value)| (key.clone(), Some(value.clone()))).collect();
        let _ = sdk(&mut db, &mut root, &writes, base);
        let mut state = Table::default();
        for (key, value) in &rows {
            let _ = state.0.insert(key.clone(), (value.clone(), form(base, value)));
        }
        let mut trie = Trie::build(
            state.0.iter().map(|(key, (_, stored))| Ok((key.clone(), stored.clone()))),
            mode,
        )
        .unwrap();
        assert_eq!(*trie.root(), root, "built root under {base:?} ({mode:?})");
        assert_canonical_layout(&trie);

        for writes in &blocks {
            let (writes, _) = crate::nodes::update::normalized(writes.clone(), Vec::new());
            trie = block(&mut db, &mut root, &trie, &mut state, &writes, next)
                .unwrap_or_else(|| panic!("trie-db applies {writes:?}"));
            assert_canonical_layout(&trie);
        }
    }
}

#[test]
fn absent_removal_takes_the_value_below_as_trie_db_does() {
    // [0x10, 0x11] holds its value at a branch whose partial starts where [0x10] ends, below
    // the branch [0x1F] makes; removing the absent [0x10] takes that value.
    let rows: Vec<(Vec<u8>, Option<Vec<u8>>)> = vec![
        (vec![0x00], Some(vec![1])),
        (vec![0x10, 0x11], Some(vec![2])),
        (vec![0x1F], Some(vec![5])),
        (vec![0x10, 0x11, 0x00], Some(vec![3])),
        (vec![0x10, 0x11, 0x10], Some(vec![4])),
    ];
    for mode in [HeadTrie::Full, HeadTrie::Compact] {
        let mut db = MemoryDB::<BlakeTwo256>::default();
        let mut root = shukuzo_core::merkle::EMPTY_TRIE_ROOT;
        let _ = sdk(&mut db, &mut root, &rows, StateVersion::V1);
        let mut state = Table::default();
        for (key, value) in &rows {
            let value = value.clone().unwrap();
            let _ = state.0.insert(key.clone(), (value.clone(), form(StateVersion::V1, &value)));
        }
        let trie = Trie::build(
            state.0.iter().map(|(key, (_, stored))| Ok((key.clone(), stored.clone()))),
            mode,
        )
        .unwrap();
        let removal = vec![(vec![0x10], None)];
        let expected = sdk(&mut db, &mut root, &removal, StateVersion::V1);
        let (next, replaced) = trie.update(&[Write { key: &[0x10], value: None }], &state).unwrap();
        assert_eq!(*next.root(), root);
        assert_eq!(replaced.old, expected);
        assert_eq!(replaced.old, vec![Some(Payload::Inline(Box::from([2_u8].as_slice())))]);
        assert_eq!(replaced.taken, vec![(0, vec![0x10, 0x11])]);
        assert_canonical_layout(&next);
    }
}

/// Updates the deepest of keys that lie under `branches` branches, one below the other.
fn deepest_update(branches: usize) -> Result<(Trie, crate::nodes::head::Replaced), StoreError> {
    // Key `index` is `index` zero bytes, then 0x10: it leaves every longer key at a branch.
    let keys: Vec<Vec<u8>> =
        (0..=branches).map(|index| [vec![0; index], vec![0x10]].concat()).collect();
    let mut state = Table::default();
    for key in &keys {
        let _ = state.0.insert(key.clone(), (vec![1], form(StateVersion::V1, &[1])));
    }
    let trie = Trie::build(
        state.0.iter().map(|(key, (_, stored))| Ok((key.clone(), stored.clone()))),
        HeadTrie::Full,
    )
    .unwrap();
    let deepest = keys.last().expect("a key lies below every branch");
    trie.update(&[Write { key: deepest, value: Some(form(StateVersion::V1, &[2])) }], &state)
}

#[test]
fn update_refuses_a_key_below_more_branches_than_it_enters() {
    let most = usize::from(crate::nodes::head::MAX_LEVELS);
    let (_, replaced) = deepest_update(most).unwrap();
    assert_eq!(replaced.old, vec![Some(form(StateVersion::V1, &[1]))]);
    assert!(matches!(deepest_update(most + 1), Err(StoreError::TrieTooDeep)));
}

/// A build that divides its rows makes the nodes a build of one run makes, for no rows, one run,
/// rows that share a long prefix, and branches that hold a value where the rows divide.
#[test]
fn a_divided_build_makes_the_trie_of_one_run() {
    let run = crate::nodes::head::RUN;
    let mut random = Random(0x9E37_79B9_7F4A_7C15);
    for (count, prefix) in [(0, 0), (1, 3), (run, 0), (run + 1, 0), (6 * run, 0), (6 * run, 33)] {
        let mut rows = BTreeMap::new();
        // Bound: each pass adds a row or replaces one, and keys of four bytes suffice for all.
        while rows.len() < count {
            let mut key = vec![0xA5; prefix];
            for _ in 0..random.below(5) {
                key.push(u8::try_from(random.below(256) & random.below(256)).unwrap());
            }
            let _ = rows.insert(key, form(StateVersion::V1, &[7; 40][..random.below(40) as usize]));
        }
        let copied = |(key, value): (&Vec<u8>, &Payload)| Ok((key.clone(), value.clone()));
        let found = |from, to| Ok(rows.range((from, to)).map(Ok));
        for mode in [HeadTrie::Full, HeadTrie::Compact] {
            let divided = Trie::divided(found, |row| copied(row?), mode).unwrap();
            let built = Trie::build(rows.iter().map(copied), mode).unwrap();
            assert_eq!(divided.root(), built.root(), "{mode:?}: {count} rows under {prefix} bytes");
            assert_canonical_layout(&divided);
            assert_canonical_layout(&built);
        }
    }
}

fn check_canonical_layout(node: crate::nodes::head::NodeRef<'_>, mode: HeadTrie, is_root: bool) {
    let limit = match mode {
        HeadTrie::Full => 1,
        HeadTrie::Compact => crate::nodes::head::COLLAPSE_ROWS,
    };
    let mut stack = vec![(node, is_root)];
    // Bound: each inner branch queues its children once until the finite trie is visited.
    while let Some((current, root)) = stack.pop() {
        match current {
            crate::nodes::head::NodeRef::Leaf(leaf) => {
                if root {
                    assert_eq!(leaf.rows, 1, "a root leaf holds one row");
                } else {
                    assert!((1..=limit).contains(&leaf.rows));
                }
            }
            crate::nodes::head::NodeRef::Branch(branch) => {
                if !root {
                    assert!(
                        branch.rows > u16::from(limit),
                        "inner branch with {} rows violated {mode:?} limit {limit}",
                        branch.rows
                    );
                }
                for nibble in 0..16_u8 {
                    if let Some(child) = branch.child(nibble) {
                        stack.push((child, false));
                    }
                }
            }
        }
    }
}

/// Asserts that every leaf and inner branch satisfies `trie.mode()`'s canonical collapse bound.
pub(crate) fn assert_canonical_layout(trie: &Trie) {
    if let Some(top) = &trie.top {
        check_canonical_layout(top.as_ref(), trie.mode(), true);
    }
}

/// `Table` wrapper that panics if `Rows::collect` is called, proving `HeadTrie::Full` never
/// expands collapsed subtrees on updates, proofs or Merkle extraction.
struct NoCollect<'table>(&'table Table);

impl Rows for NoCollect<'_> {
    fn first(
        &self,
        path: &[u8],
        nibbles: usize,
        after: Option<&[u8]>,
    ) -> Result<Option<(Vec<u8>, Payload)>, StoreError> {
        self.0.first(path, nibbles, after)
    }

    fn only(&self, path: &[u8], nibbles: usize) -> Result<(Vec<u8>, Payload), StoreError> {
        self.0.only(path, nibbles)
    }

    fn value(&self, key: &[u8]) -> Result<Vec<u8>, StoreError> {
        self.0.value(key)
    }

    fn collect(
        &self,
        _path: &[u8],
        _nibbles: usize,
    ) -> Result<Vec<(Vec<u8>, Payload)>, StoreError> {
        panic!("HeadTrie::Full must never call Rows::collect");
    }
}

#[test]
fn full_head_trie_never_collapses_or_collects_and_matches_compact() {
    let limit = usize::from(crate::nodes::head::COLLAPSE_ROWS);
    let mut db = MemoryDB::<BlakeTwo256>::default();
    let mut root = shukuzo_core::merkle::EMPTY_TRIE_ROOT;
    let mut initial = Vec::new();
    let mut state = Table::default();
    for prefix in [0x00_u8, 0x01, 0x02] {
        for index in 0..limit {
            let key = vec![prefix, u8::try_from(index).unwrap()];
            let value = vec![prefix.wrapping_add(1); 40];
            initial.push((key.clone(), Some(value.clone())));
            let _ = state.0.insert(key, (value.clone(), form(StateVersion::V1, &value)));
        }
    }
    let _ = sdk(&mut db, &mut root, &initial, StateVersion::V1);
    let rows = || state.0.iter().map(|(key, (_, stored))| Ok((key.clone(), stored.clone())));
    let full = Trie::build(rows(), HeadTrie::Full).unwrap();
    let divided = Trie::divided(
        |from, to| Ok(state.0.range((from, to)).map(Ok)),
        |row| {
            let (key, (_, stored)) = row?;
            Ok((key.clone(), stored.clone()))
        },
        HeadTrie::Full,
    )
    .unwrap();
    let compact = Trie::build(rows(), HeadTrie::Compact).unwrap();
    assert_eq!(*full.root(), root);
    assert_eq!(divided.root(), full.root());
    assert_eq!(full.root(), compact.root());
    assert_canonical_layout(&full);
    assert_canonical_layout(&divided);
    assert_canonical_layout(&compact);

    let guarded = NoCollect(&state);
    let sdk_trie = sp_trie::TrieDBBuilder::<LayoutV1<BlakeTwo256>>::new(&db, &root).build();
    for item in trie_db::TrieDBNodeIterator::new(&sdk_trie).unwrap() {
        let (prefix, hash, node) = item.unwrap();
        if let Some(hash) = hash {
            assert_eq!(
                full.node(&hash, &prefix.as_prefix(), &guarded).unwrap().as_deref(),
                Some(node.data())
            );
        }
    }
    assert_eq!(full.merkle(&guarded).unwrap().encode(), compact.merkle(&state).unwrap().encode());
    assert_eq!(full.closest(&[0x01], &guarded).unwrap(), compact.closest(&[0x01], &state).unwrap());
    assert!(matches!(
        full.next_after(&[0x01, 0x00]),
        Some(crate::nodes::head::NextKey::UnresolvedLeaf { single: true, .. })
    ));

    let updates = [
        Write { key: &[0x01, 0x00], value: Some(form(StateVersion::V1, &[9; 40])) },
        Write { key: &[0x01, 0x01], value: None },
        Write { key: &[0x03, 0x00], value: Some(form(StateVersion::V1, &[8; 8])) },
    ];
    let (next_full, replaced_full) = full.update(&updates, &guarded).unwrap();
    let (next_compact, replaced_compact) = compact.update(&updates, &state).unwrap();
    assert_eq!(next_full.root(), next_compact.root());
    assert_eq!(replaced_full.old, replaced_compact.old);
    assert_canonical_layout(&next_full);
    assert_canonical_layout(&next_compact);

    let removals: Vec<_> = state
        .0
        .keys()
        .filter(|key| key.first() != Some(&0x01))
        .map(|key| Write { key, value: None })
        .collect();
    let (merged_full, _) = full.update(&removals, &guarded).unwrap();
    let (merged_compact, _) = compact.update(&removals, &state).unwrap();
    assert_eq!(merged_full.root(), merged_compact.root());
    assert_canonical_layout(&merged_full);
    assert_canonical_layout(&merged_compact);
}

#[test]
fn collapsed_subtrees_expand_recollapse_merge_and_match_sdk() {
    let limit = usize::from(crate::nodes::head::COLLAPSE_ROWS);
    let mut db = MemoryDB::<BlakeTwo256>::default();
    let mut root = shukuzo_core::merkle::EMPTY_TRIE_ROOT;
    let mut state = Table::default();
    let mut initial = Vec::new();
    for index in 0..limit {
        initial.push((vec![0x00, u8::try_from(index).unwrap()], Some(vec![1; 8])));
    }
    for index in 0..=limit {
        initial.push((vec![0x01, u8::try_from(index).unwrap()], Some(vec![2; 40])));
    }
    initial.push((vec![0x02, 0x00], Some(vec![3; 4])));
    let (initial, _) = crate::nodes::update::normalized(initial, Vec::new());
    let _ = sdk(&mut db, &mut root, &initial, StateVersion::V1);
    for (key, value) in &initial {
        let value = value.clone().unwrap();
        let _ = state.0.insert(key.clone(), (value.clone(), form(StateVersion::V1, &value)));
    }
    let mut trie = Trie::build(
        state.0.iter().map(|(key, (_, stored))| Ok((key.clone(), stored.clone()))),
        HeadTrie::Compact,
    )
    .unwrap();
    assert_eq!(*trie.root(), root);
    assert_canonical_layout(&trie);
    reads(&db, &root, &trie, &state, &[vec![0x00], vec![0x00, 0x00], vec![0x01], vec![0x02]]);

    // Crossing 64 <-> 65 expands and re-collapses; burst inserts collapse their inner children.
    let mut burst = vec![
        (vec![0x00, u8::try_from(limit).unwrap()], Some(vec![4; 8])),
        (vec![0x01, u8::try_from(limit).unwrap()], None),
    ];
    for index in 1..=(limit + 16) {
        burst.push((vec![0x02, u8::try_from(index).unwrap()], Some(vec![5; 4])));
        burst.push((vec![0x03, u8::try_from(index).unwrap()], Some(vec![6; 40])));
    }
    let (burst, _) = crate::nodes::update::normalized(burst, Vec::new());
    trie = block(&mut db, &mut root, &trie, &mut state, &burst, StateVersion::V1).unwrap();
    assert_canonical_layout(&trie);

    // Every key inside collapsed prefix 0x01 reports `single == false` in `next_after`.
    assert!(matches!(
        trie.next_after(&[0x01, 0x00]),
        Some(crate::nodes::head::NextKey::UnresolvedLeaf { single: false, successor: Some(_), .. })
    ));

    // Removing every other prefix merges the unmodified collapsed 0x01 subtree up to root.
    let removals: Vec<_> = state
        .0
        .keys()
        .filter(|key| key.first() != Some(&0x01))
        .map(|key| (key.clone(), None))
        .collect();
    let (removals, _) = crate::nodes::update::normalized(removals, Vec::new());
    trie = block(&mut db, &mut root, &trie, &mut state, &removals, StateVersion::V1).unwrap();
    assert_canonical_layout(&trie);

    // Shrinking down to 1 row leaves a single leaf matching the SDK.
    let shrink: Vec<_> = state.0.keys().skip(1).map(|key| (key.clone(), None)).collect();
    let (shrink, _) = crate::nodes::update::normalized(shrink, Vec::new());
    trie = block(&mut db, &mut root, &trie, &mut state, &shrink, StateVersion::V1).unwrap();
    assert_canonical_layout(&trie);
    assert!(matches!(trie.top, Some(crate::nodes::head::Node::Leaf(leaf)) if leaf.rows == 1));
}

#[test]
fn merging_an_expanded_sub_branch_to_root_recollapses_its_inner_children() {
    let mut db = MemoryDB::<BlakeTwo256>::default();
    let mut root = shukuzo_core::merkle::EMPTY_TRIE_ROOT;
    let mut state = Table::default();
    let keys = [
        vec![0x00],
        vec![0x10],
        vec![0x11, 0x00],
        vec![0x11, 0x01],
        vec![0x11, 0x10],
        vec![0x11, 0x11],
    ];
    let initial: Vec<_> = keys.into_iter().map(|key| (key, Some(vec![7; 8]))).collect();
    let (initial, _) = crate::nodes::update::normalized(initial, Vec::new());
    let _ = sdk(&mut db, &mut root, &initial, StateVersion::V1);
    for (key, value) in &initial {
        let value = value.clone().unwrap();
        let _ = state.0.insert(key.clone(), (value.clone(), form(StateVersion::V1, &value)));
    }
    let trie = Trie::build(
        state.0.iter().map(|(key, (_, stored))| Ok((key.clone(), stored.clone()))),
        HeadTrie::Compact,
    )
    .unwrap();
    assert_eq!(*trie.root(), root);
    assert_canonical_layout(&trie);

    let (deletes, _) =
        crate::nodes::update::normalized(vec![(vec![0x00], None), (vec![0x10], None)], Vec::new());
    let trie = block(&mut db, &mut root, &trie, &mut state, &deletes, StateVersion::V1).unwrap();
    assert_canonical_layout(&trie);
}
