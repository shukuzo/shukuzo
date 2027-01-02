//! Point reads answer repeats from the store's value cache, keyed by block hash, child trie and
//! key: once per identity at the source, across States, with every outcome as the source gave it.

use sc_client_api::backend::{Backend, NewBlockState, TrieCacheContext};
use shukuzo_core::block::Header;
use shukuzo_core::merkle::StorageBytes;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::{Backend as _, ChildStorageCollection, StorageCollection};
use sp_storage::ChildInfo;

use crate::Store;
use crate::state::{BlockTrie, versions};
use crate::store::backend::tests::{self, Signed};

fn key(tag: u8) -> Vec<u8> {
    vec![0x52, tag]
}

/// Two sibling forks at one height and their finalized parent write one key differently in the
/// main trie and in two child tries; every block and trie answers its own value across passes.
#[test]
fn value_cache_identity_is_block_child_and_key() {
    let (first, second) = (Vec::from(b"first"), Vec::from(b"second"));
    let same = key(9);
    let chain = Signed::bootstrapped(vec![
        (None, vec![(same.clone(), Some(vec![0; 40]))]),
        (Some(ChildInfo::new_default(&first)), vec![(same.clone(), Some(vec![0x10; 40]))]),
        (Some(ChildInfo::new_default(&second)), vec![(same.clone(), Some(vec![0x20; 40]))]),
    ]);
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let (parent_main, parent_children) = writes(&same, &[&first, &second], 1);
    let parent = tests::import_child(
        &store,
        &chain.headers[0],
        parent_main,
        parent_children,
        NewBlockState::Best,
    );
    tests::finalize(&store, &[&parent], chain.justify(&parent), Vec::new()).unwrap();
    let (left_main, left_children) = writes(&same, &[&first, &second], 2);
    let left = tests::import_child(&store, &parent, left_main, left_children, NewBlockState::Best);
    let (right_main, right_children) = writes(&same, &[&first, &second], 4);
    let right =
        tests::import_child(&store, &parent, right_main, right_children, NewBlockState::Normal);
    assert_eq!(left.number, right.number);
    let tries = [None, Some(ChildInfo::new_default(&first)), Some(ChildInfo::new_default(&second))];
    let blocks = [(&parent, 1), (&left, 2), (&right, 4)];
    let states: Vec<_> = blocks
        .iter()
        .map(|(header, tag)| (versions::tests::opened(&store, header), *tag))
        .collect();
    for pass in 0_u8..2 {
        for (index, trie) in tries.iter().enumerate() {
            for (state, tag) in &states {
                let expected = [*tag, *tag | 0x10, *tag | 0x20][index];
                assert_eq!(
                    read_trie(state, trie.as_ref(), &same),
                    Some(vec![expected; 40]),
                    "pass {pass}, block tag {tag}, trie {index}"
                );
            }
        }
    }
    for (header, tag) in blocks {
        for (index, trie) in tries.iter().enumerate() {
            let expected = [tag, tag | 0x10, tag | 0x20][index];
            let cached = match store.core.values.get(
                header.hash().as_fixed_bytes(),
                trie.as_ref().map(ChildInfo::storage_key),
                &same,
            ) {
                Some(Some(value)) => Some(value.bytes),
                _ => None,
            };
            assert_eq!(cached, Some(vec![expected; 40]), "cached block tag {tag}, trie {index}");
        }
    }
}

/// The writes of a block that sets `same` to values of `tag` in the main trie and in the child
/// tries named `children`.
fn writes(
    same: &[u8],
    children: &[&[u8]; 2],
    tag: u8,
) -> (StorageCollection, ChildStorageCollection) {
    let [first, second] = *children;
    (
        vec![(Vec::from(same), Some(vec![tag; 40]))],
        vec![
            (Vec::from(first), vec![(Vec::from(same), Some(vec![tag | 0x10; 40]))]),
            (Vec::from(second), vec![(Vec::from(same), Some(vec![tag | 0x20; 40]))]),
        ],
    )
}

/// The value of `same` in `state`'s main trie, or in the child trie `trie`.
fn read_trie(state: &BlockTrie, trie: Option<&ChildInfo>, same: &[u8]) -> Option<Vec<u8>> {
    match trie {
        None => state.storage(same).unwrap(),
        Some(child) => state.child_storage(child, same).unwrap(),
    }
}

/// The rows a block writes in the outcomes test: a present-empty, an inline and a hashed value.
fn outcome_rows(empty: &[u8], small: &[u8], large: &[u8]) -> StorageCollection {
    vec![
        (Vec::from(empty), Some(Vec::new())),
        (Vec::from(small), Some(vec![5; 4])),
        (Vec::from(large), Some(vec![6; 40])),
    ]
}

/// The hashedness and value the source holds for `read`, or none for an absent key.
fn expected(
    read: &[u8],
    empty: &[u8],
    small: &[u8],
    large: &[u8],
) -> Option<StorageBytes<Vec<u8>>> {
    if read == empty {
        return Some(StorageBytes::inline(Vec::new()));
    }
    if read == small {
        return Some(StorageBytes::inline(vec![5; 4]));
    }
    if read == large {
        return Some(StorageBytes::hashed(vec![6; 40]));
    }
    None
}

/// Present-empty, absent, inline and hashed values in the main trie and a child answer every
/// point method as the source does across passes, and `:code`'s hash matches its code identity.
#[test]
fn value_cache_keeps_outcomes_distinct() {
    let name = Vec::from(b"outcomes");
    let info = ChildInfo::new_default(&name);
    let empty = key(0x10);
    let absent = key(0x11);
    let small = key(0x12);
    let large = key(0x13);
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let block = tests::import_child(
        &store,
        &chain.headers[0],
        outcome_rows(&empty, &small, &large),
        vec![(name.clone(), outcome_rows(&empty, &small, &large))],
        NewBlockState::Best,
    );
    let later = tests::import_child(
        &store,
        &block,
        vec![(key(0x20), Some(vec![1]))],
        Vec::new(),
        NewBlockState::Best,
    );
    tests::finalize(&store, &[&block, &later], chain.justify(&later), Vec::new()).unwrap();
    let state = versions::tests::opened(&store, &block);
    let keys = [empty.clone(), absent.clone(), small.clone(), large.clone()];
    for _ in 0_u8..2 {
        for read in &keys {
            let outcome = expected(read, &empty, &small, &large);
            let value = outcome.clone().map(|value| value.bytes);
            let hash = value.as_deref().map(BlakeTwo256::hash);
            assert_eq!(state.storage(read).unwrap(), value, "{read:?}");
            assert_eq!(state.storage_hash(read).unwrap(), hash, "{read:?}");
            assert_eq!(state.exists_storage(read).unwrap(), value.is_some(), "{read:?}");
            assert_eq!(state.flat().get(None, read).unwrap(), outcome, "{read:?}");
            assert_eq!(state.child_storage(&info, read).unwrap(), value, "{read:?}");
            assert_eq!(state.child_storage_hash(&info, read).unwrap(), hash, "{read:?}");
            assert_eq!(
                state.exists_child_storage(&info, read).unwrap(),
                value.is_some(),
                "{read:?}"
            );
            assert_eq!(state.flat().get(Some(&info), read).unwrap(), outcome, "{read:?}");
        }
    }
    for read in &keys {
        let outcome = expected(read, &empty, &small, &large);
        assert_eq!(
            store.core.values.get(block.hash().as_fixed_bytes(), None, read),
            Some(outcome.clone()),
            "cached main {read:?}"
        );
        assert_eq!(
            store.core.values.get(block.hash().as_fixed_bytes(), Some(info.storage_key()), read),
            Some(outcome),
            "cached child {read:?}"
        );
    }
    let code = chain.storage().top[sp_storage::well_known_keys::CODE].clone();
    assert_eq!(
        state.storage_hash(sp_storage::well_known_keys::CODE).unwrap(),
        Some(BlakeTwo256::hash(&code))
    );
}

fn map_key(prefix: u8, tag: u8) -> Vec<u8> {
    [[prefix; 32].as_slice(), &[tag]].concat()
}

fn close_through_segment(
    store: &Store,
    chain: &Signed,
    start: &Header,
    pending: Vec<Header>,
) -> Header {
    let mut headers = pending;
    let mut tip = match headers.last() {
        Some(header) => header.clone(),
        None => start.clone(),
    };
    // Bound: each child advances one block until the segment ends.
    while tip.number % crate::limits::SEGMENT_BLOCKS != crate::limits::SEGMENT_BLOCKS - 1 {
        tip = tests::import_child(store, &tip, Vec::new(), Vec::new(), NewBlockState::Best);
        headers.push(tip.clone());
    }
    let refs: Vec<&Header> = headers.iter().collect();
    tests::finalize(store, &refs, chain.justify(&tip), Vec::new()).unwrap();
    let mut closed = None;
    // Bound: each close consumes a range until none remain at the fixed tip.
    while let Some(range) = store.close().unwrap() {
        closed = Some(range);
    }
    assert!(closed.expect("segment boundary closes").contains(&tip.number));
    tip
}

#[derive(Clone)]
struct CacheModel {
    child_info: ChildInfo,
    child_name: Vec<u8>,
    keys: [Vec<u8>; 5],
    main: std::collections::BTreeMap<Vec<u8>, Vec<u8>>,
    child: std::collections::BTreeMap<Vec<u8>, Vec<u8>>,
}

impl CacheModel {
    fn import(
        &mut self,
        store: &Store,
        parent: &Header,
        main: Vec<(Vec<u8>, Option<Vec<u8>>)>,
        child: Vec<(Vec<u8>, Option<Vec<u8>>)>,
        state: NewBlockState,
    ) -> Header {
        apply_model(&mut self.main, &main);
        apply_model(&mut self.child, &child);
        let children =
            if child.is_empty() { Vec::new() } else { vec![(self.child_name.clone(), child)] };
        tests::import_child(store, parent, main, children, state)
    }

    fn assert_at(&self, store: &Store, header: &Header) {
        self.assert_matches(&versions::tests::opened(store, header));
    }

    fn assert_matches(&self, state: &BlockTrie) {
        for key in &self.keys {
            let expected = self.main.get(key).cloned();
            assert_eq!(state.storage(key).unwrap(), expected, "main storage {key:?}");
            assert_eq!(
                state.exists_storage(key).unwrap(),
                expected.is_some(),
                "main exists {key:?}"
            );
            assert_eq!(
                state.storage_hash(key).unwrap(),
                expected.as_deref().map(BlakeTwo256::hash),
                "main hash {key:?}"
            );
            let child_expected = self.child.get(key).cloned();
            assert_eq!(
                state.child_storage(&self.child_info, key).unwrap(),
                child_expected,
                "child storage {key:?}"
            );
            assert_eq!(
                state.exists_child_storage(&self.child_info, key).unwrap(),
                child_expected.is_some(),
                "child exists {key:?}"
            );
        }
    }
}

fn apply_model(
    model: &mut std::collections::BTreeMap<Vec<u8>, Vec<u8>>,
    writes: &[(Vec<u8>, Option<Vec<u8>>)],
) {
    for (key, value) in writes {
        match value {
            Some(bytes) => {
                let _ = model.insert(key.clone(), bytes.clone());
            }
            None => {
                let _ = model.remove(key);
            }
        }
    }
}

/// The advancing head value cache keeps untouched entries warm across imported blocks, updates
/// written and deleted keys in place, stays isolated from competing forks, and clears on
/// re-organisation and revert with zero stale values against an independent model.
#[test]
fn head_value_cache_tracks_imports_forks_reorgs_reverts_and_closes() {
    let child_name = Vec::from(b"head-child".as_slice());
    let keys =
        [map_key(0x61, 1), map_key(0x61, 2), map_key(0x62, 1), map_key(0x63, 1), map_key(0x61, 3)];
    let (chain, directory) = (Signed::new(), shukuzo_test_utils::directory::scratch());
    let store = chain.open(directory.path(), None);
    let mut branch_a = CacheModel {
        child_info: ChildInfo::new_default(&child_name),
        child_name,
        keys: keys.clone(),
        main: std::collections::BTreeMap::new(),
        child: std::collections::BTreeMap::new(),
    };
    let first = branch_a.import(
        &store,
        &chain.headers[0],
        vec![(keys[0].clone(), Some(vec![1; 40])), (keys[1].clone(), Some(vec![2; 8]))],
        vec![(keys[0].clone(), Some(vec![9; 40]))],
        NewBlockState::Best,
    );
    let base = close_through_segment(&store, &chain, &chain.headers[0], vec![first.clone()]);
    let pinned = versions::tests::opened(&store, &first);
    let base_model = branch_a.clone();
    branch_a.assert_at(&store, &base);

    let a1 = branch_a.import(
        &store,
        &base,
        vec![(keys[1].clone(), Some(vec![22; 40])), (keys[2].clone(), Some(vec![3; 8]))],
        vec![(keys[0].clone(), Some(vec![10; 40]))],
        NewBlockState::Best,
    );
    branch_a.assert_at(&store, &a1);

    let a2 = branch_a.import(
        &store,
        &a1,
        vec![(keys[1].clone(), None)],
        Vec::new(),
        NewBlockState::Best,
    );
    branch_a.assert_at(&store, &a2);

    let mut branch_b = base_model.clone();
    let b1 = branch_b.import(
        &store,
        &base,
        vec![(keys[0].clone(), Some(vec![77; 40])), (keys[3].clone(), Some(vec![88; 8]))],
        Vec::new(),
        NewBlockState::Normal,
    );
    branch_b.assert_at(&store, &b1);
    branch_a.assert_at(&store, &a2);

    let b1_model = branch_b.clone();
    let b2 = branch_b.import(
        &store,
        &b1,
        vec![(keys[0].clone(), None)],
        vec![(keys[0].clone(), None)],
        NewBlockState::Best,
    );
    branch_b.assert_at(&store, &b2);

    assert_eq!(store.revert(1, false).unwrap().0, 1);
    b1_model.assert_at(&store, &b1);
    base_model.assert_matches(&pinned);
}

fn head_read_samples(registry: &substrate_prometheus_endpoint::Registry) -> u64 {
    let mut total = 0;
    for family in registry.gather() {
        if family.get_name() != "shukuzo_state_read_seconds" {
            continue;
        }
        for metric in family.get_metric() {
            let is_head = metric
                .get_label()
                .iter()
                .any(|pair| pair.get_name() == "block" && pair.get_value() == "head");
            if is_head {
                total += metric.get_histogram().get_sample_count();
            }
        }
    }
    total
}

/// Trusted block execution records one sampled read per block while untrusted states time every
/// point read.
#[test]
fn trusted_execution_samples_one_read_while_untrusted_times_every_read() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let registry = substrate_prometheus_endpoint::Registry::new();
    let store = Store::open(
        directory.path(),
        chain.chain(),
        Some(crate::pruning::Pruning::default()),
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            effects: crate::sync::testing::observed,
            budgets: crate::Budgets { cache_bytes: 16 << 20, ..crate::Budgets::DEFAULT },
        },
        Some(&registry),
        &crate::Randomness { identity: [3; 32] },
    )
    .unwrap();
    chain.bootstrap(&store);
    let hash = chain.headers[0].hash();
    let keys: Vec<_> = (0_u8..16).map(key).collect();

    let trusted_before = head_read_samples(&registry);
    let trusted = Backend::state_at(&*store, hash, TrieCacheContext::Trusted).unwrap();
    for read in &keys {
        let _ = trusted.storage(read).unwrap();
    }
    assert_eq!(head_read_samples(&registry) - trusted_before, 1, "trusted state samples one read");

    let untrusted_before = head_read_samples(&registry);
    let untrusted = Backend::state_at(&*store, hash, TrieCacheContext::Untrusted).unwrap();
    for read in &keys {
        let _ = untrusted.storage(read).unwrap();
    }
    assert_eq!(
        head_read_samples(&registry) - untrusted_before,
        u64::try_from(keys.len()).expect("key count fits u64"),
        "untrusted state times every read"
    );
}
