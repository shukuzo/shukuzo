//! Point reads answer repeats from the store's value cache, keyed by block hash, child trie and
//! key: once per identity at the source, across States, with every outcome as the source gave it.

use crate::state::backend::ValueSource;
use crate::state::{BlockTrie, FlatStorage};
use crate::store::backend::tests::{Signed, finalize, update_storage};
use crate::{Store, StoreError};
use sc_client_api::backend::{Backend, BlockImportOperation as _, NewBlockState, TrieCacheContext};
use shukuzo_core::block::Header;
use shukuzo_core::merkle::StorageBytes;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::{Backend as _, ChildStorageCollection, StorageCollection};
use sp_storage::{ChildInfo, StateVersion};

/// A value source whose every read fails, as a malformed page does.
struct Failing;

impl ValueSource for Failing {
    fn resolve<
        T,
        R: FnMut(Option<StorageBytes<std::borrow::Cow<'_, [u8]>>>) -> Result<T, StoreError>,
    >(
        &self,
        _child: Option<&ChildInfo>,
        _key: &[u8],
        _receive: &mut R,
    ) -> Result<T, StoreError> {
        Err(StoreError::MalformedPage)
    }
}

fn key(tag: u8) -> Vec<u8> {
    vec![0x52, tag]
}

fn opened(store: &Store, header: &Header) -> BlockTrie<FlatStorage> {
    Backend::state_at(store, header.hash(), TrieCacheContext::Untrusted).unwrap()
}

/// The child of `parent` writing `main` and `children`, imported as the SDK client imports it.
fn child(
    store: &Store,
    parent: &Header,
    main: StorageCollection,
    children: ChildStorageCollection,
    leaf: NewBlockState,
) -> Header {
    let infos: Vec<_> = children.iter().map(|(key, _)| ChildInfo::new_default(key)).collect();
    // reason: `infos` holds one info per child in `children`, built from it above.
    let root = opened(store, parent)
        .full_storage_root(
            main.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
            infos.iter().zip(&children).map(|(info, (_, rows))| {
                (info, rows.iter().map(|(key, value)| (key.as_slice(), value.as_deref())))
            }),
            StateVersion::V1,
        )
        .0;
    let header = Header {
        number: parent.number + 1,
        parent_hash: parent.hash(),
        state_root: root,
        extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V0),
        digest: sp_runtime::generic::Digest::default(),
    };
    let mut operation = store.begin_operation().unwrap();
    store.begin_state_operation(&mut operation, header.parent_hash).unwrap();
    update_storage(&mut operation, main, children, StateVersion::V1).unwrap();
    operation.set_block_data(header.clone(), Some(Vec::new()), None, None, leaf).unwrap();
    store.commit_operation(operation).unwrap();
    header
}

/// A closed historical block's and an unfinalized block's repeated reads, through two States
/// `state_at` built separately, reach the source at most once per key.
#[test]
fn value_cache_answers_repeats_from_one_source_read() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let first = child(
        &store,
        &chain.headers[0],
        vec![(key(0), Some(vec![1; 40])), (key(1), Some(vec![1; 4]))],
        Vec::new(),
        NewBlockState::Best,
    );
    let second =
        child(&store, &first, vec![(key(2), Some(vec![2; 40]))], Vec::new(), NewBlockState::Best);
    finalize(&store, &[&first, &second], chain.justify(&second), Vec::new()).unwrap();
    let closed = store.close().unwrap().expect("the first history point closes");
    assert!(closed.contains(&first.number));
    let third = child(
        &store,
        &second,
        vec![(key(3), Some(vec![3; 40])), (key(0), None)],
        Vec::new(),
        NewBlockState::Best,
    );
    let keys = [key(0), key(1), key(2), key(3)];
    // The head's cached values outlive its advances. The import of `first` read keys 0 and 1 at
    // its parent, the head then, to find the leaves its writes reach, and each advance since
    // updated them in place, so at `third`, the head now, only keys 2 and 3 reach the source.
    for (header, expected, sourced) in [
        (&first, [Some(vec![1; 40]), Some(vec![1; 4]), None, None], 4),
        (&third, [None, Some(vec![1; 4]), Some(vec![2; 40]), Some(vec![3; 40])], 2),
    ] {
        let states = [opened(&store, header), opened(&store, header)];
        crate::probe::tests::clear(crate::probe::Site::ValueRead);
        for _ in 0_u8..3 {
            for state in &states {
                let answers: Vec<_> = keys.iter().map(|key| state.storage(key).unwrap()).collect();
                assert_eq!(answers, expected, "block {}", header.number);
            }
        }
        assert_eq!(
            crate::probe::tests::counted(crate::probe::Site::ValueRead),
            sourced,
            "block {}: each key reaches the source at most once",
            header.number
        );
    }
}

/// Two sibling forks at one height and their finalized parent write one key differently in the
/// main trie and in two child tries; every block and trie answers its own value, from the cache
/// on the second pass.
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
    let parent =
        child(&store, &chain.headers[0], parent_main, parent_children, NewBlockState::Best);
    finalize(&store, &[&parent], chain.justify(&parent), Vec::new()).unwrap();
    let (left_main, left_children) = writes(&same, &[&first, &second], 2);
    let left = child(&store, &parent, left_main, left_children, NewBlockState::Best);
    let (right_main, right_children) = writes(&same, &[&first, &second], 4);
    let right = child(&store, &parent, right_main, right_children, NewBlockState::Normal);
    assert_eq!(left.number, right.number);
    let tries = [None, Some(ChildInfo::new_default(&first)), Some(ChildInfo::new_default(&second))];
    let blocks = [(&parent, 1), (&left, 2), (&right, 4)];
    let states: Vec<_> =
        blocks.iter().map(|(header, tag)| (opened(&store, header), *tag)).collect();
    for pass in 0_u8..2 {
        crate::probe::tests::clear(crate::probe::Site::ValueRead);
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
        if pass == 1 {
            assert_eq!(
                crate::probe::tests::counted(crate::probe::Site::ValueRead),
                0,
                "the second pass answers from the cache"
            );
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
fn read_trie(
    state: &BlockTrie<FlatStorage>,
    trie: Option<&ChildInfo>,
    same: &[u8],
) -> Option<Vec<u8>> {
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
/// point method as the source does, a failed read leaves no entry, and the second pass reaches
/// no source; `:code`'s hash comes from code identity, never a value read.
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
    let block = child(
        &store,
        &chain.headers[0],
        outcome_rows(&empty, &small, &large),
        vec![(name.clone(), outcome_rows(&empty, &small, &large))],
        NewBlockState::Best,
    );
    let later =
        child(&store, &block, vec![(key(0x20), Some(vec![1]))], Vec::new(), NewBlockState::Best);
    finalize(&store, &[&block, &later], chain.justify(&later), Vec::new()).unwrap();
    let state = opened(&store, &block);
    for read in [small.clone(), absent.clone()] {
        // reason: only the source fails, so an error shows that the read missed the cache.
        let answer = state.flat().cached(&Failing, None, &read, &mut |value| {
            Ok(value.map(|value| value.bytes.into_owned()))
        });
        assert!(answer.is_err(), "the source's failure propagates");
    }
    let keys = [empty.clone(), absent.clone(), small.clone(), large.clone()];
    for pass in 0_u8..2 {
        crate::probe::tests::clear(crate::probe::Site::ValueRead);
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
        if pass == 1 {
            assert_eq!(
                crate::probe::tests::counted(crate::probe::Site::ValueRead),
                0,
                "the second pass answers from the cache"
            );
        }
    }
    let code = chain.storage().top[sp_storage::well_known_keys::CODE].clone();
    crate::probe::tests::clear(crate::probe::Site::ValueRead);
    assert_eq!(
        state.storage_hash(sp_storage::well_known_keys::CODE).unwrap(),
        Some(BlakeTwo256::hash(&code))
    );
    assert_eq!(
        crate::probe::tests::counted(crate::probe::Site::ValueRead),
        0,
        "code's hash reads no value"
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
    while tip.number % crate::store::SEGMENT_BLOCKS != crate::store::SEGMENT_BLOCKS - 1 {
        tip = child(store, &tip, Vec::new(), Vec::new(), NewBlockState::Best);
        headers.push(tip.clone());
    }
    let refs: Vec<&Header> = headers.iter().collect();
    finalize(store, &refs, chain.justify(&tip), Vec::new()).unwrap();
    let mut closed = None;
    while let Some(range) = store.close().unwrap() {
        closed = Some(range);
    }
    assert!(closed.expect("segment boundary closes").contains(&tip.number));
    tip
}

fn assert_matches_model(
    state: &BlockTrie<FlatStorage>,
    child_info: &ChildInfo,
    keys: &[Vec<u8>],
    main_model: &std::collections::BTreeMap<Vec<u8>, Vec<u8>>,
    child_model: &std::collections::BTreeMap<Vec<u8>, Vec<u8>>,
) {
    for key in keys {
        let expected = main_model.get(key).cloned();
        assert_eq!(state.storage(key).unwrap(), expected, "main storage {key:?}");
        assert_eq!(state.exists_storage(key).unwrap(), expected.is_some(), "main exists {key:?}");
        assert_eq!(
            state.storage_hash(key).unwrap(),
            expected.as_deref().map(BlakeTwo256::hash),
            "main hash {key:?}"
        );
        let child_expected = child_model.get(key).cloned();
        assert_eq!(
            state.child_storage(child_info, key).unwrap(),
            child_expected,
            "child storage {key:?}"
        );
        assert_eq!(
            state.exists_child_storage(child_info, key).unwrap(),
            child_expected.is_some(),
            "child exists {key:?}"
        );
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
    let child_info = ChildInfo::new_default(&child_name);
    let keys = [map_key(0x61, 1), map_key(0x61, 2), map_key(0x61, 3), map_key(0x61, 4)];
    let (chain, directory) = (Signed::new(), shukuzo_test_utils::directory::scratch());
    let store = chain.open(directory.path(), None);
    let mut main_a = std::collections::BTreeMap::new();
    let mut child_a = std::collections::BTreeMap::new();
    let init_main = vec![(keys[0].clone(), Some(vec![1; 40])), (keys[1].clone(), Some(vec![2; 8]))];
    let init_child = vec![(keys[0].clone(), Some(vec![9; 40]))];
    apply_model(&mut main_a, &init_main);
    apply_model(&mut child_a, &init_child);
    let first = child(
        &store,
        &chain.headers[0],
        init_main,
        vec![(child_name.clone(), init_child)],
        NewBlockState::Best,
    );
    let base = close_through_segment(&store, &chain, &chain.headers[0], vec![first.clone()]);
    let pinned = opened(&store, &first);
    let (base_main, base_child) = (main_a.clone(), child_a.clone());

    assert_matches_model(&opened(&store, &base), &child_info, &keys, &main_a, &child_a);
    let w1_main = vec![(keys[1].clone(), Some(vec![22; 40])), (keys[2].clone(), Some(vec![3; 8]))];
    let w1_child = vec![(keys[0].clone(), Some(vec![10; 40]))];
    apply_model(&mut main_a, &w1_main);
    apply_model(&mut child_a, &w1_child);
    let a1 =
        child(&store, &base, w1_main, vec![(child_name.clone(), w1_child)], NewBlockState::Best);
    crate::probe::tests::clear(crate::probe::Site::ValueRead);
    assert_matches_model(&opened(&store, &a1), &child_info, &keys, &main_a, &child_a);
    assert_eq!(
        crate::probe::tests::counted(crate::probe::Site::ValueRead),
        0,
        "advancing head answers all warmed keys without source reads"
    );

    let w2_main = vec![(keys[1].clone(), None)];
    apply_model(&mut main_a, &w2_main);
    let a2 = child(&store, &a1, w2_main, Vec::new(), NewBlockState::Best);
    crate::probe::tests::clear(crate::probe::Site::ValueRead);
    assert_matches_model(&opened(&store, &a2), &child_info, &keys, &main_a, &child_a);
    assert_eq!(
        crate::probe::tests::counted(crate::probe::Site::ValueRead),
        0,
        "head deletion updates cached entry in place"
    );

    let (mut main_b, mut child_b) = (base_main.clone(), base_child.clone());
    let wb1 = vec![(keys[0].clone(), Some(vec![77; 40])), (keys[3].clone(), Some(vec![88; 8]))];
    apply_model(&mut main_b, &wb1);
    let b1 = child(&store, &base, wb1, Vec::new(), NewBlockState::Normal);
    assert_matches_model(&opened(&store, &b1), &child_info, &keys, &main_b, &child_b);
    assert_matches_model(&opened(&store, &a2), &child_info, &keys, &main_a, &child_a);

    let main_b1 = main_b.clone();
    let wb2 = vec![(keys[0].clone(), None)];
    let wb2_child = vec![(keys[0].clone(), None)];
    apply_model(&mut main_b, &wb2);
    apply_model(&mut child_b, &wb2_child);
    let b2 = child(&store, &b1, wb2, vec![(child_name, wb2_child)], NewBlockState::Best);
    assert_matches_model(&opened(&store, &b2), &child_info, &keys, &main_b, &child_b);
    assert_eq!(store.revert(1, false).unwrap().0, 1);
    assert_matches_model(&opened(&store, &b1), &child_info, &keys, &main_b1, &base_child);
    assert_matches_model(&pinned, &child_info, &keys, &base_main, &base_child);
}

fn head_read_samples(registry: &substrate_prometheus_endpoint::Registry) -> u64 {
    let mut total = 0;
    for family in registry.gather() {
        if family.get_name() != "shukuzo_state_read_time" {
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
        Vec::new(),
        Some(crate::pruning::Pruning::default()),
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: crate::store::tests::pools(),
            budgets: crate::Budgets { cache_bytes: 16 << 20 },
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

/// Reads above the finalized head short-circuit absent 32-byte prefixes via the finalized merkle
/// table without probing flat storage, while still returning brand-new prefixes written in
/// unfinalized blocks.
#[test]
fn finalized_head_merkle_short_circuits_absent_base_without_hiding_unfinalized_prefix() {
    let existing = map_key(0x71, 1);
    let unfinalized_only = map_key(0x72, 1);
    let absent_prefix = map_key(0x73, 1);
    let (chain, directory) = (Signed::new(), shukuzo_test_utils::directory::scratch());
    let store = chain.open(directory.path(), None);
    let first = child(
        &store,
        &chain.headers[0],
        vec![(existing.clone(), Some(vec![5; 16]))],
        Vec::new(),
        NewBlockState::Best,
    );
    let base = close_through_segment(&store, &chain, &chain.headers[0], vec![first]);
    let tip = child(
        &store,
        &base,
        vec![(unfinalized_only.clone(), Some(vec![9; 16]))],
        Vec::new(),
        NewBlockState::Best,
    );
    let state = opened(&store, &tip);
    assert_eq!(state.storage(&existing).unwrap(), Some(vec![5; 16]));
    assert_eq!(state.storage(&unfinalized_only).unwrap(), Some(vec![9; 16]));
    let (_, counts) = crate::state::kept::reads::tests::measure(|| {
        assert_eq!(state.storage(&absent_prefix).unwrap(), None);
    });
    assert_eq!(counts.flat_probes, 0, "absent finalized prefix should not probe state.redb");
}
