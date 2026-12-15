//! Kept state read reuse tests.

use std::path::Path;
use std::sync::Arc;

use sc_client_api::backend::{Backend as _, TrieCacheContext};
use shukuzo_core::block::Header;
use shukuzo_test_support::spec;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::{Backend as _, InMemoryBackend};
use sp_storage::StateVersion;

use crate::{BlockTrie, Store};

type Delta = Vec<(Vec<u8>, Option<Vec<u8>>)>;

struct Fixture {
    store: Arc<Store>,
    headers: Vec<Header>,
    states: Vec<InMemoryBackend<BlakeTwo256>>,
}

fn key_of(index: u8) -> Vec<u8> {
    [[0x43; 32].as_slice(), &[index]].concat()
}

fn read_value(state: &BlockTrie, target: &[u8]) -> Option<Vec<u8>> {
    let flat = state.flat();
    crate::state::kept::value(
        &flat.publication,
        &flat.chain.genesis_hash(),
        flat.position().unwrap().number,
        &crate::state::kept::Target { child: None, key: target },
        &mut shukuzo_core::memory::Charge::default(),
        &mut |found| Ok(found.map(|value| value.bytes.into_owned())),
    )
    .unwrap()
}

fn closed_fixture(path: &Path) -> Fixture {
    let mut reference = sp_state_machine::new_in_mem::<BlakeTwo256>();
    let initial = (0..32)
        .map(|index| (key_of(index), Some(vec![index; 8])))
        .chain(core::iter::once((
            Vec::from(sp_storage::well_known_keys::CODE),
            Some(crate::store::tests::runtime_code()),
        )))
        .collect();
    reference.insert([(None, initial)], StateVersion::V1);
    let mut states = vec![reference.clone()];
    let mut headers = vec![Header {
        number: 28,
        parent_hash: sp_core::H256::zero(),
        state_root: *reference.root(),
        extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V1),
        digest: sp_runtime::Digest::default(),
    }];
    let mut deltas = Vec::new();
    for number in 29_u32..=33 {
        let byte = u8::try_from(number).unwrap();
        let delta: Delta = (0..8).map(|index| (key_of(index), Some(vec![byte; 8]))).collect();
        reference.insert([(None, delta.clone())], StateVersion::V1);
        headers.push(Header {
            number,
            parent_hash: headers.last().unwrap().hash(),
            state_root: *reference.root(),
            extrinsics_root: headers[0].extrinsics_root,
            digest: shukuzo_test_support::history::digest(u64::from(number)),
        });
        states.push(reference.clone());
        deltas.push(delta);
    }
    let forks: Vec<_> = headers
        .iter()
        .enumerate()
        .map(|(index, header)| {
            spec::fork(u64::try_from(index).unwrap(), (header.hash(), header.number))
        })
        .collect();
    let store = Store::open(
        path,
        crate::chain::tests::chain(&forks),
        None,
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            effects: crate::sync::testing::observed,
            budgets: crate::Budgets { cache_bytes: 256 << 20 },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    commit_fixture(&store, &headers, &states[0], deltas);
    Fixture { store, headers, states }
}

fn commit_fixture(
    store: &Store,
    headers: &[Header],
    initial_state: &InMemoryBackend<BlakeTwo256>,
    deltas: Vec<Delta>,
) {
    let mut authority = store.authority_set();
    let first = authority.advance(&headers[..1], None).unwrap().unwrap();
    {
        let _import_guard = store.import_lock().write();
        let rows = shukuzo_test_support::rows!(crate, initial_state, &[], StateVersion::V1);
        let _ = store.bootstrap(rows.into_iter(), first.header(), None).unwrap();
    }
    // reason: `headers[1..]` and `deltas` are pushed in lockstep for blocks 29..=33.
    for (header, delta) in headers[1..].iter().zip(deltas) {
        store.close_all().unwrap();
        let finalized = authority.advance(core::slice::from_ref(header), None).unwrap().unwrap();
        let _import_guard = store.import_lock().write();
        store
            .commit(
                crate::Materialized::received(
                    &store.state().unwrap(),
                    header.clone(),
                    delta,
                    Vec::new(),
                )
                .unwrap(),
                shukuzo_test_support::history::empty_body(),
                finalized.justification(),
            )
            .unwrap();
    }
    store.close_all().unwrap();
    assert!(store.core().published.load().published.drained() > headers[2].number);
}

#[test]
fn retained_closed_reads_reuse_sources() {
    let directory = shukuzo_test_utils::directory::scratch();
    let fixture = closed_fixture(directory.path());
    {
        let state =
            fixture.store.state_at(fixture.headers[0].hash(), TrieCacheContext::Untrusted).unwrap();
        for index in 0..32 {
            let entry_key = key_of(index);
            assert_eq!(
                read_value(&state, &entry_key),
                fixture.states[0].storage(&entry_key).unwrap()
            );
        }
    }
    let keys: Vec<_> = (0..=32).map(key_of).collect();
    // reason: `headers` and `states` are pushed together for blocks 28..=33, so `headers[..3]` bounds the zip.
    for (header, expected_state) in fixture.headers[..3].iter().zip(&fixture.states) {
        let state = fixture.store.state_at(header.hash(), TrieCacheContext::Untrusted).unwrap();
        let expected_values: Vec<_> =
            keys.iter().map(|entry_key| expected_state.storage(entry_key).unwrap()).collect();
        // reason: `expected_values` was mapped from `keys` with the same length.
        for (entry_key, want) in keys.iter().zip(&expected_values) {
            assert_eq!(&read_value(&state, entry_key), want);
        }
        // reason: `expected_values` was mapped from `keys` with the same length.
        for (entry_key, want) in keys.iter().zip(&expected_values) {
            let (actual, bytes) = crate::tests::allocated_bytes(|| read_value(&state, entry_key));
            let allocations = crate::tests::calls();
            assert_eq!(&actual, want);
            assert_eq!(allocations, usize::from(actual.is_some()));
            let capacity = match actual {
                Some(value) => value.capacity(),
                None => 0,
            };
            assert_eq!(bytes, capacity, "only the returned value allocates");
        }
    }
}
