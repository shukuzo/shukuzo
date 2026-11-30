//! A complete raw-state history with both closed files and an open head.

use core::num::NonZeroU32;
use shukuzo_core::merkle::StorageBytes;
use shukuzo_node::service;
use shukuzo_store::chain::Request;
use shukuzo_store::pruning::Pruning;
use shukuzo_store::runtime::HostFunctions;
use shukuzo_store::{Candidate, Parents, SeedableRandomState, Store, Unfinalized};
use shukuzo_test_support::{history, runtime, spec};
use shukuzo_test_utils::directory::Scratch;
use sp_runtime::traits::BlakeTwo256;
use sp_storage::StateVersion;
use sp_storage::well_known_keys::CODE;
use sp_trie::{LayoutV1, TrieConfiguration as _};
use std::collections::BTreeMap;
use std::sync::Arc;

const KEYS: u32 = 10_000;
const LAST: u32 = 64;
const WRITES: u32 = 16;
const VERSION: StateVersion = StateVersion::V1;

fn key(index: u32) -> Vec<u8> {
    [&[0x41; 32][..], &index.to_be_bytes()].concat()
}

fn writes(block: u32) -> impl Iterator<Item = (Vec<u8>, Vec<u8>)> {
    let start = (block - 1) * WRITES;
    (start..start + WRITES).map(move |index| (key(index), block.to_le_bytes().to_vec()))
}

/// A fresh store retaining the whole history of every key the query can return.
pub(crate) fn complete(blocks_per_file: u32) -> (Scratch, Arc<Store>) {
    let mut top: BTreeMap<_, _> =
        (0..KEYS).map(|index| (key(index), 0_u32.to_le_bytes().to_vec())).collect();
    let code = runtime::metadata_code(1, 1, runtime::empty_metadata());
    let _ = top.insert(CODE.to_vec(), code);
    let mut snapshot = top.clone();
    let roots =
        core::iter::once(LayoutV1::<BlakeTwo256>::trie_root(&top)).chain((1..=LAST).map(|block| {
            snapshot.extend(writes(block));
            LayoutV1::<BlakeTwo256>::trie_root(&snapshot)
        }));
    let headers = history::chain(0, Default::default(), roots);
    let forks = headers
        .iter()
        .map(|header| spec::fork(u64::from(header.number), (header.hash(), header.number)))
        .collect::<Vec<_>>();
    let document = serde_json::to_vec(&spec::document("flight-state", top, &forks)).unwrap();
    let executor = runtime::executor::<HostFunctions>(sc_executor::DEFAULT_HEAP_ALLOC_PAGES);
    let (chain, storage) =
        Request::new(&document, &executor, NonZeroU32::new(blocks_per_file)).unwrap();
    assert_eq!(chain.genesis(), &headers[0]);
    let directory = shukuzo_test_utils::directory::scratch();
    let hasher = SeedableRandomState::fixed();
    let pool = || Arc::new(rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap());
    let store = Store::open(
        directory.path(),
        chain,
        Vec::new(),
        Some(Pruning::default()),
        shukuzo_store::Resources {
            hasher,
            pools: shukuzo_store::Pools {
                state: pool(),
                closing: pool(),
                sync: shukuzo_store::sync::issue,
            },
            budgets: shukuzo_store::Budgets {
                cache_bytes: service::CACHE_BYTES,
                open_files: service::OPEN_FILES,
            },
        },
        None,
        &crate::RANDOMNESS,
    )
    .unwrap();

    let mut authorities = store.authority_set();
    let mut finalizations = headers
        .iter()
        .map(|header| authorities.advance(core::slice::from_ref(header), None).unwrap().unwrap());
    let body = history::empty_body();
    {
        let _import = store.import_lock().write();
        let rows = storage.top.into_iter().map(|(key, bytes)| {
            Ok(shukuzo_store::Row {
                child: None,
                key,
                value: StorageBytes { hashed: bytes.len() >= 33, bytes },
            })
        });
        let _ = store.bootstrap(rows, &finalizations.next().unwrap(), Some(&body)).unwrap();
    }
    for finalized in finalizations {
        store.close_each(|| (), |(), _| {}).unwrap();
        let header = finalized.header();
        let main = writes(header.number).map(|(key, value)| (key, Some(value))).collect();
        let _import = store.import_lock().write();
        let _ = store
            .commit(
                Candidate {
                    changes: Unfinalized::new(
                        header.clone(),
                        main,
                        Vec::new(),
                        VERSION,
                        Parents::seeded(hasher),
                    ),
                    body: body.clone(),
                    version: VERSION,
                },
                &finalized,
            )
            .unwrap();
    }
    assert_eq!(store.first_complete_block(), Some(0));
    assert_eq!(store.finalized(None).unwrap().unwrap().header().number, LAST);
    (directory, store)
}
