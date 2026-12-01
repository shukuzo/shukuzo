//! The storage diff of one block: the main-trie keys whose values differ from its parent's, with
//! their values, as `archive_v1_storageDiff` reads them. The store holds the committed Finney
//! slice's first state and its blocks through the first justified one.

use crate::generated;
use core::num::NonZeroU32;
use core::ops::ControlFlow;
use parity_scale_codec::Encode as _;
use sc_client_api::backend::{Backend as _, TrieCacheContext};
use shukuzo_core::merkle::StorageBytes;
use shukuzo_store::chain::Request;
use shukuzo_store::runtime::Code;
use shukuzo_store::{Store, Unfinalized};
use shukuzo_test_support::slice;
use shukuzo_test_utils::bench::bench;
use sp_core::traits::CallContext;
use sp_state_machine::Backend as _;
use sp_storage::ChildInfo;
use sp_storage::well_known_keys::CODE;
use std::sync::Arc;

pub(crate) fn run() {
    // The store's reads run on the calling thread; closing has its own thread.
    let pool = Arc::new(
        rayon::ThreadPoolBuilder::new().num_threads(1).use_current_thread().build().unwrap(),
    );
    let closing = Arc::new(rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap());
    let directory = shukuzo_test_utils::directory::scratch();
    let executor = shukuzo_test_support::runtime::executor(sc_executor::DEFAULT_HEAP_ALLOC_PAGES);
    let (chain, _) = Request::new(&slice::document(), &executor, NonZeroU32::new(32)).unwrap();
    let store = Store::open(
        directory.path(),
        chain,
        Vec::new(),
        None,
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            pools: shukuzo_store::Pools { state: pool, closing, sync: shukuzo_store::sync::issue },
            budgets: shukuzo_store::Budgets {
                cache_bytes: generated::CACHE_BYTES,
                open_files: NonZeroU32::new(64).unwrap(),
            },
        },
        None,
        &crate::RANDOMNESS,
    )
    .unwrap();
    let slice = slice::slice();
    let mut authorities = store.authority_set();
    let (first, justification) = &slice.first;
    let finalized =
        authorities.advance(core::slice::from_ref(first), Some(justification)).unwrap().unwrap();
    let threshold = Code::new(&slice.state[&None][CODE], &executor)
        .unwrap()
        .version()
        .state_version()
        .state_value_threshold();
    let rows = slice.state.iter().flat_map(|(child, trie)| {
        trie.iter().map(move |(key, value)| {
            let hashed = threshold.is_some_and(|threshold| value.len() >= threshold as usize);
            Ok(shukuzo_store::Row {
                child: child.as_deref().map(ChildInfo::new_default),
                key: key.clone(),
                value: StorageBytes { hashed, bytes: value.clone() },
            })
        })
    });
    {
        let _import = store.import_lock().write();
        let _ = store.bootstrap(rows, &finalized, None).unwrap();
    }

    let justified = slice.blocks.iter().position(|block| block.justification.is_some()).unwrap();
    let blocks = &slice.blocks[..=justified];
    let headers = blocks.iter().map(|block| block.header.clone()).collect::<Vec<_>>();
    let last =
        authorities.advance(&headers, blocks[justified].justification.as_deref()).unwrap().unwrap();
    let mut finalized = vec![last];
    for header in headers.iter().rev().skip(1) {
        let parent = finalized.last().unwrap().parent(header.clone()).unwrap();
        finalized.push(parent);
    }
    for ((block, mut changes), finalized) in
        blocks.iter().zip(slice.changes.iter().cloned()).zip(finalized.iter().rev())
    {
        store.close_each(|| (), |(), _| {}).unwrap();
        let _import = store.import_lock().write();
        let (state_version, extrinsics_version) = {
            let selected = store.state().unwrap().code(CallContext::Onchain).unwrap();
            let version = selected.code().version();
            (version.state_version(), version.extrinsics_root_state_version())
        };
        let main = changes.remove(&None).into_iter().flatten().collect();
        let children = changes.into_iter().map(|(child, rows)| (child.unwrap(), rows)).collect();
        let unfinalized = Unfinalized::new(
            block.header.clone(),
            main,
            children,
            state_version,
            shukuzo_store::Parents::seeded(shukuzo_store::SeedableRandomState::fixed()),
        );
        let _ = store
            .commit(
                shukuzo_store::Candidate {
                    changes: unfinalized,
                    body: block.body.encode(),
                    version: extrinsics_version,
                },
                finalized,
            )
            .unwrap();
    }

    let [parent, header] = &headers[justified - 1..] else {
        panic!("the first justified block has a parent among the slice's blocks")
    };
    let state = store.state_at(header.hash(), TrieCacheContext::Untrusted).unwrap();
    let previous = store.state_at(parent.hash(), TrieCacheContext::Untrusted).unwrap();

    bench("storage diff of one block", 10, || {
        let ControlFlow::Continue(Some(keys)) =
            state.transition_keys(&previous, parent.number, &|| false).unwrap()
        else {
            panic!("the block's transition is held")
        };
        let mut diff = Vec::new();
        let mut after = None;
        while let ControlFlow::Continue(Some(key)) =
            keys.next(None, &[], after.as_deref(), &|| false).unwrap()
        {
            let value = state.storage(&key).unwrap();
            if value != previous.storage(&key).unwrap() {
                diff.push((key.clone(), value));
            }
            after = Some(key);
        }
        diff
    });
}
