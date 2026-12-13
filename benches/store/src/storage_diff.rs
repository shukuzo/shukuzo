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
use shukuzo_store::{Materialized, Store};
use shukuzo_test_support::slice;
use shukuzo_test_utils::bench::bench;
use sp_state_machine::Backend as _;
use sp_storage::ChildInfo;
use sp_storage::well_known_keys::CODE;

pub(crate) fn run() {
    let directory = shukuzo_test_utils::directory::scratch();
    let executor = shukuzo_test_support::runtime::executor();
    let (chain, _) =
        Request::new(&slice::document(), &executor, NonZeroU32::new(32), None).unwrap();
    let store = Store::open(
        directory.path(),
        chain,
        None,
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            effects: shukuzo_store::sync::issue,
            budgets: shukuzo_store::Budgets { cache_bytes: generated::CACHE_BYTES },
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
        let _ = store.bootstrap(rows, finalized.header(), finalized.justification(), None).unwrap();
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
        store.close_all().unwrap();
        let _import = store.import_lock().write();
        let main = changes.remove(&None).into_iter().flatten().collect();
        let children = changes.into_iter().map(|(child, rows)| (child.unwrap(), rows)).collect();
        let state = store.state().unwrap();
        let received =
            Materialized::received(&state, block.header.clone(), main, children).unwrap();
        store.commit(received, block.body.encode(), finalized.justification()).unwrap();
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
