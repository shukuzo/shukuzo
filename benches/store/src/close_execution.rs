//! Closes a historical span, 32..=62, rewriting 64 of 4,096 keys per block. The run's trie
//! and checked changes are prepared before counting; the call spills its last interval,
//! writes native history files and records the span through the ordinary execution path.

use crate::{generated, persisted};
use parity_scale_codec::Encode as _;
use sc_client_api::backend::{Backend as _, TrieCacheContext};
use shukuzo_core::merkle::StorageBytes;
use shukuzo_store::Store;
use shukuzo_store::execution::{Backend, Response, Run};
use shukuzo_test_utils::bench::bench;
use shukuzo_test_utils::directory::Scratch;
use sp_state_machine::{Backend as _, StorageChanges};
use sp_storage::StateVersion;
use std::sync::Arc;

const CALLS: u32 = 2;

pub(crate) fn run() {
    let mut spans: Vec<_> = (0..=CALLS).map(|_| awaiting()).collect();
    let before = persisted::names(spans[1].0.path());
    let mut pending = spans.iter_mut();
    bench("close a historical span", CALLS, || {
        pending.next().unwrap().2.record_history().unwrap();
    });
    let files = persisted::produced(spans[1].0.path(), &before);
    assert_ne!(files, []);
    for (name, bytes) in &files {
        println!("historical output {} {} bytes", name.display(), bytes.len());
    }
    for (directory, store, run) in &spans {
        assert_eq!((run.parent(), run.number()), (62, 62));
        assert_eq!(store.head().unwrap().0, 62);
        assert_eq!(persisted::produced(directory.path(), &before), files);
    }
}

fn awaiting() -> (Scratch, Arc<Store>, Run) {
    let (directory, store, headers) = generated::store(62);
    let parent = &headers[1];
    assert_eq!(parent.number, 31);
    let state = store.state_at(parent.hash(), TrieCacheContext::Untrusted).unwrap();
    let mut response = Response::default();
    response.main.extend(state.pairs(Default::default()).unwrap().map(|pair| {
        let (key, value) = pair.unwrap();
        shukuzo_store::execution::StoredRow {
            key,
            value: StorageBytes { hashed: value.len() >= 33, bytes: value },
        }
    }));
    drop(state);
    let boundary = Backend::received(Arc::clone(&store), parent.number).unwrap().unwrap();
    let pool = boundary.pool(1 << 20).unwrap();
    pool.insert(&response).unwrap();
    let backend = boundary.position(pool.complete().unwrap(), 1 << 20).unwrap();
    let mut run = Run::new(Arc::clone(&backend), 1 << 20).unwrap();
    for pair in headers[1..].windows(2) {
        let scope = backend.scope();
        let state = backend.state_at(pair[0].hash(), TrieCacheContext::Untrusted).unwrap();
        let main = generated::written(pair[1].number)
            .map(|key| (key, Some(pair[1].number.encode())))
            .collect::<Vec<_>>();
        let (root, transaction) =
            state.full_storage_root(
                main.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                core::iter::empty::<(
                    &sp_storage::ChildInfo,
                    core::iter::Empty<(&[u8], Option<&[u8]>)>,
                )>(),
                StateVersion::V1,
            );
        assert_eq!(root, pair[1].state_root);
        let changes = StorageChanges {
            main_storage_changes: main,
            child_storage_changes: Vec::new(),
            offchain_storage_changes: Default::default(),
            transaction,
            transaction_storage_root: root,
            transaction_index_changes: Vec::new(),
        };
        let prepared = scope.finish(state.root(), &changes, StateVersion::V1).unwrap();
        drop(state);
        run.apply(&pair[1].hash(), changes, prepared, Vec::new(), StateVersion::V1).unwrap();
    }
    assert_eq!((run.parent(), run.number()), (31, 62));
    (directory, store, run)
}
