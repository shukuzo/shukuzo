//! Verifies and persists one complete initial state in an already open empty store. Root
//! rejection stops the same import before commit, including staging and rollback; the SDK
//! memory import persists nothing. Row counts include runtime code. Opening and input copies
//! stay outside these operations; their writes are counted separately from instructions.

use sc_client_api::backend::{
    Backend as _, BlockImportOperation as _, NewBlockState, TrieCacheContext,
};
use shukuzo_core::merkle::StorageBytes;
use shukuzo_store::pruning::Pruning;
use shukuzo_store::{ErrorKind, Row, Store, StoreError};
use sp_blockchain::HeaderBackend as _;
use sp_state_machine::Backend as _;
use sp_storage::{StateVersion, Storage};

use crate::{finalization, generated};

const CALLS: u32 = 1;

pub(crate) fn run() {
    for rows in [1, 16, 256] {
        let mut prepared = Vec::with_capacity(2);
        shukuzo_test_utils::bench::bench(
            &format!("prepare bootstrap inputs containing {rows} state rows"),
            1,
            || {
                prepared.push(finalization::inputs(rows - 1, 1, 1, false));
            },
        );
        let inputs = prepared.pop().unwrap();
        drop(prepared);
        assert_eq!(inputs.state.len(), rows as usize);
        let mut prepared = Vec::with_capacity(2);
        shukuzo_test_utils::bench::bench(
            &format!("prepare bootstrap of {rows} rows into empty databases"),
            1,
            || {
                let native: Vec<_> = (0..2 * (CALLS + 1))
                    .map(|index| {
                        let directory = shukuzo_test_utils::directory::scratch();
                        let store = Store::open(
                            directory.path(),
                            inputs.chain.clone(),
                            Some(Pruning::default()),
                            shukuzo_store::Resources {
                                hasher: shukuzo_store::SeedableRandomState::fixed(),
                                effects: shukuzo_store::sync::issue,
                                budgets: shukuzo_store::Budgets {
                                    cache_bytes: generated::CACHE_BYTES,
                                },
                            },
                            None,
                            &crate::RANDOMNESS,
                        )
                        .unwrap();
                        let mut rows: Vec<Row> = inputs
                            .state
                            .iter()
                            .map(|(key, value)| Row {
                                child: None,
                                key: key.clone(),
                                value: StorageBytes {
                                    hashed: value.len() >= 33,
                                    bytes: value.clone(),
                                },
                            })
                            .collect();
                        if index > CALLS {
                            let code = rows
                                .iter_mut()
                                .find(|row| row.key.as_slice() == sp_storage::well_known_keys::CODE)
                                .unwrap();
                            *code.value.bytes.last_mut().unwrap() ^= 1;
                        }
                        (store, rows, directory)
                    })
                    .collect();
                let sdk: Vec<_> = (0..=CALLS)
                    .map(|_| {
                        (
                            finalization::sdk_empty(),
                            Storage {
                                top: inputs.state.clone(),
                                children_default: Default::default(),
                            },
                        )
                    })
                    .collect();
                prepared.push((native, sdk));
            },
        );
        let (mut native, mut sdk) = prepared.pop().unwrap();
        drop(prepared);
        let (native, rejected) = native.split_at_mut((CALLS + 1) as usize);
        for (store, _, _) in native.iter() {
            assert_eq!(store.head(), None);
        }
        let finalized = &inputs.finalized[0];
        let mut awaiting = native.iter_mut();
        shukuzo_test_utils::bench::bench(
            &format!("verify and persist {rows} bootstrap rows at the first kept block"),
            CALLS,
            || {
                let (store, rows, _) = awaiting.next().unwrap();
                let rows = core::mem::take(rows);
                let _import = store.import_lock().write();
                let proven = store
                    .bootstrap(
                        rows.into_iter().map(Ok),
                        finalized.header(),
                        finalized.justification(),
                        None,
                    )
                    .unwrap();
                assert_eq!(proven.values().root(), finalized.header().state_root);
                proven
            },
        );
        let mut awaiting = rejected.iter_mut();
        shukuzo_test_utils::bench::bench(
            &format!(
                "verify and reject {rows} bootstrap rows with a mismatching root before commit"
            ),
            CALLS,
            || {
                let (store, rows, _) = awaiting.next().unwrap();
                let rows = core::mem::take(rows);
                let _import = store.import_lock().write();
                let error = store
                    .bootstrap(
                        rows.into_iter().map(Ok),
                        finalized.header(),
                        finalized.justification(),
                        None,
                    )
                    .unwrap_err();
                assert_eq!(error.kind(), ErrorKind::Source);
                assert!(
                    matches!(error, StoreError::StateRootMismatch { block, found: _ } if block == finalized.header().number),
                    "{error:?}"
                );
                error
            },
        );
        let mut awaiting = sdk.iter_mut();
        shukuzo_test_utils::bench::bench(
            &format!(
                "build the root and import {rows} initial state rows into SDK memory without persistence"
            ),
            CALLS,
            || {
                let (backend, storage) = awaiting.next().unwrap();
                let mut operation = backend.begin_operation().unwrap();
                let root =
                    operation.reset_storage(core::mem::take(storage), StateVersion::V1).unwrap();
                assert_eq!(root, finalized.header().state_root);
                operation
                    .set_block_data(
                        finalized.header().clone(),
                        None,
                        None,
                        None,
                        NewBlockState::Final,
                    )
                    .unwrap();
                backend.commit_operation(operation).unwrap();
            },
        );
        for (store, _, _) in rejected.iter() {
            assert_eq!(store.head(), None);
            let _import = store.import_lock().write();
            let rows = inputs.state.iter().map(|(key, value)| {
                Ok(Row {
                    child: None,
                    key: key.clone(),
                    value: StorageBytes { hashed: value.len() >= 33, bytes: value.clone() },
                })
            });
            let _ =
                store.bootstrap(rows, finalized.header(), finalized.justification(), None).unwrap();
        }
        for (store, rows, _) in native.iter().chain(rejected.iter()) {
            assert_eq!(rows.as_slice(), []);
            assert_eq!(store.head(), Some((finalized.header().number, finalized.hash())));
            for (key, value) in &inputs.state {
                assert_eq!(store.value(&finalized.hash(), key).unwrap().as_ref(), Some(value));
            }
        }
        for (backend, _) in &sdk {
            assert_eq!(backend.blockchain().info().finalized_hash, finalized.hash());
            let state = backend.state_at(finalized.hash(), TrieCacheContext::Untrusted).unwrap();
            for (key, value) in &inputs.state {
                assert_eq!(state.storage(key).unwrap().as_ref(), Some(value));
            }
        }
    }
}
