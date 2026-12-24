//! Verifies and persists one complete initial state in an already open empty store. Root
//! rejection stops the same import before commit, including staging and rollback; the SDK
//! memory import persists nothing. Row counts include runtime code. Opening and input copies
//! stay outside these operations; their writes are counted separately from instructions.

use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use shukuzo_store::pruning::Pruning;
use shukuzo_store::{ErrorKind, Row, StoreError, testing};
use sp_storage::{StateVersion, Storage};

use crate::finalization;

const CALLS: u32 = 1;

pub(crate) fn run() {
    for rows in [1, 16, 256] {
        let inputs = finalization::inputs(rows - 1, 1, 1, false);
        assert_eq!(inputs.state.len(), rows as usize);
        let mut native: Vec<_> = (0..2 * (CALLS + 1))
            .map(|index| {
                let directory = shukuzo_test_utils::directory::scratch();
                let store = testing::open(
                    directory.path(),
                    inputs.chain.clone(),
                    Some(Pruning::default()),
                    shukuzo_store::sync::issue,
                );
                let mut rows: Vec<Row> = inputs.rows().collect();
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
        let mut sdk: Vec<_> = (0..=CALLS)
            .map(|_| {
                let children_default = Default::default();
                (finalization::sdk_empty(), Storage { top: inputs.state.clone(), children_default })
            })
            .collect();
        let (native, rejected) = native.split_at_mut((CALLS + 1) as usize);
        let finalized = &inputs.finalized[0];
        let mut awaiting = native.iter_mut();
        shukuzo_test_utils::bench::bench(
            &format!("verify and persist {rows} bootstrap rows at the first kept block"),
            CALLS,
            || {
                let (store, rows, _) = awaiting.next().unwrap();
                let rows = core::mem::take(rows);
                let _import = store.import_lock().write();
                let proven =
                    store.bootstrap(rows.into_iter().map(Ok), finalized.header(), None).unwrap();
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
                    .bootstrap(rows.into_iter().map(Ok), finalized.header(), None)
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
    }
}
