//! A store warp-synced to the head of a chain whose every header is a hard fork, as the SDK syncs
//! one, so the blocks behind it arrive by backfill.

use parity_scale_codec::Encode;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use shukuzo_core::block::Header;
use shukuzo_store::Store;
use shukuzo_store::finality::WarpSyncFragment;
const BLOCKS_PER_FILE: u32 = 32;
use std::collections::BTreeMap;

use sp_core::Pair as _;
use sp_runtime::OpaqueExtrinsic;
use sp_storage::{StateVersion, Storage};

/// The seed of the one authority of each hard fork of the chains these stores follow.
pub(crate) const SEED: [u8; 32] = [1; 32];

/// The authority from `SEED`.
pub(crate) fn authority() -> sp_consensus_grandpa::AuthorityId {
    sp_consensus_grandpa::AuthorityPair::from_seed(&SEED).public().into()
}

/// Warp-syncs `store`, empty, to the last of `headers`, each header a hard fork of the set its
/// index names: the warp proof's fragments are every header, each justified by its own set, the
/// state import brings `state` under `version` with the last body of `bodies`, and backfill
/// brings the headers below it to the first with theirs, whose block files the store then writes.
pub(crate) fn warp(
    store: &std::sync::Arc<Store>,
    headers: &[Header],
    state: &BTreeMap<Vec<u8>, Vec<u8>>,
    version: StateVersion,
    bodies: &[Vec<OpaqueExtrinsic>],
) {
    let key = sp_consensus_grandpa::AuthorityPair::from_seed(&SEED);
    let fragments: Vec<_> = headers
        .iter()
        .enumerate()
        .map(|(set, header)| WarpSyncFragment {
            header: header.clone(),
            justification: shukuzo_test_support::justification::justification(
                header,
                core::slice::from_ref(&key),
                1,
                set as u64,
            ),
        })
        .collect();
    store.warp(&fragments).unwrap();
    let (last, gap) = headers.split_last().unwrap();
    let mut operation = store.begin_operation().unwrap();
    let _ = operation
        .reset_storage(
            Storage { top: state.clone(), children_default: Default::default() },
            version,
        )
        .unwrap();
    operation
        .set_block_data(
            last.clone(),
            Some(bodies[headers.len() - 1].clone()),
            None,
            None,
            NewBlockState::Final,
        )
        .unwrap();
    store.commit_operation(operation).unwrap();
    let _ = shukuzo_store::testing::record_ancestry(
        store,
        gap.iter()
            .enumerate()
            .rev()
            .filter(|(_, header)| header.number != 0)
            .map(|(index, header)| {
                (header.clone(), bodies[index].iter().map(Encode::encode).collect())
            })
            .collect(),
    )
    .unwrap();
    // Bound: each close takes one pending snapshot or complete range until none remain.
    while {
        let _closing = store.import_lock().upgradable_read();
        store.close().unwrap()
    }
    .is_some()
    {}
    let first = headers[0].number;
    for range in first / BLOCKS_PER_FILE..=last.number / BLOCKS_PER_FILE {
        let _ = shukuzo_store::testing::close_gap_blocks(
            store,
            first.max(range * BLOCKS_PER_FILE)..=range * BLOCKS_PER_FILE + BLOCKS_PER_FILE - 1,
        )
        .unwrap();
    }
}
