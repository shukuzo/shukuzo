//! A store warp-synced inside the recorded Finney range, as the SDK syncs one: the warp proof's
//! fragments are the trusted checkpoint's and the target's, the target's state and body arrive
//! through the node's queue, and backfill brings the blocks between.

use shukuzo_core::block::Header;
use shukuzo_store::Store;
use sp_consensus_grandpa::GRANDPA_ENGINE_ID;
use sp_runtime::Justifications;
use std::collections::BTreeMap;
use std::sync::Arc;

// reason: the test measures the import on its own clock, as the binary's clock does.
#[expect(
    clippy::disallowed_methods,
    reason = "the test measures on its own clock, as the binary's clock owner reads it"
)]
fn fill_with(
    store: &Arc<Store>,
    first: &Header,
    below: u32,
    block: impl Fn(u32) -> (Header, Vec<sp_runtime::OpaqueExtrinsic>, Option<Vec<u8>>),
) -> f64 {
    let started = std::time::Instant::now();
    let numbers: Vec<u32> = (first.number..below).rev().collect();
    let mut proofs = BTreeMap::new();
    for window in numbers.chunks(128) {
        let blocks: Vec<_> = window
            .iter()
            .map(|number| {
                let (header, body, proof) = block(*number);
                let proof = proof.map(|proof| Justifications::from((GRANDPA_ENGINE_ID, proof)));
                let _ = proofs.insert(*number, (header.hash(), proof));
                let body = body.iter().map(parity_scale_codec::Encode::encode).collect();
                (header, body)
            })
            .collect();
        let _ = shukuzo_store::testing::record_ancestry(store, blocks).unwrap();
    }
    let justified = store.justified().unwrap().unwrap();
    for number in below..justified {
        let (header, _, proof) = block(number);
        let proof = proof.map(|proof| Justifications::from((GRANDPA_ENGINE_ID, proof)));
        let _ = proofs.insert(number, (header.hash(), proof));
    }
    let proofs: Vec<_> = proofs
        .into_iter()
        .rev()
        .filter_map(|(number, proof)| if number < justified { Some(proof) } else { None })
        .collect();
    let requested = proofs.first().map(|(hash, _)| *hash);
    let floor = store.justification_floor().unwrap().unwrap();
    let settled = if justified > floor {
        store.settle_justifications(first.number.max(floor), &proofs)
    } else {
        Ok(shukuzo_store::Settlement::Settled(justified))
    };
    assert!(
        matches!(settled, Ok(shukuzo_store::Settlement::Settled(_))),
        "{settled:?}; first_request={requested:?}, justified={:?}, header_by_hash={:?}, files={:?}",
        store.justified(),
        requested
            .map(|hash| sp_blockchain::HeaderBackend::header(&**store, hash).map_err(Box::new)),
        store.files(None, 0, u32::MAX),
    );
    let elapsed = started.elapsed().as_secs_f64();
    let bootstrap = first.number;
    let target = store.first_complete_block().unwrap();
    for range in
        bootstrap / store.chain().blocks_per_file()..=target / store.chain().blocks_per_file()
    {
        let _ = shukuzo_store::testing::close_gap_blocks(
            store,
            bootstrap.max(range * store.chain().blocks_per_file())
                ..=range * store.chain().blocks_per_file() + store.chain().blocks_per_file() - 1,
        )
        .unwrap();
    }
    f64::from(below - first.number) / elapsed
}

#[test]
fn fill_buffers_justifications_until_checkpoint_ancestry() {
    use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
    use shukuzo_store::chain::Request;
    use shukuzo_store::finality::WarpSyncFragment;
    use sp_core::Pair as _;
    use sp_storage::StateVersion;

    const CHECKPOINT: u32 = 4;
    const TARGET: u32 = 128 + 16 + 8;
    let mut headers = vec![shukuzo_test_support::generated::genesis()];
    while headers.len() <= TARGET as usize {
        let parent = &headers[headers.len() - 1];
        headers.push(shukuzo_test_support::history::child(parent, parent.state_root));
    }
    let checkpoint = &headers[CHECKPOINT as usize];
    let document = shukuzo_test_support::generated::document(&[(checkpoint.hash(), CHECKPOINT)]);
    let mut observations = Vec::new();
    for below in [TARGET, TARGET - 128] {
        let (chain, storage) =
            Request::new(&document, &crate::support::executor(), core::num::NonZeroU32::new(32))
                .unwrap();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = Store::open(
            directory.path(),
            chain,
            Vec::new(),
            Some(shukuzo_store::pruning::Pruning::default()),
            shukuzo_store::Resources {
                hasher: shukuzo_store::SeedableRandomState::fixed(),
                pools: crate::support::pools(),
                budgets: shukuzo_store::Budgets {
                    cache_bytes: shukuzo_node::service::CACHE_BYTES,
                    open_files: shukuzo_node::service::OPEN_FILES,
                },
            },
            None,
            &crate::RANDOMNESS,
        )
        .unwrap();
        let key =
            sp_consensus_grandpa::AuthorityPair::from_seed(&shukuzo_test_support::generated::SEED);
        let fragment = |header: &Header| WarpSyncFragment {
            header: header.clone(),
            justification: shukuzo_test_support::justification::justification(
                header,
                core::slice::from_ref(&key),
                1,
                0,
            ),
        };
        let target = &headers[TARGET as usize];
        store.warp(&[fragment(checkpoint), fragment(target)]).unwrap();
        let mut operation = store.begin_operation().unwrap();
        let _ = operation.reset_storage(storage, StateVersion::V1).unwrap();
        operation
            .set_block_data(target.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();
        let _ = shukuzo_store::testing::record_ancestry(
            &store,
            (below..TARGET)
                .rev()
                .map(|number| (headers[number as usize].clone(), Vec::new()))
                .collect(),
        )
        .unwrap();
        let reads = core::cell::RefCell::new(vec![0; TARGET as usize]);
        let _ = fill_with(&store, checkpoint, below, |number| {
            reads.borrow_mut()[number as usize] += 1;
            (headers[number as usize].clone(), Vec::new(), None)
        });
        let repeated_or_missing: Vec<_> = reads
            .into_inner()
            .into_iter()
            .enumerate()
            .skip(CHECKPOINT as usize)
            .filter(|(_, count)| *count != 1)
            .collect();
        observations.push((below, store.justified().unwrap(), repeated_or_missing));
    }
    assert_eq!(
        observations,
        vec![(TARGET, Some(CHECKPOINT), Vec::new()), (TARGET - 128, Some(CHECKPOINT), Vec::new()),],
        "each fill must settle at the checkpoint and read each block exactly once"
    );
}
