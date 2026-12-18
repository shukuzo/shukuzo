use core::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use parity_scale_codec::{DecodeAll as _, Encode as _};
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use sc_consensus_grandpa::warp_proof::{HardForks, NetworkProvider};
use sc_consensus_grandpa::{AuthoritySet, SharedAuthoritySet};
use sc_network_sync::strategy::warp::WarpSyncProvider as _;
use shukuzo_test_support::{generated, history, justification, spec};
use sp_blockchain::{Backend as _, HeaderBackend as _};
use sp_core::{H256, Pair as _};

use crate::service::proof::{self, Checkpoint, WarpProvider};
use crate::service::tests;

mod proofs;

type Proof =
    (Vec<sc_consensus_grandpa::warp_proof::WarpSyncFragment<shukuzo_core::block::Block>>, bool);

fn decoded(bytes: &[u8]) -> Result<Proof, parity_scale_codec::Error> {
    let mut fragments = Vec::new();
    for fragment in shukuzo_store::finality::WarpSyncProof::try_new(bytes)? {
        let (mut header, justification) = fragment?;
        fragments.push(sc_consensus_grandpa::warp_proof::WarpSyncFragment {
            header: shukuzo_core::block::Header::decode_all(&mut header)?,
            justification: sc_consensus_grandpa::GrandpaJustification::decode_with_legacy(
                justification,
            )?,
        });
    }
    Ok((fragments, bytes.last() == Some(&1)))
}

impl WarpProvider {
    fn proof(
        &self,
        fold: &shukuzo_store::finality::AuthoritySet,
        headers: &dyn sp_blockchain::HeaderBackend<shukuzo_core::block::Block>,
        start: H256,
        bound: usize,
    ) -> Result<Proof, Box<dyn core::error::Error + Send + Sync>> {
        let encoded = self.encoded_proof(fold, headers, &start, bound)?;
        Ok(decoded(&encoded.0)?)
    }
}

/// `parent`'s child, whose digest hands over to set `set_id` at once, by a scheduled change or,
/// where `forced`, a forced one.
fn changing(
    parent: &shukuzo_core::block::Header,
    set_id: u64,
    forced: bool,
) -> shukuzo_core::block::Header {
    let change = sp_consensus_grandpa::ScheduledChange {
        next_authorities: vec![(tests::authority(set_id).public().into(), 1)],
        delay: 0,
    };
    let log = if forced {
        sp_consensus_grandpa::ConsensusLog::<u32>::ForcedChange(3, change)
    } else {
        sp_consensus_grandpa::ConsensusLog::<u32>::ScheduledChange(change)
    };
    let mut header = history::child(parent, parent.state_root);
    header.digest.push(sp_runtime::DigestItem::Consensus(
        sp_consensus_grandpa::GRANDPA_ENGINE_ID,
        log.encode(),
    ));
    header
}

fn stored(header: &shukuzo_core::block::Header, set: u64) -> Vec<u8> {
    sc_consensus_grandpa::GrandpaJustification::<shukuzo_core::block::Block>::from(tests::justify(
        header, set,
    ))
    .encode_with_legacy()
}

/// The set finalizing block `number` of the chain `warped` generates: set 0 through block 3, set
/// 1 through block 6 and set 2 after it.
fn set(number: u32) -> u64 {
    match number {
        0..=3 => 0,
        4..=6 => 1,
        _ => 2,
    }
}

/// The generated chain from genesis to block 10 under sets 0, 1 and 2: block 3 schedules the
/// change to set 1 and block 6 the change, `forced` or scheduled, to set 2, each with delay 0,
/// and a store warp-synced to block 10, which holds no block below it.
fn warped(
    directory: &std::path::Path,
    forced: bool,
) -> (Arc<shukuzo_store::Store>, Vec<shukuzo_core::block::Header>) {
    // reason: the warp proof crosses the forced change by its last fragment's justification,
    // which only a node that followed it could check; the store's fold is not under test.
    warped_to(directory, forced, if forced { &[3, 10] } else { &[3, 6, 10] })
}

/// `warped`'s chain and a store warp-synced to the last block `fragments` names, by a warp proof
/// of those blocks.
fn warped_to(
    directory: &std::path::Path,
    forced: bool,
    fragments: &[u32],
) -> (Arc<shukuzo_store::Store>, Vec<shukuzo_core::block::Header>) {
    warped_changes(directory, forced, &[3, 6], fragments)
}

fn warped_changes(
    directory: &std::path::Path,
    forced: bool,
    changes: &[u32],
    fragments: &[u32],
) -> (Arc<shukuzo_store::Store>, Vec<shukuzo_core::block::Header>) {
    let mut headers = vec![generated::genesis()];
    while headers.len() <= 10 {
        let parent = &headers[headers.len() - 1];
        let header = match changes.iter().position(|number| *number as usize == headers.len()) {
            Some(index) => changing(parent, index as u64 + 1, forced && index == 1),
            None => history::child(parent, parent.state_root),
        };
        headers.push(header);
    }
    let (store, storage) = tests::open(directory);
    let target = fragments[fragments.len() - 1] as usize;
    let import = store.import_lock().write();
    store
        .warp(
            &fragments
                .iter()
                .map(|number| shukuzo_store::finality::WarpSyncFragment {
                    header: headers[*number as usize].clone(),
                    justification: if forced && *number == 10 {
                        tests::justify(&headers[10], 1)
                    } else {
                        tests::justify(
                            &headers[*number as usize],
                            changes.partition_point(|change| change < number) as u64,
                        )
                    },
                })
                .collect::<Vec<_>>(),
        )
        .unwrap();
    let mut operation = store.begin_operation().unwrap();
    let _ = operation.reset_storage(storage.into_storage(), sp_storage::StateVersion::V1).unwrap();
    operation
        .set_block_data(headers[target].clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();
    drop(import);
    (store, headers)
}

/// `warped`'s scheduled-change store backfilled to genesis, whose kept justifications are those at the blocks
/// `justified` names, each by the set finalizing it.
fn changed(
    directory: &std::path::Path,
    justified: &[u32],
) -> (Arc<shukuzo_store::Store>, Vec<shukuzo_core::block::Header>) {
    let (store, headers) = warped(directory, false);
    ancestors(&store, &headers[1..10]);
    assert_eq!(
        store
            .settle_justifications(
                1,
                &(1..10)
                    .rev()
                    .map(|number| {
                        let header = &headers[number as usize];
                        let proof = justified.contains(&number).then(|| {
                            sp_runtime::Justifications::from((
                                sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                                stored(header, set(number)),
                            ))
                        });
                        (header.hash(), proof)
                    })
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        shukuzo_store::Settlement::Settled(1)
    );
    (store, headers)
}

/// Keeps `headers`, the chain ending at the parent of `store`'s lowest block, as backfill keeps
/// them, without justifications.
fn ancestors(store: &Arc<shukuzo_store::Store>, headers: &[shukuzo_core::block::Header]) {
    let _ = shukuzo_store::testing::record_ancestry(
        store,
        headers.iter().rev().map(|header| (header.clone(), Vec::new())).collect(),
    )
    .unwrap();
}

/// Finalizes `header`, the child of `store`'s finalized head, as GRANDPA finalizes a block it
/// imports: with its justification by set `set_id`, or with none, as within GRANDPA's
/// justification period.
fn finalize(
    store: &shukuzo_store::Store,
    header: &shukuzo_core::block::Header,
    set_id: Option<u64>,
) {
    let mut operation = store.begin_operation().unwrap();
    store.begin_state_operation(&mut operation, header.parent_hash).unwrap();
    operation.update_storage(Vec::new(), Vec::new()).unwrap();
    operation
        .set_block_data(
            header.clone(),
            Some(Vec::new()),
            None,
            set_id.map(|set_id| {
                sp_runtime::Justifications::from((
                    sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                    stored(header, set_id),
                ))
            }),
            NewBlockState::Final,
        )
        .unwrap();
    store.commit_operation(operation).unwrap();
    // reason: the node's closing worker drains each frozen generation a commit waits on.
    while store.close().unwrap().is_some() {}
}

/// Writes `header`'s justification by set `set_id` as GRANDPA's best, under the auxiliary key
/// only its voter writes (`aux_schema.rs` `BEST_JUSTIFICATION`).
fn best(store: &shukuzo_store::Store, header: &shukuzo_core::block::Header, set_id: u64) {
    sc_client_api::backend::AuxStore::insert_aux(
        store,
        &[(&b"grandpa_best_justification"[..], &stored(header, set_id)[..])],
        &[],
    )
    .unwrap();
}

/// Whether `error` is the SDK's refusal for data the node does not hold.
fn missing(error: &(dyn core::error::Error + Send + Sync + 'static)) -> bool {
    matches!(error.downcast_ref(), Some(sc_consensus_grandpa::warp_proof::Error::MissingData))
}

/// The numbers of `fragments`' headers.
fn numbers(
    fragments: &[sc_consensus_grandpa::warp_proof::WarpSyncFragment<shukuzo_core::block::Block>],
) -> Vec<u32> {
    fragments.iter().map(|fragment| fragment.header.number).collect()
}

/// A warp proof from genesis over the sets the store derived below its warp target carries each
/// block a scheduled change ends a set at, with its kept justification, then the best
/// justification above the last, as the SDK's generator does; GRANDPA, which followed none of
/// these sets, records nothing. A size bound ends the proof unfinished.
#[test]
fn warp_proof_carries_the_sets_backfill_derived() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, headers) = changed(directory.path(), &[3, 6, 8]);
    assert_eq!(store.set_changes().unwrap(), vec![(0, 3), (1, 6)]);
    let start = headers[0].hash();
    let (fragments, finished) =
        provider(&store).proof(&store.authority_set(), store.as_ref(), start, usize::MAX).unwrap();
    assert_eq!((numbers(&fragments), finished), (vec![3, 6, 10], true));
    // reason: the store kept each justification only once it verified by the set derived at its
    // block, so each fragment's target is its own block.
    for fragment in &fragments {
        assert_eq!(
            fragment.justification.target(),
            (fragment.header.number, fragment.header.hash())
        );
    }
    best(&store, &headers[9], 2);
    let (fragments, finished) =
        provider(&store).proof(&store.authority_set(), store.as_ref(), start, usize::MAX).unwrap();
    assert_eq!((numbers(&fragments), finished), (vec![3, 6, 10], true));
    for (from, expected) in
        [(3, vec![6, 10]), (4, vec![6, 10]), (6, vec![10]), (9, vec![10]), (10, vec![10])]
    {
        let (fragments, finished) = provider(&store)
            .proof(&store.authority_set(), store.as_ref(), headers[from].hash(), usize::MAX)
            .unwrap();
        assert_eq!((numbers(&fragments), finished), (expected, true));
    }
    // reason: a bound one fragment fits below ends the proof unfinished after it.
    let bound = fragments[0].encoded_size() + 1;
    let (fragments, finished) =
        provider(&store).proof(&store.authority_set(), store.as_ref(), start, bound).unwrap();
    assert_eq!((numbers(&fragments), finished), (vec![3], false));
}

/// A proof is refused rather than emitted unverifiable: where a set change's justification is
/// unavailable or the recorded sets are not contiguous. A change whose justification backfill
/// did not keep below the warp target is proven by the store's own warp proof's fragment.
/// An unconfigured forced change cannot supply another recorded set end during settlement.
#[test]
fn warp_proof_refuses_gaps_and_unconfigured_forced_changes() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, headers) = changed(directory.path(), &[3]);
    let start = headers[0].hash();
    let (fragments, finished) =
        provider(&store).proof(&store.authority_set(), store.as_ref(), start, usize::MAX).unwrap();
    assert_eq!((numbers(&fragments), finished), (vec![3, 6, 10], true));
    assert_eq!(fragments[1].justification, tests::justify(&headers[6], 1).into());
    let transition = changing(&headers[10], 3, false);
    finalize(&store, &transition, None);
    let error = provider(&store)
        .proof(&store.authority_set(), store.as_ref(), start, usize::MAX)
        .unwrap_err();
    assert!(error.to_string().contains("block 11"), "{error}");
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, headers) = warped(directory.path(), true);
    ancestors(&store, &headers[1..10]);
    let before = store.set_changes().unwrap();
    let error = store
        .settle_justifications(
            1,
            &(1..10)
                .rev()
                .map(|number| {
                    let header = &headers[number as usize];
                    let proof = (number == 3).then(|| {
                        sp_runtime::Justifications::from((
                            sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                            stored(header, set(number)),
                        ))
                    });
                    (header.hash(), proof)
                })
                .collect::<Vec<_>>(),
        )
        .unwrap_err();
    assert_eq!(error.kind(), shukuzo_store::ErrorKind::Source);
    assert!(matches!(error, shukuzo_store::StoreError::MissingHardFork { block: 6 }), "{error:?}");
    assert_eq!(store.set_changes().unwrap(), before);
    assert_eq!(store.justified().unwrap(), Some(10));

    let mut headers = headers;
    headers[5] = changing(&headers[4], 3, false);
    headers[6] = changing(&headers[5], 2, true);
    headers[7] = changing(&headers[6], 3, false);
    for number in 8..=10 {
        headers[number] = history::child(&headers[number - 1], headers[0].state_root);
    }
    let directory = shukuzo_test_utils::directory::scratch();
    let mut spec: serde_json::Value =
        serde_json::from_slice(&generated::document(&[(start, 0)])).unwrap();
    let voters: sp_consensus_grandpa::AuthorityList =
        vec![(tests::authority(3).public().into(), 1)];
    spec["grandpaWarpSyncCheckpoint"] = serde_json::json!({
        "finalizedBlockHeader": format!("0x{}", hex::encode(headers[8].encode())),
        "grandpaAuthoritySet": format!("0x{}", hex::encode((3_u64, voters).encode())),
        "finalizedJustification": format!("0x{}", hex::encode(stored(&headers[8], 3))),
    });
    let (chain, storage) = shukuzo_store::chain::Request::try_new(
        &serde_json::to_vec(&spec).unwrap(),
        &shukuzo_test_support::runtime::executor(),
        None,
        None,
    )
    .unwrap();
    let store = shukuzo_store::testing::open(
        directory.path(),
        chain,
        None,
        shukuzo_store::sync::testing::observed,
    );
    store
        .warp(&[8, 10].map(|number| shukuzo_store::finality::WarpSyncFragment {
            header: headers[number].clone(),
            justification: tests::justify(&headers[number], 3),
        }))
        .unwrap();
    let rows = shukuzo_store::genesis::rows(storage, sp_storage::StateVersion::V1);
    let _ = store.bootstrap(rows.map(Ok), &headers[10], Some(&[0])).unwrap();
    ancestors(&store, &headers[1..10]);
    let proof = sp_runtime::Justifications::from((
        sp_consensus_grandpa::GRANDPA_ENGINE_ID,
        stored(&headers[3], 0),
    ));
    assert_eq!(
        store.settle_justifications(1, &[(headers[3].hash(), Some(proof))]).unwrap(),
        shukuzo_store::Settlement::JustificationRequired(7)
    );
    assert_eq!(store.set_changes().unwrap(), []);
    let rotation = sp_runtime::Justifications::from((
        sp_consensus_grandpa::GRANDPA_ENGINE_ID,
        stored(&headers[7], 2),
    ));
    assert_eq!(
        store.settle_justifications(1, &[(headers[7].hash(), Some(rotation))]).unwrap(),
        shukuzo_store::Settlement::Settled(1)
    );
    assert_eq!(store.set_changes().unwrap(), [(0, 3), (1, 3), (2, 7)]);
    let (fragments, finished) = provider(&store)
        .proof(&store.authority_set(), store.as_ref(), headers[7].hash(), usize::MAX)
        .unwrap();
    assert_eq!((numbers(&fragments), finished), (vec![8, 10], true));
}

/// A store warp-synced to block 10, in set 2, and backfilled only to block 4 has derived no set
/// below its warp target, yet holds the changes its own warp proof crossed: it proves each start
/// from genesis to its head over them. The fold moving into set 3 at block 11 records that
/// transition too, so the same one source serves every start and the head itself.
#[test]
fn warp_proof_carries_the_changes_its_own_warp_crossed() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, headers) = warped(directory.path(), false);
    ancestors(&store, &headers[4..10]);
    assert_eq!(store.set_changes().unwrap(), vec![(0, 3), (1, 6)]);
    let fold = store.authority_set();
    for (from, expected) in [(0, vec![3, 6, 10]), (4, vec![6, 10]), (6, vec![10]), (10, vec![10])] {
        let (fragments, finished) = provider(&store)
            .proof(&fold, store.as_ref(), headers[from].hash(), usize::MAX)
            .unwrap();
        assert_eq!((numbers(&fragments), finished), (expected, true), "from {from}");
    }
    let transition = changing(&headers[10], 3, false);
    finalize(&store, &transition, Some(2));
    let head = history::child(&transition, transition.state_root);
    finalize(&store, &head, Some(3));
    best(&store, &head, 3);
    let fold = store.authority_set();
    assert_eq!(fold.set_id(), 3);
    for (from, expected) in [
        (&head, vec![12]),
        (&headers[0], vec![3, 6, 11, 12]),
        (&headers[4], vec![6, 11, 12]),
        (&transition, vec![12]),
    ] {
        let (fragments, finished) =
            provider(&store).proof(&fold, store.as_ref(), from.hash(), usize::MAX).unwrap();
        assert_eq!((numbers(&fragments), finished), (expected, true), "from {}", from.number);
    }
}

/// A store warp-synced to block 3, whose own change hands set 0 over to set 1, proves its head
/// from genesis by that change before backfill, once backfill has derived the sets below it, the
/// set ending at the derivation's last block included, and after a restart.
#[test]
fn warp_proof_carries_the_change_its_warp_target_enacts() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, headers) = warped_to(directory.path(), false, &[3]);
    let proves = |store: &Arc<shukuzo_store::Store>, stage: &str| {
        assert_eq!(store.set_changes().unwrap(), vec![(0, 3)], "{stage}");
        let fold = store.authority_set();
        assert_eq!(fold.set_id(), 1, "{stage}");
        let (fragments, finished) =
            provider(store).proof(&fold, store.as_ref(), headers[0].hash(), usize::MAX).unwrap();
        assert_eq!((numbers(&fragments), finished), (vec![3], true), "{stage}");
    };
    proves(&store, "before backfill");
    ancestors(&store, &headers[1..3]);
    assert_eq!(store.justification_floor().unwrap(), Some(1));
    proves(&store, "with the blocks below it kept");
    assert_eq!(store.settle_justifications(1, &[]).unwrap(), shukuzo_store::Settlement::Settled(1));
    proves(&store, "backfilled");
    drop(store);
    let (store, _) = tests::open(directory.path());
    proves(&store, "restarted");
}

/// Right after its warp, before backfill, a warp-synced store keeps each block its warp proof
/// finalized as an authenticated block with its justification, below the lowest block backfill
/// continues from, and records the set changes the proof crossed; its proofs are served from those
/// alone. The kept blocks leave the lowest block, the settled block and the justification floor
/// as the warp target sets them.
#[test]
fn warp_proof_is_served_from_kept_blocks_before_backfill() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, headers) = warped(directory.path(), false);
    for number in [3, 6] {
        let hash = headers[number].hash();
        assert_eq!(store.hash(number as u32).unwrap(), Some(hash));
        assert!(store.justifications(hash).unwrap().is_some(), "{number}");
    }
    assert_eq!(store.hash(4).unwrap(), None);
    assert_eq!(store.set_changes().unwrap(), vec![(0, 3), (1, 6)]);
    assert_eq!(store.lowest_block().unwrap().map(|lowest| lowest.number), Some(10));
    assert_eq!(store.settled_from().unwrap(), Some(10));
    assert_eq!(store.justification_floor().unwrap(), Some(10));
    let (fragments, finished) = provider(&store)
        .proof(&store.authority_set(), store.as_ref(), headers[0].hash(), usize::MAX)
        .unwrap();
    assert_eq!((numbers(&fragments), finished), (vec![3, 6, 10], true));
    ancestors(&store, &headers[1..10]);
    assert_eq!(store.justification_floor().unwrap(), Some(1));
    assert_eq!(store.set_changes().unwrap(), vec![(0, 3), (1, 6)]);
}

/// Backfill over the blocks the warp proof kept finds them kept: their rows keep their
/// justifications, the recorded changes equal those the derived sets enact, and proofs are
/// unchanged.
#[test]
fn backfill_over_warp_kept_blocks_is_idempotent() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, headers) = changed(directory.path(), &[]);
    assert_eq!(store.justified().unwrap(), Some(1));
    for number in [3, 6] {
        assert!(store.justifications(headers[number].hash()).unwrap().is_some(), "{number}");
    }
    assert_eq!(store.set_changes().unwrap(), vec![(0, 3), (1, 6)]);
    let (fragments, finished) = provider(&store)
        .proof(&store.authority_set(), store.as_ref(), headers[0].hash(), usize::MAX)
        .unwrap();
    assert_eq!((numbers(&fragments), finished), (vec![3, 6, 10], true));
}

/// A block file range whose first block is a block the warp proof kept, below the lowest block
/// backfill continues from, is not held by the kept rows, whose blocks between are missing.
#[test]
fn warp_kept_block_does_not_hold_a_block_file_range() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, _) = warped(directory.path(), false);
    assert!(!shukuzo_store::testing::close_gap_blocks(&store, 3..=10).unwrap());
    assert!(!store.has_block_file(3..=10).unwrap());
}

/// A proof's last justification is read from the record of the writer that set the finalized
/// head: for the warp target, which the store's import set, the one its kept block holds, though
/// GRANDPA's best justification of that block differs; for a head SDK finality set after it,
/// GRANDPA's best justification, though the block keeps another.
#[test]
fn warp_proof_ends_with_the_justification_of_the_writer_that_set_the_head() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, headers) = warped(directory.path(), false);
    // reason: the voter's justification is of a later round than the one the block keeps.
    let voted = |header: &shukuzo_core::block::Header| {
        sc_consensus_grandpa::GrandpaJustification::<shukuzo_core::block::Block>::from(
            justification::justification(header, core::slice::from_ref(&tests::authority(2)), 2, 2),
        )
        .encode_with_legacy()
    };
    let best = |header: &shukuzo_core::block::Header| {
        sc_client_api::backend::AuxStore::insert_aux(
            &*store,
            &[(&b"grandpa_best_justification"[..], &voted(header)[..])],
            &[],
        )
        .unwrap();
    };
    let last = |store: &Arc<shukuzo_store::Store>| {
        let (fragments, finished) = provider(store)
            .proof(&store.authority_set(), store.as_ref(), headers[0].hash(), usize::MAX)
            .unwrap();
        assert!(finished);
        let fragment = fragments.last().unwrap();
        (fragment.header.number, fragment.justification.encode_with_legacy())
    };
    let target = &headers[10];
    let kept = store
        .justifications(target.hash())
        .unwrap()
        .and_then(|proofs| proofs.into_justification(sp_consensus_grandpa::GRANDPA_ENGINE_ID))
        .unwrap();
    assert_ne!(voted(target), kept);
    best(target);
    assert_eq!(store.import_head().unwrap(), Some(10));
    assert_eq!(last(&store), (10, kept));
    let child = history::child(target, target.state_root);
    finalize(&store, &child, Some(2));
    best(&child);
    assert_eq!(store.import_head().unwrap(), Some(10));
    assert_ne!(
        store
            .justifications(child.hash())
            .unwrap()
            .and_then(|proofs| proofs.into_justification(sp_consensus_grandpa::GRANDPA_ENGINE_ID)),
        Some(voted(&child))
    );
    assert_eq!(last(&store), (11, voted(&child)));
    let later = history::child(&child, child.state_root);
    finalize(&store, &later, None);
    assert_eq!(last(&store), (11, voted(&child)));
}

/// A proof is bound to the head of the authority set captured before it: finality that moves
/// into another set while it is generated leaves the captured head's proof unchanged. A start at
/// the block whose change hands over to the fold's set is refused while that block's own
/// justification, by the set before, is the only one above it. SDK finality records its change
/// in the same table as every other writer.
#[test]
fn warp_proof_is_bound_to_the_authority_set_it_captured() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, headers) = changed(directory.path(), &[3, 6]);
    let captured = store.authority_set();
    let transition = changing(&headers[10], 3, false);
    finalize(&store, &transition, Some(2));
    let changed = store.authority_set();
    best(&store, &transition, 2);
    assert_eq!(changed.set_id(), 3);
    assert_eq!(store.set_changes().unwrap(), [(0, 3), (1, 6), (2, 11)]);
    let (fragments, finished) =
        provider(&store).proof(&changed, store.as_ref(), headers[10].hash(), usize::MAX).unwrap();
    assert_eq!((numbers(&fragments), finished), (vec![11], true));
    let next = history::child(&transition, transition.state_root);
    finalize(&store, &next, Some(3));
    best(&store, &next, 3);
    let start = headers[0].hash();
    let (fragments, finished) =
        provider(&store).proof(&captured, store.as_ref(), start, usize::MAX).unwrap();
    assert_eq!((numbers(&fragments), finished), (vec![3, 6, 10], true));
    let fold = store.authority_set();
    let (fragments, finished) =
        provider(&store).proof(&fold, store.as_ref(), start, usize::MAX).unwrap();
    assert_eq!((numbers(&fragments), finished), (vec![3, 6, 11, 12], true));
    let (fragments, finished) =
        provider(&store).proof(&fold, store.as_ref(), transition.hash(), usize::MAX).unwrap();
    assert_eq!((numbers(&fragments), finished), (vec![12], true));
}

fn provider(store: &Arc<shukuzo_store::Store>) -> WarpProvider {
    let authorities = store.chain().extension().hard_forks()[0].authorities.clone();
    // reason: the SDK exposes its persisted set's codec, but its constructors are private.
    let encoded = (
        authorities,
        0_u64,
        Vec::<u8>::new(),
        None::<u32>,
        Vec::<u8>::new(),
        Vec::<(u64, u32)>::new(),
    )
        .encode();
    let set: SharedAuthoritySet<H256, u32> =
        AuthoritySet::decode_all(&mut encoded.as_slice()).unwrap().into();
    WarpProvider {
        grandpa: NetworkProvider::new(
            Arc::clone(store),
            set.clone(),
            HardForks::new_hard_forked_authorities(Vec::new()),
        ),
        store: Arc::clone(store),
        checkpoints: store
            .chain()
            .extension()
            .hard_forks()
            .iter()
            .map(|_| OnceLock::new())
            .collect(),
        #[expect(
            clippy::disallowed_methods,
            reason = "the test constructs the node-owned warp clock"
        )]
        started: std::time::Instant::now(),
    }
}

struct Counted {
    store: Arc<shukuzo_store::Store>,
    reads: Arc<AtomicUsize>,
}

impl Counted {
    fn new(store: &Arc<shukuzo_store::Store>) -> (Arc<Self>, Arc<AtomicUsize>) {
        let reads = Arc::new(AtomicUsize::new(0));
        (Arc::new(Self { store: Arc::clone(store), reads: Arc::clone(&reads) }), reads)
    }

    fn take(&self) -> usize {
        self.reads.swap(0, Ordering::SeqCst)
    }
}

impl sp_blockchain::HeaderBackend<shukuzo_core::block::Block> for Counted {
    fn header(&self, hash: H256) -> sp_blockchain::Result<Option<shukuzo_core::block::Header>> {
        let _ = self.reads.fetch_add(1, Ordering::SeqCst);
        sp_blockchain::HeaderBackend::header(&*self.store, hash)
    }

    fn info(&self) -> sp_blockchain::Info<shukuzo_core::block::Block> {
        sp_blockchain::HeaderBackend::info(&*self.store)
    }

    fn status(&self, hash: H256) -> sp_blockchain::Result<sp_blockchain::BlockStatus> {
        sp_blockchain::HeaderBackend::status(&*self.store, hash)
    }

    fn number(&self, hash: H256) -> sp_blockchain::Result<Option<u32>> {
        sp_blockchain::HeaderBackend::number(&*self.store, hash)
    }

    fn hash(&self, number: u32) -> sp_blockchain::Result<Option<H256>> {
        sp_blockchain::HeaderBackend::hash(&*self.store, number)
    }
}

impl sc_client_api::backend::AuxStore for Counted {
    fn insert_aux<
        'a,
        'b: 'a,
        'c: 'a,
        I: IntoIterator<Item = &'a (&'c [u8], &'c [u8])>,
        D: IntoIterator<Item = &'a &'b [u8]>,
    >(
        &self,
        insert: I,
        delete: D,
    ) -> sp_blockchain::Result<()> {
        sc_client_api::backend::AuxStore::insert_aux(&*self.store, insert, delete)
    }

    fn get_aux(&self, key: &[u8]) -> sp_blockchain::Result<Option<Vec<u8>>> {
        sc_client_api::backend::AuxStore::get_aux(&*self.store, key)
    }
}

impl sp_blockchain::HeaderMetadata<shukuzo_core::block::Block> for Counted {
    type Error = sp_blockchain::Error;

    fn header_metadata(
        &self,
        hash: H256,
    ) -> sp_blockchain::Result<sp_blockchain::CachedHeaderMetadata<shukuzo_core::block::Block>>
    {
        sp_blockchain::HeaderMetadata::header_metadata(&*self.store, hash)
    }

    fn insert_header_metadata(
        &self,
        hash: H256,
        header_metadata: sp_blockchain::CachedHeaderMetadata<shukuzo_core::block::Block>,
    ) {
        sp_blockchain::HeaderMetadata::insert_header_metadata(&*self.store, hash, header_metadata)
    }

    fn remove_header_metadata(&self, hash: H256) {
        sp_blockchain::HeaderMetadata::remove_header_metadata(&*self.store, hash)
    }
}

impl sp_blockchain::Backend<shukuzo_core::block::Block> for Counted {
    fn body(&self, hash: H256) -> sp_blockchain::Result<Option<Vec<sp_runtime::OpaqueExtrinsic>>> {
        sp_blockchain::Backend::body(&*self.store, hash)
    }

    fn justifications(
        &self,
        hash: H256,
    ) -> sp_blockchain::Result<Option<sp_runtime::Justifications>> {
        sp_blockchain::Backend::justifications(&*self.store, hash)
    }

    fn last_finalized(&self) -> sp_blockchain::Result<H256> {
        sp_blockchain::Backend::last_finalized(&*self.store)
    }

    fn leaves(&self) -> sp_blockchain::Result<Vec<H256>> {
        sp_blockchain::Backend::leaves(&*self.store)
    }

    fn children(&self, parent_hash: H256) -> sp_blockchain::Result<Vec<H256>> {
        sp_blockchain::Backend::children(&*self.store, parent_hash)
    }

    fn indexed_transaction(&self, hash: H256) -> sp_blockchain::Result<Option<Vec<u8>>> {
        sp_blockchain::Backend::indexed_transaction(&*self.store, hash)
    }

    fn block_indexed_body(&self, hash: H256) -> sp_blockchain::Result<Option<Vec<Vec<u8>>>> {
        sp_blockchain::Backend::block_indexed_body(&*self.store, hash)
    }
}

impl sc_client_api::backend::Backend<shukuzo_core::block::Block> for Counted {
    type BlockImportOperation = shukuzo_store::BlockImportOperation;
    type Blockchain = Self;
    type State = shukuzo_store::BlockTrie;
    type OffchainStorage = sp_core::offchain::storage::InMemOffchainStorage;

    fn begin_operation(&self) -> sp_blockchain::Result<Self::BlockImportOperation> {
        sc_client_api::backend::Backend::begin_operation(&*self.store)
    }

    fn begin_state_operation(
        &self,
        operation: &mut Self::BlockImportOperation,
        block: H256,
    ) -> sp_blockchain::Result<()> {
        sc_client_api::backend::Backend::begin_state_operation(&*self.store, operation, block)
    }

    fn commit_operation(
        &self,
        transaction: Self::BlockImportOperation,
    ) -> sp_blockchain::Result<()> {
        sc_client_api::backend::Backend::commit_operation(&*self.store, transaction)
    }

    fn finalize_block(
        &self,
        hash: H256,
        justification: Option<sp_runtime::Justification>,
    ) -> sp_blockchain::Result<()> {
        sc_client_api::backend::Backend::finalize_block(&*self.store, hash, justification)
    }

    fn append_justification(
        &self,
        hash: H256,
        justification: sp_runtime::Justification,
    ) -> sp_blockchain::Result<()> {
        sc_client_api::backend::Backend::append_justification(&*self.store, hash, justification)
    }

    fn blockchain(&self) -> &Self::Blockchain {
        self
    }

    fn usage_info(&self) -> Option<sc_client_api::UsageInfo> {
        sc_client_api::backend::Backend::usage_info(&*self.store)
    }

    fn offchain_storage(&self) -> Option<Self::OffchainStorage> {
        sc_client_api::backend::Backend::offchain_storage(&*self.store)
    }

    fn pin_block(&self, hash: H256) -> sp_blockchain::Result<()> {
        sc_client_api::backend::Backend::pin_block(&*self.store, hash)
    }

    fn unpin_block(&self, hash: H256) {
        sc_client_api::backend::Backend::unpin_block(&*self.store, hash)
    }

    fn have_state_at(&self, hash: H256, number: u32) -> bool {
        sc_client_api::backend::Backend::have_state_at(&*self.store, hash, number)
    }

    fn state_at(
        &self,
        hash: H256,
        trie_cache_context: sc_client_api::backend::TrieCacheContext,
    ) -> sp_blockchain::Result<Self::State> {
        sc_client_api::backend::Backend::state_at(&*self.store, hash, trie_cache_context)
    }

    fn revert(
        &self,
        n: u32,
        revert_finalized: bool,
    ) -> sp_blockchain::Result<(u32, std::collections::HashSet<H256>)> {
        sc_client_api::backend::Backend::revert(&*self.store, n, revert_finalized)
    }

    fn remove_leaf_block(&self, hash: H256) -> sp_blockchain::Result<()> {
        sc_client_api::backend::Backend::remove_leaf_block(&*self.store, hash)
    }

    fn get_import_lock(&self) -> &parking_lot::RwLock<()> {
        sc_client_api::backend::Backend::get_import_lock(&*self.store)
    }

    fn requires_full_sync(&self) -> bool {
        sc_client_api::backend::Backend::requires_full_sync(&*self.store)
    }
}

fn sdk_set(id: u64, changes: &[(u64, u32)]) -> SharedAuthoritySet<H256, u32> {
    let encoded = (
        vec![(sp_consensus_grandpa::AuthorityId::from(tests::authority(id).public()), 1_u64)],
        id,
        Vec::<u8>::new(),
        None::<u32>,
        Vec::<u8>::new(),
        changes,
    )
        .encode();
    let set: AuthoritySet<H256, u32> = AuthoritySet::decode_all(&mut encoded.as_slice()).unwrap();
    set.into()
}

fn sdk_provider(
    store: &Arc<shukuzo_store::Store>,
    counted: &Arc<Counted>,
    id: u64,
    changes: &[(u64, u32)],
) -> NetworkProvider<shukuzo_core::block::Block, Counted> {
    NetworkProvider::new(
        Arc::clone(counted),
        sdk_set(id, changes),
        HardForks::new_hard_forked_authorities(
            store
                .chain()
                .extension()
                .hard_forks()
                .iter()
                .map(|fork| sc_consensus_grandpa::AuthoritySetHardFork {
                    set_id: fork.set_id,
                    block: fork.block,
                    authorities: fork.authorities.clone(),
                    last_finalized: fork.last_finalized,
                })
                .collect(),
        ),
    )
}

fn advance_proof_head(
    store: &Arc<shukuzo_store::Store>,
    mut head: shukuzo_core::block::Header,
    id: &mut u64,
    followed: &mut Vec<(u64, u32)>,
    index: usize,
) -> (shukuzo_core::block::Header, Vec<(u64, u32)>) {
    store.close_all().unwrap();
    let source_changed = [20, 40, 60, 80].contains(&index);
    head = if source_changed {
        let next = changing(&head, *id + 1, false);
        followed.push((*id, next.number));
        next
    } else {
        history::child(&head, head.state_root)
    };
    finalize(store, &head, Some(*id));
    if source_changed {
        *id += 1;
        head = history::child(&head, head.state_root);
        finalize(store, &head, Some(*id));
    }
    best(store, &head, *id);
    let mut complete = vec![(0_u64, 3_u32), (1, 6)];
    complete.extend_from_slice(followed);
    assert_eq!(store.set_changes().unwrap(), complete, "request {index}");
    (head, complete)
}

#[test]
fn warp_proof_reads_only_recorded_set_end_headers() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, chain) = changed(directory.path(), &[3, 6]);
    let (counted, _reads) = Counted::new(&store);
    let serving = provider(&store);
    let (fragments, finished) = serving
        .proof(&store.authority_set(), &*counted, chain[0].hash(), proof::WARP_PROOF_BYTES)
        .expect("proof does not refold non-set headers");
    assert_eq!(
        (numbers(&fragments), finished, counted.take()),
        (vec![3, 6, chain[10].number], true, 3),
        "only the two set-change headers and the final header are read"
    );
    let mut head = chain.last().unwrap().clone();
    let (mut id, mut followed) = (2_u64, Vec::new());
    for index in 0..100 {
        let (next, complete) = advance_proof_head(&store, head, &mut id, &mut followed, index);
        head = next;
        let start = chain[0].hash();
        let product =
            serving.encoded_proof(&store.authority_set(), &*counted, &start, usize::MAX).unwrap();
        assert_eq!(counted.take(), complete.len() + 1, "product {index}");
        let sdk = sdk_provider(&store, &counted, id, &complete);
        let reference = sdk.generate(start).unwrap().0;
        assert_eq!(counted.take(), complete.len() + 1, "SDK {index}");
        assert_eq!(product.0, reference, "request {index}");
        let _ = sdk.verify(&product, 0, vec![(tests::authority(0).public().into(), 1)]).unwrap();
    }
    assert_eq!(followed.len(), 4);
}

#[test]
fn warp_checkpoint_context_follows_its_source() {
    let store_forks =
        |forks: &[sc_consensus_grandpa::AuthoritySetHardFork<shukuzo_core::block::Block>]| {
            forks
                .iter()
                .map(|fork| shukuzo_store::chain::AuthoritySetHardFork {
                    set_id: fork.set_id,
                    block: fork.block,
                    authorities: fork.authorities.clone(),
                    last_finalized: fork.last_finalized,
                })
                .collect::<Vec<_>>()
        };
    let parts = |checkpoint: Option<Checkpoint>| {
        checkpoint.map(|found| (found.hash, found.number, found.set_id))
    };
    let (_directory, store, finalized) = crate::tests::closing_store();
    shukuzo_store::testing::commit_empty(&store, &finalized).unwrap();
    let forks = store.chain().extension().hard_forks();
    let cached = [OnceLock::new(), OnceLock::new()];
    assert!(cached.iter().all(|cell| cell.get().is_none()));
    let next = parts(proof::checkpoint(&store, store.as_ref(), forks, &cached, 1, 0).unwrap());
    assert_eq!(next, Some((forks[1].block.0, 1, 1)));
    let first = parts(proof::checkpoint(&store, store.as_ref(), forks, &cached, 0, 0).unwrap());
    assert_eq!(first, Some((forks[0].block.0, 0, 0)));
    assert_eq!(
        parts(proof::checkpoint(&store, store.as_ref(), forks, &cached, 1, 0).unwrap()),
        next
    );
    let noncanonical = [spec::small_genesis(), spec::fork(1, (H256::repeat_byte(9), 1))];
    assert_eq!(
        parts(
            proof::checkpoint(
                &store,
                store.as_ref(),
                &store_forks(&noncanonical),
                &[OnceLock::new(), OnceLock::new()],
                1,
                0
            )
            .unwrap()
        ),
        first
    );
    let absent = store_forks(&[spec::fork(3, (H256::repeat_byte(7), 20))]);
    assert_eq!(
        parts(
            proof::checkpoint(&store, store.as_ref(), &absent, &[OnceLock::new()], 1, 0).unwrap()
        ),
        None
    );
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, headers) = changed(directory.path(), &[3, 6]);
    let height = headers[10].number;
    assert_eq!(
        parts(
            proof::checkpoint(&store, store.as_ref(), &absent, &[OnceLock::new()], height, 0)
                .unwrap()
        ),
        None
    );
    let fork = spec::fork(0, (headers[3].hash(), 3));
    let cached = [OnceLock::new()];
    assert_eq!(
        parts(
            proof::checkpoint(
                &store,
                store.as_ref(),
                &store_forks(core::slice::from_ref(&fork)),
                &cached,
                10,
                0
            )
            .unwrap()
        ),
        Some((headers[3].hash(), 3, 1))
    );
    assert_eq!(
        parts(
            proof::checkpoint(
                &store,
                store.as_ref(),
                &store_forks(core::slice::from_ref(&fork)),
                &cached,
                10,
                0
            )
            .unwrap()
        ),
        Some((headers[3].hash(), 3, 1))
    );
    let mut overflow = fork;
    overflow.set_id = u64::MAX;
    let cached = [OnceLock::new()];
    let Err(error) =
        proof::checkpoint(&store, store.as_ref(), &store_forks(&[overflow]), &cached, 10, 0)
    else {
        panic!("an overflowing set id is an error")
    };
    assert!(missing(&*error));
    assert!(cached[0].get().is_none());
}

#[test]
fn warp_proof_bound_does_not_read_later_changes() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, headers) = warped_changes(directory.path(), false, &[3, 6, 8], &[3, 6, 8, 10]);
    ancestors(&store, &headers[1..10]);
    let first = shukuzo_store::finality::WarpSyncFragment {
        header: headers[3].clone(),
        justification: tests::justify(&headers[3], 0),
    };
    let bound = first.encoded_size() + 1;
    let (counted, _) = Counted::new(&store);
    let (fragments, finished) = provider(&store)
        .proof(&store.authority_set(), &*counted, headers[0].hash(), bound)
        .expect("a bounded proof stops before reading the later set-change header");
    assert_eq!((numbers(&fragments), finished), (vec![3], false));
    assert_eq!(
        counted.take(),
        2,
        "only the first fragment and the fragment exceeding the bound are read"
    );
}
