//! The authority sets live GRANDPA and BABE verify under, over a store whose chain input declares
//! an ordinary hard fork, and the record of GRANDPA's set the store and GRANDPA each write and
//! read.
use core::task::Poll;

use parity_scale_codec::Encode as _;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _};
use sc_client_api::{AuxStore as _, BlockBackend as _, HeaderBackend as _};
use sc_consensus::{BlockImportStatus, ImportQueue as _, Link};
use shukuzo_core::block::{Block, Header};
use shukuzo_node::service;
use shukuzo_store::finality::record;
use shukuzo_test_support::{generated, spec};
use sp_consensus::BlockOrigin;
use sp_consensus_babe::digests::NextEpochDescriptor;
use sp_consensus_grandpa::ScheduledChange;
use sp_core::{H256, Pair as _};
use sp_runtime::{DigestItem, Justifications};
use sp_storage::well_known_keys;

use crate::{node, queue, sync};

/// The authority of the set the generated chain hands over to.
const NEXT: [u8; 32] = [3; 32];

fn grandpa(seed: &[u8; 32]) -> sp_consensus_grandpa::AuthorityList {
    vec![(sp_consensus_grandpa::AuthorityPair::from_seed(seed).public().into(), 1)]
}

/// The change to the set of the authority from `NEXT`, enacted at its own block.
fn handoff() -> DigestItem {
    DigestItem::Consensus(
        sp_consensus_grandpa::GRANDPA_ENGINE_ID,
        sp_consensus_grandpa::ConsensusLog::<u32>::ScheduledChange(ScheduledChange {
            next_authorities: grandpa(&NEXT),
            delay: 0,
        })
        .encode_for_digest(),
    )
}

fn forced_change() -> DigestItem {
    DigestItem::Consensus(
        sp_consensus_grandpa::GRANDPA_ENGINE_ID,
        sp_consensus_grandpa::ConsensusLog::<u32>::ForcedChange(
            0,
            ScheduledChange { next_authorities: grandpa(&NEXT), delay: 0 },
        )
        .encode_for_digest(),
    )
}

#[derive(Default)]
struct Justified(parking_lot::Mutex<Option<bool>>);

impl Link<Block> for Justified {
    fn justification_imported(&self, _: sc_network::PeerId, _: &H256, _: u32, success: bool) {
        *self.0.lock() = Some(success);
    }
}

/// Whether the queue imports `proof` as `header`'s justification, as sync hands one to it.
pub(crate) async fn justification(
    service: &mut service::Service,
    header: &Header,
    proof: Vec<u8>,
) -> bool {
    service.parts.import_queue.service_ref().import_justifications(
        sc_network::PeerId::random(),
        header.hash(),
        header.number,
        Justifications::from((sp_consensus_grandpa::GRANDPA_ENGINE_ID, proof)),
    );
    let link = Justified::default();
    let queue = &mut service.parts.import_queue;
    node::alive(
        "the queue has imported the justification",
        &mut [("importing", node::importing(&mut service.task_manager))],
        futures::future::poll_fn(|context| {
            queue.poll_actions(context, &link);
            match *link.0.lock() {
                Some(success) => Poll::Ready(success),
                None => Poll::Pending,
            }
        }),
    )
    .await
}

async fn imports(service: &mut service::Service, header: &Header) {
    let processed = queue::import(
        &mut service.task_manager,
        &mut service.parts.import_queue,
        BlockOrigin::NetworkBroadcast,
        sync::incoming(&[(header.clone(), None)]),
    )
    .await;
    assert!(
        matches!(processed[..], [(Ok(BlockImportStatus::ImportedUnknown(..)), _)]),
        "{processed:?}"
    );
}

/// The chain input's ordinary hard fork at block 2 declares set 7, of the authority from `NEXT`,
/// where GRANDPA holds genesis's set: importing block 2 ends the run's progress, which refuses
/// later blocks, and the next start crosses it, the store finalizing it as its configured hash
/// authenticates it and writing set 7 as GRANDPA's record, and its GRANDPA refuses a later
/// block's justification by the genesis set and finalizes one by set 7.
#[test]
fn ordinary_hard_fork_verifies_live_finality_under_its_declared_set() {
    for (held, queued) in [(false, false), (true, false), (false, true)] {
        sync::run(async move |[directory]| {
            let first = sync::aura(&generated::genesis(), 1, Vec::new());
            let second = sync::aura(&first, 2, Vec::new());
            let third = sync::aura(&second, 3, Vec::new());
            let mut declared = spec::fork(7, (second.hash(), 2));
            declared.authorities = grandpa(&NEXT);
            let input = forked(declared);
            let (_, mut service) = if held {
                crate::setup::service(
                    directory.path(),
                    &generated::document(&[(generated::genesis().hash(), 0)]),
                    &["--sync=full"],
                )
            } else {
                crate::setup::service(directory.path(), &input, &["--sync=full"])
            };
            if queued {
                let third = sync::aura(&second, 3, vec![handoff()]);
                let processed = queue::import(
                    &mut service.task_manager,
                    &mut service.parts.import_queue,
                    BlockOrigin::NetworkBroadcast,
                    sync::incoming(&[(first, None), (second.clone(), None), (third.clone(), None)]),
                )
                .await;
                assert_eq!(processed.len(), 3);
                assert!(processed[0].0.is_ok(), "{processed:?}");
                assert!(processed[1].0.is_ok(), "{processed:?}");
                assert!(processed[2].0.is_err(), "{processed:?}");
                assert!(service.parts.client.header(third.hash()).unwrap().is_none());
                assert_eq!(service.parts.client.info().best_hash, second.hash());
            } else {
                imports(&mut service, &first).await;
                assert_eq!(service.parts.client.info().finalized_number, 0);
                imports(&mut service, &second).await;
            }
            if !held {
                assert!(matches!(
                    service.parts.backend.ended(),
                    Some(shukuzo_store::End::Crossed { set: 7, block: 2 })
                ));
                if !queued {
                    let refused = queue::import(
                        &mut service.task_manager,
                        &mut service.parts.import_queue,
                        BlockOrigin::NetworkBroadcast,
                        sync::incoming(&[(third.clone(), None)]),
                    )
                    .await;
                    assert!(matches!(refused[..], [(Err(_), _)]), "{refused:?}");
                }
            }
            assert_eq!(service.parts.client.info().finalized_number, 0);
            crate::setup::close(service).await;
            let (_, mut service) =
                crate::setup::service(directory.path(), &input, &["--sync=full"]);
            assert!(service.parts.backend.ended().is_none());
            assert_eq!(service.parts.client.info().finalized_hash, second.hash());
            let bytes =
                service.parts.client.get_aux(record::GRANDPA_AUTHORITY_SET).unwrap().unwrap();
            assert_eq!(record::grandpa_set(&bytes).unwrap(), (7, grandpa(&NEXT)));
            assert_eq!(service.parts.link.shared_authority_set().set_id(), 7);
            if !queued {
                imports(&mut service, &third).await;
                assert!(
                    !justification(
                        &mut service,
                        &third,
                        sync::justify(&third, &generated::SEED, 0)
                    )
                    .await,
                    "the superseded genesis set's justification is refused"
                );
                assert_eq!(service.parts.client.info().finalized_hash, second.hash());
                assert!(justification(&mut service, &third, sync::justify(&third, &NEXT, 7)).await);
                assert_eq!(service.parts.client.info().finalized_hash, third.hash());
            }
            crate::setup::close(service).await;
        });
    }
}

/// An earlier enactment can make a held declaration agree with GRANDPA, so block admission
/// resumes after that proof without ending the service.
#[test]
fn held_hard_fork_resumes_after_an_agreeing_enactment() {
    for (set, seed) in [(0, &generated::SEED), (1, &NEXT), (7, &NEXT)] {
        sync::run(async move |[directory]| {
            let first = sync::aura(
                &generated::genesis(),
                1,
                if set == 0 { Vec::new() } else { vec![handoff()] },
            );
            let second = sync::aura(&first, 2, Vec::new());
            let third = sync::aura(&second, 3, if set == 7 { vec![handoff()] } else { Vec::new() });
            let mut declared = spec::fork(set, (second.hash(), 2));
            declared.authorities = grandpa(seed);
            let input = forked(declared);
            let (_, mut service) = if set == 0 {
                crate::setup::service(directory.path(), &input, &["--sync=full"])
            } else {
                crate::setup::service(
                    directory.path(),
                    &generated::document(&[(generated::genesis().hash(), 0)]),
                    &["--sync=full"],
                )
            };
            imports(&mut service, &first).await;
            imports(&mut service, &second).await;
            if set != 0 {
                assert_eq!(service.parts.client.info().finalized_number, 0);
                crate::setup::close(service).await;
                (_, service) = crate::setup::service(directory.path(), &input, &["--sync=full"]);
                assert_eq!(service.parts.client.info().finalized_number, 0);
                assert_eq!(service.parts.link.shared_authority_set().set_id(), 0);
                assert!(service.parts.backend.ended().is_none());
                if set == 7 {
                    service.parts.import_queue.service_ref().import_blocks(
                        BlockOrigin::NetworkBroadcast,
                        sync::incoming(&[(third.clone(), None)]),
                    );
                    assert!(
                        !justification(&mut service, &first, sync::justify(&first, &NEXT, 1)).await
                    );
                    assert_eq!(service.parts.client.info().finalized_number, 0);
                    assert!(service.parts.backend.ended().is_none());
                }
                assert!(
                    justification(&mut service, &first, sync::justify(&first, &generated::SEED, 0))
                        .await
                );
            }
            if set == 7 {
                assert_eq!(service.parts.client.info().finalized_hash, first.hash());
                assert!(service.parts.client.header(third.hash()).unwrap().is_none());
                assert!(matches!(
                    service.parts.backend.ended(),
                    Some(shukuzo_store::End::Crossed { set: 7, block: 2 })
                ));
            } else {
                assert!(service.parts.backend.ended().is_none());
                imports(&mut service, &third).await;
                assert!(
                    justification(&mut service, &third, sync::justify(&third, seed, set)).await
                );
                assert_eq!(service.parts.client.info().finalized_hash, third.hash());
                assert_eq!(service.parts.backend.authority_set().set_id(), set);
                assert!(service.parts.backend.ended().is_none());
            }
            crate::setup::close(service).await;
            if set != 0 {
                let (_, service) =
                    crate::setup::service(directory.path(), &input, &["--sync=full"]);
                assert_eq!(service.parts.link.shared_authority_set().set_id(), set);
                assert_eq!(
                    service.parts.client.info().finalized_hash,
                    if set == 7 { second.hash() } else { third.hash() }
                );
                crate::setup::close(service).await;
            }
        });
    }
}

/// A fork restating the finalizing set preserves a scheduled change enacted at its own height,
/// whether the signal was finalized separately or in the same operation.
#[test]
fn agreeing_hard_fork_enacts_the_change_due_at_its_height() {
    for finalized_signal in [false, true] {
        sync::run(async move |[directory]| {
            let first = sync::aura(
                &generated::genesis(),
                1,
                vec![DigestItem::Consensus(
                    sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                    sp_consensus_grandpa::ConsensusLog::<u32>::ScheduledChange(ScheduledChange {
                        next_authorities: grandpa(&NEXT),
                        delay: 1,
                    })
                    .encode_for_digest(),
                )],
            );
            let second = sync::aura(&first, 2, Vec::new());
            let third = sync::aura(&second, 3, Vec::new());
            let mut declared = spec::fork(0, (second.hash(), 2));
            declared.authorities = grandpa(&generated::SEED);
            let input = forked(declared);
            let (_, mut service) =
                crate::setup::service(directory.path(), &input, &["--sync=full"]);
            imports(&mut service, &first).await;
            if finalized_signal {
                assert!(
                    justification(&mut service, &first, sync::justify(&first, &generated::SEED, 0))
                        .await
                );
            }
            imports(&mut service, &second).await;
            assert!(service.parts.backend.ended().is_none());
            assert!(
                justification(&mut service, &second, sync::justify(&second, &generated::SEED, 0))
                    .await
            );
            assert_eq!(service.parts.client.info().finalized_hash, second.hash());
            assert_eq!(service.parts.link.shared_authority_set().set_id(), 1);
            assert_eq!(
                service.parts.backend.authority_set().set_id(),
                1,
                "the finalized fold enacts the same pending change as GRANDPA"
            );
            assert_eq!(
                record::grandpa_set(
                    &service.parts.client.get_aux(record::GRANDPA_AUTHORITY_SET).unwrap().unwrap()
                )
                .unwrap(),
                (1, grandpa(&NEXT))
            );
            imports(&mut service, &third).await;
            assert!(justification(&mut service, &third, sync::justify(&third, &NEXT, 1)).await);
            assert_eq!(service.parts.backend.authority_set().set_id(), 1);
            assert!(service.parts.backend.ended().is_none());
            crate::setup::close(service).await;

            let (_, mut service) =
                crate::setup::service(directory.path(), &input, &["--sync=full"]);
            assert_eq!(service.parts.client.info().finalized_hash, third.hash());
            assert_eq!(service.parts.link.shared_authority_set().set_id(), 1);
            assert_eq!(service.parts.backend.authority_set().set_id(), 1);
            let fourth = sync::aura(&third, 4, Vec::new());
            imports(&mut service, &fourth).await;
            assert!(justification(&mut service, &fourth, sync::justify(&fourth, &NEXT, 1)).await);
            crate::setup::close(service).await;
        });
    }
}

#[test]
fn published_consensus_follows_queued_finality() {
    for (queued, babe_best) in [(true, true), (true, false), (false, true), (false, false)] {
        sync::run(async move |[directory]| {
            let b1 = sync::babe(&generated::genesis(), 3, vec![next_epoch()]);
            let b2 = sync::babe(&b1, 4, Vec::new());
            let a1 = sync::aura(&generated::genesis(), 1, Vec::new());
            let a2 = sync::aura(&a1, 2, Vec::new());
            let (first, second, target) = if babe_best { (&b1, &b2, &a1) } else { (&a1, &a2, &b1) };
            let input = generated::document(&[(generated::genesis().hash(), 0)]);
            let (_, mut service) =
                crate::setup::service(directory.path(), &input, &["--sync=full"]);
            let publication = service.parts.consensus.state();
            if !babe_best {
                imports(&mut service, target).await;
            }
            imports(&mut service, first).await;
            imports(&mut service, second).await;
            if babe_best {
                imports(&mut service, target).await;
            }
            assert_eq!(service.parts.client.info().best_hash, second.hash());
            assert_eq!(
                matches!(publication.borrow().as_ref(), service::consensus::ConsensusMode::Babe(_)),
                babe_best
            );
            let proof = sync::justify(target, &generated::SEED, 0);
            if queued {
                assert!(justification(&mut service, target, proof).await);
            } else {
                let _ = sc_consensus_grandpa::GrandpaJustification::<Block>::decode_and_verify_finalizes(
                    &proof,
                    (target.hash(), target.number),
                    0,
                    &service.parts.link.shared_authority_set().current_authorities(),
                )
                .unwrap();
                sc_client_api::Finalizer::finalize_block(
                    &*service.parts.client,
                    target.hash(),
                    Some((sp_consensus_grandpa::GRANDPA_ENGINE_ID, proof)),
                    true,
                )
                .unwrap();
            }
            assert_eq!(service.parts.client.info().best_hash, target.hash());
            assert_eq!(service.parts.client.info().finalized_hash, target.hash());
            let successor = if babe_best {
                sync::aura(target, 5, Vec::new())
            } else {
                sync::babe(target, 5, Vec::new())
            };
            imports(&mut service, &successor).await;
            assert_eq!(
                matches!(publication.borrow().as_ref(), service::consensus::ConsensusMode::Babe(_)),
                !babe_best,
                "the import after finality publishes the finalized chain's engine"
            );
            assert!(
                justification(
                    &mut service,
                    &successor,
                    sync::justify(&successor, &generated::SEED, 0)
                )
                .await
            );
            crate::setup::close(service).await;
        });
    }
}

/// The record GRANDPA writes when it enacts a hand-over reads as the store's record, which
/// encodes back to the same bytes, and those bytes are the set GRANDPA holds.
#[test]
fn grandpa_written_record_reads_as_the_store_record() {
    sync::run(async |[directory]| {
        let input = generated::document(&[(generated::genesis().hash(), 0)]);
        let (_, mut service) = crate::setup::service(directory.path(), &input, &["--sync=full"]);
        let first = sync::aura(&generated::genesis(), 1, vec![handoff()]);
        imports(&mut service, &first).await;
        assert!(
            justification(&mut service, &first, sync::justify(&first, &generated::SEED, 0)).await
        );
        assert_eq!(service.parts.client.info().finalized_hash, first.hash());
        let bytes = service.parts.client.get_aux(record::GRANDPA_AUTHORITY_SET).unwrap().unwrap();
        assert_eq!(record::grandpa_set(&bytes).unwrap(), (1, grandpa(&NEXT)));
        assert_eq!(record::grandpa_reencoded(&bytes).unwrap(), bytes);
        assert_eq!(
            service.parts.link.shared_authority_set().clone_inner().encode(),
            record::grandpa_canonical(&bytes).unwrap()
        );
        crate::setup::close(service).await;
    });
}

/// A new store starts GRANDPA with the set and id of its first hard fork.
#[test]
fn new_store_records_its_first_hard_fork() {
    sync::run(async |[directory]| {
        let first = sync::aura(&generated::genesis(), 1, Vec::new());
        let second = sync::aura(&first, 2, Vec::new());
        let third = sync::aura(&second, 3, Vec::new());
        let origin = (generated::genesis().hash(), 0);
        for (index, (block, id, seed, args)) in [
            ((second.hash(), 2), 7, &NEXT, &["--sync=warp"][..]),
            ((third.hash(), 3), 0, &generated::SEED, &["--sync=warp"][..]),
            (origin, 0, &generated::SEED, &["--sync=full"][..]),
            (
                origin,
                0,
                &generated::SEED,
                &["--sync=warp", "--state-pruning=archive-canonical"][..],
            ),
        ]
        .into_iter()
        .enumerate()
        {
            let mut declared = spec::fork(id, block);
            declared.authorities = grandpa(seed);
            let input = serde_json::to_vec(&spec::document(
                "generated",
                [(well_known_keys::CODE.to_vec(), generated::code())],
                &[declared],
            ))
            .unwrap();
            let (config, service) =
                crate::setup::service(&directory.path().join(index.to_string()), &input, args);
            assert_eq!(
                service.parts.link.shared_authority_set().clone_inner().encode(),
                record::grandpa_canonical(&record::grandpa(id, grandpa(seed), Vec::new())).unwrap()
            );
            let (tasks, network, rpc, _) = node::Running::start(config, service);
            drop((network, rpc));
            tasks.stop().await;
        }
    });
}

/// A chain input whose hard forks are genesis's set and `declared`.
fn forked(declared: sc_consensus_grandpa::AuthoritySetHardFork<Block>) -> Vec<u8> {
    let mut origin = spec::fork(0, (generated::genesis().hash(), 0));
    origin.authorities = grandpa(&generated::SEED);
    serde_json::to_vec(&spec::document(
        "generated",
        [(well_known_keys::CODE.to_vec(), generated::code())],
        &[origin, declared],
    ))
    .unwrap()
}

/// BABE's next-epoch announcement of the authority from `generated::SEED`.
fn next_epoch() -> DigestItem {
    DigestItem::Consensus(
        sp_consensus_babe::BABE_ENGINE_ID,
        sp_consensus_babe::ConsensusLog::NextEpochData(NextEpochDescriptor {
            authorities: vec![(
                sp_consensus_babe::AuthorityPair::from_seed(&generated::SEED).public(),
                1,
            )],
            randomness: [0; 32],
        })
        .encode(),
    )
}

/// A forced change GRANDPA enacts as it imports a block changes GRANDPA's own set, not the
/// finalized one: across a restart the store's set at the unchanged finalized head stays
/// genesis's, while GRANDPA's record holds the forced set.
#[test]
fn forced_change_at_import_leaves_the_finalized_set_across_restart() {
    sync::run(async |[directory]| {
        let input = generated::document(&[(generated::genesis().hash(), 0)]);
        let first = sync::aura(&generated::genesis(), 1, vec![forced_change()]);
        let (_, mut service) = crate::setup::service(directory.path(), &input, &["--sync=full"]);
        imports(&mut service, &first).await;
        let live = service.parts.client.get_aux(record::GRANDPA_AUTHORITY_SET).unwrap().unwrap();
        assert_eq!(record::grandpa_set(&live).unwrap(), (1, grandpa(&NEXT)));
        assert_eq!(service.parts.backend.authority_set().set_id(), 0);
        crate::setup::close(service).await;
        let (_, service) = crate::setup::service(directory.path(), &input, &["--sync=full"]);
        assert_eq!(service.parts.client.info().finalized_number, 0);
        assert_eq!(service.parts.backend.authority_set().set_id(), 0);
        assert_eq!(service.parts.link.shared_authority_set().set_id(), 1);
        crate::setup::close(service).await;
    });
}

/// A declaration agreeing with GRANDPA's already enacted forced set accepts that set's proof
/// and keeps importing without a crossing.
#[test]
fn forced_change_matching_the_declared_set_keeps_live_consensus() {
    for (set, seed) in [(0, &generated::SEED), (1, &NEXT)] {
        sync::run(async move |[directory]| {
            let first = sync::aura(&generated::genesis(), 1, vec![forced_change()]);
            let second = sync::aura(&first, 2, Vec::new());
            let proof = sync::justify(&first, &NEXT, 1);
            let mut declared = spec::fork(set, (first.hash(), 1));
            declared.authorities = grandpa(seed);
            let input = forked(declared);
            let (_, mut service) =
                crate::setup::service(directory.path(), &input, &["--sync=full"]);
            let processed = queue::import(
                &mut service.task_manager,
                &mut service.parts.import_queue,
                BlockOrigin::NetworkBroadcast,
                sync::incoming(&[(first.clone(), Some(proof.clone()))]),
            )
            .await;
            assert!(processed[0].0.is_ok(), "{processed:?}");
            if set == 0 {
                assert!(
                    service.parts.client.justifications(first.hash()).unwrap().is_none(),
                    "a set-1 proof cannot be retained as finality under declared set 0"
                );
                assert!(matches!(
                    service.parts.backend.ended(),
                    Some(shukuzo_store::End::Crossed { set: 0, block: 1 })
                ));
                assert_eq!(service.parts.backend.authority_set().set_id(), 0);
                crate::setup::close(service).await;

                (_, service) = crate::setup::service(directory.path(), &input, &["--sync=full"]);
                assert_eq!(service.parts.link.shared_authority_set().set_id(), 0);
            } else {
                assert!(service.parts.backend.ended().is_none());
                assert_eq!(service.parts.backend.authority_set().set_id(), 1);
                assert_eq!(
                    service.parts.client.justifications(first.hash()).unwrap(),
                    Some(Justifications::from((sp_consensus_grandpa::GRANDPA_ENGINE_ID, proof)))
                );
            }
            imports(&mut service, &second).await;
            assert!(justification(&mut service, &second, sync::justify(&second, seed, set)).await);
            crate::setup::close(service).await;

            if set == 1 {
                let (_, service) =
                    crate::setup::service(directory.path(), &input, &["--sync=full"]);
                assert_eq!(service.parts.link.shared_authority_set().set_id(), set);
                assert_eq!(service.parts.client.info().finalized_hash, second.hash());
                crate::setup::close(service).await;
            }
        });
    }
}

/// A state import at a BABE block records BABE's epochs and the block's weight in its own
/// transaction, where BABE's own state import writes the epochs in a later write a stop can
/// lose (`babe/src/lib.rs:1384-1426`): after an import with only the client's operation, the
/// next start imports the block's successor.
#[test]
fn babe_state_import_records_its_epochs_with_the_state() {
    sync::run(async |[directory]| {
        let input = generated::document(&[(generated::genesis().hash(), 0)]);
        let first = sync::aura(&generated::genesis(), 1, Vec::new());
        let second = sync::babe(&first, 2, vec![next_epoch()]);
        let third = sync::babe(&second, 3, Vec::new());
        {
            let (_, service) = crate::setup::service(directory.path(), &input, &["--sync=warp"]);
            service
                .parts
                .backend
                .warp(&[shukuzo_store::finality::WarpSyncFragment {
                    header: third.clone(),
                    justification: shukuzo_test_support::justification::justification(
                        &third,
                        &[sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED)],
                        1,
                        0,
                    ),
                }])
                .unwrap();
            let mut operation = service.parts.backend.begin_operation().unwrap();
            let _ = operation
                .reset_storage(
                    sp_storage::Storage {
                        top: [(well_known_keys::CODE.to_vec(), generated::code())].into(),
                        children_default: Default::default(),
                    },
                    sp_storage::StateVersion::V1,
                )
                .unwrap();
            operation
                .set_block_data(
                    third.clone(),
                    Some(Vec::new()),
                    None,
                    Some(Justifications::from((
                        sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                        sync::justify(&third, &generated::SEED, 0),
                    ))),
                    sc_client_api::backend::NewBlockState::Final,
                )
                .unwrap();
            service.parts.backend.commit_operation(operation).unwrap();
            assert!(service.parts.client.get_aux(b"babe_epoch_changes").unwrap().is_some());
            crate::setup::close(service).await;
        }
        let (_, mut service) = crate::setup::service(directory.path(), &input, &["--sync=warp"]);
        let fourth = sync::babe(&third, 4, Vec::new());
        imports(&mut service, &fourth).await;
        assert_eq!(service.parts.client.info().best_hash, fourth.hash());
        crate::setup::close(service).await;
    });
}
