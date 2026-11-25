//! The authority sets live GRANDPA and BABE verify under, over a store whose finalized head the
//! archive import wrote or whose chain input declares an ordinary hard fork, and the record of
//! GRANDPA's set the store and GRANDPA each write and read.
use crate::sync::{aura, babe, close, incoming, justify, open, run};
use crate::{node, queue};
use core::task::Poll;
use parity_scale_codec::Encode as _;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _};
use sc_client_api::{AuxStore as _, BlockBackend as _, HeaderBackend as _};
use sc_consensus::{BlockImportStatus, ImportQueue as _, Link};
use shukuzo_core::block::{Block, Header};
use shukuzo_node::service;
use shukuzo_store::finality::record;
use shukuzo_store::finality::record::GRANDPA_AUTHORITY_SET;
use shukuzo_test_support::generated::{SEED, genesis};
use shukuzo_test_support::{generated, runtime, spec};
use sp_consensus::BlockOrigin;
use sp_consensus_babe::BABE_ENGINE_ID;
use sp_consensus_babe::digests::NextEpochDescriptor;
use sp_consensus_grandpa::{GRANDPA_ENGINE_ID, ScheduledChange};
use sp_core::{H256, Pair as _};
use sp_runtime::traits::BlakeTwo256;
use sp_runtime::{DigestItem, Justifications};
use sp_storage::well_known_keys::CODE;
use sp_trie::TrieConfiguration as _;
use std::path::Path;
use std::sync::Arc;

/// The authority of the set the generated chain hands over to.
const NEXT: [u8; 32] = [3; 32];

fn grandpa(seed: &[u8; 32]) -> sp_consensus_grandpa::AuthorityList {
    vec![(sp_consensus_grandpa::AuthorityPair::from_seed(seed).public(), 1)]
}

/// The change to the set of the authority from `NEXT`, enacted at its own block.
fn handoff() -> DigestItem {
    DigestItem::Consensus(
        GRANDPA_ENGINE_ID,
        sp_consensus_grandpa::ConsensusLog::<u32>::ScheduledChange(ScheduledChange {
            next_authorities: grandpa(&NEXT),
            delay: 0,
        })
        .encode(),
    )
}

fn forced_change() -> DigestItem {
    DigestItem::Consensus(
        GRANDPA_ENGINE_ID,
        sp_consensus_grandpa::ConsensusLog::<u32>::ForcedChange(
            0,
            ScheduledChange { next_authorities: grandpa(&NEXT), delay: 0 },
        )
        .encode(),
    )
}

/// An SDK archive at `path`, written by the SDK's own backend: genesis with its state, then each
/// of `blocks` finalized with an empty body and its justification, its state unchanged.
fn archive(path: &Path, blocks: &[(Header, Option<Vec<u8>>)]) {
    let mut states = vec![(
        genesis(),
        None,
        Some(sp_storage::Storage {
            top: [(CODE.to_vec(), generated::code())].into(),
            children_default: Default::default(),
        }),
    )];
    states.extend(blocks.iter().map(|(header, proof)| (header.clone(), proof.clone(), None)));
    archive_states(path, &states);
}

type ArchiveBlock = (Header, Option<Vec<u8>>, Option<sp_storage::Storage>);

fn archive_states(path: &Path, blocks: &[ArchiveBlock]) {
    let database = sc_client_db::Backend::<Block>::new(
        sc_client_db::DatabaseSettings {
            trie_cache_maximum_size: None,
            state_pruning: Some(sc_client_db::PruningMode::ArchiveAll),
            source: sc_client_db::DatabaseSource::ParityDb { path: path.to_owned() },
            blocks_pruning: sc_client_db::BlocksPruning::KeepAll,
            metrics_registry: None,
        },
        0,
    )
    .unwrap();
    for (header, justification, storage) in blocks {
        let mut operation = database.begin_operation().unwrap();
        if let Some(storage) = storage {
            assert_eq!(
                operation.reset_storage(storage.clone(), sp_storage::StateVersion::V1).unwrap(),
                header.state_root
            );
        }
        operation
            .set_block_data(
                header.clone(),
                Some(Vec::new()),
                None,
                justification.clone().map(|proof| Justifications::from((GRANDPA_ENGINE_ID, proof))),
                sc_client_api::backend::NewBlockState::Final,
            )
            .unwrap();
        database.commit_operation(operation).unwrap();
    }
}

/// The node's service over a store at `path` that `shukuzo import` built from an archive of
/// `blocks` over the generated chain finalized from genesis.
async fn imported(
    path: &Path,
    source: &Path,
    blocks: &[(Header, Option<Vec<u8>>)],
) -> service::Service {
    let input = generated::document(&[(genesis().hash(), 0)]);
    imported_over(path, source, &input, "--sync=full", blocks).await
}

/// [`imported`] under the chain input `input` and the sync mode `sync`.
async fn imported_over(
    path: &Path,
    source: &Path,
    input: &[u8],
    sync: &str,
    blocks: &[(Header, Option<Vec<u8>>)],
) -> service::Service {
    archive(&source.join("db"), blocks);
    import_archive(path, source, input, sync, &blocks.last().unwrap().0).await
}

async fn import_archive(
    path: &Path,
    source: &Path,
    input: &[u8],
    sync: &str,
    last: &Header,
) -> service::Service {
    let (config, command) = node::configuration(input, path, &[sync], 32);
    let (store, storage) = node::store(&config, &command, input, 1).unwrap();
    let secondary = source.join("secondary");
    std::fs::create_dir(&secondary).unwrap();
    let db = Arc::new(
        shukuzo_node::archive::Db::open(&source.join("db"), &secondary, store.chain()).unwrap(),
    );
    shukuzo_node::import::run(Arc::clone(&store), db, storage.clone()).await.unwrap();
    assert_eq!(store.head(), Some((last.number, last.hash())));
    service::new_partial(&config, store, storage, None).unwrap()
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
        Justifications::from((GRANDPA_ENGINE_ID, proof)),
    );
    let link = Justified::default();
    let queue = &mut service.parts.import_queue;
    node::alive(
        "the queue has imported the justification",
        &mut [("importing", &mut service.task_manager)],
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
        incoming(&[(header.clone(), None)]),
    )
    .await;
    assert!(
        matches!(processed[..], [(Ok(BlockImportStatus::ImportedUnknown(..)), _)]),
        "{processed:?}"
    );
}

/// A store the archive import carried across the hand-over from the genesis set to set 1 starts
/// GRANDPA under set 1: a justification by the retired genesis set finalizes nothing, and one by
/// set 1 finalizes.
#[test]
fn imported_handoff_finalizes_under_the_current_set_only() {
    run(async |[directory, source]| {
        let first = aura(&genesis(), 1, vec![handoff()]);
        let second = aura(&first, 2, Vec::new());
        let third = aura(&second, 3, Vec::new());
        let enactment = justify(&first, &SEED, 0);
        let head = justify(&third, &NEXT, 1);
        let mut service = imported(
            directory.path(),
            source.path(),
            &[(first, Some(enactment)), (second, None), (third.clone(), Some(head))],
        )
        .await;
        let fourth = aura(&third, 4, Vec::new());
        imports(&mut service, &fourth).await;
        assert!(
            !justification(&mut service, &fourth, justify(&fourth, &SEED, 0)).await,
            "the retired genesis set's justification is refused"
        );
        assert_eq!(service.parts.client.info().finalized_hash, third.hash());
        assert!(justification(&mut service, &fourth, justify(&fourth, &NEXT, 1)).await);
        assert_eq!(service.parts.client.info().finalized_hash, fourth.hash());
        close(service).await;
    });
}

/// The chain input's ordinary hard fork at block 2 declares set 7, of the authority from `NEXT`,
/// where GRANDPA holds genesis's set: importing block 2 crosses it, the store finalizing it as
/// its configured hash authenticates it, writing set 7 as GRANDPA's record and ending the run's
/// progress, and the next start's GRANDPA refuses a later block's justification by the genesis set and finalizes one
/// by set 7.
#[test]
fn ordinary_hard_fork_verifies_live_finality_under_its_declared_set() {
    run(async |[directory]| {
        let first = aura(&genesis(), 1, Vec::new());
        let second = aura(&first, 2, Vec::new());
        let third = aura(&second, 3, Vec::new());
        let mut declared = spec::fork(7, (second.hash(), 2));
        declared.authorities = grandpa(&NEXT);
        let input = forked(declared);
        let (_, mut service) = open(directory.path(), &input, &["--sync=full"]);
        imports(&mut service, &first).await;
        assert_eq!(service.parts.client.info().finalized_number, 0);
        imports(&mut service, &second).await;
        assert_eq!(service.parts.client.info().finalized_hash, second.hash());
        let bytes = service.parts.client.get_aux(GRANDPA_AUTHORITY_SET).unwrap().unwrap();
        assert_eq!(record::grandpa_set(&bytes).unwrap(), (7, grandpa(&NEXT)));
        assert!(matches!(
            service.parts.backend.ended(),
            Some(shukuzo_store::End::Crossed { set: 7, block: 2 })
        ));
        close(service).await;
        let (_, mut service) = open(directory.path(), &input, &["--sync=full"]);
        assert!(service.parts.backend.ended().is_none());
        imports(&mut service, &third).await;
        assert!(
            !justification(&mut service, &third, justify(&third, &SEED, 0)).await,
            "the superseded genesis set's justification is refused"
        );
        assert_eq!(service.parts.client.info().finalized_hash, second.hash());
        assert!(justification(&mut service, &third, justify(&third, &NEXT, 7)).await);
        assert_eq!(service.parts.client.info().finalized_hash, third.hash());
        close(service).await;
    });
}

/// A stop after the import of a hard fork's block and before its crossing leaves the block
/// held: the next start crosses it before GRANDPA starts, which then finalizes the next block by
/// the declared set.
#[test]
fn held_hard_fork_is_crossed_at_the_next_start() {
    run(async |[directory]| {
        let first = aura(&genesis(), 1, Vec::new());
        let second = aura(&first, 2, Vec::new());
        let third = aura(&second, 3, Vec::new());
        let mut origin = spec::fork(0, (genesis().hash(), 0));
        origin.authorities = grandpa(&SEED);
        let before = serde_json::to_vec(&spec::document(
            "generated",
            [(CODE.to_vec(), generated::code())],
            &[origin],
        ))
        .unwrap();
        let (_, mut service) = open(directory.path(), &before, &["--sync=full"]);
        for header in [&first, &second] {
            imports(&mut service, header).await;
        }
        assert_eq!(service.parts.client.info().finalized_number, 0);
        close(service).await;
        let mut declared = spec::fork(7, (second.hash(), 2));
        declared.authorities = grandpa(&NEXT);
        let (_, mut service) = open(directory.path(), &forked(declared), &["--sync=full"]);
        assert_eq!(service.parts.client.info().finalized_hash, second.hash());
        assert!(service.parts.backend.ended().is_none(), "a crossing at the start ends nothing");
        imports(&mut service, &third).await;
        assert!(justification(&mut service, &third, justify(&third, &NEXT, 7)).await);
        assert_eq!(service.parts.client.info().finalized_hash, third.hash());
        close(service).await;
    });
}

/// A queued successor signalling a change cannot replace the declared set after the fork's
/// crossing, including the record GRANDPA loads on the next start.
#[test]
fn hard_fork_crossing_keeps_the_declared_set_with_a_queued_successor() {
    run(async |[directory]| {
        let first = aura(&genesis(), 1, Vec::new());
        let second = aura(&first, 2, Vec::new());
        let third = aura(&second, 3, vec![handoff()]);
        let mut declared = spec::fork(7, (second.hash(), 2));
        declared.authorities = grandpa(&NEXT);
        let input = forked(declared);
        let (_, mut service) = open(directory.path(), &input, &["--sync=full"]);
        let processed = queue::import(
            &mut service.task_manager,
            &mut service.parts.import_queue,
            BlockOrigin::NetworkBroadcast,
            incoming(&[(first, None), (second.clone(), None), (third.clone(), None)]),
        )
        .await;
        assert!(matches!(
            service.parts.backend.ended(),
            Some(shukuzo_store::End::Crossed { set: 7, block: 2 })
        ));
        let bytes = service.parts.client.get_aux(GRANDPA_AUTHORITY_SET).unwrap().unwrap();
        assert_eq!(
            record::grandpa_set(&bytes).unwrap(),
            (7, grandpa(&NEXT)),
            "the queued successor cannot replace the declared set"
        );
        assert_eq!(processed.len(), 3);
        assert!(processed[0].0.is_ok(), "{processed:?}");
        assert!(processed[1].0.is_ok(), "{processed:?}");
        assert!(processed[2].0.is_err(), "{processed:?}");
        assert!(service.parts.client.header(third.hash()).unwrap().is_none());
        assert_eq!(service.parts.client.info().best_hash, second.hash());
        close(service).await;

        let (_, service) = open(directory.path(), &input, &["--sync=full"]);
        assert_eq!(service.parts.link.shared_authority_set().set_id(), 7);
        assert_eq!(service.parts.client.info().finalized_hash, second.hash());
        close(service).await;
    });
}

/// A scheduled change before a newly declared held fork settles under its preceding set:
/// startup allows GRANDPA to run, and only a valid enactment proof releases the crossing.
#[test]
fn held_hard_fork_waits_for_the_earlier_authority_enactment() {
    run(async |[directory]| {
        let first = aura(&genesis(), 1, vec![handoff()]);
        let second = aura(&first, 2, Vec::new());
        let input = generated::document(&[(genesis().hash(), 0)]);
        let (_, mut service) = open(directory.path(), &input, &["--sync=full"]);
        imports(&mut service, &first).await;
        imports(&mut service, &second).await;
        assert_eq!(service.parts.client.info().finalized_number, 0);
        close(service).await;

        let mut declared = spec::fork(7, (second.hash(), 2));
        declared.authorities = grandpa(&NEXT);
        let input = forked(declared);
        let (_, mut service) = open(directory.path(), &input, &["--sync=full"]);
        assert_eq!(service.parts.client.info().finalized_number, 0);
        assert_eq!(service.parts.link.shared_authority_set().set_id(), 0);
        assert!(service.parts.backend.ended().is_none());
        let third = aura(&second, 3, vec![handoff()]);
        service
            .parts
            .import_queue
            .service_ref()
            .import_blocks(BlockOrigin::NetworkBroadcast, incoming(&[(third.clone(), None)]));
        assert!(!justification(&mut service, &first, justify(&first, &NEXT, 1)).await);
        assert_eq!(service.parts.client.info().finalized_number, 0);
        assert!(service.parts.backend.ended().is_none());
        assert!(justification(&mut service, &first, justify(&first, &SEED, 0)).await);
        assert_eq!(service.parts.client.info().finalized_hash, second.hash());
        assert!(service.parts.client.header(third.hash()).unwrap().is_none());
        assert!(matches!(
            service.parts.backend.ended(),
            Some(shukuzo_store::End::Crossed { set: 7, block: 2 })
        ));
        close(service).await;

        let (_, service) = open(directory.path(), &input, &["--sync=full"]);
        assert_eq!(service.parts.link.shared_authority_set().set_id(), 7);
        assert_eq!(service.parts.client.info().finalized_hash, second.hash());
        close(service).await;
    });
}

/// An earlier enactment can make a held declaration agree with GRANDPA, so block admission
/// resumes after that proof without ending the service.
#[test]
fn held_hard_fork_resumes_after_an_agreeing_enactment() {
    run(async |[directory]| {
        let first = aura(&genesis(), 1, vec![handoff()]);
        let second = aura(&first, 2, Vec::new());
        let third = aura(&second, 3, Vec::new());
        let input = generated::document(&[(genesis().hash(), 0)]);
        let (_, mut service) = open(directory.path(), &input, &["--sync=full"]);
        imports(&mut service, &first).await;
        imports(&mut service, &second).await;
        close(service).await;

        let mut declared = spec::fork(1, (second.hash(), 2));
        declared.authorities = grandpa(&NEXT);
        let input = forked(declared);
        let (_, mut service) = open(directory.path(), &input, &["--sync=full"]);
        assert_eq!(service.parts.client.info().finalized_number, 0);
        assert!(justification(&mut service, &first, justify(&first, &SEED, 0)).await);
        assert!(service.parts.backend.ended().is_none());
        imports(&mut service, &third).await;
        assert!(justification(&mut service, &third, justify(&third, &NEXT, 1)).await);
        assert_eq!(service.parts.client.info().finalized_hash, third.hash());
        assert!(service.parts.backend.ended().is_none());
        close(service).await;

        let (_, service) = open(directory.path(), &input, &["--sync=full"]);
        assert_eq!(service.parts.client.info().finalized_hash, third.hash());
        assert_eq!(service.parts.link.shared_authority_set().set_id(), 1);
        close(service).await;
    });
}

/// A fork restating the finalizing set preserves a scheduled change enacted at its own height,
/// whether the signal was finalized separately or in the same operation.
#[test]
fn agreeing_hard_fork_enacts_the_change_due_at_its_height() {
    for finalized_signal in [false, true] {
        run(async move |[directory]| {
            let first = aura(
                &genesis(),
                1,
                vec![DigestItem::Consensus(
                    GRANDPA_ENGINE_ID,
                    sp_consensus_grandpa::ConsensusLog::<u32>::ScheduledChange(ScheduledChange {
                        next_authorities: grandpa(&NEXT),
                        delay: 1,
                    })
                    .encode(),
                )],
            );
            let second = aura(&first, 2, Vec::new());
            let third = aura(&second, 3, Vec::new());
            let mut declared = spec::fork(0, (second.hash(), 2));
            declared.authorities = grandpa(&SEED);
            let input = forked(declared);
            let (_, mut service) = open(directory.path(), &input, &["--sync=full"]);
            imports(&mut service, &first).await;
            if finalized_signal {
                assert!(justification(&mut service, &first, justify(&first, &SEED, 0)).await);
            }
            imports(&mut service, &second).await;
            assert!(service.parts.backend.ended().is_none());
            assert!(justification(&mut service, &second, justify(&second, &SEED, 0)).await);
            assert_eq!(service.parts.client.info().finalized_hash, second.hash());
            assert_eq!(service.parts.link.shared_authority_set().set_id(), 1);
            assert_eq!(
                service.parts.backend.authority_set().set_id(),
                1,
                "the finalized fold enacts the same pending change as GRANDPA"
            );
            assert_eq!(
                record::grandpa_set(
                    &service.parts.client.get_aux(GRANDPA_AUTHORITY_SET).unwrap().unwrap()
                )
                .unwrap(),
                (1, grandpa(&NEXT))
            );
            imports(&mut service, &third).await;
            assert!(justification(&mut service, &third, justify(&third, &NEXT, 1)).await);
            assert_eq!(service.parts.backend.authority_set().set_id(), 1);
            assert!(service.parts.backend.ended().is_none());
            close(service).await;

            let (_, mut service) = open(directory.path(), &input, &["--sync=full"]);
            assert_eq!(service.parts.client.info().finalized_hash, third.hash());
            assert_eq!(service.parts.link.shared_authority_set().set_id(), 1);
            assert_eq!(service.parts.backend.authority_set().set_id(), 1);
            let fourth = aura(&third, 4, Vec::new());
            imports(&mut service, &fourth).await;
            assert!(justification(&mut service, &fourth, justify(&fourth, &NEXT, 1)).await);
            close(service).await;
        });
    }
}

/// A BABE-authored upgrade can remove BABE from the post-state runtime. Archive finality
/// keeps no BABE auxiliary writes at that handoff, and the restarted node imports Aura.
#[test]
fn imported_babe_to_aura_upgrade_imports_its_aura_successor() {
    babe_to_aura(false);
}

#[test]
fn imported_babe_placeholder_starts_aura_and_imports_its_successor() {
    babe_to_aura(true);
}

fn babe_to_aura(placeholder: bool) {
    run(async move |[directory, source]| {
        let code = if placeholder {
            generated::before_babe(&generated::code())
        } else {
            runtime::module(&[
                (
                    "Core_version",
                    runtime::version(
                        "generated",
                        2,
                        1,
                        &[
                            ("Core", 5),
                            ("Metadata", 1),
                            ("BlockBuilder", 6),
                            ("AuraApi", 1),
                            ("GrandpaApi", 3),
                        ],
                    )
                    .encode(),
                ),
                ("Metadata_metadata", runtime::empty_metadata().encode().encode()),
                ("Core_execute_block", Vec::new()),
                (
                    "BlockBuilder_check_inherents",
                    sp_inherents::CheckInherentsResult::new().encode(),
                ),
                (
                    "AuraApi_slot_duration",
                    sp_consensus_aura::SlotDuration::from_millis(6000).encode(),
                ),
                (
                    "AuraApi_authorities",
                    vec![sp_consensus_aura::sr25519::AuthorityPair::from_seed(&SEED).public()]
                        .encode(),
                ),
                ("GrandpaApi_grandpa_authorities", grandpa(&SEED).encode()),
            ])
        };
        let initial = sp_storage::Storage {
            top: [(CODE.to_vec(), generated::versioned(1, &[(CODE, &code)]))].into(),
            children_default: Default::default(),
        };
        let genesis = shukuzo_test_support::history::header(
            0,
            H256::zero(),
            sp_trie::LayoutV1::<BlakeTwo256>::trie_root(&initial.top),
        );
        let state = sp_storage::Storage {
            top: [(CODE.to_vec(), code)].into(),
            children_default: Default::default(),
        };
        let upgrade = crate::sync::child(
            &genesis,
            sp_trie::LayoutV1::<BlakeTwo256>::trie_root(&state.top),
            BABE_ENGINE_ID,
            sp_consensus_babe::digests::PreDigest::SecondaryPlain(
                sp_consensus_babe::digests::SecondaryPlainPreDigest {
                    authority_index: 0,
                    slot: 3.into(),
                },
            )
            .encode(),
            vec![next_epoch()],
        );
        let mut declared = spec::fork(0, (genesis.hash(), 0));
        declared.authorities = grandpa(&SEED);
        let input =
            serde_json::to_vec(&spec::document("generated", initial.top.clone(), &[declared]))
                .unwrap();
        archive_states(
            &source.path().join("db"),
            &[
                (genesis, None, Some(initial)),
                (upgrade.clone(), Some(justify(&upgrade, &SEED, 0)), Some(state)),
            ],
        );
        let service =
            import_archive(directory.path(), source.path(), &input, "--sync=full", &upgrade).await;
        assert_eq!(service.parts.client.info().finalized_hash, upgrade.hash());
        for key in [
            b"babe_epoch_changes".to_vec(),
            b"babe_epoch_changes_version".to_vec(),
            record::babe_block_weight_key(&upgrade.hash()),
        ] {
            assert_eq!(service.parts.client.get_aux(&key).unwrap().is_some(), placeholder);
        }
        assert!(matches!(
            service.parts.consensus.state().borrow().as_ref(),
            service::ConsensusMode::Aura
        ));
        close(service).await;

        let (_, mut service) = open(directory.path(), &input, &["--sync=full"]);
        assert_eq!(service.parts.client.info().finalized_hash, upgrade.hash());
        let successor = if placeholder {
            crate::sync::child(
                &upgrade,
                sp_trie::LayoutV1::<BlakeTwo256>::trie_root([(CODE.to_vec(), generated::code())]),
                sp_consensus_aura::AURA_ENGINE_ID,
                sp_consensus_babe::Slot::from(4).encode(),
                Vec::new(),
            )
        } else {
            aura(&upgrade, 4, Vec::new())
        };
        imports(&mut service, &successor).await;
        assert!(justification(&mut service, &successor, justify(&successor, &SEED, 0)).await);
        assert_eq!(service.parts.client.info().finalized_hash, successor.hash());
        close(service).await;
    });
}

/// A store the archive import finalized up to a BABE block holds BABE's epochs as BABE itself
/// reads and encodes them, and imports that block's successor.
#[test]
fn imported_babe_head_imports_its_successor() {
    run(async |[directory, source]| {
        let first = aura(&genesis(), 1, Vec::new());
        let second = aura(&first, 2, Vec::new());
        let third = babe(
            &second,
            3,
            vec![DigestItem::Consensus(
                BABE_ENGINE_ID,
                sp_consensus_babe::ConsensusLog::NextEpochData(NextEpochDescriptor {
                    authorities: vec![(
                        sp_consensus_babe::AuthorityPair::from_seed(&SEED).public(),
                        1,
                    )],
                    randomness: [0; 32],
                })
                .encode(),
            )],
        );
        let fourth = babe(&third, 4, Vec::new());
        let head = justify(&fourth, &SEED, 0);
        let mut service = imported(
            directory.path(),
            source.path(),
            &[(first, None), (second, None), (third, None), (fourth.clone(), Some(head))],
        )
        .await;
        let recorded = service.parts.client.get_aux(b"babe_epoch_changes").unwrap().unwrap();
        let loaded = sc_consensus_babe::aux_schema::load_epoch_changes::<Block, _>(
            &*service.parts.client,
            &sc_consensus_babe::configuration(&*service.parts.client).unwrap(),
        )
        .unwrap();
        assert_eq!(loaded.shared_data().encode(), recorded);
        let publication = service.parts.consensus.state();
        let published = Arc::clone(&*publication.borrow());
        let service::ConsensusMode::Babe(link) = published.as_ref() else {
            panic!("the verified BABE archive restores its live link before another block");
        };
        assert_eq!(link.epoch_changes().shared_data().encode(), loaded.shared_data().encode());
        assert!(link.epoch_changes().shared_data().tree().roots().next().is_some());
        let fifth = babe(&fourth, 5, Vec::new());
        imports(&mut service, &fifth).await;
        assert_eq!(service.parts.client.info().best_hash, fifth.hash());
        close(service).await;
    });
}

#[test]
fn imported_babe_version_one_restores_its_sdk_link() {
    run(async |[directory, source]| {
        let code = runtime::module(&[
            (
                "Core_version",
                runtime::version(
                    "generated",
                    1,
                    1,
                    &[
                        ("Core", 5),
                        ("Metadata", 1),
                        ("BlockBuilder", 6),
                        ("BabeApi", 1),
                        ("GrandpaApi", 3),
                    ],
                )
                .encode(),
            ),
            ("Metadata_metadata", runtime::empty_metadata().encode().encode()),
            ("Core_execute_block", Vec::new()),
            ("BlockBuilder_check_inherents", sp_inherents::CheckInherentsResult::new().encode()),
            (
                "BabeApi_configuration",
                sp_consensus_babe::BabeConfigurationV1 {
                    slot_duration: 6000,
                    epoch_length: 10,
                    c: (1, 4),
                    authorities: vec![(
                        sp_consensus_babe::AuthorityPair::from_seed(&SEED).public(),
                        1,
                    )],
                    randomness: [0; 32],
                    secondary_slots: true,
                }
                .encode(),
            ),
            ("BabeApi_current_epoch", generated::epoch(0, 3).encode()),
            ("BabeApi_next_epoch", generated::epoch(1, 13).encode()),
            ("GrandpaApi_grandpa_authorities", grandpa(&SEED).encode()),
        ]);
        let storage = sp_storage::Storage {
            top: [(CODE.to_vec(), code)].into(),
            children_default: Default::default(),
        };
        let genesis = shukuzo_test_support::history::header(
            0,
            H256::zero(),
            sp_trie::LayoutV1::<BlakeTwo256>::trie_root(&storage.top),
        );
        let first = babe(&genesis, 3, vec![next_epoch()]);
        let mut declared = spec::fork(0, (genesis.hash(), 0));
        declared.authorities = grandpa(&SEED);
        let input =
            serde_json::to_vec(&spec::document("generated", storage.top.clone(), &[declared]))
                .unwrap();
        archive_states(
            &source.path().join("db"),
            &[
                (genesis, None, Some(storage)),
                (first.clone(), Some(justify(&first, &SEED, 0)), None),
            ],
        );
        let service =
            import_archive(directory.path(), source.path(), &input, "--sync=full", &first).await;
        let config = sc_consensus_babe::configuration(&*service.parts.client).unwrap();
        let publication = service.parts.consensus.state();
        let published = Arc::clone(&*publication.borrow());
        let service::ConsensusMode::Babe(link) = published.as_ref() else {
            panic!("the SDK-compatible version-one API restores BABE");
        };
        assert_eq!(link.config(), &config);
        let epochs = sc_consensus_babe::aux_schema::load_epoch_changes::<Block, _>(
            &*service.parts.client,
            &config,
        )
        .unwrap();
        assert_eq!(link.epoch_changes().shared_data().encode(), epochs.shared_data().encode());
        assert!(epochs.shared_data().tree().roots().next().is_some());
        close(service).await;

        let (_, mut service) = open(directory.path(), &input, &["--sync=full"]);
        assert!(matches!(
            service.parts.consensus.state().borrow().as_ref(),
            service::ConsensusMode::Babe(_)
        ));
        let second = babe(&first, 4, Vec::new());
        imports(&mut service, &second).await;
        assert!(justification(&mut service, &second, justify(&second, &SEED, 0)).await);
        close(service).await;
    });
}

#[test]
fn published_consensus_follows_queued_finality() {
    finality_selection(true);
}

#[test]
fn published_consensus_follows_client_finality() {
    finality_selection(false);
}

fn finality_selection(queued: bool) {
    for babe_best in [true, false] {
        run(async move |[directory]| {
            let b1 = babe(&genesis(), 3, vec![next_epoch()]);
            let b2 = babe(&b1, 4, Vec::new());
            let a1 = aura(&genesis(), 1, Vec::new());
            let a2 = aura(&a1, 2, Vec::new());
            let (first, second, target) = if babe_best { (&b1, &b2, &a1) } else { (&a1, &a2, &b1) };
            let input = generated::document(&[(genesis().hash(), 0)]);
            let (_, mut service) = open(directory.path(), &input, &["--sync=full"]);
            let mut publication = service.parts.consensus.state();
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
                matches!(publication.borrow().as_ref(), service::ConsensusMode::Babe(_)),
                babe_best
            );
            let proof = justify(target, &SEED, 0);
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
                    Some((GRANDPA_ENGINE_ID, proof)),
                    true,
                )
                .unwrap();
            }
            assert_eq!(service.parts.client.info().best_hash, target.hash());
            assert_eq!(service.parts.client.info().finalized_hash, target.hash());
            if queued {
                assert_eq!(
                    matches!(publication.borrow().as_ref(), service::ConsensusMode::Babe(_)),
                    !babe_best,
                    "the finality reply includes its consensus selection"
                );
            } else {
                shukuzo_test_utils::wait::completed(
                    "client finality publishes its selected best chain without another block",
                    async {
                        loop {
                            let is_babe = matches!(
                                publication.borrow_and_update().as_ref(),
                                service::ConsensusMode::Babe(_)
                            );
                            if is_babe != babe_best {
                                break;
                            }
                            publication.changed().await.unwrap();
                        }
                    },
                )
                .await;
            }
            let successor =
                if babe_best { aura(target, 5, Vec::new()) } else { babe(target, 5, Vec::new()) };
            imports(&mut service, &successor).await;
            assert!(justification(&mut service, &successor, justify(&successor, &SEED, 0)).await);
            close(service).await;
        });
    }
}

/// The record GRANDPA writes when it enacts a hand-over reads as the store's record, which
/// encodes back to the same bytes, and those bytes are the set GRANDPA holds.
#[test]
fn grandpa_written_record_reads_as_the_store_record() {
    run(async |[directory]| {
        let input = generated::document(&[(genesis().hash(), 0)]);
        let (_, mut service) = open(directory.path(), &input, &["--sync=full"]);
        let first = aura(&genesis(), 1, vec![handoff()]);
        imports(&mut service, &first).await;
        assert!(justification(&mut service, &first, justify(&first, &SEED, 0)).await);
        assert_eq!(service.parts.client.info().finalized_hash, first.hash());
        let bytes = service.parts.client.get_aux(GRANDPA_AUTHORITY_SET).unwrap().unwrap();
        assert_eq!(record::grandpa_set(&bytes).unwrap(), (1, grandpa(&NEXT)));
        assert_eq!(record::grandpa_reencoded(&bytes).unwrap(), bytes);
        assert_eq!(service.parts.link.shared_authority_set().clone_inner().encode(), bytes);
        close(service).await;
    });
}

/// The record the archive import writes at a head past a hand-over is the set GRANDPA loads
/// when the node starts.
#[test]
fn imported_record_is_the_set_grandpa_loads() {
    run(async |[directory, source]| {
        let first = aura(&genesis(), 1, vec![handoff()]);
        let second = aura(&first, 2, Vec::new());
        let enactment = justify(&first, &SEED, 0);
        let head = justify(&second, &NEXT, 1);
        let service = imported(
            directory.path(),
            source.path(),
            &[(first, Some(enactment)), (second, Some(head))],
        )
        .await;
        let expected = record::grandpa(1, grandpa(&NEXT), vec![(0, 1)]);
        assert_eq!(
            service.parts.client.get_aux(GRANDPA_AUTHORITY_SET).unwrap(),
            Some(expected.clone())
        );
        assert_eq!(service.parts.link.shared_authority_set().clone_inner().encode(), expected);
        close(service).await;
    });
}

/// A new store whose chain input's first hard fork is block 2, not genesis, starts GRANDPA
/// under that hard fork's set and id.
#[test]
fn new_store_records_its_first_hard_fork() {
    run(async |[directory]| {
        let first = aura(&genesis(), 1, Vec::new());
        let second = aura(&first, 2, Vec::new());
        let mut declared = spec::fork(7, (second.hash(), 2));
        declared.authorities = grandpa(&NEXT);
        let input = serde_json::to_vec(&spec::document(
            "generated",
            [(CODE.to_vec(), generated::code())],
            &[declared],
        ))
        .unwrap();
        let (_, service) = open(directory.path(), &input, &["--sync=warp"]);
        assert_eq!(
            service.parts.link.shared_authority_set().clone_inner().encode(),
            record::grandpa(7, grandpa(&NEXT), Vec::new())
        );
        close(service).await;
    });
}

/// A chain input whose hard forks are genesis's set and `declared`.
fn forked(declared: sc_consensus_grandpa::AuthoritySetHardFork<Block>) -> Vec<u8> {
    let mut origin = spec::fork(0, (genesis().hash(), 0));
    origin.authorities = grandpa(&SEED);
    serde_json::to_vec(&spec::document(
        "generated",
        [(CODE.to_vec(), generated::code())],
        &[origin, declared],
    ))
    .unwrap()
}

/// BABE's next-epoch announcement of the authority from `SEED`.
fn next_epoch() -> DigestItem {
    DigestItem::Consensus(
        BABE_ENGINE_ID,
        sp_consensus_babe::ConsensusLog::NextEpochData(NextEpochDescriptor {
            authorities: vec![(sp_consensus_babe::AuthorityPair::from_seed(&SEED).public(), 1)],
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
    run(async |[directory]| {
        let input = generated::document(&[(genesis().hash(), 0)]);
        let first = aura(&genesis(), 1, vec![forced_change()]);
        let (_, mut service) = open(directory.path(), &input, &["--sync=full"]);
        imports(&mut service, &first).await;
        let live = service.parts.client.get_aux(GRANDPA_AUTHORITY_SET).unwrap().unwrap();
        assert_eq!(record::grandpa_set(&live).unwrap(), (1, grandpa(&NEXT)));
        assert_eq!(service.parts.backend.authority_set().set_id(), 0);
        close(service).await;
        let (_, service) = open(directory.path(), &input, &["--sync=full"]);
        assert_eq!(service.parts.client.info().finalized_number, 0);
        assert_eq!(service.parts.backend.authority_set().set_id(), 0);
        assert_eq!(service.parts.link.shared_authority_set().set_id(), 1);
        close(service).await;
    });
}

/// The preceding finalized set cannot label a proof verified under a forced set. A declaration
/// retaining that preceding set crosses without keeping the forced set's proof.
#[test]
fn forced_change_cannot_finalize_under_the_preceding_declared_set() {
    run(async |[directory]| {
        let first = aura(&genesis(), 1, vec![forced_change()]);
        let second = aura(&first, 2, Vec::new());
        let mut declared = spec::fork(0, (first.hash(), 1));
        declared.authorities = grandpa(&SEED);
        let input = forked(declared);
        let (_, mut service) = open(directory.path(), &input, &["--sync=full"]);
        let processed = queue::import(
            &mut service.task_manager,
            &mut service.parts.import_queue,
            BlockOrigin::NetworkBroadcast,
            incoming(&[(first.clone(), Some(justify(&first, &NEXT, 1)))]),
        )
        .await;
        assert!(processed[0].0.is_ok(), "{processed:?}");
        assert!(
            service.parts.client.justifications(first.hash()).unwrap().is_none(),
            "a set-1 proof cannot be retained as finality under declared set 0"
        );
        assert!(matches!(
            service.parts.backend.ended(),
            Some(shukuzo_store::End::Crossed { set: 0, block: 1 })
        ));
        assert_eq!(service.parts.backend.authority_set().set_id(), 0);
        close(service).await;

        let (_, mut service) = open(directory.path(), &input, &["--sync=full"]);
        assert_eq!(service.parts.link.shared_authority_set().set_id(), 0);
        imports(&mut service, &second).await;
        assert!(justification(&mut service, &second, justify(&second, &SEED, 0)).await);
        close(service).await;
    });
}

/// A declaration agreeing with GRANDPA's already enacted forced set accepts that set's proof
/// and keeps importing without a crossing.
#[test]
fn forced_change_matching_the_declared_set_keeps_live_consensus() {
    run(async |[directory]| {
        let first = aura(&genesis(), 1, vec![forced_change()]);
        let second = aura(&first, 2, Vec::new());
        let proof = justify(&first, &NEXT, 1);
        let mut declared = spec::fork(1, (first.hash(), 1));
        declared.authorities = grandpa(&NEXT);
        let input = forked(declared);
        let (_, mut service) = open(directory.path(), &input, &["--sync=full"]);
        let processed = queue::import(
            &mut service.task_manager,
            &mut service.parts.import_queue,
            BlockOrigin::NetworkBroadcast,
            incoming(&[(first.clone(), Some(proof.clone()))]),
        )
        .await;
        assert!(processed[0].0.is_ok(), "{processed:?}");
        assert!(service.parts.backend.ended().is_none());
        assert_eq!(service.parts.backend.authority_set().set_id(), 1);
        assert_eq!(
            service.parts.client.justifications(first.hash()).unwrap(),
            Some(Justifications::from((GRANDPA_ENGINE_ID, proof)))
        );
        imports(&mut service, &second).await;
        assert!(justification(&mut service, &second, justify(&second, &NEXT, 1)).await);
        close(service).await;

        let (_, service) = open(directory.path(), &input, &["--sync=full"]);
        assert_eq!(service.parts.link.shared_authority_set().set_id(), 1);
        assert_eq!(service.parts.client.info().finalized_hash, second.hash());
        close(service).await;
    });
}

/// An ordinary configured hard fork that restates the set GRANDPA finalizes its block under is
/// finalized as any other block.
#[test]
fn agreeing_hard_fork_is_finalized_as_any_block() {
    run(async |[directory]| {
        let first = aura(&genesis(), 1, Vec::new());
        let second = aura(&first, 2, Vec::new());
        let third = aura(&second, 3, Vec::new());
        let mut declared = spec::fork(0, (second.hash(), 2));
        declared.authorities = grandpa(&SEED);
        let (_, mut service) = open(directory.path(), &forked(declared), &["--sync=full"]);
        for header in [&first, &second, &third] {
            imports(&mut service, header).await;
        }
        assert!(justification(&mut service, &third, justify(&third, &SEED, 0)).await);
        assert_eq!(service.parts.client.info().finalized_hash, third.hash());
        assert_eq!(service.parts.backend.authority_set().set_id(), 0);
        close(service).await;
    });
}

/// A state import at a BABE block records BABE's epochs and the block's weight in its own
/// transaction, where BABE's own state import writes the epochs in a later write a stop can
/// lose (`babe/src/lib.rs:1384-1426`): after an import with only the client's operation, the
/// next start imports the block's successor.
#[test]
fn babe_state_import_records_its_epochs_with_the_state() {
    run(async |[directory]| {
        let input = generated::document(&[(genesis().hash(), 0)]);
        let first = aura(&genesis(), 1, Vec::new());
        let second = babe(&first, 2, vec![next_epoch()]);
        let third = babe(&second, 3, Vec::new());
        {
            let (_, service) = open(directory.path(), &input, &["--sync=warp"]);
            service
                .parts
                .backend
                .warp(&[shukuzo_store::finality::WarpSyncFragment {
                    header: third.clone(),
                    justification: shukuzo_test_support::justification::justification(
                        &third,
                        &[sp_consensus_grandpa::AuthorityPair::from_seed(&SEED)],
                        1,
                        0,
                    ),
                }])
                .unwrap();
            let mut operation = service.parts.backend.begin_operation().unwrap();
            let _ = operation
                .reset_storage(
                    sp_storage::Storage {
                        top: [(CODE.to_vec(), generated::code())].into(),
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
                    Some(Justifications::from((GRANDPA_ENGINE_ID, justify(&third, &SEED, 0)))),
                    sc_client_api::backend::NewBlockState::Final,
                )
                .unwrap();
            service.parts.backend.commit_operation(operation).unwrap();
            assert!(service.parts.client.get_aux(b"babe_epoch_changes").unwrap().is_some());
            close(service).await;
        }
        let (_, mut service) = open(directory.path(), &input, &["--sync=warp"]);
        let fourth = babe(&third, 4, Vec::new());
        imports(&mut service, &fourth).await;
        assert_eq!(service.parts.client.info().best_hash, fourth.hash());
        close(service).await;
    });
}

/// An archive import that bootstraps at a BABE block, its first hard fork, and ends there
/// records BABE's epochs at that block: the node imports its successor.
#[test]
fn babe_bootstrap_imports_its_successor() {
    run(async |[directory, source]| {
        let first = aura(&genesis(), 1, Vec::new());
        let second = babe(&first, 2, vec![next_epoch()]);
        let third = babe(&second, 3, Vec::new());
        let mut declared = spec::fork(0, (third.hash(), 3));
        declared.authorities = grandpa(&SEED);
        let input = serde_json::to_vec(&spec::document(
            "generated",
            [(CODE.to_vec(), generated::code())],
            &[declared],
        ))
        .unwrap();
        let mut service = imported_over(
            directory.path(),
            source.path(),
            &input,
            "--sync=warp",
            &[(first, None), (second, None), (third.clone(), None)],
        )
        .await;
        let fourth = babe(&third, 4, Vec::new());
        imports(&mut service, &fourth).await;
        assert_eq!(service.parts.client.info().best_hash, fourth.hash());
        close(service).await;
    });
}
