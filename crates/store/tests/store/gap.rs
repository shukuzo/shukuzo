//! The blocks below a warp target are authenticated as ancestors of the block above them, from the
//! trusted checkpoint, whose ancestry must reach the chain input's genesis, and their
//! justifications are kept only where the sets derived over that ancestry verify them. Backfill
//! reports no SDK block gap; it resumes from the lowest block it kept.

use core::num::NonZeroU32;
use core::slice;
use std::sync::Arc;

use parity_scale_codec::Encode as _;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use shukuzo_core::block::{Block, Header};
use shukuzo_store::chain::Request;
use shukuzo_store::finality::WarpSyncFragment;
use shukuzo_store::{ChainInput, ErrorKind, Store, StoreError};
use shukuzo_test_support::generated;
use sp_blockchain::{Backend as _, HeaderBackend as _};
use sp_consensus_grandpa::{AuthorityPair, ConsensusLog, GrandpaJustification, ScheduledChange};
use sp_core::{H256, Pair as _};
use sp_runtime::Justifications;
use sp_storage::StateVersion;

/// The trusted checkpoint's block number.
const CHECKPOINT: u32 = 4;
/// The warp target's block number.
const TARGET: u32 = 8;

/// The chain over `genesis` to `TARGET`, each block's state its parent's and its body empty.
fn headers(genesis: Header) -> Vec<Header> {
    let mut headers = vec![genesis];
    // Bound: each pass appends one child through block `TARGET`.
    while headers.len() <= TARGET as usize {
        let parent = &headers[headers.len() - 1];
        headers.push(shukuzo_test_support::history::child(parent, parent.state_root));
    }
    headers
}

/// The store at `directory` whose chain input is the generated chain with `headers[CHECKPOINT]`
/// as its trusted checkpoint, and that chain's genesis storage.
fn open(
    directory: &std::path::Path,
    headers: &[Header],
    blocks: Option<NonZeroU32>,
) -> (Arc<Store>, sp_storage::Storage) {
    let checkpoint = &headers[CHECKPOINT as usize];
    let (chain, storage) = Request::try_new(
        &generated::document(&[(checkpoint.hash(), CHECKPOINT)]),
        &shukuzo_test_support::runtime::executor(),
        NonZeroU32::new(32),
        None,
    )
    .unwrap();
    let store = Store::open(
        directory,
        chain,
        blocks.map(|blocks| shukuzo_store::pruning::Pruning {
            states: Some(blocks),
            blocks: Some(blocks),
        }),
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            effects: shukuzo_store::sync::testing::observed,
            budgets: shukuzo_store::Budgets { cache_bytes: 1 << 20 },
        },
        None,
        &crate::RANDOMNESS,
    )
    .unwrap();
    (store, storage)
}

/// A store whose chain input is the generated chain with `headers[CHECKPOINT]` as its trusted
/// checkpoint, warp-synced to `headers[TARGET]` as the SDK imports a warp target.
fn warped(
    directory: &std::path::Path,
    headers: &[Header],
    blocks: Option<NonZeroU32>,
) -> Arc<Store> {
    let (store, storage) = open(directory, headers, blocks);
    let import = store.import_lock().write();
    let target = prove_warp(&store, headers);
    commit_warp_target(&store, target, storage);
    drop(import);
    store
}

fn prove_warp<'headers>(store: &Store, headers: &'headers [Header]) -> &'headers Header {
    let checkpoint = &headers[CHECKPOINT as usize];
    let key = AuthorityPair::from_seed(&generated::SEED);
    let fragment = |header: &Header| WarpSyncFragment {
        header: header.clone(),
        justification: shukuzo_test_support::justification::justification(
            header,
            slice::from_ref(&key),
            1,
            0,
        ),
    };
    let target = &headers[TARGET as usize];
    store.warp(&[fragment(checkpoint), fragment(target)]).unwrap();
    target
}

fn commit_warp_target(store: &Store, target: &Header, storage: sp_storage::Storage) {
    let mut operation = store.begin_operation().unwrap();
    let _ = operation.reset_storage(storage, StateVersion::V1).unwrap();
    operation
        .set_block_data(target.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();
}

#[test]
fn warp_publishes_the_target_only_after_its_state_commits() {
    let directory = shukuzo_test_utils::directory::scratch();
    let genesis = generated::genesis();
    let headers = headers(genesis);
    let (store, storage) = open(directory.path(), &headers, None);
    let (initial, mut updates) = store.subscribe_best_heads();
    assert_eq!(initial, (0, H256::zero()));
    let _import = store.import_lock().write();

    let target = prove_warp(&store, &headers);
    assert_eq!(updates.try_recv(), Err(tokio::sync::broadcast::error::TryRecvError::Empty));
    commit_warp_target(&store, target, storage);

    assert_eq!(updates.try_recv(), Ok((target.number, target.hash())));
    assert_eq!(store.subscribe_best_heads().0, (target.number, target.hash()));
}

/// `headers` from `top` down to `bottom` as a backfill response, with empty bodies.
fn response(headers: &[Header], top: u32, bottom: u32) -> Vec<(Header, Vec<Vec<u8>>)> {
    (bottom..=top).rev().map(|number| (headers[number as usize].clone(), Vec::new())).collect()
}

#[test]
fn finality_raises_justification_floor_with_pruning_window() {
    let directory = shukuzo_test_utils::directory::scratch();
    let headers = headers(generated::genesis());
    let store = warped(directory.path(), &headers, Some(NonZeroU32::new(5).unwrap()));
    assert_eq!(store.justification_floor().unwrap(), Some(TARGET));
    let mut parent = headers[TARGET as usize].clone();
    let key = AuthorityPair::from_seed(&generated::SEED);
    for _ in 0..6 {
        let next = shukuzo_test_support::history::child(&parent, parent.state_root);
        let proof =
            shukuzo_test_support::justification::justification(&next, slice::from_ref(&key), 1, 0);
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, parent.hash()).unwrap();
        operation.update_storage(Vec::new(), Vec::new()).unwrap();
        operation
            .set_block_data(
                next.clone(),
                Some(Vec::new()),
                None,
                Some(Justifications::from((
                    sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                    proof.encode(),
                ))),
                NewBlockState::Final,
            )
            .unwrap();
        store.commit_operation(operation).unwrap();
        parent = next;
    }
    assert_eq!(store.window().start, TARGET + 2);
    assert_eq!(store.justification_floor().unwrap(), None);
}

/// Each tampered response is refused before any write, naming the input's fault: one whose first
/// block is not the parent of the lowest block, one whose next block is not the parent of the one
/// before, and one whose body differs from its header's extrinsics root. The untampered response
/// is then kept to genesis, and a justification the authenticated chain does not declare a set for
/// at its block is reported unavailable and never stored.
#[test]
fn tampered_ancestors_are_refused_before_any_write() {
    let directory = shukuzo_test_utils::directory::scratch();
    let headers = headers(generated::genesis());
    let mut store = warped(directory.path(), &headers, None);
    let target = &headers[TARGET as usize];
    assert_eq!(store.lowest_block().unwrap().as_ref(), Some(target));
    assert_eq!(store.info().block_gap, None);

    let mut unlinked = response(&headers, TARGET - 1, 1);
    unlinked[0].0.state_root = H256::repeat_byte(1);
    let mut broken = response(&headers, TARGET - 1, 1);
    broken[2].0.digest.push(sp_runtime::DigestItem::Other(vec![1]));
    let mut altered = response(&headers, TARGET - 1, 1);
    altered[1].1 = vec![vec![1_u8; 4].encode()];
    let invalid: Vec<H256> =
        [&unlinked[0], &broken[2]].into_iter().map(|block| block.0.hash()).collect();
    for tampered in [unlinked, broken] {
        let error = shukuzo_store::testing::record_ancestry(&store, tampered).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Source, "{error}");
        assert_eq!(store.lowest_block().unwrap().as_ref(), Some(target));
        // reason: the checkpoint's header is the warp fold's, kept before any backfill.
        for header in
            headers[1..TARGET as usize].iter().filter(|header| header.number != CHECKPOINT)
        {
            assert_eq!(store.header(header.hash()).unwrap(), None, "{error}");
        }
    }

    let error = shukuzo_store::testing::record_ancestry(&store, altered.clone()).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Source);
    assert!(
        matches!(error, StoreError::ExtrinsicsRootMismatch { block, found: _ } if block == TARGET - 2),
        "{error:?}"
    );
    assert_eq!(store.lowest_block().unwrap().as_ref(), Some(target));
    assert_eq!(store.head(), Some((target.number, target.hash())));
    drop(store);
    store = open(directory.path(), &headers, None).0;
    let error = shukuzo_store::testing::record_ancestry(&store, altered).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Source);
    assert!(
        matches!(error, StoreError::ExtrinsicsRootMismatch { block, found: _ } if block == TARGET - 2),
        "{error:?}"
    );
    assert_eq!(store.lowest_block().unwrap().as_ref(), Some(target));
    assert_eq!(store.head(), Some((target.number, target.hash())));
    for header in headers[1..TARGET as usize].iter().filter(|header| header.number != CHECKPOINT) {
        assert!(store.header(header.hash()).unwrap().is_none());
        assert!(store.body(header.hash()).unwrap().is_none());
    }

    assert_eq!(
        shukuzo_store::testing::record_ancestry(&store, response(&headers, TARGET - 1, 1)).unwrap(),
        generated::genesis()
    );
    let forger = AuthorityPair::from_seed(&[9; 32]);
    let key = AuthorityPair::from_seed(&generated::SEED);
    let mut proofs = (1..TARGET)
        .rev()
        .map(|number| {
            let header = &headers[number as usize];
            let signer = if number == TARGET - 2 { &forger } else { &key };
            let proof = (number != 2).then(|| {
                Justifications::from((
                    sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                    shukuzo_test_support::justification::justification(
                        header,
                        slice::from_ref(signer),
                        1,
                        0,
                    )
                    .encode(),
                ))
            });
            (header.hash(), proof)
        })
        .collect::<Vec<_>>();
    assert_eq!(
        store.settle_justifications(1, &proofs).unwrap(),
        shukuzo_store::Settlement::InvalidJustification(TARGET - 2)
    );
    for (hash, proof) in &mut proofs {
        if *hash == headers[(TARGET - 2) as usize].hash() {
            *proof = None;
        }
    }
    assert!(matches!(
        store.settle_justifications(1, &proofs).unwrap(),
        shukuzo_store::Settlement::Settled(_)
    ));
    for header in &headers[1..TARGET as usize] {
        assert_eq!(store.header(header.hash()).unwrap().as_ref(), Some(header));
        assert_eq!(store.body(header.hash()).unwrap(), Some(Vec::new()));
    }
    assert_eq!(store.justifications(headers[TARGET as usize - 2].hash()).unwrap(), None);
    assert_eq!(store.justified().unwrap(), Some(1));
    for number in [1, 2, 3, 5, 7] {
        assert_eq!(
            store.justifications(headers[number].hash()).unwrap().is_some(),
            number as u32 >= CHECKPOINT,
            "block {number} retains its own proof result"
        );
    }
    assert_eq!(store.lowest_block().unwrap().as_ref(), Some(&generated::genesis()));
    assert_eq!(store.info().block_gap, None);
    for (invalid, number) in invalid.into_iter().zip([TARGET - 1, TARGET - 3]) {
        assert_eq!(store.header(invalid).unwrap(), None);
        assert_eq!(store.hash(number).unwrap(), Some(headers[number as usize].hash()));
    }
}

/// Backfill resumes after a restart from the lowest block it kept: a store reopened after a
/// response was kept reports that block, refuses one that does not extend below it, and keeps
/// the rest to genesis from there.
#[test]
fn ancestors_resume_from_the_lowest_kept_block() {
    let directory = shukuzo_test_utils::directory::scratch();
    let headers = headers(generated::genesis());
    let store = warped(directory.path(), &headers, None);
    let middle = CHECKPOINT - 1;
    assert_eq!(
        &shukuzo_store::testing::record_ancestry(&store, response(&headers, TARGET - 1, middle))
            .unwrap(),
        &headers[middle as usize]
    );
    drop(store);
    let (store, _) = open(directory.path(), &headers, None);
    assert_eq!(store.lowest_block().unwrap().as_ref(), Some(&headers[middle as usize]));
    let error = shukuzo_store::testing::record_ancestry(&store, response(&headers, TARGET - 1, 1))
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Source, "{error}");
    assert_eq!(
        shukuzo_store::testing::record_ancestry(&store, response(&headers, middle - 1, 1)).unwrap(),
        generated::genesis()
    );
    assert_eq!(store.header(headers[1].hash()).unwrap().as_ref(), Some(&headers[1]));
}

/// A trusted checkpoint whose ancestry reaches a genesis other than the chain input's is refused
/// at block 1, naming the genesis it reaches, before any write: each trusted input checks the
/// other.
#[test]
fn ancestry_reaching_another_genesis_is_refused() {
    let directory = shukuzo_test_utils::directory::scratch();
    let genesis = generated::genesis();
    let other = shukuzo_test_support::history::header(0, H256::repeat_byte(9), genesis.state_root);
    let headers = headers(other.clone());
    let store = warped(directory.path(), &headers, None);
    let error = shukuzo_store::testing::record_ancestry(&store, response(&headers, TARGET - 1, 1))
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Source, "{error}");
    assert!(
        matches!(error, StoreError::GenesisMismatch { found } if found == other.hash()),
        "{error:?}"
    );
    assert_eq!(store.lowest_block().unwrap().as_ref(), Some(&headers[TARGET as usize]));
    assert_eq!(store.header(headers[1].hash()).unwrap(), None);
}

const SCHEDULED: usize = 3;
const FORCED: usize = 7;
const FORK: usize = 9;
const LAST: usize = 12;
/// A forced reset below the first configured hard fork authenticates as ancestry, but supplies
/// no authority set or verified transition below that trust floor.
#[test]
fn forced_reset_below_the_trust_floor_has_no_derived_set() {
    let key = |seed: u8| AuthorityPair::from_seed(&[seed; 32]);
    let genesis_key = AuthorityPair::from_seed(&generated::SEED);
    let (scheduled, forced, forger) = (key(11), key(12), key(13));
    let change = |pair: &AuthorityPair| ScheduledChange {
        next_authorities: vec![(pair.public().into(), 1)],
        delay: 0,
    };
    let mut headers = vec![generated::genesis()];
    // Bound: each pass appends one child through block `LAST`.
    while headers.len() <= LAST {
        let parent = &headers[headers.len() - 1];
        let mut header = shukuzo_test_support::history::child(parent, parent.state_root);
        let log = match headers.len() {
            SCHEDULED => Some(ConsensusLog::<u32>::ScheduledChange(change(&scheduled))),
            FORCED => Some(ConsensusLog::<u32>::ForcedChange(0, change(&forced))),
            _ => None,
        };
        if let Some(log) = log {
            header.digest.push(sp_runtime::DigestItem::Consensus(
                sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                log.encode(),
            ));
        }
        headers.push(header);
    }
    let fork = sc_consensus_grandpa::AuthoritySetHardFork {
        set_id: 5,
        block: (headers[FORK].hash(), FORK as u32),
        authorities: vec![(forced.public().into(), 1)],
        last_finalized: None,
    };
    let document = serde_json::to_vec(&shukuzo_test_support::spec::document(
        "generated",
        [(sp_storage::well_known_keys::CODE.to_vec(), generated::code())],
        &[fork],
    ))
    .unwrap();
    let (chain, storage) = Request::try_new(
        &document,
        &shukuzo_test_support::runtime::executor(),
        NonZeroU32::new(32),
        None,
    )
    .unwrap();
    assert_eq!(chain.genesis(), &headers[0]);
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Store::open(
        directory.path(),
        chain,
        None,
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            effects: shukuzo_store::sync::testing::observed,
            budgets: shukuzo_store::Budgets { cache_bytes: 1 << 20 },
        },
        None,
        &crate::RANDOMNESS,
    )
    .unwrap();
    let justify = |header: &Header, pair: &AuthorityPair, set: u64| {
        shukuzo_test_support::justification::justification(header, slice::from_ref(pair), 1, set)
    };
    let import = store.import_lock().write();
    store
        .warp(&[
            WarpSyncFragment {
                header: headers[FORK].clone(),
                justification: justify(&headers[FORK], &forced, 5),
            },
            WarpSyncFragment {
                header: headers[LAST].clone(),
                justification: justify(&headers[LAST], &forced, 5),
            },
        ])
        .unwrap();
    let mut operation = store.begin_operation().unwrap();
    let _ = operation.reset_storage(storage, StateVersion::V1).unwrap();
    operation
        .set_block_data(headers[LAST].clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();
    drop(import);
    assert_eq!(store.justification_floor().unwrap(), Some(LAST as u32));
    let _ = shukuzo_store::testing::record_ancestry(&store, response(&headers, LAST as u32 - 1, 1))
        .unwrap();
    assert_eq!(store.justification_floor().unwrap(), Some(1));
    assert_eq!(store.justified().unwrap(), Some(LAST as u32));
    // reason: the warp proof crossed no change; the sets settling derives record theirs.
    assert_eq!(store.set_changes().unwrap(), []);
    let proofs = [
        (SCHEDULED, justify(&headers[SCHEDULED], &genesis_key, 3)),
        (5, justify(&headers[5], &scheduled, 4)),
        (FORCED, justify(&headers[FORCED], &forced, 5)),
        (10, justify(&headers[10], &forced, 5)),
        (1, justify(&headers[1], &forger, 3)),
    ];
    let served = (1..LAST)
        .rev()
        .map(|number| {
            let proof = proofs.iter().find(|(at, _)| *at == number).map(|(_, proof)| {
                Justifications::from((sp_consensus_grandpa::GRANDPA_ENGINE_ID, proof.encode()))
            });
            (headers[number].hash(), proof)
        })
        .collect::<Vec<_>>();
    assert_eq!(
        store.settle_justifications(1, &served).unwrap(),
        shukuzo_store::Settlement::Settled(1)
    );
    assert_eq!(store.set_changes().unwrap(), []);
    for (number, kept) in
        [(SCHEDULED, false), (5, false), (FORCED, false), (10, true), (1, false), (2, false)]
    {
        assert_eq!(
            store.justifications(headers[number].hash()).unwrap().is_some(),
            kept,
            "block {number}"
        );
    }
}

#[test]
fn first_hard_fork_is_the_finality_trust_floor() {
    let headers = headers(generated::genesis());
    let genesis_key = AuthorityPair::from_seed(&generated::SEED);
    let proof = |header: &Header, key: &AuthorityPair| {
        shukuzo_test_support::justification::justification(header, slice::from_ref(key), 1, 0)
    };
    for mismatch in [false, true] {
        let configured =
            AuthorityPair::from_seed(if mismatch { &[9; 32] } else { &generated::SEED });
        let checkpoint = &headers[CHECKPOINT as usize];
        let fork = sc_consensus_grandpa::AuthoritySetHardFork {
            set_id: 0,
            block: (checkpoint.hash(), checkpoint.number),
            authorities: vec![(configured.public().into(), 1)],
            last_finalized: None,
        };
        let document = serde_json::to_vec(&shukuzo_test_support::spec::document(
            "generated",
            [(sp_storage::well_known_keys::CODE.to_vec(), generated::code())],
            &[fork],
        ))
        .unwrap();
        let (chain, storage) = Request::try_new(
            &document,
            &shukuzo_test_support::runtime::executor(),
            NonZeroU32::new(32),
            None,
        )
        .unwrap();
        assert_eq!(chain.genesis(), &headers[0]);
        let directory = shukuzo_test_utils::directory::scratch();
        let store = Store::open(
            directory.path(),
            chain,
            None,
            shukuzo_store::Resources {
                hasher: shukuzo_store::SeedableRandomState::fixed(),
                effects: shukuzo_store::sync::testing::observed,
                budgets: shukuzo_store::Budgets { cache_bytes: 1 << 20 },
            },
            None,
            &crate::RANDOMNESS,
        )
        .unwrap();
        let target = &headers[TARGET as usize];
        {
            let _import = store.import_lock().write();
            let fragment = |header: &Header| WarpSyncFragment {
                header: header.clone(),
                justification: proof(header, &configured),
            };
            store.warp(&[fragment(checkpoint), fragment(target)]).unwrap();
            let mut operation = store.begin_operation().unwrap();
            let _ = operation.reset_storage(storage, StateVersion::V1).unwrap();
            operation
                .set_block_data(target.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
                .unwrap();
            store.commit_operation(operation).unwrap();
        }
        let _ = shukuzo_store::testing::record_ancestry(&store, response(&headers, TARGET - 1, 1))
            .unwrap();
        assert_eq!(store.justification_floor().unwrap(), Some(1));
        let proofs = [
            (2, proof(&headers[2], &configured).encode()),
            (3, proof(&headers[3], &genesis_key).encode()),
            (5, proof(&headers[5], &configured).encode()),
        ];
        let served = (1..TARGET)
            .rev()
            .map(|number| {
                let proof = proofs.iter().find(|(at, _)| *at == number).map(|(_, proof)| {
                    Justifications::from((sp_consensus_grandpa::GRANDPA_ENGINE_ID, proof.clone()))
                });
                (headers[number as usize].hash(), proof)
            })
            .collect::<Vec<_>>();
        assert_eq!(
            store.settle_justifications(1, &served).unwrap(),
            shukuzo_store::Settlement::Settled(1)
        );
        for (number, proof) in proofs {
            let actual =
                store.justifications(headers[number as usize].hash()).unwrap().and_then(|proofs| {
                    proofs.into_justification(sp_consensus_grandpa::GRANDPA_ENGINE_ID)
                });
            let expected = if number >= CHECKPOINT {
                let verified =
                    sc_consensus_grandpa::GrandpaJustification::<Block>::decode_with_legacy(&proof)
                        .unwrap();
                Some(verified.encode_with_legacy())
            } else {
                None
            };
            assert_eq!(actual, expected, "block {number}, mismatch {mismatch}");
        }
        assert_eq!(store.lowest_block().unwrap().as_ref(), Some(&headers[0]));
        assert_eq!(store.justified().unwrap(), Some(1));
    }
}

const SIGNAL: usize = 3;
const DELAY: u32 = 3;
const ENACTED: usize = SIGNAL + DELAY as usize;
/// Ancestry authentication over a generated chain whose first hard fork is genesis, set 0, and
/// whose later hard fork names set 1 after a scheduled change signalled with a delay, whose
/// signalling block carries no justification: a store warp-synced from genesis across the later
/// hard fork settles the justifications down to it once backfill has kept it, from the set it
/// names, before backfill reaches genesis; then, at genesis, every earlier one forward from set 0
/// through the delayed change, keeping the enactment block's justification. No justification is
/// needed at the signalling block, and only a forged one is reported unavailable.
#[test]
fn genesis_first_settles_from_the_later_hard_fork_then_forward_across_a_delayed_change() {
    let genesis_key = AuthorityPair::from_seed(&generated::SEED);
    let next = AuthorityPair::from_seed(&[11; 32]);
    let mut headers = vec![generated::genesis()];
    // Bound: each pass appends one child through block `LAST`.
    while headers.len() <= LAST {
        let parent = &headers[headers.len() - 1];
        let mut header = shukuzo_test_support::history::child(parent, parent.state_root);
        if headers.len() == SIGNAL {
            header.digest.push(sp_runtime::DigestItem::Consensus(
                sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                ConsensusLog::<u32>::ScheduledChange(ScheduledChange {
                    next_authorities: vec![(next.public().into(), 1)],
                    delay: DELAY,
                })
                .encode(),
            ));
        }
        headers.push(header);
    }
    let fork =
        |set_id, number: usize, pair: &AuthorityPair| sc_consensus_grandpa::AuthoritySetHardFork {
            set_id,
            block: (headers[number].hash(), number as u32),
            authorities: vec![(pair.public().into(), 1)],
            last_finalized: None,
        };
    let document = serde_json::to_vec(&shukuzo_test_support::spec::document(
        "generated",
        [(sp_storage::well_known_keys::CODE.to_vec(), generated::code())],
        &[fork(0, 0, &genesis_key), fork(1, FORK, &next)],
    ))
    .unwrap();
    let (chain, storage) = Request::try_new(
        &document,
        &shukuzo_test_support::runtime::executor(),
        NonZeroU32::new(32),
        None,
    )
    .unwrap();
    assert_eq!(chain.first_hard_fork(), (headers[0].hash(), 0));
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Store::open(
        directory.path(),
        chain,
        None,
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            effects: shukuzo_store::sync::testing::observed,
            budgets: shukuzo_store::Budgets { cache_bytes: 1 << 20 },
        },
        None,
        &crate::RANDOMNESS,
    )
    .unwrap();
    let justify = |number: usize, pair: &AuthorityPair, set: u64| {
        shukuzo_test_support::justification::justification(
            &headers[number],
            slice::from_ref(pair),
            1,
            set,
        )
    };
    let import = store.import_lock().write();
    store
        .warp(&[
            WarpSyncFragment {
                header: headers[FORK].clone(),
                justification: justify(FORK, &next, 1),
            },
            WarpSyncFragment {
                header: headers[LAST].clone(),
                justification: justify(LAST, &next, 1),
            },
        ])
        .unwrap();
    let mut operation = store.begin_operation().unwrap();
    let _ = operation.reset_storage(storage, StateVersion::V1).unwrap();
    operation
        .set_block_data(headers[LAST].clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();
    drop(import);
    let served = |top: usize, bottom: usize, proofs: &[(usize, GrandpaJustification<Header>)]| {
        (bottom..=top)
            .rev()
            .map(|number| {
                let proof = proofs.iter().find(|(at, _)| *at == number).map(|(_, proof)| {
                    Justifications::from((sp_consensus_grandpa::GRANDPA_ENGINE_ID, proof.encode()))
                });
                (headers[number].hash(), proof)
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(store.justification_floor().unwrap(), Some(LAST as u32));
    let _ = shukuzo_store::testing::record_ancestry(
        &store,
        response(&headers, LAST as u32 - 1, FORK as u32),
    )
    .unwrap();
    assert_eq!(store.justification_floor().unwrap(), Some(FORK as u32));
    assert_eq!(
        store
            .settle_justifications(
                FORK as u32,
                &served(LAST - 1, FORK, &[(10, justify(10, &next, 1))])
            )
            .unwrap(),
        shukuzo_store::Settlement::Settled(FORK as u32)
    );
    let _ = shukuzo_store::testing::record_ancestry(&store, response(&headers, FORK as u32 - 1, 1))
        .unwrap();
    assert_eq!(store.justification_floor().unwrap(), Some(1));
    let proofs = [
        (8, justify(8, &next, 1)),
        (ENACTED, justify(ENACTED, &genesis_key, 0)),
        (4, justify(4, &next, 1)),
        (2, justify(2, &genesis_key, 0)),
    ];
    assert_eq!(
        store.settle_justifications(1, &served(FORK - 1, 1, &proofs)).unwrap(),
        shukuzo_store::Settlement::InvalidJustification(4)
    );
    let proofs = proofs.into_iter().filter(|(number, _)| *number != 4).collect::<Vec<_>>();
    assert_eq!(
        store.settle_justifications(1, &served(FORK - 1, 1, &proofs)).unwrap(),
        shukuzo_store::Settlement::Settled(1)
    );
    // reason: the sets settling derives record the change below the later hard fork.
    assert_eq!(store.set_changes().unwrap(), vec![(0, ENACTED as u32)]);
    for (number, kept) in
        [(10, true), (8, true), (ENACTED, true), (4, false), (SIGNAL, false), (2, true)]
    {
        assert_eq!(
            store.justifications(headers[number].hash()).unwrap().is_some(),
            kept,
            "block {number}"
        );
    }
}

const WARP_FORK: usize = 4;

/// A warp proof's fragment at a later configured hard fork, whose header schedules a change, is
/// verified by the set the fork names, set 5, and kept with it, so the set changes name set 5
/// ending at the fork's block before backfill, as they do once backfill derives the sets.
#[test]
fn warp_change_at_a_later_hard_fork_keeps_the_forks_set() {
    let key = |seed: u8| AuthorityPair::from_seed(&[seed; 32]);
    let (genesis_key, forked, next) =
        (AuthorityPair::from_seed(&generated::SEED), key(15), key(16));
    let mut headers = vec![generated::genesis()];
    // Bound: each pass appends one child through block `TARGET`.
    while headers.len() <= TARGET as usize {
        let parent = &headers[headers.len() - 1];
        let mut header = shukuzo_test_support::history::child(parent, parent.state_root);
        if headers.len() == WARP_FORK {
            let change =
                ScheduledChange { next_authorities: vec![(next.public().into(), 1)], delay: 0 };
            header.digest.push(sp_runtime::DigestItem::Consensus(
                sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                ConsensusLog::<u32>::ScheduledChange(change).encode(),
            ));
        }
        headers.push(header);
    }
    let fork = |set_id, header: &Header, pair: &AuthorityPair| {
        sc_consensus_grandpa::AuthoritySetHardFork {
            set_id,
            block: (header.hash(), header.number),
            authorities: vec![(pair.public().into(), 1)],
            last_finalized: None,
        }
    };
    let document = serde_json::to_vec(&shukuzo_test_support::spec::document(
        "generated",
        [(sp_storage::well_known_keys::CODE.to_vec(), generated::code())],
        &[fork(0, &headers[0], &genesis_key), fork(5, &headers[WARP_FORK], &forked)],
    ))
    .unwrap();
    let (chain, storage) = Request::try_new(
        &document,
        &shukuzo_test_support::runtime::executor(),
        NonZeroU32::new(32),
        None,
    )
    .unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Store::open(
        directory.path(),
        chain,
        None,
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            effects: shukuzo_store::sync::testing::observed,
            budgets: shukuzo_store::Budgets { cache_bytes: 1 << 20 },
        },
        None,
        &crate::RANDOMNESS,
    )
    .unwrap();
    let fragment = |header: &Header, pair: &AuthorityPair, set| WarpSyncFragment {
        header: header.clone(),
        justification: shukuzo_test_support::justification::justification(
            header,
            slice::from_ref(pair),
            1,
            set,
        ),
    };
    let target = &headers[TARGET as usize];
    {
        let _import = store.import_lock().write();
        store
            .warp(&[fragment(&headers[WARP_FORK], &forked, 5), fragment(target, &next, 6)])
            .unwrap();
        let mut operation = store.begin_operation().unwrap();
        let _ = operation.reset_storage(storage, StateVersion::V1).unwrap();
        operation
            .set_block_data(target.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();
    }
    assert_eq!(store.authority_set().set_id(), 6);
    assert_eq!(store.set_changes().unwrap(), vec![(5, WARP_FORK as u32)]);
    let _ =
        shukuzo_store::testing::record_ancestry(&store, response(&headers, TARGET - 1, 1)).unwrap();
    assert_eq!(store.justification_floor().unwrap(), Some(1));
    assert_eq!(store.set_changes().unwrap(), vec![(5, WARP_FORK as u32)]);
}

/// A generated chain shaped as genesis-first Finney: genesis is the first hard fork at set 0, and
/// the later hard fork, the trusted checkpoint, names set 5 and schedules set 6 with no delay. Warp
/// sync crosses the checkpoint, whose justification set 5 signs, so the change the store records
/// for it is set 5's, before backfill and after the store reopens.
#[test]
fn genesis_first_warp_waits_for_checkpoint_ancestry() {
    let genesis_key = AuthorityPair::from_seed(&generated::SEED);
    let checkpoint_key = AuthorityPair::from_seed(&[11; 32]);
    let next = AuthorityPair::from_seed(&[12; 32]);
    let mut headers = vec![generated::genesis()];
    // Bound: each pass appends one child through block `LAST`.
    while headers.len() <= LAST {
        let parent = &headers[headers.len() - 1];
        let mut header = shukuzo_test_support::history::child(parent, parent.state_root);
        let successor = if (2..=6).contains(&headers.len()) {
            Some(checkpoint_key.public())
        } else if headers.len() == FORK {
            Some(next.public())
        } else {
            None
        };
        if let Some(successor) = successor {
            header.digest.push(sp_runtime::DigestItem::Consensus(
                sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                ConsensusLog::<u32>::ScheduledChange(ScheduledChange {
                    next_authorities: vec![(successor.into(), 1)],
                    delay: 0,
                })
                .encode(),
            ));
        }
        headers.push(header);
    }
    let fork =
        |set_id, number: usize, pair: &AuthorityPair| sc_consensus_grandpa::AuthoritySetHardFork {
            set_id,
            block: (headers[number].hash(), number as u32),
            authorities: vec![(pair.public().into(), 1)],
            last_finalized: None,
        };
    let mut document = shukuzo_test_support::spec::document(
        "generated",
        [(sp_storage::well_known_keys::CODE.to_vec(), generated::code())],
        &[fork(0, 0, &genesis_key)],
    );
    document["grandpaWarpSyncCheckpoint"] = serde_json::json!({
        "finalizedBlockHeader": format!("0x{}", hex::encode(headers[FORK].encode())),
        "grandpaAuthoritySet": format!("0x{}", hex::encode((5_u64, vec![(checkpoint_key.public(), 1_u64)]).encode())),
    });
    let document = serde_json::to_vec(&document).unwrap();
    let open = || {
        let (chain, storage) = Request::try_new(
            &document,
            &shukuzo_test_support::runtime::executor(),
            NonZeroU32::new(32),
            None,
        )
        .unwrap();
        (chain, storage)
    };
    let directory = shukuzo_test_utils::directory::scratch();
    let store = |chain| {
        Store::open(
            directory.path(),
            chain,
            None,
            shukuzo_store::Resources {
                hasher: shukuzo_store::SeedableRandomState::fixed(),
                effects: shukuzo_store::sync::testing::observed,
                budgets: shukuzo_store::Budgets { cache_bytes: 1 << 20 },
            },
            None,
            &crate::RANDOMNESS,
        )
        .unwrap()
    };
    let justify = |number: usize, pair: &AuthorityPair, set: u64| {
        shukuzo_test_support::justification::justification(
            &headers[number],
            slice::from_ref(pair),
            1,
            set,
        )
    };
    let (chain, storage) = open();
    let warped = store(chain);
    let import = warped.import_lock().write();
    warped
        .warp(&[
            WarpSyncFragment {
                header: headers[FORK].clone(),
                justification: justify(FORK, &checkpoint_key, 5),
            },
            WarpSyncFragment {
                header: headers[LAST].clone(),
                justification: justify(LAST, &next, 6),
            },
        ])
        .unwrap();
    let mut operation = warped.begin_operation().unwrap();
    let _ = operation.reset_storage(storage, StateVersion::V1).unwrap();
    operation
        .set_block_data(headers[LAST].clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    warped.commit_operation(operation).unwrap();
    drop(import);
    // reason: the fragment ending set 5 is kept as an authenticated block with its
    // justification, below the warp target.
    let kept = |store: &Store| {
        let hash = sp_blockchain::HeaderBackend::hash(store, FORK as u32).unwrap();
        let proof = sp_blockchain::Backend::justifications(store, headers[FORK].hash()).unwrap();
        (hash, proof.is_some())
    };
    let _ = shukuzo_store::testing::record_ancestry(
        &warped,
        response(&headers, LAST as u32 - 1, FORK as u32 + 2),
    )
    .unwrap();
    assert!(
        matches!(warped.settle_justifications(FORK as u32 + 2, &[]), Err(StoreError::InvalidRange)),
        "an unarrived checkpoint cannot derive the kept window"
    );
    assert_eq!(warped.justified().unwrap(), Some(LAST as u32));
    assert_eq!(warped.justification_floor().unwrap(), Some(LAST as u32));
    let _ = shukuzo_store::testing::record_ancestry(
        &warped,
        response(&headers, FORK as u32 + 1, FORK as u32),
    )
    .unwrap();
    assert_eq!(
        warped.settle_justifications(FORK as u32, &[]).unwrap(),
        shukuzo_store::Settlement::Settled(FORK as u32)
    );
    assert_eq!(warped.justification_floor().unwrap(), Some(FORK as u32));
    assert_eq!(kept(&warped), (Some(headers[FORK].hash()), true));
    assert_eq!(warped.set_changes().unwrap(), [(5, FORK as u32)]);
    assert_eq!(shukuzo_store::testing::finality_validated(&warped).unwrap(), None);
    let _ =
        shukuzo_store::testing::record_ancestry(&warped, response(&headers, FORK as u32 - 1, 1))
            .unwrap();
    let proofs = (1..FORK)
        .rev()
        .map(|number| {
            let proof = (2..=6).contains(&number).then(|| {
                Justifications::from((
                    sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                    justify(
                        number,
                        if number == 2 { &genesis_key } else { &checkpoint_key },
                        number as u64 - 2,
                    )
                    .encode(),
                ))
            });
            (headers[number].hash(), proof)
        })
        .collect::<Vec<_>>();
    assert_eq!(
        warped.settle_justifications(1, &proofs).unwrap(),
        shukuzo_store::Settlement::Settled(1)
    );
    assert_eq!(shukuzo_store::testing::finality_validated(&warped).unwrap(), Some(LAST as u32));
    let changes = [(0, 2), (1, 3), (2, 4), (3, 5), (4, 6), (5, FORK as u32)];
    assert_eq!(warped.set_changes().unwrap(), changes);
    drop(warped);
    let reopened = store(open().0);
    assert_eq!(kept(&reopened), (Some(headers[FORK].hash()), true));
    assert_eq!(reopened.set_changes().unwrap(), changes);
    assert_eq!(shukuzo_store::testing::finality_validated(&reopened).unwrap(), Some(LAST as u32));
}

/// A marked checkpoint may bootstrap warp, but the ancestry fold must derive its declared set.
fn checkpoint_history(tampered: bool) -> (serde_json::Value, Vec<Header>, Vec<AuthorityPair>) {
    let keys = vec![
        AuthorityPair::from_seed(&generated::SEED),
        AuthorityPair::from_seed(&[11; 32]),
        AuthorityPair::from_seed(&[12; 32]),
    ];
    let mut headers = vec![generated::genesis()];
    // Bound: each pass appends one child through block `TARGET`.
    while headers.len() <= TARGET as usize {
        let parent = &headers[headers.len() - 1];
        let mut header = shukuzo_test_support::history::child(parent, parent.state_root);
        let next = match header.number {
            2 => Some(if tampered { keys[0].public() } else { keys[1].public() }),
            CHECKPOINT => Some(keys[2].public()),
            _ => None,
        };
        if let Some(next) = next {
            header.digest.push(sp_runtime::DigestItem::Consensus(
                sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                ConsensusLog::<u32>::ScheduledChange(ScheduledChange {
                    next_authorities: vec![(next.into(), 1)],
                    delay: 0,
                })
                .encode(),
            ));
        }
        headers.push(header);
    }
    let mut document: serde_json::Value =
        serde_json::from_slice(&generated::document(&[(headers[0].hash(), 0)])).unwrap();
    document["grandpaWarpSyncCheckpoint"] = serde_json::json!({
        "finalizedBlockHeader": format!("0x{}", hex::encode(headers[CHECKPOINT as usize].encode())),
        "grandpaAuthoritySet": format!("0x{}", hex::encode((1_u64, vec![(keys[1].public(), 1_u64)]).encode())),
    });
    (document, headers, keys)
}

fn checkpoint_warp(
    tampered: bool,
    later: bool,
) -> (shukuzo_test_utils::directory::Scratch, Arc<Store>, Vec<Header>, Vec<AuthorityPair>) {
    let (mut document, headers, keys) = checkpoint_history(tampered);
    if later {
        document["shukuzo"]["hardForks"].as_array_mut().unwrap().push(serde_json::json!({
            "setId": 2,
            "block": [format!("0x{}", hex::encode(headers[6].hash())), 6],
            "authorities": [[keys[2].public(), 1]],
            "lastFinalized": null,
        }));
    }
    let (chain, storage) = Request::try_new(
        &serde_json::to_vec(&document).unwrap(),
        &shukuzo_test_support::runtime::executor(),
        NonZeroU32::new(32),
        None,
    )
    .unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Store::open(
        directory.path(),
        chain,
        None,
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            effects: shukuzo_store::sync::testing::observed,
            budgets: shukuzo_store::Budgets { cache_bytes: 1 << 20 },
        },
        None,
        &crate::RANDOMNESS,
    )
    .unwrap();
    let fragment = |number: u32, set: u64, key: usize| WarpSyncFragment {
        header: headers[number as usize].clone(),
        justification: shukuzo_test_support::justification::justification(
            &headers[number as usize],
            slice::from_ref(&keys[key]),
            1,
            set,
        ),
    };
    let import = store.import_lock().write();
    store
        .warp(&[
            if later { fragment(6, 2, 2) } else { fragment(CHECKPOINT, 1, 1) },
            fragment(TARGET, 2, 2),
        ])
        .unwrap();
    let mut operation = store.begin_operation().unwrap();
    let _ = operation.reset_storage(storage, StateVersion::V1).unwrap();
    operation
        .set_block_data(
            headers[TARGET as usize].clone(),
            Some(Vec::new()),
            None,
            None,
            NewBlockState::Final,
        )
        .unwrap();
    store.commit_operation(operation).unwrap();
    drop(import);
    let _ =
        shukuzo_store::testing::record_ancestry(&store, response(&headers, TARGET - 1, 0)).unwrap();
    (directory, store, headers, keys)
}

#[test]
fn tampered_checkpoint_is_refused_when_history_reaches_it() {
    let (_path, store, headers, keys) = checkpoint_warp(true, false);
    let proofs = (0..TARGET)
        .rev()
        .map(|number| {
            let (set, key) = if number < CHECKPOINT {
                (u64::from(number > 2), 0)
            } else if number == CHECKPOINT {
                (1, 1)
            } else {
                (2, 2)
            };
            let proof = shukuzo_test_support::justification::justification(
                &headers[number as usize],
                slice::from_ref(&keys[key]),
                1,
                set,
            )
            .encode();
            (
                headers[number as usize].hash(),
                Some(Justifications::from((sp_consensus_grandpa::GRANDPA_ENGINE_ID, proof))),
            )
        })
        .collect::<Vec<_>>();
    let error = store
        .settle_justifications(store.justification_floor().unwrap().unwrap(), &proofs)
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Source);
    assert!(matches!(error, StoreError::AuthoritySetMismatch { block: CHECKPOINT }), "{error:?}");
}

#[test]
fn backfill_records_only_authenticated_changes() {
    let (_path, store, headers, _keys) = checkpoint_warp(false, false);
    let before = store.set_changes().unwrap();
    let proofs: Vec<_> =
        (0..TARGET).rev().map(|number| (headers[number as usize].hash(), None)).collect();
    assert_eq!(
        store.settle_justifications(1, &proofs).unwrap(),
        shukuzo_store::Settlement::JustificationRequired(2)
    );
    assert_eq!(
        store.set_changes().unwrap(),
        before,
        "an enactment without a proof must not record a transition"
    );
}

#[test]
fn checkpoint_origin_is_part_of_chain_identity() {
    let (marked, headers, keys) = checkpoint_history(false);
    let mut ordinary = marked.clone();
    let _ = ordinary.as_object_mut().unwrap().remove("grandpaWarpSyncCheckpoint").unwrap();
    ordinary["shukuzo"]["hardForks"].as_array_mut().unwrap().push(serde_json::json!({
        "setId": 1,
        "block": [format!("0x{}", hex::encode(headers[CHECKPOINT as usize].hash())), CHECKPOINT],
        "authorities": [[keys[1].public(), 1]],
        "lastFinalized": null,
    }));
    let chain = |document: &serde_json::Value| {
        Request::try_new(
            &serde_json::to_vec(document).unwrap(),
            &shukuzo_test_support::runtime::executor(),
            NonZeroU32::new(32),
            None,
        )
        .unwrap()
        .0
    };
    assert_ne!(chain(&marked).identity(u32::MAX), chain(&ordinary).identity(u32::MAX));
}

/// Missing and invalid enactment proofs hold both the settlement and execution frontier.
#[test]
fn withheld_enactment_justification_holds_validated() {
    let (path, store, headers, keys) = checkpoint_warp(false, false);
    assert_eq!(shukuzo_store::testing::finality_validated(&store).unwrap(), Some(1));
    let before = store.set_changes().unwrap();
    let proof = |number: u32, key: usize, set| {
        (
            headers[number as usize].hash(),
            Some(Justifications::from((
                sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                shukuzo_test_support::justification::justification(
                    &headers[number as usize],
                    slice::from_ref(&keys[key]),
                    1,
                    set,
                )
                .encode(),
            ))),
        )
    };
    assert_eq!(
        store.settle_justifications(1, &[proof(2, 1, 1)]).unwrap(),
        shukuzo_store::Settlement::JustificationRequired(2)
    );
    assert_eq!(store.justified().unwrap(), Some(TARGET));
    assert_eq!(shukuzo_store::testing::finality_validated(&store).unwrap(), Some(1));
    assert_eq!(store.set_changes().unwrap(), before);
    assert_eq!(
        store.settle_justifications(1, &[proof(2, 0, 0), proof(CHECKPOINT, 1, 1)]).unwrap(),
        shukuzo_store::Settlement::Settled(1)
    );
    assert_eq!(shukuzo_store::testing::finality_validated(&store).unwrap(), Some(TARGET));
    assert_eq!(store.set_changes().unwrap(), [(0, 2), (1, CHECKPOINT)]);
    drop(store);
    let (document, _, _) = checkpoint_history(false);
    let chain = Request::try_new(
        &serde_json::to_vec(&document).unwrap(),
        &shukuzo_test_support::runtime::executor(),
        NonZeroU32::new(32),
        None,
    )
    .unwrap()
    .0;
    let reopened = Store::open(
        path.path(),
        chain,
        None,
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            effects: shukuzo_store::sync::testing::observed,
            budgets: shukuzo_store::Budgets { cache_bytes: 1 << 20 },
        },
        None,
        &crate::RANDOMNESS,
    )
    .unwrap();
    assert_eq!(shukuzo_store::testing::finality_validated(&reopened).unwrap(), Some(TARGET));
    assert_eq!(reopened.set_changes().unwrap(), [(0, 2), (1, CHECKPOINT)]);
}

/// Warp may start above the marked checkpoint; its independent forward comparison still applies.
#[test]
fn warp_bootstrap_starts_at_later_configured_hard_fork() {
    let (_path, store, headers, keys) = checkpoint_warp(true, true);
    assert_eq!(store.head(), Some((TARGET, headers[TARGET as usize].hash())));
    let proof = shukuzo_test_support::justification::justification(
        &headers[2],
        slice::from_ref(&keys[0]),
        1,
        0,
    )
    .encode();
    let error = store
        .settle_justifications(
            1,
            &[(
                headers[2].hash(),
                Some(Justifications::from((sp_consensus_grandpa::GRANDPA_ENGINE_ID, proof))),
            )],
        )
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Source);
    assert!(matches!(error, StoreError::AuthoritySetMismatch { block: CHECKPOINT }), "{error:?}");
}

/// A checkpoint may become an ordinary configured fork when its stored chain agrees.
#[test]
fn reopening_accepts_a_consistent_checkpoint_origin() {
    let (path, store, headers, keys) = checkpoint_warp(false, false);
    drop(store);
    let (mut document, _, _) = checkpoint_history(false);
    let _ = document.as_object_mut().unwrap().remove("grandpaWarpSyncCheckpoint").unwrap();
    document["shukuzo"]["hardForks"].as_array_mut().unwrap().push(serde_json::json!({
        "setId": 1,
        "block": [format!("0x{}", hex::encode(headers[CHECKPOINT as usize].hash())), CHECKPOINT],
        "authorities": [[keys[1].public(), 1]],
        "lastFinalized": null,
    }));
    let chain = Request::try_new(
        &serde_json::to_vec(&document).unwrap(),
        &shukuzo_test_support::runtime::executor(),
        NonZeroU32::new(32),
        None,
    )
    .unwrap()
    .0;
    let reopened = Store::open(
        path.path(),
        chain,
        None,
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            effects: shukuzo_store::sync::testing::observed,
            budgets: shukuzo_store::Budgets { cache_bytes: 1 << 20 },
        },
        None,
        &crate::RANDOMNESS,
    )
    .unwrap();
    assert_eq!(reopened.head(), Some((TARGET, headers[TARGET as usize].hash())));
}

/// Removing the checkpoint marker cannot change the set already checked at that block.
#[test]
fn reopening_refuses_a_changed_set_at_checkpoint_origin() {
    let (path, store, headers, keys) = checkpoint_warp(false, false);
    drop(store);
    for (set_id, authority) in [(2, keys[1].public()), (1, keys[2].public())] {
        let (mut document, _, _) = checkpoint_history(false);
        let _ = document.as_object_mut().unwrap().remove("grandpaWarpSyncCheckpoint").unwrap();
        document["shukuzo"]["hardForks"].as_array_mut().unwrap().push(serde_json::json!({
            "setId": set_id,
            "block": [format!("0x{}", hex::encode(headers[CHECKPOINT as usize].hash())), CHECKPOINT],
            "authorities": [[authority, 1]],
            "lastFinalized": null,
        }));
        let chain = Request::try_new(
            &serde_json::to_vec(&document).unwrap(),
            &shukuzo_test_support::runtime::executor(),
            NonZeroU32::new(32),
            None,
        )
        .unwrap()
        .0;
        let name = chain.name().to_owned();
        let error = Store::open(
            path.path(),
            chain,
            None,
            shukuzo_store::Resources {
                hasher: shukuzo_store::SeedableRandomState::fixed(),
                effects: shukuzo_store::sync::testing::observed,
                budgets: shukuzo_store::Budgets { cache_bytes: 1 << 20 },
            },
            None,
            &crate::RANDOMNESS,
        )
        .expect_err("changing the checked checkpoint set must be refused");
        assert_eq!(error.kind(), ErrorKind::Request);
        assert!(
            matches!(
                error,
                StoreError::ChainSpecMismatch {
                    input: ChainInput::HardFork { block: CHECKPOINT },
                    used: TARGET
                }
            ),
            "{name}: {error:?}"
        );
    }
}

/// An attacker can make digests derive its declared checkpoint set, but cannot replace the
/// preceding set's enactment proof with a signature from that new set.
#[test]
fn forked_history_below_first_change_with_tampered_checkpoint_is_refused() {
    let (_path, store, headers, keys) = checkpoint_warp(false, false);
    let invalid = shukuzo_test_support::justification::justification(
        &headers[2],
        slice::from_ref(&keys[1]),
        1,
        0,
    )
    .encode();
    assert_eq!(
        store
            .settle_justifications(
                1,
                &[(
                    headers[2].hash(),
                    Some(Justifications::from((sp_consensus_grandpa::GRANDPA_ENGINE_ID, invalid)))
                )]
            )
            .unwrap(),
        shukuzo_store::Settlement::JustificationRequired(2)
    );
    assert_eq!(shukuzo_store::testing::finality_validated(&store).unwrap(), Some(1));
    assert_eq!(store.justified().unwrap(), Some(TARGET));
    assert!(store.justifications(headers[2].hash()).unwrap().is_none());
}

/// A changed checkpoint at a kept height must name that height's canonical header.
#[test]
fn reopening_refuses_a_contradictory_checkpoint_origin() {
    let (path, store, headers, keys) = checkpoint_warp(false, false);
    drop(store);
    let (mut document, _, _) = checkpoint_history(false);
    let mut conflicting = headers[6].clone();
    conflicting.state_root = H256::repeat_byte(91);
    conflicting.digest.push(sp_runtime::DigestItem::Consensus(
        sp_consensus_grandpa::GRANDPA_ENGINE_ID,
        ConsensusLog::<u32>::ScheduledChange(ScheduledChange {
            next_authorities: vec![(keys[2].public().into(), 1)],
            delay: 0,
        })
        .encode(),
    ));
    document["grandpaWarpSyncCheckpoint"] = serde_json::json!({
        "finalizedBlockHeader": format!("0x{}", hex::encode(conflicting.encode())),
        "grandpaAuthoritySet": format!("0x{}", hex::encode((2_u64, vec![(keys[2].public(), 1_u64)]).encode())),
    });
    let chain = Request::try_new(
        &serde_json::to_vec(&document).unwrap(),
        &shukuzo_test_support::runtime::executor(),
        NonZeroU32::new(32),
        None,
    )
    .unwrap()
    .0;
    let error = Store::open(
        path.path(),
        chain,
        None,
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            effects: shukuzo_store::sync::testing::observed,
            budgets: shukuzo_store::Budgets { cache_bytes: 1 << 20 },
        },
        None,
        &crate::RANDOMNESS,
    )
    .err()
    .unwrap();
    assert!(
        matches!(error, StoreError::CheckpointMismatch { block } if block == conflicting.number),
        "{error:?}"
    );
    assert_eq!(
        format!("{error}"),
        format!(
            "the warp sync checkpoint at block {} contradicts the stored canonical chain; pass the checkpoint this store was synced with, or sync into a new base path",
            conflicting.number
        )
    );
}

/// A future checkpoint is checked when its header arrives, without requiring a new store.
#[test]
fn reopening_accepts_future_checkpoint_and_checks_its_arrival() {
    let (path, store, headers, keys) = checkpoint_warp(false, false);
    drop(store);
    let (mut document, _, _) = checkpoint_history(false);
    let actual = shukuzo_test_support::history::child(
        headers.last().unwrap(),
        headers.last().unwrap().state_root,
    );
    let mut conflicting = actual.clone();
    conflicting.state_root = H256::repeat_byte(92);
    conflicting.digest.push(sp_runtime::DigestItem::Consensus(
        sp_consensus_grandpa::GRANDPA_ENGINE_ID,
        ConsensusLog::<u32>::ScheduledChange(ScheduledChange {
            next_authorities: vec![(keys[2].public().into(), 1)],
            delay: 0,
        })
        .encode(),
    ));
    document["grandpaWarpSyncCheckpoint"] = serde_json::json!({
        "finalizedBlockHeader": format!("0x{}", hex::encode(conflicting.encode())),
        "grandpaAuthoritySet": format!("0x{}", hex::encode((2_u64, vec![(keys[2].public(), 1_u64)]).encode())),
    });
    let chain = Request::try_new(
        &serde_json::to_vec(&document).unwrap(),
        &shukuzo_test_support::runtime::executor(),
        NonZeroU32::new(32),
        None,
    )
    .unwrap()
    .0;
    let reopened = Store::open(
        path.path(),
        chain,
        None,
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            effects: shukuzo_store::sync::testing::observed,
            budgets: shukuzo_store::Budgets { cache_bytes: 1 << 20 },
        },
        None,
        &crate::RANDOMNESS,
    )
    .unwrap();
    let proof = shukuzo_test_support::justification::justification(
        &actual,
        slice::from_ref(&keys[2]),
        1,
        2,
    )
    .encode();
    let number = actual.number;
    let error = reopened.authority_set().advance(&[actual], Some(&proof)).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Source);
    assert!(
        matches!(error, StoreError::AuthoritySetMismatch { block } if block == number),
        "{error:?}"
    );
}
