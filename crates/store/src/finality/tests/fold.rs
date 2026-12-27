use finality_grandpa::{Commit, Message, Precommit, SignedPrecommit};
use parity_scale_codec::Encode;
use sc_consensus_grandpa::{AuthoritySetHardFork, GrandpaJustification};
use shukuzo_core::block::Header;
use sp_consensus_grandpa::{ConsensusLog, ScheduledChange};
use sp_core::{H256, Pair as _, ed25519};
use sp_runtime::{Digest, DigestItem};
use subtensor_pq_consensus::{ConsensusSchemeId, PqAuthoritySignature};

use crate::finality::AuthoritySet;
use crate::{ErrorKind, StoreError};

fn root() -> Header {
    Header {
        number: 0,
        parent_hash: H256::zero(),
        state_root: H256::repeat_byte(1),
        extrinsics_root: H256::repeat_byte(2),
        digest: Digest::default(),
    }
}

fn next(parent: &Header, logs: Vec<ConsensusLog<u32>>) -> Header {
    Header {
        number: parent.number + 1,
        parent_hash: parent.hash(),
        state_root: H256::repeat_byte(3),
        extrinsics_root: H256::repeat_byte(4),
        digest: Digest {
            logs: logs
                .into_iter()
                .map(|log| {
                    DigestItem::Consensus(sp_consensus_grandpa::GRANDPA_ENGINE_ID, log.encode())
                })
                .collect(),
        },
    }
}

fn authorities(
    keys: &[sp_consensus_grandpa::AuthorityPair],
) -> Vec<(sp_consensus_grandpa::AuthorityId, u64)> {
    keys.iter().map(|key| (key.public().into(), 1)).collect()
}

fn signed(
    header: &Header,
    key: &sp_consensus_grandpa::AuthorityPair,
    set: u64,
) -> SignedPrecommit<
    H256,
    u32,
    sp_consensus_grandpa::AuthoritySignature,
    sp_consensus_grandpa::AuthorityId,
> {
    let precommit = Precommit { target_hash: header.hash(), target_number: header.number };
    let bytes = (Message::Precommit(precommit.clone()), 1_u64, set).encode();
    SignedPrecommit { precommit, signature: key.sign(&bytes).into(), id: key.public().into() }
}

fn proof(
    header: &Header,
    keys: &[sp_consensus_grandpa::AuthorityPair],
    set: u64,
) -> GrandpaJustification<shukuzo_core::block::Block> {
    GrandpaJustification::from(shukuzo_test_support::justification::justification(
        header, keys, 1, set,
    ))
}

fn fork(
    header: &Header,
    keys: &[sp_consensus_grandpa::AuthorityPair],
    set: u64,
) -> AuthoritySetHardFork<shukuzo_core::block::Block> {
    AuthoritySetHardFork::<shukuzo_core::block::Block> {
        set_id: set,
        block: (header.hash(), header.number),
        authorities: authorities(keys),
        last_finalized: None,
    }
}

fn established(
    header: &Header,
    keys: &[sp_consensus_grandpa::AuthorityPair],
    set: u64,
) -> AuthoritySet {
    let mut state = crate::finality::tests::authority_set(&[fork(header, keys, set)]).unwrap();
    let _ = state.advance(core::slice::from_ref(header), None).unwrap().unwrap();
    state
}

#[test]
fn hard_fork_list_folds() {
    let first = [sp_consensus_grandpa::AuthorityPair::from_seed(&[1; 32])];
    let second = [sp_consensus_grandpa::AuthorityPair::from_seed(&[2; 32])];
    let third = [sp_consensus_grandpa::AuthorityPair::from_seed(&[3; 32])];
    let root = root();
    let h1 = next(
        &root,
        vec![ConsensusLog::ScheduledChange(ScheduledChange {
            next_authorities: authorities(&second),
            delay: 1,
        })],
    );
    let h2 = next(&h1, vec![]);
    let h3 = next(
        &h2,
        vec![ConsensusLog::ForcedChange(
            2,
            ScheduledChange { next_authorities: authorities(&third), delay: 0 },
        )],
    );
    let h4 = next(&h3, vec![]);
    let mut state =
        crate::finality::tests::authority_set(&[fork(&root, &first, 0), fork(&h3, &third, 7)])
            .unwrap();
    assert!(state.head().is_none());
    let base = state.advance(core::slice::from_ref(&root), None).unwrap().unwrap();
    assert_eq!(base.header(), &root);
    assert_eq!(base.justification(), None);
    let before = state.recorded().encode();
    assert!(state.advance(&[h1.clone(), h2.clone(), h3.clone()], None).unwrap().is_none());
    assert_eq!(state.recorded().encode(), before);
    assert_eq!(state.head(), Some(&base));
    let finalized = state
        .advance(&[h1.clone(), h2.clone()], Some(&Encode::encode(&proof(&h2, &first, 0))[..]))
        .unwrap()
        .unwrap();
    assert_eq!(state.set_id(), 1);
    assert_eq!(
        finalized.justification(),
        Some(proof(&h2, &first, 0).encode_with_legacy().as_slice())
    );
    assert_eq!(finalized.parent(h1.clone()).unwrap().justification(), None);
    assert_eq!(finalized.parent(h1.clone()).unwrap().parent(root.clone()).unwrap(), base);
    assert!(matches!(finalized.parent(root.clone()), Err(StoreError::InvalidHeaderPath)));
    assert!(matches!(
        state.advance(&[h3.clone(), h4.clone()], Some(&Encode::encode(&proof(&h4, &third, 7))[..])),
        Err(StoreError::MissingHardFork { block: 3 })
    ));
    assert_eq!(
        state
            .clone()
            .advance(core::slice::from_ref(&h3), Some(&Encode::encode(&proof(&h3, &first, 99))[..]))
            .unwrap_err()
            .kind(),
        ErrorKind::Source
    );
    let own = Encode::encode(&proof(&h3, &third, 7));
    let with_own = state.clone().advance(core::slice::from_ref(&h3), Some(&own)).unwrap().unwrap();
    assert_eq!(
        with_own.justification(),
        Some(proof(&h3, &third, 7).encode_with_legacy().as_slice())
    );
    let adopted = state.advance(core::slice::from_ref(&h3), None).unwrap().unwrap();
    assert_eq!(adopted.header(), with_own.header());
    assert_eq!(adopted.justification(), None);
    assert_eq!(state.set_id(), 7);
    let last = state
        .advance(core::slice::from_ref(&h4), Some(&Encode::encode(&proof(&h4, &third, 7))[..]))
        .unwrap()
        .unwrap();
    assert_eq!(state.set_id(), 7);
    assert_eq!(last.header(), &h4);

    let mut reset = fork(&h3, &third, 7);
    reset.block.0 = H256::repeat_byte(9);
    let mut wrong =
        crate::finality::tests::authority_set(&[fork(&root, &first, 0), reset]).unwrap();
    let _ = wrong
        .advance(
            &[root.clone(), h1, h2],
            Some(&Encode::encode(&proof(finalized.header(), &first, 0))[..]),
        )
        .unwrap()
        .unwrap();
    assert!(
        matches!(wrong.advance(core::slice::from_ref(&h3), None), Err(StoreError::BlockHashMismatch { block: 3, found }) if found == h3.hash())
    );
    assert_eq!(wrong.set_id(), 1);
}

#[test]
fn hard_forks_adopt_scheduled_changes_without_justifications() {
    let keys = [1, 2, 3, 4].map(|byte| sp_consensus_grandpa::AuthorityPair::from_seed(&[byte; 32]));
    let root = root();
    let h1 = next(
        &root,
        vec![ConsensusLog::ScheduledChange(ScheduledChange {
            next_authorities: authorities(&keys[1..2]),
            delay: 2,
        })],
    );
    let h2 = next(&h1, vec![]);
    let h3 = next(&h2, vec![]);
    let h4 = next(
        &h3,
        vec![ConsensusLog::ScheduledChange(ScheduledChange {
            next_authorities: authorities(&keys[2..3]),
            delay: 0,
        })],
    );
    let h5 = next(&h4, vec![]);
    let h6 = next(
        &h5,
        vec![ConsensusLog::ScheduledChange(ScheduledChange {
            next_authorities: authorities(&keys[3..]),
            delay: 0,
        })],
    );
    let h7 = next(&h6, vec![]);
    let mut state = crate::finality::tests::authority_set(&[
        fork(&root, &keys[..1], 3),
        fork(&h4, &keys[..1], 6),
        fork(&h6, &keys[2..3], 7),
    ])
    .unwrap();

    for (path, proof, set) in [
        (vec![root], None, 3),
        (vec![h1, h2.clone()], Some(proof(&h2, &keys[..1], 3)), 3),
        (vec![h3.clone()], Some(proof(&h3, &keys[..1], 3)), 4),
        (vec![h4.clone()], Some(proof(&h4, &keys[..1], 6)), 7),
        (vec![h5.clone()], Some(proof(&h5, &keys[2..3], 7)), 7),
        (vec![h6], None, 8),
        (vec![h7.clone()], Some(proof(&h7, &keys[3..], 8)), 8),
    ] {
        let finalized =
            state.advance(&path, proof.as_ref().map(Encode::encode).as_deref()).unwrap().unwrap();
        assert_eq!(finalized.header(), path.last().unwrap());
        assert_eq!(state.set_id(), set);
        if [0, 6].contains(&finalized.header().number) {
            assert!(finalized.justification().is_none());
        } else {
            assert_eq!(
                finalized.justification(),
                proof.as_ref().map(GrandpaJustification::encode_with_legacy).as_deref()
            );
        }
    }
}

#[test]
fn finality_rejects_invalid_configuration() {
    let key = [sp_consensus_grandpa::AuthorityPair::from_seed(&[1; 32])];
    let root = root();
    assert!(matches!(
        crate::finality::tests::authority_set(&[]),
        Err(StoreError::InvalidHardForks)
    ));
    assert!(matches!(
        crate::finality::tests::authority_set(&[fork(&root, &key, 0), fork(&root, &key, 0)]),
        Err(StoreError::InvalidHardForks)
    ));
    let mut invalid = fork(&root, &key, 0);
    invalid.last_finalized = Some(0);
    assert!(matches!(
        crate::finality::tests::authority_set(&[invalid]),
        Err(StoreError::UnsupportedHardFork)
    ));
    for list in [
        vec![],
        vec![(key[0].public().into(), 0)],
        vec![
            (key[0].public().into(), u64::MAX),
            (sp_consensus_grandpa::AuthorityPair::from_seed(&[2; 32]).public().into(), 1),
        ],
    ] {
        let mut invalid = fork(&root, &key, 0);
        invalid.authorities = list;
        assert!(matches!(
            crate::finality::tests::authority_set(&[invalid]),
            Err(StoreError::InvalidAuthorities)
        ));
    }
    // reason: upstream VoterSet accumulates repeated ids as partial weights.
    let mut repeated = fork(&root, &key, 0);
    repeated.authorities = vec![(key[0].public().into(), 1), (key[0].public().into(), 1)];
    let _ = crate::finality::tests::authority_set(&[repeated]).unwrap();
}

#[test]
fn finality_rejects_invalid_paths_and_transitions() {
    let keys = [sp_consensus_grandpa::AuthorityPair::from_seed(&[1; 32])];
    let root = root();
    let h1 = next(&root, vec![]);
    let mut state = crate::finality::tests::authority_set(&[fork(&root, &keys, 0)]).unwrap();
    let justification = Encode::encode(&proof(&root, &keys, 0));
    // reason: an unjustified path awaits its proof; the path is validated when it finalizes.
    assert_eq!(state.advance(core::slice::from_ref(&h1), None).unwrap(), None);
    assert!(matches!(
        state.advance(core::slice::from_ref(&h1), Some(&justification)),
        Err(StoreError::InvalidHeaderPath)
    ));
    let _ = state.advance(core::slice::from_ref(&root), None).unwrap().unwrap();
    let before = state.head().unwrap().clone();
    assert!(matches!(state.advance(&[], None), Err(StoreError::InvalidHeaderPath)));
    assert!(matches!(
        state.advance(core::slice::from_ref(&root), Some(&justification)),
        Err(StoreError::InvalidHeaderPath)
    ));
    assert_eq!(state.advance(core::slice::from_ref(&h1), None).unwrap(), None);
    assert!(matches!(
        state.advance(core::slice::from_ref(&h1), Some(&justification)),
        Err(StoreError::CallClient(_))
    ));
    let mut broken = h1.clone();
    broken.parent_hash = H256::zero();
    assert!(matches!(
        state.advance(&[broken], Some(&justification)),
        Err(StoreError::InvalidHeaderPath)
    ));
    let mut malformed = h1.clone();
    malformed
        .digest
        .logs
        .push(DigestItem::Consensus(sp_consensus_grandpa::GRANDPA_ENGINE_ID, vec![255]));
    assert!(matches!(
        state.advance(&[malformed], Some(&justification)),
        Err(StoreError::CallClient(_))
    ));
    let pending = next(
        &root,
        vec![ConsensusLog::ScheduledChange(ScheduledChange {
            next_authorities: authorities(&keys),
            delay: 2,
        })],
    );
    let overlap = next(
        &pending,
        vec![ConsensusLog::ScheduledChange(ScheduledChange {
            next_authorities: authorities(&keys),
            delay: 1,
        })],
    );
    assert!(matches!(
        state.advance(&[pending, overlap], Some(&justification)),
        Err(StoreError::InvalidAuthorityChanges)
    ));
    let forced = next(
        &root,
        vec![ConsensusLog::ForcedChange(
            0,
            ScheduledChange { next_authorities: authorities(&keys), delay: 0 },
        )],
    );
    assert!(matches!(
        state.advance(&[forced], Some(&justification)),
        Err(StoreError::MissingHardFork { block: 1 })
    ));
    assert_eq!(state.head(), Some(&before));

    let mut maximal = root.clone();
    maximal.number = u32::MAX - 1;
    let overflow = next(
        &maximal,
        vec![ConsensusLog::ScheduledChange(ScheduledChange {
            next_authorities: authorities(&keys),
            delay: 1,
        })],
    );
    let mut state = established(&maximal, &keys, 0);
    assert!(matches!(
        state.advance(&[overflow], Some(&justification)),
        Err(StoreError::BlockNumberOverflow)
    ));
    let mut state = established(&root, &keys, u64::MAX);
    let change = next(
        &root,
        vec![ConsensusLog::ScheduledChange(ScheduledChange {
            next_authorities: authorities(&keys),
            delay: 0,
        })],
    );
    assert!(matches!(
        state.advance(
            core::slice::from_ref(&change),
            Some(&Encode::encode(&proof(&change, &keys, u64::MAX))[..])
        ),
        Err(StoreError::AuthoritySetOverflow)
    ));
    assert_eq!(state.set_id(), u64::MAX);
}

/// Everyone votes at most as often as an equivocation takes, for blocks the ancestry gives their
/// numbers, and only the authorities' votes count.
#[test]
fn a_justification_counts_votes_at_their_blocks() {
    let keys = [1, 2].map(|seed| sp_consensus_grandpa::AuthorityPair::from_seed(&[seed; 32]));
    let [first, second] = &keys;
    let other = sp_consensus_grandpa::AuthorityPair::from_seed(&[3; 32]);
    let voters = crate::finality::voters(&authorities(&keys)).unwrap();
    let target = next(&root(), vec![]);
    let child = next(&target, vec![]);
    let voting = |header: &Header, number, key| {
        let mut vote = signed(header, key, 1);
        vote.precommit.target_number = number;
        let bytes = (Message::Precommit(vote.precommit.clone()), 1_u64, 1_u64).encode();
        vote.signature = key.sign(&bytes).into();
        vote
    };
    let (at, above) = (voting(&target, 1, first), voting(&child, 2, second));
    for (precommits, accepted) in [
        (vec![at.clone(), above.clone()], true),
        (vec![at.clone(), above.clone(), voting(&target, 1, second)], true),
        (vec![at.clone(), voting(&child, 3, second)], false),
        (vec![voting(&target, u32::MAX, first), voting(&child, u32::MAX, second)], false),
        (vec![at.clone(), above.clone(), at.clone(), at.clone()], false),
        (vec![at.clone(), above.clone(), voting(&child, 2, &other)], true),
        ([vec![at.clone(), above.clone()], vec![voting(&child, 2, &other); 3]].concat(), false),
        (vec![at, above, voting(&child, 3, &other)], false),
    ] {
        let mut proof = proof(&target, &[], 1);
        proof.justification.commit.precommits = precommits;
        proof.justification.votes_ancestries = vec![child.clone()];
        for encoded in [Encode::encode(&proof), proof.encode_with_legacy()] {
            let block = (target.hash(), target.number);
            let verified = crate::finality::finalizes(&encoded, &block, 1, &voters);
            assert_eq!(verified.is_ok(), accepted, "{verified:?}");
        }
    }
}

/// The blocks of a warp proof rise from the lowest it may begin with, each justified in shape.
#[test]
fn a_warp_proof_rises_from_its_start() {
    let first = next(&root(), vec![]);
    let second = next(&first, vec![]);
    let third = next(&second, vec![]);
    let mut other = first.clone();
    other.number = u32::MAX;
    let keys = [sp_consensus_grandpa::AuthorityPair::from_seed(&[1; 32])];
    let fragment = |header: &Header, votes| {
        let mut justification = proof(header, &keys, 1).justification;
        justification.votes_ancestries = votes;
        crate::finality::WarpSyncFragment { header: header.clone(), justification }
    };
    let whole = |header| fragment(header, vec![]);
    for (fragments, from, end) in [
        (vec![whole(&first), whole(&third)], 0, Some(4)),
        (vec![whole(&second)], 2, Some(3)),
        (vec![whole(&second)], 3, None),
        (vec![whole(&second), whole(&second)], 0, None),
        (vec![whole(&second), whole(&first)], 0, None),
        (vec![whole(&other)], 0, None),
        (vec![fragment(&second, vec![root(), other.clone()])], 0, None),
        (vec![], 0, None),
    ] {
        for finished in [false, true] {
            let proof = (&fragments, finished).encode();
            let walked = crate::finality::well_formed_warp(&proof, from).ok();
            assert_eq!(walked, end.map(|end| (end, finished)));
        }
    }
}

#[test]
fn finality_uses_sdk_verification() {
    let keys = [sp_consensus_grandpa::AuthorityPair::from_seed(&[1; 32])];
    let root = root();
    let h1 = next(&root, vec![]);
    let h2 = next(&h1, vec![]);
    let mut state = established(&root, &keys, 1);
    let mut invalid = proof(&h1, &keys, 1);
    invalid.justification.commit.precommits.clear();
    assert!(
        matches!(state.advance(core::slice::from_ref(&h1), Some(&Encode::encode(&invalid)[..])), Err(StoreError::CallClient(ref source)) if matches!(**source, sp_blockchain::Error::BadJustification(ref message) if message == "invalid commit in grandpa justification"))
    );
    let mut invalid = proof(&h1, &keys, 1);
    invalid.justification.commit.precommits[0].signature =
        ed25519::Signature::from_raw([0; 64]).into();
    assert!(
        matches!(state.advance(core::slice::from_ref(&h1), Some(&Encode::encode(&invalid)[..])), Err(StoreError::CallClient(ref source)) if matches!(**source, sp_blockchain::Error::BadJustification(ref message) if message == "invalid signature for precommit in grandpa justification"))
    );
    let mut invalid = proof(&h1, &keys, 1);
    invalid.justification.votes_ancestries = vec![h2];
    assert!(
        matches!(state.advance(core::slice::from_ref(&h1), Some(&Encode::encode(&invalid)[..])), Err(StoreError::CallClient(ref source)) if matches!(**source, sp_blockchain::Error::BadJustification(ref message) if message == "invalid precommit ancestries in grandpa justification with unused headers"))
    );

    assert_eq!(state.head().unwrap().header(), &root);
}

#[test]
fn finality_bounds_ancestry_walks() {
    let keys = [
        sp_consensus_grandpa::AuthorityPair::from_seed(&[1; 32]),
        sp_consensus_grandpa::AuthorityPair::from_seed(&[2; 32]),
        sp_consensus_grandpa::AuthorityPair::from_seed(&[3; 32]),
    ];
    let root = root();
    let h1 = next(&root, vec![]);
    let h2 = next(&h1, vec![]);
    let h3 = next(&h2, vec![]);
    let h4 = next(&h3, vec![]);
    let h5 = next(&h4, vec![]);
    for headers in [vec![h2.clone()], vec![h2, h3, h4, h5]] {
        let tip = headers.last().unwrap();
        let mut state = established(&root, &keys, 0);
        let before = state.recorded();
        let mut justification = proof(&h1, &keys, 0);
        justification.justification.commit.precommits[1] = signed(tip, &keys[1], 0);
        justification.justification.commit.precommits[2] = signed(tip, &keys[2], 0);
        justification.justification.votes_ancestries = headers.clone();
        for missing in &headers {
            let mut damaged = justification.clone();
            damaged.justification.votes_ancestries.retain(|header| header.hash() != missing.hash());
            let mut candidate = state.clone();
            let error =
                candidate.advance(core::slice::from_ref(&h1), Some(&damaged.encode())).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Source);
            assert!(matches!(
                error,
                StoreError::CallClient(ref source)
                    if matches!(**source, sp_blockchain::Error::BadJustification(_))
            ));
            assert_eq!(candidate.recorded(), before);
            assert_eq!(candidate.head().unwrap().header(), &root);
        }
        assert_eq!(
            state
                .advance(core::slice::from_ref(&h1), Some(&justification.encode()))
                .unwrap()
                .unwrap()
                .header(),
            &h1
        );
    }
}

#[test]
fn post_quantum_roster_rejects_downgrades_ignores_legacy_logs_and_verifies_activation() {
    let classical = sp_consensus_grandpa::AuthorityPair::from_seed(&[1; 32]);
    let classical_id: sp_consensus_grandpa::AuthorityId = classical.public().into();
    let scheme = ConsensusSchemeId::MlDsa44;
    let seed = [7_u8; 32];
    let pq_id =
        sp_consensus_grandpa::AuthorityId::new(scheme, scheme.public_from_seed(&seed).unwrap())
            .unwrap();
    let classical_list = vec![(classical_id.clone(), 1)];
    let mixed_list = vec![(classical_id, 1), (pq_id.clone(), 1)];
    let pq_list = vec![(pq_id.clone(), 1)];

    let sign_pq = |header: &Header, set_id: u64, scheme: ConsensusSchemeId| {
        let precommit = Precommit { target_hash: header.hash(), target_number: header.number };
        let payload = sp_consensus_grandpa::localized_payload(
            1,
            set_id,
            &sp_consensus_grandpa::Message::<Header>::Precommit(precommit.clone()),
        );
        let bytes =
            scheme.sign(&seed, &payload, subtensor_pq_consensus::GRANDPA_CONTEXT, None).unwrap();
        let vote = SignedPrecommit {
            precommit,
            signature: sp_consensus_grandpa::AuthoritySignature::Ml(
                PqAuthoritySignature::new(scheme, bytes).unwrap(),
            ),
            id: pq_id.clone(),
        };
        GrandpaJustification::<shukuzo_core::block::Block>::from(
            sp_consensus_grandpa::GrandpaJustification {
                round: 1,
                commit: Commit {
                    target_hash: header.hash(),
                    target_number: header.number,
                    precommits: vec![vote],
                },
                votes_ancestries: Vec::new(),
            },
        )
        .encode_with_legacy()
    };

    let genesis = root();
    let h1 = next(&genesis, vec![]);
    let h2 = next(&h1, vec![]);

    // Hard-fork roster downgrades (Mixed -> Classical, PostQuantum -> Mixed, PostQuantum -> Classical) are refused.
    for (start_list, downgrade_list) in
        [(&mixed_list, &classical_list), (&pq_list, &mixed_list), (&pq_list, &classical_list)]
    {
        let mut state = crate::finality::tests::authority_set(&[
            AuthoritySetHardFork {
                set_id: 0,
                block: (genesis.hash(), genesis.number),
                authorities: start_list.clone(),
                last_finalized: None,
            },
            AuthoritySetHardFork {
                set_id: 1,
                block: (h1.hash(), h1.number),
                authorities: downgrade_list.clone(),
                last_finalized: None,
            },
        ])
        .unwrap();
        let _ = state.advance(core::slice::from_ref(&genesis), None).unwrap().unwrap();
        assert!(matches!(
            state.advance(core::slice::from_ref(&h1), None),
            Err(StoreError::InvalidAuthorityChanges)
        ));
    }

    // Scheduled-change roster downgrade (PostQuantum -> Classical) is refused in `pending`.
    let downgrade_header = next(
        &genesis,
        vec![ConsensusLog::ScheduledChange(ScheduledChange {
            next_authorities: classical_list.clone(),
            delay: 0,
        })],
    );
    let mut pq_state = crate::finality::tests::authority_set(&[AuthoritySetHardFork {
        set_id: 1,
        block: (genesis.hash(), genesis.number),
        authorities: pq_list.clone(),
        last_finalized: None,
    }])
    .unwrap();
    let _ = pq_state.advance(core::slice::from_ref(&genesis), None).unwrap().unwrap();
    let downgrade_proof = sign_pq(&downgrade_header, 1, scheme);
    assert!(matches!(
        pq_state.advance(core::slice::from_ref(&downgrade_header), Some(&downgrade_proof)),
        Err(StoreError::InvalidAuthorityChanges)
    ));

    // Legacy digests are ignored once the roster leaves Classical, while canonical rotation works.
    let legacy_bytes = crate::finality::tags::LegacySignal::Scheduled {
        list: vec![(sp_consensus_grandpa::SessionAuthorityId::from(classical.public()), 1)],
        delay: 0,
    }
    .encode();
    let mut legacy_header = next(&genesis, vec![]);
    legacy_header
        .digest
        .logs
        .push(DigestItem::Consensus(sp_consensus_grandpa::GRANDPA_ENGINE_ID, legacy_bytes));
    let legacy_proof = sign_pq(&legacy_header, 1, scheme);
    let _ = pq_state
        .advance(core::slice::from_ref(&legacy_header), Some(&legacy_proof))
        .unwrap()
        .unwrap();
    assert_eq!(pq_state.set_id(), 1);

    // Non-classical justification verification enforces the active PQ scheme and activation set id.
    let valid = sign_pq(&h2, 1, scheme);
    let _ = pq_state.verify(&valid, &(h2.hash(), h2.number)).unwrap();
    let wrong_scheme = sign_pq(&h2, 1, ConsensusSchemeId::MlDsa65);
    let _ = pq_state.verify(&wrong_scheme, &(h2.hash(), h2.number)).unwrap_err();
}
