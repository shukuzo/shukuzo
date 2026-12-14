use finality_grandpa::{Commit, Message, Precommit, SignedPrecommit};
use parity_scale_codec::Encode;
use sc_consensus_grandpa::{AuthoritySetHardFork, GrandpaJustification};
use shukuzo_core::block::Header;
use sp_consensus_grandpa::{ConsensusLog, ScheduledChange};
use sp_core::{H256, Pair as _, ed25519};
use sp_runtime::{Digest, DigestItem};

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
    keys.iter().map(|key| (key.public(), 1)).collect()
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
    SignedPrecommit { precommit, signature: key.sign(&bytes), id: key.public() }
}

fn proof(
    header: &Header,
    keys: &[sp_consensus_grandpa::AuthorityPair],
    set: u64,
) -> GrandpaJustification<shukuzo_core::block::Block> {
    GrandpaJustification::from(sp_consensus_grandpa::GrandpaJustification {
        round: 1,
        commit: Commit {
            target_hash: header.hash(),
            target_number: header.number,
            precommits: keys.iter().map(|key| signed(header, key, set)).collect(),
        },
        votes_ancestries: Vec::new(),
    })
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
    assert_eq!(finalized.justification(), Some(proof(&h2, &first, 0).encode().as_slice()));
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
    assert_eq!(with_own.justification(), Some(own.as_slice()));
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
            assert_eq!(finalized.justification(), proof.as_ref().map(Encode::encode).as_deref());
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
        vec![(key[0].public(), 0)],
        vec![
            (key[0].public(), u64::MAX),
            (sp_consensus_grandpa::AuthorityPair::from_seed(&[2; 32]).public(), 1),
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
    repeated.authorities = vec![(key[0].public(), 1), (key[0].public(), 1)];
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
        let ancestry = crate::finality::Ancestry(
            headers.iter().map(|header| (header.hash(), header)).collect(),
        );
        let route = finality_grandpa::Chain::ancestry(&ancestry, h1.hash(), tip.hash()).unwrap();
        let expected =
            headers[..headers.len() - 1].iter().rev().map(Header::hash).collect::<Vec<_>>();
        assert_eq!(route, expected);
        assert_eq!(route.len() + 1, headers.len());

        let mut state = established(&root, &keys, 0);
        let before = state.recorded();
        let mut justification = proof(&h1, &keys, 0);
        justification.justification.commit.precommits[1] = signed(tip, &keys[1], 0);
        justification.justification.commit.precommits[2] = signed(tip, &keys[2], 0);
        justification.justification.votes_ancestries = headers.clone();
        for missing in &headers {
            let mut incomplete = crate::finality::Ancestry(ancestry.0.clone());
            let _ = incomplete.0.remove(&missing.hash());
            assert!(matches!(
                finality_grandpa::Chain::ancestry(&incomplete, h1.hash(), tip.hash()),
                Err(finality_grandpa::Error::NotDescendent)
            ));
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
fn hard_fork_last_finalized_refused() {
    let keys = [sp_consensus_grandpa::AuthorityPair::from_seed(&[1; 32])];
    let mut header = root();
    header.number = 10;
    for height in [0, 9, 10, 11, u32::MAX] {
        let mut claimed = fork(&header, &keys, 0);
        claimed.last_finalized = Some(height);
        assert!(matches!(
            crate::finality::tests::authority_set(&[claimed]),
            Err(StoreError::UnsupportedHardFork)
        ));
    }
    let _ = crate::finality::tests::authority_set(&[fork(&header, &keys, 0)]).unwrap();
}

/// The store's verification of a justification's bytes gives the SDK's decision and error for
/// every shape: `AuthoritySet::verify` decodes as `decode_and_verify_finalizes` does and
/// `finalizes` composes the primitives `verify_with_voter_set` composes.
#[test]
fn finalizes_as_the_sdk_verifies() {
    let keys = [1, 2, 3, 4].map(|seed| sp_consensus_grandpa::AuthorityPair::from_seed(&[seed; 32]));
    let outsider = sp_consensus_grandpa::AuthorityPair::from_seed(&[9; 32]);
    let equal = authorities(&keys);
    let weighted: Vec<_> =
        keys.iter().zip([3, 1, 1, 1]).map(|(key, weight)| (key.public(), weight)).collect();
    let root = root();
    let h1 = next(&root, vec![]);
    let h2 = next(&h1, vec![]);
    let mut side = next(&root, vec![]);
    side.state_root = H256::repeat_byte(9);
    let target = (h1.hash(), h1.number);
    let valid = proof(&h1, &keys, 0).justification;
    let edited = |edit: &dyn Fn(&mut sp_consensus_grandpa::GrandpaJustification<Header>)| {
        let mut justification = valid.clone();
        edit(&mut justification);
        justification.encode()
    };
    let cases = [
        ("valid", valid.encode(), target, 0, &equal, true),
        ("other target", valid.encode(), (h2.hash(), h2.number), 0, &equal, false),
        ("other set", valid.encode(), target, 1, &equal, false),
        ("empty", Vec::new(), target, 0, &equal, false),
        (
            "truncated",
            valid.encode()[..valid.encoded_size() - 1].to_vec(),
            target,
            0,
            &equal,
            false,
        ),
        ("trailing byte", [valid.encode(), vec![0]].concat(), target, 0, &equal, false),
        ("other round", edited(&|justification| justification.round = 2), target, 0, &equal, false),
        (
            "bad signature",
            edited(&|justification| {
                justification.commit.precommits[0].signature =
                    ed25519::Signature::from_raw([0; 64]).into();
            }),
            target,
            0,
            &equal,
            false,
        ),
        (
            "non-voter beside a threshold",
            edited(&|justification| justification.commit.precommits[0] = signed(&h1, &outsider, 0)),
            target,
            0,
            &equal,
            true,
        ),
        (
            "non-voter under a threshold",
            edited(&|justification| {
                justification.commit.precommits.truncate(3);
                justification.commit.precommits[0] = signed(&h1, &outsider, 0);
            }),
            target,
            0,
            &equal,
            false,
        ),
        (
            "under threshold",
            edited(&|justification| justification.commit.precommits.truncate(2)),
            target,
            0,
            &equal,
            false,
        ),
        (
            "no precommits",
            edited(&|justification| justification.commit.precommits.clear()),
            target,
            0,
            &equal,
            false,
        ),
        (
            "weighted threshold",
            edited(&|justification| justification.commit.precommits.truncate(3)),
            target,
            0,
            &weighted,
            true,
        ),
        (
            "weighted under threshold",
            edited(&|justification| justification.commit.precommits.truncate(2)),
            target,
            0,
            &weighted,
            false,
        ),
        (
            "duplicate vote",
            edited(&|justification| justification.commit.precommits[3] = signed(&h1, &keys[0], 0)),
            target,
            0,
            &equal,
            true,
        ),
        (
            "equivocation",
            edited(&|justification| {
                justification.commit.precommits[3] = signed(&h2, &keys[0], 0);
                justification.votes_ancestries = vec![h2.clone()];
            }),
            target,
            0,
            &equal,
            true,
        ),
        (
            "descendant precommits",
            edited(&|justification| {
                justification.commit.precommits[2] = signed(&h2, &keys[2], 0);
                justification.commit.precommits[3] = signed(&h2, &keys[3], 0);
                justification.votes_ancestries = vec![h2.clone()];
            }),
            target,
            0,
            &equal,
            true,
        ),
        (
            "descendant precommits without ancestry",
            edited(&|justification| {
                justification.commit.precommits[2] = signed(&h2, &keys[2], 0);
                justification.commit.precommits[3] = signed(&h2, &keys[3], 0);
            }),
            target,
            0,
            &equal,
            false,
        ),
        (
            "fork precommit",
            edited(&|justification| {
                justification.commit.precommits[3] = signed(&side, &keys[3], 0);
                justification.votes_ancestries = vec![side.clone()];
            }),
            target,
            0,
            &equal,
            false,
        ),
        (
            "unused ancestry",
            edited(&|justification| justification.votes_ancestries = vec![side.clone()]),
            target,
            0,
            &equal,
            false,
        ),
        (
            "repeated ancestry",
            edited(&|justification| {
                justification.commit.precommits[3] = signed(&h2, &keys[3], 0);
                justification.votes_ancestries = vec![h2.clone(), h2.clone()];
            }),
            target,
            0,
            &equal,
            true,
        ),
        (
            "lower precommit",
            edited(&|justification| {
                justification.commit.precommits[3] = signed(&root, &keys[3], 0);
                justification.votes_ancestries = vec![h1.clone()];
            }),
            target,
            0,
            &equal,
            true,
        ),
        (
            "lower precommit without ancestry",
            edited(&|justification| {
                justification.commit.precommits[3] = signed(&root, &keys[3], 0)
            }),
            target,
            0,
            &equal,
            false,
        ),
    ];
    for (name, bytes, target, set_id, authorities, accepted) in cases {
        let voters =
            finality_grandpa::voter_set::VoterSet::new(authorities.iter().cloned()).unwrap();
        let sdk = GrandpaJustification::<shukuzo_core::block::Block>::decode_and_verify_finalizes(
            &bytes, target, set_id, &voters,
        )
        .map(drop)
        .map_err(|error| format!("{error:?}"));
        let state = crate::finality::tests::authority_set(&[AuthoritySetHardFork {
            set_id,
            block: (root.hash(), root.number),
            authorities: authorities.clone(),
            last_finalized: None,
        }])
        .unwrap();
        // reason: `verify` returns `JustificationDecode` for bytes that do not decode and
        // `finalizes`' `sp_blockchain::Error` otherwise, each as the error's source.
        let store = state.verify(&bytes, &target).map_err(|error| {
            let StoreError::CallClient(source) = error else {
                panic!("a verification error is the SDK's: {error:?}")
            };
            format!("{source:?}")
        });
        assert_eq!(store, sdk, "{name}");
        assert_eq!(store.is_ok(), accepted, "{name}");
    }
}
