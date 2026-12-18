use core::num::NonZeroU32;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use parity_scale_codec::Encode;
use redb::{ReadableDatabase as _, ReadableTable as _, ReadableTableMetadata as _};
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use sc_consensus_grandpa::AuthoritySetHardFork;
use shukuzo_core::block::Header;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::StorageBytes;
use shukuzo_test_support::{generated, justification};
use sp_blockchain::{Backend as _, HeaderBackend as _};
use sp_consensus_grandpa::{ConsensusLog, ScheduledChange};
use sp_core::{H256, Pair as _};
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_runtime::{Digest, DigestItem};
use sp_storage::StateVersion;

use crate::chain::tests;
use crate::error::VersionedArtifact;
use crate::finality::{AuthoritySet, Finalized, WarpSyncFragment, record};
use crate::pruning::Pruning;
use crate::{ErrorKind, Store, StoreError};

pub(crate) fn signing_set(authority: &AuthoritySet) -> crate::finality::Signing {
    crate::finality::Signing {
        id: authority.set_id,
        voters: authority.voters.set.clone(),
        previous: None,
    }
}

/// The authority set for the SDK's hard forks, the type the test chain documents carry.
pub(crate) fn authority_set(
    forks: &[AuthoritySetHardFork<shukuzo_core::block::Block>],
) -> Result<AuthoritySet, StoreError> {
    authority_set_at(forks, None)
}

pub(crate) fn authority_set_at(
    forks: &[AuthoritySetHardFork<shukuzo_core::block::Block>],
    checkpoint: Option<(H256, u32)>,
) -> Result<AuthoritySet, StoreError> {
    let forks: Vec<_> = forks
        .iter()
        .map(|fork| crate::chain::AuthoritySetHardFork {
            set_id: fork.set_id,
            block: fork.block,
            authorities: fork.authorities.clone(),
            last_finalized: fork.last_finalized,
        })
        .collect();
    AuthoritySet::with_checkpoint(&forks, checkpoint.as_ref())
}

/// `authorities` with its finalized head at `header`, where a fixture places the head without
/// folding the chain to it.
pub(crate) fn finalized_at(mut authorities: AuthoritySet, header: &Header) -> AuthoritySet {
    let finalized = Finalized::retained(header, &header.hash(), None, None).unwrap();
    authorities.head = crate::finality::Head::Finalized(finalized);
    authorities
}

#[test]
fn warp_finality_retains_verified_bytes_without_decoding_justifications() {
    let key = sp_consensus_grandpa::AuthorityPair::from_seed(&[1; 32]);
    let genesis = shukuzo_test_support::history::header(0, H256::zero(), H256::zero());
    let header = shukuzo_test_support::history::child(&genesis, H256::zero());
    let mut authorities = authority_set(&[AuthoritySetHardFork {
        set_id: 0,
        block: (genesis.hash(), 0),
        authorities: vec![(key.public().into(), 1)],
        last_finalized: None,
    }])
    .unwrap();
    let _ = authorities.advance(core::slice::from_ref(&genesis), None).unwrap();
    let proof = justification::justification(&header, &[key], 1, 0).encode();
    let _ =
        sc_consensus_grandpa::GrandpaJustification::<shukuzo_core::block::Block>::decode_and_verify_finalizes(
            &proof,
            (header.hash(), header.number),
            0,
            &authorities.voters.set,
        )
        .unwrap();
    let mut opaque = (1_u64, header.hash(), header.number).encode();
    opaque.extend(parity_scale_codec::Compact(u32::MAX).encode());
    let _ = shukuzo_core::scale::decode_all::<
        sc_consensus_grandpa::GrandpaJustification<shukuzo_core::block::Block>,
    >(&opaque)
    .unwrap_err();
    let mut encoded = authorities.clone();
    let (retained, peak) =
        crate::tests::allocated(|| encoded.advance_warp(&header, &opaque, 0).unwrap().unwrap());
    let bound = header.encoded_size()
        + opaque.len()
        + size_of::<crate::finality::FinalizedHeader>()
        + 4 * size_of::<usize>()
        + align_of::<usize>()
        - 1;
    assert!(peak <= bound, "retention peak {peak}, bound {bound}");
    assert_eq!(retained.justification(), Some(opaque.as_slice()));
    assert_eq!(retained.header(), &header);
    let mut wrong_set = authorities.clone();
    assert_eq!(wrong_set.advance_warp(&header, &proof, 1).unwrap_err().kind(), ErrorKind::Source);
    assert_eq!(wrong_set.head().unwrap().header(), &genesis);
    let retained = authorities.advance_warp(&header, &proof, 0).unwrap().unwrap();
    assert_eq!(retained.justification(), Some(proof.as_slice()));
    assert_eq!(retained.header(), &header);
}

#[test]
fn block_row_allocation_slope() {
    let inputs: Vec<_> = (1..=32)
        .map(|number| {
            let header = Header {
                parent_hash: H256::zero(),
                number,
                state_root: H256::repeat_byte(1),
                extrinsics_root: H256::repeat_byte(2),
                digest: Digest::default(),
            };
            (number, header.encode())
        })
        .collect();
    crate::tests::allocation_slope(
        "blocks",
        |count| {
            let mut charge = Charge::default();
            let rows = inputs[..count]
                .iter()
                .map(|(number, encoded)| {
                    crate::file::raw::block(*number, encoded, None, usize::MAX).unwrap()
                })
                .collect::<Vec<_>>();
            let native_calls = crate::tests::calls();
            let headers = rows
                .into_iter()
                .map(|row| {
                    crate::finality::decoded_row_at(
                        row.block,
                        row.into_payload(),
                        Some(0),
                        &mut charge,
                    )
                    .unwrap()
                })
                .collect::<Vec<_>>();
            (headers, native_calls)
        },
        |count, headers| {
            assert_eq!(headers.len(), count);
        },
    );
}

const BYTES: usize = 32 << 20;
#[test]
fn selected_header_rows_keep_checks() {
    for (first, variant) in [(10, 0), (10, 1), (10, 2), (10, 3), (10, 4), (u32::MAX - 2, 0)] {
        let end = first + 2;
        let headers: Vec<_> = (first..=end)
            .map(|number| Header {
                parent_hash: H256::zero(),
                number,
                state_root: H256::repeat_byte(1),
                extrinsics_root: H256::repeat_byte(2),
                digest: Digest::default(),
            })
            .collect();
        let rows: Vec<_> = headers
            .iter()
            .enumerate()
            .filter_map(|(index, header)| {
                if variant == 1 && index == 1 || variant == 4 && index == 2 {
                    return None;
                }
                let encoded = match (variant, index) {
                    (2, 1) => {
                        let mut header = header.clone();
                        header.number = 99;
                        header.encode()
                    }
                    (3, 1) => vec![255],
                    _ => header.encode(),
                };
                let mut payload = (encoded.len() as u32).to_le_bytes().to_vec();
                payload.extend(encoded);
                payload.push(0);
                Some(
                    crate::file::Row::from_payload(
                        &header.number.to_be_bytes(),
                        header.number,
                        payload,
                        BYTES,
                    )
                    .unwrap(),
                )
            })
            .collect();
        let kind = crate::file::Kind::Chain(crate::file::Chain::Block);
        let range = crate::file::Range::Changes(first..=end);
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let mut output = tempfile::NamedTempFile::new_in(&store.core().directory).unwrap();
        let claim = crate::file::testing::write_test_claim(
            output.as_file_mut(),
            directory.path(),
            &crate::file::testing::Declared {
                chain: H256::zero(),
                kind: &kind,
                range: &range,
                blocks_per_file: store.chain().blocks_per_file(),
            },
            &rows,
            BYTES,
        )
        .unwrap();
        let _ = output.persist(store.core().directory.join(claim.file.name())).unwrap();
        let pin = crate::pin::open_row(
            store.core(),
            &H256::zero(),
            &kind,
            first,
            &crate::file::Record {
                file: claim.file,
                range,
                crc: claim.footer_crc,
                writes: Default::default(),
            },
        )
        .unwrap();
        let read = |selected: core::ops::RangeInclusive<u32>| {
            let budget = Arc::new(shukuzo_core::memory::Budget::try_new(BYTES).unwrap());
            let mut charge = budget.charge(crate::file::READ_BYTES).unwrap();
            selected
                .map(|number| {
                    let (payload, _working) =
                        crate::finality::pinned_header_payload(&pin, number, Some(&budget))?;
                    crate::finality::decoded_row_at(number, payload, Some(0), &mut charge)
                })
                .collect::<Result<Vec<_>, _>>()
        };
        let all = read(first..=end);
        let selected = read(first + 1..=first + 1);
        match variant {
            0 => {
                let all = all.unwrap();
                assert_eq!(all.len(), 3);
                assert_eq!(selected.unwrap(), vec![all[1].clone()]);
            }
            1 | 4 => {
                assert!(matches!(all, Err(StoreError::InvalidHeaderPath)));
                if variant == 1 {
                    assert_eq!(selected.unwrap_err().kind(), ErrorKind::Source)
                } else {
                    assert_eq!(selected.unwrap()[0].header, headers[1]);
                    assert_eq!(read(end..=end).unwrap_err().kind(), ErrorKind::Source)
                }
            }
            2 => {
                assert!(matches!(all, Err(StoreError::InvalidHeaderPath)));
                assert_eq!(selected.unwrap_err().kind(), ErrorKind::Source);
            }
            3 => {
                assert!(matches!(all, Err(StoreError::Decode(_))), "{all:?}");
                assert_eq!(selected.unwrap_err().kind(), ErrorKind::Source);
            }
            _ => unreachable!(),
        }
        assert_eq!(read(first..=first).unwrap()[0].header, headers[0]);
    }
}

pub(crate) fn open(
    path: &Path,
    forks: &[AuthoritySetHardFork<shukuzo_core::block::Block>],
) -> Arc<Store> {
    crate::testing::open(
        path,
        tests::chain(forks),
        Some(Pruning {
            states: Some(NonZeroU32::new(1).unwrap()),
            blocks: Some(NonZeroU32::new(1).unwrap()),
        }),
        crate::sync::testing::observed,
    )
}

pub(crate) fn history(
    end: u32,
) -> (Vec<AuthoritySetHardFork<shukuzo_core::block::Block>>, Vec<Finalized>) {
    let keys: Vec<_> =
        (1..=5).map(|byte| sp_consensus_grandpa::AuthorityPair::from_seed(&[byte; 32])).collect();
    let change = |index: usize, delay| ScheduledChange {
        next_authorities: vec![(keys[index].public().into(), index as u64 + 1)],
        delay,
    };
    let state = state();
    let mut headers = vec![Header {
        number: 4072,
        parent_hash: H256::zero(),
        state_root: BlakeTwo256::trie_root(
            state.iter().map(|(key, value)| (key.clone(), value.clone())).collect(),
            StateVersion::V1,
        ),
        extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V1),
        digest: Digest::default(),
    }];
    for number in 4073..=end {
        let mut header = headers.last().unwrap().clone();
        header.parent_hash = header.hash();
        header.number = number;
        header.digest = shukuzo_test_support::history::digest(u64::from(number));
        let log = match number {
            4077 => Some(ConsensusLog::ScheduledChange(change(1, 5))),
            4084 => Some(ConsensusLog::ForcedChange(4082, change(2, 4))),
            4092 => Some(ConsensusLog::ScheduledChange(change(3, 2))),
            8500 => Some(ConsensusLog::ScheduledChange(change(4, 500))),
            _ => None,
        };
        if let Some(log) = log {
            header
                .digest
                .push(DigestItem::Consensus(sp_consensus_grandpa::GRANDPA_ENGINE_ID, log.encode()));
        }
        headers.push(header);
    }
    let forks: Vec<_> = [(4072, 0, 0), (4088, 7, 2)]
        .into_iter()
        .map(|(number, set_id, key)| {
            let header = &headers[(number - 4072) as usize];
            AuthoritySetHardFork::<shukuzo_core::block::Block> {
                set_id,
                block: (header.hash(), number),
                authorities: vec![(keys[key].public().into(), key as u64 + 1)],
                last_finalized: None,
            }
        })
        .collect();
    let mut authorities = authority_set(&forks).unwrap();

    let mut states = BTreeMap::new();
    let mut first = 4072;
    let mut checkpoints =
        vec![(4072, None, 0), (4082, Some(0), 0), (4088, None, 7), (4094, Some(2), 7)];
    checkpoints.extend(
        [(5000, 3, 8), (9000, 3, 8), (13000, 4, 9)]
            .into_iter()
            .filter(|(last, _, _)| *last < end)
            .map(|(last, key, set)| (last, Some(key), set)),
    );
    checkpoints.push(if end > 9000 { (end, Some(4), 9) } else { (end, Some(3), 8) });
    for (last, key, set) in checkpoints {
        let path = &headers[(first - 4072) as usize..=(last - 4072) as usize];
        let proof = key.map(|key| {
            justification::justification(
                path.last().unwrap(),
                core::slice::from_ref(&keys[key]),
                1,
                set,
            )
        });
        let mut finalized = authorities
            .advance(path, proof.as_ref().map(Encode::encode).as_deref())
            .unwrap()
            .unwrap();
        let _ = states.insert(last, finalized.clone());
        for header in path[..path.len() - 1].iter().rev() {
            finalized = finalized.parent(header.clone()).unwrap();
            let _ = states.insert(header.number, finalized.clone());
        }
        first = last + 1;
    }
    assert_eq!(authorities.set_id(), if end >= 9000 { 9 } else { 8 });
    (forks, states.into_values().collect())
}

/// The chain of `headers` under one hard fork at its first block, whose one authority signs one
/// justification of its last: the hard fork, and the finality of each header.
pub(crate) fn signed(
    headers: &[Header],
) -> (Vec<AuthoritySetHardFork<shukuzo_core::block::Block>>, Vec<Finalized>) {
    let key = sp_consensus_grandpa::AuthorityPair::from_seed(&[1; 32]);
    let (first, rest) = headers.split_first().unwrap();
    let forks = vec![AuthoritySetHardFork {
        set_id: 0,
        block: (first.hash(), first.number),
        authorities: vec![(key.public().into(), 1)],
        last_finalized: None,
    }];
    let mut authorities = authority_set(&forks).unwrap();
    let mut finalized = vec![authorities.advance(&headers[..1], None).unwrap().unwrap()];
    if let Some((last, between)) = rest.split_last() {
        let proof = justification::justification(last, core::slice::from_ref(&key), 1, 0).encode();
        let mut state = authorities.advance(rest, Some(&proof)).unwrap().unwrap();
        let mut states = vec![state.clone()];
        for header in between.iter().rev() {
            state = state.parent(header.clone()).unwrap();
            states.push(state.clone());
        }
        finalized.extend(states.into_iter().rev());
    }
    (forks, finalized)
}

/// The state of every history header: a value and the test chain's runtime.
fn state() -> BTreeMap<Vec<u8>, Vec<u8>> {
    BTreeMap::from([
        (
            sp_storage::well_known_keys::CODE.to_vec(),
            tests::chain(&[shukuzo_test_support::spec::small_genesis()]).code().blob().to_vec(),
        ),
        (b"a".to_vec(), b"value".to_vec()),
    ])
}

/// Bootstraps `states[index]`.
pub(crate) fn bootstrap(store: &Store, states: &[Finalized], index: usize) {
    let state = state();
    let finalized = &states[index];
    crate::testing::bootstrap(
        store,
        state.iter().map(|(key, value)| crate::Row {
            child: None,
            key: key.clone(),
            value: StorageBytes { hashed: value.len() >= 33, bytes: value.clone() },
        }),
        finalized,
    );
}

pub(crate) fn append(store: &Store, states: &[Finalized]) {
    for finalized in states {
        let _ = {
            let _closing = store.import_lock().upgradable_read();
            store.close()
        }
        .unwrap();
        crate::testing::commit_empty(store, finalized).unwrap();
    }
}

fn count(store: &Store) -> u64 {
    store.core().db.begin_read().unwrap().open_table(crate::store::FILES).unwrap().len().unwrap()
}

/// A chain file may end inside its file range but cannot cross its boundary.
#[test]
fn chain_files_lie_inside_one_file_range() {
    let (forks, _) = history(4095);
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &forks);
    let per_file = store.chain().blocks_per_file();
    let boundary = 4095 / per_file * per_file;
    let kind = crate::file::Kind::Chain(crate::file::Chain::Merkle);
    let rows =
        [crate::file::Row::try_new(b"a", boundary - 2, &[1, 1, 0, 0, 0, 42], 32 << 20).unwrap()];
    let read = |range: crate::file::Range| {
        let mut file = tempfile::tempfile().unwrap();
        let claim =
            crate::tests::write_file(&mut file, (&store, &kind, &range), &rows, 32 << 20).unwrap();
        std::io::Seek::rewind(&mut file).unwrap();
        let budget = Arc::new(shukuzo_core::memory::Budget::try_new(64 << 20).unwrap());
        let mut charge = budget.charge(0).unwrap();
        crate::file::testing::native(
            file,
            &claim.file,
            &store.chain().genesis_hash(),
            &mut charge,
            per_file,
        )
        .map(|(_, (_, range, _))| range)
    };
    let partial = crate::file::Range::Changes(boundary - 1..=boundary - 1);
    assert_eq!(read(partial.clone()).unwrap(), partial);
    assert!(matches!(
        read(crate::file::Range::Changes(boundary - 1..=boundary)),
        Err(StoreError::BindingMismatch)
    ));
    assert_eq!(count(&store), 0);
}

#[test]
fn authority_set_persists_across_open() {
    let (forks, states) = history(4095);
    let directory = shukuzo_test_utils::directory::scratch();
    let mut store = open(directory.path(), &forks);
    bootstrap(&store, &states, 0);
    let aux = |store: &Store| {
        [
            record::GRANDPA_AUTHORITY_SET,
            record::BABE_EPOCH_CHANGES,
            record::BABE_EPOCH_CHANGES_VERSION,
        ]
        .map(|key| sc_client_api::backend::AuxStore::get_aux(store, key).unwrap())
    };
    let bootstrapped = aux(&store);
    assert!(bootstrapped[0].is_some());
    let mut first = 1;
    for end in [4077, 4082, 4085, 4088, 4092, 4093, 4094, 4095] {
        let last = (end - 4072) as usize;
        append(&store, &states[first..=last]);
        assert_eq!(aux(&store), bootstrapped, "commits write no consensus aux through {end}");
        let expected = store.authority_set();
        assert_eq!(
            expected.set_id(),
            match end {
                4077 => 0,
                4082 | 4085 => 1,
                4088 | 4092 | 4093 => 7,
                _ => 8,
            }
        );
        let pending = expected.pending.as_ref().map(|(at, ..)| *at);
        assert_eq!(
            pending,
            match end {
                4077 => Some(4082),
                4092 | 4093 => Some(4094),
                _ => None,
            }
        );
        assert_eq!(expected.forced.as_ref().map(|(at, _)| *at), (end == 4085).then_some(4088));
        if end == 4093 {
            let next = &states[last + 1];
            let write = store.core().db.begin_write().unwrap();
            let mut candidate = expected.clone();
            let _ = candidate.append(next).unwrap();
            candidate.write(&write, crate::store::Recorder::Client).unwrap();
            assert_eq!(candidate.set_id(), 8);
            assert_ne!(candidate.pending, expected.pending);
            drop(write);
            assert_eq!(store.authority_set().head(), expected.head());
            assert_eq!(store.authority_set().set_id(), 7);
        }
        drop(store);
        store = open(directory.path(), &forks);
        let actual = store.authority_set();
        assert_eq!(actual.head(), expected.head());
        assert_eq!(actual.next, expected.next);
        assert_eq!(actual.set_id(), expected.set_id());
        assert_eq!(actual.voters, expected.voters);
        assert_eq!(actual.pending, expected.pending);
        assert_eq!(actual.forced, expected.forced);
        assert_eq!(actual.forks, expected.forks);
        assert_eq!(store.head().unwrap().0, end);
        assert_eq!(store.import_head().unwrap(), Some(end));
        first = last + 1;
    }
    // reason: the store's commits enact the scheduled changes at 4082 and 4094; the configured
    // hard fork at 4088 replaces the set, which ends no set the chain signalled.
    assert_eq!(store.set_changes().unwrap(), [(0, 4082), (7, 4094)]);
    let transaction = store.core().db.begin_write().unwrap();
    let encoded = transaction
        .open_table(crate::finality::AUTHORITY_SET)
        .unwrap()
        .get(())
        .unwrap()
        .unwrap()
        .value()
        .to_vec();
    drop(transaction);
    for changed in [
        {
            let mut bytes = encoded.clone();
            bytes[0] = 2;
            bytes
        },
        {
            let mut bytes = encoded.clone();
            bytes.push(0);
            bytes
        },
    ] {
        let write = store.core().db.begin_write().unwrap();
        let _ = write
            .open_table(crate::finality::AUTHORITY_SET)
            .unwrap()
            .insert((), changed.as_slice())
            .unwrap();
        write.commit().unwrap();
        drop(store);
        let result = Store::open(
            directory.path(),
            tests::chain(&forks),
            None,
            crate::Resources {
                hasher: crate::SeedableRandomState::fixed(),
                effects: crate::sync::testing::observed,
                budgets: crate::Budgets { cache_bytes: 64 << 20 },
            },
            None,
            &crate::testing::RANDOMNESS,
        );
        assert!(
            matches!(
                result,
                Err(StoreError::InvalidScale(
                    shukuzo_core::scale::ScaleError::Decode(_)
                        | shukuzo_core::scale::ScaleError::UnexpectedBytes { count: 1 }
                ))
            ),
            "{:?}",
            result.as_ref().err()
        );
        let db = redb::Database::open(directory.path().join("store.redb")).unwrap();
        let write = db.begin_write().unwrap();
        let _ = write
            .open_table(crate::finality::AUTHORITY_SET)
            .unwrap()
            .insert((), encoded.as_slice())
            .unwrap();
        write.commit().unwrap();
        drop(db);
        store = open(directory.path(), &forks);
    }
}

/// An earlier scheduled change requires its own justification before a later hard fork can
/// replace the set, whether the signal is held or already finalized.
#[test]
fn hard_fork_waits_for_the_first_pending_enactment() {
    let key = sp_consensus_grandpa::AuthorityPair::from_seed(&[1; 32]);
    let next = sp_consensus_grandpa::AuthorityPair::from_seed(&[2; 32]);
    for delay in [0, 2] {
        let mut headers =
            vec![shukuzo_test_support::history::header(0, H256::zero(), H256::zero())];
        for number in 1..=4 {
            let mut header =
                shukuzo_test_support::history::child(headers.last().unwrap(), H256::zero());
            if number == 1 {
                header.digest.push(DigestItem::Consensus(
                    sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                    ConsensusLog::ScheduledChange(ScheduledChange {
                        next_authorities: vec![(next.public().into(), 1)],
                        delay,
                    })
                    .encode(),
                ));
            }
            headers.push(header);
        }
        for (set_id, authority) in [(0, key.public()), (1, next.public()), (7, next.public())] {
            let forks = [
                AuthoritySetHardFork::<shukuzo_core::block::Block> {
                    set_id: 0,
                    block: (headers[0].hash(), 0),
                    authorities: vec![(key.public().into(), 1)],
                    last_finalized: None,
                },
                AuthoritySetHardFork::<shukuzo_core::block::Block> {
                    set_id,
                    block: (headers[4].hash(), 4),
                    authorities: vec![(authority.into(), 1)],
                    last_finalized: None,
                },
            ];
            let mut fold = authority_set(&forks).unwrap();
            let _ = fold.advance(&headers[..1], None).unwrap().unwrap();
            assert_eq!(fold.crossing(), Some((headers[4].hash(), 4)));
            let before = fold.recorded().encode();
            assert!(fold.advance(&headers[1..], None).unwrap().is_none());
            assert!(matches!(
                fold.advance_to(&headers[1..], None).unwrap(),
                core::ops::ControlFlow::Break(at) if at == 1 + delay
            ));
            assert_eq!(fold.recorded().encode(), before);
            assert_eq!(fold.head().unwrap().header().number, 0);

            let at = 1 + delay as usize;
            if delay != 0 {
                let proof =
                    justification::justification(&headers[1], core::slice::from_ref(&key), 1, 0)
                        .encode();
                let _ = fold.advance(&headers[1..2], Some(&proof)).unwrap().unwrap();
                let before = fold.recorded().encode();
                assert!(fold.advance(&headers[2..], None).unwrap().is_none());
                assert!(matches!(
                    fold.advance_to(&headers[2..], None).unwrap(),
                    core::ops::ControlFlow::Break(3)
                ));
                assert_eq!(fold.recorded().encode(), before);
                assert!(fold.advance(&headers[4..], None).unwrap().is_none());
                assert_eq!(fold.recorded().encode(), before);
            }
            let from = fold.head().unwrap().header().number as usize + 1;
            let before = fold.recorded().encode();
            assert_eq!(
                fold.advance(&headers[from..=at], Some(&[0])).unwrap_err().kind(),
                ErrorKind::Source
            );
            assert_eq!(fold.recorded().encode(), before);
            let proof =
                justification::justification(&headers[at], core::slice::from_ref(&key), 1, 0)
                    .encode();
            let _ = fold.advance(&headers[from..=at], Some(&proof)).unwrap().unwrap();
            assert_eq!(fold.set_id(), 1);
            assert_eq!(fold.crossing(), Some((headers[4].hash(), 4)));
            let crossed = fold.advance(&headers[at + 1..], None).unwrap().unwrap();
            assert_eq!(crossed.header(), &headers[4]);
            assert_eq!(fold.set_id(), set_id);
        }
    }
}

/// A hard fork names the set that finalized its block; a change that block schedules is enacted
/// from it, at the first configured hard fork and at a later one alike, for any delay.
#[test]
fn hard_fork_block_schedules_change() {
    let keys: Vec<_> =
        (1..=3).map(|byte| sp_consensus_grandpa::AuthorityPair::from_seed(&[byte; 32])).collect();
    let justify = |header: &Header, key: usize, set: u64| {
        justification::justification(header, core::slice::from_ref(&keys[key]), 1, set).encode()
    };
    for delay in [0, 3] {
        let mut headers = vec![Header {
            number: 1,
            parent_hash: H256::zero(),
            state_root: H256::zero(),
            extrinsics_root: H256::zero(),
            digest: Digest::default(),
        }];
        for number in 2..=12 {
            let mut header = headers.last().unwrap().clone();
            header.parent_hash = header.hash();
            header.number = number;
            header.digest = Digest::default();
            if number == 3 {
                header.digest.push(DigestItem::Consensus(
                    sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                    ConsensusLog::ScheduledChange(ScheduledChange {
                        next_authorities: vec![(keys[1].public().into(), 1)],
                        delay,
                    })
                    .encode(),
                ));
            }
            headers.push(header);
        }
        let header = |number: u32| &headers[number as usize - 1];
        let fork =
            |number: u32, set_id, key: usize| AuthoritySetHardFork::<shukuzo_core::block::Block> {
                set_id,
                block: (header(number).hash(), number),
                authorities: vec![(keys[key].public().into(), 1)],
                last_finalized: None,
            };
        let first = [fork(3, 5, 0)];
        let later = [fork(1, 0, 2), fork(3, 5, 0)];
        for forks in [&first[..], &later[..]] {
            let mut authorities = authority_set(forks).unwrap();
            let mut kept = authorities.clone();
            let mut finalized = Vec::new();
            if forks.len() == 2 {
                finalized.push(authorities.advance(&headers[..1], None).unwrap().unwrap());
                assert_eq!(authorities.set_id(), 0);
                assert!(authorities.advance(&headers[1..2], None).unwrap().is_none());
                finalized.push(
                    Finalized::retained(
                        header(2),
                        &header(2).hash(),
                        None,
                        Some(&crate::store::tests::budget()),
                    )
                    .unwrap(),
                );
            }
            let start = if forks.len() == 2 { 1 } else { 2 };
            let adopted = authorities.advance(&headers[start..3], None).unwrap().unwrap();
            assert_eq!(adopted.header(), header(3));
            finalized.push(adopted);
            let enactment = 3 + delay;
            if delay == 0 {
                assert_eq!(authorities.set_id(), 6);
                assert!(authorities.pending.is_none());
            } else {
                assert_eq!(authorities.set_id(), 5);
                assert_eq!(authorities.pending.as_ref().map(|(at, ..)| *at), Some(enactment));
                let path = &headers[3..enactment as usize];
                assert_eq!(
                    authorities
                        .clone()
                        .advance(path, Some(&justify(header(enactment), 1, 6)))
                        .unwrap_err()
                        .kind(),
                    ErrorKind::Source
                );
                let last = authorities
                    .advance(path, Some(&justify(header(enactment), 0, 5)))
                    .unwrap()
                    .unwrap();
                assert_eq!(authorities.set_id(), 6);
                for header in &path[..path.len() - 1] {
                    finalized.push(
                        Finalized::retained(
                            header,
                            &header.hash(),
                            None,
                            Some(&crate::store::tests::budget()),
                        )
                        .unwrap(),
                    );
                }
                finalized.push(last);
            }
            let next = header(enactment + 1);
            assert_eq!(
                authorities
                    .clone()
                    .advance(core::slice::from_ref(next), Some(&justify(next, 0, 5)))
                    .unwrap_err()
                    .kind(),
                ErrorKind::Source
            );
            finalized.push(
                authorities
                    .advance(core::slice::from_ref(next), Some(&justify(next, 1, 6)))
                    .unwrap()
                    .unwrap(),
            );
            assert_eq!(authorities.set_id(), 6);
            for head in &finalized {
                let _ = kept.append(head).unwrap();
            }
            assert_eq!(kept.set_id(), 6);
            assert_eq!(kept.head(), authorities.head());
        }
    }
}

/// A chain of `count` headers from block 1, the third scheduling `key`'s set with `delay`.
fn chain_with_change(
    count: u32,
    key: &sp_consensus_grandpa::AuthorityPair,
    delay: u32,
) -> Vec<Header> {
    let mut headers = vec![Header {
        number: 1,
        parent_hash: H256::zero(),
        state_root: H256::zero(),
        extrinsics_root: H256::zero(),
        digest: Digest::default(),
    }];
    for number in 2..=count {
        let mut header = headers.last().unwrap().clone();
        header.parent_hash = header.hash();
        header.number = number;
        header.digest = shukuzo_test_support::history::digest(u64::from(number));
        if number == 3 {
            header.digest.push(DigestItem::Consensus(
                sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                ConsensusLog::ScheduledChange(ScheduledChange {
                    next_authorities: vec![(key.public().into(), 1)],
                    delay,
                })
                .encode(),
            ));
        }
        headers.push(header);
    }
    headers
}

/// A hard fork's own justification, received with its header, is verified by the set the fork
/// names and kept, at the first configured hard fork and at a later one; a justification by any
/// other set is refused.
#[test]
fn hard_fork_keeps_its_justification() {
    let keys: Vec<_> =
        (1..=3).map(|byte| sp_consensus_grandpa::AuthorityPair::from_seed(&[byte; 32])).collect();
    let headers = chain_with_change(4, &keys[1], 0);
    let fork = |number: u32, set_id, key: usize| AuthoritySetHardFork::<shukuzo_core::block::Block> {
        set_id,
        block: (headers[number as usize - 1].hash(), number),
        authorities: vec![(keys[key].public().into(), 1)],
        last_finalized: None,
    };
    let checkpoint = &headers[2];
    let own =
        justification::justification(checkpoint, core::slice::from_ref(&keys[0]), 1, 5).encode();
    for (forks, path) in [
        (vec![fork(3, 5, 0)], &headers[2..3]),
        (vec![fork(1, 0, 2), fork(3, 5, 0)], &headers[1..3]),
    ] {
        let mut authorities = authority_set(&forks).unwrap();
        if forks.len() == 2 {
            let _ = authorities.advance(&headers[..1], None).unwrap().unwrap();
        }
        for refused in [
            justification::justification(checkpoint, core::slice::from_ref(&keys[0]), 1, 6)
                .encode(),
            justification::justification(checkpoint, core::slice::from_ref(&keys[1]), 1, 5)
                .encode(),
        ] {
            assert_eq!(
                authorities.clone().advance(path, Some(&refused)).unwrap_err().kind(),
                ErrorKind::Source
            );
        }
        let adopted = authorities.advance(path, Some(&own)).unwrap().unwrap();
        assert_eq!(adopted.header(), checkpoint);
        assert_eq!(adopted.justification(), Some(justified(checkpoint, &keys[0], 5).as_slice()));
        assert_eq!(authorities.head(), Some(&adopted));
        assert_eq!(authorities.set_id(), 6);
    }
}

/// The block of the configured hard fork the fold adopts next extends the head across a gap
/// without a justification, its configured hash authenticating it as it authenticates the first
/// hard fork's, and the fold takes the set the fork names, which then finalizes onward. A gap onto
/// a block no hard fork configures awaits a justification, and one onto the configured number
/// with another hash is refused.
#[test]
fn configured_hard_fork_extends_across_gap() {
    let keys: Vec<_> =
        (1..=2).map(|byte| sp_consensus_grandpa::AuthorityPair::from_seed(&[byte; 32])).collect();
    let headers = chain_with_change(9, &keys[1], 0);
    let header = |number: u32| &headers[number as usize - 1];
    let fork = |number: u32, set_id, key: usize| AuthoritySetHardFork::<shukuzo_core::block::Block> {
        set_id,
        block: (header(number).hash(), number),
        authorities: vec![(keys[key].public().into(), 1)],
        last_finalized: None,
    };
    let mut authorities = authority_set(&[fork(1, 0, 0), fork(6, 1, 1)]).unwrap();
    let root = authorities.advance(&headers[..1], None).unwrap().unwrap();
    assert_eq!(authorities.clone().advance(core::slice::from_ref(header(5)), None).unwrap(), None);
    let mut forged = header(6).clone();
    forged.state_root = H256::repeat_byte(1);
    assert!(matches!(authorities.clone().advance(core::slice::from_ref(&forged), None),
            Err(StoreError::BlockHashMismatch { block: 6, found }) if found == forged.hash()));
    assert_eq!(authorities.head(), Some(&root));
    let adopted = authorities.advance(core::slice::from_ref(header(6)), None).unwrap().unwrap();
    assert_eq!(adopted.header(), header(6));
    assert_eq!(authorities.set_id(), 1);
    let finalized = authorities
        .advance(
            &headers[6..9],
            Some(
                &justification::justification(header(9), core::slice::from_ref(&keys[1]), 1, 1)
                    .encode(),
            ),
        )
        .unwrap()
        .unwrap();
    assert_eq!(finalized.header(), header(9));
}

/// One justified header extends the head across a gap, as a warp proof's fragment does: from a
/// finalized head and from the first hard fork's header, verified by the set the fold holds. A
/// justification by another set, or a change the fold awaits within the gap, refuses it.
#[test]
fn justified_header_extends_across_gap() {
    let keys: Vec<_> =
        (1..=2).map(|byte| sp_consensus_grandpa::AuthorityPair::from_seed(&[byte; 32])).collect();
    for delay in [0, 2] {
        let headers = chain_with_change(9, &keys[1], delay);
        let header = |number: u32| &headers[number as usize - 1];
        let fork = AuthoritySetHardFork::<shukuzo_core::block::Block> {
            set_id: 0,
            block: (header(1).hash(), 1),
            authorities: vec![(keys[0].public().into(), 1)],
            last_finalized: None,
        };
        let initial = authority_set(&[fork]).unwrap();
        let mut from_fork = initial.clone();
        let across = from_fork
            .advance(
                &[header(1).clone(), header(3).clone()],
                Some(
                    &justification::justification(header(3), core::slice::from_ref(&keys[0]), 1, 0)
                        .encode(),
                ),
            )
            .unwrap()
            .unwrap();
        assert_eq!(across.header(), header(3));
        let mut authorities = initial;
        let _ = authorities.advance(&headers[..1], None).unwrap().unwrap();
        assert_eq!(
            authorities
                .clone()
                .advance(
                    core::slice::from_ref(header(3)),
                    Some(
                        &justification::justification(
                            header(3),
                            core::slice::from_ref(&keys[1]),
                            1,
                            1
                        )
                        .encode()
                    )
                )
                .unwrap_err()
                .kind(),
            ErrorKind::Source
        );
        let finalized = authorities
            .advance(
                core::slice::from_ref(header(3)),
                Some(
                    &justification::justification(header(3), core::slice::from_ref(&keys[0]), 1, 0)
                        .encode(),
                ),
            )
            .unwrap()
            .unwrap();
        assert_eq!(finalized, across);
        assert_eq!(authorities.head(), from_fork.head());
        let next = header(9);
        let gap = authorities.clone().advance(
            core::slice::from_ref(next),
            Some(
                &justification::justification(next, core::slice::from_ref(&keys[1]), 1, 1).encode(),
            ),
        );
        if delay == 0 {
            assert_eq!(gap.unwrap().unwrap().header(), next);
        } else {
            assert!(matches!(gap, Err(StoreError::InvalidHeaderPath)));
        }
    }
}

mod fold;

#[test]
fn finality_keeps_the_configured_chain_row() {
    let (forks, states) = history(4095);
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &forks);
    bootstrap(&store, &states, 0);
    let input = || {
        store
            .core()
            .db
            .begin_read()
            .unwrap()
            .open_table(crate::store::CHAIN)
            .unwrap()
            .get(0)
            .unwrap()
            .unwrap()
            .value()
            .encode()
    };
    let configured = input();
    append(&store, &states[1..]);
    assert_eq!(input(), configured);
}

#[test]
fn authority_resume_is_bound_to_its_header() {
    let (forks, states) = history(4095);
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &forks);
    bootstrap(&store, &states, 0);
    let write = store.core().db.begin_write().unwrap();
    let _ = write
        .open_table(crate::store::RESUME)
        .unwrap()
        .insert(0, (states[0].header().number, [99; 32]))
        .unwrap();
    write.commit().unwrap();
    drop(store);
    let result = Store::open(
        directory.path(),
        tests::chain(&forks),
        None,
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            effects: crate::sync::testing::observed,
            budgets: crate::Budgets { cache_bytes: 64 << 20 },
        },
        None,
        &crate::testing::RANDOMNESS,
    );
    assert!(matches!(result, Err(StoreError::RecordMismatch)), "{:?}", result.err());
}

#[test]
fn authority_head_restores_from_closed_rows() {
    let (forks, states) = history(4095);
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &forks);
    bootstrap(&store, &states, 0);
    append(&store, &states[1..]);
    let expected = store.authority_set();
    assert!(store.close().unwrap().is_some());
    assert!(
        store
            .core()
            .db
            .begin_read()
            .unwrap()
            .open_table(crate::block::BLOCKS)
            .unwrap()
            .range(
                crate::block::Key { number: 4095, hash: [0; 32] }..=crate::block::Key {
                    number: 4095,
                    hash: [u8::MAX; 32]
                },
            )
            .unwrap()
            .next()
            .is_none()
    );
    drop(store);
    let store = open(directory.path(), &forks);
    let actual = store.authority_set();
    assert_eq!(actual.head(), expected.head());
    assert_eq!(actual.voters, expected.voters);
    assert_eq!(actual.pending, expected.pending);
    assert_eq!(actual.forced, expected.forced);
    assert_eq!(actual.forks, expected.forks);
    assert_eq!(actual.next, expected.next);
}

#[test]
fn captured_finalized_reads_keep_their_head_and_justification() {
    let (forks, states) = history(4095);
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &forks);
    bootstrap(&store, &states, 0);
    let captured = store.core().published.load_full();
    let blocks = captured.read.open_table(crate::block::BLOCKS).unwrap();
    let expected = captured.published.authorities.head().unwrap();
    assert!(expected.justification().is_none());
    let key = sp_consensus_grandpa::AuthorityPair::from_seed(&[1; 32]);
    let proof = justification::justification(expected.header(), &[key], 1, 0).encode();
    store
        .append_justification(
            expected.hash(),
            (sp_consensus_grandpa::GRANDPA_ENGINE_ID, proof.clone()),
        )
        .unwrap();
    assert_eq!(store.authority_set().head().unwrap().justification(), Some(proof.as_slice()),);
    let committed = captured.published.committed.map(|head| head.number());
    let head = committed.expect("the capture has a committed head");
    for observed in [
        crate::finality::at(
            &store,
            crate::finality::HeaderTables { blocks: &blocks, published: &captured.published },
            head,
            committed,
        )
        .unwrap()
        .unwrap(),
        crate::finality::at(
            &store,
            crate::finality::HeaderTables { blocks: &blocks, published: &captured.published },
            expected.header().number,
            committed,
        )
        .unwrap()
        .unwrap(),
    ] {
        assert_eq!(observed, *expected, "the captured proof belongs to its publication");
    }
    append(&store, &states[1..=10]);
    let observed = crate::finality::at(
        &store,
        crate::finality::HeaderTables { blocks: &blocks, published: &captured.published },
        head,
        committed,
    )
    .unwrap()
    .unwrap();
    assert_eq!(observed, *expected);
}

/// Backfill resumes after a restart from the lowest block it kept: the gap rows are its only
/// record, and no second authority fold is persisted beside them.
#[test]
fn backfill_restores_its_lowest_authenticated_row() {
    let (forks, states) = history(4096);
    let directory = shukuzo_test_utils::directory::scratch();
    let open = || {
        crate::testing::open(
            directory.path(),
            tests::chain(&forks),
            None,
            crate::sync::testing::observed,
        )
    };
    let store = open();
    let mut authorities = store.chain().authority_set();
    for state in &states {
        let _ = authorities.append(state).unwrap();
    }
    let target = states.last().unwrap();
    let mut rows = state().into_iter().map(|(key, value)| {
        Ok(crate::Row {
            child: None,
            key,
            value: StorageBytes { hashed: value.len() >= 33, bytes: value },
        })
    });
    let _ = store
        .import_state(
            crate::store::StateRows::Stream(&mut rows),
            crate::store::StateImport {
                finalized: target,
                authorities,
                recorder: crate::store::Recorder::Store,
                kept: &[],
                enacted: [],
                aux: &[],
                body: Some(&shukuzo_test_support::history::empty_body()),
            },
        )
        .unwrap();
    let block = |state: &Finalized| (state.header().clone(), Vec::new());
    let proof = |state: &Finalized| {
        (
            state.header().hash(),
            state.justification().map(|proof| {
                sp_runtime::Justifications::from((
                    sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                    proof.to_vec(),
                ))
            }),
        )
    };
    let _ =
        crate::testing::record_ancestry(&store, states[2..24].iter().rev().map(block).collect())
            .unwrap();
    let proofs: Vec<_> = states[2..24].iter().rev().map(proof).collect();
    assert!(matches!(
        store
            .settle_justifications(
                states[2].header().number.max(store.justification_floor().unwrap().unwrap()),
                &proofs,
            )
            .unwrap(),
        crate::Settlement::Settled(_)
    ));
    let expected = store.info();
    let head = store.authority_set().head().cloned();
    assert_eq!(store.lowest_block().unwrap().unwrap(), *states[2].header());
    drop(store);
    let store = open();
    assert_eq!(store.info(), expected);
    assert_eq!(store.authority_set().head(), head.as_ref());
    assert_eq!(store.lowest_block().unwrap().unwrap(), *states[2].header());
    let _ = crate::testing::record_ancestry(&store, vec![block(&states[1])]).unwrap();
    assert!(matches!(
        store
            .settle_justifications(
                states[1].header().number.max(store.justification_floor().unwrap().unwrap()),
                &[proof(&states[1])],
            )
            .unwrap(),
        crate::Settlement::Settled(_)
    ));
    assert_eq!(store.lowest_block().unwrap().unwrap(), *states[1].header());
    assert_eq!(store.authority_set().head(), head.as_ref());
}

#[test]
fn configured_chain_inputs_update_on_changed_reopen() {
    let (mut forks, _) = history(4095);
    let directory = shukuzo_test_utils::directory::scratch();
    let row = |store: &Store| {
        store
            .core()
            .db
            .begin_read()
            .unwrap()
            .open_table(crate::store::CHAIN)
            .unwrap()
            .get(0)
            .unwrap()
            .unwrap()
            .value()
            .encode()
    };
    let store = open(directory.path(), &forks);
    let configured = row(&store);
    drop(store);
    let store = open(directory.path(), &forks);
    assert_eq!(row(&store), configured);
    drop(store);
    forks[1].set_id += 1;
    let store = open(directory.path(), &forks);
    assert_ne!(row(&store), configured);
    drop(store);
    let store = open(directory.path(), &forks);
    assert_ne!(row(&store), configured);
}

#[test]
fn publishing_finality_releases_the_proof_budget() {
    let (forks, states) = history(4095);
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &forks);
    let budget = Arc::new(shukuzo_core::memory::Budget::try_new(512 << 20).unwrap());
    let available = budget.remaining();
    let receive_budget = Arc::downgrade(&budget);
    let mut authorities = authority_set(&forks).unwrap();
    let proof =
        justified(states[0].header(), &sp_consensus_grandpa::AuthorityPair::from_seed(&[1; 32]), 0);
    let verified = authorities
        .advance(core::slice::from_ref(states[0].header()), Some(&proof))
        .unwrap()
        .unwrap();
    let finalized = Finalized::retained(
        verified.header(),
        &verified.hash(),
        verified.justification(),
        Some(&budget),
    )
    .unwrap();
    assert_eq!(finalized.justification(), Some(proof.as_slice()));
    let remaining = budget.remaining();
    assert!(remaining < available);
    let received = Arc::downgrade(&finalized.0);
    let cloned = finalized.clone();
    let cloned_set = authorities.clone();
    assert_eq!(budget.remaining(), remaining);
    bootstrap(&store, core::slice::from_ref(&finalized), 0);
    let published = store.authority_set();
    assert!(published.head().unwrap().0.charge.budget().is_none());
    drop((cloned, cloned_set, finalized, authorities));
    assert!(received.upgrade().is_none());
    assert_eq!(budget.remaining(), available);
    drop(budget);
    assert!(receive_budget.upgrade().is_none());
    assert_eq!(published.head().unwrap().header(), states[0].header());
    assert_eq!(published.head().unwrap().justification(), Some(proof.as_slice()));
    let selected = store
        .finalized(Some(&sp_runtime::generic::BlockId::Number(states[0].header().number)))
        .unwrap()
        .unwrap();
    assert!(Arc::ptr_eq(&selected.0, &published.head().unwrap().0));
    let owner = Arc::downgrade(&selected.0);
    let cloned = selected.clone();
    drop(selected);
    drop((published, store));
    assert!(owner.upgrade().is_some());
    drop(cloned);
    assert!(owner.upgrade().is_none());
}

/// A short proof cannot allocate its claimed precommit vector, and refusal leaves the fold unchanged.
#[test]
fn truncated_justification_allocations_are_independent_of_claimed_count() {
    let (forks, states) = history(4095);
    let mut authorities = authority_set(&forks).unwrap();
    let before = authorities.recorded();
    let header = states[0].header();
    let key = sp_consensus_grandpa::AuthorityPair::from_seed(&[1; 32]);
    let valid = justification::justification(header, core::slice::from_ref(&key), 1, 0).encode();
    let mut valid_authorities = authorities.clone();
    let finalized =
        valid_authorities.advance(core::slice::from_ref(header), Some(&valid)).unwrap().unwrap();
    assert_eq!(finalized.header(), header);
    assert_eq!(finalized.justification(), Some(justified(header, &key, 0).as_slice()));

    let peaks = [128, u32::MAX].map(|claimed| {
        let mut proof = (1_u64, header.hash(), header.number).encode();
        parity_scale_codec::Compact(claimed).encode_to(&mut proof);
        let (result, peak) = crate::tests::allocated(|| {
            authorities.advance(core::slice::from_ref(header), Some(&proof))
        });
        let error = result.unwrap_err();
        assert!(
            matches!(
                error,
                StoreError::CallClient(ref source)
                    if matches!(**source, sp_blockchain::Error::JustificationDecode)
            ),
            "{error}"
        );
        assert_eq!(authorities.recorded(), before);
        assert!(authorities.head().is_none());
        peak
    });
    assert_eq!(peaks[0], peaks[1], "allocation must not grow with the claim");
}

#[test]
fn header_bytes_have_one_owned_allocation() {
    let (_, states) = history(4095);
    let header = states[0].header();
    assert_eq!(header.digest.logs, []);
    let encoded = header.encode();
    let budget = Arc::new(shukuzo_core::memory::Budget::try_new(encoded.len() - 1).unwrap());
    let mut charge = budget.charge(0).unwrap();
    assert_eq!(
        crate::finality::decoded_header(&encoded, 0, None, &mut charge).unwrap_err().kind(),
        ErrorKind::Exhausted,
    );
    assert_eq!(budget.remaining(), budget.limit());
    let budget = Arc::new(shukuzo_core::memory::Budget::try_new(encoded.len()).unwrap());
    let mut charge = budget.charge(0).unwrap();
    let row = crate::finality::decoded_header(&encoded, 0, None, &mut charge).unwrap();
    assert_eq!(&row.header, header);
    assert_eq!(row.encoded, encoded);
    assert_eq!(budget.remaining(), 0);
    drop(row);
    drop(charge);
    assert_eq!(budget.remaining(), budget.limit());
}

#[test]
fn stored_forks_and_signals_preserve_classical_bytes_and_tag_rotated_keys() {
    let directory = shukuzo_test_utils::directory::scratch();
    let db = redb::Database::create(directory.path().join("chain.redb")).unwrap();
    let scheme = subtensor_pq_consensus::ConsensusSchemeId::MlDsa44;
    let pq =
        sp_consensus_grandpa::AuthorityId::new(scheme, scheme.public_from_seed(&[9; 32]).unwrap())
            .unwrap();
    let mut fork = shukuzo_test_support::spec::fork(0, (H256::zero(), 1));
    let mut header = shukuzo_test_support::history::header(2, H256::zero(), H256::zero());
    let write = db.begin_write().unwrap();
    crate::finality::record_signals(&write, &header).unwrap();
    assert!(write.open_table(crate::finality::SIGNALS).unwrap().is_empty().unwrap());
    let _ = AuthoritySet::try_new(&[]).unwrap_err();
    assert!(write.open_table(crate::store::CHAIN).unwrap().get(0).unwrap().is_none());
    write.commit().unwrap();
    for tagged in [false, true] {
        if tagged {
            fork.authorities.push((pq.clone(), 1));
        }
        let chain = tests::chain(core::slice::from_ref(&fork))
            .with_blocks_per_file(NonZeroU32::new(32).unwrap());
        let log = ConsensusLog::<u32>::ScheduledChange(ScheduledChange {
            next_authorities: fork.authorities.clone(),
            delay: 4,
        });
        header.digest.logs = vec![DigestItem::Consensus(
            sp_consensus_grandpa::GRANDPA_ENGINE_ID,
            log.encode_for_digest(),
        )];
        let write = db.begin_write().unwrap();
        assert!(chain.write(&write).unwrap());
        crate::finality::record_signals(&write, &header).unwrap();
        write.commit().unwrap();
        let read = db.begin_read().unwrap();
        let inputs = read.open_table(crate::store::CHAIN).unwrap().get(0).unwrap().unwrap();
        let signals = read.open_table(crate::finality::SIGNALS).unwrap();
        let signal = signals.get((2, header.hash().0)).unwrap().unwrap();
        if !tagged {
            let raw = [vec![4], vec![1; 32], vec![1, 0, 0, 0, 0, 0, 0, 0]].concat();
            assert_eq!(
                inputs.value(),
                [
                    vec![32, 0, 0, 0],
                    chain.genesis_hash().0.to_vec(),
                    vec![4],
                    vec![0; 40],
                    vec![1, 0, 0, 0],
                    raw.clone(),
                    vec![0; 3]
                ]
                .concat()
            );
            assert_eq!(signal.value(), [vec![4, 1], raw, vec![4, 0, 0, 0]].concat());
        } else {
            assert_eq!(signal.value(), [vec![0, 4], log.encode()].concat());
        }
        let persisted = crate::chain::Persisted::read(inputs.value()).unwrap();
        let _ = chain
            .clone()
            .with_blocks_per_file(Some(chain.blocks_per_file().try_into().unwrap()))
            .check(persisted, 2)
            .unwrap();
        assert_eq!(
            crate::finality::signal_events(&signals, 2, 2, &[], &mut Vec::new()).unwrap().1,
            Some(6)
        );
    }
}

#[test]
fn consensus_log_changes_match_the_sdk_complete_decoder() {
    let forks = [shukuzo_test_support::spec::small_genesis()];
    let directory = shukuzo_test_utils::directory::scratch();
    let db = redb::Database::create(directory.path().join("signals.redb")).unwrap();
    let pair = sp_consensus_grandpa::AuthorityPair::from_seed(&[7; 32]);
    let change =
        |delay: u32| ScheduledChange { next_authorities: vec![(pair.public().into(), 1)], delay };
    for forced in [false, true] {
        let log = |delay| {
            if forced {
                ConsensusLog::ForcedChange(0, change(delay))
            } else {
                ConsensusLog::ScheduledChange(change(delay))
            }
        };
        for (trailing, later) in [(false, false), (true, false), (true, true), (false, true)] {
            let mut bytes = log(3).encode();
            if trailing {
                bytes.push(0);
            }
            let mut header = Header {
                number: 10,
                parent_hash: H256::zero(),
                state_root: H256::zero(),
                extrinsics_root: H256::zero(),
                digest: Digest {
                    logs: vec![DigestItem::Consensus(
                        sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                        bytes,
                    )],
                },
            };
            if later {
                header.digest.logs.push(DigestItem::Consensus(
                    sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                    log(5).encode(),
                ));
            }
            let scheduled =
                sc_consensus_grandpa::find_scheduled_change::<shukuzo_core::block::Block>(&header);
            let expected_forced =
                sc_consensus_grandpa::find_forced_change::<shukuzo_core::block::Block>(&header);
            assert_eq!(
                crate::finality::signalled(
                    &header,
                    crate::finality::Tracking::Forced,
                    crate::finality::Roster::Classical
                ),
                (scheduled.clone(), expected_forced.clone())
            );
            let write = db.begin_write().unwrap();
            crate::finality::record_signals(&write, &header).unwrap();
            let recorded = write
                .open_table(crate::finality::SIGNALS)
                .unwrap()
                .get((header.number, header.hash().0))
                .unwrap()
                .map(|value| value.value().to_vec());
            let signals: Vec<_> = scheduled
                .clone()
                .map(ConsensusLog::<u32>::ScheduledChange)
                .into_iter()
                .chain(
                    expected_forced
                        .clone()
                        .map(|(median, change)| ConsensusLog::<u32>::ForcedChange(median, change)),
                )
                .collect();
            assert_eq!(
                recorded,
                (!signals.is_empty()).then(|| {
                    let mut bytes = parity_scale_codec::Compact(signals.len() as u32).encode();
                    for log in signals {
                        bytes.extend(log.encode_for_digest());
                    }
                    bytes
                })
            );
            write.abort().unwrap();
            let mut fold = authority_set(&forks).unwrap();
            let actual_forced = fold.schedule(&header, crate::finality::Tracking::Forced).unwrap();
            assert_eq!(actual_forced, expected_forced);
            assert_eq!(
                fold.pending.as_ref().map(|(at, ..)| *at),
                scheduled.as_ref().map(|change| header.number + change.delay)
            );
            if let Some((_, actual, _)) = fold.pending {
                let voters: Vec<_> = actual
                    .set
                    .iter()
                    .map(|(id, voter)| (id.clone(), voter.weight().get()))
                    .collect();
                assert_eq!(voters, scheduled.unwrap().next_authorities);
            }
        }
    }
}

/// A header signalling both changes records, in one SIGNALS row, the first decodable scheduled
/// change and the first decodable forced change, as the SDK finds them, scheduled first.
#[test]
fn signals_record_both_changes_of_one_header_as_the_sdk_finds_them() {
    let directory = shukuzo_test_utils::directory::scratch();
    let db = redb::Database::create(directory.path().join("signals.redb")).unwrap();
    let pair = sp_consensus_grandpa::AuthorityPair::from_seed(&[7; 32]);
    let change =
        |delay: u32| ScheduledChange { next_authorities: vec![(pair.public().into(), 1)], delay };
    let logs = [
        vec![1],
        ConsensusLog::<u32>::ForcedChange(1, change(1)).encode_for_digest(),
        ConsensusLog::<u32>::ScheduledChange(change(1)).encode_for_digest(),
        ConsensusLog::<u32>::ForcedChange(4, change(2)).encode(),
        ConsensusLog::<u32>::ScheduledChange(change(3)).encode(),
        ConsensusLog::<u32>::ScheduledChange(change(5)).encode(),
        ConsensusLog::<u32>::ForcedChange(6, change(7)).encode(),
    ];
    let header = Header {
        number: 10,
        parent_hash: H256::zero(),
        state_root: H256::zero(),
        extrinsics_root: H256::zero(),
        digest: Digest {
            logs: logs
                .into_iter()
                .map(|log| DigestItem::Consensus(sp_consensus_grandpa::GRANDPA_ENGINE_ID, log))
                .collect(),
        },
    };
    let scheduled =
        sc_consensus_grandpa::find_scheduled_change::<shukuzo_core::block::Block>(&header).unwrap();
    let (median, forced) =
        sc_consensus_grandpa::find_forced_change::<shukuzo_core::block::Block>(&header).unwrap();
    assert_eq!((scheduled.delay, median, forced.delay), (3, 4, 2));
    let write = db.begin_write().unwrap();
    crate::finality::record_signals(&write, &header).unwrap();
    let recorded = write
        .open_table(crate::finality::SIGNALS)
        .unwrap()
        .get((header.number, header.hash().0))
        .unwrap()
        .map(|value| value.value().to_vec());
    let signals = [
        ConsensusLog::<u32>::ScheduledChange(scheduled),
        ConsensusLog::ForcedChange(median, forced),
    ];
    assert_eq!(
        recorded,
        Some([vec![8], signals[0].encode_for_digest(), signals[1].encode_for_digest()].concat())
    );
    write.abort().unwrap();
}

/// A row's proofs give the first GRANDPA justification added at or before the read's appended
/// count, past a later one and another engine's, and refuse a trailing byte.
#[test]
fn decoded_parts_select_the_first_grandpa_proof_the_read_holds() {
    let header = Header {
        number: 10,
        parent_hash: H256::zero(),
        state_root: H256::zero(),
        extrinsics_root: H256::zero(),
        digest: Digest::default(),
    };
    let encoded = header.encode();
    let proofs: crate::block::Proofs = vec![
        (5, (sp_consensus_grandpa::GRANDPA_ENGINE_ID, vec![1])),
        (2, (*b"BABE", vec![2])),
        (3, (sp_consensus_grandpa::GRANDPA_ENGINE_ID, vec![3])),
    ];
    let mut bytes = proofs.encode();
    let mut admit = Charge::default();
    let selected = crate::finality::decoded_parts(&encoded, 4, Some(&bytes), &mut admit).unwrap();
    assert_eq!(selected, (header, Some(vec![3])));
    bytes.push(0);
    let error = crate::finality::decoded_parts(&encoded, 4, Some(&bytes), &mut admit).unwrap_err();
    assert!(matches!(error, StoreError::Decode(_)), "{error:?}");
}

#[test]
fn parent_retains_only_owned_header_bytes() {
    let budget = crate::store::tests::budget();
    let make_header = || {
        let mut bytes = Vec::with_capacity(2048);
        bytes.resize(1024, 3);
        let payload = bytes.capacity();
        let mut logs = Vec::with_capacity(3);
        logs.push(DigestItem::Other(bytes));
        let retained = payload + logs.capacity() * size_of::<DigestItem>();
        (
            Header {
                number: 1,
                parent_hash: H256::zero(),
                state_root: H256::zero(),
                extrinsics_root: H256::zero(),
                digest: Digest { logs },
            },
            retained,
        )
    };
    let (header, retained) = make_header();
    let child = Header {
        number: 2,
        parent_hash: header.hash(),
        digest: Digest::default(),
        ..header.clone()
    };
    let finalized = Finalized::retained(&child, &child.hash(), None, Some(&budget)).unwrap();
    let remaining = budget.remaining();
    let expected =
        retained + size_of::<crate::finality::FinalizedHeader>() + 2 * size_of::<usize>();
    let peak = expected + header.encoded_size();
    let held = budget.charge(remaining - (peak - 1)).unwrap();
    let error = finalized.parent(header).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Exhausted);
    assert_eq!(budget.remaining(), peak - 1);
    drop(held);
    assert_eq!(budget.remaining(), remaining);

    let (header, _) = make_header();
    let parent = finalized.parent(header).unwrap();
    assert_eq!(remaining - budget.remaining(), expected);
    drop(parent);
    assert_eq!(budget.remaining(), remaining);
    drop(finalized);
    assert_eq!(budget.remaining(), budget.limit());
}

fn closed_headers() -> (shukuzo_test_utils::directory::Scratch, Arc<Store>, Vec<Finalized>) {
    let (forks, states) = history(4095);
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &forks);
    bootstrap(&store, &states, 0);
    append(&store, &states[1..]);
    assert!(store.close().unwrap().is_some());
    (directory, store, states)
}

#[test]
fn closed_point_headers_read_their_payloads() {
    let (_directory, store, states) = closed_headers();
    let expected = states.iter().find(|state| state.header().number == 4090).unwrap();
    let published = store.core().published.load_full();
    let committed = published.published.committed.map(|head| head.number());
    let crate::finality::Row { header, proof, encoded } = crate::finality::header_from_at(
        &store.chain().genesis_hash(),
        crate::finality::HeaderTables {
            blocks: published.blocks().unwrap(),
            published: &published.published,
        },
        4090,
        u64::from(published.published.appended),
        committed,
        None,
        &mut Charge::default(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(&header, expected.header());
    assert_eq!(header.hash(), expected.hash());
    assert_eq!(proof.as_deref(), expected.justification());
    assert_eq!(encoded, expected.header().encode());
    assert_eq!(header.digest, shukuzo_test_support::history::digest(4090));
    assert!(proof.is_none());
}

#[test]
fn closed_header_workspace_is_released_between_reads() {
    let (_directory, store, states) = closed_headers();
    let expected = states.last().unwrap();
    let budget = Arc::new(shukuzo_core::memory::Budget::try_new(2 << 20).unwrap());
    let mut charge = budget.charge(0).unwrap();
    let published = store.core().published.load_full();
    let committed = published.published.committed.map(|head| head.number());
    let tables = crate::finality::HeaderTables {
        blocks: published.blocks().unwrap(),
        published: &published.published,
    };
    let appended = u64::from(published.published.appended);
    let refused = Arc::new(shukuzo_core::memory::Budget::try_new(1).unwrap());
    assert_eq!(
        crate::finality::header_from_at(
            &store.chain().genesis_hash(),
            tables,
            expected.header().number,
            appended,
            committed,
            Some(&refused),
            &mut charge,
        )
        .unwrap_err()
        .kind(),
        ErrorKind::Exhausted,
    );
    assert_eq!(refused.remaining(), refused.limit());
    assert_eq!(charge.bytes(), 0);
    charge.grow(512 * size_of::<crate::finality::Row>()).unwrap();
    let mut rows = Vec::with_capacity(512);
    assert!(expected.justification().is_some());
    for _ in 0..512 {
        let crate::finality::Row { header, proof, encoded } = crate::finality::header_from_at(
            &store.chain().genesis_hash(),
            tables,
            expected.header().number,
            appended,
            committed,
            Some(&budget),
            &mut charge,
        )
        .unwrap()
        .unwrap();
        assert_eq!(&header, expected.header());
        assert_eq!(proof.as_deref(), expected.justification());
        assert_eq!(encoded, expected.header().encode());
        rows.push((header, proof, encoded));
    }
    assert_eq!(rows.len(), 512);
    assert!(
        charge.bytes()
            > 512 * (size_of::<crate::finality::Row>() + expected.header().encoded_size())
    );
    drop(rows);
    drop(charge);
    assert_eq!(budget.remaining(), budget.limit());
    assert_eq!(store.hash(expected.header().number).unwrap(), Some(expected.hash()));
    assert_eq!(store.header(expected.hash()).unwrap().as_ref(), Some(expected.header()));
}

/// Whether a header schedules a change is the fold's own reading of its GRANDPA logs: a log that
/// does not decode schedules nothing, as the SDK reads it.
#[test]
fn change_detection_reads_as_the_fold_does() {
    let parent = shukuzo_test_support::history::chain(1, H256::zero(), [H256::zero()]).remove(0);
    let with = |logs: Vec<Vec<u8>>| {
        let mut header = shukuzo_test_support::history::child(&parent, parent.state_root);
        for log in logs {
            header.digest.push(DigestItem::Consensus(sp_consensus_grandpa::GRANDPA_ENGINE_ID, log));
        }
        header
    };
    let change = ConsensusLog::<u32>::ScheduledChange(ScheduledChange {
        next_authorities: vec![(
            sp_consensus_grandpa::AuthorityPair::from_seed(&[3; 32]).public().into(),
            1,
        )],
        delay: 0,
    })
    .encode();
    // reason: the scheduled-change variant's index with a truncated body.
    let truncated = change[..2].to_vec();
    for (logs, expected) in [
        (vec![change.clone()], true),
        (Vec::new(), false),
        (vec![truncated.clone()], false),
        (vec![truncated, change], true),
    ] {
        let header = with(logs);
        assert_eq!(crate::finality::schedules(&header), expected, "{:?}", header.digest);
        assert_eq!(
            sc_consensus_grandpa::find_scheduled_change::<shukuzo_core::block::Block>(&header)
                .is_some(),
            expected
        );
    }
}

/// A set change already recorded is recorded again unchanged, and a set recorded as ending at
/// another block refuses the write, which then records nothing.
#[test]
fn recorded_set_changes_refuse_a_different_end() {
    let (forks, _) = history(4095);
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &forks);
    let record = |changes: &[(u64, u32)]| {
        let write = store.core().db.begin_write().unwrap();
        crate::finality::record_changes(&write, changes.iter().copied())?;
        write.commit().unwrap();
        Ok::<_, StoreError>(())
    };
    record(&[(0, 3), (1, 6)]).unwrap();
    record(&[(1, 6), (2, 9)]).unwrap();
    let error = record(&[(3, 12), (2, 10)]).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Damaged, "{error}");
    assert_eq!(store.set_changes().unwrap(), [(0, 3), (1, 6), (2, 9)]);
}

#[test]
fn archive_import_refuses_tampered_checkpoint() {
    for full_sync in [true, false] {
        let keys: Vec<_> = (1..=3)
            .map(|byte| sp_consensus_grandpa::AuthorityPair::from_seed(&[byte; 32]))
            .collect();
        let mut headers = chain_with_change(5, &keys[1], 0);
        headers[4].digest.push(DigestItem::Consensus(
            sp_consensus_grandpa::GRANDPA_ENGINE_ID,
            ConsensusLog::<u32>::ScheduledChange(ScheduledChange {
                next_authorities: vec![(keys[2].public().into(), 1)],
                delay: 0,
            })
            .encode(),
        ));
        let fork =
            |number: u32, key: usize, set_id| AuthoritySetHardFork::<shukuzo_core::block::Block> {
                set_id,
                block: (headers[number as usize - 1].hash(), number),
                authorities: vec![(keys[key].public().into(), 1)],
                last_finalized: None,
            };
        for altered in [0, 1, 2] {
            let forks = [
                fork(1, 0, 0),
                fork(5, usize::from(altered != 1), if altered == 2 { 2 } else { 1 }),
            ];
            let mut authority = authority_set_at(&forks, Some(forks[1].block)).unwrap();
            for header in &headers[..4] {
                let key = usize::from(header.number > 3);
                let set = u64::from(header.number > 3);
                let proof =
                    justification::justification(header, core::slice::from_ref(&keys[key]), 1, set)
                        .encode();
                if full_sync {
                    let _ =
                        authority.follow(header, Some(&proof), &signing_set(&authority)).unwrap();
                } else {
                    let _ = authority
                        .advance(core::slice::from_ref(header), Some(&proof))
                        .unwrap()
                        .unwrap();
                }
            }
            let before = authority.clone();
            let header = &headers[4];
            let proof = justification::justification(header, core::slice::from_ref(&keys[1]), 1, 1)
                .encode();
            let result = if full_sync {
                authority
                    .follow(header, Some(&proof), &signing_set(&authority))
                    .map(|(block, _)| Some(block))
            } else {
                authority.advance(core::slice::from_ref(header), Some(&proof))
            };
            if altered != 0 {
                let error = result.unwrap_err();
                if full_sync {
                    assert!(
                        matches!(error, StoreError::AuthoritySetMismatch { block: 5 }),
                        "{error:?}"
                    );
                } else {
                    assert!(
                        matches!(
                            error,
                            StoreError::CallClient(ref source)
                                if matches!(**source, sp_blockchain::Error::BadJustification(_))
                        ),
                        "{error:?}"
                    );
                }
                assert_eq!(error.kind(), ErrorKind::Source);
                assert_eq!(authority.head(), before.head());
                assert_eq!(authority.set_id(), before.set_id());
                assert_eq!(authority.next, before.next);
            } else {
                assert_eq!(result.unwrap().unwrap().header(), header);
                assert_eq!(authority.set_id(), 2);
            }
        }
    }
}

#[test]
fn forced_recovery_discards_pending_changes_and_crosses_the_ordinary_checkpoint() {
    let keys = [1, 2, 3].map(|byte| sp_consensus_grandpa::AuthorityPair::from_seed(&[byte; 32]));
    for live in [true, false] {
        let mut headers = chain_with_change(5, &keys[1], 0);
        let forced = ConsensusLog::<u32>::ForcedChange(
            2,
            ScheduledChange { next_authorities: vec![(keys[2].public().into(), 1)], delay: 0 },
        );
        headers[3]
            .digest
            .push(DigestItem::Consensus(sp_consensus_grandpa::GRANDPA_ENGINE_ID, forced.encode()));
        headers[4].parent_hash = headers[3].hash();
        let forks = [(1, 0, 0), (5, 2, 1)].map(|(number, key, set_id)| AuthoritySetHardFork::<
            shukuzo_core::block::Block,
        > {
            set_id,
            block: (headers[number - 1].hash(), number as u32),
            authorities: vec![(keys[key].public().into(), 1)],
            last_finalized: None,
        });
        let mut fold = authority_set_at(&forks, Some(forks[1].block)).unwrap();
        let mut signing = signing_set(&authority_set(&forks[1..]).unwrap());
        signing.previous = Some((0, 2));
        let mut changes = Vec::new();
        for header in &headers {
            let block = Finalized::retained(header, &header.hash(), None, None).unwrap();
            if live {
                changes.extend(fold.follow(header, None, &signing).unwrap().1);
            } else if header.number < 5 {
                let interval = crate::finality::forced_interval(&headers[3]).unwrap();
                let recovery = crate::finality::Recovery::at(&[interval], header.number, 5);
                changes.extend(fold.replay(block, None, recovery).unwrap().1);
            } else {
                let proof = justification::justification(header, &keys[2..], 1, 1);
                let block =
                    Finalized::retained(header, &header.hash(), Some(&proof.encode()), None)
                        .unwrap();
                let checked = fold.append(&block).unwrap();
                assert_eq!(checked.justification(), Some(justification::encode(proof).as_slice()));
            }
        }
        assert_eq!(changes, [(0, 2)]);
        assert_eq!(fold.set_id(), 1);
        assert_eq!(fold.head().unwrap().header(), &headers[4]);
        assert!(fold.pending.is_none());
    }
}

#[test]
fn sparse_checkpoint_settles_successive_enactments() {
    let keys: Vec<_> =
        (1..=3).map(|byte| sp_consensus_grandpa::AuthorityPair::from_seed(&[byte; 32])).collect();
    let mut headers = chain_with_change(5, &keys[1], 0);
    headers[4].digest.push(DigestItem::Consensus(
        sp_consensus_grandpa::GRANDPA_ENGINE_ID,
        ConsensusLog::<u32>::ScheduledChange(ScheduledChange {
            next_authorities: vec![(keys[2].public().into(), 1)],
            delay: 0,
        })
        .encode(),
    ));
    let forks = [(1, 0, 0), (5, 1, 1)].map(|(number, key, set_id)| AuthoritySetHardFork::<
        shukuzo_core::block::Block,
    > {
        set_id,
        block: (headers[number - 1].hash(), number as u32),
        authorities: vec![(keys[key].public().into(), 1)],
        last_finalized: None,
    });
    let mut fold = authority_set_at(&forks, Some(forks[1].block)).unwrap();
    for (number, key, set) in [(1, 0, 0), (3, 0, 0), (5, 1, 1)] {
        let header = &headers[number - 1];
        let proof = justification::justification(header, core::slice::from_ref(&keys[key]), 1, set)
            .encode();
        assert!(fold.settle(header, Some(&proof), None).unwrap().is_continue());
    }
    assert_eq!(fold.set_id(), 2);
}

/// A warp target before a configured checkpoint must keep that checkpoint's live check.
#[test]
fn warp_before_checkpoint_preserves_live_checkpoint_check() {
    let keys = [
        sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED),
        sp_consensus_grandpa::AuthorityPair::from_seed(&[11; 32]),
        sp_consensus_grandpa::AuthorityPair::from_seed(&[12; 32]),
    ];
    let mut headers = vec![generated::genesis()];
    while headers.len() <= 4 {
        let parent = headers.last().unwrap();
        let mut header = shukuzo_test_support::history::child(parent, parent.state_root);
        if header.number == 2 || header.number == 4 {
            header.digest.push(DigestItem::Consensus(
                sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                ConsensusLog::<u32>::ScheduledChange(ScheduledChange {
                    next_authorities: vec![(
                        keys[if header.number == 2 { 1 } else { 2 }].public().into(),
                        1,
                    )],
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
        "finalizedBlockHeader": format!("0x{}", hex::encode(headers[4].encode())),
        "grandpaAuthoritySet": format!("0x{}", hex::encode((1_u64, vec![(keys[2].public(), 1_u64)]).encode())),
    });
    let (chain, storage) = crate::chain::Request::try_new(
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
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            effects: crate::sync::testing::observed,
            budgets: crate::Budgets { cache_bytes: 1 << 20 },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    let fragment = |number: usize, key: usize, set| WarpSyncFragment {
        header: headers[number].clone(),
        justification: justification::justification(
            &headers[number],
            core::slice::from_ref(&keys[key]),
            1,
            set,
        ),
    };
    store.warp(&[fragment(2, 0, 0), fragment(3, 1, 1)]).unwrap();
    let mut operation = store.begin_operation().unwrap();
    let _ = operation.reset_storage(storage, StateVersion::V1).unwrap();
    operation
        .insert_aux([(
            record::GRANDPA_AUTHORITY_SET.to_vec(),
            Some(
                record::Record {
                    current_authorities: vec![(keys[1].public().into(), 1)],
                    set_id: 1,
                    pending_standard_changes: record::ForkTree::default(),
                    pending_forced_changes: Vec::new(),
                    authority_set_changes: Vec::new(),
                }
                .stored(),
            ),
        )])
        .unwrap();
    operation
        .set_block_data(headers[3].clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();
    assert_eq!(
        store.settle_justifications(3, &[]).unwrap_err().kind(),
        ErrorKind::Unavailable,
        "the fragment headers do not supply their intervening ancestry"
    );
    let proof =
        justification::justification(&headers[4], core::slice::from_ref(&keys[1]), 1, 1).encode();
    let mut authority = store.authority_set();
    let error = authority.follow(&headers[4], Some(&proof), &signing_set(&authority)).unwrap_err();
    assert!(matches!(error, StoreError::AuthoritySetMismatch { block: 4 }), "{error:?}");
}

/// A checked checkpoint takes the same forced-change path as any authenticated header.
#[test]
fn checkpoint_preserves_forced_change_refusals() {
    let keys: Vec<_> =
        (1..=3).map(|byte| sp_consensus_grandpa::AuthorityPair::from_seed(&[byte; 32])).collect();
    let mut headers = chain_with_change(5, &keys[1], 0);
    let change = ScheduledChange { next_authorities: vec![(keys[2].public().into(), 1)], delay: 0 };
    for log in [
        ConsensusLog::<u32>::ScheduledChange(change.clone()),
        ConsensusLog::ForcedChange(0, change),
    ] {
        headers[4]
            .digest
            .push(DigestItem::Consensus(sp_consensus_grandpa::GRANDPA_ENGINE_ID, log.encode()));
    }
    let forks = [(1, 0, 0), (5, 1, 1)].map(|(number, key, set_id)| AuthoritySetHardFork::<
        shukuzo_core::block::Block,
    > {
        set_id,
        block: (headers[number - 1].hash(), number as u32),
        authorities: vec![(keys[key].public().into(), 1)],
        last_finalized: None,
    });
    let mut fold = authority_set_at(&forks, Some(forks[1].block)).unwrap();
    let proof =
        justification::justification(&headers[2], core::slice::from_ref(&keys[0]), 1, 0).encode();
    let _ = fold.advance(&headers[..3], Some(&proof)).unwrap().unwrap();
    let head = fold.head().cloned();
    let proof =
        justification::justification(&headers[4], core::slice::from_ref(&keys[1]), 1, 1).encode();
    let error = fold.advance(&headers[3..], Some(&proof)).unwrap_err();
    assert!(matches!(error, StoreError::MissingHardFork { block: 5 }), "{error:?}");
    assert_eq!(fold.head(), head.as_ref());
    assert_eq!(fold.set_id(), 1);
}

/// A marked checkpoint without its proof waits after every preceding enactment.
#[test]
fn proofless_checkpoint_waits_after_six_enactments() {
    let keys: Vec<_> =
        (1..=7).map(|byte| sp_consensus_grandpa::AuthorityPair::from_seed(&[byte; 32])).collect();
    let mut headers = vec![generated::genesis()];
    for key in &keys[1..] {
        let mut header =
            shukuzo_test_support::history::child(headers.last().unwrap(), headers[0].state_root);
        header.digest.push(DigestItem::Consensus(
            sp_consensus_grandpa::GRANDPA_ENGINE_ID,
            ConsensusLog::<u32>::ScheduledChange(ScheduledChange {
                next_authorities: vec![(key.public().into(), 1)],
                delay: 0,
            })
            .encode(),
        ));
        headers.push(header);
    }
    let forks = [(0, 0), (6, 5)].map(|(number, set_id)| AuthoritySetHardFork::<
        shukuzo_core::block::Block,
    > {
        set_id: set_id as u64,
        block: (headers[number].hash(), number as u32),
        authorities: vec![(keys[set_id].public().into(), 1)],
        last_finalized: None,
    });
    let mut fold = authority_set_at(&forks, Some(forks[1].block)).unwrap();
    let _ = fold.advance(&headers[..1], None).unwrap().unwrap();
    for number in 1..6 {
        let proof = justification::justification(
            &headers[number],
            core::slice::from_ref(&keys[number - 1]),
            1,
            (number - 1) as u64,
        )
        .encode();
        let _ = fold.advance(&headers[number..=number], Some(&proof)).unwrap().unwrap();
    }
    let before = fold.head().cloned();
    assert!(fold.advance(&headers[6..], None).unwrap().is_none());
    assert_eq!(fold.head(), before.as_ref());
    assert_eq!(fold.set_id(), 5);
    assert_eq!(fold.verifying(6), 5);
    assert!(!fold.adopts(6));
}

/// A one-header checkpoint path without a proof cannot adopt its declared set.
#[test]
fn proofless_checkpoint_does_not_adopt() {
    let keys: Vec<_> =
        (1..=2).map(|byte| sp_consensus_grandpa::AuthorityPair::from_seed(&[byte; 32])).collect();
    let headers = chain_with_change(3, &keys[1], 0);
    let forks =
        [(1, 0), (3, 1)].map(|(number, key)| AuthoritySetHardFork::<shukuzo_core::block::Block> {
            set_id: key as u64,
            block: (headers[number - 1].hash(), number as u32),
            authorities: vec![(keys[key].public().into(), 1)],
            last_finalized: None,
        });
    let mut fold = authority_set_at(&forks, Some(forks[1].block)).unwrap();
    let _ = fold.advance(&headers[..1], None).unwrap().unwrap();
    assert!(fold.advance(&headers[2..], None).unwrap().is_none());
    assert_eq!(fold.head().unwrap().header().number, 1);
    assert_eq!(fold.verifying(3), 1);
}

#[test]
fn checkpoint_hash_and_signature_are_refused_without_advancing() {
    let keys = [
        sp_consensus_grandpa::AuthorityPair::from_seed(&[1; 32]),
        sp_consensus_grandpa::AuthorityPair::from_seed(&[2; 32]),
    ];
    let headers = chain_with_change(3, &keys[1], 0);
    for full_sync in [false, true] {
        for altered in [0, 1, 2] {
            let mut forks =
                [0, 2].map(|index| AuthoritySetHardFork::<shukuzo_core::block::Block> {
                    set_id: 0,
                    block: (headers[index].hash(), headers[index].number),
                    authorities: vec![(keys[0].public().into(), 1)],
                    last_finalized: None,
                });
            if altered == 1 {
                forks[1].block.0 = H256::repeat_byte(99);
            }
            let mut fold = authority_set_at(&forks, Some(forks[1].block)).unwrap();
            for header in &headers[..2] {
                let proof = justification::justification(header, &keys[..1], 1, 0).encode();
                if full_sync {
                    let _ = fold.follow(header, Some(&proof), &signing_set(&fold)).unwrap();
                } else {
                    let _ =
                        fold.advance(core::slice::from_ref(header), Some(&proof)).unwrap().unwrap();
                }
            }
            let before = fold.clone();
            let header = &headers[2];
            let mut proof = justification::justification(header, &keys[..1], 1, 0);
            if altered == 2 {
                proof.commit.precommits[0].signature =
                    sp_core::ed25519::Signature::from_raw([0; 64]).into();
            }
            let proof = proof.encode();
            let result = if full_sync {
                fold.follow(header, Some(&proof), &signing_set(&fold)).map(|(block, _)| Some(block))
            } else {
                fold.advance(core::slice::from_ref(header), Some(&proof))
            };
            if altered == 0 {
                assert_eq!(result.unwrap().unwrap().header(), header);
                assert_eq!(fold.set_id(), 1);
                assert_eq!(fold.next, fold.forks.len());
            } else {
                let error = result.unwrap_err();
                assert_eq!(error.kind(), ErrorKind::Source);
                if altered == 1 {
                    assert!(matches!(error, StoreError::AuthoritySetMismatch { block: 3 }));
                } else {
                    assert!(matches!(
                        error,
                        StoreError::CallClient(ref source)
                            if matches!(
                                **source,
                                sp_blockchain::Error::BadJustification(ref message)
                                    if message == "invalid signature for precommit in grandpa justification"
                            )
                    ));
                }
                assert_eq!(fold.recorded(), before.recorded());
                assert_eq!(fold.head(), before.head());
                assert_eq!(fold.next, before.next);
                assert_eq!(fold.checkpoint, before.checkpoint);
            }
        }
    }
}

/// BABE's epochs derive only from a complete epoch as the runtime's epoch API encodes it: a
/// response that ends after its slots, or runs past the epoch, is refused, so no record the SDK
/// cannot decode is written.
#[test]
fn babe_epochs_refuse_an_incomplete_epoch() {
    let epoch = |index: u64| {
        (index, 100 * index, 100_u64, vec![([1_u8; 32], 1_u64)], [0_u8; 32], ((1_u64, 4_u64), 2_u8))
            .encode()
    };
    let (parent, hash) = (H256::repeat_byte(1), H256::repeat_byte(2));
    let _ = record::babe_epochs(&parent, &hash, 2, &epoch(1), &epoch(2)).unwrap();
    let slots = (1_u64, 100_u64, 100_u64).encode();
    let mut trailing = epoch(2);
    trailing.push(0);
    for (current, next) in [(&slots, &epoch(2)), (&epoch(1), &trailing)] {
        assert_eq!(
            record::babe_epochs(&parent, &hash, 2, current, next).unwrap_err().kind(),
            ErrorKind::Source
        );
    }
}

#[test]
fn consensus_admission_refuses_incompatible_sdk_aux_versions() {
    let directory = shukuzo_test_utils::directory::scratch();
    let db = redb::Database::create(directory.path().join("aux.redb")).unwrap();
    let grandpa_key = b"grandpa_schema_version".as_slice();
    let babe_key = b"babe_epoch_changes_version".as_slice();
    let initial = db.begin_write().unwrap();
    {
        let mut aux = initial.open_table(crate::store::blockchain::AUX).unwrap();
        let _ = aux.insert(b"grandpa_voters".as_slice(), b"voters".as_slice()).unwrap();
        let _ = aux.insert(grandpa_key, [3, 0, 0, 0].as_slice()).unwrap();
    }
    initial.commit().unwrap();
    crate::finality::check_consensus_versions(&db.begin_read().unwrap()).unwrap();

    for key in [grandpa_key, babe_key] {
        for (bytes, expected) in [
            (None, Ok(None)),
            (Some(&[1, 0, 0, 0][..]), Ok(Some(1))),
            (Some(&[2, 0, 0, 0][..]), Ok(Some(2))),
            (Some(&[4, 0, 0, 0][..]), Ok(Some(4))),
            (Some(&[3, 0, 0, 0, 0][..]), Err(())),
        ] {
            let write = db.begin_write().unwrap();
            {
                let mut aux = write.open_table(crate::store::blockchain::AUX).unwrap();
                if key == babe_key {
                    let _ =
                        aux.insert(b"babe_epoch_changes".as_slice(), b"epochs".as_slice()).unwrap();
                }
                match bytes {
                    Some(bytes) => {
                        let _ = aux.insert(key, bytes).unwrap();
                    }
                    None => {
                        let _ = aux.remove(key).unwrap();
                    }
                }
            }
            write.commit().unwrap();
            let read = db.begin_read().unwrap();
            let error = crate::finality::check_consensus_versions(&read).unwrap_err();
            match (expected, error) {
                (
                    Ok(expected),
                    StoreError::UnsupportedArtifactVersion { artifact, found, expected: 3 },
                ) => {
                    assert_eq!(found, expected);
                    assert!(matches!(
                        (key, artifact),
                        (b"grandpa_schema_version", VersionedArtifact::GrandpaAux)
                            | (b"babe_epoch_changes_version", VersionedArtifact::BabeAux)
                    ));
                }
                (Err(()), StoreError::Decode(_)) => {}
                (expected, error) => panic!("{key:?}: {error:?}, expected {expected:?}"),
            }
            let aux = read.open_table(crate::store::blockchain::AUX).unwrap();
            assert_eq!(aux.get(key).unwrap().as_ref().map(redb::AccessGuard::value), bytes);
        }
        let write = db.begin_write().unwrap();
        let _ = write
            .open_table(crate::store::blockchain::AUX)
            .unwrap()
            .insert(key, [3, 0, 0, 0].as_slice())
            .unwrap();
        write.commit().unwrap();
        crate::finality::check_consensus_versions(&db.begin_read().unwrap()).unwrap();
    }
}

/// A store of the generated chain under one hard fork at genesis, with blocks 1 to 8 whose
/// blocks 2 and 5 each enact a new set at once: the store, the genesis storage, the headers and
/// the keys of sets 0, 1 and 2.
fn windowed() -> (
    shukuzo_test_utils::directory::Scratch,
    Arc<Store>,
    sp_core::storage::Storage,
    Vec<Header>,
    [sp_consensus_grandpa::AuthorityPair; 3],
) {
    let keys = [
        sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED),
        sp_consensus_grandpa::AuthorityPair::from_seed(&[11; 32]),
        sp_consensus_grandpa::AuthorityPair::from_seed(&[12; 32]),
    ];
    let mut headers = vec![generated::genesis()];
    while headers.len() <= 8 {
        let parent = headers.last().unwrap();
        let mut header = shukuzo_test_support::history::child(parent, parent.state_root);
        if let Some(key) = match header.number {
            2 => Some(&keys[1]),
            5 => Some(&keys[2]),
            _ => None,
        } {
            header.digest.push(DigestItem::Consensus(
                sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                ConsensusLog::<u32>::ScheduledChange(ScheduledChange {
                    next_authorities: vec![(key.public().into(), 1)],
                    delay: 0,
                })
                .encode(),
            ));
        }
        headers.push(header);
    }
    let (chain, storage) = crate::chain::Request::try_new(
        &generated::document(&[(headers[0].hash(), 0)]),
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
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            effects: crate::sync::testing::observed,
            budgets: crate::Budgets { cache_bytes: 1 << 20 },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    (directory, store, storage, headers, keys)
}

/// `header`'s justification by `key` for set `set`.
fn justified(header: &Header, key: &sp_consensus_grandpa::AuthorityPair, set: u64) -> Vec<u8> {
    sc_consensus_grandpa::GrandpaJustification::<shukuzo_core::block::Block>::from(
        justification::justification(header, core::slice::from_ref(key), 1, set),
    )
    .encode_with_legacy()
}

/// The warp fragment of `header` justified by `keys` for set `set`.
fn fragment(
    header: &Header,
    keys: &[sp_consensus_grandpa::AuthorityPair],
    set: u64,
) -> WarpSyncFragment {
    WarpSyncFragment {
        header: header.clone(),
        justification: justification::justification(header, keys, 1, set),
    }
}

/// The warp to block 8 of [`windowed`]'s chain: fragments 2, 5 and 8, by sets 0, 1 and 2.
fn honest(
    headers: &[Header],
    keys: &[sp_consensus_grandpa::AuthorityPair; 3],
) -> [WarpSyncFragment; 3] {
    [
        fragment(&headers[2], &keys[..1], 0),
        fragment(&headers[5], &keys[1..2], 1),
        fragment(&headers[8], &keys[2..], 2),
    ]
}

/// Commits `header` as the cursor does, with no changes and an empty body, after closing.
fn commit(store: &Store, header: &Header, justification: Option<&[u8]>) -> Result<(), StoreError> {
    let _ = {
        let _closing = store.import_lock().upgradable_read();
        store.close()
    }
    .unwrap();
    let _import = store.import_lock().write();
    let block =
        crate::Materialized::received(&store.state()?, header.clone(), Vec::new(), Vec::new())?;
    store.commit(block, shukuzo_test_support::history::empty_body(), justification)
}

/// Bootstraps the genesis `storage` at `header`, a block whose state equals genesis's.
fn bootstrap_at(
    store: &Store,
    storage: sp_core::storage::Storage,
    header: &Header,
) -> Result<(), StoreError> {
    let _import = store.import_lock().write();
    store.bootstrap(crate::genesis::rows(storage, StateVersion::V1).map(Ok), header, None).map(drop)
}

/// A window's bootstrap at block 3, below a warp to block 8 whose fragments 2, 5 and 8 lie below
/// and above it, folds from the set the warp opened with through fragment 2 to block 3: the fold
/// equals the one built ascending over every header from genesis, and keeps fragment 2 with its
/// justification.
#[test]
fn window_bootstrap_folds_the_warp_fragments_at_or_below_its_block() {
    let (_directory, store, storage, headers, keys) = windowed();
    store.warp(&honest(&headers, &keys)).unwrap();
    bootstrap_at(&store, storage, &headers[3]).unwrap();

    let mut ascending = store.chain().authority_set();
    for header in &headers[..=3] {
        let _ = ascending
            .append(&Finalized::retained(header, &header.hash(), None, None).unwrap())
            .unwrap();
    }
    let folded = store.authority_set();
    assert_eq!(folded.set_id(), 1);
    assert!(folded.same_set(&ascending));
    assert_eq!(folded.head().unwrap().header(), &headers[3]);
    assert_eq!(store.import_head().unwrap(), Some(3));
    let kept = store.justifications(headers[2].hash()).unwrap().unwrap();
    assert_eq!(
        kept.get(sp_consensus_grandpa::GRANDPA_ENGINE_ID),
        Some(&justified(&headers[2], &keys[0], 0))
    );
}

/// Without a held warp a bootstrap above genesis has only the published fold, which takes the
/// configured hard fork's block alone: any other block is refused and nothing is written.
#[test]
fn bootstrap_above_genesis_without_a_warp_is_refused() {
    let (_directory, store, storage, headers, _keys) = windowed();
    assert!(matches!(
        bootstrap_at(&store, storage, &headers[3]),
        Err(StoreError::InvalidHeaderPath)
    ));
    assert_eq!(store.import_head().unwrap(), None);
}

/// The cursor's commit folds a block without a justification where its set needs none, and
/// verifies one it is given under the set the store's fold holds at the block: a justification
/// by another set is refused with nothing written, and a verified one is kept and enacts the
/// change its block schedules.
#[test]
fn commit_verifies_a_justification_under_the_fold_at_its_block() {
    let (_directory, store, storage, headers, keys) = windowed();
    store.warp(&honest(&headers, &keys)).unwrap();
    bootstrap_at(&store, storage, &headers[3]).unwrap();
    commit(&store, &headers[4], None).unwrap();
    assert_eq!(store.import_head().unwrap(), Some(4));

    let refused = justified(&headers[5], &keys[0], 0);
    assert_eq!(commit(&store, &headers[5], Some(&refused)).unwrap_err().kind(), ErrorKind::Source);
    assert_eq!(store.import_head().unwrap(), Some(4));
    assert_eq!(store.authority_set().set_id(), 1);

    let proof = justified(&headers[5], &keys[1], 1);
    commit(&store, &headers[5], Some(&proof)).unwrap();
    let folded = store.authority_set();
    assert_eq!(folded.head().unwrap().justification(), Some(proof.as_slice()));
    assert_eq!(folded.set_id(), 2);
    assert_eq!(store.import_head().unwrap(), Some(5));
}

/// The aux key the target imports below write, as GRANDPA and BABE write theirs.
const IMPORTED: &[u8] = b"imported";

/// A storage of `:code` alone, as the SDK's state import supplies it.
fn code_only(code: Vec<u8>) -> sp_core::storage::Storage {
    sp_core::storage::Storage {
        top: [(sp_core::storage::well_known_keys::CODE.to_vec(), code)].into(),
        children_default: Default::default(),
    }
}

/// Imports `header`, the cursor's target over the committed head, through the SDK client's state
/// import with `storage`, writing [`IMPORTED`] in the operation's aux.
fn import_target(
    store: &Arc<Store>,
    header: &Header,
    storage: sp_core::storage::Storage,
) -> Result<(), Box<sp_blockchain::Error>> {
    let state = store.state().unwrap();
    let block = crate::Materialized::received(&state, header.clone(), Vec::new(), Vec::new());
    let target = crate::prepare::Target::Committed {
        block: Arc::new(block.unwrap()),
        body: shukuzo_test_support::history::empty_body(),
    };
    let preparation = crate::prepare::Backend::new(Arc::clone(store));
    let _handed = preparation.hand_target(&header.hash(), target);
    let mut operation = store.begin_operation().unwrap();
    let _ = operation.reset_storage(storage, StateVersion::V1).map_err(Box::new)?;
    let final_block = NewBlockState::Final;
    operation.set_block_data(header.clone(), Some(Vec::new()), None, None, final_block).unwrap();
    operation.insert_aux([(IMPORTED.to_vec(), Some(header.hash().encode()))]).unwrap();
    store.commit_operation(operation).map_err(Box::new)
}

/// The cursor's target enters through the SDK client's state import of `:code` alone: storage
/// with another code or another key is refused, naming what differed, and the import of its code
/// commits the target in one write with the operation's aux, finalized by the warp's last
/// fragment under the set the warp verified.
#[test]
fn target_state_import_commits_the_cursor_target() {
    let (_directory, store, storage, headers, keys) = windowed();
    let code = storage.top[sp_core::storage::well_known_keys::CODE].clone();
    store.warp(&honest(&headers, &keys)).unwrap();
    bootstrap_at(&store, storage, &headers[3]).unwrap();
    commit(&store, &headers[4], None).unwrap();
    commit(&store, &headers[5], Some(&justified(&headers[5], &keys[1], 1))).unwrap();
    commit(&store, &headers[6], None).unwrap();
    commit(&store, &headers[7], None).unwrap();

    let mut keyed = code_only(code.clone());
    let _ = keyed.top.insert(b"extra".to_vec(), vec![1]);
    for (storage, refusal) in [
        (
            code_only(vec![0; 8]),
            "Backend error: the state import of block 8 holds another :code than its state",
        ),
        (keyed, "Backend error: the state import of block 8 holds keys besides :code"),
    ] {
        assert_eq!(import_target(&store, &headers[8], storage).unwrap_err().to_string(), refusal);
    }
    assert_eq!(store.import_head().unwrap(), Some(7));

    import_target(&store, &headers[8], code_only(code)).unwrap();
    assert_eq!(store.import_head().unwrap(), Some(8));
    assert_eq!(store.info().finalized_hash, headers[8].hash());
    let imported = sc_client_api::backend::AuxStore::get_aux(&*store, IMPORTED).unwrap();
    assert_eq!(imported, Some(headers[8].hash().encode()));
    let folded = store.authority_set();
    assert_eq!(folded.set_id(), 2);
    let proof = justified(&headers[8], &keys[2], 2);
    assert_eq!(folded.head().unwrap().justification(), Some(proof.as_slice()));
}

/// A warp whose forged fragment at block 5 enacts set 2 with other voters than block 5 does
/// verifies the target's justification signed by both sets' voters, but the cursor's fold over
/// the committed headers holds another set at the target: its state import is refused and writes
/// nothing.
#[test]
fn target_state_import_under_another_set_is_refused() {
    let (_directory, store, storage, headers, keys) = windowed();
    let code = storage.top[sp_core::storage::well_known_keys::CODE].clone();
    let mut forged = shukuzo_test_support::history::child(&headers[4], H256::repeat_byte(5));
    forged.digest.push(DigestItem::Consensus(
        sp_consensus_grandpa::GRANDPA_ENGINE_ID,
        ConsensusLog::<u32>::ScheduledChange(ScheduledChange {
            next_authorities: vec![(keys[1].public().into(), 3), (keys[2].public().into(), 1)],
            delay: 0,
        })
        .encode(),
    ));
    store
        .warp(&[
            fragment(&headers[2], &keys[..1], 0),
            fragment(&forged, &keys[1..2], 1),
            fragment(&headers[8], &keys[1..], 2),
        ])
        .unwrap();
    bootstrap_at(&store, storage, &headers[3]).unwrap();
    commit(&store, &headers[4], None).unwrap();
    commit(&store, &headers[5], Some(&justified(&headers[5], &keys[1], 1))).unwrap();
    commit(&store, &headers[6], None).unwrap();
    commit(&store, &headers[7], None).unwrap();

    assert_eq!(
        import_target(&store, &headers[8], code_only(code)).unwrap_err().to_string(),
        "Backend error: authority set at block 8 differs from the one declared"
    );
    assert_eq!(store.import_head().unwrap(), Some(7));
    assert_eq!(store.info().finalized_hash, headers[7].hash());
    assert_eq!(sc_client_api::backend::AuxStore::get_aux(&*store, IMPORTED).unwrap(), None);
}
