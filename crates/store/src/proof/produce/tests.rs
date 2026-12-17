use std::collections::{BTreeMap, BTreeSet};

use either::Either;
use parity_scale_codec::Encode as _;
use sc_client_api::backend::{
    Backend as _, BlockImportOperation as _, NewBlockState, TrieCacheContext,
};
use shukuzo_core::merkle::{Entry, Key, MerkleValues, StorageBytes};
use sp_blockchain::HeaderBackend as _;
use sp_consensus_grandpa::{AuthorityPair, ConsensusLog, ScheduledChange};
use sp_core::Pair as _;
use sp_state_machine::Backend as _;

use crate::file;
use crate::proof::kind::Kind;
use crate::pruning::tests::retention;
use crate::store::backend::tests::Signed;
use crate::store::drain::tests::History;

type Stored = Vec<(Key<Box<[u8]>>, Option<(bool, Vec<u8>)>)>;

#[test]
fn interval_proof_workspace_is_independent_of_block_count() {
    let writes = (0..256).map(|index| (key(index), Some(vec![index as u8; 64]))).collect();
    let mut history = History::new(32, vec![(None, writes)]);
    for number in 32..=95 {
        history.store.close_all().unwrap();
        let mut writes = vec![(key(0), Some(vec![number as u8; 64]))];
        if number == 48 {
            writes.push((key(1), None));
        } else if number == 64 {
            writes.push((key(1), Some(vec![9; 64])));
        }
        let _ = history.commit(writes, Vec::new());
    }
    history.store.close_all().unwrap();
    let entries = BTreeSet::from([Entry::Main(Entry::of(&key(0)).into_owned())]);
    let expected = history
        .states
        .iter()
        .map(|(header, sdk)| {
            let state = history.store.state_at(header.hash(), TrieCacheContext::Untrusted).unwrap();
            let values = state.merkle().unwrap();
            assert_eq!(values.root(), *sdk.root());
            values.clone()
        })
        .collect::<Vec<_>>();
    let mut measurements = Vec::new();
    for count in [8, 64] {
        let blocks = 32..=31 + count;
        let publication = crate::state::kept::Publication::current(history.store.core());
        let produce = || {
            crate::proof::produce::commitments(
                &publication,
                &history.store.chain().genesis_hash(),
                blocks.clone(),
                &mut shukuzo_core::memory::Charge::default(),
            )
            .unwrap()
        };
        drop(produce());
        let (merkle, peak) = crate::tests::allocated(produce);
        let retained = usize::try_from(crate::tests::live()).unwrap();
        let workspace = peak - retained;
        assert_eq!(merkle.first, 32);
        derives(&merkle, &expected[1..=count as usize]);
        eprintln!(
            "interval blocks={count} peak_bytes={peak} retained_bytes={retained} workspace_bytes={workspace}"
        );
        measurements.push(workspace);
        let proof = crate::proof::produce::interval(&history.store, blocks.clone(), &entries, None)
            .unwrap();
        let Kind::Interval { merkle, blocks: _, entries: _, files: _ } = &proof.kind else {
            panic!("interval proof")
        };
        assert_eq!(merkle.blocks(), Some(blocks));
        derives(merkle, &expected[1..=count as usize]);
    }
    assert!(
        measurements[1] <= 2 * measurements[0],
        "eight and sixty-four blocks retain the same inventory workspace: {measurements:?}"
    );
}

/// The storage key of item `index`.
fn key(index: u32) -> Vec<u8> {
    let mut key = vec![0x80; 32];
    key[..4].copy_from_slice(&index.to_be_bytes());
    key
}

/// A store of files of `blocks_per_file` blocks, bootstrapped with 256 items below its first
/// file and holding blocks to 255, each writing item 0. Its state at a block from 128 on depends
/// on the block alone.
fn written(blocks_per_file: u32) -> History {
    let writes = (0..256).map(|index| (key(index), Some(vec![0; 64]))).collect();
    let mut history = History::new(blocks_per_file, vec![(None, writes)]);
    for number in blocks_per_file..=255 {
        history.store.close_all().unwrap();
        let value = vec![u8::try_from(number).unwrap(); 64];
        let _ = history.commit(vec![(key(0), Some(value))], Vec::new());
    }
    history.store.close_all().unwrap();
    history
}

#[test]
fn an_interval_commits_to_exactly_its_blocks() {
    let stores = [(32, written(32)), (128, written(128))];
    let entries = BTreeSet::from([Entry::Main(Entry::of(&key(0)).into_owned())]);
    // The first block of both files, the last of a short file, the last of both, a span across
    // two short files, and the whole long file.
    for blocks in [128..=128, 159..=159, 255..=255, 150..=170, 128..=255] {
        let mut carried = Vec::new();
        for (length, history) in &stores {
            let proof =
                crate::proof::produce::interval(&history.store, blocks.clone(), &entries, None)
                    .unwrap();
            let Kind::Interval { merkle, blocks: _, entries: _, files: _ } = &proof.kind else {
                panic!("interval proof")
            };
            assert_eq!(
                merkle.blocks(),
                Some(blocks.clone()),
                "{blocks:?} in files of {length} blocks"
            );
            let budget = crate::store::tests::budget();
            let Either::Right(proven) = proof.verify(history.store.chain(), &budget).unwrap()
            else {
                panic!("interval proof")
            };
            assert!(proven.blocks().iter().map(|at| at.header().number).eq(blocks.clone()));
            eprintln!("interval {blocks:?} files={length} bytes={}", proof.encode().len());
            carried.push((merkle.first, merkle.values.clone(), merkle.changes.clone()));
        }
        // reason: merkle values depend on the state alone, which the stores share; the headers
        // and the files named differ with the chain each store holds and its file length.
        assert_eq!(carried[0], carried[1], "{blocks:?}");
    }
}

/// The Merkle commitments of `blocks` built from each block's own values in turn.
fn per_block(
    store: &crate::Store,
    blocks: core::ops::RangeInclusive<u32>,
) -> (u32, Vec<u8>, Vec<Vec<u8>>) {
    let publication = crate::state::kept::Publication::current(store.core());
    let chain = store.chain().genesis_hash();
    let at = |number| crate::state::kept::merkle(&publication, number, None, &chain).unwrap().0;
    let mut previous = at(*blocks.start());
    let values = previous.encode();
    let changes = (blocks.start() + 1..=*blocks.end())
        .map(|number| {
            let next = at(number);
            let change = previous.changes(&next).unwrap().encode();
            previous = next;
            change
        })
        .collect();
    (*blocks.start(), values, changes)
}

/// `merkle` holds the per-block commitments of `blocks`, which derive `expected`.
fn per_block_derives(
    store: &crate::Store,
    merkle: &crate::proof::kind::Merkle,
    blocks: core::ops::RangeInclusive<u32>,
    expected: &[MerkleValues],
) {
    assert_eq!(
        (merkle.first, merkle.values.clone(), merkle.changes.clone()),
        per_block(store, blocks.clone()),
        "{blocks:?}"
    );
    derives(merkle, expected);
}

/// The interval proof of `entries` over `blocks` verifies to exactly those blocks, and its
/// Merkle commitments are the per-block ones and derive `expected`, each block's values.
fn proves(
    store: &crate::Store,
    blocks: core::ops::RangeInclusive<u32>,
    entries: &BTreeSet<Entry>,
    expected: &[MerkleValues],
) {
    let proof = crate::proof::produce::interval(store, blocks.clone(), entries, None).unwrap();
    let Kind::Interval { merkle, blocks: _, entries: _, files: _ } = &proof.kind else {
        panic!("interval proof")
    };
    per_block_derives(store, merkle, blocks.clone(), expected);
    let Either::Right(proven) =
        proof.verify(store.chain(), &crate::store::tests::budget()).unwrap()
    else {
        panic!("interval proof")
    };
    assert!(proven.blocks().iter().map(|at| at.header().number).eq(blocks), "proven blocks");
}

/// Merkle commitments inside one changes file, across two, from one into a drained segment,
/// ending at the drained block, across it into the journals and wholly in them are what each
/// block's own values give, and the intervals over closed files prove them.
#[test]
fn an_interval_across_the_drained_block_derives_every_block() {
    let writes = (0..64).map(|index| (key(index), Some(vec![index as u8; 64]))).collect();
    let mut history = History::new(32, vec![(None, writes)]);
    let commit = |history: &mut History, number: u32| {
        let value = (!number.is_multiple_of(5)).then(|| vec![number as u8; 64]);
        let _ = history.commit(vec![(key(number % 64), value)], Vec::new());
    };
    for number in 32..=127 {
        history.store.close_all().unwrap();
        commit(&mut history, number);
    }
    for number in 128..=131 {
        commit(&mut history, number);
    }
    while history.store.core().facts().drained() < 131 {
        crate::store::tests::drain(&history.store);
    }
    assert_eq!(history.store.core().facts().drained(), 131);
    for number in 132..=139 {
        commit(&mut history, number);
    }
    let expected = history
        .states
        .iter()
        .map(|(header, sdk)| {
            let state = history.store.state_at(header.hash(), TrieCacheContext::Untrusted).unwrap();
            let values = state.merkle().unwrap();
            assert_eq!(values.root(), *sdk.root());
            values.clone()
        })
        .collect::<Vec<_>>();
    let entries = BTreeSet::from([Entry::Main(Entry::of(&key(0)).into_owned())]);
    let publication = crate::state::kept::Publication::current(history.store.core());
    for blocks in [40..=50, 60..=70, 90..=100, 127..=131, 128..=134, 132..=139] {
        let expected = &expected[*blocks.start() as usize - 31..=*blocks.end() as usize - 31];
        let merkle = crate::proof::produce::commitments(
            &publication,
            &history.store.chain().genesis_hash(),
            blocks.clone(),
            &mut shukuzo_core::memory::Charge::default(),
        )
        .unwrap();
        per_block_derives(&history.store, &merkle, blocks.clone(), expected);
        // reason: an interval names the closed files, which end where closing last drained.
        if *blocks.end() <= 95 {
            proves(&history.store, blocks, &entries, expected);
        }
    }
}

/// The received snapshot and the first changed state give the same verified commitments
/// with the change in the journals and in its drained segment.
#[test]
fn an_interval_across_a_snapshot_merkle_file_derives_every_block() {
    let (key, written, later): (&[u8], _, _) = (b"joined", [5_u8; 40], [6_u8; 40]);
    let (_directory, store, headers, mut storage) =
        crate::store::tests::history::warped_window_with(None, Some((key, &written)));
    let _ = storage.top.insert(key.to_vec(), later.to_vec());
    let root = <sp_trie::LayoutV1<sp_runtime::traits::BlakeTwo256> as sp_trie::TrieConfiguration>::trie_root(storage.top);
    let header = shukuzo_test_support::history::child(&headers[4], root);
    let signer = AuthorityPair::from_seed(&shukuzo_test_support::generated::SEED);
    let proof = shukuzo_test_support::justification::justification(&header, &[signer], 1, 0);
    crate::store::tests::history::replay(
        &store,
        &header,
        vec![(key.to_vec(), Some(later.to_vec()))],
        Some(&proof.encode()),
    );
    store.close_all().unwrap();
    let merkle = file::Kind::Chain(file::Chain::Merkle);
    assert_eq!(
        store.core().facts().catalogue.get(&(merkle.clone(), 4)).unwrap().record().range,
        file::Range::Snapshot(4)
    );
    assert!(store.core().facts().drained() < 5, "the last block lies in the journals");
    let expected = [&headers[4], &header]
        .into_iter()
        .map(|header| {
            let state = store.state_at(header.hash(), TrieCacheContext::Untrusted).unwrap();
            let values = state.merkle().unwrap();
            assert_eq!(values.root(), header.state_root);
            values.clone()
        })
        .collect::<Vec<_>>();
    assert_ne!(expected[0], expected[1]);
    let entries = BTreeSet::from([Entry::Main(Entry::of(key).into_owned())]);
    proves(&store, 4..=5, &entries, &expected);
    while store.core().facts().drained() < 5 {
        crate::store::tests::drain(&store);
    }
    store.close_all().unwrap();
    assert_eq!(
        store.core().facts().catalogue.get(&(merkle, 5)).unwrap().record().range,
        file::Range::Segment(5..=5)
    );
    proves(&store, 4..=5, &entries, &expected);
}

/// `merkle` holds the first of `expected` and changes that derive each later one in turn.
fn derives(merkle: &crate::proof::kind::Merkle, expected: &[MerkleValues]) {
    assert_eq!(merkle.values, expected[0].encode());
    assert_eq!(merkle.changes.len(), expected.len() - 1);
    let mut values = expected[0].clone();
    for (bytes, next) in merkle.changes.iter().zip(&expected[1..]) {
        let rows: Stored =
            parity_scale_codec::DecodeAll::decode_all(&mut bytes.as_slice()).unwrap();
        let rows = rows
            .into_iter()
            .map(|(key, value)| (key, value.map(|(hashed, bytes)| StorageBytes { hashed, bytes })))
            .collect();
        values = values.apply(rows, |key, _| key.len() * 2).unwrap();
        assert_eq!(&values, next);
    }
}

#[test]
fn point_proof_finality_reads_closed_blocks_on_a_partly_settled_backfill() {
    let (_directory, store, headers, justification) =
        crate::close::gap::tests::warped_later_proof();
    let published = store.core().published.load_full();
    let read = &published.read;
    let result = crate::proof::produce::path(
        &store,
        read,
        crate::finality::HeaderTables {
            blocks: &read.open_table(crate::block::BLOCKS).unwrap(),
            published: &published.published,
        },
        headers[1].number..=headers[1].number,
        crate::store::resume(read).unwrap().committed.map(|head| head.number()),
        &mut crate::proof::produce::allowance().unwrap(),
    );
    assert!(
        result.is_ok(),
        "a proof includes the closed block beside its unsettled predecessor: {result:?}"
    );
    let rows = result.unwrap();
    assert!(verifier_finalizes(&store, &rows), "the verifier's fold finalizes the path");
    // reason: a path jumps over the justified header below the block it names, so the path
    // that names that header shows the justification the store read for it.
    let settled = crate::proof::produce::path(
        &store,
        read,
        crate::finality::HeaderTables {
            blocks: &read.open_table(crate::block::BLOCKS).unwrap(),
            published: &published.published,
        },
        headers[0].number..=headers[0].number,
        crate::store::resume(read).unwrap().committed.map(|head| head.number()),
        &mut crate::proof::produce::allowance().unwrap(),
    )
    .unwrap();
    assert_eq!(
        settled.iter().find(|row| row.header == headers[0]).unwrap().proof.as_deref(),
        Some(justification.as_slice())
    );
    // reason: below the block the proof names the path may jump from one justified header to
    // the next; from that block on its ancestry has no hole.
    let named = rows.iter().position(|row| row.header == headers[1]).unwrap();
    for pair in rows[named..].windows(2) {
        assert_eq!(
            pair[1].header.parent_hash,
            pair[0].header.hash(),
            "the proof's ancestry has no hole"
        );
    }
    let target = store.authority_set().head().unwrap().header().clone();
    assert_eq!(target.parent_hash, headers[1].hash());
    let expected = BTreeMap::from([
        (
            sp_storage::well_known_keys::CODE.to_vec(),
            Some(crate::import::tests::kept::runtime(false)),
        ),
        (b"absent".to_vec(), None),
    ]);
    let keys: BTreeSet<_> = expected.keys().cloned().collect();
    let proof = crate::proof::produce::point(&store, target.number, None, &keys, None).unwrap();
    assert!(proof.finality.iter().any(|(header, _)| header == &headers[1]));
    let Either::Left(read) = proof.verify(store.chain(), &crate::store::tests::budget()).unwrap()
    else {
        panic!("point proof")
    };
    assert_eq!(read.finalized().header(), &target);
    assert!(read.child().is_none());
    assert_eq!(read.values(), &expected);
}

/// Whether the fold `verify` runs, from the chain's own set, finalizes every header of `rows`.
/// The fixture keeps no state at their block, so a point proof there is refused as missing history.
fn verifier_finalizes(store: &crate::Store, rows: &[crate::finality::Row]) -> bool {
    let mut authorities = store.chain().authority_set();
    let mut path = Vec::new();
    for crate::finality::Row { header, proof, encoded: _ } in rows {
        path.push(header.clone());
        match authorities.advance(&path, proof.as_deref()) {
            Ok(Some(_)) => path.clear(),
            Ok(None) => {}
            Err(_) => return false,
        }
    }
    path.is_empty()
}

/// An interval proof's path jumps to the latest justified header below its first block and
/// then holds every header of its range.
#[test]
fn interval_proof_path_holds_every_header_of_its_range_after_one_jump() {
    let value = |number: u32| Some(vec![number as u8; 40]);
    let mut history = History::new(32, vec![(None, vec![(b"key".to_vec(), value(31))])]);
    for number in 32..=95 {
        history.store.close_all().unwrap();
        let _ = history.commit(vec![(b"key".to_vec(), value(number))], Vec::new());
    }
    history.store.close_all().unwrap();
    let keys = BTreeSet::from([b"key".to_vec()]);
    let mut lengths = Vec::new();
    for block in [32, 40, 90] {
        let proof = crate::proof::produce::point(&history.store, block, None, &keys, None).unwrap();
        lengths.push(proof.finality.len());
        let Either::Left(read) =
            proof.verify(history.store.chain(), &crate::store::tests::budget()).unwrap()
        else {
            panic!("point proof")
        };
        assert_eq!(read.finalized().header().number, block);
        assert_eq!(read.values(), &BTreeMap::from([(b"key".to_vec(), value(block))]));
    }
    assert_eq!(lengths, [2, 3, 3], "the path names the hard fork, one jump and the block");
    let published = history.store.core().published.load_full();
    let read = &published.read;
    let rows = crate::proof::produce::path(
        &history.store,
        read,
        crate::finality::HeaderTables {
            blocks: &read.open_table(crate::block::BLOCKS).unwrap(),
            published: &published.published,
        },
        70..=80,
        crate::store::resume(read).unwrap().committed.map(|head| head.number()),
        &mut crate::proof::produce::allowance().unwrap(),
    )
    .unwrap();
    let numbers: Vec<u32> = rows.iter().map(|row| row.header.number).collect();
    assert_eq!(numbers, [31, 69].into_iter().chain(70..=80).collect::<Vec<_>>());
    let entries = BTreeSet::from([Entry::Main(Entry::of(b"key").into_owned())]);
    let proof = crate::proof::produce::interval(&history.store, 70..=80, &entries, None).unwrap();
    assert!(
        proof.verify(history.store.chain(), &crate::store::tests::budget()).unwrap().is_right()
    );
}

const CHECKPOINT: u32 = 41;
// The hard fork's block, below the first file; a block's offset is its distance from it.
const FORK: u32 = crate::limits::SEGMENT_BLOCKS - 1;
// reason: forks, set ends, two delayed crossings of a justification period of 8 and a delay
// of 3, then a period.
const BOUND: usize = 2 + 5 + 2 * (8 + 3) + 8;

/// A chain from a hard fork at set 0 whose set changes a delay after its signal, twice in a row,
/// at its signal, and at a declared checkpoint holding the set the fold counts: a proof of every
/// block, and of short intervals around each change, verifies over a path no longer than its
/// forks, set ends and two delayed crossings require, from the chain as it declares no
/// checkpoint and as it declares one.
#[test]
fn proofs_verify_on_every_side_of_each_set_change_and_the_checkpoint() {
    // reason: the hard fork's key signs set 0, and set `n` is the one `keys[n]` signs.
    let keys: Vec<_> = (1..=6).map(|seed| AuthorityPair::from_seed(&[seed; 32])).collect();
    let value = |offset: u32| Some(offset.to_be_bytes().repeat(10));
    let change = |set: usize, delay| {
        ConsensusLog::ScheduledChange(ScheduledChange {
            next_authorities: vec![(keys[set].public().into(), 1)],
            delay,
        })
    };
    let fixture = |checkpoint| {
        let mut history = History::declaring(
            FORK + 1,
            vec![(None, vec![(b"key".to_vec(), value(0))])],
            None,
            checkpoint,
        );
        let mut path = Vec::new();
        for offset in 1..=64 {
            let logs = match offset {
                10 => vec![change(1, 3)],
                14 => vec![change(2, 3)],
                24 => vec![change(3, 0)],
                33 => vec![change(4, 0)],
                CHECKPOINT => vec![change(5, 0)],
                _ => Vec::new(),
            };
            path.push((vec![(b"key".to_vec(), value(offset))], logs));
            let signer = match offset {
                8 | 13 => Some(0),
                16 | 17 => Some(1),
                24 => Some(2),
                32 | 33 => Some(3),
                40 | CHECKPOINT => Some(4),
                48 | 56 | 64 => Some(5),
                _ => None,
            };
            if let Some(set) = signer {
                history.finalize(core::mem::take(&mut path), &keys[set], set as u64);
                history.store.close_all().unwrap();
            }
        }
        history
    };
    let plain = fixture(None);
    let checkpoint = serde_json::json!({
        "finalizedBlockHeader":
            format!("0x{}", hex::encode(plain.states[CHECKPOINT as usize].0.encode())),
        "grandpaAuthoritySet":
            format!("0x{}", hex::encode((4_u64, vec![(keys[4].public(), 1_u64)]).encode())),
    });
    let declared = fixture(Some(checkpoint));
    assert_eq!(declared.states.last().unwrap().0, plain.states.last().unwrap().0);
    assert_eq!(
        declared.store.chain().checkpoint().map(|(_, number)| number),
        Some(FORK + CHECKPOINT)
    );

    let wanted = BTreeSet::from([b"key".to_vec()]);
    let entries = BTreeSet::from([Entry::Main(Entry::of(b"key").into_owned())]);
    let budget = crate::store::tests::budget();
    let mut failures = Vec::new();
    for (name, history) in [("no checkpoint", &plain), ("checkpoint", &declared)] {
        let chain = history.store.chain();
        for offset in 1..=64 {
            let proof = match crate::proof::produce::point(
                &history.store,
                FORK + offset,
                None,
                &wanted,
                None,
            ) {
                Ok(proof) => proof,
                Err(error) => {
                    failures.push(format!("{name}: point {offset} not produced: {error}"));
                    continue;
                }
            };
            if proof.finality.len() > BOUND {
                failures.push(format!("{name}: point {offset} path of {}", proof.finality.len()));
            }
            match proof.verify(chain, &budget) {
                Ok(Either::Left(proven))
                    if proven.values() == &BTreeMap::from([(b"key".to_vec(), value(offset))]) => {}
                Ok(_) => failures.push(format!("{name}: point {offset} proves another value")),
                Err(error) => failures.push(format!("{name}: point {offset}: {error}")),
            }
        }
        for center in [13, 17, 24, 33, CHECKPOINT] {
            for offsets in [center..=center, center - 2..=center + 2] {
                let blocks = FORK + offsets.start()..=FORK + offsets.end();
                let proof = match crate::proof::produce::interval(
                    &history.store,
                    blocks.clone(),
                    &entries,
                    None,
                ) {
                    Ok(proof) => proof,
                    Err(error) => {
                        failures
                            .push(format!("{name}: interval {offsets:?} not produced: {error}"));
                        continue;
                    }
                };
                let Kind::Interval { merkle, blocks: _, entries: _, files: _ } = &proof.kind else {
                    panic!("interval proof")
                };
                if merkle.blocks().as_ref() != Some(&blocks) {
                    failures.push(format!(
                        "{name}: interval {offsets:?} commits to {:?}",
                        merkle.blocks()
                    ));
                }
                match proof.verify(chain, &budget) {
                    Ok(Either::Right(proven))
                        if proven
                            .blocks()
                            .iter()
                            .map(|at| at.header().number)
                            .eq(blocks.clone()) => {}
                    Ok(_) => {
                        failures.push(format!("{name}: interval {offsets:?} proves other blocks"))
                    }
                    Err(error) => failures.push(format!("{name}: interval {offsets:?}: {error}")),
                }
            }
        }
        let published = history.store.core().published.load_full();
        let read = &published.read;
        let whole = |limit| {
            crate::proof::produce::path(
                &history.store,
                read,
                crate::finality::HeaderTables {
                    blocks: &read.open_table(crate::block::BLOCKS).unwrap(),
                    published: &published.published,
                },
                FORK + 1..=FORK + 64,
                crate::store::resume(read).unwrap().committed.map(|head| head.number()),
                &mut std::sync::Arc::new(shukuzo_core::memory::Budget::try_new(limit).unwrap())
                    .charge(0)
                    .unwrap(),
            )
        };
        let bytes: usize = whole(crate::proof::VERIFY_BYTES)
            .unwrap()
            .iter()
            .map(|row| row.encoded.len() + row.proof.as_ref().map_or(0, Vec::len))
            .sum();
        assert!(
            matches!(whole(bytes / 2), Err(crate::StoreError::InsufficientMemory)),
            "{name}: a path longer than the budget is refused"
        );
    }
    assert_eq!(failures, Vec::<String>::new());
}

/// Records a single-entry snapshot of the fixture's authenticated state at the boundary.
fn snapshot_at(
    store: &std::sync::Arc<crate::Store>,
    entry: &Entry,
    block: u32,
    key: &[u8],
    value: Option<&[u8]>,
) -> file::Kind {
    let kind = file::Kind::Storage(file::Storage::Snapshot(entry.clone()));
    let rows: Vec<_> = value
        .map(|value| {
            file::raw::storage(key, block, Some(StorageBytes::hashed(value)), file::READ_BYTES)
                .unwrap()
        })
        .into_iter()
        .collect();
    let _ = crate::close::testing::record_rows(
        store,
        &kind,
        &file::Range::Snapshot(block),
        &rows,
        &crate::store::tests::budget(),
    )
    .unwrap()
    .unwrap();
    kind
}

#[test]
fn a_public_anchor_survives_the_head_becoming_historical() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), Some(1));
    let key = b"old public anchor";
    let entry = Entry::Main(Entry::of(key).into_owned());
    let mut head = retention::append(
        &chain,
        &store,
        &chain.headers[0],
        vec![(key.to_vec(), Some(vec![3; 40]))],
        Vec::new(),
    );
    head = retention::append(&chain, &store, &head, Vec::new(), Vec::new());
    assert_eq!(head.number, 31);
    let snapshot = snapshot_at(&store, &entry, 31, key, Some(&[3; 40]));
    for _ in 32..=63 {
        head = retention::append(&chain, &store, &head, Vec::new(), Vec::new());
    }
    let floor = head.clone();
    assert_eq!(floor.number, 63);
    let file = store.pin(&snapshot, 31).unwrap().file();
    assert_eq!(store.prune().unwrap(), Some(63));
    assert_eq!(store.core().facts().first_kept, 63);
    assert!(!crate::prune::tests::retirements(&store).contains_key(&(snapshot.clone(), 31)));
    assert!(matches!(
        store.changes(&snapshot, 31),
        Err(crate::StoreError::MissingHistory { block: 31 })
    ));
    let finalized = store.finalized(None).unwrap().unwrap();
    let request =
        crate::import::Requested { entries: BTreeSet::from([entry.clone()]), blocks: 31..=63 };
    let history = store.history(&finalized, &[request], None).unwrap();
    assert!(matches!(
        history.scan(&file::Kind::Storage(file::Storage::Changes(entry.clone())), 31..=31),
        Err(crate::StoreError::MissingHistory { block: 31 })
    ));
    let proof =
        crate::proof::produce::interval(&store, 63..=63, &BTreeSet::from([entry]), None).unwrap();
    let Kind::Interval { files, blocks: _, entries: _, merkle: _ } = &proof.kind else {
        panic!("expected interval proof");
    };
    assert!(files.contains(&file));
    assert!(proof.verify(store.chain(), &crate::store::tests::budget()).unwrap().is_right());

    head = retention::append(
        &chain,
        &store,
        &head,
        vec![(key.to_vec(), Some(vec![4; 40]))],
        Vec::new(),
    );
    for _ in 65..=95 {
        head = retention::append(&chain, &store, &head, Vec::new(), Vec::new());
    }
    assert_eq!(store.core().facts().first_kept, 63);
    assert!(store.core().facts().drained() > floor.number);
    assert_eq!(store.pin(&snapshot, 31).unwrap().file(), file);
    assert!(!crate::prune::tests::retirements(&store).contains_key(&(snapshot, 31)));
    assert_eq!(store.value(&head.hash(), key).unwrap(), Some(vec![4; 40]));
    assert_eq!(store.value(&floor.hash(), key).unwrap(), Some(vec![3; 40]));
}

#[test]
fn a_floor_snapshot_keeps_its_predecessor_private() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), Some(1));
    let key = b"private before deletion";
    let entry = Entry::Main(Entry::of(key).into_owned());
    let mut head = retention::append(
        &chain,
        &store,
        &chain.headers[0],
        vec![(key.to_vec(), Some(vec![3; 40]))],
        Vec::new(),
    );
    head = retention::append(&chain, &store, &head, Vec::new(), Vec::new());
    let snapshot = snapshot_at(&store, &entry, 31, key, Some(&[3; 40]));
    for _ in 32..=62 {
        head = retention::append(&chain, &store, &head, Vec::new(), Vec::new());
    }
    let child = retention::append(&chain, &store, &head, vec![(key.to_vec(), None)], Vec::new());
    let _ = snapshot_at(&store, &entry, 63, key, None);
    let file = store.pin(&snapshot, 31).unwrap().file();
    let replacement = store.pin(&snapshot, 63).unwrap().file();
    assert_ne!(file, replacement);
    assert_eq!(store.prune().unwrap(), Some(63));
    assert_eq!(
        crate::prune::tests::retirements(&store).get(&(snapshot.clone(), 31)),
        Some(&file.hash().0)
    );
    assert_eq!(store.value(&child.hash(), key).unwrap(), None);
    let replay = store.replay_parent(&child).unwrap().unwrap();
    assert_eq!(replay.storage(key).unwrap(), Some(vec![3; 40]));

    let published = store.core().published.load_full();
    let public = published.file_catalogue(crate::store::FileAccess::Public);
    let physical = published.file_catalogue(crate::store::FileAccess::Physical);
    let parent = head.number..=head.number;
    let names_predecessor_snapshot = |catalogue| {
        crate::proof::produce::chosen(catalogue, &published.published, &entry, &parent)
            .iter()
            .any(|(_, record)| record.file == file)
    };
    assert!(names_predecessor_snapshot(&physical));
    assert!(!names_predecessor_snapshot(&public));
    drop(published);

    let finalized = store.finalized(None).unwrap().unwrap();
    let request =
        crate::import::Requested { entries: BTreeSet::from([entry.clone()]), blocks: 63..=63 };
    let history = store.history(&finalized, &[request], None).unwrap();
    let (row, _) = history.point_row(
        &entry,
        63,
        key,
        crate::availability::Provenance::Reported,
        &mut shukuzo_core::memory::Charge::default(),
    );
    assert!(row.unwrap().is_none());

    let proof =
        crate::proof::produce::interval(&store, 63..=63, &BTreeSet::from([entry]), None).unwrap();
    let Kind::Interval { files, blocks: _, entries: _, merkle: _ } = &proof.kind else {
        panic!("expected interval proof");
    };
    assert!(!files.contains(&file));
    assert!(files.contains(&replacement));
    assert!(proof.verify(store.chain(), &crate::store::tests::budget()).unwrap().is_right());
}

#[test]
fn interval_proof_accepts_code_prerequisite_before_floor_snapshot() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), Some(1));
    let code = Entry::Main(Entry::of(sp_core::storage::well_known_keys::CODE).into_owned());
    let mut head = chain.headers[0].clone();
    for _ in 30..=63 {
        head = retention::append(&chain, &store, &head, Vec::new(), Vec::new());
    }
    assert_eq!(head.number, 63);
    let bytes = store.value(&head.hash(), sp_core::storage::well_known_keys::CODE).unwrap();
    let _ =
        snapshot_at(&store, &code, 63, sp_core::storage::well_known_keys::CODE, bytes.as_deref());
    assert_eq!(store.prune().unwrap(), Some(63));
    let proof = crate::proof::produce::interval(
        &store,
        63..=63,
        &BTreeSet::from([Entry::Extrinsics]),
        None,
    )
    .unwrap();
    assert!(proof.verify(store.chain(), &crate::store::tests::budget()).unwrap().is_right());
}

/// A state proof's finality path ends at a justified block at or above the proven one: a store
/// whose finalized head carries no justification refuses to prove that head, and proves the
/// justified block below it.
#[test]
fn a_proof_of_an_unjustified_head_refuses() {
    let mut history = History::new(32, Vec::new());
    let _ = history.commit(Vec::new(), Vec::new());
    let store = &history.store;
    let justified = store.info().finalized_number;
    let head = store.header(store.info().finalized_hash).unwrap().unwrap();
    let child = shukuzo_test_support::history::child(&head, head.state_root);
    let mut operation = store.begin_operation().unwrap();
    store.begin_state_operation(&mut operation, head.hash()).unwrap();
    operation.update_storage(Vec::new(), Vec::new()).unwrap();
    operation
        .set_block_data(child.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();
    store.close_all().unwrap();
    let keys = BTreeSet::from([sp_core::storage::well_known_keys::CODE.to_vec()]);
    let refused = crate::proof::produce::point(store, child.number, None, &keys, None)
        .expect_err("a proof whose finality path ends at an unjustified block");
    assert!(
        matches!(refused, crate::StoreError::UnknownJustification { block } if block == child.number),
        "{refused:?}"
    );
    assert_eq!(
        refused.kind(),
        crate::ErrorKind::Unavailable,
        "the node holds no justification for the block yet"
    );
    let _ = crate::proof::produce::point(store, justified, None, &keys, None)
        .unwrap()
        .verify(store.chain(), &crate::store::tests::budget())
        .unwrap();
}
