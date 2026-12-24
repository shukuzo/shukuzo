use std::collections::BTreeMap;
use std::sync::Arc;

use parity_scale_codec::Encode;
use sc_client_api::backend::NewBlockState;
use shukuzo_core::block::Header;
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_test_support::spec;
use shukuzo_test_utils::directory::{self, Scratch};
use sp_runtime::OpaqueExtrinsic;
use sp_storage::StateVersion;

use crate::chain::tests::chain;
use crate::finality::Finalized;
use crate::import::{Direction, HeaderProof};
use crate::pruning::Pruning;
use crate::{ErrorKind, Store, StoreError};

fn setup(end: u32) -> (Scratch, Arc<Store>, Finalized) {
    let genesis = chain(&[spec::small_genesis()]).genesis().clone();
    let mut header = genesis.clone();
    let headers = (1..=end)
        .map(|number| {
            header.parent_hash = header.hash();
            header.number = number;
            header.clone()
        })
        .collect::<Vec<_>>();
    let forks = [spec::fork(0, (header.hash(), end))];
    let chain = chain(&forks);
    let finalized =
        chain.authority_set().advance(core::slice::from_ref(&header), None).unwrap().unwrap();
    let directory = directory::scratch();
    let store = crate::testing::open(
        directory.path(),
        chain,
        Some(Pruning::default()),
        crate::sync::testing::observed,
    );
    let write = store.core().db.begin_write().unwrap();
    for header in &headers {
        let _ = write
            .open_table(crate::block::BLOCKS)
            .unwrap()
            .insert(
                crate::block::Key { number: header.number, hash: header.hash().0 },
                crate::block::Row {
                    header: header.encode().as_slice(),
                    body: None,
                    proofs: None,
                    revision: 0,
                },
            )
            .unwrap();
    }
    let _ =
        write.open_table(crate::store::RESUME).unwrap().insert(0, (end, header.hash().0)).unwrap();
    write.commit().unwrap();
    let mut published = store.core().facts();
    published.committed = Some(crate::store::CommittedHead::new(end, &header.hash()));
    store.core().install(store.core().opened(published).unwrap());
    (directory, store, finalized)
}

#[test]
fn captured_headers_decode_after_releasing_catalogue() {
    let (_directory, store, head) = setup(1);
    let _ = block_file(&store, 1..=1, None);
    let admissions = Arc::new(core::sync::atomic::AtomicUsize::new(0));
    let seen = Arc::clone(&admissions);
    let observed = Arc::clone(&store);
    let charge = crate::tests::observed_charge(move |_| {
        assert!(
            observed.core().files.try_write().is_some(),
            "header decode holds the catalogue lock"
        );
        let _ = seen.fetch_add(1, core::sync::atomic::Ordering::Relaxed);
        true
    });
    let captured = store.blocks(&head, 1..=1, charge.budget()).unwrap();
    let captures = admissions.load(core::sync::atomic::Ordering::Relaxed);
    let (crate::finality::Row { header, proof: _, encoded: _ }, held) = captured
        .headers(1..=1, Direction::Forward, HeaderProof::Held, None)
        .next()
        .unwrap()
        .unwrap();
    assert_eq!(&header, head.header());
    assert!(admissions.load(core::sync::atomic::Ordering::Relaxed) > captures);
    assert!(held.budget().is_none() && held.bytes() > 0, "the row's bytes come to the caller");
}

#[test]
fn captured_headers_keep_their_original_identity() {
    let (_directory, store, head) = setup(1);
    let header = head.header().clone();
    let captured = store.blocks(&head, 0..=1, None).unwrap();
    let mut reverse = captured.headers(0..=1, Direction::Reverse, HeaderProof::Held, None);
    let (row, held) = reverse.next().unwrap().unwrap();
    assert_eq!((row.header.number, held.bytes() > 0), (1, true));
    let (row, held) = reverse.next().unwrap().unwrap();
    assert_eq!((row.header.number, held.bytes() > 0), (0, true));
    assert!(reverse.next().is_none());
    let mut different = header.clone();
    different.state_root = sp_core::H256::repeat_byte(9);
    let write = store.core().db.begin_write().unwrap();
    let _ = write
        .open_table(crate::block::BLOCKS)
        .unwrap()
        .insert(
            crate::block::Key { number: 1, hash: header.hash().0 },
            crate::block::Row {
                header: different.encode().as_slice(),
                body: None,
                proofs: None,
                revision: 0,
            },
        )
        .unwrap();
    store.commit_unfinalized(write).unwrap();
    let (old, _) = captured
        .headers(captured.blocks(), Direction::Reverse, HeaderProof::Held, None)
        .next()
        .unwrap()
        .unwrap();
    assert_eq!(old.header, header);
    let error = store.blocks(&head, 1..=1, None).err().unwrap();
    assert!(matches!(error, StoreError::RecordMismatch), "{error}");
    let write = store.core().db.begin_write().unwrap();
    let _ = write
        .open_table(crate::block::BLOCKS)
        .unwrap()
        .remove(crate::block::Key { number: 1, hash: header.hash().0 })
        .unwrap();
    store.commit_unfinalized(write).unwrap();
    let error = store.blocks(&head, 1..=1, None).err().unwrap();
    assert!(matches!(error, StoreError::MissingHeader { block: 1 }), "{error}");
}

#[test]
fn captured_bodies_survive_replacement_of_open_rows() {
    let budget = Arc::new(Budget::try_new(32 << 20).unwrap());
    let mut charge = budget.charge(0).unwrap();
    let (_directory, store, head) = setup(1);
    let header = head.header().clone();
    let put = |header: &Header, body: Option<&[u8]>| {
        let write = store.core().db.begin_write().unwrap();
        let decoded = body.map(|body| {
            let (version, extrinsics) =
                shukuzo_core::scale::decode_all::<(StateVersion, Vec<OpaqueExtrinsic>)>(body)
                    .unwrap();
            (version, extrinsics.encode())
        });
        {
            let mut blocks = write.open_table(crate::block::BLOCKS).unwrap();
            let mut bodies = write.open_table(crate::block::BODIES).unwrap();
            crate::block::remove(
                &mut blocks,
                &mut bodies,
                &crate::block::Key { number: 1, hash: head.hash().0 },
            )
            .unwrap();
            crate::block::insert(
                &mut blocks,
                &mut bodies,
                &head.hash(),
                header,
                decoded.as_ref().map(|(version, body)| (*version, body.as_slice())).as_ref(),
                [],
                0,
            )
            .unwrap();
        }
        store.commit_unfinalized(write).unwrap();
    };
    let body = vec![OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&vec![4, 1, 2, 3])).unwrap()];
    let encoded = (1_u8, &body).encode();
    put(&header, Some(&encoded));
    let captured = store.blocks(&head, 1..=1, None).unwrap();
    let expected = BTreeMap::from([(1, body.iter().map(Encode::encode).collect::<Vec<_>>())]);
    assert_eq!(captured.bodies(captured.blocks(), &mut charge).unwrap(), expected);
    for direction in [Direction::Forward, Direction::Reverse] {
        let (covered, bodies) = captured
            .bodies_batch(
                1..=1,
                direction,
                core::num::NonZeroUsize::new(1).unwrap(),
                core::num::NonZeroUsize::new(1).unwrap(),
                &mut charge,
                None,
                None,
            )
            .unwrap()
            .unwrap();
        assert_eq!(covered, 1..=1);
        assert_eq!(bodies, expected);
    }
    let mut different = header.clone();
    different.state_root = sp_core::H256::repeat_byte(9);
    put(&different, Some(&encoded));
    let error = store.blocks(&head, 1..=1, None).err().unwrap();
    assert!(matches!(error, StoreError::RecordMismatch), "{error}");
    put(&header, Some(&[1, 0]));
    assert_eq!(
        store.blocks(&head, 1..=1, None).unwrap().bodies(1..=1, &mut charge).unwrap(),
        BTreeMap::from([(1, Vec::new())])
    );
    put(&header, None);
    assert!(
        store.blocks(&head, 1..=1, None).unwrap().bodies(1..=1, &mut charge).unwrap().is_empty()
    );
    assert_eq!(captured.bodies(1..=1, &mut charge).unwrap(), expected);
}

#[test]
fn body_batches_stop_before_the_following_open_body() {
    let directory = directory::scratch();
    let store = crate::close::tests::open(directory.path());
    crate::close::tests::seed(&store);
    let head = store.finalized(None).unwrap().unwrap();
    let captured = store.blocks(&head, 29..=31, None).unwrap();
    let expected = captured.bodies(captured.blocks(), &mut Charge::default()).unwrap();
    for direction in [Direction::Forward, Direction::Reverse] {
        let number = if direction == Direction::Reverse { 31 } else { 29 };
        for (max_blocks, max_bytes) in [(1, usize::MAX), (usize::MAX, 1)] {
            let (covered, body) = captured
                .bodies_batch(
                    29..=31,
                    direction,
                    core::num::NonZeroUsize::new(max_blocks).unwrap(),
                    core::num::NonZeroUsize::new(max_bytes).unwrap(),
                    &mut Charge::default(),
                    None,
                    None,
                )
                .unwrap()
                .unwrap();
            assert_eq!(covered, number..=number);
            assert_eq!(body, BTreeMap::from([(number, expected[&number].clone())]));
        }
    }
}

#[test]
fn body_batch_reads_bodies_in_either_order() {
    let directory = directory::scratch();
    let store = crate::close::tests::open(directory.path());
    crate::close::tests::seed(&store);
    let head = store.finalized(None).unwrap().unwrap();
    let captured = store.blocks(&head, 29..=31, None).unwrap();
    let expected = BTreeMap::from([
        (29, vec![vec![0x10, 29, 0, 0, 0]]),
        (30, vec![vec![0x10, 30, 0, 0, 0]]),
        (31, vec![vec![0x10, 31, 0, 0, 0]]),
    ]);
    assert_eq!(captured.bodies(captured.blocks(), &mut Charge::default()).unwrap(), expected);
    for direction in [Direction::Forward, Direction::Reverse] {
        let reverse = direction == Direction::Reverse;
        let (range, bodies) = captured
            .bodies_batch(
                captured.blocks(),
                direction,
                core::num::NonZeroUsize::new(3).unwrap(),
                core::num::NonZeroUsize::new(usize::MAX).unwrap(),
                &mut Charge::default(),
                None,
                None,
            )
            .unwrap()
            .unwrap();
        assert_eq!(range, captured.blocks());
        assert_eq!(bodies, expected);
        for (max_blocks, max_bytes) in [(1, usize::MAX), (usize::MAX, 1)] {
            let max_blocks = core::num::NonZeroUsize::new(max_blocks).unwrap();
            let max_bytes = core::num::NonZeroUsize::new(max_bytes).unwrap();
            let mut remaining = captured.blocks();
            for number in if reverse { [31, 30, 29] } else { [29, 30, 31] } {
                let (covered, body) = captured
                    .bodies_batch(
                        remaining,
                        direction,
                        max_blocks,
                        max_bytes,
                        &mut Charge::default(),
                        None,
                        None,
                    )
                    .unwrap()
                    .unwrap();
                assert_eq!(covered, number..=number);
                assert_eq!(body, BTreeMap::from([(number, expected[&number].clone())]));
                remaining = if reverse { 29..=number - 1 } else { number + 1..=31 };
            }
            assert!(
                captured
                    .bodies_batch(
                        remaining,
                        direction,
                        max_blocks,
                        max_bytes,
                        &mut Charge::default(),
                        None,
                        None,
                    )
                    .unwrap()
                    .is_none()
            );
        }
    }
}

#[test]
fn body_output_admission_refusals_preserve_their_cause() {
    let chain = crate::store::tests::Signed::new();
    let directory = directory::scratch();
    let store = chain.open(directory.path(), None);
    let body = vec![OpaqueExtrinsic::from_bytes(&vec![7_u8; 17].encode()).unwrap()];
    let expected = body.iter().map(Encode::encode).collect::<Vec<_>>();
    let (header, changes) = chain.child(&store, &chain.headers[0], (b"key", vec![1; 4]), &body);
    crate::store::tests::import(&store, &header, changes, body, NewBlockState::Best).unwrap();
    crate::store::backend::tests::finalize(&store, &[&header], chain.justify(&header), Vec::new())
        .unwrap();
    crate::store::tests::freeze(&store);
    crate::store::drain::tests::drain_frozen(&store);
    let head = store.finalized(None).unwrap().unwrap();
    let number = header.number;
    let tree = crate::availability::tree_bytes::<(u32, Vec<Vec<u8>>)>(1).unwrap();
    let container = size_of::<Vec<u8>>();
    let payload = expected[0].len();
    let budget = Arc::new(Budget::try_new(64 << 20).unwrap());
    for native in [false, true] {
        if native {
            crate::close::gap::bodies(&store, number..=number).unwrap();
        }
        assert_eq!(
            store
                .core()
                .published
                .load_full()
                .read
                .open_table(crate::block::BODIES)
                .unwrap()
                .get(crate::block::Key { number, hash: header.hash().0 })
                .unwrap()
                .is_none(),
            native
        );
        let captured = store.blocks(&head, number..=number, Some(&budget)).unwrap();
        let reservations = [tree + container, payload];
        let before = crate::store::tests::finalization::snapshot(&store);
        let remaining = budget.remaining();
        for refused in 0..reservations.len() {
            let calls = Arc::new(parking_lot::Mutex::new(Vec::new()));
            let observed = Arc::clone(&calls);
            let mut charge = crate::tests::observed_charge(move |bytes| {
                let mut calls = observed.lock();
                calls.push(bytes);
                calls.len() != refused + 1
            });
            let error = captured.bodies(number..=number, &mut charge).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Exhausted, "{error}");
            assert_eq!(*calls.lock(), reservations[..=refused]);
            assert_eq!(budget.remaining(), remaining);
            assert_eq!(crate::store::tests::finalization::snapshot(&store), before);
        }
        let calls = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let observed = Arc::clone(&calls);
        let mut charge = crate::tests::observed_charge(move |bytes| {
            observed.lock().push(bytes);
            true
        });
        let admitted = captured.bodies(number..=number, &mut charge).unwrap();
        assert_eq!(admitted, BTreeMap::from([(number, expected.clone())]));
        assert_eq!(*calls.lock(), reservations);
        assert_eq!(budget.remaining(), remaining);
        assert_eq!(crate::store::tests::finalization::snapshot(&store), before);
        drop(captured);
        assert_eq!(budget.remaining(), budget.limit());
    }
}

fn native_headers(missing: Option<u32>) -> (Scratch, Arc<Store>, Finalized, usize) {
    let (directory, store, head) = setup(4);
    let bytes = block_file(&store, 1..=4, missing);
    (directory, store, head, bytes)
}

/// Closes the rows of `blocks` but `missing` into one Block file of `store`'s catalogue and
/// returns the capacity of its first row.
fn block_file(
    store: &Arc<Store>,
    blocks: core::ops::RangeInclusive<u32>,
    missing: Option<u32>,
) -> usize {
    let published = store.core().published.load_full();
    let table = published.read.open_table(crate::block::BLOCKS).unwrap();
    let mut rows = Vec::new();
    for number in blocks.clone() {
        if missing == Some(number) {
            continue;
        }
        let (_, row) = crate::block::at(&table, number, Some(*blocks.end())).unwrap().unwrap();
        rows.push(
            crate::file::raw::block(number, row.value().header, None, crate::file::READ_BYTES)
                .unwrap(),
        );
    }
    let bytes = rows[0].capacity();
    let kind = crate::file::Kind::Chain(crate::file::Chain::Block);
    let mut output = tempfile::NamedTempFile::new_in(&store.core().shared.directory).unwrap();
    let file = crate::file::write_test(
        output.as_file_mut(),
        store.pending().unwrap().path(),
        store.chain(),
        &kind,
        &crate::file::Range::Changes(blocks.clone()),
        &rows,
        32 << 20,
    )
    .unwrap();
    let _ = output.persist(store.core().shared.directory.join(file.name())).unwrap();
    let record = crate::file::tests::record(store, file, &kind, *blocks.start());
    let mut next = published.published.clone();
    let write = store.core().db.begin_write().unwrap();
    let _ = crate::store::tests::advance(&write, crate::store::FILES)
        .unwrap()
        .insert((kind.clone(), *blocks.start()), &record)
        .unwrap();
    next.insert(store.core(), &(kind, *blocks.start()), &record).unwrap();
    drop((table, published));
    store.commit_flushed(write, next).unwrap();
    bytes
}

/// Walks over genesis, closed headers in two Block files and open rows after them hold each
/// file they cross once, in either direction and split in two, yield the rows and charges
/// one-block reads give, and report each step's reads once: every walk reads what the others
/// read.
#[test]
fn header_walks_hold_each_block_file_they_cross() {
    let walked = |walks: &[(core::ops::RangeInclusive<u32>, Direction)]| {
        let (_directory, store, head) = setup(10);
        for blocks in [1..=4, 5..=8] {
            let _ = block_file(&store, blocks, None);
        }
        let captured = store.blocks(&head, 0..=10, None).unwrap();
        let mut reads = crate::file::Reads::default();
        let mut rows = Vec::new();
        for (blocks, direction) in walks {
            let walk =
                captured.headers(blocks.clone(), *direction, HeaderProof::Held, Some(&mut reads));
            rows.extend(walk.map(Result::unwrap));
        }
        for (row, held) in &rows {
            let number = row.header.number;
            let (exact, alone) = captured
                .headers(number..=number, Direction::Forward, HeaderProof::Held, None)
                .next()
                .unwrap()
                .unwrap();
            assert_eq!((row, held.bytes()), (&exact, alone.bytes()), "block {number}");
        }
        let numbers: Vec<u32> = rows.iter().map(|(row, _)| row.header.number).collect();
        let reads = [
            reads.span_requests,
            reads.requested_bytes,
            reads.unit_decodes,
            reads.cache_hits,
            reads.logical_decodes,
        ];
        (numbers, reads)
    };
    let (numbers, forward) = walked(&[(0..=10, Direction::Forward)]);
    assert_eq!(numbers, (0..=10).collect::<Vec<_>>());
    assert_eq!(forward[4], 8, "one row decoded per closed header");
    let (numbers, reverse) = walked(&[(0..=10, Direction::Reverse)]);
    assert_eq!((numbers, reverse), ((0..=10).rev().collect(), forward));
    let (numbers, split) = walked(&[(0..=4, Direction::Forward), (5..=10, Direction::Forward)]);
    assert_eq!((numbers, split), ((0..=10).collect(), forward));
}

#[test]
fn native_headers_materialize_only_the_requested_candidate() {
    let (_directory, store, head, bytes) = native_headers(None);
    let captured = store.blocks(&head, 1..=4, None).unwrap();
    let (rows, allocations) = crate::tests::allocations_of(bytes, || {
        captured
            .headers(4..=4, Direction::Forward, HeaderProof::Held, None)
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    });
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0.header, *head.header());
    assert_eq!(allocations, 1, "one native candidate buffer for the requested header");
    let rows = captured
        .headers(1..=4, Direction::Forward, HeaderProof::Held, None)
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(rows.iter().map(|(row, _)| row.header.number).collect::<Vec<_>>(), [1, 2, 3, 4]);
    // A row's bytes, its payload buffer among them, come with it for the caller to admit.
    for (row, held) in &rows {
        assert!(held.budget().is_none() && held.bytes() >= row.encoded.capacity());
    }
    // A budget without room for the file reader's workspace refuses it before it is allocated.
    let budget = Arc::new(Budget::try_new(64 << 20).unwrap());
    let bounded = store.blocks(&head, 1..=4, Some(&budget)).unwrap();
    let published = store.core().published.load_full();
    let held = crate::finality::file_source(
        &store.chain().genesis_hash(),
        &published.published.catalogue,
        4,
    );
    let pin = held.unwrap();
    let (region, _) = pin.region().unwrap();
    let workspace = pin.region_bytes(&region).unwrap();
    let hold = budget.charge(budget.remaining() - (workspace - 1)).unwrap();
    let mut reads = crate::file::Reads::default();
    let (read, allocations) = crate::tests::allocations_of(bytes, || {
        bounded.headers(4..=4, Direction::Forward, HeaderProof::Held, Some(&mut reads)).next()
    });
    assert!(matches!(read, Some(Err(StoreError::InsufficientMemory))));
    assert_eq!(reads.span_requests, 0, "a refused reader reads no page");
    assert_eq!(allocations, 0, "a refused reader materializes no candidate");
    assert_eq!(budget.remaining(), workspace - 1);
    drop(hold);
    let (permitted, _) = bounded
        .headers(4..=4, Direction::Forward, HeaderProof::Held, None)
        .next()
        .unwrap()
        .unwrap();
    assert_eq!(permitted.header, *head.header());
    let (_directory, store, head, bytes) = native_headers(Some(3));
    let captured = store.blocks(&head, 1..=4, None).unwrap();
    let (error, allocations) = crate::tests::allocations_of(bytes, || {
        captured
            .headers(3..=3, Direction::Forward, HeaderProof::Held, None)
            .next()
            .unwrap()
            .unwrap_err()
    });
    // A file that covers the block but lacks its row is a broken path, not a missing record.
    assert!(matches!(error, StoreError::InvalidHeaderPath), "{error:?}");
    assert_eq!(
        allocations, 0,
        "a missing covered header has no candidate buffer and no table fallback"
    );
}

#[test]
fn genesis_and_head_headers_charge_encoded_bytes_once() {
    let (_directory, store, head, _) = native_headers(None);
    let captured = store.blocks(&head, 0..=4, None).unwrap();
    let (genesis, genesis_charge) = captured
        .headers(0..=0, Direction::Forward, HeaderProof::Omit, None)
        .next()
        .unwrap()
        .unwrap();
    assert_eq!(genesis_charge.bytes(), genesis.encoded.len());

    let (earlier, earlier_charge) = captured
        .headers(3..=3, Direction::Forward, HeaderProof::Omit, None)
        .next()
        .unwrap()
        .unwrap();
    let (at_head, head_charge) = captured
        .headers(4..=4, Direction::Forward, HeaderProof::Omit, None)
        .next()
        .unwrap()
        .unwrap();
    assert_eq!(at_head.encoded.len(), earlier.encoded.len());
    assert_eq!(head_charge.bytes(), earlier_charge.bytes());
}
