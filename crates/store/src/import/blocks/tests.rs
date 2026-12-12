use crate::block::BLOCKS;
use crate::chain::Request;
use crate::chain::tests::chain;
use crate::finality::Finalized;
use crate::import::{Direction, HeaderProof};
use crate::pruning::Pruning;
use crate::store::RESUME;
use crate::{ErrorKind, Store, StoreError};
use parity_scale_codec::Encode;
use rayon::ThreadPoolBuilder;
use scale_info::TypeDefPrimitive;
use serde_json::json;
use shukuzo_core::block::Header;
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_core::merkle::{Entry, StorageBytes};
use shukuzo_test_support::spec;
use shukuzo_test_utils::directory::{Scratch, scratch};
use sp_storage::StateVersion;

use sp_core::H256;
use sp_runtime::OpaqueExtrinsic;
use sp_runtime::traits::BlakeTwo256;
use std::collections::BTreeMap;
use std::sync::Arc;
use trie_db::node::Value;
use trie_db::{NibbleSlice, NodeCodec as _};

fn setup(timestamp: Option<H256>, end: u32) -> (Scratch, Arc<Store>, Finalized) {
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
    let chain = if let Some(key) = timestamp {
        let mut document: serde_json::Value = serde_json::from_slice(&spec::small(&forks)).unwrap();
        document["shukuzo"]["timestamp"] = json!([key, TypeDefPrimitive::U64]);
        Request::new(
            &serde_json::to_vec(&document).unwrap(),
            &shukuzo_test_support::runtime::executor(),
            core::num::NonZeroU32::new(32),
            None,
        )
        .unwrap()
        .0
    } else {
        chain
    };
    let finalized =
        chain.authority_set().advance(core::slice::from_ref(&header), None).unwrap().unwrap();
    let directory = scratch();
    let store = Store::open(
        directory.path(),
        chain,
        Vec::new(),
        Some(Pruning::default()),
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: crate::Pools {
                state: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                closing: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                effects: crate::sync::testing::observed,
            },
            budgets: crate::Budgets { cache_bytes: 64 << 20 },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    let write = store.core().db.begin_write().unwrap();
    for header in &headers {
        let _ = write
            .open_table(BLOCKS)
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
    let _ = write.open_table(RESUME).unwrap().insert(0, (end, header.hash().0)).unwrap();
    write.commit().unwrap();
    let mut published = store.core().facts();
    published.committed = Some(crate::store::CommittedHead::new(end, &header.hash()));
    store.core().install(store.core().opened(published).unwrap());
    (directory, store, finalized)
}

#[test]
fn captured_headers_decode_after_releasing_catalogue() {
    let (_directory, store, head) = setup(None, 1);
    let captured = store.blocks(&head, 1..=1, None).unwrap();
    let admissions = Arc::new(core::sync::atomic::AtomicUsize::new(0));
    let seen = Arc::clone(&admissions);
    let mut charge = crate::tests::observed_charge(move |_| {
        assert!(store.core().files.try_write().is_some(), "header decode holds the catalogue lock");
        let _ = seen.fetch_add(1, core::sync::atomic::Ordering::Relaxed);
        true
    });
    let crate::finality::Row { header, .. } =
        captured.headers(1..=1, Direction::Forward, &mut charge, None).next().unwrap().unwrap();
    assert_eq!(&header, head.header());
    assert!(admissions.load(core::sync::atomic::Ordering::Relaxed) > 0);
}

#[test]
fn captured_headers_keep_their_original_identity() {
    let budget = Arc::new(Budget::new(32 << 20).unwrap());
    let mut charge = budget.charge(0).unwrap();
    let (_directory, store, head) = setup(None, 1);
    let header = head.header().clone();
    let captured = store.blocks(&head, 0..=1, None).unwrap();
    let before = budget.remaining();
    let mut reverse = captured.headers(0..=1, Direction::Reverse, &mut charge, None);
    assert_eq!(budget.remaining(), before);
    assert_eq!(reverse.next().unwrap().unwrap().header.number, 1);
    let first = budget.remaining();
    assert!(first < before);
    assert_eq!(reverse.next().unwrap().unwrap().header.number, 0);
    assert!(budget.remaining() < first);
    assert!(reverse.next().is_none());
    let mut different = header.clone();
    different.state_root = H256::repeat_byte(9);
    let write = store.core().db.begin_write().unwrap();
    let _ = write
        .open_table(BLOCKS)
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
    let old = captured
        .headers(captured.blocks(), Direction::Reverse, &mut charge, None)
        .next()
        .unwrap()
        .unwrap();
    assert_eq!(old.header, header);
    let error = store.blocks(&head, 1..=1, None).err().unwrap();
    assert!(matches!(error, StoreError::RecordMismatch), "{error}");
    let write = store.core().db.begin_write().unwrap();
    let _ = write
        .open_table(BLOCKS)
        .unwrap()
        .remove(crate::block::Key { number: 1, hash: header.hash().0 })
        .unwrap();
    store.commit_unfinalized(write).unwrap();
    let error = store.blocks(&head, 1..=1, None).err().unwrap();
    assert!(matches!(error, StoreError::MissingHeader { block: 1 }), "{error}");
}

#[test]
fn captured_bodies_survive_replacement_of_open_rows() {
    let budget = Arc::new(Budget::new(32 << 20).unwrap());
    let mut charge = budget.charge(0).unwrap();
    let (_directory, store, head) = setup(None, 1);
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
            let mut blocks = write.open_table(BLOCKS).unwrap();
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
            )
            .unwrap()
            .unwrap();
        assert_eq!(covered, 1..=1);
        assert_eq!(bodies, expected);
    }
    let mut different = header.clone();
    different.state_root = H256::repeat_byte(9);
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
fn captured_timestamps_keep_their_flat_merkle_rows() {
    let budget = Arc::new(Budget::new(32 << 20).unwrap());
    let mut charge = budget.charge(0).unwrap();
    let key = H256::repeat_byte(7);
    let (_directory, store, head) = setup(Some(key), 1);
    let header = head.header().clone();
    let encoded = 5_u64.encode();
    let node = sp_trie::NodeCodec::<BlakeTwo256>::leaf_node(
        NibbleSlice::new(key.as_bytes()).right_iter(),
        64,
        Value::Inline(&encoded),
    );
    let put = |key: &[u8], value: Option<StorageBytes<&[u8]>>| {
        let write = store.core().db.begin_write().unwrap();
        let _ = write
            .open_table(RESUME)
            .unwrap()
            .insert(0, (1, header.hash().to_fixed_bytes()))
            .unwrap();
        write.commit().unwrap();
        let mut published = store.core().facts();
        published.drained_merkle = shukuzo_core::merkle::MerkleValues::new(
            value
                .into_iter()
                .map(|value| shukuzo_core::merkle::Row {
                    entry: Entry::of(key).into_owned(),
                    value: value.into_owned(),
                })
                .collect(),
        )
        .unwrap();
        published.held = crate::state::held::tests::over(1);
        published.committed = Some(crate::store::CommittedHead::new(1, &header.hash()));
        store.core().install(store.core().opened(published).unwrap());
    };
    put(key.as_bytes(), Some(StorageBytes::inline(&node)));
    let captured = store.blocks(&head, 0..=1, None).unwrap();
    let expected = vec![(0..=0, None), (1..=1, Some(StorageBytes::inline(encoded.clone())))];
    assert_eq!(
        captured.timestamp_values(key.as_fixed_bytes(), captured.blocks(), &mut charge).unwrap(),
        expected
    );
    put(key.as_bytes(), None);
    assert_eq!(
        captured.timestamp_values(key.as_fixed_bytes(), captured.blocks(), &mut charge).unwrap(),
        expected
    );
    assert!(
        store
            .blocks(&head, 0..=1, None)
            .unwrap()
            .timestamp_values(key.as_fixed_bytes(), 0..=1, &mut charge)
            .unwrap()
            .iter()
            .all(|(_, value)| value.is_none())
    );

    let mut different = header.clone();
    different.state_root = H256::repeat_byte(9);
    let write = store.core().db.begin_write().unwrap();
    let _ = write
        .open_table(BLOCKS)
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
    let error = store.blocks(&head, 0..=1, None).err().unwrap();
    assert!(matches!(error, StoreError::RecordMismatch), "{error}");
}

#[test]
fn timestamps_keep_canonical_parent_values_and_apply_suffix_deltas() {
    let key = [0x10; 32];
    let neighbor = [0x20; 32];
    let one = 1u64.encode();
    let two = 2u64.encode();
    let hash = [9; 32];
    let leaf = |key: &[u8], depth, value| {
        let partial = NibbleSlice::new_offset(key, depth);
        sp_trie::NodeCodec::<BlakeTwo256>::leaf_node(partial.right_iter(), partial.len(), value)
    };
    let rows = BTreeMap::from([
        (
            1,
            BTreeMap::from([
                (key.to_vec(), Some(StorageBytes::inline(leaf(&key, 1, Value::Inline(&one))))),
                (
                    neighbor.to_vec(),
                    Some(StorageBytes::inline(leaf(&neighbor, 1, Value::Inline(&one)))),
                ),
            ]),
        ),
        (2, BTreeMap::from([(neighbor.to_vec(), None)])),
        (
            3,
            BTreeMap::from([(
                key.to_vec(),
                Some(StorageBytes::inline(leaf(&key, 64, Value::Inline(&two)))),
            )]),
        ),
        (4, BTreeMap::from([(key.to_vec(), None)])),
        (
            5,
            BTreeMap::from([(
                key.to_vec(),
                Some(StorageBytes::inline(leaf(&key, 64, Value::Node(&hash)))),
            )]),
        ),
    ]);
    let mut output = BTreeMap::new();
    crate::import::blocks::fold_timestamps(rows, &key, &mut output, &mut Charge::default())
        .unwrap();
    assert_eq!(
        output,
        BTreeMap::from([
            (1, Some(StorageBytes::inline(one.clone()))),
            (2, Some(StorageBytes::inline(one))),
            (3, Some(StorageBytes::inline(two))),
            (4, None),
            (5, Some(StorageBytes::hashed(hash.to_vec()))),
        ])
    );
}

#[test]
fn kept_timestamps_fit_without_materializing_unrelated_merkle_rows() {
    let key = H256::repeat_byte(0x17);
    let (_directory, store, head) = setup(Some(key), 4);
    let mut publication = store.core().facts();
    publication.held = crate::state::held::tests::over(4);
    publication.complete = Some(1);
    store.core().install(store.core().opened(publication).unwrap());

    let leaf = |node_key: &[u8], depth, value: u64| {
        let partial = NibbleSlice::new_offset(node_key, depth);
        sp_trie::NodeCodec::<BlakeTwo256>::leaf_node(
            partial.right_iter(),
            partial.len(),
            Value::Inline(&value.encode()),
        )
    };
    let row = |row_key: &[u8], block, node: Option<&[u8]>| {
        crate::file::raw::storage(
            row_key,
            block,
            node.map(StorageBytes::inline),
            crate::file::READ_BYTES,
        )
        .unwrap()
    };
    let mut rows = Vec::new();
    for number in 0..8192_u16 {
        let mut unrelated = [0x16; 32];
        let [high, low] = number.to_be_bytes();
        unrelated[1] = high;
        unrelated[2] = low;
        rows.push(row(&unrelated, 1, Some(&leaf(&unrelated, 6, u64::from(number)))));
    }
    rows.push(row(key.as_bytes(), 1, Some(&leaf(key.as_bytes(), 2, 10))));
    rows.push(row(key.as_bytes(), 3, Some(&leaf(key.as_bytes(), 64, 20))));
    rows.push(row(&[0x20; 32], 1, Some(&leaf(&[0x20; 32], 1, 30))));
    crate::close::tests::snapshot(
        &store,
        crate::file::Kind::Chain(crate::file::Chain::Merkle),
        crate::file::Range::Changes(2..=4),
        rows,
    );

    let budget = Arc::new(Budget::new(4 << 20).unwrap());
    let captured = store.blocks(&head, 2..=3, Some(&budget)).unwrap();
    let mut charge = budget.charge(0).unwrap();
    assert_eq!(
        captured.timestamp_values(key.as_fixed_bytes(), 2..=3, &mut charge).unwrap(),
        vec![
            (2..=2, Some(StorageBytes::inline(10_u64.encode()))),
            (3..=3, Some(StorageBytes::inline(20_u64.encode()))),
        ]
    );
}

#[test]
fn body_batches_stop_before_the_following_open_body() {
    let directory = scratch();
    let store = crate::close::tests::open(directory.path(), &[spec::small_genesis()]);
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
    let directory = scratch();
    let store = crate::close::tests::open(directory.path(), &[spec::small_genesis()]);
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
                        None
                    )
                    .unwrap()
                    .is_none()
            );
        }
    }
}

#[test]
fn body_output_admission_refusals_preserve_their_cause() {
    use crate::store::tests::{Signed, finalize, import};
    use sc_client_api::backend::NewBlockState;

    let chain = Signed::new();
    let directory = scratch();
    let store = chain.open(directory.path(), None);
    let body = vec![OpaqueExtrinsic::from_bytes(&vec![7_u8; 17].encode()).unwrap()];
    let expected = body.iter().map(Encode::encode).collect::<Vec<_>>();
    let (header, changes) = chain.child(&store, &chain.headers[0], (b"key", vec![1; 4]), &body);
    import(&store, &header, changes, body, NewBlockState::Best).unwrap();
    finalize(&store, &[&header], chain.justify(&header), Vec::new()).unwrap();
    crate::store::tests::freeze(&store);
    crate::store::drain::tests::drain_frozen(&store);
    let head = store.finalized(None).unwrap().unwrap();
    let number = header.number;
    let tree = crate::availability::tree_bytes::<(u32, Vec<Vec<u8>>)>(1).unwrap();
    let container = size_of::<Vec<u8>>();
    let payload = expected[0].len();
    let budget = Arc::new(Budget::new(64 << 20).unwrap());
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

fn native_headers(missing: Option<u32>) -> (Scratch, Arc<Store>, Finalized, usize, crate::File) {
    let (directory, store, head) = setup(None, 4);
    let (file, bytes) = block_file(&store, 1..=4, missing);
    (directory, store, head, bytes, file)
}

/// Closes the rows of `blocks` but `missing` into one Block file of `store`'s catalogue: the file
/// and the capacity of its first row.
fn block_file(
    store: &Arc<Store>,
    blocks: core::ops::RangeInclusive<u32>,
    missing: Option<u32>,
) -> (crate::File, usize) {
    let published = store.core().published.load_full();
    let table = published.read.open_table(BLOCKS).unwrap();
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
    let mut output = tempfile::NamedTempFile::new_in(&store.core().directory).unwrap();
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
    let _ = output.persist(store.core().directory.join(file.name())).unwrap();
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
    (file, bytes)
}

/// Walks over closed headers in two Block files and open rows after them hold each file they
/// cross once, in either direction and split in two, yield the rows exact reads give, and
/// report each step's reads once: every walk reads what the others read.
#[test]
fn header_walks_hold_each_block_file_they_cross() {
    let walked = |walks: &[(core::ops::RangeInclusive<u32>, Direction)]| {
        let (_directory, store, head) = setup(None, 10);
        for blocks in [1..=4, 5..=8] {
            let _ = block_file(&store, blocks, None);
        }
        let captured = store.blocks(&head, 1..=10, None).unwrap();
        let _ = crate::probe::tests::take(crate::probe::Site::FinalityFileOpened);
        let mut reads = crate::file::Reads::default();
        let mut rows = Vec::new();
        for (blocks, direction) in walks {
            let admit = &mut Charge::default();
            let walk = captured.headers(blocks.clone(), *direction, admit, Some(&mut reads));
            rows.extend(walk.map(Result::unwrap));
        }
        let opened = crate::probe::tests::take(crate::probe::Site::FinalityFileOpened);
        for row in &rows {
            let number = row.header.number;
            let exact = captured
                .header_at(number, HeaderProof::Held, &mut Charge::default(), None)
                .unwrap();
            assert_eq!(*row, exact, "block {number}");
        }
        let numbers: Vec<u32> = rows.iter().map(|row| row.header.number).collect();
        let reads = [
            reads.span_requests,
            reads.requested_bytes,
            reads.unit_decodes,
            reads.cache_hits,
            reads.logical_decodes,
        ];
        (numbers, opened, reads)
    };
    let (numbers, opened, forward) = walked(&[(1..=10, Direction::Forward)]);
    assert_eq!((numbers, opened), ((1..=10).collect(), 2));
    assert_eq!(forward[4], 8, "one row decoded per closed header");
    let (numbers, opened, reverse) = walked(&[(1..=10, Direction::Reverse)]);
    assert_eq!((numbers, opened, reverse), ((1..=10).rev().collect(), 2, forward));
    let (numbers, opened, split) =
        walked(&[(1..=4, Direction::Forward), (5..=10, Direction::Forward)]);
    assert_eq!((numbers, opened, split), ((1..=10).collect(), 2, forward));
}

#[test]
fn native_headers_materialize_only_the_requested_candidate() {
    let (_directory, store, head, bytes, file) = native_headers(None);
    let captured = store.blocks(&head, 1..=4, None).unwrap();
    let (rows, allocations) = crate::tests::allocations_of(bytes, || {
        captured
            .headers(4..=4, Direction::Forward, &mut Charge::default(), None)
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    });
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].header, *head.header());
    assert_eq!(allocations, 1, "one native candidate buffer for the requested header");
    let rows = captured
        .headers(1..=4, Direction::Forward, &mut Charge::default(), None)
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(rows.iter().map(|row| row.header.number).collect::<Vec<_>>(), [1, 2, 3, 4]);
    let mut denied = Arc::new(Budget::new(1).unwrap()).charge(0).unwrap();
    let error =
        captured.headers(1..=1, Direction::Forward, &mut denied, None).next().unwrap().unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Exhausted, "{error}");
    // A budget without room for the file reader's workspace refuses it before it is allocated.
    let budget = Arc::new(Budget::new(64 << 20).unwrap());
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
    let opened = crate::file::raw::tests::reads::Sink::new(1);
    opened.count();
    let mut reads = crate::file::Reads::default();
    let (read, allocations) = crate::tests::allocations_of(bytes, || {
        bounded.headers(4..=4, Direction::Forward, &mut Charge::default(), Some(&mut reads)).next()
    });
    assert!(matches!(read, Some(Err(StoreError::InsufficientMemory))));
    assert_eq!(reads.span_requests, 0, "a refused reader reads no page");
    assert_eq!(allocations, 0, "a refused reader materializes no candidate");
    assert_eq!(opened.of(file.hash()).opens, 0, "workspace is admitted before opening");
    assert_eq!(budget.remaining(), workspace - 1);
    drop(hold);
    let permitted = bounded
        .headers(4..=4, Direction::Forward, &mut Charge::default(), None)
        .next()
        .unwrap()
        .unwrap();
    assert_eq!(permitted.header, *head.header());
    assert_eq!(opened.of(file.hash()).opens, 1);
    let (_directory, store, head, bytes, _) = native_headers(Some(3));
    let captured = store.blocks(&head, 1..=4, None).unwrap();
    let (error, allocations) = crate::tests::allocations_of(bytes, || {
        captured
            .headers(3..=3, Direction::Forward, &mut Charge::default(), None)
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
