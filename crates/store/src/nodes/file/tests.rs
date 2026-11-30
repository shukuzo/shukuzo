use core::cell::{Cell, RefCell};
use shukuzo_core::merkle::StorageBytes;
use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Seek, Write as _};
use std::path::Path;
use std::sync::{Arc, OnceLock};

use parity_scale_codec::{Compact, Encode as _};
use redb::{ReadableTable as _, ReadableTableMetadata as _};
use sp_runtime::traits::{BlakeTwo256, Hash as _};

use crate::StoreError;
use crate::changes::{Journal, NodeRow};
use crate::file::Descriptors;
use crate::nodes::branches::BRANCHES;
use crate::nodes::file::{FORMAT, NodeRanges, Records, TRAILER, apply, extend, load, path};

type Allocation = Box<dyn FnOnce(u64)>;

fn encode<'a>(journals: impl IntoIterator<Item = &'a Journal>) -> Result<Vec<u8>, StoreError> {
    let journals = journals.into_iter().collect::<Vec<_>>();
    let (bytes, _) = super::encode(journals.iter().map(|journal| journal.cursor()), Vec::new())?;
    assert_eq!(bytes, collected(journals.iter().copied())?);
    Ok(bytes)
}

thread_local! {
    pub(crate) static BEFORE_ALLOCATION: RefCell<Option<Allocation>> = const { RefCell::new(None) };
    pub(crate) static PAYLOAD_BYTES: Cell<usize> = const { Cell::new(0) };
}

type Owners = RefCell<Vec<(usize, crate::tests::journals::Owner)>>;

thread_local! {
    static READERS: Owners = const { RefCell::new(Vec::new()) };
    static WRITERS: Owners = const { RefCell::new(Vec::new()) };
}

pub(crate) fn register_reader(bytes: usize) {
    let owner = crate::tests::journals::reader_buffer(bytes);
    READERS.with_borrow_mut(|owners| owners.push((bytes, owner)));
}

pub(crate) fn release_reader(bytes: usize) {
    let owner = READERS.with_borrow_mut(|owners| {
        let at = owners.iter().position(|(held, _)| *held == bytes)?;
        Some(owners.swap_remove(at))
    });
    drop(owner);
}

pub(crate) fn register_writer(bytes: usize) {
    let owner = crate::tests::journals::writer_buffer(bytes);
    WRITERS.with_borrow_mut(|owners| owners.push((bytes, owner)));
}

pub(crate) fn release_writer(bytes: usize) {
    let owner = WRITERS.with_borrow_mut(|owners| {
        let at = owners.iter().position(|(held, _)| *held == bytes)?;
        Some(owners.swap_remove(at))
    });
    drop(owner);
}

#[test]
fn oversized_file_is_refused_before_allocating_its_body() {
    let directory = shukuzo_test_utils::directory::scratch();
    std::fs::create_dir_all(directory.path().join(super::DIRECTORY)).unwrap();
    let readers = crate::store::tests::descriptors(directory.path(), 4);
    let file = std::fs::File::create(path(directory.path(), 0)).unwrap();
    file.set_len(u64::from(u32::MAX) + TRAILER as u64 + 1).unwrap();
    BEFORE_ALLOCATION.set(Some(Box::new(|length| {
        assert!(
            length <= u64::from(u32::MAX),
            "allocating {length} bytes for an oversized node file"
        );
    })));
    let Err(error) = load(directory.path(), &readers, &BTreeSet::from([0]), 32) else {
        panic!("an oversized node file was opened");
    };
    drop(BEFORE_ALLOCATION.take());
    assert_eq!(error.kind(), crate::ErrorKind::Backend);
}

#[test]
fn cold_index_releases_dead_and_duplicate_key_bytes() {
    for surviving in [false, true] {
        let directory = shukuzo_test_utils::directory::scratch();
        std::fs::create_dir_all(directory.path().join(super::DIRECTORY)).unwrap();
        let readers = crate::store::tests::descriptors(directory.path(), 4);
        let writes = crate::metrics::Writes::build(crate::sync::testing::observed).unwrap();
        let node = b"node";
        let key = keyed(&[0x70; 128], node);
        let inserted = Journal::new(
            vec![NodeRow {
                key: key.clone(),
                node: node.to_vec(),
                count: if surviving { 2 } else { 1 },
                branch: 0,
            }],
            vec![],
        )
        .unwrap();
        let removed =
            Journal::new(Vec::<NodeRow<Vec<u8>>>::new(), vec![(key.clone(), (-1, 0))]).unwrap();
        for (first, journal) in [inserted, removed].iter().enumerate() {
            let _ = write(
                directory.path(),
                &readers,
                &writes,
                first as u32,
                &encode([journal]).unwrap(),
            )
            .unwrap();
        }
        let nodes = load(directory.path(), &readers, &BTreeSet::from([0, 1]), 32).unwrap();
        let keys = nodes.values().next().unwrap().keys().unwrap();
        assert_eq!(keys.indexed.keys.len(), usize::from(surviving));
        assert_eq!(keys.indexed.bytes.as_slice(), if surviving { key.as_slice() } else { &[] });
    }
}

#[test]
fn indexing_materializes_no_node_payloads() {
    let directory = shukuzo_test_utils::directory::scratch();
    std::fs::create_dir_all(directory.path().join(super::DIRECTORY)).unwrap();
    let readers = crate::store::tests::descriptors(directory.path(), 4);
    let writes = crate::metrics::Writes::build(crate::sync::testing::observed).unwrap();
    let first = vec![7; 128 << 10];
    let second = vec![8; 128 << 10];
    let first_key = keyed(&[0x70], &first);
    let second_key = keyed(&[0x71], &second);
    let journal = Journal::new(
        vec![NodeRow { key: first_key.clone(), node: first.clone(), count: 1, branch: 0 }],
        vec![],
    )
    .unwrap();
    let _ = write(directory.path(), &readers, &writes, 0, &encode([&journal]).unwrap()).unwrap();
    let mut nodes = load(directory.path(), &readers, &BTreeSet::from([0]), 32).unwrap();
    PAYLOAD_BYTES.set(0);
    assert_eq!(super::node(&nodes, &first_key).unwrap(), Some(first));
    let cold = PAYLOAD_BYTES.replace(0);
    let journal = Journal::new(
        vec![NodeRow { key: second_key.clone(), node: second.clone(), count: 1, branch: 0 }],
        vec![],
    )
    .unwrap();
    let bytes = encode([&journal]).unwrap();
    let file = write(directory.path(), &readers, &writes, 1, &bytes).unwrap();
    extend(&mut nodes, file, 32).unwrap();
    let extended = PAYLOAD_BYTES.replace(0);
    assert_eq!(super::node(&nodes, &second_key).unwrap(), Some(second));
    assert_eq!((cold, extended), (0, 0));
}

#[test]
fn drained_only_removals_release_their_entries() {
    let directory = shukuzo_test_utils::directory::scratch();
    std::fs::create_dir_all(directory.path().join(super::DIRECTORY)).unwrap();
    let readers = crate::store::tests::descriptors(directory.path(), 4);
    let writes = crate::metrics::Writes::build(crate::sync::testing::observed).unwrap();
    let base = keyed(&[0x70], b"base");
    let inserted = keyed(&[0x71], b"inserted");
    let absent = keyed(&[0x72], b"absent");
    let journal = Journal::new(
        vec![NodeRow { key: base.clone(), node: b"base".to_vec(), count: 1, branch: 0 }],
        vec![],
    )
    .unwrap();
    let _ = write(directory.path(), &readers, &writes, 0, &encode([&journal]).unwrap()).unwrap();
    let mut nodes = load(directory.path(), &readers, &BTreeSet::from([0]), 32).unwrap();
    assert_eq!(super::node(&nodes, &base).unwrap(), Some(b"base".to_vec()));
    let journal = Journal::new(
        vec![NodeRow { key: inserted.clone(), node: b"inserted".to_vec(), count: 1, branch: 0 }],
        vec![],
    )
    .unwrap();
    let bytes = encode([&journal]).unwrap();
    let file = write(directory.path(), &readers, &writes, 1, &bytes).unwrap();
    extend(&mut nodes, file, 32).unwrap();
    assert_eq!(super::node(&nodes, &inserted).unwrap(), Some(b"inserted".to_vec()));
    let journal = Journal::new(
        Vec::<NodeRow<Vec<u8>>>::new(),
        [base.clone(), inserted.clone(), absent.clone()]
            .into_iter()
            .map(|key| (key, (-1, 0)))
            .collect(),
    )
    .unwrap();
    let bytes = encode([&journal]).unwrap();
    let file = write(directory.path(), &readers, &writes, 2, &bytes).unwrap();
    extend(&mut nodes, file, 32).unwrap();
    let keys = nodes.values().next().unwrap().keys().unwrap();
    assert!(matches!(keys.drained.get(base.as_slice()), Some(None)));
    assert!(!keys.drained.contains_key(inserted.as_slice()));
    assert!(!keys.drained.contains_key(absent.as_slice()));
    assert_eq!(keys.drained.size(), 1);
}

/// One key's net record: its SDK count, branch-role delta and node bytes.
type Sums = (i32, i32, Option<Vec<u8>>);
type Net = BTreeMap<Vec<u8>, Sums>;

/// The records a node file's `bytes` hold, checked against its trailer, and each record's
/// encoded length.
fn records(bytes: &[u8]) -> Vec<(Vec<u8>, Sums, u64)> {
    let (body, trailer) = bytes.split_last_chunk::<TRAILER>().unwrap();
    let mut records = Records::new(body, body.len() as u64, *trailer).unwrap();
    let mut node = Vec::new();
    let mut start = 0;
    let mut read = Vec::new();
    while let Some(record) = records.next(&mut node).unwrap() {
        read.push((
            records.key.clone(),
            (record.count, record.branch, record.node.map(|_| node.clone())),
            u64::from(records.at - start),
        ));
        start = records.at;
    }
    read
}

/// The bytes of a node file's `bytes` by the kind of each record's node: `branch`, `leaf`,
/// `value` (a hashed value) or `reference` (a count without bytes), each record whole, and the
/// trailer.
pub(crate) fn kinds(bytes: &[u8]) -> BTreeMap<&'static str, u64> {
    use trie_db::NodeCodec as _;
    use trie_db::node::NodePlan;
    let mut kinds = BTreeMap::from([("trailer", TRAILER as u64)]);
    for (_, (_, _, node), length) in records(bytes) {
        let kind = match node {
            None => "reference",
            Some(node) => match sp_trie::NodeCodec::<BlakeTwo256>::decode_plan(&node) {
                Ok(NodePlan::Branch { .. } | NodePlan::NibbledBranch { .. }) => "branch",
                Ok(NodePlan::Leaf { .. }) => "leaf",
                Ok(NodePlan::Empty | NodePlan::Extension { .. }) | Err(_) => "value",
            },
        };
        *kinds.entry(kind).or_default() += length;
    }
    kinds
}

/// The generations whose node files `nodes` indexes, and those the node directory of the
/// store in `directory` names.
pub(crate) fn held(directory: &Path, nodes: &NodeRanges) -> (BTreeSet<u32>, BTreeSet<u32>) {
    let indexed =
        nodes.values().flat_map(|range| range.files.iter().map(|file| file.first)).collect();
    let named = std::fs::read_dir(directory.join(super::DIRECTORY))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_str().unwrap().parse().unwrap())
        .collect();
    (indexed, named)
}

/// Writes each of `files`' journals as one generation's node file of one range under
/// `directory` and applies the range to `table` as its close does, returning each key's net
/// branch-role delta over the journals.
pub(crate) fn applied(
    directory: &Path,
    files: &[Vec<&Journal>],
    table: &mut redb::Table<'_, &'static [u8], (i32, &'static [u8])>,
) -> BTreeMap<Vec<u8>, i64> {
    std::fs::create_dir_all(directory.join(super::DIRECTORY)).unwrap();
    let readers = crate::store::tests::descriptors(directory, 4);
    let writes = crate::metrics::Writes::build(crate::sync::testing::observed).unwrap();
    let mut nodes = NodeRanges::new_sync();
    let mut deltas = BTreeMap::<Vec<u8>, i64>::new();
    for (first, journals) in (0u32..).zip(files) {
        for journal in journals {
            for node in journal.nodes() {
                *deltas.entry(node.key().to_vec()).or_default() +=
                    i64::from(journal.counts(&node).1);
            }
            for (key, _, branch) in journal.references() {
                *deltas.entry(key.to_vec()).or_default() += i64::from(branch);
            }
        }
        let bytes = encode(journals.iter().copied()).unwrap();
        let file = write(directory, &readers, &writes, first, &bytes).unwrap();
        // reason: one range holds every generation file.
        extend(&mut nodes, file, u32::MAX).unwrap();
    }
    deltas.retain(|_, delta| *delta != 0);
    apply(nodes.get(&0).unwrap(), table).unwrap();
    deltas
}

/// The net journal of `journals`: each key's summed count and branch-role delta, keys whose sums
/// are both zero left out, with node bytes where either sum is positive and a journal inserted
/// the node.
fn net(journals: &[&Journal]) -> Net {
    let mut net = Net::new();
    for journal in journals {
        let rows = journal
            .nodes()
            .map(|node| {
                let (count, branch) = journal.counts(&node);
                (node.key(), count, branch, Some(node.node()))
            })
            .chain(journal.references().map(|(key, count, branch)| (key, count, branch, None)));
        for (key, count, branch, node) in rows {
            let entry = net.entry(key.to_vec()).or_default();
            entry.0 += count;
            entry.1 += branch;
            entry.2 = entry.2.take().or(node.map(<[u8]>::to_vec));
        }
    }
    net.retain(|_, (count, branch, node)| {
        if *count <= 0 && *branch <= 0 {
            *node = None;
        }
        *count != 0 || *branch != 0
    });
    net
}

/// The node file of `journals` in the first form builds wrote: each record a 16-byte header
/// of key length, node length, count and branch-role delta, its whole key and its node bytes, then
/// the record count and the CRC32C of the records alone.
fn earlier(journals: &[&Journal]) -> Vec<u8> {
    let mut bytes = Vec::new();
    let net = net(journals);
    for (key, (count, branch, node)) in &net {
        // reason: a reference has no node bytes.
        let node = match node {
            Some(node) => node.as_slice(),
            None => &[],
        };
        bytes.extend_from_slice(&(key.len() as u32).to_le_bytes());
        bytes.extend_from_slice(&(node.len() as u32).to_le_bytes());
        bytes.extend_from_slice(&count.to_le_bytes());
        bytes.extend_from_slice(&branch.to_le_bytes());
        bytes.extend_from_slice(key);
        bytes.extend_from_slice(node);
    }
    let crc = crc32c::crc32c(&bytes);
    bytes.extend_from_slice(&(net.len() as u32).to_le_bytes());
    bytes.extend_from_slice(&crc.to_le_bytes());
    bytes
}

/// The two unversioned LEB128 layouts: both prefix-compress keys, and the first omits the
/// hash on inserted keys. Their trailer holds only the record count and CRC32C.
fn legacy(journals: &[&Journal], trim_hashes: bool) -> Vec<u8> {
    let mut bytes = Vec::new();
    let net = net(journals);
    let mut previous: &[u8] = &[];
    for (key, (count, branch, node)) in &net {
        let (stored, node): (&[u8], &[u8]) = match node {
            Some(node) if trim_hashes => (&key[..key.len() - 32], node),
            Some(node) => (key, node),
            None => (key, &[]),
        };
        let shared =
            previous.iter().zip(stored).take_while(|(before, byte)| before == byte).count();
        number(&mut bytes, shared as u32);
        number(&mut bytes, (stored.len() - shared) as u32);
        number(&mut bytes, node.len() as u32);
        signed(&mut bytes, *count);
        signed(&mut bytes, *branch);
        bytes.extend_from_slice(&stored[shared..]);
        bytes.extend_from_slice(node);
        previous = key;
    }
    let count = (net.len() as u32).to_le_bytes();
    let crc = crc32c::crc32c_append(crc32c::crc32c(&bytes), &count);
    bytes.extend_from_slice(&count);
    bytes.extend_from_slice(&crc.to_le_bytes());
    bytes
}

/// The net journal a node file's `bytes` hold.
fn decoded(bytes: &[u8]) -> Net {
    let records = records(bytes);
    let keys = records.iter().map(|(key, _, _)| key.clone()).collect::<Vec<_>>();
    assert!(keys.is_sorted(), "records in key order");
    let net = records.into_iter().map(|(key, record, _)| (key, record)).collect::<Net>();
    assert_eq!(net.len(), keys.len(), "one record per key");
    net
}

/// The SDK prefixed key of `node` at nibble-prefix bytes `prefix`.
fn keyed(prefix: &[u8], node: &[u8]) -> Vec<u8> {
    [prefix, BlakeTwo256::hash(node).as_bytes()].concat()
}

/// Edge records decode to exactly the net journal: a node a generation inserts and removes, a
/// reference whose key is a prefix of the next key, a node whose key without its hash is a
/// prefix of the key before it, counts above one and below minus one, a branch-role delta
/// without a count, and an empty generation.
#[test]
fn edge_records_decode_to_their_net_journal() {
    let (transient, kept, branch) =
        (b"transient node".as_slice(), b"kept node".as_slice(), [7u8; 600]);
    let reference = [[0x12, 0x34].as_slice(), &[0x55; 32]].concat();
    let extended = keyed(&[[0x12, 0x34].as_slice(), &[0x55; 32], &[0x06]].concat(), kept);
    let low = [[0x20].as_slice(), &[0; 32]].concat();
    let stem = keyed(&[0x20], &branch);
    assert!(low < stem, "the hashed key follows the zero-hash reference");
    let inserted = Journal::new(
        vec![
            NodeRow {
                key: keyed(&[0x01], transient),
                node: transient.to_vec(),
                count: 1,
                branch: 0,
            },
            NodeRow { key: extended.clone(), node: kept.to_vec(), count: 3, branch: 0 },
            NodeRow { key: stem.clone(), node: branch.to_vec(), count: 0, branch: 2 },
        ],
        vec![(reference.clone(), (-2, -1)), (low.clone(), (0, 4))],
    )
    .unwrap();
    let removed = Journal::new(
        Vec::<NodeRow<Vec<u8>>>::new(),
        vec![(keyed(&[0x01], transient), (-1, 0)), (reference.clone(), (-1, 0))],
    )
    .unwrap();
    let journals = [&inserted, &removed];
    let expected = net(&journals);
    assert_eq!(
        expected.keys().cloned().collect::<Vec<_>>(),
        [reference.clone(), extended, low, stem],
        "the transient node leaves no record"
    );
    assert!(expected[&reference].2.is_none());
    let bytes = encode(journals).unwrap();
    assert_eq!(decoded(&bytes), expected);
    assert!(bytes.len() < earlier(&journals).len());

    let empty = encode(core::iter::empty::<&Journal>()).unwrap();
    assert_eq!(empty.len(), TRAILER);
    assert!(decoded(&empty).is_empty());
}

#[test]
fn node_file_format_has_stable_bytes() {
    let journal =
        Journal::new(Vec::<NodeRow<Vec<u8>>>::new(), vec![(b"a".to_vec(), (-1, 0))]).unwrap();
    let bytes = encode([&journal]).unwrap();
    assert_eq!(
        bytes,
        [
            0x00, 0x04, 0x00, 0xFF, 0xFF, 0xFF, 0xFF, 0x00, 0x00, 0x00, 0x00, 0x61, 0x01, 0x00,
            0x00, 0x00, 0xCF, 0x22, 0xD4, 0x31, 0x53, 0x5A, 0x4E, 0x4F, 0x44, 0x45, 0x30, 0x32
        ]
    );
}

#[test]
fn drained_node_bytes_round_trip_a_fixed_generation() {
    const GOLDEN: &[u8] = &[
        0x00, 0x84, 0x10, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x0D, 0x53, 0x62,
        0x10, 0x09, 0x23, 0x7A, 0x09, 0x8C, 0x1D, 0x0C, 0x09, 0xBF, 0x22, 0x81, 0x25, 0x2A, 0xD3,
        0x45, 0x14, 0x39, 0x43, 0x38, 0xDE, 0x78, 0x79, 0x4A, 0x84, 0xD6, 0x3F, 0x7B, 0x60, 0x6E,
        0x6F, 0x64, 0x65, 0x01, 0x00, 0x00, 0x00, 0x13, 0x8D, 0x9F, 0xC7, 0x53, 0x5A, 0x4E, 0x4F,
        0x44, 0x45, 0x30, 0x32,
    ];
    let directory = shukuzo_test_utils::directory::scratch();
    std::fs::create_dir(directory.path().join("nodes")).unwrap();
    let readers = crate::store::tests::descriptors(directory.path(), 4);
    let writes = crate::metrics::Writes::build(crate::sync::testing::observed).unwrap();
    let node = b"node".as_slice();
    let key = keyed(&[0x01], node);
    let journal = Journal::new(
        vec![NodeRow { key: key.clone(), node: node.to_vec(), count: 1, branch: 0 }],
        Vec::new(),
    )
    .unwrap();
    let generation =
        super::write(directory.path(), &readers, &writes, 32, [journal.cursor()]).unwrap();
    let file = path(directory.path(), 32);
    assert_eq!(std::fs::read(&file).unwrap(), GOLDEN);
    drop(generation);

    std::fs::write(&file, GOLDEN).unwrap();
    let nodes = load(directory.path(), &readers, &BTreeSet::from([32]), 64).unwrap();
    assert_eq!(super::node(&nodes, &key).unwrap().as_deref(), Some(node));
}

/// A record declaring a key or node longer than the rest of the file is refused before anything
/// is allocated for it.
#[test]
fn lengths_beyond_the_file_are_refused() {
    for (stored, length) in [(0, u32::MAX), (u32::MAX, 0)] {
        let body = (Compact(0_u32), Compact(stored), Compact(length), 1_i32, 0_i32).encode();
        let count = 1u32.to_le_bytes();
        let crc = crc32c::crc32c_append(crc32c::crc32c(&count), &body);
        let trailer = [count.as_slice(), &crc.to_le_bytes(), &FORMAT].concat();
        let mut records =
            Records::new(body.as_slice(), body.len() as u64, *trailer.first_chunk().unwrap())
                .unwrap();
        match records.next(&mut Vec::new()) {
            Err(error) => assert_eq!(error.to_string(), StoreError::MalformedRecord.to_string()),
            Ok(_) => panic!("a record past the file's end"),
        }
    }
}

/// Open refuses each former layout with the existing remedy while leaving current indexes lazy.
#[test]
fn open_refuses_an_earlier_node_file() {
    let node = b"node".as_slice();
    let journal = Journal::new(
        vec![NodeRow { key: keyed(&[0x01], node), node: node.to_vec(), count: 1, branch: 0 }],
        vec![([[0x02].as_slice(), &[9; 32]].concat(), (-1, 0))],
    )
    .unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    std::fs::create_dir_all(directory.path().join(super::DIRECTORY)).unwrap();
    let readers = crate::store::tests::descriptors(directory.path(), 4);
    let file = path(directory.path(), 32);
    // reason: the earlier layouts carry no version marker, so none was read.
    for bytes in
        [earlier(&[&journal]), earlier(&[]), legacy(&[&journal], true), legacy(&[&journal], false)]
    {
        std::fs::write(&file, &bytes).unwrap();
        let Err(error) = load(directory.path(), &readers, &BTreeSet::from([32]), 64) else {
            panic!("an earlier node file was opened");
        };
        assert!(
            matches!(
                error,
                StoreError::UnsupportedArtifactVersion {
                    artifact: crate::error::VersionedArtifact::NodeFile,
                    found: None,
                    expected: 2,
                }
            ),
            "{error:?}"
        );
        assert_eq!(
            error.to_string(),
            "node file records no readable version, expected 2; keep it and sync or import into a new base path"
        );
    }
    // reason: a marker whose two version characters are not both digits records no version.
    let mut signed = encode([&journal]).unwrap();
    let marker = signed.len() - 2;
    signed[marker..].copy_from_slice(b"+2");
    std::fs::write(&file, &signed).unwrap();
    let Err(error) = load(directory.path(), &readers, &BTreeSet::from([32]), 64) else {
        panic!("a node file with a signed version was opened");
    };
    assert!(
        matches!(
            error,
            StoreError::UnsupportedArtifactVersion {
                artifact: crate::error::VersionedArtifact::NodeFile,
                found: None,
                expected: 2,
            }
        ),
        "{error:?}"
    );
    std::fs::write(&file, encode([&journal]).unwrap()).unwrap();
    let nodes = load(directory.path(), &readers, &BTreeSet::from([32]), 64).unwrap();
    assert!(nodes.values().all(|range| range.keys.get().is_none()), "the open indexes no range");
    for _ in 0..2 {
        assert_eq!(super::node(&nodes, &keyed(&[0x01], node)).unwrap().as_deref(), Some(node));
    }
}

/// The format check or the first node read refuses every one-bit change in a file.
#[test]
fn a_node_read_refuses_a_node_file_with_a_flipped_bit() {
    let node = b"node".as_slice();
    let journal = Journal::new(
        vec![NodeRow { key: keyed(&[0x01], node), node: node.to_vec(), count: 1, branch: 0 }],
        vec![([[0x02].as_slice(), &[9; 32]].concat(), (-1, 0))],
    )
    .unwrap();
    let bytes = encode([&journal]).unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    std::fs::create_dir_all(directory.path().join(super::DIRECTORY)).unwrap();
    let readers = crate::store::tests::descriptors(directory.path(), 4);
    for bit in 0..bytes.len() * 8 {
        let mut flipped = bytes.clone();
        flipped[bit / 8] ^= 1 << (bit % 8);
        std::fs::write(path(directory.path(), 32), &flipped).unwrap();
        let loaded = load(directory.path(), &readers, &BTreeSet::from([32]), 64);
        if bit / 8 >= bytes.len() - FORMAT.len() {
            // reason: a flipped marker reads as the version its two digits still name, if any.
            let marker = &flipped[flipped.len() - FORMAT.len()..];
            let found = marker
                .strip_prefix(b"SZNODE".as_slice())
                .and_then(|digits| core::str::from_utf8(digits).ok())
                .and_then(|digits| digits.parse::<u32>().ok());
            assert!(
                matches!(
                    loaded,
                    Err(StoreError::UnsupportedArtifactVersion {
                        artifact: crate::error::VersionedArtifact::NodeFile,
                        found: refused,
                        expected: 2,
                    }) if refused == found
                ),
                "{bit}"
            );
        } else {
            let nodes = loaded.unwrap();
            assert!(
                matches!(
                    super::node(&nodes, &keyed(&[0x01], node)),
                    Err(StoreError::MalformedRecord)
                ),
                "bit {bit} flipped is read"
            );
        }
    }
}

/// The node file of every generation of a committed prefix of recorded Finney blocks decodes
/// to exactly the net journal of its blocks, and holds fewer bytes per block than the earlier
/// form of the same journal.
#[test]
fn slice_node_files_decode_to_their_journals() {
    use crate::chain::Request;
    use crate::finality::Finalized;
    use crate::state::BlockOverlay;
    use crate::store::drain::tests::drain_frozen;
    use shukuzo_test_support::slice;
    use sp_storage::ChildInfo;
    use sp_storage::well_known_keys::CODE;

    const TRANSITIONS: usize = 96;
    let slice = slice::slice();
    let changes = &slice.changes[..TRANSITIONS];
    let main = changes.iter().map(|changes| changes[&None].len()).sum::<usize>();
    let children = changes
        .iter()
        .flat_map(|changes| changes.iter().filter(|(child, _)| child.is_some()))
        .collect::<Vec<_>>();
    let child_updates = children.iter().map(|(_, rows)| rows.len()).sum::<usize>();
    let child_tries = children.iter().map(|(child, _)| child).collect::<BTreeSet<_>>().len();
    let deletions = changes
        .iter()
        .flat_map(|changes| changes.values())
        .flat_map(|rows| rows.iter())
        .filter(|(_, value)| value.is_none())
        .count();
    assert_eq!((main, child_updates, child_tries, deletions), (183_191, 8, 3, 877));
    let executor = crate::chain::tests::executor();
    let code = crate::runtime::Code::new(&slice.state[&None][CODE], &executor).unwrap();
    let version = code.version();
    let versions = (version.state_version(), version.extrinsics_root_state_version());
    let chain =
        Request::new(&slice::document(), &executor, core::num::NonZeroU32::new(64)).unwrap().0;
    let directory = shukuzo_test_utils::directory::scratch();
    let store = crate::Store::open(
        directory.path(),
        chain,
        Vec::new(),
        Some(crate::pruning::Pruning::default()),
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: crate::store::tests::pools(),
            budgets: crate::Budgets {
                cache_bytes: 64 << 20,
                open_files: crate::store::tests::OPEN_FILES,
            },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    let mut authorities = store.authority_set();
    let (first, proof) = &slice.first;
    let finalized =
        authorities.advance(core::slice::from_ref(first), Some(proof)).unwrap().unwrap();
    let threshold = versions.0.state_value_threshold();
    let rows = slice.state.iter().flat_map(|(child, trie)| {
        trie.iter().map(move |(key, value)| {
            let hashed = threshold.is_some_and(|threshold| value.len() >= threshold as usize);
            Ok(crate::Row {
                child: child.as_deref().map(ChildInfo::new_default),
                key: key.clone(),
                value: StorageBytes { hashed, bytes: value.clone() },
            })
        })
    });
    {
        let _import = store.import_lock().write();
        let _ = store.bootstrap(rows, &finalized, None).unwrap();
    }
    store.close_all().unwrap();
    // A justification finalizes its block and every unjustified block below it.
    let (mut finalized, mut unjustified) = (Vec::<Finalized>::new(), Vec::new());
    for block in &slice.blocks {
        unjustified.push(block.header.clone());
        let Some(last) = authorities.advance(&unjustified, block.justification.as_deref()).unwrap()
        else {
            continue;
        };
        let mut route = vec![last];
        for header in unjustified.drain(..).rev().skip(1) {
            let parent = route.last().unwrap().parent(header).unwrap();
            route.push(parent);
        }
        finalized.extend(route.into_iter().rev());
    }
    let generation = |generation: &crate::generation::Generation| {
        let journals = generation
            .handles()
            .iter()
            .map(BlockOverlay::journal)
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let journals = journals.iter().map(|journal| &**journal).collect::<Vec<_>>();
        (net(&journals), earlier(&journals).len(), journals.len())
    };
    // Each drained generation's first block, blocks, earlier bytes and file bytes.
    let mut files = Vec::new();
    let mut committed = 0;
    for ((finalized, block), mut changes) in
        finalized.into_iter().zip(&slice.blocks).zip(changes.iter().cloned())
    {
        let main = changes.remove(&None).into_iter().flatten().collect();
        let children = changes.into_iter().map(|(child, rows)| (child.unwrap(), rows)).collect();
        let header = finalized.header().clone();
        {
            let _import = store.import_lock().write();
            let _ = store
                .commit(
                    crate::Candidate {
                        changes: crate::Unfinalized::new(
                            header,
                            main,
                            children,
                            versions.0,
                            crate::Parents::seeded(crate::SeedableRandomState::fixed()),
                        ),
                        body: block.body.encode(),
                        version: versions.1,
                    },
                    &finalized,
                )
                .unwrap();
        }
        let frozen = store
            .overlay()
            .read()
            .frozen_generations()
            .map(|crate::store::LiveGeneration { ordinal: _, blocks, generation: frozen }| {
                (*blocks.start(), generation(frozen))
            })
            .collect::<Vec<_>>();
        drain_frozen(&store);
        for (first, (expected, earlier, blocks)) in frozen {
            let bytes = std::fs::read(path(directory.path(), first)).unwrap();
            assert_eq!(decoded(&bytes), expected, "generation {first}");
            assert_eq!(bytes, encode_net(&expected), "generation {first}");
            files.push((first, blocks, earlier, bytes.len()));
        }
        store.close_all().unwrap();
        committed += 1;
    }
    assert_eq!(committed, TRANSITIONS);
    // The active generation, which no drain has written yet.
    let active = store.overlay().read().generations.back().cloned().unwrap();
    let (expected, _, blocks) = generation(&active.generation);
    assert!(blocks > 0);
    assert_eq!(blocks, 16);
    assert_eq!(decoded(&encode_net(&expected)), expected);

    let blocks = files.iter().map(|file| file.1).sum::<usize>();
    let earlier = files.iter().map(|file| file.2).sum::<usize>() / blocks;
    let bytes = files.iter().map(|file| file.3).sum::<usize>() / blocks;
    println!("node file bytes per block over {files:?}: earlier form {earlier}, now {bytes}");
    assert!(files.len() >= 3, "{files:?}");
    assert_eq!(files.iter().map(|file| file.1).collect::<Vec<_>>(), [16, 32, 32]);
    assert!(bytes * 4 < earlier * 3, "{bytes} B per block, earlier {earlier} B");
}

/// The node file of the net journal `net`, as one journal of its records.
fn encode_net(net: &Net) -> Vec<u8> {
    let (mut nodes, mut references) = (Vec::new(), Vec::new());
    for (key, (count, branch, node)) in net {
        match node {
            Some(node) => nodes.push(NodeRow {
                key: key.clone(),
                node: node.clone(),
                count: *count,
                branch: *branch,
            }),
            None => references.push((key.clone(), (*count, *branch))),
        }
    }
    encode([&Journal::new(nodes, references).unwrap()]).unwrap()
}

/// A range indexed at its first read from all its files at once answers every node read as the
/// index a drain extends one generation at a time does: through a node's removal, its insertion
/// again and the removal of a node the applied state holds.
#[test]
fn a_range_indexed_at_once_reads_as_one_extended_by_each_generation() {
    let (left, right) = (b"a".as_slice(), b"b".as_slice());
    let (inserted, kept) = (keyed(&[0x01], left), keyed(&[0x02], right));
    let applied = [[0x03].as_slice(), &[7; 32]].concat();
    let generations = [
        Journal::new(
            vec![
                NodeRow { key: inserted.clone(), node: left.to_vec(), count: 1, branch: 0 },
                NodeRow { key: kept.clone(), node: right.to_vec(), count: 2, branch: 0 },
            ],
            vec![],
        )
        .unwrap(),
        Journal::new(
            Vec::<NodeRow<Vec<u8>>>::new(),
            vec![(inserted.clone(), (-1, 0)), (kept.clone(), (-1, 0)), (applied.clone(), (-1, 0))],
        )
        .unwrap(),
        Journal::new(
            vec![NodeRow { key: inserted.clone(), node: left.to_vec(), count: 1, branch: 0 }],
            vec![],
        )
        .unwrap(),
    ];
    let expected: [[Option<&[u8]>; 3]; 3] = [
        [Some(left), Some(right), None],
        [None, Some(right), None],
        [Some(left), Some(right), None],
    ];
    let directory = shukuzo_test_utils::directory::scratch();
    std::fs::create_dir_all(directory.path().join(super::DIRECTORY)).unwrap();
    let readers = crate::store::tests::descriptors(directory.path(), 4);
    let writes = crate::metrics::Writes::build(crate::sync::testing::observed).unwrap();
    let mut extended = NodeRanges::new_sync();
    for ((first, journal), expected) in (0u32..).zip(&generations).zip(expected) {
        let bytes = encode([journal]).unwrap();
        let file = write(directory.path(), &readers, &writes, first, &bytes).unwrap();
        extend(&mut extended, file, u32::MAX).unwrap();
        let at_once = load(directory.path(), &readers, &(0..=first).collect(), u32::MAX).unwrap();
        for (key, expected) in [&inserted, &kept, &applied].into_iter().zip(expected) {
            let extended = super::node(&extended, key).unwrap();
            assert_eq!(extended.as_deref(), expected, "generation {first}");
            assert_eq!(super::node(&at_once, key).unwrap(), extended, "generation {first}");
        }
    }
}

/// Indexing a range hashes no node: a record whose node bytes differ from the hash its whole
/// key ends with is indexed as written, and the read of that key refuses it with the node read's
/// error rather than answering other bytes.
#[test]
fn indexing_hashes_no_node_and_a_read_checks_the_hash() {
    let (node, other) = (b"node".as_slice(), b"other".as_slice());
    let key = keyed(&[0x01], other);
    let journal = Journal::new(
        vec![NodeRow { key: key.clone(), node: node.to_vec(), count: 1, branch: 0 }],
        Vec::new(),
    )
    .unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    std::fs::create_dir_all(directory.path().join(super::DIRECTORY)).unwrap();
    let readers = crate::store::tests::descriptors(directory.path(), 4);
    std::fs::write(path(directory.path(), 32), encode([&journal]).unwrap()).unwrap();
    let nodes = load(directory.path(), &readers, &BTreeSet::from([32]), 64).unwrap();
    let range = nodes.values().next().unwrap();
    assert!(range.keys().unwrap().get(&key).is_some(), "the record is indexed");
    match super::node(&nodes, &key) {
        Err(error) => assert_eq!(error.to_string(), StoreError::MalformedRecord.to_string()),
        Ok(answer) => panic!("a node whose bytes differ from its hash is read: {answer:?}"),
    }
}

fn collected<'a>(journals: impl IntoIterator<Item = &'a Journal>) -> Result<Vec<u8>, StoreError> {
    let mut rows = journals
        .into_iter()
        .flat_map(|journal| {
            journal
                .nodes()
                .map(|node| {
                    let (count, branch) = journal.counts(&node);
                    (node.key(), count, branch, Some(node.node()))
                })
                .chain(journal.references().map(|(key, count, branch)| (key, count, branch, None)))
        })
        .collect::<Vec<_>>();
    rows.sort_by(|left, right| left.0.cmp(right.0));
    let mut bytes = Vec::new();
    let mut records = 0u32;
    let mut previous: &[u8] = &[];
    let narrow = |sum: i64| i32::try_from(sum).map_err(|_| StoreError::CountOverflow);
    for group in rows.chunk_by(|left, right| left.0 == right.0) {
        let count = narrow(group.iter().map(|row| i64::from(row.1)).sum())?;
        let branch = narrow(group.iter().map(|row| i64::from(row.2)).sum())?;
        if count == 0 && branch == 0 {
            continue;
        }
        let node =
            (if count > 0 || branch > 0 { Some(group.iter().find_map(|row| row.3)) } else { None })
                .flatten();
        let key = group[0].0;
        let shared = previous.iter().zip(key).take_while(|(before, byte)| before == byte).count();
        // reason: a record without node bytes has a zero node length.
        let length = match node {
            Some(node) => node.len() as u32,
            None => 0,
        };
        (
            Compact(shared as u32),
            Compact((key.len() - shared) as u32),
            Compact(length),
            count,
            branch,
        )
            .encode_to(&mut bytes);
        bytes.extend_from_slice(&key[shared..]);
        if let Some(node) = node {
            bytes.extend_from_slice(node);
        }
        previous = key;
        records += 1;
    }
    if u32::try_from(bytes.len() + TRAILER).is_err() {
        return Err(StoreError::FileTooLarge);
    }
    let count = records.to_le_bytes();
    let crc = crc32c::crc32c_append(crc32c::crc32c(&count), &bytes);
    bytes.extend_from_slice(&count);
    bytes.extend_from_slice(&crc.to_le_bytes());
    bytes.extend_from_slice(&FORMAT);
    Ok(bytes)
}

#[test]
fn journal_merge_workspace_is_bounded() {
    let chain = crate::store::backend::tests::Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    for mode in 0..3 {
        let measurements = [16_u32, 64, 256].map(|records| {
            let nodes = (0..records).map(|index| {
                let node = vec![index as u8; 64];
                let key = keyed(&index.to_be_bytes(), &node);
                NodeRow { key, node, count: 1, branch: 0 }
            }).collect::<Vec<_>>();
            let references = nodes.iter().map(|NodeRow { key, node: _, count: _, branch: _ }| (key.clone(), (-1, 0))).collect();
            let journal = Journal::new(nodes, references).unwrap();
            let journals = (0..32).map(|_| journal.clone()).collect::<Vec<_>>();
            let (before, before_peak) = crate::tests::allocated(|| collected(journals.iter()).unwrap());
            let sources = journals.into_iter().enumerate().map(|(index, journal)| {
                crate::state::journal::tests::source(&store.core().held, journal, mode == 1 || (mode == 2 && index % 2 == 0)).unwrap()
            }).collect::<Vec<_>>();
            let reading = crate::tests::journals::Reading::new();
            let (after, peak) = crate::tests::allocated(|| {
                super::encode(sources.iter().map(|source| source.cursor()), Vec::new()).unwrap().0
            });
            let counts = reading.counts();
            drop(reading);
            writeln!(std::io::stdout().lock(), "journal_merge records_per_stream={records} blocks=32 mode={mode} before_peak={before_peak} preparation_peak={peak} reloads={} reload_bytes={} cursor_peak={} record_peak={} record_bytes_peak={} output_bytes={}", counts.peak, counts.peak_bytes, counts.peak_cursors, counts.peak_records, counts.peak_record_bytes, after.len()).unwrap();
            assert_eq!(after, before);
            assert_eq!(after.len(), TRAILER);
            assert_eq!((counts.live, counts.live_bytes, counts.peak), (0, 0, 0));
            assert_eq!((counts.live_cursors, counts.live_records, counts.live_record_bytes), (0, 0, 0));
            assert_eq!(counts.peak_cursors, 32);
            assert_eq!(counts.peak_records, 64);
            assert_eq!(counts.encoded_bytes, TRAILER);
            (peak, before_peak)
        });
        let control = measurements[0].0;
        for (peak, _) in measurements {
            assert!(peak <= control + 1024, "mode {mode}: {measurements:?}");
        }
        assert!(
            measurements[2].1 > control + 1024,
            "the collected encoder exceeds the streaming bound: {measurements:?}"
        );
    }
}

#[test]
fn journal_merge_preserves_counts_selection_and_overflow() {
    let first = Journal::new(
        vec![
            NodeRow { key: b"a".to_vec(), node: b"first".to_vec(), count: -1, branch: 2 },
            NodeRow { key: b"c".to_vec(), node: b"gone".to_vec(), count: 1, branch: 0 },
        ],
        vec![(b"a".to_vec(), (2, -1)), (b"b".to_vec(), (-2, 0))],
    )
    .unwrap();
    let second = Journal::new(
        vec![NodeRow { key: b"a".to_vec(), node: b"second".to_vec(), count: 1, branch: 0 }],
        vec![(b"b".to_vec(), (0, 1)), (b"c".to_vec(), (-1, 0))],
    )
    .unwrap();
    let bytes = encode([&first, &second]).unwrap();
    let chain = crate::store::backend::tests::Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    for mode in 0..3 {
        let sources = [first.clone(), second.clone()]
            .into_iter()
            .enumerate()
            .map(|(index, journal)| {
                crate::state::journal::tests::source(
                    &store.core().held,
                    journal,
                    mode == 1 || (mode == 2 && index == 0),
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        assert_eq!(
            super::encode(sources.iter().map(|source| source.cursor()), Vec::new()).unwrap().0,
            bytes
        );
    }
    assert_eq!(decoded(&bytes), net(&[&first, &second]));
    assert_eq!(decoded(&bytes)[b"a".as_slice()].2.as_deref(), Some(b"first".as_slice()));
    for (count, branch) in [(i32::MAX, 0), (i32::MIN, 0), (0, i32::MAX), (0, i32::MIN)] {
        let first =
            Journal::new(Vec::<NodeRow<Vec<u8>>>::new(), vec![(b"a".to_vec(), (count, branch))])
                .unwrap();
        let step = if count < 0 || branch < 0 { -1 } else { 1 };
        let second = Journal::new(
            Vec::<NodeRow<Vec<u8>>>::new(),
            vec![(
                b"a".to_vec(),
                (if count == 0 { 0 } else { step }, if branch == 0 { 0 } else { step }),
            )],
        )
        .unwrap();
        let before = collected([&first, &second]).unwrap_err();
        let after = super::encode([first.cursor(), second.cursor()], Vec::new()).unwrap_err();
        assert_eq!(after.kind(), before.kind());
        assert_eq!(format!("{after:?}"), format!("{before:?}"));
    }
}

/// Appends `value` in LEB128.
fn number(bytes: &mut Vec<u8>, mut value: u32) {
    while value >= 0x80 {
        bytes.push(value as u8 | 0x80);
        value >>= 7;
    }
    bytes.push(value as u8);
}

/// Appends `value` in zigzag LEB128.
fn signed(bytes: &mut Vec<u8>, value: i32) {
    number(bytes, ((value << 1) ^ (value >> 31)) as u32);
}

fn buffered<R: Read + Seek>(
    journals: impl IntoIterator<Item = Result<crate::changes::journal::JournalCursor<R>, StoreError>>,
) -> Result<Vec<u8>, StoreError> {
    let mut bytes = Vec::new();
    let mut records = 0u32;
    let mut previous = Vec::new();
    super::merged(journals, |key, count, branch, node| {
        let shared = previous.iter().zip(key).take_while(|(before, byte)| before == byte).count();
        let length = match node {
            Some(node) => node.len() as u32,
            None => 0,
        };
        (
            Compact(shared as u32),
            Compact((key.len() - shared) as u32),
            Compact(length),
            count,
            branch,
        )
            .encode_to(&mut bytes);
        bytes.extend_from_slice(&key[shared..]);
        if let Some(node) = node {
            bytes.extend_from_slice(node);
        }
        previous.clear();
        previous.extend_from_slice(key);
        records += 1;
        Ok(())
    })?;
    if u32::try_from(bytes.len() + TRAILER).is_err() {
        return Err(StoreError::FileTooLarge);
    }
    let count = records.to_le_bytes();
    let crc = crc32c::crc32c_append(crc32c::crc32c(&count), &bytes);
    bytes.extend_from_slice(&count);
    bytes.extend_from_slice(&crc.to_le_bytes());
    bytes.extend_from_slice(&FORMAT);
    #[cfg(test)]
    crate::tests::journals::encoded(bytes.len());
    Ok(bytes)
}

fn write(
    directory: &Path,
    readers: &Arc<Descriptors>,
    writes: &crate::metrics::Writes,
    first: u32,
    bytes: &[u8],
) -> Result<Arc<super::File>, StoreError> {
    let (mut output, temporary) = tempfile::NamedTempFile::new_in(directory.join(super::DIRECTORY))
        .map_err(StoreError::Create)?
        .into_parts();
    output.write_all(bytes).map_err(StoreError::Write)?;
    crate::sync::file(writes.sync, &output, &temporary);
    writes.node_bytes.inc_by(bytes.len() as u64);
    writes.node_syncs.inc();
    let named = path(directory, first);
    temporary.persist(&named).map_err(|error| StoreError::Rename(error.error))?;
    let metadata = output.metadata().map_err(StoreError::Inspect)?;
    Ok(Arc::new(super::File::new(named, first, &metadata, readers)))
}

#[test]
fn surviving_node_output_workspace_is_bounded() {
    let chain = crate::store::backend::tests::Signed::new();
    let sources = shukuzo_test_utils::directory::scratch();
    let store = chain.open(sources.path(), None);
    let directory = shukuzo_test_utils::directory::scratch();
    std::fs::create_dir_all(directory.path().join(super::DIRECTORY)).unwrap();
    let readers = crate::store::tests::descriptors(directory.path(), 4);
    let writes = crate::metrics::Writes::build(crate::sync::testing::observed).unwrap();
    let empty = encode(core::iter::empty::<&Journal>()).unwrap();
    let _ = write(directory.path(), &readers, &writes, 0, &empty).unwrap();
    let base = load(directory.path(), &readers, &BTreeSet::from([0]), 4096).unwrap();
    let mut next = 1;
    for indexed in [false, true] {
        if indexed {
            assert!(base.values().next().unwrap().keys().unwrap().indexed.keys.is_empty());
        }
        for mode in 0..3 {
            let measurements = [16_u32, 64, 256].map(|records| {
                let journals = (0..32_u32).map(|block| {
                    let nodes = (0..records).map(|index| {
                        let mut node = vec![0; 64];
                        node[..4].copy_from_slice(&block.to_be_bytes());
                        node[4..8].copy_from_slice(&index.to_be_bytes());
                        let prefix = [block.to_be_bytes(), index.to_be_bytes()].concat();
                        NodeRow { key: keyed(&prefix, &node), node, count: i32::from(!indexed), branch: 1 }
                    }).collect();
                    Journal::new(nodes, Vec::new()).unwrap()
                }).collect::<Vec<_>>();
                let expected = collected(journals.iter()).unwrap();
                let sources = journals.into_iter().enumerate().map(|(block, journal)| {
                    crate::state::journal::tests::source(&store.core().held, journal, mode == 1 || (mode == 2 && block % 2 == 0)).unwrap()
                }).collect::<Vec<_>>();
                let first = next;
                next += 2;
                let ((before_file, before_nodes), before_peak) = crate::tests::allocated(|| {
                    let bytes = buffered(sources.iter().map(|source| source.cursor())).unwrap();
                    let file = write(directory.path(), &readers, &writes, first, &bytes).unwrap();
                    let mut nodes = base.clone();
                    buffered_extend(&mut nodes, Arc::clone(&file), &bytes, 4096).unwrap();
                    drop(bytes);
                    (file, nodes)
                });
                let reading = crate::tests::journals::Reading::new();
                PAYLOAD_BYTES.set(0);
                let ((file, nodes), peak) = crate::tests::allocated(|| {
                    let file = super::write(directory.path(), &readers, &writes, first + 1, sources.iter().map(|source| source.cursor())).unwrap();
                    let mut nodes = base.clone();
                    extend(&mut nodes, Arc::clone(&file), 4096).unwrap();
                    (file, nodes)
                });
                let counts = reading.counts();
                drop(reading);
                let materialized = PAYLOAD_BYTES.get();
                let output = std::fs::read(path(directory.path(), first + 1)).unwrap();
                writeln!(std::io::stdout().lock(), "node_output records_per_block={records} blocks=32 mode={mode} indexed={indexed} before_peak={before_peak} preparation_peak={peak} cursor_peak={} record_peak={} record_bytes_peak={} writer_buffer_peak={} reader_buffer_peak={} reloads={} output_bytes={}", counts.peak_cursors, counts.peak_records, counts.peak_record_bytes, counts.peak_writer_bytes, counts.peak_reader_bytes, counts.peak, output.len()).unwrap();
                assert_eq!(output, expected);
                assert_eq!(std::fs::read(path(directory.path(), first)).unwrap(), expected);
                assert!(output.len() > 32 * records as usize * 64);
                assert_eq!(counts.encoded_bytes, output.len());
                assert_eq!(decoded(&output).len(), 32 * records as usize);
                assert_eq!((counts.live, counts.live_cursors, counts.live_records), (0, 0, 0));
                assert_eq!((counts.live_writer_bytes, counts.live_reader_bytes), (0, 0));
                assert_eq!(counts.peak, 0);
                assert_eq!(counts.peak_cursors, 32);
                assert_eq!(counts.peak_records, 32);
                assert_eq!(counts.peak_writer_bytes, super::BUFFER);
                assert_eq!(counts.peak_reader_bytes, if indexed { super::BUFFER } else { 0 });
                assert_eq!(materialized, 0);
                if indexed {
                    let keys = nodes.values().next().unwrap().keys().unwrap();
                    assert!(keys.indexed.keys.is_empty());
                    assert!(keys.drained.is_empty());
                } else {
                    let mut node = vec![0; 64];
                    node[..4].copy_from_slice(&31_u32.to_be_bytes());
                    node[4..8].copy_from_slice(&(records - 1).to_be_bytes());
                    let prefix = [31_u32.to_be_bytes(), (records - 1).to_be_bytes()].concat();
                    assert_eq!(super::node(&nodes,&keyed(&prefix, &node)).unwrap(), Some(node));
                }
                drop((before_file, before_nodes, file, nodes));
                (peak, before_peak)
            });
            let control = measurements[0].0;
            for (peak, _) in measurements {
                assert!(peak <= control + 1024, "indexed={indexed} mode={mode}: {measurements:?}");
            }
            assert!(
                measurements[2].1 > control + 1024,
                "the buffered output exceeds the streaming bound: {measurements:?}"
            );
        }
    }
}

#[test]
fn failed_node_output_keeps_no_name_or_metrics() {
    let directory = shukuzo_test_utils::directory::scratch();
    std::fs::create_dir_all(directory.path().join(super::DIRECTORY)).unwrap();
    let readers = crate::store::tests::descriptors(directory.path(), 4);
    let writes = crate::metrics::Writes::build(crate::sync::testing::observed).unwrap();
    let first = Journal::new(
        Vec::<NodeRow<Vec<u8>>>::new(),
        vec![(b"a".to_vec(), (-1, 0)), (b"z".to_vec(), (i32::MAX, 0))],
    )
    .unwrap();
    let last = Journal::new(Vec::<NodeRow<Vec<u8>>>::new(), vec![(b"z".to_vec(), (1, 0))]).unwrap();
    let Err(error) =
        super::write(directory.path(), &readers, &writes, 32, [first.cursor(), last.cursor()])
    else {
        panic!("an overflowing node file was written");
    };
    assert_eq!(error.kind(), crate::ErrorKind::Exhausted);
    assert!(!path(directory.path(), 32).exists());
    assert_eq!(std::fs::read_dir(directory.path().join(super::DIRECTORY)).unwrap().count(), 0);
    assert_eq!(writes.node_syncs.get(), 0);
    assert_eq!(writes.node_bytes.get(), 0);
}

#[test]
fn streamed_index_refuses_payload_corruption_before_installing() {
    use std::os::unix::fs::FileExt as _;
    let directory = shukuzo_test_utils::directory::scratch();
    std::fs::create_dir_all(directory.path().join(super::DIRECTORY)).unwrap();
    let readers = crate::store::tests::descriptors(directory.path(), 4);
    let writes = crate::metrics::Writes::build(crate::sync::testing::observed).unwrap();
    let empty = encode(core::iter::empty::<&Journal>()).unwrap();
    let _ = write(directory.path(), &readers, &writes, 0, &empty).unwrap();
    let mut nodes = load(directory.path(), &readers, &BTreeSet::from([0]), 4096).unwrap();
    assert!(nodes.values().next().unwrap().keys().unwrap().indexed.keys.is_empty());
    let previous = Arc::clone(&nodes.values().next().unwrap().keys);
    let journal = Journal::new(
        vec![NodeRow {
            key: keyed(&[0x70], &vec![7; 128 << 10]),
            node: vec![7; 128 << 10],
            count: 1,
            branch: 0,
        }],
        Vec::new(),
    )
    .unwrap();
    let file = super::write(directory.path(), &readers, &writes, 32, [journal.cursor()]).unwrap();
    let bytes = std::fs::read(path(directory.path(), 32)).unwrap();
    let (body, trailer) = bytes.split_last_chunk::<TRAILER>().unwrap();
    let mut records = Records::new(body, body.len() as u64, *trailer).unwrap();
    let at = records.record().unwrap().unwrap().0.node.unwrap();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&file.path)
        .unwrap()
        .write_all_at(&[8], u64::from(at))
        .unwrap();
    PAYLOAD_BYTES.set(0);
    let error = extend(&mut nodes, file, 4096).unwrap_err();
    assert_eq!(error.kind(), crate::ErrorKind::Backend);
    assert_eq!(PAYLOAD_BYTES.get(), 0);
    let range = nodes.values().next().unwrap();
    assert!(Arc::ptr_eq(&previous, &range.keys));
    assert_eq!(range.files.len(), 1);
    assert!(range.keys().unwrap().indexed.keys.is_empty());
}

/// Many generations share the store's slots in drain, recovery, lookup and close. A
/// publication from before the close can reopen a journal after the descriptor is evicted.
#[cfg(target_os = "linux")]
#[test]
fn unapplied_generations_share_descriptor_slots_and_pin_names() {
    use crate::store::{SEGMENT_BLOCKS, tests::open_descriptors};

    const GENERATIONS: u32 = 64;
    let directory = shukuzo_test_utils::directory::scratch();
    let root = directory.path().canonicalize().unwrap().join(super::DIRECTORY);
    std::fs::create_dir_all(&root).unwrap();
    let readers = crate::store::tests::descriptors(directory.path(), 3);
    let writes = crate::metrics::Writes::build(crate::sync::testing::observed).unwrap();
    let blocks_per_file = GENERATIONS * SEGMENT_BLOCKS;
    let value = vec![7; super::BUFFER + 32];
    let mut nodes = NodeRanges::new_sync();
    for generation in 0..GENERATIONS {
        let first = generation * SEGMENT_BLOCKS;
        let key = keyed(&first.to_be_bytes(), &value);
        let journal = Journal::new(
            vec![NodeRow { key: key.clone(), node: value.clone(), count: 1, branch: 1 }],
            Vec::new(),
        )
        .unwrap();
        let file =
            super::write(directory.path(), &readers, &writes, first, [journal.cursor()]).unwrap();
        extend(&mut nodes, file, blocks_per_file).unwrap();
        assert_eq!(super::node(&nodes, &key).unwrap().as_deref(), Some(value.as_slice()));
        assert!(open_descriptors(&root) <= readers.limit(), "generation {generation}");
    }
    drop(nodes);

    let mut nodes = load(
        directory.path(),
        &readers,
        &(0..GENERATIONS).map(|generation| generation * SEGMENT_BLOCKS).collect(),
        blocks_per_file,
    )
    .unwrap();
    assert_eq!(open_descriptors(&root), readers.limit());
    let database = redb::Database::create(directory.path().join("state.redb")).unwrap();
    let transaction = database.begin_write().unwrap();
    let mut table = transaction.open_table(BRANCHES).unwrap();
    let captured = nodes.clone();
    let range = nodes.get(&0).unwrap();
    apply(range, &mut table).unwrap();
    assert_eq!(table.len().unwrap(), u64::from(GENERATIONS));
    assert_eq!(open_descriptors(&root), readers.limit());

    let key = keyed(&0_u32.to_be_bytes(), &value);
    let file = range.files.get(0).unwrap();
    let first = file.path.clone();
    let retired = parking_lot::Mutex::new(super::Retired::default());
    retired.lock().queue(range);
    readers.remove(&file.identity);
    let _ = nodes.remove_mut(&0);
    assert!(nodes.is_empty());
    super::reap(directory.path(), &readers, &retired).unwrap();
    assert!(first.try_exists().unwrap());
    assert_eq!(super::node(&captured, &key).unwrap().as_deref(), Some(value.as_slice()));
    assert!(open_descriptors(&root) <= readers.limit());
    drop(captured);
    super::reap(directory.path(), &readers, &retired).unwrap();
    assert_eq!(std::fs::read_dir(&root).unwrap().count(), 0);
    assert_eq!(open_descriptors(&root), 0);
}

#[test]
fn node_index_readers_keep_independent_positions() {
    let directory = shukuzo_test_utils::directory::scratch();
    std::fs::create_dir_all(directory.path().join(super::DIRECTORY)).unwrap();
    let readers = crate::store::tests::descriptors(directory.path(), 4);
    let writes = crate::metrics::Writes::build(crate::sync::testing::observed).unwrap();
    let journal = Journal::new(
        [0x70_u8, 0x71]
            .map(|prefix| {
                let node = vec![prefix; 2 * super::BUFFER];
                NodeRow { key: keyed(&[prefix], &node), node, count: 1, branch: 0 }
            })
            .to_vec(),
        Vec::new(),
    )
    .unwrap();
    let file = super::write(directory.path(), &readers, &writes, 32, [journal.cursor()]).unwrap();
    let open = || super::records(&file).unwrap();
    let (mut left, mut right) = (open(), open());
    for _ in 0..2 {
        let (one, one_length) = left.next_indexed().unwrap().unwrap();
        let (two, two_length) = right.next_indexed().unwrap().unwrap();
        assert_eq!(one.node, two.node);
        assert_eq!(one_length, two_length);
        assert_eq!(left.key, right.key);
    }
    assert!(left.next_indexed().unwrap().is_none());
    assert!(right.next_indexed().unwrap().is_none());
}

#[test]
fn node_output_refuses_offset_overflow_before_writing() {
    let mut writer = super::NodeWriter {
        output: Vec::new(),
        at: u32::MAX - TRAILER as u32 - 1,
        crc: 0,
        records: 0,
        previous: Vec::new(),
    };
    let error = writer.record(b"a", 1, 0, Some(b"node")).unwrap_err();
    assert_eq!(error.kind(), crate::ErrorKind::Exhausted);
    assert_eq!(writer.output, Vec::<u8>::new());
    assert_eq!(writer.records, 0);
}

fn buffered_extend(
    nodes: &mut NodeRanges,
    file: Arc<super::File>,
    bytes: &[u8],
    blocks_per_file: u32,
) -> Result<(), StoreError> {
    let first = file.first / blocks_per_file * blocks_per_file;
    let range = match nodes.get(&first) {
        Some(range) => range.clone(),
        None => super::NodeRange::default(),
    };
    let keys = match range.keys.get() {
        Some(keys) => {
            let mut keys = keys.clone();
            let (body, trailer) =
                bytes.split_last_chunk::<TRAILER>().ok_or(StoreError::MalformedRecord)?;
            let records = Records::new(body, body.len() as u64, *trailer)?;
            if crc32c::crc32c_append(crc32c::crc32c(&trailer[..4]), body) != records.expected {
                return Err(StoreError::MalformedRecord);
            }
            super::index(&mut keys, range.files.len(), records)?;
            OnceLock::from(keys)
        }
        None => OnceLock::new(),
    };
    let mut files = range.files;
    files.push_back_mut(file);
    nodes.insert_mut(first, super::NodeRange { keys: Arc::new(keys), files });
    Ok(())
}

#[test]
fn node_file_encoding_refuses_count_and_branch_overflow() {
    let key = keyed(&[0x01], b"node");
    for branch in [false, true] {
        let delta = |value| if branch { (0, value) } else { (value, 0) };
        for (first, second, expected) in [
            (i32::MAX, 1, None),
            (i32::MIN, -1, None),
            (i32::MAX - 1, 1, Some(i32::MAX)),
            (i32::MIN + 1, -1, Some(i32::MIN)),
        ] {
            let journals = [first, second].map(|value| {
                Journal::new(Vec::<NodeRow<Vec<u8>>>::new(), vec![(key.clone(), delta(value))])
                    .unwrap()
            });
            let before = journals.each_ref().map(|journal| journal.bytes().to_vec());
            let result =
                crate::nodes::file::encode(journals.iter().map(Journal::cursor), Vec::new())
                    .map(|(bytes, _)| bytes);
            match expected {
                Some(expected) => {
                    let (count, branch) = delta(expected);
                    assert_eq!(
                        decoded(&result.unwrap()),
                        BTreeMap::from([(key.clone(), (count, branch, None))])
                    );
                }
                None => {
                    let error = result.unwrap_err();
                    assert!(matches!(error, StoreError::CountOverflow), "{error:?}");
                    assert!(error.file().is_none());
                }
            }
            assert_eq!(journals.each_ref().map(|journal| journal.bytes().to_vec()), before);
        }
    }
}

#[test]
fn applying_cancelled_branch_deltas_keeps_existing_rows() {
    READERS.with_borrow_mut(|owners| owners.reserve(16));
    let allocations = [16_u32, 64, 256].map(|records| {
        let directory = shukuzo_test_utils::directory::scratch();
        std::fs::create_dir_all(directory.path().join(super::DIRECTORY)).unwrap();
        let readers = crate::store::tests::descriptors(directory.path(), 4);
        let database = redb::Database::create(directory.path().join("state.redb")).unwrap();
        let transaction = database.begin_write().unwrap();
        let mut table = transaction.open_table(BRANCHES).unwrap();
        let node = vec![7; 64];
        let keys = (0..records)
            .map(|index| keyed(&index.to_be_bytes(), &node))
            .collect::<Vec<_>>();
        for key in &keys {
            let _ = table.insert(key.as_slice(), (1, node.as_slice())).unwrap();
        }
        let writes = crate::metrics::Writes::build(crate::sync::testing::observed).unwrap();
        for (first, branch) in (0u32..).zip([-2, 3, -2, 1]) {
            let journal = if branch > 0 {
                Journal::new(
                    keys.iter()
                        .map(|key| NodeRow { key: key.clone(), node: node.clone(), count: 0, branch })
                        .collect::<Vec<_>>(),
                    Vec::new(),
                )
            } else {
                Journal::new(
                    Vec::<NodeRow<Vec<u8>>>::new(),
                    keys.iter().map(|key| (key.clone(), (0, branch))).collect(),
                )
            }
            .unwrap();
            let _ = super::write(directory.path(), &readers, &writes, first, [journal.cursor()]).unwrap();
        }
        let nodes = load(directory.path(), &readers, &(0..=3).collect(), 32).unwrap();
        let (result, bytes) = crate::tests::allocated_bytes(|| {
            apply(nodes.get(&0).unwrap(), &mut table)
        });
        let allocations = crate::tests::calls();
        result.unwrap();
        writeln!(
            std::io::stdout().lock(),
            "node_apply records_per_file={records} files=4 allocations={allocations} allocated_bytes={bytes}"
        )
        .unwrap();
        assert_eq!(table.len().unwrap(), u64::from(records));
        for key in keys {
            let row = table.get(key.as_slice()).unwrap().unwrap();
            assert_eq!(row.value(), (1, node.as_slice()));
        }
        allocations
    });
    assert!(
        allocations.iter().all(|count| *count == allocations[0]),
        "allocation calls depend on record count: {allocations:?}"
    );
}
