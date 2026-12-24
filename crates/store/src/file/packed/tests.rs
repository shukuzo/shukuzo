mod regions;

use core::mem;
use core::ops::Bound;
use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read as _, Seek as _, SeekFrom, Write as _};
use std::path::Path;

use parity_scale_codec::{Decode as _, Encode as _};
use shukuzo_core::merkle::{Entry, StorageBytes};

use crate::file::packed::{
    Arrays, Binding, Directory, Format, Kind, Packed, Region, RegionKey, RegionRole, directory,
};
use crate::file::raw::paged::rows::KeyRows;
use crate::file::raw::paged::{Keys, Sink, Source};
use crate::file::raw::{self, Claim, Pages, PayloadKind, Reads, Row};
use crate::file::{Domain, Input, Range};
use crate::{ErrorKind, StoreError, tests};

type Result<T> = core::result::Result<T, StoreError>;

const BINDING: &[u8] = b"the outer binding";
const BUDGET: usize = 1 << 30;
/// A paged descriptor's bytes after its domain: five counts, the key, value and header maxima,
/// the dictionary binding and four sections' lengths and CRC32Cs.
const DESCRIPTOR_FIELDS: usize = 5 * 8 + (4 + 4 + 8) + (8 + 4) + 4 * (8 + 4);

/// xorshift64 test values.
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    /// Bytes no page compresses.
    fn bytes(&mut self, len: usize) -> Vec<u8> {
        (0..len).map(|_| self.next() as u8).collect()
    }

    /// Bytes of a few repeated letters, which a Keys dictionary trains on.
    fn letters(&mut self, len: usize) -> Vec<u8> {
        (0..len).map(|_| b"abcdefgh"[(self.next() % 8) as usize]).collect()
    }
}

/// The claim on `bytes`: their identity and their footer's CRC32C.
fn claim(bytes: &[u8]) -> Claim {
    let mut input = bytes;
    Claim {
        file: crate::File::import(&mut input).unwrap(),
        footer_crc: u32::from_le_bytes(bytes[bytes.len() - 4..].try_into().unwrap()),
    }
}

fn packed_open(bytes: &[u8], binding: &[u8], budget: usize) -> Result<Directory> {
    let mut file = tempfile::tempfile().map_err(crate::error::access(Path::new("packed")))?;
    file.write_all(bytes).map_err(StoreError::Write)?;
    let claim = claim(bytes);
    Directory::open(&file, claim.file, claim.footer_crc, binding, budget)
}

fn bytes_of(file: &mut std::fs::File) -> Vec<u8> {
    let mut bytes = Vec::new();
    file.rewind().unwrap();
    let _ = file.read_to_end(&mut bytes).unwrap();
    bytes
}

/// The changes region of the child entry named by `ordinal`, from block 1.
fn child(ordinal: u32) -> RegionKey {
    RegionKey {
        entry: Some(Entry::Child(ordinal.to_be_bytes().into())),
        role: RegionRole::Changes,
        from: 1,
    }
}

/// The directory record of a region `key` at `base` of `length` bytes whose paged descriptor
/// over `domain` declares no counts, maxima, dictionary or sections.
fn record(key: &RegionKey, base: u64, length: u64, domain: Domain) -> Vec<u8> {
    let mut record = key.encode();
    (base, length, domain).encode_to(&mut record);
    record.extend([0; DESCRIPTOR_FIELDS]);
    record
}

/// A packed file over `domain` whose payload is empty and whose directory is one leaf of
/// `records`.
fn one_leaf(domain: Domain, records: &[Vec<u8>]) -> Vec<u8> {
    crate::testing::leaf_file(BINDING, &[], domain, records)
}

/// Rewrites the CRC32C of the footer `bytes` end with, after an edit to its fields.
fn rewrite_footer_crc(bytes: &mut [u8]) {
    let end = bytes.len();
    let crc = raw::checksum(&bytes[end - directory::PACKED_FOOTER..end - 4]);
    bytes[end - 4..].copy_from_slice(&crc.to_le_bytes());
}

/// A packed file over `domain` of `regions`, each pushed from its rows in order: the file, its
/// claim and the writer's directory.
fn pushed<Regions: IntoIterator<Item = (RegionKey, Vec<Row>)>>(
    pending: &Path,
    domain: Domain,
    regions: Regions,
) -> (std::fs::File, Claim, Directory) {
    let mut output = tempfile::tempfile().unwrap();
    let mut writer = Packed::try_new(pending, BINDING, domain, BUDGET, &mut output).unwrap();
    for (key, rows) in regions {
        writer = writer.push(key, domain, &rows).unwrap();
    }
    let (claim, directory, _) = writer.finish().unwrap();
    (output, claim, directory)
}

/// The logical writes per block `pages` counts from its entries and array pages.
fn counted(pages: &mut Pages<'_>) -> BTreeMap<u32, u32> {
    let mut counts = BTreeMap::new();
    pages
        .logical_counts(|block, writes| {
            *counts.entry(block).or_insert(0) += writes;
            Ok(())
        })
        .unwrap();
    counts
}

#[test]
fn physical_declarations_bind_kind_range_chain_and_n() {
    let chain = sp_core::H256::repeat_byte(7);
    for (kind, range, (first, last)) in [
        (Kind::Changes, Range::Changes(32..=63), (32, 63)),
        (Kind::Snapshot, Range::Snapshot(63), (63, 63)),
        (Kind::Merkle, Range::Changes(32..=63), (31, 63)),
        (Kind::Merkle, Range::Snapshot(63), (63, 63)),
        (Kind::Bodies, Range::Changes(32..=63), (32, 63)),
        (Kind::Bodies, Range::Snapshot(63), (63, 63)),
        (Kind::Block, Range::Changes(32..=63), (32, 63)),
        (Kind::Index, Range::Changes(32..=63), (32, 63)),
        (Kind::Index, Range::Snapshot(63), (63, 63)),
    ] {
        let bytes = Binding { chain, kind, range: range.clone() }.bytes(32);
        let found = Binding::read(&bytes, &chain, 32).unwrap();
        assert_eq!(
            (found.kind, found.range.clone(), found.domain()),
            (kind, range, Domain { first, last })
        );
        assert!(matches!(
            Binding::read(&bytes, &sp_core::H256::repeat_byte(8), 32).unwrap_err(),
            StoreError::BindingMismatch
        ));
        assert!(matches!(
            Binding::read(&bytes, &chain, 64).unwrap_err(),
            StoreError::BindingMismatch
        ));
        let mut trailing = bytes.clone();
        trailing.push(0);
        assert!(matches!(
            Binding::read(&trailing, &chain, 32).unwrap_err(),
            StoreError::BindingMismatch
        ));
        let mut zero = bytes;
        let end = zero.len();
        zero[end - 4..].fill(0);
        assert!(matches!(
            Binding::read(&zero, &chain, 0).unwrap_err(),
            StoreError::BindingMismatch
        ));
    }
    for (kind, range) in [
        (Kind::Changes, Range::Snapshot(63)),
        (Kind::Block, Range::Snapshot(63)),
        (Kind::Snapshot, Range::Changes(32..=63)),
        (Kind::Changes, Range::Changes(31..=32)),
        (Kind::Changes, Range::Changes(core::ops::RangeInclusive::new(33, 32))),
    ] {
        assert!(matches!(
            Binding::read(&Binding { chain, kind, range }.bytes(32), &chain, 32).unwrap_err(),
            StoreError::BindingMismatch
        ));
    }
    let mut index = Binding { chain, kind: Kind::Index, range: Range::Changes(32..=63) }.bytes(32);
    index[33] = 2;
    assert!(matches!(Binding::read(&index, &chain, 32).unwrap_err(), StoreError::BindingMismatch));
    assert_eq!(
        crate::file::Kind::decode(&mut [4_u8].as_slice()).unwrap_err().to_string(),
        "invalid Kind variant"
    );

    let mut binding =
        Binding { chain, kind: Kind::Block, range: Range::Changes(32..=63) }.bytes(32);
    let _ = Binding::read(&binding, &chain, 32).unwrap();
    binding[32] = 6;
    assert!(matches!(Binding::read(&binding, &chain, 32).unwrap_err(), StoreError::Decode(_)));
}

/// A directory binds its regions' key order and extents, and its footer every field, over a
/// byte input written without the writer.
#[test]
fn packed_directory_binds_region_extents() {
    let base = BINDING.len() as u64;
    let first = record(&child(0), base, 0, Domain { first: 1, last: 2 });
    let bytes = one_leaf(
        Domain { first: 1, last: 2 },
        &[first.clone(), record(&child(1), base, 0, Domain { first: 1, last: 2 })],
    );
    let opened = packed_open(&bytes, BINDING, BUDGET).unwrap();
    assert_eq!(opened.len(), 2);
    assert!(!opened.is_empty());
    assert!(matches!(
        packed_open(&bytes, b"another binding", BUDGET).err().unwrap(),
        StoreError::MalformedPage
    ));
    assert_eq!(
        packed_open(&bytes, BINDING, directory::PACKED_FOOTER).err().unwrap().kind(),
        ErrorKind::Exhausted
    );
    for (second, refusal) in [
        (record(&child(0), base, 0, Domain { first: 1, last: 2 }), StoreError::InvalidOrder),
        (record(&child(1), 0, 0, Domain { first: 1, last: 2 }), StoreError::InvalidExtent),
        (record(&child(1), u64::MAX, 0, Domain { first: 1, last: 2 }), StoreError::InvalidExtent),
        (
            record(&child(1), base, u64::MAX, Domain { first: 1, last: 2 }),
            StoreError::InvalidExtent,
        ),
    ] {
        let altered = one_leaf(Domain { first: 1, last: 2 }, &[first.clone(), second]);
        let error = packed_open(&altered, BINDING, BUDGET).err().unwrap();
        assert_eq!(mem::discriminant(&error), mem::discriminant(&refusal));
    }
    // The magic, the payload length, the directory root's CRC32C and the first reserved byte.
    let at = bytes.len() - directory::PACKED_FOOTER;
    for (field, refusal) in [
        (0, StoreError::MalformedPage),
        (28, StoreError::InvalidExtent),
        (68, StoreError::ChecksumMismatch),
        (73, StoreError::MalformedPage),
    ] {
        let mut altered = bytes.clone();
        altered[at + field] ^= 1;
        rewrite_footer_crc(&mut altered);
        let error = packed_open(&altered, BINDING, BUDGET).err().unwrap();
        assert_eq!(mem::discriminant(&error), mem::discriminant(&refusal), "footer byte {field}");
    }
}

/// Opening and visiting a directory larger than the budget holds one page per level.
#[test]
fn packed_directory_walk_is_bounded_by_pages() {
    let base = BINDING.len() as u64;
    let mut directory = Vec::new();
    let mut children = Vec::new();
    let mut largest = 0;
    for leaf in 0_u32..128 {
        let mut page = vec![0_u8];
        page.extend(8_u32.to_le_bytes());
        for ordinal in leaf * 8..leaf * 8 + 8 {
            let encoded = record(&child(ordinal), base, 0, Domain { first: 1, last: 2 });
            largest = encoded.len() as u32;
            page.extend(largest.to_le_bytes());
            page.extend(encoded);
        }
        (directory.len() as u64, page.len() as u32, raw::checksum(&page)).encode_to(&mut children);
        let fence = child(leaf * 8).encode();
        children.extend((fence.len() as u32).to_le_bytes());
        children.extend(fence);
        directory.extend(page);
    }
    let root_at = directory.len() as u64;
    let mut top = vec![1_u8];
    top.extend(128_u32.to_le_bytes());
    top.extend(children);
    directory.extend(&top);
    let mut bytes = BINDING.to_vec();
    bytes.extend(&directory);
    bytes.extend(crate::testing::footer((
        ((1_u32, 2_u32), (base, raw::checksum(BINDING))),
        (0_u64, directory.len() as u64, 1024_u64, largest),
        (root_at, top.len() as u32, raw::checksum(&top), 2_u8),
    )));
    assert!(directory.len() > 64 << 10);
    let mut file = tempfile::tempfile().unwrap();
    file.write_all(&bytes).unwrap();
    let claim = claim(&bytes);
    let mut opened =
        Directory::open(&file, claim.file, claim.footer_crc, BINDING, 64 << 10).unwrap();
    let mut count = 0_u32;
    opened
        .visit(&file, |region| {
            assert_eq!(region.key(), &child(count));
            assert_eq!(region.extent(), base..base);
            assert_eq!(region.domain(), Domain { first: 1, last: 2 });
            assert_eq!(region.rows(), 0);
            count += 1;
            Ok(())
        })
        .unwrap();
    assert_eq!(count, 1024);
}

/// An Index region whose path holds many segments decodes within its descriptor's bound when
/// written, validated, found and visited; excess owner claims are refused before allocation.
#[test]
fn packed_index_directory_bounds_decoded_path_owners() {
    let key = RegionKey {
        entry: Some(Entry::Index(scale_info::Path { segments: vec!["x".to_owned(); 128] })),
        role: RegionRole::IndexChanges,
        from: 1,
    };
    let pending = shukuzo_test_utils::directory::scratch();
    let (output, claim, _) =
        pushed(pending.path(), Domain { first: 1, last: 2 }, [(key.clone(), Vec::new())]);
    let mut directory =
        Directory::open(&output, claim.file, claim.footer_crc, BINDING, BUDGET).unwrap();
    let found = directory.get(&output, &key, &Bound::Included(&[])).unwrap().unwrap();
    assert_eq!(found.region().key(), &key);
    assert_eq!(found.region().fence_len(), key.encoded_size());
    let mut visited = Vec::new();
    directory
        .visit(&output, |region| {
            visited.push(region.key().clone());
            Ok(())
        })
        .unwrap();
    assert_eq!(visited.as_slice(), core::slice::from_ref(&key));

    let encoded = record(&key, BINDING.len() as u64, 0, Domain { first: 1, last: 2 });
    let (decoded, bytes_allocated) =
        tests::allocated_bytes(|| Region::read(&mut encoded.as_slice()).unwrap());
    assert_eq!(decoded.key(), &key);
    let owners = 128 * (size_of::<String>() + 1);
    assert!(bytes_allocated <= owners, "decoded path allocated {bytes_allocated}");

    let bytes = one_leaf(Domain { first: 1, last: 2 }, core::slice::from_ref(&encoded));
    let page = 1 + size_of::<u32>() + size_of::<u32>() + encoded.len();
    let budget = directory::PACKED_FOOTER + page + encoded.len() * (size_of::<String>() + 1);
    assert_eq!(packed_open(&bytes, BINDING, budget).unwrap().len(), 1);
    let error = packed_open(&bytes, BINDING, budget - 1).err().unwrap();
    assert_eq!(error.kind(), ErrorKind::Exhausted);

    let prefix = Some(Entry::Index(scale_info::Path { segments: Vec::new() })).encode();
    assert_eq!(prefix.last(), Some(&0));
    for count in [u32::from(u16::MAX), u32::MAX] {
        let mut claimed = prefix[..prefix.len() - 1].to_vec();
        parity_scale_codec::Compact(count).encode_to(&mut claimed);
        let (result, peak) = tests::allocated(|| Region::read(&mut claimed.as_slice()));
        let error = result.err().unwrap();
        assert_eq!(error.kind(), ErrorKind::Source);
        assert!(
            matches!(&error, StoreError::Decode(source) if source.to_string().contains("Heap memory limit exceeded while decoding")),
            "{count} owners: {error:?}"
        );
        assert!(peak < owners, "{count} owners allocated {peak} bytes");
    }
}

/// A region's role decides its entry and source start, its domain lies in its file's, and an
/// empty region's descriptor declares nothing.
#[test]
fn packed_roles_domains_and_empty_regions_are_checked() {
    let base = BINDING.len() as u64;
    let entry = Some(Entry::Child(b"child".as_slice().into()));
    let snapshot = RegionKey { entry: entry.clone(), role: RegionRole::Snapshot, from: 2 };
    let refusal = |records: &[Vec<u8>]| {
        mem::discriminant(
            &packed_open(&one_leaf(Domain { first: 1, last: 2 }, records), BINDING, BUDGET)
                .err()
                .unwrap(),
        )
    };
    let valid = record(&snapshot, base, 0, Domain { first: 1, last: 2 });
    assert_eq!(
        packed_open(
            &one_leaf(Domain { first: 1, last: 2 }, core::slice::from_ref(&valid)),
            BINDING,
            BUDGET
        )
        .unwrap()
        .len(),
        1
    );
    for (role, from, entry, refused) in [
        (RegionRole::Snapshot, 0, entry.clone(), StoreError::MalformedPage),
        (RegionRole::Snapshot, 3, entry.clone(), StoreError::MalformedPage),
        (RegionRole::Changes, 2, entry.clone(), StoreError::MalformedPage),
        (RegionRole::Changes, 1, None, StoreError::MalformedPage),
        (RegionRole::IndexChanges, 1, entry.clone(), StoreError::MalformedPage),
        (RegionRole::Block, 1, entry.clone(), StoreError::MalformedPage),
    ] {
        let key = RegionKey { entry, role, from };
        assert_eq!(
            refusal(&[record(&key, base, 0, Domain { first: 1, last: 2 })]),
            mem::discriminant(&refused),
            "{key:?}"
        );
    }
    for ((first, last), refused) in [
        ((0, 2), StoreError::MalformedPage),
        ((1, 3), StoreError::MalformedPage),
        ((2, 1), StoreError::MalformedPage),
    ] {
        assert_eq!(
            refusal(&[record(&snapshot, base, 0, Domain { first, last })]),
            mem::discriminant(&refused),
            "{first}..={last}"
        );
    }
    // A reversed domain is refused as a domain, even where the source starts at its first block.
    let changes = RegionKey { entry, role: RegionRole::Changes, from: 2 };
    assert_eq!(
        refusal(&[record(&changes, base, 0, Domain { first: 2, last: 1 })]),
        mem::discriminant(&StoreError::MalformedPage)
    );
    // Counts, maxima, the dictionary binding and each section's length and CRC32C of an empty
    // region.
    let metadata = valid.len() - DESCRIPTOR_FIELDS;
    for field in [0, 8, 16, 24, 32, 40, 44, 48, 56, 64, 68, 76, 80, 88, 92, 100, 104, 112] {
        let mut altered = valid.clone();
        altered[metadata + field] = 1;
        let refused = if matches!(field, 68 | 80 | 92 | 104) {
            StoreError::InvalidExtent
        } else {
            StoreError::MalformedPage
        };
        assert_eq!(refusal(&[altered]), mem::discriminant(&refused), "descriptor byte {field}");
    }
}

#[test]
fn packed_writer_streams_each_source_and_returns_exact_rows() {
    let pending = shukuzo_test_utils::directory::scratch();
    let mut output = tempfile::tempfile().unwrap();
    let mut writer =
        Packed::try_new(pending.path(), BINDING, Domain { first: 1, last: 2 }, BUDGET, &mut output)
            .unwrap();
    let mut expected = Vec::new();
    let mut facts = Vec::new();
    let mut consumed = 0;
    for entry in 0_u8..3 {
        let value = vec![entry; 100_000];
        let rows = vec![
            raw::storage(b"a", 1, Some(StorageBytes::inline(&value)), BUDGET).unwrap(),
            raw::storage(b"a", 2, None, BUDGET).unwrap(),
            raw::storage(b"b", 1, Some(StorageBytes::hashed(&[entry; 32])), BUDGET).unwrap(),
        ];
        let key = RegionKey {
            entry: Some(Entry::Child(vec![entry].into())),
            role: RegionRole::Changes,
            from: 1,
        };
        let (next, fact) = writer
            .append(
                key,
                Domain { first: 1, last: 2 },
                Arrays::Absent,
                Source::Rows(&mut |sink| {
                    rows.iter().cloned().try_for_each(|row| {
                        consumed += 1;
                        sink(row)
                    })
                }),
            )
            .unwrap();
        writer = next;
        facts.push(fact);
        expected.push(rows);
    }
    let (claim, directory, finished) = writer.finish().unwrap();
    assert_eq!(consumed, 9);
    assert_eq!(directory.len(), 3);
    output.rewind().unwrap();
    assert_eq!(crate::File::import(&mut output).unwrap(), claim.file);
    let mut opened =
        Directory::open(&output, claim.file, claim.footer_crc, BINDING, BUDGET).unwrap();
    let mut count = 0_u8;
    opened
        .visit(&output, |region| {
            assert_eq!(region.key().entry, Some(Entry::Child(vec![count].into())));
            assert_eq!(region.rows(), 3);
            count += 1;
            Ok(())
        })
        .unwrap();
    assert_eq!(count, 3);
    for (fact, rows) in facts.into_iter().zip(expected) {
        assert_eq!(fact.region.rows(), 3);
        assert_eq!(fact.blocks, BTreeMap::from([(1, 2), (2, 1)]));
        let reader = finished.reader(&fact.region).unwrap();
        assert_eq!(
            reader.reads().span_requests,
            1,
            "a written region's reader reads only its PageIndex"
        );
        let read = KeyRows::new(reader, 1..=2, None);
        assert_eq!(tests::read_rows(read).unwrap(), rows);
    }
}

#[test]
fn packed_region_and_directory_counts_do_not_hold_payloads_or_pages() {
    let pending = shukuzo_test_utils::directory::scratch();
    for payload in [0, 1 << 20] {
        let value = vec![7_u8; payload];
        let counts: [u32; 2] = if payload == 0 { [32, 4096] } else { [8, 128] };
        let peaks = counts.map(|regions| {
            let mut output = tempfile::tempfile().unwrap();
            let (result, peak) = tests::allocated(|| -> Result<_> {
                let mut writer = Packed::try_new(
                    pending.path(),
                    BINDING,
                    Domain { first: 1, last: 1 },
                    BUDGET,
                    &mut output,
                )?;
                for ordinal in 0_u32..regions {
                    let mut name = vec![b'k'; 1024];
                    name[..4].copy_from_slice(&ordinal.to_be_bytes());
                    let key = RegionKey {
                        entry: Some(Entry::Child(name.into())),
                        role: RegionRole::Changes,
                        from: 1,
                    };
                    let rows = match payload {
                        0 => Vec::new(),
                        _ => {
                            vec![raw::storage(b"k", 1, Some(StorageBytes::inline(&value)), BUDGET)?]
                        }
                    };
                    writer = writer.push(key, Domain { first: 1, last: 1 }, &rows)?;
                }
                writer.finish()
            });
            let (claim, _, _) = result.unwrap();
            let directory =
                Directory::open(&output, claim.file, claim.footer_crc, BINDING, BUDGET).unwrap();
            assert_eq!(directory.len(), u64::from(regions));
            println!("packed regions={regions} peak={peak} largest_value={payload}");
            peak
        });
        assert!(peaks[1] <= peaks[0] + (128 << 10), "packed directory/payload growth: {peaks:?}");
    }
}

const ROWS: u32 = 1025;
const VALUE: usize = 256 << 10;
const WORKSPACE: usize = (24 << 20) + 4 * VALUE;

/// A packed file eight times the writer's workspace bound keeps every row while the writer stays
/// within that bound: a writer that held a region's rows or compressed pages in memory exceeds it,
/// and its 1,025 rows cross a 1,024-row read.
#[test]
fn packed_large_file_preserves_rows_with_bounded_workspace() {
    // Distinct random values keep every page incompressible, so the file holds every value's bytes.
    let value = |key: u32| Random(41 + u64::from(key)).bytes(VALUE);
    let pending = shukuzo_test_utils::directory::scratch();
    let mut output = tempfile::tempfile().unwrap();
    let mut consumed = 0;
    let (result, peak) = tests::allocated(|| -> Result<_> {
        let mut source = |sink: &mut Sink<'_>| {
            (0..ROWS).try_for_each(|key| {
                consumed += 1;
                sink(raw::storage(
                    &key.to_be_bytes(),
                    1,
                    Some(StorageBytes::inline(&value(key))),
                    BUDGET,
                )?)
            })
        };
        let (writer, facts) = Packed::try_new(
            pending.path(),
            BINDING,
            Domain { first: 1, last: 1 },
            BUDGET,
            &mut output,
        )?
        .train_keys(|sampling| {
            sampling.region(
                PayloadKind::Storage,
                Domain { first: 1, last: 1 },
                Source::Rows(&mut source),
            )
        })?
        .append(
            RegionKey {
                entry: Some(Entry::Child(b"large".as_slice().into())),
                role: RegionRole::Changes,
                from: 1,
            },
            Domain { first: 1, last: 1 },
            Arrays::Absent,
            Source::Rows(&mut source),
        )?;
        let (claim, directory, finished) = writer.finish()?;
        Ok((claim, directory, finished, facts))
    });
    let (claim, _, finished, facts) = result.unwrap();
    // The region exceeds its dictionary sample, so its source is read twice.
    assert_eq!(consumed, 2 * ROWS);
    assert!(claim.file.bytes() > 8 * WORKSPACE as u64);
    assert!(peak <= WORKSPACE, "peak={peak}");
    println!("large file={} peak={peak} largest_value={VALUE}", claim.file.bytes());
    output.rewind().unwrap();
    assert_eq!(crate::File::import(&mut output).unwrap(), claim.file);
    let (opened, peak) = tests::allocated(|| {
        Directory::open(&output, claim.file, claim.footer_crc, BINDING, 1 << 20)
    });
    let mut directory = opened.unwrap();
    // The file's Keys dictionary region precedes the storage region.
    assert_eq!(directory.len(), 2);
    assert!(peak < 1 << 20, "declaration peak={peak}");
    for length in [claim.file.bytes() - 1, claim.file.bytes() + 1, u64::MAX] {
        let changed =
            crate::File::decode(&mut (claim.file.hash(), length).encode().as_slice()).unwrap();
        let (result, peak) = tests::allocated(|| {
            Directory::open(&output, changed, claim.footer_crc, BINDING, 1 << 20)
        });
        assert!(matches!(result.err().unwrap(), StoreError::InvalidExtent));
        assert!(peak < 1 << 20, "false length allocation={peak}");
    }
    let mut regions = Vec::new();
    directory
        .visit(&output, |region| {
            regions.push((region.key().role, region.rows()));
            Ok(())
        })
        .unwrap();
    assert_eq!(regions, [(RegionRole::Dictionary, 0), (RegionRole::Changes, u64::from(ROWS))]);
    let mut rows = KeyRows::new(finished.reader(&facts.region).unwrap(), 1..=1, None);
    let mut ordinal = 0_u32;
    while let Some(required) = rows.required().unwrap() {
        assert!(required <= 32 << 20, "row workspace={required}");
        for row in rows.read(required).unwrap().unwrap() {
            assert_eq!(row.key(), ordinal.to_be_bytes());
            assert_eq!(
                row,
                raw::storage(
                    &ordinal.to_be_bytes(),
                    1,
                    Some(StorageBytes::inline(&value(ordinal))),
                    BUDGET
                )
                .unwrap()
            );
            ordinal += 1;
        }
    }
    assert_eq!(ordinal, ROWS);
}

#[test]
fn index_binding_stays_in_one_top_span() {
    let chain = sp_core::H256::repeat_byte(7);
    let read = |kind, blocks| {
        let binding = Binding { chain, kind, range: Range::Changes(blocks) };
        Binding::read(&binding.bytes(4096), &chain, 4096)
    };
    let top = crate::file::packed::TOP;
    let blocks = 32..=top - 1;
    assert_eq!(read(Kind::Index, blocks.clone()).unwrap().range.blocks(), blocks);
    for (kind, range) in [(Kind::Index, top - 1..=top), (Kind::Changes, blocks)] {
        assert!(matches!(read(kind, range), Err(StoreError::BindingMismatch)));
    }
}

#[test]
fn index_parts_seek_across_directory_leaves() {
    let pending = shukuzo_test_utils::directory::scratch();
    let store =
        crate::store::tests::open(pending.path(), &[shukuzo_test_support::spec::small_genesis()]);
    let chain = store.chain().genesis_hash();
    let range = Range::Changes(1..=2);
    let binding = Binding { chain, kind: Kind::Index, range: range.clone() };
    let bytes = binding.bytes(store.chain().blocks_per_file());
    let domain = binding.domain();
    let entry = Entry::Index(scale_info::Path { segments: vec!["keys".to_owned()] });
    let kind = crate::file::Kind::Storage(crate::file::Storage::Changes(entry));
    let key = RegionKey::of(&kind, &range);
    let mut output = tempfile::NamedTempFile::new_in(pending.path()).unwrap();
    let packed =
        Packed::try_new(pending.path(), &bytes, domain, BUDGET, output.as_file_mut()).unwrap();
    // A page holds 31 of these rows. Two directory keys alone exceed one leaf.
    let boundary = 31 * 256_u32;
    let member = |ordinal: u32| [vec![1; 2044], ordinal.to_be_bytes().to_vec()].concat();
    let (packed, facts) = packed
        .append(
            key,
            domain,
            Arrays::Absent,
            Source::Rows(&mut |sink| {
                for ordinal in 0..boundary {
                    sink(raw::storage(
                        &member(ordinal),
                        1,
                        Some(StorageBytes::inline(&[1, 0])),
                        BUDGET,
                    )?)?;
                }
                // One full part, then a short prefix and a long value of the next member.
                let page = raw::paged::PAGE;
                for (ordinal, block, bytes) in
                    [(boundary, 1, 255 * page), (boundary + 1, 1, 10), (boundary + 1, 2, page)]
                {
                    sink(raw::storage(
                        &member(ordinal),
                        block,
                        Some(StorageBytes::inline(&vec![1; bytes - 1])),
                        BUDGET,
                    )?)?;
                }
                Ok(())
            }),
        )
        .unwrap();
    assert_eq!(facts.blocks[&1], boundary + 2);
    assert_eq!(facts.blocks[&2], 1);
    let (claim, _, _) = packed.finish().unwrap();
    let directory =
        Directory::open(output.as_file(), claim.file, claim.footer_crc, &bytes, BUDGET).unwrap();
    assert_eq!((directory.len(), directory.footer.height), (3, 2));
    let _ = output.persist(store.core().shared.directory.join(claim.file.name())).unwrap();
    let record = crate::file::Record {
        file: claim.file,
        range,
        crc: claim.footer_crc,
        writes: crate::file::LogicalWrites::default(),
    };
    let pin = crate::pin::open_row(store.core(), &chain, &kind, 1, &record).unwrap();
    let middle = Region::position(&member(boundary), 1).unwrap();
    let last = Region::position(&member(boundary + 1), 1).unwrap();
    // Keep the outer parts first. The gap between them must still descend.
    for (bound, first, next, pages, reads, ordinal) in [
        (Bound::Included(&[][..]), &[][..], Some(&middle), 256, 4, 0),
        (Bound::Included(last.as_slice()), &last, None, 3, 2, boundary + 1),
        (Bound::Excluded(last.as_slice()), &middle, Some(&last), 256, 2, boundary),
        (Bound::Included(middle.as_slice()), &middle, Some(&last), 256, 0, boundary),
        (Bound::Excluded(middle.as_slice()), &[], Some(&middle), 256, 0, boundary - 1),
    ] {
        let (found, opening) = pin.part(&bound).unwrap();
        assert_eq!(found.region().first, first);
        assert_eq!(found.next_part(), next.map(Vec::as_slice));
        assert_eq!(found.region().descriptor().unwrap().counts.pages, pages);
        assert_eq!(opening.span_requests, reads);
        let mut reader = pin.opened(&found, opening, BUDGET).unwrap();
        assert!(reader.point_at(&member(ordinal), 1, |_| Ok(())).unwrap().is_some());
    }
}

#[test]
fn packed_directory_lookup_reads_at_most_its_height() {
    let pending = shukuzo_test_utils::directory::scratch();
    let (mut output, claim, _) = pushed(
        pending.path(),
        Domain { first: 1, last: 2 },
        (0..8192).map(|ordinal| (child(ordinal * 2), Vec::new())),
    );
    let mut directory =
        Directory::open(&output, claim.file, claim.footer_crc, BINDING, BUDGET).unwrap();
    assert!(directory.footer.height >= 3);
    for ordinal in [0, 1, 2, 8191, 16382, 16383, 16384] {
        directory.reads = Reads::default();
        let expected = child(ordinal);
        let found = directory.get(&output, &expected, &Bound::Included(&[])).unwrap();
        assert_eq!(
            found.as_ref().map(|found| found.region().key()),
            (ordinal < 16384 && ordinal % 2 == 0).then_some(&expected)
        );
        assert!(
            directory.reads.span_requests <= u64::from(directory.footer.height),
            "lookup read {} pages for height {}",
            directory.reads.span_requests,
            directory.footer.height
        );
    }
    let _ = output
        .seek(SeekFrom::Start(
            directory.footer.binding.0 + directory.footer.payload + directory.footer.root.at,
        ))
        .unwrap();
    output.write_all(&[u8::MAX]).unwrap();
    assert!(matches!(
        directory.get(&output, &child(0), &Bound::Included(&[])),
        Err(StoreError::ChecksumMismatch)
    ));
    assert!(matches!(
        directory.visit(&output, |_| Ok(())).unwrap_err(),
        StoreError::ChecksumMismatch
    ));
}

#[test]
fn pinned_lookup_checks_only_its_directory_path() {
    let pending = shukuzo_test_utils::directory::scratch();
    let store =
        crate::store::tests::open(pending.path(), &[shukuzo_test_support::spec::small_genesis()]);
    let chain = store.chain().genesis_hash();
    let range = Range::Changes(1..=2);
    let binding = Binding { chain, kind: Kind::Changes, range: range.clone() };
    let mut output = tempfile::NamedTempFile::new_in(pending.path()).unwrap();
    let mut writer = Packed::try_new(
        pending.path(),
        &binding.bytes(store.chain().blocks_per_file()),
        binding.domain(),
        BUDGET,
        output.as_file_mut(),
    )
    .unwrap();
    let rows = [raw::storage(b"k", 2, Some(StorageBytes::inline(b"value")), BUDGET).unwrap()];
    for ordinal in 0..64 {
        writer = writer.push(child(ordinal), binding.domain(), &rows).unwrap();
    }
    let (claim, directory, _) = writer.finish().unwrap();
    assert!(directory.footer.height > 1);
    let first_leaf = directory.footer.binding.0 + directory.footer.payload;
    let _ = output.seek(SeekFrom::Start(first_leaf)).unwrap();
    output.write_all(&[u8::MAX]).unwrap();
    let _ = output.persist(store.core().shared.directory.join(claim.file.name())).unwrap();
    let record = crate::file::Record {
        file: claim.file,
        range,
        crc: claim.footer_crc,
        writes: crate::file::LogicalWrites::default(),
    };
    let pin = |ordinal| {
        let entry = child(ordinal).entry.unwrap();
        let kind = crate::file::Kind::Storage(crate::file::Storage::Changes(entry));
        crate::pin::open_row(store.core(), &chain, &kind, 1, &record).unwrap()
    };
    let mut reader = pin(63).into_raw(BUDGET).unwrap();
    assert_eq!(reader.point_at(b"k", 2, |_| Ok(())).unwrap().unwrap().1, rows[0].payload());
    let error = pin(0).into_raw(BUDGET).err().unwrap();
    assert_eq!(error.kind(), ErrorKind::Damaged);
    assert!(store.core().shared.checked.lock().is_damaged(&claim.file.hash()));
}

#[test]
fn packed_directory_refuses_incorrect_first_keys() {
    for (regions, height) in [(64, 2), (8192, 3)] {
        let pending = shukuzo_test_utils::directory::scratch();
        let (mut output, _, directory) = pushed(
            pending.path(),
            Domain { first: 1, last: 2 },
            (0..regions).map(|ordinal| (child(ordinal), Vec::new())),
        );
        assert_eq!(directory.footer.height, height);
        let mut footer = directory.footer;
        let mut bytes = bytes_of(&mut output);
        let at = (footer.binding.0 + footer.payload + footer.root.at) as usize;
        let page = &mut bytes[at..at + footer.root.len as usize];
        let fence_at = directory::DIRECTORY_PAGE_HEADER + directory::DIRECTORY_CHILD_BYTES;
        let length = raw::u32le(&mut &page[fence_at..]).unwrap() as usize;
        let wrong = child(u32::MAX).encode();
        assert_eq!(wrong.len(), length);
        page[fence_at + 4..fence_at + 4 + length].copy_from_slice(&wrong);
        footer.root.crc = raw::checksum(page);
        let at = bytes.len() - directory::PACKED_FOOTER;
        bytes[at..].copy_from_slice(&footer.encode().0);
        let error = packed_open(&bytes, BINDING, BUDGET).err().unwrap();
        assert!(matches!(error, StoreError::MalformedPage));
    }
}

#[test]
fn packed_staging_empty_regions() {
    let pending = shukuzo_test_utils::directory::scratch();
    let mut output = std::fs::File::options()
        .create_new(true)
        .read(true)
        .write(true)
        .open(pending.path().join("output"))
        .unwrap();
    let mut writer =
        Packed::try_new(pending.path(), BINDING, Domain { first: 1, last: 1 }, BUDGET, &mut output)
            .unwrap();
    for ordinal in 0_u32..4096 {
        writer = writer.push(child(ordinal), Domain { first: 1, last: 1 }, &[]).unwrap();
    }
    let (_, mut directory, _) = writer.finish().unwrap();
    let mut seen = 0_u32;
    directory
        .visit(&output, |region| {
            assert_eq!(region.key(), &child(seen));
            assert_eq!(region.rows(), 0);
            seen += 1;
            Ok(())
        })
        .unwrap();
    assert_eq!(seen, 4096);
}

#[test]
fn directory_get_refuses_bad_tier_and_out_of_directory_child() {
    let pending = shukuzo_test_utils::directory::scratch();
    let (mut output, _, directory) = pushed(
        pending.path(),
        Domain { first: 1, last: 2 },
        (0..64).map(|ordinal| (child(ordinal), Vec::new())),
    );
    assert_eq!(directory.footer.height, 2);
    let base = bytes_of(&mut output);
    let root_at = usize::try_from(
        directory.footer.binding.0 + directory.footer.payload + directory.footer.root.at,
    )
    .unwrap();
    let root_len = usize::try_from(directory.footer.root.len).unwrap();

    let open_edited = |edit: &dyn Fn(&mut [u8])| {
        let mut bytes = base.clone();
        let mut footer = directory.footer.clone();
        let page = &mut bytes[root_at..root_at + root_len];
        edit(page);
        footer.root.crc = raw::checksum(page);
        let footer_at = bytes.len() - directory::PACKED_FOOTER;
        let (encoded, crc) = footer.encode();
        bytes[footer_at..].copy_from_slice(&encoded);
        let mut file = tempfile::tempfile().unwrap();
        file.write_all(&bytes).unwrap();
        let (dir, _) =
            Directory::read_declaration(&file, u64::try_from(bytes.len()).unwrap(), crc, BUDGET)
                .unwrap();
        (file, dir)
    };

    let (file, mut dir) = open_edited(&|page| page[0] = 0);
    assert!(matches!(
        dir.get(&file, &child(0), &Bound::Included(&[])),
        Err(StoreError::MalformedPage)
    ));

    let bad_child = directory::DirectoryRoot { at: directory.footer.directory, len: 16, crc: 0 };
    let (file, mut dir) = open_edited(&|page| {
        let encoded = bad_child.encode();
        page[directory::DIRECTORY_PAGE_HEADER
            ..directory::DIRECTORY_PAGE_HEADER + directory::DIRECTORY_CHILD_BYTES]
            .copy_from_slice(&encoded);
    });
    assert!(matches!(
        dir.get(&file, &child(0), &Bound::Included(&[])),
        Err(StoreError::InvalidExtent)
    ));

    let short_child = directory::DirectoryRoot { at: 0, len: 3, crc: 0 };
    let (file, mut dir) = open_edited(&|page| {
        let encoded = short_child.encode();
        page[directory::DIRECTORY_PAGE_HEADER
            ..directory::DIRECTORY_PAGE_HEADER + directory::DIRECTORY_CHILD_BYTES]
            .copy_from_slice(&encoded);
    });
    assert!(matches!(
        dir.get(&file, &child(0), &Bound::Included(&[])),
        Err(StoreError::InvalidExtent)
    ));
}

/// A packed file cut to any shorter length makes no claim: neither its own identity, under its
/// file's footer CRC32C or its last four bytes, nor the whole file's identity opens it.
#[test]
fn truncated_packed_files_make_no_claim() {
    let pending = shukuzo_test_utils::directory::scratch();
    let rows = [
        raw::storage(b"k", 1, Some(StorageBytes::inline(b"value")), BUDGET).unwrap(),
        raw::storage(b"k", 2, None, BUDGET).unwrap(),
    ];
    let (mut output, claim, directory) = pushed(
        pending.path(),
        Domain { first: 1, last: 7 },
        (0_u32..64).map(|ordinal| {
            let held = if ordinal == 0 { rows.to_vec() } else { Vec::new() };
            (child(ordinal), held)
        }),
    );
    assert_eq!(directory.footer.height, 2);
    let bytes = bytes_of(&mut output);
    let _ = Directory::open(&output, claim.file, claim.footer_crc, BINDING, BUDGET).unwrap();
    let full = bytes.len() as u64;
    let lengths: BTreeSet<u64> = (0..full).step_by(61).chain(full - 200..full).collect();
    for length in lengths.into_iter().rev() {
        output.set_len(length).unwrap();
        let prefix = &bytes[..length as usize];
        let mut input = prefix;
        let identity = crate::File::import(&mut input).unwrap();
        let refusal = if length < directory::PACKED_FOOTER as u64 {
            StoreError::InvalidExtent
        } else {
            StoreError::ChecksumMismatch
        };
        let claims = core::iter::once(claim.footer_crc)
            .chain(prefix.last_chunk().map(|crc| u32::from_le_bytes(*crc)));
        for footer_crc in claims {
            let declared =
                Directory::declared(&output, &identity, footer_crc, BUDGET).err().unwrap();
            assert_eq!(mem::discriminant(&declared), mem::discriminant(&refusal), "{length} bytes");
            let opened =
                Directory::open(&output, identity, footer_crc, BINDING, BUDGET).err().unwrap();
            assert_eq!(mem::discriminant(&opened), mem::discriminant(&refusal), "{length} bytes");
        }
        let whole =
            Directory::declared(&output, &claim.file, claim.footer_crc, BUDGET).err().unwrap();
        assert!(matches!(whole, StoreError::InvalidExtent));
    }
}

/// The writer's logical writes per block are those a kept file's reader counts: every version of
/// a storage region, inline or in an array, and every body element of a bodies region, but not
/// its blocks' available-empty-body markers.
#[test]
fn writer_counts_logical_writes_as_a_kept_file_does() {
    let mut changes = Vec::new();
    for key in 0_u8..5 {
        for (version, block) in
            (10 + u32::from(key)..=70).step_by(1 + 3 * usize::from(key)).enumerate()
        {
            let value = [key, block as u8];
            changes.push(
                raw::storage(
                    &[key],
                    block,
                    if version % 4 != 3 { Some(StorageBytes::inline(&value[..])) } else { None },
                    BUDGET,
                )
                .unwrap(),
            );
        }
    }
    // A deletion keeps a key's versions inline however many there are.
    let mut segment = Vec::new();
    for block in 32_u32..52 {
        let value = [7_u8; 4];
        segment.push(
            raw::storage(
                b"deleted",
                block,
                if block != 39 { Some(StorageBytes::inline(&value[..])) } else { None },
                BUDGET,
            )
            .unwrap(),
        );
    }
    for block in 32_u32..=63 {
        let mut value = [7_u8; 40];
        value[10..14].copy_from_slice(&block.to_le_bytes());
        segment.push(
            raw::storage(b"full", block, Some(StorageBytes::inline(&value[..])), BUDGET).unwrap(),
        );
    }
    let mut bodies = Vec::new();
    for number in 10_u32..=70 {
        let extrinsics = vec![[8_u8; 9].to_vec().encode(); number as usize % 3];
        let encoded = crate::block::tests::encode(extrinsics.iter()).unwrap();
        bodies.push(raw::body(number, sp_storage::StateVersion::V0, &[&encoded], BUDGET).unwrap());
    }
    let entry = Some(Entry::Child(b"child".as_slice().into()));
    let pending = shukuzo_test_utils::directory::scratch();
    for (key, (first, last), arrays, rows) in [
        (
            RegionKey { entry: entry.clone(), role: RegionRole::Changes, from: 10 },
            (10, 70),
            Arrays::Absent,
            &changes,
        ),
        (
            RegionKey { entry: entry.clone(), role: RegionRole::Changes, from: 32 },
            (32, 63),
            Arrays::Formed,
            &segment,
        ),
        (
            RegionKey { entry: None, role: RegionRole::Bodies, from: 10 },
            (10, 70),
            Arrays::Absent,
            &bodies,
        ),
    ] {
        let mut expected = BTreeMap::new();
        for row in rows.iter() {
            *expected.entry(row.block).or_insert(0_u32) += 1;
        }
        if key.role == RegionRole::Bodies {
            // reason: every body is one logical write, an empty body among them.
            assert!(expected[&12] == 1 && expected[&11] == 1);
        }
        let domain = Domain { first, last };
        let mut output = tempfile::tempfile().unwrap();
        let (writer, facts) = Packed::try_new(pending.path(), BINDING, domain, BUDGET, &mut output)
            .unwrap()
            .append(
                key.clone(),
                domain,
                arrays,
                Source::Rows(&mut |sink| rows.iter().cloned().try_for_each(&mut *sink)),
            )
            .unwrap();
        let (claim, _, finished) = writer.finish().unwrap();
        let mut reader = finished.reader(&facts.region).unwrap();
        assert_eq!(reader.descriptor().counts.rows, rows.len() as u64, "{:?}", key.role);
        assert_eq!(
            facts.region.descriptor().unwrap().counts.arrays,
            u64::from(arrays == Arrays::Formed),
            "the full key's versions form the one array"
        );
        assert_eq!(facts.blocks, expected, "{:?}", key.role);
        assert_eq!(counted(&mut reader), expected, "{:?}", key.role);
        let mut directory =
            Directory::open(&output, claim.file, claim.footer_crc, BINDING, BUDGET).unwrap();
        let found = directory.get(&output, &key, &Bound::Included(&[])).unwrap().unwrap();
        let mut reopened = Pages::open(
            Input::Shared(std::sync::Arc::new(output.try_clone().unwrap())),
            found.region().base(),
            found.region().descriptor().unwrap().clone(),
            None,
            BUDGET,
            None,
        )
        .unwrap();
        assert_eq!(counted(&mut reopened), expected, "{:?}", key.role);
    }
}

/// Measures the writer's heap for a paged file with inline rows and long versions.
#[test]
fn packed_writer_keeps_a_bounded_heap() {
    let mut random = Random(41);
    let mut rows = Vec::new();
    for key in 0_u32..300 {
        for block in 1..=40 {
            let value = random.letters(24);
            rows.push(
                raw::storage(&key.to_be_bytes(), block, Some(StorageBytes::inline(&value)), BUDGET)
                    .unwrap(),
            );
        }
    }
    let long: Vec<Row> = (1..=3)
        .map(|block| {
            let value = random.letters(200_000);
            raw::storage(b"long", block, Some(StorageBytes::inline(&value)), BUDGET).unwrap()
        })
        .collect();
    let fixed = raw::tests::ENCODE_BYTES
        + 2 * crate::file::packed::write::OUTPUT
        + directory::PACKED_FOOTER;
    let pending = shukuzo_test_utils::directory::scratch();
    let mut output = tempfile::tempfile().unwrap();
    let (written, peak) = tests::allocated(|| {
        Packed::try_new(pending.path(), BINDING, Domain { first: 1, last: 64 }, fixed, &mut output)?
            .push(child(0), Domain { first: 1, last: 64 }, &rows)?
            .push(child(1), Domain { first: 1, last: 64 }, &long)?
            .finish()
            .map(|_| ())
    });
    written.unwrap();
    let ceiling = fixed + (2 << 20);
    assert!(peak <= ceiling, "writer heap peak {peak} exceeds {ceiling}");
}

type Edit = fn(&mut Vec<u8>);
#[test]
fn packed_directory_refuses_invalid_tree_structure() {
    let base = BINDING.len() as u64;
    let records = [
        record(&child(0), base, 0, Domain { first: 1, last: 2 }),
        record(&child(1), base, 0, Domain { first: 1, last: 2 }),
    ];
    let largest = records[0].len() as u32;
    assert_eq!(records[1].len() as u32, largest);
    let leaves = records.map(|record| {
        let mut page = vec![0];
        page.extend(1_u32.to_le_bytes());
        page.extend((record.len() as u32).to_le_bytes());
        page.extend(record);
        page
    });
    let assemble = |leaves: &[Vec<u8>; 2], edit: fn(&mut Vec<u8>), count: u64, largest: u32| {
        let mut directory = Vec::new();
        let mut top = vec![1];
        top.extend(2_u32.to_le_bytes());
        for (ordinal, leaf) in leaves.iter().enumerate() {
            (directory.len() as u64, leaf.len() as u32, raw::checksum(leaf)).encode_to(&mut top);
            let fence = child(ordinal as u32).encode();
            top.extend((fence.len() as u32).to_le_bytes());
            top.extend(fence);
            directory.extend(leaf);
        }
        edit(&mut top);
        let root_at = directory.len() as u64;
        directory.extend(&top);
        let mut bytes = BINDING.to_vec();
        bytes.extend(&directory);
        bytes.extend(crate::testing::footer((
            ((1_u32, 2_u32), (base, raw::checksum(BINDING))),
            (0_u64, directory.len() as u64, count, largest),
            (root_at, top.len() as u32, raw::checksum(&top), 2_u8),
        )));
        bytes
    };
    let bytes = assemble(&leaves, |_| {}, 2, largest);
    let mut file = tempfile::tempfile().unwrap();
    file.write_all(&bytes).unwrap();
    let identity = claim(&bytes);
    let mut opened =
        Directory::open(&file, identity.file, identity.footer_crc, BINDING, BUDGET).unwrap();
    assert_eq!(opened.len(), 2);
    let mut keys = Vec::new();
    opened
        .visit(&file, |region| {
            keys.push(region.key().clone());
            Ok(())
        })
        .unwrap();
    assert_eq!(keys, [child(0), child(1)]);
    let refuse = |bytes: Vec<u8>, reason: StoreError| {
        let error = packed_open(&bytes, BINDING, BUDGET).err().unwrap();
        assert_eq!(error.kind(), ErrorKind::Source, "{reason:?}");
        assert_eq!(mem::discriminant(&error), mem::discriminant(&reason));
    };
    for (at, word, reason) in [
        (0, vec![1], StoreError::MalformedPage),
        (1, 0_u32.to_le_bytes().to_vec(), StoreError::MalformedPage),
        (5, 0_u32.to_le_bytes().to_vec(), StoreError::InvalidExtent),
        (5, (largest + 1).to_le_bytes().to_vec(), StoreError::InvalidExtent),
    ] {
        let mut altered = leaves.clone();
        altered[0][at..at + word.len()].copy_from_slice(&word);
        refuse(assemble(&altered, |_| {}, 2, largest), reason);
    }
    for page in [vec![0; 4], vec![0; 4097]] {
        let mut altered = leaves.clone();
        altered[0] = page;
        refuse(assemble(&altered, |_| {}, 2, largest), StoreError::InvalidExtent);
    }
    let mut altered = leaves.clone();
    altered[0].push(0);
    refuse(assemble(&altered, |_| {}, 2, largest), StoreError::UnexpectedBytes);
    let edits: [(Edit, StoreError); 7] = [
        (|page| page[0] = 0, StoreError::MalformedPage),
        (|page| page[1..5].copy_from_slice(&1_u32.to_le_bytes()), StoreError::MalformedPage),
        (|page| page[21..25].copy_from_slice(&0_u32.to_le_bytes()), StoreError::InvalidExtent),
        (
            |page| page[5..13].copy_from_slice(&1_000_000_u64.to_le_bytes()),
            StoreError::InvalidExtent,
        ),
        (|page| page[13..17].copy_from_slice(&4_u32.to_le_bytes()), StoreError::InvalidExtent),
        (
            |page| {
                let at = 25 + child(0).encoded_size();
                page[at..at + 8].copy_from_slice(&0_u64.to_le_bytes());
            },
            StoreError::InvalidExtent,
        ),
        (|page| page.push(0), StoreError::UnexpectedBytes),
    ];
    for (edit, reason) in edits {
        refuse(assemble(&leaves, edit, 2, largest), reason);
    }
    for (count, largest) in [(3, largest), (2, largest + 1)] {
        refuse(assemble(&leaves, |_| {}, count, largest), StoreError::MalformedPage);
    }
}

#[test]
fn packed_dictionary_compresses_every_region_with_one_context() {
    let domain = Domain { first: 1, last: 1 };
    let mut random = Random(97);
    let sources: Vec<Vec<Row>> = (0_u32..3)
        .map(|_| {
            (0_u32..512)
                .map(|key| {
                    let value = random.letters(2_048);
                    raw::storage(&key.to_be_bytes(), 1, Some(StorageBytes::inline(&value)), BUDGET)
                        .unwrap()
                })
                .collect()
        })
        .collect();
    let pending = shukuzo_test_utils::directory::scratch();
    let mut output = tempfile::tempfile().unwrap();
    let mut writer = Packed::try_new(pending.path(), BINDING, domain, BUDGET, &mut output)
        .unwrap()
        .train_keys(|sampling| {
            for rows in &sources {
                sampling.region(
                    PayloadKind::Storage,
                    domain,
                    Source::Rows(&mut |sink| rows.iter().cloned().try_for_each(&mut *sink)),
                )?;
            }
            Ok(())
        })
        .unwrap();
    for (ordinal, rows) in sources.iter().enumerate() {
        writer = writer.push(child(u32::try_from(ordinal).unwrap()), domain, rows).unwrap();
    }
    let (claim, _, _) = writer.finish().unwrap();
    let mut directory =
        Directory::open(&output, claim.file, claim.footer_crc, BINDING, BUDGET).unwrap();
    assert_eq!(directory.len(), 4);
    let mut regions = Vec::new();
    directory
        .visit(&output, |region| {
            regions.push(region.clone());
            Ok(())
        })
        .unwrap();
    assert_eq!(regions.len(), 4);
    let Format::Dictionary { domain: _, sections: [binding] } = regions[0].format() else {
        panic!("expected dictionary region first");
    };
    assert_eq!(regions[0].key().role, RegionRole::Dictionary);
    assert_ne!(binding.0, 0);
    let dictionary_at = Some(regions[0].base());
    for (region, expected) in regions[1..].iter().zip(&sources) {
        assert_eq!(region.descriptor().unwrap().dictionary, *binding);
        let reader = Pages::open(
            Input::Shared(std::sync::Arc::new(output.try_clone().unwrap())),
            region.base(),
            region.descriptor().unwrap().clone(),
            dictionary_at.map(Keys::At),
            BUDGET,
            None,
        )
        .unwrap();
        assert_eq!(tests::read_rows(KeyRows::new(reader, 1..=1, None)).unwrap(), *expected);
    }
}
