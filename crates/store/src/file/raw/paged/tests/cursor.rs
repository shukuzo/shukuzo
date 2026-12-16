//! Row cursor obligations over paged regions: what a read charges before it allocates, how
//! damage refuses through it, which pages it decodes and how either order resumes.

use core::ops::Bound;
use std::os::unix::fs::FileExt as _;

use shukuzo_core::merkle::StorageBytes;

use crate::file::Domain;
use crate::file::raw::paged::rows::{BlockRows, KeyRows};
use crate::file::raw::paged::tests::Random;
use crate::file::raw::paged::{Decoding, Descriptor, Pages, Source};
use crate::file::raw::{PayloadKind, Row};
use crate::generation::Direction;
use crate::tests::RowReader;
use crate::{ErrorKind, StoreError};

type Breaking<'b> = &'b dyn Fn(&mut Vec<u8>);

/// A cursor over the whole domain of the region `descriptor` declares.
fn key_ordered(
    file: &std::fs::File,
    descriptor: &Descriptor,
    prefix: Option<&[u8]>,
) -> KeyRows<'static> {
    KeyRows::new(
        crate::file::raw::paged::tests::open(file, descriptor),
        descriptor.domain.blocks(),
        prefix.map(<[u8]>::to_vec),
    )
}

fn block_ordered(
    file: &std::fs::File,
    descriptor: &Descriptor,
    prefix: Option<&[u8]>,
    direction: Direction,
) -> BlockRows<'static> {
    BlockRows::new(
        crate::file::raw::paged::tests::open(file, descriptor),
        descriptor.domain.blocks(),
        prefix.map(<[u8]>::to_vec),
        direction,
    )
}

/// One read at the allowance `required` reports, which holds the next row alone.
fn next(rows: &mut impl RowReader) -> Option<Vec<Row>> {
    let required = rows.next_size().unwrap()?;
    rows.next_page(required).unwrap()
}

/// A row whose value names its key and block.
fn versioned(key: &[u8], block: u32) -> Row {
    let value = [key, &block.to_le_bytes()].concat();
    crate::file::raw::storage(
        key,
        block,
        Some(StorageBytes::inline(&value)),
        crate::file::raw::paged::tests::BUDGET,
    )
    .unwrap()
}

/// The rows of `file` after the key-order position (key, block), as a reader resumes in a file
/// other than the one its position names: `key`'s versions after `block`, then every later key.
fn after_in(file: &std::fs::File, descriptor: &Descriptor, key: &[u8], block: u32) -> Vec<Row> {
    let last = descriptor.domain.last;
    let mut rows = Vec::new();
    if block < last {
        let mut versions = KeyRows::new(
            crate::file::raw::paged::tests::open(file, descriptor),
            block + 1..=last,
            None,
        );
        versions.seek_versions(key.to_vec(), Direction::Forward);
        rows.extend(crate::file::raw::paged::tests::read_all(versions));
    }
    let mut later = key_ordered(file, descriptor, None);
    later.seek_key(Bound::Excluded(key.to_vec()));
    rows.extend(crate::file::raw::paged::tests::read_all(later));
    rows
}

/// A key-order read refuses an allowance below what `required` reports before it allocates, and
/// leaves a row that does not fit the rest of its allowance unread, its payload never allocated;
/// `required` then names that row in full, and a read at that allowance returns it within it.
#[test]
fn key_reads_charge_each_payload_before_allocating_it() {
    let value = vec![7; 512 << 10];
    let source = [
        crate::file::raw::storage(
            b"a",
            1,
            Some(StorageBytes::inline(b"small")),
            crate::file::raw::paged::tests::BUDGET,
        )
        .unwrap(),
        crate::file::raw::storage(
            b"b",
            1,
            Some(StorageBytes::inline(&value)),
            crate::file::raw::paged::tests::BUDGET,
        )
        .unwrap(),
    ];
    let (file, descriptor, _) =
        crate::file::raw::paged::tests::written(&source, Domain { first: 1, last: 1 });
    let mut rows = key_ordered(&file, &descriptor, None);
    let row_bytes = |row: &Row| row.bytes() + size_of::<Row>();
    let required = rows.required().unwrap().unwrap();
    let (error, peak) = crate::tests::allocated(|| rows.read(required - 1).unwrap_err());
    assert_eq!(error.kind(), ErrorKind::Exhausted);
    assert!(peak < value.len(), "a refused read allocated {peak} bytes");
    let allowance = required + row_bytes(&source[1]) - 1;
    let (page, peak) = crate::tests::allocated(|| rows.read(allowance).unwrap().unwrap());
    assert_eq!(page, source[..1]);
    assert!(peak < value.len(), "the unread payload allocated {peak} bytes");
    let required = rows.required().unwrap().unwrap();
    assert!(required >= rows.key_scan_bytes().unwrap() + row_bytes(&source[1]));
    let (error, peak) = crate::tests::allocated(|| rows.read(required - 1).unwrap_err());
    assert_eq!(error.kind(), ErrorKind::Exhausted);
    assert!(peak < value.len(), "a refused read allocated {peak} bytes");
    let (page, peak) = crate::tests::allocated(|| rows.read(required).unwrap().unwrap());
    assert_eq!(page, source[1..]);
    assert!(peak <= required, "a read of {required} bytes peaked at {peak}");
    assert!(rows.required().unwrap().is_none());
}

/// The block-order workspace a caller charges before the first `next_bytes` bounds the rows one
/// pass builds, every version of a key included, and `next_bytes`, which builds the pass, stays
/// within it; a refused read builds no row. A point read refuses a row's allowance below its
/// key and payload before it builds the value.
#[test]
fn block_order_passes_build_values_within_their_charged_workspace() {
    let count = 24_u32;
    let value = crate::file::raw::paged::PAGE / 2;
    let source: Vec<Row> = (1..=count)
        .map(|block| {
            let mut bytes = vec![6; value];
            bytes[..4].copy_from_slice(&block.to_le_bytes());
            crate::file::raw::storage(
                b"key",
                block,
                Some(StorageBytes::inline(&bytes)),
                crate::file::raw::paged::tests::BUDGET,
            )
            .unwrap()
        })
        .collect();
    let (file, descriptor, _) =
        crate::file::raw::paged::tests::written(&source, Domain { first: 1, last: count });
    let mut rows = block_ordered(&file, &descriptor, None, Direction::Forward);
    let workspace = rows.block_scan_bytes().unwrap();
    assert!(workspace >= count as usize * value, "{workspace}");
    let (next, peak) = crate::tests::allocated(|| rows.next_bytes(&|| false).unwrap().unwrap());
    let required = workspace + next;
    assert!(peak <= workspace, "building a pass peaked at {peak} of {workspace}");
    let (short, refused) = crate::tests::allocated(|| rows.read(workspace - 1).unwrap_err());
    assert_eq!(short.kind(), ErrorKind::Exhausted);
    assert!(refused < value, "a read short of its pass allocated {refused} bytes");
    let (error, peak) = crate::tests::allocated(|| rows.read(required - 1).unwrap_err());
    assert_eq!(error.kind(), ErrorKind::Exhausted);
    assert!(peak < value, "a refused read allocated {peak} bytes");
    let (page, peak) = crate::tests::allocated(|| rows.read(required).unwrap().unwrap());
    assert_eq!(page, source[..1]);
    assert!(peak <= required, "a read of {required} bytes peaked at {peak}");

    let mut pages = crate::file::raw::paged::tests::open(&file, &descriptor);
    let mut decoding = Decoding::default();
    let selected = pages.select(&mut decoding, b"key", count / 2).unwrap().unwrap();
    assert_eq!(selected.block, count / 2);
    let exact = b"key".len() + selected.payload;
    let (error, peak) = crate::tests::allocated(|| {
        pages.row::<Row>(&mut decoding, b"key", &selected, exact - 1).unwrap_err()
    });
    assert_eq!(error.kind(), ErrorKind::Exhausted);
    assert!(peak < value, "a refused row allocated {peak} bytes");
    let (row, peak) = crate::tests::allocated(|| {
        pages.row::<Row>(&mut decoding, b"key", &selected, exact).unwrap()
    });
    assert_eq!(row, source[count as usize / 2 - 1]);
    let charged = exact + pages.required().unwrap();
    assert!(peak <= charged, "a point row peaked at {peak} of {charged}");
}

#[track_caller]
fn check_rows(mut rows: impl RowReader, expected: &[&Row], largest: &mut usize) -> usize {
    let mut returned = 0;
    while let Some(required) = rows.next_size().unwrap() {
        *largest = (*largest).max(required);
        for row in rows.next_page(required).unwrap().unwrap() {
            assert_eq!(&row, expected[returned]);
            returned += 1;
        }
    }
    returned
}

fn delivered(mut rows: impl RowReader) -> Result<usize, StoreError> {
    let mut count = 0;
    while let Some(required) = rows.next_size()? {
        count += rows.next_page(required)?.into_iter().flatten().count();
    }
    Ok(count)
}

/// Damage behind a valid CRC32C and frame, written again over the damaged bytes, refuses as an
/// error through either order's reads, never as a panic, and dropping the reader and its error
/// leaves no Rust heap allocation live: a run table naming no run, unknown entry flags, an
/// unknown end width, a version past the domain, an unknown value tag, keys that do not increase, a last run that is
/// not the region's last key, and an unknown page part in the `PageIndex`. A key-order walk at the
/// first versions' block refuses each before it returns a row of the damaged page. The same page
/// written again unchanged reads every row.
#[test]
fn damaged_pages_refuse_through_the_reader() {
    let source: Vec<Row> = [b"a", b"b", b"c"]
        .into_iter()
        .flat_map(|key| {
            [2_u32, 3].map(|block| {
                crate::file::raw::storage(
                    key,
                    block,
                    Some(StorageBytes::inline(&[key[0], block as u8])),
                    crate::file::raw::paged::tests::BUDGET,
                )
                .unwrap()
            })
        })
        .collect();
    let (file, descriptor, _) =
        crate::file::raw::paged::tests::written(&source, Domain { first: 1, last: 9 });
    let read = |file: &std::fs::File, descriptor: &Descriptor, direction| {
        let pages = Pages::open(
            crate::file::Input::Shared(std::sync::Arc::new(
                file.try_clone().map_err(crate::error::access(std::path::Path::new("cursor")))?,
            )),
            0,
            descriptor.clone(),
            None,
            crate::file::raw::paged::tests::BUDGET,
            None,
        )?;
        match direction {
            Some(direction) => delivered(BlockRows::new(pages, 1..=9, None, direction)),
            None => delivered(KeyRows::new(pages, 1..=9, None)),
        }
    };
    let walk = |file: &std::fs::File, descriptor: &Descriptor| {
        let mut pages = Pages::open(
            crate::file::Input::Shared(std::sync::Arc::new(
                file.try_clone().map_err(crate::error::access(std::path::Path::new("cursor")))?,
            )),
            0,
            descriptor.clone(),
            None,
            crate::file::raw::paged::tests::BUDGET,
            None,
        )?;
        let mut decoding = Decoding::default();
        let mut rows = Vec::new();
        let mut next = pages.walk_from(&mut decoding, &Bound::Unbounded)?;
        while let Some(at) = next {
            let walked = pages.walk(&mut decoding, at, 2)?;
            next = walked.next;
            if walked.chosen().is_some() {
                rows.push(pages.walked_row::<Row>(
                    &mut decoding,
                    &walked,
                    crate::file::raw::paged::tests::BUDGET,
                )?);
            }
        }
        Ok::<Vec<Row>, StoreError>(rows)
    };
    let orders = [(None, "key"), (Some(Direction::Forward), "block")];
    let entry = |page: &[u8], run: usize| {
        usize::from(u16::from_le_bytes([page[2 + 2 * run], page[3 + 2 * run]]))
    };
    let (clean, declared) =
        crate::file::raw::paged::tests::rewritten(&file, &descriptor, 0, |page| {
            assert_eq!(page[..2], [3, 0], "three runs");
            let offset = entry(page, 0);
            assert_eq!(
                page[offset..offset + 5],
                [4, b'a', 0, 8, 4],
                "`a`'s key, no arrays, two versions and four-byte ends"
            );
            assert_eq!(page[offset + 17], 1, "`a`'s first value starts with its tag");
        });
    for (order, name) in orders {
        let (delivered, peak) = crate::tests::allocated(|| read(&clean, &declared, order).unwrap());
        assert_eq!(delivered, source.len(), "{name}");
        assert!(peak > 0, "{name}");
        assert_eq!(crate::tests::live(), 0, "{name}");
    }
    let walked = walk(&clean, &declared).unwrap();
    let firsts: Vec<_> = source.iter().step_by(2).cloned().collect();
    assert_eq!(walked, firsts, "the walk reads each key's version at block 2");

    let broken: [(&str, Breaking<'_>, StoreError); 7] = [
        (
            "a run table naming no run",
            &|page| page[..2].copy_from_slice(&[0, 0]),
            StoreError::MalformedPage,
        ),
        (
            "unknown entry flags",
            &|page| {
                let offset = entry(page, 0);
                page[offset + 2] = 2;
            },
            StoreError::InvalidTag,
        ),
        (
            "an unknown end width",
            &|page| {
                let offset = entry(page, 0);
                page[offset + 4] = 5;
            },
            StoreError::MalformedPage,
        ),
        (
            "a version past the domain",
            &|page| {
                let offset = entry(page, 0);
                page[offset + 5..offset + 7].copy_from_slice(&9_u16.to_le_bytes());
            },
            StoreError::MalformedPage,
        ),
        (
            "an unknown value tag",
            &|page| {
                let offset = entry(page, 0);
                page[offset + 17] = 7;
            },
            StoreError::InvalidTag,
        ),
        (
            "keys that do not increase",
            &|page| {
                let offset = entry(page, 1);
                page[offset + 1] = b'a';
            },
            StoreError::InvalidOrder,
        ),
        (
            "a last run that is not the region's last key",
            &|page| {
                let offset = entry(page, 2);
                page[offset + 1] = b'd';
            },
            StoreError::MalformedPage,
        ),
    ];
    let mut cases = Vec::new();
    for (name, breaking, message) in broken {
        let (damaged, declared) =
            crate::file::raw::paged::tests::rewritten(&file, &descriptor, 0, breaking);
        cases.push((name, damaged, declared, message));
    }
    let mut bytes = vec![0; file.metadata().unwrap().len() as usize];
    file.read_exact_at(&mut bytes, 0).unwrap();
    let at = descriptor.start(crate::file::raw::paged::INDEX) as usize;
    let index = &mut bytes[at..at + descriptor.sections[crate::file::raw::paged::INDEX].0 as usize];
    index[crate::file::raw::paged::tests::PART] = 9;
    let mut declared = descriptor.clone();
    declared.sections[crate::file::raw::paged::INDEX].1 = crate::file::raw::checksum(index);
    let damaged = tempfile::tempfile().unwrap();
    damaged.write_all_at(&bytes, 0).unwrap();
    cases.push(("an unknown page part", damaged, declared, StoreError::MalformedPage));

    for (name, damaged, declared, message) in cases {
        for (order, label) in orders {
            let ((), peak) = crate::tests::allocated(|| {
                let refused = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
                    read(&damaged, &declared, order)
                }));
                let Ok(refused) = refused else {
                    panic!("{name} panicked in {label} order");
                };
                let error = refused.expect_err(name);
                assert_eq!(error.kind(), ErrorKind::Source, "{name} in {label} order");
                assert_eq!(
                    core::mem::discriminant(&error),
                    core::mem::discriminant(&message),
                    "{name} in {label} order: {error:?}"
                );
            });
            assert!(peak > 0, "{name} in {label} order");
            assert_eq!(crate::tests::live(), 0, "{name} in {label} order");
        }
        let ((), peak) = crate::tests::allocated(|| {
            let refused = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
                walk(&damaged, &declared)
            }));
            let Ok(refused) = refused else {
                panic!("{name} panicked in a walk");
            };
            let error = refused.expect_err(name);
            assert_eq!(error.kind(), ErrorKind::Source, "{name} in a walk");
            assert_eq!(
                core::mem::discriminant(&error),
                core::mem::discriminant(&message),
                "{name} in a walk: {error:?}"
            );
        });
        assert!(peak > 0, "{name} in a walk");
        assert_eq!(crate::tests::live(), 0, "{name} in a walk");
    }
}

/// A block-order read of one block of a body file, with or without the block as its key prefix
/// and in either direction, decodes only the pages whose `PageIndex` block span holds the block,
/// for a block of elements and for an available-empty body's marker.
#[test]
fn one_block_reads_decode_only_the_pages_holding_it() {
    let domain = Domain { first: 1, last: 2_048 };
    let mut random = Random(41);
    let mut source = Vec::new();
    for number in domain.blocks() {
        let body: Vec<_> = (0..number % 4)
            .map(|_| parity_scale_codec::Encode::encode(&random.bytes(150)))
            .collect();
        let encoded = crate::block::tests::encode(body.iter()).unwrap();
        source.push(
            crate::file::raw::body(
                number,
                sp_storage::StateVersion::V1,
                &[&encoded],
                crate::file::raw::paged::tests::BUDGET,
            )
            .unwrap(),
        );
    }
    let (file, descriptor) = crate::file::raw::paged::tests::region(
        &[],
        PayloadKind::Extrinsic,
        domain,
        false,
        Source::Rows(&mut |sink| source.iter().cloned().try_for_each(&mut *sink)),
    );
    let index = crate::file::raw::paged::tests::open(&file, &descriptor).index().clone();
    for block in [1_024_u32, 1_025] {
        let holding = (0..index.len())
            .filter(|&page| {
                let (first, last) = index.blocks(page);
                (first..=last).contains(&block)
            })
            .count();
        assert!(
            index.len() > 4 && (1..=2).contains(&holding),
            "{holding} of {} pages hold block {block}",
            index.len()
        );
        let forward: Vec<Row> = source.iter().filter(|row| row.block == block).cloned().collect();
        for reverse in [Direction::Forward, Direction::Reverse] {
            let expected: Vec<Row> = match reverse {
                Direction::Forward => forward.clone(),
                Direction::Reverse => forward.iter().rev().cloned().collect(),
            };
            for prefix in [None, Some(block.to_be_bytes().to_vec())] {
                let prefixed = prefix.is_some();
                let mut rows = BlockRows::new(
                    crate::file::raw::paged::tests::open(&file, &descriptor),
                    block..=block,
                    prefix,
                    reverse,
                );
                assert_eq!(rows.block().unwrap(), Some(block));
                let mut found = Vec::new();
                while let Some(page) = rows.read(crate::file::raw::paged::tests::BUDGET).unwrap() {
                    found.extend(page);
                }
                assert_eq!(found, expected, "block {block}, reverse {reverse:?}");
                assert_eq!(rows.block().unwrap(), None);
                assert_eq!(
                    rows.reads().unit_decodes,
                    holding as u64,
                    "block {block}, reverse {reverse:?}, prefixed {prefixed}"
                );
            }
        }
    }
}

/// A reverse block-order read of one block over many pages, in reads of a few rows each,
/// decodes each page once, whether one cursor reads every row or each read's cursor hands its
/// block scan to the next.
#[test]
fn reverse_single_block_reads_decode_each_page_once() {
    let value = [7_u8; 128];
    let source: Vec<Row> = (0_u32..2_048)
        .map(|key| {
            crate::file::raw::storage(
                &key.to_be_bytes(),
                1,
                Some(StorageBytes::inline(&value)),
                crate::file::raw::paged::tests::BUDGET,
            )
            .unwrap()
        })
        .collect();
    let (file, descriptor, _) =
        crate::file::raw::paged::tests::written(&source, Domain { first: 1, last: 1 });
    let pages = descriptor.counts.pages;
    assert!(pages > 1);
    let expected: Vec<Row> = source.iter().rev().cloned().collect();
    let reversed = || block_ordered(&file, &descriptor, None, Direction::Reverse);
    for handed in [false, true] {
        let mut rows = reversed();
        let mut found = Vec::new();
        let mut decodes = 0;
        let mut reads = 0;
        while let Some(next) = rows.next_bytes(&|| false).unwrap() {
            let required = rows.block_scan_bytes().unwrap() + next;
            found.extend(rows.read(required + 256).unwrap().unwrap());
            reads += 1;
            if handed {
                decodes += rows.reads().unit_decodes;
                let (scan, _) = rows.take_block_scan().unwrap();
                rows = reversed();
                rows.restore_block_scan(scan);
            }
        }
        decodes += rows.reads().unit_decodes;
        assert_eq!(found, expected, "handed scans: {handed}");
        assert!(reads > 1);
        assert_eq!(decodes, pages, "handed scans: {handed}");
    }
}

/// A block-order read resumed after each row it delivered, by a new cursor seeking after that
/// row's block and key, delivers every row once in either direction, resuming inside blocks.
#[test]
fn block_order_resumes_inside_a_block() {
    let domain = Domain { first: 1, last: 6 };
    let mut random = Random(43);
    let source = crate::file::raw::paged::tests::rows_of(&crate::file::raw::paged::tests::model(
        &mut random,
        domain,
        12,
        300,
    ));
    let (file, descriptor, _) = crate::file::raw::paged::tests::written(&source, domain);
    let mut forward = source.clone();
    forward.sort_by_key(|row| row.block);
    for reverse in [Direction::Forward, Direction::Reverse] {
        let expected: Vec<Row> = match reverse {
            Direction::Forward => forward.clone(),
            Direction::Reverse => forward.iter().rev().cloned().collect(),
        };
        let mut found: Vec<Row> = Vec::new();
        let mut inside = false;
        loop {
            let mut rows = block_ordered(&file, &descriptor, None, reverse);
            if let Some(last) = found.last() {
                rows.seek_after(last.block, last.key());
            }
            let Some(page) = next(&mut rows) else {
                break;
            };
            assert_eq!(page.len(), 1);
            inside |= found.last().is_some_and(|last| last.block == page[0].block);
            found.extend(page);
        }
        assert_eq!(found, expected, "reverse {reverse:?}");
        assert!(inside, "a resume inside a block, reverse {reverse:?}");
    }
}

/// A key-order reader kept open continues its run in its own file. In a file that adds versions
/// to that run, the logical position (key, block) resumes instead, delivering the added later
/// version and none before it.
#[test]
fn key_order_readers_continue_their_file_and_logical_seeks_another() {
    let domain = Domain { first: 1, last: 60 };
    let original =
        [(b"a", 5), (b"k", 20), (b"k", 40), (b"z", 7)].map(|(key, block)| versioned(key, block));
    let added = [(b"a", 5), (b"k", 10), (b"k", 20), (b"k", 30), (b"k", 40), (b"z", 7)]
        .map(|(key, block)| versioned(key, block));
    let (original_file, original_descriptor, _) =
        crate::file::raw::paged::tests::written(&original, domain);
    let (added_file, added_descriptor, _) = crate::file::raw::paged::tests::written(&added, domain);
    let mut rows = key_ordered(&original_file, &original_descriptor, None);
    let mut found = Vec::new();
    while found.last().is_none_or(|row: &Row| row.block != 20) {
        found.extend(next(&mut rows).unwrap());
    }
    found.extend(after_in(&added_file, &added_descriptor, b"k", 20));
    assert_eq!(
        found,
        [
            versioned(b"a", 5),
            versioned(b"k", 20),
            versioned(b"k", 30),
            versioned(b"k", 40),
            versioned(b"z", 7),
        ]
    );
    assert_eq!(next(&mut rows).unwrap(), [versioned(b"k", 40)]);
}

/// A key-order read stopped after any row of a file resumes in a file that merged its rows with
/// a later range's through the logical position (key, block) alone: every merged row after the
/// position follows, none repeated.
#[test]
fn logical_key_seeks_resume_after_every_row_in_a_merged_file() {
    let mut random = Random(0xC0DE);
    let halves = [Domain { first: 1, last: 30 }, Domain { first: 31, last: 60 }]
        .map(|domain| crate::file::raw::paged::tests::model(&mut random, domain, 10, 300));
    let mut merged = halves[0].clone();
    for (key, versions) in &halves[1] {
        merged.entry(key.clone()).or_default().extend(versions.iter().cloned());
    }
    let domain = Domain { first: 1, last: 60 };
    let first = crate::file::raw::paged::tests::rows_of(&halves[0]);
    let (first_file, first_descriptor, _) = crate::file::raw::paged::tests::written(&first, domain);
    let merged = crate::file::raw::paged::tests::rows_of(&merged);
    let (merged_file, merged_descriptor, _) =
        crate::file::raw::paged::tests::written(&merged, domain);
    for stop in 1..=first.len() {
        let mut rows = key_ordered(&first_file, &first_descriptor, None);
        let mut found = Vec::new();
        while found.len() < stop {
            found.extend(next(&mut rows).unwrap());
        }
        let last = found[stop - 1].clone();
        let mut expected = found.clone();
        expected.extend(
            merged.iter().filter(|row| (row.key(), row.block) > (last.key(), last.block)).cloned(),
        );
        found.extend(after_in(&merged_file, &merged_descriptor, last.key(), last.block));
        assert_eq!(found, expected, "stopped after {stop} rows");
    }
}

/// A latest-version key-order reader stopped after one key's row, having found the next key's
/// row without delivering it, delivers that next key's row first.
#[test]
fn latest_readers_keep_the_next_run_found() {
    let keys = [b"a", b"b", b"c"];
    let source: Vec<Row> =
        keys.iter().flat_map(|key| [versioned(*key, 1), versioned(*key, 2)]).collect();
    let (file, descriptor, _) =
        crate::file::raw::paged::tests::written(&source, Domain { first: 1, last: 4_096 });
    let mut initial = key_ordered(&file, &descriptor, None);
    initial.latest();
    let mut found = next(&mut initial).unwrap();
    assert_eq!(found, [versioned(b"a", 2)]);
    assert!(initial.required().unwrap().is_some());
    found.extend(crate::file::raw::paged::tests::read_all(initial));
    assert_eq!(found, keys.map(|key| versioned(key, 2)));
}

/// Block-order reads of a region whose domain ends at the last block number deliver every row
/// once in either direction and end there.
#[test]
fn block_order_reads_end_at_the_last_block_number() {
    let domain = Domain { first: u32::MAX - 2, last: u32::MAX };
    let source: Vec<Row> = [b"a", b"b"]
        .into_iter()
        .flat_map(|key| domain.blocks().map(move |block| versioned(key, block)))
        .collect();
    let (file, descriptor, _) = crate::file::raw::paged::tests::written(&source, domain);
    let mut chronological = source.clone();
    chronological.sort_by_key(|row| row.block);
    for reverse in [Direction::Forward, Direction::Reverse] {
        let rows = block_ordered(&file, &descriptor, None, reverse);
        let expected: Vec<Row> = match reverse {
            Direction::Forward => chronological.clone(),
            Direction::Reverse => chronological.iter().rev().cloned().collect(),
        };
        assert_eq!(crate::file::raw::paged::tests::read_all(rows), expected, "reverse {reverse:?}");
    }
}

/// Prefixed reads deliver every prefixed row once across calls: in block order a new cursor for
/// every call resumes after the progress `take_scanned` returns, its last row, decoding no page
/// whose block span ends before that row's block; in key order one cursor kept open across the
/// calls decodes at most two pages a call and no page twice.
#[test]
fn prefixed_reads_resume_without_decoding_completed_pages() {
    let domain = Domain { first: 64, last: 95 };
    let mut random = Random(47);
    let key = |byte: u8, index: u16| {
        let [high, low] = index.to_be_bytes();
        [byte, high, low]
    };
    let mut source = Vec::new();
    for index in 0_u16..30 {
        source.push(
            crate::file::raw::storage(
                &key(0x10, index),
                64,
                Some(StorageBytes::inline(b"before")),
                crate::file::raw::paged::tests::BUDGET,
            )
            .unwrap(),
        );
    }
    for index in 0_u16..2_000 {
        let block = 64 + u32::from(index) * 32 / 2_000;
        let value = random.bytes(100);
        source.push(
            crate::file::raw::storage(
                &key(0x20, index),
                block,
                Some(StorageBytes::inline(&value)),
                crate::file::raw::paged::tests::BUDGET,
            )
            .unwrap(),
        );
    }
    for index in 0_u16..30 {
        source.push(
            crate::file::raw::storage(
                &key(0x30, index),
                95,
                Some(StorageBytes::inline(b"after")),
                crate::file::raw::paged::tests::BUDGET,
            )
            .unwrap(),
        );
    }
    let (file, descriptor, _) = crate::file::raw::paged::tests::written(&source, domain);
    let index = crate::file::raw::paged::tests::open(&file, &descriptor).index().clone();
    assert!(index.len() > 3, "{} pages", index.len());
    let prefix = [0x20_u8];
    let expected: Vec<Row> =
        source.iter().filter(|row| row.key().starts_with(&prefix)).cloned().collect();
    let mut chronological = expected.clone();
    chronological.sort_by_key(|row| row.block);

    let mut found = Vec::new();
    let mut progress: Option<(u32, Vec<u8>)> = None;
    loop {
        let mut rows = block_ordered(&file, &descriptor, Some(&prefix), Direction::Forward);
        if let Some((block, last)) = &progress {
            rows.seek_after(*block, last);
        }
        let Some(next) = rows.next_bytes(&|| false).unwrap() else {
            break;
        };
        let required = rows.block_scan_bytes().unwrap() + next;
        let page = rows.read(required + (2 << 10)).unwrap().unwrap();
        let delivered = page.last().map(|row| (row.block, row.key().to_vec()));
        assert_eq!(rows.take_scanned(), delivered);
        let from = match &progress {
            Some((block, _)) => *block,
            None => domain.first,
        };
        let reachable = (0..index.len()).filter(|&at| index.blocks(at).1 >= from).count();
        assert!(
            rows.reads().unit_decodes <= reachable as u64,
            "a call resumed at block {from} decoded {} pages of the {reachable} reaching it",
            rows.reads().unit_decodes
        );
        found.extend(page);
        progress = delivered;
    }
    assert_eq!(found, chronological);

    let mut found = Vec::new();
    let mut decoded = 0;
    let mut rows = key_ordered(&file, &descriptor, Some(&prefix));
    while let Some(required) = rows.required().unwrap() {
        found.extend(rows.read(required + (2 << 10)).unwrap().unwrap());
        let call = core::mem::take(rows.reads_mut()).unit_decodes;
        assert!(call <= 2, "a call decoded {call} pages");
        decoded += call;
    }
    assert_eq!(found, expected);
    assert!(decoded <= index.len() as u64, "{decoded} decodes of {} pages", index.len());
}

/// A key-order read of one key's long run, whose every version spans value pages, holds one
/// version's pages at a time: from opening its reader to its last row it never allocates beyond
/// the largest allowance its `required` reported.
#[test]
fn long_runs_read_in_key_order_within_their_largest_charge() {
    let mut random = Random(53);
    let source: Vec<Row> = (1..=24)
        .map(|block| {
            let value = random.bytes(200 << 10);
            crate::file::raw::storage(
                b"k",
                block,
                Some(StorageBytes::inline(&value)),
                crate::file::raw::paged::tests::BUDGET,
            )
            .unwrap()
        })
        .collect();
    let (file, descriptor) = crate::file::raw::paged::tests::region(
        &[],
        PayloadKind::Storage,
        Domain { first: 1, last: 24 },
        false,
        Source::Rows(&mut |sink| source.iter().cloned().try_for_each(&mut *sink)),
    );
    assert!(descriptor.counts.pages > 3 * 24, "every version spans value pages");
    let mut largest = 0_usize;
    let (returned, peak) = crate::tests::allocated(|| {
        let mut rows = key_ordered(&file, &descriptor, None);
        let mut returned = 0;
        while let Some(required) = rows.required().unwrap() {
            largest = largest.max(required);
            for row in rows.read(required).unwrap().unwrap() {
                assert_eq!(row, source[returned]);
                returned += 1;
            }
        }
        returned
    });
    assert_eq!(returned, source.len());
    assert!(peak <= largest, "peak {peak} exceeds the largest charge {largest}");
}

/// Incompressible values spanning several pages, from opening the reader to its last row, hold
/// no more than the largest allowance `required` reported, in key order and block order either
/// way; a run's one value assembled for a body read holds no more than the reader's workspace.
/// No charge is more than a quarter above what the read holds, besides the part of a
/// block-order pass's byte bound that whole rows of these values cannot fill.
#[test]
fn values_spanning_pages_are_read_within_their_charges() {
    let mut random = Random(59);
    let mut value = || {
        (0..12 * crate::file::raw::paged::PAGE + crate::file::raw::paged::PAGE / 2)
            .map(|_| random.next() as u8)
            .collect::<Vec<u8>>()
    };
    // Three keys' versions at every block fill a block-order pass past its byte bound while it
    // still meets rows that precede the ones it keeps.
    let count = 2_u32;
    let source: Vec<Row> = [b"a", b"b", b"c"]
        .into_iter()
        .flat_map(|key| (1..=count).map(move |block| (key, block)))
        .map(|(key, block)| {
            crate::file::raw::storage(
                key,
                block,
                Some(StorageBytes::inline(&value())),
                crate::file::raw::paged::tests::BUDGET,
            )
            .unwrap()
        })
        .collect();
    assert!(
        source.iter().map(Row::bytes).sum::<usize>() > crate::file::raw::paged::rows::BATCH_BYTES
    );
    let (file, descriptor) = crate::file::raw::paged::tests::region(
        &[],
        PayloadKind::Storage,
        Domain { first: 1, last: count },
        false,
        Source::Rows(&mut |sink| source.iter().cloned().try_for_each(&mut *sink)),
    );
    assert!(descriptor.counts.pages > 12 * source.len() as u64);
    for direction in [None, Some(Direction::Forward), Some(Direction::Reverse)] {
        let mut expected: Vec<&Row> = source.iter().collect();
        if direction.is_some() {
            expected.sort_by_key(|row| (row.block, row.key().to_vec()));
        }
        if direction == Some(Direction::Reverse) {
            expected.reverse();
        }
        let mut largest = 0_usize;
        let (returned, peak) = crate::tests::allocated(|| match direction {
            Some(direction) => {
                let rows = block_ordered(&file, &descriptor, None, direction);
                largest = rows.block_scan_bytes().unwrap();
                check_rows(rows, &expected, &mut largest)
            }
            None => check_rows(key_ordered(&file, &descriptor, None), &expected, &mut largest),
        });
        assert_eq!(returned, source.len(), "{direction:?}");
        assert!(peak <= largest, "{direction:?}: peak {peak} exceeds the largest charge {largest}");
        // A pass's byte bound holds rows of any length, so a block-order charge also counts the
        // part of it that these whole rows cannot fill.
        let unfilled = if direction.is_some() {
            crate::file::raw::paged::rows::BATCH_BYTES % source[0].bytes()
        } else {
            0
        };
        assert!(
            4 * (largest - unfilled) <= 5 * peak,
            "{direction:?}: the largest charge {largest}, less {unfilled} no row fills, is over a quarter above the peak {peak}"
        );
    }

    let body = value();
    let number = 7_u32;
    let row = crate::file::raw::storage(
        &number.to_be_bytes(),
        number,
        Some(StorageBytes::inline(&body)),
        crate::file::raw::paged::tests::BUDGET,
    )
    .unwrap();
    let (file, descriptor) = crate::file::raw::paged::tests::region(
        &[],
        PayloadKind::Storage,
        Domain { first: number, last: number },
        false,
        Source::Rows(&mut |sink| sink(row.clone())),
    );
    let workspace = descriptor.workspace().unwrap() as usize;
    let (read, peak) = crate::tests::allocated(|| {
        let mut pages = crate::file::raw::paged::tests::open(&file, &descriptor);
        let mut decoding = Decoding::default();
        pages
            .written(&mut decoding, &number.to_be_bytes(), number, |stored| {
                Ok(stored[1..] == body[..])
            })
            .unwrap()
    });
    assert_eq!(read, Some(true));
    assert!(peak <= workspace, "a body read peaked at {peak} of {workspace}");
    assert!(
        4 * workspace <= 5 * peak,
        "a body read charged {workspace}, over a quarter above its peak {peak}"
    );
}
