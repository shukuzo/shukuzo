use core::ops::RangeInclusive;
use std::io::Write as _;

use parity_scale_codec::Encode as _;
use redb::{ReadableDatabase as _, ReadableTable as _};
use shukuzo_core::merkle::{Entry, StorageBytes};

use crate::file::packed::{self, Packed, RegionKey, RegionRole};
use crate::file::raw::paged::{Descriptor, Source};
use crate::file::raw::{PayloadKind, Row};
use crate::file::{Domain, Kind, Range, Storage};
use crate::replay::{self, Received};
use crate::store::drain::tests::History;
use crate::store::tests::Signed;
use crate::{Store, StoreError};

/// The blocks of the first file of a chain of 32 blocks per file.
const BLOCKS: RangeInclusive<u32> = 0..=31;

/// The file [`crate::testing::region_file`] makes of `binding` and `descriptor`.
fn crafted(
    binding: &packed::Binding,
    blocks_per_file: u32,
    descriptor: Descriptor,
) -> std::fs::File {
    let mut file = tempfile::tempfile().unwrap();
    file.write_all(&crate::testing::region_file(binding, blocks_per_file, descriptor)).unwrap();
    file
}

/// A region whose row header passes the reader budget refuses at the open, before any of its
/// pages is read: within the budget, the open reads its index, whose bytes are not one.
#[test]
fn received_open_bounds_its_readers_before_reading() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Signed::new().open(directory.path(), None);
    let chain = store.chain();
    let binding = packed::Binding {
        chain: chain.genesis_hash(),
        kind: packed::Kind::Changes,
        range: Range::Changes(BLOCKS),
    };
    let open = |header| {
        let file = crafted(
            &binding,
            chain.blocks_per_file(),
            crate::testing::declared(&BLOCKS, Some(header)),
        );
        Received::open(file, BLOCKS, 0, chain)
    };
    let past = open(replay::REPLAY_BYTES as u64 + 1);
    assert!(matches!(past, Err(StoreError::InsufficientMemory)), "{past:?}");
    let within = open(4);
    assert!(matches!(within, Err(StoreError::ChecksumMismatch)), "{within:?}");
}

/// A received file binds its chain, kind and range, and the open refuses any other. Its blocks
/// are read in order.
#[test]
fn received_open_refuses_another_binding() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Signed::new().open(directory.path(), None);
    let chain = store.chain();
    let bound = |hash, kind| packed::Binding { chain: hash, kind, range: Range::Changes(BLOCKS) };
    let open = |binding: &packed::Binding, range| {
        let file =
            crafted(binding, chain.blocks_per_file(), crate::testing::declared(&BLOCKS, None));
        Received::open(file, range, 0, chain)
    };
    let own = bound(chain.genesis_hash(), packed::Kind::Changes);
    for (case, refused) in [
        (
            "another chain",
            open(&bound(sp_core::H256::repeat_byte(7), packed::Kind::Changes), BLOCKS),
        ),
        ("another kind", open(&bound(chain.genesis_hash(), packed::Kind::Merkle), BLOCKS)),
        ("another range", open(&own, 0..=15)),
    ] {
        assert!(matches!(refused, Err(StoreError::BindingMismatch)), "{case}: {refused:?}");
    }
    let mut received = open(&own, BLOCKS).unwrap();
    assert_eq!(received.rows(0).unwrap(), (Vec::new(), Vec::new()));
    assert!(matches!(received.rows(2), Err(StoreError::InvalidRange)));
}

/// The one packed Changes file `store` keeps.
fn changes_file(store: &Store) -> crate::File {
    let read = store.core().db.begin_read().unwrap();
    let mut files: Vec<_> = read
        .open_table(crate::store::FILES)
        .unwrap()
        .iter()
        .unwrap()
        .map(Result::unwrap)
        .filter(|(key, _)| packed::Kind::of(&key.value().0) == packed::Kind::Changes)
        .map(|(_, record)| record.value().file)
        .collect();
    files.dedup();
    let [file] = files[..] else { panic!("one Changes file: {files:?}") };
    file
}

/// A store built by commits closes a range; a fresh store replays that Changes file block by
/// block through the commit and closes a file of the same name.
#[test]
fn a_replayed_changes_file_closes_to_the_same_file() {
    let signed = Signed::new();
    let source_directory = shukuzo_test_utils::directory::scratch();
    let source = signed.open(source_directory.path(), None);
    let mut parent = signed.headers[0].clone();
    let mut blocks = Vec::new();
    for number in parent.number + 1..signed.blocks_per_file {
        let (header, changes) = signed.child(&source, &parent, (b"replayed", number.encode()), &[]);
        let finalized = source
            .authority_set()
            .advance(core::slice::from_ref(&header), Some(&signed.justify(&header)))
            .unwrap()
            .unwrap();
        crate::testing::commit(
            &source,
            header.clone(),
            changes,
            Vec::new(),
            shukuzo_test_support::history::empty_body(),
            &finalized,
        )
        .unwrap();
        parent = header;
        blocks.push(finalized);
    }
    source.close_all().unwrap();
    let file = changes_file(&source);
    let replica_directory = shukuzo_test_utils::directory::scratch();
    let replica = signed.open(replica_directory.path(), None);
    let range = blocks[0].header().number..=parent.number;
    let mut received = Received::open(
        std::fs::File::open(source.core().shared.directory.join(file.name())).unwrap(),
        range.clone(),
        *range.start(),
        replica.chain(),
    )
    .unwrap();
    for finalized in &blocks {
        let (main, children) = received.rows(finalized.header().number).unwrap();
        crate::testing::commit(
            &replica,
            finalized.header().clone(),
            main,
            children,
            shukuzo_test_support::history::empty_body(),
            finalized,
        )
        .unwrap();
    }
    replica.close_all().unwrap();
    assert_eq!(changes_file(&replica).name(), file.name());
}

/// Key `at` of the replayed Changes files' one entry.
fn key(at: u8) -> Vec<u8> {
    [[0x3A_u8; 32].as_slice(), &[at]].concat()
}

/// A Changes file over four segments, whose hot keys' arrays fill several Array pages in each
/// segment between cold keys' inline versions on several Keys pages, replays in one pass. Opened
/// at its last block, it reads that block without the pages of the blocks before.
#[test]
fn a_replay_decodes_each_page_once() {
    let replayed_once = |main: fn(u32) -> sp_state_machine::StorageCollection| {
        let blocks_per_file = 4 * crate::limits::SEGMENT_BLOCKS;
        let range = blocks_per_file..=2 * blocks_per_file - 1;
        let mut history = History::new(blocks_per_file, Vec::new());
        let mut committed = Vec::new();
        for number in range.clone() {
            let main = main(number);
            let _ = history.commit(main.clone(), Vec::new());
            crate::store::drain::tests::drain_frozen(&history.store);
            committed.push((number, main));
        }
        let store = &history.store;
        store.close_all().unwrap();
        let kind = Kind::Storage(Storage::Changes(Entry::Main(Entry::of(&key(0)).into_owned())));
        let published = store.core().published.load_full();
        let [(_, kept)] = <[_; 1]>::try_from(
            published.published.catalogue.range(&kind, range.clone()).collect::<Vec<_>>(),
        )
        .unwrap();
        let pin = kept.held(&store.chain().genesis_hash(), &kind);
        let counts = pin.sized().unwrap().descriptor().counts;
        let open = |first| {
            let path = store.core().shared.directory.join(pin.file().name());
            let file = std::fs::File::open(path).unwrap();
            Received::open(file, range.clone(), first, store.chain()).unwrap()
        };
        let mut received = open(*range.start());
        for (number, main) in &committed {
            assert_eq!(received.rows(*number).unwrap(), (main.clone(), Vec::new()), "{number}");
        }
        let [region] = &received.regions[..] else { panic!("one Changes region") };
        assert_eq!(
            region.rows.reads().unit_decodes,
            counts.pages + counts.array_pages,
            "{counts:?}"
        );
        assert!(received.workspace() < replay::REPLAY_BYTES, "{}", received.workspace());

        let (last, main) = committed.pop().unwrap();
        let mut received = open(last);
        assert_eq!(received.rows(last).unwrap(), (main, Vec::new()));
        let [region] = &received.regions[..] else { panic!("one Changes region") };
        assert!(region.rows.reads().unit_decodes < counts.pages + counts.array_pages, "{counts:?}");
        counts
    };

    let counts = replayed_once(|number| {
        (0..64_u8)
            .filter_map(|at| {
                let tag = [number.to_le_bytes(), u32::from(at).to_le_bytes()].concat();
                let value = if at % 2 == 0 {
                    tag.repeat(2)
                } else if number % crate::limits::SEGMENT_BLOCKS == u32::from(at / 2) {
                    sp_crypto_hashing::blake2_256(&tag).repeat(32)
                } else {
                    return None;
                };
                Some((key(at), Some(value)))
            })
            .collect()
    });
    assert!(counts.pages > 1 && counts.array_pages > 4, "{counts:?}");
    let counts = replayed_once(|number| {
        let value = |at: u8| [[at; 44].as_slice(), &number.to_le_bytes()].concat();
        (0..64_u8).map(|at| (key(at), Some(value(at)))).collect()
    });
    assert!(counts.pages == 1 && counts.array_pages > 4, "{counts:?}");
}

/// Three child regions of a received file trained with a shared Keys dictionary decode their rows.
#[test]
fn received_multi_child_file_decodes_with_trained_keys_dictionary() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Signed::new().open(directory.path(), None);
    let chain = store.chain();
    let binding = packed::Binding {
        chain: chain.genesis_hash(),
        kind: packed::Kind::Changes,
        range: Range::Changes(BLOCKS),
    };
    let domain = Domain { first: *BLOCKS.start(), last: *BLOCKS.end() };
    let children: Vec<Vec<(Vec<u8>, Vec<u8>)>> = (0_u8..3)
        .map(|child| {
            (0_u16..512)
                .map(|key| {
                    let tag = [[child].as_slice(), &key.to_be_bytes()].concat();
                    let letters = (0_u8..64)
                        .flat_map(|at| sp_crypto_hashing::blake2_256(&[&tag[..], &[at]].concat()))
                        .map(|byte| b'a' + byte % 26);
                    (key.to_be_bytes().to_vec(), letters.collect())
                })
                .collect()
        })
        .collect();
    let rows: Vec<Vec<Row>> = children
        .iter()
        .map(|rows| {
            let row = |(key, value): &(Vec<u8>, Vec<u8>)| {
                crate::file::raw::storage(
                    key,
                    1,
                    Some(StorageBytes::inline(value)),
                    replay::REPLAY_BYTES,
                )
            };
            rows.iter().map(row).collect::<Result<_, _>>().unwrap()
        })
        .collect();
    let mut output = tempfile::tempfile().unwrap();
    let bound = binding.bytes(chain.blocks_per_file());
    let mut writer =
        Packed::try_new(directory.path(), &bound, domain, replay::REPLAY_BYTES, &mut output)
            .unwrap()
            .train_keys(|sampling| {
                for rows in &rows {
                    let source =
                        Source::Rows(&mut |sink| rows.iter().cloned().try_for_each(&mut *sink));
                    sampling.region(PayloadKind::Storage, domain, source)?;
                }
                Ok(())
            })
            .unwrap();
    for (child, rows) in (0_u8..).zip(&rows) {
        let entry = Some(Entry::Child(vec![child].into()));
        let key = RegionKey { entry, role: RegionRole::Changes, from: domain.first };
        writer = writer.push(key, domain, rows).unwrap();
    }
    let _ = writer.finish().unwrap();
    let mut received = Received::open(output, BLOCKS, 0, chain).unwrap();
    assert_eq!(received.rows(0).unwrap(), (Vec::new(), Vec::new()));
    let expected: Vec<_> = (0_u8..)
        .zip(children)
        .map(|(child, rows)| {
            (vec![child], rows.into_iter().map(|(key, value)| (key, Some(value))).collect())
        })
        .collect();
    assert_eq!(received.rows(1).unwrap(), (Vec::new(), expected));
}

/// A received file trained with a shared Keys dictionary keeps that dictionary across an empty
/// Changes region preceding dictionary-compressed Changes regions.
#[test]
fn received_file_keeps_shared_keys_dictionary_across_empty_regions() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Signed::new().open(directory.path(), None);
    let chain = store.chain();
    let binding = packed::Binding {
        chain: chain.genesis_hash(),
        kind: packed::Kind::Changes,
        range: Range::Changes(BLOCKS),
    };
    let domain = Domain { first: *BLOCKS.start(), last: *BLOCKS.end() };
    let children: Vec<Vec<(Vec<u8>, Vec<u8>)>> = (1_u8..4)
        .map(|child| {
            (0_u16..512)
                .map(|key| {
                    let tag = [[child].as_slice(), &key.to_be_bytes()].concat();
                    let letters = (0_u8..64)
                        .flat_map(|at| sp_crypto_hashing::blake2_256(&[&tag[..], &[at]].concat()))
                        .map(|byte| b'a' + byte % 26);
                    (key.to_be_bytes().to_vec(), letters.collect())
                })
                .collect()
        })
        .collect();
    let rows: Vec<Vec<Row>> = children
        .iter()
        .map(|rows| {
            let row = |(key, value): &(Vec<u8>, Vec<u8>)| {
                crate::file::raw::storage(
                    key,
                    1,
                    Some(StorageBytes::inline(value)),
                    replay::REPLAY_BYTES,
                )
            };
            rows.iter().map(row).collect::<Result<_, _>>().unwrap()
        })
        .collect();
    let mut output = tempfile::tempfile().unwrap();
    let bound = binding.bytes(chain.blocks_per_file());
    let mut writer =
        Packed::try_new(directory.path(), &bound, domain, replay::REPLAY_BYTES, &mut output)
            .unwrap()
            .train_keys(|sampling| {
                for rows in &rows {
                    let source =
                        Source::Rows(&mut |sink| rows.iter().cloned().try_for_each(&mut *sink));
                    sampling.region(PayloadKind::Storage, domain, source)?;
                }
                Ok(())
            })
            .unwrap();
    let empty_key = RegionKey {
        entry: Some(Entry::Child(vec![0].into())),
        role: RegionRole::Changes,
        from: domain.first,
    };
    writer = writer.push(empty_key, domain, &[]).unwrap();
    for (child, rows) in (1_u8..).zip(&rows) {
        let entry = Some(Entry::Child(vec![child].into()));
        let key = RegionKey { entry, role: RegionRole::Changes, from: domain.first };
        writer = writer.push(key, domain, rows).unwrap();
    }
    let (_, mut written_directory, _) = writer.finish().unwrap();
    let mut has_dictionary = false;
    written_directory
        .visit(&output, |region| {
            has_dictionary |= region.key().role == RegionRole::Dictionary;
            Ok(())
        })
        .unwrap();
    assert!(has_dictionary, "sample must train a shared Keys dictionary");
    let mut received = Received::open(output, BLOCKS, 0, chain).unwrap();
    assert_eq!(received.rows(0).unwrap(), (Vec::new(), Vec::new()));
    let expected: Vec<_> = (1_u8..)
        .zip(children)
        .map(|(child, rows)| {
            (vec![child], rows.into_iter().map(|(key, value)| (key, Some(value))).collect())
        })
        .collect();
    assert_eq!(received.rows(1).unwrap(), (Vec::new(), expected));
}

/// A received block whose rows pass [`replay::BLOCK_BYTES`] is refused by its number and the bound.
#[test]
fn a_received_block_past_the_bound_is_refused() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Signed::new().open(directory.path(), None);
    let chain = store.chain();
    let binding = packed::Binding {
        chain: chain.genesis_hash(),
        kind: packed::Kind::Changes,
        range: Range::Changes(BLOCKS),
    };
    let domain = Domain { first: *BLOCKS.start(), last: *BLOCKS.end() };
    let value = vec![0xA5; 1 << 20];
    let rows: Vec<Row> = (0..=u32::try_from(replay::BLOCK_BYTES / value.len()).unwrap())
        .map(|key| {
            crate::file::raw::storage(
                &key.to_be_bytes(),
                1,
                Some(StorageBytes::inline(&value)),
                replay::REPLAY_BYTES,
            )
        })
        .collect::<Result<_, _>>()
        .unwrap();
    let key = RegionKey {
        entry: Some(Entry::Main(Entry::of(b"key").into_owned())),
        role: RegionRole::Changes,
        from: domain.first,
    };
    let mut output = tempfile::tempfile().unwrap();
    let bound = binding.bytes(chain.blocks_per_file());
    let _ = Packed::try_new(directory.path(), &bound, domain, replay::REPLAY_BYTES, &mut output)
        .unwrap()
        .push(key, domain, &rows)
        .unwrap()
        .finish()
        .unwrap();
    drop(rows);
    let mut received = Received::open(output, BLOCKS, 0, chain).unwrap();
    assert_eq!(received.rows(0).unwrap(), (Vec::new(), Vec::new()));
    let refused = received.rows(1).map(|(main, children)| (main.len(), children.len()));
    assert!(
        matches!(refused, Err(StoreError::BlockTooLarge { block: 1, bound: replay::BLOCK_BYTES })),
        "{refused:?}"
    );
}
