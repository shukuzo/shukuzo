use core::ops::RangeInclusive;
use std::io::Write as _;
use std::os::unix::fs::FileExt as _;

use parity_scale_codec::Encode as _;
use redb::{ReadableDatabase as _, ReadableTable as _};
use shukuzo_core::merkle::{Entry, StorageBytes};

use crate::file::packed::{self, Packed, RegionKey, RegionRole};
use crate::file::raw::paged::{self, Descriptor, Source};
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

/// The directory record of the region of `role` that `descriptor` declares from `base` on.
fn record(entry: Option<Entry>, role: RegionRole, base: u64, descriptor: Descriptor) -> Vec<u8> {
    let region = packed::Region {
        key: RegionKey { entry, role, from: descriptor.domain.first },
        first: Vec::new(),
        base,
        length: descriptor.sections.iter().map(|(length, _)| length).sum(),
        format: packed::directory::Format::Paged { descriptor },
    };
    let mut record = Vec::new();
    region.encode_to(&mut record);
    record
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

/// The regions of a file count against the reader budget as its directory is read: the one that
/// passes it refuses, before the record after it is decoded.
#[test]
fn received_open_counts_its_regions_as_the_directory_is_read() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Signed::new().open(directory.path(), None);
    let chain = store.chain();
    let range = Range::Changes(BLOCKS);
    let bound = packed::Binding { chain: chain.genesis_hash(), kind: packed::Kind::Changes, range }
        .bytes(chain.blocks_per_file());
    let half = crate::testing::declared(&BLOCKS, Some(replay::REPLAY_BYTES as u64 / 2));
    let region = |child: u8| {
        let base = bound.len() as u64 + 128 * u64::from(child);
        record(Some(Entry::Child(vec![child].into())), RegionRole::Changes, base, half.clone())
    };
    let records = [region(0), region(1), vec![0xFF]];
    let mut file = tempfile::tempfile().unwrap();
    file.write_all(&crate::testing::leaf_file(&bound, &[0; 256], half.domain, &records)).unwrap();
    let refused = Received::open(file, BLOCKS, 0, chain);
    assert!(matches!(refused, Err(StoreError::InsufficientMemory)), "{refused:?}");
}

/// A received Changes file holds no region of another kind.
#[test]
fn received_open_refuses_a_region_of_another_role() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Signed::new().open(directory.path(), None);
    let chain = store.chain();
    let range = Range::Changes(BLOCKS);
    let bound = packed::Binding { chain: chain.genesis_hash(), kind: packed::Kind::Changes, range }
        .bytes(chain.blocks_per_file());
    let bodies = Descriptor {
        kind: packed::Kind::Bodies.payload(),
        ..crate::testing::declared(&BLOCKS, None)
    };
    let domain = bodies.domain;
    let records = [record(None, RegionRole::Bodies, bound.len() as u64, bodies)];
    let mut file = tempfile::tempfile().unwrap();
    file.write_all(&crate::testing::leaf_file(&bound, &[], domain, &records)).unwrap();
    let refused = Received::open(file, BLOCKS, 0, chain);
    assert!(matches!(refused, Err(StoreError::MalformedPage)), "{refused:?}");
}

/// A received file binds its chain, kind and range, and the open refuses any other, as it does a
/// binding longer than any. Its blocks are read in order.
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
    let mut bound = own.bytes(chain.blocks_per_file());
    assert_eq!(bound.len(), packed::Binding::BYTES);
    bound.push(0);
    let mut file = tempfile::tempfile().unwrap();
    let domain = own.domain();
    file.write_all(&crate::testing::leaf_file(&bound, &[], domain, &[vec![0]])).unwrap();
    let refused = Received::open(file, BLOCKS, 0, chain);
    assert!(matches!(refused, Err(StoreError::InvalidExtent)), "{refused:?}");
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

/// A Changes file of `chain` over [`BLOCKS`] under `directory` with a region for each child trie
/// `children` names, all but child 0 of rows that block 1 writes, whose Keys pages share a trained
/// dictionary; with its directory and those rows as a replay gives them.
fn trained(
    directory: &std::path::Path,
    chain: &crate::chain::Chain,
    children: core::ops::Range<u8>,
) -> (std::fs::File, packed::Directory, sp_state_machine::ChildStorageCollection) {
    let binding = packed::Binding {
        chain: chain.genesis_hash(),
        kind: packed::Kind::Changes,
        range: Range::Changes(BLOCKS),
    };
    let domain = Domain { first: *BLOCKS.start(), last: *BLOCKS.end() };
    let expected: sp_state_machine::ChildStorageCollection = children
        .clone()
        .filter(|child| *child != 0)
        .map(|child| {
            let rows = (0..96 * u16::from(child).pow(2)).map(|key| {
                let tag = [[child].as_slice(), &key.to_be_bytes()].concat();
                let letters = (0_u8..64)
                    .flat_map(|at| sp_crypto_hashing::blake2_256(&[&tag[..], &[at]].concat()))
                    .map(|byte| b'a' + byte % 26);
                (key.to_be_bytes().to_vec(), Some(letters.collect()))
            });
            (vec![child], rows.collect())
        })
        .collect();
    let rows = |child: u8| -> Vec<Row> {
        let row = |(key, value): &(Vec<u8>, Option<Vec<u8>>)| {
            let value = value.as_deref().map(StorageBytes::inline);
            crate::file::raw::storage(key, 1, value, replay::REPLAY_BYTES).unwrap()
        };
        let written = expected.iter().find(|(written, _)| *written == [child]);
        written.map_or(Vec::new(), |(_, rows)| rows.iter().map(row).collect())
    };
    let mut output = tempfile::tempfile().unwrap();
    let bound = binding.bytes(chain.blocks_per_file());
    let mut writer = Packed::try_new(directory, &bound, domain, replay::REPLAY_BYTES, &mut output)
        .unwrap()
        .train_keys(|sampling| {
            for child in children.clone() {
                let source =
                    Source::Rows(&mut |sink| rows(child).into_iter().try_for_each(&mut *sink));
                sampling.region(PayloadKind::Storage, domain, source)?;
            }
            Ok(())
        })
        .unwrap();
    for child in children {
        let entry = Some(Entry::Child(vec![child].into()));
        let key = RegionKey { entry, role: RegionRole::Changes, from: domain.first };
        writer = writer.push(key, domain, &rows(child)).unwrap();
    }
    let (_, written, _) = writer.finish().unwrap();
    (output, written, expected)
}

/// The regions of a received file decode their rows with the Keys dictionary they share, also
/// after a region without rows.
#[test]
fn received_regions_share_the_trained_keys_dictionary() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Signed::new().open(directory.path(), None);
    for children in [1..4, 0..4] {
        let (file, _, expected) = trained(directory.path(), store.chain(), children);
        let mut received = Received::open(file, BLOCKS, 0, store.chain()).unwrap();
        assert_eq!(received.rows(0).unwrap(), (Vec::new(), Vec::new()));
        assert_eq!(received.rows(1).unwrap(), (Vec::new(), expected));
    }
}

/// A region binds the Keys dictionary its file holds: one that names another length or CRC32C is
/// refused as the file's content.
#[test]
fn a_received_region_binds_the_dictionary_of_its_file() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Signed::new().open(directory.path(), None);
    let (file, mut written, _) = trained(directory.path(), store.chain(), 1..4);
    let mut regions = Vec::new();
    let collect = |region: &packed::Region| {
        regions.push(region.clone());
        Ok(())
    };
    written.visit(&file, collect).unwrap();
    assert!(regions[0].dictionary().is_some());
    // The dictionary and the first region alone make a file shorter than the longest dictionary.
    let end = usize::try_from(regions[2].base()).unwrap();
    assert!(end < paged::DICTIONARY);
    regions.truncate(2);
    let packed::Footer { domain, binding: (binding, _), .. } = written.footer;
    let mut bytes = vec![0; end];
    file.read_exact_at(&mut bytes, 0).unwrap();
    let (binding, payload) = bytes.split_at(usize::try_from(binding).unwrap());
    let open = |edit: fn(&mut (u64, u32))| {
        let mut regions = regions.clone();
        let packed::directory::Format::Paged { descriptor } = &mut regions[1].format else {
            panic!("the dictionary precedes the Changes region")
        };
        edit(&mut descriptor.dictionary);
        let records: Vec<_> = regions
            .iter()
            .map(|region| {
                let mut record = Vec::new();
                region.encode_to(&mut record);
                record
            })
            .collect();
        let mut file = tempfile::tempfile().unwrap();
        file.write_all(&crate::testing::leaf_file(binding, payload, domain, &records)).unwrap();
        Received::open(file, BLOCKS, 0, store.chain())
    };
    let _ = open(|_| ()).unwrap();
    let edits: [fn(&mut (u64, u32)); 2] = [
        |dictionary| dictionary.0 = u64::try_from(paged::DICTIONARY).unwrap(),
        |dictionary| dictionary.1 ^= 1,
    ];
    for edit in edits {
        let refused = open(edit);
        assert!(matches!(refused, Err(StoreError::MalformedPage)), "{refused:?}");
    }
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
