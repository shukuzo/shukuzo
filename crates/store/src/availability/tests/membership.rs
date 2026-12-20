use std::collections::{BTreeMap, BTreeSet};

use shukuzo_core::merkle::Entry;

use crate::Store;
use crate::availability::tests;
use crate::file::{Chain, Kind, Storage};
use crate::import::history::point;
use crate::state::kept::MerkleSource;

/// A seeded history over three file ranges in which `a` changes at every block, `b` is removed
/// at block 40 and `c` is created at block 70.
fn seeded(store: &Store) -> tests::Seeded {
    let mut changes = tests::Seeded::new();
    let mut previous = BTreeMap::new();
    for block in 1..3 * tests::BLOCKS_PER_FILE {
        let mut state = BTreeMap::from([(b"a".to_vec(), vec![u8::try_from(block % 7).unwrap()])]);
        if block < 40 {
            let _ = state.insert(b"b".to_vec(), vec![1]);
        }
        if block >= 70 {
            let _ = state.insert(b"c".to_vec(), vec![2]);
        }
        tests::seed_from(store, &mut changes, block, &previous, &state);
        previous = state;
    }
    // The tests install and remove the three ranges independently. Record the empty
    // snapshots at the sampled points even when the preceding range is missing.
    for (key, block) in [(b'b', 40), (b'b', 69), (b'b', 70), (b'c', 39), (b'c', 40), (b'c', 69)] {
        apply(store, &changes, &Write::Snapshot(key, block));
    }
    changes
}

/// Checks literal seeded membership where an authenticated source owns the block.
fn assert_seeded_inventory(store: &Store, context: &str) {
    let published = store.core().published.load_full();
    let chain = store.chain().genesis_hash();
    for block in [39, 40, 69, 70] {
        let kind = Kind::Chain(Chain::Merkle);
        let Some((_, record)) = published.published.catalogue.range(&kind, ..=block).next_back()
        else {
            continue;
        };
        if !record.record().range.blocks().contains(&block) {
            continue;
        }
        for (key, named) in [(b'a', true), (b'b', block < 40), (b'c', block >= 70)] {
            let wanted = entry(key);
            let rows = tests::read(
                store,
                &published,
                block..=block,
                3 * tests::BLOCKS_PER_FILE - 1,
                &BTreeSet::from([wanted.clone()]),
            )
            .unwrap();
            assert_eq!(
                tests::at(&rows, block).absent.contains(&wanted),
                !named,
                "projected key {key} at {block} after {context}"
            );
            let selected = crate::inventory::tests::main_member(&chain, record, &[key], block);
            assert_eq!(selected, named, "native key {key} at {block} after {context}");
        }
    }
}

fn blocks(range: u32) -> core::ops::RangeInclusive<u32> {
    range * tests::BLOCKS_PER_FILE + 1..=(range + 1) * tests::BLOCKS_PER_FILE - 1
}

/// One writer of the scripted and randomized sequences.
#[derive(Debug, Clone)]
enum Write {
    Merkle(u32),
    Changes(u8, u32),
    Snapshot(u8, u32),
    Remove(Kind, u32),
}

fn entry(key: u8) -> Entry {
    Entry::Main(Entry::of(&[key]).into_owned())
}

fn apply(store: &Store, seeded: &tests::Seeded, write: &Write) {
    match write {
        Write::Merkle(range) => {
            let _ = tests::file(store, seeded, &Kind::Chain(Chain::Merkle), blocks(*range));
        }
        Write::Changes(key, range) => {
            let _ = tests::file(
                store,
                seeded,
                &Kind::Storage(Storage::Changes(entry(*key))),
                blocks(*range),
            );
        }
        Write::Snapshot(key, block) => {
            let _ = tests::file(
                store,
                seeded,
                &Kind::Storage(Storage::Snapshot(entry(*key))),
                *block..=*block,
            );
        }
        Write::Remove(kind, from) => tests::remove(store, kind, *from),
    }
}

/// Source membership follows closures, snapshots and removal in the middle of a range.
#[test]
fn source_projection_follows_out_of_order_writes() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store =
        crate::store::tests::open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    let changes = seeded(&store);
    let point = |key: u8, block| {
        let published = store.core().published.load_full();
        let mut selection =
            crate::state::kept::Selection::try_new(&published, block, &entry(key), 1, None)
                .unwrap();
        point::select_files(
            store.core(),
            &store.chain().genesis_hash(),
            &published,
            &point::EntryKey { entry: &entry(key), key: &[key] },
            block,
            &mut shukuzo_core::memory::Charge::default(),
            None,
            &mut selection,
        )
        .unwrap()
    };
    let wanted = entry(b'b');
    let published = store.core().published.load_full();
    let rows = tests::read(
        &store,
        &published,
        39..=40,
        3 * tests::BLOCKS_PER_FILE - 1,
        &BTreeSet::from([wanted.clone()]),
    )
    .unwrap();
    assert!(!tests::has(&rows, 39, &wanted));
    assert!(!tests::at(&rows, 39).absent.contains(&wanted));
    assert!(tests::has(&rows, 40, &wanted));
    assert!(tests::at(&rows, 40).absent.contains(&wanted));
    assert_eq!(point(b'b', 40), None);
    let script = [
        Write::Merkle(0),
        Write::Changes(b'a', 0),
        Write::Merkle(2),
        Write::Changes(b'a', 2),
        Write::Changes(b'c', 2),
        Write::Merkle(1),
        Write::Changes(b'b', 1),
        Write::Snapshot(b'a', 2 * tests::BLOCKS_PER_FILE),
        Write::Changes(b'b', 0),
        Write::Remove(Kind::Chain(Chain::Merkle), *blocks(1).start()),
        Write::Merkle(1),
        Write::Remove(Kind::Storage(Storage::Changes(entry(b'a'))), *blocks(0).start()),
    ];
    for (at, write) in script.iter().enumerate() {
        apply(&store, &changes, write);
        assert_seeded_inventory(&store, &format!("write {at}: {write:?}"));
    }
    // The changes file for 65..=95 spans the empty snapshot at 69. Only its later
    // writes contribute, starting with the creation at 70.
    let created = entry(b'c');
    let published = store.core().published.load_full();
    let rows = tests::read(
        &store,
        &published,
        69..=70,
        3 * tests::BLOCKS_PER_FILE - 1,
        &BTreeSet::from([created.clone()]),
    )
    .unwrap();
    assert!(tests::at(&rows, 69).absent.contains(&created));
    assert!(!tests::at(&rows, 70).absent.contains(&created));
    assert_eq!(point(b'c', 69), None);
    let row = point(b'c', 70).unwrap();
    assert_eq!(row.block, 70);
    assert_eq!(row.into_stored().unwrap().unwrap().bytes, [2]);
}

/// Including seed four, which previously observed stale membership beyond a removed file.
#[test]
fn seeded_removals_preserve_authenticated_points() {
    for seed_value in 1..=4_u64 {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let changes = seeded(&store);
        let mut state = seed_value;
        let mut next = |bound: u32| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            u32::try_from((state >> 33) % u64::from(bound)).unwrap()
        };
        let mut installed: Vec<(Kind, u32)> = Vec::new();
        let mut done = Vec::new();
        for _ in 0..14 {
            let range = next(3);
            let key = b"abc"[usize::try_from(next(3)).unwrap()];
            let write = match next(5) {
                0 | 1 => Write::Merkle(range),
                2 => Write::Changes(key, range),
                3 => Write::Snapshot(key, blocks(range).start() + next(tests::BLOCKS_PER_FILE - 1)),
                _ => match installed.len() {
                    0 => Write::Merkle(range),
                    count => {
                        let (kind, from) = installed
                            .remove(usize::try_from(next(u32::try_from(count).unwrap())).unwrap());
                        Write::Remove(kind, from)
                    }
                },
            };
            let key = match &write {
                Write::Merkle(range) => Some((Kind::Chain(Chain::Merkle), *blocks(*range).start())),
                Write::Changes(key, range) => {
                    Some((Kind::Storage(Storage::Changes(entry(*key))), *blocks(*range).start()))
                }
                Write::Snapshot(key, block) => {
                    Some((Kind::Storage(Storage::Snapshot(entry(*key))), *block))
                }
                Write::Remove(..) => None,
            };
            if let Some(key) = key.filter(|key| !installed.contains(key)) {
                installed.push(key);
            }
            apply(&store, &changes, &write);
            done.push(write);
            assert_seeded_inventory(&store, &format!("seed {seed_value}: {done:?}"));
        }
    }
}

/// A projection over `start..=end` answers every block as the projection from the first block:
/// the walks bounded at each entry's anchor lose no anchor, carry or regained gap.
#[test]
fn bounded_projection_answers_as_the_walk_from_the_first_block() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store =
        crate::store::tests::open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    let changes = seeded(&store);
    let end = 3 * tests::BLOCKS_PER_FILE - 1;
    let requested = BTreeSet::from([entry(b'a'), entry(b'b'), entry(b'c')]);
    let script = [
        Write::Merkle(0),
        Write::Merkle(2),
        Write::Snapshot(b'a', 20),
        Write::Changes(b'a', 0),
        Write::Changes(b'c', 2),
        Write::Snapshot(b'b', 10),
        Write::Changes(b'b', 0),
        Write::Snapshot(b'a', 70),
        Write::Changes(b'a', 2),
        Write::Snapshot(b'c', 80),
        Write::Merkle(1),
        Write::Changes(b'b', 1),
        Write::Remove(Kind::Chain(Chain::Merkle), *blocks(0).start()),
    ];
    for (at, write) in script.iter().enumerate() {
        apply(&store, &changes, write);
        let published = store.core().published.load_full();
        let whole = tests::read(&store, &published, 1..=end, end, &requested).unwrap();
        for start in 2..=end {
            let rows = tests::read(&store, &published, start..=end, end, &requested).unwrap();
            for block in start..=end {
                let (bounded, walked) = (tests::at(&rows, block), tests::at(&whole, block));
                assert!(
                    bounded.available == walked.available && bounded.absent == walked.absent,
                    "write {at} {write:?}, {start}..={end} at {block}: {bounded:?} for {walked:?}"
                );
            }
        }
    }
}

/// The Merkle admission refuses at the first block the per-block rule refuses, across a missing
/// Merkle file and rows nested in others.
#[test]
fn merkle_admission_refuses_at_the_first_unheld_block() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store =
        crate::store::tests::open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    let changes = seeded(&store);
    let merkle = Kind::Chain(Chain::Merkle);
    for range in [blocks(0), 8..=15, blocks(2), 70..=75] {
        let _ = tests::file(&store, &changes, &merkle, range);
    }
    let published = store.core().published.load_full();
    let catalogue = published.file_catalogue(crate::store::FileAccess::Physical);
    let facts = &published.published;
    let held = |block: &u32| match crate::state::kept::holding::merkle_source(facts, *block) {
        Some(MerkleSource::Flat) => true,
        Some(MerkleSource::File(row)) => {
            catalogue.permits(&(merkle.clone(), *row.record().range.blocks().start()), row)
        }
        None => false,
    };
    let end = 3 * tests::BLOCKS_PER_FILE;
    for first in 0..=end {
        for last in first..=end {
            let refused = match crate::availability::merkle(facts, &catalogue, first..=last) {
                Ok(()) => None,
                Err(crate::StoreError::MissingHistory { block }) => Some(block),
                Err(error) => panic!("{first}..={last}: {error}"),
            };
            assert_eq!(refused, (first..=last).find(|block| !held(block)), "{first}..={last}");
        }
    }
}
