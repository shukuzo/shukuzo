use std::collections::{BTreeMap, BTreeSet};

use shukuzo_core::merkle::Entry;

use crate::Store;
use crate::availability::tests::{BLOCKS_PER_FILE, file, remove, seed_from};
use crate::file::{Chain, Kind, Storage};
use crate::store::tests::open;

/// A seeded history over three file ranges in which `a` changes at every block, `b` is removed
/// at block 40 and `c` is created at block 70.
fn seeded(store: &Store) {
    let mut previous = BTreeMap::new();
    for block in 1..3 * BLOCKS_PER_FILE {
        let mut state = BTreeMap::from([(b"a".to_vec(), vec![u8::try_from(block % 7).unwrap()])]);
        if block < 40 {
            let _ = state.insert(b"b".to_vec(), vec![1]);
        }
        if block >= 70 {
            let _ = state.insert(b"c".to_vec(), vec![2]);
        }
        seed_from(store, block, &previous, &state);
        previous = state;
    }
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
            let rows = super::read(
                store,
                &published,
                block..=block,
                3 * BLOCKS_PER_FILE - 1,
                &BTreeSet::from([wanted.clone()]),
            )
            .unwrap();
            assert_eq!(
                super::at(&rows, block).absent.contains(&wanted),
                !named,
                "projected key {key} at {block} after {context}"
            );
            let selected = crate::inventory::tests::main_member(&chain, record, &[key], block);
            assert_eq!(selected, named, "native key {key} at {block} after {context}");
        }
    }
}

fn blocks(range: u32) -> core::ops::RangeInclusive<u32> {
    range * BLOCKS_PER_FILE + 1..=(range + 1) * BLOCKS_PER_FILE - 1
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

fn apply(store: &Store, write: &Write) {
    match write {
        Write::Merkle(range) => {
            let _ = file(store, &Kind::Chain(Chain::Merkle), blocks(*range));
        }
        Write::Changes(key, range) => {
            let _ = file(store, &Kind::Storage(Storage::Changes(entry(*key))), blocks(*range));
        }
        Write::Snapshot(key, block) => {
            let _ = file(store, &Kind::Storage(Storage::Snapshot(entry(*key))), *block..=*block);
        }
        Write::Remove(kind, from) => remove(store, kind, *from),
    }
}

/// Source membership follows closures, snapshots and removal in the middle of a range.
#[test]
fn source_projection_follows_out_of_order_writes() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    seeded(&store);
    let script = [
        Write::Merkle(0),
        Write::Changes(b'a', 0),
        Write::Merkle(2),
        Write::Changes(b'a', 2),
        Write::Changes(b'c', 2),
        Write::Merkle(1),
        Write::Changes(b'b', 1),
        Write::Snapshot(b'a', 2 * BLOCKS_PER_FILE),
        Write::Changes(b'b', 0),
        Write::Remove(Kind::Chain(Chain::Merkle), *blocks(1).start()),
        Write::Merkle(1),
        Write::Remove(Kind::Storage(Storage::Changes(entry(b'a'))), *blocks(0).start()),
    ];
    for (at, write) in script.iter().enumerate() {
        apply(&store, write);
        assert_seeded_inventory(&store, &format!("write {at}: {write:?}"));
    }
}

/// Including seed four, which previously observed stale membership beyond a removed file.
#[test]
fn seeded_removals_preserve_authenticated_points() {
    for seed_value in 1..=4_u64 {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
        seeded(&store);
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
                3 => Write::Snapshot(key, blocks(range).start() + next(BLOCKS_PER_FILE - 1)),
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
            apply(&store, &write);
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
    let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    seeded(&store);
    let end = 3 * BLOCKS_PER_FILE - 1;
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
        apply(&store, write);
        let published = store.core().published.load_full();
        let whole = super::read(&store, &published, 1..=end, end, &requested).unwrap();
        for start in 2..=end {
            let rows = super::read(&store, &published, start..=end, end, &requested).unwrap();
            for block in start..=end {
                let (bounded, walked) = (super::at(&rows, block), super::at(&whole, block));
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
    use crate::state::kept::MerkleSource;

    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    seeded(&store);
    let merkle = Kind::Chain(Chain::Merkle);
    for range in [blocks(0), 8..=15, blocks(2), 70..=75] {
        let _ = file(&store, &merkle, range);
    }
    let published = store.core().published.load_full();
    let catalogue = published.file_catalogue(crate::store::FileAccess::Physical);
    let facts = &published.published;
    let held = |block: &u32| match crate::state::kept::merkle_source(facts, *block) {
        Some(MerkleSource::Flat) => true,
        Some(MerkleSource::File(row)) => {
            catalogue.permits(&(merkle.clone(), *row.record().range.blocks().start()), row)
        }
        None => false,
    };
    let end = 3 * BLOCKS_PER_FILE;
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
