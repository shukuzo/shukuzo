use core::ops::RangeInclusive;
use std::collections::{BTreeMap, BTreeSet};

use parity_scale_codec::Encode;
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_core::merkle::{Entry, StorageBytes};
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::{ChildInfo, StateVersion};

use crate::file::raw::paged::Part;
use crate::file::{Kind, Range, Storage};
use crate::state::diff::tests;
use crate::store::Committed;
use crate::store::backend::tests::Signed;
use crate::{Store, StoreError};

type Changes = BTreeMap<u32, BTreeMap<Vec<u8>, Option<Vec<u8>>>>;

fn wide(count: usize) -> u64 {
    u64::try_from(count).unwrap()
}

fn numbered(prefix: u8, number: u32) -> Vec<u8> {
    [[prefix; 32].as_slice(), &number.to_be_bytes()].concat()
}

fn apply(state: &mut BTreeMap<Vec<u8>, Vec<u8>>, rows: &[(Vec<u8>, Option<Vec<u8>>)]) {
    for (key, value) in rows {
        match value {
            Some(value) => {
                let _ = state.insert(key.clone(), value.clone());
            }
            None => {
                let _ = state.remove(key);
            }
        }
    }
}

/// A store of blocks 0 through 191 whose blocks 32 through 159 lie in four files, each writing
/// one key all share and three of its own, and a generation of blocks 160 through 191.
fn filed(directory: &std::path::Path) -> (std::sync::Arc<Store>, Committed, Vec<Vec<u8>>) {
    let mut chain = Signed::new();
    chain.blocks_per_file = 32;
    let store = chain.open_within(directory, 0);
    chain.finalize_through(&store, 159);
    let mut all = BTreeSet::new();
    let mut published = store.core().facts();
    let value = [7; 64];
    for source in 1..=4 {
        let keys = [0, source, 10 + source, 20 + source].map(|number| numbered(0x46, number));
        let rows: Vec<_> = keys
            .iter()
            .map(|key| (key.as_slice(), source * 32 + 3, Some(value.as_slice())))
            .collect();
        let record = crate::inventory::tests::written(
            &store,
            &changes_kind(),
            Range::Changes(source * 32..=source * 32 + 31),
            &rows,
        );
        published.insert(store.core(), &(changes_kind(), source * 32), &record).unwrap();
        all.extend(keys);
    }
    let generation =
        crate::generation::Generation::new(std::sync::Arc::new(event_listener::Event::new()));
    let keys = [numbered(0x46, 0), numbered(0x46, 5), Vec::from(b"z")];
    all.extend(keys.clone());
    generation
        .append(&[std::sync::Arc::new(
            crate::changes::Changes::try_new(
                163,
                StateVersion::V1,
                keys.into_iter().map(|key| (key, None)).collect(),
                Vec::new(),
                &[],
            )
            .unwrap(),
        )])
        .unwrap();
    published.generations = std::sync::Arc::new(vec![crate::store::LiveGeneration {
        ordinal: 160,
        blocks: 160..=191,
        generation,
    }]);
    let published = store.core().opened(published).unwrap();
    (store, published, all.into_iter().collect())
}

fn changes_kind() -> Kind {
    Kind::Storage(Storage::Changes(Entry::Main(Entry::of(&[0x46; 32]).into_owned())))
}

fn page_within(
    keys: &crate::state::diff::TransitionKeys<'_>,
    max_bytes: usize,
    budget: Budget,
) -> Result<(Vec<Vec<u8>>, bool), StoreError> {
    let mut charge = std::sync::Arc::new(budget).charge(0).unwrap();
    keys.page(None, &[], None, max_bytes, &mut charge)
}

/// Pages of any size hold every key of the files and generations once, in order, each page as
/// many as its bytes admit and one at least.
#[test]
fn pages_join_files_and_generations_in_key_order() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, published, all) = filed(directory.path());
    let keys = tests::persisted(&store, &published, 32..=191);
    for max_bytes in [0, 37, 38, 100, 400, 1 << 20_u32] {
        let mut read = Vec::new();
        let mut more = true;
        // Bound: each page starts after the last key of the one before it.
        while more {
            let after = read.last().cloned();
            let mut charge = Charge::default();
            let (page, has_more) =
                keys.page(None, &[], after.as_deref(), max_bytes, &mut charge).unwrap();
            let bytes = page.iter().map(Encode::encoded_size).sum::<usize>();
            assert!(page.len() == 1 || bytes <= max_bytes, "{} keys in {max_bytes}", page.len());
            assert_eq!(
                charge.bytes(),
                page.iter().map(|key| size_of::<Vec<u8>>() + key.len()).sum::<usize>()
            );
            read.extend(page);
            more = has_more;
            if more {
                let next = all[read.len()].encoded_size();
                assert!(bytes + next > max_bytes, "a page of {bytes} bytes has room for {next}");
            }
        }
        assert_eq!(read, all);
    }
}

/// A page charges the reader of one file at a time beside its keys, and opens none for a caller
/// that has left.
#[test]
fn a_page_holds_one_file_at_a_time() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, published, all) = filed(directory.path());
    let keys = tests::persisted(&store, &published, 32..=191);
    let left = Budget::try_new(1 << 30_u32).unwrap().while_active(|| false);
    assert_eq!(store.core().shared.open_files.count().get(), 0);
    let Err(StoreError::QueryClosed) = page_within(&keys, 1 << 20_u32, left) else {
        panic!("a file opened for a caller that has left")
    };
    assert_eq!(store.core().shared.open_files.count().get(), 0);
    let only_generation = tests::persisted(&store, &published, 160..=191);
    let Err(StoreError::QueryClosed) = page_within(
        &only_generation,
        1 << 20_u32,
        Budget::try_new(1 << 30_u32).unwrap().while_active(|| false),
    ) else {
        panic!("a generation scanned for a caller that has left")
    };
    let mut readers = Vec::new();
    for ((held, _), kept) in published.published.catalogue.iter() {
        if *held == changes_kind() {
            let pin = kept.held(&store.chain().genesis_hash(), held);
            readers.push(pin.region_bytes(&pin.region().unwrap().0).unwrap());
        }
    }
    assert_eq!(readers.len(), 4);
    let reader = *readers.iter().max().unwrap();
    let held = all.iter().map(|key| size_of::<Vec<u8>>() + key.len()).sum::<usize>();
    let (read, more) =
        page_within(&keys, 1 << 20_u32, Budget::try_new(reader + held).unwrap()).unwrap();
    assert_eq!((&read, more), (&all, false));
    let Err(StoreError::InsufficientMemory) =
        page_within(&keys, 1 << 20_u32, Budget::try_new(reader - 1).unwrap())
    else {
        panic!("a reader opened beyond its budget")
    };
    let one_key = size_of::<Vec<u8>>() + all[0].len();
    let tight = reader + one_key + all[1].len();
    assert_eq!(
        page_within(&keys, all[0].encoded_size(), Budget::try_new(tight).unwrap()).unwrap(),
        (vec![all[0].clone()], true)
    );
    let Err(StoreError::InsufficientMemory) =
        page_within(&keys, all[0].encoded_size(), Budget::try_new(tight - 1).unwrap())
    else {
        panic!("the page cut was kept outside its budget")
    };
}

fn recorded() -> Changes {
    let slice = shukuzo_test_support::slice::slice();
    let mut children: BTreeMap<_, _> = slice
        .state
        .iter()
        .filter_map(|(child, rows)| child.as_ref().map(|child| (child.clone(), rows.clone())))
        .collect();
    let mut recorded = BTreeMap::new();
    // reason: a slice records one change set for each of its blocks.
    for (block, changes) in slice.blocks.iter().zip(&slice.changes) {
        let mut main = BTreeMap::new();
        for (child, rows) in changes {
            let Some(child) = child else {
                main.extend(rows.iter().cloned());
                continue;
            };
            let state = children.entry(child.clone()).or_insert(BTreeMap::new());
            apply(state, rows);
            let root = if state.is_empty() {
                None
            } else {
                Some(Vec::from(
                    BlakeTwo256::trie_root(
                        state.iter().map(|(key, value)| (key.clone(), value.clone())).collect(),
                        StateVersion::V1,
                    )
                    .as_bytes(),
                ))
            };
            let _ = main
                .insert(ChildInfo::new_default(child).prefixed_storage_key().into_inner(), root);
        }
        let _ = recorded.insert(block.header.number, main);
    }
    recorded
}

#[derive(Default)]
struct Counted {
    largest_block: u32,
    largest_runs: u64,
    largest_changed_keys: usize,
}

fn counted(changes: &Changes, blocks: RangeInclusive<u32>, block: u32) -> Counted {
    let mut chain = Signed::new();
    chain.blocks_per_file = 64;
    // reason: the recorded ranges are the slice's, far above the fixture's usual first block,
    // so the chain starts just below the measured range and finalizes the blocks through it.
    chain.headers[0].number = *blocks.start() - 1;
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open_within(directory.path(), 64 << 20);
    chain.finalize_through(&store, *blocks.end());
    let _ = record_entries(&store, changes, &blocks);
    let published = store.core().published.load_full();
    let counted = count_region(&store, &published.published, changes, &blocks);
    store.core().shared.cache.clear();
    let expected: Vec<_> = changes.get(&block).unwrap().keys().cloned().collect();
    assert_eq!(scanned(&store, &published.published, block), expected);
    assert_eq!(scanned(&store, &published.published, block), expected);
    assert_blocks(&store, &published.published, changes, blocks);
    counted
}

fn record_entries(
    store: &std::sync::Arc<Store>,
    changes: &Changes,
    blocks: &RangeInclusive<u32>,
) -> BTreeMap<Entry, Vec<crate::file::Row>> {
    let mut entries: BTreeMap<Entry, Vec<crate::file::Row>> = BTreeMap::new();
    #[expect(
        clippy::disallowed_methods,
        reason = "a file's blocks are ordered, first at most last"
    )]
    for (number, rows) in changes.range(blocks.clone()) {
        for (key, value) in rows {
            let row = crate::file::raw::storage(
                key,
                *number,
                value.as_ref().map(|value| StorageBytes {
                    hashed: crate::state::hashed(StateVersion::V1, value.len()),
                    bytes: value.as_slice(),
                }),
                32 << 20,
            )
            .unwrap();
            entries.entry(Entry::Main(Entry::of(key).into_owned())).or_default().push(row);
        }
    }
    for (entry, rows) in &mut entries {
        rows.sort_unstable_by(|left, right| {
            left.key().cmp(right.key()).then(left.block.cmp(&right.block))
        });
        let _ = crate::import::tests::points::record(
            store,
            &Kind::Storage(Storage::Changes(entry.clone())),
            Range::Changes(blocks.clone()),
            rows,
        );
    }
    entries
}

fn count_region(
    store: &Store,
    published: &crate::store::Published,
    changes: &Changes,
    blocks: &RangeInclusive<u32>,
) -> Counted {
    #[expect(
        clippy::disallowed_methods,
        reason = "a file's blocks are ordered, first at most last"
    )]
    let mut overlapping: BTreeMap<_, _> =
        changes.range(blocks.clone()).map(|(number, _)| (*number, 0_u64)).collect();
    let files = published
        .catalogue
        .iter()
        .filter(|((kind, _), _)| matches!(kind, Kind::Storage(Storage::Changes(_))));
    for ((kind, _), kept) in files {
        let pin = kept.held(&store.chain().genesis_hash(), kind);
        let pages = pin.sized().unwrap();
        let runs = pages.descriptor().counts.runs;
        let index = pages.index();
        for page in 0..index.len() {
            if !matches!(index.part(page), Part::Runs | Part::Header) {
                continue;
            }
            let (first, last) = index.blocks(page);
            let next = (page + 1..index.len())
                .find(|next| matches!(index.part(*next), Part::Runs | Part::Header));
            let end = match next {
                Some(next) => u64::from(index.ordinal(next)),
                None => runs,
            };
            #[expect(clippy::disallowed_methods, reason = "a page's blocks are ordered")]
            for (_, count) in overlapping.range_mut(first..=last) {
                *count += end - u64::from(index.ordinal(page));
            }
        }
    }
    let (largest, runs) = overlapping
        .iter()
        .max_by(|(left, runs), (right, other)| {
            (u128::from(**runs) * changed(changes, **right))
                .cmp(&(u128::from(**other) * changed(changes, **left)))
        })
        .unwrap();
    Counted {
        largest_block: *largest,
        largest_runs: *runs,
        largest_changed_keys: changes.get(largest).unwrap().len(),
    }
}

fn assert_blocks(
    store: &Store,
    published: &crate::store::Published,
    changes: &Changes,
    blocks: RangeInclusive<u32>,
) {
    #[expect(
        clippy::disallowed_methods,
        reason = "a file's blocks are ordered, first at most last"
    )]
    for (number, rows) in changes.range(blocks) {
        assert_eq!(
            scanned(store, published, *number),
            rows.keys().cloned().collect::<Vec<_>>(),
            "block {number}"
        );
    }
}

fn changed(changes: &Changes, block: u32) -> u128 {
    u128::try_from(changes.get(&block).unwrap().len()).unwrap()
}

fn scanned(store: &Store, published: &crate::store::Published, block: u32) -> Vec<Vec<u8>> {
    let published = store.core().opened(published.clone()).unwrap();
    tests::persisted(store, &published, block..=block)
        .page(None, &[], None, usize::MAX, &mut Charge::default())
        .unwrap()
        .0
}

#[test]
fn one_block_recorded_changes_bound_overlapping_runs() {
    let changes = recorded();
    let counts: Vec<_> = [
        (8_870_656..=8_870_687, 8_870_671),
        (8_870_592..=8_870_655, 8_870_623),
        (8_870_576..=8_870_591, 8_870_583),
        (8_870_656..=8_870_703, 8_870_699),
    ]
    .into_iter()
    .map(|(blocks, block)| counted(&changes, blocks, block))
    .collect();
    let largest = counts
        .iter()
        .max_by(|left, right| {
            (u128::from(left.largest_runs) * u128::from(wide(right.largest_changed_keys))).cmp(
                &(u128::from(right.largest_runs) * u128::from(wide(left.largest_changed_keys))),
            )
        })
        .unwrap();
    let largest = format!(
        "largest overlapping-run ratio: block={} runs={} changed_keys={}",
        largest.largest_block, largest.largest_runs, largest.largest_changed_keys
    );
    assert!(
        counts.iter().all(|count| {
            u128::from(count.largest_runs) <= 20 * u128::from(wide(count.largest_changed_keys))
        }),
        "{largest}"
    );
}
