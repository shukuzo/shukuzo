use core::ops::{ControlFlow, RangeInclusive};
use std::collections::{BTreeMap, BTreeSet};

use shukuzo_core::merkle::{Entry, StorageBytes};
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::{ChildInfo, StateVersion};

use crate::Store;
use crate::file::raw::paged::Part;
use crate::file::{Kind, Range, Storage};
use crate::state::diff::{DiffCursor, Scan};
use crate::store::backend::tests::Signed;

type Changes = BTreeMap<u32, BTreeMap<Vec<u8>, Option<Vec<u8>>>>;

fn rows_of(keys: &[Vec<u8>], first: u32, value: &[u8]) -> Vec<crate::file::Row> {
    keys.iter()
        .map(|key| {
            crate::file::raw::storage(key, first + 3, Some(StorageBytes::inline(value)), 1 << 20)
                .unwrap()
        })
        .collect()
}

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

fn admitted_bytes(store: &Store, published: &crate::store::Published, kind: &Kind) -> usize {
    let mut bytes = 0;
    for ((held, _), kept) in published.catalogue.iter().filter(|((held, _), _)| held == kind) {
        let pin = kept.held(&store.chain().genesis_hash(), held);
        let (region, _) = pin.region().unwrap();
        bytes += pin.region_bytes(&region).unwrap();
    }
    bytes
}

#[test]
fn paused_file_difference_retains_admitted_decoding_workspaces() {
    for cache_mib in [64, 256] {
        for sources in [1_u32, 16] {
            let mut chain = Signed::new();
            chain.blocks_per_file = 32;
            let directory = shukuzo_test_utils::directory::scratch();
            let store = chain.open_within(directory.path(), cache_mib << 20);
            chain.finalize_through(&store, 32 + sources * 32 - 1);
            let keys = [0, 1].map(|tag| [[0x46; 32].as_slice(), &[tag]].concat());
            let kind =
                Kind::Storage(Storage::Changes(Entry::Main(Entry::of(&keys[0]).into_owned())));
            let value = vec![7; 30 << 10];
            for source in 0..sources {
                let first = 32 + source * 32;
                let rows = rows_of(&keys, first, &value);
                let _ = crate::import::tests::points::record(
                    &store,
                    &kind,
                    Range::Changes(first..=first + 31),
                    &rows,
                );
            }
            let published = store.core().published.load_full();
            let admitted = admitted_bytes(&store, &published.published, &kind);
            let mut cursor = DiffCursor::try_new(
                &published,
                store.chain(),
                32,
                31 + sources * 32,
                &Scan { child: None, prefix: &[], after: None },
                &[Vec::new(), Vec::new()],
                &|| false,
            )
            .unwrap()
            .continue_value()
            .unwrap();
            assert_eq!(
                cursor.next(&|| false).unwrap(),
                ControlFlow::Continue(Some(keys[0].clone()))
            );
            store.core().cache.clear();
            let mut retained =
                cursor.decoder.iter().map(zstd::zstd_safe::DCtx::sizeof).sum::<usize>();
            let mut pages = 0;
            for rows in cursor.files.iter().flatten() {
                let bytes = rows.decoded_bytes();
                pages += usize::from(bytes > 0);
                retained += bytes;
            }
            assert_eq!(
                pages,
                usize::try_from(sources).unwrap(),
                "each unfinished file keeps its current page after cache eviction"
            );
            assert!(
                retained <= admitted,
                "{cache_mib} MiB, {sources} ranges: {retained} decoded bytes exceed their admitted {admitted} bytes"
            );
            assert_eq!(
                cursor.next(&|| false).unwrap(),
                ControlFlow::Continue(Some(keys[1].clone()))
            );
            assert_eq!(cursor.next(&|| false).unwrap(), ControlFlow::Continue(None));
        }
    }
}

#[test]
fn exhausted_file_difference_releases_its_decoder() {
    let mut chain = Signed::new();
    chain.blocks_per_file = 32;
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open_within(directory.path(), 0);
    chain.finalize_through(&store, 63);
    let kind =
        Kind::Storage(Storage::Changes(Entry::Main(Entry::of(&numbered(0x48, 0)).into_owned())));
    let rows: Vec<_> = (0..64)
        .map(|number| {
            crate::file::raw::storage(
                &numbered(0x48, number),
                35,
                Some(StorageBytes::inline(&[7; 16])),
                8192,
            )
            .unwrap()
        })
        .collect();
    let _ = crate::import::tests::points::record(&store, &kind, Range::Changes(32..=63), &rows);
    let generation =
        crate::generation::Generation::new(std::sync::Arc::new(event_listener::Event::new()));
    generation
        .append(&[std::sync::Arc::new(
            crate::changes::Changes::try_new(
                67,
                StateVersion::V1,
                vec![(Vec::from(b"z1"), None), (Vec::from(b"z2"), None)],
                Vec::new(),
                &[],
            )
            .unwrap(),
        )])
        .unwrap();
    let mut published = store.core().facts();
    published.generations = std::sync::Arc::new(vec![crate::store::LiveGeneration {
        ordinal: 64,
        blocks: 64..=95,
        generation,
    }]);
    let published = store.core().opened(published).unwrap();
    let mut cursor = DiffCursor::try_new(
        &published,
        store.chain(),
        32,
        95,
        &Scan { child: None, prefix: &[], after: None },
        &[Vec::new(), Vec::new()],
        &|| false,
    )
    .unwrap()
    .continue_value()
    .unwrap();
    for number in 0..64 {
        assert_eq!(
            cursor.next(&|| false).unwrap(),
            ControlFlow::Continue(Some(numbered(0x48, number)))
        );
    }
    assert!(cursor.files.iter().all(Option::is_none));
    assert!(!cursor.rows.is_empty());
    assert!(cursor.decoder.is_none(), "generation rows cannot reuse the last file's decoder");
    for expected in [b"z1", b"z2"] {
        assert_eq!(
            cursor.next(&|| false).unwrap(),
            ControlFlow::Continue(Some(Vec::from(expected)))
        );
    }
    assert_eq!(cursor.next(&|| false).unwrap(), ControlFlow::Continue(None));
    assert!(cursor.decoder.is_none());
}

#[expect(
    clippy::disallowed_types,
    reason = "the test observes whether the generation still holds the payload"
)]
fn sole_payload(
    generation: &crate::generation::Generation,
) -> std::sync::Weak<crate::changes::Changes> {
    let payloads = generation.source().unwrap().payloads();
    assert_eq!(payloads.len(), 1);
    std::sync::Arc::downgrade(&payloads[0])
}

fn append_keys(early: &crate::generation::Generation, late: &crate::generation::Generation) {
    for (generation, number, keys) in
        [(early, 32, vec![Vec::from(b"a")]), (late, 64, vec![Vec::from(b"z1"), Vec::from(b"z2")])]
    {
        generation
            .append(&[std::sync::Arc::new(
                crate::changes::Changes::try_new(
                    number,
                    StateVersion::V1,
                    keys.into_iter().map(|key| (key, None)).collect(),
                    Vec::new(),
                    &[],
                )
                .unwrap(),
            )])
            .unwrap();
    }
}

#[test]
fn generation_only_difference_releases_each_payload_without_writer_capacity_or_a_decoder() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open_within(directory.path(), 0);
    for drain_first in [false, true] {
        let early =
            crate::generation::Generation::new(std::sync::Arc::new(event_listener::Event::new()));
        let late =
            crate::generation::Generation::new(std::sync::Arc::new(event_listener::Event::new()));
        append_keys(&early, &late);
        let payloads = [&*early, &*late].map(sole_payload);
        let mut published = store.core().facts();
        published.generations = std::sync::Arc::new(vec![
            crate::store::LiveGeneration {
                ordinal: 32,
                blocks: 32..=63,
                generation: std::sync::Arc::clone(&early),
            },
            crate::store::LiveGeneration {
                ordinal: 64,
                blocks: 64..=95,
                generation: std::sync::Arc::clone(&late),
            },
        ]);
        let published = store.core().opened(published).unwrap();
        let mut cursor = DiffCursor::try_new(
            &published,
            store.chain(),
            32,
            95,
            &Scan { child: None, prefix: &[], after: None },
            &[Vec::new(), Vec::new()],
            &|| false,
        )
        .unwrap()
        .continue_value()
        .unwrap();
        drop(published);
        assert!(cursor.files.is_empty());
        assert!(cursor.decoder.is_none(), "no decoder before iteration");
        let drained = if drain_first { Some((early.clear(), late.clear())) } else { None };
        if let Some((early_rows, late_rows)) = &drained {
            assert_eq!((early_rows.strong_count(), late_rows.strong_count()), (0, 0));
            assert!(payloads.iter().all(|payload| payload.upgrade().is_some()));
        }
        assert_eq!(cursor.next(&|| false).unwrap(), ControlFlow::Continue(Some(Vec::from(b"a"))));
        let (early_rows, late_rows) = match drained {
            Some(drained) => drained,
            None => (early.clear(), late.clear()),
        };
        assert_eq!(
            (early_rows.strong_count(), late_rows.strong_count()),
            (0, 0),
            "captured rows borrow no writer capacity"
        );
        assert_eq!(
            payloads.each_ref().map(|payload| payload.upgrade().is_some()),
            [false, true],
            "only the payload with unfinished rows remains owned"
        );
        assert!(cursor.decoder.is_none(), "no decoder while paused");
        assert_eq!(cursor.next(&|| false).unwrap(), ControlFlow::Continue(Some(Vec::from(b"z1"))));
        assert!(payloads[1].upgrade().is_some());
        assert_eq!(cursor.next(&|| false).unwrap(), ControlFlow::Continue(Some(Vec::from(b"z2"))));
        assert!(payloads.iter().all(|payload| payload.upgrade().is_none()));
        assert_eq!(cursor.next(&|| false).unwrap(), ControlFlow::Continue(None));
        assert!(cursor.decoder.is_none(), "no decoder after exhaustion");
    }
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
    cache_mib: u64,
    block: u32,
    changed_keys: usize,
    changed_entries: usize,
    prior_outside_range: usize,
    opening_absent: usize,
    opening_payload_bytes: usize,
    region_runs: u64,
    region_versions: u64,
    region_pages: usize,
    overlapping_pages: usize,
    overlapping_runs: u64,
    largest_block: u32,
    largest_runs: u64,
    largest_changed_keys: usize,
    entries: usize,
}

fn counted(changes: &Changes, cache_mib: u64, blocks: RangeInclusive<u32>, block: u32) -> Counted {
    let mut chain = Signed::new();
    chain.blocks_per_file = 64;
    // reason: the recorded ranges are the slice's, far above the fixture's usual first block,
    // so the chain starts just below the measured range and finalizes the blocks through it.
    chain.headers[0].number = *blocks.start() - 1;
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open_within(directory.path(), cache_mib << 20);
    chain.finalize_through(&store, *blocks.end());
    let entries = record_entries(&store, changes, &blocks);
    #[expect(clippy::disallowed_methods, reason = "the measured block is at or after the first")]
    let earlier: BTreeSet<_> =
        changes.range(*blocks.start()..block).flat_map(|(_, rows)| rows.keys()).collect();
    let opening = opening_state(changes, *blocks.start());
    let opening_keys: BTreeSet<_> =
        entries.values().flatten().map(crate::file::raw::Row::key).collect();
    let published = store.core().published.load_full();
    let at_block = changes.get(&block).unwrap();
    let mut counted = Counted {
        cache_mib,
        block,
        changed_keys: at_block.len(),
        changed_entries: at_block
            .keys()
            .map(|key| Entry::Main(Entry::of(key).into_owned()))
            .collect::<BTreeSet<_>>()
            .len(),
        prior_outside_range: at_block.keys().filter(|key| !earlier.contains(key)).count(),
        opening_absent: opening_keys.iter().filter(|key| !opening.contains_key(**key)).count(),
        opening_payload_bytes: opening_keys
            .iter()
            .map(|key| match opening.get(*key) {
                Some(value) => 5 + value.len(),
                None => 1,
            })
            .sum(),
        largest_block: block,
        entries: entries.len(),
        ..Counted::default()
    };
    count_region(&store, &published.published, changes, &blocks, &mut counted);
    store.core().cache.clear();
    let expected: Vec<_> = at_block.keys().cloned().collect();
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

fn opening_state(changes: &Changes, first: u32) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let mut opening = shukuzo_test_support::slice::slice()
        .state
        .get(&None)
        .expect("the slice holds an opening state")
        .clone();
    #[expect(clippy::disallowed_methods, reason = "an unbounded start is below any end")]
    for (_, rows) in changes.range(..first) {
        for (key, value) in rows {
            match value {
                Some(value) => {
                    let _ = opening.insert(key.clone(), value.clone());
                }
                None => {
                    let _ = opening.remove(key);
                }
            }
        }
    }
    opening
}

fn count_region(
    store: &Store,
    published: &crate::store::Published,
    changes: &Changes,
    blocks: &RangeInclusive<u32>,
    counted: &mut Counted,
) {
    let block = counted.block;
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
        counted.region_runs += runs;
        counted.region_versions += pages.descriptor().counts.rows;
        let index = pages.index();
        counted.region_pages += index.len();
        for page in 0..index.len() {
            let (first, last) = index.blocks(page);
            if first <= block && last >= block {
                counted.overlapping_pages += 1;
            }
            if !matches!(index.part(page), Part::Runs | Part::Header) {
                continue;
            }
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
    counted.overlapping_runs =
        *overlapping.get(&block).expect("every counted block has an overlap entry");
    let (largest, runs) = overlapping
        .iter()
        .max_by(|(left, runs), (right, other)| {
            (u128::from(**runs) * changed(changes, **right))
                .cmp(&(u128::from(**other) * changed(changes, **left)))
        })
        .unwrap();
    counted.largest_block = *largest;
    counted.largest_runs = *runs;
    counted.largest_changed_keys = changes.get(largest).unwrap().len();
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
    let ControlFlow::Continue(mut cursor) = DiffCursor::try_new(
        &published,
        store.chain(),
        u64::from(block),
        block,
        &Scan { child: None, prefix: &[], after: None },
        &[Vec::new(), Vec::new()],
        &|| false,
    )
    .unwrap() else {
        panic!("recorded changes have no generation to release")
    };
    let mut actual = Vec::new();
    // Bound: take one distinct changed key until the block's cursor is exhausted.
    while let ControlFlow::Continue(Some(key)) = cursor.next(&|| false).unwrap() {
        actual.push(key);
    }
    actual
}

#[test]
fn one_block_recorded_changes_bound_overlapping_runs() {
    let changes = recorded();
    let mut counts = Vec::new();
    for cache_mib in [64, 256] {
        for (blocks, block) in [
            (8_870_656..=8_870_687, 8_870_671),
            (8_870_592..=8_870_655, 8_870_623),
            (8_870_576..=8_870_591, 8_870_583),
            (8_870_656..=8_870_703, 8_870_699),
        ] {
            counts.push(counted(&changes, cache_mib, blocks, block));
        }
    }
    for count in &counts {
        assert!(matches!(count.cache_mib, 64 | 256));
        assert!(matches!(count.block, 8_870_671 | 8_870_623 | 8_870_583 | 8_870_699));
        assert!(count.changed_keys > 0);
        assert!(count.changed_entries <= count.entries);
        assert!(count.prior_outside_range <= count.changed_keys);
        assert!(wide(count.opening_absent) <= count.region_runs);
        assert!(wide(count.opening_payload_bytes) >= count.region_runs);
        assert!(count.region_runs >= wide(count.changed_keys));
        assert!(count.region_versions >= count.region_runs);
        assert!(count.region_pages >= count.overlapping_pages);
        assert!(count.overlapping_runs >= wide(count.changed_keys));
    }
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
