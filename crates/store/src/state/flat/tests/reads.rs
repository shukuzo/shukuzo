//! The flat rows' `block`, `ranges` and deleted rows over drained, closed and reopened history,
//! and what one point read costs for each class of key (unchanged, written in the block's range,
//! written since and absent) at the head, in a closed range and in the oldest range.

use crate::import::history::point::tests::exact;
use crate::import::history::point::{Absent, Provenance, Reads};
use crate::state::flat::Row;
use crate::store::drain::tests::{History, drain_frozen};
use core::iter;
use core::ops::RangeInclusive;
use redb::{ReadableDatabase as _, ReadableTable as _, TableHandle as _};
use shukuzo_core::merkle::Entry;
use sp_storage::ChildInfo;

/// Blocks per file range: two segments each.
pub(crate) const N: u32 = 2 * crate::store::SEGMENT_BLOCKS;

/// A key of the entry `tag` names.
fn key(tag: u8, suffix: u8) -> Vec<u8> {
    [[tag; 32].as_slice(), &[suffix]].concat()
}

/// The value written at `block`.
pub(crate) fn value(block: u32) -> Vec<u8> {
    block.to_le_bytes().repeat(10)
}

/// A key's flat row: its value, block and ranges.
#[derive(Debug, PartialEq, Eq)]
struct Flat {
    value: Option<Vec<u8>>,
    block: u32,
    ranges: Vec<RangeInclusive<u32>>,
}

fn flat(row: &Row<'_>) -> Flat {
    Flat {
        value: row.value.map(|value| Vec::from(value.bytes)),
        block: row.block,
        ranges: row.runs().collect(),
    }
}

/// The flat rows of `keys` and of `child`'s `keys`, read from the store's database.
fn rows(
    store: &crate::Store,
    keys: &[&[u8]],
    child: &ChildInfo,
) -> (Vec<Option<Flat>>, Vec<Option<Flat>>) {
    let read = store.core().state.begin_read().unwrap();
    let state = read.open_table(crate::state::STATE).unwrap();
    let children = read.open_table(crate::state::CHILDREN).unwrap();
    let prefixed = child.prefixed_storage_key();
    (
        keys.iter().map(|key| state.get(*key).unwrap().map(|row| flat(&row.value()))).collect(),
        keys.iter()
            .map(|key| {
                children.get((prefixed.as_slice(), *key)).unwrap().map(|row| flat(&row.value()))
            })
            .collect(),
    )
}

/// A block's writes to the main trie and to the child.
pub(crate) struct Writes {
    pub main: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    pub children: Vec<(Vec<u8>, Option<Vec<u8>>)>,
}

/// Commits blocks `blocks`, each written by `writes`, draining each generation frozen at a
/// segment or file boundary and closing each file range at its end, before the next can end.
pub(crate) fn commit(
    history: &mut History,
    blocks: RangeInclusive<u32>,
    writes: impl Fn(u32) -> Writes,
    child: &ChildInfo,
) {
    for block in blocks {
        let Writes { main, children } = writes(block);
        let children =
            if children.is_empty() { Vec::new() } else { vec![(child.clone(), children)] };
        assert_eq!(history.commit(main, children).number, block);
        drain_frozen(&history.store);
        if (block + 1).is_multiple_of(N) {
            history.store.close_all().unwrap();
        }
    }
}

/// A key the imported state holds and nothing writes keeps its value at the imported block with
/// no range; a key written in every block holds one run of ranges; a deleted key keeps its row,
/// without a value, at its deletion's block; a key deleted and written again holds both runs. A
/// child key alike. The drain writes them, closing and reopening keep them, no `locators/1`
/// table exists, and every block reads as the SDK state does.
#[test]
fn drained_rows_hold_their_write_block_ranges_and_deletions() {
    let child = ChildInfo::new_default(b"child");
    let [kept, every, once, gone, back] = drained_keys();
    let mut history = History::new(
        N,
        vec![
            (None, vec![(kept.clone(), Some(vec![7; 40]))]),
            (Some(child.clone()), vec![(kept.clone(), Some(vec![8; 40]))]),
        ],
    );
    let imported = N - 1;
    commit(&mut history, N..=4 * N - 1, drained_writes, &child);
    let expected = (
        vec![
            Some(Flat { value: Some(vec![7; 40]), block: imported, ranges: Vec::new() }),
            Some(Flat {
                value: Some(value(4 * N - 1)),
                block: 4 * N - 1,
                ranges: iter::once(1..=3).collect(),
            }),
            Some(Flat {
                value: Some(value(N + 3)),
                block: N + 3,
                ranges: iter::once(1..=1).collect(),
            }),
            Some(Flat { value: None, block: 2 * N + 5, ranges: iter::once(1..=2).collect() }),
            Some(Flat {
                value: Some(value(3 * N + 1)),
                block: 3 * N + 1,
                ranges: vec![1..=1, 3..=3],
            }),
        ],
        vec![
            Some(Flat { value: None, block: N + 4, ranges: iter::once(1..=1).collect() }),
            None,
            Some(Flat {
                value: Some(value(3 * N + 7)),
                block: 3 * N + 7,
                ranges: iter::once(3..=3).collect(),
            }),
            None,
            None,
        ],
    );
    let keys = [&kept[..], &every, &once, &gone, &back];
    let drained = history.store.core().published.load().published.drained;
    assert_eq!(drained, 4 * N - 1, "every range drains");
    assert_eq!(rows(&history.store, &keys, &child), expected, "drained");
    history.store.close_all().unwrap();
    assert!(history.store.core().published.load().published.indexes.is_empty());
    assert_eq!(rows(&history.store, &keys, &child), expected, "closed");
    let read = history.store.core().db.begin_read().unwrap();
    assert!(read.list_tables().unwrap().all(|table| table.name() != "locators/1"));
    drop(read);
    let main = keys.map(Vec::from);
    let children = keys.map(|key| (child.clone(), Vec::from(key)));
    history.verify(&main, &children);
    let history = history.reopened();
    assert_eq!(rows(&history.store, &keys, &child), expected, "reopened");
    history.verify(&main, &children);
}

/// The keys of the drained-rows test: kept, every, once, gone and back.
fn drained_keys() -> [Vec<u8>; 5] {
    [0, 1, 2, 3, 4].map(|suffix| key(0x21, suffix))
}

/// A block's writes in the drained-rows test.
fn drained_writes(block: u32) -> Writes {
    let [kept, every, once, gone, back] = drained_keys();
    let mut main = vec![(every, Some(value(block)))];
    match block - N {
        1 => main.push((gone, Some(value(block)))),
        2 => main.push((back, Some(value(block)))),
        3 => main.push((once.clone(), Some(value(block)))),
        10 => main.push((back, None)),
        offset if offset == N + 5 => main.push((gone, None)),
        offset if offset == 2 * N + 1 => main.push((back, Some(value(block)))),
        _ => {}
    }
    let children = match block - N {
        4 => vec![(kept, None)],
        offset if offset == 2 * N + 7 => vec![(once, Some(value(block)))],
        _ => Vec::new(),
    };
    Writes { main, children }
}

/// What one point read cost: flat rows got, files read and pages each decoded or took from the
/// cache.
#[derive(Debug, PartialEq, Eq)]
struct Cost {
    rows: u64,
    files: usize,
    pages: u64,
}

/// What a point read costs: its row gets, files and page visits with its pages cached, and the
/// row gets and page decodes it takes with the store's caches empty.
struct Measured {
    cost: Cost,
    cold: u64,
}

/// Reads `key` of `entry` at `block` as an SDK point read does, with the block's provenance,
/// returning the version's block and value and what the read cost; the second read of each pair
/// is measured, so the first warms the store's caches.
fn point(
    store: &crate::Store,
    entry: &Entry,
    key: &[u8],
    block: u32,
) -> (Option<(u32, Vec<u8>)>, Measured) {
    // reason: a read's device reads are counted with none of its pages in the store's caches
    // and the files' fences in memory: the row's leaf and each page the read decodes.
    store.core().cache.clear();
    store.core().values.clear();
    crate::history::tests::POINT_GETS.set(0);
    let (_, warm) = read_point(store, entry, key, block);
    let cold = crate::history::tests::POINT_GETS.get()
        + warm
            .iter()
            .map(
                |crate::import::cursor::FileReads {
                     file: _,
                     bytes: _,
                     payloads: decodes,
                     metadata: _,
                     cached: _,
                 }| decodes,
            )
            .sum::<u64>();
    crate::history::tests::POINT_GETS.set(0);
    let (row, reads) = read_point(store, entry, key, block);
    let row = row.unwrap().map(|row| stored(&row));
    let cost = Cost {
        rows: crate::history::tests::POINT_GETS.get(),
        files: reads.len(),
        pages: reads
            .iter()
            .map(
                |crate::import::cursor::FileReads {
                     file: _,
                     bytes: _,
                     payloads: decodes,
                     metadata: _,
                     cached,
                 }| decodes + cached,
            )
            .sum(),
    };
    (row, Measured { cost, cold })
}

/// One point read of `key` of `entry` at `block`, with the block's provenance.
fn read_point(
    store: &crate::Store,
    entry: &Entry,
    key: &[u8],
    block: u32,
) -> (Result<Option<crate::file::Row>, crate::StoreError>, Reads) {
    exact(
        store.core(),
        &store.chain().genesis_hash(),
        entry,
        key,
        block,
        &crate::store::Hold::Work(store.core().lease(block)),
        Absent::Captured(None),
        Provenance::Reported,
        &mut shukuzo_core::memory::Charge::default(),
    )
}

/// The block and the value a row of a file holds.
fn stored(row: &crate::file::Row) -> (u32, Vec<u8>) {
    let value = crate::file::storage(row.payload()).unwrap();
    (row.block, Vec::from(value.unwrap().bytes))
}

/// Four classes of key, each read at the head (a block of the flat state or after it), in the
/// open range below it, in a closed range and in the oldest range. A key unchanged since before
/// the block, and an absent key, read their flat row alone at every block. A key written in the
/// block's range at or before it reads its version from the generation, the range's key index or,
/// once the range closed, its row and the range's Keys. A key written since the block reads its
/// row and the Keys of the range holding its version, after those of the block's range where the
/// key was written there only later. Closed and oldest ranges cost the same in every class; an
/// unchanged or absent key reads there no file, its range's kept fences answering with no
/// reader; and no read takes more than three device reads: its pages and its row.
#[test]
fn point_reads_cost_the_same_by_class_at_every_block() {
    let child = ChildInfo::new_default(b"child");
    let [kept, every, since] = [0, 1, 2].map(|suffix| key(0x31, suffix));
    let absent = key(0x31, 9);
    let mut history = History::new(
        N,
        vec![(None, vec![(kept.clone(), Some(vec![7; 40])), (since.clone(), Some(vec![9; 40]))])],
    );
    commit(&mut history, N..=4 * N - 1, class_writes, &child);
    history.store.close_all().unwrap();
    // The head range stays open: its first segment drains, its next blocks stay in their
    // generation.
    commit(&mut history, 4 * N..=4 * N + 40, class_writes, &child);
    let store = &history.store;
    let published = store.core().published.load_full();
    assert_eq!(published.published.drained, 4 * N + crate::store::SEGMENT_BLOCKS - 1);
    assert!(crate::state::index::covering(&published.published.indexes, 4 * N).is_some());
    drop(published);
    let entry = Entry::Main(Entry::of(&kept).into_owned());
    let cases = class_cases(&[&kept, &every, &since, &absent]);
    let mut costs = Vec::new();
    for Case { class, key, places } in cases {
        for Place { name: place, block, expected } in places {
            let (found, taken) = point(store, &entry, key, block);
            let expected =
                expected.map(|(written, value)| (reported(store, &entry, block, written), value));
            assert_eq!(found, expected, "{class} at {place}");
            costs.push((class, place, taken));
        }
    }
    // reason: a block in a closed range consults that range's Keys before the row, whose files
    // the publication's range record names and whose kept fences answer a miss with no page and
    // no reader; an index in memory does so elsewhere.
    let row = Cost { rows: 1, files: 0, pages: 0 };
    for class in ["absent", "unchanged"] {
        for place in ["head", "open", "closed", "oldest"] {
            assert_eq!(measured(&costs, class, place).cost, row, "{class} at {place}");
            assert_eq!(measured(&costs, class, place).cold, 1, "{class} at {place}");
        }
    }
    for class in ["unchanged", "written", "since", "absent"] {
        let closed = measured(&costs, class, "closed");
        let oldest = measured(&costs, class, "oldest");
        assert_eq!(closed.cost, oldest.cost, "{class}");
    }
    assert_eq!(
        measured(&costs, "since", "closed").cost.files,
        2,
        "the block's range, then the version's"
    );
    // reason: no version here is an array, so no read takes a fourth device read for an
    // earlier range's array page.
    for (class, place, taken) in &costs {
        assert!(
            taken.cold <= 3,
            "{class} at {place} reads its row and at most two pages from the device: {}",
            taken.cold
        );
    }
}

/// The block read at a place and the version found there.
struct Place {
    name: &'static str,
    block: u32,
    expected: Option<(u32, Vec<u8>)>,
}

/// A class of key: its name, its key and its places.
struct Case<'key> {
    class: &'static str,
    key: &'key [u8],
    places: [Place; 4],
}

fn place(name: &'static str, block: u32, expected: Option<(u32, Vec<u8>)>) -> Place {
    Place { name, block, expected }
}

/// The point-read test's classes of key, given as kept, every, since and absent.
fn class_cases<'key>(keys: &[&'key [u8]; 4]) -> [Case<'key>; 4] {
    let &[kept, every, since, absent] = keys;
    let imported = N - 1;
    [
        Case {
            class: "unchanged",
            key: kept,
            places: [
                place("head", 4 * N + 39, Some((imported, vec![7; 40]))),
                place("open", 4 * N + 10, Some((imported, vec![7; 40]))),
                place("closed", 3 * N + 30, Some((imported, vec![7; 40]))),
                place("oldest", N + 30, Some((imported, vec![7; 40]))),
            ],
        },
        Case {
            class: "written",
            key: every,
            places: [
                place("head", 4 * N + 39, Some((4 * N + 39, value(4 * N + 39)))),
                place("open", 4 * N + 10, Some((4 * N + 10, value(4 * N + 10)))),
                place("closed", 3 * N + 30, Some((3 * N + 30, value(3 * N + 30)))),
                place("oldest", N + 30, Some((N + 30, value(N + 30)))),
            ],
        },
        Case {
            class: "since",
            key: since,
            places: [
                place("head", 4 * N + 39, Some((4 * N + 20, value(4 * N + 20)))),
                place("open", 4 * N + 10, Some((3 * N + 40, value(3 * N + 40)))),
                place("closed", 3 * N + 30, Some((N + 20, value(N + 20)))),
                place("oldest", N + 10, Some((imported, vec![9; 40]))),
            ],
        },
        Case {
            class: "absent",
            key: absent,
            places: [
                place("head", 4 * N + 39, None),
                place("open", 4 * N + 10, None),
                place("closed", 3 * N + 30, None),
                place("oldest", N + 30, None),
            ],
        },
    ]
}

/// A block's writes in the point-read test: its entry written in every block, and another in
/// three.
fn class_writes(block: u32) -> Writes {
    let mut main = vec![(key(0x31, 1), Some(value(block)))];
    if [N + 20, 3 * N + 40, 4 * N + 20].contains(&block) {
        main.push((key(0x31, 2), Some(value(block))));
    }
    Writes { main, children: Vec::new() }
}

/// The block a snapshot serves its own point as the version of `entry` at `block`, or `written`
/// where no snapshot is older (SHUKUZO 3.7).
fn reported(store: &crate::Store, entry: &Entry, block: u32, written: u32) -> u32 {
    let published = store.core().published.load();
    let snapshot = crate::file::Kind::Storage(crate::file::Storage::Snapshot(entry.clone()));
    let latest =
        published.published.catalogue.range((snapshot.clone(), 0)..=(snapshot, block)).next_back();
    latest.map(|((_, from), _)| written.max(*from)).unwrap_or(written)
}

/// The cost measured for `class` at `place`.
fn measured<'costs>(
    costs: &'costs [(&str, &str, Measured)],
    class: &str,
    place: &str,
) -> &'costs Measured {
    &costs.iter().find(|(held, at, _)| *held == class && *at == place).unwrap().2
}

/// Every flat row, main then child, by key.
fn all(store: &crate::Store) -> Vec<(Vec<u8>, Vec<u8>, Flat)> {
    let read = store.core().state.begin_read().unwrap();
    let state = read.open_table(crate::state::STATE).unwrap();
    let children = read.open_table(crate::state::CHILDREN).unwrap();
    let mut rows = Vec::new();
    for row in state.iter().unwrap() {
        let (key, row) = row.unwrap();
        rows.push((Vec::new(), Vec::from(key.value()), flat(&row.value())));
    }
    for row in children.iter().unwrap() {
        let (key, row) = row.unwrap();
        let (child, key) = key.value();
        rows.push((Vec::from(child), Vec::from(key), flat(&row.value())));
    }
    rows
}

/// The derived fields the drain and the close write survive a reopen, with the last range's
/// segments still unclosed: each row's block and ranges and the deleted rows equal what the drain
/// wrote, the flat rows keep their version, and every block reads as before.
#[test]
fn flat_rows_keep_their_derived_fields_across_reopen() {
    let child = ChildInfo::new_default(b"child");
    let [kept, every, gone, back, stray] = reopened_keys();
    let mut history = History::new(
        N,
        vec![
            (None, vec![(kept.clone(), Some(vec![7; 40]))]),
            (Some(child.clone()), vec![(kept.clone(), Some(vec![8; 40]))]),
        ],
    );
    commit(&mut history, N..=3 * N - 1, reopened_writes, &child);
    history.store.close_all().unwrap();
    // The last range's segments stay unclosed, under their key index.
    commit(&mut history, 3 * N..=3 * N + 40, reopened_writes, &child);
    let expected = all(&history.store);
    assert!(expected.iter().any(|(_, key, row)| *key == gone && row.value.is_none()));
    let keys = [&kept[..], &every, &gone, &back, &stray];
    let main = keys.map(Vec::from);
    let children = keys.map(|key| (child.clone(), Vec::from(key)));
    let history = history.reopened();
    assert_eq!(all(&history.store), expected);
    let read = history.store.core().db.begin_read().unwrap();
    let version = read
        .open_table(crate::store::METADATA)
        .unwrap()
        .get(crate::store::FLAT_ROWS)
        .unwrap()
        .map(|version| version.value());
    assert_eq!(version, Some(crate::state::flat::VERSION));
    drop(read);
    history.verify(&main, &children);
}

/// The keys of the reopen test: kept, every, gone, back and stray.
fn reopened_keys() -> [Vec<u8>; 5] {
    [0, 1, 3, 4, 5].map(|suffix| key(0x41, suffix))
}

/// A block's writes in the reopen test.
fn reopened_writes(block: u32) -> Writes {
    let [kept, every, gone, back, _] = reopened_keys();
    let mut main = vec![(every.clone(), Some(value(block)))];
    match block - N {
        1 => main.push((gone, Some(value(block)))),
        2 => main.push((back, Some(value(block)))),
        10 => main.push((back, None)),
        offset if offset == N + 5 => main.push((gone, None)),
        offset if offset == 2 * N + 1 => main.push((back, Some(value(block)))),
        _ => {}
    }
    let children = match block - N {
        4 => vec![(kept, None)],
        offset if offset == 2 * N + 7 => vec![(every, Some(value(block)))],
        _ => Vec::new(),
    };
    Writes { main, children }
}
