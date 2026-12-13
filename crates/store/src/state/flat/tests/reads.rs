//! Flat rows, ranges and deletions through drain, closing and reopen.

use core::iter;
use core::ops::RangeInclusive;

use redb::{ReadableDatabase as _, TableHandle as _};
use sp_storage::ChildInfo;

use crate::state::flat;
use crate::state::flat::tests::{self, Fact};
use crate::store::drain::tests::History;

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

fn flat(fact: Fact) -> Flat {
    Flat { value: fact.value.map(|value| value.bytes), block: fact.block, ranges: fact.runs }
}

/// The flat rows of `keys` and of `child`'s `keys`, read from the store's database.
fn rows(
    store: &crate::Store,
    keys: &[&[u8]],
    child: &ChildInfo,
) -> (Vec<Option<Flat>>, Vec<Option<Flat>>) {
    let read = store.core().state.begin_read().unwrap();
    let prefixed = child.prefixed_storage_key();
    (
        keys.iter().map(|key| tests::fact(&read, flat::MAIN, key).map(flat)).collect(),
        keys.iter()
            .map(|key| tests::fact(&read, flat::CHILDREN, (prefixed.as_slice(), *key)).map(flat))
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
        crate::store::drain::tests::drain_frozen(&history.store);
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
    let drained = history.store.core().published.load().published.drained();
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

/// Every flat row, main then child, by key.
fn all(store: &crate::Store) -> Vec<(Vec<u8>, Vec<u8>, Flat)> {
    let read = store.core().state.begin_read().unwrap();
    let (main, main_stray) = tests::facts(&read, flat::MAIN);
    let (children, child_stray) = tests::facts(&read, flat::CHILDREN);
    assert_eq!((main_stray, child_stray), (0, 0));
    let mut rows = Vec::new();
    for (key, fact) in main {
        rows.push((Vec::new(), key, flat(fact)));
    }
    for (key, fact) in children {
        let (child, key) = <flat::ChildKey as redb::Value>::from_bytes(&key);
        rows.push((Vec::from(child), Vec::from(key), flat(fact)));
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
    assert_eq!(version, Some(flat::VERSION));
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
