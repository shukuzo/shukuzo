//! The upgrade of a layout 1 or 2 state database: every key's facts, the state roots and every
//! block's reads survive it, and an upgrade killed before its commit is finished by the next open.

use super::reads::{N, Writes, commit, value};
use crate::state::flat::tests::{Fact, facts};
use crate::state::flat::upgrade::{self, Old};
use crate::state::flat::{self, CHILDREN, Definitions, LAYOUT, MAIN};
use crate::store::drain::tests::History;
use crate::store::view;
use redb::{ReadableDatabase as _, ReadableTable as _, TableHandle as _};
use shukuzo_core::merkle::StorageBytes;
use sp_core::H256;
use sp_state_machine::Backend as _;
use sp_storage::{ChildInfo, StateVersion};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

/// The keys every test writes: short, long, gone, back and grown.
fn keys() -> [Vec<u8>; 5] {
    [0, 1, 2, 3, 4].map(|suffix| [[0x51; 32].as_slice(), &[suffix]].concat())
}

/// A value of at most the inline bound written at `block`.
fn short(block: u32) -> Vec<u8> {
    Vec::from(block.to_le_bytes())
}

/// A block's writes: values held inline and out of the row, deletions, a key deleted and
/// written again, and a key moving between inline and out of the row; a child alike.
fn writes(block: u32) -> Writes {
    let [short_key, long, gone, back, grown] = keys();
    let mut main =
        vec![(short_key.clone(), Some(short(block))), (long.clone(), Some(value(block)))];
    match block - N {
        1 => main.push((gone.clone(), Some(value(block)))),
        2 => main.push((back.clone(), Some(short(block)))),
        3 => main.push((grown.clone(), Some(short(block)))),
        5 => main.push((gone.clone(), None)),
        10 => main.push((back.clone(), None)),
        offset if offset == N + 3 => main.push((grown, Some(value(block)))),
        offset if offset == 2 * N + 1 => main.push((back, Some(value(block)))),
        _ => {}
    }
    let children = match block - N {
        2 => vec![(gone, Some(value(block)))],
        6 => vec![(gone, None), (short_key, Some(short(block)))],
        offset if offset % 3 == 0 => vec![(long, Some(value(block)))],
        _ => Vec::new(),
    };
    Writes { main, children }
}

/// A history over three file ranges, two closed and the last unclosed, and its child.
fn written() -> (History, ChildInfo) {
    let child = ChildInfo::new_default(b"child");
    let [short_key, long, ..] = keys();
    let mut history = History::new(
        N,
        vec![
            (None, vec![(short_key.clone(), Some(short(0))), (long.clone(), Some(value(0)))]),
            (Some(child.clone()), vec![(short_key, Some(value(0))), (long, Some(short(0)))]),
        ],
    );
    commit(&mut history, N..=3 * N - 1, writes, &child);
    history.store.close_all().unwrap();
    commit(&mut history, 3 * N..=3 * N + 20, writes, &child);
    (history, child)
}

/// Every key's facts in the main trie and the child tries, with no `values` row astray.
fn all(store: &crate::Store) -> (BTreeMap<Vec<u8>, Fact>, BTreeMap<Vec<u8>, Fact>) {
    let read = store.core().state.begin_read().unwrap();
    let (main, main_stray) = facts(&read, MAIN);
    let (children, child_stray) = facts(&read, CHILDREN);
    assert_eq!((main_stray, child_stray), (0, 0));
    (main, children)
}

/// The state roots the head state derives, unchanged and with a delta, each equal to the SDK
/// state's.
fn roots(history: &History, child: &ChildInfo) -> [H256; 3] {
    let (header, sdk) = history.states.last().unwrap();
    let state = sc_client_api::backend::Backend::state_at(
        &*history.store,
        header.hash(),
        sc_client_api::backend::TrieCacheContext::Untrusted,
    )
    .unwrap();
    let [short_key, long, gone, ..] = keys();
    let delta = [(short_key, Some(value(7))), (long, Some(short(7))), (gone, Some(short(8)))];
    let delta = || delta.iter().map(|(key, value)| (key.as_slice(), value.as_deref()));
    let (unchanged, _) = state.storage_root(core::iter::empty(), StateVersion::V1);
    assert_eq!(unchanged, header.state_root);
    let (root, _) = state.storage_root(delta(), StateVersion::V1);
    assert_eq!(root, sdk.storage_root(delta(), StateVersion::V1).0);
    let (child_root, ..) = state.child_storage_root(child, delta(), StateVersion::V1);
    assert_eq!(child_root, sdk.child_storage_root(child, delta(), StateVersion::V1).0);
    [unchanged, root, child_root]
}

/// The layout and table names of the state database read by `read`.
fn tables(read: &redb::ReadTransaction) -> (Option<u32>, BTreeSet<String>) {
    let names = read.list_tables().unwrap().map(|table| String::from(table.name())).collect();
    (view::layout(read).unwrap(), names)
}

/// Asserts the closed state database in `directory` is whole at layout 1.
fn at_layout_one(directory: &Path) {
    let db = redb::Database::open(directory.join(view::FILE)).unwrap();
    let (layout, names) = tables(&db.begin_read().unwrap());
    assert_eq!(layout, Some(upgrade::FROM));
    assert!(names.contains("state") && names.contains("children"), "{names:?}");
    assert!(names.contains(upgrade::BRANCHES.name()), "{names:?}");
    assert!(
        !names.contains(MAIN.head.name()) && !names.contains(CHILDREN.head.name()),
        "{names:?}"
    );
}

/// Asserts `store`'s state database is at the current layout, without the tables of layouts 1
/// and 2.
fn upgraded(store: &crate::Store) {
    let (layout, names) = tables(&store.core().state.begin_read().unwrap());
    assert_eq!(layout, Some(LAYOUT));
    assert!(!names.contains("state") && !names.contains("children"), "{names:?}");
    assert!(!names.contains(upgrade::BRANCHES.name()), "{names:?}");
}

/// Rewrites the closed state database in `directory` as a layout 1 store holds the same facts.
fn downgrade(directory: &Path) {
    let db = redb::Database::open(directory.join(view::FILE)).unwrap();
    let write = db.begin_write().unwrap();
    old(&write, &MAIN, upgrade::STATE);
    old(&write, &CHILDREN, upgrade::CHILDREN);
    flat::delete(&write).unwrap();
    branch_nodes(&write, upgrade::FROM);
    write.commit().unwrap();
}

/// Records `layout` in the state database written by `write`, with a branch node in the table
/// layouts 1 and 2 keep them in.
fn branch_nodes(write: &redb::WriteTransaction, layout: u32) {
    let _ = write
        .open_table(upgrade::BRANCHES)
        .unwrap()
        .insert([0x10_u8].as_slice(), (0_i32, [0x80_u8, 0].as_slice()))
        .unwrap();
    let _ = write.open_table(view::METADATA).unwrap().insert(view::FLAT_LAYOUT, layout).unwrap();
}

/// Writes the layout 1 row of each key of `tables` into `rows`.
fn old<K: redb::Key + 'static>(
    write: &redb::WriteTransaction,
    tables: &Definitions<K>,
    rows: redb::TableDefinition<'_, K, Old>,
) {
    let mut rows = write.open_table(rows).unwrap();
    let values = write.open_table(tables.values).unwrap();
    for row in write.open_table(tables.head).unwrap().iter().unwrap() {
        let (key, row) = row.unwrap();
        let row = row.value();
        let value = flat::value(&values, key.value(), &row).unwrap();
        let StorageBytes { hashed, bytes } = value.get();
        let _ = rows
            .insert(
                key.value(),
                encoded(1 | (u8::from(hashed) << 1), &row.history, bytes).as_slice(),
            )
            .unwrap();
    }
    for row in write.open_table(tables.graves).unwrap().iter().unwrap() {
        let (key, history) = row.unwrap();
        let _ = rows.insert(key.value(), encoded(0, &history.value(), &[]).as_slice()).unwrap();
    }
}

/// A layout 1 row: `[flags][block][ranges][value]`.
fn encoded(flags: u8, history: &flat::History<'_>, value: &[u8]) -> Vec<u8> {
    let mut bytes = vec![flags];
    history.encode_to(&mut bytes);
    bytes.extend_from_slice(value);
    bytes
}

/// The main trie's keys and the child's keys a test reads.
type ReadKeys = (Vec<Vec<u8>>, Vec<(ChildInfo, Vec<u8>)>);

/// The keys `verify` reads: each written key in the main trie and in the child.
fn read_keys(child: &ChildInfo) -> ReadKeys {
    (Vec::from(keys()), keys().map(|key| (child.clone(), key)).into_iter().collect())
}

/// A layout 1 store opens upgraded: every key's value, block and ranges, the main trie's and
/// the child's, equal the store's before, no `values` row is astray, layout 1's tables are gone,
/// the state roots are equal, every block reads as the SDK state does, and later blocks commit
/// and close over the upgraded tables.
#[test]
fn an_upgraded_store_keeps_every_key_its_roots_and_its_reads() {
    let (history, child) = written();
    let expected = all(&history.store);
    let expected_roots = roots(&history, &child);
    let (mut history, lines) = crate::store::tests::logged(|| {
        history.reopened_over(|directory| {
            downgrade(directory);
            at_layout_one(directory);
        })
    });
    assert_eq!(lines, ["INFO Upgrading state database flat layout from 1 to 3"]);
    upgraded(&history.store);
    assert_eq!(all(&history.store), expected);
    assert_eq!(roots(&history, &child), expected_roots);
    let (main, children) = read_keys(&child);
    history.verify(&main, &children);
    commit(&mut history, 3 * N + 21..=4 * N + 3, writes, &child);
    history.store.close_all().unwrap();
    let _ = roots(&history, &child);
    history.verify(&main, &children);
}

/// A layout 2 store, whose rows are the current layout's, opens without its branch nodes and with
/// every key's facts and its state roots unchanged, logging its upgrade in one line.
#[test]
fn a_layout_two_store_opens_without_its_branch_nodes() {
    let (history, child) = written();
    let expected = all(&history.store);
    let expected_roots = roots(&history, &child);
    let (history, lines) = crate::store::tests::logged(|| {
        history.reopened_over(|directory| {
            let db = redb::Database::open(directory.join(view::FILE)).unwrap();
            let write = db.begin_write().unwrap();
            branch_nodes(&write, upgrade::BRANCHED);
            write.commit().unwrap();
        })
    });
    assert_eq!(lines, ["INFO Upgrading state database flat layout from 2 to 3"]);
    upgraded(&history.store);
    assert_eq!(all(&history.store), expected);
    assert_eq!(roots(&history, &child), expected_roots);
}

/// An upgrade killed with its rows written and layout 1's tables deleted, before its commit,
/// leaves layout 1 whole, and the next open finishes it.
#[test]
fn an_upgrade_killed_before_its_commit_is_finished_by_the_next_open() {
    let (history, child) = written();
    let expected = all(&history.store);
    let expected_roots = roots(&history, &child);
    let history = history.reopened_over(|directory| {
        downgrade(directory);
        killed(directory);
        at_layout_one(directory);
    });
    upgraded(&history.store);
    assert_eq!(all(&history.store), expected);
    assert_eq!(roots(&history, &child), expected_roots);
    let (main, children) = read_keys(&child);
    history.verify(&main, &children);
}

/// Leaves the state database in `directory` as a process killed during its upgrade leaves it:
/// the file as the open database and the upgrade's transaction, its rows written and layout 1's
/// tables deleted but not committed, have written it. A small cache makes the transaction spill
/// its pages into the file.
fn killed(directory: &Path) {
    let path = directory.join(view::FILE);
    let image = directory.join("killed");
    {
        let db = redb::Builder::new().set_cache_size(1 << 16).open(&path).unwrap();
        let upgrade = upgrade::upgraded(&db).unwrap();
        let _ = std::fs::copy(&path, &image).unwrap();
        drop(upgrade);
    }
    std::fs::rename(&image, &path).unwrap();
}
