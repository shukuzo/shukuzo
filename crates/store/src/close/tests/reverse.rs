use core::sync::atomic::{AtomicBool, Ordering};
use std::collections::BTreeSet;
use std::sync::Arc;

use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::{Entry, StorageBytes};

use crate::Store;
use crate::close::tests::{open, seed, snapshot};
use crate::file::{Kind, Storage};
use crate::import::{Direction, History};

fn setup(complete: u32) -> (shukuzo_test_utils::directory::Scratch, Arc<Store>) {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    seed(&store);
    let write = store.core().db.begin_write().unwrap();
    {
        let mut metadata = write.open_table(crate::store::METADATA).unwrap();
        let _ = metadata.insert(crate::store::HISTORY_HEAD, complete).unwrap();
        crate::store::write_metadata(&mut metadata, crate::store::COMPLETE, Some(complete))
            .unwrap();
    }
    store.commit_flushed(write, store.core().facts()).unwrap();
    (directory, store)
}

fn capture(store: &Arc<Store>, entry: &Entry) -> History {
    store
        .history(
            &store.finalized(None).unwrap().unwrap(),
            &[crate::import::Requested {
                entries: Some(BTreeSet::from([entry.clone()])),
                blocks: 29..=31,
            }],
            None,
        )
        .unwrap()
}

fn collect(rows: &mut crate::import::cursor::Rows) -> Vec<crate::file::Row> {
    let mut found = Vec::new();
    while let Some(page) = rows.read_with(&mut Charge::default(), &|_| Ok(()), None).unwrap() {
        found.extend(page);
    }
    found
}

#[test]
fn logical_cursor_resolves_open_and_bodies_after_closing() {
    for entry in [Entry::Main(Entry::of(b"a").into_owned()), Entry::Extrinsics] {
        for (direction, other) in
            [(Direction::Forward, Direction::Reverse), (Direction::Reverse, Direction::Forward)]
        {
            let reverse = direction == Direction::Reverse;
            let (_directory, store) = setup(29);
            let history = capture(&store, &entry);
            let kind = Kind::Storage(Storage::Changes(entry.clone()));
            let mut reference = history.scan(&kind, 29..=31, crate::file::READ_BYTES).unwrap();
            let mut expected = collect(&mut reference);
            if reverse {
                expected.reverse();
            }
            let mut rows = history.scan(&kind, 29..=31, crate::file::READ_BYTES).unwrap();
            rows.select_reverse(direction).unwrap();
            let mut found =
                rows.read_with(&mut Charge::default(), &|_| Ok(()), None).unwrap().unwrap();
            assert_eq!(found[0].block, if reverse { 31 } else { 29 });
            assert!(rows.select_reverse(other).is_err());
            let active = AtomicBool::new(true);
            let output = |_: usize| {
                active.store(false, Ordering::Relaxed);
                Ok(())
            };
            assert_eq!(
                rows.read_with(
                    &mut Charge::default(),
                    &output,
                    Some(&|| active.load(Ordering::Relaxed))
                )
                .unwrap_err()
                .kind(),
                crate::ErrorKind::Request
            );
            assert_eq!(store.close().unwrap(), Some(29..=31));
            found.extend(collect(&mut rows));
            assert_eq!(found, expected);
            drop((rows, reference, history));
            assert!(crate::store::tests::only_published(&store));
        }
    }
}

#[test]
fn body_cursor_refuses_a_body_row_short_of_its_count() {
    use redb::ReadableTable as _;
    let (_directory, store) = setup(29);
    let history = capture(&store, &Entry::Extrinsics);
    let write = store.core().db.begin_write().unwrap();
    {
        let mut bodies = write.open_table(crate::block::BODIES).unwrap();
        let (key, mut value) = {
            let (key, value) = bodies.iter().unwrap().next().unwrap().unwrap();
            (key.value(), value.value().to_vec())
        };
        assert_eq!(key.number, 29);
        // reason: a count below 64 is one compact byte, the count shifted by two.
        assert!(value[0] < 63 << 2);
        value[0] += 1 << 2;
        let _ = bodies.insert(key, value.as_slice()).unwrap();
    }
    store.commit_flushed(write, store.core().facts()).unwrap();
    let mut rows = history
        .scan(&Kind::Storage(Storage::Changes(Entry::Extrinsics)), 29..=29, crate::file::READ_BYTES)
        .unwrap();
    rows.select_reverse(Direction::Reverse).unwrap();
    assert_eq!(
        rows.read_with(&mut Charge::default(), &|_| Ok(()), None).unwrap().unwrap()[0].block,
        29
    );
    let fresh = capture(&store, &Entry::Extrinsics);
    let mut rows = fresh
        .scan(&Kind::Storage(Storage::Changes(Entry::Extrinsics)), 29..=29, crate::file::READ_BYTES)
        .unwrap();
    rows.select_reverse(Direction::Reverse).unwrap();
    assert_eq!(
        rows.read_with(&mut Charge::default(), &|_| Ok(()), None).unwrap_err().kind(),
        crate::ErrorKind::Backend
    );
}

#[test]
fn snapshot_keeps_its_key_frontier_when_materialized_between_calls() {
    let (_directory, store) = setup(28);
    let entry = Entry::Child(b"reverse_snapshot".as_slice().into());
    let kind = Kind::Storage(Storage::Snapshot(entry));
    let input = |block| {
        (0_u32..2049)
            .map(|key| {
                crate::file::raw::storage(
                    &key.to_be_bytes(),
                    block,
                    Some(StorageBytes::inline(&key.to_le_bytes())),
                    crate::file::READ_BYTES,
                )
                .unwrap()
            })
            .collect::<Vec<_>>()
    };
    snapshot(&store, kind.clone(), crate::file::Range::Snapshot(28), input(28));
    let mut rows = crate::import::cursor::Rows::new(
        Arc::clone(store.core()),
        &store.chain().genesis_hash(),
        kind.clone(),
        29..=29,
        crate::file::READ_BYTES,
        crate::store::Hold::Work(store.core().lease(*(29..=29).start())),
    )
    .unwrap();
    rows.select_reverse(Direction::Reverse).unwrap();
    let mut found = rows.read_with(&mut Charge::default(), &|_| Ok(()), None).unwrap().unwrap();
    assert!(!found.is_empty() && found.len() < 2049);
    snapshot(&store, kind, crate::file::Range::Snapshot(29), input(29));
    found.extend(collect(&mut rows));
    assert_eq!(found, input(29));
}
