use crate::availability::Provenance;
use crate::state::kept::{Selection, reads};
use crate::store::drain::tests::History;
use redb::{ReadableDatabase as _, ReadableTable as _};
use sc_client_api::backend::{Backend as _, TrieCacheContext};
use shukuzo_core::merkle::Entry;
use sp_state_machine::Backend as _;
use sp_storage::ChildInfo;
use std::collections::BTreeSet;
use std::io::Write as _;
use std::sync::Arc;

fn key(index: u8) -> Vec<u8> {
    [[0x73; 32].as_slice(), &[index]].concat()
}

fn answers(history: &History, child: &ChildInfo, first: u32) -> (usize, usize) {
    let store = &history.store;
    let mut admitted = 0;
    let mut refused = 0;
    for (header, sdk) in &history.states {
        let state = store.state_at(header.hash(), TrieCacheContext::Untrusted);
        if header.number < first {
            assert!(
                matches!(state, Err(sp_blockchain::Error::UnknownBlock(_))),
                "block {}",
                header.number
            );
            refused += 1;
            continue;
        }
        let state = state.unwrap();
        admitted += 1;
        assert_ne!(
            sdk.storage(&key(1)).unwrap(),
            sdk.child_storage(child, &key(1)).unwrap(),
            "block {} must distinguish main and child sources",
            header.number
        );
        for index in 0..=3 {
            let key = key(index);
            assert_eq!(
                state.storage(&key).unwrap(),
                sdk.storage(&key).unwrap(),
                "block {} main {index}",
                header.number
            );
            assert_eq!(
                state.child_storage(child, &key).unwrap(),
                sdk.child_storage(child, &key).unwrap(),
                "block {} child {index}",
                header.number
            );
        }
    }
    (admitted, refused)
}

#[test]
fn source_answers_match_sdk_through_close_prune_and_reopen() {
    let child = ChildInfo::new_default(b"source-history");
    let initial = vec![(key(0), Some(vec![0; 40])), (key(1), Some(vec![1; 40]))];
    let child_initial = vec![(key(0), Some(vec![128; 40])), (key(1), Some(vec![129; 40]))];
    let mut history =
        History::kept(32, vec![(None, initial), (Some(child.clone()), child_initial)], Some(8));
    let check_child = |history: &History, held: bool| {
        let store = &history.store;
        let head = store.finalized(None).unwrap().unwrap();
        let entry = Entry::Child(child.storage_key().to_vec().into());
        let requested =
            crate::import::Requested { entries: BTreeSet::from([entry.clone()]), blocks: 31..=31 };
        let capture = store.history(&head, core::slice::from_ref(&requested), None).unwrap();
        let kept = capture.kept(&entry, 31..=31).unwrap();
        let point = store.require_point(&head, &entry, 31);
        let mut charge = shukuzo_core::memory::Charge::default();
        let (exact, _) = capture.point_row(&entry, 31, &key(1), Provenance::Applied, &mut charge);
        let rows = capture.rows(&requested.entries, requested.blocks, None).unwrap();
        assert_eq!(rows.as_slice().len(), 1);
        let available = crate::availability::require(&rows, &requested.entries);
        if held {
            let (row, _) = point.unwrap().row(&key(1), Provenance::Applied, &mut charge);
            let value = row.unwrap().unwrap().into_stored().unwrap().unwrap().bytes;
            assert_eq!(value, vec![129; 40]);
            assert_eq!(kept, core::slice::from_ref(&(31..=31)));
            assert_eq!(exact.unwrap().unwrap().into_stored().unwrap().unwrap().bytes, value);
            available.unwrap();
        } else {
            assert_eq!(kept, []);
            assert!(matches!(point, Err(crate::StoreError::MissingHistory { block: 31 })));
            assert!(matches!(exact, Err(crate::StoreError::MissingHistory { block: 31 })));
            core::assert_matches!(available, Err(crate::StoreError::MissingHistory { block: 31 }));
        }
    };
    let mut first = 31;
    let mut checked = answers(&history, &child, first);
    for number in 32..=67 {
        let value = if number % 3 != 0 { Some(vec![number as u8; 40]) } else { None };
        let child_value = if number % 5 != 1 { Some(vec![(number as u8) ^ 128; 40]) } else { None };
        let _ = history.commit(
            vec![(key(0), value), (key(2), Some(vec![number as u8; 40]))],
            vec![(
                child.clone(),
                vec![
                    (key(0), child_value),
                    (key(2), (number % 4 != 0).then(|| vec![(number as u8) ^ 128; 40])),
                ],
            )],
        );
        let counts = answers(&history, &child, first);
        checked.0 += counts.0;
        checked.1 += counts.1;
        if number == 39 {
            check_child(&history, true);
        }
        if number == 63 {
            history.store.close_all().unwrap();
            check_child(&history, false);
            first = number + 1 - 8;
            let counts = answers(&history, &child, first);
            checked.0 += counts.0;
            checked.1 += counts.1;
        }
    }
    history.store.close_all().unwrap();
    let closed = answers(&history, &child, first);
    let _ = history.store.prune().unwrap();
    let pruned = answers(&history, &child, first);
    assert_eq!(closed, pruned, "retrying removal changes no membership");
    assert!(pruned.0 > 0 && pruned.1 > 0);
    history = history.reopened();
    assert_eq!(answers(&history, &child, first), pruned, "reopen preserves membership and answers");
    writeln!(std::io::stderr(), "source answers: during import admitted={} refused={}; after close/prune/reopen admitted={} refused={}", checked.0, checked.1, pruned.0, pruned.1).unwrap();
}

fn identities(selection: &Selection) -> BTreeSet<sp_core::H256> {
    selection
        .snapshot
        .iter()
        .map(|(_, opened)| opened.row().1.record().file.hash())
        .chain(
            selection.ranges.iter().flat_map(|(_, files)| {
                files.iter().map(|opened| opened.row().1.record().file.hash())
            }),
        )
        .collect()
}

#[test]
fn selected_snapshot_owns_no_publication_or_later_file_and_refunds_on_drop() {
    let value = vec![1; 40];
    let key = key(0);
    let mut history =
        History::kept(32, vec![(None, vec![(key.clone(), Some(value.clone()))])], Some(8));
    let block = history.states[0].0.number;
    let published = Arc::clone(&history.store.core().published.load());
    let publication = Arc::downgrade(&published);
    let budget = Arc::new(shukuzo_core::memory::Budget::new(32 << 20).unwrap());
    let before = budget.remaining();
    let entry = Entry::Main(Entry::of(&key).into_owned());
    let mut selected = Selection::new(&published, block, &entry, key.len(), Some(&budget)).unwrap();
    let identity = Arc::downgrade(selected.snapshot.as_ref().unwrap().1.row().1.identity());
    let files = identities(&selected);
    assert_eq!(files.len(), 1);
    assert!(budget.remaining() < before);
    drop(published);
    for number in 32..=100 {
        let _ = history.commit(vec![(key.clone(), Some(vec![number as u8; 40]))], Vec::new());
        if number % 32 == 31 {
            history.store.close_all().unwrap();
        }
        assert_eq!(identities(&selected), files, "block {number} adds no selected identity");
        assert!(publication.upgrade().is_none(), "a selection owns no publication");
    }
    history.store.close_all().unwrap();
    let _ = history.store.prune().unwrap();
    assert!(
        history.store.core().published.load().published.first_kept > block,
        "selected files do not lower the live admission bound"
    );
    let file = selected.snapshot.as_ref().unwrap().1.row().1.record().file;
    assert!(
        history
            .store
            .core()
            .published
            .load()
            .published
            .catalogue
            .values()
            .all(|kept| kept.record().file != file),
        "the selected physical file must have no published catalogue alias"
    );
    let read = history.store.core().db.begin_read().unwrap();
    for table in [crate::store::FILES, crate::store::PENDING] {
        for row in read.open_table(table).unwrap().iter().unwrap() {
            assert_ne!(
                row.unwrap().1.value().file,
                file,
                "the selected file has a durable catalogue alias"
            );
        }
    }
    drop(read);
    let path = history.store.core().directory.join(file.name());
    assert!(path.exists(), "the holder keeps the unreferenced file on disk");
    let (_, counts) = reads::tests::measure(|| {
        for _ in 0..2 {
            let (at, opened) = selected.snapshot_file().unwrap();
            let (reader, decoding) = opened.open(history.store.core()).unwrap();
            let place = reader.select(decoding, &key, at).unwrap().unwrap();
            let row: crate::file::Row = reader.row(decoding, &key, &place, 1 << 20).unwrap();
            assert_eq!(crate::file::storage(row.payload()).unwrap().unwrap().bytes, value);
        }
    });
    assert_eq!(counts.reader_opens, 1, "both reads share one opened source");
    let owners = identity.strong_count();
    let retained = before - budget.remaining();
    drop(selected);
    assert_eq!(
        identity.strong_count(),
        owners - 2,
        "release drops the selected identity and its reader"
    );
    assert_eq!(budget.remaining(), before);
    assert!(identity.upgrade().is_none(), "release drops the last physical file owner");
    let _ = history.store.prune().unwrap();
    assert!(!path.exists(), "removal unlinks the file after the holder drops");
    writeln!(std::io::stderr(), "selected snapshot: block={block} identities=1 published_aliases=0 durable_aliases=0 survives_held=true removed_after_release=true reader_opens={} retained_bytes={retained} released_bytes={retained}", counts.reader_opens).unwrap();
}
