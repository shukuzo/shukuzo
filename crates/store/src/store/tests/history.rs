//! The changes files a store serves whole to peers, and the blocks a file range's changes cover.

use core::num::NonZeroU32;
use core::time::Duration;
use std::path::Path;
use std::sync::{Arc, mpsc};

use parking_lot::Mutex;
use redb::{ReadableDatabase as _, ReadableTable as _};
use sc_client_api::TrieCacheContext;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use shukuzo_core::block::Header;
use shukuzo_test_support::{generated, history, justification, runtime, spec};
use shukuzo_test_utils::directory;
use sp_core::Pair as _;
use sp_state_machine::Backend as _;
use sp_storage::StateVersion;

use crate::Store;
use crate::chain::Request;
use crate::code::history::{Family as _, HeapPages};
use crate::import::history::point;
use crate::pruning::Pruning;
use crate::store::tests::{self, Signed};

mod readers;

/// A store from genesis at 32 blocks per file, with genesis committed.
pub(crate) fn starting() -> (directory::Scratch, Arc<Store>) {
    let directory = directory::scratch();
    let store = genesis(directory.path(), Pruning::default());
    (directory, store)
}

fn genesis(path: &Path, pruning: Pruning) -> Arc<Store> {
    let forks = [spec::small_genesis()];
    let store = tests::open_pruned(path, &forks, 32, pruning);
    let (_, storage) =
        Request::try_new(&spec::small(&forks), &runtime::executor(), NonZeroU32::new(32), None)
            .unwrap();
    bootstrap(&store, storage);
    store
}

pub(crate) fn bootstrap(store: &Store, storage: sp_storage::Storage) {
    let mut operation = store.begin_operation().unwrap();
    let _ = operation.set_genesis_state(storage, true, StateVersion::V1).unwrap();
    operation
        .set_block_data(
            store.chain().genesis().clone(),
            Some(Vec::new()),
            None,
            None,
            NewBlockState::Final,
        )
        .unwrap();
    store.commit_operation(operation).unwrap();
}

/// Commits the blocks after `parent` through `last` to `store` final, each writing one key,
/// and closes each file range as it ends.
pub(crate) fn extend(store: &Store, mut parent: Header, last: u32) {
    while parent.number < last {
        let changes = vec![(b"key".to_vec(), Some(parent.number.to_le_bytes().to_vec()))];
        let state = store.state_at(parent.hash(), TrieCacheContext::Untrusted).unwrap();
        let (root, _) = state.storage_root(
            changes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
            StateVersion::V1,
        );
        drop(state);
        let header = history::child(&parent, root);
        tests::import(store, &header, changes, Vec::new(), NewBlockState::Final).unwrap();
        if store.chain().is_file_range_end(header.number) {
            store.close_all().unwrap();
        }
        parent = header;
    }
}

/// Every state and body kept.
const ARCHIVE: Pruning = Pruning { states: None, blocks: None };

/// Range 0's changes start after the genesis snapshot, and the last range ends at the last block.
#[test]
fn changes_ranges_follow_the_file_ranges() {
    let directory = directory::scratch();
    let store = genesis(directory.path(), ARCHIVE);
    let chain = store.chain();
    assert_eq!(chain.changes_range(0), Some(1..=31));
    assert_eq!(chain.changes_range(1), Some(32..=63));
    assert_eq!(chain.changes_range(u32::MAX / 32), Some(u32::MAX - 31..=u32::MAX));
    assert_eq!(chain.changes_range(u32::MAX / 32 + 1), None);
}

/// A store from genesis serves each range it closed, from range 0, and none past its head.
#[test]
fn a_genesis_store_serves_its_closed_ranges() {
    let directory = directory::scratch();
    let store = genesis(directory.path(), ARCHIVE);
    extend(&store, store.chain().genesis().clone(), 30);
    assert!(store.history_file(0).is_none());
    assert_eq!(store.history_files(), None);
    extend(&store, store.authority_set().head().unwrap().header().clone(), 63);
    for range in 0..=1 {
        let file = store.history_file(range).unwrap();
        assert_eq!(file.range(), store.chain().changes_range(range).unwrap());
    }
    assert!(store.history_file(2).is_none());
    assert!(store.history_file(u32::MAX).is_none());
    assert_eq!(store.history_files(), Some(0..=1));
}

/// A store bootstrapped inside range 0 holds that range in part, so it serves from range 1.
#[test]
fn a_bootstrapped_store_serves_from_its_first_whole_range() {
    let directory = directory::scratch();
    let chain = Signed::new();
    let store = chain.open(directory.path(), None);
    assert_eq!(chain.headers[0].number, 29);
    extend(&store, chain.headers[0].clone(), 95);
    let published = store.core().published.load();
    let catalogue = published.public_catalogue();
    assert!(
        catalogue.candidates().kinds().any(|kind| catalogue.row(&(kind.clone(), 30)).is_ok()),
        "range 0 is held from block 30"
    );
    assert!(store.history_file(0).is_none());
    assert_eq!(store.history_files(), Some(1..=2));
}

/// A range pruning retired is no longer served, and the extent starts at the first range kept.
#[test]
fn a_pruned_range_is_not_served() {
    let directory = directory::scratch();
    let kept = NonZeroU32::new(32);
    let store = genesis(directory.path(), Pruning { states: kept, blocks: kept });
    extend(&store, store.chain().genesis().clone(), 127);
    for range in 0..=2 {
        assert!(store.history_file(range).is_none(), "range {range}");
    }
    assert_eq!(store.history_files(), Some(3..=3));
}

/// Imports a proved warp state and its complete preceding ancestry.
pub(crate) fn import_warp(
    store: &Arc<Store>,
    headers: &[Header],
    at: usize,
    storage: sp_storage::Storage,
    signer: &sp_consensus_grandpa::AuthorityPair,
) {
    let header = &headers[at];
    store
        .warp(&[crate::finality::WarpSyncFragment {
            header: header.clone(),
            justification: justification::justification(
                header,
                core::slice::from_ref(signer),
                1,
                0,
            ),
        }])
        .unwrap();
    let mut operation = store.begin_operation().unwrap();
    let _ = operation.reset_storage(storage, StateVersion::V1).unwrap();
    operation
        .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();
    let _ = crate::testing::record_ancestry(
        store,
        headers[..at].iter().rev().cloned().map(|header| (header, Vec::new())).collect(),
    )
    .unwrap();
}

pub(crate) fn warped_window_with(
    heap_pages: Option<u64>,
    written: Option<(&[u8], &[u8])>,
) -> (directory::Scratch, Arc<Store>, Vec<Header>, sp_storage::Storage) {
    let directory = directory::scratch();
    let (store, storage) = warped_store(directory.path());
    let mut third = storage.clone();
    if let Some((key, value)) = written {
        let _ = third.top.insert(key.to_vec(), value.to_vec());
    }
    let mut warped = third.clone();
    if let Some(pages) = heap_pages {
        let _ = warped.top.insert(
            sp_storage::well_known_keys::HEAP_PAGES.to_vec(),
            parity_scale_codec::Encode::encode(&pages),
        );
    }
    assert!(warped.children_default.is_empty());
    let root = |storage: &sp_storage::Storage| {
        <sp_trie::LayoutV1<sp_runtime::traits::BlakeTwo256> as sp_trie::TrieConfiguration>::trie_root(
            storage.top.clone(),
        )
    };
    let mut headers = vec![store.chain().genesis().clone()];
    for number in 1..=4 {
        headers.push(history::child(
            headers.last().unwrap(),
            match number {
                4 if heap_pages.is_some() || written.is_some() => root(&warped),
                3 if written.is_some() => root(&third),
                _ => headers[0].state_root,
            },
        ));
    }
    let key = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
    import_warp(&store, &headers, 4, warped, &key);
    assert_eq!(store.window().start, 2);
    assert_eq!(crate::testing::finality_validated(&store).unwrap(), None);
    assert!(matches!(
        store.state_at(headers[2].hash(), TrieCacheContext::Trusted),
        Err(sp_blockchain::Error::UnknownBlock(_))
    ));
    (directory, store, headers, storage)
}

pub(crate) fn warped_store(path: &Path) -> (Arc<Store>, sp_storage::Storage) {
    generated_store(path, Some(Pruning { states: NonZeroU32::new(3), blocks: NonZeroU32::new(3) }))
}

pub(crate) fn generated_store(
    directory: &Path,
    pruning: Option<Pruning>,
) -> (Arc<Store>, sp_storage::Storage) {
    let (chain, storage) = Request::try_new(
        &generated::document(&[(generated::genesis().hash(), 0)]),
        &runtime::executor(),
        NonZeroU32::new(32),
        None,
    )
    .unwrap();
    let store = Store::open(
        directory,
        chain,
        pruning,
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            effects: crate::sync::testing::observed,
            budgets: crate::Budgets { cache_bytes: 64 << 20 },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    (store, storage)
}

#[test]
fn heap_pages_of_an_unclosed_warp_survive_reopen() {
    for pages in [None, Some(2048_u64)] {
        let directory = directory::scratch();
        let (store, storage) = warped_store(directory.path());
        let mut warped = storage;
        if let Some(pages) = pages {
            let _ = warped.top.insert(
                sp_storage::well_known_keys::HEAP_PAGES.to_vec(),
                parity_scale_codec::Encode::encode(&pages),
            );
        }
        let root =
        <sp_trie::LayoutV1<sp_runtime::traits::BlakeTwo256> as sp_trie::TrieConfiguration>::trie_root(
            warped.top.clone(),
        );
        let mut headers = vec![store.chain().genesis().clone()];
        for number in 1..=4 {
            let state_root = if number == 4 { root } else { headers[0].state_root };
            headers.push(history::child(headers.last().unwrap(), state_root));
        }
        // reason: a regular file where the close writes its scratch fails the close after the
        // import's commit, as a failing disk would; the operator removes it before the reopen.
        let pending = directory.path().join("pending");
        if pending.is_dir() {
            std::fs::remove_dir_all(&pending).unwrap();
        }
        std::fs::write(&pending, b"closing obstruction").unwrap();
        let key = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
        store
            .warp(&[crate::finality::WarpSyncFragment {
                header: headers[4].clone(),
                justification: justification::justification(
                    &headers[4],
                    core::slice::from_ref(&key),
                    1,
                    0,
                ),
            }])
            .unwrap();
        let mut operation = store.begin_operation().unwrap();
        let _ = operation.reset_storage(warped, StateVersion::V1).unwrap();
        operation
            .set_block_data(headers[4].clone(), None, None, None, NewBlockState::Final)
            .unwrap();
        assert!(store.commit_operation(operation).is_err(), "the obstructed close failed");
        std::fs::remove_file(&pending).unwrap();
        let snapshot = crate::file::Kind::Storage(crate::file::Storage::Snapshot(
            shukuzo_core::merkle::Entry::Main(
                shukuzo_core::merkle::Entry::of(sp_storage::well_known_keys::HEAP_PAGES)
                    .into_owned(),
            ),
        ));
        assert_eq!(store.head().map(|(number, _)| number), Some(4), "the import committed");
        assert!(store.core().facts().catalogue.get(&(snapshot.clone(), 4)).is_none());
        let _ = crate::testing::record_ancestry(
            &store,
            headers[..4].iter().rev().cloned().map(|header| (header, Vec::new())).collect(),
        )
        .unwrap();
        assert!(store.core().facts().catalogue.get(&(snapshot.clone(), 4)).is_none());
        let held = |store: &Store| {
            let read = store.core().db.begin_read().unwrap();
            let rows = read
                .open_table(HeapPages::TABLE)
                .unwrap()
                .iter()
                .unwrap()
                .map(|row| {
                    let (block, pages) = row.unwrap();
                    (block.value(), pages.value())
                })
                .collect::<Vec<_>>();

            assert!(matches!(
                crate::code::history::heap_pages(&read, 3),
                Err(crate::StoreError::MissingRecord)
            ));
            (rows, crate::code::history::heap_pages(&read, 4).unwrap())
        };
        let expected = (vec![(4, pages)], pages);
        drop(store);
        let (store, _) = warped_store(directory.path());
        assert_eq!(held(&store), expected);
        store.close_all().unwrap();

        assert!(store.core().facts().catalogue.get(&(snapshot, 4)).is_some());
        assert_eq!(held(&store), expected);
    }
}

#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "detached writers carry their results through bounded channels so a deadlock can fail"
)]
fn closing_completes_beside_backfill_and_import() {
    let directory = directory::scratch();
    let (store, storage) = warped_store(directory.path());
    let mut headers = vec![store.chain().genesis().clone()];
    for _ in 1..=4 {
        headers.push(history::child(headers.last().unwrap(), headers[0].state_root));
    }
    let key = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
    store
        .warp(&[crate::finality::WarpSyncFragment {
            header: headers[4].clone(),
            justification: justification::justification(&headers[4], &[key], 1, 0),
        }])
        .unwrap();
    let mut operation = store.begin_operation().unwrap();
    let _ = operation.reset_storage(storage, StateVersion::V1).unwrap();
    operation
        .set_block_data(headers[4].clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();

    let _ =
        crate::testing::record_ancestry(&store, vec![(headers[3].clone(), Vec::new())]).unwrap();
    let timeout = Duration::from_secs(10);
    let (entered, flushing) = mpsc::sync_channel(1);
    let (release, released) = mpsc::sync_channel(1);
    let released = Mutex::new(released);
    let observed = core::sync::atomic::AtomicBool::new(false);
    let writer = Arc::clone(&store);
    let path = store.core().shared.directory.join("store.redb");
    let observer: crate::sync::testing::Observer = Arc::new(move |_, syncing, _| {
        if syncing == path && !observed.swap(true, core::sync::atomic::Ordering::SeqCst) {
            entered.send(writer.closing().try_lock().is_none()).unwrap();
            released.lock().recv_timeout(timeout).unwrap();
        }
    });
    let observing = crate::sync::testing::observe(&store.core().shared.directory, observer);
    let ancestors = headers[..3].iter().rev().map(|header| (header.clone(), Vec::new())).collect();
    let (backfilled, backfill) = mpsc::sync_channel(1);
    let writer = Arc::clone(&store);
    let backfilling = move || {
        backfilled.send(crate::testing::record_ancestry(&writer, ancestors)).unwrap();
    };

    let _ = std::thread::spawn(backfilling);
    let closing_held = flushing.recv_timeout(timeout);
    let (recorded, recording) = mpsc::sync_channel(1);
    let header = history::child(&headers[4], headers[4].state_root);
    let writer = Arc::clone(&store);
    let _ = std::thread::spawn(move || {
        recorded
            .send(tests::import(&writer, &header, Vec::new(), Vec::new(), NewBlockState::Final))
            .unwrap()
    });
    let (attempted, attempting) = mpsc::sync_channel(1);
    store.inject(crate::store::Site::Slot, move || attempted.send(()).unwrap());
    let (closed, closing) = mpsc::sync_channel(1);
    let writer = Arc::clone(&store);
    let _ = std::thread::spawn(move || closed.send(writer.close()).unwrap());
    let attempted = attempting.recv_timeout(timeout);
    release.send(()).unwrap();
    let _ = backfill.recv_timeout(timeout).unwrap().unwrap();
    let _ = closing.recv_timeout(timeout).unwrap().unwrap();
    recording.recv_timeout(timeout).unwrap().unwrap();
    drop(observing);
    attempted.unwrap();

    assert!(closing_held.unwrap());
    assert_eq!(store.head().unwrap().0, 5);
    assert_eq!(store.lowest_block().unwrap().unwrap().number, 0);
}

pub(crate) fn replay(
    store: &Store,
    header: &Header,
    main: sp_state_machine::StorageCollection,
    proof: Option<&[u8]>,
) {
    {
        let _import = store.import_lock().write();
        let block = crate::Materialized::received(
            &store.state().unwrap(),
            header.clone(),
            main,
            Vec::new(),
        )
        .unwrap();
        store.commit(block, history::empty_body(), proof).unwrap();
    }
    if store.chain().is_file_range_end(header.number) {
        store.close_all().unwrap();
    }
}

#[test]
fn replayed_files_across_a_range_boundary_survive_reopen() {
    for restart in [true, false] {
        let warp_block = 40_usize;
        let key = b"written by replay".to_vec();
        let value = vec![7; 40];
        let directory = directory::scratch();
        let (mut store, storage) = generated_store(directory.path(), None);
        let mut written = storage.top.clone();
        let _ = written.insert(key.clone(), value.clone());
        let written =
        <sp_trie::LayoutV1<sp_runtime::traits::BlakeTwo256> as sp_trie::TrieConfiguration>::trie_root(written);
        let mut headers = vec![store.chain().genesis().clone()];
        for number in 1..=warp_block {
            let root = match number {
                1..33 => written,
                _ => headers[0].state_root,
            };
            headers.push(history::child(headers.last().unwrap(), root));
        }

        bootstrap(&store, storage);
        let signer = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
        let proof = |header| {
            parity_scale_codec::Encode::encode(&justification::justification(
                header,
                core::slice::from_ref(&signer),
                1,
                0,
            ))
        };
        for header in &headers[1..warp_block] {
            let number = header.number;
            let main = match number {
                1 => vec![(key.clone(), Some(value.clone()))],
                33 => vec![(key.clone(), None)],
                _ => Vec::new(),
            };

            let justified =
                (header.number == headers[warp_block - 1].number).then(|| proof(header));
            replay(&store, header, main, justified.as_deref());
            if restart && number == 31 {
                drop(store);
                store = generated_store(directory.path(), None).0;
            }
        }
        store.close_all().unwrap();
        drop(store);
        let (store, _) = generated_store(directory.path(), None);
        let entry =
            shukuzo_core::merkle::Entry::Main(shukuzo_core::merkle::Entry::of(&key).into_owned());
        let read = |number: u32| {
            let (row, _) = point::tests::exact(
                store.core(),
                &entry,
                &key,
                number,
                &crate::store::Hold::Work(store.core().lease(number)),
                point::Provenance::Reported,
                &mut shukuzo_core::memory::Charge::default(),
            );
            row.unwrap()
                .map(|row| {
                    let value = crate::file::storage(row.payload()).unwrap();
                    (row.block, value.map(|value| value.bytes.to_vec()))
                })
                .or_else(|| {
                    point::tests::deleted(store.core(), &entry, &key, 1..=number)
                        .map(|block| (block, None))
                })
        };
        assert_eq!(read(1), Some((1, Some(value.clone()))), "range 0's own Keys");
        assert_eq!(read(32), Some((1, Some(value))), "the next range keeps the write");
        assert_eq!(read(35), Some((33, None)), "deleted at 33");
        // reason: a store keeping every entry answers `state_at` and its scans from the intervals, so
        // no ordinary read derives the files generation's timeline (L-AVAIL-1).
        for number in [1, 31, 32, 35, 39] {
            let state =
                store.state_at(headers[number].hash(), TrieCacheContext::Untrusted).unwrap();
            assert_eq!(
                state.storage(&key).unwrap().is_some(),
                (1..33).contains(&number),
                "block {number}"
            );
            assert!(state.pairs(Default::default()).unwrap().count() > 0);
        }
        let published = store.core().published.load_full();
        let code = shukuzo_core::merkle::Entry::Main(
            shukuzo_core::merkle::Entry::of(sp_storage::well_known_keys::CODE).into_owned(),
        );
        let catalogue = published.file_catalogue(crate::store::FileAccess::Physical);
        for number in [1, 32, 39] {
            for entry in [&entry, &code] {
                crate::availability::prerequisite(
                    &store,
                    &published,
                    &catalogue,
                    &(number..=number),
                    entry,
                )
                .unwrap();
            }
        }
        drop(published);
        crate::availability::tests::assert_intervals(&store);

        assert!(!crate::availability::tests::transition_into(&store, warp_block as u32));
        let last = &headers[warp_block];
        replay(&store, last, Vec::new(), Some(&proof(last)));
        assert_eq!(read(35), Some((33, None)), "deleted at 33 after replay");
        crate::availability::tests::assert_intervals(&store);
        assert!(crate::availability::tests::transition_into(&store, warp_block as u32),);
    }
}
