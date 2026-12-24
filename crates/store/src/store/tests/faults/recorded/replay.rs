//! Signed predecessor states across pruning synchronization and lease boundaries.

use core::num::NonZeroU32;
use std::path::Path;
use std::sync::{Arc, mpsc};

use parity_scale_codec::Encode as _;
use parking_lot::Mutex;
use sc_client_api::backend::NewBlockState;
use shukuzo_core::block::Header;
use shukuzo_core::merkle::{Entry, StorageBytes};
use sp_blockchain::{Backend as _, HeaderBackend as _};
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::Backend as _;
use sp_state_machine::backend::AsTrieBackend as _;
use sp_storage::{ChildInfo, well_known_keys};

use crate::file::{self, Kind, Storage};
use crate::pruning::Pruning;
use crate::pruning::tests::retention;
use crate::store::backend::tests::Signed;
use crate::store::tests::faults::PowerLoss;
use crate::store::tests::faults::recorded::MarkerRows;
use crate::sync::testing::Observer;
use crate::{Store, StoreError};

/// Which durable transaction establishes the floor.
#[derive(Debug, Clone, Copy)]
enum ReplayCut {
    Snapshot,
    Forget,
    Policy,
}

struct ReplayBoundary {
    chain: Signed,
    parent: Header,
    child: Header,
    code: H256,
}

fn boundary(path: &Path, case: ReplayCut) -> (ReplayBoundary, Arc<Store>) {
    let mut chain = Signed::bootstrapped(vec![(
        Some(ChildInfo::new_default(b"boundary child")),
        vec![(b"key".to_vec(), Some(vec![1; 40]))],
    )]);
    chain.headers[0].number = chain.blocks_per_file - 11;
    let (blocks, keep) = match case {
        ReplayCut::Snapshot => (2, 1),
        ReplayCut::Forget => (44, 4),
        ReplayCut::Policy => (44, 8),
    };
    let first = blocks - if matches!(case, ReplayCut::Snapshot) { 0 } else { 3 };
    let pruning = Pruning { states: NonZeroU32::new(keep), blocks: None };
    let store = chain.open_pruned(path, pruning);
    let replacement = shukuzo_test_support::runtime::metadata_code(
        1,
        2,
        shukuzo_test_support::runtime::empty_metadata(),
    );
    let code = BlakeTwo256::hash(&replacement);
    let mut headers = vec![chain.headers[0].clone()];
    for index in 1..=blocks {
        let mut main = vec![(b"boundary main".to_vec(), Some(vec![index; 40]))];
        let children = match index {
            at if at == first - 1 => {
                main.push((well_known_keys::CODE.to_vec(), Some(replacement.clone())));
                main.push((well_known_keys::HEAP_PAGES.to_vec(), Some(4096_u64.encode())));
                vec![(b"boundary child".to_vec(), vec![(b"key".to_vec(), Some(vec![19; 40]))])]
            }
            at if at == first => {
                let next = shukuzo_test_support::runtime::metadata_code(
                    1,
                    3,
                    shukuzo_test_support::runtime::empty_metadata(),
                );
                main.push((well_known_keys::CODE.to_vec(), Some(next)));
                main.push((well_known_keys::HEAP_PAGES.to_vec(), Some(8192_u64.encode())));
                vec![(b"boundary child".to_vec(), vec![(b"key".to_vec(), Some(vec![29; 40]))])]
            }
            _ => Vec::new(),
        };
        headers.push(retention::append(&chain, &store, headers.last().unwrap(), main, children));
    }
    let parent = headers[(first - 1) as usize].clone();
    let child = headers[first as usize].clone();
    if matches!(case, ReplayCut::Snapshot) {
        // reason: the floor has a newer public child snapshot, so the bootstrap snapshot
        // can leave public history while still serving the predecessor.
        let entry = Entry::Child(b"boundary child".as_slice().into());
        let kind = Kind::Storage(Storage::Snapshot(entry));
        let bytes = [29; 40];
        let value = StorageBytes::hashed(bytes.as_slice());
        let row = file::raw::storage(b"key", child.number, Some(value), file::READ_BYTES).unwrap();
        let _ = crate::close::testing::record_rows(
            &store,
            &kind,
            &file::Range::Snapshot(child.number),
            &[row],
            &crate::store::tests::budget(),
        )
        .unwrap()
        .unwrap();
    }
    (ReplayBoundary { chain, parent, child, code }, store)
}

#[track_caller]
fn assert_replay_image(store: &Store, boundary: &ReplayBoundary) {
    let state = store.replay_parent(&boundary.child).unwrap().unwrap();
    assert_boundary_state(&state, boundary);
}

#[track_caller]
fn assert_boundary_state(state: &crate::state::BlockTrie, boundary: &ReplayBoundary) {
    assert_eq!(*state.root(), boundary.parent.state_root);
    let relative = boundary.parent.number - boundary.chain.headers[0].number;
    let value = vec![u8::try_from(relative).unwrap(); 40];
    assert_eq!(state.storage(b"boundary main").unwrap(), Some(value.clone()));
    let child = ChildInfo::new_default(b"boundary child");
    assert_eq!(state.child_storage(&child, b"key").unwrap(), Some(vec![19; 40]));
    assert_eq!(state.storage(well_known_keys::HEAP_PAGES).unwrap(), Some(4096_u64.encode()));
    let selected = state.execution_code().unwrap();
    assert_eq!(selected.code().hash(), boundary.code.0);
    let keys = [b"boundary main".to_vec()];
    let proof =
        sp_state_machine::prove_read_on_trie_backend(state.as_trie_backend(), &keys).unwrap();
    let values = sp_state_machine::read_proof_check::<BlakeTwo256, _>(
        boundary.parent.state_root,
        proof,
        &keys,
    )
    .unwrap();
    assert_eq!(values.get(&keys[0]), Some(&Some(value)));
}

fn install_floor(
    case: ReplayCut,
    source: &Path,
    boundary: &ReplayBoundary,
    store: Arc<Store>,
) -> Arc<Store> {
    match case {
        ReplayCut::Policy => {
            drop(store);
            let narrow = Pruning { states: NonZeroU32::new(4), blocks: None };
            boundary.chain.reopen_pruned(source, narrow)
        }
        ReplayCut::Snapshot | ReplayCut::Forget => {
            let closing_guard = store.closing.lock();
            assert_eq!(crate::prune::prune(&store).unwrap(), Some(boundary.child.number));
            drop(closing_guard);
            store
        }
    }
}

#[test]
fn every_pruning_sync_image_replays_the_signed_parent() {
    for case in [ReplayCut::Snapshot, ReplayCut::Forget, ReplayCut::Policy] {
        let reference = shukuzo_test_utils::directory::scratch();
        let (reference_boundary, reference_store) = boundary(reference.path(), case);
        let before = crate::store::tests::faults::recorded::file_identities(&reference_store);
        assert_eq!(
            crate::prune::tests::retirements(&reference_store),
            MarkerRows::new(),
            "{case:?}"
        );
        let reference_store =
            install_floor(case, reference.path(), &reference_boundary, reference_store);
        let marks = Arc::new(crate::store::tests::faults::recorded::pruning_markers(
            &before,
            &reference_store,
        ));
        let closed =
            Arc::new(crate::store::tests::faults::recorded::file_identities(&reference_store));
        let source = shukuzo_test_utils::directory::scratch();
        let (boundary, store) = boundary(source.path(), case);
        let boundary = Arc::new(boundary);
        assert_replay_image(&store, &boundary);
        let mut power = PowerLoss::new(source.path());
        let opened = Arc::new(Mutex::new(Vec::new()));
        let databases = Arc::new(Mutex::new(Vec::new()));
        let capture: Observer = {
            let disk = Arc::clone(&power.disk);
            let opened = Arc::clone(&opened);
            let databases = Arc::clone(&databases);
            let boundary = Arc::clone(&boundary);
            let marks = Arc::clone(&marks);
            let closed = Arc::clone(&closed);
            Arc::new(move |_, path, _| {
                databases.lock().push(path.file_name().unwrap().to_owned());
                let call = disk.lock().calls + 1;
                let cut = crate::store::tests::faults::recorded::image(
                    &disk,
                    37 * crate::store::tests::faults::recorded::SITE_SEED + call,
                );
                let restored = shukuzo_test_utils::directory::scratch();
                crate::store::tests::faults::restore(restored.path(), &cut);
                let wide = Pruning { states: NonZeroU32::new(256), blocks: None };
                let recovered = boundary.chain.reopen_pruned(restored.path(), wide);
                let first = recovered.core().facts().first_kept;
                assert!(first == 0 || first == boundary.child.number);
                let expected = if first == 0 {
                    MarkerRows::new()
                } else if crate::store::tests::faults::recorded::file_identities(&recovered)
                    == *closed
                {
                    marks.1.clone()
                } else {
                    marks.0.clone()
                };
                assert_eq!(
                    crate::prune::tests::retirements(&recovered),
                    expected,
                    "{case:?} cut {call}"
                );
                assert_replay_image(&recovered, &boundary);
                opened.lock().push(first);
            })
        };
        let capturing = power.before(capture);
        let store = install_floor(case, source.path(), &boundary, store);
        drop(capturing);
        assert_replay_image(&store, &boundary);
        assert_eq!(crate::prune::tests::retirements(&store), marks.1, "{case:?}");
        assert_eq!(store.core().facts().first_kept, boundary.child.number);
        assert!(opened.lock().contains(&0));
        if !matches!(case, ReplayCut::Policy) {
            let databases = databases.lock();
            let state_sync = databases.iter().any(|file| file == crate::store::view::FILE);
            assert_eq!(state_sync, matches!(case, ReplayCut::Forget), "{case:?} {databases:?}");
        }
        let restored = shukuzo_test_utils::directory::scratch();
        power.restore_stable(restored.path());
        let wide = Pruning { states: NonZeroU32::new(256), blocks: None };
        let recovered = boundary.chain.reopen_pruned(restored.path(), wide);
        assert_eq!(recovered.core().facts().first_kept, boundary.child.number);
        assert_eq!(crate::prune::tests::retirements(&recovered), marks.1, "{case:?} final image");
        assert_replay_image(&recovered, &boundary);
    }
}

#[test]
fn a_signed_pruning_cut_keeps_the_same_replay_after_the_next_head() {
    let chain = Signed::bootstrapped(vec![(
        None,
        vec![
            (b"retired before the cut".to_vec(), Some(vec![1; 40])),
            (b"kept after the cut".to_vec(), Some(vec![2; 40])),
        ],
    )]);
    let source = shukuzo_test_utils::directory::scratch();
    let pruning = Pruning { states: NonZeroU32::new(1), blocks: None };
    let store = chain.open_pruned(source.path(), pruning.clone());
    let changed = retention::append(
        &chain,
        &store,
        &chain.headers[0],
        vec![(b"retired before the cut".to_vec(), None)],
        Vec::new(),
    );
    let parent = retention::append(&chain, &store, &changed, Vec::new(), Vec::new());
    let child = retention::append(&chain, &store, &parent, Vec::new(), Vec::new());
    assert_eq!(child.number, 32);
    let kind = Kind::Storage(Storage::Changes(Entry::Main(
        Entry::of(b"retired before the cut").into_owned(),
    )));
    let file = store.pin(&kind, 30).unwrap().file();

    let restored = shukuzo_test_utils::directory::scratch();
    let mut power = PowerLoss::new(source.path());
    let capture = power.before_forgetting(restored.path());
    assert_eq!(store.prune().unwrap(), Some(32));
    drop(capture);
    let recovered = chain.reopen_pruned(restored.path(), pruning);
    assert_eq!(recovered.core().facts().first_kept, 32);
    assert_eq!(recovered.pin(&kind, 30).unwrap().file(), file);
    let refused =
        matches!(recovered.changes(&kind, 30), Err(StoreError::MissingHistory { block: 30 }));
    for image in [&store, &recovered] {
        let next = retention::append(&chain, image, &child, Vec::new(), Vec::new());
        assert_eq!(next.number, 33);
        assert_eq!(image.prune().unwrap(), Some(33));
        assert_eq!(image.core().facts().first_kept, 32);
        assert_eq!(image.value(&child.hash(), b"kept after the cut").unwrap(), Some(vec![2; 40]));
        let replay = image.replay_parent(&child).unwrap().unwrap();
        assert_eq!(replay.storage(b"retired before the cut").unwrap(), None);
        assert_eq!(replay.storage(b"kept after the cut").unwrap(), Some(vec![2; 40]));
    }
    assert!(refused);
    assert_eq!(
        crate::prune::tests::retirements(&recovered),
        crate::prune::tests::retirements(&store)
    );
}

/// A range ready to close and retire its old body and the changes covered by its snapshot.
#[track_caller]
fn closing_retirements(path: &Path, pruning: Pruning) -> (Signed, Arc<Store>, Header, Header) {
    let retired = b"retired before the cut";
    let chain = Signed::bootstrapped(vec![(None, vec![(retired.to_vec(), Some(vec![1; 40]))])]);
    let store = chain.open_pruned(path, pruning);
    let changed = retention::append(
        &chain,
        &store,
        &chain.headers[0],
        vec![(retired.to_vec(), None)],
        Vec::new(),
    );
    let mut head = changed.clone();
    for number in 31..=32 {
        let body = Vec::new();
        let (header, writes) =
            chain.child(&store, &head, (b"kept after the cut", vec![number; 40]), &body);
        crate::store::backend::tests::import(&store, &header, writes, body, NewBlockState::Best)
            .unwrap();
        crate::store::backend::tests::finalize(
            &store,
            &[&header],
            chain.justify(&header),
            Vec::new(),
        )
        .unwrap();
        head = header;
    }
    assert_eq!(head.number, 32);
    (chain, store, changed, head)
}

/// Runs the prune after a close and saves its first stable image after forgetting, before any
/// synchronization of the chain transaction that drops the catalogue rows.
#[track_caller]
fn split_prune(store: &Arc<Store>, source: &Path, target: &Path) -> (u64, u64) {
    // reason: the bootstrap successor at 30 already has its typed snapshot.
    assert_eq!(store.close().unwrap(), Some(31..=31));
    let before = store.read_view().revision();
    let cut = Arc::new(Mutex::new(None));
    let mut power = PowerLoss::new(source);
    let capture: Observer = {
        let disk = Arc::clone(&power.disk);
        let target = target.to_path_buf();
        let store = Arc::clone(store);
        let cut = Arc::clone(&cut);
        let saw_state = Mutex::new(false);
        Arc::new(move |_, path, _| match path.file_name().and_then(|name| name.to_str()) {
            Some(crate::store::view::FILE) => *saw_state.lock() = true,
            Some("store.redb") if *saw_state.lock() && !target.join("store.redb").exists() => {
                *cut.lock() = Some(store.core().published.load().published.revision);
                crate::store::tests::faults::restore(&target, &disk.lock().stable());
            }
            _ => {}
        })
    };
    let capturing = power.before(capture);
    assert_eq!(store.prune().unwrap(), Some(32));
    drop(capturing);
    assert!(target.join("store.redb").exists());
    (before, cut.lock().unwrap())
}

#[test]
fn a_changed_state_window_counts_the_same_retirement_once() {
    let source = shukuzo_test_utils::directory::scratch();
    let restored = shukuzo_test_utils::directory::scratch();
    let (chain, store, changed, head) =
        closing_retirements(source.path(), Pruning { states: NonZeroU32::new(2), blocks: None });
    assert_eq!(store.core().facts().first_kept, 0);
    drop(store);
    let narrow = Pruning { states: NonZeroU32::new(1), blocks: None };
    let store = chain.reopen_pruned(source.path(), narrow.clone());
    assert_eq!(store.core().facts().first_kept, 32);
    let (before, cut) = split_prune(&store, source.path(), restored.path());
    assert_eq!(cut, before);

    let recovered = chain.reopen_pruned(restored.path(), narrow.clone());
    assert_eq!(recovered.read_view().revision(), cut);
    assert_eq!(recovered.core().facts().first_kept, 32);
    let kind = Kind::Storage(Storage::Changes(Entry::Main(
        Entry::of(b"retired before the cut").into_owned(),
    )));
    let _ = recovered.pin(&kind, changed.number).unwrap();
    assert!(matches!(
        store.pin(&kind, changed.number),
        Err(StoreError::MissingHistory { block }) if block == changed.number
    ));
    for image in [&store, &recovered] {
        let next = retention::append(&chain, image, &head, Vec::new(), Vec::new());
        assert_eq!(next.number, 33);
        assert_eq!(image.prune().unwrap(), Some(33));
    }
    let expected = store.value(&head.hash(), b"kept after the cut").unwrap();
    assert_eq!(expected, Some(vec![32; 40]));
    assert_eq!(recovered.value(&head.hash(), b"kept after the cut").unwrap(), expected);
    assert_eq!(recovered.core().facts().first_kept, store.core().facts().first_kept);
    let completed = store.read_view().revision();
    assert_eq!(recovered.read_view().revision(), completed);
    drop(recovered);
    drop(store);
    let store = chain.reopen_pruned(source.path(), narrow.clone());
    let recovered = chain.reopen_pruned(restored.path(), narrow);
    assert_eq!(store.read_view().revision(), completed);
    assert_eq!(recovered.read_view().revision(), completed);
}

#[test]
fn a_wider_body_window_cannot_restore_a_retired_file() {
    let source = shukuzo_test_utils::directory::scratch();
    let restored = shukuzo_test_utils::directory::scratch();
    let narrow = Pruning { states: NonZeroU32::new(1), blocks: NonZeroU32::new(1) };
    let (chain, store, changed, head) = closing_retirements(source.path(), narrow);
    let (before, cut) = split_prune(&store, source.path(), restored.path());
    assert_eq!(store.body(changed.hash()).unwrap(), None);
    drop(store);

    let wide = Pruning { states: NonZeroU32::new(1), blocks: NonZeroU32::new(4) };
    let completed = chain.reopen_pruned(source.path(), wide.clone());
    let recovered = chain.reopen_pruned(restored.path(), wide.clone());
    assert_eq!(recovered.read_view().revision(), cut);
    assert_eq!(cut, before + 1);
    let published = recovered.core().published.load_full();
    assert!(crate::availability::holds_body(&recovered, &published.published, changed.number));
    drop(published);
    let kind = Kind::Storage(Storage::Changes(Entry::Extrinsics));
    assert!(matches!(
        recovered.changes(&kind, changed.number),
        Err(StoreError::MissingHistory { block }) if block == changed.number
    ));
    assert_eq!(completed.body(changed.hash()).unwrap(), None);
    assert_eq!(recovered.body(changed.hash()).unwrap(), completed.body(changed.hash()).unwrap());
    assert_eq!(recovered.body(head.hash()).unwrap(), Some(Vec::new()));
    assert!(matches!(
        recovered.pin(&kind, changed.number),
        Err(StoreError::MissingHistory { block }) if block == changed.number
    ));
    assert!(!crate::prune::tests::retirements(&recovered).contains_key(&(kind, changed.number)));
    for image in [&completed, &recovered] {
        assert_eq!(image.prune().unwrap(), Some(32));
    }
    let revision = completed.read_view().revision();
    assert_eq!(recovered.read_view().revision(), revision);
    drop(recovered);
    drop(completed);
    let completed = chain.reopen_pruned(source.path(), wide.clone());
    let recovered = chain.reopen_pruned(restored.path(), wide);
    assert_eq!(completed.read_view().revision(), revision);
    assert_eq!(recovered.read_view().revision(), revision);
}

/// Leaves a new complete range to evict the first replay state's original sources.
fn next_pruning(path: &Path) -> (ReplayBoundary, Arc<Store>) {
    let (boundary, store) = boundary(path, ReplayCut::Forget);
    assert_eq!(store.prune().unwrap(), Some(boundary.child.number));
    let mut latest = store.header(store.head().unwrap().1).unwrap().unwrap();
    for index in 0..boundary.chain.blocks_per_file {
        latest = retention::append(
            &boundary.chain,
            &store,
            &latest,
            vec![(b"boundary main".to_vec(), Some(index.encode()))],
            Vec::new(),
        );
    }
    (boundary, store)
}

#[test]
fn a_replay_acquired_before_the_removal_claim_keeps_its_state() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (boundary, store) = next_pruning(directory.path());
    let kind =
        Kind::Storage(Storage::Snapshot(Entry::Main(Entry::of(b"boundary main").into_owned())));
    let publication = store.core().facts();
    let (key, source) =
        publication.catalogue.range(&kind, ..=boundary.parent.number).next_back().unwrap();
    let key = key.clone();
    let file = source.record().file;
    drop(publication);
    let (first, held) = crate::prune::tests::paused(&store, || {
        store.replay_parent(&boundary.child).unwrap().unwrap()
    });
    assert_eq!(first, Some(boundary.parent.number));
    assert_boundary_state(&held, &boundary);
    assert_eq!(store.core().facts().first_kept, boundary.child.number);
    assert!(store.core().facts().catalogue.get(&key).is_some());
    assert!(directory.path().join(file.name()).exists());
    drop(held);
    let first = store.prune().unwrap().unwrap();
    assert!(first > boundary.child.number);
    assert_eq!(store.core().facts().first_kept, first);
    assert!(store.replay_parent(&boundary.child).unwrap().is_none());
    let state = store.core().facts();
    assert!(state.catalogue.get(&key).is_none());
    if !state.catalogue.iter().any(|(_, row)| row.record().file == file) {
        assert!(!directory.path().join(file.name()).exists());
    }
}

#[test]
fn a_replay_queued_behind_the_removal_claim_reads_the_new_floor() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (boundary, store) = next_pruning(directory.path());
    let mut power = PowerLoss::new(directory.path());
    let (entered, entering) = mpsc::sync_channel(1);
    let (release, released) = mpsc::sync_channel(1);
    let released = Mutex::new(Some(released));
    let capture: Observer = Arc::new(move |_, path, _| {
        if path.file_name().unwrap() != "store.redb" {
            return;
        }
        let waiter = released.lock().take();
        if let Some(waiter) = waiter {
            entered.send(()).unwrap();
            waiter.recv().unwrap();
        }
    });
    let capturing = power.before(capture);
    std::thread::scope(|scope| {
        let pruning = scope.spawn(|| store.prune().unwrap().unwrap());
        entering.recv().unwrap();
        let replaying = scope.spawn(|| store.replay_parent(&boundary.child).unwrap());
        crate::store::tests::queued(&store, 1);
        release.send(()).unwrap();
        let first = pruning.join().unwrap();
        assert!(first > boundary.child.number);
        assert!(replaying.join().unwrap().is_none());
        assert_eq!(store.core().facts().first_kept, first);
    });
    drop(capturing);
}

#[test]
fn only_a_child_above_the_start_has_a_private_predecessor() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (boundary, store) = boundary(directory.path(), ReplayCut::Snapshot);
    assert!(store.replay_parent(&boundary.chain.headers[0]).unwrap().is_none());
    store.record_first_kept_test(boundary.child.number).unwrap();
    assert_eq!(store.prune().unwrap(), Some(boundary.child.number));
    let published = store.core().published.load_full();
    assert_eq!(
        published.finalized_number(&boundary.parent.hash()).unwrap(),
        Some(boundary.parent.number)
    );
    assert!(published.holding(boundary.child.number).state().is_some());
    assert!(published.holding(boundary.parent.number).state().is_none());
    assert_replay_image(&store, &boundary);
}
