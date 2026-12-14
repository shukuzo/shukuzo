//! A store keeps states and bodies by two counts, decided apart.

use core::num::NonZeroU32;
use core::ops::Range;
use std::collections::BTreeSet;

use parity_scale_codec::Encode as _;
use redb::ReadableDatabase as _;
use sc_client_api::backend::{
    Backend as _, BlockImportOperation as _, NewBlockState, TrieCacheContext,
};
use shukuzo_core::block::Header;
use shukuzo_core::merkle::{Entry, StorageBytes};
use sp_blockchain::{Backend as _, HeaderBackend as _};
use sp_core::H256;
use sp_core::traits::CallContext;
use sp_runtime::OpaqueExtrinsic;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::{Backend as _, ChildStorageCollection, StorageCollection};
use sp_storage::{ChildInfo, StateVersion};

use crate::Store;
use crate::file::{self, Kind, Storage};
use crate::pruning::Pruning;
use crate::store::backend::tests::Signed;

/// The blocks a followed chain adds over its bootstrap block.
const BLOCKS: u8 = 12;

/// The body of the block at `index`: none at every third block, as the chain holds empty blocks.
fn body(index: u8) -> Vec<OpaqueExtrinsic> {
    if index.is_multiple_of(3) {
        return Vec::new();
    }
    vec![OpaqueExtrinsic::from_bytes(&vec![index; 3].encode()).unwrap()]
}

/// Follows [`BLOCKS`] blocks over the bootstrap block of `chain`, each imported, finalized,
/// closed where a range ends and pruned, as a node at the head does.
fn followed(chain: &Signed, store: &Store) -> Vec<Header> {
    follow(chain, store, chain.headers[0].clone(), 0..BLOCKS, true)
}

fn follow(
    chain: &Signed,
    store: &Store,
    mut parent: Header,
    blocks: Range<u8>,
    prune: bool,
) -> Vec<Header> {
    let mut headers = Vec::new();
    for index in blocks {
        let body = body(index);
        let (header, changes) =
            chain.child(store, &parent, (&[b'k', index][..], vec![index; 40]), &body);
        crate::store::backend::tests::import(store, &header, changes, body, NewBlockState::Best)
            .unwrap();
        crate::store::backend::tests::finalize(
            store,
            &[&header],
            chain.justify(&header),
            Vec::new(),
        )
        .unwrap();
        crate::store::backend::tests::settle(store).unwrap();
        if prune {
            let _ = store.prune().unwrap();
        }
        headers.push(header.clone());
        parent = header;
    }
    headers
}

/// Asserts that `store` serves the state of each of the last `states` of `headers` and the body
/// of exactly the last `blocks`, all of them where none. A state below its window is served
/// until a removal records a higher first kept block, so only the window's are asserted.
fn serves(store: &Store, headers: &[Header], states: Option<u32>, blocks: Option<u32>) {
    let head = headers.last().unwrap().number;
    for (index, header) in headers.iter().enumerate() {
        let index = u8::try_from(index).unwrap();
        let kept = |count: Option<u32>| count.is_none_or(|count| head - header.number < count);
        let state = store.state_at(header.hash(), TrieCacheContext::Untrusted);
        assert_eq!(store.have_state_at(header.hash(), header.number), state.is_ok());
        if kept(states) {
            let state = state.expect("a state of the window");
            assert_eq!(
                sp_state_machine::Backend::storage(&state, &[b'k', index]).unwrap(),
                Some(vec![index; 40])
            );
        }
        let expected = if kept(blocks) { Some(body(index)) } else { None };
        assert_eq!(
            store.body(header.hash()).unwrap(),
            expected,
            "body of {} under {blocks:?}",
            header.number
        );
        // reason: a header is kept whatever the counts.
        assert_eq!(
            sp_blockchain::HeaderBackend::header(store, header.hash()).unwrap().as_ref(),
            Some(header)
        );
    }
}

/// States and bodies end at different blocks: every body beside a window of states, which a new
/// node keeps, every state beside a count of bodies, and either count the longer. Each store
/// answers the same after it is opened again.
#[test]
fn states_and_bodies_are_kept_by_their_own_counts() {
    for (states, blocks) in [
        (Some(2), None),
        (None, Some(2)),
        (Some(4), Some(9)),
        (Some(9), Some(4)),
        (Some(3), Some(3)),
        (None, None),
    ] {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let pruning = Pruning {
            states: states.and_then(NonZeroU32::new),
            blocks: blocks.and_then(NonZeroU32::new),
        };
        let store = chain.open_pruned(directory.path(), pruning.clone());
        let headers = followed(&chain, &store);
        serves(&store, &headers, states, blocks);
        // reason: the first file range closed and left the window, so its states are removed,
        // and its bodies stay wherever their count reaches them.
        let first = &headers[0];
        let discarded = store.state_at(first.hash(), TrieCacheContext::Untrusted).is_err();
        assert_eq!(discarded, states.is_some(), "{states:?} {blocks:?}");
        drop(store);
        let store = chain.reopen_pruned(directory.path(), pruning);
        serves(&store, &headers, states, blocks);
    }
}

/// A later open changes the count of bodies alone: narrowing stops serving the older bodies at
/// once, and widening serves again the bodies no pass has removed.
#[test]
fn the_count_of_bodies_changes_between_opens() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let count = NonZeroU32::new;
    let mut store = chain.open_pruned(directory.path(), Pruning { states: count(2), blocks: None });
    let headers = followed(&chain, &store);
    serves(&store, &headers, Some(2), None);
    for (blocks, served) in [(count(5), Some(5)), (None, None), (count(1), Some(1))] {
        drop(store);
        let pruning = Pruning { states: count(2), blocks };
        store = chain.reopen_pruned(directory.path(), pruning.clone());
        assert_eq!(store.pruning(), &pruning);
        serves(&store, &headers, Some(2), served);
    }
}

#[test]
fn first_kept_block_replays_from_its_private_parent_after_reopen() {
    let child_info = ChildInfo::new_default(b"replay");
    let mut chain = Signed::bootstrapped(vec![(
        Some(child_info.clone()),
        vec![(b"key".to_vec(), Some(vec![9; 40]))],
    )]);
    chain.headers[0].number = chain.blocks_per_file - 11;
    let directory = shukuzo_test_utils::directory::scratch();
    let pruning = Pruning { states: NonZeroU32::new(4), blocks: NonZeroU32::new(1) };
    let store = chain.open_pruned(directory.path(), pruning.clone());
    let headers = follow(&chain, &store, chain.headers[0].clone(), 0..44, false);
    let child = &headers[40];
    let ordinary = store.state_at(child.parent_hash, TrieCacheContext::Untrusted).unwrap();
    let code = ordinary.flat().code_hash().unwrap().expect("bootstrap runtime code");
    assert_eq!(ordinary.execution_code(CallContext::Onchain).unwrap().code().hash(), code.0);
    drop(ordinary);
    assert!(store.core().facts().first_kept < child.number);
    assert_eq!(store.prune().unwrap(), Some(child.number));
    assert_eq!(store.core().facts().first_kept, child.number);
    assert!(child.number <= store.core().facts().drained());
    drop(store);
    let store = chain.reopen_pruned(directory.path(), pruning.clone());
    assert_eq!(store.core().facts().first_kept, child.number);
    assert!(store.have_state_at(child.hash(), child.number));
    assert!(store.body(child.hash()).unwrap().is_none());
    let mut unknown = child.clone();
    unknown.extrinsics_root = Default::default();
    assert_ne!(unknown.hash(), child.hash());
    assert!(store.replay_parent(&unknown).unwrap().is_none());
    assert_parent_discarded(&store, child.parent_hash);
    assert_replays(&store, child, &child_info, code);

    let later = follow(&chain, &store, headers.last().unwrap().clone(), 44..46, false);
    let requested = later.last().unwrap().number - (pruning.states.unwrap().get() - 1);
    assert!(requested.min(store.core().facts().drained()) > child.number);
    assert_eq!(store.core().facts().first_kept, child.number);

    drop(store);

    let store = chain.reopen_pruned(directory.path(), pruning);
    assert_eq!(store.core().facts().first_kept, child.number);
    assert_parent_discarded(&store, child.parent_hash);
    assert_replays(&store, child, &child_info, code);
    // reason: the bootstrap wrote `:code` and no block after it changed it, so its flat row names
    // the bootstrap block, below the first kept block's parent.
    let read = store.core().state.begin_read().unwrap();
    let code = crate::state::flat::tests::fact(
        &read,
        crate::state::flat::MAIN,
        sp_storage::well_known_keys::CODE,
    )
    .unwrap();
    assert_eq!(code.block, chain.headers[0].number);
}

#[track_caller]
fn assert_parent_discarded(store: &Store, hash: H256) {
    assert!(matches!(
        store.state_at(hash, TrieCacheContext::Untrusted),
        Err(sp_blockchain::Error::UnknownBlock(reason))
            if reason == format!("State already discarded for {hash:?}")
    ));
}

#[track_caller]
fn assert_replays(store: &Store, child: &Header, child_info: &ChildInfo, code: H256) {
    let parent = store.replay_parent(child).unwrap().expect("retained execution predecessor");
    assert_eq!(
        sp_state_machine::Backend::storage(&parent, &[b'k', 39]).unwrap(),
        Some(vec![39; 40])
    );
    assert_eq!(sp_state_machine::Backend::storage(&parent, &[b'k', 40]).unwrap(), None);
    for index in 0..40 {
        let after = if index == 0 { vec![b'k'] } else { vec![b'k', index - 1] };
        assert_eq!(
            sp_state_machine::Backend::next_storage_key(&parent, &after).unwrap(),
            Some(vec![b'k', index])
        );
    }
    assert_eq!(sp_state_machine::Backend::next_storage_key(&parent, &[b'k', 39]).unwrap(), None);
    assert_eq!(parent.flat().code_hash().unwrap(), Some(code));
    let runtime = parent.execution_code(CallContext::Onchain).unwrap();
    assert_eq!(runtime.at(), (child.number - 1, child.parent_hash));
    assert_eq!(runtime.code().hash(), code.0);
    assert_eq!(
        sp_state_machine::Backend::child_storage(&parent, child_info, b"key").unwrap(),
        Some(vec![9; 40])
    );
    assert_eq!(
        sp_state_machine::Backend::next_child_storage_key(&parent, child_info, b"").unwrap(),
        Some(b"key".to_vec())
    );
    let trie = sp_state_machine::backend::AsTrieBackend::as_trie_backend(&parent);
    let engine = sp_state_machine::TrieBackendBuilder::wrap(trie)
        .with_recorder(sp_trie::recorder::Recorder::default())
        .build();
    assert_eq!(
        sp_state_machine::Backend::storage(&engine, &[b'k', 39]).unwrap(),
        Some(vec![39; 40])
    );
    assert_eq!(
        sp_state_machine::Backend::child_storage(&engine, child_info, b"key").unwrap(),
        Some(vec![9; 40])
    );
}

#[test]
fn replay_at_a_checkpoint_does_not_construct_its_missing_parent() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let initial = Pruning { states: NonZeroU32::new(6), blocks: None };
    let store = chain.open_pruned(directory.path(), initial);
    drop(store);
    let pruning = Pruning { states: NonZeroU32::new(1), blocks: None };
    let store = chain.reopen_pruned(directory.path(), pruning);
    let child = &chain.headers[0];
    assert_eq!(store.core().facts().first_kept, child.number);
    assert!(store.have_state_at(child.hash(), child.number));
    assert!(store.replay_parent(child).unwrap().is_none());
}

#[test]
fn a_wider_window_leaves_the_private_parent_readable() {
    let child_info = ChildInfo::new_default(b"replay");
    let mut chain = Signed::bootstrapped(vec![(
        Some(child_info.clone()),
        vec![(b"key".to_vec(), Some(vec![9; 40]))],
    )]);
    chain.headers[0].number = chain.blocks_per_file - 11;
    let directory = shukuzo_test_utils::directory::scratch();
    let pruning = Pruning { states: NonZeroU32::new(4), blocks: NonZeroU32::new(1) };
    let store = chain.open_pruned(directory.path(), pruning.clone());
    let headers = follow(&chain, &store, chain.headers[0].clone(), 0..44, false);
    let child = &headers[40];
    let ordinary = store.state_at(child.parent_hash, TrieCacheContext::Untrusted).unwrap();
    let code = ordinary.flat().code_hash().unwrap().unwrap();
    drop(ordinary);
    assert_eq!(store.prune().unwrap(), Some(child.number));
    drop(store);

    let store =
        chain.reopen_pruned(directory.path(), Pruning { states: NonZeroU32::new(8), ..pruning });
    assert_eq!(store.core().facts().first_kept, child.number);
    let expected = crate::StoreError::MissingHistory { block: child.number - 1 }.to_string();
    assert!(matches!(
        store.state_at(child.parent_hash, TrieCacheContext::Untrusted),
        Err(sp_blockchain::Error::Backend(reason)) if reason.contains(&expected)
    ));
    assert_replays(&store, child, &child_info, code);
}

/// Appends a finalized block with the main and child writes the caller selected.
pub(crate) fn append(
    chain: &Signed,
    store: &Store,
    parent: &Header,
    main: StorageCollection,
    children: ChildStorageCollection,
) -> Header {
    let namespaces: Vec<_> = children.iter().map(|(key, _)| ChildInfo::new_default(key)).collect();
    let state = store.state_at(parent.hash(), TrieCacheContext::Untrusted).unwrap();
    let (state_root, _) = state.full_storage_root(
        main.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
        namespaces.iter().zip(&children).map(|(child, (_, rows))| {
            (child, rows.iter().map(|(key, value)| (key.as_slice(), value.as_deref())))
        }),
        StateVersion::V1,
    );
    drop(state);
    let header = Header {
        number: parent.number + 1,
        parent_hash: parent.hash(),
        state_root,
        extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V0),
        digest: shukuzo_test_support::history::digest(u64::from(parent.number) + 1),
    };
    let mut operation = store.begin_operation().unwrap();
    store.begin_state_operation(&mut operation, parent.hash()).unwrap();
    crate::store::backend::tests::update_storage(&mut operation, main, children, StateVersion::V1)
        .unwrap();
    operation
        .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Best)
        .unwrap();
    store.commit_operation(operation).unwrap();
    crate::store::backend::tests::finalize(store, &[&header], chain.justify(&header), Vec::new())
        .unwrap();
    crate::store::backend::tests::settle(store).unwrap();
    header
}

#[test]
fn replay_drops_an_absent_child_at_the_parent_boundary() {
    let removed = ChildInfo::new_default(b"retired at parent");
    let active = ChildInfo::new_default(b"active at parent");
    let chain = Signed::bootstrapped(
        [removed.clone(), active.clone()]
            .into_iter()
            .map(|child| (Some(child), vec![(b"key".to_vec(), Some(vec![1; 40]))]))
            .collect(),
    );
    let directory = shukuzo_test_utils::directory::scratch();
    let pruning = Pruning { states: NonZeroU32::new(1), blocks: None };
    let store = chain.open_pruned(directory.path(), pruning);
    let first = chain.headers[0].number + 1;
    let changed = append(
        &chain,
        &store,
        &chain.headers[0],
        Vec::new(),
        vec![
            (removed.storage_key().to_vec(), vec![(b"key".to_vec(), None)]),
            (active.storage_key().to_vec(), vec![(b"key".to_vec(), Some(vec![2; 40]))]),
        ],
    );
    let parent = append(&chain, &store, &changed, Vec::new(), Vec::new());
    assert_eq!(parent.number, 31);
    let child = append(&chain, &store, &parent, Vec::new(), Vec::new());
    let old = Entry::Child(removed.storage_key().to_vec().into());
    let live = Entry::Child(active.storage_key().to_vec().into());
    let rows = [
        (
            (Kind::Storage(Storage::Snapshot(old.clone())), parent.number),
            file::Range::Snapshot(parent.number),
        ),
        (
            (Kind::Storage(Storage::Changes(old)), first),
            file::Range::Changes(first..=parent.number),
        ),
    ];
    let catalogue = store.core().facts().catalogue;
    let files = rows.each_ref().map(|(key, range)| {
        let record = catalogue.get(key).unwrap().record();
        assert_eq!(&record.range, range);
        record.file
    });
    let active_kind = Kind::Storage(Storage::Snapshot(live));
    let (active_key, active_row) =
        catalogue.range(&active_kind, ..=parent.number).next_back().unwrap();
    let active_key = active_key.clone();
    let active_file = active_row.record().file;
    drop(catalogue);
    assert_eq!(store.prune().unwrap(), Some(32));
    let catalogue = store.core().facts().catalogue;
    for ((key, _), file) in rows.iter().zip(files) {
        assert!(catalogue.get(key).is_none(), "{key:?}");
        if !catalogue.iter().any(|(_, row)| row.record().file == file) {
            assert!(!directory.path().join(file.name()).exists(), "{key:?}");
        }
    }
    assert_eq!(catalogue.get(&active_key).unwrap().record().file, active_file);
    let replay = store.replay_parent(&child).unwrap().unwrap();
    assert_eq!(replay.child_storage(&removed, b"key").unwrap(), None);
    assert_eq!(replay.child_storage(&active, b"key").unwrap(), Some(vec![2; 40]));
}

#[test]
fn replay_releases_the_sources_of_retired_child_tries() {
    let retired = [b"old-one".as_slice(), b"old-two", b"old-three"];
    let active = ChildInfo::new_default(b"active");
    let chain = Signed::bootstrapped(
        retired
            .into_iter()
            .map(ChildInfo::new_default)
            .chain([active.clone()])
            .map(|child| (Some(child), vec![(b"key".to_vec(), Some(vec![7; 40]))]))
            .collect(),
    );
    let directory = shukuzo_test_utils::directory::scratch();
    let pruning = Pruning { states: NonZeroU32::new(1), blocks: None };
    let store = chain.open_pruned(directory.path(), pruning);
    let mut headers = vec![chain.headers[0].clone()];
    let files = |store: &Store| {
        store
            .core()
            .facts()
            .catalogue
            .iter()
            .filter_map(|((kind, _), row)| match kind {
                Kind::Storage(
                    Storage::Changes(Entry::Child(child)) | Storage::Snapshot(Entry::Child(child)),
                ) if retired.contains(&child.as_ref()) => Some(row.record().file.name()),
                _ => None,
            })
            .collect::<BTreeSet<_>>()
    };
    let mut held = files(&store);
    assert!(!held.is_empty());
    for index in 0..5 * chain.blocks_per_file {
        let deletes = retired
            .get((index / chain.blocks_per_file) as usize)
            .filter(|_| index.is_multiple_of(chain.blocks_per_file));
        let children = deletes
            .map(|child| (child.to_vec(), vec![(b"key".to_vec(), None)]))
            .into_iter()
            .collect();
        let header = append(
            &chain,
            &store,
            headers.last().unwrap(),
            vec![(b"advance".to_vec(), Some(index.encode()))],
            children,
        );
        headers.push(header);
        held.extend(files(&store));
        let _ = store.prune().unwrap();
    }
    let first = store.core().facts().first_kept;
    let child = headers.iter().find(|header| header.number == first).unwrap();
    let parent = store.replay_parent(child).unwrap().unwrap();
    assert_eq!(parent.child_storage(&active, b"key").unwrap(), Some(vec![7; 40]));
    for key in retired {
        assert_eq!(parent.child_storage(&ChildInfo::new_default(key), b"key").unwrap(), None);
    }
    assert_eq!(files(&store), BTreeSet::new());
    let catalogue = store.core().facts().catalogue;
    let unreferenced = held
        .iter()
        .filter(|name| !catalogue.iter().any(|(_, row)| row.record().file.name() == **name))
        .collect::<Vec<_>>();
    assert_ne!(unreferenced, Vec::<&String>::new());
    for name in unreferenced {
        assert!(!directory.path().join(name).exists());
    }
}

#[test]
fn a_deletion_after_an_older_snapshot_stays_private_for_replay() {
    let mut removed = [5; 33];
    removed[32] = 1;
    let mut live = removed;
    live[32] = 2;
    assert_eq!(Entry::of(&removed), Entry::of(&live));
    let entry = Entry::Main(Entry::of(&removed).into_owned());
    let chain = Signed::bootstrapped(vec![(
        None,
        vec![(removed.to_vec(), Some(vec![1; 40])), (live.to_vec(), Some(vec![2; 40]))],
    )]);
    let directory = shukuzo_test_utils::directory::scratch();
    let pruning = Pruning { states: NonZeroU32::new(1), blocks: None };
    let store = chain.open_pruned(directory.path(), pruning);
    let changed =
        append(&chain, &store, &chain.headers[0], vec![(removed.to_vec(), None)], Vec::new());
    let parent = append(&chain, &store, &changed, Vec::new(), Vec::new());
    let child = append(&chain, &store, &parent, Vec::new(), Vec::new());
    assert_eq!(child.number, 32);
    let snapshot = Kind::Storage(Storage::Snapshot(entry.clone()));
    // reason: the floor's snapshot covers the live key, while no snapshot through the
    // predecessor covers the deletion in its closed change range.
    let row =
        file::raw::storage(&live, 32, Some(StorageBytes::hashed(&[2; 40][..])), file::READ_BYTES)
            .unwrap();
    let _ = crate::close::testing::record_rows(
        &store,
        &snapshot,
        &file::Range::Snapshot(32),
        &[row],
        &crate::store::tests::budget(),
    )
    .unwrap()
    .unwrap();
    let changes = Kind::Storage(Storage::Changes(entry));
    let catalogue = store.core().facts().catalogue;
    assert!(catalogue.get(&(snapshot.clone(), 31)).is_none());
    assert_eq!(catalogue.get(&(snapshot, 29)).unwrap().record().range, file::Range::Snapshot(29));
    let key = (changes.clone(), 30);
    let row = catalogue.get(&key).unwrap().record();
    assert_eq!(row.range, file::Range::Changes(30..=31));
    let file = row.file;
    drop(catalogue);

    assert_eq!(store.prune().unwrap(), Some(32));
    assert_eq!(store.core().facts().first_kept, 32);
    assert_eq!(store.pin(&changes, 30).unwrap().file(), file);
    assert_eq!(crate::prune::tests::retirements(&store).get(&key), Some(&file.hash().0));
    let published = store.core().published.load_full();
    let public = published.file_catalogue(crate::store::FileAccess::Public);
    let row = public.candidates().get(&key).unwrap();
    assert_eq!(row.record().file, file);
    assert!(!public.permits(&key, row));
    drop(published);
    assert!(matches!(
        store.changes(&changes, 30),
        Err(crate::StoreError::MissingHistory { block: 30 })
    ));

    let mut head =
        append(&chain, &store, &child, vec![(removed.to_vec(), Some(vec![3; 40]))], Vec::new());
    for _ in 34..=63 {
        head = append(&chain, &store, &head, Vec::new(), Vec::new());
    }
    assert_eq!(store.core().facts().first_kept, 32);
    assert!(store.core().facts().drained() > parent.number);
    assert_eq!(store.value(&head.hash(), &removed).unwrap(), Some(vec![3; 40]));
    let replay = store.replay_parent(&child).unwrap().unwrap();
    assert_eq!(*replay.root(), parent.state_root);
    assert_eq!(replay.storage(&removed).unwrap(), None);
    assert_eq!(replay.storage(&live).unwrap(), Some(vec![2; 40]));
}

#[test]
fn replay_ordinary_state_accepts_an_unfinalized_parent_and_an_unknown_child() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open_pruned(directory.path(), Pruning::default());
    let bootstrap = &chain.headers[0];
    let (best, changes) = chain.child(&store, bootstrap, (b"fork", vec![1]), &[]);
    crate::store::backend::tests::import(&store, &best, changes, Vec::new(), NewBlockState::Best)
        .unwrap();
    let (fork, changes) = chain.child(&store, bootstrap, (b"fork", vec![2]), &[]);
    crate::store::backend::tests::import(&store, &fork, changes, Vec::new(), NewBlockState::Normal)
        .unwrap();
    let unknown = Header { number: fork.number + 1, parent_hash: fork.hash(), ..fork.clone() };
    assert!(store.header(unknown.hash()).unwrap().is_none());
    let state = store.replay_parent(&unknown).unwrap().unwrap();
    assert_eq!(state.storage(b"fork").unwrap(), Some(vec![2]));

    let modified = Header { extrinsics_root: H256::zero(), ..best.clone() };
    assert_ne!(modified.hash(), best.hash());
    assert!(store.header(modified.hash()).unwrap().is_none());
    let state = store.replay_parent(&modified).unwrap().unwrap();
    assert_eq!(*state.root(), bootstrap.state_root);
}
