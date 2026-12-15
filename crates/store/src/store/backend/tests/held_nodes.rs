//! Held states read their tries' nodes from memory: each held block's handle keeps the tries of
//! its state, shared by the store's tree while the block is held and by every reader's chain.

use std::io::Write as _;

use sc_client_api::backend::{Backend, BlockImportOperation as _, NewBlockState, TrieCacheContext};
use shukuzo_core::block::Header;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::backend::AsTrieBackend as _;
use sp_state_machine::{Backend as _, IterArgs, StorageCollection};
use sp_storage::{ChildInfo, StateVersion};

use crate::Store;
use crate::state::{BlockTrie, OverlayEvent};
use crate::store::backend::tests::Signed;

type Pairs = Vec<(Vec<u8>, Vec<u8>)>;

/// The child of `parent` writing `main` and `rows` in `child`, imported as the SDK client
/// imports it, with the SDK transaction of its trie update.
fn import_child(
    store: &Store,
    parent: &Header,
    main: StorageCollection,
    child: &ChildInfo,
    rows: StorageCollection,
    leaf: NewBlockState,
) -> (Header, sp_state_machine::BackendTransaction<BlakeTwo256>) {
    attempt_child(store, parent, main, child, rows, leaf).unwrap()
}

/// [`import_child`], returning the import's error.
fn attempt_child(
    store: &Store,
    parent: &Header,
    main: StorageCollection,
    child: &ChildInfo,
    rows: StorageCollection,
    leaf: NewBlockState,
) -> Result<(Header, sp_state_machine::BackendTransaction<BlakeTwo256>), crate::StoreError> {
    let state = opened(store, parent);
    let (root, transaction) = state.full_storage_root(
        main.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
        core::iter::once((
            child,
            rows.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
        )),
        StateVersion::V1,
    );
    drop(state);
    let header = Header {
        number: parent.number + 1,
        parent_hash: parent.hash(),
        state_root: root,
        extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V0),
        digest: shukuzo_test_support::history::digest(u64::from(parent.number) + 1),
    };
    let mut operation = store.begin_operation()?;
    store.begin_state_operation(&mut operation, header.parent_hash)?;
    crate::store::backend::tests::update_storage(
        &mut operation,
        main,
        vec![(Vec::from(child.storage_key()), rows)],
        StateVersion::V1,
    )?;
    operation.set_block_data(header.clone(), Some(Vec::new()), None, None, leaf)?;
    store.commit_operation(operation)?;
    Ok((header, transaction))
}

/// `count` main and child rows keyed by `tag`, enough to give each block its own branch nodes.
fn rows(tag: u8, count: u8) -> StorageCollection {
    (0..count).map(|index| (vec![tag, index], Some(vec![tag ^ index; 40]))).collect()
}

/// The State at `header`, reading every node from the store: its node cache holds nothing.
fn opened(store: &Store, header: &Header) -> BlockTrie {
    Backend::state_at(store, header.hash(), TrieCacheContext::Untrusted).unwrap().uncached()
}

/// Every main and child pair of `state`'s tries, iterated through the SDK trie, so each node is
/// read from the store.
fn read(state: &BlockTrie, child: &ChildInfo) -> (Pairs, Pairs) {
    let trie = state.as_trie_backend();
    let main: Pairs = trie.pairs(IterArgs::default()).unwrap().map(Result::unwrap).collect();
    let mut arguments = IterArgs::default();
    arguments.child_info = Some(child.clone());
    let children: Pairs = trie.pairs(arguments).unwrap().map(Result::unwrap).collect();
    (main, children)
}

/// [`read`] over the State at `header`.
fn read_at(store: &Store, header: &Header, child: &ChildInfo) -> (Pairs, Pairs) {
    let state = opened(store, header);
    read(&state, child)
}

/// The pairs of `pairs` keyed by `tag`, as `rows` writes them.
fn rows_in(pairs: &Pairs, tag: u8) -> StorageCollection {
    pairs
        .iter()
        .filter(|(key, _)| key.len() == 2 && key[0] == tag)
        .map(|(key, value)| (key.clone(), Some(value.clone())))
        .collect()
}

/// [`read_at`] over each of two headers.
fn read_both(store: &Store, headers: [&Header; 2], child: &ChildInfo) -> [(Pairs, Pairs); 2] {
    headers.map(|header| read_at(store, header, child))
}

/// Held states read their tries across sibling forks writing the same rows, a revert and
/// finality's displacement, and survive reopening and the drain past every block.
#[test]
fn survive_reopen_and_forks() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let child = ChildInfo::new_default(b"forks");
    let genesis = chain.headers[0].clone();
    // Two siblings write the same rows, so both tries hold the same nodes.
    let (first, _) =
        import_child(&store, &genesis, rows(3, 24), &child, rows(4, 24), NewBlockState::Best);
    let mut same = rows(3, 24);
    same.push((vec![9], Some(vec![9; 40])));
    let (sibling, _) =
        import_child(&store, &genesis, same, &child, rows(4, 24), NewBlockState::Normal);
    let (reverted, _) =
        import_child(&store, &first, rows(5, 24), &child, rows(6, 24), NewBlockState::Best);
    let reverted_pairs = read_at(&store, &reverted, &child);
    assert_eq!(Backend::revert(&*store, 1, false).unwrap().0, 1);
    assert!(matches!(
        Backend::state_at(&*store, reverted.hash(), TrieCacheContext::Untrusted).unwrap_err(),
        sp_blockchain::Error::UnknownBlock(_)
    ));
    let sibling_pairs = read_at(&store, &sibling, &child);
    drop(store);
    let reopened = crate::store::backend::tests::reopen(&chain, &directory);
    assert_eq!(read_at(&reopened, &sibling, &child), sibling_pairs);
    let (second, _) =
        import_child(&reopened, &first, rows(5, 24), &child, rows(6, 24), NewBlockState::Best);
    assert_eq!(second.hash(), reverted.hash());
    assert_eq!(read_at(&reopened, &second, &child), reverted_pairs);
    crate::store::backend::tests::finalize(
        &reopened,
        &[&first, &second],
        chain.justify(&second),
        Vec::new(),
    )
    .unwrap();
    assert!(matches!(
        Backend::state_at(&*reopened, sibling.hash(), TrieCacheContext::Untrusted).unwrap_err(),
        sp_blockchain::Error::UnknownBlock(_)
    ));
    assert_eq!(read_at(&reopened, &second, &child), reverted_pairs);
    crate::store::tests::drain(&reopened);
    assert_eq!(reopened.core.published.load().published.drained(), second.number);
    assert_eq!(read_at(&reopened, &second, &child), reverted_pairs);
}

/// A State opened after its sibling's finality on a pinned displaced block reads the block's
/// and its displaced parent's main and child nodes from their tries, before and after the drain
/// past their common parent; once unpinned, the block's state is refused.
#[test]
fn pinned_fork_opens_after_displacement() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let child = ChildInfo::new_default(b"pinned");
    let genesis = chain.headers[0].clone();
    let (canonical, _) =
        import_child(&store, &genesis, rows(7, 16), &child, rows(8, 16), NewBlockState::Best);
    let (parent, _) =
        import_child(&store, &genesis, rows(9, 24), &child, rows(10, 24), NewBlockState::Normal);
    let (tip, _) =
        import_child(&store, &parent, rows(11, 24), &child, rows(12, 24), NewBlockState::Normal);
    let expected = read_both(&store, [&parent, &tip], &child);
    Backend::pin_block(&*store, tip.hash()).unwrap();
    crate::store::backend::tests::finalize(
        &store,
        &[&canonical],
        chain.justify(&canonical),
        Vec::new(),
    )
    .unwrap();
    assert_eq!(read_both(&store, [&parent, &tip], &child), expected);
    crate::store::tests::drain(&store);
    assert_eq!(store.core.published.load().published.drained(), canonical.number);
    assert_eq!(read_both(&store, [&parent, &tip], &child), expected);
    Backend::unpin_block(&*store, tip.hash());
    assert!(matches!(
        Backend::state_at(&*store, tip.hash(), TrieCacheContext::Untrusted).unwrap_err(),
        sp_blockchain::Error::UnknownBlock(_)
    ));
    let (next, _) =
        import_child(&store, &canonical, rows(13, 4), &child, rows(14, 4), NewBlockState::Best);
    crate::store::backend::tests::finalize(&store, &[&next], chain.justify(&next), Vec::new())
        .unwrap();
    crate::store::tests::drain(&store);
}

/// A value read answers a pinned block its sibling's finality displaced as the block's state
/// does, before and after the drain past their common parent, and refuses it as `state_at` does
/// once it is unpinned.
#[test]
fn a_value_read_answers_a_displaced_block_as_its_state() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let child = ChildInfo::new_default(b"pinned");
    let genesis = chain.headers[0].clone();
    let (canonical, _) =
        import_child(&store, &genesis, rows(7, 16), &child, rows(8, 16), NewBlockState::Best);
    let (displaced, _) =
        import_child(&store, &genesis, rows(9, 24), &child, rows(10, 24), NewBlockState::Normal);
    Backend::pin_block(&*store, displaced.hash()).unwrap();
    crate::store::backend::tests::finalize(
        &store,
        &[&canonical],
        chain.justify(&canonical),
        Vec::new(),
    )
    .unwrap();
    let keys: Vec<Vec<u8>> = rows(9, 24)
        .into_iter()
        .chain(rows(7, 16))
        .map(|(key, _)| key)
        .chain([Vec::from(b"absent")])
        .collect();
    assert_values_match_state(&store, &displaced, &keys);
    crate::store::tests::drain(&store);
    assert_eq!(store.core.published.load().published.drained(), canonical.number);
    assert_values_match_state(&store, &displaced, &keys);
    Backend::unpin_block(&*store, displaced.hash());
    let Err(refused) = Backend::state_at(&*store, displaced.hash(), TrieCacheContext::Untrusted)
    else {
        panic!("an unpinned displaced block keeps its state")
    };
    assert_eq!(
        format!(
            "{}",
            sp_blockchain::Error::from(store.value(&displaced.hash(), &keys[0]).unwrap_err())
        ),
        format!("{refused}")
    );
}

/// Asserts that a value read at `header` answers each of `keys` as the State at `header` does.
fn assert_values_match_state(store: &Store, header: &Header, keys: &[Vec<u8>]) {
    let state = opened(store, header);
    for key in keys {
        assert_eq!(
            store.value(&header.hash(), key).unwrap(),
            state.storage(key).unwrap(),
            "{key:?}"
        );
    }
}

/// The finalized head opened right after finality, before its drain, reads its main and child
/// nodes from its tries. After drain the captured State still reads them and a new State reads
/// the committed base.
#[test]
fn finalized_head_reads_its_tries_before_the_drain() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let child = ChildInfo::new_default(b"head");
    let (header, _) = import_child(
        &store,
        &chain.headers[0],
        rows(15, 32),
        &child,
        rows(16, 32),
        NewBlockState::Best,
    );
    let expected = {
        let state = opened(&store, &header);
        read(&state, &child)
    };
    crate::store::backend::tests::finalize(&store, &[&header], chain.justify(&header), Vec::new())
        .unwrap();
    assert!(store.core.published.load().published.drained() < header.number);
    let head = store.state().unwrap().uncached();
    assert_eq!(read(&head, &child), expected);
    crate::store::tests::drain(&store);
    assert_eq!(store.core.published.load().published.drained(), header.number);
    assert_eq!(read(&head, &child), expected);
    assert_eq!(read(&store.state().unwrap().uncached(), &child), expected);
}

/// Main and child read proofs of a held and of a pinned displaced root, paused across finality
/// and the drain, verify against the header they were opened at.
#[test]
fn read_proof_survives_base_advance() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let child = ChildInfo::new_default(b"proof");
    let genesis = chain.headers[0].clone();
    let (held, _) =
        import_child(&store, &genesis, rows(17, 24), &child, rows(18, 24), NewBlockState::Best);
    let (displaced, _) =
        import_child(&store, &genesis, rows(19, 24), &child, rows(20, 24), NewBlockState::Normal);
    Backend::pin_block(&*store, displaced.hash()).unwrap();
    let mut paused = Vec::new();
    for (header, tag) in [(&held, 17), (&displaced, 19)] {
        paused.push((header.state_root, tag, opened(&store, header)));
    }
    crate::store::backend::tests::finalize(&store, &[&held], chain.justify(&held), Vec::new())
        .unwrap();
    crate::store::tests::drain(&store);
    assert_eq!(store.core.published.load().published.drained(), held.number);
    for (root, tag, state) in paused {
        let trie = state.as_trie_backend();
        let main = tagged_keys(tag);
        let proof = sp_state_machine::prove_read_on_trie_backend(trie, &main).unwrap();
        assert_proved(
            &main,
            &sp_state_machine::read_proof_check::<BlakeTwo256, _>(root, proof, &main).unwrap(),
        );
        let rows = tagged_keys(tag + 1);
        let child_proof =
            sp_state_machine::prove_child_read_on_trie_backend(trie, &child, &rows).unwrap();
        assert_proved(
            &rows,
            &sp_state_machine::read_child_proof_check::<BlakeTwo256, _>(
                root,
                child_proof,
                &child,
                &rows,
            )
            .unwrap(),
        );
    }
    Backend::unpin_block(&*store, displaced.hash());
}

/// The 24 keys `rows` writes under `tag`.
fn tagged_keys(tag: u8) -> Vec<Vec<u8>> {
    (0..24).map(|index| vec![tag, index]).collect()
}

/// Asserts that `checked` holds each of `keys` with the value `rows` writes.
fn assert_proved(keys: &[Vec<u8>], checked: &std::collections::HashMap<Vec<u8>, Option<Vec<u8>>>) {
    for key in keys {
        let value = match checked.get(key) {
            Some(value) => value.clone(),
            None => None,
        };
        assert_eq!(value, Some(vec![key[0] ^ key[1]; 40]));
    }
}

/// A removal leaves its block's tries with every handle: a reader that captured the tree before a
/// leaf's removal and the publication after it reads the leaf's whole trie from its own chain,
/// with the node cache holding nothing. Once no handle holds the leaf, its handle drops.
#[test]
fn removal_leaves_its_tries_with_its_readers() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let child = ChildInfo::new_default(b"removed");
    let genesis = chain.headers[0].clone();
    let (best, _) =
        import_child(&store, &genesis, rows(21, 16), &child, rows(22, 16), NewBlockState::Best);
    let (leaf, _) =
        import_child(&store, &genesis, rows(23, 24), &child, rows(24, 24), NewBlockState::Normal);
    let expected = {
        let state = opened(&store, &leaf);
        read(&state, &child)
    };
    let captured = crate::store::backend::held_chain(&store.tree.read(), &leaf.hash());
    let removed =
        crate::store::tests::handle(&store, &crate::block::tests::key(&leaf)).unwrap().stored();
    Backend::remove_leaf_block(&*store, leaf.hash()).unwrap();
    assert!(matches!(
        Backend::state_at(&*store, leaf.hash(), TrieCacheContext::Untrusted).unwrap_err(),
        sp_blockchain::Error::UnknownBlock(_)
    ));
    let published = store.core.published.load_full();
    let held: Vec<_> = captured.iter().map(|block| &*block.state.as_ref().unwrap().0).collect();
    let lease = store.core.lease(published.published.committed.unwrap().number());
    let state = crate::state::tests::above(
        store.head_state(&published, crate::store::Hold::Read(lease)).unwrap(),
        &held,
    )
    .unwrap()
    .uncached();
    assert_eq!(read(&state, &child), expected);
    drop(state);
    crate::store::backend::tests::finalize(&store, &[&best], chain.justify(&best), Vec::new())
        .unwrap();
    crate::store::tests::drain(&store);
    drop(captured);
    assert!(removed.upgrade().is_none(), "the removed leaf's handle drops with its last reader");
}

/// A State held on a fork outlives the fork's displacement, the drain past its parent and the
/// fork's final unpin: with the node cache holding nothing, it reads every value and every node
/// of its main and child tries from its own chain, which keeps the retired blocks' payloads and
/// tries. Once it drops, so do the retired blocks' handles.

#[test]
fn fork_state_outlives_discard_and_unpin() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let child = ChildInfo::new_default(b"outlives");
    let genesis = chain.headers[0].clone();
    let (canonical, _) =
        import_child(&store, &genesis, rows(29, 16), &child, rows(30, 16), NewBlockState::Best);
    let (parent, _) =
        import_child(&store, &genesis, rows(31, 24), &child, rows(32, 24), NewBlockState::Normal);
    let (tip, _) =
        import_child(&store, &parent, rows(33, 24), &child, rows(34, 24), NewBlockState::Normal);
    Backend::pin_block(&*store, tip.hash()).unwrap();
    let state = opened(&store, &tip);
    let retired = [&parent, &tip].map(|header| {
        crate::store::tests::handle(&store, &crate::block::tests::key(header)).unwrap().stored()
    });
    let expected = read(&state, &child);
    assert_eq!(rows_in(&expected.0, 33), rows(33, 24));
    crate::store::backend::tests::finalize(
        &store,
        &[&canonical],
        chain.justify(&canonical),
        Vec::new(),
    )
    .unwrap();
    crate::store::tests::drain(&store);
    assert_eq!(store.core.published.load().published.drained(), canonical.number);
    Backend::unpin_block(&*store, tip.hash());
    assert!(matches!(
        Backend::state_at(&*store, tip.hash(), TrieCacheContext::Untrusted).unwrap_err(),
        sp_blockchain::Error::UnknownBlock(_)
    ));
    assert_eq!(read(&state, &child), expected);
    for (tag, count) in [(31, 24), (33, 24)] {
        for (key, value) in rows(tag, count) {
            assert_eq!(state.storage(&key).unwrap(), value);
            assert_eq!(
                state.child_storage(&child, &[tag + 1, key[1]]).unwrap(),
                Some(vec![(tag + 1) ^ key[1]; 40])
            );
        }
    }
    assert_eq!(state.storage(&[29, 0]).unwrap(), None);
    assert!(retired.iter().all(|stored| stored.upgrade().is_some()), "the State keeps its chain");
    drop(state);
    assert!(retired.iter().all(|stored| stored.upgrade().is_none()), "freed with the State");
}

const ANSWER: core::time::Duration = core::time::Duration::from_secs(30);

/// A held State reads every node of its root across its blocks' release: with the writer paused
/// after taking a payload and with the reader paused
/// before lookup while the whole release and drain run.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test owns the draining writer and the reader it interleaves"
)]
fn node_reads_follow_a_release_at_each_step() {
    for (paused, writer_paused) in [(OverlayEvent::Taken, true), (OverlayEvent::Classified, false)]
    {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let child = ChildInfo::new_default(b"handoff");
        let genesis = chain.headers[0].clone();
        let (first, _) =
            import_child(&store, &genesis, rows(24, 32), &child, rows(25, 32), NewBlockState::Best);
        let (second, _) =
            import_child(&store, &first, rows(26, 32), &child, rows(27, 32), NewBlockState::Best);
        let state = opened(&store, &second);
        let expected = read(&state, &child);
        crate::store::backend::tests::finalize(
            &store,
            &[&first, &second],
            chain.justify(&second),
            Vec::new(),
        )
        .unwrap();
        let (reached, reaching) = std::sync::mpsc::sync_channel(1);
        let (resume, resumed) = std::sync::mpsc::sync_channel::<()>(1);
        let resumed = parking_lot::Mutex::new(resumed);
        #[expect(
            clippy::disallowed_types,
            reason = "the hook runs on the writer's thread and counts the points it reaches"
        )]
        let seen = core::sync::atomic::AtomicUsize::new(0);
        store.core.held.set_points(Some(std::sync::Arc::new(move |at| {
            // reason: the count is a statistic of this test; no other memory is published through it.
            if at == paused && seen.fetch_add(1, core::sync::atomic::Ordering::Relaxed) == 0 {
                reached.send(()).unwrap();
                resumed.lock().recv().unwrap();
            }
        })));
        let answer = std::thread::scope(|scope| {
            if writer_paused {
                let writer = scope.spawn(|| drain_through(&store, second.number));
                reaching.recv_timeout(ANSWER).unwrap();
                let answer = read(&state, &child);
                resume.send(()).unwrap();
                writer.join().unwrap();
                answer
            } else {
                let reader = scope.spawn(|| read(&state, &child));
                reaching.recv_timeout(ANSWER).unwrap();
                drain_through(&store, second.number);
                resume.send(()).unwrap();
                reader.join().unwrap()
            }
        });
        assert_eq!(answer, expected, "{paused:?}");
        assert_eq!(read(&state, &child), expected, "{paused:?}");
    }
}

/// Drains every generation at or below `block`.
fn drain_through(store: &Store, block: u32) {
    // Bound: each pass drains the oldest pending generation until it covers block.
    while store.core.published.load().published.drained() < block {
        crate::store::tests::drain(store);
    }
}

/// One old held State keeps reading every node of its root while many later blocks are
/// finalized, drained and released; those later blocks, which it does not hold, are freed with
/// their last handles.

#[test]
fn old_reader_keeps_its_tries_and_frees_the_others() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let child = ChildInfo::new_default(b"old");
    let genesis = chain.headers[0].clone();
    let (held, _) =
        import_child(&store, &genesis, rows(28, 32), &child, rows(29, 32), NewBlockState::Best);
    let state = opened(&store, &held);
    let expected = read(&state, &child);
    let mut parent = held.clone();
    let mut later = Vec::new();
    for round in 0..8_u8 {
        let (header, _) = import_child(
            &store,
            &parent,
            rows(30 + round, 16),
            &child,
            rows(40 + round, 16),
            NewBlockState::Best,
        );
        let handle =
            crate::store::tests::handle(&store, &crate::block::tests::key(&header)).unwrap();
        later.push(handle.stored());
        drop(handle);
        let route = match round {
            0 => vec![&held, &header],
            _ => vec![&header],
        };
        crate::store::backend::tests::finalize(&store, &route, chain.justify(&header), Vec::new())
            .unwrap();
        crate::store::tests::drain(&store);
        assert_eq!(store.core.published.load().published.drained(), header.number);
        assert_eq!(read(&state, &child), expected, "after round {round}");
        parent = header;
    }
    assert!(!later.is_empty());
    assert!(later.iter().all(|stored| stored.upgrade().is_none()), "the later blocks are freed");
    assert_eq!(read(&state, &child), expected);
}

/// Open removes the scratch a crashed process left in `pending`.
#[test]
fn open_removes_scratch_files() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    drop(chain.open(directory.path(), None));
    let scratch = directory.path().join("pending");
    std::fs::create_dir_all(&scratch).unwrap();
    let file =
        std::fs::File::options().write(true).create(true).truncate(true).open(scratch.join("7"));
    file.unwrap().write_all(b"left by a crash").unwrap();
    let _store_guard = crate::store::backend::tests::reopen(&chain, &directory);
    assert!(!scratch.exists());
}

/// A leaf removal ends the store's progress with its failed commit, as a block commit does; a
/// removal refused for a block that is not a leaf ends nothing.
#[test]
fn failed_leaf_removal_commit_ends_store_progress_with_its_error() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let child = ChildInfo::new_default(b"removed");
    let genesis = chain.headers[0].clone();
    let (best, _) =
        import_child(&store, &genesis, rows(21, 16), &child, rows(22, 16), NewBlockState::Best);
    let (leaf, _) =
        import_child(&store, &genesis, rows(23, 24), &child, rows(24, 24), NewBlockState::Normal);
    let _ = import_child(&store, &best, rows(25, 8), &child, rows(26, 8), NewBlockState::Best);
    let (store, io, _, _) = crate::store::tests::with_backend(store);
    crate::store::tests::refuse_writes(&io);
    assert!(Backend::remove_leaf_block(&*store, best.hash()).is_err());
    assert!(store.ended().is_none(), "a refused removal commits nothing");
    let error = Backend::remove_leaf_block(&*store, leaf.hash()).unwrap_err();
    crate::store::tests::ended_with(&store, &error);
}
