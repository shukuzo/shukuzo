//! Held node bytes live in memory, in the journals that inserted them, each owned by its block's
//! handles: the store's held index while the block is indexed, and every reader's chain.

use crate::Store;
use crate::changes::NodeRow;
use crate::state::{BlockTrie, FlatStorage, OverlayEvent};
use crate::store::backend::tests::{Signed, update_storage};
use redb::{ReadableDatabase as _, TableHandle as _};
use sc_client_api::backend::{Backend, BlockImportOperation as _, NewBlockState, TrieCacheContext};
use shukuzo_core::block::Header;
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::backend::AsTrieBackend as _;
use sp_state_machine::{Backend as _, IterArgs, StorageCollection};
use sp_storage::{ChildInfo, StateVersion};
use sp_trie::LayoutV1;
use std::collections::BTreeMap;

type Pairs = Vec<(Vec<u8>, Vec<u8>)>;

#[test]
fn persisted_branches_read_no_flat_rows() {
    let child = ChildInfo::new_default(b"persisted");
    let chain =
        Signed::bootstrapped(vec![(None, rows(7, 128)), (Some(child.clone()), rows(8, 128))]);
    let directory = shukuzo_test_utils::directory::scratch();
    drop(chain.open_within(directory.path(), 0));
    let store = crate::store::backend::tests::reopen_within(&chain, &directory, 0);
    let state = opened(&store, &chain.headers[0]);
    let child_root = state.storage(&child.prefixed_storage_key()).unwrap().unwrap();
    let child_root = H256::from_slice(&child_root);
    let published = store.core.published.load_full();
    let branches = published.published.view.branches().unwrap();
    for (hash, prefix) in [(*state.root(), &[][..]), (child_root, child.keyspace())] {
        let key = sp_trie::prefixed_key::<BlakeTwo256>(&hash, (prefix, None));
        let branch_before = store.core.state_writes.database_reads.get();
        let expected = Vec::from(branches.get(key.as_slice()).unwrap().unwrap().value().1);
        let branch_bytes = store.core.state_writes.database_reads.get() - branch_before;
        assert!(branch_bytes > 0, "uncached branch reads reach the database");
        let flat_before = store.core.state_writes.database_reads.get();
        drop(published.state().unwrap().get(prefix).unwrap());
        assert!(
            store.core.state_writes.database_reads.get() > flat_before,
            "uncached exact flat gets reach the database"
        );
        crate::state::kept::tests::FLAT_PROBES.set((0, 0));
        let trie_before = store.core.state_writes.database_reads.get();
        let actual = sp_state_machine::TrieBackendStorage::get(
            state.as_trie_backend().backend_storage(),
            &hash,
            (prefix, None),
        )
        .unwrap();
        let actual_bytes = store.core.state_writes.database_reads.get() - trie_before;
        assert_eq!(actual.as_deref(), Some(expected.as_slice()));
        assert_eq!(crate::state::kept::tests::FLAT_PROBES.get(), (0, 0));
        assert_eq!(actual_bytes, branch_bytes, "only the branch is read");
    }
}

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
        digest: sp_runtime::generic::Digest::default(),
    };
    let mut operation = store.begin_operation()?;
    store.begin_state_operation(&mut operation, header.parent_hash)?;
    update_storage(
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
fn opened(store: &Store, header: &Header) -> BlockTrie<FlatStorage> {
    Backend::state_at(store, header.hash(), TrieCacheContext::Untrusted).unwrap().uncached()
}

/// Every main and child pair of `state`'s tries, iterated through the SDK trie, so each node is
/// read from the store.
fn read(state: &BlockTrie<FlatStorage>, child: &ChildInfo) -> (Pairs, Pairs) {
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

/// How many nodes the store's held index holds.
fn indexed(store: &Store) -> usize {
    store.core.held.nodes()
}

/// A held block's node bytes are in its journal from its import on, each under its SDK prefixed
/// key with the bytes the SDK's trie update inserted, and no table holds them; a held State reads
/// its whole trie before and after reopening, when open derives the journal again.
#[test]
fn held_node_bytes_are_in_memory() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let child = ChildInfo::new_default(b"held");
    let (header, mut transaction) = import_child(
        &store,
        &chain.headers[0],
        rows(1, 48),
        &child,
        rows(2, 48),
        NewBlockState::Best,
    );
    transaction.purge();
    let inserted: BTreeMap<_, _> = transaction
        .drain()
        .into_iter()
        .filter(|(_, (node, count))| *count > 0_i32 && !node.is_empty())
        .map(|(key, (node, _))| (key, node))
        .collect();
    assert!(inserted.len() > 4);
    let (main, children) = read_at(&store, &header, &child);
    assert_eq!(rows_in(&main, 1), rows(1, 48));
    assert_eq!(rows_in(&children, 2), rows(2, 48));
    assert_eq!(children.len(), 48);
    check_journal(&store, &header, &child, &inserted, &main, &children);
    drop(store);
    let reopened = super::reopen(&chain, &directory);
    check_journal(&reopened, &header, &child, &inserted, &main, &children);
}

/// Asserts that no table holds a journal, that the journal of `header`'s block holds the
/// `inserted` nodes, and that its State reads `main` and `children`.
fn check_journal(
    store: &Store,
    header: &Header,
    child: &ChildInfo,
    inserted: &BTreeMap<Vec<u8>, Vec<u8>>,
    main: &Pairs,
    children: &Pairs,
) {
    let transaction = store.core.db.begin_read().unwrap();
    assert!(
        !transaction
            .list_tables()
            .unwrap()
            .any(|table| ["nodes", "journal"].contains(&table.name())),
        "no table holds a journal"
    );
    drop(transaction);
    for (key, node) in inserted {
        assert_eq!(
            crate::store::tests::journal_node(store, key).as_ref(),
            Some(node),
            "the block's node {key:?} is in its journal"
        );
    }
    let state = opened(store, header);
    let (read_main, read_children) = read(&state, child);
    assert_eq!((&read_main, &read_children), (main, children));
}

/// Owner counts follow the journals across sibling forks, a node two blocks insert, a revert and
/// finality's displacement, and survive reopening; after the drain past every block, the held
/// index keeps no node.
#[test]
fn survive_reopen_and_forks() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let child = ChildInfo::new_default(b"forks");
    let genesis = chain.headers[0].clone();
    // Two siblings write the same rows, so both journals insert the same nodes.
    let (first, _) =
        import_child(&store, &genesis, rows(3, 24), &child, rows(4, 24), NewBlockState::Best);
    let mut same = rows(3, 24);
    same.push((vec![9], Some(vec![9; 40])));
    let (sibling, _) =
        import_child(&store, &genesis, same, &child, rows(4, 24), NewBlockState::Normal);
    let (reverted, _) =
        import_child(&store, &first, rows(5, 24), &child, rows(6, 24), NewBlockState::Best);
    let sibling_journal =
        crate::store::tests::journal(&store, &crate::block::tests::key(&sibling)).unwrap();
    let shared = crate::store::tests::journal(&store, &crate::block::tests::key(&first))
        .unwrap()
        .nodes()
        .filter(|node| sibling_journal.nodes().any(|other| other.key() == node.key()))
        .count();
    assert!(shared > 0, "the siblings' journals share nodes");
    let reverted_pairs = read_at(&store, &reverted, &child);
    assert_eq!(Backend::revert(&*store, 1, false).unwrap().0, 1);
    assert!(matches!(
        Backend::state_at(&*store, reverted.hash(), TrieCacheContext::Untrusted).unwrap_err(),
        sp_blockchain::Error::UnknownBlock(_)
    ));
    let sibling_pairs = read_at(&store, &sibling, &child);
    drop(store);
    let reopened = super::reopen(&chain, &directory);
    assert_eq!(read_at(&reopened, &sibling, &child), sibling_pairs);
    let (second, _) =
        import_child(&reopened, &first, rows(5, 24), &child, rows(6, 24), NewBlockState::Best);
    assert_eq!(second.hash(), reverted.hash());
    assert_eq!(read_at(&reopened, &second, &child), reverted_pairs);
    super::finalize(&reopened, &[&first, &second], chain.justify(&second), Vec::new()).unwrap();
    assert!(matches!(
        Backend::state_at(&*reopened, sibling.hash(), TrieCacheContext::Untrusted).unwrap_err(),
        sp_blockchain::Error::UnknownBlock(_)
    ));
    assert_eq!(read_at(&reopened, &second, &child), reverted_pairs);
    crate::store::tests::drain(&reopened);
    assert_eq!(reopened.core.published.load().published.drained, second.number);
    assert_eq!(indexed(&reopened), 0);
    assert_eq!(read_at(&reopened, &second, &child), reverted_pairs);
}

/// A State opened after its sibling's finality on a pinned displaced block reads the block's
/// and its displaced parent's main and child nodes from their journals, before and after the
/// drain past their common parent; once unpinned, their journals drop with their last handles.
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
    super::finalize(&store, &[&canonical], chain.justify(&canonical), Vec::new()).unwrap();
    assert_eq!(read_both(&store, [&parent, &tip], &child), expected);
    crate::store::tests::drain(&store);
    assert_eq!(store.core.published.load().published.drained, canonical.number);
    assert_eq!(read_both(&store, [&parent, &tip], &child), expected);
    Backend::unpin_block(&*store, tip.hash());
    assert!(matches!(
        Backend::state_at(&*store, tip.hash(), TrieCacheContext::Untrusted).unwrap_err(),
        sp_blockchain::Error::UnknownBlock(_)
    ));
    let (next, _) =
        import_child(&store, &canonical, rows(13, 4), &child, rows(14, 4), NewBlockState::Best);
    super::finalize(&store, &[&next], chain.justify(&next), Vec::new()).unwrap();
    crate::store::tests::drain(&store);
    assert_eq!(indexed(&store), 0);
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
    super::finalize(&store, &[&canonical], chain.justify(&canonical), Vec::new()).unwrap();
    let keys: Vec<Vec<u8>> = rows(9, 24)
        .into_iter()
        .chain(rows(7, 16))
        .map(|(key, _)| key)
        .chain([Vec::from(b"absent")])
        .collect();
    assert_values_match_state(&store, &displaced, &keys);
    crate::store::tests::drain(&store);
    assert_eq!(store.core.published.load().published.drained, canonical.number);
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
/// nodes from its journal. After drain the captured State retains that journal and a new State
/// reads the committed base.
#[test]
fn finalized_head_reads_its_journal_before_the_drain() {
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
    super::finalize(&store, &[&header], chain.justify(&header), Vec::new()).unwrap();
    assert!(store.core.published.load().published.drained < header.number);
    let head = store.state().unwrap().uncached();
    assert_eq!(read(&head, &child), expected);
    let selected = indexed(&store);
    assert!(selected > 0);
    crate::store::tests::drain(&store);
    assert_eq!(store.core.published.load().published.drained, header.number);
    assert_eq!(indexed(&store), selected, "the capture keeps its journal indexed");
    assert_eq!(read(&head, &child), expected);
    assert_eq!(read(&store.state().unwrap().uncached(), &child), expected);
    drop(head);
    assert_eq!(indexed(&store), 0, "the last capture releases its lookup entries");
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
    super::finalize(&store, &[&held], chain.justify(&held), Vec::new()).unwrap();
    crate::store::tests::drain(&store);
    assert_eq!(store.core.published.load().published.drained, held.number);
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
        assert_eq!(checked.get(key).cloned().flatten(), Some(vec![key[0] ^ key[1]; 40]));
    }
}

/// A removal leaves its block's journal with every handle: a reader that captured the tree
/// before a leaf's removal and the publication after it reads the leaf's whole trie from its own
/// chain, with the node cache holding nothing. Once no handle holds the leaf, its journal drops.
#[test]
fn removal_leaves_its_journal_with_its_readers() {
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
    let captured = super::super::held_chain(&store.tree.read(), &leaf.hash());
    Backend::remove_leaf_block(&*store, leaf.hash()).unwrap();
    assert!(matches!(
        Backend::state_at(&*store, leaf.hash(), TrieCacheContext::Untrusted).unwrap_err(),
        sp_blockchain::Error::UnknownBlock(_)
    ));
    let published = store.core.published.load_full();
    let held: Vec<_> = captured.iter().map(|block| &*block.state.as_ref().unwrap().0).collect();
    let lease = store.core.lease(published.published.finalized.unwrap().0);
    let state = store
        .head_state(&published, crate::store::Hold::Read(lease))
        .unwrap()
        .above(&held)
        .unwrap()
        .uncached();
    assert_eq!(read(&state, &child), expected);
    drop(state);
    super::finalize(&store, &[&best], chain.justify(&best), Vec::new()).unwrap();
    crate::store::tests::drain(&store);
    drop(captured);
    assert_eq!(indexed(&store), 0);
}

/// A held State's tries read the nodes its chain inserted only from the journals of live held
/// blocks: with a node missing from a displaced block's journal, whose last other handle has
/// dropped, and the drain past the fork's canonical parent making that parent's state
/// historical, reading the node is the SDK's missing-node error for the main trie and for a
/// child trie, never a reconstruction.
#[test]
fn missing_journal_node_is_refused_above_a_historical_base() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let child = ChildInfo::new_default(b"missing");
    let genesis = chain.headers[0].clone();
    let (canonical, _) =
        import_child(&store, &genesis, rows(25, 16), &child, rows(26, 16), NewBlockState::Best);
    let (fork, _) =
        import_child(&store, &genesis, rows(27, 24), &child, rows(28, 24), NewBlockState::Normal);
    Backend::pin_block(&*store, fork.hash()).unwrap();
    super::finalize(&store, &[&canonical], chain.justify(&canonical), Vec::new()).unwrap();
    crate::store::tests::drain(&store);
    assert!(store.core.published.load().published.drained > genesis.number);
    let child_root = {
        let state = opened(&store, &fork);
        assert_eq!(read(&state, &child).1.len(), 24);
        H256::from_slice(&state.storage(&child.prefixed_storage_key()).unwrap().unwrap())
    };
    let held = {
        let tree = store.tree.read();
        let (held, _) = tree.get(&fork.hash()).unwrap().state.clone().unwrap();
        held
    };
    let child_node = sp_trie::prefixed_key::<BlakeTwo256>(&child_root, (child.keyspace(), None));
    let root = sp_trie::prefixed_key::<BlakeTwo256>(&fork.state_root, hash_db::EMPTY_PREFIX);
    let child_missing = without(&store, &held, core::slice::from_ref(&child_node));
    let both_missing = without(&store, &held, &[child_node, root]);
    drop(held);
    Backend::unpin_block(&*store, fork.hash());
    let state = above(&store, &genesis, &child_missing);
    assert_eq!(
        state.as_trie_backend().child_storage(&child, &[28, 0]),
        Err(format!(
            "Trie lookup error: {}",
            sp_trie::TrieError::<LayoutV1<BlakeTwo256>>::InvalidStateRoot(child_root)
        ))
    );
    assert_eq!(state.as_trie_backend().storage(&[27, 0]), Ok(Some(vec![27; 40])));
    drop((state, child_missing));
    assert_eq!(
        above(&store, &genesis, &both_missing).as_trie_backend().storage(&[27, 0]),
        Err(format!(
            "Trie lookup error: {}",
            sp_trie::TrieError::<LayoutV1<BlakeTwo256>>::InvalidStateRoot(fork.state_root)
        ))
    );
}

/// The state of `block` over its historical parent, `genesis`.
fn above(
    store: &Store,
    genesis: &Header,
    block: &crate::unfinalized::Materialized,
) -> BlockTrie<FlatStorage> {
    Backend::state_at(store, genesis.hash(), TrieCacheContext::Untrusted)
        .unwrap()
        .above(&[block])
        .unwrap()
        .uncached()
}

/// The fork's held block with `missing` taken out of its journal.
fn without(
    store: &Store,
    held: &crate::unfinalized::Materialized,
    missing: &[Vec<u8>],
) -> crate::unfinalized::Materialized {
    let full = held.overlay.journal().unwrap();
    let mut nodes = Vec::new();
    for node in full.nodes() {
        if missing.iter().any(|key| key.as_slice() == node.key()) {
            continue;
        }
        let (count, branch) = full.counts(&node);
        nodes.push(NodeRow { key: Vec::from(node.key()), node: node.node(), count, branch });
    }
    let journal = crate::changes::Journal::new(
        nodes,
        full.references().map(|(key, count, branch)| (Vec::from(key), (count, branch))).collect(),
    )
    .unwrap();
    let overlay = crate::state::BlockOverlay::new(
        std::sync::Arc::clone(&store.core.held),
        std::sync::Arc::clone(&held.changes),
        journal,
    )
    .unwrap();
    overlay.retire();
    crate::unfinalized::Materialized {
        before_ethereum: held.before_ethereum,
        header: held.header.clone(),
        hash: held.hash,
        overlay,
        changes: std::sync::Arc::clone(&held.changes),
        code: held.code,
    }
}

/// A State held on a fork outlives the fork's displacement, the drain past its parent and the
/// fork's final unpin: with the node cache holding nothing, it reads every value and every node
/// of its main and child tries from its own chain, which keeps the retired blocks' payloads and
/// journals. Once it drops, the held index keeps none of their nodes. With every journal
/// spilled, the State reads each node from scratch.
#[test]
fn fork_state_outlives_discard_and_unpin() {
    fork_state_outlives_discard_and_unpin_at(u64::MAX);
    fork_state_outlives_discard_and_unpin_at(0);
}

fn fork_state_outlives_discard_and_unpin_at(capacity: u64) {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    store.core.held.limit(capacity);
    let child = ChildInfo::new_default(b"outlives");
    let genesis = chain.headers[0].clone();
    let (canonical, _) =
        import_child(&store, &genesis, rows(29, 16), &child, rows(30, 16), NewBlockState::Best);
    let (parent, _) =
        import_child(&store, &genesis, rows(31, 24), &child, rows(32, 24), NewBlockState::Normal);
    let (tip, _) =
        import_child(&store, &parent, rows(33, 24), &child, rows(34, 24), NewBlockState::Normal);
    Backend::pin_block(&*store, tip.hash()).unwrap();
    assert_eq!(
        crate::store::tests::handle(&store, &crate::block::tests::key(&tip)).unwrap().spilled(),
        capacity == 0
    );
    assert_eq!(store.core.held.in_memory(), if capacity == 0 { 0 } else { 3 });
    let state = opened(&store, &tip);
    let mut selected = 0_usize;
    for header in [&parent, &tip] {
        let count = crate::store::tests::journal(&store, &crate::block::tests::key(header))
            .unwrap()
            .node_count();
        selected += usize::try_from(count).unwrap();
    }
    assert!(selected > 0);
    let expected = read(&state, &child);
    assert_eq!(rows_in(&expected.0, 33), rows(33, 24));
    super::finalize(&store, &[&canonical], chain.justify(&canonical), Vec::new()).unwrap();
    crate::store::tests::drain(&store);
    assert_eq!(store.core.published.load().published.drained, canonical.number);
    Backend::unpin_block(&*store, tip.hash());
    assert!(matches!(
        Backend::state_at(&*store, tip.hash(), TrieCacheContext::Untrusted).unwrap_err(),
        sp_blockchain::Error::UnknownBlock(_)
    ));
    assert_eq!(indexed(&store), selected, "only the captured fork stays indexed");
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
    drop(state);
    assert_eq!(indexed(&store), 0);
}

/// No table holds a journal: a held block's and a finalized block's journals live in memory,
/// before and after the drain and after reopening.
#[test]
fn no_table_holds_a_journal() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let child = ChildInfo::new_default(b"tables");
    let genesis = chain.headers[0].clone();
    let (first, _) =
        import_child(&store, &genesis, rows(35, 16), &child, rows(36, 16), NewBlockState::Best);
    let (second, _) =
        import_child(&store, &first, rows(37, 16), &child, rows(38, 16), NewBlockState::Best);
    assert_eq!(journal_tables(&store), Vec::<String>::new());
    super::finalize(&store, &[&first], chain.justify(&first), Vec::new()).unwrap();
    assert_eq!(journal_tables(&store), Vec::<String>::new());
    drop(store);
    let reopened = super::reopen(&chain, &directory);
    assert_eq!(journal_tables(&reopened), Vec::<String>::new());
    crate::store::tests::drain(&reopened);
    assert_eq!(journal_tables(&reopened), Vec::<String>::new());
    let state = opened(&reopened, &second);
    assert_eq!(rows_in(&read(&state, &child).1, 38), rows(38, 16));
}

/// The names of the tables in `store`'s database that hold a journal.
fn journal_tables(store: &Store) -> Vec<String> {
    let transaction = store.core.db.begin_read().unwrap();
    let mut tables = Vec::new();
    for table in transaction.list_tables().unwrap() {
        let name = table.name();
        if name == "nodes" || name == "journal" {
            tables.push(String::from(name));
        }
    }
    tables
}

/// The journal each block's import built equals the one open derives from its changes row,
/// node bytes, signed counts, branch deltas and references alike: finalized blocks above the
/// drained state, held blocks and a held fork, with child tries, deletions, unchanged writes
/// and inline and hashed values. An open that derives more journals than it keeps in memory
/// spills them into `pending`, which it emptied first, and serves the same journals and states
/// from scratch.
#[test]
fn built_journals_equal_derived_journals() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let child = ChildInfo::new_default(b"derived");
    let genesis = chain.headers[0].clone();
    let mut mixed = rows(17, 24);
    mixed.extend((0..8_u8).map(|index| (vec![18, index], Some(vec![index; 4]))));
    let (first, _) =
        import_child(&store, &genesis, mixed, &child, rows(19, 24), NewBlockState::Best);
    let mut changed: StorageCollection = (0..8_u8).map(|index| (vec![17, index], None)).collect();
    changed.extend((8..16_u8).map(|index| (vec![17, index], Some(vec![0x11 ^ index; 40]))));
    changed.extend((0..4_u8).map(|index| (vec![18, index], Some(vec![index; 4]))));
    changed.extend(rows(20, 12));
    let (second, _) = import_child(
        &store,
        &first,
        changed,
        &child,
        vec![(vec![19, 0], None)],
        NewBlockState::Best,
    );
    let (third, _) =
        import_child(&store, &second, rows(21, 16), &child, rows(22, 16), NewBlockState::Best);
    let (fork, _) =
        import_child(&store, &second, rows(23, 16), &child, rows(22, 16), NewBlockState::Normal);
    super::finalize(&store, &[&first, &second], chain.justify(&second), Vec::new()).unwrap();
    assert!(store.core.published.load().published.drained < first.number);
    let headers = [&first, &second, &third, &fork];
    let built = journals(&store, &headers);
    assert!(built.iter().all(|journal| journal.node_count() > 0));
    drop(store);
    let reopened = super::reopen(&chain, &directory);
    assert_eq!(journals(&reopened, &headers), built);
    let expected = read(&opened(&reopened, &third), &child);
    drop(reopened);
    // With no cache budget, open spills every journal it derives.
    let spilled = super::reopen_within(&chain, &directory, 0);
    assert_eq!(spilled.core.held.in_memory(), 0);
    assert_eq!(spilled.spilled_journals(), 4);
    assert_eq!(std::fs::read_dir(directory.path().join("pending")).unwrap().count(), 4);
    assert_eq!(journals(&spilled, &headers), built);
    assert_eq!(read(&opened(&spilled, &third), &child), expected);
}

/// The journal in memory of each of `headers`' blocks.
fn journals(store: &Store, headers: &[&Header; 4]) -> [crate::changes::Journal; 4] {
    (*headers).map(|header| {
        crate::store::tests::journal(store, &crate::block::tests::key(header))
            .expect("a journal in memory")
    })
}

/// A held State reads every node of its root across its blocks' release: with the writer paused
/// after taking a payload, with the writer paused after retirement, and with the reader paused
/// before lookup while the whole release and drain run.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test owns the draining writer and the reader it interleaves"
)]
fn node_reads_follow_a_release_at_each_step() {
    const ANSWER: core::time::Duration = core::time::Duration::from_secs(30);
    for (paused, writer_paused, capacity) in [
        (OverlayEvent::Taken, true, u64::MAX),
        (OverlayEvent::Retired, true, u64::MAX),
        (OverlayEvent::Classified, false, u64::MAX),
        (OverlayEvent::Taken, true, 0),
        (OverlayEvent::Retired, true, 0),
        (OverlayEvent::Classified, false, 0),
    ] {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        store.core.held.limit(capacity);
        let child = ChildInfo::new_default(b"handoff");
        let genesis = chain.headers[0].clone();
        let (first, _) =
            import_child(&store, &genesis, rows(24, 32), &child, rows(25, 32), NewBlockState::Best);
        let (second, _) =
            import_child(&store, &first, rows(26, 32), &child, rows(27, 32), NewBlockState::Best);
        let state = opened(&store, &second);
        let expected = read(&state, &child);
        let selected = indexed(&store);
        super::finalize(&store, &[&first, &second], chain.justify(&second), Vec::new()).unwrap();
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
                let retained = indexed(&store);
                resume.send(()).unwrap();
                let answer = reader.join().unwrap();
                assert_eq!(retained, selected, "the paused capture retains its sources");
                answer
            }
        });
        assert_eq!(answer, expected, "{paused:?}");
        assert_eq!(read(&state, &child), expected, "{paused:?}");
    }
}

/// Drains every generation at or below `block`.
fn drain_through(store: &Store, block: u32) {
    while store.core.published.load().published.drained < block {
        crate::store::tests::drain(store);
    }
}

/// One old held State keeps reading every node of its root while many later blocks are
/// finalized, drained and released; the journals of those later blocks, which it does not hold,
/// are freed with their last handles.
#[test]
fn old_reader_keeps_its_journals_and_frees_the_others() {
    old_reader_keeps_its_journals_and_frees_the_others_at(u64::MAX);
    old_reader_keeps_its_journals_and_frees_the_others_at(0);
}

fn old_reader_keeps_its_journals_and_frees_the_others_at(capacity: u64) {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    store.core.held.limit(capacity);
    let child = ChildInfo::new_default(b"old");
    let genesis = chain.headers[0].clone();
    let (held, _) =
        import_child(&store, &genesis, rows(28, 32), &child, rows(29, 32), NewBlockState::Best);
    let state = opened(&store, &held);
    let expected = read(&state, &child);
    let selected = indexed(&store);
    assert!(selected > 0);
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
        super::finalize(&store, &route, chain.justify(&header), Vec::new()).unwrap();
        crate::store::tests::drain(&store);
        assert_eq!(store.core.published.load().published.drained, header.number);
        assert_eq!(read(&state, &child), expected, "after round {round}");
        parent = header;
    }
    assert!(!later.is_empty());
    assert!(
        later.iter().all(|stored| stored.upgrade().is_none()),
        "the later blocks' journals are freed"
    );
    assert_eq!(indexed(&store), selected, "later sources never enter the capture");
    assert_eq!(read(&state, &child), expected);
    drop(state);
    assert_eq!(indexed(&store), 0, "release returns to the no-reader control");
}

/// The first error a node read of the SDK gave.
#[derive(Debug)]
enum Refused {
    /// The read of a trie's pairs failed.
    Read,
}

/// Every pair of `state`'s main and child tries, or the first error a node read gave.
fn attempt(state: &BlockTrie<FlatStorage>, child: &ChildInfo) -> Result<(), Refused> {
    let trie = state.as_trie_backend();
    for child_info in [None, Some(child.clone())] {
        let mut arguments = IterArgs::default();
        arguments.child_info = child_info;
        let Ok(pairs) = trie.pairs(arguments) else { return Err(Refused::Read) };
        for pair in pairs {
            let Ok(_) = pair else { return Err(Refused::Read) };
        }
    }
    Ok(())
}

#[test]
fn a_held_node_read_refuses_a_linked_spilled_journal() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    store.core.held.limit(0);
    let child = ChildInfo::new_default(b"scratch");
    let (header, _) = import_child(
        &store,
        &chain.headers[0],
        rows(50, 32),
        &child,
        rows(51, 32),
        NewBlockState::Best,
    );
    let scratch = directory.path().join("pending");
    let mut files = std::fs::read_dir(scratch).unwrap();
    let named = files.next().unwrap().unwrap().path();
    assert!(files.next().is_none());
    let outside = shukuzo_test_utils::directory::scratch();
    let expected = read(&opened(&store, &header), &child);

    let (target, bytes) = crate::store::tests::link_outside(&named, outside.path());
    let state = opened(&store, &header);
    let trie = state.as_trie_backend();
    let refused = sp_state_machine::TrieBackendStorage::get(
        trie.backend_storage(),
        &header.state_root,
        hash_db::EMPTY_PREFIX,
    );
    assert!(
        matches!(&refused, Err(error) if error.contains(named.to_str().unwrap())),
        "{refused:?}"
    );
    crate::store::tests::restore_link(&named, &target, &bytes);
    assert_eq!(read(&opened(&store, &header), &child), expected);
}

/// A spilled journal's node reads check every byte they use: one changed byte in a record's
/// header, key or node gives the SDK's read error, and the restored byte reads again. A full read
/// refuses a byte appended to the file.
#[test]
fn changed_scratch_bytes_are_refused() {
    use std::os::unix::fs::FileExt as _;
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    store.core.held.limit(0);
    let child = ChildInfo::new_default(b"scratch");
    let genesis = chain.headers[0].clone();
    let (header, _) =
        import_child(&store, &genesis, rows(50, 32), &child, rows(51, 32), NewBlockState::Best);
    let handle = crate::store::tests::handle(&store, &crate::block::tests::key(&header)).unwrap();
    assert!(handle.spilled());
    let scratch = handle.scratch().unwrap();
    let state = opened(&store, &header);
    let expected = read(&state, &child);
    let journal = handle.journal().unwrap();
    let record = journal.nodes().find(|node| journal.counts(node).0 > 0_i32).unwrap();
    let start = u64::from(record.offset());
    let key = start + u64::try_from(crate::changes::NODE_HEADER).unwrap();
    let node = key + u64::try_from(record.key().len()).unwrap();
    let last = node + u64::try_from(record.node().len()).unwrap() - 1;
    let record_key = Vec::from(record.key());
    drop(journal);
    for at in [start, start + 2, key, node - 1, node, last] {
        let mut byte = [0];
        scratch.read_exact_at(&mut byte, at).unwrap();
        scratch.write_all_at(&[byte[0] ^ 0x5A], at).unwrap();
        let Err(_) = attempt(&opened(&store, &header), &child) else {
            panic!("byte {at}: a changed scratch byte was read");
        };
        let refused = store.core.held.node(&record_key).unwrap_err();
        assert!(matches!(refused, crate::StoreError::MalformedJournal), "byte {at}: {refused:?}");
        assert!(handle.journal().is_err(), "byte {at}");
        scratch.write_all_at(&byte, at).unwrap();
        assert_eq!(read(&opened(&store, &header), &child), expected, "byte {at}");
    }
    let length = scratch.metadata().unwrap().len();
    scratch.write_all_at(&[0], length).unwrap();
    assert!(handle.journal().is_err(), "an appended scratch byte");
    scratch.set_len(length).unwrap();
    assert_eq!(read(&opened(&store, &header), &child), expected);
}

/// Open removes the scratch a crashed process left in `pending`; a spill names one file there,
/// which goes with the journal's last owner.
#[test]
fn open_removes_scratch_files() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    drop(chain.open(directory.path(), None));
    let scratch = directory.path().join("pending");
    std::fs::create_dir_all(&scratch).unwrap();
    std::fs::write(scratch.join("7"), b"left by a crash").unwrap();
    let store = super::reopen(&chain, &directory);
    assert!(!scratch.exists());
    store.core.held.limit(0);
    let child = ChildInfo::new_default(b"swept");
    let (header, _) = import_child(
        &store,
        &chain.headers[0].clone(),
        rows(52, 8),
        &child,
        rows(53, 8),
        NewBlockState::Best,
    );
    assert!(
        crate::store::tests::handle(&store, &crate::block::tests::key(&header)).unwrap().spilled()
    );
    assert_eq!(std::fs::read_dir(&scratch).unwrap().count(), 1);
    drop(store);
    assert_eq!(std::fs::read_dir(&scratch).unwrap().count(), 0);
}

/// A spill that fails leaves the oldest journal in memory and counted, the failed import's own
/// journal uncounted; the next import spills it.
#[test]
fn failed_spill_keeps_its_journal_counted() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let child = ChildInfo::new_default(b"failed");
    let genesis = chain.headers[0].clone();
    let (first, _) =
        import_child(&store, &genesis, rows(54, 8), &child, rows(55, 8), NewBlockState::Best);
    // The share holds one of the two journals, which differ by less than the first's size.
    store.core.held.limit(2 * store.nodes.journals() - 1);
    let handle = crate::store::tests::handle(&store, &crate::block::tests::key(&first)).unwrap();
    // reason: a file writer before the spill leaves `pending` empty, as it creates it.
    let scratch = directory.path().join("pending");
    std::fs::remove_dir(&scratch).unwrap();
    std::fs::write(&scratch, b"not a directory").unwrap();
    let Err(_) =
        attempt_child(&store, &first, rows(56, 8), &child, rows(57, 8), NewBlockState::Best)
    else {
        panic!("the spill had no scratch directory");
    };
    assert!(!handle.spilled());
    assert_eq!(store.core.held.in_memory(), 1);
    std::fs::remove_file(&scratch).unwrap();
    let (second, _) =
        import_child(&store, &first, rows(56, 8), &child, rows(57, 8), NewBlockState::Best);
    assert!(handle.spilled());
    assert_eq!(store.core.held.in_memory(), 1);
    let state = opened(&store, &second);
    assert_eq!(rows_in(&read(&state, &child).0, 54), rows(54, 8));
}

/// A reader paused between taking a candidate journal and reading its node keeps that journal
/// alone, and frees it when it resumes: the block's last other handle dropped meanwhile.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test owns the paused reader and the writer it interleaves"
)]
fn paused_reader_frees_its_journal_on_resume() {
    const ANSWER: core::time::Duration = core::time::Duration::from_secs(30);
    for capacity in [u64::MAX, 0] {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        store.core.held.limit(capacity);
        let child = ChildInfo::new_default(b"paused");
        let genesis = chain.headers[0].clone();
        let (fork, _) = import_child(
            &store,
            &genesis,
            rows(58, 16),
            &child,
            rows(59, 16),
            NewBlockState::Normal,
        );
        let (canonical, _) =
            import_child(&store, &genesis, rows(60, 16), &child, rows(61, 16), NewBlockState::Best);
        let handle = crate::store::tests::handle(&store, &crate::block::tests::key(&fork)).unwrap();
        let kept = handle.kept();
        let key = {
            let journal = handle.journal().unwrap();
            journal.nodes().find(|node| journal.counts(node).0 > 0_i32).unwrap().key().to_vec()
        };
        drop(handle);
        let (reached, reaching) = std::sync::mpsc::sync_channel(1);
        let (resume, resumed) = std::sync::mpsc::sync_channel::<()>(1);
        let resumed = parking_lot::Mutex::new(resumed);
        #[expect(
            clippy::disallowed_types,
            reason = "the hook runs on the reader's thread and counts the points it reaches"
        )]
        let seen = core::sync::atomic::AtomicUsize::new(0);
        store.core.held.set_points(Some(std::sync::Arc::new(move |at| {
            // reason: the count is a statistic of this test; no other memory is published through it.
            if at == OverlayEvent::Read
                && seen.fetch_add(1, core::sync::atomic::Ordering::Relaxed) == 0
            {
                reached.send(()).unwrap();
                resumed.lock().recv().unwrap();
            }
        })));
        std::thread::scope(|scope| {
            let reader = scope.spawn(|| store.core.held.node(&key).unwrap());
            reaching.recv_timeout(ANSWER).unwrap();
            super::finalize(&store, &[&canonical], chain.justify(&canonical), Vec::new()).unwrap();
            crate::store::tests::drain(&store);
            assert!(kept.upgrade().is_some(), "{capacity}: the paused reader holds it");
            resume.send(()).unwrap();
            assert!(reader.join().unwrap().is_some());
        });
        store.core.held.set_points(None);
        assert!(kept.upgrade().is_none(), "{capacity}: freed at resume");
        assert_eq!(indexed(&store), 0);
    }
}

/// Creating and dropping many held handles past the capacity leaves the in-memory count equal to
/// the live handles' in-memory journals, the index empty and no scratch file named.
#[test]
fn held_handles_keep_their_memory_count() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    // Every journal holds one node of five bytes, so the share holds four.
    let probe = numbered_overlay(&store, u32::MAX);
    store.core.held.limit(4 * store.nodes.journals());
    drop(probe);
    assert_eq!(store.nodes.journals(), 0);
    let mut live = std::collections::VecDeque::new();
    for number in 0..10_000_u32 {
        live.push_back(numbered_overlay(&store, number));
        if number % 3 == 0 {
            let _ = live.pop_front();
        }
        if number % 7 == 0 {
            let _ = live.pop_back();
        }
        let in_memory = live.iter().filter(|handle| !handle.spilled()).count();
        assert_eq!(store.core.held.in_memory(), in_memory, "{number}");
        assert!(in_memory <= 4, "{number}");
    }
    drop(live);
    assert_eq!(store.core.held.in_memory(), 0);
    assert_eq!(store.nodes.journals(), 0);
    assert_eq!(indexed(&store), 0);
    assert_eq!(store.core.held.len(), 0);
    assert_eq!(std::fs::read_dir(directory.path().join("pending")).unwrap().count(), 0);
}

/// A handle of block `number` whose journal holds one node of five bytes, its own.
fn numbered_overlay(store: &Store, number: u32) -> crate::state::BlockOverlay {
    let [low, high, _, _] = number.to_le_bytes();
    held(store, number, &[&[low, high, 1, 2, 3]]).unwrap()
}

/// A handle built outside the store's routes, of block `number`, whose journal holds `nodes` in
/// order, each under its SDK key, the node's hash.
fn held(
    store: &Store,
    number: u32,
    nodes: &[&[u8]],
) -> Result<crate::state::BlockOverlay, crate::StoreError> {
    let changes = std::sync::Arc::new(crate::changes::Changes::new(
        number,
        StateVersion::V1,
        vec![(Vec::from(number.to_be_bytes()), Some(vec![1]))],
        Vec::new(),
        Vec::new(),
    )?);
    let records = nodes
        .iter()
        .map(|node| NodeRow {
            key: Vec::from(BlakeTwo256::hash(node).as_bytes()),
            node: Vec::from(*node),
            count: 1_i32,
            branch: 0_i32,
        })
        .collect();
    let journal = crate::changes::Journal::new(records, Vec::new())?;
    crate::state::BlockOverlay::new(std::sync::Arc::clone(&store.core.held), changes, journal)
}

/// A pause of the index's `at` point, the first time it is reached: the test waits on the
/// first channel for the paused side, then releases it through the second.
fn pause_at(
    store: &Store,
    at: OverlayEvent,
) -> (std::sync::mpsc::Receiver<()>, std::sync::mpsc::SyncSender<()>) {
    let (reached, reaching) = std::sync::mpsc::sync_channel(1);
    let (resume, resumed) = std::sync::mpsc::sync_channel::<()>(1);
    let resumed = parking_lot::Mutex::new(resumed);
    #[expect(
        clippy::disallowed_types,
        reason = "the hook runs on another thread and pauses only the first time"
    )]
    let seen = core::sync::atomic::AtomicBool::new(false);
    store.core.held.set_points(Some(std::sync::Arc::new(move |point| {
        // reason: the flag only picks the first caller; no other memory is published through it.
        if point == at && !seen.swap(true, core::sync::atomic::Ordering::Relaxed) {
            reached.send(()).unwrap();
            resumed.lock().recv().unwrap();
        }
    })));
    (reaching, resume)
}

/// A spill whose write fails while the oldest journal's block drops counts no journal: the
/// block takes its own entry, and the failed write leaves the in-memory map as it is.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test owns the paused spill and the drop it interleaves"
)]
fn failed_spill_counts_no_dropped_journal() {
    const ANSWER: core::time::Duration = core::time::Duration::from_secs(30);
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let first = held(&store, 1, &[&[1, 2, 3]]).unwrap();
    store.core.held.limit(store.nodes.journals());
    let scratch = directory.path().join("pending");
    // reason: the file writers of open leave `pending` empty, as they create it.
    std::fs::remove_dir(&scratch).unwrap();
    std::fs::write(&scratch, b"not a directory").unwrap();
    let (reaching, resume) = pause_at(&store, OverlayEvent::Spilling);
    std::thread::scope(|scope| {
        let second = scope.spawn(|| held(&store, 2, &[&[4, 5, 6]]));
        reaching.recv_timeout(ANSWER).unwrap();
        drop(first);
        resume.send(()).unwrap();
        assert!(second.join().unwrap().is_err());
    });
    store.core.held.set_points(None);
    assert_eq!(store.core.held.in_memory(), 0);
    assert_eq!(store.nodes.journals(), 0);
    assert_eq!(indexed(&store), 0);
}

/// A journal that spills while a lookup reads it from memory stays allocated for that read
/// alone: the lookup answers from it, and its buffer frees when the read ends.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test owns the paused lookup and the spill it interleaves"
)]
fn spill_during_a_read_frees_the_read_buffer_at_its_end() {
    const ANSWER: core::time::Duration = core::time::Duration::from_secs(30);
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let node = [7, 8, 9];
    let key = BlakeTwo256::hash(&node).as_bytes().to_vec();
    let first = held(&store, 1, &[&node]).unwrap();
    let kept = first.kept();
    let (reaching, resume) = pause_at(&store, OverlayEvent::Read);
    std::thread::scope(|scope| {
        let lookup = scope.spawn(|| store.core.held.node(&key).unwrap());
        reaching.recv_timeout(ANSWER).unwrap();
        store.core.held.limit(0);
        let second = held(&store, 2, &[&[1]]).unwrap();
        assert!(first.spilled() && second.spilled());
        assert!(kept.upgrade().is_some(), "the paused read holds the buffer");
        resume.send(()).unwrap();
        assert_eq!(lookup.join().unwrap(), Some(node.to_vec()));
    });
    store.core.held.set_points(None);
    assert!(kept.upgrade().is_none(), "freed when the read ended");
}

/// A lookup paused after taking its candidates' slots holds none of their journals: sibling
/// forks writing the same node drop meanwhile and free theirs, journals of another layout refill
/// their slots, and the lookup skips the reused slots, whose stale offsets fall inside a refill's
/// record, then answers from the sibling that lives, or finds nothing when none does.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test owns the paused lookup and the retirements it interleaves"
)]
fn paused_lookup_holds_no_candidate_journal() {
    const ANSWER: core::time::Duration = core::time::Duration::from_secs(30);
    let filler = [2, 7, 1, 8];
    let node = [3, 1, 4];
    // reason: read at a sibling's stale offset, a refill's record gives lengths beyond its
    // journal, so a lookup that skipped the slot's creation check would fail.
    let refill_node = [0xFF; 256];
    for (capacity, survives) in [(u64::MAX, true), (u64::MAX, false), (0, true), (0, false)] {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        store.core.held.limit(capacity);
        let key = BlakeTwo256::hash(&node).as_bytes().to_vec();
        let mut siblings: Vec<_> =
            core::iter::repeat_with(|| held(&store, 5, &[&filler, &node]).unwrap())
                .take(4)
                .collect();
        let stored: Vec<_> = siblings.iter().map(crate::state::BlockOverlay::stored).collect();
        let (reaching, resume) = pause_at(&store, OverlayEvent::Candidates);
        std::thread::scope(|scope| {
            let lookup = scope.spawn(|| store.core.held.node(&key).unwrap());
            reaching.recv_timeout(ANSWER).unwrap();
            let survivor = if survives { Some(siblings.pop().unwrap()) } else { None };
            let dropped = siblings.len();
            drop(core::mem::take(&mut siblings));
            let refill: Vec<_> =
                core::iter::repeat_with(|| held(&store, 6, &[&refill_node]).unwrap())
                    .take(dropped)
                    .collect();
            for sibling in &stored[..dropped] {
                assert!(
                    sibling.upgrade().is_none(),
                    "{capacity} {survives}: a dropped sibling's journal"
                );
            }
            resume.send(()).unwrap();
            assert_eq!(
                lookup.join().unwrap(),
                survives.then(|| node.to_vec()),
                "{capacity} {survives}"
            );
            drop((survivor, refill));
        });
        store.core.held.set_points(None);
        assert_eq!(indexed(&store), 0, "{capacity} {survives}");
    }
}

/// The bounded store's cache budget in `stalled_journals_stay_within_the_node_share`: each node
/// cache shard admits its first table, charged at three times its allocation, and the head's node
/// with room to spare, so the size of the shards' own structs does not decide whether the read
/// before the stall fills the cache.
const STALL_BUDGET: u64 = 320 << 10;

/// A finality stall keeps its journals in memory within the trie nodes' share of the cache budget.
/// After every import of a stall four times that share's size, the journals in memory and the
/// node cache's allocation together stay within the share, so the held bytes grow with the write
/// sets: at most `HELD_PER_WRITTEN` times their keys and values, against more than twice that
/// when every journal stays in memory. The oldest held blocks' nodes and proofs are then read from scratch
/// and equal an unbounded store's, finality and the drain over the spilled blocks give the same
/// state, and the share returns whole once the last held block goes.
#[test]
fn stalled_journals_stay_within_the_node_share() {
    // A held block's changes take about twice the keys and values of these short rows, and the
    // share adds a fixed amount the stall's write sets outgrow; each block's journal alone takes
    // more than five times them.
    const HELD_PER_WRITTEN: usize = 3;
    let chain = Signed::new();
    let (small, large) =
        (shukuzo_test_utils::directory::scratch(), shukuzo_test_utils::directory::scratch());
    let bounded = chain.open_within(small.path(), STALL_BUDGET);
    let unbounded = chain.open_within(large.path(), 64 << 20);
    let child = ChildInfo::new_default(b"stall");
    let genesis = chain.headers[0].clone();
    // A cached read of the finalized head fills the node cache before the stall.
    let _ = read(
        &Backend::state_at(&*bounded, genesis.hash(), TrieCacheContext::Untrusted).unwrap(),
        &child,
    );
    assert!(bounded.nodes.payload() > 0);
    let share = bounded.nodes.capacity();
    let (mut written, mut headers) = (0, Vec::new());
    let mut parent = genesis.clone();
    // The stall outgrows the share four times and ends a segment, so the drain takes it whole.
    while unbounded.nodes.journals() <= 4 * share
        || !(parent.number + 1).is_multiple_of(crate::store::SEGMENT_BLOCKS)
    {
        let tag = u8::try_from(headers.len()).unwrap();
        let (header, _) = import_child(
            &bounded,
            &parent,
            stall_main(tag),
            &child,
            stall_child(tag),
            NewBlockState::Best,
        );
        assert_eq!(
            import_child(
                &unbounded,
                &parent,
                stall_main(tag),
                &child,
                stall_child(tag),
                NewBlockState::Best
            )
            .0,
            header
        );
        written += stall_bytes(tag);
        headers.push(header.clone());
        parent = header;
        assert!(
            bounded.nodes.journals() + crate::nodes::tests::allocated(&bounded.nodes)
                <= crate::cache::split(STALL_BUDGET).nodes,
            "{}",
            headers.len()
        );
        assert!(
            held_bytes(&bounded, &headers)
                <= HELD_PER_WRITTEN * written + usize::try_from(share).unwrap(),
            "{}",
            headers.len()
        );
    }
    assert!(held_bytes(&bounded, &headers) <= HELD_PER_WRITTEN * written);
    assert!(held_bytes(&unbounded, &headers) > 2 * HELD_PER_WRITTEN * written);
    assert_eq!(unbounded.spilled_journals(), 0);
    assert!(bounded.spilled_journals() > 0);
    let oldest = &headers[0];
    assert!(
        crate::store::tests::handle(&bounded, &crate::block::tests::key(oldest)).unwrap().spilled()
    );
    for header in [oldest, &headers[headers.len() / 2]] {
        assert_reads_equal(&bounded, &unbounded, header, &child);
    }
    let last = headers.last().unwrap();
    finalize_and_drain(&chain, [&bounded, &unbounded], &headers);
    assert_eq!(read(&opened(&bounded, last), &child), read(&opened(&unbounded, last), &child));
}

/// The keys and values a stalled block `tag` writes.
fn stall_bytes(tag: u8) -> usize {
    let (main, rows) = (stall_main(tag), stall_child(tag));
    main.iter()
        .chain(&rows)
        .map(|(key, value)| key.len() + value.iter().map(Vec::len).sum::<usize>())
        .sum::<usize>()
}

/// `spilling` reads `header`'s state, and proves reads of it, as `resident` does.
fn assert_reads_equal(spilling: &Store, resident: &Store, header: &Header, child: &ChildInfo) {
    let keys = [vec![0, 1], vec![0, 63], vec![1, 2]];
    let (spilled, held) = (opened(spilling, header), opened(resident, header));
    assert_eq!(read(&spilled, child), read(&held, child));
    assert_eq!(
        sp_state_machine::prove_read_on_trie_backend(spilled.as_trie_backend(), &keys).unwrap(),
        sp_state_machine::prove_read_on_trie_backend(held.as_trie_backend(), &keys).unwrap()
    );
}

/// Finalizes every held block of each store and drains it, leaving no journal.
fn finalize_and_drain(chain: &Signed, stores: [&Store; 2], headers: &[Header]) {
    let last = headers.last().unwrap();
    for store in stores {
        super::finalize(
            store,
            &headers.iter().collect::<Vec<_>>(),
            chain.justify(last),
            Vec::new(),
        )
        .unwrap();
        drain_through(store, last.number);
        assert_eq!(store.nodes.journals(), 0);
        assert_eq!(store.core.held.in_memory(), 0);
    }
}

/// The main rows of block `tag` of the stall writes.
fn stall_main(tag: u8) -> StorageCollection {
    rows(tag, 64)
}

/// The child rows of block `tag` of the stall writes.
fn stall_child(tag: u8) -> StorageCollection {
    rows(tag, 16)
}

/// The held blocks' changes and the journals in memory.
fn held_bytes(store: &Store, headers: &[Header]) -> usize {
    headers
        .iter()
        .map(|header| {
            crate::store::tests::handle(store, &crate::block::tests::key(header))
                .unwrap()
                .payload()
                .unwrap()
                .bytes()
        })
        .sum::<usize>()
        + usize::try_from(store.nodes.journals()).unwrap()
}

/// One journal larger than the whole share spills at once and is read from scratch; the import
/// is not refused.
#[test]
fn a_journal_larger_than_the_share_spills_at_once() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open_within(directory.path(), 1 << 20);
    let node = vec![7; usize::try_from(store.nodes.capacity()).unwrap() + 1];
    let key = Vec::from(BlakeTwo256::hash(&node).as_bytes());
    let block = held(&store, 1, &[&node]).unwrap();
    assert!(block.spilled());
    assert_eq!(store.nodes.journals(), 0);
    assert_eq!(store.core.held.node(&key).unwrap(), Some(node));
    drop(block);
    assert_eq!(store.nodes.journals(), 0);
}

/// However many held blocks have their journals in scratch, the process holds the descriptors on
/// the store's files it held with one: a spilled journal keeps its file's name, not its file
/// open, and a read opens the file for that read alone. The journals keep no bytes in memory, so
/// each held block keeps its payload alone, and the drain takes every name. Linux lists a
/// process's descriptors by path under `/proc/self/fd`; macOS has no such listing, so only Linux
/// builds the test.
#[cfg(target_os = "linux")]
#[test]
fn spilled_journals_hold_no_descriptor() {
    use crate::store::tests::open_descriptors;

    const HELD: usize = 64;
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    store.core.held.limit(0);
    let root = directory.path().canonicalize().unwrap();
    let scratch = directory.path().join("pending");
    let child = ChildInfo::new_default(b"descriptors");
    let mut headers = vec![chain.headers[0].clone()];
    let mut with_one = None;
    while headers.len() <= HELD {
        let number = u32::try_from(headers.len()).unwrap();
        let (header, _) = import_child(
            &store,
            headers.last().unwrap(),
            numbered_rows(number, 2),
            &child,
            numbered_rows(number, 1),
            NewBlockState::Best,
        );
        headers.push(header);
        let _ = with_one.get_or_insert_with(|| open_descriptors(&root));
    }
    let held = &headers[1..];
    assert_eq!(Some(open_descriptors(&root)), with_one);
    assert_eq!(store.spilled_journals(), u64::try_from(HELD).unwrap());
    assert_eq!(std::fs::read_dir(&scratch).unwrap().count(), HELD);
    assert_eq!(store.core.held.in_memory(), 0);
    assert_eq!(store.nodes.journals(), 0);
    // The oldest and the newest held states read every node their blocks inserted from scratch.
    for (index, header) in [(1, &held[0]), (HELD, &held[HELD - 1])] {
        let (main, rows) = read(&opened(&store, header), &child);
        assert_eq!((numbered_in(&main), numbered_in(&rows)), (2 * index, index));
    }
    assert_eq!(Some(open_descriptors(&root)), with_one);
    let last = held.last().unwrap();
    super::finalize(&store, &held.iter().collect::<Vec<_>>(), chain.justify(last), Vec::new())
        .unwrap();
    drain_through(&store, last.number);
    assert_eq!(std::fs::read_dir(&scratch).unwrap().count(), 0);
}

/// `count` rows of the block numbered `number`, under keys of their own beginning `held`, so
/// every block's trie update inserts nodes of its own.
#[cfg(target_os = "linux")]
fn numbered_rows(number: u32, count: u8) -> StorageCollection {
    let mut rows = Vec::new();
    for index in 0..count {
        let key = [&b"held"[..], &number.to_be_bytes(), &[index]].concat();
        rows.push((key, Some(vec![index; 40])));
    }
    rows
}

/// How many of `pairs` are keyed under `held`.
#[cfg(target_os = "linux")]
fn numbered_in(pairs: &Pairs) -> usize {
    pairs.iter().filter(|(key, _)| key.starts_with(b"held")).count()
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
