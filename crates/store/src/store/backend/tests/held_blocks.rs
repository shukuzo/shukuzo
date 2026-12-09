//! Every publication holds its base, the finalized blocks that have not drained and the blocks
//! with state that the tree answers, whichever operation published it.

use core::ops::ControlFlow;
use std::collections::BTreeSet;
use std::path::Path;

use redb::ReadableDatabase as _;
use sc_client_api::backend::{Backend, NewBlockState};
use shukuzo_core::block::Header;
use sp_blockchain::HeaderBackend;

use crate::block::tests::key;
use crate::store::backend::tests::{Signed, finalize, import, reopen};
use crate::{Store, StoreError, block};

/// The block of the finalized chain at `number`.
fn finalized(store: &Store, number: u32) -> block::Key {
    block::Key { number, hash: HeaderBackend::hash(store, number).unwrap().unwrap().0 }
}

/// Checks the blocks of the installed publication against the tree and the finalized chain, and
/// returns them.
fn held(store: &Store) -> BTreeSet<block::Key> {
    let published = store.core.published.load_full();
    let facts = &published.published;
    assert_eq!(*facts.held.base(), finalized(store, facts.drained()));
    let head = facts.committed.unwrap().number();
    let mut expected: BTreeSet<_> =
        (facts.drained() + 1..=head).map(|number| finalized(store, number)).collect();
    expected.extend(store.tree.read().stateful());
    assert_eq!(facts.held.blocks(), expected);
    expected
}

/// Imports a child of `parent`, checks the publication and returns the child.
fn add(chain: &Signed, store: &Store, parent: &Header, tag: u8, leaf: NewBlockState) -> Header {
    let (header, changes) = chain.child(store, parent, (&[tag][..], vec![tag; 40]), &[]);
    import(store, &header, changes, Vec::new(), leaf).unwrap();
    assert!(held(store).contains(&key(&header)));
    header
}

/// The identifier of the installed publication.
fn publication(store: &Store) -> u64 {
    store.core.published.load().commit
}

/// A finality keeps a displaced block only while it or a block above it is pinned, a drain moves
/// the base, a revert and a removal take blocks pinned or not, the last unpin releases a
/// displaced branch, and a reopened store holds the blocks it held.
#[test]
fn the_publication_holds_the_blocks_the_tree_answers() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let genesis = chain.headers[0].clone();
    let kept = add(&chain, &store, &genesis, 1, NewBlockState::Best);
    let dropped = add(&chain, &store, &genesis, 2, NewBlockState::Normal);
    let parent = add(&chain, &store, &genesis, 3, NewBlockState::Normal);
    let pinned = add(&chain, &store, &parent, 4, NewBlockState::Normal);
    Backend::pin_block(&*store, pinned.hash()).unwrap();
    finalize(&store, &[&kept], chain.justify(&kept), Vec::new()).unwrap();
    let blocks = held(&store);
    assert!(blocks.contains(&key(&kept)), "a finalized block is held until it drains");
    assert!(blocks.contains(&key(&parent)) && blocks.contains(&key(&pinned)));
    assert!(!blocks.contains(&key(&dropped)));

    crate::store::tests::drain(&store);
    let drained = held(&store);
    assert_eq!(*store.core.published.load().published.held.base(), key(&kept));
    assert!(drained.contains(&key(&parent)) && drained.contains(&key(&pinned)));

    let (late, changes) = chain.child(&store, &genesis, (&[8][..], vec![8; 40]), &[]);
    import(&store, &late, changes, Vec::new(), NewBlockState::Normal).unwrap();
    assert!(!held(&store).contains(&key(&late)), "a block beside the head is displaced at once");

    let reverted = add(&chain, &store, &kept, 5, NewBlockState::Best);
    Backend::pin_block(&*store, reverted.hash()).unwrap();
    assert_eq!(Backend::revert(&*store, 1, false).unwrap().0, 1);
    assert!(!held(&store).contains(&key(&reverted)), "a revert takes a pinned block");
    Backend::unpin_block(&*store, reverted.hash());

    let best = add(&chain, &store, &kept, 6, NewBlockState::Best);
    let leaf = add(&chain, &store, &kept, 7, NewBlockState::Normal);
    Backend::remove_leaf_block(&*store, leaf.hash()).unwrap();
    assert!(!held(&store).contains(&key(&leaf)));

    Backend::pin_block(&*store, best.hash()).unwrap();
    let before = publication(&store);
    Backend::unpin_block(&*store, best.hash());
    assert_eq!(publication(&store), before, "an unpin that releases no block publishes nothing");
    Backend::unpin_block(&*store, pinned.hash());
    assert!(publication(&store) > before);
    let last = held(&store);
    assert!(!last.contains(&key(&parent)) && !last.contains(&key(&pinned)));

    drop(store);
    assert_eq!(held(&reopen(&chain, &directory)), last);
}

/// Checks that the store in `directory` refuses to open with an error that `expected` accepts,
/// and that the refused open leaves its database to the next.
fn refused(chain: &Signed, directory: &Path, expected: fn(&StoreError) -> bool) {
    for _ in 0..2_u8 {
        let resources = Signed::resources(64 << 20, crate::SeedableRandomState::fixed());
        let opened = Store::open_existing(directory, chain.chain(), Vec::new(), resources);
        let error = opened.err().unwrap();
        assert!(expected(&error), "{error:?}");
        drop(redb::Database::open(directory.join("store.redb")).unwrap());
    }
}

/// A store refuses to open without the changes of a finalized block that has not drained.
#[test]
fn an_undrained_block_without_changes_is_refused() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let kept = add(&chain, &store, &chain.headers[0], 1, NewBlockState::Best);
    finalize(&store, &[&kept], chain.justify(&kept), Vec::new()).unwrap();
    assert_eq!(held(&store), BTreeSet::from([key(&kept)]));
    let write = store.core.db.begin_write().unwrap();
    {
        let mut changes = write.open_table(crate::changes::CHANGES).unwrap();
        assert!(changes.remove(key(&kept)).unwrap().is_some());
    }
    store.commit_flushed(write, store.core.facts()).unwrap();
    drop(store);
    refused(&chain, directory.path(), |error| matches!(error, StoreError::RecordMismatch));
}

/// A store refuses to open with the rows of a block whose parent has drained, though the parent's
/// state can be read.
#[test]
fn a_block_whose_parent_is_not_held_is_refused() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let genesis = chain.headers[0].clone();
    let kept = add(&chain, &store, &genesis, 1, NewBlockState::Best);
    let head = add(&chain, &store, &kept, 2, NewBlockState::Best);
    let stray = add(&chain, &store, &genesis, 3, NewBlockState::Normal);
    let before = store.core.db.begin_read().unwrap();
    finalize(&store, &[&kept, &head], chain.justify(&head), Vec::new()).unwrap();
    crate::store::tests::drain(&store);
    assert!(held(&store).is_empty());
    assert!(store.state_of(&genesis.hash()).unwrap().is_some());
    let (at, write) = (key(&stray), store.core.db.begin_write().unwrap());
    {
        let old_orders = before.open_table(crate::changes::ORDER).unwrap();
        let mut orders = write.open_table(crate::changes::ORDER).unwrap();
        let _ = orders.insert(at, old_orders.get(at).unwrap().unwrap().value()).unwrap();
        let old_changes = before.open_table(crate::changes::CHANGES).unwrap();
        let mut changes = write.open_table(crate::changes::CHANGES).unwrap();
        let _ = changes.insert(at, old_changes.get(at).unwrap().unwrap().value()).unwrap();
        let old_blocks = before.open_table(block::BLOCKS).unwrap();
        let mut blocks = write.open_table(block::BLOCKS).unwrap();
        let _ = blocks.insert(at, old_blocks.get(at).unwrap().unwrap().value()).unwrap();
        let old_bodies = before.open_table(block::BODIES).unwrap();
        let mut bodies = write.open_table(block::BODIES).unwrap();
        if let Some(body) = old_bodies.get(at).unwrap() {
            let _ = bodies.insert(at, body.value()).unwrap();
        }
    }
    drop(before);
    store.commit_flushed(write, store.core.facts()).unwrap();
    drop(store);
    refused(&chain, directory.path(), |error| matches!(error, StoreError::MissingRecord));
}

/// A version history over held blocks hands out the versions within its range alone, though the
/// range ends at a block that left the key and the state's later blocks wrote it again.
#[test]
fn a_held_history_ends_at_its_range() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let mut parent = chain.headers[0].clone();
    let mut headers = Vec::new();
    for (key, value) in [(7, 1), (8, 2), (7, 3), (7, 4)] {
        let (header, changes) = chain.child(&store, &parent, (&[key][..], vec![value; 40]), &[]);
        import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
        parent = header.clone();
        headers.push(header);
    }
    let state = store.state_of(&parent.hash()).unwrap().unwrap();
    let (first, end) = (headers[0].number, headers[1].number);
    let ControlFlow::Continue(Some(versions)) =
        state.storage_changes(None, &[7], first..=end, || false).unwrap()
    else {
        panic!("the state's transitions are known")
    };
    let found: Vec<_> = versions.map(Result::unwrap).collect();
    assert_eq!(found, [(first, Some(vec![1; 40]))]);
}
