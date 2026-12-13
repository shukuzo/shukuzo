//! Every publication holds its base, the finalized blocks that have not drained and the blocks
//! with state that the tree answers, whichever operation published it.

use core::ops::ControlFlow;
use std::collections::BTreeSet;
use std::path::Path;

use redb::ReadableDatabase as _;
use sc_client_api::backend::NewBlockState;
use shukuzo_core::block::Header;
use sp_blockchain::HeaderBackend;

use crate::store::backend::tests::{self, Signed};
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
    tests::import(store, &header, changes, Vec::new(), leaf).unwrap();
    assert!(held(store).contains(&block::tests::key(&header)));
    header
}

/// Checks that the store in `directory` refuses to open with an error that `expected` accepts,
/// and that the refused open leaves its database to the next.
fn refused(chain: &Signed, directory: &Path, expected: fn(&StoreError) -> bool) {
    for _ in 0..2_u8 {
        let resources = Signed::resources(64 << 20, crate::SeedableRandomState::fixed());
        let opened = Store::open_existing(directory, chain.chain(), resources);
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
    tests::finalize(&store, &[&kept], chain.justify(&kept), Vec::new()).unwrap();
    assert_eq!(held(&store), BTreeSet::from([block::tests::key(&kept)]));
    let write = store.core.db.begin_write().unwrap();
    {
        let mut changes = write.open_table(crate::changes::CHANGES).unwrap();
        assert!(changes.remove(block::tests::key(&kept)).unwrap().is_some());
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
    tests::finalize(&store, &[&kept, &head], chain.justify(&head), Vec::new()).unwrap();
    crate::store::tests::drain(&store);
    assert!(held(&store).is_empty());
    assert!(store.state_of(&genesis.hash()).unwrap().is_some());
    let (at, write) = (block::tests::key(&stray), store.core.db.begin_write().unwrap());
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
        tests::import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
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
