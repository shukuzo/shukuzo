//! The changes files a store serves whole to peers, and the blocks a file range's changes cover.

use core::num::NonZeroU32;
use std::path::Path;
use std::sync::Arc;

use sc_client_api::TrieCacheContext;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use shukuzo_core::block::Header;
use shukuzo_test_support::{history, runtime, spec};
use shukuzo_test_utils::directory::scratch;
use sp_state_machine::Backend as _;
use sp_storage::StateVersion;

use crate::Store;
use crate::pruning::Pruning;
use crate::store::tests::{Signed, import};

/// A store from genesis at 32 blocks per file under `pruning`, with genesis committed.
fn genesis(path: &Path, pruning: Pruning) -> Arc<Store> {
    let forks = [spec::small_genesis()];
    let store = crate::store::tests::open_pruned(path, &forks, 32, pruning);
    let (_, storage) = crate::chain::Request::new(
        &spec::small(&forks),
        &runtime::executor(),
        NonZeroU32::new(32),
        None,
    )
    .unwrap();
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
    store
}

/// Commits the blocks after `parent` through `last` to `store` final, each writing one key,
/// and closes each file range as it ends.
fn extend(store: &Store, mut parent: Header, last: u32) {
    while parent.number < last {
        let changes = vec![(b"key".to_vec(), Some(parent.number.to_le_bytes().to_vec()))];
        let state = store.state_at(parent.hash(), TrieCacheContext::Untrusted).unwrap();
        let (root, _) = state.storage_root(
            changes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
            StateVersion::V1,
        );
        drop(state);
        let header = history::child(&parent, root);
        import(store, &header, changes, Vec::new(), NewBlockState::Final).unwrap();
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
    let directory = scratch();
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
    let directory = scratch();
    let store = genesis(directory.path(), ARCHIVE);
    extend(&store, store.chain().genesis().clone(), 63);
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
    let directory = scratch();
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
    let directory = scratch();
    let kept = NonZeroU32::new(32);
    let store = genesis(directory.path(), Pruning { states: kept, blocks: kept });
    extend(&store, store.chain().genesis().clone(), 127);
    for range in 0..=2 {
        assert!(store.history_file(range).is_none(), "range {range}");
    }
    assert_eq!(store.history_files(), Some(3..=3));
}

/// A store that closed no range serves none.
#[test]
fn a_store_without_a_closed_range_serves_none() {
    let directory = scratch();
    let store = genesis(directory.path(), ARCHIVE);
    extend(&store, store.chain().genesis().clone(), 30);
    assert!(store.history_file(0).is_none());
    assert_eq!(store.history_files(), None);
}
