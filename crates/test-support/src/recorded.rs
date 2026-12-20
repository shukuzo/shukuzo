//! A recorded block's changes and the state they apply to, as the slice keeps them.
use std::collections::BTreeMap;

use shukuzo_core::merkle::StorageBytes;
use sp_state_machine::{ChildStorageCollection, StorageCollection};
use sp_storage::{ChildInfo, StateVersion};

/// One trie's changed keys with their new values, `None` for a removed key.
pub type Rows = Vec<(Vec<u8>, Option<Vec<u8>>)>;

/// A block's changes by trie: the main trie under `None`, which holds the changed child roots
/// too, and each child trie under its unprefixed storage key.
pub type Changes = BTreeMap<Option<Vec<u8>>, Rows>;

/// Every trie's keys and values, the main trie under `None`.
pub type Tries = BTreeMap<Option<Vec<u8>>, BTreeMap<Vec<u8>, Vec<u8>>>;

/// The initial state with each value stored as its runtime declares.
pub fn rows(
    tries: &Tries,
    version: StateVersion,
) -> impl Iterator<Item = (Option<ChildInfo>, Vec<u8>, StorageBytes<Vec<u8>>)> {
    let threshold = version
        .state_value_threshold()
        .map(|bytes| usize::try_from(bytes).expect("the threshold fits the address space"));
    tries.iter().flat_map(move |(child, trie)| {
        trie.iter().map(move |(key, value)| {
            let hashed = threshold.is_some_and(|limit| value.len() >= limit);
            (
                child.as_deref().map(ChildInfo::new_default),
                key.clone(),
                StorageBytes { hashed, bytes: value.clone() },
            )
        })
    })
}

/// Separates a block's main trie changes from its child tries.
pub fn split(mut changes: Changes) -> (StorageCollection, ChildStorageCollection) {
    let main = changes.remove(&None).unwrap_or_default();
    let children = changes
        .into_iter()
        .map(|(child, rows)| (child.expect("the main trie was removed"), rows))
        .collect();
    (main, children)
}

/// Applies a block's changes to the state they follow.
pub fn apply(tries: &mut Tries, changes: Changes) {
    for (child, rows) in changes {
        let trie = tries.entry(child.clone()).or_default();
        for (key, value) in rows {
            match value {
                Some(value) => {
                    let _ = trie.insert(key, value);
                }
                None => {
                    let _ = trie.remove(&key);
                }
            }
        }
        if child.is_some() && trie.is_empty() {
            let _ = tries.remove(&child);
        }
    }
}
