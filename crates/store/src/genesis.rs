//! Genesis state rows.

use std::collections::{btree_map, hash_map};

use shukuzo_core::merkle::StorageBytes;
use sp_storage::{ChildInfo, StateVersion, Storage, StorageChild};

use crate::Row;

/// Rows from the genesis storage already derived by `Request::try_new`.
pub fn rows(storage: Storage, version: StateVersion) -> Rows {
    Rows {
        version,
        top: storage.top.into_iter(),
        children: storage.children_default.into_values(),
        child: None,
    }
}

/// The rows of the genesis storage: the main rows, then each child trie's rows. The order of
/// children is immaterial because bootstrap orders the child and key pairs before building roots.
#[derive(Debug)]
pub struct Rows {
    version: StateVersion,
    top: btree_map::IntoIter<Vec<u8>, Vec<u8>>,
    children: hash_map::IntoValues<Vec<u8>, StorageChild>,
    /// The child trie in progress, with its unread rows.
    child: Option<Child>,
}

/// A child trie in progress.
#[derive(Debug)]
struct Child {
    info: ChildInfo,
    rows: btree_map::IntoIter<Vec<u8>, Vec<u8>>,
}

impl Iterator for Rows {
    type Item = Row;

    fn next(&mut self) -> Option<Row> {
        let (child, key, value) = match self.top.next() {
            Some((key, value)) => (None, key, value),
            None => {
                // Bound: each pass takes a row from the active child or advances to the next child until none remain.
                loop {
                    if let Some(child) = &mut self.child
                        && let Some((key, value)) = child.rows.next()
                    {
                        break (Some(child.info.clone()), key, value);
                    }
                    let next = self.children.next()?;
                    self.child = Some(Child { info: next.child_info, rows: next.data.into_iter() });
                }
            }
        };
        let hashed = crate::state::hashed(self.version, value.len());
        Some(Row { child, key, value: StorageBytes { hashed, bytes: value } })
    }
}
