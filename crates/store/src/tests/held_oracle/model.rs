//! Reference state model for held-block verification.
//!
//! Each block holds a full independent ordered map of the main trie and every
//! non-empty child trie, built by cloning its parent maps and applying its
//! operations in order. Nothing is shared across blocks.

use core::ops::Bound;
use std::collections::{BTreeMap, BTreeSet};

use sp_core::H256;
use sp_io::MultiRemovalResults;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_runtime_interface::Externalities as _;
use sp_state_machine::{Backend, Ext, OverlayedChanges, StorageChanges};
use sp_storage::{ChildInfo, StateVersion};

/// One storage operation applied to a block state.
///
/// Within a block, prefix removals and child kills run before point writes and
/// deletions on distinct targets so the naive ordered map matches Substrate
/// overlay semantics directly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum BlockOp {
    ClearMainPrefix { prefix: Vec<u8>, limit: Option<u32> },
    ClearChildPrefix { child: Vec<u8>, prefix: Vec<u8>, limit: Option<u32> },
    KillChild { child: Vec<u8>, limit: Option<u32> },
    SetMain { key: Vec<u8>, value: Vec<u8> },
    DeleteMain { key: Vec<u8> },
    SetChild { child: Vec<u8>, key: Vec<u8>, value: Vec<u8> },
    DeleteChild { child: Vec<u8>, key: Vec<u8> },
}

/// Flat key/value pair list for one trie.
pub(crate) type KeyValueList = Vec<(Vec<u8>, Vec<u8>)>;

/// Initial child trie entries: `(child_storage_key, rows)`.
pub(crate) type ChildEntries = Vec<(Vec<u8>, KeyValueList)>;

/// Deterministic summary of a prefix removal or child-kill call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RemovalReport {
    pub maybe_cursor: Option<Vec<u8>>,
    pub backend: u32,
    pub unique: u32,
    pub loops: u32,
}

impl RemovalReport {
    pub(crate) fn from_sdk(results: MultiRemovalResults) -> Self {
        Self {
            maybe_cursor: results.maybe_cursor,
            backend: results.backend,
            unique: results.unique,
            loops: results.loops,
        }
    }
}

/// Full ordered storage entries of one block: main trie and all non-empty child tries.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct BlockEntries {
    pub main: BTreeMap<Vec<u8>, Vec<u8>>,
    pub children: BTreeMap<Vec<u8>, BTreeMap<Vec<u8>, Vec<u8>>>,
}

impl BlockEntries {
    /// Builds the bootstrap entries from initial main and child rows.
    pub(crate) fn from_initial(
        main_rows: &[(Vec<u8>, Vec<u8>)],
        child_rows: &[(Vec<u8>, KeyValueList)],
        version: StateVersion,
    ) -> Self {
        let mut state = Self::default();
        for (key, value) in main_rows {
            let _ = state.main.insert(key.clone(), value.clone());
        }
        for (child_name, entries) in child_rows {
            let mut map = BTreeMap::new();
            for (key, value) in entries {
                let _ = map.insert(key.clone(), value.clone());
            }
            if !map.is_empty() {
                let root = trie_root(&map, version);
                let root_key =
                    ChildInfo::new_default(child_name).prefixed_storage_key().into_inner();
                let _ = state.main.insert(root_key, root.as_bytes().to_vec());
                let _ = state.children.insert(child_name.clone(), map);
            }
        }
        state
    }

    /// Clones `self` and applies `ops` in order, updating affected child roots in `main`.
    pub(crate) fn apply_block(
        &self,
        ops: &[BlockOp],
        version: StateVersion,
    ) -> (Self, Vec<RemovalReport>) {
        let mut next = self.clone();
        let mut touched_children = BTreeSet::new();
        let mut removals = Vec::new();
        for op in ops {
            match op {
                BlockOp::ClearMainPrefix { prefix, limit } => {
                    removals.push(remove_prefix(&mut next.main, prefix, *limit));
                }
                BlockOp::ClearChildPrefix { child, prefix, limit } => {
                    let report = match next.children.get_mut(child) {
                        Some(map) => {
                            let report = remove_prefix(map, prefix, *limit);
                            if map.is_empty() {
                                let _ = next.children.remove(child);
                            }
                            report
                        }
                        None => empty_removal(),
                    };
                    if report.backend > 0 {
                        let _ = touched_children.insert(child.clone());
                    }
                    removals.push(report);
                }
                BlockOp::KillChild { child, limit } => {
                    let report = match next.children.get_mut(child) {
                        Some(map) => {
                            let report = remove_prefix(map, &[], *limit);
                            if map.is_empty() {
                                let _ = next.children.remove(child);
                            }
                            report
                        }
                        None => empty_removal(),
                    };
                    if report.backend > 0 {
                        let _ = touched_children.insert(child.clone());
                    }
                    removals.push(report);
                }
                BlockOp::SetMain { key, value } => {
                    let _ = next.main.insert(key.clone(), value.clone());
                }
                BlockOp::DeleteMain { key } => {
                    let _ = next.main.remove(key);
                }
                BlockOp::SetChild { child, key, value } => {
                    let _ = next
                        .children
                        .entry(child.clone())
                        .or_default()
                        .insert(key.clone(), value.clone());
                    let _ = touched_children.insert(child.clone());
                }
                BlockOp::DeleteChild { child, key } => {
                    if let Some(map) = next.children.get_mut(child) {
                        let _ = map.remove(key);
                        if map.is_empty() {
                            let _ = next.children.remove(child);
                        }
                    }
                    let _ = touched_children.insert(child.clone());
                }
            }
        }
        for child_name in touched_children {
            let root_key = ChildInfo::new_default(&child_name).prefixed_storage_key().into_inner();
            match next.children.get(&child_name) {
                Some(map) if !map.is_empty() => {
                    let root = trie_root(map, version);
                    let _ = next.main.insert(root_key, root.as_bytes().to_vec());
                }
                _ => {
                    let _ = next.main.remove(&root_key);
                }
            }
        }
        (next, removals)
    }

    /// Returns the ordered map of the main trie or of `child`, if present.
    pub(crate) fn trie(&self, child: Option<&[u8]>) -> Option<&BTreeMap<Vec<u8>, Vec<u8>>> {
        match child {
            None => Some(&self.main),
            Some(child_name) => self.children.get(child_name),
        }
    }

    /// Returns the value of `key` in `child` (or the main trie).
    pub(crate) fn value(&self, child: Option<&[u8]>, key: &[u8]) -> Option<&[u8]> {
        self.trie(child)?.get(key).map(Vec::as_slice)
    }

    /// Returns whether `key` exists in `child` (or the main trie).
    pub(crate) fn exists(&self, child: Option<&[u8]>, key: &[u8]) -> bool {
        self.trie(child).is_some_and(|map| map.contains_key(key))
    }

    /// Returns the Blake2-256 hash of the value of `key` in `child` (or the main trie).
    pub(crate) fn hash(&self, child: Option<&[u8]>, key: &[u8]) -> Option<H256> {
        self.value(child, key).map(BlakeTwo256::hash)
    }

    /// Returns the least key strictly greater than `key` in `child` (or the main trie).
    pub(crate) fn next_key(&self, child: Option<&[u8]>, key: &[u8]) -> Option<&[u8]> {
        self.trie(child)?
            .range::<[u8], _>((Bound::Excluded(key), Bound::Unbounded))
            .next()
            .map(|(found, _)| found.as_slice())
    }

    /// Returns all `(key, value)` pairs within `(from, to)` in ascending key order.
    pub(crate) fn range(
        &self,
        child: Option<&[u8]>,
        from: Bound<&[u8]>,
        to: Bound<&[u8]>,
    ) -> Vec<(Vec<u8>, Vec<u8>)> {
        if bounds_inverted(from, to) {
            return Vec::new();
        }
        let Some(map) = self.trie(child) else {
            return Vec::new();
        };
        map.range::<[u8], _>((from, to)).map(|(key, value)| (key.clone(), value.clone())).collect()
    }

    /// Returns all `(key, value)` pairs matching Substrate `IterArgs`.
    pub(crate) fn iter_args(
        &self,
        child: Option<&[u8]>,
        prefix: Option<&[u8]>,
        start_at: Option<&[u8]>,
        start_at_exclusive: bool,
    ) -> Vec<(Vec<u8>, Vec<u8>)> {
        let Some(map) = self.trie(child) else {
            return Vec::new();
        };
        let prefix_bytes = match prefix {
            Some(bytes) => bytes,
            None => &[],
        };
        map.iter()
            .filter(|(key, _)| {
                if !key.starts_with(prefix_bytes) {
                    return false;
                }
                match start_at {
                    None => true,
                    Some(start) if start_at_exclusive => key.as_slice() > start,
                    Some(start) => key.as_slice() >= start,
                }
            })
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect()
    }

    /// Returns all `(key, value)` pairs of `child` (or the main trie).
    pub(crate) fn all_pairs(&self, child: Option<&[u8]>) -> Vec<(Vec<u8>, Vec<u8>)> {
        self.range(child, Bound::Unbounded, Bound::Unbounded)
    }

    /// Returns all keys of `child` (or the main trie).
    pub(crate) fn all_keys(&self, child: Option<&[u8]>) -> Vec<Vec<u8>> {
        self.trie(child).map(|map| map.keys().cloned().collect()).unwrap_or_default()
    }

    /// Computes the Blake2-256 trie root of the main trie under `version`.
    pub(crate) fn root(&self, version: StateVersion) -> H256 {
        trie_root(&self.main, version)
    }
}

/// Executes `ops` through Substrate `Ext` over `backend`, returning the drained
/// storage changes and every prefix/child removal report.
pub(crate) fn execute_on_backend<B: Backend<BlakeTwo256>>(
    backend: &B,
    ops: &[BlockOp],
    version: StateVersion,
) -> (StorageChanges<BlakeTwo256>, Vec<RemovalReport>) {
    let mut overlay = OverlayedChanges::<BlakeTwo256>::default();
    let mut removals = Vec::new();
    {
        let mut ext = Ext::new(&mut overlay, backend, None);
        for op in ops {
            match op {
                BlockOp::ClearMainPrefix { prefix, limit } => {
                    let result = ext.clear_prefix(prefix, *limit, None);
                    removals.push(RemovalReport::from_sdk(result));
                }
                BlockOp::ClearChildPrefix { child, prefix, limit } => {
                    let child_info = ChildInfo::new_default(child);
                    let result = ext.clear_child_prefix(&child_info, prefix, *limit, None);
                    removals.push(RemovalReport::from_sdk(result));
                }
                BlockOp::KillChild { child, limit } => {
                    let child_info = ChildInfo::new_default(child);
                    let result = ext.kill_child_storage(&child_info, *limit, None);
                    removals.push(RemovalReport::from_sdk(result));
                }
                BlockOp::SetMain { key, value } => {
                    ext.place_storage(key.clone(), Some(value.clone()));
                }
                BlockOp::DeleteMain { key } => {
                    ext.place_storage(key.clone(), None);
                }
                BlockOp::SetChild { child, key, value } => {
                    let child_info = ChildInfo::new_default(child);
                    ext.place_child_storage(&child_info, key.clone(), Some(value.clone()));
                }
                BlockOp::DeleteChild { child, key } => {
                    let child_info = ChildInfo::new_default(child);
                    ext.place_child_storage(&child_info, key.clone(), None);
                }
            }
        }
        let _ = ext.storage_root(version);
    }
    let mut changes =
        overlay.drain_storage_changes(backend, version).expect("draining overlay changes succeeds");
    changes.main_storage_changes.sort();
    for (_, child_changes) in &mut changes.child_storage_changes {
        child_changes.sort();
    }
    changes.child_storage_changes.sort();
    (changes, removals)
}

fn trie_root(map: &BTreeMap<Vec<u8>, Vec<u8>>, version: StateVersion) -> H256 {
    let entries: Vec<(Vec<u8>, Vec<u8>)> =
        map.iter().map(|(key, value)| (key.clone(), value.clone())).collect();
    BlakeTwo256::trie_root(entries, version)
}

fn empty_removal() -> RemovalReport {
    RemovalReport { maybe_cursor: None, backend: 0, unique: 0, loops: 0 }
}

fn remove_prefix(
    map: &mut BTreeMap<Vec<u8>, Vec<u8>>,
    prefix: &[u8],
    limit: Option<u32>,
) -> RemovalReport {
    let matching: Vec<Vec<u8>> = map
        .range::<[u8], _>((Bound::Included(prefix), Bound::Unbounded))
        .take_while(|(key, _)| key.starts_with(prefix))
        .map(|(key, _)| key.clone())
        .collect();
    let remove_count = match limit {
        Some(limit) => matching.len().min(usize::try_from(limit).unwrap()),
        None => matching.len(),
    };
    for key in &matching[..remove_count] {
        let _ = map.remove(key);
    }
    let maybe_cursor = matching.get(remove_count).cloned();
    let count = u32::try_from(remove_count).unwrap();
    RemovalReport { maybe_cursor, backend: count, unique: count, loops: count }
}

fn bounds_inverted(from: Bound<&[u8]>, to: Bound<&[u8]>) -> bool {
    match (from, to) {
        (Bound::Included(start), Bound::Included(end)) => start > end,
        (Bound::Included(start) | Bound::Excluded(start), Bound::Excluded(end))
        | (Bound::Excluded(start), Bound::Included(end)) => start >= end,
        (Bound::Unbounded, _) | (_, Bound::Unbounded) => false,
    }
}
