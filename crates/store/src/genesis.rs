//! Genesis storage and its authenticated tries.

use core::ops::Bound;
use std::collections::{BTreeMap, btree_map, hash_map};
use std::sync::Arc;

use hash_db::Prefix;
use shukuzo_core::merkle::StorageBytes;
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::{DefaultError, TrieBackendStorage};
use sp_storage::{ChildInfo, StateVersion, Storage, StorageChild, StorageMap, well_known_keys};

use crate::nodes::head::{self, Head, HeadTrie, Payload, Trie};
use crate::{Row, StoreError};

/// A state's sorted pairs and the tries built from exactly those pairs.
#[derive(Clone)]
pub struct Rooted {
    storage: Storage,
    version: StateVersion,
    head: Head,
}

impl core::fmt::Debug for Rooted {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Rooted").field("root", &self.root()).finish_non_exhaustive()
    }
}

impl Rooted {
    /// Builds the tries under the SDK layout, rejecting a supplied child root that disagrees
    /// with its rows.
    pub fn try_new(mut storage: Storage, version: StateVersion) -> Result<Self, StoreError> {
        let mut children = BTreeMap::new();
        #[expect(
            clippy::iter_over_hash_type,
            reason = "the children are collected into a BTreeMap"
        )]
        for (key, child) in &storage.children_default {
            if key != child.child_info.storage_key() {
                return Err(StoreError::from(sp_blockchain::Error::InvalidState));
            }
            if !child.data.is_empty() {
                let _ = children.insert(key.clone(), build(&child.data, version)?);
            }
        }
        let prefix = well_known_keys::CHILD_STORAGE_KEY_PREFIX;
        #[expect(clippy::disallowed_methods, reason = "the upper bound is unbounded")]
        for (key, value) in
            storage.top.range::<[u8], _>((Bound::Included(prefix), Bound::Unbounded))
        {
            if !well_known_keys::is_child_storage_key(key) {
                break;
            }
            let trie = key
                .strip_prefix(well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX)
                .and_then(|key| children.get(key));
            if trie.map(|trie| trie.root().as_bytes()) != Some(value.as_slice()) {
                return Err(StoreError::from(sp_blockchain::Error::InvalidState));
            }
        }
        for (key, trie) in &children {
            let key = ChildInfo::new_default(key).prefixed_storage_key().into_inner();
            let _ = storage.top.insert(key, Vec::from(trie.root().as_bytes()));
        }
        let head = Head { main: build(&storage.top, version)?, children: Arc::new(children) };
        Ok(Self { storage, version, head })
    }

    /// The root authenticated by the genesis header.
    pub const fn root(&self) -> H256 {
        *self.head.main.root()
    }

    /// The layout of the state's values.
    pub const fn version(&self) -> StateVersion {
        self.version
    }

    /// The pairs, including each nonempty child's root.
    pub const fn pairs(&self) -> &Storage {
        &self.storage
    }

    #[cfg(any(test, feature = "testing"))]
    /// Takes the pairs without retaining their tries.
    pub fn into_storage(self) -> Storage {
        self.storage
    }

    pub(crate) fn into_rows(self) -> (Rows, Head) {
        (rows(self.storage, self.version), self.head)
    }
}

fn build(pairs: &StorageMap, version: StateVersion) -> Result<Trie, StoreError> {
    Trie::build(
        pairs.iter().map(|(key, value)| Ok((key.clone(), head::form(version, value)))),
        HeadTrie::Full,
    )
}

impl TrieBackendStorage<BlakeTwo256> for Rooted {
    fn get(&self, key: &H256, prefix: Prefix<'_>) -> Result<Option<Vec<u8>>, DefaultError> {
        self.head.node(self, key, &prefix).map_err(|error| shukuzo_core::error::report(&error))
    }
}

pub(crate) struct Pairs<'state> {
    map: &'state StorageMap,
    version: StateVersion,
}

impl head::Source for Rooted {
    type Rows<'state> = Pairs<'state>;

    fn rows<'state>(&'state self, child: Option<&'state ChildInfo>) -> Pairs<'state> {
        let map = match child {
            None => &self.storage.top,
            Some(child) => {
                &self
                    .storage
                    .children_default
                    .get(child.storage_key())
                    .expect("each child trie was built from its storage entry")
                    .data
            }
        };
        Pairs { map, version: self.version }
    }
}

impl head::Rows for Pairs<'_> {
    fn first(
        &self,
        path: &[u8],
        nibbles: usize,
        after: Option<&[u8]>,
    ) -> Result<Option<(Vec<u8>, Payload)>, StoreError> {
        let (start, end) = head::bounds(path, nibbles, after);
        let bounds = (start.as_ref().map(Vec::as_slice), end.as_ref().map(Vec::as_slice));
        if crate::store::inverted(&bounds.0, &bounds.1) {
            return Ok(None);
        }
        #[expect(clippy::disallowed_methods, reason = "inverted rejected reversed bounds above")]
        Ok(self
            .map
            .range::<[u8], _>(bounds)
            .next()
            .map(|(key, value)| (key.clone(), head::form(self.version, value))))
    }

    fn value(&self, key: &[u8]) -> Result<Vec<u8>, StoreError> {
        self.map.get(key).cloned().ok_or(StoreError::MissingRecord)
    }
}

/// Rows from the genesis storage derived by `Request::try_from_input`.
pub fn rows(storage: Storage, version: StateVersion) -> Rows {
    Rows {
        version,
        top: storage.top.into_iter(),
        children: storage.children_default.into_values(),
        child: None,
    }
}

/// The rows of the genesis storage: the main rows, then each child trie's rows. The order of
/// children is immaterial because each has its own trie.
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
