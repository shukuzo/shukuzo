use core::fmt;
use core::ops::Bound;
use std::borrow::Cow;

use hash_db::{HashDB, Prefix};
use shukuzo_core::error::report;
use shukuzo_core::merkle::{EMPTY_TRIE_ROOT, Entry, Key, StorageBytes};
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::backend::AsTrieBackend;
use sp_state_machine::{
    Backend, BackendTransaction, IterArgs, StateMachineStats, StorageIterator, StorageKey,
    StorageValue, TrieBackend, TrieBackendStorage, UsageInfo,
};
use sp_storage::{ChildInfo, StateVersion};
use sp_trie::{LayoutV1, MerkleValue};

use crate::StoreError;
use crate::nodes::delta::Delta;
use crate::state::{BlockTrie, FlatBacking, FlatStorage, OverlayEvent};
use crate::unfinalized::normalize;

/// The length of a block hash in bytes.
const BLOCK_HASH_LENGTH: usize = 32;

/// An iteration over one trie of a `BlockTrie`.
///
/// It owns its cursors over the flat table, the overlay at the state's head and the unfinalized
/// writes, so each step continues where the last ended and passes each overlay key once.
pub struct RawIter<S: TrieBackendStorage<BlakeTwo256>> {
    _storage: core::marker::PhantomData<fn() -> S>,
    prefix: StorageKey,
    /// The trie's rows from the iteration's start; `None` once iteration has ended.
    rows: Option<crate::state::Rows>,
    complete: bool,
}

impl<S: TrieBackendStorage<BlakeTwo256>> fmt::Debug for RawIter<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RawIter")
            .field("prefix", &self.prefix)
            .field("complete", &self.complete)
            .finish_non_exhaustive()
    }
}

impl<S: FlatBacking> StorageIterator<BlakeTwo256> for RawIter<S> {
    type Backend = BlockTrie<S>;
    type Error = StoreError;

    fn next_key(&mut self, _: &BlockTrie<S>) -> Option<Result<StorageKey, StoreError>> {
        match self.rows.as_mut()?.next_key() {
            Some(Ok(key)) if key.starts_with(&self.prefix) => Some(Ok(key)),
            Some(Err(error)) => {
                self.rows = None;
                Some(Err(error))
            }
            Some(Ok(_)) | None => {
                self.rows = None;
                self.complete = true;
                None
            }
        }
    }

    fn next_pair(
        &mut self,
        _: &BlockTrie<S>,
    ) -> Option<Result<(StorageKey, StorageValue), StoreError>> {
        match self.rows.as_mut()?.next() {
            Some(Ok((key, value))) if key.starts_with(&self.prefix) => Some(Ok((key, value.bytes))),
            Some(Err(error)) => {
                self.rows = None;
                Some(Err(error))
            }
            Some(Ok(_)) | None => {
                self.rows = None;
                self.complete = true;
                None
            }
        }
    }

    fn was_complete(&self) -> bool {
        self.complete
    }
}

impl<S: TrieBackendStorage<BlakeTwo256>> fmt::Debug for BlockTrie<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BlockTrie").field("root", self.trie.root()).finish_non_exhaustive()
    }
}

/// Unwinds with `message` from a root the SDK's infallible root methods cannot return. The SDK's
/// `Ext` forces an abort around them, so a root that fails on a failed read or a damaged row
/// would end the process under the node's panic hook; returning the parent root instead would
/// match a header whose expected root is unchanged (SUBSTRATE.md section 14). This unwinds to the SDK's
/// host-function boundary, which reports `AbortedDueToTrap` to the Wasm executor and refuses
/// block execution.
#[expect(
    clippy::panic,
    reason = "the unwind is the refusal: it must reach the SDK's host-function boundary"
)]
pub(crate) fn refuse(message: &str) -> ! {
    let _unwind_guard = sp_panic_handler::AbortGuard::force_unwind();
    panic!("{message}")
}

impl<S: FlatBacking> BlockTrie<S> {
    /// One SDK trie update supplies both the root and its prefixed transaction records.
    pub(crate) fn apply(
        &self,
        child: Option<&ChildInfo>,
        changes: &[(&[u8], Option<&[u8]>)],
        version: StateVersion,
    ) -> Result<(H256, BackendTransaction<BlakeTwo256>), StoreError> {
        match child {
            None => {
                let (root, transaction, _) = crate::nodes::update::main_root(
                    self.trie.root(),
                    changes,
                    version,
                    &|hash: &H256, prefix: Prefix<'_>| self.flat().node(None, hash, &prefix),
                )?;
                Ok((root, transaction))
            }
            Some(child) => {
                let mut nodes = Delta::prefixed(|hash: &H256, prefix: Prefix<'_>| {
                    self.flat().node(Some(child), hash, &prefix)
                });
                let root = match self.flat().child_root(child)? {
                    Some(root) => root,
                    None => EMPTY_TRIE_ROOT,
                };
                let root = match version {
                    StateVersion::V0 => nodes.apply_child::<sp_trie::LayoutV0<BlakeTwo256>>(
                        child.keyspace(),
                        &root,
                        changes,
                    ),
                    StateVersion::V1 => {
                        nodes.apply_child::<LayoutV1<BlakeTwo256>>(child.keyspace(), &root, changes)
                    }
                }?;
                Ok((root, nodes.into_table()))
            }
        }
    }

    pub(crate) fn compute_root(
        &self,
        previous: Option<crate::nodes::update::TrieUpdate>,
        main: sp_state_machine::StorageCollection,
        children: sp_state_machine::ChildStorageCollection,
        version: StateVersion,
    ) -> Result<crate::nodes::update::TrieUpdate, StoreError> {
        self.flat().core().report(&crate::sync::Event::RootUpdated);
        crate::nodes::update::TrieUpdate::compute(
            self.trie.root(),
            previous,
            main,
            children,
            version,
            &|hash, prefix| self.flat().node(None, hash, &prefix),
        )
    }
}

/// Where a state reads a value that the store's value cache does not hold.
pub(crate) trait ValueSource {
    /// Hands `key`'s value in `child`, or in the main trie, to `receive`.
    fn resolve<T, R: FnMut(Option<StorageBytes<Cow<'_, [u8]>>>) -> Result<T, StoreError>>(
        &self,
        child: Option<&ChildInfo>,
        key: &[u8],
        receive: &mut R,
    ) -> Result<T, StoreError>;
}

impl FlatStorage {
    pub(crate) fn sample_reads(&self) {
        self.reads.sample_per_block();
    }

    pub(crate) fn with_storage<T>(
        &self,
        child: Option<&ChildInfo>,
        key: &[u8],
        receive: &mut impl FnMut(Option<StorageBytes<Cow<'_, [u8]>>>) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        self.cached(self, child, key, receive)
    }

    /// Hands `key`'s value in this state to `receive`: from the value cache, or read from
    /// `source` and cached once `source` has answered.
    pub(crate) fn cached<S: ValueSource, T>(
        &self,
        source: &S,
        child: Option<&ChildInfo>,
        key: &[u8],
        receive: &mut impl FnMut(Option<StorageBytes<Cow<'_, [u8]>>>) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        crate::probe::count(crate::probe::Site::StateOldValueRead, 1);
        let _read_guard = self.reads.start();
        let Some(at) = self.hash() else { return receive(None) };
        if let Some(result) = self.with_position(child, key, receive) {
            return result;
        }
        let child_key = child.map(ChildInfo::storage_key);
        let values = &self.core().values;
        // reason: a client's state exists only where its publication keeps its block, and its
        // lease keeps every removal from passing that block; a cached answer is the block's
        // immutable value.
        if let Some(outcome) = values.get(at, child_key, key) {
            return receive(outcome.map(|StorageBytes { hashed, bytes: value }| StorageBytes {
                hashed,
                bytes: Cow::Owned(value),
            }));
        }
        source.resolve(child, key, &mut |outcome| {
            values.insert(
                at,
                child_key,
                key,
                outcome.as_ref().map(StorageBytes::as_slice).as_ref(),
            );
            receive(outcome)
        })
    }

    /// Whether `key` holds a value in this state, answering cache hits without copying value bytes.
    pub(crate) fn cached_exists(
        &self,
        child: Option<&ChildInfo>,
        key: &[u8],
    ) -> Result<bool, StoreError> {
        crate::probe::count(crate::probe::Site::StateOldValueRead, 1);
        let _read_guard = self.reads.start();
        let Some(at) = self.hash() else { return Ok(false) };
        if let Some(result) = self.with_position(child, key, &mut |outcome| Ok(outcome.is_some())) {
            return result;
        }
        let child_key = child.map(ChildInfo::storage_key);
        let values = &self.core().values;
        if let Some(present) = values.exists(at, child_key, key) {
            return Ok(present);
        }
        self.resolve(child, key, &mut |outcome| {
            values.insert(
                at,
                child_key,
                key,
                outcome.as_ref().map(StorageBytes::as_slice).as_ref(),
            );
            Ok(outcome.is_some())
        })
    }

    /// The Blake2-256 hash of `key`'s value in this state, answering cache hits without copying
    /// value bytes.
    pub(crate) fn cached_hash(
        &self,
        child: Option<&ChildInfo>,
        key: &[u8],
    ) -> Result<Option<H256>, StoreError> {
        crate::probe::count(crate::probe::Site::StateOldValueRead, 1);
        let _read_guard = self.reads.start();
        let Some(at) = self.hash() else { return Ok(None) };
        if let Some(result) = self.with_position(child, key, &mut |outcome| {
            Ok(outcome.map(|value| digest_value(child, value.bytes.as_ref())))
        }) {
            return result;
        }
        let child_key = child.map(ChildInfo::storage_key);
        let values = &self.core().values;
        if let Some(outcome) = values.value_hash(at, child_key, key) {
            return Ok(record_cached_hash(child, outcome.as_ref()));
        }
        self.resolve(child, key, &mut |outcome| {
            values.insert(
                at,
                child_key,
                key,
                outcome.as_ref().map(StorageBytes::as_slice).as_ref(),
            );
            Ok(outcome.map(|value| digest_value(child, value.bytes.as_ref())))
        })
    }

    /// The hash of the block whose state this is; `None` before the first block.
    fn hash(&self) -> Option<&[u8; BLOCK_HASH_LENGTH]> {
        match &self.unfinalized {
            Some(applied) => Some(&applied.at.hash),
            None => self.at.as_ref().map(|at| &at.hash),
        }
    }

    /// `key`'s value in the state of `layers`, or absence where there are none; `merkle`, when
    /// given, answers absence.
    pub(crate) fn layered<T>(
        &self,
        layers: Option<super::kept::Layers<'_>>,
        merkle: Option<&shukuzo_core::merkle::MerkleValues>,
        child: Option<&ChildInfo>,
        key: &[u8],
        receive: &mut impl FnMut(Option<StorageBytes<Cow<'_, [u8]>>>) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        let Some(layers) = layers else { return receive(None) };
        super::kept::value_of(
            &self.publication,
            &self.chain.genesis_hash(),
            layers,
            merkle,
            &super::kept::Target { child, key },
            &mut shukuzo_core::memory::Charge::default(),
            receive,
        )
    }
}

impl ValueSource for FlatStorage {
    /// `key`'s value in this state, from its held part or the files beneath.
    fn resolve<T, R: FnMut(Option<StorageBytes<Cow<'_, [u8]>>>) -> Result<T, StoreError>>(
        &self,
        child: Option<&ChildInfo>,
        key: &[u8],
        receive: &mut R,
    ) -> Result<T, StoreError> {
        self.overlay().reach(crate::probe::Site::Overlay(OverlayEvent::Classified));
        self.layered(self.layers(self.branch()), self.held_merkle(), child, key, receive)
    }
}

impl<S: FlatBacking> Backend<BlakeTwo256> for BlockTrie<S> {
    type Error = StoreError;
    type TrieBackendStorage = S;
    type RawIter = RawIter<S>;

    fn storage(&self, key: &[u8]) -> Result<Option<StorageValue>, StoreError> {
        self.flat()
            .with_storage(None, key, &mut |value| Ok(value.map(|value| value.bytes.into_owned())))
    }

    fn storage_hash(&self, key: &[u8]) -> Result<Option<H256>, StoreError> {
        // reason: the SDK BackendRuntimeCode asks storage_hash(CODE) on every call; the captured
        // code-history identity avoids hashing the blob and refuses a state lacking that identity.
        if key == sp_storage::well_known_keys::CODE {
            return self.flat().code_hash();
        }
        if let Key::Short(_) = Entry::of(key)
            && self.flat().held_merkle().is_some()
        {
            return Ok(self.flat().held_merkle().and_then(|merkle| merkle_hash(merkle, key)));
        }
        self.flat().cached_hash(None, key)
    }

    fn closest_merkle_value(&self, key: &[u8]) -> Result<Option<MerkleValue<H256>>, StoreError> {
        let mut nodes = Delta::over(
            |hash: &H256, prefix: Prefix<'_>| self.flat().node(None, hash, &prefix),
            self.flat().core().hasher,
        );
        let hashes: &dyn HashDB<BlakeTwo256, Vec<u8>> = &nodes;
        let value = sp_trie::read_trie_first_descendant_value::<LayoutV1<BlakeTwo256>, _>(
            &hashes,
            self.trie.root(),
            key,
            None,
            None,
        );
        nodes.result(value)
    }

    fn child_closest_merkle_value(
        &self,
        child_info: &ChildInfo,
        key: &[u8],
    ) -> Result<Option<MerkleValue<H256>>, StoreError> {
        let Some(root) = self.flat().child_root(child_info)? else { return Ok(None) };
        let mut nodes = Delta::over(
            |hash: &H256, prefix: Prefix<'_>| self.flat().node(None, hash, &prefix),
            self.flat().core().hasher,
        );
        let hashes: &dyn HashDB<BlakeTwo256, Vec<u8>> = &nodes;
        let value = sp_trie::read_child_trie_first_descendant_value::<LayoutV1<BlakeTwo256>, _>(
            child_info.keyspace(),
            &hashes,
            &root,
            key,
            None,
            None,
        );
        nodes.result(value)
    }

    fn child_storage(
        &self,
        child_info: &ChildInfo,
        key: &[u8],
    ) -> Result<Option<StorageValue>, StoreError> {
        self.flat().with_storage(Some(child_info), key, &mut |value| {
            Ok(value.map(|value| value.bytes.into_owned()))
        })
    }

    fn child_storage_hash(
        &self,
        child_info: &ChildInfo,
        key: &[u8],
    ) -> Result<Option<H256>, StoreError> {
        self.flat().cached_hash(Some(child_info), key)
    }

    fn exists_storage(&self, key: &[u8]) -> Result<bool, StoreError> {
        self.flat().cached_exists(None, key)
    }

    fn exists_child_storage(&self, child_info: &ChildInfo, key: &[u8]) -> Result<bool, StoreError> {
        self.flat().cached_exists(Some(child_info), key)
    }

    fn next_storage_key(&self, key: &[u8]) -> Result<Option<StorageKey>, StoreError> {
        self.flat().next_key(None, key)
    }

    fn next_child_storage_key(
        &self,
        child_info: &ChildInfo,
        key: &[u8],
    ) -> Result<Option<StorageKey>, StoreError> {
        self.flat().next_key(Some(child_info), key)
    }

    fn full_storage_root<'changes>(
        &self,
        delta: impl Iterator<Item = (&'changes [u8], Option<&'changes [u8]>)>,
        child_deltas: impl Iterator<
            Item = (
                &'changes ChildInfo,
                impl Iterator<Item = (&'changes [u8], Option<&'changes [u8]>)>,
            ),
        >,
        state_version: StateVersion,
    ) -> (H256, BackendTransaction<BlakeTwo256>) {
        self.flat().core().report(&crate::sync::Event::RootRequested);
        let (main, children) = crate::nodes::update::normalized(
            delta.map(|(key, value)| (Vec::from(key), value.map(Vec::from))).collect(),
            child_deltas
                .map(|(child, child_delta)| {
                    (
                        Vec::from(child.storage_key()),
                        child_delta
                            .map(|(key, value)| (Vec::from(key), value.map(Vec::from)))
                            .collect(),
                    )
                })
                .collect(),
        );
        let key = crate::nodes::update::Key::new(self.trie.root(), state_version);
        crate::prepare::root_result(
            self.computed.as_deref(),
            &key,
            main,
            children,
            |previous, main, children| self.compute_root(previous, main, children, state_version),
        )
    }

    fn storage_root<'changes>(
        &self,
        delta: impl Iterator<Item = (&'changes [u8], Option<&'changes [u8]>)>,
        state_version: StateVersion,
    ) -> (H256, BackendTransaction<BlakeTwo256>) {
        let mut delta: Vec<_> = delta.collect();
        normalize(&mut delta, core::mem::swap);

        let (root, transaction) = match self.apply(None, &delta, state_version) {
            Ok(result) => result,
            Err(error) => refuse(&format!("storage_root: {}", report(&error))),
        };
        (root, transaction)
    }

    fn child_storage_root<'changes>(
        &self,
        child_info: &ChildInfo,
        delta: impl Iterator<Item = (&'changes [u8], Option<&'changes [u8]>)>,
        state_version: StateVersion,
    ) -> (H256, bool, BackendTransaction<BlakeTwo256>) {
        let empty = EMPTY_TRIE_ROOT;
        let mut delta: Vec<_> = delta.collect();
        normalize(&mut delta, core::mem::swap);

        let (root, transaction) = match self.apply(Some(child_info), &delta, state_version) {
            Ok(result) => result,
            Err(error) => refuse(&format!(
                "child_storage_root: update entry {:?}: {}",
                child_info.prefixed_storage_key().as_slice(),
                report(&error)
            )),
        };
        (root, root == empty, transaction)
    }

    fn raw_iter(&self, args: IterArgs<'_>) -> Result<Self::RawIter, StoreError> {
        let prefix = match args.prefix {
            Some(prefix) => prefix,
            None => &[],
        };
        let to = match crate::state::prefix_end(prefix, Vec::from) {
            Some(end) => Bound::Excluded(end),
            None => Bound::Unbounded,
        };
        let prefix = Vec::from(prefix);
        let from = match args.start_at {
            Some(start) if start >= prefix.as_slice() && args.start_at_exclusive => {
                Bound::Excluded(Vec::from(start))
            }
            Some(start) if start >= prefix.as_slice() => Bound::Included(Vec::from(start)),
            Some(_) | None => Bound::Included(prefix.clone()),
        };
        let rows = self.flat().owned_rows(
            args.child_info.as_ref(),
            &(from.as_ref().map(Vec::as_slice), to.as_ref().map(Vec::as_slice)),
        )?;
        Ok(RawIter {
            _storage: core::marker::PhantomData,
            prefix,
            rows: Some(rows),
            complete: false,
        })
    }

    fn register_overlay_stats(&self, _: &StateMachineStats) {}

    fn usage_info(&self) -> UsageInfo {
        UsageInfo::empty()
    }

    // reason: `wipe`, `commit`, `read_write_count`, `reset_read_write_count`, `proof_size`,
    // `get_read_and_written_keys`, `get_whitelist` and `set_whitelist` keep the trait's defaults,
    // as the SDK node's state, `sc_client_db`'s `RecordStatsState`, does. Only the
    // `frame-benchmarking` host interface calls them, which `HostFunctions` carries
    // because Finney's genesis code imports it, so a call reaching one fails exactly as on
    // Subtensor's own node (`benchmarking_methods_match_sdk_state`).
}

/// The hash of `key`'s value in `merkle`, when `merkle` holds the key.
fn merkle_hash(merkle: &shukuzo_core::merkle::MerkleValues, key: &[u8]) -> Option<H256> {
    let at = merkle.position(key)?;
    let element = merkle.elements().get(at).expect("a position names an element");
    Some(match element.value() {
        StorageBytes { hashed: true, bytes: hash } => H256::from_slice(hash),
        StorageBytes { hashed: false, bytes: value } => BlakeTwo256::hash(value),
    })
}

/// The hash of a stored value.
fn hash_value(value: &[u8]) -> H256 {
    crate::probe::count(crate::probe::Site::StorageHashedBytes, value.len());
    BlakeTwo256::hash(value)
}

fn digest_value(child: Option<&ChildInfo>, value: &[u8]) -> H256 {
    if child.is_none() { hash_value(value) } else { BlakeTwo256::hash(value) }
}

fn record_cached_hash(child: Option<&ChildInfo>, outcome: Option<&(usize, H256)>) -> Option<H256> {
    let &(length, digest) = outcome?;
    if child.is_none() {
        crate::probe::count(crate::probe::Site::StorageHashedBytes, length);
    }
    Some(digest)
}

impl<S: FlatBacking> AsTrieBackend<BlakeTwo256> for BlockTrie<S> {
    type TrieBackendStorage = S;

    fn as_trie_backend(&self) -> &TrieBackend<S, BlakeTwo256> {
        &self.trie
    }
}

#[cfg(test)]
pub(crate) mod tests {
    const BLOCKS_PER_FILE: u32 = 32;

    use core::time::Duration;
    use std::collections::{BTreeMap, BTreeSet};
    use std::io::{Read as _, Seek as _, Write as _};
    use std::process::{Command, Stdio};
    use std::sync::Arc;
    use std::time::Instant;

    // claim(imports): the test module is its own module, so this declaration cannot join the file's own
    use hash_db::EMPTY_PREFIX;
    use parity_scale_codec::Encode as _;
    use parking_lot::Mutex;
    use redb::{ReadableDatabase as _, ReadableTable as _, ReadableTableMetadata as _};
    use sc_client_api::backend::{BlockImportOperation as _, NewBlockState, TrieCacheContext};
    use sc_client_api::{Backend as _, HeaderBackend as _};
    use shukuzo_core::block::Header;
    use shukuzo_test_support::spec;
    use sp_core::traits::{CallContext, CodeExecutor as _, RuntimeCode, WrappedRuntimeCode};
    // claim(imports): the test module is its own module, so this declaration cannot join the file's own
    use sp_runtime::traits::Header as _;
    // claim(imports): the test module is its own module, so this declaration cannot join the file's own
    use sp_state_machine::{
        Ext, InMemoryBackend, OverlayedChanges, StorageCollection, TrieBackendBuilder,
        prove_child_read_on_trie_backend, prove_range_read_with_child_with_size_on_trie_backend,
        prove_read_on_trie_backend,
    };

    use super::*;
    // claim(imports): the test module is its own module, so this declaration cannot join the file's own
    use crate::Unfinalized;
    use crate::store::tests::open;
    // claim(imports): the test module is its own module, so this declaration cannot join the file's own
    use crate::unfinalized::Materialized;

    #[test]
    fn root_transactions_are_sdk_records() {
        let directory = shukuzo_test_utils::directory::scratch();
        let (store, sdk, child) = prefix_store(
            directory.path(),
            vec![
                ([&[0x71; 32][..], &[0x10]].concat(), Some(vec![1; 40])),
                ([&[0x71; 32][..], &[0x20]].concat(), Some(vec![2; 40])),
            ],
        );
        let state = store.state().unwrap();
        let main = [([&[0x71; 32][..], &[0x10]].concat(), Some(vec![3; 80]))];
        let children = [(
            child,
            [([&[0x71; 32][..], &[0x20]].concat(), None), (b"new".to_vec(), Some(vec![4; 80]))],
        )];
        for version in [StateVersion::V0, StateVersion::V1] {
            let (actual, mut transaction) = state.full_storage_root(
                main.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                children.iter().map(|(child, delta)| {
                    (child, delta.iter().map(|(key, value)| (key.as_slice(), value.as_deref())))
                }),
                version,
            );
            let (expected, mut sdk_transaction) = sdk.full_storage_root(
                main.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                children.iter().map(|(child, delta)| {
                    (child, delta.iter().map(|(key, value)| (key.as_slice(), value.as_deref())))
                }),
                version,
            );
            assert_eq!(actual, expected);
            assert_eq!(
                transaction.drain(),
                sdk_transaction.drain(),
                "actual SDK records, namespaces and counts"
            );
        }
    }

    #[test]
    fn covered_branch_miss_is_sdk_incomplete_database() {
        let directory = shukuzo_test_utils::directory::scratch();
        let entry = [0x42; 32];
        let key = |suffix| [entry.as_slice(), &[suffix]].concat();
        let (store, sdk, _) = prefix_store(
            directory.path(),
            (0x10..=0x20).map(|suffix| (key(suffix), Some(vec![suffix; 40]))).collect(),
        );
        let probe = key(0x10);
        let (missing_key, missing) = requested(&sdk, &[])
            .into_iter()
            .filter_map(|((hash, bytes, nibble), value)| {
                let value = value?;
                let under = probe.starts_with(&bytes)
                    && match nibble {
                        Some(nibble) => {
                            probe.get(bytes.len()).is_some_and(|byte| byte & 0xF0 == nibble)
                        }
                        None => true,
                    };
                (under
                    && bytes.len() >= 32
                    && matches!(
                        <sp_trie::NodeCodec<BlakeTwo256> as trie_db::NodeCodec>::decode_plan(
                            &value
                        ),
                        Ok(trie_db::node::NodePlan::NibbledBranch { .. })
                    ))
                .then(|| {
                    (
                        bytes.len() * 2 + usize::from(nibble.is_some()),
                        (sp_trie::prefixed_key::<BlakeTwo256>(&hash, (&bytes, nibble)), hash),
                    )
                })
            })
            .min_by_key(|(depth, _)| *depth)
            .expect("an SDK branch at a declared position")
            .1;
        crate::store::tests::stated(&store, |write| {
            assert!(
                write
                    .open_table(crate::nodes::branches::BRANCHES)
                    .unwrap()
                    .remove(missing_key.as_slice())
                    .unwrap()
                    .is_some()
            );
        });
        crate::nodes::tests::clear(store.nodes());
        let state = store.state().unwrap();
        assert_eq!(
            state.as_trie_backend().storage(&probe),
            Err(format!(
                "Trie lookup error: {}",
                sp_trie::TrieError::<LayoutV1<BlakeTwo256>>::IncompleteDatabase(missing)
            )),
            "covered misses use the SDK missing-node error"
        );
    }

    #[test]
    fn shared_leading_nibble_leaf_misses_reconstruct() {
        let directory = shukuzo_test_utils::directory::scratch();
        let entry = [0x42; 32];
        let keys = [0x11, 0x12].map(|suffix| [entry.as_slice(), &[suffix]].concat());
        let (store, sdk, _) = prefix_store(
            directory.path(),
            keys.iter().map(|key| (key.clone(), Some(vec![8; 40]))).collect(),
        );
        crate::nodes::tests::clear(store.nodes());
        let state = store.state().unwrap();
        for key in keys {
            assert_eq!(state.as_trie_backend().storage(&key).unwrap(), sdk.storage(&key).unwrap());
        }
    }

    type Collections = Vec<(Option<ChildInfo>, StorageCollection)>;
    /// Each node read by its hash and prefix.
    type Requested = BTreeMap<(H256, Vec<u8>, Option<u8>), Option<Vec<u8>>>;
    /// The directory of a store, its states beside the SDK's, and its child tries.
    type TrieStates = (
        shukuzo_test_utils::directory::Scratch,
        Vec<(BlockTrie<FlatStorage>, InMemoryBackend<BlakeTwo256>)>,
        [ChildInfo; 2],
    );
    /// The pairs and keys of one iteration, each with whether it completed.
    type Iteration = (Vec<(Vec<u8>, Vec<u8>)>, bool, Vec<Vec<u8>>, bool);

    /// `length` deterministic bytes drawn from `seed`.
    pub(crate) fn bytes(seed: &[u8], length: usize) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(length + 32);
        for counter in 0u32.. {
            if bytes.len() >= length {
                break;
            }
            bytes.extend(sp_crypto_hashing::blake2_256(&[seed, &counter.to_le_bytes()].concat()));
        }
        bytes.truncate(length);
        bytes
    }

    /// A value whose length crosses the V1 inline threshold for some keys and not for others.
    pub(crate) fn value(key: &[u8], salt: &[u8]) -> Vec<u8> {
        let lengths = [0, 1, 31, 32, 33, 40, 100];
        let seed = [key, salt].concat();
        let length = lengths[usize::from(bytes(&seed, 1)[0]) % lengths.len()];
        bytes(&[&seed[..], b"value"].concat(), length)
    }

    pub(crate) fn choice(key: &[u8], salt: &[u8], modulus: u8) -> u8 {
        bytes(&[key, salt].concat(), 1)[0] % modulus
    }

    /// Keys under 32-byte entry prefixes, two of which share 31 bytes, with suffixes that are
    /// prefixes of each other, and short keys that prefix no other key.
    pub(crate) fn top() -> Vec<Vec<u8>> {
        let mut shared = [0x10; 32];
        shared[31] = 0x11;
        let entries = [[0x10; 32], shared, [0x26; 32], [0xFF; 32]]
            .into_iter()
            .map(|entry| entry.to_vec())
            .chain([bytes(b"entry", 32)]);
        let mut keys = BTreeSet::new();
        for entry in entries {
            for index in 0u8..24 {
                let suffix = bytes(&[&entry[..], &[index]].concat(), 48);
                let length = [0, 1, 2, 16, 32, 48][usize::from(index) % 6];
                let _ = keys.insert([&entry[..], &suffix[..length]].concat());
                let _ = keys.insert([&entry[..], &suffix[..length / 2]].concat());
            }
        }
        keys.extend([b":test-code".to_vec(), b":test-pages".to_vec(), vec![5, 6]]);
        keys.into_iter().collect()
    }

    /// Child keys including the empty key, with keys that are prefixes of each other.
    pub(crate) fn child_keys(child: &ChildInfo) -> Vec<Vec<u8>> {
        let keyspace = child.storage_key();
        let mut keys = BTreeSet::from([Vec::new()]);
        for index in 0u8..40 {
            let key = bytes(&[keyspace, &[index]].concat(), usize::from(index % 9) * 5);
            let _ = keys.insert(key[..key.len() / 3].to_vec());
            let _ = keys.insert(key);
        }
        keys.into_iter().collect()
    }

    /// Every key of every trie, its neighbours and its prefixes.
    fn probes(keys: &BTreeSet<Vec<u8>>) -> BTreeSet<Vec<u8>> {
        let mut probes = BTreeSet::from([Vec::new(), vec![0], vec![0xFF; 40], vec![0x99]]);
        for key in keys {
            let _ = probes.insert(key.clone());
            let _ = probes.insert([&key[..], &[0]].concat());
            for length in [1, key.len().saturating_sub(1), 31, 32, 33] {
                let _ = probes.insert(key[..length.min(key.len())].to_vec());
            }
            if let Some((last, rest)) = key.split_last() {
                let _ = probes.insert([rest, &[last.wrapping_add(1)]].concat());
            }
        }
        probes
    }

    fn args<'a>(
        child: Option<&ChildInfo>,
        prefix: Option<&'a [u8]>,
        start_at: Option<&'a [u8]>,
        start_at_exclusive: bool,
    ) -> IterArgs<'a> {
        let mut args = IterArgs::default();
        args.child_info = child.cloned();
        args.prefix = prefix;
        args.start_at = start_at;
        args.start_at_exclusive = start_at_exclusive;
        args
    }

    /// The pairs `args` selects, in order.
    fn pairs<B: Backend<BlakeTwo256>>(backend: &B, args: IterArgs<'_>) -> Vec<(Vec<u8>, Vec<u8>)> {
        backend.pairs(args).unwrap().collect::<Result<Vec<_>, _>>().unwrap()
    }

    fn iterate<'a, B: Backend<BlakeTwo256>>(
        backend: &B,
        args: impl Fn() -> IterArgs<'a>,
    ) -> Iteration {
        let mut pairs = backend.raw_iter(args()).unwrap();
        let mut yielded = Vec::new();
        while let Some(pair) = pairs.next_pair(backend) {
            yielded.push(pair.unwrap());
        }
        assert!(pairs.next_pair(backend).is_none());
        assert!(pairs.next_pair(backend).is_none());
        let mut keys = backend.raw_iter(args()).unwrap();
        let mut named = Vec::new();
        while let Some(key) = keys.next_key(backend) {
            named.push(key.unwrap());
        }
        assert!(keys.next_key(backend).is_none());
        assert!(keys.next_key(backend).is_none());
        let mut mixed = backend.raw_iter(args()).unwrap();
        for (index, expected) in yielded.iter().enumerate() {
            if index % 2 == 0 {
                assert_eq!(mixed.next_key(backend).unwrap().unwrap(), expected.0);
            } else {
                assert_eq!(mixed.next_pair(backend).unwrap().unwrap(), *expected);
            }
        }
        assert!(mixed.next_key(backend).is_none());
        assert!(mixed.next_pair(backend).is_none());
        assert_eq!(mixed.was_complete(), pairs.was_complete());
        (yielded, pairs.was_complete(), named, keys.was_complete())
    }

    fn prefix_store(
        path: &std::path::Path,
        values: StorageCollection,
    ) -> (Arc<crate::Store>, InMemoryBackend<BlakeTwo256>, ChildInfo) {
        let child = ChildInfo::new_default(b"prefix");
        let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
        sdk.insert(vec![(None, values.clone()), (Some(child.clone()), values)], StateVersion::V1);
        let header = Header {
            number: 1,
            parent_hash: H256::zero(),
            state_root: *sdk.root(),
            extrinsics_root: H256::zero(),
            digest: Default::default(),
        };
        let store = open(path, &[spec::fork(0, (header.hash(), header.number))]);
        let finalized = store
            .chain()
            .authority_set()
            .advance(core::slice::from_ref(&header), None)
            .unwrap()
            .unwrap();
        let _ = {
            let _import = store.import_lock().write();
            store.bootstrap(
                shukuzo_test_support::rows!(
                    crate,
                    &sdk,
                    core::slice::from_ref(&child),
                    StateVersion::V1
                )
                .into_iter(),
                &finalized,
                None,
            )
        }
        .unwrap();
        (store, sdk, child)
    }

    /// A map of 2,000 keys under one 32-byte prefix, bootstrapped at the head.
    fn map_store(path: &std::path::Path) -> (Arc<crate::Store>, Vec<Vec<u8>>) {
        let keys: Vec<_> = (0..2000_u32)
            .map(|index| [[0x42; 32].as_slice(), &index.to_be_bytes()].concat())
            .collect();
        let values = keys.iter().map(|key| (key.clone(), Some(value(key, b"map")))).collect();
        let (store, _, _) = prefix_store(path, values);
        (store, keys)
    }

    #[test]
    fn opening_a_map_reads_one_row_for_its_first_key() {
        let directory = shukuzo_test_utils::directory::scratch();
        let (store, keys) = map_store(directory.path());
        let state = store.state().unwrap();
        let prefix = [0x42; 32];
        let merged = || crate::probe::tests::counted(crate::probe::Site::MergedRows);
        crate::probe::tests::clear(crate::probe::Site::MergedRows);
        let mut iter = state.raw_iter(args(None, Some(&prefix), None, false)).unwrap();
        assert_eq!(iter.next_key(&state).unwrap().unwrap(), keys[0]);
        assert_eq!(merged(), 1, "the first key merged {} rows", merged());
        let mut returned = 1;
        while let Some(key) = iter.next_key(&state) {
            assert_eq!(key.unwrap(), keys[returned]);
            returned += 1;
            assert!(merged() <= 2 * returned + 1, "{returned} keys merged {} rows", merged());
        }
        assert_eq!(returned, keys.len());
    }

    /// A map of 300 keys bootstrapped at the first block, and a store whose finalized head is the
    /// next block, so the first block's state reads kept files.
    fn kept_map(path: &std::path::Path) -> (Arc<crate::Store>, H256, StorageCollection) {
        let values: Vec<_> = (0..300_u32)
            .map(|index| {
                let key = [[0x42; 32].as_slice(), &index.to_be_bytes()].concat();
                let value = value(&key, b"kept");
                (key, Some(value))
            })
            .collect();
        let chain = crate::store::tests::Signed::bootstrapped(vec![(None, values.clone())]);
        let store = chain.open(path, None);
        let (header, changes) = chain.child(&store, &chain.headers[0], (b"later", vec![9]), &[]);
        crate::store::tests::import(&store, &header, changes, Vec::new(), NewBlockState::Best)
            .unwrap();
        crate::store::tests::finalize(&store, &[&header], chain.justify(&header), Vec::new())
            .unwrap();
        crate::store::tests::drain(&store);
        (store, chain.headers[0].hash(), values)
    }

    fn state_at(store: &crate::Store, hash: H256) -> BlockTrie<FlatStorage> {
        sc_client_api::backend::Backend::state_at(store, hash, TrieCacheContext::Untrusted).unwrap()
    }

    #[test]
    fn advancing_during_a_visit_keeps_the_old_answer_lent() {
        let directory = shukuzo_test_utils::directory::scratch();
        let (store, keys) = map_store(directory.path());
        let state = store.state().unwrap();
        let flat = state.flat();
        let first = state.next_storage_key(&keys[0]).unwrap().unwrap();
        let second = flat
            .with_position(None, &first, &mut |positioned| {
                let second = state.next_storage_key(&first)?.unwrap();
                assert_eq!(positioned.unwrap().bytes.as_ref(), value(&first, b"map"));
                Ok(second)
            })
            .unwrap()
            .unwrap();
        assert_eq!(second, keys[2]);
        assert!(flat.with_position(None, &first, &mut |_| Ok(())).is_none());
        assert_eq!(state.storage(&second).unwrap(), Some(value(&second, b"map")));
    }

    #[test]
    fn next_key_crosses_an_entry_deleted_by_a_held_block() {
        let directory = shukuzo_test_utils::directory::scratch();
        let removed = [0x40; 33].to_vec();
        let next = [0x50; 33].to_vec();
        let values = vec![(removed.clone(), Some(vec![1])), (next.clone(), Some(vec![2]))];
        let chain = crate::store::tests::Signed::bootstrapped(vec![(None, values.clone())]);
        let store = chain.open(directory.path(), None);
        let parent = &chain.headers[0];
        let writes: StorageCollection = vec![(removed, None)];
        let (mut header, _) = chain.child(&store, parent, (b"later", vec![9]), &[]);
        header.state_root = state_at(&store, parent.hash())
            .storage_root(
                writes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                StateVersion::V1,
            )
            .0;
        crate::store::tests::import(
            &store,
            &header,
            writes.clone(),
            Vec::new(),
            NewBlockState::Best,
        )
        .unwrap();
        let state = state_at(&store, header.hash());
        let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
        sdk.insert(vec![(None, values)], StateVersion::V1);
        sdk.insert(vec![(None, writes)], StateVersion::V1);
        let start = [0x40; 32];
        let (answer, reads) =
            crate::state::kept::reads::tests::measure(|| state.next_storage_key(&start).unwrap());
        assert_eq!(answer, sdk.next_storage_key(&start).unwrap());
        assert_eq!(answer.as_ref(), Some(&next));
        assert_eq!(reads.held_seeks, 1);
        assert_eq!(state.storage(&next).unwrap(), sdk.storage(&next).unwrap());
    }

    #[test]
    fn repeated_reads_at_a_file_position_do_not_reopen_it() {
        let directory = shukuzo_test_utils::directory::scratch();
        let (store, hash, values) = kept_map(directory.path());
        let state = state_at(&store, hash);
        let mut at = values[0].0.clone();
        for (key, value) in &values[1..6] {
            let next = state.next_storage_key(&at).unwrap().unwrap();
            assert_eq!(&next, key);
            let native_reads = crate::state::kept::tests::watch_native_reads();
            crate::probe::tests::clear(crate::probe::Site::ValueRead);
            assert_eq!(state.storage(&next).unwrap().as_ref(), value.as_ref());
            assert_eq!(state.storage(&next).unwrap().as_ref(), value.as_ref());
            assert_eq!(crate::probe::tests::counted(crate::probe::Site::ValueRead), 0);
            assert_eq!(native_reads.get(), (0, 0, 0, 0));
            at = next;
        }
    }

    #[test]
    fn key_iteration_over_kept_files_reconstructs_no_value() {
        let directory = shukuzo_test_utils::directory::scratch();
        let (store, hash, values) = kept_map(directory.path());
        let state = state_at(&store, hash);
        let prefix = [0x42; 32];
        let native_reads = crate::state::kept::tests::watch_native_reads();
        let mut iter = state.raw_iter(args(None, Some(&prefix), None, false)).unwrap();
        for (key, _) in &values {
            assert_eq!(&iter.next_key(&state).unwrap().unwrap(), key);
        }
        assert!(iter.next_key(&state).is_none());
        let (bytes, pages, _, _) = native_reads.get();
        assert!(bytes > 0, "the keys come from kept files");
        // A paged region's keys share its one page here with their short values; a key cursor
        // decodes that page and nothing else.
        assert_eq!(pages, 1, "key iteration decoded {pages} pages");
    }

    /// The rows the merge examines in a walk at the head over a map of `keys` keys, all written
    /// in the drained block, which bounds them out of the open range's key index: flat state
    /// serves every row.
    fn head_walk(keys: u32) -> usize {
        let directory = shukuzo_test_utils::directory::scratch();
        let chain = crate::store::tests::Signed::bootstrapped(vec![]);
        let store = chain.open(directory.path(), None);
        let changes: StorageCollection = (0..keys)
            .map(|index| {
                let key = [[0x42; 32].as_slice(), &index.to_be_bytes()].concat();
                let value = value(&key, b"kept");
                (key, Some(value))
            })
            .collect();
        let (mut header, _) = chain.child(&store, &chain.headers[0], (b"later", vec![9]), &[]);
        header.state_root = state_at(&store, chain.headers[0].hash())
            .storage_root(
                changes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                StateVersion::V1,
            )
            .0;
        crate::store::tests::import(&store, &header, changes, Vec::new(), NewBlockState::Best)
            .unwrap();
        crate::store::tests::finalize(&store, &[&header], chain.justify(&header), Vec::new())
            .unwrap();
        crate::store::tests::drain(&store);
        let head = header.hash();
        let state = state_at(&store, head);
        let prefix = [0x42; 32];
        let mut iter = state.raw_iter(args(None, Some(&prefix), None, false)).unwrap();
        crate::probe::tests::clear(crate::probe::Site::MergeRowExamined);
        let mut count = 0;
        while let Some(pair) = iter.next_pair(&state) {
            let _ = pair.unwrap();
            count += 1;
        }
        assert_eq!(count, keys);
        crate::probe::tests::counted(crate::probe::Site::MergeRowExamined)
    }

    /// A walk at the head examines the same rows per pair however many keys its entry has.
    #[test]
    fn head_walks_examine_rows_per_pair_independent_of_the_entry_size() {
        let (small, large) = (head_walk(600), head_walk(4_800));
        assert_eq!(small * 8, large, "rows examined over 600 and 4800 keys");
    }

    #[test]
    fn pages_of_one_block_reconstruct_its_merkle_values_once() {
        let directory = shukuzo_test_utils::directory::scratch();
        let (store, hash, values) = kept_map(directory.path());
        crate::probe::tests::clear(crate::probe::Site::Reconstruction);
        let mut start = None;
        for page in values.chunks(100) {
            let state = state_at(&store, hash);
            let mut iter = state.raw_iter(args(None, None, start.as_deref(), true)).unwrap();
            let mut key = iter.next_key(&state).unwrap().unwrap();
            while !page.iter().any(|(expected, _)| *expected == key) {
                key = iter.next_key(&state).unwrap().unwrap();
            }
            for (expected, _) in
                &page[page.iter().position(|(found, _)| *found == key).unwrap() + 1..]
            {
                key = iter.next_key(&state).unwrap().unwrap();
                assert_eq!(&key, expected);
            }
            start = Some(key);
        }
        let reconstructions = crate::probe::tests::counted(crate::probe::Site::Reconstruction);
        assert!(
            reconstructions <= 1,
            "three pages reconstructed the values {reconstructions} times"
        );
    }

    #[test]
    fn a_value_after_its_next_key_is_the_cursors_kept_value() {
        let directory = shukuzo_test_utils::directory::scratch();
        let (store, keys) = map_store(directory.path());
        let state = store.state().unwrap();
        let flat = state.flat();
        let block = *flat.hash().unwrap();
        let mut at = keys[0].clone();
        for expected in &keys[1..64] {
            let next = state.next_storage_key(&at).unwrap().unwrap();
            assert_eq!(&next, expected);
            crate::probe::tests::clear(crate::probe::Site::ValueRead);
            let expected = Some(value(&next, b"map"));
            assert_eq!(state.storage(&next).unwrap(), expected);
            assert_eq!(state.storage(&next).unwrap(), expected);
            assert!(state.exists_storage(&next).unwrap());
            assert_eq!(
                crate::probe::tests::counted(crate::probe::Site::ValueRead),
                0,
                "reads of {next:?} went back to the reader"
            );
            let values = &flat.core().values;
            assert_eq!(values.get(&block, None, &next), None, "{next:?} went through the cache");
            at = next;
        }
    }

    #[test]
    fn concurrent_readers_keep_independent_positions_in_one_state() {
        use std::sync::{Arc, mpsc};

        let directory = shukuzo_test_utils::directory::scratch();
        let (store, keys) = map_store(directory.path());
        let state = store.state().unwrap();
        let publication = Arc::downgrade(&state.flat().publication);
        let current_value = |index: usize| {
            let key = &keys[index];
            crate::probe::tests::clear(crate::probe::Site::ValueRead);
            assert_eq!(state.storage(key).unwrap(), Some(value(key, b"map")));
            assert_eq!(crate::probe::tests::counted(crate::probe::Site::ValueRead), 0);
        };
        std::thread::scope(|scope| {
            let (reached, ready) = mpsc::sync_channel(0);
            let (resume, released) = mpsc::sync_channel(0);
            let state = &state;
            let keys = &keys;
            let verify = &current_value;
            let worker = scope.spawn(move || {
                let key = state.next_storage_key(&keys[32]).unwrap().unwrap();
                assert_eq!(key, keys[33]);
                reached.send(()).unwrap();
                released.recv().unwrap();
                verify(33);
                let key = state.next_storage_key(&key).unwrap().unwrap();
                assert_eq!(key, keys[34]);
            });
            let key = state.next_storage_key(&keys[0]).unwrap().unwrap();
            assert_eq!(key, keys[1]);
            ready.recv().unwrap();
            resume.send(()).unwrap();
            current_value(1);
            let key = state.next_storage_key(&key).unwrap().unwrap();
            assert_eq!(key, keys[2]);
            worker.join().unwrap();
        });
        std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    assert!(state.flat().with_position(None, &keys[34], &mut |_| Ok(())).is_none());
                })
                .join()
                .unwrap();
        });
        let other = store.state().unwrap();
        assert!(other.flat().with_position(None, &keys[2], &mut |_| Ok(())).is_none());
        assert_eq!(other.next_storage_key(&keys[8]).unwrap().unwrap(), keys[9]);
        current_value(2);
        drop(other);
        drop(state);
        assert!(publication.upgrade().is_none(), "dropping the view releases its cursor guards");
    }

    #[test]
    fn native_state_rows_split_key_and_value() {
        let child = ChildInfo::new_default(b"split");
        let values =
            vec![(vec![0x42; 100_000], Some(vec![7])), (b"short".to_vec(), Some(vec![8; 100_000]))];
        let chain = crate::store::tests::Signed::bootstrapped(vec![
            (None, values.clone()),
            (Some(child.clone()), values.clone()),
        ]);
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
        sdk.insert(
            vec![
                (
                    None,
                    chain
                        .storage()
                        .top
                        .into_iter()
                        .map(|(key, value)| (key, Some(value)))
                        .collect(),
                ),
                (Some(child.clone()), values),
            ],
            StateVersion::V1,
        );
        let state = store.state().unwrap();
        assert_eq!(state.merkle().unwrap().root(), *sdk.root());
        let (header, changes) = chain.child(&store, &chain.headers[0], (b"later", vec![9]), &[]);
        crate::store::tests::import(&store, &header, changes, Vec::new(), NewBlockState::Best)
            .unwrap();
        crate::store::tests::finalize(&store, &[&header], chain.justify(&header), Vec::new())
            .unwrap();
        crate::store::tests::drain(&store);
        assert!(store.core().published.load().published.drained() > chain.headers[0].number);
        // reason: the earlier State keeps reading its own publication's rows; a State captured
        // after the drain reads the native files.
        let state = sc_client_api::backend::Backend::state_at(
            &*store,
            chain.headers[0].hash(),
            TrieCacheContext::Untrusted,
        )
        .unwrap();
        for child in [None, Some(&child)] {
            let expected = sdk
                .pairs(args(child, None, None, false))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            let native_reads = crate::state::kept::tests::watch_native_reads();
            let mut rows =
                state.flat().owned_rows(child, &(Bound::Unbounded, Bound::Unbounded)).unwrap();
            for (expected_key, expected_value) in expected {
                let (key, StorageBytes { hashed, bytes: value }) = rows.next().unwrap().unwrap();
                assert_eq!(key, expected_key);
                assert_eq!(value, expected_value);
                assert_eq!(hashed, crate::state::hashed(StateVersion::V1, value.len()));
            }
            assert!(rows.next().is_none());
            let reads = native_reads.get();
            // reason: nothing read the closed file's regions before, so each page of the main
            // (8) and child (6) region is decoded once; the child trie's root, which a store
            // keeping every entry reads from its kept history, comes from the main region's page
            // the main iteration decoded.
            let expected = match child {
                None => (8, 0),
                Some(_) => (6, 1),
            };
            assert_eq!((reads.1, reads.3), expected, "{reads:?}");
            drop(rows);
        }
    }

    #[test]
    fn key_and_mixed_iteration_follow_large_and_empty_values() {
        for entry in [vec![0x42; 32], b"short".to_vec()] {
            let large = [entry.as_slice(), &[0]].concat();
            let small = [entry.as_slice(), &[1]].concat();
            let directory = shukuzo_test_utils::directory::scratch();
            let (store, _, child) = prefix_store(
                directory.path(),
                vec![(large.clone(), Some(vec![8; 4 << 20])), (small.clone(), Some(Vec::new()))],
            );
            let state = store.state().unwrap();
            let _ = state.merkle().unwrap();
            for child in [None, Some(&child)] {
                let mut keys = state.raw_iter(args(child, Some(&entry), None, false)).unwrap();
                assert_eq!(
                    keys.next_key(&state)
                        .expect("large row key")
                        .expect("key iteration copied an unrequested value"),
                    large
                );
                assert_eq!(keys.next_key(&state).unwrap().unwrap(), small);
                assert!(keys.next_key(&state).is_none());
                assert!(keys.was_complete());
                let mut mixed = state.raw_iter(args(child, Some(&entry), None, false)).unwrap();
                assert_eq!(mixed.next_key(&state).unwrap().unwrap(), large);
                assert_eq!(mixed.next_pair(&state).unwrap().unwrap(), (small.clone(), Vec::new()));
                assert!(mixed.next_key(&state).is_none());
                assert!(mixed.was_complete());
            }
        }
    }

    /// With unchanged entry nodes cached, a below-drain update reads no kept entry rows
    /// and computes the same merkle delta as the head's update.
    #[test]
    fn update_below_the_drain_point_reads_no_entry_rows() {
        let (chain, _directory, store, key) = branched();
        let at =
            |header: &Header| store.state_at(header.hash(), TrieCacheContext::Untrusted).unwrap();
        let block = |parent: &Header, changes: StorageCollection| {
            let root = at(parent)
                .storage_root(
                    changes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                    StateVersion::V1,
                )
                .0;
            let header = Header {
                number: parent.number + 1,
                parent_hash: parent.hash(),
                state_root: root,
                extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V0),
                digest: Default::default(),
            };
            crate::store::tests::import(&store, &header, changes, Vec::new(), NewBlockState::Best)
                .unwrap();
            header
        };
        // The first block writes the entry and the second only another key, so the entry's trie
        // below the drain point is the head's.
        let first = block(
            &chain.headers[0],
            vec![(key(1), None), (key(2), Some(vec![2; 64])), (key(1 << 20), Some(vec![2; 64]))],
        );
        let second = block(&first, vec![(b"other".to_vec(), Some(vec![3]))]);
        crate::store::tests::finalize(
            &store,
            &[&first, &second],
            chain.justify(&second),
            Vec::new(),
        )
        .unwrap();
        crate::store::tests::drain(&store);
        assert_eq!(store.core().published.load().published.drained(), second.number);
        // Eight rewrites and eight insertions.
        let written: Vec<_> = (0..8).chain(1 << 21..(1 << 21) + 8).map(&key).collect();
        let delta: Vec<_> = written.iter().map(|key| (key.as_slice(), Some(&[9][..]))).collect();
        // reason: the row counter is per thread, so it is read on the calling thread and on
        // every thread of the store's pool.
        let visited = || {
            crate::probe::tests::counted(crate::probe::Site::RangeRowVisited)
                + crate::store::tests::pool(&store)
                    .broadcast(|_| {
                        crate::probe::tests::counted(crate::probe::Site::RangeRowVisited)
                    })
                    .into_iter()
                    .sum::<usize>()
        };
        let update = |state: &BlockTrie<FlatStorage>| {
            let flat = state.flat();
            let _ = state.merkle().unwrap();
            crate::probe::tests::clear(crate::probe::Site::RangeRowVisited);
            let _ = crate::store::tests::pool(&store)
                .broadcast(|_| crate::probe::tests::clear(crate::probe::Site::RangeRowVisited));
            let computed = state
                .compute_root(
                    None,
                    delta
                        .iter()
                        .map(|(key, value)| (key.to_vec(), value.map(<[u8]>::to_vec)))
                        .collect(),
                    Vec::new(),
                    StateVersion::V1,
                )
                .unwrap();
            let changes = computed
                .merkle(StateVersion::V1, &|hash, prefix| flat.node(None, hash, &prefix))
                .unwrap();
            (visited(), changes)
        };
        let (_, head) = update(&store.state().unwrap());
        let (visited, below) = update(&at(&first));
        assert_eq!(visited, 0, "the update below the drain point read {visited} kept rows");
        assert_eq!(below, head);
    }

    #[test]
    fn single_entry_pages_preserve_unheld_errors() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = open(directory.path(), &[spec::small_genesis()]);
        let state = BlockTrie::new(
            crate::state::FinalizedView {
                core: Arc::clone(store.core()),
                published: store.core().published.load_full(),
                hold: None,
                at: None,
                root: H256::zero(),
                merkle: None,
                code: None,
            },
            Arc::clone(store.chain()),
            Arc::clone(store.nodes()),
            Arc::clone(store.runtimes()),
            None,
        )
        .unwrap();
        let prefix = [0x42; 32];
        let Err(old) = state.flat().held() else {
            panic!("expected the legacy unheld error");
        };
        let result = state.raw_iter(args(None, Some(&prefix), Some(&prefix), true));
        let error = match result {
            Err(error) => error,
            Ok(_) => panic!("bounded paging accepted an unheld state"),
        };
        assert_eq!(error.kind(), old.kind());
        assert_eq!(report(&error), report(&old));
        let child = ChildInfo::new_default(b"absent");
        let mut rows = state
            .raw_iter(args(Some(&child), Some(&prefix), Some(&prefix), true))
            .expect("bounded child paging must keep the old absent-child answer");
        assert!(rows.next_key(&state).is_none(), "child absence keeps its old answer");
        let cached = store.state().unwrap();
        assert!(
            cached
                .raw_iter(args(None, Some(&prefix), Some(&prefix), true))
                .unwrap()
                .next_key(&cached)
                .is_none()
        );
    }

    #[test]
    fn entry_range_excluded_end_and_maximum_match_sdk() {
        let mut end = vec![0x42; 32];
        end[31] += 1;
        let mut carry = [0x42; 32];
        carry[31] = 0xFF;
        let mut short = vec![0x42; 31];
        short[30] += 1;
        for (prefix, end, single) in [
            ([0x42; 32], Bound::Excluded(end), true),
            ([0xFF; 32], Bound::Unbounded, true),
            (carry, Bound::Excluded(short.clone()), true),
            (carry, Bound::Included(short), false),
        ] {
            let directory = shukuzo_test_utils::directory::scratch();
            let (store, sdk, child) = prefix_store(
                directory.path(),
                vec![
                    ([prefix.as_slice(), &[0]].concat(), Some(vec![1])),
                    ([prefix.as_slice(), &[1]].concat(), Some(vec![2])),
                    (
                        match &end {
                            Bound::Included(end) | Bound::Excluded(end) => end.clone(),
                            Bound::Unbounded => vec![0],
                        },
                        Some(vec![3]),
                    ),
                ],
            );
            let state = store.state().unwrap();
            let to = end.as_ref().map(Vec::as_slice);
            let bounds = (Bound::Included(prefix.as_slice()), to);
            let entry = crate::state::kept::within_entry(&bounds);
            assert_eq!(entry.is_some(), single, "exclusive end and maximum entry must be bounded");
            if let Some(entry) = entry {
                assert_eq!(entry.bytes(), prefix);
                assert_eq!(
                    crate::state::kept::entry_end(&entry),
                    match &end {
                        Bound::Excluded(end) => Some(end.clone()),
                        Bound::Included(_) | Bound::Unbounded => None,
                    }
                );
            }
            for child in [None, Some(&child)] {
                let actual = state
                    .flat()
                    .owned_rows(child, &bounds)
                    .unwrap()
                    .map(|row| {
                        let (key, StorageBytes { hashed: _, bytes: value }) = row.unwrap();
                        (key, value)
                    })
                    .collect::<Vec<_>>();
                let expected = sdk
                    .pairs(args(child, None, None, false))
                    .unwrap()
                    .map(Result::unwrap)
                    .filter(|(key, _)| {
                        key.as_slice() >= prefix.as_slice()
                            && match to {
                                Bound::Included(to) => key.as_slice() <= to,
                                Bound::Excluded(to) => key.as_slice() < to,
                                Bound::Unbounded => true,
                            }
                    })
                    .collect::<Vec<_>>();
                assert_eq!(actual, expected, "bounded child/main range {prefix:?}");
            }
        }
    }

    #[test]
    fn prefix_iteration_bounds_match_sdk() {
        let entry = [0x42; 32];
        let key = |suffix: &[u8]| [&entry[..], suffix].concat();
        let keys = [
            key(&[]),
            key(&[0]),
            key(&[0, 0xFF]),
            key(&[0, 0xFF, 0]),
            key(&[1]),
            key(&[0xFF]),
            key(&[0xFF, 0xFF]),
            vec![0xFF; 33],
            vec![0xFF; 34],
        ];
        let directory = shukuzo_test_utils::directory::scratch();
        let (store, sdk, child) = prefix_store(
            directory.path(),
            keys.iter()
                .enumerate()
                .map(|(index, key)| (key.clone(), Some(vec![index as u8])))
                .collect(),
        );
        let state = store.state().unwrap();
        let prefixes = [
            None,
            Some(Vec::new()),
            Some(key(&[0])),
            Some(key(&[0, 0xFF])),
            Some(key(&[0xFF, 0xFF])),
            Some(vec![0xFF]),
            Some(vec![0xFF; 33]),
        ];
        for child in [None, Some(&child)] {
            for prefix in &prefixes {
                let mut starts = BTreeSet::from([
                    None,
                    Some(Vec::new()),
                    Some(vec![0]),
                    Some(key(&[2])),
                    Some(vec![0xFF; 40]),
                ]);
                starts.extend(keys.iter().cloned().map(Some));
                if let Some(prefix) = prefix {
                    let _ = starts.insert(Some(prefix.clone()));
                    let _ = starts.insert(Some([prefix.as_slice(), &[0]].concat()));
                }
                for start in starts {
                    for exclusive in [false, true] {
                        let args = || args(child, prefix.as_deref(), start.as_deref(), exclusive);
                        assert_eq!(
                            iterate(&state, args),
                            iterate(&sdk, args),
                            "{child:?} {prefix:?} {start:?} {exclusive}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn exists_and_hash_match_sdk_for_a_large_value() {
        let key = vec![0x42; 33];
        let value = vec![7; 1 << 20];
        let directory = shukuzo_test_utils::directory::scratch();
        let (store, sdk, _) = prefix_store(directory.path(), vec![(key.clone(), Some(value))]);
        let state = store.state().unwrap();
        let _ = state.flat().merkle().unwrap();
        assert!(state.exists_storage(&key).unwrap());
        assert_eq!(state.storage_hash(&key).unwrap(), sdk.storage_hash(&key).unwrap());
        assert_eq!(state.storage(&key).unwrap(), sdk.storage(&key).unwrap());
    }

    #[test]
    fn prefix_iteration_bounds_exclude_a_large_out_of_prefix_payload() {
        let entry = [0x42; 32];
        let selected = [&entry[..], &[0, 0]].concat();
        let excluded = [&entry[..], &[1]].concat();
        let prefix = [&entry[..], &[0]].concat();
        let directory = shukuzo_test_utils::directory::scratch();
        let (store, sdk, child) = prefix_store(
            directory.path(),
            vec![(selected.clone(), Some(vec![7])), (excluded, Some(vec![8; 1 << 20]))],
        );
        let state = store.state().unwrap();
        let _ = state.flat().merkle().unwrap();
        for child in [None, Some(&child)] {
            let args = || args(child, Some(&prefix), None, false);
            let expected = iterate(&sdk, args);
            assert_eq!(expected.0, vec![(selected.clone(), vec![7])]);
            let mut pairs = state.raw_iter(args()).unwrap();
            let pair = pairs
                .next_pair(&state)
                .expect("selected prefix row")
                .expect("prefix bound excludes out-of-prefix payload");
            assert_eq!(pair, (selected.clone(), vec![7]));
            assert!(pairs.next_pair(&state).is_none());
            assert!(pairs.was_complete());
            assert_eq!(iterate(&state, args), expected);
        }
    }

    pub(crate) fn compare(
        state: &BlockTrie<FlatStorage>,
        sdk: &InMemoryBackend<BlakeTwo256>,
        children: &[ChildInfo],
        keys: &BTreeMap<Option<ChildInfo>, BTreeSet<Vec<u8>>>,
    ) {
        let probes = probes(&keys.values().flatten().cloned().collect());
        for probe in &probes {
            let key = probe.as_slice();
            assert_eq!(state.storage(key).unwrap(), sdk.storage(key).unwrap(), "{key:?}");
            assert_eq!(state.storage_hash(key).unwrap(), sdk.storage_hash(key).unwrap());
            assert_eq!(state.exists_storage(key).unwrap(), sdk.exists_storage(key).unwrap());
            assert_eq!(
                state.next_storage_key(key).unwrap(),
                sdk.next_storage_key(key).unwrap(),
                "{key:?}"
            );
            assert_eq!(
                state.closest_merkle_value(key).unwrap(),
                sdk.closest_merkle_value(key).unwrap(),
                "{key:?}"
            );
            for child in children {
                assert_eq!(
                    state.child_storage(child, key).unwrap(),
                    sdk.child_storage(child, key).unwrap()
                );
                assert_eq!(
                    state.child_storage_hash(child, key).unwrap(),
                    sdk.child_storage_hash(child, key).unwrap()
                );
                assert_eq!(
                    state.exists_child_storage(child, key).unwrap(),
                    sdk.exists_child_storage(child, key).unwrap()
                );
                assert_eq!(
                    state.next_child_storage_key(child, key).unwrap(),
                    sdk.next_child_storage_key(child, key).unwrap(),
                    "{child:?} {key:?}"
                );
                assert_eq!(
                    state.child_closest_merkle_value(child, key).unwrap(),
                    sdk.child_closest_merkle_value(child, key).unwrap(),
                    "{child:?} {key:?}"
                );
            }
        }

        // One trie's probes in ascending order step the State's key cursor where a probe is
        // the key it last returned, reopen it where not and cross main entries, with every other
        // answer's value read as the runtime reads it.
        for child in core::iter::once(None).chain(children.iter().map(Some)) {
            for (at, probe) in probes.iter().enumerate() {
                let (next, expected) = match child {
                    None => (
                        state.next_storage_key(probe).unwrap(),
                        sdk.next_storage_key(probe).unwrap(),
                    ),
                    Some(child) => (
                        state.next_child_storage_key(child, probe).unwrap(),
                        sdk.next_child_storage_key(child, probe).unwrap(),
                    ),
                };
                assert_eq!(next, expected, "{child:?} {probe:?}");
                if let Some(next) = next.filter(|_| at % 2 == 0) {
                    assert_eq!(
                        match child {
                            None => state.storage(&next).unwrap(),
                            Some(child) => state.child_storage(child, &next).unwrap(),
                        },
                        match child {
                            None => sdk.storage(&next).unwrap(),
                            Some(child) => sdk.child_storage(child, &next).unwrap(),
                        },
                        "{child:?} {next:?}"
                    );
                }
            }
        }

        for child in core::iter::once(None).chain(children.iter().map(Some)) {
            let present = sdk
                .keys(args(child, None, None, false))
                .unwrap()
                .map(Result::unwrap)
                .collect::<Vec<_>>();
            let mut prefixes = BTreeSet::from([None, Some(Vec::new()), Some(vec![0x99])]);
            for key in present.iter().step_by(7) {
                for length in [1, 31, 33, key.len()] {
                    let _ = prefixes.insert(Some(key[..length.min(key.len())].to_vec()));
                }
            }
            for prefix in prefixes {
                #[expect(
                    clippy::disallowed_methods,
                    reason = "`IterArgs::prefix` `None` iterates the whole trie, which the empty prefix names"
                )]
                let within = present
                    .iter()
                    .filter(|key| key.starts_with(prefix.as_deref().unwrap_or_default()))
                    .collect::<Vec<_>>();
                let mut starts =
                    BTreeSet::from([None, Some(Vec::new()), Some(vec![0]), Some(vec![0xFF; 40])]);
                if let Some(prefix) = &prefix {
                    let _ = starts.insert(Some(prefix.clone()));
                    let _ = starts.insert(Some([&prefix[..], &[0]].concat()));
                }
                for key in [within.first(), within.get(within.len() / 2), within.last()]
                    .into_iter()
                    .flatten()
                {
                    let _ = starts.insert(Some(key.to_vec()));
                    let _ = starts.insert(Some([&key[..], &[0]].concat()));
                }
                for start in starts {
                    for exclusive in [false, true] {
                        let (prefix, start) = (prefix.as_deref(), start.as_deref());
                        let args = || args(child, prefix, start, exclusive);
                        assert_eq!(
                            iterate(state, args),
                            iterate(sdk, args),
                            "{child:?} {prefix:?} {start:?} {exclusive}"
                        );
                    }
                }
            }
            assert_eq!(
                state
                    .pairs(args(child, None, None, false))
                    .unwrap()
                    .map(Result::unwrap)
                    .collect::<Vec<_>>(),
                sdk.pairs(args(child, None, None, false))
                    .unwrap()
                    .map(Result::unwrap)
                    .collect::<Vec<_>>()
            );
        }

        for version in [StateVersion::V0, StateVersion::V1] {
            let top = &keys[&None];
            let mut deltas = vec![Vec::new()];
            for salt in [b"one".as_slice(), b"two"] {
                deltas.push(
                    top.iter()
                        .filter(|key| key.len() >= 32 || choice(key, salt, 4) == 0)
                        .filter_map(|key| match choice(key, salt, 5) {
                            0 => Some((key.clone(), None)),
                            1 => Some((key.clone(), Some(value(key, salt)))),
                            2 => Some(([&key[..], salt].concat(), Some(value(key, b"new")))),
                            _ => None,
                        })
                        .collect::<Vec<_>>(),
                );
            }
            deltas.push(
                top.iter()
                    .filter(|key| key.starts_with(&[0x26; 32]))
                    .map(|key| (key.clone(), None))
                    .collect(),
            );
            deltas.push(vec![
                (b":code".to_vec(), Some(vec![9; 64])),
                (b":extrinsic_index".to_vec(), Some(vec![1, 0, 0, 0])),
            ]);
            for delta in &deltas {
                let delta = || delta.iter().map(|(key, value)| (key.as_slice(), value.as_deref()));
                assert_eq!(
                    state.storage_root(delta(), version).0,
                    sdk.storage_root(delta(), version).0,
                    "{version:?} {:?}",
                    delta().collect::<Vec<_>>()
                );
            }
            let absent = ChildInfo::new_default(b"absent");
            let mut child_deltas = Vec::new();
            for child in children.iter().chain([&absent]) {
                #[expect(
                    clippy::disallowed_methods,
                    reason = "the `absent` child trie holds no keys"
                )]
                let current = keys.get(&Some(child.clone())).cloned().unwrap_or_default();
                let delta = current
                    .iter()
                    .filter_map(|key| match choice(key, b"child", 3) {
                        0 => Some((key.clone(), None)),
                        1 => Some((key.clone(), Some(value(key, b"child")))),
                        _ => None,
                    })
                    .chain([(b"fresh".to_vec(), Some(vec![3; 40]))])
                    .collect::<Vec<_>>();
                let everything = current.iter().map(|key| (key.clone(), None)).collect::<Vec<_>>();
                for delta in [Vec::new(), delta.clone(), everything] {
                    let delta =
                        || delta.iter().map(|(key, value)| (key.as_slice(), value.as_deref()));
                    let (root, empty, _) = state.child_storage_root(child, delta(), version);
                    let (expected, expected_empty, _) =
                        sdk.child_storage_root(child, delta(), version);
                    assert_eq!((root, empty), (expected, expected_empty), "{child:?}");
                }
                child_deltas.push((child, delta));
            }
            let child_iter = || {
                child_deltas.iter().map(|(child, delta)| {
                    (*child, delta.iter().map(|(key, value)| (key.as_slice(), value.as_deref())))
                })
            };
            let top_delta =
                || deltas[1].iter().map(|(key, value)| (key.as_slice(), value.as_deref()));
            assert_eq!(
                state.full_storage_root(top_delta(), child_iter(), version).0,
                sdk.full_storage_root(top_delta(), child_iter(), version).0
            );
        }
    }

    /// One store per pair of versions: the bootstrap block's flat rows written under the first,
    /// and a committed, unclosed block under the second that rewrites, inserts and deletes in
    /// every trie, deletes one child trie whole and creates another.
    #[test]
    fn state_matches_in_memory_backend() {
        let children = [
            ChildInfo::new_default(b"child"),
            ChildInfo::new_default(&[0x10; 40]),
            ChildInfo::new_default(b"doomed"),
            ChildInfo::new_default(b"born"),
        ];
        let versions = [StateVersion::V0, StateVersion::V1];
        for (base, block) in
            versions.into_iter().flat_map(|base| versions.map(|block| (base, block)))
        {
            let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
            sdk.insert(
                vec![(
                    None,
                    vec![(
                        sp_storage::well_known_keys::CODE.to_vec(),
                        Some(crate::store::tests::runtime_code()),
                    )],
                )],
                base,
            );
            let mut keys = BTreeMap::<Option<ChildInfo>, BTreeSet<Vec<u8>>>::new();
            let initial: Collections = core::iter::once((
                None,
                top()
                    .into_iter()
                    .map(|key| {
                        let value =
                            if key == b":test-code" { vec![7; 3000] } else { value(&key, b"base") };
                        (key, Some(value))
                    })
                    .collect(),
            ))
            .chain(children[..3].iter().map(|child| {
                (
                    Some(child.clone()),
                    child_keys(child)
                        .into_iter()
                        .map(|key| {
                            let value = value(&key, b"base");
                            (key, Some(value))
                        })
                        .collect(),
                )
            }))
            .collect();
            sdk.insert(initial.clone(), base);
            let first = shukuzo_test_support::history::header(1, H256::zero(), *sdk.root());
            let bootstrap = shukuzo_test_support::rows!(crate, &sdk, &children[..3], base);

            let mut changes: Collections = Vec::new();
            for (child, written) in &initial {
                let doomed = child.as_ref() == Some(&children[2]);
                let changed = written
                    .iter()
                    .filter_map(|(key, _)| match choice(key, b"block", 4) {
                        _ if doomed => Some((key.clone(), None)),
                        0 => Some((key.clone(), None)),
                        1 => Some((key.clone(), Some(value(key, b"block")))),
                        _ => None,
                    })
                    .chain(
                        written
                            .iter()
                            .filter(|(key, _)| !doomed && (child.is_some() || key.len() >= 32))
                            .step_by(5)
                            .map(|(key, _)| {
                                ([&key[..], b"new"].concat(), Some(value(key, b"new")))
                            }),
                    )
                    .collect::<Vec<_>>();
                changes.push((child.clone(), changed));
            }
            changes[0].1.push((b":extrinsic_index".to_vec(), Some(vec![0; 4])));
            changes.push((
                Some(children[3].clone()),
                child_keys(&children[3])
                    .into_iter()
                    .map(|key| {
                        let value = value(&key, b"born");
                        (key, Some(value))
                    })
                    .collect(),
            ));
            sdk.insert(changes.clone(), block);
            let second = shukuzo_test_support::history::child(&first, *sdk.root());
            for child in core::iter::once(None).chain(children.iter().cloned().map(Some)) {
                let mut args = IterArgs::default();
                args.child_info = child.clone();
                let _ = keys.insert(child, sdk.keys(args).unwrap().map(Result::unwrap).collect());
            }
            assert!(keys[&Some(children[2].clone())].is_empty());

            let directory = shukuzo_test_utils::directory::scratch();
            let (forks, justifications) =
                shukuzo_test_support::generated::finality(&[&first, &second]);
            let store = open(directory.path(), &forks);
            let deleted: Vec<_> = changes
                .iter()
                .flat_map(|(child, rows)| {
                    rows.iter()
                        .filter(|(_, value)| value.is_none())
                        .map(|(key, _)| (child.clone(), key.clone()))
                })
                .collect();
            shukuzo_test_support::commit_history!(
                store,
                [&first, &second],
                &justifications,
                bootstrap,
                [(changes, block)],
                |header, main, children, version| {
                    Unfinalized::new(
                        header,
                        main,
                        children,
                        version,
                        crate::Parents::seeded(*store.hasher()),
                    )
                },
                crate::Candidate
            );
            let state = store.state().unwrap();
            assert_eq!(state.merkle().unwrap().root(), second.state_root);
            for child in [None, Some(&children[0]), Some(&children[2])] {
                assert!(deleted.iter().any(|(held, _)| held.as_ref() == child));
            }
            for (child, key) in deleted {
                let value = match child {
                    Some(child) => state.child_storage(&child, &key).unwrap(),
                    None => state.storage(&key).unwrap(),
                };
                assert!(value.is_none());
            }
            compare(&state, &sdk, &children, &keys);
            // The existing differential cases already span both written layouts and mixed-layout parents. Keep
            // raw duplicate order here; pre-deduplicating would hide the normalization contract.
            // reason: every differential case keeps the long :code value or another long row.
            let (main_key, main_value) = sdk
                .pairs(Default::default())
                .unwrap()
                .map(Result::unwrap)
                .find(|(_, value)| value.len() > 32)
                .expect("the differential case retains a value crossing the V1 threshold");
            let absent_key = b":m7:absent".to_vec();
            assert!(sdk.storage(&absent_key).unwrap().is_none());
            let absent_child = ChildInfo::new_default(b"m7-absent");
            let touched: Vec<_> = children.iter().chain([&absent_child]).collect();
            for mode in 0..4_u8 {
                let mut top = vec![
                    (main_key.clone(), Some(vec![mode; 80])),
                    (main_key.clone(), None),
                    (main_key.clone(), Some(main_value.clone())),
                    (absent_key.clone(), Some(vec![9; 64])),
                    (absent_key.clone(), None),
                ];
                let mut child_deltas = Vec::new();
                for (index, child) in touched.iter().enumerate() {
                    let mut args = IterArgs::default();
                    args.child_info = Some((*child).clone());
                    let current = sdk.pairs(args).unwrap().map(Result::unwrap).collect::<Vec<_>>();
                    let key = match current.first() {
                        Some((key, _)) => key.clone(),
                        None => b"again".to_vec(),
                    };
                    let delta = if mode == 3 {
                        Vec::new()
                    } else if mode == 0 {
                        let original = current.first().map(|(_, value)| value.clone());
                        vec![
                            (key.clone(), Some(vec![index as u8; 40])),
                            (key.clone(), None),
                            (key, original),
                        ]
                    } else {
                        current
                            .iter()
                            .map(|(key, _)| (key.clone(), None))
                            .chain([
                                (b"again".to_vec(), Some(vec![index as u8; 33])),
                                (b"again".to_vec(), None),
                            ])
                            .chain(if mode == 2 {
                                Some((b"again".to_vec(), Some(vec![index as u8; 64])))
                            } else {
                                None
                            })
                            .collect()
                    };
                    // These explicit roots are stale, including a fabricated root for an empty child.
                    top.push((child.prefixed_storage_key().into_inner(), Some(vec![0x55; 32])));
                    child_deltas.push((*child, delta));
                }
                let mut roots = Vec::new();
                for version in [StateVersion::V0, StateVersion::V1] {
                    let child_iter = || {
                        child_deltas.iter().map(|(child, delta)| {
                            (
                                *child,
                                delta.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                            )
                        })
                    };
                    let top_iter =
                        || top.iter().map(|(key, value)| (key.as_slice(), value.as_deref()));
                    let expected = sdk.full_storage_root(top_iter(), child_iter(), version).0;
                    assert_eq!(
                        state.full_storage_root(top_iter(), child_iter(), version).0,
                        expected,
                        "raw normalization mode {mode}, requested {version:?}, parent {:?}",
                        sdk.root()
                    );
                    // SDK child results override every explicit stale root in the main delta.
                    assert_eq!(
                        expected,
                        sdk.full_storage_root(
                            top.iter()
                                .filter(|(key, _)| !touched
                                    .iter()
                                    .any(|child| child.prefixed_storage_key().as_slice()
                                        == key.as_slice()))
                                .map(|(key, value)| (key.as_slice(), value.as_deref())),
                            child_iter(),
                            version,
                        )
                        .0
                    );
                    if mode == 1 {
                        for (child, delta) in &child_deltas {
                            let (root, empty, _) = state.child_storage_root(
                                child,
                                delta.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                                version,
                            );
                            assert!(empty);
                            assert_eq!(root, EMPTY_TRIE_ROOT);
                        }
                    }
                    roots.push(expected);
                }
                assert_ne!(
                    roots[0], roots[1],
                    "rewriting a long value must distinguish the supplied versions"
                );
            }
        }
    }

    /// Historical updates and their native transactions match the SDK across closing,
    /// including different versions and no-op writes; iterators keep their captured state.
    #[test]
    fn historical_root_and_transaction_match_sdk_across_closing() {
        use crate::block::BLOCKS;

        let directory = shukuzo_test_utils::directory::scratch();
        let version = StateVersion::V1;
        let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
        sdk.insert(
            vec![(
                None,
                vec![
                    (
                        sp_storage::well_known_keys::CODE.to_vec(),
                        Some(crate::store::tests::runtime_code()),
                    ),
                    (b"kept".to_vec(), Some(vec![3; 8])),
                ],
            )],
            version,
        );
        let parent = Header {
            number: BLOCKS_PER_FILE - 3,
            parent_hash: H256::zero(),
            state_root: *sdk.root(),
            extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), version),
            digest: Default::default(),
        };
        let delta = vec![
            (b"written".to_vec(), Some(vec![7; 40])),
            (b"z_written".to_vec(), Some(vec![9; 40])),
        ];
        let mut next = sdk.clone();
        next.insert(vec![(None, delta.clone())], version);
        let target = Header {
            number: parent.number + 1,
            parent_hash: parent.hash(),
            state_root: *next.root(),
            ..parent.clone()
        };
        let end =
            Header { number: target.number + 1, parent_hash: target.hash(), ..target.clone() };
        let store = open(
            directory.path(),
            &[
                spec::fork(0, (parent.hash(), parent.number)),
                spec::fork(1, (target.hash(), target.number)),
                spec::fork(2, (end.hash(), end.number)),
            ],
        );
        let mut authority = store.chain().authority_set();
        let first = authority.advance(core::slice::from_ref(&parent), None).unwrap().unwrap();
        let _ = {
            let _import = store.import_lock().write();
            store.bootstrap(
                shukuzo_test_support::rows!(crate, &sdk, &[], version).into_iter(),
                &first,
                None,
            )
        }
        .unwrap();
        let state = store.state().unwrap();
        let finalized = authority.advance(core::slice::from_ref(&target), None).unwrap().unwrap();
        let _ = {
            let _import = store.import_lock().write();
            store.commit(
                crate::Candidate {
                    changes: Unfinalized::new(
                        target.clone(),
                        delta.clone(),
                        Vec::new(),
                        version,
                        crate::Parents::seeded(crate::SeedableRandomState::fixed()),
                    ),
                    body: shukuzo_test_support::history::empty_body(),
                    version,
                },
                &finalized,
            )
        }
        .unwrap();
        let check = |state: &BlockTrie<FlatStorage>,
                     delta: &StorageCollection,
                     version: StateVersion| {
            let borrowed = || delta.iter().map(|(key, value)| (key.as_slice(), value.as_deref()));
            let (root, mut records) = state.storage_root(borrowed(), version);
            let (expected, mut native) = sdk.storage_root(borrowed(), version);
            assert_eq!(root, expected, "historical root must match the SDK");
            assert_eq!(records.drain(), native.drain(), "historical records must match the SDK");
        };
        let (root, transaction) = state.storage_root(
            delta.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
            version,
        );
        assert_eq!(root, target.state_root);
        assert!(!transaction.keys().is_empty(), "a historical update returns its SDK transaction");
        check(&state, &delta, version);
        check(&state, &delta, StateVersion::V0);
        let altered = vec![(b"written".to_vec(), Some(vec![8; 40]))];
        check(&state, &altered, version);
        let mut noop = delta.clone();
        noop.push((b"kept".to_vec(), Some(vec![3; 8])));
        check(&state, &noop, version);
        let key = crate::block::Key { number: target.number, hash: target.hash().0 };
        let head = store.state().unwrap();
        let mut mixed = head.raw_iter(args(None, Some(b"written"), None, false)).unwrap();
        assert_eq!(mixed.next_key(&head).unwrap().unwrap(), b"written");
        let mut mixed_all = head.raw_iter(args(None, None, Some(b"written"), false)).unwrap();
        assert_eq!(mixed_all.next_key(&head).unwrap().unwrap(), b"written");
        let core::ops::ControlFlow::Continue(Some(candidates)) =
            head.transition_keys(&state, parent.number, &|| false).unwrap()
        else {
            panic!("complete generation transitions were not selected")
        };
        let core::ops::ControlFlow::Continue(Some(first_key)) =
            candidates.next(None, &[], None, &|| false).unwrap()
        else {
            panic!("generation transition candidate is missing")
        };
        assert_eq!(first_key, b"written");
        let refused = Materialized::new(
            &state,
            Unfinalized::new(
                Header { state_root: H256::repeat_byte(92), ..target.clone() },
                delta.clone(),
                Vec::new(),
                version,
                crate::Parents::seeded(crate::SeedableRandomState::fixed()),
            ),
        );
        let Err(error) = refused else {
            panic!("a historical update waived the header-root comparison")
        };
        assert!(
            matches!(error, StoreError::StateRootMismatch { block, .. } if block == target.number),
            "{error:?}"
        );
        let finalized = authority.advance(core::slice::from_ref(&end), None).unwrap().unwrap();
        let _ = {
            let _import = store.import_lock().write();
            store.commit(
                crate::Candidate {
                    changes: Unfinalized::new(
                        end.clone(),
                        Vec::new(),
                        Vec::new(),
                        version,
                        crate::Parents::seeded(crate::SeedableRandomState::fixed()),
                    ),
                    body: shukuzo_test_support::history::empty_body(),
                    version,
                },
                &finalized,
            )
        }
        .unwrap();
        {
            let _closing = store.import_lock().upgradable_read();
            while store.close().unwrap().is_some() {}
        }
        assert!(
            store.has_block_file(parent.number..=end.number).unwrap(),
            "historical update requires an authenticated closed Block file"
        );
        assert!(
            store
                .core()
                .published
                .load()
                .read
                .open_table(BLOCKS)
                .unwrap()
                .get(key)
                .unwrap()
                .is_none(),
            "closing must retire the live Block row"
        );
        assert!(mixed.next_pair(&head).is_none());
        assert!(mixed.was_complete());
        assert_eq!(
            mixed_all.next_pair(&head).unwrap().unwrap(),
            (b"z_written".to_vec(), vec![9; 40])
        );
        assert!(mixed_all.next_key(&head).is_none());
        assert!(mixed_all.was_complete());
        drop((mixed, mixed_all));
        let core::ops::ControlFlow::Continue(Some(next_key)) =
            candidates.next(None, &[], Some(&first_key), &|| false).unwrap()
        else {
            panic!("closing lost the next native transition candidate")
        };
        assert_eq!(next_key, b"z_written");
        assert!(matches!(
            candidates.next(None, &[], Some(&next_key), &|| false).unwrap(),
            core::ops::ControlFlow::Continue(None)
        ));
        drop((first_key, next_key, candidates));
        drop(head);
        check(&state, &delta, version);
        check(&state, &noop, version);
    }

    /// A `BlockTrie` held at its head while the next block inserts keys into the prefix it iterates
    /// visits each overlay key once, so its iteration stays linear in the keys it passes.
    #[test]
    fn held_iteration_visits_each_overlay_key_once() {
        let prefix = [0x42; 32];
        let key = |index: u32| [&prefix[..], &index.to_be_bytes()].concat();
        let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
        sdk.insert(
            vec![(
                None,
                vec![(
                    sp_storage::well_known_keys::CODE.to_vec(),
                    Some(crate::store::tests::runtime_code()),
                )],
            )],
            StateVersion::V1,
        );
        let mut headers = Vec::<Header>::new();
        let mut bootstrap = Vec::new();
        let mut reference = None;
        for parity in [0, 1] {
            let changes = (0..if parity == 0 { 500 } else { 2000 })
                .map(|index| (key(2 * index + parity), Some(vec![parity as u8; 8])))
                .collect::<StorageCollection>();
            sdk.insert(vec![(None, changes)], StateVersion::V1);
            if parity == 0 {
                bootstrap = shukuzo_test_support::rows!(crate, &sdk, &[], StateVersion::V1);
                reference = Some(sdk.clone());
            }
            headers.push(Header {
                number: headers.len() as u32 + BLOCKS_PER_FILE - 2,
                #[expect(
                    clippy::disallowed_methods,
                    reason = "a test chain's first header has the zero parent, as the SDK's genesis block builder sets genesis's"
                )]
                parent_hash: headers.last().map_or(H256::zero(), Header::hash),
                state_root: *sdk.root(),
                extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V1),
                digest: Default::default(),
            });
        }
        let directory = shukuzo_test_utils::directory::scratch();
        let forks = headers
            .iter()
            .enumerate()
            .map(|(index, header)| spec::fork(index as u64, (header.hash(), header.number)))
            .collect::<Vec<_>>();
        let store = open(directory.path(), &forks);
        let mut authority = store.chain().authority_set();
        let finalized =
            authority.advance(core::slice::from_ref(&headers[0]), None).unwrap().unwrap();
        let _ = {
            let _import = store.import_lock().write();
            store.bootstrap(bootstrap.into_iter(), &finalized, None)
        }
        .unwrap();
        {
            let _closing = store.import_lock().upgradable_read();
            assert_eq!(store.close().unwrap(), Some(headers[0].number..=headers[0].number));
        }
        let held = store.state().unwrap();
        let mut proofs = [store.state().unwrap(), store.state().unwrap()];
        for (capacity, state) in [0, 128 << 10].into_iter().zip(&mut proofs) {
            state.trie.backend_storage_mut().cache = Arc::new(crate::nodes::SharedCache::new(
                capacity,
                crate::SeedableRandomState::fixed(),
            ));
        }
        let finalized =
            authority.advance(core::slice::from_ref(&headers[1]), None).unwrap().unwrap();
        let inserted = (0..2000).map(|index| (key(2 * index + 1), Some(vec![1; 8]))).collect();
        let _ = {
            let _import = store.import_lock().write();
            store.commit(
                crate::Candidate {
                    changes: Unfinalized::new(
                        headers[1].clone(),
                        inserted,
                        Vec::new(),
                        StateVersion::V1,
                        crate::Parents::seeded(crate::SeedableRandomState::fixed()),
                    ),
                    body: shukuzo_test_support::history::empty_body(),
                    version: StateVersion::V1,
                },
                &finalized,
            )
        }
        .unwrap();
        assert_eq!(store.state().unwrap().merkle().unwrap().root(), headers[1].state_root);

        assert!(store.overlay().read().frozen().is_some());
        let old = reference.as_ref().unwrap();
        let old_nodes = requested(old, &[]);
        let next_nodes = requested(&sdk, &[]);
        assert!(
            old_nodes.iter().any(|((hash, bytes, nibble), encoded)| {
                !bytes.is_empty()
                    && next_nodes.iter().any(
                        |((next_hash, next_bytes, next_nibble), next_encoded)| {
                            bytes == next_bytes
                                && nibble == next_nibble
                                && hash != next_hash
                                && encoded != next_encoded
                        },
                    )
            }),
            "the next block replaces a node at the same non-root position"
        );
        let proof_keys =
            probes(&old.keys(IterArgs::default()).unwrap().map(Result::unwrap).collect());
        let expected_proof = prove_read_on_trie_backend(old, &proof_keys).unwrap();
        for (capacity, state) in [0, 128 << 10].into_iter().zip(&proofs) {
            assert_eq!(
                prove_read_on_trie_backend(state.as_trie_backend(), &proof_keys).unwrap(),
                expected_proof,
                "capacity {capacity} before drain"
            );
            let (cached, payload) = crate::nodes::tests::snapshot(&state.flat().cache);
            if capacity == 0 {
                assert_eq!(payload, 0);
                continue;
            }
            let kept: Vec<_> = old_nodes
                .keys()
                .filter(|(hash, _, _)| cached.contains(hash, EMPTY_PREFIX))
                .map(|(hash, _, _)| *hash)
                .collect();
            assert!(!kept.is_empty(), "the cache admits real proof nodes");
            let mut pressure = sdk.clone();
            pressure.insert(
                vec![(
                    None,
                    (0..2000_u32)
                        .map(|index| (key(2 * index + 1), Some(index.to_le_bytes().repeat(64))))
                        .collect(),
                )],
                StateVersion::V1,
            );
            let mut incoming = sp_trie::MemoryDB::<BlakeTwo256>::default();
            for ((hash, _, _), encoded) in requested(&pressure, &[]) {
                if let Some(encoded) = encoded {
                    incoming.emplace(hash, EMPTY_PREFIX, encoded);
                }
            }
            state.flat().cache.consolidate(incoming);
            let (cached, _) = crate::nodes::tests::snapshot(&state.flat().cache);
            assert!(
                kept.iter().any(|hash| !cached.contains(hash, EMPTY_PREFIX)),
                "newer valid nodes evict an older proof node"
            );
        }

        let across_entries =
            |state: &BlockTrie<FlatStorage>, reference: &InMemoryBackend<BlakeTwo256>| {
                for start in [b":c".as_slice(), sp_storage::well_known_keys::CODE] {
                    for exclusive in [false, true] {
                        let args = || args(None, None, Some(start), exclusive);
                        assert_eq!(
                            state.pairs(args()).unwrap().collect::<Result<Vec<_>, _>>().unwrap(),
                            reference
                                .pairs(args())
                                .unwrap()
                                .collect::<Result<Vec<_>, _>>()
                                .unwrap()
                        );
                    }
                }
            };
        across_entries(&held, reference.as_ref().unwrap());
        across_entries(&store.state().unwrap(), &sdk);

        let point_value = |state: &BlockTrie<FlatStorage>| {
            assert_eq!(
                state.storage(&key(0)).unwrap(),
                reference.as_ref().unwrap().storage(&key(0)).unwrap()
            );
        };
        point_value(&held);
        point_value(&store.state().unwrap());

        crate::probe::tests::clear(crate::probe::Site::RangeRowVisited);
        let pairs = held.pairs(args(None, Some(&prefix), None, false)).unwrap();
        assert_eq!(pairs.map(Result::unwrap).count(), 500);
        let visited = crate::probe::tests::counted(crate::probe::Site::RangeRowVisited);
        assert!(visited <= 2000, "visited {visited} overlay keys");

        {
            let _closing = store.import_lock().upgradable_read();
            assert_eq!(store.close().unwrap(), Some(headers[1].number..=headers[1].number));
            let closing = store.closing().lock();
            assert!(store.drain(&closing, None).unwrap());
        }
        for (capacity, state) in [0, 128 << 10].into_iter().zip(&proofs) {
            assert_eq!(
                prove_read_on_trie_backend(state.as_trie_backend(), &proof_keys).unwrap(),
                expected_proof,
                "capacity {capacity} after drain"
            );
        }
        store.core().cache.clear();
        point_value(&store.state().unwrap());
        point_value(&held);
        let reference = reference.unwrap();
        across_entries(&held, &reference);
        // reason: the held State keeps reading its own publication's rows; a State captured
        // after the drain reads the native files.
        let below = sc_client_api::backend::Backend::state_at(
            &*store,
            headers[0].hash(),
            TrieCacheContext::Untrusted,
        )
        .unwrap();
        across_entries(&below, &reference);
        let expected = reference
            .pairs(args(None, Some(&prefix), None, false))
            .unwrap()
            .map(Result::unwrap)
            .collect::<Vec<_>>();
        store.core().cache.clear();
        let native_reads = crate::state::kept::tests::watch_native_reads();
        let actual = below
            .pairs(args(None, Some(&prefix), None, false))
            .unwrap()
            .map(Result::unwrap)
            // Cached frames would hide repeated cursor reconstruction from the decode counter.
            .inspect(|_| store.core().cache.clear())
            .collect::<Vec<_>>();
        assert_eq!(actual, expected);
        let reads = native_reads.get();
        assert!(reads.1 > 0 && reads.1 <= 64, "native iteration reads {reads:?}");
        let pair_payloads = reads.1;
        store.core().cache.clear();
        let native_reads = crate::state::kept::tests::watch_native_reads();
        let mut mixed = below.raw_iter(args(None, Some(&prefix), None, false)).unwrap();
        for (index, expected) in expected.iter().enumerate() {
            if index % 2 == 0 {
                assert_eq!(mixed.next_key(&below).unwrap().unwrap(), expected.0);
            } else {
                assert_eq!(mixed.next_pair(&below).unwrap().unwrap(), *expected);
            }
            store.core().cache.clear();
        }
        assert!(mixed.next_key(&below).is_none());
        assert!(mixed.next_pair(&below).is_none());
        assert!(mixed.was_complete());
        let mixed_payloads = native_reads.get().1;
        assert!(
            mixed_payloads > 0 && mixed_payloads <= 2 * pair_payloads + 1,
            "mixed iteration rebuilt admitted payload pages: pairs={pair_payloads} mixed={mixed_payloads}"
        );
        drop(mixed);

        store.core().cache.clear();
        let native_reads = crate::state::kept::tests::watch_native_reads();
        let mut after = prefix.to_vec();
        for (key, _) in &expected {
            assert_eq!(below.next_storage_key(&after).unwrap().as_ref(), Some(key));
            after.clone_from(key);
            store.core().cache.clear();
        }
        assert_eq!(below.next_storage_key(&after).unwrap(), None);
        let reads = native_reads.get();
        assert!(reads.1 > 0 && reads.1 <= 64, "native key cursor reads {reads:?}");
        assert_eq!(below.next_storage_key(&[0xFF; 40]).unwrap(), None);
        assert_eq!(below.next_storage_key(&[]).unwrap(), reference.next_storage_key(&[]).unwrap());
        let absent = ChildInfo::new_default(b"absent");
        for start in [vec![0xFF; 40], Vec::new(), key(199), key(0), key(998), prefix.to_vec()] {
            assert_eq!(
                below.next_child_storage_key(&absent, &start).unwrap(),
                reference.next_child_storage_key(&absent, &start).unwrap()
            );
            assert_eq!(
                below.next_storage_key(&start).unwrap(),
                reference.next_storage_key(&start).unwrap()
            );
            for exclusive in [false, true] {
                let args = || args(None, Some(&prefix), Some(&start), exclusive);
                assert_eq!(
                    below.pairs(args()).unwrap().collect::<Result<Vec<_>, _>>().unwrap(),
                    reference.pairs(args()).unwrap().collect::<Result<Vec<_>, _>>().unwrap()
                );
            }
        }
    }

    /// A key of the test store's prefix entry.
    fn big(index: u32) -> Vec<u8> {
        [
            &[0xA0; 32][..],
            &sp_crypto_hashing::blake2_128(&index.to_le_bytes()),
            &index.to_le_bytes(),
        ]
        .concat()
    }

    /// The states the trie backend is read at, each with the SDK's backend over the same state
    /// and the store that holds it: the closed head, whose branch-node table matches its flat
    /// state; a committed, unclosed block over it, which leaves table rows the overlay replaced;
    /// and an unfinalized block over that, under the other state version, applied as its import materialized it.
    /// The main trie holds a prefix entry of 1,000 keys with values on both sides of the
    /// inline threshold; one child's keyspace begins with a main-trie entry.
    fn trie_states(capacity: u64) -> TrieStates {
        use crate::nodes::branches::BRANCHES;

        let children = [ChildInfo::new_default(b"child"), ChildInfo::new_default(&[0x10; 40])];
        let entry = |indices: core::ops::Range<u32>, salt: Option<&[u8]>| {
            indices
                .map(move |index| {
                    let key = big(index);
                    let value = salt.map(|salt| value(&key, salt));
                    (key, value)
                })
                .collect::<Vec<_>>()
        };
        let child_changes = |salt: &[u8]| {
            children
                .iter()
                .map(|child| {
                    let changes = child_keys(child)
                        .into_iter()
                        .filter_map(|key| match choice(&key, salt, 3) {
                            0 => Some((key, None)),
                            1 => {
                                let value = value(&key, salt);
                                Some((key, Some(value)))
                            }
                            _ => None,
                        })
                        .collect::<Vec<_>>();
                    (Some(child.clone()), changes)
                })
                .collect::<Vec<_>>()
        };
        let top = top()
            .into_iter()
            .map(|key| {
                let value = value(&key, b"base");
                (key, Some(value))
            })
            .chain(entry(0..1000, Some(b"base")))
            .chain([
                ([0xA0; 32].to_vec(), Some(b"entry".to_vec())),
                ([&[0xA0; 32][..], &[1]].concat(), Some(vec![1; 40])),
                ([&[0xA0; 32][..], &[1, 2]].concat(), Some(b"below".to_vec())),
            ]);
        let initial: Collections = core::iter::once((None, top.collect()))
            .chain(children.iter().map(|child| {
                let keys = child_keys(child).into_iter().map(|key| {
                    let value = value(&key, b"base");
                    (key, Some(value))
                });
                (Some(child.clone()), keys.collect())
            }))
            .collect();
        let second: Collections = core::iter::once((
            None,
            [
                entry(0..100, Some(b"second")),
                entry(100..150, None),
                entry(6000..6050, Some(b"second")),
                vec![([&[0xA0; 32][..], &[1]].concat(), None)],
            ]
            .concat(),
        ))
        .chain(child_changes(b"second"))
        .collect();
        let third: Collections = core::iter::once((
            None,
            [
                entry(150..250, Some(b"third")),
                entry(6000..6010, None),
                vec![([0xA0; 32].to_vec(), None), (vec![5, 6], None)],
            ]
            .concat(),
        ))
        .chain(child_changes(b"third"))
        .collect();

        let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
        sdk.insert(
            vec![(
                None,
                vec![(
                    sp_storage::well_known_keys::CODE.to_vec(),
                    Some(crate::store::tests::runtime_code()),
                )],
            )],
            StateVersion::V1,
        );
        let mut references = Vec::new();
        let mut headers = Vec::<Header>::new();
        for (changes, version) in
            [(&initial, StateVersion::V1), (&second, StateVersion::V1), (&third, StateVersion::V0)]
        {
            sdk.insert(changes.clone(), version);
            references.push(sdk.clone());
            headers.push(Header {
                number: headers.len() as u32 + 1,
                #[expect(
                    clippy::disallowed_methods,
                    reason = "a test chain's first header has the zero parent, as the SDK's genesis block builder sets genesis's"
                )]
                parent_hash: headers.last().map_or(H256::zero(), Header::hash),
                state_root: *sdk.root(),
                extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V1),
                digest: Default::default(),
            });
        }
        let unfinalized = |index: usize, version| {
            let changes: &Collections = [&initial, &second, &third][index];
            let (top, children): (Vec<_>, Vec<_>) =
                changes.iter().cloned().partition(|(child, _)| child.is_none());
            Unfinalized::new(
                headers[index].clone(),
                top.into_iter().flat_map(|(_, changes)| changes).collect(),
                children
                    .into_iter()
                    .map(|(child, changes)| (child.unwrap().storage_key().to_vec(), changes))
                    .collect(),
                version,
                crate::Parents::seeded(crate::SeedableRandomState::fixed()),
            )
        };

        let directory = shukuzo_test_utils::directory::scratch();
        let forks = headers[..2]
            .iter()
            .enumerate()
            .map(|(index, header)| spec::fork(index as u64, (header.hash(), header.number)))
            .collect::<Vec<_>>();
        let store = open(directory.path(), &forks);
        let mut authority = store.chain().authority_set();
        let finalized =
            authority.advance(core::slice::from_ref(&headers[0]), None).unwrap().unwrap();
        let _ = {
            let _import = store.import_lock().write();
            store.bootstrap(
                shukuzo_test_support::rows!(crate, &references[0], &children, StateVersion::V1)
                    .into_iter(),
                &finalized,
                None,
            )
        }
        .unwrap();
        {
            let _closing = store.import_lock().upgradable_read();
            assert_eq!(store.close().unwrap(), Some(1..=1));
        }
        let closed = store.state().unwrap();
        assert!(
            !store
                .core()
                .published
                .load()
                .published
                .view
                .read
                .open_table(BRANCHES)
                .unwrap()
                .is_empty()
                .unwrap()
        );
        let finalized =
            authority.advance(core::slice::from_ref(&headers[1]), None).unwrap().unwrap();
        let _ = {
            let _import = store.import_lock().write();
            store.commit(
                crate::Candidate {
                    changes: unfinalized(1, StateVersion::V1),
                    body: shukuzo_test_support::history::empty_body(),
                    version: StateVersion::V1,
                },
                &finalized,
            )
        }
        .unwrap();
        let committed = store.state().unwrap();
        let second =
            Materialized::new(&store.state().unwrap(), unfinalized(2, StateVersion::V0)).unwrap();
        let parent = store.state().unwrap().above(&[&second]).unwrap();
        let cache =
            Arc::new(crate::nodes::SharedCache::new(capacity, crate::SeedableRandomState::fixed()));
        let mut states = [closed, committed, parent];
        for (state, header) in states.iter_mut().zip(&headers) {
            state.trie.backend_storage_mut().cache = Arc::clone(&cache);
            assert_eq!(state.as_trie_backend().root(), &header.state_root);
            crate::nodes::tests::clear(&state.flat().cache);
        }
        (directory, states.into_iter().zip(references).collect(), children)
    }

    /// The SDK's own storage, recording each node the SDK reads from it by hash and prefix.
    struct Requests<'a> {
        storage: &'a sp_trie::PrefixedMemoryDB<BlakeTwo256>,
        read: Mutex<Requested>,
    }

    impl TrieBackendStorage<BlakeTwo256> for Requests<'_> {
        fn get(&self, key: &H256, prefix: Prefix<'_>) -> Result<Option<Vec<u8>>, String> {
            let value = TrieBackendStorage::get(self.storage, key, prefix)?;
            let _ = self.read.lock().insert((*key, prefix.0.to_vec(), prefix.1), value.clone());
            Ok(value)
        }
    }

    /// Every node the SDK reads while iterating each trie of `sdk` with its values, and proving
    /// every key, keyed by hash and prefix.
    fn requested(sdk: &InMemoryBackend<BlakeTwo256>, children: &[ChildInfo]) -> Requested {
        let requests = TrieBackendBuilder::new(
            Requests { storage: sdk.backend_storage(), read: Mutex::default() },
            *sdk.root(),
        )
        .build();
        for child in core::iter::once(None).chain(children.iter().cloned().map(Some)) {
            let mut args = IterArgs::default();
            args.child_info = child;
            for pair in requests.pairs(args).unwrap() {
                let _ = pair.unwrap();
            }
        }
        requests.into_storage().read.into_inner()
    }

    /// Each node the SDK reads from its own storage, requested by hash and prefix from a
    /// `BlockTrie`'s trie backend storage, with an empty node cache, is the SDK's node, and a hash no
    /// node has is absent at every such prefix. Proofs the SDK produces over the `BlockTrie`'s trie
    /// backend equal those it produces over its own.
    #[test]
    fn trie_backend_reads_by_prefix() {
        let (_directory, states, children) = trie_states(64 << 20);
        // reason: a second store's states have read no node, so each wrong hash is the first
        // request at its prefix.
        let (_unread_directory, unread, _) = trie_states(64 << 20);
        for (index, ((state, sdk), (unread, _))) in states.iter().zip(&unread).enumerate() {
            let requested = requested(sdk, &children);
            // reason: the SDK's reads cover positions the branch-node table holds.
            {
                let published = state.flat().core().published.load_full();
                let table = published.published.view.branches().unwrap();
                assert!(
                    requested.keys().any(|(hash, bytes, nibble)| table
                        .get(
                            sp_trie::prefixed_key::<BlakeTwo256>(hash, (bytes, *nibble)).as_slice()
                        )
                        .unwrap()
                        .is_some()),
                    "state {index}"
                );
            }
            let storage = state.as_trie_backend().backend_storage();
            for ((hash, bytes, nibble), expected) in &requested {
                assert!(expected.is_some());
                assert_eq!(
                    &TrieBackendStorage::get(storage, hash, (bytes, *nibble)).unwrap(),
                    expected,
                    "state {index} {bytes:?} {nibble:?}"
                );
            }
            let storage = unread.as_trie_backend().backend_storage();
            for ((hash, bytes, nibble), expected) in requested.iter().rev() {
                let wrong = BlakeTwo256::hash(&[&hash[..], b"wrong"].concat());
                assert_eq!(
                    TrieBackendStorage::get(storage, &wrong, (bytes, *nibble)).unwrap(),
                    None,
                    "state {index} {bytes:?} {nibble:?}"
                );
                assert_eq!(
                    &TrieBackendStorage::get(storage, hash, (bytes, *nibble)).unwrap(),
                    expected,
                    "state {index} {bytes:?} {nibble:?}"
                );
            }

            let mut keys =
                sdk.keys(IterArgs::default()).unwrap().map(Result::unwrap).collect::<BTreeSet<_>>();
            keys = probes(&keys);
            assert_eq!(
                prove_read_on_trie_backend(state.as_trie_backend(), &keys).unwrap(),
                prove_read_on_trie_backend(sdk, &keys).unwrap(),
                "state {index}"
            );
            for child in &children {
                let mut args = IterArgs::default();
                args.child_info = Some(child.clone());
                let keys = probes(&sdk.keys(args).unwrap().map(Result::unwrap).collect());
                assert_eq!(
                    prove_child_read_on_trie_backend(state.as_trie_backend(), child, &keys)
                        .unwrap(),
                    prove_child_read_on_trie_backend(sdk, child, &keys).unwrap(),
                    "state {index} {child:?}"
                );
            }
            assert_eq!(
                prove_range_read_with_child_with_size_on_trie_backend(
                    state.as_trie_backend(),
                    usize::MAX,
                    &[]
                )
                .unwrap(),
                prove_range_read_with_child_with_size_on_trie_backend(sdk, usize::MAX, &[])
                    .unwrap(),
                "state {index}"
            );
        }
    }

    #[test]
    fn main_value_proof_reads_only_its_path_without_ranges() {
        let prefix = vec![0x71; 32];
        let writes = vec![
            (prefix.clone(), Some(vec![1; 64])),
            ([prefix.as_slice(), &[0x10]].concat(), Some(vec![2; 64])),
            ([prefix.as_slice(), &[0x20]].concat(), Some(vec![3; 64])),
        ];
        let directory = shukuzo_test_utils::directory::scratch();
        let (store, sdk, _child) = prefix_store(directory.path(), writes);
        let state = store.state().unwrap().uncached();
        let keys = [prefix];
        let expected = prove_read_on_trie_backend(&sdk, &keys).unwrap();
        crate::probe::tests::clear(crate::probe::Site::NodeRead);
        crate::probe::tests::clear(crate::probe::Site::ExactFlatGet);
        crate::probe::tests::clear(crate::probe::Site::RangeFlatRead);
        let actual = prove_read_on_trie_backend(state.as_trie_backend(), &keys).unwrap();
        let reads = crate::probe::tests::counted(crate::probe::Site::NodeRead);
        let probes = (
            crate::probe::tests::counted(crate::probe::Site::ExactFlatGet),
            crate::probe::tests::counted(crate::probe::Site::RangeFlatRead),
        );
        assert_eq!(actual.encode(), expected.encode());
        assert!(
            reads <= expected.iter_nodes().count(),
            "{reads} reads for {} path nodes",
            expected.iter_nodes().count()
        );
        assert_eq!(probes, (1, 0), "a main branch value needs one exact get");
    }

    #[test]
    fn overlapping_child_keyspaces_match_sdk_nodes_and_proofs() {
        let children = [ChildInfo::new_default(b"a"), ChildInfo::new_default(b"a0")];
        for version in [StateVersion::V0, StateVersion::V1] {
            let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
            sdk.insert(
                [
                    (
                        None,
                        vec![
                            (b"a0x".to_vec(), Some(vec![1; 64])),
                            (b"a0y".to_vec(), Some(vec![2; 64])),
                        ],
                    ),
                    (
                        Some(children[0].clone()),
                        vec![
                            (b"0x".to_vec(), Some(vec![3; 64])),
                            (b"0y".to_vec(), Some(vec![4; 64])),
                        ],
                    ),
                    (
                        Some(children[1].clone()),
                        vec![
                            (b"x".to_vec(), Some(vec![5; 64])),
                            (b"y".to_vec(), Some(vec![6; 64])),
                        ],
                    ),
                ],
                version,
            );
            let header = Header {
                number: 1,
                parent_hash: H256::zero(),
                state_root: *sdk.root(),
                extrinsics_root: H256::zero(),
                digest: Default::default(),
            };
            let directory = shukuzo_test_utils::directory::scratch();
            let store = open(directory.path(), &[spec::fork(0, (header.hash(), header.number))]);
            let finalized = store
                .chain()
                .authority_set()
                .advance(core::slice::from_ref(&header), None)
                .unwrap()
                .unwrap();
            {
                let _import = store.import_lock().write();
                let _ = store
                    .bootstrap(
                        shukuzo_test_support::rows!(crate, &sdk, &children, version).into_iter(),
                        &finalized,
                        None,
                    )
                    .unwrap();
            }
            let state = store.state().unwrap().uncached();
            let storage = state.as_trie_backend().backend_storage();
            for ((hash, prefix, nibble), expected) in requested(&sdk, &children) {
                assert_eq!(
                    TrieBackendStorage::get(storage, &hash, (&prefix, nibble)).unwrap(),
                    expected,
                    "{version:?} {prefix:?} {nibble:?}"
                );
            }
            let keys = probes(&BTreeSet::from([b"a0x".to_vec(), b"a0y".to_vec()]));
            assert_eq!(
                prove_read_on_trie_backend(state.as_trie_backend(), &keys).unwrap().encode(),
                prove_read_on_trie_backend(&sdk, &keys).unwrap().encode(),
                "{version:?} main"
            );
            for (child, keys) in children.iter().zip([
                BTreeSet::from([b"0x".to_vec(), b"0y".to_vec()]),
                BTreeSet::from([b"x".to_vec(), b"y".to_vec()]),
            ]) {
                let keys = probes(&keys);
                assert_eq!(
                    prove_child_read_on_trie_backend(state.as_trie_backend(), child, &keys)
                        .unwrap()
                        .encode(),
                    prove_child_read_on_trie_backend(&sdk, child, &keys).unwrap().encode(),
                    "{version:?} {child:?}"
                );
            }
        }
    }

    #[test]
    fn rebuilt_leaves_are_cached_and_proofs_stop_rebuilding() {
        use trie_db::NodeCodec as _;
        let prefix = [0x71; 32];
        // reason: a 64-byte value is hashed under V1, so each leaf is a hashed node, and a leaf
        // stays derived from its row.
        let writes = (0..64_u16)
            .map(|index| {
                (
                    [prefix.as_slice(), &(index * 8).to_be_bytes()].concat(),
                    Some(vec![index as u8; 64]),
                )
            })
            .collect();
        let chain = crate::store::tests::Signed::bootstrapped(vec![(None, writes)]);
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let state = store.state().unwrap();
        let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
        sdk.insert(
            vec![(
                None,
                chain.storage().top.into_iter().map(|(key, value)| (key, Some(value))).collect(),
            )],
            StateVersion::V1,
        );
        let requests = requested(&sdk, &[]);
        let ((hash, bytes, nibble), expected) = requests
            .iter()
            .find(|((_, bytes, _), value)| {
                bytes.starts_with(&prefix)
                    && value.as_ref().is_some_and(|value| {
                        matches!(
                            sp_trie::NodeCodec::<BlakeTwo256>::decode(value),
                            Ok(trie_db::node::Node::Leaf(..))
                        )
                    })
            })
            .expect("a hashed leaf below the entry's top");
        let expected = expected.as_ref().unwrap();
        crate::nodes::tests::clear(&state.flat().cache);
        let rebuilt = state.flat().node(None, hash, &(bytes, *nibble)).unwrap().unwrap();
        assert_eq!(rebuilt, *expected);
        let cached = state.flat().cache.get(hash);
        assert!(cached.is_some(), "rebuilt leaf {hash:?} was discarded");
        assert_eq!(BlakeTwo256::hash(&cached.unwrap()), *hash);
        let keys: Vec<_> = sdk
            .keys(IterArgs::default())
            .unwrap()
            .map(Result::unwrap)
            .filter(|key| key.starts_with(&prefix))
            .collect();
        let expected = prove_read_on_trie_backend(&sdk, &keys).unwrap();
        let prove = || prove_read_on_trie_backend(state.as_trie_backend(), &keys).unwrap();
        assert_eq!(prove(), expected);
        let cached_state = store.state().unwrap();
        let result = crate::store::tests::pool(&store).in_place_scope(|scope| {
            let files = store.files_lock().write();
            let (send, receive) = std::sync::mpsc::sync_channel(1);
            let keys = &keys;
            scope.spawn(move |_| {
                send.send(
                    prove_read_on_trie_backend(cached_state.as_trie_backend(), keys).unwrap(),
                )
                .unwrap();
            });
            let result = receive.recv_timeout(Duration::from_secs(5));
            drop(files);
            result
        });
        assert_eq!(result.expect("cached proof reads no kept rows"), expected);
        crate::nodes::tests::clear(&state.flat().cache);
        assert_eq!(prove(), expected);
    }

    #[test]
    fn historical_child_proof_survives_deletion_and_drain() {
        let child = ChildInfo::new_default(b"deleted-child");
        let writes: StorageCollection =
            [0x10, 0x20, 0x30].map(|key| (vec![key], Some(vec![key; 40]))).into();
        let chain =
            crate::store::tests::Signed::bootstrapped(vec![(Some(child.clone()), writes.clone())]);
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let mut captured = store.state().unwrap();
        captured.trie.backend_storage_mut().cache =
            Arc::new(crate::nodes::SharedCache::new(0, crate::SeedableRandomState::fixed()));
        let root = captured.flat().child_root(&child).unwrap().unwrap();
        let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
        sdk.insert(
            [
                (
                    None,
                    chain
                        .storage()
                        .top
                        .into_iter()
                        .map(|(key, value)| (key, Some(value)))
                        .collect(),
                ),
                (Some(child.clone()), writes.clone()),
            ],
            StateVersion::V1,
        );
        assert_eq!(sdk.root(), &chain.headers[0].state_root);
        let removed =
            writes.iter().map(|(key, _)| (key.clone(), None)).collect::<StorageCollection>();
        let mut next = sdk.clone();
        next.insert([(Some(child.clone()), removed.clone())], StateVersion::V1);
        let header = Header {
            number: chain.headers[0].number + 1,
            parent_hash: chain.headers[0].hash(),
            state_root: *next.root(),
            ..chain.headers[0].clone()
        };
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, header.parent_hash).unwrap();
        crate::store::tests::update_storage(
            &mut operation,
            Vec::new(),
            vec![(child.storage_key().to_vec(), removed)],
            StateVersion::V1,
        )
        .unwrap();
        operation
            .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Best)
            .unwrap();
        store.commit_operation(operation).unwrap();
        crate::store::tests::finalize(&store, &[&header], chain.justify(&header), Vec::new())
            .unwrap();
        crate::store::tests::drain(&store);
        assert_eq!(store.core().published.load().published.drained(), header.number);
        assert!(store.state().unwrap().flat().child_root(&child).unwrap().is_none());
        let key = sp_trie::prefixed_key::<BlakeTwo256>(&root, (child.keyspace(), None));
        assert!(crate::store::tests::journal_node(&store, &key).is_none());
        crate::nodes::tests::clear(store.nodes());
        let keys: Vec<_> = writes.into_iter().map(|(key, _)| key).collect();
        let actual: Vec<_> =
            keys.iter().map(|key| captured.as_trie_backend().child_storage(&child, key)).collect();
        let expected: Vec<_> = keys.iter().map(|key| sdk.child_storage(&child, key)).collect();
        assert_eq!(actual, expected, "captured child survives deletion and drain");
        assert_eq!(
            prove_child_read_on_trie_backend(captured.as_trie_backend(), &child, &keys).unwrap(),
            prove_child_read_on_trie_backend(&sdk, &child, &keys).unwrap()
        );
    }

    #[test]
    fn retained_proofs_follow_positioned_replacement_and_drain() {
        for capacity in [0_u64, 1] {
            let key = |index: u32| [[0x72; 32].as_slice(), &index.to_be_bytes()].concat();
            let count = 64;
            let writes = (0..count).map(|index| (key(index), Some(vec![1; 64]))).collect();
            let chain = crate::store::tests::Signed::bootstrapped(vec![(None, writes)]);
            let directory = shukuzo_test_utils::directory::scratch();
            let store = chain.open(directory.path(), None);
            let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
            sdk.insert(
                vec![(
                    None,
                    chain
                        .storage()
                        .top
                        .into_iter()
                        .map(|(key, value)| (key, Some(value)))
                        .collect(),
                )],
                StateVersion::V1,
            );
            let mut held = store.state().unwrap();
            let cache = Arc::new(crate::nodes::SharedCache::new(
                capacity,
                crate::SeedableRandomState::fixed(),
            ));
            held.trie.backend_storage_mut().cache = Arc::clone(&cache);
            assert!(held.flat().unfinalized.is_none());
            let keys = vec![key(0), key(1), key(count / 2), key(count - 1), key(count)];
            let check = |state: &BlockTrie<FlatStorage>, sdk: &InMemoryBackend<BlakeTwo256>| {
                crate::nodes::tests::clear(store.nodes());
                crate::nodes::tests::clear(&cache);
                assert_eq!(state.as_trie_backend().root(), sdk.root());
                assert_eq!(
                    prove_read_on_trie_backend(state.as_trie_backend(), &keys).unwrap(),
                    prove_read_on_trie_backend(sdk, &keys).unwrap()
                );
                for key in &keys {
                    assert_eq!(
                        state.closest_merkle_value(key).unwrap(),
                        sdk.closest_merkle_value(key).unwrap()
                    );
                }
            };
            check(&held, &sdk);
            let (header, changes) =
                chain.child(&store, &chain.headers[0], (&key(0), vec![9; 64]), &[]);
            let mut next = sdk.clone();
            next.insert(vec![(None, changes.clone())], StateVersion::V1);
            assert_eq!(*next.root(), header.state_root);
            crate::store::tests::import(&store, &header, changes, Vec::new(), NewBlockState::Best)
                .unwrap();
            crate::store::tests::finalize(&store, &[&header], chain.justify(&header), Vec::new())
                .unwrap();
            let mut current = store.state().unwrap();
            current.trie.backend_storage_mut().cache = Arc::clone(&cache);
            assert!(current.flat().unfinalized.is_none());
            check(&held, &sdk);
            check(&current, &next);
            assert_eq!(held.storage(&key(0)).unwrap(), Some(vec![1; 64]));
            assert_eq!(current.storage(&key(0)).unwrap(), Some(vec![9; 64]));
            let generation =
                Arc::clone(&store.overlay().read().generations.back().unwrap().generation);
            let old_requests = requested(&sdk, &[]);
            let new_requests = requested(&next, &[]);
            let (position, old, new) = {
                let read = store.core().state.begin_read().unwrap();
                let branches = read.open_table(crate::nodes::branches::BRANCHES).unwrap();
                old_requests
                    .iter()
                    .find_map(|((old_hash, bytes, nibble), old)| {
                        let old = old.as_ref()?;
                        if !matches!(
                            <sp_trie::NodeCodec<BlakeTwo256> as trie_db::NodeCodec>::decode_plan(
                                old
                            ),
                            Ok(trie_db::node::NodePlan::NibbledBranch { .. })
                        ) {
                            return None;
                        }
                        let (new_hash, new) =
                            new_requests.iter().find_map(|((hash, path, partial), value)| {
                                if path != bytes || partial != nibble {
                                    return None;
                                }
                                Some((hash, value.as_ref()?))
                            })?;
                        if old == new {
                            return None;
                        }
                        let old_key =
                            sp_trie::prefixed_key::<BlakeTwo256>(old_hash, (bytes, *nibble));
                        assert_eq!(
                            branches.get(old_key.as_slice()).unwrap().unwrap().value().1,
                            old
                        );
                        let new_key =
                            sp_trie::prefixed_key::<BlakeTwo256>(new_hash, (bytes, *nibble));
                        assert_eq!(
                            crate::store::tests::journal_node(&store, &new_key).as_ref(),
                            Some(new)
                        );
                        Some((new_key, old.clone(), new.clone()))
                    })
                    .expect("the replacement changes a branch the SDK actually reads")
            };
            assert_ne!(old, new);
            // The existing drain helper freezes the active generation before executing drain.
            crate::store::tests::drain(&store);
            assert!(generation.blocks().is_empty());
            // reason: the drain moves the replacement into its segment's node file; the branch
            // row keeps the applied state until the range's close.
            {
                let read = store.core().state.begin_read().unwrap();
                let branches = read.open_table(crate::nodes::branches::BRANCHES).unwrap();
                assert!(branches.get(position.as_slice()).unwrap().is_none());
                assert_eq!(
                    crate::nodes::file::node(
                        &store.core().published.load().published.nodes,
                        &position
                    )
                    .unwrap(),
                    Some(new.clone())
                );
            }
            assert!(store.core().published.load().published.drained() >= header.number);
            check(&held, &sdk);
            check(&current, &next);
            assert_eq!(held.storage(&key(0)).unwrap(), Some(vec![1; 64]));
            assert_eq!(current.storage(&key(0)).unwrap(), Some(vec![9; 64]));
        }
    }

    #[test]
    fn concurrent_proofs_survive_cache_eviction() {
        for capacity in [0, 1, 64 << 20] {
            let (_directory, states, _) = trie_states(capacity);
            for (index, (state, sdk)) in states.iter().enumerate() {
                crate::nodes::tests::clear(&state.flat().cache);
                let keys =
                    probes(&sdk.keys(IterArgs::default()).unwrap().map(Result::unwrap).collect());
                let expected = prove_read_on_trie_backend(sdk, &keys).unwrap();
                let prove = || prove_read_on_trie_backend(state.as_trie_backend(), &keys).unwrap();
                let (left, right) = rayon::join(prove, prove);
                assert_eq!(left, expected, "capacity {capacity} state {index}");
                assert_eq!(right, expected, "capacity {capacity} state {index}");
                if capacity < 64 << 20 {
                    continue;
                }
                let (cached, _) = crate::nodes::tests::snapshot(&state.flat().cache);
                let requests = requested(sdk, &[]);
                let values = sdk
                    .pairs(IterArgs::default())
                    .unwrap()
                    .map(|row| BlakeTwo256::hash(&row.unwrap().1))
                    .collect::<BTreeSet<_>>();
                for node in expected.iter_nodes() {
                    let hash = BlakeTwo256::hash(node);
                    // Raw values can come directly from flat state, including branch values.
                    if values.contains(&hash) {
                        continue;
                    }
                    assert!(
                        cached.contains(&hash, EMPTY_PREFIX)
                            || requests.keys().any(|(candidate, prefix, nibble)| {
                                if *candidate != hash {
                                    return false;
                                }
                                let key = sp_trie::prefixed_key::<BlakeTwo256>(
                                    candidate,
                                    (prefix, *nibble),
                                );
                                state
                                    .flat()
                                    .core()
                                    .held
                                    .node(key.as_slice())
                                    .unwrap()
                                    .is_some_and(|held| held == *node)
                            }),
                        "state {index}: {hash:?} is not held"
                    );
                }
            }
        }
    }

    #[test]
    fn hashed_short_values_are_read_without_rebuilding() {
        let version = parity_scale_codec::Encode::encode(&shukuzo_test_support::runtime::version(
            "code-proof",
            1,
            1,
            &[("Core", 4)],
        ));
        let data: String =
            version.iter().chain(b":code").map(|byte| format!("\\{byte:02x}")).collect();
        let padding = "\\07".repeat(3000);
        let code = wat::parse_str(format!(
            r#"(module
            (import "env" "ext_storage_get_version_1" (func $get (param i64) (result i64)))
            (memory (export "memory") 2)
            (global (export "__heap_base") i32 (i32.const 65536))
            (data (i32.const 0) "{data}")
            (data (i32.const 4096) "{padding}")
            (func (export "Core_version") (param i32 i32) (result i64) i64.const {})
            (func (export "Test_code") (param i32 i32) (result i64)
                (call $get (i64.const {}))))"#,
            sp_runtime_interface::pack_ptr_and_len(0, version.len() as u32),
            sp_runtime_interface::pack_ptr_and_len(version.len() as u32, 5)
        ))
        .unwrap();
        let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
        sdk.insert(
            vec![(
                None,
                vec![
                    (b":code".to_vec(), Some(code.clone())),
                    (b":heappages".to_vec(), Some(2048_u64.to_le_bytes().to_vec())),
                    (vec![0x10; 40], Some(vec![2; 40])),
                ],
            )],
            StateVersion::V1,
        );
        let header = Header {
            number: 1,
            parent_hash: H256::zero(),
            state_root: *sdk.root(),
            extrinsics_root: H256::zero(),
            digest: Default::default(),
        };
        let directory = shukuzo_test_utils::directory::scratch();
        let store = open(directory.path(), &[spec::fork(0, (header.hash(), header.number))]);
        let finalized = store
            .chain()
            .authority_set()
            .advance(core::slice::from_ref(&header), None)
            .unwrap()
            .unwrap();
        let _ = {
            let _import = store.import_lock().write();
            store.bootstrap(
                shukuzo_test_support::rows!(crate, &sdk, &[], StateVersion::V1).into_iter(),
                &finalized,
                None,
            )
        }
        .unwrap();
        let state = store.state().unwrap();
        let _ = state.flat().merkle().unwrap();
        crate::nodes::tests::clear(&state.flat().cache);
        let executor = crate::chain::tests::executor();
        let fetcher = WrappedRuntimeCode(code.as_slice().into());
        let runtime = RuntimeCode {
            code_fetcher: &fetcher,
            hash: BlakeTwo256::hash(&code).as_bytes().to_vec(),
            heap_pages: None,
        };
        let proved = sp_state_machine::prove_execution_on_trie_backend(
            state.as_trie_backend(),
            &mut Default::default(),
            &executor,
            "Test_code",
            &[],
            &runtime,
            &mut Default::default(),
        )
        .unwrap();
        let expected = sp_state_machine::prove_execution_on_trie_backend(
            &sdk,
            &mut Default::default(),
            &executor,
            "Test_code",
            &[],
            &runtime,
            &mut Default::default(),
        )
        .unwrap();
        assert_eq!(proved, expected);
        let returned = shukuzo_core::scale::decode_all::<Option<Vec<u8>>>(&proved.0).unwrap();
        assert_eq!(returned.as_deref(), Some(code.as_slice()));
        let (cached, _) = crate::nodes::tests::snapshot(&state.flat().cache);
        assert!(
            !cached.contains(&BlakeTwo256::hash(&code), EMPTY_PREFIX),
            "execution proof must read :code directly instead of rebuilding and caching its value node"
        );
        crate::nodes::tests::clear(&state.flat().cache);
        let node =
            state.flat().node(None, &BlakeTwo256::hash(&code), &(b":code", None)).unwrap().unwrap();
        assert_eq!(node, code);
        let (cached, _) = crate::nodes::tests::snapshot(&state.flat().cache);
        assert!(cached.keys().is_empty(), "{:?}", cached.keys());
        let keys = [b":code".to_vec()];
        assert_eq!(
            prove_read_on_trie_backend(state.as_trie_backend(), &keys).unwrap(),
            prove_read_on_trie_backend(&sdk, &keys).unwrap()
        );
        assert_eq!(state.storage(b":code").unwrap(), Some(code));
    }

    /// `closest_merkle_value` read through a `BlockTrie`'s trie backend, in the main trie and in
    /// each child trie, equals the SDK's over the same state.
    #[test]
    fn closest_merkle_value_matches_sdk() {
        let (_directory, states, children) = trie_states(64 << 20);
        for (index, (state, sdk)) in states.iter().enumerate() {
            let trie = state.as_trie_backend();
            let keys =
                sdk.keys(IterArgs::default()).unwrap().map(Result::unwrap).collect::<BTreeSet<_>>();
            for key in probes(&keys) {
                assert_eq!(
                    trie.closest_merkle_value(&key).unwrap(),
                    sdk.closest_merkle_value(&key).unwrap(),
                    "state {index} {key:?}"
                );
            }
            for child in children.iter().chain([&ChildInfo::new_default(b"absent")]) {
                let mut args = IterArgs::default();
                args.child_info = Some(child.clone());
                let keys = sdk.keys(args).unwrap().map(Result::unwrap).collect();
                for key in probes(&keys) {
                    assert_eq!(
                        trie.child_closest_merkle_value(child, &key).unwrap(),
                        sdk.child_closest_merkle_value(child, &key).unwrap(),
                        "state {index} {child:?} {key:?}"
                    );
                }
            }
        }
    }

    /// The panic payload of `call`, or its result.
    fn outcome<T: fmt::Debug>(call: impl FnOnce() -> T) -> Result<String, String> {
        std::panic::catch_unwind(core::panic::AssertUnwindSafe(call))
            .map(|result| format!("{result:?}"))
            .map_err(|panic| {
                panic
                    .downcast_ref::<&str>()
                    .map(|message| message.to_string())
                    .or_else(|| panic.downcast_ref::<String>().cloned())
                    .unwrap()
            })
    }

    /// The eight state methods only the `frame-benchmarking` host interface calls behave as on the
    /// SDK node's state: a panic where it panics, its answer where it answers.
    #[test]
    fn benchmarking_methods_match_sdk_state() {
        let sdk = sc_client_db::Backend::<shukuzo_core::block::Block>::new_test(1, 0);
        let mut operation = sdk.begin_operation().unwrap();
        let root = operation.set_genesis_state(Default::default(), true, StateVersion::V1).unwrap();
        let header = Header::new(0, Default::default(), root, H256::zero(), Default::default());
        operation
            .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        sdk.commit_operation(operation).unwrap();
        let sdk = sdk.state_at(header.hash(), TrieCacheContext::Untrusted).unwrap();

        let directory = shukuzo_test_utils::directory::scratch();
        let (chain, storage) = crate::chain::Request::new(
            &spec::small(&[spec::small_genesis()]),
            &crate::chain::tests::executor(),
            core::num::NonZeroU32::new(4096),
        )
        .unwrap();
        let version = chain.code().version().state_version();
        let finalized = chain
            .authority_set()
            .advance(core::slice::from_ref(chain.genesis()), None)
            .unwrap()
            .unwrap();
        let store = crate::Store::open(
            directory.path(),
            chain,
            Vec::new(),
            Some(crate::pruning::Pruning::default()),
            crate::Resources {
                hasher: crate::SeedableRandomState::fixed(),
                pools: crate::Pools {
                    state: Arc::new(
                        rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap(),
                    ),
                    closing: Arc::new(
                        rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap(),
                    ),
                    effects: crate::sync::testing::observed,
                },
                budgets: crate::Budgets { cache_bytes: 64 << 20 },
            },
            None,
            &crate::testing::RANDOMNESS,
        )
        .unwrap();
        let _ = {
            let _import = store.import_lock().write();
            store.bootstrap(crate::genesis::rows(storage, version).map(Ok), &finalized, None)
        }
        .unwrap();
        let state = store.state().unwrap();

        let whitelist = vec![sp_storage::TrackedStorageKey::new(b"key".to_vec())];
        let compared = [
            (
                "wipe",
                outcome(|| sdk.wipe().map_err(|_| ())),
                outcome(|| state.wipe().map_err(|_| ())),
            ),
            (
                "commit",
                outcome(|| {
                    sdk.commit(H256::zero(), Default::default(), Vec::new(), Vec::new())
                        .map_err(|_| ())
                }),
                outcome(|| {
                    state
                        .commit(H256::zero(), Default::default(), Vec::new(), Vec::new())
                        .map_err(|_| ())
                }),
            ),
            (
                "read_write_count",
                outcome(|| sdk.read_write_count()),
                outcome(|| state.read_write_count()),
            ),
            (
                "reset_read_write_count",
                outcome(|| sdk.reset_read_write_count()),
                outcome(|| state.reset_read_write_count()),
            ),
            ("proof_size", outcome(|| sdk.proof_size()), outcome(|| state.proof_size())),
            (
                "get_read_and_written_keys",
                outcome(|| sdk.get_read_and_written_keys()),
                outcome(|| state.get_read_and_written_keys()),
            ),
            (
                "set_whitelist",
                outcome(|| sdk.set_whitelist(whitelist.clone())),
                outcome(|| state.set_whitelist(whitelist.clone())),
            ),
            ("get_whitelist", outcome(|| sdk.get_whitelist()), outcome(|| state.get_whitelist())),
        ];
        for (method, sdk, state) in compared {
            assert_eq!(state, sdk, "{method}");
        }
    }
    /// The child trie `branched` keeps beside its prefix entry.
    pub(crate) fn branched_child() -> ChildInfo {
        ChildInfo::new_default(b"rooted")
    }

    /// A store whose bootstrap state holds one prefix entry of 64 keys, so an update of it keeps
    /// positioned branches, and one child trie; with each index's key in the entry.
    pub(crate) fn branched() -> (
        crate::store::tests::Signed,
        shukuzo_test_utils::directory::Scratch,
        Arc<crate::Store>,
        impl Fn(u32) -> Vec<u8>,
    ) {
        let key = |index: u32| [[0x71; 32].as_slice(), &index.to_be_bytes()].concat();
        let writes = (0..64).map(|index| (key(index), Some(vec![1; 64]))).collect();
        let chain = crate::store::tests::Signed::bootstrapped(vec![
            (None, writes),
            (Some(branched_child()), vec![(b"held".to_vec(), Some(vec![3; 40]))]),
        ]);
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        (chain, directory, store, key)
    }

    /// The root of `branched`'s bootstrap state after `delta`, as the SDK computes it.
    pub(crate) fn branched_root(
        chain: &crate::store::tests::Signed,
        delta: &StorageCollection,
    ) -> H256 {
        let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
        let top = chain.storage().top.into_iter();
        sdk.insert(
            vec![(None, top.map(|(key, value)| (key, Some(value))).collect())],
            StateVersion::V1,
        );
        sdk.insert(vec![(None, delta.clone())], StateVersion::V1);
        *sdk.root()
    }

    /// A runtime that writes `value` at one key of `branched`'s entry and returns the storage
    /// root, and one that writes one key of its child trie and returns the child's root.
    fn rooting(key: &[u8], value: &[u8]) -> Vec<u8> {
        let version = shukuzo_test_support::runtime::version("rooting", 1, 1, &[("Core", 4)]);
        let parts = [
            parity_scale_codec::Encode::encode(&version),
            key.to_vec(),
            value.to_vec(),
            branched_child().storage_key().to_vec(),
            b"written".to_vec(),
            vec![4; 40],
        ];
        let mut packed = Vec::new();
        let mut offset = 0;
        for part in &parts {
            packed.push(sp_runtime_interface::pack_ptr_and_len(offset as u32, part.len() as u32));
            offset += part.len();
        }
        let data: String = parts.concat().iter().map(|byte| format!("\\{byte:02x}")).collect();
        wat::parse_str(format!(
            r#"(module
            (import "env" "ext_storage_set_version_1" (func $set (param i64 i64)))
            (import "env" "ext_storage_root_version_2" (func $root (param i32) (result i64)))
            (import "env" "ext_default_child_storage_set_version_1"
                (func $child_set (param i64 i64 i64)))
            (import "env" "ext_default_child_storage_root_version_2"
                (func $child_root (param i64 i32) (result i64)))
            (memory (export "memory") 2)
            (global (export "__heap_base") i32 (i32.const 65536))
            (data (i32.const 0) "{data}")
            (func (export "Core_version") (param i32 i32) (result i64) i64.const {})
            (func (export "Test_root") (param i32 i32) (result i64)
                (call $set (i64.const {}) (i64.const {}))
                (call $root (i32.const 1)))
            (func (export "Test_child_root") (param i32 i32) (result i64)
                (call $child_set (i64.const {}) (i64.const {}) (i64.const {}))
                (call $child_root (i64.const {}) (i32.const 1))))"#,
            packed[0], packed[1], packed[2], packed[3], packed[4], packed[5], packed[3],
        ))
        .unwrap()
    }

    /// `method` of `code` executed by the SDK executor over `state`, as block execution calls it.
    fn execute(
        state: &BlockTrie<FlatStorage>,
        code: &[u8],
        method: &str,
    ) -> Result<Vec<u8>, StoreError> {
        let mut overlay = OverlayedChanges::<BlakeTwo256>::default();
        let mut ext = Ext::new(&mut overlay, state, None);
        crate::chain::tests::executor()
            .call(
                &mut ext,
                &RuntimeCode {
                    code_fetcher: &WrappedRuntimeCode(code.into()),
                    hash: BlakeTwo256::hash(code).as_bytes().to_vec(),
                    heap_pages: None,
                },
                method,
                &[],
                CallContext::Onchain,
            )
            .0
            .map_err(StoreError::from)
    }

    /// The rows of a store that its root updates read beside its merkle values: every positioned
    /// branch, and every child trie row.
    /// The branch rows, and each child row's value, block and ranges.
    type RootRows =
        (Vec<(Vec<u8>, (i32, Vec<u8>))>, Vec<(Vec<u8>, crate::state::flat::tests::Fact)>);

    /// Removes `store`'s root rows and its cached nodes, and returns the removed rows.
    fn remove_root_rows(store: &crate::Store) -> RootRows {
        let read = store.core().state.begin_read().unwrap();
        let (children, _) = crate::state::flat::tests::facts(&read, crate::state::flat::CHILDREN);
        drop(read);
        let rows = crate::store::tests::stated(store, |write| {
            let mut branches = write.open_table(crate::nodes::branches::BRANCHES).unwrap();
            let rows: RootRows = (
                branches
                    .iter()
                    .unwrap()
                    .map(|row| {
                        let (key, value) = row.unwrap();
                        let (count, node) = value.value();
                        (key.value().to_vec(), (count, node.to_vec()))
                    })
                    .collect(),
                children.into_iter().collect(),
            );
            branches.retain(|_, _| false).unwrap();
            let mut children =
                crate::state::flat::Trie::open(write, &crate::state::flat::CHILDREN).unwrap();
            children.head.retain(|_, _| false).unwrap();
            children.values.retain(|_, _| false).unwrap();
            children.graves.retain(|_, _| false).unwrap();
            rows
        });
        crate::nodes::tests::clear(store.nodes());
        assert!(!rows.0.is_empty() && !rows.1.is_empty());
        rows
    }

    /// Writes the removed `rows` back into `store`.
    fn repair_root_rows(store: &crate::Store, (branches, children): &RootRows) {
        crate::store::tests::stated(store, |write| {
            let mut table = write.open_table(crate::nodes::branches::BRANCHES).unwrap();
            for (key, (count, node)) in branches {
                let _ = table.insert(key.as_slice(), (*count, node.as_slice())).unwrap();
            }
            let mut trie =
                crate::state::flat::Trie::open(write, &crate::state::flat::CHILDREN).unwrap();
            for (key, fact) in children {
                let key = <crate::state::flat::ChildKey as redb::Value>::from_bytes(key);
                let ranges = crate::state::flat::Ranges::of(fact.runs.iter().cloned());
                crate::state::flat::tests::set(
                    &mut trie,
                    &key,
                    fact.value.as_ref().map(StorageBytes::as_slice),
                    crate::state::flat::History::new(fact.block, &ranges),
                );
            }
        });
    }

    /// `method` of `code` over `state` is refused as the executor's `AbortedDueToTrap`, which
    /// names the SDK root method `name` and the trie's missing node, instead of ending the
    /// process.
    fn assert_refused(state: &BlockTrie<FlatStorage>, code: &[u8], method: &str, name: &str) {
        let refused = execute(state, code, method);
        let Err(StoreError::CallRuntime(source)) = &refused else {
            panic!("{method} was not refused: {refused:?}");
        };
        match &**source {
            sc_executor_common::error::Error::AbortedDueToTrap(error) => {
                let prefix =
                    format!("host code panicked while being called by the runtime: {name}:");
                assert!(error.message.starts_with(&prefix), "{method}: {error}");
                assert!(
                    error.message.contains("merkle values do not verify: trie traversal failed"),
                    "{method}: {error}"
                );
            }
            other => panic!("{method} was not refused: {other:?}"),
        }
    }

    /// Without the rows its updates read, a block's main and child roots refuse its execution;
    /// once the rows return, the same execution over a State captured then returns the SDK's
    /// roots.
    fn refuses_then_retries() {
        let (chain, _directory, store, key) = branched();
        let code = rooting(&key(0), &[2; 64]);
        let rows = remove_root_rows(&store);
        let state = store.state().unwrap();
        for (method, name) in
            [("Test_root", "full_storage_root"), ("Test_child_root", "child_storage_root")]
        {
            assert_refused(&state, &code, method, name);
        }
        repair_root_rows(&store, &rows);
        let state = store.state().unwrap();
        let delta = vec![(key(0), Some(vec![2; 64]))];
        assert_eq!(
            execute(&state, &code, "Test_root").unwrap(),
            branched_root(&chain, &delta).as_bytes(),
        );
        let child = <LayoutV1<BlakeTwo256> as sp_trie::TrieConfiguration>::trie_root([
            (b"held".to_vec(), vec![3; 40]),
            (b"written".to_vec(), vec![4; 40]),
        ]);
        assert_eq!(execute(&state, &code, "Test_child_root").unwrap(), child.as_bytes(),);
    }

    /// A block that writes a key's current value expects its parent's root, and still refuses
    /// when the branch its update reads is missing.
    #[test]
    fn failed_root_refuses_a_block_whose_expected_root_is_unchanged() {
        let (chain, _directory, store, key) = branched();
        let current = vec![1; 64];
        assert_eq!(
            branched_root(&chain, &vec![(key(0), Some(current.clone()))]),
            chain.headers[0].state_root
        );
        let code = rooting(&key(0), &current);
        let _ = remove_root_rows(&store);
        let state = store.state().unwrap();
        assert_refused(&state, &code, "Test_root", "full_storage_root");
    }

    #[test]
    fn failed_child_root_refuses_execution() {
        let (_chain, _directory, store, key) = branched();
        let code = rooting(&key(0), &[2; 64]);
        let _ = remove_root_rows(&store);
        let state = store.state().unwrap();
        assert_refused(&state, &code, "Test_child_root", "child_storage_root");
    }

    /// Root host call order is runtime-defined. Shukuzo preserves the SDK overlay's answers,
    /// including its cached child roots after a parent-root call.
    #[test]
    fn runtime_root_call_orders_match_the_sdk_overlay() {
        let directory = shukuzo_test_utils::directory::scratch();
        let (store, sdk, child) =
            prefix_store(directory.path(), vec![(b"held".to_vec(), Some(vec![3; 40]))]);
        let state = store.state().unwrap();
        assert_eq!(state.as_trie_backend().root(), sdk.root());
        let child = sp_runtime_interface::pack_ptr_and_len(0, child.storage_key().len() as u32);
        let wasm = wat::parse_str(format!(
            r#"(module
            (import "env" "ext_storage_root_version_2"
                (func $parent (param i32) (result i64)))
            (import "env" "ext_default_child_storage_root_version_2"
                (func $child (param i64 i32) (result i64)))
            (import "env" "ext_default_child_storage_set_version_1"
                (func $write (param i64 i64 i64)))
            (memory (export "memory") 2)
            (global (export "__heap_base") i32 (i32.const 65536))
            (data (i32.const 0) "prefix")
            (data (i32.const 16) "written")
            (func (export "parent") (param $input i32) (param i32) (result i64)
                (call $parent (i32.load (local.get $input))))
            (func (export "child") (param $input i32) (param i32) (result i64)
                (call $child (i64.const {child}) (i32.load (local.get $input))))
            (func (export "write") (param $input i32) (param i32) (result i64)
                (call $write (i64.const {child}) (i64.const 0x700000010)
                    (i64.or (i64.const 0x2800000000)
                        (i64.extend_i32_u (i32.add (local.get $input) (i32.const 4)))))
                (i64.const 0)))"#,
        ))
        .unwrap();
        let fetcher = WrappedRuntimeCode(wasm.as_slice().into());
        let code = RuntimeCode {
            code_fetcher: &fetcher,
            hash: BlakeTwo256::hash(&wasm).as_bytes().to_vec(),
            heap_pages: None,
        };
        let executor = crate::chain::tests::executor();
        let sdk_executor =
            sc_executor::WasmExecutor::<crate::runtime::HostFunctions>::builder().build();
        for version in [StateVersion::V0, StateVersion::V1] {
            for methods in [
                &["child"][..],
                &["parent", "child"],
                &["child", "parent", "write", "child"],
                &["parent", "write", "parent", "child"],
            ] {
                let mut sdk_overlay = OverlayedChanges::default();
                let mut overlay = OverlayedChanges::default();
                let mut sdk_ext = Ext::new(&mut sdk_overlay, &sdk, None);
                let mut ext = Ext::new(&mut overlay, &state, None);
                let mut input = [0; 44];
                input[..4].copy_from_slice(&(version as u32).to_le_bytes());
                let mut written = 3;
                for (step, method) in
                    core::iter::once("write").chain(methods.iter().copied()).enumerate()
                {
                    if method == "write" {
                        written += 1;
                        input[4..].fill(written);
                    }
                    let expected = sdk_executor
                        .call(&mut sdk_ext, &code, method, &input, CallContext::Onchain)
                        .0
                        .unwrap();
                    let actual = executor
                        .call(&mut ext, &code, method, &input, CallContext::Onchain)
                        .0
                        .unwrap();
                    if method != "write" {
                        assert_eq!(expected.len(), 32);
                    }
                    assert_eq!(actual, expected, "{version:?}: {methods:?}, step {step}: {method}");
                }
            }
        }
    }

    #[test]
    fn repaired_root_read_executes_on_retry() {
        refuses_then_retries();
    }

    /// A block import whose execution refuses its root never commits, so the store's head,
    /// publication and overlay stay as they were.
    #[test]
    fn refused_root_publishes_nothing() {
        let (_chain, _directory, store, key) = branched();
        let code = rooting(&key(0), &[2; 64]);
        let head = store.head();
        let _ = remove_root_rows(&store);
        let published = store.core().published.load_full();
        let generations = store.overlay().read().generations.len();
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, head.unwrap().1).unwrap();
        assert_refused(
            operation.state().unwrap().unwrap(),
            &code,
            "Test_root",
            "full_storage_root",
        );
        drop(operation);
        assert_eq!(store.head(), head);
        let after = store.core().published.load_full();
        assert!(Arc::ptr_eq(&published, &after));
        assert_eq!(after.published.revision, published.published.revision);
        assert_eq!(store.overlay().read().generations.len(), generations);
    }

    /// Owns this test's process on success and on any parent assertion failure.
    struct RootChild(std::process::Child);

    impl Drop for RootChild {
        #[expect(
            clippy::let_underscore_must_use,
            reason = "cleanup must kill and reap the owned child without replacing a test failure"
        )]
        fn drop(&mut self) {
            let _: std::io::Result<()> = self.0.kill();
            let _: std::io::Result<std::process::ExitStatus> = self.0.wait();
        }
    }

    /// Under the node's installed SDK panic hook, which exits the process on a panic the SDK's
    /// `Ext` guards with `force_abort`, a failed root still returns to the executor.
    #[test]
    #[expect(
        clippy::disallowed_methods,
        reason = "the parent owns the clock that bounds its child process exit"
    )]
    fn failed_roots_refuse_under_the_sdk_panic_hook() {
        const FAILURE_BOUND: Duration = Duration::from_secs(60);
        const CHILD: &str = "SHUKUZO_TEST_FAILED_ROOT_HOOK_CHILD";
        const TEST: &str = "state::backend::tests::failed_roots_refuse_under_the_sdk_panic_hook";
        const RETURNED: &str = "failed roots returned to the executor";
        if std::env::var_os(CHILD).is_some() {
            sp_panic_handler::set("", env!("CARGO_PKG_VERSION"));
            refuses_then_retries();
            eprintln!("{RETURNED}");
            std::process::exit(97);
        }
        let mut stdout = tempfile::tempfile().unwrap();
        let mut stderr = tempfile::tempfile().unwrap();
        let mut child = RootChild(
            Command::new(std::env::current_exe().unwrap())
                .args(["--exact", TEST, "--nocapture"])
                .env(CHILD, "1")
                .stdin(Stdio::null())
                .stdout(stdout.try_clone().unwrap())
                .stderr(stderr.try_clone().unwrap())
                .spawn()
                .unwrap(),
        );
        let began = Instant::now();
        let status = loop {
            if let Some(status) = child.0.try_wait().unwrap() {
                break Some(status);
            }
            if began.elapsed() >= FAILURE_BOUND {
                break None;
            }
            std::thread::sleep(Duration::from_millis(10));
        };
        drop(child);
        stdout.rewind().unwrap();
        stderr.rewind().unwrap();
        let mut out = String::new();
        let mut err = String::new();
        let _ = stdout.read_to_string(&mut out).unwrap();
        let _ = stderr.read_to_string(&mut err).unwrap();
        let (stdout, stderr) = (out, err);
        let diagnostics = format!("stdout:\n{stdout}\nstderr:\n{stderr}");
        let Some(status) = status else { panic!("root hook child timed out; {diagnostics}") };
        assert_eq!(status.code(), Some(97), "{diagnostics}");
        assert!(stderr.contains(RETURNED), "{diagnostics}");
        assert!(stderr.contains("This is a bug. Please report it at:"), "{diagnostics}");
    }

    #[test]
    fn positioned_entry_node_reads_return_the_branch_row() {
        let (_directory, mut states, children) = trie_states(0);
        let (state, sdk) = states.remove(0);
        let requests = requested(&sdk, &children);
        let published = state.flat().core().published.load_full();
        let table = published.published.view.branches().unwrap();
        let mut selected = None;
        for ((hash, prefix, nibble), expected) in &requests {
            if !prefix.starts_with(&[0xA0; 32]) || (prefix.len() == 32 && nibble.is_none()) {
                continue;
            }
            let key = sp_trie::prefixed_key::<BlakeTwo256>(hash, (prefix, *nibble));
            if let Some(row) = table.get(key.as_slice()).unwrap() {
                assert_eq!(Some(row.value().1), expected.as_deref());
                selected = Some((*hash, prefix.clone(), *nibble, row.value().1.to_vec()));
                break;
            }
        }
        let (hash, prefix, nibble, expected) = selected.unwrap();
        drop(published);
        crate::nodes::tests::clear(&state.flat().cache);
        let node = state.flat().node(None, &hash, &(&prefix, nibble)).unwrap().unwrap();
        assert_eq!(node, expected);
    }

    #[test]
    fn large_map_key_iteration_reads_no_earlier_version_at_any_read_tier() {
        large_map_key_iteration(false);
    }

    #[test]
    fn large_map_key_iteration_cost_is_stable_across_every_read_tier() {
        large_map_key_iteration(true);
    }

    struct Map {
        prefix: [u8; 32],
        entries: u32,
        iterated: u32,
        bootstrap: Vec<crate::Row>,
        headers: Vec<Header>,
        deltas: Vec<StorageCollection>,
        present: Vec<BTreeSet<u32>>,
        pages: Vec<u32>,
    }

    static MAP_BUILDS: core::sync::atomic::AtomicUsize = core::sync::atomic::AtomicUsize::new(0);

    fn map_pages(entries: u32) -> Vec<u32> {
        use crate::file::packed::{Binding, Directory, Kind, Packed, RegionKey};
        let first = BLOCKS_PER_FILE - 9;
        let prefix = [0x42; 32];
        let kind = crate::file::Kind::Storage(crate::file::Storage::Snapshot(Entry::Main(
            Entry::of(&prefix).into_owned(),
        )));
        let range = crate::file::Range::Snapshot(first);
        let binding = Binding { chain: H256::zero(), kind: Kind::of(&kind), range: range.clone() }
            .bytes(BLOCKS_PER_FILE);
        let rows = (0..entries)
            .map(|index| {
                let key = [&prefix[..], &(2 * index).to_be_bytes()].concat();
                crate::file::raw::storage(
                    &key,
                    first,
                    Some(StorageBytes::hashed(&[7; 80])),
                    64 << 20,
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        let directory = shukuzo_test_utils::directory::scratch();
        let mut output = tempfile::tempfile().unwrap();
        let writer = Packed::new(
            &mut output,
            directory.path(),
            &binding,
            crate::file::Domain { first, last: first },
            64 << 20,
        )
        .unwrap();
        let (written, _, _) = writer
            .push(RegionKey::of(&kind, &range), crate::file::Domain { first, last: first }, &rows)
            .unwrap()
            .finish()
            .unwrap();
        let mut opened =
            Directory::open(&output, written.file, written.footer_crc, &binding, 64 << 20).unwrap();
        let mut starts = Vec::new();
        opened
            .visit(&output, |region| {
                let pages = crate::file::raw::Pages::from_checked_region(
                    crate::file::Input::Shared(Arc::new(output.try_clone().unwrap())),
                    &region,
                    None,
                    64 << 20,
                )?;
                let index = pages.index();
                starts.extend(
                    (0..index.len())
                        .filter_map(|page| index.fence(page).map(|_| index.ordinal(page))),
                );
                Ok(())
            })
            .unwrap();
        assert_eq!(starts.first(), Some(&0));
        starts
    }

    fn spread(entries: u32, iterated: u32, number: u32) -> BTreeSet<u32> {
        (0..3_000_u32)
            .map(|draw| {
                let seed = [&number.to_le_bytes()[..], &draw.to_le_bytes()].concat();
                2 * (u32::from_le_bytes(bytes(&seed, 4).try_into().unwrap()) % entries)
            })
            .filter(|index| *index >= iterated)
            .collect()
    }

    fn spread_pages(entries: u32, iterated: u32, starts: &[u32], number: u32) -> usize {
        spread(entries, iterated, number)
            .into_iter()
            .map(|index| starts.partition_point(|start| *start <= index / 2) - 1)
            .collect::<BTreeSet<_>>()
            .len()
    }

    fn smallest_map(iterated: u32) -> (u32, Vec<u32>) {
        let (mut low, mut high) = (iterated / 2 + 1, 4_096);
        assert!(map_pages(high).iter().any(|start| *start > iterated / 2));
        while low < high {
            let middle = low + (high - low) / 2;
            if map_pages(middle).iter().any(|start| *start > iterated / 2) {
                high = middle;
            } else {
                low = middle + 1;
            }
        }
        assert!(!map_pages(low - 1).iter().any(|start| *start > iterated / 2));
        (low..=4_096)
            .find_map(|entries| {
                let starts = map_pages(entries);
                if (BLOCKS_PER_FILE - 8..=BLOCKS_PER_FILE + 3)
                    .all(|number| spread_pages(entries, iterated, &starts, number) >= 2)
                {
                    Some((entries, starts))
                } else {
                    None
                }
            })
            .unwrap()
    }

    fn large_map() -> &'static Map {
        static MAP: std::sync::LazyLock<Map> = std::sync::LazyLock::new(|| {
            // Indices below this bound change membership; every iteration returns keys below it.
            const ITERATED: u32 = 1_400;
            let _ = MAP_BUILDS.fetch_add(1, core::sync::atomic::Ordering::Relaxed);
            let (entries, pages) = smallest_map(ITERATED);
            let prefix = [0x42; 32];
            let key = |index: u32| [&prefix[..], &index.to_be_bytes()].concat();
            let first = BLOCKS_PER_FILE - 9;
            let last = BLOCKS_PER_FILE + 3;
            let (bootstrap, headers, deltas, present) = {
                let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
                sdk.insert(
                    [
                        (
                            None,
                            vec![(
                                sp_storage::well_known_keys::CODE.to_vec(),
                                Some(crate::store::tests::runtime_code()),
                            )],
                        ),
                        (
                            None,
                            (0..entries)
                                .map(|index| (key(2 * index), Some(bytes(&key(2 * index), 80))))
                                .collect(),
                        ),
                    ],
                    StateVersion::V1,
                );
                let bootstrap = shukuzo_test_support::rows!(crate, &sdk, &[], StateVersion::V1)
                    .into_iter()
                    .collect::<Result<Vec<crate::Row>, StoreError>>()
                    .unwrap();
                // The present indices below ITERATED after each block; above it every even index is.
                let mut present = vec![(0..ITERATED).step_by(2).collect::<BTreeSet<u32>>()];
                let mut headers = vec![Header {
                    number: first,
                    parent_hash: H256::zero(),
                    state_root: *sdk.root(),
                    extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V1),
                    digest: Default::default(),
                }];
                let mut deltas = Vec::new();
                for number in first + 1..=last {
                    let offset = number - first;
                    let salt = number.to_le_bytes();
                    let mut delta = BTreeMap::new();
                    let mut members = present.last().unwrap().clone();
                    for &index in &members {
                        let _ = delta.insert(
                            key(index),
                            Some(bytes(&[&key(index), &salt[..]].concat(), 80)),
                        );
                    }
                    for index in spread(entries, ITERATED, number) {
                        let _ = delta.insert(
                            key(index),
                            Some(bytes(&[&key(index), &salt[..]].concat(), 80)),
                        );
                    }
                    let inserted = 2 * (offset * 37 % (ITERATED / 2 - 100)) + 1;
                    let deleted = 2 * (offset * 53 % (ITERATED / 2 - 100));
                    let _ = members.insert(inserted);
                    let _ = members.remove(&deleted);
                    let _ = delta.insert(key(inserted), Some(bytes(&key(inserted), 80)));
                    let _ = delta.insert(key(deleted), None);
                    present.push(members);
                    let delta = delta.into_iter().collect::<StorageCollection>();
                    sdk.insert(vec![(None, delta.clone())], StateVersion::V1);
                    deltas.push(delta);
                    headers.push(Header {
                        number,
                        parent_hash: headers.last().unwrap().hash(),
                        state_root: *sdk.root(),
                        extrinsics_root: BlakeTwo256::ordered_trie_root(
                            Vec::new(),
                            StateVersion::V1,
                        ),
                        digest: Default::default(),
                    });
                }
                (bootstrap, headers, deltas, present)
            };
            Map { prefix, entries, iterated: ITERATED, bootstrap, headers, deltas, present, pages }
        });
        &MAP
    }

    #[test]
    fn large_map_preparation_is_shared() {
        let first = large_map();
        let second = large_map();
        assert!(core::ptr::eq(first, second));
        assert_eq!(MAP_BUILDS.load(core::sync::atomic::Ordering::Relaxed), 1);
        assert!(first.entries <= 4_096);
        assert!(first.pages.len() >= 2);
        assert!((BLOCKS_PER_FILE - 8..=BLOCKS_PER_FILE + 3).all(|number| spread_pages(
            first.entries,
            first.iterated,
            &first.pages,
            number
        ) >= 2));
        writeln!(
            std::io::stdout().lock(),
            "map entries={} snapshot_pages={} background_pages_per_block={:?}",
            first.entries,
            first.pages.len(),
            (BLOCKS_PER_FILE - 8..=BLOCKS_PER_FILE + 3)
                .map(|number| spread_pages(first.entries, first.iterated, &first.pages, number))
                .collect::<Vec<_>>()
        )
        .unwrap();
        assert_eq!(first.bootstrap.len(), first.entries as usize + 1);
        assert_eq!(first.headers.len(), first.present.len());
        assert_eq!(first.deltas.len() + 1, first.headers.len());
    }

    /// Iterates 100 keys of a large map before and after drain, reopen and closing.
    fn large_map_key_iteration(costs: bool) {
        #[derive(Debug, Default)]
        struct Cost {
            gets: u64,
            pages: u64,
            metadata: u64,
        }

        let map = large_map();
        let (bootstrap, headers, deltas, present) =
            (&map.bootstrap, &map.headers, &map.deltas, &map.present);
        let prefix = map.prefix;
        let key = |index: u32| [&prefix[..], &index.to_be_bytes()].concat();
        let first = headers[0].number;
        let last = headers.last().unwrap().number;
        // keys3's start: the head's 500th key of the map.
        let start = {
            let head = present.last().unwrap();
            let index = *head.iter().nth(500).unwrap();
            key(index)
        };
        let expected = |block: u32, after: Option<&[u8]>| {
            let members = &present[(block - first) as usize];
            members
                .iter()
                .copied()
                .chain((map.iterated..2 * map.entries).step_by(2))
                .map(key)
                .filter(|key| after.is_none_or(|after| key.as_slice() > after))
                .take(100)
                .collect::<Vec<_>>()
        };

        let directory = shukuzo_test_utils::directory::scratch();
        let forks = headers
            .iter()
            .enumerate()
            .map(|(index, header)| spec::fork(index as u64, (header.hash(), header.number)))
            .collect::<Vec<_>>();
        let store = open(directory.path(), &forks);
        let mut authority = store.chain().authority_set();
        let finalized =
            authority.advance(core::slice::from_ref(&headers[0]), None).unwrap().unwrap();
        {
            let _import = store.import_lock().write();
            let _ = store.bootstrap(bootstrap.iter().cloned().map(Ok), &finalized, None).unwrap();
        }
        {
            let _import = store.import_lock().upgradable_read();
            assert_eq!(store.close().unwrap(), Some(first..=first));
        }
        {
            let kind = crate::file::Kind::Storage(crate::file::Storage::Snapshot(Entry::Main(
                Entry::of(&prefix).into_owned(),
            )));
            let pin = store.pin(&kind, first).unwrap();
            let pages = pin.sized().unwrap();
            let index = pages.index();
            let starts = (0..index.len())
                .filter_map(|page| index.fence(page).map(|_| index.ordinal(page)))
                .collect::<Vec<_>>();
            assert_eq!(starts, map.pages);
        }
        for (header, delta) in headers[1..].iter().zip(deltas) {
            let finalized =
                authority.advance(core::slice::from_ref(header), None).unwrap().unwrap();
            let _import = store.import_lock().write();
            let _ = store
                .commit(
                    crate::Candidate {
                        changes: Unfinalized::new(
                            header.clone(),
                            delta.clone(),
                            Vec::new(),
                            StateVersion::V1,
                            crate::Parents::seeded(crate::SeedableRandomState::fixed()),
                        ),
                        body: shukuzo_test_support::history::empty_body(),
                        version: StateVersion::V1,
                    },
                    &finalized,
                )
                .unwrap();
        }

        let sample = |store: &crate::Store, state: BlockTrie<FlatStorage>, after: Option<&[u8]>| {
            if costs {
                let warmed = state
                    .keys(args(None, Some(&prefix), after, true))
                    .unwrap()
                    .take(100)
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap();
                assert_eq!(warmed.len(), 100);
            }
            store.core().cache.clear();
            crate::probe::tests::clear(crate::probe::Site::FlatRowGot);
            let native_reads = crate::state::kept::tests::watch_native_reads();
            let keys = state
                .keys(args(None, Some(&prefix), after, true))
                .unwrap()
                .take(100)
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            let reads = native_reads.get();
            let cost = Cost {
                gets: u64::try_from(crate::probe::tests::counted(crate::probe::Site::FlatRowGot))
                    .unwrap(),
                pages: reads.1,
                metadata: reads.2,
            };
            if !costs {
                let repeated = state
                    .keys(args(None, Some(&prefix), after, true))
                    .unwrap()
                    .take(100)
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap();
                assert_eq!(repeated, keys);
            }
            (keys, cost)
        };
        let compare = |store: &crate::Store, tier: &str, blocks: core::ops::RangeInclusive<u32>| {
            for after in [None, Some(start.as_slice())] {
                let (keys, head) = sample(store, store.state().unwrap(), after);
                assert_eq!(keys, expected(last, after), "{tier}: keys at the head");
                for block in blocks.clone() {
                    let hash = headers[(block - first) as usize].hash();
                    let state = store.state_at(hash, TrieCacheContext::Untrusted).unwrap();
                    let (keys, cost) = sample(store, state, after);
                    assert_eq!(keys, expected(block, after), "{tier}: keys at {block}");
                    let returned = keys.len() as u64;
                    if costs {
                        assert!(
                            cost.gets <= head.gets + returned
                                && cost.pages <= head.pages + returned
                                && cost.metadata <= head.metadata + returned,
                            "{tier}: block {block} from {after:?} costs {cost:?} against the head's {head:?} for {returned} keys"
                        );
                    }
                }
            }
        };

        let published = store.core().published.load();
        assert_eq!(published.published.drained(), first);
        drop(published);
        let frozen =
            store.overlay().read().frozen().map(
                |crate::store::LiveGeneration { ordinal: _, blocks: range, generation: _ }| range,
            );
        assert_eq!(frozen, Some(first + 1..=BLOCKS_PER_FILE - 1));
        compare(&store, "live", first..=last);
        drop(store);

        let store = open(directory.path(), &forks);
        let published = store.core().published.load();
        assert_eq!(published.published.drained(), first);
        drop(published);
        compare(&store, "reopened", first..=last);
        let crate::store::LiveGeneration { ordinal: _, blocks: _, generation } =
            store.overlay().read().frozen().unwrap();
        {
            let closing = store.closing().lock();
            while store.drain(&closing, None).unwrap() {}
        }
        assert!(generation.blocks().is_empty(), "the drain clears the generation's map");
        drop(generation);
        let published = store.core().published.load();
        assert_eq!(published.published.drained(), BLOCKS_PER_FILE - 1);
        assert!(
            published
                .published
                .catalogue
                .iter()
                .any(|((kind, from), _)| crate::close::tests::segment(&store, kind, *from))
        );
        drop(published);
        compare(&store, "drained", first..=last);
        drop(store);

        let store = open(directory.path(), &forks);
        compare(&store, "drained reopened", first..=last);
        {
            let _import = store.import_lock().upgradable_read();
            let mut closed = Vec::new();
            while let Some(range) = store.close().unwrap() {
                closed.push(range);
            }
            assert_eq!(
                closed.last().map(|range| *range.end()),
                Some(BLOCKS_PER_FILE - 1),
                "closing reaches the block-file boundary: {closed:?}"
            );
        }
        compare(&store, "closed", first..=last);
    }

    /// Reconstructing a segment block's Merkle values gives its header's root, although every
    /// branch node of an entry earlier than the changing one changes at a later block.
    #[test]
    fn segment_merkle_values_precede_a_later_entry_change() {
        const KEYS: u32 = 5_000;
        let (large, small) = ([0x41; 32], [0x42; 32]);
        let key = |entry: &[u8; 32], index: u32| [&entry[..], &index.to_be_bytes()].concat();
        let first = BLOCKS_PER_FILE - 9;
        let last = BLOCKS_PER_FILE - 1;
        let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
        sdk.insert(
            [
                (
                    None,
                    vec![(
                        sp_storage::well_known_keys::CODE.to_vec(),
                        Some(crate::store::tests::runtime_code()),
                    )],
                ),
                (
                    None,
                    (0..KEYS)
                        .map(|index| (key(&large, index), Some(bytes(&key(&large, index), 40))))
                        .chain((0..4).map(|index| (key(&small, index), Some(vec![0; 40]))))
                        .collect(),
                ),
            ],
            StateVersion::V1,
        );
        let bootstrap = shukuzo_test_support::rows!(crate, &sdk, &[], StateVersion::V1);
        let mut headers = vec![Header {
            number: first,
            parent_hash: H256::zero(),
            state_root: *sdk.root(),
            extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V1),
            digest: Default::default(),
        }];
        let mut deltas = Vec::new();
        for number in first + 1..=last {
            let salt = number.to_le_bytes();
            // The large entry changes, every branch node with it, only after the first block.
            let delta = if number == first + 2 {
                (0..KEYS)
                    .map(|index| {
                        let key = key(&large, index);
                        let value = bytes(&[&key, &salt[..]].concat(), 40);
                        (key, Some(value))
                    })
                    .collect::<StorageCollection>()
            } else {
                vec![(key(&small, number % 4), Some(bytes(&salt, 40)))]
            };
            sdk.insert(vec![(None, delta.clone())], StateVersion::V1);
            deltas.push(delta);
            headers.push(Header {
                number,
                parent_hash: headers.last().unwrap().hash(),
                state_root: *sdk.root(),
                extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V1),
                digest: Default::default(),
            });
        }

        let directory = shukuzo_test_utils::directory::scratch();
        let forks = headers
            .iter()
            .enumerate()
            .map(|(index, header)| spec::fork(index as u64, (header.hash(), header.number)))
            .collect::<Vec<_>>();
        let store = open(directory.path(), &forks);
        let mut authority = store.chain().authority_set();
        let finalized =
            authority.advance(core::slice::from_ref(&headers[0]), None).unwrap().unwrap();
        {
            let _import = store.import_lock().write();
            let _ = store.bootstrap(bootstrap.into_iter(), &finalized, None).unwrap();
        }
        {
            let _import = store.import_lock().upgradable_read();
            assert_eq!(store.close().unwrap(), Some(first..=first));
        }
        for (header, delta) in headers[1..].iter().zip(deltas) {
            let finalized =
                authority.advance(core::slice::from_ref(header), None).unwrap().unwrap();
            let _import = store.import_lock().write();
            let _ = store
                .commit(
                    crate::Candidate {
                        changes: Unfinalized::new(
                            header.clone(),
                            delta,
                            Vec::new(),
                            StateVersion::V1,
                            crate::Parents::seeded(crate::SeedableRandomState::fixed()),
                        ),
                        body: shukuzo_test_support::history::empty_body(),
                        version: StateVersion::V1,
                    },
                    &finalized,
                )
                .unwrap();
        }
        {
            let closing = store.closing().lock();
            while store.drain(&closing, None).unwrap() {}
        }
        let published = store.core().published.load();
        assert_eq!(published.published.drained(), last);
        drop(published);

        let root = |header: &Header| {
            let state = store.state_at(header.hash(), TrieCacheContext::Untrusted).unwrap();
            store.core().cache.clear();
            assert_eq!(
                state.storage_root(core::iter::empty(), StateVersion::V1).0,
                header.state_root
            );
        };
        root(&headers[1]);
        root(&headers[2]);
    }

    fn items_after_snapshot(
        directory: &std::path::Path,
    ) -> (Arc<crate::Store>, Vec<Header>, Vec<InMemoryBackend<BlakeTwo256>>) {
        let (kept, map, doomed, large) = ([0x41; 32], [0x43; 32], [0x44; 32], [0x45; 32]);
        // More keys than one native page holds, so an iteration spans several captures.
        let large_key = |index: u32| [&large[..], &index.to_be_bytes()[..]].concat();
        let key = |entry: &[u8; 32], index: u8| [&entry[..], &[index; 3][..]].concat();
        let (inline, hashed) = (b"later-inline".to_vec(), b"later-hashed".to_vec());
        let child = ChildInfo::new_default(b"later");
        let child_key = |index: u8| vec![index; 4];
        let first = BLOCKS_PER_FILE - 9;
        let last = BLOCKS_PER_FILE + 3;
        let created = first + 3;
        let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
        sdk.insert(
            [(
                None,
                vec![
                    (
                        sp_storage::well_known_keys::CODE.to_vec(),
                        Some(crate::store::tests::runtime_code()),
                    ),
                    (key(&kept, 0), Some(vec![1; 40])),
                ],
            )],
            StateVersion::V1,
        );
        let bootstrap = shukuzo_test_support::rows!(crate, &sdk, &[], StateVersion::V1);
        let mut states = vec![sdk.clone()];
        let mut headers = vec![Header {
            number: first,
            parent_hash: H256::zero(),
            state_root: *sdk.root(),
            extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V1),
            digest: Default::default(),
        }];
        let mut deltas = Vec::new();
        for number in first + 1..=last {
            let salt = number.to_le_bytes();
            let value = |key: &[u8], length| Some(bytes(&[key, &salt[..]].concat(), length));
            let mut top = vec![(key(&kept, 0), value(&key(&kept, 0), 40))];
            let mut children = Vec::new();
            match number.checked_sub(created) {
                Some(0) => {
                    for (written, length) in [
                        (key(&map, 0), 8),
                        (key(&map, 1), 40),
                        (key(&map, 2), 33),
                        (key(&doomed, 0), 8),
                        (key(&doomed, 1), 40),
                        (inline.clone(), 4),
                        (hashed.clone(), 40),
                    ] {
                        top.push((written.clone(), value(&written, length)));
                    }
                    for index in 0..2 {
                        children.push((child_key(index), value(&child_key(index), 40)));
                    }
                    for index in 0..3 * crate::file::PAGE_ROWS {
                        top.push((large_key(index), value(&large_key(index), 8)));
                    }
                }
                Some(2) => {
                    top.extend([
                        (key(&map, 1), value(&key(&map, 1), 8)),
                        (key(&map, 3), value(&key(&map, 3), 40)),
                        (inline.clone(), value(&inline, 4)),
                    ]);
                    children.push((child_key(2), value(&child_key(2), 8)));
                }
                Some(4) => {
                    top.extend([
                        (key(&map, 0), None),
                        (key(&doomed, 0), None),
                        (key(&doomed, 1), None),
                        (hashed.clone(), value(&hashed, 40)),
                    ]);
                    children.push((child_key(0), None));
                }
                Some(5) => top.push((key(&doomed, 2), value(&key(&doomed, 2), 40))),
                Some(6) => top.push((inline.clone(), None)),
                _ => {}
            }
            sdk.insert(
                vec![(None, top.clone()), (Some(child.clone()), children.clone())],
                StateVersion::V1,
            );
            states.push(sdk.clone());
            deltas.push((top, children));
            headers.push(Header {
                number,
                parent_hash: headers.last().unwrap().hash(),
                state_root: *sdk.root(),
                extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V1),
                digest: Default::default(),
            });
        }
        assert!(
            states[(created - first - 1) as usize]
                .storage(&child.prefixed_storage_key())
                .unwrap()
                .is_none()
                && states[(created - first) as usize]
                    .storage(&child.prefixed_storage_key())
                    .unwrap()
                    .is_some(),
            "the child trie is first written at {created}"
        );

        let forks = headers
            .iter()
            .enumerate()
            .map(|(index, header)| spec::fork(index as u64, (header.hash(), header.number)))
            .collect::<Vec<_>>();
        let chain = crate::chain::tests::chain(&forks);
        let store = crate::Store::open(
            directory,
            chain,
            Vec::new(),
            None,
            crate::Resources {
                hasher: crate::SeedableRandomState::fixed(),
                pools: crate::store::tests::pools(),
                budgets: crate::Budgets { cache_bytes: 64 << 20 },
            },
            None,
            &crate::testing::RANDOMNESS,
        )
        .unwrap();
        let mut authority = store.chain().authority_set();
        let finalized =
            authority.advance(core::slice::from_ref(&headers[0]), None).unwrap().unwrap();
        {
            let _import = store.import_lock().write();
            let _ = store.bootstrap(bootstrap.into_iter(), &finalized, None).unwrap();
        }
        {
            let _import = store.import_lock().upgradable_read();
            assert_eq!(store.close().unwrap(), Some(first..=first));
        }
        for (header, (top, children)) in headers[1..].iter().zip(deltas) {
            let finalized =
                authority.advance(core::slice::from_ref(header), None).unwrap().unwrap();
            let _import = store.import_lock().write();
            let _ = store
                .commit(
                    crate::Candidate {
                        changes: Unfinalized::new(
                            header.clone(),
                            top,
                            vec![(child.storage_key().to_vec(), children)],
                            StateVersion::V1,
                            crate::Parents::seeded(crate::SeedableRandomState::fixed()),
                        ),
                        body: shukuzo_test_support::history::empty_body(),
                        version: StateVersion::V1,
                    },
                    &finalized,
                )
                .unwrap();
        }

        (store, headers, states)
    }

    fn with_concurrent_closing<T: Send>(
        store: &crate::Store,
        read: impl FnOnce(std::sync::mpsc::SyncSender<()>) -> T + Send,
        close: impl FnOnce() + Send,
    ) -> T {
        let revision = store.core().published.load().published.revision;
        let (captured, capture) = std::sync::mpsc::sync_channel(1);
        #[expect(
            clippy::disallowed_methods,
            reason = "the test owns concurrent readers and closing and joins them before returning"
        )]
        std::thread::scope(|scope| {
            let reading = scope.spawn(move || read(captured));
            capture.recv().expect("the read captures its tables");
            let writing = scope.spawn(close);
            writing.join().unwrap();
            let result = reading.join().unwrap();
            assert_ne!(store.core().published.load().published.revision, revision);
            result
        })
    }

    /// Reads of entries created inside an Open range match the SDK across drains and closings.
    #[test]
    fn items_created_after_their_snapshot_read_at_every_block() {
        let (kept, map, doomed, large) = ([0x41; 32], [0x43; 32], [0x44; 32], [0x45; 32]);
        let key = |entry: &[u8; 32], index: u8| [&entry[..], &[index; 3][..]].concat();
        let (inline, hashed) = (b"later-inline".to_vec(), b"later-hashed".to_vec());
        let child = ChildInfo::new_default(b"later");
        let child_key = |index: u8| vec![index; 4];
        let first = BLOCKS_PER_FILE - 9;
        let last = BLOCKS_PER_FILE + 3;
        let created = first + 3;
        let directory = shukuzo_test_utils::directory::scratch();
        let (store, headers, states) = items_after_snapshot(directory.path());
        let forks = headers
            .iter()
            .enumerate()
            .map(|(index, header)| spec::fork(index as u64, (header.hash(), header.number)))
            .collect::<Vec<_>>();
        let probes = [
            map.to_vec(),
            key(&map, 0),
            key(&map, 1),
            key(&map, 2),
            key(&map, 3),
            key(&map, 4),
            [&map[..], &[1][..]].concat(),
            key(&doomed, 0),
            key(&doomed, 1),
            key(&doomed, 2),
            key(&doomed, 3),
            inline.clone(),
            hashed.clone(),
            [&inline[..], &[0][..]].concat(),
            key(&kept, 0),
            key(&kept, 1),
            child.prefixed_storage_key().into_inner(),
        ];
        let after = key(&map, 1);
        let iterations = [
            (None, Some(map.as_slice()), None, false),
            (None, Some(doomed.as_slice()), None, false),
            (None, Some(map.as_slice()), Some(after.as_slice()), true),
            (None, None, None, false),
            (Some(&child), None, None, false),
        ];
        let compare = |store: &crate::Store, tier: &str| {
            for block in first..=last {
                let expected = &states[(block - first) as usize];
                let state = store
                    .state_at(headers[(block - first) as usize].hash(), TrieCacheContext::Untrusted)
                    .unwrap();
                for probe in &probes {
                    let probe = probe.as_slice();
                    assert_eq!(
                        state.storage(probe).map_err(|error| report(&error)),
                        Ok(expected.storage(probe).unwrap()),
                        "{tier}: value of {probe:?} at {block}"
                    );
                }
                for index in 0..4 {
                    let probe = child_key(index);
                    assert_eq!(
                        state.child_storage(&child, &probe).unwrap(),
                        expected.child_storage(&child, &probe).unwrap(),
                        "{tier}: child value of {probe:?} at {block}"
                    );
                }
                for &(child, prefix, start, exclusive) in &iterations {
                    let args = || args(child, prefix, start, exclusive);
                    assert_eq!(
                        pairs(&state, args()),
                        pairs(expected, args()),
                        "{tier}: pairs of {child:?} {prefix:?} from {start:?} at {block}"
                    );
                }
            }
        };

        compare(&store, "live");
        // An iteration begun while the flat state holds its block continues below it once the
        // drain passes the block, its later pages proven by the inventory.
        let begun = created + 1;
        let state = store
            .state_at(headers[(begun - first) as usize].hash(), TrieCacheContext::Untrusted)
            .unwrap();
        let mut iteration = state.pairs(args(None, Some(&large), None, false)).unwrap();
        let mut read = iteration
            .by_ref()
            .take(crate::file::PAGE_ROWS as usize + 1)
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        {
            let closing = store.closing().lock();
            while store.drain(&closing, None).unwrap() {}
        }
        read.extend(iteration.map(|pair| pair.map_err(|error| report(&error)).unwrap()));
        assert_eq!(
            read,
            pairs(&states[(begun - first) as usize], args(None, Some(&large), None, false)),
            "an iteration across the drain at {begun}"
        );
        drop(state);
        let published = store.core().published.load();
        assert_eq!(published.published.drained(), BLOCKS_PER_FILE - 1);
        assert!(
            !published.published.catalogue.keys().any(
                |(kind, _)| matches!(kind, crate::file::Kind::Storage(
                    crate::file::Storage::Snapshot(entry)
                ) if *entry == Entry::Main(
                    Entry::of(&map).into_owned()
                ))
            ),
            "the map has no snapshot"
        );
        drop(published);
        compare(&store, "drained");
        drop(store);
        let store = open(directory.path(), &forks);
        compare(&store, "drained reopened");
        let actual = with_concurrent_closing(
            &store,
            |captured| {
                crate::probe::tests::once(crate::probe::Site::TablesCaptured, move || {
                    captured.send(()).expect("the test awaits the capture");
                });
                let cursor = crate::import::history::point::Rows::<crate::file::Row>::new(
                    Arc::clone(store.core()),
                    &store.chain().genesis_hash(),
                    crate::import::history::point::Request {
                        entry: Entry::Main(Entry::of(&large).into_owned()),
                        block: begun,
                        prefix: large.to_vec(),
                        limit: crate::import::history::point::Limit {
                            rows: crate::file::PAGE_ROWS as usize,
                            bytes: usize::MAX,
                        },
                        absent: crate::import::history::point::Absent::Baseline,
                        provenance: crate::import::history::point::Provenance::Reported,
                        admit: shukuzo_core::memory::Charge::default(),
                    },
                    crate::store::Hold::Work(store.core().lease(begun)),
                    Arc::new(crate::state::kept::Publication::current(store.core())),
                );
                cursor
                    .flat_map(|(rows, _)| rows.unwrap())
                    .map(|row| {
                        let StorageBytes { hashed: _, bytes: value } =
                            crate::file::storage(row.payload()).unwrap().unwrap();
                        let value = value.to_vec();
                        (row.key().to_vec(), value)
                    })
                    .collect::<Vec<_>>()
            },
            || {
                let _import = store.import_lock().upgradable_read();
                while store.close().unwrap().is_some() {}
            },
        );
        assert_eq!(
            actual,
            pairs(&states[(begun - first) as usize], args(None, Some(&large), None, false)),
            "the read retries retired segment identities against the new catalogue"
        );
        assert!(
            !store
                .core()
                .published
                .load()
                .published
                .catalogue
                .keys()
                .any(|(kind, from)| crate::close::tests::segment(&store, kind, *from)),
            "closing replaces every segment"
        );
        compare(&store, "closed");
        drop(store);
        let store = open(directory.path(), &forks);
        compare(&store, "closed reopened");
    }

    #[test]
    fn closed_state_reads_allocate_only_the_returned_value() {
        let directory = shukuzo_test_utils::directory::scratch();
        let (store, headers, states) = items_after_snapshot(directory.path());
        let state = state_at(&store, headers[4].hash());
        let sdk = &states[4];
        let child = ChildInfo::new_default(b"later");
        let map_key = |index: u8| [[0x43; 32].as_slice(), &[index; 3]].concat();
        let probes = [
            (None, map_key(0), map_key(2)),
            (None, b"later-inline".to_vec(), b"later-inline".to_vec()),
            (Some(&child), vec![0; 4], vec![1; 4]),
            (Some(&child), vec![0; 4], vec![9; 4]),
            (Some(&child), vec![8; 256], vec![9; 256]),
        ];
        let expected = |child: Option<&ChildInfo>, key: &[u8]| match child {
            None => sdk.storage(key).unwrap(),
            Some(child) => sdk.child_storage(child, key).unwrap(),
        };
        for (child, first, _) in &probes {
            let actual = match child {
                None => state.storage(first).unwrap(),
                Some(child) => state.child_storage(child, first).unwrap(),
            };
            assert_eq!(actual, expected(*child, first));
        }
        {
            let closing = store.closing().lock();
            while store.drain(&closing, None).unwrap() {}
        }
        store.close_all().unwrap();
        assert!(store.core().published.load().published.drained() > headers[4].number);
        let files: Vec<_> = store
            .core()
            .published
            .load()
            .published
            .catalogue
            .iter()
            .map(|(_, kept)| kept.record().file.hash())
            .collect();
        for (child, first, second) in &probes {
            store.core().values.clear();
            let actual = match child {
                None => state.storage(first).unwrap(),
                Some(child) => state.child_storage(child, first).unwrap(),
            };
            assert_eq!(actual, expected(*child, first));
            // The source read is measured without the value cache's lookup or insertion.
            let read = |key: &[u8]| {
                state
                    .flat()
                    .resolve(*child, key, &mut |found| {
                        Ok(found.map(|value| value.bytes.into_owned()))
                    })
                    .unwrap()
            };
            let reads = crate::file::raw::tests::reads::reset(
                [crate::store::tests::pool(&store), store.closing_pool()],
                files.len(),
            );
            crate::probe::tests::clear(crate::probe::Site::SnapshotLookup);
            let (actual, bytes) = crate::tests::allocated_bytes(|| read(second));
            let allocations = crate::tests::calls();
            assert_eq!(actual, expected(*child, second));
            assert_eq!(
                crate::probe::tests::counted(crate::probe::Site::SnapshotLookup),
                0,
                "{child:?} {second:?}: the entry's sources were already selected"
            );
            for file in &files {
                assert_eq!(reads.of(*file).opens, 0, "{child:?} {second:?}: opened {file:?} again");
            }
            assert_eq!(
                allocations,
                usize::from(actual.is_some()),
                "{child:?} {second:?}: only the returned value allocates"
            );
            let capacity = match actual {
                Some(value) => value.capacity(),
                None => 0,
            };
            assert_eq!(bytes, capacity);
        }
    }

    /// A read that fails partway through a closed state's keys or pairs ends the iteration with
    /// its error: the rows before it are a prefix of the state's, nothing follows the error, and
    /// the iteration is not complete, so no caller takes a shortened answer for the whole one.
    /// The fault is every kept file cut to nothing, which the next read finds shorter than its
    /// record.
    #[test]
    fn a_failed_read_ends_key_and_pair_iteration_with_its_error() {
        let directory = shukuzo_test_utils::directory::scratch();
        let (store, headers, states) = items_after_snapshot(directory.path());
        {
            let closing = store.closing().lock();
            while store.drain(&closing, None).unwrap() {}
        }
        store.close_all().unwrap();
        assert!(store.core().published.load().published.drained() > headers[4].number);
        let expected = pairs(&states[4], args(None, None, None, false));
        let state = state_at(&store, headers[4].hash());
        let mut keys = state.raw_iter(args(None, None, None, false)).unwrap();
        let mut pairs = state.raw_iter(args(None, None, None, false)).unwrap();
        let mut named = vec![keys.next_key(&state).unwrap().unwrap()];
        let mut yielded = vec![pairs.next_pair(&state).unwrap().unwrap()];
        let files: Vec<_> = store
            .core()
            .published
            .load()
            .published
            .catalogue
            .iter()
            .map(|(_, kept)| kept.record().file.name())
            .collect();
        for file in files {
            std::fs::OpenOptions::new()
                .write(true)
                .open(store.core().directory.join(file))
                .unwrap()
                .set_len(0)
                .unwrap();
        }
        store.core().cache.clear();
        store.core().values.clear();
        let key_error = loop {
            match keys.next_key(&state).expect("a failed read ends the keys with its error") {
                Ok(key) => named.push(key),
                Err(error) => break error,
            }
        };
        let pair_error = loop {
            match pairs.next_pair(&state).expect("a failed read ends the pairs with its error") {
                Ok(pair) => yielded.push(pair),
                Err(error) => break error,
            }
        };
        for error in [key_error, pair_error] {
            assert!(matches!(error, StoreError::FileLengthMismatch { .. }), "{error:?}");
        }
        assert!(keys.next_key(&state).is_none());
        assert!(pairs.next_pair(&state).is_none());
        assert!(!keys.was_complete());
        assert!(!pairs.was_complete());
        assert!(yielded.len() < expected.len());
        assert_eq!(yielded, expected[..yielded.len()]);
        assert!(named.len() < expected.len());
        assert!(named.iter().eq(expected[..named.len()].iter().map(|(key, _)| key)));
    }

    /// A scan above the drained block of an entry no snapshot holds reads the flat rows, never
    /// the inventory, so a closing's read does not wait for a reader preparing it.
    #[test]
    fn undrained_scan_without_a_snapshot_waits_for_no_inventory() {
        let map = [0x43; 32];
        let first = BLOCKS_PER_FILE - 9;
        let last = BLOCKS_PER_FILE + 3;
        let directory = shukuzo_test_utils::directory::scratch();
        let (store, headers, states) = items_after_snapshot(directory.path());
        assert!(store.core().published.load().published.drained() < last);
        let state = store
            .state_at(headers[(last - first) as usize].hash(), TrieCacheContext::Untrusted)
            .unwrap();
        let (sent, read) = std::sync::mpsc::sync_channel(1);
        #[expect(
            clippy::disallowed_methods,
            reason = "the read runs beside the held preparation and reports through the channel"
        )]
        std::thread::scope(|scope| {
            let _ = scope.spawn(|| sent.send(pairs(&state, args(None, Some(&map), None, false))));
            let read = read
                .recv_timeout(Duration::from_secs(60))
                .expect("the scan waits for no inventory");
            assert_eq!(
                read,
                pairs(&states[(last - first) as usize], args(None, Some(&map), None, false))
            );
        });
    }

    #[test]
    fn backend_storage_moves_native_payload() {
        native_payload(None);
    }

    #[test]
    fn backend_child_storage_moves_native_payload() {
        native_payload(Some(ChildInfo::new_default(b"kept")));
    }

    fn native_payload(child: Option<ChildInfo>) {
        let code = crate::import::tests::kept::runtime_with_padding();
        let (_directory, store, _) = crate::import::tests::kept::history_with_child_values(
            [code.clone(), code.clone(), code.clone(), code.clone()],
            [vec![0; 64 << 10], vec![1; 64 << 10]],
        );
        {
            let _closing = store.import_lock().upgradable_read();
            assert!(store.close().unwrap().is_some());
        }
        let (number, key, expected) = match &child {
            Some(_) => (4093, b"key".as_slice(), vec![1; 64 << 10]),
            None => (4094, sp_storage::well_known_keys::CODE, code),
        };
        let state = store
            .state_at(store.hash(number).unwrap().unwrap(), TrieCacheContext::Untrusted)
            .unwrap();
        let get = || match &child {
            None => state.storage(key).unwrap().unwrap(),
            Some(child) => state.child_storage(child, key).unwrap().unwrap(),
        };
        // reason: the closed timeline is read once per files generation, not per read; the bound
        // counts the read's own payload movement.
        let _ = store.availability(0..=number).unwrap();
        let (value, first_bytes) = crate::tests::allocated_bytes(get);
        let (warmed, warm_peak) = crate::tests::allocated(get);
        assert_eq!(value, expected);
        assert_eq!(warmed, expected);
        assert!(
            first_bytes < 5 * expected.len() + key.len(),
            "first SDK read for {child:?} allocated {first_bytes} bytes for {} value bytes",
            expected.len()
        );
        assert!(
            warm_peak < 2 * expected.len() + key.len(),
            "SDK read for {child:?} peaked at {warm_peak} bytes warmed beside its {} byte payload",
            expected.len()
        );
    }
}
