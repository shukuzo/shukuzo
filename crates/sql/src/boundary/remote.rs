//! The runtime sees one immutable state. Points and pages share the values they brought in.

use core::marker::PhantomData;
use std::sync::Arc;

use datafusion::common::DataFusionError;
use shukuzo_core::memory::Budget;
use shukuzo_core::merkle;
use shukuzo_store::ladder::{self, PageError, Seek, StateCache, StateFetch};
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::{
    Backend, BackendTransaction, IterArgs, StateMachineStats, StorageIterator, StorageKey,
    StorageValue, UsageInfo,
};
use sp_storage::{ChildInfo, StateVersion};
use sp_trie::MerkleValue;

use crate::boundary::{Client, Failure, Handle, Opened};

type Transaction = BackendTransaction<BlakeTwo256>;

struct SqlFetch<'call> {
    client: &'call Client,
    handle: Handle,
}

impl StateFetch for SqlFetch<'_> {
    type Error = Failure;

    fn get(&self, child: Option<&ChildInfo>, key: &[u8]) -> Result<Option<Vec<u8>>, Self::Error> {
        self.client.state_get(
            self.handle,
            child.map(|info| Vec::from(info.storage_key())),
            Vec::from(key),
        )
    }

    fn page(
        &self,
        child: Option<&ChildInfo>,
        prefix: &[u8],
        start: &[u8],
        bytes: u32,
    ) -> Result<ladder::Page, Self::Error> {
        let (rows, complete) = self.client.state_page(
            self.handle,
            child.map(|info| Vec::from(info.storage_key())),
            Vec::from(prefix),
            Vec::from(start),
            bytes,
        )?;
        Ok(ladder::Page { rows, complete })
    }
}

fn map_page_error(error: PageError<Failure>) -> DataFusionError {
    match error {
        PageError::Fetch(failure) => failure.into_error(),
        PageError::Malformed => Failure::Malformed.into_error(),
    }
}

/// A statement keeps one state handle and what it read there across calls at the same block.
#[derive(Debug)]
pub struct Calls {
    client: Arc<Client>,
    current: Option<(u32, Opened, StateCache)>,
}

impl Calls {
    /// Starts with no capture on this statement's connection.
    pub const fn new(client: Arc<Client>) -> Self {
        Self { client, current: None }
    }

    /// Opens a block if it changed, naming the code already linked in the worker.
    pub fn begin(
        &mut self,
        block: u32,
        have: Option<&[u8; size_of::<H256>()]>,
    ) -> Result<Remote<'_>, Failure> {
        if self.current.as_ref().is_some_and(|(at, _, _)| *at != block) {
            self.current = None;
        }
        let (_, opened, cache) = match &mut self.current {
            Some(current) => current,
            slot @ None => {
                let opened = self.client.state_open(block, have.copied())?;
                let budget = Budget::try_new(crate::boundary::CALL_BYTES);
                let budget = Arc::new(budget.expect("the call budget is positive"));
                slot.insert((block, opened, StateCache::new(&budget)))
            }
        };
        Ok(Remote { client: &self.client, opened, cache })
    }
}

/// A call borrows its block and the values and ranges read there.
#[derive(Debug)]
pub struct Remote<'call> {
    client: &'call Client,
    opened: &'call mut Opened,
    cache: &'call StateCache,
}

impl Remote<'_> {
    /// The code to link, and the version used to check the requested API.
    pub const fn opened(&self) -> &Opened {
        self.opened
    }

    /// Takes the descriptor once for linking in the worker.
    pub const fn take_form(&mut self) -> Option<std::fs::File> {
        self.opened.form.take()
    }

    const fn fetch(&self) -> SqlFetch<'_> {
        SqlFetch { client: self.client, handle: self.opened.handle }
    }

    fn read<T, F: FnOnce(Option<&[u8]>) -> T>(
        &self,
        child: Option<&ChildInfo>,
        key: &[u8],
        receive: F,
    ) -> Result<T, DataFusionError> {
        self.cache.read(&self.fetch(), child, key, receive).map_err(map_page_error)
    }

    fn next(
        &self,
        child: Option<&ChildInfo>,
        prefix: &[u8],
        key: &[u8],
        seek: Seek,
    ) -> Result<Option<Vec<u8>>, DataFusionError> {
        self.cache.next(&self.fetch(), child, prefix, key, seek).map_err(map_page_error)
    }

    fn update(
        &self,
        child: Option<&ChildInfo>,
        root: &H256,
        changes: Vec<(&[u8], Option<&[u8]>)>,
        version: StateVersion,
    ) -> (H256, Transaction) {
        if changes.is_empty() {
            return (*root, Transaction::with_hasher(sp_trie::RandomState::default()));
        }
        let updated =
            shukuzo_store::apply_trie(root, child, changes, version, |hash, (bytes, odd)| {
                let prefix = match child {
                    Some(info) => bytes
                        .strip_prefix(info.keyspace())
                        .expect("SDK prefixes carry the child keyspace"),
                    None => bytes,
                };
                let node = self.client.state_node(
                    self.opened.handle,
                    child.map(|info| Vec::from(info.storage_key())),
                    *hash,
                    (Vec::from(prefix), odd),
                );
                match node {
                    Ok(node) => Ok(node),
                    Err(error) => shukuzo_store::refuse(&format!("{}", error.into_error())),
                }
            });
        match updated {
            Ok(result) => result,
            Err(error) => shukuzo_store::refuse(&format!("{error}")),
        }
    }
}

/// A cursor over the pages held by this call.
#[derive(Debug)]
pub struct Cursor<'call> {
    call: PhantomData<&'call Opened>,
    child: Option<ChildInfo>,
    prefix: Vec<u8>,
    start: Option<Vec<u8>>,
    complete: bool,
    seek: Seek,
}

impl<'call> StorageIterator<BlakeTwo256> for Cursor<'call> {
    type Backend = Remote<'call>;
    type Error = DataFusionError;

    fn next_key(&mut self, backend: &Self::Backend) -> Option<Result<StorageKey, Self::Error>> {
        let start = self.start.take()?;
        match backend.next(self.child.as_ref(), &self.prefix, &start, self.seek) {
            Ok(Some(key)) => {
                self.start = Some(key.clone());
                self.seek = Seek::After;
                Some(Ok(key))
            }
            Ok(None) => {
                self.complete = true;
                None
            }
            Err(error) => Some(Err(error)),
        }
    }

    fn next_pair(
        &mut self,
        backend: &Self::Backend,
    ) -> Option<Result<(StorageKey, StorageValue), Self::Error>> {
        let key = match self.next_key(backend)? {
            Ok(key) => key,
            Err(error) => return Some(Err(error)),
        };
        let value = backend.read(self.child.as_ref(), &key, |value| {
            Vec::from(value.expect("the page holds every live key it returned"))
        });
        Some(value.map(|value| (key, value)))
    }

    fn was_complete(&self) -> bool {
        self.complete
    }
}

impl<'call> Backend<BlakeTwo256> for Remote<'call> {
    type Error = DataFusionError;
    type TrieBackendStorage = sp_trie::MemoryDB<BlakeTwo256>;
    type RawIter = Cursor<'call>;

    fn storage(&self, key: &[u8]) -> Result<Option<Vec<u8>>, Self::Error> {
        self.read(None, key, |value| value.map(Vec::from))
    }

    fn storage_hash(&self, key: &[u8]) -> Result<Option<H256>, Self::Error> {
        self.read(None, key, |value| value.map(BlakeTwo256::hash))
    }

    fn child_storage(
        &self,
        child_info: &ChildInfo,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, Self::Error> {
        self.read(Some(child_info), key, |value| value.map(Vec::from))
    }

    fn child_storage_hash(
        &self,
        child_info: &ChildInfo,
        key: &[u8],
    ) -> Result<Option<H256>, Self::Error> {
        self.read(Some(child_info), key, |value| value.map(BlakeTwo256::hash))
    }

    fn exists_storage(&self, key: &[u8]) -> Result<bool, Self::Error> {
        self.read(None, key, |value| value.is_some())
    }

    fn exists_child_storage(
        &self,
        child_info: &ChildInfo,
        key: &[u8],
    ) -> Result<bool, Self::Error> {
        self.read(Some(child_info), key, |value| value.is_some())
    }

    fn next_storage_key(&self, key: &[u8]) -> Result<Option<Vec<u8>>, Self::Error> {
        self.next(None, &[], key, Seek::After)
    }

    fn next_child_storage_key(
        &self,
        child_info: &ChildInfo,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, Self::Error> {
        self.next(Some(child_info), &[], key, Seek::After)
    }

    fn raw_iter(&self, args: IterArgs<'_>) -> Result<Self::RawIter, Self::Error> {
        let prefix = args.prefix.unwrap_or(&[]);
        let (start, seek) = match args.start_at {
            Some(key) if key >= prefix && args.start_at_exclusive => (Vec::from(key), Seek::After),
            Some(key) if key >= prefix => (Vec::from(key), Seek::At),
            Some(_) | None => (Vec::from(prefix), Seek::At),
        };
        Ok(Cursor {
            call: PhantomData,
            child: args.child_info,
            prefix: Vec::from(prefix),
            start: Some(start),
            complete: false,
            seek,
        })
    }

    fn storage_root<'changes>(
        &self,
        delta: impl Iterator<Item = (&'changes [u8], Option<&'changes [u8]>)>,
        state_version: StateVersion,
    ) -> (H256, Transaction) {
        self.update(None, &self.opened.root, delta.collect(), state_version)
    }

    fn child_storage_root<'changes>(
        &self,
        child_info: &ChildInfo,
        delta: impl Iterator<Item = (&'changes [u8], Option<&'changes [u8]>)>,
        state_version: StateVersion,
    ) -> (H256, bool, Transaction) {
        let root = match self.storage(&child_info.prefixed_storage_key()) {
            Ok(None) => merkle::EMPTY_TRIE_ROOT,
            Ok(Some(bytes)) if bytes.len() == H256::len_bytes() => H256::from_slice(&bytes),
            Ok(Some(_)) => shukuzo_store::refuse("invalid child root"),
            Err(error) => shukuzo_store::refuse(&format!("{error}")),
        };
        let (root, transaction) =
            self.update(Some(child_info), &root, delta.collect(), state_version);
        (root, root == merkle::EMPTY_TRIE_ROOT, transaction)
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
    ) -> (H256, Transaction) {
        let mut roots = Vec::new();
        let mut transaction = Transaction::with_hasher(sp_trie::RandomState::default());
        for (child, changes) in child_deltas {
            let mut changes = changes.peekable();
            if changes.peek().is_none() {
                continue;
            }
            let (root, empty, records) = self.child_storage_root(child, changes, state_version);
            transaction.consolidate(records);
            roots.push((child.prefixed_storage_key(), if empty { None } else { Some(root) }));
        }
        let writes =
            roots.iter().map(|(key, root)| (key.as_slice(), root.as_ref().map(H256::as_bytes)));
        let mut changes: Vec<_> = delta.collect();
        changes.extend(writes);
        let (root, main) = self.update(None, &self.opened.root, changes, state_version);
        transaction.consolidate(main);
        (root, transaction)
    }

    fn closest_merkle_value(&self, _: &[u8]) -> Result<Option<MerkleValue<H256>>, Self::Error> {
        Err(DataFusionError::NotImplemented(String::from("runtime Merkle lookup")))
    }

    fn child_closest_merkle_value(
        &self,
        _: &ChildInfo,
        key: &[u8],
    ) -> Result<Option<MerkleValue<H256>>, Self::Error> {
        self.closest_merkle_value(key)
    }

    fn register_overlay_stats(&self, _: &StateMachineStats) {}

    fn usage_info(&self) -> UsageInfo {
        UsageInfo::empty()
    }
}
