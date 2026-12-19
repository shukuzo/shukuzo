//! The runtime sees one immutable state. Points and pages share the values they brought in.

use core::marker::PhantomData;
use core::ops::Bound;
use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::common::DataFusionError;
use parking_lot::Mutex;
use shukuzo_core::merkle;
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::{
    Backend, BackendTransaction, IterArgs, StateMachineStats, StorageIterator, StorageKey,
    StorageValue, UsageInfo,
};
use sp_storage::{ChildInfo, StateVersion};
use sp_trie::MerkleValue;

use crate::boundary::{Client, Failure, Opened, Page};

#[cfg(test)]
mod tests;

type Transaction = BackendTransaction<BlakeTwo256>;

#[derive(Debug)]
enum End {
    Through(Vec<u8>),
    Prefix(Vec<u8>),
}

impl End {
    fn covers(&self, key: &[u8]) -> bool {
        match self {
            Self::Through(last) => key <= last.as_slice(),
            Self::Prefix(prefix) => key.starts_with(prefix),
        }
    }
}

#[derive(Debug, Default)]
struct Ladder {
    reply: usize,
    bytes: u32,
    needed: usize,
}

impl Ladder {
    fn miss(&mut self, reply: usize) -> u32 {
        let limit = u32::try_from(crate::boundary::FRAME_BYTES).expect("a frame fits u32");
        self.bytes = match (self.reply, self.needed, self.bytes) {
            (0, _, _) => 0,
            (_, 0, 0) => 1024,
            (_, 0, bytes) => (2 * bytes).min(limit),
            (_, _, 0 | 1024) => 0,
            (_, _, bytes) => bytes / 2,
        };
        self.needed = 0;
        self.reply = reply;
        self.bytes
    }
}

#[derive(Clone, Copy)]
enum Read {
    Key,
    Pair,
}

#[derive(Debug, Clone, Copy)]
enum Seek {
    At,
    After,
}

#[derive(Debug, Clone, Copy)]
enum Used {
    Neither(usize),
    Key(usize),
    Both,
}

#[derive(Debug)]
struct Row {
    bytes: Vec<u8>,
    used: Used,
}

#[derive(Debug, Default)]
struct Tries {
    main: Trie,
    children: BTreeMap<Vec<u8>, Trie>,
}

impl Tries {
    fn trie(&mut self, child: Option<&ChildInfo>) -> &mut Trie {
        let Some(child) = child else { return &mut self.main };
        let key = child.storage_key();
        if !self.children.contains_key(key) {
            let _ = self.children.insert(Vec::from(key), Trie::default());
        }
        self.children.get_mut(key).expect("the child has a cache")
    }
}

#[derive(Debug, Default)]
struct Trie {
    values: BTreeMap<Vec<u8>, Option<Row>>,
    pages: BTreeMap<Vec<u8>, End>,
    ladders: BTreeMap<Vec<u8>, Ladder>,
    replies: usize,
}

fn item(key: &[u8]) -> &[u8] {
    key.get(..32).unwrap_or(key)
}

impl Trie {
    fn miss(&mut self, key: &[u8]) -> u32 {
        self.replies += 1;
        self.ladders.entry(Vec::from(item(key))).or_insert(Ladder::default()).miss(self.replies)
    }

    // A successor uses only its key. A later read may use the value too.
    fn take(&mut self, input: &[u8], key: &[u8], read: Read) -> Option<&[u8]> {
        let row = self.values.get_mut(key)?.as_mut()?;
        let (reply, bytes) = match (row.used, read) {
            (Used::Neither(reply), Read::Pair) => (reply, key.len() + row.bytes.len()),
            (Used::Neither(reply), Read::Key) => (reply, key.len()),
            (Used::Key(reply), Read::Pair) => (reply, row.bytes.len()),
            (Used::Key(_) | Used::Both, _) => return Some(&row.bytes),
        };
        row.used = if matches!(read, Read::Pair) { Used::Both } else { Used::Key(reply) };
        if let Some(ladder) = self.ladders.get_mut(item(input))
            && ladder.reply == reply
        {
            ladder.needed = ladder.needed.saturating_sub(bytes);
        }
        Some(&row.bytes)
    }

    fn coverage(&self, key: &[u8]) -> Option<&End> {
        #[expect(clippy::disallowed_methods, reason = "the lower bound is unbounded")]
        let (_, end) =
            self.pages.range::<[u8], _>((Bound::Unbounded, Bound::Included(key))).next_back()?;
        if end.covers(key) { Some(end) } else { None }
    }

    fn keep(
        &mut self,
        input: &[u8],
        prefix: &[u8],
        start: &[u8],
        page: (Page, bool),
    ) -> Result<(), Failure> {
        let (rows, complete) = page;
        let mut end = if complete {
            End::Prefix(Vec::from(prefix))
        } else {
            let (last, _) = rows.0.last().ok_or(Failure::Malformed)?;
            End::Through(last.clone())
        };
        let mut bytes = 0;
        for (key, value) in rows.0 {
            bytes += key.len() + value.len();
            let _ = self
                .values
                .entry(key)
                .or_insert(Some(Row { bytes: value, used: Used::Neither(self.replies) }));
        }
        self.ladders.get_mut(item(input)).expect("a miss selected this page").needed =
            bytes.div_ceil(2);
        // An earlier, wider page must not leave a shorter page hiding part of its range.
        #[expect(clippy::disallowed_methods, reason = "the upper bound is unbounded")]
        // Bound: each pass removes a kept interval until the first disjoint page.
        while let Some((lo, _)) =
            self.pages.range::<[u8], _>((Bound::Included(start), Bound::Unbounded)).next()
        {
            if !end.covers(lo) {
                break;
            }
            let old = self.pages.remove(&lo.clone()).expect("the overlapping page exists");
            let extends = match (&end, &old) {
                (_, End::Through(last)) => !end.covers(last),
                (End::Through(last), End::Prefix(done)) => last.starts_with(done),
                (End::Prefix(outer), End::Prefix(inner)) => outer.starts_with(inner),
            };
            if extends {
                end = old;
            }
        }
        let _ = self.pages.insert(Vec::from(start), end);
        Ok(())
    }

    fn first(&self, start: &[u8]) -> Option<&Vec<u8>> {
        #[expect(clippy::disallowed_methods, reason = "the upper bound is unbounded")]
        let range = self.values.range::<[u8], _>((Bound::Included(start), Bound::Unbounded));
        for (key, value) in range {
            if value.is_some() {
                return Some(key);
            }
        }
        None
    }
}

/// A statement keeps one state handle across calls at the same block.
#[derive(Debug)]
pub struct Calls {
    client: Arc<Client>,
    current: Option<(u32, Opened)>,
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
        if self.current.as_ref().is_some_and(|(at, _)| *at != block) {
            self.current = None;
        }
        let opened = match &mut self.current {
            Some((_, opened)) => opened,
            slot @ None => {
                let opened = self.client.state_open(block, have.copied())?;
                &mut slot.insert((block, opened)).1
            }
        };
        Ok(Remote { client: &self.client, opened, tries: Mutex::default() })
    }
}

/// A call borrows its block and owns all the values and ranges it reads.
#[derive(Debug)]
pub struct Remote<'call> {
    client: &'call Client,
    opened: &'call mut Opened,
    tries: Mutex<Tries>,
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

    fn read<T, F: FnOnce(Option<&[u8]>) -> T>(
        &self,
        child: Option<&ChildInfo>,
        key: &[u8],
        receive: F,
    ) -> Result<T, DataFusionError> {
        let mut tries = self.tries.lock();
        let trie = tries.trie(child);
        if !trie.values.contains_key(key) && trie.coverage(key).is_none() {
            let bytes = trie.miss(key);
            let child = child.map(|info| Vec::from(info.storage_key()));
            if bytes == 0 {
                let value = self
                    .client
                    .state_get(self.opened.handle, child, Vec::from(key))
                    .map_err(Failure::into_error)?;
                let answer = receive(value.as_deref());
                let _ = trie.values.insert(
                    Vec::from(key),
                    value.map(|data| Row { bytes: data, used: Used::Both }),
                );
                return Ok(answer);
            }
            let page = self
                .client
                .state_page(self.opened.handle, child, Vec::new(), Vec::from(key), bytes)
                .map_err(Failure::into_error)?;
            trie.keep(key, &[], key, page).map_err(Failure::into_error)?;
        }
        Ok(receive(trie.take(key, key, Read::Pair)))
    }

    fn next(
        &self,
        child: Option<&ChildInfo>,
        prefix: &[u8],
        key: &[u8],
        seek: Seek,
    ) -> Result<Option<Vec<u8>>, DataFusionError> {
        let lower;
        let start = if matches!(seek, Seek::After) {
            lower = after(key);
            lower.as_slice()
        } else {
            key
        };
        if !start.starts_with(prefix) {
            return Ok(None);
        }
        let mut tries = self.tries.lock();
        let trie = tries.trie(child);
        let covered = trie.coverage(start);
        let next = if let Some(candidate) =
            covered.and_then(|end| trie.first(start).filter(|row| end.covers(row)))
        {
            if !candidate.starts_with(prefix) {
                return Ok(None);
            }
            Some(candidate.clone())
        } else if matches!(covered, Some(End::Prefix(done)) if prefix.starts_with(done)) {
            None
        } else {
            let bytes = trie.miss(key);
            let child = child.map(|info| Vec::from(info.storage_key()));
            let page = self
                .client
                .state_page(self.opened.handle, child, Vec::from(prefix), Vec::from(start), bytes)
                .map_err(Failure::into_error)?;
            let next = page.0.0.first().map(|(row, _)| row.clone());
            trie.keep(key, prefix, start, page).map_err(Failure::into_error)?;
            next
        };
        if let Some(row) = &next {
            let _ = trie.take(key, row, Read::Key);
        }
        Ok(next)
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

fn after(key: &[u8]) -> Vec<u8> {
    let mut next = Vec::with_capacity(key.len() + 1);
    next.extend_from_slice(key);
    next.push(0);
    next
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
