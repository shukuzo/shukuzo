use core::ops::RangeInclusive;
use core::{error, fmt};
use std::sync::Arc;
use std::sync::mpsc::{Receiver, SyncSender, TrySendError};

use sc_client_api::backend::{Backend as _, TrieCacheContext};
use shukuzo_core::merkle::EMPTY_TRIE_ROOT;
use shukuzo_store::finality::{AuthoritySet, Finalized};
use shukuzo_store::{BlockTrie, Cause, End, FlatStorage, Parents, Store, Unfinalized};
use sp_core::H256;
use sp_core::traits::CallContext;
use sp_runtime::EncodedJustification;
use sp_state_machine::{ChildStorageCollection, StorageCollection};
use sp_storage::Storage;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};

use crate::archive::trie::Diff;
use crate::archive::{Db, trie};

/// Reasons an archive import stops.
#[derive(Debug)]
pub enum ImportError {
    /// The archive refused a read; the inner error says why.
    Archive(crate::archive::ReadError),
    /// The archive's finalized head precedes the configured hard fork.
    BeforeFork,
    /// The archive's finalized head is behind the committed block, attached.
    Behind(u32),
    /// The closing thread failed to close the imported files.
    Close(Arc<shukuzo_store::StoreError>),
    /// The runtime for `block` was not read.
    Code {
        /// The block whose runtime was read.
        block: u32,
        /// Why it was not read.
        source: Box<shukuzo_store::StoreError>,
    },
    /// The store refused to import `block`.
    Commit {
        /// The block the store refused.
        block: u32,
        /// Why it refused.
        source: Box<shukuzo_store::StoreError>,
    },
    /// The store holds finality without a committed state, which the archive cannot continue.
    FinalityWithoutState,
    /// The archive differs from the committed block, attached.
    Mismatch(u32),
    /// The archive lacks the block, attached.
    MissingBlock(u32),
    /// The archive lacks the configured hard fork's header.
    MissingFork,
    /// The store failed; the inner error says why.
    Store(shukuzo_store::StoreError),
    /// An import thread was cancelled or panicked.
    Task(tokio::task::JoinError),
    /// The archive's changes at `block` were not read.
    Trie {
        /// The block whose changes were read.
        block: u32,
        /// Why they were not read.
        source: Box<trie::DiffError>,
    },
    /// The configured hard fork did not authenticate its header.
    UnfinalizedFork,
}

impl fmt::Display for ImportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Archive(source) => fmt::Display::fmt(source, f),
            Self::BeforeFork => {
                f.write_str("archive finalized head precedes the configured hard fork")
            }
            Self::Behind(block) => {
                write!(
                    f,
                    "archive finalized head is behind committed block {block}; use an archive finalized at or beyond block {block}"
                )
            }
            Self::Close(_) => f.write_str("close imported files"),
            Self::Code { block, source: _ } => write!(f, "runtime for block {block}"),
            Self::Commit { block, source: _ } => write!(f, "import block {block}"),
            Self::FinalityWithoutState => f.write_str("archive resume requires a committed state"),
            Self::Mismatch(block) => write!(f, "archive differs from committed block {block}"),
            Self::MissingBlock(block) => write!(f, "archive lacks block {block}"),
            Self::MissingFork => f.write_str("archive lacks the configured hard-fork header"),
            Self::Store(source) => fmt::Display::fmt(source, f),
            Self::Task(source) => fmt::Display::fmt(source, f),
            Self::Trie { block, source: _ } => write!(f, "archive changes at block {block}"),
            Self::UnfinalizedFork => {
                f.write_str("configured hard fork did not authenticate its header")
            }
        }
    }
}

impl error::Error for ImportError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::Archive(source) => error::Error::source(source),
            Self::Close(source) => Some(&**source),
            Self::Code { block: _, source } | Self::Commit { block: _, source } => Some(&**source),
            Self::Store(source) => error::Error::source(source),
            Self::Task(source) => error::Error::source(source),
            Self::Trie { block: _, source } => Some(&**source),
            Self::BeforeFork
            | Self::Behind(_)
            | Self::FinalityWithoutState
            | Self::Mismatch(_)
            | Self::MissingBlock(_)
            | Self::MissingFork
            | Self::UnfinalizedFork => None,
        }
    }
}

impl From<crate::archive::ReadError> for ImportError {
    fn from(source: crate::archive::ReadError) -> Self {
        Self::Archive(source)
    }
}

impl From<shukuzo_store::StoreError> for ImportError {
    fn from(source: shukuzo_store::StoreError) -> Self {
        Self::Store(source)
    }
}

impl From<tokio::task::JoinError> for ImportError {
    fn from(source: tokio::task::JoinError) -> Self {
        Self::Task(source)
    }
}

/// A block's main-trie changes, child-trie changes and parent nodes.
struct Transition {
    main: StorageCollection,
    children: ChildStorageCollection,
    parents: Parents,
}

/// Reads `rows` whole. It needs no store state, so it runs ahead of the commits before `block`.
fn changes(rows: &mut Diff<'_>, block: u32) -> Result<(Transition, usize), ImportError> {
    let mut changes = Vec::new();
    let mut children = ChildStorageCollection::new();
    let mut bytes = 0;
    for row in rows.by_ref() {
        let row = row.map_err(|source| ImportError::Trie { block, source: Box::new(source) })?;
        let key = row.key;
        let value = row.value.map(|value| value.bytes);
        bytes += key.capacity() + value.iter().map(Vec::capacity).sum::<usize>();
        match row.child {
            None => changes.push((key, value)),
            Some(child) => match children.last_mut() {
                Some((identity, group)) if identity.as_slice() == child.storage_key() => {
                    group.push((key, value));
                }
                _ => children.push((Vec::from(child.storage_key()), vec![(key, value)])),
            },
        }
    }
    for (key, group) in &children {
        bytes += key.capacity() + group.capacity() * size_of::<(Vec<u8>, Option<Vec<u8>>)>();
    }
    let (parents, charged) = rows.parents();
    bytes += changes.capacity() * size_of::<(Vec<u8>, Option<Vec<u8>>)>()
        + children.capacity() * size_of::<(Vec<u8>, StorageCollection)>()
        + charged;
    Ok((Transition { main: changes, children, parents }, bytes))
}

/// The caller holds the import write guard through preparation and commit.
fn block(
    state: &BlockTrie<FlatStorage>,
    transition: Transition,
    finalized: &Finalized,
    body: Vec<u8>,
) -> Result<shukuzo_store::Candidate, ImportError> {
    let Transition { main, children, parents } = transition;
    let header = finalized.header();
    let block = header.number;
    let (state_version, extrinsics_version) = {
        let selected = state
            .code(CallContext::Onchain)
            .map_err(|source| ImportError::Code { block, source: Box::new(source) })?;
        let version = selected.code().version();
        (version.state_version(), version.extrinsics_root_state_version())
    };
    Ok(shukuzo_store::Candidate {
        changes: Unfinalized::new(header.clone(), main, children, state_version, parents),
        body,
        version: extrinsics_version,
    })
}

/// Imports the archive into `store` on one blocking task.
///
/// The import commits blocks in order on one blocking task, beside one thread reading and diffing up to
/// `READ_AHEAD` blocks ahead and one closing thread. Dropping this future stops commits between
/// blocks. The blocking task can finish its bootstrap or current commit, the reader's bounded
/// authentication batch and next diff, and the closing in flight before its threads join.
pub async fn run(store: Arc<Store>, source: Arc<Db>, storage: Storage) -> Result<(), ImportError> {
    let (running, _stopped) = oneshot::channel::<()>();
    // reason: dropping this future stops the import in order before its blocking work next
    // waits on the store, so a commit waiting for closing returns the stop.
    let mut cancelled = sp_core::defer::DeferGuard::new({
        let store = Arc::clone(&store);
        move || {
            let _ = store.end(End::Stopping(Cause::Cancelled));
        }
    });
    let imported = crate::blocking::run(move || import(&store, &source, storage, &running)).await;
    cancelled.0 = None;
    imported?
}

fn bootstrap_fork(
    store: &Store,
    source: &Db,
    storage: Storage,
    authorities: &mut AuthoritySet,
    first: &(H256, u32),
) -> Result<(), ImportError> {
    let (hash, number) = *first;
    let header = source.header(&hash)?.ok_or(ImportError::MissingFork)?;
    let finalized = authorities
        .advance(&[header], source.justification(&hash)?.as_deref())?
        .ok_or(ImportError::UnfinalizedFork)?;
    let body = source.body(&finalized)?;
    let _import_guard = store.import_lock().write();
    if number == 0 {
        let rows =
            shukuzo_store::genesis::rows(storage, store.chain().code().version().state_version());
        let _ = store.bootstrap(rows.map(Ok), &finalized, body.as_deref())?;
    } else {
        let block = finalized.header().number;
        let rows =
            Diff::new(source, &EMPTY_TRIE_ROOT, &finalized.header().state_root, *store.hasher())
                .map(|row| bootstrap_row(row, block));
        let _ = store.bootstrap_reading(rows, &finalized, body.as_deref())?;
    }
    Ok(())
}

fn bootstrap_row(
    row: Result<trie::Row, trie::DiffError>,
    block: u32,
) -> Result<shukuzo_store::Row, ImportError> {
    let row = row.map_err(|source| ImportError::Trie { block, source: Box::new(source) })?;
    // reason: Diff::new compares the empty before root, which has no removable key.
    let value = row.value.expect("empty-trie bootstrap has only present values");
    Ok(shukuzo_store::Row { child: row.child, key: row.key, value })
}

fn import(
    store: &Arc<Store>,
    source: &Db,
    storage: Storage,
    running: &oneshot::Sender<()>,
) -> Result<(), ImportError> {
    let target = source.finalized_header()?;
    let mut authorities = store.authority_set();
    let first = store.chain().first_hard_fork();
    if target.number < first.1 {
        return Err(ImportError::BeforeFork);
    }
    let head = match resume(source, target.number, store.head().as_ref(), &authorities)? {
        Some(number) => {
            drop(storage);
            number
        }
        None => {
            bootstrap_fork(store, source, storage, &mut authorities, &first)?;
            first.1
        }
    };
    let before = *store.state()?.root();
    #[expect(
        clippy::disallowed_methods,
        reason = "the binary owns threads; the reading and closing threads are scoped to this import, which joins them before returning."
    )]
    std::thread::scope(|scope| {
        let (wake, woken) = std::sync::mpsc::sync_channel(1);
        let closing = scope.spawn(move || close(store, &woken));
        let (send, read) = std::sync::mpsc::sync_channel(READ_AHEAD);
        let semaphore = Arc::new(Semaphore::new(READ_AHEAD_BYTES));
        let reading_semaphore = Arc::clone(&semaphore);
        let reading = scope.spawn(move || {
            blocks(
                source,
                authorities,
                head..=target.number,
                &before,
                &send,
                &reading_semaphore,
                *store.hasher(),
            )
        });
        let imported = commit(store, read, &wake, running, &semaphore);
        let scanned = match reading.join() {
            Ok(result) => result,
            Err(panic) => std::panic::resume_unwind(panic),
        };
        let imported = match imported {
            Ok(pending) => conclude(store, &pending, scanned, running, &wake),
            Err(error) => Err(error),
        };
        drop(wake);
        let closed = match closing.join() {
            Ok(result) => result,
            Err(panic) => std::panic::resume_unwind(panic),
        };
        imported.and(closed)
    })
}

/// Finalizes the partial batch once the reader completed successfully and the import still runs.
fn conclude(
    store: &Store,
    pending: &[shukuzo_store::Staged],
    scanned: Result<(), ImportError>,
    running: &oneshot::Sender<()>,
    wake: &SyncSender<()>,
) -> Result<(), ImportError> {
    scanned?;
    if !running.is_closed() {
        finalize(store, pending)?;
        // reason: a full channel holds a wake; joining reports a disconnected closer's error.
        wake.try_send(()).unwrap_or(());
    }
    Ok(())
}

fn close(store: &Arc<Store>, woken: &Receiver<()>) -> Result<(), ImportError> {
    let mut stopped = crate::closing::guard(|error| {
        let _ = store.end(End::Failed(Arc::new(error)));
    });
    // reason: `Store::close` records its own failure; the pruning after each closing fails as
    // this worker.
    for () in woken {
        if let Err(error) = crate::closing::close_all(store) {
            let error = Arc::new(error);
            let _ = store.end(End::Failed(Arc::<shukuzo_store::StoreError>::clone(&error)));
            stopped.0 = None;
            return Err(ImportError::Close(error));
        }
    }
    stopped.0 = None;
    Ok(())
}

/// A committed head continues only from the same archive; history without a committed state
/// cannot continue an archive import.
fn resume(
    source: &Db,
    target: u32,
    committed: Option<&(u32, H256)>,
    authorities: &AuthoritySet,
) -> Result<Option<u32>, ImportError> {
    match committed {
        Some(&(number, hash)) => {
            if number > target {
                return Err(ImportError::Behind(number));
            }
            if source.hash(number)? != Some(hash) {
                return Err(ImportError::Mismatch(number));
            }
            Ok(Some(number))
        }
        None => {
            if authorities.head().is_some() {
                return Err(ImportError::FinalityWithoutState);
            }
            Ok(None)
        }
    }
}

/// The blocks read and diffed ahead of the one committing. Each holds its changes and the parent
/// nodes its diff read. This bounds the item count, not their total bytes.
const READ_AHEAD: usize = 8;

/// Ready and committing block allocations share this allowance. One block under construction
/// may coexist with it; a larger block takes the whole allowance before sending and stops
/// construction of its successor until commit releases it. Native database and current `Diff`
/// allocations belong to their existing owners.
const READ_AHEAD_BYTES: usize = 128 << 20;
const _: () = assert!(READ_AHEAD_BYTES > 0);

struct ReadBlock {
    finalized: Finalized,
    body: Vec<u8>,
    transition: Transition,
    permit: OwnedSemaphorePermit,
}

async fn acquire(
    mut permit: OwnedSemaphorePermit,
    bytes: usize,
) -> Result<OwnedSemaphorePermit, tokio::sync::AcquireError> {
    let additional = u32::try_from(bytes.clamp(1, READ_AHEAD_BYTES) - 1)
        .expect("the read-ahead allowance fits in 32 bits");
    let acquired = Arc::clone(permit.semaphore()).acquire_many_owned(additional).await?;
    permit.merge(acquired);
    Ok(permit)
}

/// Reads and authenticates the blocks after the first of `numbers` through the last, and sends
/// each with its changes from `before`, its parent's state root, until the receiver is dropped.
/// Each run between justifications is read three times and kept in none: its justifications
/// alone to find the next, its headers to verify that justification over them, then its headers
/// and bodies to send, each the child of the one before. Blocks after the last justification
/// stay unsent, as no proof makes them final yet.
fn blocks(
    source: &Db,
    mut authorities: AuthoritySet,
    numbers: RangeInclusive<u32>,
    before: &H256,
    send: &SyncSender<ReadBlock>,
    semaphore: &Arc<Semaphore>,
    hasher: shukuzo_store::SeedableRandomState,
) -> Result<(), ImportError> {
    let mut diff = Diff::new(source, before, before, hasher);
    let (mut head, last) = (*numbers.start(), *numbers.end());
    while head < last {
        let Some((target, proof)) = proven(source, &authorities, head + 1..=last)? else {
            return Ok(());
        };
        // reason: a hard-fork head is the fork block itself, the run's only block.
        let mut parent = authorities.head().cloned();
        let justified =
            authorities.advance_read(target, proof.as_deref(), |number| header(source, number))?;
        for number in head + 1..=target {
            let checked = match &parent {
                Some(parent) if number < target => {
                    parent.below(&header(source, number)?, &justified)?
                }
                Some(_) | None => justified.clone(),
            };
            parent = Some(checked.clone());
            let Ok(permit) = futures::executor::block_on(Arc::clone(semaphore).acquire_owned())
            else {
                return Ok(());
            };
            let body = source
                .body(&checked)?
                .ok_or(crate::archive::ReadError::Missing(crate::archive::BODY))?;
            let current = checked.header();
            // reason: a commit refuses a state root other than its header's, so the block this
            // one extends commits with its header's root before this one commits.
            diff = diff.then(&current.state_root);
            let (transition, bytes) = changes(&mut diff, current.number)?;
            let bytes = size_of::<ReadBlock>() + bytes + body.capacity();
            let Ok(permit) = futures::executor::block_on(acquire(permit, bytes)) else {
                return Ok(());
            };
            if send.send(ReadBlock { finalized: checked, body, transition, permit }).is_err() {
                return Ok(());
            }
        }
        head = target;
    }
    Ok(())
}

/// The archive's header of block `number`.
fn header(source: &Db, number: u32) -> Result<shukuzo_core::block::Header, ImportError> {
    let Some((header, _)) = source.header_with_proof(number)? else {
        return Err(ImportError::MissingBlock(number));
    };
    Ok(header)
}

/// The first block of `numbers` the archive justifies, or the configured hard fork the fold
/// adopts there, with its justification; none where the archive justifies none of them.
fn proven(
    source: &Db,
    authorities: &AuthoritySet,
    numbers: RangeInclusive<u32>,
) -> Result<Option<(u32, Option<EncodedJustification>)>, ImportError> {
    for number in numbers {
        let hash = source.hash(number)?.ok_or(ImportError::MissingBlock(number))?;
        let proof = source.justification(&hash)?;
        if proof.is_some() || authorities.adopts(number) {
            return Ok(Some((number, proof)));
        }
    }
    Ok(None)
}

/// Stages each checked block and finalizes complete batches, waking closing after each batch.
/// The caller finalizes the returned partial batch only after the reader completes successfully. The block
/// ending a file range first waits for the closing of the complete one before it, and a commit
/// waits for a closing's one write transaction.
fn commit(
    store: &Arc<Store>,
    read: Receiver<ReadBlock>,
    wake: &SyncSender<()>,
    running: &oneshot::Sender<()>,
    semaphore: &Semaphore,
) -> Result<Vec<shukuzo_store::Staged>, ImportError> {
    let _stopped_guard = sp_core::defer::DeferGuard::new(|| semaphore.close());
    if !wake_closer(wake) {
        return Ok(Vec::new());
    }
    let batch = usize::try_from(ARCHIVE_BATCH).expect("a batch length fits in usize");
    assert!(batch < shukuzo_store::UNFINALIZED_BLOCKS);
    let mut pending = Vec::with_capacity(batch);
    for ReadBlock { finalized, body, transition, permit } in read {
        if running.is_closed() {
            return Ok(Vec::new());
        }
        let number = finalized.header().number;
        if store.chain().is_file_range_end(number) && store.unclosed()?.is_some() {
            crate::closing::close_all(store)?;
        }
        let staged = {
            let _import_guard = store.import_lock().write();
            let parent = store
                .state_at(finalized.header().parent_hash, TrieCacheContext::Untrusted)
                .map_err(shukuzo_store::StoreError::from)?;
            let candidate = block(&parent, transition, &finalized, body)?;
            store
                .stage(candidate, &finalized)
                .map_err(|source| ImportError::Commit { block: number, source: Box::new(source) })?
        };
        drop(permit);
        pending.push(staged);
        if number % ARCHIVE_BATCH == ARCHIVE_BATCH - 1 || store.chain().is_file_range_end(number) {
            finalize(store, &pending)?;
            pending.clear();
            if !wake_closer(wake) {
                return Ok(Vec::new());
            }
        }
    }
    Ok(pending)
}

// reason: a full channel already holds a wake; a closed one ends with the closing thread,
// whose error the import's join reports.
fn wake_closer(wake: &SyncSender<()>) -> bool {
    !matches!(wake.try_send(()), Err(TrySendError::Disconnected(())))
}

/// One Open generation: a batch never waits for its own undrained successor.
const ARCHIVE_BATCH: u32 = shukuzo_store::SEGMENT_BLOCKS;

fn finalize(store: &Store, pending: &[shukuzo_store::Staged]) -> Result<(), ImportError> {
    let Some(last) = pending.last() else { return Ok(()) };
    let _import_guard = store.import_lock().write();
    store.finalize(pending).map_err(|source| ImportError::Commit {
        block: last.finalized().header().number,
        source: Box::new(source),
    })?;
    Ok(())
}

#[cfg(test)]
mod tests;
