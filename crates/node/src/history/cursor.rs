//! The history cursor: commits each block above the store's head up to the warp target, the block
//! its header's record names and the body its header commits to, with the state a received
//! changes file gives where one covers the block and the state its execution gives otherwise,
//! either verified against the header's state root. The store verifies each block's justification
//! as it commits it. The target itself is materialized, not committed: the warp's import commits
//! it.

use std::path::PathBuf;
use std::sync::Arc;
use std::{fs, io};

use futures::StreamExt as _;
use futures::future::{BoxFuture, OptionFuture};
use parity_scale_codec::{DecodeAll as _, Encode as _};
use sc_network::{PeerId, ReputationChange};
use sc_network_common::sync::message::{BlockAttributes, Direction, FromBlock};
use shukuzo_core::block::Header;
use shukuzo_store::replay::Received;
use shukuzo_store::{BlockTrie, ErrorKind, Materialized, Store, StoreError};
use sp_core::H256;
use sp_runtime::OpaqueExtrinsic;

use crate::backfill::Reporting;
use crate::cli::logging::event::Receiving;
use crate::fetch::{Answer, Delivery, Fetch, Target, Window};
use crate::history::Peers;
use crate::history::files::Files;
use crate::history::hashes::Hashes;
use crate::prepared::RuntimeCalls;
use crate::request::{Decoded, Downloader, rep};
use crate::warp::{Climb, WarpError, Warping};

/// A served block, its header the one its record names and its body the one the header commits
/// to, with the GRANDPA justification the store verifies.
pub(crate) struct Fetched {
    pub header: Header,
    pub body: Vec<OpaqueExtrinsic>,
    pub justification: Option<Vec<u8>>,
}

const _: () = assert!(
    size_of::<Fetched>() == size_of::<Header>() + 2 * size_of::<Vec<u8>>(),
    "a served block is its header and two vectors"
);

/// A window's checked blocks and the peer that served them.
struct Blocks {
    peer: PeerId,
    blocks: Vec<Fetched>,
}

/// What commits run with, handed to each job and back.
struct Committing {
    store: Arc<Store>,
    calls: Arc<RuntimeCalls>,
    downloader: Arc<Downloader>,
    /// The last block committed.
    head: u32,
    /// The reader of the received file of the range the last window was in, with its range and
    /// provider, kept while that file is its range's complete file.
    reader: Option<(u32, PeerId, Received)>,
    /// The blocks committed with a received file's rows.
    received: u64,
    /// The blocks committed by executing them.
    executed: u64,
}

/// How a job's window ended, with the provider of a file refused on the way and why.
struct Done {
    end: End,
    refused: Option<(u32, PeerId, WarpError)>,
}

enum Opened {
    Ready(Received),
    Refused(StoreError),
}

enum End {
    /// Every block committed.
    Committed,
    /// The store refused block `number` from `peer` for `reason`; nothing from it was committed.
    Refused { number: u32, peer: Box<PeerId>, reason: Box<StoreError> },
    /// The warp target.
    Top(Box<Top>),
}

/// The warp target `block`, materialized, with its `body` and the justification its peer served.
pub(crate) struct Top {
    pub block: Materialized,
    pub body: Vec<OpaqueExtrinsic>,
    pub justification: Option<Vec<u8>>,
}

/// The fields a fetched block is asked with.
const FIELDS: BlockAttributes =
    BlockAttributes::HEADER.union(BlockAttributes::BODY).union(BlockAttributes::JUSTIFICATION);

/// The most blocks a job commits. Between jobs the climb takes up a file completed meanwhile, so
/// few executed blocks pass before its rows replace the next ones.
const JOB_BLOCKS: usize = 8;

type Job = BoxFuture<'static, Result<(Committing, Result<Done, WarpError>), WarpError>>;

/// Commits the blocks above the store's head below the warp target `top`, fetched from `peers`
/// file range by file range, each with its range's received file from `files` where one has
/// completed, and gives `top` materialized with its body and the justification its peer served.
///
/// One job commits one window at a time while the next windows are fetched. A block whose
/// justification the store refuses refuses its peer and is fetched again from another; a file
/// whose rows fail a block is deleted and its provider refused, and the block is executed.
pub(crate) async fn climb(
    store: &Arc<Store>,
    calls: Arc<RuntimeCalls>,
    from: u32,
    hashes: &Hashes,
    peers: &mut Peers<'_>,
    files: &mut Files,
    top: &Header,
) -> Result<Top, WarpError> {
    let per_file = store.chain().blocks_per_file();
    let Some((head, _)) = store.head() else {
        return Err(WarpError::Store(Box::new(StoreError::MissingHead)));
    };
    if head >= top.number {
        return Err(WarpError::Passed { head, target: top.number });
    }
    let connected = core::mem::take(&mut peers.connected);
    let mut fetch =
        Fetch::new(Direction::Ascending, peers.blocks_per_request, peers.timeout, connected);
    let mut committing = Some(Committing {
        store: Arc::clone(store),
        calls,
        downloader: Arc::clone(peers.downloader),
        head,
        reader: None,
        received: 0,
        executed: 0,
    });
    let mut job = None::<Job>;
    let mut committed = head;
    let mut next = head + 1;
    // Bound: each pass takes one answer, sync event, lapsed hold, file step or job end, and the
    // job that materializes the warp target ends the climb.
    loop {
        files.follow((committed + 1) / per_file, top.number / per_file)?;
        advance_work(
            &mut committing,
            &mut job,
            &mut fetch,
            files,
            peers,
            &mut next,
            ClimbSpan { from, committed, top: top.number, per_file },
        )?;
        let horizon = (next + peers.ahead).min(top.number);
        fetch
            .step(
                Some(next),
                horizon,
                |key| (key / per_file * per_file + per_file - 1).min(top.number),
                peers.downloader,
                FIELDS,
            )
            .await?;
        tokio::select! {
            Some(answer) = fetch.requests.next() => {
                answered(&mut fetch, answer, peers, |number| hashes.record(number))?;
            }
            event = peers.events.next() => {
                let _ = fetch.connect(event)?;
            }
            () = fetch.holds.lapsed() => {}
            stepped = files.step() => stepped?,
            Some(finished) = OptionFuture::from(job.as_mut()) => {
                job = None;
                let (work, done) = finished?;
                committed = work.head;
                committing = Some(work);
                if let Some(reached) = ended(done?, &mut fetch, files, &peers.handlers, &mut next, per_file)? {
                    return Ok(reached);
                }
            }
        }
    }
}

#[derive(Clone, Copy)]
struct ClimbSpan {
    from: u32,
    committed: u32,
    top: u32,
    per_file: u32,
}

/// Publishes climb progress and hands the next held window to a committing job when idle.
fn advance_work(
    committing: &mut Option<Committing>,
    job: &mut Option<Job>,
    fetch: &mut Fetch<Blocks>,
    files: &Files,
    peers: &Peers<'_>,
    next: &mut u32,
    span: ClimbSpan,
) -> Result<(), WarpError> {
    let ClimbSpan { from, committed, top, per_file } = span;
    let Some(work) = committing.as_mut() else { return Ok(()) };
    let climbing = Warping::History(Climb {
        from,
        block: committed,
        to: top,
        received: work.received,
        executed: work.executed,
        sending: files.sending(),
    });
    let _ = peers.status.send_replace(Some(climbing));
    let range = *next / per_file;
    work.release(range, files.complete(range));
    if let Some((window_blocks, _, held)) = fetch.take_held(*next) {
        let active = committing.take().expect("checked committing is present");
        let file = active.handed(files.complete(range))?;
        *job = Some(hand(fetch, next, window_blocks, held, active, file, top));
    }
    Ok(())
}

/// Fetches block `number` from `peers` by its `hash`.
pub(crate) async fn fetch_block(
    peers: &mut Peers<'_>,
    number: u32,
    hash: &H256,
) -> Result<Fetched, WarpError> {
    let connected = core::mem::take(&mut peers.connected);
    let mut fetch =
        Fetch::new(Direction::Ascending, peers.blocks_per_request, peers.timeout, connected);
    let _ = fetch.windows.insert(number, Window::wanted(1));
    // Bound: each pass takes one answer, sync event or lapsed hold, and the held block ends the
    // fetch.
    loop {
        if let Some((_, _, Blocks { peer: _, blocks })) = fetch.take_held(number) {
            peers.connected = fetch.connected;
            return Ok(blocks.into_iter().next().expect("a held window holds a block"));
        }
        fetch.release_expired(|_, _| {});
        let mut flying = fetch.flying();
        let _ = fetch
            .request(peers.downloader, &mut flying, FIELDS, |_| FromBlock::Hash(*hash))
            .await?;
        tokio::select! {
            Some(answer) = fetch.requests.next() => {
                answered(&mut fetch, answer, peers, |_| Ok(*hash))?;
            }
            event = peers.events.next() => {
                let _ = fetch.connect(event)?;
            }
            () = fetch.holds.lapsed() => {}
        }
    }
}

/// Hands the first blocks held at `next` to a job committing them over `work`, with the received
/// `file` of their range and its provider where the window reads it first, the warp target `top`
/// materialized where the window holds it, and moves `next` past the blocks it holds.
fn hand(
    fetch: &mut Fetch<Blocks>,
    next: &mut u32,
    window_blocks: u32,
    fetched: Blocks,
    mut work: Committing,
    file: Option<(PeerId, fs::File)>,
    top: u32,
) -> Job {
    let Blocks { peer, mut blocks } = fetched;
    #[expect(clippy::disallowed_methods, reason = "the index is at most the length")]
    let later = blocks.split_off(blocks.len().min(JOB_BLOCKS));
    let count = u32::try_from(blocks.len()).expect("one response's blocks fit in u32");
    if count < window_blocks {
        let mut window = Window::wanted(window_blocks - count);
        if !later.is_empty() {
            window.state = Delivery::Held(Blocks { peer, blocks: later });
        }
        let _ = fetch.windows.insert(*next + count, window);
    }
    *next += count;
    Box::pin(async move {
        Ok(crate::blocking::run(move || {
            let done = work.commit(&peer, blocks, file, top);
            (work, done)
        })
        .await?)
    })
}

/// Applies a job's end: a file it refused refuses its provider, and a block the store refused
/// refuses its peer through `handlers` and is wanted again from `next` back to it. Gives the warp
/// target where the job materialized it. A file range holds `per_file` blocks.
fn ended(
    done: Done,
    fetch: &mut Fetch<Blocks>,
    files: &mut Files,
    handlers: &Reporting<'_>,
    next: &mut u32,
    per_file: u32,
) -> Result<Option<Top>, WarpError> {
    let Done { end, refused } = done;
    if let Some((range, provider, reason)) = refused {
        files.refuse(range, &provider, &reason)?;
    }
    match end {
        End::Committed => Ok(None),
        End::Refused { number, peer, reason } => {
            let range = number / per_file;
            Receiving::Refused { peer: &format!("{peer}"), range, reason: &*reason }.emit();
            (handlers.report)(*peer, rep::VERIFICATION_FAIL);
            let mut window = Window::wanted(*next - number);
            let _ = window.asked.insert(*peer);
            let _ = fetch.windows.insert(number, window);
            *next = number;
            Ok(None)
        }
        End::Top(top) => Ok(Some(*top)),
    }
}

/// Holds the checked blocks an answer gave for the window it requested, each the one `record`
/// names by its number.
fn answered<R: Fn(u32) -> Result<H256, WarpError>>(
    fetch: &mut Fetch<Blocks>,
    answer: Answer,
    peers: &Peers<'_>,
    record: R,
) -> Result<(), WarpError> {
    let Target::Window(key) = answer.target else { return Ok(()) };
    let (peer, elapsed) = (answer.peer, answer.elapsed);
    let held = fetch.accept(key, answer, FIELDS, &peers.handlers, |_, blocks, _| {
        let records: Result<Vec<H256>, WarpError> =
            (key..).take(blocks.len()).map(record).collect();
        Ok::<_, WarpError>(checked(blocks, &records?).map(|blocks| Blocks { peer, blocks }))
    })?;
    if held {
        fetch.accepted(&peer, elapsed);
    }
    Ok(())
}

/// The served `blocks`, each header the one its record in `records` names and each body the one
/// its header commits to, or the reputation change of the peer that served them.
fn checked(blocks: Vec<Decoded>, records: &[H256]) -> Result<Vec<Fetched>, ReputationChange> {
    let mut fetched = Vec::with_capacity(blocks.len());
    // reason: the caller reads one record for each served block.
    for (block, record) in blocks.into_iter().zip(records) {
        let Some(header) = block.header else { return Err(rep::BAD_RESPONSE) };
        if header.hash() != *record || !crate::warp::commits(&header, &block.body) {
            return Err(rep::VERIFICATION_FAIL);
        }
        let justification = block
            .justifications
            .and_then(|proofs| proofs.into_justification(sp_consensus_grandpa::GRANDPA_ENGINE_ID));
        let body: Result<Vec<OpaqueExtrinsic>, _> = (block.body.iter())
            .map(|extrinsic| OpaqueExtrinsic::decode_all(&mut extrinsic.as_slice()))
            .collect();
        let Ok(body) = body else { return Err(rep::BAD_MESSAGE) };
        fetched.push(Fetched { header, body, justification });
    }
    Ok(fetched)
}

impl Committing {
    /// Releases the reader unless it reads `complete`, the complete file of range `range`, from
    /// that file's provider: a file lost or replaced since keeps no reader once the work is idle.
    fn release(&mut self, range: u32, complete: Option<&(PathBuf, PeerId)>) {
        let reading = self.reader.as_ref().map(|(open, provider, _)| (*open, *provider));
        if reading != complete.map(|(_, provider)| (range, *provider)) {
            self.reader = None;
        }
    }

    /// The received file a window reads first, where `complete` names its range's complete file
    /// and its provider: none while a reader is kept, which `release` keeps for that file alone,
    /// and otherwise the file, opened before it can be deleted.
    fn handed(
        &self,
        complete: Option<&(PathBuf, PeerId)>,
    ) -> io::Result<Option<(PeerId, fs::File)>> {
        match (&self.reader, complete) {
            (None, Some((path, provider))) => Ok(Some((*provider, fs::File::open(path)?))),
            (Some(_), _) | (None, None) => Ok(None),
        }
    }

    /// Commits `blocks`, which `peer` served from the head's child up, each with its rows from
    /// the received file of their range: the reader's, or the `file` handed over, read from the
    /// first block. The warp target `top` is materialized rather than committed. The counts of
    /// the requests for a committed file range's blocks go with its last block.
    fn commit(
        &mut self,
        peer: &PeerId,
        blocks: Vec<Fetched>,
        file: Option<(PeerId, fs::File)>,
        top: u32,
    ) -> Result<Done, WarpError> {
        let store = Arc::clone(&self.store);
        let chain = store.chain();
        let mut refused = None;
        if let Some((provider, file)) = file {
            let number = self.head + 1;
            let range = number / chain.blocks_per_file();
            match self.open(range, number, file)? {
                Opened::Ready(read) => self.reader = Some((range, provider, read)),
                Opened::Refused(reason) => {
                    refused = Some((range, provider, WarpError::Store(Box::new(reason))));
                }
            }
        }
        for Fetched { header, body, justification } in blocks {
            let number = header.number;
            let _import_guard = store.import_lock().write();
            let state = store.state().map_err(Box::new)?;
            let (block, rows) = self.materialize(&state, header, &body, &mut refused)?;
            if number == top {
                let end = End::Top(Box::new(Top { block, body, justification }));
                return Ok(Done { end, refused });
            }
            match store.commit(block, body.encode(), justification.as_deref()) {
                Ok(()) => {
                    self.head = number;
                    *if rows { &mut self.received } else { &mut self.executed } += 1;
                    if chain.is_file_range_end(number) {
                        self.downloader.retire_finalized().map_err(Box::new)?;
                    }
                }
                Err(reason) if reason.kind() == ErrorKind::Source => {
                    // The block's rows were read; its next attempt reads the file again.
                    self.reader = None;
                    let end =
                        End::Refused { number, peer: Box::new(*peer), reason: Box::new(reason) };
                    return Ok(Done { end, refused });
                }
                Err(error) => return Err(WarpError::Store(Box::new(error))),
            }
        }
        Ok(Done { end: End::Committed, refused })
    }

    /// Block `header` with its `body` materialized over the committed head's `state`, and whether
    /// the reader gave its rows: where one is open and gives them, and executed otherwise. A file
    /// whose bytes fail the block has its reader released and its provider named in `refused`.
    fn materialize(
        &mut self,
        state: &BlockTrie,
        header: Header,
        body: &[OpaqueExtrinsic],
        refused: &mut Option<(u32, PeerId, WarpError)>,
    ) -> Result<(Materialized, bool), WarpError> {
        let number = header.number;
        if let Some((range, provider, read)) = &mut self.reader {
            let reason = match read.rows(number) {
                Ok((main, children)) => {
                    match Materialized::received(state, header.clone(), main, children) {
                        Ok(block) => return Ok((block, true)),
                        Err(reason) if reason.kind() == ErrorKind::Source => reason,
                        Err(error) => return Err(WarpError::Store(Box::new(error))),
                    }
                }
                Err(error) => refusal(error)?,
            };
            *refused = Some((*range, *provider, WarpError::Store(Box::new(reason))));
            self.reader = None;
        }
        let block = self
            .calls
            .materialize(header, body, state)
            .map_err(|source| WarpError::Execution { number, source })?;
        Ok((block, false))
    }

    /// The reader of the received `file` of range `range`, from block `number`.
    fn open(&self, range: u32, number: u32, file: fs::File) -> Result<Opened, WarpError> {
        let chain = self.store.chain();
        let blocks = chain.changes_range(range).expect("a block's file range ends below u32::MAX");
        Ok(match Received::open(file, blocks, number, chain) {
            Ok(read) => Opened::Ready(read),
            Err(error) => Opened::Refused(refusal(error)?),
        })
    }
}

/// A reader's `error` as the reason it refuses its file: a file that does not read as its range's
/// changes, or whose sizes pass its reader's budget. Any other error is the node's own and ends
/// the climb.
pub(crate) fn refusal(error: StoreError) -> Result<StoreError, WarpError> {
    let budget = matches!(
        error,
        StoreError::InsufficientMemory | StoreError::BlockTooLarge { block: _, bound: _ }
    );
    if budget || error.kind() == ErrorKind::Source {
        return Ok(error);
    }
    Err(WarpError::Store(Box::new(error)))
}

#[cfg(test)]
mod tests;
