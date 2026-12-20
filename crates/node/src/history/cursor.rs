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
use sc_network_common::sync::message::{BlockAttributes, Direction};
use shukuzo_core::block::Header;
use shukuzo_store::replay::Received;
use shukuzo_store::{BlockTrie, ErrorKind, Materialized, Store, StoreError};
use sp_core::H256;
use sp_runtime::OpaqueExtrinsic;

use crate::backfill::Reporting;
use crate::cli::logging::event::Receiving;
use crate::fetch::{Answer, Delivery, Fetch, Served, Target, Window};
use crate::history::Peers;
use crate::history::files::Files;
use crate::history::hashes::Hashes;
use crate::prepared::RuntimeCalls;
use crate::request::{Decoded, rep};
use crate::warp::{Climb, WarpError, Warping};

/// A served block, its header the one its record names and its body the one the header commits
/// to, with the GRANDPA justification the store verifies.
struct Fetched {
    header: Header,
    body: Vec<OpaqueExtrinsic>,
    justification: Option<Vec<u8>>,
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
    /// The last block committed.
    head: u32,
    /// The reader of the received file of the range the last window was in, with its range and
    /// provider, kept while that file is its range's complete file and released at the range's
    /// last block.
    reader: Option<(u32, PeerId, Received)>,
    /// The blocks committed with a received file's rows.
    received: u64,
    /// The blocks committed by executing them.
    executed: u64,
}

/// How a job's window ended, with the provider of a file refused on the way and why, and the
/// range and provider of the file whose rows committed its range's last block.
struct Done {
    end: End,
    refused: Option<(u32, PeerId, WarpError)>,
    replayed: Option<(u32, PeerId)>,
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
    let chain = store.chain();
    let per_file = chain.blocks_per_file();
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
        head,
        reader: None,
        received: 0,
        executed: 0,
    });
    let mut job = None::<Job>;
    // The committed head as the last job left it.
    let mut committed = head;
    // The first block not yet handed to a job.
    let mut next = head + 1;
    // Bound: each pass takes one answer, sync event, lapsed hold, file step or job end, and the
    // job that materializes the warp target ends the climb.
    loop {
        files.follow((committed + 1) / per_file, top.number / per_file, &fetch.connected)?;
        // Stated before the next hand, which takes the work at once while peers stay ahead.
        if let Some(work) = &mut committing {
            let (received, executed, sending) = (work.received, work.executed, files.sending());
            let to = top.number;
            let climbing =
                Warping::History(Climb { from, block: committed, to, received, executed, sending });
            let _ = peers.status.send_replace(Some(climbing));
            let range = next / per_file;
            work.release(range, files.complete(range));
        }
        if fetch.windows.get(&next).is_some_and(|window| matches!(window.state, Delivery::Held(_)))
            && let Some(work) = committing.take()
        {
            let file = work.handed(files.complete(next / per_file))?;
            job = Some(hand(&mut fetch, &mut next, work, file, top.number));
        }
        fetch.release_expired(|_, _| {});
        let horizon = (next + peers.ahead).min(top.number);
        fetch.plan(Some(next), horizon, |key| {
            (key / per_file * per_file + per_file - 1).min(top.number)
        });
        let mut busy = fetch.busy();
        let fields =
            BlockAttributes::HEADER | BlockAttributes::BODY | BlockAttributes::JUSTIFICATION;
        let _ = fetch.request(peers.downloader, &mut busy, fields).await?;
        tokio::select! {
            Some(answer) = fetch.requests.next() => answered(&mut fetch, answer, fields, peers, hashes)?,
            event = peers.events.next() => {
                let _ = fetch.connect(event)?;
            }
            () = fetch.holds.lapsed() => {}
            Some(stepped) = files.step() => stepped?,
            Some(finished) = OptionFuture::from(job.as_mut()) => {
                job = None;
                let (work, done) = finished?;
                committed = work.head;
                committing = Some(work);
                let handlers = &peers.handlers;
                if let Some(reached) = ended(done?, &mut fetch, files, handlers, &mut next, per_file)? {
                    return Ok(reached);
                }
            }
        }
    }
}

/// Fetches block `number`, the one `hashes` records, from `peers` with its body.
pub(crate) async fn block(
    peers: &mut Peers<'_>,
    hashes: &Hashes,
    number: u32,
) -> Result<(Header, Vec<OpaqueExtrinsic>), WarpError> {
    let connected = core::mem::take(&mut peers.connected);
    let mut fetch =
        Fetch::new(Direction::Ascending, peers.blocks_per_request, peers.timeout, connected);
    // Bound: each pass takes one answer, sync event or lapsed hold, and the held block ends the
    // fetch.
    loop {
        if fetch
            .windows
            .get(&number)
            .is_some_and(|window| matches!(window.state, Delivery::Held(_)))
        {
            let window = fetch.windows.remove(&number).expect("the window is held");
            let Delivery::Held(Blocks { peer: _, blocks }) = window.state else {
                unreachable!("the window is held")
            };
            peers.connected = fetch.connected;
            let held = blocks.into_iter().next().expect("a held window holds a block");
            return Ok((held.header, held.body));
        }
        fetch.release_expired(|_, _| {});
        fetch.plan(Some(number), number, |_| number);
        let mut busy = fetch.busy();
        let fields = BlockAttributes::HEADER | BlockAttributes::BODY;
        let _ = fetch.request(peers.downloader, &mut busy, fields).await?;
        tokio::select! {
            Some(answer) = fetch.requests.next() => answered(&mut fetch, answer, fields, peers, hashes)?,
            event = peers.events.next() => {
                let _ = fetch.connect(event)?;
            }
            () = fetch.holds.lapsed() => {}
        }
    }
}

/// Hands the window held at `next` to a job committing its blocks over `work`, with the received
/// `file` of their range and its provider where the window reads it first, the warp target `top`
/// materialized where the window holds it, and moves `next` past the blocks it holds.
fn hand(
    fetch: &mut Fetch<Blocks>,
    next: &mut u32,
    mut work: Committing,
    file: Option<(PeerId, fs::File)>,
    top: u32,
) -> Job {
    let window = fetch.windows.remove(next).expect("the window is held");
    let Delivery::Held(Blocks { peer, blocks }) = window.state else {
        unreachable!("the window is held")
    };
    let count = u32::try_from(blocks.len()).expect("one response's blocks fit in u32");
    if count < window.blocks {
        let _ = fetch.windows.insert(*next + count, Window::wanted(window.blocks - count));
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

/// Applies a job's end: a file it refused refuses its provider, a file whose rows committed its
/// range's last block gives its provider standing, and a block the store refused refuses its peer
/// through `handlers` and is wanted again from `next` back to it. Gives the warp target where the
/// job materialized it. A file range holds `per_file` blocks.
fn ended(
    done: Done,
    fetch: &mut Fetch<Blocks>,
    files: &mut Files,
    handlers: &Reporting<'_>,
    next: &mut u32,
    per_file: u32,
) -> Result<Option<Top>, WarpError> {
    let Done { end, refused, replayed } = done;
    if let Some((range, provider, reason)) = refused {
        files.refuse(range, &provider, &reason)?;
    }
    if let Some((range, provider)) = replayed {
        files.replayed(range, &provider);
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

/// Holds the checked blocks an answer gave for the window it requested.
fn answered(
    fetch: &mut Fetch<Blocks>,
    answer: Answer,
    fields: BlockAttributes,
    peers: &Peers<'_>,
    hashes: &Hashes,
) -> Result<(), WarpError> {
    let Target::Window(key) = answer.target else { return Ok(()) };
    let Some(mut window) = fetch.answered(key, &answer) else { return Ok(()) };
    let Answer { target: _, peer, response, elapsed } = answer;
    match crate::fetch::served(response, &peer, window.blocks, fields, &peers.handlers) {
        Served::Blocks(blocks) => {
            let records: Result<Vec<H256>, WarpError> =
                (key..).take(blocks.len()).map(|number| hashes.record(number)).collect();
            match checked(blocks, &records?) {
                Ok(blocks) => {
                    if window.asked.contains(&peer)
                        && let Some(latency) = fetch.connected.get_mut(&peer)
                    {
                        *latency = Some(elapsed);
                    }
                    window.state = Delivery::Held(Blocks { peer, blocks });
                }
                Err(change) => (peers.handlers.report)(peer, change),
            }
        }
        Served::Empty | Served::Failed(None) => {}
        Served::Failed(Some(change)) => (peers.handlers.report)(peer, change),
    }
    let _ = fetch.windows.insert(key, window);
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
    /// first block. The warp target `top` is materialized rather than committed.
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
                Ok(read) => self.reader = Some((range, provider, read)),
                Err(error) => {
                    let reason = WarpError::Store(Box::new(refusal(error)?));
                    refused = Some((range, provider, reason));
                }
            }
        }
        let mut replayed = None;
        for Fetched { header, body, justification } in blocks {
            let number = header.number;
            let _import_guard = store.import_lock().write();
            let state = store.state().map_err(Box::new)?;
            let (block, rows) = self.materialize(&state, header, &body, &mut refused)?;
            if number == top {
                let end = End::Top(Box::new(Top { block, body, justification }));
                return Ok(Done { end, refused, replayed });
            }
            match store.commit(block, body.encode(), justification.as_deref()) {
                Ok(()) => {
                    self.head = number;
                    *if rows { &mut self.received } else { &mut self.executed } += 1;
                    if chain.is_file_range_end(number) {
                        replayed = self.reader.take().map(|(range, provider, _)| (range, provider));
                    }
                }
                Err(reason) if reason.kind() == ErrorKind::Source => {
                    // The block's rows were read; its next attempt reads the file again.
                    self.reader = None;
                    let end =
                        End::Refused { number, peer: Box::new(*peer), reason: Box::new(reason) };
                    return Ok(Done { end, refused, replayed });
                }
                Err(error) => return Err(WarpError::Store(Box::new(error))),
            }
        }
        Ok(Done { end: End::Committed, refused, replayed })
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
        let block = self.calls.materialize(header, body, state).map_err(|failure| {
            WarpError::Execution { number, source: Box::new(crate::prepared::api_error(failure)) }
        })?;
        Ok((block, false))
    }

    /// The reader of the received `file` of range `range`, at block `number`: the rows of the
    /// blocks before it are read and dropped, as a reader reads blocks in order. Reading the file
    /// from disk fails the call; reading it as the range's changes fails the reader.
    fn open(
        &self,
        range: u32,
        number: u32,
        mut file: fs::File,
    ) -> Result<Result<Received, StoreError>, WarpError> {
        let chain = self.store.chain();
        let blocks = chain.changes_range(range).expect("a block's file range ends below u32::MAX");
        let identity = shukuzo_store::File::import(&mut file)?;
        let mut read = match Received::open(file, &identity, blocks.clone(), chain) {
            Ok(read) => read,
            Err(error) => return Ok(Err(error)),
        };
        for passed in *blocks.start()..number {
            if let Err(error) = read.rows(passed) {
                return Ok(Err(error));
            }
        }
        Ok(Ok(read))
    }
}

/// A reader's `error` as the reason it refuses its file: a file that does not read as its range's
/// changes, or whose sizes pass its reader's budget. Any other error is the node's own and ends
/// the climb.
fn refusal(error: StoreError) -> Result<StoreError, WarpError> {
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
