use core::num::NonZeroUsize;
use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use futures::{Stream, StreamExt as _};
use parity_scale_codec::DecodeAll;
use parking_lot::Mutex;
use sc_consensus::{
    BlockCheckParams, BlockImport, BlockImportParams, ForkChoiceStrategy, ImportResult, Verifier,
};
use sc_network::service::traits::NetworkService;
use sc_network::{PeerId, ProtocolName};
use sc_network_sync::{SyncEvent, SyncingService};
use shukuzo_core::block::Block;
use shukuzo_store::Store;
use shukuzo_store::execution::Backend;
use sp_blockchain::Backend as _;
use sp_consensus::SyncOracle as _;
use sp_runtime::generic::BlockId;

use crate::execution::{
    Connection, ExecutionError, Mismatch, Run, Scheduler, Span, Step, scratch, state,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Status {
    pub validated: Option<u32>,
    pub trust: shukuzo_store::execution::Trust,
    pub paused: bool,
    pub slots: crate::execution::Status,
}

/// Every historical block reaches the live queue's SDK verifier before its execution importer.
///
/// Missing authenticated inputs wait for backfill; a deterministic refusal stops its span. The
/// body is read from `execution`, the span's backend, where given, and else from the store.
pub async fn import<V: Verifier<Block> + BlockImport<Block, Error = sp_consensus::Error>>(
    store: &Arc<Store>,
    verifier: &V,
    failure: &Mutex<Option<ExecutionError>>,
    number: u32,
    execution: Option<&Backend>,
) -> Result<bool, ExecutionError> {
    let Some(point) = store.finalized(Some(&BlockId::Number(number)))? else {
        return Ok(false);
    };
    let header = point.header().clone();
    let hash = header.hash();
    let body = match execution {
        Some(backend) => backend.body(number)?,
        None => store.body(hash).map_err(Box::new)?,
    };
    let Some(body) = body else { return Ok(false) };
    let checked = verifier
        .check_block(BlockCheckParams {
            hash,
            number,
            parent_hash: header.parent_hash,
            allow_missing_state: false,
            allow_missing_parent: false,
            import_existing: true,
        })
        .await
        .map_err(Box::new)?;
    if !matches!(checked, ImportResult::Imported(_)) {
        return Err(ExecutionError::from(Mismatch::Verifier(format!(
            "block {number} {hash:?}: {checked:?}"
        ))));
    }
    let mut block = BlockImportParams::new(sp_consensus::BlockOrigin::NetworkInitialSync, header);
    block.body = Some(body);
    block.import_existing = true;
    block.finalized = false;
    block.fork_choice = Some(ForkChoiceStrategy::Custom(false));
    let block = match verifier.verify(block).await {
        Ok(block) => block,
        Err(cause) => {
            let recorded = failure.lock().take();
            return Err(match recorded {
                Some(error) => error,
                None => ExecutionError::from(Mismatch::Verifier(cause)),
            });
        }
    };
    let result = match verifier.import_block(block).await {
        Ok(result) => result,
        Err(cause) => {
            let recorded = failure.lock().take();
            return Err(match recorded {
                Some(error) => error,
                None => crate::execution::consensus_error(cause),
            });
        }
    };
    if !matches!(result, ImportResult::Imported(_)) {
        return Err(ExecutionError::from(Mismatch::Verifier(format!(
            "block {number} {hash:?}: {result:?}"
        ))));
    }
    Ok(true)
}

/// Decodes only native BABE metadata; restarting never queries a later runtime for it.
fn checked(stored: &shukuzo_store::execution::Stored) -> Result<(), ExecutionError> {
    let block = stored.number();
    let (configuration, initial) = stored.metadata();
    let babe = stored.header().is_some_and(crate::service::engines::is_babe_digest);
    let Some(configuration) = configuration else {
        return if babe || initial.is_some() {
            Err(ExecutionError::lacking(block, scratch::CONFIGURATION))
        } else {
            Ok(())
        };
    };
    let configuration =
        sc_consensus_babe::BabeConfiguration::decode_all(&mut configuration.as_slice())
            .map_err(|source| ExecutionError::unread(block, scratch::UNDECODABLE, source))?;
    let epochs =
        sc_consensus_babe::aux_schema::load_epoch_changes::<Block, _>(stored, &configuration)
            .map_err(|source| ExecutionError::unread(block, scratch::UNREADABLE, source))?;
    if let Some(initial) = initial {
        *epochs.shared_data() = DecodeAll::decode_all(&mut initial.as_slice())
            .map_err(|source| ExecutionError::unread(block, scratch::UNDECODABLE, source))?;
    }
    if babe {
        if epochs.shared_data().tree().roots().next().is_none() {
            return Err(ExecutionError::lacking(block, scratch::EPOCHS));
        }
        // reason: the babe predicate above requires this kept canonical header.
        let hash = stored.header().expect("the babe predicate requires a stored header").hash();
        if sc_consensus_babe::block_weight(stored, hash)
            .map_err(|source| ExecutionError::unread(block, scratch::UNREADABLE, source))?
            .is_none()
        {
            return Err(ExecutionError::lacking(block, scratch::WEIGHT));
        }
    }
    Ok(())
}

/// How the worker reaches its peers: the network, the state protocol with its request timeout,
/// the most requests in flight and the durable send counts.
#[derive(Clone)]
pub struct Wire {
    pub network: Arc<dyn NetworkService>,
    pub protocol: (ProtocolName, Duration),
    pub parallel: usize,
    pub requests: Arc<shukuzo_store::execution::Requests>,
}

/// What the worker runs and how it follows sync.
pub struct Setup {
    /// The most history executions held at once.
    pub slots: NonZeroUsize,
    /// The genesis storage a run from the first block is seeded with.
    pub genesis: Arc<sp_storage::Storage>,
    /// Sync, asked whether it is major syncing, which pauses receptions.
    pub sync: Arc<SyncingService<Block>>,
    /// How often sync is asked again.
    pub clock: tokio::time::Interval,
}

type Latencies = BTreeMap<PeerId, Option<Duration>>;

type Received = Result<(Option<(Run, Arc<Backend>)>, BTreeSet<PeerId>), ExecutionError>;

struct Window {
    start: u32,
    target: Option<u32>,
    ranges: Vec<(u32, u32)>,
    trust: shukuzo_store::execution::Trust,
    validated: Option<u32>,
}

/// Opens the saved states and checks each, keyed by block number; a state that fails a check is
/// discarded with a warning, and its blocks execute again.
async fn open_stored(
    store: &Arc<Store>,
) -> Result<BTreeMap<u32, shukuzo_store::execution::Stored>, ExecutionError> {
    let opening = Arc::clone(store);
    let kept = crate::blocking::run(move || {
        Backend::stored(&opening, crate::service::EXECUTION_CACHE_BYTES)
    })
    .await??;
    for discarded in &kept.discarded {
        warn_discarded(&discarded.path, &*discarded.cause);
    }
    let mut stored = BTreeMap::new();
    for scratch in kept.stored {
        if let Err(cause) = checked(&scratch) {
            let path = scratch.directory().to_path_buf();
            crate::blocking::run(move || scratch.retire()).await??;
            warn_discarded(&path, &cause);
        } else {
            let _ = stored.insert(scratch.number(), scratch);
        }
    }
    Ok(stored)
}

/// Warns that the saved state at `path` failed a check for `cause` and was discarded.
fn warn_discarded(path: &std::path::Path, cause: &(dyn core::error::Error + 'static)) {
    crate::cli::logging::event::Warning::Discarded { path: &format!("{}", path.display()), cause }
        .emit();
}

/// Reads the window, the target, the executed ranges and the validation status of the store.
async fn refresh(store: &Arc<Store>) -> Result<Window, ExecutionError> {
    let refreshing = Arc::clone(store);
    let ((start, target), ranges, (trust, validated)) = crate::blocking::run(move || {
        refreshing.refresh_validated()?;
        Ok::<_, shukuzo_store::StoreError>((
            (refreshing.window().start, refreshing.execution_target()?),
            refreshing.executed_ranges()?,
            refreshing.execution_status()?,
        ))
    })
    .await??;
    Ok(Window { start, target, ranges, trust, validated })
}

/// Drops the send counts below `before` once `before` has risen past the last cleaning.
async fn prune(
    requests: &Arc<shukuzo_store::execution::Requests>,
    cleaned: &mut Option<u32>,
    before: u32,
) -> Result<(), ExecutionError> {
    if cleaned.is_none_or(|previous| previous < before) {
        let counts = Arc::clone(requests);
        crate::blocking::run(move || counts.prune_before(before)).await??;
        *cleaned = Some(before);
    }
    Ok(())
}

/// Raises the schedule's floor, or starts a schedule when the window has blocks to execute.
fn follow(
    schedule: &mut Option<Scheduler>,
    store: &Arc<Store>,
    slots: NonZeroUsize,
    window: &Window,
    stored: &BTreeMap<u32, shukuzo_store::execution::Stored>,
) {
    let Window { start, target, ranges, trust: _, validated: _ } = window;
    let Some(target) = *target else { return };
    if let Some(schedule) = schedule.as_ref() {
        schedule.floor(*start, target, ranges);
    } else if *start < target {
        *schedule = Some(Scheduler::restart(
            slots,
            Span { parent: *start, end: target },
            Arc::clone(store.chain()),
            ranges,
            &stored.keys().copied().collect(),
            match store.pruning().states {
                Some(keep) => target.saturating_sub(keep.get()),
                None => 0,
            },
        ));
    }
}

/// Reports the saved state at `at` as discarded.
fn discarded(at: u32) {
    crate::cli::logging::event::Execution::Retired { at }.emit();
}

/// Retires each saved state in order.
async fn retire_all(
    states: impl IntoIterator<Item = shukuzo_store::execution::Stored>,
) -> Result<(), ExecutionError> {
    for state in states {
        discarded(state.number());
        crate::blocking::run(move || state.retire()).await??;
    }
    Ok(())
}

/// Checks the schedule, reads which blocks are available, and retires the saved states the
/// schedule no longer uses.
async fn scan(
    schedule: &Scheduler,
    store: &Arc<Store>,
    inspected: &mut Option<u32>,
    stored: &mut BTreeMap<u32, shukuzo_store::execution::Stored>,
) -> Result<(), ExecutionError> {
    schedule.check()?;
    let scanning = Arc::clone(store);
    let seen = *inspected;
    let (pairs, scanned) = crate::blocking::run(move || ancestry(&scanning, seen)).await??;
    if let Some(scanned) = scanned {
        *inspected = Some(scanned);
    }
    schedule.available(&pairs);
    let unused = {
        let schedule = schedule.0.lock();
        stored
            .extract_if(.., |at, _| !schedule.work.contains_key(at))
            .map(|(_, state)| state)
            .collect::<Vec<_>>()
    };
    retire_all(unused).await
}

/// Starts restoring the saved state that `run` continues from.
fn restart(
    stored: &mut BTreeMap<u32, shukuzo_store::execution::Stored>,
    receiving: &mut tokio::task::JoinSet<Received>,
    run: Run,
) {
    let at = run.span().parent();
    let state = stored.remove(&at).expect("scheduler names a checked saved state");
    crate::cli::logging::event::Execution::Restart { from: at, to: run.span().end() }.emit();
    let _ = receiving.spawn(restored(state, run, at));
}

/// Whether any peer is connected.
fn connection(connected: &Mutex<BTreeMap<PeerId, Option<Duration>>>) -> Connection {
    if connected.lock().is_empty() { Connection::Disconnected } else { Connection::Connected }
}

/// Spawns the serial execution of a finished reception, or records the peers that served it.
fn received<
    F: Fn(Arc<Backend>) -> Result<(V, crate::execution::Import), sc_service::Error>
        + Send
        + Sync
        + 'static,
    V: Verifier<Block> + BlockImport<Block, Error = sp_consensus::Error> + Send + Sync + 'static,
>(
    joined: Received,
    served: &mut BTreeSet<PeerId>,
    running: &mut tokio::task::JoinSet<Result<(), ExecutionError>>,
    store: &Arc<Store>,
    make: &Arc<F>,
    paused: &tokio::sync::watch::Receiver<bool>,
) -> Result<(), ExecutionError> {
    match joined {
        Ok((Some((run, backend)), known)) => {
            served.extend(known);
            let _ = running.spawn(serial(
                Arc::clone(store),
                run,
                backend,
                Arc::clone(make),
                paused.clone(),
            ));
        }
        Ok((None, known)) => served.extend(known),
        Err(ExecutionError::State { source, block: _ })
            if matches!(*source, sp_blockchain::Error::InvalidStateRoot) => {}
        Err(error) => return Err(error),
    }
    Ok(())
}

/// Records a peer joining or leaving and wakes the pause and the ancestry scan.
fn peered(
    peer: &SyncEvent,
    connected: &Mutex<BTreeMap<PeerId, Option<Duration>>>,
    inspected: &mut Option<u32>,
    pause: &tokio::sync::watch::Sender<bool>,
    sync: &SyncingService<Block>,
) {
    match peer {
        SyncEvent::PeerConnected(peer) => {
            let _ = connected.lock().entry(*peer).or_insert(None);
            *inspected = None;
        }
        SyncEvent::PeerDisconnected(peer) => {
            let _ = connected.lock().remove(peer);
        }
    }
    let _ = pause.send_replace(sync.is_major_syncing());
}

/// The block below which the request log is pruned.
fn horizon(window: &Window, schedule: Option<&Scheduler>) -> u32 {
    let before = match window.validated {
        Some(through) => window.start.max(through),
        None => window.start,
    };
    // reason: a reception keeps its block while the window rises, and its sends keep counting.
    match schedule.and_then(Scheduler::receiving) {
        Some(reserved) => before.min(reserved),
        None => before,
    }
}

fn status(
    window: &Window,
    paused: &tokio::sync::watch::Receiver<bool>,
    schedule: &Scheduler,
) -> Status {
    Status {
        validated: window.validated,
        trust: window.trust,
        paused: *paused.borrow(),
        slots: schedule.status(),
    }
}

/// Waits for the receptions and then the runs to end.
async fn drain(
    mut receiving: tokio::task::JoinSet<Received>,
    mut running: tokio::task::JoinSet<Result<(), ExecutionError>>,
) -> Result<(), ExecutionError> {
    while let Some(result) = receiving.join_next().await {
        let _ = crate::blocking::joined(result)??;
    }
    while let Some(result) = running.join_next().await {
        crate::blocking::joined(result)??;
    }
    Ok(())
}

pub(crate) async fn worker<
    F: Fn(Arc<Backend>) -> Result<(V, crate::execution::Import), sc_service::Error>
        + Send
        + Sync
        + 'static,
    V: Verifier<Block> + BlockImport<Block, Error = sp_consensus::Error> + Send + Sync + 'static,
>(
    store: Arc<Store>,
    setup: Setup,
    wire: Wire,
    mut peers: impl Stream<Item = SyncEvent> + Unpin,
    make: F,
    published: tokio::sync::watch::Sender<Option<Arc<Status>>>,
) -> Result<(), ExecutionError> {
    let Setup { slots, genesis, sync, mut clock } = setup;
    let mut stored = open_stored(&store).await?;
    let make = Arc::new(make);
    let (pause, mut paused) = tokio::sync::watch::channel(sync.is_major_syncing());
    let connected = Arc::new(Mutex::new(BTreeMap::<PeerId, Option<Duration>>::new()));
    let mut served = BTreeSet::new();
    let mut schedule: Option<Scheduler> = None;
    let mut floor = None;
    let mut inspected = None;
    let mut cleaned = None;
    let mut running = tokio::task::JoinSet::new();
    let mut receiving = tokio::task::JoinSet::new();
    loop {
        let committed = store.changed()?;
        let window = refresh(&store).await?;
        let start = window.start;
        prune(&wire.requests, &mut cleaned, horizon(&window, schedule.as_ref())).await?;
        if floor != Some(start) {
            inspected = None;
            floor = Some(start);
            let _ = pause.send_replace(sync.is_major_syncing());
        }
        follow(&mut schedule, &store, slots, &window, &stored);
        if schedule.is_none() && window.target.is_none_or(|target| start >= target) {
            retire_all(core::mem::take(&mut stored).into_values()).await?;
        }
        if let Some(schedule) = &schedule {
            scan(schedule, &store, &mut inspected, &mut stored).await?;
            if !*paused.borrow()
                && receiving.is_empty()
                && let Some(run) = schedule.restore()
            {
                restart(&mut stored, &mut receiving, run);
            }
            if !*paused.borrow()
                && receiving.is_empty()
                && let Some(reservation) = schedule.reserve(connection(&connected))
            {
                let _ = receiving.spawn(reception(
                    Arc::clone(&store),
                    reservation,
                    Arc::clone(&genesis),
                    wire.clone(),
                    paused.clone(),
                    Arc::clone(&connected),
                    core::mem::take(&mut served),
                ));
            }
            publish(&published, status(&window, &paused, schedule));
        }
        tokio::select! {
            result = committed => result?,
            _ = clock.tick() => { let _ = pause.send_replace(sync.is_major_syncing()); },
            changed = paused.changed() => { if changed.is_err() { return Ok(()); } },
            Some(result) = running.join_next(), if !running.is_empty() => { crate::blocking::joined(result)??; },
            Some(result) = receiving.join_next(), if !receiving.is_empty() => {
                let joined = crate::blocking::joined(result)?;
                received(joined, &mut served, &mut running, &store, &make, &paused)?;
            },
            event = peers.next() => match event {
                Some(peer) => peered(&peer, &connected, &mut inspected, &pause, &sync),
                None => {
                    drop(pause);
                    return drain(receiving, running).await;
                },
            },
        }
    }
}

/// Restores a saved state for `run`, or retires the run when the state is gone. The result is the
/// run with its backend, when there is one, and the peers that served it.
async fn restored(
    state: shukuzo_store::execution::Stored,
    run: Run,
    at: u32,
) -> Result<(Option<(Run, Arc<Backend>)>, BTreeSet<PeerId>), ExecutionError> {
    let restored = crate::blocking::run(move || state.restore()).await??;
    let work = match restored {
        shukuzo_store::execution::Restored::Backend(backend) => Some((run, backend)),
        shukuzo_store::execution::Restored::Obsolete => {
            discarded(at);
            run.lease.retire();
            None
        }
        shukuzo_store::execution::Restored::Discarded(damaged) => {
            warn_discarded(&damaged.path, &*damaged.cause);
            run.lease.retire();
            None
        }
    };
    Ok((work, BTreeSet::new()))
}

/// Seeds the starting state at the genesis, or receives the state at the reservation's block from
/// the peers, and hands back the run with its backend, when there is one, and the peers that
/// served.
async fn reception(
    store: Arc<Store>,
    reservation: crate::execution::Reservation,
    genesis: Arc<sp_storage::Storage>,
    wire: Wire,
    stop: tokio::sync::watch::Receiver<bool>,
    connected: Arc<Mutex<Latencies>>,
    mut known: BTreeSet<PeerId>,
) -> Received {
    let Wire { network, protocol, parallel, requests } = wire;
    let result = if reservation.span().parent() == 0 {
        let started = tokio::time::Instant::now();
        match crate::blocking::run(move || {
            Backend::genesis(store, &genesis)
                .map_err(|error| Box::new(sp_blockchain::Error::from(error)))
        })
        .await
        {
            Ok(Ok(backend)) => Ok(Some((reservation.start(started.elapsed()), backend))),
            Ok(Err(error)) => {
                if matches!(*error, sp_blockchain::Error::InvalidStateRoot) {
                    reservation.refuse(shukuzo_core::error::report(&*error));
                }
                Err(ExecutionError::State { block: 0, source: error })
            }
            Err(error) => Err(ExecutionError::Task(error)),
        }
    } else {
        state::receive(
            store,
            reservation,
            requests,
            stop,
            state::Peers {
                network: &network,
                protocol,
                connected: &connected,
                served: &mut known,
                parallel,
            },
        )
        .await
    };
    result.map(|result| (result, known))
}

/// Publishes `status` unless it is the one already published.
fn publish(published: &tokio::sync::watch::Sender<Option<Arc<Status>>>, status: Status) {
    let _ = published.send_if_modified(|previous| {
        if previous.as_deref() == Some(&status) {
            false
        } else {
            *previous = Some(Arc::new(status));
            true
        }
    });
}

/// The authenticated boundary pairs, a block and its child, the schedule needs that a scan from
/// the lowest block `inspected` has not read, and the lowest block this scan read from, when it
/// scanned.
fn ancestry(store: &Arc<Store>, inspected: Option<u32>) -> Ancestry {
    let Some(lowest) = store.lowest_block()? else { return Ok((Vec::new(), None)) };
    ancestry_from(store, lowest.number, inspected)
}

type Ancestry =
    Result<(Vec<[shukuzo_core::block::Header; 2]>, Option<u32>), shukuzo_store::StoreError>;

/// `ancestry` from the lowest block `first` that was read before the window: backfill recording
/// below it meanwhile is left to the next scan, as the position this one returns is `first`.
fn ancestry_from(store: &Arc<Store>, first: u32, inspected: Option<u32>) -> Ancestry {
    let mut pairs = Vec::new();
    // reason: the window's first block and its head come from one publication,
    // so every block named below is one that publication finalized.
    let window = store.window();
    let Some(head) = window.head else { return Ok((pairs, None)) };
    let parent = window.start;
    if inspected.is_some_and(|previous| first >= previous) {
        return Ok((pairs, None));
    }
    if first <= parent {
        pairs.extend(pair(store, head, parent)?);
    }
    if first <= 1 {
        pairs.extend(header(store, 1)?.map(|child| [store.chain().genesis().clone(), child]));
    }
    let end = match inspected {
        Some(previous) => previous.min(head),
        None => head,
    };
    let blocks = store.chain().blocks_per_file();
    let first_boundary = (first / blocks)
        .checked_add(1)
        .and_then(|number| number.checked_mul(blocks))
        .and_then(|number| number.checked_sub(1));
    for boundary in core::iter::successors(first_boundary, |number| number.checked_add(blocks))
        .take_while(|number| *number < end)
    {
        pairs.extend(pair(store, head, boundary)?);
    }
    Ok((pairs, Some(first)))
}

/// The finalized header of block `number`, when the store has it.
fn header(
    store: &Arc<Store>,
    number: u32,
) -> Result<Option<shukuzo_core::block::Header>, shukuzo_store::StoreError> {
    Ok(store.finalized(Some(&BlockId::Number(number)))?.map(|point| point.header().clone()))
}

/// Block `number` and its child, when the child is no higher than `head` and both are present.
fn pair(
    store: &Arc<Store>,
    head: u32,
    number: u32,
) -> Result<Option<[shukuzo_core::block::Header; 2]>, shukuzo_store::StoreError> {
    let Some(child) = number.checked_add(1).filter(|child| *child <= head) else {
        return Ok(None);
    };
    // reason: both sides are options, and a pair exists only when both blocks are present.
    Ok(header(store, number)?.zip(header(store, child)?).map(|(lower, upper)| [lower, upper]))
}

/// Executes block `number` of a span ending at `end`, as the serial worker runs each block: the
/// recording ends at `end`, then the block imports from the store through the live verifier into
/// the execution backend. Whether the block was available to import.
fn execute<V: Verifier<Block> + BlockImport<Block, Error = sp_consensus::Error>>(
    store: &Arc<Store>,
    verifier: &V,
    recording: &crate::execution::Import,
    end: u32,
    number: u32,
) -> Result<bool, ExecutionError> {
    recording.end(end)?;
    futures::executor::block_on(import(
        store,
        verifier,
        recording.failure(),
        number,
        Some(recording.backend()),
    ))
}

/// Drops the verifier and the recording, then retires the backend.
async fn retire_backend<V: Send + Sync + 'static>(
    verifier: Arc<V>,
    recording: crate::execution::Import,
) -> Result<(), ExecutionError> {
    let retiring = Arc::clone(recording.backend());
    drop((verifier, recording));
    crate::blocking::run(move || retiring.retire()).await??;
    Ok(())
}

/// Executes the pending block. The result of the blocking task and how long it took.
async fn attempt<
    V: Verifier<Block> + BlockImport<Block, Error = sp_consensus::Error> + Send + Sync + 'static,
>(
    store: &Arc<Store>,
    verifier: &Arc<V>,
    recording: &crate::execution::Import,
    pending: &crate::execution::Pending,
) -> (Result<Result<bool, ExecutionError>, tokio::task::JoinError>, Duration) {
    let store = Arc::clone(store);
    let verifier = Arc::clone(verifier);
    let number = pending.number();
    let started = tokio::time::Instant::now();
    let ending = recording.clone();
    let end = pending.lease.span().end();
    let executed =
        crate::blocking::run(move || execute(&store, &*verifier, &ending, end, number)).await;
    (executed, started.elapsed())
}

async fn serial<
    F: Fn(Arc<Backend>) -> Result<(V, crate::execution::Import), sc_service::Error>
        + Send
        + Sync
        + 'static,
    V: Verifier<Block> + BlockImport<Block, Error = sp_consensus::Error> + Send + Sync + 'static,
>(
    store: Arc<Store>,
    mut run: Run,
    backend: Arc<Backend>,
    make: Arc<F>,
    mut paused: tokio::sync::watch::Receiver<bool>,
) -> Result<(), ExecutionError> {
    if run.lease.obsolete() {
        discarded(run.span().parent());
        run.lease.retire();
        crate::blocking::run(move || backend.retire()).await??;
        return Ok(());
    }
    let (verifier, recording) = crate::blocking::run(move || {
        make(backend).map_err(|error| ExecutionError::Client(Box::new(error)))
    })
    .await??;
    let verifier = Arc::new(verifier);
    loop {
        if paused.has_changed().is_err() {
            return Ok(());
        }
        if run.lease.obsolete() {
            discarded(recording.range().run.parent());
            run.lease.retire();
            recording.retire();
            return retire_backend(verifier, recording).await;
        }
        let pending = match run.next() {
            Step::Block(pending) => pending,
            Step::Complete(complete) => {
                let ending = recording.clone();
                crate::blocking::run(move || ending.finish()).await??;
                match complete.recorded() {
                    Some(continued) => {
                        run = continued;
                        continue;
                    }
                    None => return retire_backend(verifier, recording).await,
                }
            }
        };
        loop {
            if pending.lease.obsolete() {
                discarded(recording.range().run.parent());
                pending.lease.retire();
                recording.retire();
                return retire_backend(verifier, recording).await;
            }
            let committed = store.changed()?;
            let attempted = if *paused.borrow() {
                None
            } else {
                Some(attempt(&store, &verifier, &recording, &pending).await)
            };
            match attempted {
                Some((Ok(Ok(true)), elapsed)) => {
                    run = pending.progress(elapsed);
                    break;
                }
                Some((Ok(Err(error)), _)) if error.refuses() => {
                    pending.refuse(shukuzo_core::error::report(&error));
                    return Ok(());
                }
                Some((Ok(Err(error)), _)) => return Err(error),
                Some((Err(error), _)) => return Err(ExecutionError::Task(error)),
                Some((Ok(Ok(false)), _)) | None => {}
            }
            tokio::select! { result = committed => result?, result = paused.changed() => { if result.is_err() { return Ok(()); } } }
        }
    }
}

#[cfg(test)]
mod tests;
