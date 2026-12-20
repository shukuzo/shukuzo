//! Stateless node-side boundary server answering every `wire::Request` without pinning state.

use core::num::NonZeroUsize;
use core::ops::ControlFlow;
use core::pin::Pin;
use core::sync::atomic::{AtomicUsize, Ordering};
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, VecDeque};
use std::fs::File;
use std::os::fd::{AsFd as _, BorrowedFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::os::unix::process::ExitStatusExt as _;
use std::sync::{Arc, mpsc};
use std::thread;

use futures::channel;
use jsonrpsee::core::RegisterMethodError;
use jsonrpsee::core::server::{ConnectionId, MethodCallback, Methods};
use jsonrpsee::types::{ErrorCode, Id, Params, ResponsePayload};
use jsonrpsee::{Extensions, RpcModule};
use parity_scale_codec::Encode as _;
use parking_lot::Mutex;
use sc_client_api::backend::{Backend as _, TrieCacheContext};
use sc_consensus_manual_seal::EngineCommand;
use sc_consensus_manual_seal::rpc::{ManualSeal, ManualSealApiServer as _};
use sc_rpc::author::AuthorApiServer as _;
use sc_rpc::system::{self, SystemApiServer as _};
use sc_rpc_api::DenyUnsafe;
use sc_service::config::RpcConfiguration;
use sc_transaction_pool_api::error::IntoPoolError as _;
use sc_utils::mpsc::TracingUnboundedSender;
use shukuzo_core::block::{Block, Header};
use shukuzo_core::memory::{Budget, Charge, MemoryError};
use shukuzo_executor::PendingForm;
use shukuzo_store::frame::{self, FrameError, FramePosition, Frames, ReadGate, ReplyKind};
use shukuzo_store::runtime::RecordedVersion;
use shukuzo_store::{Store, StoreError, ethereum};
use shukuzo_workers::shared_page::{ChainUpdate, SharedPageWriter};
use sp_blockchain::{Backend as _, HeaderBackend as _};
use sp_core::H256;
use sp_core::traits::CallContext;
use sp_keystore::KeystorePtr;
use sp_runtime::OpaqueExtrinsic;
use sp_runtime::generic::BlockId;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_runtime::transaction_validity::TransactionSource;
use sp_state_machine::backend::AsTrieBackend as _;
use sp_state_machine::{Backend as _, IterArgs, StorageIterator as _, TrieBackendStorage as _};
use sp_storage::ChildInfo;
use substrate_prometheus_endpoint::Registry;
use substrate_prometheus_endpoint::prometheus::{Encoder as _, TextEncoder};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _, Interest};
use tokio::runtime::Handle;
use tokio::sync::watch;

use crate::boundary::wire::{
    self, AuxGetRequest, BlockChangesCursor, BlockChangesReply, BlockChangesRequest,
    BlockHashesRequest, BlockNumbersRequest, BodyRawRequest, ChainEventKind, ChainEventRecord,
    ChainEventsReply, ChainEventsRequest, EthLookupRequest, FlightEnding, FlightExecReply,
    FlightExecRequest, FlightExit, HaveStateRequest, HeaderRequest, JustificationsRequest,
    MetricsGatherRequest, PoolReadyReply, PoolReadyRequest, PoolRemoveRequest, PoolSnapshotReply,
    PoolSnapshotRequest, PoolStatusesReply, PoolStatusesRequest, PoolSubmitReply,
    PoolSubmitRequest, PooledTransaction, Request, ServiceCallReply, ServiceCallRequest,
    StateAvailability, StateCodeReply, StateCodeRequest, StateGetRequest, StateHashRequest,
    StateNodeRequest, StatePageReply, StatePageRequest, StorageChangesReply, StorageChangesRequest,
    TransitionKeysReply, TransitionKeysRequest, TreeLinksRequest, WireBlockchainError, WireError,
    WirePoolError, WireRefusal,
};
use crate::boundary::{self, UnsafeGate};
use crate::informant::Status;
use crate::pool::{SdkError, TransactionPool, WatchMode};
use crate::service::consensus::ConsensusMode;
use crate::service::keystore::Keys;

/// Maximum serialized payload bytes packed into one paginated reply, leaving frame envelope room.
const MAX_PAGE_PAYLOAD_BYTES: usize = boundary::FRAME_BYTES - 1024;

/// Maximum chain lifecycle events retained in the node's bounded chain event log.
const MAX_CHAIN_EVENTS: usize = 4 * boundary::PAGE;

/// Maximum pending runtime-form compilations queued for the background form observer thread.
const MAX_PENDING_FORMS: usize = 64;

/// Admitted Flight SQL statement held on an async Flight-lane socket until Reply 2 (`FlightEnding`).
pub struct AdmittedFlight {
    /// Selected finalized head `(number, hash)` sent in Reply 1.
    pub head: (u32, H256),
    /// Framed statement `UnixStream` descriptor delivered via `SCM_RIGHTS` in Reply 1.
    pub worker: OwnedFd,
    /// Future resolving with Reply 2 (`FlightEnding`) when the worker terminates, or a wire error
    /// if the worker status channel closed unexpectedly. Dropping this future cancels the worker
    /// and shuts down the statement bridge.
    pub ending: Pin<Box<dyn Future<Output = Result<FlightEnding, WireError>> + Send>>,
}

/// Async admission bridge opening one leased Flight SQL worker statement.
///
/// Dropping the returned future before completion withdraws the pending admission cleanly.
pub type FlightAdmitter = Arc<
    dyn Fn(
            Option<BlockId<Block>>,
        ) -> Pin<Box<dyn Future<Output = Result<AdmittedFlight, WireError>> + Send>>
        + Send
        + Sync,
>;

/// Single `chain_seq`-owning bounded log of imported and finalized block events.
#[derive(Default)]
pub(crate) struct ChainEventLog {
    inner: Mutex<ChainLogInner>,
}

#[derive(Default)]
struct ChainLogInner {
    seq: u64,
    entries: VecDeque<ChainEventRecord>,
}

impl ChainEventLog {
    /// Appends `event`, assigns its monotonic 1-based `chain_seq`, and publishes `publish`
    /// atomically under the log lock so `SharedPage::chain_seq` never outpaces retained entries.
    pub(crate) fn append_and_publish(
        &self,
        event: ChainEventKind,
        publish: Option<(&SharedPageWriter, &ChainUpdate)>,
    ) -> u64 {
        let mut inner = self.inner.lock();
        inner.seq = inner.seq.saturating_add(1);
        let seq = inner.seq;
        if inner.entries.len() == MAX_CHAIN_EVENTS {
            let _ = inner.entries.pop_front();
        }
        inner.entries.push_back(ChainEventRecord { seq, event });
        if let Some((page, template)) = publish {
            let mut snapshot = *template;
            snapshot.seq = seq;
            page.publish_chain(&snapshot);
        }
        seq
    }

    /// Publishes an updated chain snapshot at the current `chain_seq` without appending an event
    /// (for non-import store metadata transitions such as warp/backfill gap changes).
    pub(crate) fn publish_current(&self, writer: &SharedPageWriter, update: &ChainUpdate) {
        let inner = self.inner.lock();
        let mut snapshot = *update;
        snapshot.seq = inner.seq;
        writer.publish_chain(&snapshot);
    }

    /// Reads up to `PAGE` chain lifecycle events strictly after `since_chain_seq`.
    pub(crate) fn poll(
        &self,
        since_chain_seq: u64,
        charge: &mut Charge,
    ) -> Result<ChainEventsReply, MemoryError> {
        let inner = self.inner.lock();
        let latest_seq = inner.seq;
        let earliest_seq = match inner.entries.front() {
            Some(entry) => entry.seq,
            None => latest_seq.saturating_add(1),
        };
        let start_seq = since_chain_seq.saturating_add(1).max(earliest_seq);
        if inner.entries.is_empty() || start_seq > latest_seq {
            return Ok(ChainEventsReply {
                seq: latest_seq,
                earliest_seq,
                entries: Vec::new(),
                has_more: false,
            });
        }
        let start_idx =
            usize::try_from(start_seq - earliest_seq).expect("chain event offset fits usize");
        let mut entries = Vec::new();
        let mut used: usize = 0;
        let mut last_seq = latest_seq;
        let mut has_more = false;
        for record in inner.entries.iter().skip(start_idx) {
            let encoded_len = record.encoded_size();
            if entries.len() >= boundary::PAGE
                || (!entries.is_empty()
                    && used.saturating_add(encoded_len) > MAX_PAGE_PAYLOAD_BYTES)
            {
                has_more = true;
                break;
            }
            let extra = match &record.event {
                ChainEventKind::Imported(_) => 0,
                ChainEventKind::Finalized { hash: _, number: _, stale_heads } => {
                    stale_heads.len() * size_of::<H256>()
                }
            };
            charge.grow(size_of::<ChainEventRecord>() + extra)?;
            entries.push(record.clone());
            used = used.saturating_add(encoded_len);
            last_seq = record.seq;
        }
        let seq = if has_more { last_seq } else { latest_seq };
        Ok(ChainEventsReply { seq, earliest_seq, entries, has_more })
    }
}

enum FormWatch {
    Pending,
    SettledFailed(String),
}

struct FormJob {
    code_hash: [u8; wire::CODE_HASH_BYTES],
    pending: PendingForm,
}

/// Non-waiting tracker bridging `StateForm` onto the executor's `nice +10` `"runtime-forms"` thread.
///
/// Never blocks a boundary lane on compilation: probes `PendingForm::try_ready` directly, relies on
/// the executor's own form cache for ready/refused outcomes, and dispatches each pending
/// compilation once to a dedicated `"form-observer"` thread that bumps `SharedPage::forms_seq` on
/// both completion and failure without permanently poisoning transient failures.
#[clippy::has_significant_drop]
pub(crate) struct FormTracker {
    watched: Arc<Mutex<BTreeMap<[u8; wire::CODE_HASH_BYTES], FormWatch>>>,
    sender: Mutex<Option<mpsc::SyncSender<FormJob>>>,
    observer: Mutex<Option<thread::JoinHandle<()>>>,
}

impl FormTracker {
    /// Creates a non-waiting form tracker wired to `shared_page` for `forms_seq` wakeups.
    pub(crate) fn new(shared_page: Option<Arc<SharedPageWriter>>) -> Self {
        let watched = Arc::new(Mutex::new(BTreeMap::new()));
        let (tx, rx) = mpsc::sync_channel(MAX_PENDING_FORMS);
        let observer_watched = Arc::clone(&watched);
        #[expect(
            clippy::disallowed_methods,
            reason = "FormTracker owns and joins its single form-observer thread in Drop"
        )]
        let handle = thread::Builder::new()
            .name(String::from("form-observer"))
            .spawn(move || {
                observe_form_completions(&rx, &observer_watched, shared_page.as_deref());
            })
            .expect("spawning form-observer OS thread succeeds");
        Self { watched, sender: Mutex::new(Some(tx)), observer: Mutex::new(Some(handle)) }
    }

    /// Resolves `code_hash` without waiting on compilation.
    pub(crate) fn resolve(
        &self,
        store: &Store,
        code_hash: &[u8; wire::CODE_HASH_BYTES],
    ) -> Result<File, WireError> {
        {
            let mut guard = self.watched.lock();
            if matches!(guard.get(code_hash), Some(FormWatch::SettledFailed(_))) {
                let Some(FormWatch::SettledFailed(message)) = guard.remove(code_hash) else {
                    unreachable!("checked SettledFailed under watched lock")
                };
                return Err(WireError::InvalidForm(message));
            }
        }
        let pending = store
            .worker_form(code_hash)
            .map_err(|error| WireError::InvalidForm(format!("{error}")))?;
        match pending.try_ready() {
            Some(Ok(form)) => {
                let _ = self.watched.lock().remove(code_hash);
                Ok(File::from(form))
            }
            Some(Err(error)) => {
                let _ = self.watched.lock().remove(code_hash);
                Err(WireError::InvalidForm(format!("{error}")))
            }
            None => {
                self.queue_completion(code_hash, pending);
                Err(WireError::FormPending)
            }
        }
    }

    fn queue_completion(&self, code_hash: &[u8; wire::CODE_HASH_BYTES], pending: PendingForm) {
        let should_queue = {
            let mut watched = self.watched.lock();
            match watched.entry(*code_hash) {
                Entry::Vacant(slot) => {
                    let _ = slot.insert(FormWatch::Pending);
                    true
                }
                Entry::Occupied(_) => false,
            }
        };
        if !should_queue {
            return;
        }
        if let Some(sender) = self.sender.lock().as_ref()
            && sender.try_send(FormJob { code_hash: *code_hash, pending }).is_err()
        {
            // Queue full or shutting down: remove Pending marker so a retry can re-register.
            let _ = self.watched.lock().remove(code_hash);
        }
    }
}

impl Drop for FormTracker {
    fn drop(&mut self) {
        let _ = self.sender.lock().take();
        if let Some(handle) = self.observer.lock().take()
            && handle.thread().id() != thread::current().id()
        {
            // reason: form-observer exits once its sender drops; panic during shutdown has no caller.
            handle.join().unwrap_or(());
        }
    }
}

fn observe_form_completions(
    rx: &mpsc::Receiver<FormJob>,
    watched: &Mutex<BTreeMap<[u8; wire::CODE_HASH_BYTES], FormWatch>>,
    shared_page: Option<&SharedPageWriter>,
) {
    // Bound: observes one queued form at a time matching the single `"runtime-forms"` compiler
    // thread until `FormTracker` drops and closes the channel.
    while let Ok(FormJob { code_hash, pending }) = rx.recv() {
        match pending.wait(None) {
            Ok(file) => {
                drop(file);
                let _ = watched.lock().remove(&code_hash);
            }
            Err(error) => {
                let _ =
                    watched.lock().insert(code_hash, FormWatch::SettledFailed(format!("{error}")));
            }
        }
        if let Some(page) = shared_page {
            page.publish_form_ready();
        }
    }
}

/// Converts a SQL worker's kernel wait status and node ledger into its wire `FlightEnding`.
#[must_use]
pub fn map_worker_ending(ending: &shukuzo_workers::pool::Ending) -> FlightEnding {
    let exit = if ending.preempted {
        FlightExit::Preempted
    } else {
        match ending.status.code() {
            Some(code) => FlightExit::Exited(code),
            None => FlightExit::Signaled(
                ending.status.signal().expect("exited wait status has code or signal"),
            ),
        }
    };
    FlightEnding { exit, refusal: ending.refusal.map(WireRefusal::from) }
}

/// System methods kept in the serving process so static info, lock-free health, and log-filter
/// directive memory stay under S's limit.
const SYSTEM_CLIENT_METHODS: [&str; 8] = [
    "system_name",
    "system_version",
    "system_chain",
    "system_chainType",
    "system_properties",
    "system_health",
    "system_addLogFilter",
    "system_resetLogFilter",
];

/// Stock `Author` keystore methods served directly from N's keystore and executor.
const AUTHOR_KEYSTORE_METHODS: [&str; 4] =
    ["author_insertKey", "author_rotateKeys", "author_hasKey", "author_hasSessionKeys"];

/// Node-owned services assembled into N's single `Methods` table.
pub(crate) struct ServiceMethods {
    /// Local client backing `author_rotateKeys`, `author_hasSessionKeys`, and BABE epoch start.
    pub client: Arc<crate::service::Client>,
    /// Store backing BABE epoch resolution.
    pub store: Arc<Store>,
    /// Transaction pool required by stock `Author::new` (its pool methods are stripped).
    pub pool: Arc<TransactionPool>,
    /// Node keystore backing `Author`'s keystore methods and BABE VRF claims.
    pub keystore: KeystorePtr,
    /// Optional PQ authority key manager backing `author_generatePqConsensusKeys`.
    pub pq_keys: Option<Arc<Keys>>,
    /// Optional `sc_rpc::system::Request` sink wired to the node's networking task.
    pub system_rpc_tx: Option<TracingUnboundedSender<system::Request<Block>>>,
    /// Seeded informant status watch backing `shukuzo_status`.
    pub status: watch::Receiver<Option<Arc<Status>>>,
    /// Active consensus mode (`Aura` vs `Babe`) backing `babe_epochAuthorship`.
    pub consensus: watch::Receiver<Arc<ConsensusMode>>,
    /// Optional manual-seal command channel present only under `--sealing`.
    pub manual_seal: Option<channel::mpsc::Sender<EngineCommand<H256>>>,
    /// Task spawner required by stock `Author::new` (subscriptions are stripped).
    pub spawner: sc_rpc::SubscriptionTaskExecutor,
}

/// Builds N's single service `Methods` table over its real services, excluding S-owned system
/// methods, all transaction-pool methods, and all subscriptions.
pub(crate) fn build_service_methods(parts: ServiceMethods) -> Result<Methods, RegisterMethodError> {
    let ServiceMethods {
        client,
        store,
        pool,
        keystore,
        pq_keys,
        system_rpc_tx,
        status,
        consensus,
        manual_seal,
        spawner,
    } = parts;
    let mut module = RpcModule::new(());
    if let Some(system_tx) = system_rpc_tx {
        let info = system::SystemInfo {
            chain_name: String::new(),
            impl_name: String::new(),
            impl_version: String::new(),
            properties: sc_chain_spec::Properties::new(),
            chain_type: sc_chain_spec::ChainType::Live,
        };
        let mut system_module = system::System::<Block>::new(info, system_tx).into_rpc();
        for name in SYSTEM_CLIENT_METHODS {
            let _ = system_module.remove_method(name);
        }
        module.merge(system_module)?;
    }
    let mut author_module =
        sc_rpc::author::Author::new(Arc::clone(&client), pool, Arc::clone(&keystore), spawner)
            .into_rpc();
    let drop_author: Vec<_> = author_module
        .method_names()
        .filter(|name| !AUTHOR_KEYSTORE_METHODS.contains(name))
        .collect();
    for name in drop_author {
        let _ = author_module.remove_method(name);
    }
    module.merge(author_module)?;
    module.merge(crate::rpc::babe::module(client, store, keystore, consensus)?)?;
    if let Some(keys) = pq_keys {
        crate::rpc::pq_author::register(&mut module, keys)?;
    }
    if let Some(sink) = manual_seal {
        module.merge(ManualSeal::new(sink).into_rpc())?;
    }
    module.merge(crate::informant::rpc::module(status)?)?;
    Ok(Methods::from(module))
}

/// Node-side services shared across all stateless boundary handler tasks.
#[derive(Clone)]
pub(crate) struct Services {
    /// Store serving state, chain, change, aux, and Ethereum index reads.
    pub store: Arc<Store>,
    /// Transaction pool serving submissions, status polls, snapshots, and removals.
    pub pool: Arc<TransactionPool>,
    /// Single `chain_seq`-owning bounded chain event log backing `ChainEvents`.
    pub chain_events: Arc<ChainEventLog>,
    /// Non-waiting runtime form tracker backing `StateForm`.
    pub forms: Arc<FormTracker>,
    /// Operator-derived ceiling allowing or denying unsafe boundary operations.
    pub unsafe_gate: UnsafeGate,
    /// Fair store read-pass gate shared across boundary connections.
    pub reads: ReadGate,
    /// Node Tokio runtime used for async Flight sockets and async service methods.
    pub runtime: Handle,
    /// Single table of node-owned service methods answered over `ServiceCall`.
    pub methods: Arc<Methods>,
    /// Optional Prometheus registry gathered via `MetricsGather`.
    pub registry: Option<Registry>,
    /// Optional async Flight SQL worker admission bridge backing `FlightExec`.
    pub flight: Option<FlightAdmitter>,
}

impl Services {
    /// Returns a clone of these services with `flight` attached to serve `FlightExec`.
    pub(crate) fn with_flight(&self, flight: FlightAdmitter) -> Self {
        let mut next = self.clone();
        next.flight = Some(flight);
        next
    }
}

/// Derives the node's unsafe ceiling from stock `deny_unsafe` over every configured listener
/// (`Allow` if any configured listener answers `DenyUnsafe::No`, otherwise `Deny`).
pub(crate) fn unsafe_ceiling(config: &RpcConfiguration) -> UnsafeGate {
    let allows = match &config.addr {
        Some(endpoints) => endpoints.iter().any(|endpoint| {
            matches!(
                sc_rpc_server::utils::deny_unsafe(&endpoint.listen_addr, &endpoint.rpc_methods),
                DenyUnsafe::No
            )
        }),
        None => {
            let loopback = core::net::SocketAddr::new(
                core::net::IpAddr::V4(core::net::Ipv4Addr::LOCALHOST),
                config.port,
            );
            matches!(sc_rpc_server::utils::deny_unsafe(&loopback, &config.methods), DenyUnsafe::No)
        }
    };
    if allows { UnsafeGate::Allow } else { UnsafeGate::Deny }
}

#[clippy::has_significant_drop]
struct ConnectionGuard {
    generation: u64,
    #[expect(
        clippy::disallowed_types,
        reason = "standalone counter tracking live sockets for one boundary generation"
    )]
    remaining: Arc<AtomicUsize>,
    pool: Arc<TransactionPool>,
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        // reason: release-acquire ordering synchronizes prior socket drops before clearing watches.
        if self.remaining.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.pool.clear_watched_statuses(self.generation);
        }
    }
}

/// Handle owning the spawned boundary handler threads and async Flight tasks across all three lanes.
#[derive(Debug)]
pub(crate) struct Server {
    threads: Vec<thread::JoinHandle<()>>,
    flight_tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Server {
    /// Spawns dedicated named OS threads for `fast` and `control` sockets and pure async Tokio
    /// tasks for `flight` sockets, clearing only this server generation's watched pool status
    /// records when all of its sockets disconnect.
    pub(crate) fn spawn_lanes(
        fast: Vec<UnixStream>,
        control: Vec<UnixStream>,
        flight: Vec<UnixStream>,
        services: &Arc<Services>,
    ) -> Self {
        let total = fast.len() + control.len() + flight.len();
        let generation = services.pool.begin_watch_generation();
        #[expect(
            clippy::disallowed_types,
            reason = "standalone counter tracking live sockets for one boundary generation"
        )]
        let remaining = Arc::new(AtomicUsize::new(total));
        let mut threads = Vec::with_capacity(fast.len() + control.len());
        let mut flight_tasks = Vec::with_capacity(flight.len());
        let labeled = fast
            .into_iter()
            .enumerate()
            .map(|(index, stream)| (format!("boundary-fast-{index}"), stream))
            .chain(
                control
                    .into_iter()
                    .enumerate()
                    .map(|(index, stream)| (format!("boundary-ctrl-{index}"), stream)),
            );
        for (name, stream) in labeled {
            let services = Arc::clone(services);
            let guard = ConnectionGuard {
                generation,
                remaining: Arc::clone(&remaining),
                pool: Arc::clone(&services.pool),
            };
            #[expect(
                clippy::disallowed_methods,
                reason = "Server owns and joins every named boundary lane thread in join()"
            )]
            let handle = thread::Builder::new()
                .name(name)
                .spawn(move || {
                    let _disconnect_guard = guard;
                    serve_connection(stream, &services, generation);
                })
                .expect("spawning boundary lane OS thread succeeds");
            threads.push(handle);
        }
        for stream in flight {
            let services = Arc::clone(services);
            let runtime = services.runtime.clone();
            let guard = ConnectionGuard {
                generation,
                remaining: Arc::clone(&remaining),
                pool: Arc::clone(&services.pool),
            };
            flight_tasks.push(runtime.spawn(async move {
                let _disconnect_guard = guard;
                serve_flight_connection(stream, services.flight.as_ref()).await;
            }));
        }
        Self { threads, flight_tasks }
    }

    /// Waits for every spawned boundary handler thread and async Flight task to exit after peer
    /// sockets close.
    pub(crate) async fn join(self) {
        for task in self.flight_tasks {
            // reason: shutdown joins detached handler tasks; a cancelled or panicked handler has no
            // remaining peer socket to reply to.
            task.await.unwrap_or(());
        }
        // reason: joining blocking lane threads runs off the async worker threads cleanly.
        tokio::task::spawn_blocking(move || {
            for handle in self.threads {
                // reason: peer socket already closed; a lane thread panic during shutdown has no caller.
                handle.join().unwrap_or(());
            }
        })
        .await
        // reason: shutdown joins detached thread joiner; cancellation leaves no remaining peer socket.
        .unwrap_or(());
    }

    pub(crate) fn join_blocking(self) {
        for task in self.flight_tasks {
            task.abort();
        }
        for handle in self.threads {
            // reason: boundary server shutdown joins detached worker threads and ignores any panicked worker.
            handle.join().unwrap_or(());
        }
    }
}

/// Serves one Fast- or Control-lane boundary socket statelessly until EOF or framing failure.
pub(crate) fn serve_connection(stream: UnixStream, services: &Services, generation: u64) {
    let socket = Arc::new(stream);
    let mut frames = Frames::new(Arc::clone(&socket), |sock| sock);
    let Ok(budget) = Budget::try_new(boundary::CALL_BYTES) else { return };
    let budget = Arc::new(budget);
    // Bound: reads and answers one request per iteration until EOF or unrecoverable socket error.
    loop {
        let Ok(mut charge) = budget.charge(0) else { return };
        let request = match boundary::read_request(&socket, &mut charge) {
            Ok(Some(request)) => request,
            Ok(None) | Err(FrameError::Closed | FrameError::Io(_)) => return,
            Err(FrameError::Limit) => {
                // reason: the peer socket closes immediately after reporting a framing limit error.
                frames.reply(Err::<&(), _>(&WireError::Limit)).unwrap_or(());
                return;
            }
            Err(FrameError::Oversized) => {
                // reason: the peer socket closes immediately after reporting an oversized request.
                frames
                    .reply(Err::<&(), _>(&WireError::InvalidRequest(String::from(
                        "boundary request exceeds maximum size",
                    ))))
                    .unwrap_or(());
                return;
            }
            Err(FrameError::Malformed) => {
                // reason: the peer socket closes immediately after reporting a malformed request.
                frames
                    .reply(Err::<&(), _>(&WireError::InvalidRequest(String::from(
                        "malformed boundary request",
                    ))))
                    .unwrap_or(());
                return;
            }
        };
        if dispatch(request, &mut frames, services, &mut charge, generation).is_err() {
            return;
        }
    }
}

struct FlightReader {
    prefix: [u8; frame::PREFIX_BYTES],
    filled: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FlightSignal {
    Cancel,
    Closed,
}

impl FlightReader {
    const EMPTY: Self = Self { prefix: [0_u8; frame::PREFIX_BYTES], filled: 0 };

    async fn read_prefix(
        &mut self,
        stream: &mut tokio::net::UnixStream,
    ) -> Result<Option<u32>, FrameError> {
        // Bound: accumulates 4 little-endian prefix bytes across cancel-safe async reads.
        while self.filled < frame::PREFIX_BYTES {
            let rest = self.prefix.get_mut(self.filled..).expect("prefix offset stays within 4B");
            let count = stream.read(rest).await.map_err(FrameError::Io)?;
            if count == 0 {
                return if self.filled == 0 { Ok(None) } else { Err(FrameError::Closed) };
            }
            self.filled += count;
        }
        self.filled = 0;
        Ok(Some(u32::from_le_bytes(self.prefix)))
    }

    async fn read_next_flight_request(
        &mut self,
        stream: &mut tokio::net::UnixStream,
        charge: &mut Charge,
    ) -> Result<Option<Request>, FrameError> {
        // Bound: skips stray zero-length `FLIGHT_CANCEL_PREFIX` words between requests until a
        // real request length arrives or EOF closes the socket.
        let size = loop {
            let Some(prefix) = self.read_prefix(stream).await? else { return Ok(None) };
            if prefix != 0 {
                break prefix;
            }
        };
        let len = usize::try_from(size).expect("u32 request length fits usize");
        frame::check_request_len(len, boundary::MAX_REQUEST_BYTES)?;
        let mut frame_charge = charge.split(0);
        let mut bytes = Vec::new();
        frame_charge.reserve(&mut bytes, len).map_err(|_error| FrameError::Limit)?;
        bytes.resize(len, 0);
        let _ = stream.read_exact(&mut bytes).await.map_err(FrameError::Io)?;
        frame::decode_charged_request(&bytes, charge).map(Some)
    }

    async fn read_cancel_or_eof(&mut self, stream: &mut tokio::net::UnixStream) -> FlightSignal {
        match self.read_prefix(stream).await {
            Ok(Some(0)) => FlightSignal::Cancel,
            Ok(None | Some(_)) | Err(_) => FlightSignal::Closed,
        }
    }
}

async fn async_write_framed(
    stream: &mut tokio::net::UnixStream,
    payload: &[u8],
    kind: ReplyKind,
) -> Result<(), FrameError> {
    let total = payload.len();
    let mut offset: usize = 0;
    // Bound: each iteration writes one bounded frame chunk until the final `FramePosition::Last` frame.
    loop {
        let end = offset.saturating_add(frame::MAX_FRAME_PAYLOAD).min(total);
        let chunk = payload.get(offset..end).expect("frame slice stays within payload");
        let position = if end == total { FramePosition::Last } else { FramePosition::More };
        let frame_kind = if offset == 0 { kind } else { ReplyKind::Reply };
        let header = frame::encode_header(chunk.len(), frame_kind, position);
        stream.write_all(&header).await.map_err(FrameError::Io)?;
        stream.write_all(chunk).await.map_err(FrameError::Io)?;
        if matches!(position, FramePosition::Last) {
            return Ok(());
        }
        offset = end;
    }
}

async fn async_send_descriptor(
    stream: &tokio::net::UnixStream,
    descriptor: BorrowedFd<'_>,
) -> Result<(), FrameError> {
    stream
        .async_io(Interest::WRITABLE, || frame::send_descriptor_once(stream.as_fd(), descriptor))
        .await
        .map_err(FrameError::Io)
}

/// Serves one leased Flight-lane socket purely as an async Tokio task (never `spawn_blocking`).
/// Spawns one async Flight-lane handler serving `FlightExec` leases through `admitter`.
pub fn spawn_flight_lane(
    socket: UnixStream,
    admitter: FlightAdmitter,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        serve_flight_connection(socket, Some(&admitter)).await;
    })
}

async fn serve_flight_connection(socket: UnixStream, flight: Option<&FlightAdmitter>) {
    if socket.set_nonblocking(true).is_err() {
        return;
    }
    let Ok(mut stream) = tokio::net::UnixStream::from_std(socket) else { return };
    let Ok(budget) = Budget::try_new(boundary::CALL_BYTES) else { return };
    let budget = Arc::new(budget);
    let mut reader = FlightReader::EMPTY;

    // Bound: processes one FlightExec lease cycle per iteration until peer EOF or wire failure.
    loop {
        let Ok(mut charge) = budget.charge(0) else { return };
        let request = match reader.read_next_flight_request(&mut stream, &mut charge).await {
            Ok(Some(request)) => request,
            Ok(None) | Err(FrameError::Closed | FrameError::Io(_)) => return,
            Err(FrameError::Limit) => {
                // reason: peer closes immediately after reporting a framing limit error.
                async_write_framed(&mut stream, &WireError::Limit.encode(), ReplyKind::Error)
                    .await
                    .unwrap_or(());
                return;
            }
            Err(FrameError::Oversized | FrameError::Malformed) => {
                let error = WireError::InvalidRequest(String::from("malformed Flight request"));
                // reason: peer closes immediately after reporting a framing error.
                async_write_framed(&mut stream, &error.encode(), ReplyKind::Error)
                    .await
                    .unwrap_or(());
                return;
            }
        };
        let Request::FlightExec(op) = request else {
            let error =
                WireError::InvalidRequest(String::from("Flight lane serves FlightExec only"));
            if async_write_framed(&mut stream, &error.encode(), ReplyKind::Error).await.is_err() {
                return;
            }
            continue;
        };
        if run_flight_lease(&op, &mut reader, &mut stream, flight).await.is_err() {
            return;
        }
    }
}

async fn run_flight_lease(
    op: &FlightExecRequest,
    reader: &mut FlightReader,
    stream: &mut tokio::net::UnixStream,
    flight: Option<&FlightAdmitter>,
) -> Result<(), FrameError> {
    let Some(admitter) = flight else {
        let error = WireError::EmptyPublication;
        return async_write_framed(stream, &error.encode(), ReplyKind::Error).await;
    };
    let mut admit = admitter(op.head);
    let admitted = tokio::select! {
        outcome = &mut admit => match outcome {
            Ok(admitted) => admitted,
            Err(error) => return async_write_framed(stream, &error.encode(), ReplyKind::Error).await,
        },
        signal = reader.read_cancel_or_eof(stream) => {
            drop(admit);
            return match signal {
                FlightSignal::Cancel => {
                    async_write_framed(stream, &WireError::FlightCancelled.encode(), ReplyKind::Error).await
                }
                FlightSignal::Closed => Err(FrameError::Closed),
            };
        }
    };

    let reply = FlightExecReply { head: admitted.head };
    async_write_framed(stream, &reply.encode(), ReplyKind::Reply).await?;
    async_send_descriptor(stream, admitted.worker.as_fd()).await?;
    drop(admitted.worker);

    let mut ending_fut = admitted.ending;
    let outcome = tokio::select! {
        outcome = &mut ending_fut => outcome,
        signal = reader.read_cancel_or_eof(stream) => {
            // Dropping `ending_fut` drops `workers::pool::Call::status`, cancelling the worker.
            drop(ending_fut);
            return match signal {
                FlightSignal::Cancel => {
                    async_write_framed(stream, &WireError::FlightCancelled.encode(), ReplyKind::Error).await
                }
                FlightSignal::Closed => Err(FrameError::Closed),
            };
        }
    };
    match outcome {
        Ok(ending) => async_write_framed(stream, &ending.encode(), ReplyKind::Reply).await,
        Err(error) => async_write_framed(stream, &error.encode(), ReplyKind::Error).await,
    }
}

/// Runs one read-gated store pass, releasing the gate before returning so socket writes never
/// hold a store read permit.
fn with_read_gate<T, F: FnOnce() -> Result<T, WireError>>(
    frames: &Frames<UnixStream>,
    reads: &ReadGate,
    work: F,
) -> Result<T, WireError> {
    frames.begin(reads);
    let result = work();
    frames.pass().end();
    result
}

struct Dispatcher<'call> {
    frames: &'call mut Frames<UnixStream>,
    services: &'call Services,
    charge: &'call mut Charge,
    generation: u64,
}

impl Dispatcher<'_> {
    fn store<Op: wire::Operation>(
        &mut self,
        op: &Op,
        work: fn(&Op, &Store) -> Result<Op::Reply, WireError>,
    ) -> Result<(), FrameError> {
        let store = &self.services.store;
        let reply = with_read_gate(self.frames, &self.services.reads, || work(op, store));
        boundary::reply_op(op, self.frames, reply.as_ref())
    }

    fn store_charged<Op: wire::Operation>(
        &mut self,
        op: &Op,
        work: fn(&Op, &Store, &mut Charge) -> Result<Op::Reply, WireError>,
    ) -> Result<(), FrameError> {
        let store = &self.services.store;
        let charge = &mut *self.charge;
        let reply = with_read_gate(self.frames, &self.services.reads, || work(op, store, charge));
        boundary::reply_op(op, self.frames, reply.as_ref())
    }

    fn charged<Op: wire::Operation + Copy>(
        &mut self,
        op: Op,
        work: fn(Op, &Services, &mut Charge) -> Result<Op::Reply, WireError>,
    ) -> Result<(), FrameError> {
        let reply = work(op, self.services, self.charge);
        boundary::reply_op(&op, self.frames, reply.as_ref())
    }

    fn ask_charged<Op: wire::Operation>(
        &mut self,
        op: &Op,
        work: fn(&Op, &Services, &mut Charge) -> Result<Op::Reply, WireError>,
    ) -> Result<(), FrameError> {
        let reply = work(op, self.services, self.charge);
        boundary::reply_op(op, self.frames, reply.as_ref())
    }

    fn pool<Op: wire::Operation + Copy>(
        &mut self,
        op: Op,
        work: fn(Op, &TransactionPool, &mut Charge) -> Result<Op::Reply, WireError>,
    ) -> Result<(), FrameError> {
        let reply = work(op, &self.services.pool, self.charge);
        boundary::reply_op(&op, self.frames, reply.as_ref())
    }

    fn pool_ref<Op: wire::Operation>(
        &mut self,
        op: &Op,
        work: fn(&Op, &TransactionPool, &mut Charge) -> Result<Op::Reply, WireError>,
    ) -> Result<(), FrameError> {
        let reply = work(op, &self.services.pool, self.charge);
        boundary::reply_op(op, self.frames, reply.as_ref())
    }

    fn state_form(&mut self, op: &wire::StateFormRequest) -> Result<(), FrameError> {
        match self.services.forms.resolve(&self.services.store, &op.code_hash) {
            Ok(file) => boundary::reply_op_with_fd(op, self.frames, Ok((&(), file.as_fd()))),
            Err(error) => boundary::reply_op_with_fd(op, self.frames, Err(&error)),
        }
    }

    fn pool_submit(&mut self, op: &PoolSubmitRequest) -> Result<(), FrameError> {
        let reply = handle_pool_submit(op, self.services, self.generation);
        boundary::reply_op(op, self.frames, reply.as_ref())
    }

    fn reject_flight(&mut self) -> Result<(), FrameError> {
        self.frames.reply(Err::<&(), _>(&WireError::InvalidRequest(String::from(
            "FlightExec must use the dedicated Flight lane",
        ))))
    }

    fn dispatch(mut self, request: Request) -> Result<(), FrameError> {
        if let Err(denied) = self.services.unsafe_gate.check(&request) {
            return self.frames.reply(Err::<&(), _>(&denied));
        }
        match request {
            Request::StateCode(op) => self.store_charged(&op, handle_state_code),
            Request::StateForm(op) => self.state_form(&op),
            Request::StateGet(op) => self.store_charged(&op, handle_state_get),
            Request::StateHash(op) => self.store(&op, handle_state_hash),
            Request::StatePage(op) => self.store_charged(&op, handle_state_page),
            Request::StateNode(op) => self.store_charged(&op, handle_state_node),
            Request::HaveState(op) => self.store(&op, handle_have_state),
            Request::BlockChanges(op) => self.store_charged(&op, handle_block_changes),
            Request::ChainEvents(op) => self.charged(op, handle_chain_events),
            Request::StorageChanges(op) => self.store_charged(&op, handle_storage_changes),
            Request::TransitionKeys(op) => self.store_charged(&op, handle_transition_keys),
            Request::Header(op) => self.store(&op, handle_header),
            Request::BlockNumbers(op) => self.store(&op, handle_block_numbers),
            Request::BlockHashes(op) => self.store(&op, handle_block_hashes),
            Request::BodyRaw(op) => self.store_charged(&op, handle_body_raw),
            Request::Justifications(op) => self.store(&op, handle_justifications),
            Request::TreeLinks(op) => self.store(&op, handle_tree_links),
            Request::AuxGet(op) => self.store_charged(&op, handle_aux_get),
            Request::EthLookup(op) => self.store(&op, handle_eth_lookup),
            Request::PoolSubmit(op) => self.pool_submit(&op),
            Request::PoolStatuses(op) => self.pool_ref(&op, handle_pool_statuses),
            Request::PoolReady(op) => self.pool(op, handle_pool_ready),
            Request::PoolSnapshot(op) => self.pool(op, handle_pool_snapshot),
            Request::PoolRemove(op) => self.ask_charged(&op, handle_pool_remove),
            Request::ServiceCall(op) => self.ask_charged(&op, handle_service_call),
            Request::MetricsGather(op) => self.charged(op, handle_metrics_gather),
            Request::FlightExec(_) => self.reject_flight(),
        }
    }
}

fn dispatch(
    request: Request,
    frames: &mut Frames<UnixStream>,
    services: &Services,
    charge: &mut Charge,
    generation: u64,
) -> Result<(), FrameError> {
    Dispatcher { frames, services, charge, generation }.dispatch(request)
}

fn unknown_block(hash: &H256) -> WireError {
    WireError::Blockchain(WireBlockchainError::UnknownBlock(format!(
        "Header was not found in the database: {hash:?}"
    )))
}

fn resolve_block_hash(store: &Store, block: &BlockId<Block>) -> Result<H256, WireError> {
    match *block {
        BlockId::Hash(hash) => Ok(hash),
        BlockId::Number(number) => {
            let Some(hash) = store.hash(number).map_err(map_blockchain_wire_error)? else {
                return Err(WireError::Blockchain(WireBlockchainError::UnknownBlock(format!(
                    "#{number}"
                ))));
            };
            Ok(hash)
        }
    }
}

fn open_state(store: &Store, hash: &H256) -> Result<shukuzo_store::BlockTrie, WireError> {
    store
        .state_at(*hash, TrieCacheContext::Untrusted)
        .map_err(|error| map_state_error(store, hash, error))
}

fn has_block_header(store: &Store, hash: &H256) -> bool {
    matches!(store.number(*hash), Ok(Some(_)))
}

fn map_state_error(store: &Store, hash: &H256, error: sp_blockchain::Error) -> WireError {
    if let sp_blockchain::Error::UnknownBlock(message) = error {
        if has_block_header(store, hash) {
            return WireError::StateDiscarded { hash: *hash };
        }
        return WireError::Blockchain(WireBlockchainError::UnknownBlock(message));
    }
    map_blockchain_wire_error(error)
}

fn map_store_error(error: StoreError) -> WireError {
    let error = error.reservation();
    if matches!(
        error,
        StoreError::InsufficientMemory
            | StoreError::InvalidValue(shukuzo_core::decode::DecodeError::InsufficientMemory {
                requested: _,
            })
    ) {
        return WireError::Limit;
    }
    map_blockchain_wire_error(sp_blockchain::Error::from(error))
}

fn map_memory_error(_error: MemoryError) -> WireError {
    WireError::Limit
}

fn map_blockchain_error(error: sp_blockchain::Error) -> WireBlockchainError {
    if let sp_blockchain::Error::Application(inner) = error {
        return WireBlockchainError::Application(format!("{inner}"));
    }
    if matches!(error, sp_blockchain::Error::InvalidState) {
        return WireBlockchainError::InvalidState;
    }
    if let sp_blockchain::Error::MissingHeader(message) = error {
        return WireBlockchainError::MissingHeader(message);
    }
    if let sp_blockchain::Error::UnknownBlock(message) = error {
        return WireBlockchainError::UnknownBlock(message);
    }
    if matches!(error, sp_blockchain::Error::RuntimeCode(_)) {
        return WireBlockchainError::MissingCode;
    }
    if let sp_blockchain::Error::VersionInvalid(message) = error {
        return WireBlockchainError::VersionInvalid(message);
    }
    WireBlockchainError::Backend(format!("{error}"))
}

fn map_blockchain_wire_error(error: sp_blockchain::Error) -> WireError {
    WireError::Blockchain(map_blockchain_error(error))
}

fn map_code_error(fault: StoreError) -> WireError {
    if matches!(fault, StoreError::MissingCodeEntry { block: _ }) {
        return WireError::Blockchain(WireBlockchainError::MissingCode);
    }
    if let StoreError::CallRuntime(error) = fault {
        return WireError::Blockchain(WireBlockchainError::VersionInvalid(format!("{error}")));
    }
    if let StoreError::Unpreparable(code) = fault {
        return WireError::Blockchain(WireBlockchainError::VersionInvalid(format!(
            "{}",
            shukuzo_executor::Failure::Unpreparable(code).sdk()
        )));
    }
    map_store_error(fault)
}

fn handle_state_code(
    op: &StateCodeRequest,
    store: &Store,
    charge: &mut Charge,
) -> Result<StateCodeReply, WireError> {
    let hash = resolve_block_hash(store, &op.block)?;
    let trie = open_state(store, &hash)?;
    let root = *trie.root();
    let selected = trie.execution_code(CallContext::Offchain).map_err(map_code_error)?;
    let code = selected.code();
    let code_hash = code.hash();
    charge.grow(code.version().encoded_size()).map_err(map_memory_error)?;
    let version = RecordedVersion(code.version().clone());
    drop(selected);
    drop(trie);
    Ok(StateCodeReply { root, code_hash, version })
}

fn handle_state_get(
    op: &StateGetRequest,
    store: &Store,
    charge: &mut Charge,
) -> Result<Option<Vec<u8>>, WireError> {
    let value = match &op.child {
        None => match store.value(&op.block, &op.key) {
            Ok(value) => value,
            Err(error) => {
                let known = has_block_header(store, &op.block);
                if known && !store.have_state_at(op.block, 0) {
                    return Err(WireError::StateDiscarded { hash: op.block });
                }
                if !known {
                    return Err(unknown_block(&op.block));
                }
                return Err(map_store_error(error));
            }
        },
        Some(child_key) => {
            let trie = open_state(store, &op.block)?;
            let child = ChildInfo::new_default_from_vec(child_key.clone());
            let value = trie.child_storage(&child, &op.key).map_err(map_store_error)?;
            drop(trie);
            value
        }
    };
    if let Some(bytes) = &value {
        charge.grow(bytes.len()).map_err(map_memory_error)?;
    }
    Ok(value)
}

fn handle_state_hash(op: &StateHashRequest, store: &Store) -> Result<Option<H256>, WireError> {
    let trie = open_state(store, &op.block)?;
    let hash = match &op.child {
        None => trie.storage_hash(&op.key).map_err(map_store_error)?,
        Some(child_key) => {
            let child = ChildInfo::new_default_from_vec(child_key.clone());
            trie.child_storage_hash(&child, &op.key).map_err(map_store_error)?
        }
    };
    drop(trie);
    Ok(hash)
}

fn handle_state_page(
    op: &StatePageRequest,
    store: &Store,
    charge: &mut Charge,
) -> Result<StatePageReply, WireError> {
    let limit =
        usize::try_from(op.max_bytes).unwrap_or(MAX_PAGE_PAYLOAD_BYTES).min(MAX_PAGE_PAYLOAD_BYTES);
    let max_entries = op.max_entries.map(|count| usize::try_from(count).unwrap_or(usize::MAX));
    let trie = open_state(store, &op.block)?;
    let child = op.child.as_ref().map(|bytes| ChildInfo::new_default_from_vec(bytes.clone()));
    let mut args = IterArgs::default();
    args.prefix = if op.prefix.is_empty() { None } else { Some(op.prefix.as_slice()) };
    args.start_at = op.start.as_deref();
    args.start_at_exclusive = op.start_exclusive;
    args.child_info = child;
    let mut iter = trie.raw_iter(args).map_err(map_store_error)?;
    let mut entries = Vec::new();
    let mut used: usize = 0;
    let mut has_more = false;
    // Bound: stops when the iterator ends or the next entry would exceed `max_entries` or `limit`.
    loop {
        let next = if op.values {
            match iter.next_pair(&trie) {
                Some(Ok((key, value))) => Some((key, Some(value))),
                Some(Err(error)) => return Err(map_store_error(error)),
                None => None,
            }
        } else {
            match iter.next_key(&trie) {
                Some(Ok(key)) => Some((key, None)),
                Some(Err(error)) => return Err(map_store_error(error)),
                None => None,
            }
        };
        let Some((key, value)) = next else { break };
        if max_entries.is_some_and(|cap| entries.len() >= cap) {
            has_more = true;
            break;
        }
        let encoded_len = (&key, &value).encoded_size();
        if !entries.is_empty() && used.saturating_add(encoded_len) > limit {
            has_more = true;
            break;
        }
        let mem_bytes = size_of::<(Vec<u8>, Option<Vec<u8>>)>()
            + key.len()
            + value.as_ref().map(Vec::len).unwrap_or(0);
        charge.grow(mem_bytes).map_err(map_memory_error)?;
        entries.push((key, value));
        used = used.saturating_add(encoded_len);
    }
    drop(iter);
    drop(trie);
    Ok(StatePageReply { entries, has_more })
}

fn handle_state_node(
    op: &StateNodeRequest,
    store: &Store,
    charge: &mut Charge,
) -> Result<Option<Vec<u8>>, WireError> {
    let (bytes, odd) = &op.prefix;
    if odd.is_some_and(|byte| byte & 15 != 0) {
        return Err(WireError::InvalidRequest(String::from("invalid trie prefix nibble")));
    }
    let trie = open_state(store, &op.block)?;
    let storage = trie.as_trie_backend().backend_storage();
    let node = storage
        .get(&op.node_hash, (bytes.as_slice(), *odd))
        .map_err(|message| WireError::Blockchain(WireBlockchainError::Backend(message)))?;
    drop(trie);
    if let Some(raw) = &node {
        charge.grow(raw.len()).map_err(map_memory_error)?;
    }
    Ok(node)
}

fn handle_have_state(op: &HaveStateRequest, store: &Store) -> Result<StateAvailability, WireError> {
    let Some(header) = store.header(op.block).map_err(map_blockchain_wire_error)? else {
        return Ok(StateAvailability::Missing);
    };
    if store.have_state_at(op.block, header.number) {
        Ok(StateAvailability::Available(header.state_root))
    } else {
        Ok(StateAvailability::Discarded)
    }
}

fn append_block_change(
    top: &mut Vec<(Vec<u8>, Option<Vec<u8>>)>,
    children: &mut wire::ChildChanges,
    child: Option<&[u8]>,
    key: &[u8],
    value: Option<&[u8]>,
) {
    let entry = (Vec::from(key), value.map(Vec::from));
    match child {
        None => top.push(entry),
        Some(child_key) => {
            if let Some((_, entries)) =
                children.last_mut().filter(|(existing, _)| existing.as_slice() == child_key)
            {
                entries.push(entry);
            } else {
                children.push((Vec::from(child_key), vec![entry]));
            }
        }
    }
}

fn handle_block_changes(
    op: &BlockChangesRequest,
    store: &Store,
    charge: &mut Charge,
) -> Result<BlockChangesReply, WireError> {
    let (child, after) = match &op.cursor {
        None => (None, None),
        Some(BlockChangesCursor::Top(after)) => (None, Some(after.as_slice())),
        Some(BlockChangesCursor::Child { child, after }) => {
            (Some(child.as_slice()), after.as_deref())
        }
    };
    let mut top = Vec::new();
    let mut children = Vec::new();
    match store
        .block_changes(
            &op.block,
            child,
            after,
            MAX_PAGE_PAYLOAD_BYTES,
            charge,
            &mut |child_key, key, value| {
                append_block_change(&mut top, &mut children, child_key, key, value);
            },
        )
        .map_err(map_store_error)?
    {
        Some(has_more) => {
            let next = if has_more {
                if let Some((child_key, entries)) = children.last() {
                    let last_key = entries.last().map(|(key, _)| key.clone());
                    Some(BlockChangesCursor::Child { child: child_key.clone(), after: last_key })
                } else {
                    top.last().map(|(key, _)| BlockChangesCursor::Top(key.clone()))
                }
            } else {
                None
            };
            Ok(BlockChangesReply { top, children, next })
        }
        None => {
            if store.number(op.block).map_err(map_blockchain_wire_error)?.is_some() {
                Err(WireError::StateDiscarded { hash: op.block })
            } else {
                Err(unknown_block(&op.block))
            }
        }
    }
}

fn handle_chain_events(
    op: ChainEventsRequest,
    services: &Services,
    charge: &mut Charge,
) -> Result<ChainEventsReply, WireError> {
    services.chain_events.poll(op.since_chain_seq, charge).map_err(map_memory_error)
}

fn handle_storage_changes(
    op: &StorageChangesRequest,
    store: &Store,
    charge: &mut Charge,
) -> Result<Option<StorageChangesReply>, WireError> {
    let Some(to_num) = store.number(op.to).map_err(map_blockchain_wire_error)? else {
        return Err(unknown_block(&op.to));
    };
    let start_after = op.cursor.unwrap_or(op.after_number);
    let Some(start) = start_after.checked_add(1) else {
        return Ok(Some(StorageChangesReply { entries: Vec::new(), has_more: false }));
    };
    if start > to_num {
        return Ok(Some(StorageChangesReply { entries: Vec::new(), has_more: false }));
    }
    let child = op.child.as_ref().map(|raw| ChildInfo::new_default_from_vec(raw.clone()));
    let state = open_state(store, &op.to)?;
    let versions = match state
        .storage_changes(child.as_ref(), &op.key, start..=to_num, || false)
        .map_err(map_store_error)?
    {
        ControlFlow::Continue(Some(versions)) => versions,
        ControlFlow::Continue(None) => {
            drop(state);
            return Ok(Some(StorageChangesReply { entries: Vec::new(), has_more: false }));
        }
        ControlFlow::Break(_) => {
            drop(state);
            return Ok(None);
        }
    };
    let mut entries = Vec::new();
    let mut used: usize = 0;
    let mut has_more = false;
    for version in versions {
        let (number, value) = version.map_err(map_store_error)?;
        let encoded_len = (number, &value).encoded_size();
        if !entries.is_empty() && used.saturating_add(encoded_len) > MAX_PAGE_PAYLOAD_BYTES {
            has_more = true;
            break;
        }
        let mem_bytes =
            size_of::<(u32, Option<Vec<u8>>)>() + value.as_ref().map(Vec::len).unwrap_or(0);
        charge.grow(mem_bytes).map_err(map_memory_error)?;
        entries.push((number, value));
        used = used.saturating_add(encoded_len);
    }
    drop(state);
    Ok(Some(StorageChangesReply { entries, has_more }))
}

fn handle_transition_keys(
    op: &TransitionKeysRequest,
    store: &Store,
    charge: &mut Charge,
) -> Result<Option<TransitionKeysReply>, WireError> {
    let from_state = open_state(store, &op.from)?;
    let to_state = open_state(store, &op.to)?;
    let candidates = match to_state
        .transition_keys(&from_state, op.ancestor, &|| false)
        .map_err(map_store_error)?
    {
        ControlFlow::Continue(Some(candidates)) => candidates,
        ControlFlow::Continue(None) | ControlFlow::Break(()) => {
            drop(to_state);
            drop(from_state);
            return Ok(None);
        }
    };
    let child = op.child.as_ref().map(|raw| ChildInfo::new_default_from_vec(raw.clone()));
    let mut keys = Vec::new();
    let mut used: usize = 0;
    let mut has_more = false;
    let mut after = op.cursor.clone();
    // Bound: stops when no candidate key remains or adding the next key would exceed the page cap.
    while let ControlFlow::Continue(Some(next)) = candidates
        .next(child.as_ref(), &op.prefix, after.as_deref(), &|| false)
        .map_err(map_store_error)?
    {
        let encoded_len = next.encoded_size();
        if !keys.is_empty() && used.saturating_add(encoded_len) > MAX_PAGE_PAYLOAD_BYTES {
            has_more = true;
            break;
        }
        charge.grow(size_of::<Vec<u8>>() + next.len()).map_err(map_memory_error)?;
        after = Some(next.clone());
        keys.push(next);
        used = used.saturating_add(encoded_len);
    }
    drop(candidates);
    drop(to_state);
    drop(from_state);
    Ok(Some(TransitionKeysReply { keys, has_more }))
}

fn handle_header(op: &HeaderRequest, store: &Store) -> Result<Option<Header>, WireError> {
    match op.block {
        BlockId::Hash(hash) => store.header(hash).map_err(map_blockchain_wire_error),
        BlockId::Number(number) => {
            let Some(hash) = store.hash(number).map_err(map_blockchain_wire_error)? else {
                return Ok(None);
            };
            store.header(hash).map_err(map_blockchain_wire_error)
        }
    }
}

fn handle_block_numbers(
    op: &BlockNumbersRequest,
    store: &Store,
) -> Result<Vec<Option<u32>>, WireError> {
    if op.hashes.len() > boundary::PAGE {
        return Err(WireError::InvalidRequest(format!(
            "block number batch {} exceeds limit {}",
            op.hashes.len(),
            boundary::PAGE
        )));
    }
    let mut numbers = Vec::with_capacity(op.hashes.len());
    for &hash in &op.hashes {
        numbers.push(store.number(hash).map_err(map_blockchain_wire_error)?);
    }
    Ok(numbers)
}

fn handle_block_hashes(
    op: &BlockHashesRequest,
    store: &Store,
) -> Result<Vec<Option<H256>>, WireError> {
    if op.numbers.len() > boundary::PAGE {
        return Err(WireError::InvalidRequest(format!(
            "block hash batch {} exceeds limit {}",
            op.numbers.len(),
            boundary::PAGE
        )));
    }
    let mut hashes = Vec::with_capacity(op.numbers.len());
    for &number in &op.numbers {
        hashes.push(store.hash(number).map_err(map_blockchain_wire_error)?);
    }
    Ok(hashes)
}

fn handle_body_raw(
    op: &BodyRawRequest,
    store: &Store,
    charge: &mut Charge,
) -> Result<Option<Vec<Vec<u8>>>, WireError> {
    let Some(body) = store.body(op.block).map_err(map_blockchain_wire_error)? else {
        return Ok(None);
    };
    let mut encoded = Vec::with_capacity(body.len());
    for extrinsic in body {
        let size = extrinsic.encoded_size();
        charge.grow(size_of::<Vec<u8>>() + size).map_err(map_memory_error)?;
        let mut bytes = Vec::with_capacity(size);
        extrinsic.encode_to(&mut bytes);
        encoded.push(bytes);
    }
    Ok(Some(encoded))
}

fn handle_justifications(
    op: &JustificationsRequest,
    store: &Store,
) -> Result<Option<sp_runtime::Justifications>, WireError> {
    store.justifications(op.block).map_err(map_blockchain_wire_error)
}

fn handle_tree_links(op: &TreeLinksRequest, store: &Store) -> Result<Vec<H256>, WireError> {
    match op.parent {
        None => store.leaves().map_err(map_blockchain_wire_error),
        Some(parent) => store.children(parent).map_err(map_blockchain_wire_error),
    }
}

fn handle_aux_get(
    op: &AuxGetRequest,
    store: &Store,
    charge: &mut Charge,
) -> Result<Option<Vec<u8>>, WireError> {
    let value =
        sc_client_api::AuxStore::get_aux(store, &op.key).map_err(map_blockchain_wire_error)?;
    if let Some(bytes) = &value {
        charge.grow(bytes.len()).map_err(map_memory_error)?;
    }
    Ok(value)
}

fn handle_eth_lookup(op: &EthLookupRequest, store: &Store) -> Result<ethereum::Lookup, WireError> {
    ethereum::lookup(store, op.target, &op.hash, op.scope).map_err(map_store_error)
}

fn handle_pool_submit(
    op: &PoolSubmitRequest,
    services: &Services,
    generation: u64,
) -> Result<PoolSubmitReply, WireError> {
    let extrinsic = OpaqueExtrinsic::from_bytes(&op.extrinsic)
        .map_err(|error| WireError::InvalidRequest(format!("malformed extrinsic: {error}")))?;
    let fallback_hash = BlakeTwo256::hash(&op.extrinsic);
    let source = TransactionSource::from(op.source);
    let watch = if op.watch { WatchMode::Watched { generation } } else { WatchMode::Unwatched };
    services
        .runtime
        .block_on(services.pool.submit_boundary(&op.at, source, extrinsic, watch))
        .map_err(|error| map_sdk_pool_error(*error, &fallback_hash))
}

fn map_sdk_pool_error(error: SdkError, fallback_hash: &H256) -> WireError {
    match error.into_pool_error() {
        Ok(pool_error) => WireError::Pool(map_pool_error(pool_error, fallback_hash)),
        Err(other) => WireError::Internal(format!("{other}")),
    }
}

fn map_pool_error(
    error: sc_transaction_pool_api::error::Error,
    fallback_hash: &H256,
) -> WirePoolError {
    match error {
        sc_transaction_pool_api::error::Error::UnknownTransaction(unknown) => {
            WirePoolError::UnknownTransaction(unknown)
        }
        sc_transaction_pool_api::error::Error::InvalidTransaction(invalid) => {
            WirePoolError::InvalidTransaction(invalid)
        }
        sc_transaction_pool_api::error::Error::InvalidBlockId(message) => {
            WirePoolError::InvalidBlockId(message)
        }
        sc_transaction_pool_api::error::Error::TooLowPriority { old, new } => {
            WirePoolError::TooLowPriority { old, new }
        }
        sc_transaction_pool_api::error::Error::CycleDetected => WirePoolError::CycleDetected,
        sc_transaction_pool_api::error::Error::ImmediatelyDropped => {
            WirePoolError::ImmediatelyDropped
        }
        sc_transaction_pool_api::error::Error::Unactionable => WirePoolError::Unactionable,
        sc_transaction_pool_api::error::Error::NoTagsProvided => WirePoolError::NoTagsProvided,
        sc_transaction_pool_api::error::Error::TemporarilyBanned => {
            WirePoolError::TemporarilyBanned
        }
        sc_transaction_pool_api::error::Error::AlreadyImported(boxed) => {
            let hash = boxed.downcast::<H256>().map(|hash| *hash).unwrap_or(*fallback_hash);
            WirePoolError::AlreadyImported(hash)
        }
        sc_transaction_pool_api::error::Error::RejectedFutureTransaction => {
            WirePoolError::RejectedFutureTransaction
        }
    }
}

fn handle_pool_statuses(
    op: &PoolStatusesRequest,
    pool: &TransactionPool,
    charge: &mut Charge,
) -> Result<PoolStatusesReply, WireError> {
    if op.watches.len() > boundary::DEFAULT_POOL_COUNT {
        return Err(WireError::InvalidRequest(format!(
            "pool status watch batch {} exceeds limit {}",
            op.watches.len(),
            boundary::DEFAULT_POOL_COUNT
        )));
    }
    pool.poll_statuses(&op.watches, charge).map_err(map_memory_error)
}

fn handle_pool_ready(
    op: PoolReadyRequest,
    pool: &TransactionPool,
    charge: &mut Charge,
) -> Result<PoolReadyReply, WireError> {
    pool.poll_ready(op.since_seq, charge).map_err(map_memory_error)
}

fn handle_pool_snapshot(
    _op: PoolSnapshotRequest,
    pool: &TransactionPool,
    charge: &mut Charge,
) -> Result<PoolSnapshotReply, WireError> {
    pool.snapshot_reply(charge).map_err(map_memory_error)
}

fn handle_pool_remove(
    op: &PoolRemoveRequest,
    services: &Services,
    charge: &mut Charge,
) -> Result<Vec<PooledTransaction>, WireError> {
    if op.reports.len() > boundary::DEFAULT_POOL_COUNT {
        return Err(WireError::InvalidRequest(format!(
            "pool removal batch {} exceeds limit {}",
            op.reports.len(),
            boundary::DEFAULT_POOL_COUNT
        )));
    }
    let removed = services
        .runtime
        .block_on(services.pool.remove_invalid(op.at.as_ref(), &op.reports))
        .map_err(|_stopped| WireError::Internal(String::from("transaction pool stopped")))?;
    let mut output = Vec::with_capacity(removed.len());
    for transaction in removed {
        output
            .push(crate::pool::pooled_transaction(&transaction, charge).map_err(map_memory_error)?);
    }
    Ok(output)
}

pub(crate) fn invoke_service_call(
    op: &ServiceCallRequest,
    methods: &Methods,
    unsafe_gate: UnsafeGate,
    runtime: &Handle,
    charge: &mut Charge,
) -> Result<ServiceCallReply, WireError> {
    let Some(callback) = methods.method(&op.method) else {
        return Ok(ServiceCallReply::Error {
            code: ErrorCode::MethodNotFound.code(),
            message: String::from(ErrorCode::MethodNotFound.message()),
            data: None,
        });
    };
    let effective = if op.deny_unsafe || matches!(unsafe_gate, UnsafeGate::Deny) {
        DenyUnsafe::Yes
    } else {
        DenyUnsafe::No
    };
    let mut ext = Extensions::new();
    let _ = ext.insert(effective);
    let max_response =
        usize::try_from(op.max_response).unwrap_or(usize::MAX).min(boundary::CALL_BYTES);
    let params = Params::new(op.params.as_deref());
    let response = match callback {
        MethodCallback::Sync(sync_cb) => sync_cb(Id::Number(0), params, max_response, ext),
        MethodCallback::Async(async_cb) => {
            let owned = params.into_owned();
            runtime.block_on(async_cb(Id::Number(0), owned, ConnectionId(0), max_response, ext))
        }
        MethodCallback::Subscription(_) | MethodCallback::Unsubscription(_) => {
            return Err(WireError::Internal(String::from(
                "subscriptions are not served on N's service table",
            )));
        }
    };
    let is_success = response.is_success();
    let (raw, notify) = response.into_parts();
    if let Some(notifier) = notify {
        notifier.notify(is_success);
    }
    charge.grow(raw.len()).map_err(map_memory_error)?;
    let parsed: jsonrpsee::types::Response<'_, &serde_json::value::RawValue> =
        serde_json::from_str(&raw)
            .map_err(|error| WireError::Internal(format!("decode service reply: {error}")))?;
    match parsed.payload {
        ResponsePayload::Success(result) => {
            Ok(ServiceCallReply::Result(String::from(result.get())))
        }
        ResponsePayload::Error(error) => Ok(ServiceCallReply::Error {
            code: error.code(),
            message: String::from(error.message()),
            data: error.data().map(|raw_data| String::from(raw_data.get())),
        }),
    }
}

fn handle_service_call(
    op: &ServiceCallRequest,
    services: &Services,
    charge: &mut Charge,
) -> Result<ServiceCallReply, WireError> {
    invoke_service_call(op, &services.methods, services.unsafe_gate, &services.runtime, charge)
}

fn handle_metrics_gather(
    _op: MetricsGatherRequest,
    services: &Services,
    charge: &mut Charge,
) -> Result<Vec<u8>, WireError> {
    let Some(registry) = services.registry.as_ref() else {
        return Err(WireError::Internal(String::from("prometheus metrics registry disabled")));
    };
    let mut bytes = Vec::new();
    TextEncoder::new()
        .encode(&registry.gather(), &mut bytes)
        .map_err(|error| WireError::Internal(format!("encode prometheus metrics: {error}")))?;
    charge.grow(bytes.len()).map_err(map_memory_error)?;
    Ok(bytes)
}

/// Returns a `ReadGate` sized to `cores` concurrent store read passes.
pub(crate) fn read_gate(cores: NonZeroUsize) -> ReadGate {
    ReadGate::new(cores)
}

#[cfg(test)]
mod tests {
    use core::num::NonZeroUsize;
    use core::time::Duration;
    use std::collections::HashMap;
    use std::io::{Read as _, Write as _};
    use std::os::fd::OwnedFd;
    use std::os::unix::net::UnixStream;
    use std::sync::Arc;

    use futures::{StreamExt as _, channel};
    use jsonrpsee::types::{ErrorObjectOwned, error};
    use parity_scale_codec::Encode as _;
    use sc_client_api::backend::{
        Backend as _, BlockImportOperation as _, NewBlockState, TrieCacheContext,
    };
    use sc_consensus::ImportedAux;
    use sc_consensus_manual_seal::{CreatedBlock, EngineCommand};
    use sc_rpc::system::{self, NodeRole, PeerInfo, SyncState};
    use sc_transaction_pool_api::TransactionPool as _;
    use shukuzo_core::block::Block;
    use shukuzo_core::memory::Budget;
    use shukuzo_store::ethereum::{Scope, Target};
    use shukuzo_store::{Store, StoreError};
    use shukuzo_test_support::generated::development;
    use shukuzo_test_support::{history, runtime};
    use sp_core::{H256, Pair as _, sr25519};
    use sp_keystore::testing::MemoryKeystore;
    use sp_runtime::generic::BlockId;
    use sp_runtime::traits::Hash as _;
    use sp_runtime::transaction_validity::{
        TransactionSource, TransactionValidity, ValidTransaction,
    };
    use sp_state_machine::Backend as _;
    use sp_storage::{ChildInfo, StateVersion};
    use substrate_prometheus_endpoint::{Counter, Registry, U64};
    use tokio::sync::watch;

    use crate::boundary::server::{
        AdmittedFlight, ChainEventLog, FlightAdmitter, FormTracker, Server, ServiceMethods,
        Services, append_block_change, build_service_methods, read_gate, unsafe_ceiling,
    };
    use crate::boundary::wire::{
        self, AuxGetRequest, BlockChangesCursor, BlockChangesRequest, BlockHashesRequest,
        BlockImportRecord, BlockNumbersRequest, BodyRawRequest, ChainEventKind, ChainEventsRequest,
        EthLookupRequest, FlightEnding, FlightExecRequest, FlightExit, HaveStateRequest,
        HeaderRequest, InvalidityKind, JustificationsRequest, MetricsGatherRequest,
        PoolReadyRequest, PoolRemoveRequest, PoolSnapshotRequest, PoolStatusesRequest,
        PoolSubmitRequest, ServiceCallReply, ServiceCallRequest, StateAvailability,
        StateCodeRequest, StateFormRequest, StateGetRequest, StateHashRequest, StateNodeRequest,
        StatePageRequest, StorageChangesRequest, TransitionKeysRequest, TreeLinksRequest, TxStatus,
        TxStatusOutcome, WireBlockOrigin, WireError, WireRefusal, WireTransactionSource,
    };
    use crate::boundary::{
        self, BoundaryClient, BoundaryError, BoundaryPool, LaneCounts, OnFatal, UnsafeGate,
    };
    use crate::pool::TransactionPool;
    use crate::pool::validation::tests::Node;
    use crate::service;
    use crate::service::consensus::ConsensusMode;

    struct TestNode {
        partial: service::Service,
        directory: shukuzo_test_utils::directory::Scratch,
    }

    impl TestNode {
        fn new() -> Self {
            let directory = shukuzo_test_utils::directory::scratch();
            let document = development::document();
            let path = directory.path().join("chain.json");
            std::fs::write(&path, &document).unwrap();
            let args = [
                "--chain",
                path.to_str().unwrap(),
                "--base-path",
                directory.path().to_str().unwrap(),
                "--no-prometheus",
            ];
            let (_, mut config) = crate::tests::configured(&document, &args);
            config.network.sync_mode = sc_network::config::SyncMode::Full;
            let (chain, genesis) = service::chain(
                &config,
                shukuzo_store::chain::input::Input::parse(&document).unwrap(),
                Some(&config.data_path.join("executor")),
                core::num::NonZeroU32::new(32),
                None,
            )
            .unwrap();
            let (store, _) = service::open(
                &config,
                chain,
                shukuzo_store::pruning::Request::default(),
                service::resources(
                    shukuzo_store::sync::testing::observed,
                    shukuzo_store::SeedableRandomState::fixed(),
                ),
                &shukuzo_store::testing::RANDOMNESS,
            )
            .unwrap();
            let partial = service::new_partial(&config, store, genesis).unwrap();
            Self { partial, directory }
        }

        fn store(&self) -> Arc<Store> {
            Arc::clone(&self.partial.parts.backend)
        }

        fn pool(&self) -> Arc<TransactionPool> {
            Arc::clone(&self.partial.parts.transaction_pool)
        }

        fn install_valid_runtime(&self) -> H256 {
            let valid: TransactionValidity = validity(10, &[], &[1]);
            let code = runtime::module(&[
                (
                    "Core_version",
                    runtime::version(
                        "development",
                        4,
                        1,
                        &[("Core", 5), ("Metadata", 1), ("TaggedTransactionQueue", 3)],
                    )
                    .encode(),
                ),
                ("Metadata_metadata", runtime::empty_metadata().encode().encode()),
                ("TaggedTransactionQueue_validate_transaction", valid.encode()),
            ]);
            let store = &self.partial.parts.backend;
            let genesis = store.chain().genesis().hash();
            let parent = sc_client_api::HeaderBackend::header(&**store, genesis).unwrap().unwrap();
            let top = vec![(Vec::from(sp_storage::well_known_keys::CODE), Some(code))];
            let mut op = store.begin_operation().unwrap();
            store.begin_state_operation(&mut op, genesis).unwrap();
            let state = store.state_at(genesis, TrieCacheContext::Untrusted).unwrap();
            let (root, db_tx) = state.storage_root(
                top.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                StateVersion::V1,
            );
            drop(state);
            let header = history::child(&parent, root);
            let hash = header.hash();
            op.update_db_storage(db_tx).unwrap();
            op.update_storage(top, Vec::new()).unwrap();
            op.set_block_data(header, Some(Vec::new()), None, None, NewBlockState::Best).unwrap();
            store.commit_operation(op).unwrap();
            hash
        }

        async fn shutdown(self) {
            let Self { partial, directory } = self;
            let closing = partial.parts.backend.closed();
            drop(partial);
            shukuzo_test_support::service::closed(move |timeout| closing.wait(timeout)).await;
            drop(directory);
        }
    }

    #[cfg(target_os = "linux")]
    struct SharedPageProbe {
        writer: Arc<shukuzo_workers::shared_page::SharedPageWriter>,
        reader: Arc<shukuzo_workers::shared_page::SharedPageReader>,
    }

    #[cfg(target_os = "linux")]
    impl SharedPageProbe {
        fn new(genesis: &[u8; 32], flags: u32) -> Self {
            let initial = shukuzo_workers::shared_page::Snapshot::initial(genesis, flags);
            let writer = Arc::new(
                shukuzo_workers::shared_page::SharedPageWriter::try_new(&initial).unwrap(),
            );
            let reader = Arc::new(writer.reader().unwrap());
            Self { writer, reader }
        }

        fn writer(&self) -> Option<Arc<shukuzo_workers::shared_page::SharedPageWriter>> {
            Some(Arc::clone(&self.writer))
        }

        fn snapshot(&self) -> shukuzo_workers::shared_page::Snapshot {
            self.reader.snapshot()
        }

        fn reader(&self) -> Arc<shukuzo_workers::shared_page::SharedPageReader> {
            Arc::clone(&self.reader)
        }
    }

    #[cfg(not(target_os = "linux"))]
    struct SharedPageProbe {
        reader: Arc<shukuzo_workers::shared_page::SharedPageReader>,
    }

    #[cfg(not(target_os = "linux"))]
    impl SharedPageProbe {
        fn new(genesis: &[u8; 32], flags: u32) -> Self {
            let initial = shukuzo_workers::shared_page::Snapshot::initial(genesis, flags);
            Self {
                reader: Arc::new(shukuzo_workers::shared_page::SharedPageReader::from_snapshot(
                    &initial,
                )),
            }
        }

        fn writer(&self) -> Option<Arc<shukuzo_workers::shared_page::SharedPageWriter>> {
            None
        }

        fn snapshot(&self) -> shukuzo_workers::shared_page::Snapshot {
            self.reader.snapshot()
        }

        fn reader(&self) -> Arc<shukuzo_workers::shared_page::SharedPageReader> {
            Arc::clone(&self.reader)
        }
    }

    fn validity(priority: u64, requires: &[u8], provides: &[u8]) -> TransactionValidity {
        Ok(ValidTransaction {
            priority,
            requires: requires.iter().map(|tag| vec![*tag]).collect(),
            provides: provides.iter().map(|tag| vec![*tag]).collect(),
            longevity: 64,
            propagate: true,
        })
    }

    fn assert_denied<T: core::fmt::Debug>(result: Result<T, BoundaryError>) {
        assert!(
            matches!(result, Err(BoundaryError::Remote(WireError::UnsafeDenied))),
            "expected WireError::UnsafeDenied, got {result:?}"
        );
    }

    fn noop_fatal() -> OnFatal {
        Arc::new(|_error| {})
    }

    fn connect(services: &Arc<Services>, counts: LaneCounts) -> (BoundaryClient, Server) {
        let mut fast_clients = Vec::with_capacity(counts.fast.get());
        let mut fast_servers = Vec::with_capacity(counts.fast.get());
        for _ in 0..counts.fast.get() {
            let (client, server) = UnixStream::pair().unwrap();
            fast_clients.push(client);
            fast_servers.push(server);
        }
        let mut control_clients = Vec::with_capacity(counts.control.get());
        let mut control_servers = Vec::with_capacity(counts.control.get());
        for _ in 0..counts.control.get() {
            let (client, server) = UnixStream::pair().unwrap();
            control_clients.push(client);
            control_servers.push(server);
        }
        let mut flight_clients = Vec::with_capacity(counts.flight);
        let mut flight_servers = Vec::with_capacity(counts.flight);
        for _ in 0..counts.flight {
            let (client, server) = UnixStream::pair().unwrap();
            flight_clients.push(client);
            flight_servers.push(server);
        }
        let pool =
            BoundaryPool::try_new(fast_clients, control_clients, flight_clients, noop_fatal())
                .unwrap();
        let server = Server::spawn_lanes(fast_servers, control_servers, flight_servers, services);
        (BoundaryClient::new(Arc::new(pool)), server)
    }

    fn test_counts(flight: usize) -> LaneCounts {
        LaneCounts::from_cpus(NonZeroUsize::new(2).unwrap(), flight)
    }

    #[clippy::has_significant_drop]
    struct WithdrawGuard(Arc<parking_lot::Mutex<bool>>);

    impl Drop for WithdrawGuard {
        fn drop(&mut self) {
            *self.0.lock() = true;
        }
    }

    fn base_services(node: &TestNode, unsafe_gate: UnsafeGate) -> Services {
        let store = node.store();
        let pool = node.pool();
        let (status_tx, status) = watch::channel(None);
        drop(status_tx);
        let (_consensus_tx, consensus) = watch::channel(Arc::new(ConsensusMode::Aura));
        let methods = Arc::new(
            build_service_methods(ServiceMethods {
                client: Arc::clone(&node.partial.parts.client),
                store: Arc::clone(&store),
                pool: Arc::clone(&pool),
                keystore: Arc::new(MemoryKeystore::new()),
                pq_keys: None,
                system_rpc_tx: None,
                status,
                consensus,
                manual_seal: None,
                spawner: Arc::new(node.partial.task_manager.spawn_handle()),
            })
            .unwrap(),
        );
        Services {
            store,
            pool,
            chain_events: Arc::new(ChainEventLog::default()),
            forms: Arc::new(FormTracker::new(None)),
            unsafe_gate,
            reads: read_gate(NonZeroUsize::new(2).unwrap()),
            runtime: tokio::runtime::Handle::current(),
            methods,
            registry: None,
            flight: None,
        }
    }

    fn service_call(
        client: &BoundaryClient,
        method: &str,
        params: Option<&str>,
        deny_unsafe: bool,
    ) -> ServiceCallReply {
        client
            .call(ServiceCallRequest {
                method: String::from(method),
                params: params.map(String::from),
                deny_unsafe,
                max_response: u32::try_from(boundary::CALL_BYTES).unwrap(),
            })
            .unwrap()
    }

    #[tokio::test]
    async fn unsafe_ceiling_follows_stock_listener_policy() {
        let document = development::document();
        let (_, safe_config) = crate::tests::configured(&document, &["--rpc-methods=safe"]);
        assert_eq!(unsafe_ceiling(&safe_config.rpc), UnsafeGate::Deny);

        let (_, unsafe_config) = crate::tests::configured(&document, &["--rpc-methods=unsafe"]);
        assert_eq!(unsafe_ceiling(&unsafe_config.rpc), UnsafeGate::Allow);

        let (_, external_auto) = crate::tests::configured(&document, &["--rpc-external"]);
        assert_eq!(unsafe_ceiling(&external_auto.rpc), UnsafeGate::Deny);

        let (_, external_unsafe) =
            crate::tests::configured(&document, &["--rpc-external", "--rpc-methods=unsafe"]);
        assert_eq!(unsafe_ceiling(&external_unsafe.rpc), UnsafeGate::Allow);

        let (_, local_auto) = crate::tests::configured(&document, &["--rpc-methods=auto"]);
        assert_eq!(unsafe_ceiling(&local_auto.rpc), UnsafeGate::Allow);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn safe_gate_denies_unsafe_ops_and_permits_safe_pool_remove_and_manual_seal() {
        let node = TestNode::new();
        let store = node.store();
        let pool = node.pool();
        let (system_tx, _system_rx) =
            sc_utils::mpsc::tracing_unbounded::<system::Request<Block>>("test-safe-gate", 16);
        let (status_tx, status) = watch::channel(None);
        drop(status_tx);
        let (_consensus_tx, consensus) = watch::channel(Arc::new(ConsensusMode::Aura));
        let pq_keys = service::keystore::Keys::in_memory();
        let keystore: sp_keystore::KeystorePtr = Arc::<service::keystore::Keys>::clone(&pq_keys);
        let methods = Arc::new(
            build_service_methods(ServiceMethods {
                client: Arc::clone(&node.partial.parts.client),
                store: Arc::clone(&store),
                pool: Arc::clone(&pool),
                keystore,
                pq_keys: Some(pq_keys),
                system_rpc_tx: Some(system_tx),
                status,
                consensus,
                manual_seal: None,
                spawner: Arc::new(node.partial.task_manager.spawn_handle()),
            })
            .unwrap(),
        );
        let services = Arc::new(Services {
            store,
            pool,
            chain_events: Arc::new(ChainEventLog::default()),
            forms: Arc::new(FormTracker::new(None)),
            unsafe_gate: UnsafeGate::Deny,
            reads: read_gate(NonZeroUsize::new(2).unwrap()),
            runtime: tokio::runtime::Handle::current(),
            methods,
            registry: None,
            flight: None,
        });
        let genesis = services.store.chain().genesis().hash();
        let (client, server) = connect(&services, test_counts(0));
        drop(services);

        let unsafe_err = ErrorObjectOwned::from(sc_rpc_api::UnsafeRpcError);
        let denied = tokio::task::spawn_blocking(move || {
            assert_denied(client.call(StorageChangesRequest {
                child: None,
                key: Vec::from(b"k"),
                after_number: 0,
                to: genesis,
                cursor: None,
            }));
            for (method, params) in [
                ("system_peers", None),
                ("system_unstable_networkState", None),
                ("system_addReservedPeer", Some(r#"["/ip4/127.0.0.1/tcp/30333/p2p/12D3KooW"]"#)),
                ("system_removeReservedPeer", Some(r#"["12D3KooW"]"#)),
                ("author_insertKey", Some(r#"["aura","//Alice","0x00"]"#)),
                ("author_rotateKeys", None),
                ("author_hasKey", Some(r#"["0x00","aura"]"#)),
                ("author_hasSessionKeys", Some(r#"["0x00"]"#)),
                (
                    "author_generatePqConsensusKeys",
                    Some(r#"[null,"ml-dsa-44","0x0000000000000000000000000000000000000000000000000000000000000000"]"#),
                ),
            ] {
                let reply = service_call(&client, method, params, false);
                assert!(
                    matches!(
                        &reply,
                        ServiceCallReply::Error { code, message, .. }
                            if *code == unsafe_err.code() && message == unsafe_err.message()
                    ),
                    "expected unsafe refusal for `{method}`, got {reply:?}"
                );
            }

            // BABE under Aura reports MethodNotFound before checking safety.
            let babe = service_call(&client, "babe_epochAuthorship", None, false);
            assert!(
                matches!(
                    &babe,
                    ServiceCallReply::Error { code, message, .. }
                        if *code == error::METHOD_NOT_FOUND_CODE && message != unsafe_err.message()
                ),
                "expected MethodNotFound for babe_epochAuthorship under Aura, got {babe:?}"
            );

            // PoolRemove is safe under UnsafeGate::Deny; absent manual seal reports MethodNotFound.
            let removed = client
                .call(PoolRemoveRequest {
                    at: None,
                    reports: vec![(H256::repeat_byte(0x11), InvalidityKind::Permanent)],
                })
                .unwrap();
            assert_eq!(removed, Vec::new());
            let seal_reply =
                service_call(&client, "engine_createBlock", Some("[true,false,null]"), false);
            assert!(
                matches!(
                    &seal_reply,
                    ServiceCallReply::Error { code, message, .. }
                        if *code == error::METHOD_NOT_FOUND_CODE && message != unsafe_err.message()
                ),
                "expected MethodNotFound for absent manual seal, got {seal_reply:?}"
            );

            // Safe store reads remain permitted under UnsafeGate::Deny.
            assert!(
                client.call(HeaderRequest { block: BlockId::Hash(genesis) }).unwrap().is_some()
            );
            assert!(matches!(
                client.call(HaveStateRequest { block: genesis }).unwrap(),
                StateAvailability::Available(_)
            ));
            assert_eq!(
                client.call(HaveStateRequest { block: H256::repeat_byte(0xFF) }).unwrap(),
                StateAvailability::Missing
            );
        })
        .await;
        denied.unwrap();
        server.join().await;
        node.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn end_to_end_boundary_server_serves_store_pool_system_keystore_forms_and_seal() {
        let node = TestNode::new();
        let base = node.install_valid_runtime();
        let pool = node.pool();
        let store = node.store();
        let genesis = store.chain().genesis().hash();
        let shared_page = SharedPageProbe::new(&genesis.0, 0);
        if let Some(writer) = shared_page.writer() {
            pool.attach_shared_page(writer);
        }

        // Import a child of `base` with main + child storage mutations and an aux record.
        let parent_header = sc_client_api::HeaderBackend::header(&*store, base).unwrap().unwrap();
        let top_changes = vec![
            (Vec::from(b"k_alpha"), Some(Vec::from(b"v_alpha"))),
            (Vec::from(b"k_beta"), Some(Vec::from(b"v_beta"))),
            (Vec::from(b"k_gamma"), Some(Vec::from(b"v_gamma"))),
        ];
        let child_key = Vec::from(b"child_one");
        let child_changes = vec![(
            child_key.clone(),
            vec![
                (Vec::from(b"ck1"), Some(Vec::from(b"cv1"))),
                (Vec::from(b"ck2"), Some(Vec::from(b"cv2"))),
            ],
        )];
        let block_hash = {
            let mut op = store.begin_operation().unwrap();
            store.begin_state_operation(&mut op, base).unwrap();
            let state = store.state_at(base, TrieCacheContext::Untrusted).unwrap();
            let child_info = ChildInfo::new_default(&child_key);
            let (root, db_tx) = state.full_storage_root(
                top_changes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                core::iter::once((
                    &child_info,
                    child_changes[0]
                        .1
                        .iter()
                        .map(|(key, value)| (key.as_slice(), value.as_deref())),
                )),
                StateVersion::V1,
            );
            drop(state);
            let header = history::child(&parent_header, root);
            let hash = header.hash();
            op.update_db_storage(db_tx).unwrap();
            op.update_storage(top_changes.clone(), child_changes.clone()).unwrap();
            op.set_block_data(header, Some(Vec::new()), None, None, NewBlockState::Best).unwrap();
            store.commit_operation(op).unwrap();
            hash
        };
        sc_client_api::AuxStore::insert_aux(
            &*store,
            &[(b"aux_k".as_slice(), b"aux_v".as_slice())],
            &[],
        )
        .unwrap();

        // Verify paged `Store::block_changes` with small page cap + tight memory charge.
        let tiny_budget = Arc::new(Budget::try_new(8).unwrap());
        let mut tight_charge = tiny_budget.charge(0).unwrap();
        let memory_err = store
            .block_changes(&block_hash, None, None, 4096, &mut tight_charge, &mut |_, _, _| {})
            .unwrap_err();
        assert!(matches!(memory_err.reservation(), StoreError::InsufficientMemory));
        let full_budget = Arc::new(Budget::try_new(1 << 20).unwrap());
        let mut full_charge = full_budget.charge(0).unwrap();
        assert!(
            store
                .block_changes(
                    &H256::repeat_byte(0xEE),
                    None,
                    None,
                    4096,
                    &mut full_charge,
                    &mut |_, _, _| {},
                )
                .unwrap()
                .is_none()
        );
        // Force multi-page scan with 1-byte page cap (emits 1 entry per page across top & children).
        let mut collected_top = Vec::new();
        let mut collected_children: wire::ChildChanges = Vec::new();
        let mut cursor: Option<BlockChangesCursor> = None;
        let mut pages: usize = 0;
        loop {
            let (child, after) = match &cursor {
                None => (None, None),
                Some(BlockChangesCursor::Top(after)) => (None, Some(after.as_slice())),
                Some(BlockChangesCursor::Child { child, after }) => {
                    (Some(child.as_slice()), after.as_deref())
                }
            };
            let mut page_top = Vec::new();
            let mut page_children = Vec::new();
            let page_has_more = store
                .block_changes(
                    &block_hash,
                    child,
                    after,
                    1,
                    &mut full_charge,
                    &mut |child_key, key, value| {
                        append_block_change(
                            &mut page_top,
                            &mut page_children,
                            child_key,
                            key,
                            value,
                        );
                    },
                )
                .unwrap()
                .unwrap();
            pages += 1;
            let next = if page_has_more {
                if let Some((child, entries)) = page_children.last() {
                    Some(BlockChangesCursor::Child {
                        child: child.clone(),
                        after: entries.last().map(|(key, _)| key.clone()),
                    })
                } else {
                    page_top.last().map(|(key, _)| BlockChangesCursor::Top(key.clone()))
                }
            } else {
                None
            };
            collected_top.extend(page_top);
            for (child, entries) in page_children {
                if let Some((_, existing)) =
                    collected_children.iter_mut().find(|(existing, _)| *existing == child)
                {
                    existing.extend(entries);
                } else {
                    collected_children.push((child, entries));
                }
            }
            if next.is_none() {
                break;
            }
            assert_ne!(cursor, next);
            cursor = next;
        }
        assert!(pages >= 5);
        for entry in &top_changes {
            assert!(collected_top.contains(entry));
        }
        assert_eq!(collected_children, child_changes);

        // Populate bounded ChainEventLog (Import + Finalized with stale_heads).
        let chain_events = Arc::new(ChainEventLog::default());
        let stale_fork = H256::repeat_byte(0xBB);
        let import_seq = chain_events.append_and_publish(
            ChainEventKind::Imported(BlockImportRecord {
                hash: block_hash,
                parent: base,
                number: 2,
                origin: WireBlockOrigin::Own,
                is_new_best: true,
                is_major_syncing: false,
            }),
            None,
        );
        let final_seq = chain_events.append_and_publish(
            ChainEventKind::Finalized {
                hash: block_hash,
                number: 2,
                stale_heads: vec![stale_fork],
            },
            None,
        );
        assert_eq!(import_seq, 1);
        assert_eq!(final_seq, 2);

        // Wire mock system RPC responder, manual seal responder, and Prometheus registry.
        let (system_tx, mut system_rx) =
            sc_utils::mpsc::tracing_unbounded::<system::Request<Block>>("test-system", 64);
        let system_task = tokio::spawn(async move {
            while let Some(request) = system_rx.next().await {
                match request {
                    system::Request::Health(tx) => {
                        let _ = tx.send(system::Health {
                            peers: 3,
                            is_syncing: false,
                            should_have_peers: true,
                        });
                    }
                    system::Request::LocalPeerId(tx) => {
                        let _ = tx.send(String::from("12D3KooWTestPeer"));
                    }
                    system::Request::LocalListenAddresses(tx) => {
                        let _ = tx.send(vec![String::from("/ip4/127.0.0.1/tcp/30333")]);
                    }
                    system::Request::Peers(tx) => {
                        let _ = tx.send(vec![PeerInfo {
                            peer_id: String::from("12D3KooWPeer1"),
                            roles: String::from("FULL"),
                            best_hash: block_hash,
                            best_number: 2,
                        }]);
                    }
                    system::Request::SyncState(tx) => {
                        let _ = tx.send(SyncState {
                            starting_block: 0,
                            current_block: 2,
                            highest_block: 2,
                        });
                    }
                    system::Request::NodeRoles(tx) => {
                        let _ = tx.send(vec![NodeRole::Full]);
                    }
                    system::Request::NetworkReservedPeers(tx) => {
                        let _ = tx.send(vec![String::from("12D3KooWReserved")]);
                    }
                    system::Request::NetworkState(tx) => {
                        let _ = tx.send(serde_json::json!({ "peerId": "12D3KooWTestPeer" }));
                    }
                    system::Request::NetworkAddReservedPeer(_, tx)
                    | system::Request::NetworkRemoveReservedPeer(_, tx) => {
                        let _ = tx.send(Ok(()));
                    }
                }
            }
        });

        let (seal_tx, mut seal_rx) = channel::mpsc::channel::<EngineCommand<H256>>(8);
        let seal_task = tokio::spawn(async move {
            while let Some(command) = seal_rx.next().await {
                match command {
                    EngineCommand::SealNewBlock { sender: Some(tx), .. } => {
                        let _ = tx.send(Ok(CreatedBlock {
                            hash: block_hash,
                            aux: ImportedAux {
                                header_only: false,
                                clear_justification_requests: false,
                                needs_justification: false,
                                bad_justification: false,
                                is_new_best: true,
                            },
                            proof_size: 0,
                        }));
                    }
                    EngineCommand::FinalizeBlock { sender: Some(tx), .. } => {
                        let _ = tx.send(Ok(()));
                    }
                    EngineCommand::SealNewBlock { sender: None, .. }
                    | EngineCommand::FinalizeBlock { sender: None, .. } => {}
                }
            }
        });

        let registry = Registry::new();
        let counter = Counter::<U64>::new("shukuzo_test_boundary_counter", "test counter").unwrap();
        counter.inc_by(7);
        registry.register(Box::new(counter)).unwrap();

        let initial_status = crate::informant::rpc::initial_status(
            crate::informant::Trigger::OnDemand,
            &service::Moment::now(),
            &store,
        );
        let (_status_tx, status) = watch::channel(Some(initial_status));
        let (_consensus_tx, consensus) = watch::channel(Arc::new(ConsensusMode::Aura));
        let forms = Arc::new(FormTracker::new(shared_page.writer()));
        let methods = Arc::new(
            build_service_methods(ServiceMethods {
                client: Arc::clone(&node.partial.parts.client),
                store: Arc::clone(&store),
                pool: Arc::clone(&pool),
                keystore: Arc::new(MemoryKeystore::new()),
                pq_keys: None,
                system_rpc_tx: Some(system_tx),
                status,
                consensus,
                manual_seal: Some(seal_tx),
                spawner: Arc::new(node.partial.task_manager.spawn_handle()),
            })
            .unwrap(),
        );
        let services = Arc::new(Services {
            store: Arc::clone(&store),
            pool: Arc::clone(&pool),
            chain_events,
            forms,
            unsafe_gate: UnsafeGate::Allow,
            reads: read_gate(NonZeroUsize::new(2).unwrap()),
            runtime: tokio::runtime::Handle::current(),
            methods,
            registry: Some(registry),
            flight: None,
        });
        let (client, server) = connect(&services, test_counts(0));
        drop(services);

        let pool_for_broadcast = Arc::clone(&pool);
        let store_for_check = Arc::clone(&store);
        tokio::task::spawn_blocking(move || {
            // Chain metadata & ChainEvents ops.
            let header =
                client.call(HeaderRequest { block: BlockId::Hash(block_hash) }).unwrap().unwrap();
            assert_eq!(header.number, 2);
            assert_eq!(
                client
                    .call(BlockNumbersRequest { hashes: vec![genesis, base, block_hash] })
                    .unwrap(),
                vec![Some(0), Some(1), Some(2)]
            );
            assert_eq!(
                client.call(BlockHashesRequest { numbers: vec![0, 1, 2] }).unwrap(),
                vec![Some(genesis), Some(base), Some(block_hash)]
            );
            assert_eq!(
                client.call(BodyRawRequest { block: block_hash }).unwrap(),
                Some(Vec::new())
            );
            assert_eq!(client.call(JustificationsRequest { block: block_hash }).unwrap(), None);
            assert_eq!(
                client.call(TreeLinksRequest { parent: Some(base) }).unwrap(),
                vec![block_hash]
            );
            assert_eq!(
                client.call(HaveStateRequest { block: block_hash }).unwrap(),
                StateAvailability::Available(header.state_root)
            );
            assert_eq!(
                client.call(AuxGetRequest { key: Vec::from(b"aux_k") }).unwrap(),
                Some(Vec::from(b"aux_v"))
            );
            let _eth_lookup = client
                .call(EthLookupRequest {
                    target: Target::Block,
                    hash: H256::repeat_byte(0xAA),
                    scope: Scope::Canonical,
                })
                .unwrap();

            let events = client.call(ChainEventsRequest { since_chain_seq: 0 }).unwrap();
            assert_eq!(events.seq, 2);
            assert_eq!(events.earliest_seq, 1);
            assert!(!events.has_more);
            assert_eq!(events.entries.len(), 2);
            assert!(matches!(
                &events.entries[1].event,
                ChainEventKind::Finalized { hash, number: 2, stale_heads }
                    if *hash == block_hash && stale_heads.as_slice() == [stale_fork]
            ));

            // State reads, hashes, pagination with max_entries, keyspaced StateNode, BlockChanges,
            // StorageChanges (exclusive after_number), and TransitionKeys (ancestor + prefix).
            assert_eq!(
                client
                    .call(StateGetRequest {
                        block: block_hash,
                        child: None,
                        key: Vec::from(b"k_alpha"),
                    })
                    .unwrap(),
                Some(Vec::from(b"v_alpha"))
            );
            assert_eq!(
                client
                    .call(StateHashRequest {
                        block: block_hash,
                        child: None,
                        key: Vec::from(b"k_alpha"),
                    })
                    .unwrap(),
                Some(sp_runtime::traits::BlakeTwo256::hash(b"v_alpha"))
            );
            assert_eq!(
                client
                    .call(StateGetRequest {
                        block: block_hash,
                        child: Some(child_key.clone()),
                        key: Vec::from(b"ck1"),
                    })
                    .unwrap(),
                Some(Vec::from(b"cv1"))
            );
            assert_eq!(
                client
                    .call(StateHashRequest {
                        block: block_hash,
                        child: Some(child_key.clone()),
                        key: Vec::from(b"ck1"),
                    })
                    .unwrap(),
                Some(sp_runtime::traits::BlakeTwo256::hash(b"cv1"))
            );
            let page_one = client
                .call(StatePageRequest {
                    block: block_hash,
                    child: None,
                    prefix: Vec::from(b"k_"),
                    start: None,
                    start_exclusive: false,
                    values: true,
                    max_bytes: 4096,
                    max_entries: Some(1),
                })
                .unwrap();
            assert!(page_one.has_more);
            assert_eq!(
                page_one.entries,
                vec![(Vec::from(b"k_alpha"), Some(Vec::from(b"v_alpha")))]
            );

            let root_node = client
                .call(StateNodeRequest {
                    block: block_hash,
                    node_hash: header.state_root,
                    prefix: (Vec::new(), None),
                })
                .unwrap();
            assert!(root_node.is_some());

            let changes =
                client.call(BlockChangesRequest { block: block_hash, cursor: None }).unwrap();
            assert!(changes.next.is_none());
            for entry in &top_changes {
                assert!(changes.top.contains(entry));
            }
            assert_eq!(changes.children, child_changes);

            // Exclusive after_number=1 scans 2..=2 and finds block 2; after_number=2 is empty.
            let storage_changes = client
                .call(StorageChangesRequest {
                    child: None,
                    key: Vec::from(b"k_alpha"),
                    after_number: 1,
                    to: block_hash,
                    cursor: None,
                })
                .unwrap()
                .unwrap();
            assert_eq!(storage_changes.entries, vec![(2, Some(Vec::from(b"v_alpha")))]);
            let storage_empty = client
                .call(StorageChangesRequest {
                    child: None,
                    key: Vec::from(b"k_alpha"),
                    after_number: 2,
                    to: block_hash,
                    cursor: None,
                })
                .unwrap()
                .unwrap();
            assert_eq!(storage_empty.entries, Vec::new());

            let transitions = client
                .call(TransitionKeysRequest {
                    from: base,
                    to: block_hash,
                    ancestor: 1,
                    child: None,
                    prefix: Vec::from(b"k_"),
                    cursor: None,
                })
                .unwrap()
                .unwrap();
            assert_eq!(
                transitions.keys,
                vec![Vec::from(b"k_alpha"), Vec::from(b"k_beta"), Vec::from(b"k_gamma")]
            );

            // StateCode (no FD) + non-waiting StateForm (FormPending -> Ok + FD, InvalidForm).
            let code_reply =
                client.call(StateCodeRequest { block: BlockId::Hash(block_hash) }).unwrap();
            assert_eq!(code_reply.root, header.state_root);

            let form_fd =
                match client.call_with_fd(StateFormRequest { code_hash: code_reply.code_hash }) {
                    Ok(((), fd)) => fd,
                    Err(BoundaryError::Remote(WireError::FormPending)) => {
                        let pending = store_for_check.worker_form(&code_reply.code_hash).unwrap();
                        let _ = pending.wait(None).expect("runtime-forms compiles valid runtime");
                        client
                            .call_with_fd(StateFormRequest { code_hash: code_reply.code_hash })
                            .expect("StateForm must become ready with FD")
                            .1
                    }
                    Err(other) => panic!("unexpected StateForm error: {other:?}"),
                };
            drop(form_fd);

            // Corrupted wasm compiles to Outcome::Refused -> WireError::InvalidForm cleanly.
            let invalid_wasm = b"not-a-valid-wasm-module";
            let invalid_hash = sp_runtime::traits::BlakeTwo256::hash(invalid_wasm).0;
            let invalid_pending = store_for_check
                .chain()
                .executor()
                .worker_form(&invalid_hash, move || Ok(Arc::from(invalid_wasm.as_slice())))
                .unwrap();
            assert!(invalid_pending.wait(None).is_err());
            let invalid_err =
                client.call_with_fd(StateFormRequest { code_hash: invalid_hash }).unwrap_err();
            assert!(
                matches!(invalid_err, BoundaryError::Remote(WireError::InvalidForm(_))),
                "refused wasm must return WireError::InvalidForm, got {invalid_err:?}"
            );

            // Per-tx watched status lifecycle: unwatched -> Missing; watched -> terminal cleanup -> Missing.
            let xt_unwatched = development::extrinsic(9).encode();
            let submit_unwatched = client
                .call(PoolSubmitRequest {
                    at: base,
                    source: WireTransactionSource::External,
                    extrinsic: xt_unwatched,
                    watch: false,
                })
                .unwrap();
            let unwatched_poll = client
                .call(PoolStatusesRequest { watches: vec![(submit_unwatched.hash, 0)] })
                .unwrap();
            assert_eq!(unwatched_poll.records.len(), 1);
            assert_eq!(unwatched_poll.records[0].outcome, TxStatusOutcome::Missing);
            // Clear the unwatched transaction (shares tag [1] under the single-validity test runtime).
            let _ = client
                .call(PoolRemoveRequest {
                    at: Some(base),
                    reports: vec![(submit_unwatched.hash, InvalidityKind::Permanent)],
                })
                .unwrap();

            let xt_watched = development::extrinsic(1).encode();
            let submit_watched = client
                .call(PoolSubmitRequest {
                    at: base,
                    source: WireTransactionSource::External,
                    extrinsic: xt_watched,
                    watch: true,
                })
                .unwrap();
            let polled = client
                .call(PoolStatusesRequest { watches: vec![(submit_watched.hash, 0)] })
                .unwrap();
            assert_eq!(polled.records.len(), 1);
            assert_eq!(
                polled.records[0].outcome,
                TxStatusOutcome::Entries { start_index: 0, statuses: vec![TxStatus::Ready] }
            );

            let mut peers = HashMap::new();
            let _ = peers.insert(submit_watched.hash, vec![String::from("peerA")]);
            pool_for_broadcast.on_broadcasted(peers);
            let polled2 = client
                .call(PoolStatusesRequest { watches: vec![(submit_watched.hash, 1)] })
                .unwrap();
            assert_eq!(polled2.records.len(), 1);
            assert_eq!(
                polled2.records[0].outcome,
                TxStatusOutcome::Entries {
                    start_index: 1,
                    statuses: vec![TxStatus::Broadcast(vec![String::from("peerA")])],
                }
            );

            let ready = client.call(PoolReadyRequest { since_seq: 0 }).unwrap();
            assert!(ready.entries.iter().any(|entry| entry.hash == submit_watched.hash));
            assert!(ready.entries.iter().all(|entry| entry.at == block_hash));

            let snap = client.call(PoolSnapshotRequest).unwrap();
            assert_eq!(snap.at, Some(block_hash));
            assert!(snap.ready.iter().any(|tx| tx.hash == submit_watched.hash));

            // Permanent PoolRemove records Invalid terminal status; next PoolStatuses delivers it
            // and removes the record in N so a follow-up poll returns Missing.
            let removed = client
                .call(PoolRemoveRequest {
                    at: Some(base),
                    reports: vec![(submit_watched.hash, InvalidityKind::Permanent)],
                })
                .unwrap();
            assert_eq!(removed.len(), 1);
            assert_eq!(removed[0].hash, submit_watched.hash);

            let terminal_poll = client
                .call(PoolStatusesRequest { watches: vec![(submit_watched.hash, 2)] })
                .unwrap();
            assert_eq!(
                terminal_poll.records[0].outcome,
                TxStatusOutcome::Entries { start_index: 2, statuses: vec![TxStatus::Invalid] }
            );
            let after_cleanup = client
                .call(PoolStatusesRequest { watches: vec![(submit_watched.hash, 3)] })
                .unwrap();
            assert_eq!(after_cleanup.records[0].outcome, TxStatusOutcome::Missing);

            // System, status, metrics, keystore, BABE error, and manual seal via ServiceCall.
            let ServiceCallReply::Result(peer_id) =
                service_call(&client, "system_localPeerId", None, true)
            else {
                panic!("expected Result from system_localPeerId");
            };
            assert_eq!(serde_json::from_str::<String>(&peer_id).unwrap(), "12D3KooWTestPeer");
            let ServiceCallReply::Result(listen_addrs) =
                service_call(&client, "system_localListenAddresses", None, true)
            else {
                panic!("expected Result from system_localListenAddresses");
            };
            assert_eq!(
                serde_json::from_str::<Vec<String>>(&listen_addrs).unwrap(),
                vec![String::from("/ip4/127.0.0.1/tcp/30333")]
            );
            // Per-connection deny_unsafe=true refuses system_peers even under UnsafeGate::Allow.
            let unsafe_code = ErrorObjectOwned::from(sc_rpc_api::UnsafeRpcError).code();
            let denied_peers = service_call(&client, "system_peers", None, true);
            assert!(matches!(
                denied_peers,
                ServiceCallReply::Error { code, .. } if code == unsafe_code
            ));
            let ServiceCallReply::Result(peers) =
                service_call(&client, "system_peers", None, false)
            else {
                panic!("expected Result from system_peers");
            };
            assert_eq!(serde_json::from_str::<Vec<serde_json::Value>>(&peers).unwrap().len(), 1);
            let ServiceCallReply::Result(sync_state) =
                service_call(&client, "system_syncState", None, true)
            else {
                panic!("expected Result from system_syncState");
            };
            assert_eq!(
                serde_json::from_str::<SyncState<u32>>(&sync_state).unwrap().current_block,
                2
            );
            let ServiceCallReply::Result(roles) =
                service_call(&client, "system_nodeRoles", None, true)
            else {
                panic!("expected Result from system_nodeRoles");
            };
            assert_eq!(serde_json::from_str::<Vec<NodeRole>>(&roles).unwrap().len(), 1);
            let ServiceCallReply::Result(reserved) =
                service_call(&client, "system_reservedPeers", None, true)
            else {
                panic!("expected Result from system_reservedPeers");
            };
            assert_eq!(
                serde_json::from_str::<Vec<String>>(&reserved).unwrap(),
                vec![String::from("12D3KooWReserved")]
            );
            let ServiceCallReply::Result(network_state) =
                service_call(&client, "system_unstable_networkState", None, false)
            else {
                panic!("expected Result from system_unstable_networkState");
            };
            assert!(network_state.contains("12D3KooWTestPeer"));
            let ServiceCallReply::Result(node_status) =
                service_call(&client, "shukuzo_status", None, true)
            else {
                panic!("expected Result from shukuzo_status");
            };
            let parsed_status: serde_json::Value = serde_json::from_str(&node_status).unwrap();
            assert!(parsed_status.is_object());
            let metrics_bytes = client.call(MetricsGatherRequest).unwrap();
            let metrics_text = String::from_utf8(metrics_bytes).unwrap();
            assert!(metrics_text.contains("shukuzo_test_boundary_counter 7"));

            let babe_reply = service_call(&client, "babe_epochAuthorship", None, false);
            assert!(matches!(
                babe_reply,
                ServiceCallReply::Error { code, .. } if code == error::METHOD_NOT_FOUND_CODE
            ));

            let alice = sr25519::Pair::from_string("//Alice", None).unwrap().public();
            let alice_hex = format!("0x{}", hex::encode(alice.0));
            let insert_params = format!(r#"["aura","//Alice","{alice_hex}"]"#);
            let ServiceCallReply::Result(inserted) =
                service_call(&client, "author_insertKey", Some(&insert_params), false)
            else {
                panic!("expected Result from author_insertKey");
            };
            assert_eq!(inserted, "null");
            let has_params = format!(r#"["{alice_hex}","aura"]"#);
            let ServiceCallReply::Result(has_key) =
                service_call(&client, "author_hasKey", Some(&has_params), false)
            else {
                panic!("expected Result from author_hasKey");
            };
            assert_eq!(has_key, "true");

            let ServiceCallReply::Result(created_json) =
                service_call(&client, "engine_createBlock", Some("[true,false,null]"), false)
            else {
                panic!("expected Result from engine_createBlock");
            };
            let created: CreatedBlock<H256> = serde_json::from_str(&created_json).unwrap();
            assert_eq!(created.hash, block_hash);
            let finalize_params = format!(r#"["{block_hash:#x}",null]"#);
            let ServiceCallReply::Result(finalized) =
                service_call(&client, "engine_finalizeBlock", Some(&finalize_params), false)
            else {
                panic!("expected Result from engine_finalizeBlock");
            };
            assert_eq!(finalized, "true");

            // Verify N retains no pinned store views/leases after all replies.
            store_for_check.close_all().unwrap();
        })
        .await
        .unwrap();

        server.join().await;
        system_task.abort();
        seal_task.abort();
        drop((store, pool));
        node.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn watched_pool_statuses_respect_generations_preserve_terminal_on_resubmit_and_error_when_stopped()
     {
        let node = TestNode::new();
        let base = node.install_valid_runtime();
        let pool = node.pool();
        let services = Arc::new(base_services(&node, UnsafeGate::Allow));

        // 1. Server generation 1 registers a watch, generation 2 starts BEFORE generation 1
        // finishes unwinding, AND a late submit arrives on generation 1's still-open socket:
        // generation 1's disconnect must clear both gen-1 watches without wiping gen-2's live watch.
        let (client1, server1) = connect(&services, test_counts(0));
        let xt1 = development::extrinsic(7).encode();
        let (tx1_hash, client1) = tokio::task::spawn_blocking(move || {
            let reply = client1
                .call(PoolSubmitRequest {
                    at: base,
                    source: WireTransactionSource::External,
                    extrinsic: xt1,
                    watch: true,
                })
                .unwrap();
            assert_eq!(reply.start_index, 0);
            let polled =
                client1.call(PoolStatusesRequest { watches: vec![(reply.hash, 0)] }).unwrap();
            assert_eq!(
                polled.records[0].outcome,
                TxStatusOutcome::Entries { start_index: 0, statuses: vec![TxStatus::Ready] }
            );
            (reply.hash, client1)
        })
        .await
        .unwrap();

        let (client2, server2) = connect(&services, test_counts(0));
        let xt_late = development::extrinsic(9).encode();
        let (late_hash, late_start, client1) = tokio::task::spawn_blocking(move || {
            let _ = client1
                .call(PoolRemoveRequest {
                    at: Some(base),
                    reports: vec![(tx1_hash, InvalidityKind::Permanent)],
                })
                .unwrap();
            // Late submit served by generation 1 after generation 2 is already live must still be
            // tagged with generation 1, not the newer generation.
            let late = client1
                .call(PoolSubmitRequest {
                    at: base,
                    source: WireTransactionSource::External,
                    extrinsic: xt_late,
                    watch: true,
                })
                .unwrap();
            assert!(late.start_index >= 2, "monotone status index must not restart at 0");
            (late.hash, late.start_index, client1)
        })
        .await
        .unwrap();

        let xt2 = development::extrinsic(8).encode();
        let (tx2_hash, tx2_start, client2) = tokio::task::spawn_blocking(move || {
            let _ = client2
                .call(PoolRemoveRequest {
                    at: Some(base),
                    reports: vec![(late_hash, InvalidityKind::Permanent)],
                })
                .unwrap();
            let reply = client2
                .call(PoolSubmitRequest {
                    at: base,
                    source: WireTransactionSource::External,
                    extrinsic: xt2,
                    watch: true,
                })
                .unwrap();
            assert!(reply.start_index > late_start);
            (reply.hash, reply.start_index, client2)
        })
        .await
        .unwrap();

        // Generation 1 disconnects while generation 2 is live.
        drop(client1);
        server1.join().await;

        let budget = Arc::new(Budget::try_new(boundary::CALL_BYTES).unwrap());
        let mut charge = budget.charge(0).unwrap();
        let tx1_after_gen1 = pool.poll_statuses(&[(tx1_hash, 0)], &mut charge).unwrap();
        assert_eq!(tx1_after_gen1.records[0].outcome, TxStatusOutcome::Missing);
        let late_after_gen1 = pool.poll_statuses(&[(late_hash, late_start)], &mut charge).unwrap();
        assert_eq!(late_after_gen1.records[0].outcome, TxStatusOutcome::Missing);
        let tx2_still_live = pool.poll_statuses(&[(tx2_hash, tx2_start)], &mut charge).unwrap();
        assert_eq!(
            tx2_still_live.records[0].outcome,
            TxStatusOutcome::Entries { start_index: tx2_start, statuses: vec![TxStatus::Ready] }
        );

        // Generation 2 disconnects and drops its own watched record cleanly.
        drop(client2);
        server2.join().await;
        let tx2_after_gen2 = pool.poll_statuses(&[(tx2_hash, tx2_start)], &mut charge).unwrap();
        assert_eq!(tx2_after_gen2.records[0].outcome, TxStatusOutcome::Missing);

        // 2. Continuous per-hash index across watched resubmission while life 1 `[Ready, Dropped]`
        // is completely unpolled: W1 drains `[Ready, Dropped]` at index 0, W2 starts at
        // `start_index == 2`, trims life 1 on poll, receives `[Ready]`, and stays alive.
        let small = Node::new();
        let small_base = small.runtime_table(&[
            (5, validity(10, &[], &[5])),
            (6, validity(30, &[], &[6])),
            (7, validity(5, &[], &[7])),
            (8, validity(20, &[], &[8])),
        ]);
        let limit = sc_transaction_pool::PoolLimit { count: 1, total_bytes: 1024 };
        let (small_pool, small_worker) = small
            .pool_within(
                small.spawn(),
                crate::pool::Limits {
                    ready: limit.clone(),
                    future: limit,
                    ban_time: Duration::ZERO,
                },
            )
            .unwrap();
        let small_task = tokio::spawn(small_worker.run());
        let tx7 = small_pool
            .submit_boundary(
                &small_base,
                TransactionSource::External,
                development::extrinsic(7),
                crate::pool::WatchMode::Watched { generation: 1 },
            )
            .await
            .unwrap();
        assert_eq!(tx7.start_index, 0);
        // Higher-priority tx8 evicts tx7 with terminal `Dropped` while W1 is still at index 0.
        let tx8 = small_pool
            .submit_boundary(
                &small_base,
                TransactionSource::External,
                development::extrinsic(8),
                crate::pool::WatchMode::Unwatched,
            )
            .await
            .unwrap();
        let _ = small_pool
            .remove_invalid(Some(&small_base), &[(tx8.hash, InvalidityKind::Permanent)])
            .await
            .unwrap();
        let small_next = small.child(small_base);
        sc_transaction_pool_api::MaintainedTransactionPool::maintain(
            &small_pool,
            sc_transaction_pool_api::ChainEvent::NewBestBlock {
                hash: small_next,
                tree_route: None,
            },
        )
        .await;
        // Resubmit tx7 watched BEFORE draining life 1's `[Ready, Dropped]`.
        let resubmit = small_pool
            .submit_boundary(
                &small_next,
                TransactionSource::External,
                development::extrinsic(7),
                crate::pool::WatchMode::Watched { generation: 1 },
            )
            .await
            .unwrap();
        assert_eq!(resubmit.hash, tx7.hash);
        assert_eq!(resubmit.start_index, 2);

        // W1 polls at index 0: receives life 1 `[Ready, Dropped]` with `has_more = true`, without
        // touching life 2's entries starting at index 2.
        let old_watcher = small_pool.poll_statuses(&[(tx7.hash, 0)], &mut charge).unwrap();
        assert!(old_watcher.has_more);
        assert_eq!(
            old_watcher.records[0].outcome,
            TxStatusOutcome::Entries {
                start_index: 0,
                statuses: vec![TxStatus::Ready, TxStatus::Dropped],
            }
        );
        // W2 polls at `resubmit.start_index` (2): trims life 1 and receives life 2's `[Ready]`.
        let new_watcher = small_pool.poll_statuses(&[(tx7.hash, 2)], &mut charge).unwrap();
        assert!(!new_watcher.has_more);
        assert_eq!(
            new_watcher.records[0].outcome,
            TxStatusOutcome::Entries { start_index: 2, statuses: vec![TxStatus::Ready] }
        );
        // Life 2 stays alive: invalidating it delivers `Invalid` at index 3 and frees the record.
        let _ = small_pool
            .remove_invalid(Some(&small_next), &[(tx7.hash, InvalidityKind::Permanent)])
            .await
            .unwrap();
        let life2_end = small_pool.poll_statuses(&[(tx7.hash, 3)], &mut charge).unwrap();
        assert!(!life2_end.has_more);
        assert_eq!(
            life2_end.records[0].outcome,
            TxStatusOutcome::Entries { start_index: 3, statuses: vec![TxStatus::Invalid] }
        );
        let life2_gone = small_pool.poll_statuses(&[(tx7.hash, 4)], &mut charge).unwrap();
        assert_eq!(life2_gone.records[0].outcome, TxStatusOutcome::Missing);

        // Recreating a record for the same hash after removal continues monotonically from
        // `status_seq` instead of restarting at 0, so a concurrent stale poll cannot close it.
        let tx5 = small_pool
            .submit_boundary(
                &small_next,
                TransactionSource::External,
                development::extrinsic(5),
                crate::pool::WatchMode::Watched { generation: 1 },
            )
            .await
            .unwrap();
        assert!(tx5.start_index >= 4);
        let tx6 = small_pool
            .submit_boundary(
                &small_next,
                TransactionSource::External,
                development::extrinsic(6),
                crate::pool::WatchMode::Unwatched,
            )
            .await
            .unwrap();
        let tx5_dropped =
            small_pool.poll_statuses(&[(tx5.hash, tx5.start_index)], &mut charge).unwrap();
        assert_eq!(
            tx5_dropped.records[0].outcome,
            TxStatusOutcome::Entries {
                start_index: tx5.start_index,
                statuses: vec![TxStatus::Ready, TxStatus::Dropped],
            }
        );
        let tx5_gone =
            small_pool.poll_statuses(&[(tx5.hash, tx5.start_index + 2)], &mut charge).unwrap();
        assert_eq!(tx5_gone.records[0].outcome, TxStatusOutcome::Missing);
        let _ = small_pool
            .remove_invalid(Some(&small_next), &[(tx6.hash, InvalidityKind::Permanent)])
            .await
            .unwrap();
        let small_after = small.child(small_next);
        sc_transaction_pool_api::MaintainedTransactionPool::maintain(
            &small_pool,
            sc_transaction_pool_api::ChainEvent::NewBestBlock {
                hash: small_after,
                tree_route: None,
            },
        )
        .await;
        let tx5_recreated = small_pool
            .submit_boundary(
                &small_after,
                TransactionSource::External,
                development::extrinsic(5),
                crate::pool::WatchMode::Watched { generation: 1 },
            )
            .await
            .unwrap();
        assert_eq!(tx5_recreated.hash, tx5.hash);
        assert!(
            tx5_recreated.start_index >= tx5.start_index + 2,
            "recreated record must not restart at 0"
        );
        let tx5_recreated_poll = small_pool
            .poll_statuses(&[(tx5.hash, tx5_recreated.start_index)], &mut charge)
            .unwrap();
        assert_eq!(
            tx5_recreated_poll.records[0].outcome,
            TxStatusOutcome::Entries {
                start_index: tx5_recreated.start_index,
                statuses: vec![TxStatus::Ready],
            }
        );

        // 3. Removing from a stopped pool returns an explicit error, never an empty Vec.
        small_task.abort();
        let _ = small_task.await;
        let stopped_err = small_pool
            .remove_invalid(Some(&small_next), &[(tx7.hash, InvalidityKind::Permanent)])
            .await
            .unwrap_err();
        assert_eq!(stopped_err, crate::pool::PoolStopped);

        drop((services, pool, small_pool));
        small.shutdown().await;
        node.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn async_flight_lane_handles_cancel_preemption_errors_and_reuse() {
        let node = TestNode::new();
        let base = node.install_valid_runtime();
        let withdrawn = Arc::new(parking_lot::Mutex::new(false));
        let withdrawn_flag = Arc::clone(&withdrawn);
        let active_cancelled = Arc::new(parking_lot::Mutex::new(false));
        let active_cancelled_flag = Arc::clone(&active_cancelled);

        let (queued_tx, queued_rx) = std::sync::mpsc::sync_channel::<()>(1);
        let admitter: FlightAdmitter = Arc::new(move |head| {
            let withdrawn_flag = Arc::clone(&withdrawn_flag);
            let active_cancelled_flag = Arc::clone(&active_cancelled_flag);
            let queued_tx = queued_tx.clone();
            Box::pin(async move {
                match head {
                    None => Err(WireError::EmptyPublication),
                    Some(BlockId::Number(9)) => {
                        let _guard = WithdrawGuard(withdrawn_flag);
                        queued_tx.send(()).expect("signal pending admission started");
                        core::future::pending::<Result<AdmittedFlight, WireError>>().await
                    }
                    Some(BlockId::Number(10)) => {
                        let (mut worker_peer, worker_end) = UnixStream::pair().unwrap();
                        worker_peer.write_all(b"rows").unwrap();
                        drop(worker_peer);
                        let guard = WithdrawGuard(active_cancelled_flag);
                        let ending = Box::pin(async move {
                            let _guard = guard;
                            core::future::pending::<Result<FlightEnding, WireError>>().await
                        });
                        Ok(AdmittedFlight {
                            head: (10, base),
                            worker: OwnedFd::from(worker_end),
                            ending,
                        })
                    }
                    Some(BlockId::Number(11)) => {
                        let (_worker_peer, worker_end) = UnixStream::pair().unwrap();
                        Ok(AdmittedFlight {
                            head: (11, base),
                            worker: OwnedFd::from(worker_end),
                            ending: Box::pin(async {
                                Ok(FlightEnding {
                                    exit: FlightExit::Preempted,
                                    refusal: Some(WireRefusal {
                                        asked_bytes: 16 << 20,
                                        limit_bytes: 64 << 20,
                                        free_bytes: 4 << 20,
                                        query_memory: 256 << 20,
                                    }),
                                })
                            }),
                        })
                    }
                    Some(BlockId::Number(12)) => {
                        let (_worker_peer, worker_end) = UnixStream::pair().unwrap();
                        Ok(AdmittedFlight {
                            head: (12, base),
                            worker: OwnedFd::from(worker_end),
                            ending: Box::pin(async {
                                Ok(FlightEnding { exit: FlightExit::Stopped, refusal: None })
                            }),
                        })
                    }
                    _ => {
                        let (_worker_peer, worker_end) = UnixStream::pair().unwrap();
                        Ok(AdmittedFlight {
                            head: (13, base),
                            worker: OwnedFd::from(worker_end),
                            ending: Box::pin(async {
                                Ok(FlightEnding { exit: FlightExit::Exited(0), refusal: None })
                            }),
                        })
                    }
                }
            })
        });

        let mut services = base_services(&node, UnsafeGate::Allow);
        services.flight = Some(admitter);
        let services = Arc::new(services);
        let (client, server) = connect(&services, test_counts(1));
        drop(services);

        tokio::task::spawn_blocking(move || {
            // 1. EmptyPublication with no FD.
            let empty = client
                .open_flight(&FlightExecRequest { head: None })
                .unwrap()
                .admitted()
                .unwrap_err();
            assert!(matches!(empty, BoundaryError::Remote(WireError::EmptyPublication)));

            // 2. Cancel queued admission BEFORE Reply 1 -> withdraws pending admission + FlightCancelled.
            let queued =
                client.open_flight(&FlightExecRequest { head: Some(BlockId::Number(9)) }).unwrap();
            let cancel_queued = queued.cancel_handle();
            let canceller = std::thread::spawn(move || {
                queued_rx.recv().expect("wait for admission future to start");
                cancel_queued.cancel();
            });
            let cancelled = queued.admitted().unwrap_err();
            canceller.join().unwrap();
            assert!(matches!(cancelled, BoundaryError::Remote(WireError::FlightCancelled)));
            assert!(*withdrawn.lock(), "pending Flight admission future must be dropped on cancel");

            // 3. Cancel active lease AFTER Reply 1 -> drops ending future (killing worker) + FlightCancelled.
            let mut lease = client
                .open_flight(&FlightExecRequest { head: Some(BlockId::Number(10)) })
                .unwrap()
                .admitted()
                .unwrap();
            assert_eq!(lease.head(), (10, base));
            let mut bytes = [0_u8; 4];
            lease.worker_mut().read_exact(&mut bytes).unwrap();
            assert_eq!(&bytes, b"rows");
            let active_err = lease.cancel().unwrap_err();
            assert!(matches!(active_err, BoundaryError::Remote(WireError::FlightCancelled)));
            assert!(*active_cancelled.lock(), "active Flight ending future must drop on cancel");

            // 4. Supervisor preemption delivers FlightExit::Preempted + four-figure WireRefusal.
            let preempted_lease = client
                .open_flight(&FlightExecRequest { head: Some(BlockId::Number(11)) })
                .unwrap()
                .admitted()
                .unwrap();
            let preempted = preempted_lease.finish().unwrap();
            assert_eq!(preempted.exit, FlightExit::Preempted);
            assert_eq!(preempted.refusal.unwrap().asked_bytes, 16 << 20);

            // 5. Closed zygote status channel reports FlightExit::Stopped with no refusal.
            let stopped_lease = client
                .open_flight(&FlightExecRequest { head: Some(BlockId::Number(12)) })
                .unwrap()
                .admitted()
                .unwrap();
            let stopped = stopped_lease.finish().unwrap();
            assert_eq!(stopped, FlightEnding { exit: FlightExit::Stopped, refusal: None });

            // 6. Subsequent statement reuses the exact same Flight socket cleanly.
            let lease2 = client
                .open_flight(&FlightExecRequest { head: Some(BlockId::Number(13)) })
                .unwrap()
                .admitted()
                .unwrap();
            assert_eq!(lease2.head(), (13, base));
            let ending2 = lease2.finish().unwrap();
            assert_eq!(ending2.exit, FlightExit::Exited(0));
        })
        .await
        .unwrap();

        server.join().await;
        node.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn pool_status_memory_stays_bounded_by_pool_limit_without_fabricating_missing() {
        let node = Node::new();
        let rows: Vec<_> = (1..=32)
            .map(|id| (id, validity(u64::from(id) * 10, &[], &[u8::try_from(id).unwrap()])))
            .collect();
        let base = node.runtime_table(&rows);
        let ready_limit = sc_transaction_pool::PoolLimit { count: 8, total_bytes: 64 * 1024 };
        let (pool, worker) = node
            .pool_within(
                node.spawn(),
                crate::pool::Limits {
                    ready: ready_limit.clone(),
                    future: ready_limit,
                    ban_time: Duration::ZERO,
                },
            )
            .unwrap();
        let worker_task = tokio::spawn(worker.run());
        let shared_page = SharedPageProbe::new(&base.0, 0);
        if let Some(writer) = shared_page.writer() {
            pool.attach_shared_page(writer);
        }

        // Submit 32 watched transactions with increasing priority through an 8-slot pool:
        // the first 24 are evicted with terminal `Dropped`; only the top 8 stay pooled.
        let mut submitted = Vec::with_capacity(32);
        for id in 1..=32 {
            let reply = pool
                .submit_boundary(
                    &base,
                    TransactionSource::External,
                    development::extrinsic(id),
                    crate::pool::WatchMode::Watched { generation: 1 },
                )
                .await
                .unwrap();
            submitted.push((reply.hash, reply.start_index));
        }

        // Drive 80 broadcasts on the top-priority live tx while polling in chunks: each poll trims
        // acknowledged entries before `next_index` so retained memory stays bounded by poll latency
        // without fabricating `Missing` for the live cursor.
        let (live_hash, live_start) = submitted[31];
        let budget = Arc::new(Budget::try_new(boundary::CALL_BYTES).unwrap());
        let mut charge = budget.charge(0).unwrap();
        let initial_poll = pool.poll_statuses(&[(live_hash, live_start)], &mut charge).unwrap();
        assert_eq!(
            initial_poll.records[0].outcome,
            TxStatusOutcome::Entries { start_index: live_start, statuses: vec![TxStatus::Ready] }
        );
        let mut cursor: u64 = live_start + 1;
        for chunk in 0..8_u32 {
            for step in 0..10_u32 {
                let mut peers = HashMap::new();
                let round = chunk * 10 + step;
                let _ = peers.insert(live_hash, vec![format!("p{round}")]);
                pool.on_broadcasted(peers);
            }
            let poll = pool.poll_statuses(&[(live_hash, cursor)], &mut charge).unwrap();
            assert_eq!(poll.records.len(), 1);
            assert!(matches!(
                &poll.records[0].outcome,
                TxStatusOutcome::Entries { start_index, statuses }
                    if *start_index == cursor && statuses.len() == 10
            ));
            cursor += 10;
        }
        // Polling the current cursor trims the final 10 broadcasts; earlier indices are now gone.
        let drained = pool.poll_statuses(&[(live_hash, cursor)], &mut charge).unwrap();
        assert_eq!(drained.records, Vec::new());
        let already_trimmed = pool.poll_statuses(&[(live_hash, live_start)], &mut charge).unwrap();
        assert_eq!(already_trimmed.records[0].outcome, TxStatusOutcome::Missing);

        // Evicted transactions deliver terminal `Dropped` and immediately free their records in N.
        let evicted_watches: Vec<(H256, u64)> = submitted.iter().take(24).copied().collect();
        let evicted = pool.poll_statuses(&evicted_watches, &mut charge).unwrap();
        assert_eq!(evicted.records.len(), 24);
        for (record, &(_, expected_start)) in evicted.records.iter().zip(evicted_watches.iter()) {
            assert!(matches!(
                &record.outcome,
                TxStatusOutcome::Entries { start_index, statuses }
                    if *start_index == expected_start
                        && matches!(statuses.last(), Some(TxStatus::Dropped))
            ));
        }
        let after_cleanup = pool.poll_statuses(&evicted_watches, &mut charge).unwrap();
        assert!(
            after_cleanup.records.iter().all(|record| record.outcome == TxStatusOutcome::Missing)
        );

        // Ready promotion log is bounded by the configured pool limit (8), matching shared_page.pool_seq.
        let ready = pool.poll_ready(0, &mut charge).unwrap();
        assert_eq!(ready.entries.len(), 8);
        assert_eq!(ready.seq, 32);
        assert_eq!(ready.earliest_seq, 25);
        if cfg!(target_os = "linux") {
            assert_eq!(shared_page.snapshot().pool_seq, 32);
        }

        drop(pool);
        worker_task.await.unwrap().unwrap();
        node.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn shared_page_health_answers_under_100ms_during_concurrent_store_reads() {
        let node = TestNode::new();
        let base = node.install_valid_runtime();
        let genesis = node.store().chain().genesis().hash();
        let probe =
            SharedPageProbe::new(&genesis.0, shukuzo_workers::shared_page::SHOULD_HAVE_PEERS);
        let services = Arc::new(base_services(&node, UnsafeGate::Deny));
        let (client, server) = connect(&services, test_counts(0));
        drop(services);

        let system =
            crate::rpc::remote::services::RemoteSystem::new(client.clone(), probe.reader());

        let reader_client = client.clone();
        let reader = tokio::task::spawn_blocking(move || {
            for _ in 0..32 {
                let _ = reader_client.call(StatePageRequest {
                    block: base,
                    child: None,
                    prefix: Vec::new(),
                    start: None,
                    start_exclusive: false,
                    values: true,
                    max_bytes: 64 * 1024,
                    max_entries: None,
                });
            }
        });

        let health = tokio::time::timeout(
            Duration::from_millis(100),
            tokio::task::spawn_blocking(move || system.health()),
        )
        .await
        .expect("SharedPage health() answered within 100ms under concurrent store reads")
        .unwrap();
        assert!(health.should_have_peers);
        assert!(!health.is_syncing);
        reader.await.unwrap();

        drop(client);
        server.join().await;
        node.shutdown().await;
    }
}
