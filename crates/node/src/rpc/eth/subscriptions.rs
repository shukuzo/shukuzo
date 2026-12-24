use core::hash::{BuildHasherDefault, Hash};
use core::time::Duration;
use std::collections::HashMap;
use std::collections::hash_map::{DefaultHasher, Entry};
use std::sync::Arc;
use std::time::Instant;

use ethereum::TransactionV3;
use jsonrpsee::core::RegisterMethodError;
use jsonrpsee::core::server::{SubscriptionCloseResponse, SubscriptionMessage, SubscriptionSink};
use jsonrpsee::types::ErrorObjectOwned;
use jsonrpsee::{Extensions, RpcModule};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_store::cache::{PoolKey, Resident, SharedPool};
use sp_blockchain::HeaderBackend as _;
use sp_core::{H160, H256};
use tokio::sync::{Semaphore, broadcast, watch};

use crate::rpc::answer::Response;
use crate::rpc::concurrency::{self, Connection, Subscription};
use crate::rpc::eth::filters::route::{self, Head, Route};
use crate::rpc::eth::logs::{self, Filter};
use crate::rpc::eth::receipt::{self, BlockMeta, LogInclusion};
use crate::rpc::eth::wire::BlockNumberOrHash;
use crate::rpc::eth::{EthError, block, submit};
use crate::rpc::remote::services::{ReadyEvent, RemotePool, RemoteSystem};
use crate::rpc::server::{NotificationGate, call};
use crate::rpc::subscriptions::{self, SendOutcome};
use crate::rpc::{RpcError, RuntimeCalls};

const HEAD_CACHE_BYTES: usize = 2 << 20;
const LOG_META_CACHE_BYTES: usize = 2 << 20;
const MAX_LOG_CACHE_BYTES: usize = 16 << 20;
const SHARED_ROUTE_MAX_BYTES: usize = 4 << 20;
const ROUTE_CACHE_BYTES: usize = 4 << 20;
const PENDING_CACHE_BYTES: usize = 2 << 20;
const SYNC_CACHE_BYTES: usize = 64 << 10;
const REMOVED_FALSE: &str = r#","removed":false"#;
const REMOVED_TRUE: &str = r#","removed":true"#;

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct RouteKey {
    previous: Option<(u32, H256)>,
    next: (u32, H256),
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct PendingKey {
    at: H256,
    hash: H256,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
enum Kind {
    NewHeads,
    Logs,
    NewPendingTransactions,
    Syncing,
}

#[derive(Deserialize)]
struct Subscribe {
    kind: Kind,
    params: Option<Filter>,
}

#[derive(Clone)]
enum FlightOutcome<V> {
    Ready(V),
    Failed(Arc<ErrorObjectOwned>),
}

enum Claim<K: Clone + Eq + Hash, V: Clone> {
    Hit(V),
    Wait(watch::Receiver<Option<FlightOutcome<V>>>),
    Lead { guard: FlightGuard<K, V>, receiver: watch::Receiver<Option<FlightOutcome<V>>> },
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct FeedKey<K>(K);

impl<K: Eq + Hash> PoolKey for FeedKey<K> {
    type State = ();
}

impl<K> Resident for FeedKey<K> {
    fn bytes(&self) -> usize {
        0
    }
}

#[derive(Clone)]
struct Cached<V> {
    value: V,
    bytes: usize,
}

impl<V> Resident for Cached<V> {
    fn bytes(&self) -> usize {
        self.bytes
    }
}

type InFlight<K, V> =
    HashMap<K, watch::Receiver<Option<FlightOutcome<V>>>, BuildHasherDefault<DefaultHasher>>;

/// Bounded single-flight LRU cache backed by `SharedPool::within` on the serving root budget.
struct SharedCache<K: Eq + Hash, V> {
    completed: SharedPool<FeedKey<K>, Cached<V>, BuildHasherDefault<DefaultHasher>>,
    in_flight: Mutex<InFlight<K, V>>,
    max_bytes: usize,
}

#[clippy::has_significant_drop]
struct FlightGuard<K: Clone + Eq + Hash, V: Clone> {
    cache: Arc<SharedCache<K, V>>,
    key: K,
    sender: Option<watch::Sender<Option<FlightOutcome<V>>>>,
}

impl<K: Clone + Eq + Hash, V: Clone> FlightGuard<K, V> {
    fn complete(mut self, outcome: Result<(V, usize), RpcError>) {
        match outcome {
            Ok((value, cost_bytes)) => {
                if cost_bytes <= self.cache.max_bytes {
                    self.cache.completed.replace(
                        0,
                        &FeedKey(self.key.clone()),
                        &Cached { value: value.clone(), bytes: cost_bytes },
                    );
                }
                let _ = self.cache.in_flight.lock().remove(&self.key);
                if let Some(sender) = self.sender.take() {
                    // reason: all waiters may have disconnected before the leader completed.
                    sender.send(Some(FlightOutcome::Ready(value))).unwrap_or(());
                }
            }
            Err(error) => {
                let _ = self.cache.in_flight.lock().remove(&self.key);
                let object = ErrorObjectOwned::from(error);
                if let Some(sender) = self.sender.take() {
                    // reason: all waiters may have disconnected before the leader failed.
                    sender.send(Some(FlightOutcome::Failed(Arc::new(object)))).unwrap_or(());
                }
            }
        }
    }
}

impl<K: Clone + Eq + Hash, V: Clone> Drop for FlightGuard<K, V> {
    fn drop(&mut self) {
        if let Some(sender) = self.sender.take() {
            let _ = self.cache.in_flight.lock().remove(&self.key);
            let error = ErrorObjectOwned::from(RpcError::from(EthError::Internal(
                "subscription work aborted",
            )));
            // reason: fail any waiting subscribers cleanly if the neutral task panicked or aborted.
            sender.send(Some(FlightOutcome::Failed(Arc::new(error)))).unwrap_or(());
        }
    }
}

enum Peek<V> {
    Hit(V),
    Wait(watch::Receiver<Option<FlightOutcome<V>>>),
    Miss,
}

impl<K: Clone + Eq + Hash + Send + Sync + 'static, V: Clone + Send + Sync + 'static>
    SharedCache<K, V>
{
    fn within(memory: &Arc<Budget>, max_bytes: usize) -> Arc<Self> {
        let cap = u64::try_from(max_bytes).expect("cache byte cap fits u64");
        Arc::new(Self {
            completed: SharedPool::within(memory, cap, 1, None, BuildHasherDefault::new()),
            in_flight: Mutex::new(HashMap::with_hasher(BuildHasherDefault::new())),
            max_bytes,
        })
    }

    fn peek(&self, key: &K) -> Peek<V> {
        if let Some(cached) = self.completed.lookup(0, &FeedKey(key.clone())) {
            return Peek::Hit(cached.value);
        }
        match self.in_flight.lock().get(key) {
            Some(receiver) => Peek::Wait(receiver.clone()),
            None => Peek::Miss,
        }
    }

    fn claim(self: &Arc<Self>, key: K) -> Claim<K, V> {
        if let Some(cached) = self.completed.lookup(0, &FeedKey(key.clone())) {
            return Claim::Hit(cached.value);
        }
        let mut in_flight = self.in_flight.lock();
        if let Some(cached) = self.completed.lookup(0, &FeedKey(key.clone())) {
            return Claim::Hit(cached.value);
        }
        match in_flight.entry(key.clone()) {
            Entry::Occupied(entry) => Claim::Wait(entry.get().clone()),
            Entry::Vacant(slot) => {
                let (sender, receiver) = watch::channel(None);
                let _ = slot.insert(receiver.clone());
                Claim::Lead {
                    guard: FlightGuard { cache: Arc::clone(self), key, sender: Some(sender) },
                    receiver,
                }
            }
        }
    }

    async fn load_or_spawn<
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<(V, usize), RpcError>> + Send + 'static,
    >(
        self: &Arc<Self>,
        key: K,
        subscription: &Subscription,
        make_work: F,
    ) -> Result<V, RpcError> {
        let receiver = match self.claim(key) {
            Claim::Hit(cached) => return Ok(cached),
            Claim::Wait(receiver) => receiver,
            Claim::Lead { guard, receiver } => {
                let work = make_work();
                drop(tokio::spawn(async move {
                    guard.complete(work.await);
                }));
                receiver
            }
        };
        wait_flight(receiver, subscription).await
    }

    async fn load_or_read<
        W: FnOnce() -> F,
        F: FnOnce() -> Result<(V, usize), RpcError> + Send + 'static,
    >(
        self: &Arc<Self>,
        key: K,
        subscription: &Subscription,
        make_work: W,
    ) -> Result<V, RpcError> {
        match self.peek(&key) {
            Peek::Hit(cached) => return Ok(cached),
            Peek::Wait(receiver) => return wait_flight(receiver, subscription).await,
            Peek::Miss => {}
        }
        let permit = subscription.admit().await;
        let receiver = match self.claim(key) {
            Claim::Hit(cached) => {
                drop(permit);
                return Ok(cached);
            }
            Claim::Wait(receiver) => {
                drop(permit);
                receiver
            }
            Claim::Lead { guard, receiver } => {
                let work = make_work();
                spawn_blocking_load(guard, permit, work);
                receiver
            }
        };
        wait_flight(receiver, subscription).await
    }

    fn charge_extra(&self, key: &K, extra_bytes: usize) -> bool {
        let wrapped = FeedKey(key.clone());
        let Some(existing) = self.completed.lookup(0, &wrapped) else { return false };
        let Some(updated) = existing.bytes.checked_add(extra_bytes) else { return false };
        if updated > self.max_bytes {
            self.completed.remove(0, &wrapped);
            return false;
        }
        self.completed.replace(0, &wrapped, &Cached { value: existing.value, bytes: updated });
        self.completed.lookup(0, &wrapped).is_some()
    }
}

fn neutral_extensions(pool: &Arc<Semaphore>) -> Extensions {
    let mut ext = Extensions::new();
    let _ = ext.insert(Arc::new(Subscription::new(None, Arc::clone(pool))));
    ext
}

fn spawn_blocking_load<
    K: Clone + Eq + Hash + Send + 'static,
    V: Clone + Send + Sync + 'static,
    F: FnOnce() -> Result<(V, usize), RpcError> + Send + 'static,
>(
    guard: FlightGuard<K, V>,
    permit: concurrency::Permits,
    work: F,
) {
    drop(tokio::spawn(async move {
        let outcome = crate::blocking::run(work)
            .await
            .map_err(|cause| RpcError::Call(crate::rpc::memo::Failure::Join(Arc::new(cause))));
        drop(permit);
        let outcome = match outcome {
            Ok(result) => result,
            Err(error) => Err(error),
        };
        guard.complete(outcome);
    }));
}

async fn wait_flight<V: Clone>(
    mut receiver: watch::Receiver<Option<FlightOutcome<V>>>,
    subscription: &Subscription,
) -> Result<V, RpcError> {
    let since = tokio::time::Instant::now();
    let outcome = receiver.wait_for(Option::is_some).await.ok().and_then(|value| value.clone());
    subscription.exclude_wait(since.elapsed());
    match outcome {
        Some(FlightOutcome::Ready(value)) => Ok(value),
        Some(FlightOutcome::Failed(error)) => Err(RpcError::Refuse(Box::new((*error).clone()))),
        None => Err(RpcError::from(EthError::Internal("subscription work aborted"))),
    }
}

struct SharedLog {
    address: H160,
    topics: Vec<H256>,
    included: Arc<RawValue>,
    removed_offset: usize,
}

const _: () =
    assert!(size_of::<SharedLog>() <= 128, "SharedLog stays compact inside BlockLogs vectors",);

/// Pre-encoded logs of one Ethereum block shared across matching `logs` subscribers.
struct BlockLogs {
    entries: Vec<SharedLog>,
    included_bytes: usize,
    retracted: Mutex<Option<Arc<[Arc<RawValue>]>>>,
}

fn retract_log(entry: &SharedLog) -> Arc<RawValue> {
    let source = entry.included.get();
    let (head, tail) = source
        .split_at_checked(entry.removed_offset)
        .expect("removed_offset lies inside encoded log JSON");
    let rest =
        tail.strip_prefix(REMOVED_FALSE).expect("removed_offset points at removed:false field");
    let mut json = String::with_capacity(source.len());
    json.push_str(head);
    json.push_str(REMOVED_TRUE);
    json.push_str(rest);
    let raw = RawValue::from_string(json).expect("retracted log JSON is valid");
    Arc::<RawValue>::from(raw)
}

fn retracted_footprint(rows: &[Arc<RawValue>]) -> usize {
    rows.iter()
        .map(|raw| raw.get().len())
        .sum::<usize>()
        .saturating_add(rows.len().saturating_mul(size_of::<Arc<RawValue>>()))
}

struct SharedEthFeeds {
    routes: Arc<SharedCache<RouteKey, Arc<Route>>>,
    headers: Arc<SharedCache<H256, Arc<RawValue>>>,
    log_meta: Arc<SharedCache<H256, Arc<BlockMeta>>>,
    logs: Arc<SharedCache<H256, Arc<BlockLogs>>>,
    pending: Arc<SharedCache<PendingKey, Arc<[Box<RawValue>]>>>,
    sync_progress: Arc<SharedCache<H256, Arc<RawValue>>>,
    synced_json: Arc<RawValue>,
}

impl SharedEthFeeds {
    fn within(memory: &Arc<Budget>, log_cache_bytes: usize) -> Self {
        let synced_raw =
            serde_json::value::to_raw_value(&false).expect("boolean false serializes infallibly");
        Self {
            routes: SharedCache::within(memory, ROUTE_CACHE_BYTES),
            headers: SharedCache::within(memory, HEAD_CACHE_BYTES),
            log_meta: SharedCache::within(memory, LOG_META_CACHE_BYTES),
            logs: SharedCache::within(memory, log_cache_bytes),
            pending: SharedCache::within(memory, PENDING_CACHE_BYTES),
            sync_progress: SharedCache::within(memory, SYNC_CACHE_BYTES),
            synced_json: Arc::<RawValue>::from(synced_raw),
        }
    }

    fn retracted_logs(&self, native: &H256, block_logs: &BlockLogs) -> Arc<[Arc<RawValue>]> {
        if let Some(existing) = block_logs.retracted.lock().as_ref() {
            return Arc::clone(existing);
        }
        let built: Arc<[Arc<RawValue>]> = block_logs.entries.iter().map(retract_log).collect();
        let extra_bytes = retracted_footprint(&built);
        let mut cached = block_logs.retracted.lock();
        if let Some(existing) = cached.as_ref() {
            return Arc::clone(existing);
        }
        if self.logs.charge_extra(native, extra_bytes) {
            *cached = Some(Arc::clone(&built));
        }
        built
    }
}

struct Subscriptions {
    calls: RuntimeCalls,
    pool: Arc<RemotePool>,
    system: Arc<RemoteSystem>,
    local: crate::rpc::eth::filters::Owner,
    clock: fn() -> Instant,
    shared: SharedEthFeeds,
}

enum Feed {
    Blocks { created: u32, previous: Head, updates: broadcast::Receiver<(u32, H256)> },
    Pending(broadcast::Receiver<ReadyEvent>),
    Sync(watch::Receiver<bool>),
}

enum SyncStatus {
    Syncing,
    Synced,
}

impl From<bool> for SyncStatus {
    fn from(major: bool) -> Self {
        if major { Self::Syncing } else { Self::Synced }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Progress {
    starting_block: u32,
    current_block: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    highest_block: Option<u32>,
}

struct LogCollector {
    rows: Vec<Arc<RawValue>>,
    bytes: usize,
    deadline: logs::Output,
}

impl LogCollector {
    fn started(clock: fn() -> Instant) -> Self {
        Self { rows: Vec::new(), bytes: 2, deadline: logs::Output::started(clock) }
    }

    fn check(&self, ext: &Extensions) -> Result<(), RpcError> {
        self.deadline.check(ext)
    }

    fn append_block(
        &mut self,
        ext: &Extensions,
        filter: &Filter,
        block_logs: &BlockLogs,
        retracted: Option<&[Arc<RawValue>]>,
    ) -> Result<(), RpcError> {
        let response = logs::limit(ext);
        let maximum = response.maximum();
        for (index, entry) in block_logs.entries.iter().enumerate() {
            self.deadline.check(ext)?;
            if !filter.matches(&entry.address, &entry.topics) {
                continue;
            }
            if self.rows.len() == logs::MAX_LOGS {
                return Err(RpcError::from(EthError::Internal(
                    "query returned more than 10000 results",
                )));
            }
            let raw = match retracted {
                Some(removed) => {
                    removed.get(index).expect("retracted log count matches block entries")
                }
                None => &entry.included,
            };
            let next = self
                .bytes
                .saturating_add(usize::from(!self.rows.is_empty()))
                .saturating_add(raw.get().len());
            if !response.fits(next) {
                return Err(RpcError::Exceeded { maximum });
            }
            self.rows.push(Arc::clone(raw));
            self.bytes = next;
        }
        Ok(())
    }
}

pub(crate) fn module(
    calls: RuntimeCalls,
    pool: Arc<RemotePool>,
    system: Arc<RemoteSystem>,
    local: crate::rpc::eth::filters::Owner,
    clock: fn() -> Instant,
) -> Result<RpcModule<()>, RegisterMethodError> {
    let shared = SharedEthFeeds::within(calls.client.backend().memory(), MAX_LOG_CACHE_BYTES);
    let mut module = RpcModule::new(Subscriptions { calls, pool, system, local, clock, shared });
    let _ = module.register_subscription(
        "eth_subscribe",
        "eth_subscription",
        "eth_unsubscribe",
        async |params, pending, context, ext| handle_subscribe(params, pending, context, ext).await,
    )?;
    Ok(module.remove_context())
}

async fn handle_subscribe(
    params: jsonrpsee::types::Params<'static>,
    pending: jsonrpsee::PendingSubscriptionSink,
    context: Arc<Subscriptions>,
    mut ext: Extensions,
) -> SubscriptionCloseResponse {
    let owner = ext.get::<crate::rpc::eth::filters::Owner>().unwrap_or(&context.local);
    let decode = Filter::decode_limit(params.as_str().unwrap_or(""));
    let mut reservation = match owner.budget.charge(decode) {
        Ok(charge) => charge,
        Err(error) => {
            pending.reject(ErrorObjectOwned::from(RpcError::from(error))).await;
            return SubscriptionCloseResponse::None;
        }
    };
    let request = crate::rpc::parameters(&params, |seq| {
        Ok(Subscribe {
            kind: seq.next().map_err(Box::new)?,
            params: seq.optional_next().map_err(Box::new)?,
        })
    });
    let (feed, filter) = match request.map_err(|error| *error) {
        Ok(request) => match context.open(request) {
            Ok(opened) => opened,
            Err(error) => {
                pending.reject(ErrorObjectOwned::from(error)).await;
                return SubscriptionCloseResponse::None;
            }
        },
        Err(error) => {
            pending.reject(error).await;
            return SubscriptionCloseResponse::None;
        }
    };
    let retained = filter.as_ref().map(Filter::allocated).unwrap_or(0);
    if retained > decode {
        pending.reject(ErrorObjectOwned::from(RpcError::Busy)).await;
        return SubscriptionCloseResponse::None;
    }
    reservation.shrink(decode - retained);
    let Ok(sink) = pending.accept().await else { return SubscriptionCloseResponse::None };
    drop(params);
    drop(ext.remove::<Arc<Charge>>());
    if let Some(response) = ext.remove::<Response>() {
        let _ = ext.insert(response.limit());
    }
    let connection = ext.remove::<Connection>();
    let subscription = Subscription::new(connection, Arc::clone(context.calls.memo.serving()));
    let _ = ext.insert(Arc::new(subscription));
    let filter = filter.map(Arc::new);
    let result = tokio::select! {
        () = sink.closed() => return SubscriptionCloseResponse::None,
        result = context.serve(feed, filter.as_ref(), &ext, &sink) => result,
    };
    match result {
        Ok(()) => SubscriptionCloseResponse::None,
        Err(error) => close_with_error(&sink, &ext, error, logs::TIMEOUT).await,
    }
}

pub(crate) async fn close_with_error(
    sink: &SubscriptionSink,
    ext: &Extensions,
    error: RpcError,
    timeout: Duration,
) -> SubscriptionCloseResponse {
    let text = String::from(ErrorObjectOwned::from(error).message());
    let gate = ext.get::<Arc<NotificationGate>>().map(Arc::as_ref);
    let Ok(encoded_len) = crate::rpc::answer::length(&text) else {
        return SubscriptionCloseResponse::None;
    };
    // `"error"` is one byte shorter than `"result"` in the wire envelope.
    let wire_len =
        call::notification_wire_len(sink.method_name(), &sink.subscription_id(), encoded_len)
            .saturating_sub(1);
    let bytes = call::notification_charge_bytes(wire_len);
    let Ok(permit) = subscriptions::admit_or_close(sink, gate, bytes, timeout).await else {
        return SubscriptionCloseResponse::None;
    };
    let message = SubscriptionMessage::from(text);
    if let Some(permit) = permit {
        permit.commit();
    }
    SubscriptionCloseResponse::NotifErr(message)
}

impl Subscriptions {
    fn open(&self, request: Subscribe) -> Result<(Feed, Option<Filter>), RpcError> {
        if matches!(request.kind, Kind::Logs)
            && let Some(filter) = &request.params
        {
            filter.validate_selectors()?;
        }
        match request.kind {
            Kind::NewPendingTransactions => Ok((Feed::Pending(self.pool.subscribe_ready()), None)),
            Kind::NewHeads | Kind::Logs => {
                let ((number, hash), updates) = self.calls.client.subscribe_best_heads();
                let previous = Head { number, hash };
                let filter = match request.kind {
                    Kind::Logs => Some(request.params.unwrap_or(Filter::ALL)),
                    Kind::NewHeads | Kind::NewPendingTransactions | Kind::Syncing => None,
                };
                Ok((Feed::Blocks { created: previous.number, previous, updates }, filter))
            }
            Kind::Syncing => Ok((Feed::Sync(self.system.subscribe_syncing()), None)),
        }
    }

    async fn serve(
        &self,
        feed: Feed,
        filter: Option<&Arc<Filter>>,
        ext: &Extensions,
        sink: &SubscriptionSink,
    ) -> Result<(), RpcError> {
        match feed {
            Feed::Pending(mut updates) => {
                let subscription = ext
                    .get::<Arc<Subscription>>()
                    .expect("acceptance installs the subscription admission");
                // Bound: One transaction per pass until a gap, closure or cancellation.
                loop {
                    let event = updates.recv().await.map_err(|error| gap(&error))?;
                    let hashes = self.shared_pending(subscription, &event).await?;
                    for hash in hashes.iter() {
                        send_raw(sink, hash, ext).await?;
                    }
                }
            }
            Feed::Sync(mut updates) => {
                let initial = *updates.borrow_and_update();
                self.send_sync(ext, sink, SyncStatus::from(initial)).await?;
                // Bound: One sync transition per pass until closure or cancellation.
                loop {
                    updates.changed().await.map_err(|_closed| {
                        RpcError::from(EthError::Internal("subscription event stream closed"))
                    })?;
                    let major = *updates.borrow_and_update();
                    self.send_sync(ext, sink, SyncStatus::from(major)).await?;
                }
            }
            Feed::Blocks { created, mut previous, mut updates } => {
                let mut delivered = None;
                // Bound: One head per pass until a gap, closure or cancellation.
                loop {
                    let (number, hash) = updates.recv().await.map_err(|error| gap(&error))?;
                    let next = Head { number, hash };
                    delivered = self
                        .blocks(
                            &previous,
                            &next,
                            delivered,
                            filter.map(|filter| (filter, created)),
                            ext,
                            sink,
                        )
                        .await?;
                    previous = next;
                }
            }
        }
    }

    async fn blocks(
        &self,
        previous: &Head,
        next: &Head,
        delivered: Option<u32>,
        filter: Option<(&Arc<Filter>, u32)>,
        ext: &Extensions,
        sink: &SubscriptionSink,
    ) -> Result<Option<u32>, RpcError> {
        let subscription =
            ext.get::<Arc<Subscription>>().expect("acceptance installs the subscription admission");
        let rows = match filter {
            Some((filter, created)) => {
                subscription.start_update();
                Some((filter, created, LogCollector::started(self.clock)))
            }
            None => None,
        };
        let path = self.shared_route(subscription, previous, next).await?;
        let response = logs::limit(ext);
        if path.enacted.len().saturating_add(path.retracted.len())
            > response.maximum() / size_of::<Head>()
        {
            return Err(RpcError::from(EthError::Internal(
                "filter route exceeds the request byte limit",
            )));
        }
        let next_floor = path.delivered(delivered);
        let Some((log_filter, created, mut rows)) = rows else {
            for head in &path.enacted {
                let raw = self.shared_header(subscription, &head.hash).await?;
                if !response.fits(raw.get().len()) {
                    return Err(RpcError::Exceeded { maximum: response.maximum() });
                }
                send_raw(sink, &raw, ext).await?;
            }
            return Ok(next_floor);
        };
        let (first, last) = self.log_bounds(ext, log_filter, created).await?;
        for (presence, heads) in
            [(LogInclusion::Removed, &path.retracted), (LogInclusion::Included, &path.enacted)]
        {
            for head in heads {
                if presence.removed() && delivered.is_none_or(|kept| head.number < kept) {
                    continue;
                }
                if head.number < first || last.is_some_and(|upper| head.number > upper) {
                    continue;
                }
                rows.check(ext)?;
                let meta = self.shared_log_meta(subscription, &head.hash).await?;
                if log_filter.block_hash().is_some_and(|hash| meta.ethereum_hash != *hash) {
                    continue;
                }
                if meta.transactions.is_empty() || !log_filter.bloom().admits(&meta.bloom) {
                    continue;
                }
                let block_logs = self.shared_block_logs(subscription, &head.hash, &meta).await?;
                let retracted = if presence.removed() {
                    Some(self.shared.retracted_logs(&head.hash, &block_logs))
                } else {
                    None
                };
                rows.append_block(ext, log_filter, &block_logs, retracted.as_deref())?;
            }
        }
        rows.check(ext)?;
        for row in &rows.rows {
            send_raw(sink, row, ext).await?;
        }
        Ok(next_floor)
    }

    async fn shared_route(
        &self,
        subscription: &Subscription,
        previous: &Head,
        next: &Head,
    ) -> Result<Arc<Route>, RpcError> {
        let old =
            if previous.number != 0 || !previous.hash.is_zero() { Some(*previous) } else { None };
        let key = RouteKey {
            previous: old.map(|head| (head.number, head.hash)),
            next: (next.number, next.hash),
        };
        let target = *next;
        let clock = self.clock;
        self.shared
            .routes
            .load_or_read(key, subscription, || {
                let calls = self.calls.clone();
                move || {
                    route::to(&calls, old.as_ref(), &target, 0, SHARED_ROUTE_MAX_BYTES, clock)
                        .map(cost_route)
                }
            })
            .await
    }

    async fn shared_header(
        &self,
        subscription: &Subscription,
        native: &H256,
    ) -> Result<Arc<RawValue>, RpcError> {
        let block = *native;
        self.shared
            .headers
            .load_or_spawn(block, subscription, || {
                let calls = self.calls.clone();
                let neutral = neutral_extensions(calls.memo.serving());
                async move {
                    let value = block::header(&calls, &neutral, &block).await?;
                    serde_json::value::to_raw_value(&value)
                        .map(cost_raw_value)
                        .map_err(RpcError::Encode)
                }
            })
            .await
    }

    async fn shared_log_meta(
        &self,
        subscription: &Subscription,
        native: &H256,
    ) -> Result<Arc<BlockMeta>, RpcError> {
        let block = *native;
        self.shared
            .log_meta
            .load_or_read(block, subscription, || {
                let calls = self.calls.clone();
                move || load_block_log_meta(&calls, &block).map(cost_block_meta)
            })
            .await
    }

    async fn shared_block_logs(
        &self,
        subscription: &Subscription,
        native: &H256,
        meta: &Arc<BlockMeta>,
    ) -> Result<Arc<BlockLogs>, RpcError> {
        let block = *native;
        self.shared
            .logs
            .load_or_read(block, subscription, || {
                let calls = self.calls.clone();
                let meta = Arc::clone(meta);
                move || {
                    let loaded = load_block_logs(&calls, &block, &meta)?;
                    let cost = loaded.included_bytes;
                    Ok((Arc::new(loaded), cost))
                }
            })
            .await
    }

    async fn shared_pending(
        &self,
        subscription: &Subscription,
        event: &ReadyEvent,
    ) -> Result<Arc<[Box<RawValue>]>, RpcError> {
        let key = PendingKey { at: event.at, hash: event.hash };
        self.shared
            .pending
            .load_or_spawn(key, subscription, || {
                let calls = self.calls.clone();
                let block = event.at;
                let extrinsic = Arc::clone(&event.extrinsic);
                let neutral = neutral_extensions(calls.memo.serving());
                async move {
                    let transactions =
                        submit::filtered(&calls, &neutral, &block, &[extrinsic.as_ref()]).await?;
                    encode_tx_hashes(&transactions).map(cost_tx_hashes)
                }
            })
            .await
    }

    async fn shared_sync_progress(
        &self,
        subscription: &Subscription,
        best: &H256,
    ) -> Result<Arc<RawValue>, RpcError> {
        self.shared
            .sync_progress
            .load_or_spawn(*best, subscription, || {
                let pool = Arc::clone(self.calls.memo.serving());
                let system = Arc::clone(&self.system);
                async move {
                    let _permit_guard = concurrency::owned_permit(&pool).await;
                    let state = system.sync_state().await.map_err(|_error| {
                        RpcError::from(EthError::Internal("fetch sync state failed"))
                    })?;
                    serde_json::value::to_raw_value(&Progress {
                        starting_block: state.starting_block,
                        current_block: state.current_block,
                        highest_block: Some(state.highest_block),
                    })
                    .map(cost_raw_value)
                    .map_err(RpcError::Encode)
                }
            })
            .await
    }

    async fn log_bounds(
        &self,
        ext: &Extensions,
        log_filter: &Arc<Filter>,
        created: u32,
    ) -> Result<(u32, Option<u32>), RpcError> {
        let fixed_first = match log_filter.lower_bound() {
            None | Some(BlockNumberOrHash::Earliest) => Some(0),
            Some(
                BlockNumberOrHash::Latest
                | BlockNumberOrHash::Pending
                | BlockNumberOrHash::Finalized
                | BlockNumberOrHash::Safe,
            ) => Some(created),
            Some(
                BlockNumberOrHash::Number(_) | BlockNumberOrHash::Hash { hash: _, canonical: _ },
            ) => None,
        };
        if let (Some(first), None) = (fixed_first, log_filter.upper_bound()) {
            return Ok((first, None));
        }
        let bounds_calls = self.calls.clone();
        let filter_bounds = Arc::clone(log_filter);
        concurrency::read(ext, move || {
            let info = bounds_calls.client.info();
            let first =
                logs::lower_bound(&bounds_calls, &info, filter_bounds.lower_bound(), created)?;
            let last = if let Some(to) = filter_bounds.upper_bound() {
                let (height, hash) = logs::bound(&bounds_calls, &info, Some(to))?;
                if hash.is_some() { Some(height) } else { Some(height.min(info.best_number)) }
            } else {
                None
            };
            Ok((first, last))
        })
        .await
    }

    async fn send_sync(
        &self,
        ext: &Extensions,
        sink: &SubscriptionSink,
        status: SyncStatus,
    ) -> Result<(), RpcError> {
        match status {
            SyncStatus::Synced => send_raw(sink, &self.shared.synced_json, ext).await,
            SyncStatus::Syncing => {
                let subscription = ext
                    .get::<Arc<Subscription>>()
                    .expect("acceptance installs the subscription admission");

                let best = self.calls.client.info().best_hash;
                let progress = self.shared_sync_progress(subscription, &best).await?;
                send_raw(sink, &progress, ext).await
            }
        }
    }
}

fn cost_route(route: Route) -> (Arc<Route>, usize) {
    let cost = size_of::<Route>().saturating_add(
        route
            .enacted
            .capacity()
            .saturating_add(route.retracted.capacity())
            .saturating_mul(size_of::<Head>()),
    );
    (Arc::new(route), cost)
}

fn cost_raw_value(raw: Box<RawValue>) -> (Arc<RawValue>, usize) {
    let cost = raw.get().len().saturating_add(size_of::<Arc<RawValue>>());
    (Arc::<RawValue>::from(raw), cost)
}

fn cost_block_meta(meta: BlockMeta) -> (Arc<BlockMeta>, usize) {
    let cost = size_of::<BlockMeta>()
        .saturating_add(meta.transactions.len().saturating_mul(size_of::<H256>()));
    (Arc::new(meta), cost)
}

fn cost_tx_hashes(rows: Arc<[Box<RawValue>]>) -> (Arc<[Box<RawValue>]>, usize) {
    let cost = rows
        .iter()
        .map(|row| row.get().len())
        .sum::<usize>()
        .saturating_add(rows.len().saturating_mul(size_of::<Box<RawValue>>()));
    (rows, cost)
}

fn encode_tx_hashes(transactions: &[TransactionV3]) -> Result<Arc<[Box<RawValue>]>, RpcError> {
    let mut encoded = Vec::with_capacity(transactions.len());
    for transaction in transactions {
        encoded
            .push(serde_json::value::to_raw_value(&transaction.hash()).map_err(RpcError::Encode)?);
    }
    Ok(Arc::<[Box<RawValue>]>::from(encoded))
}

fn load_block_log_meta(calls: &RuntimeCalls, native: &H256) -> Result<BlockMeta, RpcError> {
    let native_header = calls
        .client
        .header(*native)
        .map_err(|source| EthError::Read {
            message: "Fetch log range header failed",
            source: Box::new(source),
        })?
        .ok_or(EthError::MissingHeader)?;
    receipt::block_meta(calls, native, &native_header)
}

fn load_block_logs(
    calls: &RuntimeCalls,
    native: &H256,
    meta: &BlockMeta,
) -> Result<BlockLogs, RpcError> {
    let mut entries = Vec::new();
    receipt::visit_logs(calls, native, meta, |log| {
        let raw = serde_json::value::to_raw_value(&log.json(LogInclusion::Included))
            .map_err(RpcError::Encode)?;
        let removed_offset =
            raw.get().find(REMOVED_FALSE).expect("serialized Ethereum log carries removed:false");
        entries.push(SharedLog {
            address: log.source.address,
            topics: log.source.topics.clone(),
            included: Arc::<RawValue>::from(raw),
            removed_offset,
        });
        Ok(())
    })?;
    let mut included_bytes = size_of::<BlockLogs>()
        .saturating_add(entries.capacity().saturating_mul(size_of::<SharedLog>()));
    for entry in &entries {
        included_bytes = included_bytes
            .saturating_add(entry.topics.capacity().saturating_mul(size_of::<H256>()))
            .saturating_add(entry.included.get().len());
    }
    Ok(BlockLogs { entries, included_bytes, retracted: Mutex::new(None) })
}

fn gap(error: &broadcast::error::RecvError) -> RpcError {
    let message = match error {
        broadcast::error::RecvError::Lagged(_) => "subscription lagged behind chain events",
        broadcast::error::RecvError::Closed => "subscription event stream closed",
    };
    RpcError::from(EthError::Internal(message))
}

async fn send_raw(
    sink: &SubscriptionSink,
    raw: &RawValue,
    ext: &Extensions,
) -> Result<(), RpcError> {
    let gate = ext.get::<Arc<NotificationGate>>().map(Arc::as_ref);
    match subscriptions::send_gated(sink, raw, gate, logs::TIMEOUT).await {
        SendOutcome::Sent => Ok(()),
        SendOutcome::Closed => {
            Err(RpcError::from(EthError::Internal("Ethereum subscription closed")))
        }
        SendOutcome::TimedOut => Err(RpcError::from(EthError::Internal(
            "Ethereum subscription notification budget exhausted",
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_block_logs(seed: u8, data_len: usize) -> (BlockLogs, String) {
        let source = ethereum::Log {
            address: H160::repeat_byte(seed),
            topics: vec![H256::repeat_byte(seed), H256::repeat_byte(seed.wrapping_add(1))],
            data: vec![seed; data_len],
        };
        let log = receipt::Log {
            source: &source,
            transaction_hash: H256::repeat_byte(seed),
            transaction_index: 2,
            log_index: 7,
            transaction_log_index: 1,
            block_hash: H256::repeat_byte(seed),
            block_number: sp_core::U256::from(seed),
        };
        let included = serde_json::value::to_raw_value(&log.json(LogInclusion::Included)).unwrap();
        let expected_removed = serde_json::to_string(&log.json(LogInclusion::Removed)).unwrap();
        let removed_offset = included.get().find(REMOVED_FALSE).unwrap();
        let included_bytes = size_of::<BlockLogs>() + size_of::<SharedLog>() + included.get().len();
        let block_logs = BlockLogs {
            entries: vec![SharedLog {
                address: source.address,
                topics: source.topics,
                included: Arc::<RawValue>::from(included),
                removed_offset,
            }],
            included_bytes,
            retracted: Mutex::new(None),
        };
        (block_logs, expected_removed)
    }

    #[test]
    fn retracted_log_json_matches_serde_byte_for_byte() {
        let memory = Arc::new(Budget::try_new(64 << 20).unwrap());
        let (block_logs, expected) = make_block_logs(0x42, 4);
        let shared = SharedEthFeeds::within(&memory, MAX_LOG_CACHE_BYTES);
        let retracted = shared.retracted_logs(&H256::repeat_byte(0x42), &block_logs);
        assert_eq!(retracted[0].get(), expected);
    }

    #[test]
    fn byte_bounded_log_cache_evicts_and_skips_oversized_blocks_including_retracted() {
        let memory = Arc::new(Budget::try_new(64 << 20).unwrap());
        let cap = 2048_usize;
        let shared = SharedEthFeeds::within(&memory, cap);

        // Insert several blocks whose cumulative size exceeds `cap`: LRU evicts to keep bytes <= cap.
        for seed in 1..=6_u8 {
            let key = H256::repeat_byte(seed);
            let block = Arc::new(make_block_logs(seed, 64).0);
            let cost = block.included_bytes;
            let Claim::Lead { guard, receiver: _ } = shared.logs.claim(key) else {
                panic!("expected cold cache lead for seed {seed}");
            };
            guard.complete(Ok((Arc::clone(&block), cost)));
            let used = usize::try_from(shared.logs.completed.budget().used()).unwrap();
            assert!(used <= cap, "canonical insert exceeded byte cap: {used} > {cap}");
            let _retracted = shared.retracted_logs(&key, &block);
            let used_after = usize::try_from(shared.logs.completed.budget().used()).unwrap();
            assert!(used_after <= cap, "retracted charge exceeded byte cap: {used_after} > {cap}");
        }
        assert!(memory.remaining() < memory.limit(), "shared eth feeds must charge root budget");
        assert!(
            shared.logs.completed.lookup(0, &FeedKey(H256::repeat_byte(1))).is_none(),
            "oldest blocks must evict under cap"
        );

        // A single block larger than `cap` is returned to callers without being retained in cache.
        let huge_key = H256::repeat_byte(99);
        let huge = Arc::new(make_block_logs(99, 2000).0);
        assert!(huge.included_bytes > cap);
        let before_bytes = shared.logs.completed.budget().used();
        let Claim::Lead { guard, receiver: mut rx } = shared.logs.claim(huge_key) else {
            panic!("expected cold lead for oversized block");
        };
        let huge_cost = huge.included_bytes;
        guard.complete(Ok((Arc::clone(&huge), huge_cost)));
        assert!(matches!(rx.borrow_and_update().as_ref(), Some(FlightOutcome::Ready(_))));
        assert_eq!(shared.logs.completed.budget().used(), before_bytes);
        assert!(matches!(shared.logs.claim(huge_key), Claim::Lead { guard: _, receiver: _ }));
    }
}
