use core::hash::{BuildHasherDefault, Hash};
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
use schnellru::{ByLength, LruMap};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use shukuzo_core::memory::Charge;
use sp_blockchain::HeaderBackend as _;
use sp_core::{H160, H256};
use tokio::sync::{Semaphore, broadcast, watch};

use crate::rpc::answer::Response;
use crate::rpc::concurrency::{self, Connection, Subscription};
use crate::rpc::eth::filters::route::{self, Head, Route};
use crate::rpc::eth::logs::{self, Bloom, Filter};
use crate::rpc::eth::receipt::{self, BlockMeta, LogInclusion};
use crate::rpc::eth::{EthError, block, submit};
use crate::rpc::remote::services::{ReadyEvent, RemotePool, RemoteSystem};
use crate::rpc::{RpcError, RuntimeCalls};

const HEAD_CACHE_BLOCKS: u32 = 64;
const LOG_META_CACHE_BLOCKS: u32 = 64;
const LOGS_CACHE_BLOCKS: u32 = 64;
const MAX_LOG_CACHE_BYTES: usize = 16 << 20;
const SHARED_ROUTE_MAX_BYTES: usize = 16 << 20;
const ROUTE_CACHE_ENTRIES: u32 = 64;
const PENDING_CACHE_ENTRIES: u32 = 256;
const SYNC_CACHE_ENTRIES: u32 = 4;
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

struct CacheEntries<K, V> {
    completed: LruMap<K, (V, usize), ByLength>,
    in_flight:
        HashMap<K, watch::Receiver<Option<FlightOutcome<V>>>, BuildHasherDefault<DefaultHasher>>,
    max_entries: usize,
    max_bytes: usize,
    used_bytes: usize,
}

impl<K: Clone + Eq + Hash, V: Clone> CacheEntries<K, V> {
    fn evict_to_fit(&mut self, incoming_entries: usize, incoming_bytes: usize) {
        // Bound: removes at most `self.completed.len()` entries until capacity and byte caps hold.
        while !self.completed.is_empty()
            && (self.completed.len().saturating_add(incoming_entries) > self.max_entries
                || self.used_bytes.saturating_add(incoming_bytes) > self.max_bytes)
        {
            let Some((_, (_, evicted))) = self.completed.pop_oldest() else { break };
            self.used_bytes = self.used_bytes.saturating_sub(evicted);
        }
    }

    fn insert(&mut self, key: K, value: V, cost_bytes: usize) {
        if cost_bytes > self.max_bytes || self.max_entries == 0 {
            return;
        }
        if let Some((_, previous)) = self.completed.remove(&key) {
            self.used_bytes = self.used_bytes.saturating_sub(previous);
        }
        self.evict_to_fit(1, cost_bytes);
        if self.used_bytes.saturating_add(cost_bytes) > self.max_bytes {
            return;
        }
        let _ = self.completed.insert(key, (value, cost_bytes));
        self.used_bytes = self.used_bytes.saturating_add(cost_bytes);
    }
}

/// Bounded single-flight LRU cache shared across concurrent Ethereum subscriptions.
struct SharedCache<K, V> {
    state: Mutex<CacheEntries<K, V>>,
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
                {
                    let mut state = self.cache.state.lock();
                    state.insert(self.key.clone(), value.clone(), cost_bytes);
                    let _ = state.in_flight.remove(&self.key);
                }
                if let Some(sender) = self.sender.take() {
                    // reason: all waiters may have disconnected before the leader completed.
                    sender.send(Some(FlightOutcome::Ready(value))).unwrap_or(());
                }
            }
            Err(error) => {
                let _ = self.cache.state.lock().in_flight.remove(&self.key);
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
            let _ = self.cache.state.lock().in_flight.remove(&self.key);
            let error = ErrorObjectOwned::from(RpcError::from(EthError::Internal(
                "subscription work aborted",
            )));
            // reason: fail any waiting subscribers cleanly if the neutral task panicked or aborted.
            sender.send(Some(FlightOutcome::Failed(Arc::new(error)))).unwrap_or(());
        }
    }
}

impl<K: Clone + Eq + Hash + Send + 'static, V: Clone + Send + Sync + 'static> SharedCache<K, V> {
    fn by_entries(max_entries: u32) -> Arc<Self> {
        Self::with_limits(max_entries, usize::MAX)
    }

    fn with_limits(max_entries: u32, max_bytes: usize) -> Arc<Self> {
        let cap = usize::try_from(max_entries).expect("cache entry cap fits usize");
        Arc::new(Self {
            state: Mutex::new(CacheEntries {
                completed: LruMap::new(ByLength::new(max_entries)),
                in_flight: HashMap::with_hasher(BuildHasherDefault::new()),
                max_entries: cap,
                max_bytes,
                used_bytes: 0,
            }),
        })
    }

    fn clear_completed(&self) {
        let mut state = self.state.lock();
        state.completed.clear();
        state.used_bytes = 0;
    }

    fn claim(self: &Arc<Self>, key: K) -> Claim<K, V> {
        let mut state = self.state.lock();
        if let Some((cached, _)) = state.completed.get(&key) {
            return Claim::Hit(cached.clone());
        }
        match state.in_flight.entry(key.clone()) {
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
        pool: &Arc<Semaphore>,
        make_work: W,
    ) -> Result<V, RpcError> {
        self.load_or_spawn(key, subscription, || {
            let neutral = neutral_extensions(pool);
            let work = make_work();
            async move { concurrency::subscription_read(&neutral, work).await }
        })
        .await
    }

    fn charge_extra(&self, key: &K, extra_bytes: usize) -> bool {
        let mut state = self.state.lock();
        let max_bytes = state.max_bytes;
        if extra_bytes > max_bytes {
            return false;
        }
        let Some((_, current)) = state.completed.get(key) else { return false };
        let old = *current;
        let Some(updated) = old.checked_add(extra_bytes) else { return false };
        if updated > max_bytes {
            let _ = state.completed.remove(key);
            state.used_bytes = state.used_bytes.saturating_sub(old);
            return false;
        }
        *current = updated;
        state.used_bytes = state.used_bytes.saturating_add(extra_bytes);
        state.evict_to_fit(0, 0);
        true
    }
}

fn neutral_extensions(pool: &Arc<Semaphore>) -> Extensions {
    let mut ext = Extensions::new();
    let _ = ext.insert(Arc::new(Subscription::new(None, Arc::clone(pool))));
    ext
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
    fn with_log_cache_bytes(log_cache_bytes: usize) -> Self {
        let synced_raw =
            serde_json::value::to_raw_value(&false).expect("boolean false serializes infallibly");
        Self {
            routes: SharedCache::by_entries(ROUTE_CACHE_ENTRIES),
            headers: SharedCache::by_entries(HEAD_CACHE_BLOCKS),
            log_meta: SharedCache::by_entries(LOG_META_CACHE_BLOCKS),
            logs: SharedCache::with_limits(LOGS_CACHE_BLOCKS, log_cache_bytes),
            pending: SharedCache::by_entries(PENDING_CACHE_ENTRIES),
            sync_progress: SharedCache::by_entries(SYNC_CACHE_ENTRIES),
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
    Blocks { previous: Head, updates: broadcast::Receiver<(u32, H256)> },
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
    bloom: Bloom,
}

impl LogCollector {
    fn started(clock: fn() -> Instant, filter: &Filter) -> Self {
        Self {
            rows: Vec::new(),
            bytes: 2,
            deadline: logs::Output::started(clock, &Filter::ALL),
            bloom: filter.bloom(),
        }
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
    let mut module = RpcModule::new(Subscriptions {
        calls,
        pool,
        system,
        local,
        clock,
        shared: SharedEthFeeds::with_log_cache_bytes(MAX_LOG_CACHE_BYTES),
    });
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
            pending.reject(ErrorObjectOwned::from(RpcError::ChargeAnswer(error))).await;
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
        Err(error) => SubscriptionCloseResponse::NotifErr(SubscriptionMessage::from(String::from(
            ErrorObjectOwned::from(error).message(),
        ))),
    }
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
                Ok((Feed::Blocks { previous, updates }, filter))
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
                    drop(subscription.admit().await);
                    let hashes = self.shared_pending(subscription, &event).await?;
                    for hash in hashes.iter() {
                        send_raw(sink, hash).await?;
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
            Feed::Blocks { mut previous, mut updates } => {
                let mut delivered = None;
                // Bound: One head per pass until a gap, closure or cancellation.
                loop {
                    let (number, hash) = updates.recv().await.map_err(|error| gap(&error))?;
                    let next = Head { number, hash };
                    delivered = self.blocks(&previous, &next, delivered, filter, ext, sink).await?;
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
        filter: Option<&Arc<Filter>>,
        ext: &Extensions,
        sink: &SubscriptionSink,
    ) -> Result<Option<u32>, RpcError> {
        let subscription =
            ext.get::<Arc<Subscription>>().expect("acceptance installs the subscription admission");
        let rows = match filter {
            Some(filter) => {
                subscription.start_update();
                Some((filter, LogCollector::started(self.clock, filter)))
            }
            None => None,
        };
        drop(subscription.admit().await);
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
        let Some((log_filter, mut rows)) = rows else {
            for head in &path.enacted {
                let raw = self.shared_header(subscription, &head.hash).await?;
                if !response.fits(raw.get().len()) {
                    return Err(RpcError::Exceeded { maximum: response.maximum() });
                }
                send_raw(sink, &raw).await?;
            }
            return Ok(next_floor);
        };
        let (first, last) = self.log_bounds(ext, log_filter).await?;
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
                if meta.transactions.is_empty() || !rows.bloom.admits(&meta.bloom) {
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
            send_raw(sink, row).await?;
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
            .load_or_read(key, subscription, self.calls.memo.serving(), || {
                let calls = self.calls.clone();
                move || {
                    route::to(&calls, old.as_ref(), &target, 0, SHARED_ROUTE_MAX_BYTES, clock)
                        .map(|route| (Arc::new(route), 1))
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
                        .map(|raw| (Arc::<RawValue>::from(raw), 1))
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
            .load_or_read(block, subscription, self.calls.memo.serving(), || {
                let calls = self.calls.clone();
                move || load_block_log_meta(&calls, &block).map(|meta| (Arc::new(meta), 1))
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
            .load_or_read(block, subscription, self.calls.memo.serving(), || {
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
                    encode_tx_hashes(&transactions).map(|rows| (rows, 1))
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
                    .map(|raw| (Arc::<RawValue>::from(raw), 1))
                    .map_err(RpcError::Encode)
                }
            })
            .await
    }

    async fn log_bounds(
        &self,
        ext: &Extensions,
        log_filter: &Arc<Filter>,
    ) -> Result<(u32, Option<u32>), RpcError> {
        if log_filter.lower_bound().is_none() && log_filter.upper_bound().is_none() {
            return Ok((0, None));
        }
        let bounds_calls = self.calls.clone();
        let filter_bounds = Arc::clone(log_filter);
        concurrency::subscription_read(ext, move || {
            let info = bounds_calls.client.info();
            let first = if let Some(from) = filter_bounds.lower_bound() {
                logs::bound(&bounds_calls, &info, Some(from))?.0
            } else {
                0
            };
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
            SyncStatus::Synced => {
                self.shared.sync_progress.clear_completed();
                send_raw(sink, &self.shared.synced_json).await
            }
            SyncStatus::Syncing => {
                let subscription = ext
                    .get::<Arc<Subscription>>()
                    .expect("acceptance installs the subscription admission");
                drop(subscription.admit().await);

                let best = self.calls.client.info().best_hash;
                let progress = self.shared_sync_progress(subscription, &best).await?;
                send_raw(sink, &progress).await
            }
        }
    }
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

async fn send_raw(sink: &SubscriptionSink, raw: &RawValue) -> Result<(), RpcError> {
    let message = SubscriptionMessage::new(sink.method_name(), sink.subscription_id(), &raw)
        .map_err(RpcError::Encode)?;
    let Ok(()) = sink.send_timeout(message, logs::TIMEOUT).await else {
        return Err(RpcError::from(EthError::Internal("Ethereum subscription delivery failed")));
    };
    Ok(())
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
        let (block_logs, expected) = make_block_logs(0x42, 4);
        let shared = SharedEthFeeds::with_log_cache_bytes(MAX_LOG_CACHE_BYTES);
        let retracted = shared.retracted_logs(&H256::repeat_byte(0x42), &block_logs);
        assert_eq!(retracted[0].get(), expected);
    }

    #[test]
    fn byte_bounded_log_cache_evicts_and_skips_oversized_blocks_including_retracted() {
        let cap = 2048_usize;
        let shared = SharedEthFeeds::with_log_cache_bytes(cap);

        // Insert several blocks whose cumulative size exceeds `cap`: LRU evicts to keep bytes <= cap.
        for seed in 1..=6_u8 {
            let key = H256::repeat_byte(seed);
            let block = Arc::new(make_block_logs(seed, 64).0);
            let cost = block.included_bytes;
            let Claim::Lead { guard, receiver: _ } = shared.logs.claim(key) else {
                panic!("expected cold cache lead for seed {seed}");
            };
            guard.complete(Ok((Arc::clone(&block), cost)));
            let used = shared.logs.state.lock().used_bytes;
            assert!(used <= cap, "canonical insert exceeded byte cap: {used} > {cap}");
            let _retracted = shared.retracted_logs(&key, &block);
            let used_after = shared.logs.state.lock().used_bytes;
            assert!(used_after <= cap, "retracted charge exceeded byte cap: {used_after} > {cap}");
        }
        assert!(shared.logs.state.lock().completed.len() < 6, "oldest blocks must evict under cap");

        // A single block larger than `cap` is returned to callers without being retained in cache.
        let huge_key = H256::repeat_byte(99);
        let huge = Arc::new(make_block_logs(99, 2000).0);
        assert!(huge.included_bytes > cap);
        let before_bytes = shared.logs.state.lock().used_bytes;
        let Claim::Lead { guard, receiver: mut rx } = shared.logs.claim(huge_key) else {
            panic!("expected cold lead for oversized block");
        };
        let huge_cost = huge.included_bytes;
        guard.complete(Ok((Arc::clone(&huge), huge_cost)));
        assert!(matches!(rx.borrow_and_update().as_ref(), Some(FlightOutcome::Ready(_))));
        assert_eq!(shared.logs.state.lock().used_bytes, before_bytes);
        assert!(matches!(shared.logs.claim(huge_key), Claim::Lead { .. }));
    }
}
