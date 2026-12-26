//! Shared zero-reencode Substrate subscriptions (`chain_subscribe*`, `state_subscribe*`).
//!
//! Each head, runtime-version, and storage feed is encoded once per block in `RemoteClient` and
//! fanned out as a shared `Arc<RawValue>` (or pre-encoded storage diff batch) so subscribers only
//! wrap their own JSON-RPC notification envelope. All initial snapshots run asynchronously off the
//! connection event-loop threads.

use core::time::Duration;
use std::sync::Arc;

use futures::stream::{self, BoxStream};
use futures::{StreamExt as _, future};
use jsonrpsee::core::RegisterMethodError;
use jsonrpsee::core::server::{
    SendTimeoutError, SubscriptionCloseResponse, SubscriptionMessage, SubscriptionSink,
};
use jsonrpsee::types::ErrorObjectOwned;
use jsonrpsee::{PendingSubscriptionSink, RpcModule};
use sc_rpc_api::{DenyUnsafe, state};
use serde_json::value::RawValue;
use shukuzo_core::memory::{Budget, Charge};
use sp_core::storage::StorageKey;
use tokio::sync::broadcast;

use crate::rpc::RpcError;
use crate::rpc::answer::{Response, ResponseLimit};
use crate::rpc::concurrency::{self, Connection, Subscription};
use crate::rpc::remote::client::{
    self, BlockTopChanges, HeadFeedKind, RemoteClient, StorageSnapshotError,
};
use crate::rpc::server::{
    AdmitOutcome, Entries, Entry, NotificationGate, NotificationPermit, call,
};

/// Result of admitting and delivering one gated subscription notification.
pub(crate) enum SendOutcome {
    Sent,
    Closed,
    TimedOut,
}

#[derive(serde::Deserialize)]
struct StorageSubscriptionParams {
    keys: Option<Vec<StorageKey>>,
}

/// A feed of Substrate whose notifications are the same for every subscriber.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Feed {
    Heads(HeadFeedKind),
    RuntimeVersion,
}

/// The results of a feed's notifications, each encoded once for all its subscribers. They end
/// where the subscriber fell behind the feed.
pub(crate) type Notifications = BoxStream<'static, Arc<RawValue>>;

impl Feed {
    /// The method its notifications name.
    pub(crate) const fn notification(self) -> &'static str {
        match self {
            Self::Heads(HeadFeedKind::New) => "chain_newHead",
            Self::Heads(HeadFeedKind::All) => "chain_allHead",
            Self::Heads(HeadFeedKind::Finalized) => "chain_finalizedHead",
            Self::RuntimeVersion => "state_runtimeVersion",
        }
    }

    /// What is current, where it can be read, and every change after it.
    pub(crate) async fn open(
        self,
        client: &Arc<RemoteClient>,
    ) -> Result<Notifications, Box<ErrorObjectOwned>> {
        match self {
            Self::Heads(kind) => {
                let (hash, cached, updates) = client.subscribe_head_feed(kind);
                let initial = match cached {
                    Some(header) => Some(header),
                    None => client.load_initial_header(kind, &hash).await,
                };
                let mut skip = initial.as_ref().map(|header| header.hash);
                Ok(notifications(initial.map(|header| header.json), updates, move |header| {
                    let sent = skip.take().is_some_and(|sent| sent == header.hash);
                    if sent { None } else { Some(header.json) }
                }))
            }
            Self::RuntimeVersion => {
                let (best, cached, updates) = client.subscribe_runtime_version();
                let mut current = match cached {
                    Some(version) => version,
                    None => client
                        .load_initial_runtime_version(&best)
                        .await
                        .map_err(|error| Box::new(state_client_error(error)))?,
                };
                Ok(notifications(Some(Arc::clone(&current.json)), updates, move |version| {
                    if version.code_hash == current.code_hash
                        || version.json.get() == current.json.get()
                    {
                        return None;
                    }
                    current = version;
                    Some(Arc::clone(&current.json))
                }))
            }
        }
    }
}

fn notifications<
    T: Clone + Send + 'static,
    F: FnMut(T) -> Option<Arc<RawValue>> + Send + 'static,
>(
    initial: Option<Arc<RawValue>>,
    updates: broadcast::Receiver<T>,
    mut accept: F,
) -> Notifications {
    let changes = stream::unfold(updates, async |mut feed| {
        let update = feed.recv().await.ok()?;
        Some((update, feed))
    });
    stream::iter(initial)
        .chain(changes.filter_map(move |update| future::ready(accept(update))))
        .boxed()
}

/// The methods that open and end the subscriptions to a [`Feed`], under all the SDK's names.
pub(crate) fn entries(client: &Arc<RemoteClient>) -> Entries {
    let feeds: &[(_, &[_], &[_])] = &[
        (
            Feed::Heads(HeadFeedKind::New),
            &["chain_subscribeNewHeads", "chain_subscribeNewHead", "subscribe_newHead"],
            &["chain_unsubscribeNewHeads", "chain_unsubscribeNewHead", "unsubscribe_newHead"],
        ),
        (
            Feed::Heads(HeadFeedKind::All),
            &["chain_subscribeAllHeads"],
            &["chain_unsubscribeAllHeads"],
        ),
        (
            Feed::Heads(HeadFeedKind::Finalized),
            &["chain_subscribeFinalizedHeads", "chain_subscribeFinalisedHeads"],
            &["chain_unsubscribeFinalizedHeads", "chain_unsubscribeFinalisedHeads"],
        ),
        (
            Feed::RuntimeVersion,
            &["state_subscribeRuntimeVersion", "chain_subscribeRuntimeVersion"],
            &["state_unsubscribeRuntimeVersion", "chain_unsubscribeRuntimeVersion"],
        ),
    ];
    let mut entries = Entries::new();
    for (feed, follow, unfollow) in feeds {
        entries.extend(
            follow
                .iter()
                .map(|name| (*name, Entry::Follow { client: Arc::clone(client), feed: *feed })),
        );
        entries.extend(unfollow.iter().map(|name| (*name, Entry::Unfollow(*feed))));
    }
    entries
}

/// `state_subscribeStorage`, whose notifications differ by the keys each subscriber names.
pub(crate) fn module(client: Arc<RemoteClient>) -> Result<RpcModule<()>, RegisterMethodError> {
    let mut rpc = RpcModule::new(client);
    register_storage(&mut rpc)?;
    Ok(rpc.remove_context())
}

fn register_storage(rpc: &mut RpcModule<Arc<RemoteClient>>) -> Result<(), RegisterMethodError> {
    let _ = rpc.register_subscription(
        "state_subscribeStorage",
        "state_storage",
        "state_unsubscribeStorage",
        async |params, pending, client, ext| {
            let deny_unsafe = ext.get::<DenyUnsafe>().copied().unwrap_or(DenyUnsafe::Yes);
            let limit = ResponseLimit::find(&ext);
            let admission = ext.get::<Connection>().cloned().map(Connection::subscription);
            let gate = ext.get::<Arc<NotificationGate>>().cloned();
            let root = match ext.get::<Response>() {
                Some(response) => Some(Arc::clone(response.root())),
                None => gate.as_ref().map(|gate| Arc::clone(gate.root())),
            };
            // Keep `ext` (and its input `Charge`) alive through parameter deserialization.
            let text = params.as_str().unwrap_or("");
            let mut watched = match charge_keys(text, root.as_ref()).await {
                Ok(charge) => charge,
                Err(error) => {
                    pending.reject(ErrorObjectOwned::from(error)).await;
                    return SubscriptionCloseResponse::None;
                }
            };
            let parsed = crate::rpc::parameters(&params, |sequence| {
                Ok(StorageSubscriptionParams { keys: sequence.optional_next().map_err(Box::new)? })
            });
            drop(params);
            drop(ext);
            let keys = match parsed {
                Ok(StorageSubscriptionParams { keys }) => keys,
                Err(error) => {
                    pending.reject(*error).await;
                    return SubscriptionCloseResponse::None;
                }
            };
            let held: usize =
                keys.iter().flatten().map(|key| size_of::<StorageKey>() + key.0.capacity()).sum();
            if let Some(watched) = &mut watched {
                watched.shrink(watched.bytes() - held);
            }
            match keys {
                None => {
                    serve_storage_wildcard(client.as_ref(), deny_unsafe, gate.as_deref(), pending)
                        .await
                }
                Some(keys) if keys.is_empty() => {
                    let limit = limit.expect("dispatch installs the response limit");
                    serve_storage_empty(client.as_ref(), limit, gate.as_deref(), pending).await
                }
                Some(keys) => {
                    let limit = limit.expect("dispatch installs the response limit");
                    serve_storage_filtered(
                        Arc::clone(client.as_ref()),
                        limit,
                        admission,
                        gate,
                        root,
                        Watched { keys, held: watched },
                        pending,
                    )
                    .await
                }
            }
        },
    )?;
    Ok(())
}

async fn serve_storage_wildcard(
    client: &RemoteClient,
    deny_unsafe: DenyUnsafe,
    gate: Option<&NotificationGate>,
    pending: PendingSubscriptionSink,
) -> SubscriptionCloseResponse {
    if let Err(error) = deny_unsafe.check_if_safe() {
        pending.reject(ErrorObjectOwned::from(error)).await;
        return SubscriptionCloseResponse::None;
    }
    let mut updates = client.subscribe_storage_wildcard();
    let Ok(sink) = pending.accept().await else { return SubscriptionCloseResponse::None };
    // Bound: exits when the subscriber closes, unsubscribes, or lags past the feed's capacity.
    loop {
        let changes = tokio::select! {
            biased;
            () = sink.closed() => return SubscriptionCloseResponse::None,
            changes = updates.recv() => changes,
        };
        let Ok(changes) = changes else { return SubscriptionCloseResponse::None };
        let timeout = crate::sockets::KEEPALIVE_TIMEOUT;
        let sent = send_gated(&sink, changes.as_raw(), gate, timeout).await;
        if !matches!(sent, SendOutcome::Sent) {
            return SubscriptionCloseResponse::None;
        }
    }
}

fn state_client_error(error: Box<sp_blockchain::Error>) -> ErrorObjectOwned {
    ErrorObjectOwned::from(state::Error::Client(error))
}

async fn serve_storage_empty(
    client: &RemoteClient,
    limit: ResponseLimit,
    gate: Option<&NotificationGate>,
    pending: PendingSubscriptionSink,
) -> SubscriptionCloseResponse {
    let block = client.storage_snapshot_head();
    let initial = client::encode_empty_storage_change_set(&block);
    if !limit.fits(initial.get().len()) {
        pending
            .reject(ErrorObjectOwned::from(RpcError::Exceeded { maximum: limit.maximum() }))
            .await;
        return SubscriptionCloseResponse::None;
    }
    let wire_len = call::notification_wire_len(
        pending.method_name(),
        &pending.subscription_id(),
        initial.get().len(),
    );
    let permit = match admit_initial(gate, call::notification_charge_bytes(wire_len)).await {
        Ok(permit) => permit,
        Err(error) => {
            pending.reject(ErrorObjectOwned::from(error)).await;
            return SubscriptionCloseResponse::None;
        }
    };
    let Ok(sink) = pending.accept().await else { return SubscriptionCloseResponse::None };
    let message = notification_message(&sink, &initial);
    drop(initial);
    let sent = send_message(&sink, message, permit, gate, crate::sockets::KEEPALIVE_TIMEOUT).await;
    if !matches!(sent, SendOutcome::Sent) {
        return SubscriptionCloseResponse::None;
    }
    sink.closed().await;
    SubscriptionCloseResponse::None
}

/// The keys a subscription watches and their charge for as long as it runs.
struct Watched {
    keys: Vec<StorageKey>,
    held: Option<Charge>,
}

/// The most one key takes beside its own bytes: its place in the old and the new list, and the
/// allocator's share of a small allocation.
const KEY_BYTES: usize = 3 * size_of::<StorageKey>() + 2 * size_of::<usize>();

/// Charges the most that the keys in `params` can take: each opens the list or follows a comma,
/// and has a byte for two digits.
async fn charge_keys(params: &str, root: Option<&Arc<Budget>>) -> Result<Option<Charge>, RpcError> {
    let Some(root) = root else { return Ok(None) };
    let keys = 1 + params.bytes().filter(|byte| *byte == b',').count();
    let bytes = keys * KEY_BYTES + params.len() / 2;
    match tokio::time::timeout(concurrency::TARGET, root.charge_wait(bytes)).await {
        Ok(charge) => charge.map(Some).map_err(RpcError::ChargeAnswer),
        Err(_) => Err(RpcError::Busy),
    }
}

async fn admit_initial(
    gate: Option<&NotificationGate>,
    bytes: usize,
) -> Result<Option<NotificationPermit<'_>>, RpcError> {
    let Some(gate) = gate else { return Ok(None) };
    match gate.admit(bytes, concurrency::TARGET).await {
        AdmitOutcome::Admitted(permit) => Ok(Some(permit)),
        AdmitOutcome::Closed | AdmitOutcome::TimedOut => Err(RpcError::Busy),
    }
}

async fn serve_storage_filtered(
    client: Arc<RemoteClient>,
    limit: ResponseLimit,
    admission: Option<Subscription>,
    gate: Option<Arc<NotificationGate>>,
    root: Option<Arc<Budget>>,
    named: Watched,
    pending: PendingSubscriptionSink,
) -> SubscriptionCloseResponse {
    let Watched { mut keys, held: _held_guard } = named;
    keys.shrink_to_fit();
    let permit = match admission.as_ref() {
        Some(subscription) => Some(subscription.admit().await),
        None => None,
    };
    let (initial_block, mut updates) = client.subscribe_storage_filtered();
    let reader = Arc::clone(&client);
    let initial = crate::blocking::run(move || {
        let snapshot =
            reader.read_storage_snapshot(&initial_block, &keys, limit, root.as_ref(), &|| {
                admission.as_ref().is_some_and(Subscription::is_closed)
            })?;
        let mut watched: Vec<Vec<u8>> = keys.into_iter().map(|key| key.0).collect();
        watched.sort_unstable();
        watched.dedup();
        Ok((snapshot, watched))
    })
    .await;
    drop(permit);
    let Some((pending, (snapshot, watched))) = unwrap_or_reject_snapshot(initial, pending).await
    else {
        return SubscriptionCloseResponse::None;
    };
    let Some(sink) = send_initial_snapshot(pending, snapshot, gate.as_deref()).await else {
        return SubscriptionCloseResponse::None;
    };
    let mut skip = Some(initial_block);
    // Bound: exits when the subscriber closes, unsubscribes, lags, or exceeds response limits.
    loop {
        let next = tokio::select! {
            biased;
            () = sink.closed() => return SubscriptionCloseResponse::None,
            event = updates.recv() => event,
        };
        let Ok(batch) = next else { return SubscriptionCloseResponse::None };
        if skip.take().is_some_and(|sent| sent == batch.block) {
            continue;
        }
        if !send_filtered_diff(&sink, &batch, &watched, limit, gate.as_deref()).await {
            return SubscriptionCloseResponse::None;
        }
    }
}

async fn unwrap_or_reject_snapshot<Snapshot>(
    initial: Result<Result<Snapshot, StorageSnapshotError>, tokio::task::JoinError>,
    pending: PendingSubscriptionSink,
) -> Option<(PendingSubscriptionSink, Snapshot)> {
    match initial {
        Ok(Ok(snapshot)) => Some((pending, snapshot)),
        Ok(Err(StorageSnapshotError::Exceeded { maximum })) => {
            pending.reject(ErrorObjectOwned::from(RpcError::Exceeded { maximum })).await;
            None
        }
        // Nobody reads the refusal of a subscriber that has left.
        Ok(Err(StorageSnapshotError::Busy | StorageSnapshotError::Closed)) => {
            pending.reject(ErrorObjectOwned::from(RpcError::Busy)).await;
            None
        }
        Ok(Err(StorageSnapshotError::Boundary(error))) => {
            pending.reject(state_client_error(Box::new(error.into_blockchain_error()))).await;
            None
        }
        Err(error) => {
            pending
                .reject(state_client_error(Box::new(sp_blockchain::Error::Backend(format!(
                    "{error}"
                )))))
                .await;
            None
        }
    }
}

async fn send_initial_snapshot(
    pending: PendingSubscriptionSink,
    snapshot: client::StorageSnapshot,
    gate: Option<&NotificationGate>,
) -> Option<SubscriptionSink> {
    // Admit notification bytes plus transient encoding copy in one wait while `snapshot` keeps its
    // own raw bytes charged on `root`, then trim the transient copy once `initial_raw` drops.
    let encoded_len = snapshot.encoded_len();
    let wire_len =
        call::notification_wire_len(pending.method_name(), &pending.subscription_id(), encoded_len);
    let admit_bytes = call::notification_charge_bytes(wire_len);
    let mut initial_permit =
        match admit_initial(gate, admit_bytes.saturating_add(encoded_len)).await {
            Ok(admitted) => admitted,
            Err(error) => {
                drop(snapshot);
                pending.reject(ErrorObjectOwned::from(error)).await;
                return None;
            }
        };
    let sink = pending.accept().await.ok()?;
    let initial_raw = snapshot.encode();
    drop(snapshot);
    let message = notification_message(&sink, &initial_raw);
    drop(initial_raw);
    if let Some(permit) = &mut initial_permit {
        permit.trim(encoded_len);
    }
    let sent =
        send_message(&sink, message, initial_permit, gate, crate::sockets::KEEPALIVE_TIMEOUT).await;
    if matches!(sent, SendOutcome::Sent) { Some(sink) } else { None }
}

async fn send_filtered_diff(
    sink: &SubscriptionSink,
    batch: &BlockTopChanges,
    watched: &[Vec<u8>],
    limit: ResponseLimit,
    gate: Option<&NotificationGate>,
) -> bool {
    let encoded_len = match filtered_encoded_len(batch, watched, limit) {
        FilteredSize::Send(bytes) => bytes,
        FilteredSize::Skip => return true,
        FilteredSize::Close => return false,
    };
    let wire_len =
        call::notification_wire_len(sink.method_name(), &sink.subscription_id(), encoded_len);
    let admit_bytes = call::notification_charge_bytes(wire_len);
    let Ok(mut permit) = admit_or_close(
        sink,
        gate,
        admit_bytes.saturating_add(encoded_len),
        crate::sockets::KEEPALIVE_TIMEOUT,
    )
    .await
    else {
        return false;
    };
    let Some(raw) = batch.encode_filtered(watched) else { return true };
    let message = notification_message(sink, &raw);
    drop(raw);
    if let Some(permit) = &mut permit {
        permit.trim(encoded_len);
    }
    matches!(
        send_message(sink, message, permit, gate, crate::sockets::KEEPALIVE_TIMEOUT).await,
        SendOutcome::Sent
    )
}

enum FilteredSize {
    Send(usize),
    Skip,
    Close,
}

/// Checks whether a filtered JSON `StorageChangeSet` fits `limit` and returns its exact byte
/// length before allocating or encoding it.
fn filtered_encoded_len(
    batch: &BlockTopChanges,
    watched: &[Vec<u8>],
    limit: ResponseLimit,
) -> FilteredSize {
    let mut matched: usize = 0;
    let mut total = batch.prefix_json.len().saturating_add(2);
    let fits = batch.for_each_matched(watched, |entry| {
        total =
            total.saturating_add(usize::from(matched > 0)).saturating_add(entry.pair_json.len());
        if !limit.fits(total) {
            return false;
        }
        matched += 1;
        true
    });
    if !fits {
        return FilteredSize::Close;
    }
    if matched == 0 {
        return FilteredSize::Skip;
    }
    FilteredSize::Send(total)
}

fn notification_message(sink: &SubscriptionSink, raw: &RawValue) -> SubscriptionMessage {
    SubscriptionMessage::new(sink.method_name(), sink.subscription_id(), &raw)
        .expect("pre-encoded RawValue serializes infallibly")
}

pub(crate) async fn admit_or_close<'gate>(
    sink: &SubscriptionSink,
    gate: Option<&'gate NotificationGate>,
    bytes: usize,
    timeout: Duration,
) -> Result<Option<NotificationPermit<'gate>>, SendOutcome> {
    let Some(gate) = gate else { return Ok(None) };
    let outcome = tokio::select! {
        biased;
        () = sink.closed() => return Err(SendOutcome::Closed),
        outcome = gate.admit(bytes, timeout) => outcome,
    };
    match outcome {
        AdmitOutcome::Admitted(permit) => Ok(Some(permit)),
        AdmitOutcome::Closed => Err(SendOutcome::Closed),
        AdmitOutcome::TimedOut => {
            gate.fail_connection();
            Err(SendOutcome::TimedOut)
        }
    }
}

async fn send_message(
    sink: &SubscriptionSink,
    message: SubscriptionMessage,
    permit: Option<NotificationPermit<'_>>,
    gate: Option<&NotificationGate>,
    timeout: Duration,
) -> SendOutcome {
    match sink.send_timeout(message, timeout).await {
        Ok(()) => {
            if let Some(permit) = permit {
                permit.commit();
            }
            SendOutcome::Sent
        }
        Err(SendTimeoutError::Timeout(_)) => {
            if let Some(gate) = gate {
                gate.fail_connection();
            }
            SendOutcome::TimedOut
        }
        Err(SendTimeoutError::Closed(_)) => SendOutcome::Closed,
    }
}

/// Admits exact notification bytes on `gate`, wraps `raw` into a JSON-RPC notification, and
/// delivers it to `sink` within `timeout`, failing the connection on stall.
pub(crate) async fn send_gated(
    sink: &SubscriptionSink,
    raw: &RawValue,
    gate: Option<&NotificationGate>,
    timeout: Duration,
) -> SendOutcome {
    let wire_len =
        call::notification_wire_len(sink.method_name(), &sink.subscription_id(), raw.get().len());
    let permit = match admit_or_close(
        sink,
        gate,
        call::notification_charge_bytes(wire_len),
        timeout,
    )
    .await
    {
        Ok(permit) => permit,
        Err(outcome) => return outcome,
    };
    let message = notification_message(sink, raw);
    send_message(sink, message, permit, gate, timeout).await
}

#[cfg(test)]
mod tests {
    use core::sync::atomic::{AtomicUsize, Ordering};
    use std::collections::{BTreeMap, BTreeSet};
    use std::os::fd::OwnedFd;

    use jsonrpsee::core::EmptyServerParams;
    use jsonrpsee::core::server::MethodsError;
    use parity_scale_codec::{Decode as _, Encode as _};
    use parking_lot::Mutex;
    use sc_client_api::FinalityNotification;
    use sc_client_api::backend::FinalizeSummary;
    use sc_rpc_api::chain::ChainApiServer as _;
    use sc_rpc_api::state::StateApiServer as _;
    use serde_json::{Value, json};
    use shukuzo_core::block::{Block, Header};
    use shukuzo_store::frame::FrameError;
    use shukuzo_store::runtime::RecordedVersion;
    use shukuzo_workers::shared_page::{SharedPageWriter, Snapshot, StoreStateUpdate};
    use sp_consensus::BlockOrigin;
    use sp_core::H256;
    use sp_core::storage::{StorageChangeSet, StorageData};
    use sp_runtime::{Digest, DigestItem};
    use sp_version::RuntimeVersion;

    use super::*;
    use crate::boundary::wire::{self, BlockChangesReply, Request, StateCodeReply, WireError};
    use crate::boundary::{BoundaryClient, BoundaryError, BoundaryTransport, CallLane};
    use crate::rpc::remote;
    use crate::rpc::remote::backend::RemoteBackend;
    use crate::rpc::remote::client::{HeadRole, ImportSync};
    use crate::rpc::remote::executor::RemoteCallExecutor;

    const NEW_HEADS: Feed = Feed::Heads(HeadFeedKind::New);

    #[derive(Default)]
    struct MockChain {
        headers: BTreeMap<H256, Header>,
        codes: BTreeMap<H256, ([u8; wire::CODE_HASH_BYTES], RuntimeVersion)>,
        storage: BTreeMap<(H256, Vec<u8>), Vec<u8>>,
        block_changes: BTreeMap<H256, BlockChangesReply>,
        batch_error: Option<WireError>,
    }

    #[derive(Default)]
    struct Counters {
        header: AtomicUsize,
        state_code: AtomicUsize,
        state_get: AtomicUsize,
        state_get_batch: AtomicUsize,
        state_get_batch_keys: AtomicUsize,
        block_changes: AtomicUsize,
    }

    struct MockTransport {
        state: Arc<Mutex<MockChain>>,
        counters: Arc<Counters>,
    }

    impl BoundaryTransport for MockTransport {
        fn exchange(
            &self,
            encoded_request: &[u8],
            _lane: CallLane,
        ) -> Result<Vec<u8>, BoundaryError> {
            let request = Request::decode(&mut &encoded_request[..])
                .map_err(|_error| BoundaryError::Frame(FrameError::Malformed))?;
            let state = self.state.lock();
            match request {
                Request::Header(op) => {
                    let _ = self.counters.header.fetch_add(1, Ordering::Relaxed);
                    Ok(remote::tests::unfinalized(state.headers.get(&op.block).cloned()))
                }
                Request::StateCode(op) => {
                    let _ = self.counters.state_code.fetch_add(1, Ordering::Relaxed);
                    let Some((code_hash, version)) = state.codes.get(&op.block) else {
                        return Err(BoundaryError::Remote(WireError::StateDiscarded {
                            hash: op.block,
                        }));
                    };
                    Ok(remote::tests::unfinalized(StateCodeReply {
                        root: H256::zero(),
                        code_hash: *code_hash,
                        version: RecordedVersion(version.clone()),
                    }))
                }
                Request::StateGet(op) => {
                    let _ = self.counters.state_get.fetch_add(1, Ordering::Relaxed);
                    Ok(remote::tests::unfinalized(state.storage.get(&(op.block, op.key)).cloned()))
                }
                Request::StateGetBatch(op) => {
                    let _ = self.counters.state_get_batch.fetch_add(1, Ordering::Relaxed);
                    let _ = self
                        .counters
                        .state_get_batch_keys
                        .fetch_add(op.keys.len(), Ordering::Relaxed);
                    if let Some(error) = state.batch_error.clone() {
                        return Err(BoundaryError::Remote(error));
                    }
                    let values: Vec<Option<Vec<u8>>> = op
                        .keys
                        .into_iter()
                        .map(|key| state.storage.get(&(op.block, key)).cloned())
                        .collect();
                    Ok(remote::tests::unfinalized(values))
                }
                Request::BlockChanges(op) => {
                    let _ = self.counters.block_changes.fetch_add(1, Ordering::Relaxed);
                    let reply = state
                        .block_changes
                        .get(&op.block)
                        .cloned()
                        .unwrap_or(BlockChangesReply { top: Vec::new(), has_more: false });
                    Ok(reply.encode())
                }
                _ => Err(BoundaryError::Unsupported),
            }
        }

        fn exchange_with_fd(
            &self,
            _encoded_request: &[u8],
            _lane: CallLane,
        ) -> Result<(Vec<u8>, OwnedFd), BoundaryError> {
            Err(BoundaryError::Unsupported)
        }

        fn notify_fatal(&self, _error: &BoundaryError) {}
    }

    struct Harness {
        client: Arc<RemoteClient>,
        module: RpcModule<()>,
        state: Arc<Mutex<MockChain>>,
        counters: Arc<Counters>,
        writer: SharedPageWriter,
        genesis: Header,
    }

    fn make_header(parent: &H256, number: u32, tag: u8) -> Header {
        Header {
            parent_hash: *parent,
            number,
            state_root: H256::repeat_byte(tag),
            extrinsics_root: H256::repeat_byte(tag.wrapping_add(1)),
            digest: Digest {
                logs: vec![DigestItem::Other(vec![tag, u8::try_from(number % 251).unwrap()])],
            },
        }
    }

    fn make_version(spec_version: u32) -> RuntimeVersion {
        shukuzo_test_support::runtime::version("subtensor", spec_version, 1, &[])
    }

    async fn next_head(label: &str, notifications: &mut Notifications) -> Value {
        let raw = shukuzo_test_utils::wait::completed(label, notifications.next()).await.unwrap();
        serde_json::from_str(raw.get()).unwrap()
    }

    async fn next_json(label: &str, sub: &mut jsonrpsee::core::server::Subscription) -> Value {
        shukuzo_test_utils::wait::completed(label, sub.next::<Value>()).await.unwrap().unwrap().0
    }

    fn harness(deny_unsafe: DenyUnsafe) -> Harness {
        let genesis = make_header(&H256::zero(), 0, 1);
        let genesis_hash = genesis.hash();
        let state = Arc::new(Mutex::new(MockChain::default()));
        {
            let mut guard = state.lock();
            let _ = guard.headers.insert(genesis_hash, genesis.clone());
            let _ = guard
                .codes
                .insert(genesis_hash, ([1_u8; wire::CODE_HASH_BYTES], make_version(100)));
        }
        let counters = Arc::new(Counters::default());
        let transport =
            Arc::new(MockTransport { state: Arc::clone(&state), counters: Arc::clone(&counters) });
        let initial_snap = Snapshot::initial(&genesis_hash.0, 0);
        let writer = SharedPageWriter::try_new(&initial_snap).unwrap();
        let reader = Arc::new(writer.reader().unwrap());
        let backend =
            Arc::new(RemoteBackend::new(BoundaryClient::new(transport), Arc::clone(&reader)));
        let executor = RemoteCallExecutor::try_new(
            Arc::clone(&backend),
            Arc::new(|_, _| panic!("unexpected form load")),
        )
        .unwrap();
        let client = Arc::new(RemoteClient::new(backend, executor, reader));
        let mut rpc = module(Arc::clone(&client)).unwrap();
        let _ = rpc.extensions_mut().insert(deny_unsafe);
        let _ = rpc.extensions_mut().insert(ResponseLimit::new(15 << 20, 0));
        Harness { client, module: rpc, state, counters, writer, genesis }
    }

    impl Harness {
        async fn follow(&self, feed: Feed) -> Notifications {
            feed.open(&self.client).await.unwrap()
        }

        fn publish_store_state(&self, best: Option<&Header>, finalized: Option<&Header>) {
            {
                let mut guard = self.state.lock();
                for header in [best, finalized].into_iter().flatten() {
                    let _ = guard.headers.insert(header.hash(), header.clone());
                }
            }
            let snap = self.writer.reader().unwrap().snapshot();
            let (best_hash, best_number) = best
                .map_or((snap.best_hash, snap.best_number), |header| {
                    (header.hash().0, header.number)
                });
            let (finalized_hash, finalized_number) = finalized
                .map_or((snap.finalized_hash, snap.finalized_number), |header| {
                    (header.hash().0, header.number)
                });
            self.writer.publish_store_state(&StoreStateUpdate {
                best_hash,
                best_number,
                finalized_hash,
                finalized_number,
                number_leaves: 1,
                block_gap: None,
                has_finalized_state: true,
                first_kept_state: Some(0),
            });
        }

        fn import_live(&self, header: Header, head_role: HeadRole) {
            self.client
                .notify_block_import(
                    header,
                    BlockOrigin::NetworkBroadcast,
                    head_role,
                    None,
                    ImportSync::Live,
                    None,
                )
                .unwrap();
        }

        fn emit_finalized(&self, header: Header) {
            self.publish_store_state(None, Some(&header));
            let hash = header.hash();
            let (unpin_tx, _unpin_rx) = sc_utils::mpsc::tracing_unbounded("test-unpin", 16);
            let summary =
                FinalizeSummary { header, finalized: vec![hash], stale_heads: Vec::new() };
            let notification = FinalityNotification::<Block>::from_summary(summary, unpin_tx);
            self.client.notify_finality(&notification);
        }
    }

    #[tokio::test]
    async fn rpc_methods_parity_matches_sdk_chain_and_state_subscriptions() {
        let test = harness(DenyUnsafe::No);
        let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
        let spawner: sc_rpc::SubscriptionTaskExecutor = Arc::new(tasks.spawn_handle());
        let mut sdk = sc_rpc::chain::new_full(Arc::clone(&test.client), Arc::clone(&spawner))
            .into_rpc()
            .remove_context();
        sdk.merge(
            sc_rpc::state::new_full(Arc::clone(&test.client), spawner)
                .0
                .into_rpc()
                .remove_context(),
        )
        .unwrap();

        let before: BTreeSet<String> = sdk.method_names().map(String::from).collect();
        let replacement = module(Arc::clone(&test.client)).unwrap();
        let entries = entries(&test.client);
        let replacement_names: BTreeSet<String> = replacement
            .method_names()
            .chain(entries.iter().map(|(name, _)| *name))
            .map(String::from)
            .collect();
        crate::rpc::replace(&mut sdk, replacement).unwrap();
        let after: BTreeSet<String> = sdk.method_names().map(String::from).collect();

        assert_eq!(before, after, "replaced subscription methods must preserve exact SDK surface");
        let expected: BTreeSet<String> = [
            "chain_subscribeNewHeads",
            "chain_subscribeNewHead",
            "subscribe_newHead",
            "chain_unsubscribeNewHeads",
            "chain_unsubscribeNewHead",
            "unsubscribe_newHead",
            "chain_subscribeAllHeads",
            "chain_unsubscribeAllHeads",
            "chain_subscribeFinalizedHeads",
            "chain_subscribeFinalisedHeads",
            "chain_unsubscribeFinalizedHeads",
            "chain_unsubscribeFinalisedHeads",
            "state_subscribeRuntimeVersion",
            "chain_subscribeRuntimeVersion",
            "state_unsubscribeRuntimeVersion",
            "chain_unsubscribeRuntimeVersion",
            "state_subscribeStorage",
            "state_unsubscribeStorage",
        ]
        .into_iter()
        .map(String::from)
        .collect();
        assert_eq!(replacement_names, expected);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_head_subscribers_share_one_encode_and_zero_duplicate_ipcs() {
        let test = harness(DenyUnsafe::No);
        let total = 24_usize;
        let mut opened = Vec::with_capacity(total);
        for _ in 0..total {
            let client = Arc::clone(&test.client);
            opened.push(tokio::spawn(async move { NEW_HEADS.open(&client).await.unwrap() }));
        }
        let mut new_subs = Vec::with_capacity(total);
        for handle in opened {
            new_subs.push(handle.await.unwrap());
        }
        let mut all_sub = test.follow(Feed::Heads(HeadFeedKind::All)).await;
        let mut fin_sub = test.follow(Feed::Heads(HeadFeedKind::Finalized)).await;

        let expected_genesis = serde_json::to_value(&test.genesis).unwrap();
        for sub in &mut new_subs {
            assert_eq!(next_head("initial newHead", sub).await, expected_genesis);
        }
        assert_eq!(next_head("initial allHead", &mut all_sub).await, expected_genesis);
        assert_eq!(next_head("initial finalizedHead", &mut fin_sub).await, expected_genesis);

        let init_ipcs = test.counters.header.load(Ordering::Relaxed);
        assert!(init_ipcs <= 2, "expected <= 2 cold HeaderRequest IPCs, got {init_ipcs}");

        // Fork block reaches allHeads only.
        let fork = make_header(&test.genesis.hash(), 1, 99);
        test.import_live(fork.clone(), HeadRole::Fork);
        assert_eq!(
            next_head("fork allHead", &mut all_sub).await,
            serde_json::to_value(&fork).unwrap()
        );

        // New-best block reaches every newHeads and allHeads subscriber.
        let block1 = make_header(&test.genesis.hash(), 1, 2);
        test.publish_store_state(Some(&block1), None);
        test.import_live(block1.clone(), HeadRole::NewBest);
        let expected_b1 = serde_json::to_value(&block1).unwrap();
        for sub in &mut new_subs {
            assert_eq!(next_head("block 1 newHead", sub).await, expected_b1);
        }
        assert_eq!(next_head("block 1 allHead", &mut all_sub).await, expected_b1);

        // Finalized block reaches finalizedHeads with zero extra HeaderRequest IPCs.
        test.emit_finalized(block1);
        assert_eq!(next_head("block 1 finalizedHead", &mut fin_sub).await, expected_b1);
        assert_eq!(test.counters.header.load(Ordering::Relaxed), init_ipcs);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_runtime_version_subscribers_dedup_ipc_and_broadcast_upgrades_only() {
        let test = harness(DenyUnsafe::No);
        let total = 16_usize;
        let v100 = make_version(100);
        let v101 = make_version(101);

        let mut handles = Vec::with_capacity(total);
        for _ in 0..total {
            let client = Arc::clone(&test.client);
            handles.push(tokio::spawn(
                async move { Feed::RuntimeVersion.open(&client).await.unwrap() },
            ));
        }
        let mut subs = Vec::with_capacity(total);
        for handle in handles {
            subs.push(handle.await.unwrap());
        }

        let expected_v100 = serde_json::to_value(&v100).unwrap();
        for sub in &mut subs {
            assert_eq!(next_head("initial runtimeVersion", sub).await, expected_v100);
        }
        assert_eq!(test.counters.state_code.load(Ordering::Relaxed), 1);

        // 3 blocks with identical code_hash: 1 check per block, 0 notifications.
        let mut parent = test.genesis.hash();
        for number in 1..=3_u32 {
            let header = make_header(&parent, number, u8::try_from(number + 10).unwrap());
            let hash = header.hash();
            let _ =
                test.state.lock().codes.insert(hash, ([1_u8; wire::CODE_HASH_BYTES], v100.clone()));
            test.publish_store_state(Some(&header), None);
            test.import_live(header, HeadRole::NewBest);
            parent = hash;
        }
        assert_eq!(test.counters.state_code.load(Ordering::Relaxed), 4);
        let _ = tokio::time::timeout(Duration::from_millis(50), subs[0].next()).await.unwrap_err();

        // Upgrade at block 4 broadcasts to all subscribers.
        let upgraded = make_header(&parent, 4, 44);
        let upgraded_hash = upgraded.hash();
        let _ = test
            .state
            .lock()
            .codes
            .insert(upgraded_hash, ([2_u8; wire::CODE_HASH_BYTES], v101.clone()));
        test.publish_store_state(Some(&upgraded), None);
        test.import_live(upgraded, HeadRole::NewBest);
        let expected_v101 = serde_json::to_value(&v101).unwrap();
        for sub in &mut subs {
            assert_eq!(next_head("upgraded runtimeVersion", sub).await, expected_v101);
        }
        assert_eq!(test.counters.state_code.load(Ordering::Relaxed), 5);

        // Dropping every subscriber stops per-block StateCode checks.
        drop(subs);
        tokio::time::sleep(Duration::from_millis(50)).await;
        let after_drop = make_header(&upgraded_hash, 5, 55);
        test.publish_store_state(Some(&after_drop), None);
        test.import_live(after_drop, HeadRole::NewBest);
        assert_eq!(test.counters.state_code.load(Ordering::Relaxed), 5);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn storage_subscriptions_batch_initial_snapshot_enforce_unsafe_and_fan_out_diffs() {
        let safe = harness(DenyUnsafe::Yes);
        let rejected =
            safe.module.subscribe("state_subscribeStorage", EmptyServerParams::new(), 2).await;
        assert!(matches!(rejected, Err(MethodsError::JsonRpc(_))));

        let test = harness(DenyUnsafe::No);
        let genesis_hash = test.genesis.hash();
        {
            let mut guard = test.state.lock();
            let _ = guard.storage.insert((genesis_hash, vec![0x01]), vec![0xAA]);
            let _ = guard.storage.insert((genesis_hash, vec![0x02]), vec![0xBB]);
        }

        // Empty key list emits one initial empty StorageChangeSet without storage IPCs.
        let mut empty_sub =
            test.module.subscribe("state_subscribeStorage", [json!([])], 2).await.unwrap();
        assert_eq!(
            next_json("empty storage snapshot", &mut empty_sub).await,
            json!({"block": genesis_hash, "changes": []})
        );
        assert_eq!(test.counters.state_get_batch.load(Ordering::Relaxed), 0);
        assert_eq!(test.counters.state_get.load(Ordering::Relaxed), 0);

        let mut wildcard = test
            .module
            .subscribe("state_subscribeStorage", EmptyServerParams::new(), 4)
            .await
            .unwrap();
        let count = 16_usize;
        let mut matching_subs = Vec::with_capacity(count);
        for _ in 0..count {
            matching_subs.push(
                test.module
                    .subscribe("state_subscribeStorage", [json!(["0x02", "0x01", "0x03"])], 4)
                    .await
                    .unwrap(),
            );
        }
        let mut quiet_sub =
            test.module.subscribe("state_subscribeStorage", [json!(["0x99"])], 4).await.unwrap();

        let expected_init = serde_json::to_value(StorageChangeSet {
            block: genesis_hash,
            changes: vec![
                (StorageKey(vec![0x02]), Some(StorageData(vec![0xBB]))),
                (StorageKey(vec![0x01]), Some(StorageData(vec![0xAA]))),
                (StorageKey(vec![0x03]), None),
            ],
        })
        .unwrap();
        for sub in &mut matching_subs {
            assert_eq!(next_json("initial storage snapshot", sub).await, expected_init);
        }
        assert_eq!(
            next_json("quiet initial storage snapshot", &mut quiet_sub).await,
            json!({"block": genesis_hash, "changes": [["0x99", null]]})
        );
        // Serving cache shares the first matching snapshot across all 16 subscribers + 1 quiet miss.
        assert_eq!(test.counters.state_get_batch.load(Ordering::Relaxed), 2);
        assert_eq!(test.counters.state_get.load(Ordering::Relaxed), 0);

        let block1 = make_header(&genesis_hash, 1, 7);
        let b1_hash = block1.hash();
        let _ = test.state.lock().block_changes.insert(
            b1_hash,
            BlockChangesReply {
                top: vec![
                    (vec![0x03], None),
                    (vec![0x01], Some(vec![0xCC])),
                    (vec![0x50], Some(vec![0xDD])),
                ],
                has_more: false,
            },
        );
        test.publish_store_state(Some(&block1), None);
        test.import_live(block1, HeadRole::NewBest);
        assert_eq!(test.counters.block_changes.load(Ordering::Relaxed), 1);

        let expected_diff = serde_json::to_value(StorageChangeSet {
            block: b1_hash,
            changes: vec![
                (StorageKey(vec![0x01]), Some(StorageData(vec![0xCC]))),
                (StorageKey(vec![0x03]), None),
            ],
        })
        .unwrap();
        for sub in &mut matching_subs {
            assert_eq!(next_json("storage diff", sub).await, expected_diff);
        }
        assert_eq!(
            next_json("wildcard storage diff", &mut wildcard).await,
            json!({"block": b1_hash, "changes": [["0x01", "0xcc"], ["0x03", null], ["0x50", "0xdd"]]})
        );
        let _ = tokio::time::timeout(Duration::from_millis(50), quiet_sub.next::<Value>())
            .await
            .unwrap_err();
        let _ = tokio::time::timeout(Duration::from_millis(20), empty_sub.next::<Value>())
            .await
            .unwrap_err();

        drop((matching_subs, wildcard, quiet_sub, empty_sub));
        tokio::time::sleep(Duration::from_millis(50)).await;
        let block2 = make_header(&b1_hash, 2, 8);
        test.publish_store_state(Some(&block2), None);
        test.import_live(block2, HeadRole::NewBest);
        assert_eq!(test.counters.block_changes.load(Ordering::Relaxed), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn slow_subscriber_closes_without_blocking_fast_subscribers_and_lag_closes_cleanly() {
        let test = harness(DenyUnsafe::No);
        let mut fast = test.follow(NEW_HEADS).await;
        let mut slow = test.follow(NEW_HEADS).await;

        let _ = next_head("initial fast head", &mut fast).await;
        let mut parent = test.genesis.hash();
        let total_blocks = u32::try_from(client::SHARED_FEED_CAPACITY + 1).unwrap();
        for number in 1..=total_blocks {
            let header = make_header(&parent, number, u8::try_from(number + 20).unwrap());
            let hash = header.hash();
            test.publish_store_state(Some(&header), None);
            test.import_live(header.clone(), HeadRole::NewBest);
            assert_eq!(
                next_head("fast head", &mut fast).await,
                serde_json::to_value(&header).unwrap()
            );
            parent = hash;
        }
        // The slow one gets what was current when it began, and then its end.
        let _ = next_head("initial slow head", &mut slow).await;
        let end = shukuzo_test_utils::wait::completed("slow subscription ends", slow.next());
        assert!(end.await.is_none());

        test.client.close_chain_subscriptions();
        let end = shukuzo_test_utils::wait::completed("lagged subscription ends", fast.next());
        assert!(end.await.is_none());
        let mut fresh = test.follow(NEW_HEADS).await;
        assert_eq!(
            next_head("fresh head after lag", &mut fresh).await["number"],
            format!("{total_blocks:#x}")
        );
    }

    #[tokio::test]
    async fn followed_feeds_send_their_reply_first_and_end_one_by_one() {
        let test = harness(DenyUnsafe::No);
        let mut calls = call::tests::calls(RpcModule::new(()), entries(&test.client), 1 << 20);
        let root = Arc::new(Budget::try_new(8 << 20).unwrap());
        calls.answers = Arc::clone(&root);
        calls.subscriptions = Some(call::Subscriptions::new(
            2,
            Arc::new(sc_rpc_server::RandomStringIdProvider::new(16)),
            1,
            1 << 20,
            Arc::clone(&root),
        ));
        let ask = async |shape, body: Value| -> Value {
            let reply = calls.answer(shape, body.to_string().as_bytes(), None, None).await;
            serde_json::from_slice(&reply.unwrap().into_bytes()).unwrap()
        };
        let request = |id: u32, method: &str, params: Value| json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
        let sent = async || -> Value {
            let subscriptions = calls.subscriptions.as_ref().unwrap();
            let sent =
                core::future::poll_fn(|context| subscriptions.poll_message(context, 1 << 20));
            let sent = shukuzo_test_utils::wait::completed("a message", sent).await;
            serde_json::from_slice(sent.unwrap().unwrap().as_slice()).unwrap()
        };

        let replies = ask(
            call::Shape::Batch,
            json!([
                request(1, "chain_subscribeNewHeads", json!([])),
                request(2, "chain_subscribeNewHeads", json!([])),
                request(3, "chain_subscribeNewHeads", json!([])),
            ]),
        )
        .await;
        assert_eq!(replies[2]["error"]["code"], -32006);
        let block = make_header(&test.genesis.hash(), 1, 2);
        test.publish_store_state(Some(&block), None);
        test.import_live(block.clone(), HeadRole::NewBest);
        let mut messages = [Vec::new(), Vec::new()];
        for _ in 0..6 {
            let message = sent().await;
            let id = message.get("result").unwrap_or(&message["params"]["subscription"]);
            let of = usize::from(*id == replies[1]["result"]);
            messages[of].push(message);
        }
        for (messages, reply) in messages.iter().zip(replies.as_array().unwrap()) {
            let notification = |head: &Header| {
                json!({"jsonrpc": "2.0", "method": "chain_newHead",
                    "params": {"subscription": reply["result"], "result": head}})
            };
            let expected = [reply.clone(), notification(&test.genesis), notification(&block)];
            assert_eq!(messages.as_slice(), expected);
        }

        let first = json!([replies[0]["result"]]);
        for (method, params, ended) in [
            ("chain_unsubscribeAllHeads", &first, false),
            ("chain_unsubscribeNewHeads", &json!([]), false),
            ("chain_unsubscribeNewHeads", &first, true),
            ("chain_unsubscribeNewHeads", &first, false),
        ] {
            let answer = ask(call::Shape::Single, request(4, method, params.clone())).await;
            assert_eq!(answer["result"], ended, "{method} {params}");
        }
        let next = make_header(&block.hash(), 2, 3);
        test.publish_store_state(Some(&next), None);
        test.import_live(next.clone(), HeadRole::NewBest);
        // A head waits for room; the connection stays.
        let filled = root.charge(root.remaining()).unwrap();
        let mut head = Box::pin(sent());
        assert!(futures::poll!(&mut head).is_pending());
        drop(filled);
        assert_eq!(head.await["params"]["subscription"], replies[1]["result"]);
        let finalized = request(5, "chain_subscribeFinalizedHeads", json!([]));
        let again = ask(call::Shape::Single, finalized.clone()).await;
        assert!(again["result"].is_string(), "{again}");
        // An ended subscription gives its place to the next request of its batch.
        let end = request(6, "chain_unsubscribeFinalizedHeads", json!([again["result"]]));
        let next = ask(call::Shape::Batch, json!([end, finalized])).await;
        assert!(next[1]["result"].is_string(), "{next}");
        drop(calls);
        assert_eq!(root.remaining(), root.limit());
    }

    #[tokio::test]
    async fn a_feed_that_cannot_be_followed_leaves_nothing() {
        let test = harness(DenyUnsafe::No);
        let mut calls = call::tests::calls(RpcModule::new(()), entries(&test.client), 1 << 20);
        let root = Arc::new(Budget::try_new(8 << 20).unwrap());
        calls.answers = Arc::clone(&root);
        let ids = Arc::new(sc_rpc_server::RandomStringIdProvider::new(64 << 10));
        let subscriptions = call::Subscriptions::new(1, ids, 1, 1 << 20, Arc::clone(&root));
        calls.subscriptions = Some(subscriptions);
        let follow = r#"{"jsonrpc":"2.0","id":1,"method":"chain_subscribeNewHeads"}"#;

        // Without room for a subscription, only the entry of the batch that asked for it is refused.
        let batch = format!("[{follow},{}]", follow.replace("subscribeNewHeads", "none"));
        let filled = root.charge(root.remaining() - (32 << 10)).unwrap();
        let answer = calls.answer(call::Shape::Batch, batch.as_bytes(), None, None).await;
        let answer: Value = serde_json::from_slice(&answer.unwrap().into_bytes()).unwrap();
        let busy = ErrorObjectOwned::from(RpcError::Busy);
        assert_eq!(answer[0]["error"], serde_json::to_value(busy).unwrap());
        assert_eq!(answer[1]["error"]["code"], -32601);
        drop(filled);

        // So is one whose reply is too long, and nothing follows it.
        calls.max_response = 1 << 10;
        let answer = calls.answer(call::Shape::Batch, batch.as_bytes(), None, None).await;
        let answer: Value = serde_json::from_slice(&answer.unwrap().into_bytes()).unwrap();
        assert_eq!(answer[0]["error"]["code"], jsonrpsee::types::error::OVERSIZED_RESPONSE_CODE);
        assert_eq!(answer[1]["error"]["code"], -32601);
        assert_eq!(root.remaining(), root.limit());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn storage_snapshot_deduplicates_repeated_keys_bounds_response_and_propagates_errors() {
        let mut test = harness(DenyUnsafe::No);
        let genesis_hash = test.genesis.hash();
        let big_value = vec![0xAB_u8; 1024];
        {
            let mut guard = test.state.lock();
            let _ = guard.storage.insert((genesis_hash, vec![0x01]), big_value.clone());
            let _ = guard.storage.insert((genesis_hash, vec![0x02]), vec![0x22]);
            let _ = guard.storage.insert((genesis_hash, vec![0x03]), big_value);
        }
        let _ = test.module.extensions_mut().insert(ResponseLimit::new(4096, 0));

        let mut fit_sub = test
            .module
            .subscribe("state_subscribeStorage", [json!(["0x02", "0x01", "0x02"])], 4)
            .await
            .unwrap();
        let init = next_json("deduped storage snapshot", &mut fit_sub).await;
        let changes = init["changes"].as_array().unwrap();
        assert_eq!(changes.len(), 3);
        assert_eq!(changes[0], json!(["0x02", "0x22"]));
        assert_eq!(changes[2], json!(["0x02", "0x22"]));
        assert_eq!(test.counters.state_get_batch.load(Ordering::Relaxed), 1);
        assert_eq!(test.counters.state_get_batch_keys.load(Ordering::Relaxed), 2);
        assert_eq!(test.counters.state_get.load(Ordering::Relaxed), 0);

        // 1,000x repeated key exceeds ResponseLimit before batch IPC.
        let rejected = test
            .module
            .subscribe("state_subscribeStorage", [json!(vec!["0x01"; 1_000])], 4)
            .await
            .unwrap_err();
        let MethodsError::JsonRpc(error) = rejected else {
            panic!("expected JsonRpc oversized error, got {rejected:?}");
        };
        assert_eq!(error.code(), jsonrpsee::types::error::OVERSIZED_RESPONSE_CODE);

        // 3 copies of an uncached 1 KiB key fetch 1 unique key once and refuse on ResponseLimit.
        let batch_before = test.counters.state_get_batch.load(Ordering::Relaxed);
        let keys_before = test.counters.state_get_batch_keys.load(Ordering::Relaxed);
        let rejected_three = test
            .module
            .subscribe("state_subscribeStorage", [json!(["0x03", "0x03", "0x03"])], 4)
            .await
            .unwrap_err();
        let MethodsError::JsonRpc(error_three) = rejected_three else {
            panic!("expected JsonRpc oversized error, got {rejected_three:?}");
        };
        assert_eq!(error_three.code(), jsonrpsee::types::error::OVERSIZED_RESPONSE_CODE);
        assert_eq!(test.counters.state_get_batch.load(Ordering::Relaxed), batch_before + 1);
        assert_eq!(test.counters.state_get_batch_keys.load(Ordering::Relaxed), keys_before + 1);

        // WireError::Limit on an uncached single key propagates with zero StateGet fallback.
        test.state.lock().batch_error = Some(WireError::Limit);
        let limit_err = test
            .module
            .subscribe("state_subscribeStorage", [json!(["0x04"])], 4)
            .await
            .unwrap_err();
        assert!(matches!(limit_err, MethodsError::JsonRpc(_)));
        assert_eq!(test.counters.state_get.load(Ordering::Relaxed), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn monotonic_initial_snapshot_uses_last_delivered_wakeup_head() {
        let test = harness(DenyUnsafe::No);
        let block1 = make_header(&test.genesis.hash(), 1, 11);
        let b1_hash = block1.hash();
        let block2 = make_header(&b1_hash, 2, 12);
        let b2_hash = block2.hash();
        let block3 = make_header(&b2_hash, 3, 13);
        let b3_hash = block3.hash();
        let v100 = make_version(100);
        let v101 = make_version(101);
        {
            let mut guard = test.state.lock();
            for header in [&block1, &block2, &block3] {
                let _ = guard.headers.insert(header.hash(), header.clone());
            }
            let _ = guard.codes.insert(b1_hash, ([1_u8; wire::CODE_HASH_BYTES], v100.clone()));
            let _ = guard.codes.insert(b2_hash, ([1_u8; wire::CODE_HASH_BYTES], v100.clone()));
            let _ = guard.codes.insert(b3_hash, ([2_u8; wire::CODE_HASH_BYTES], v101.clone()));
            let _ = guard.storage.insert((b1_hash, vec![0x01]), vec![0x11]);
            let _ = guard.storage.insert((b3_hash, vec![0x01]), vec![0x33]);
            for (hash, byte) in [(b2_hash, 0x22_u8), (b3_hash, 0x33_u8)] {
                let _ = guard.block_changes.insert(
                    hash,
                    BlockChangesReply {
                        top: vec![(vec![0x01], Some(vec![byte]))],
                        has_more: false,
                    },
                );
            }
        }

        // Wakeup delivered block1 while SharedPage is already ahead at block3.
        test.publish_store_state(Some(&block1), None);
        test.import_live(block1, HeadRole::NewBest);
        test.publish_store_state(Some(&block3), None);

        let mut head_sub = test.follow(NEW_HEADS).await;
        let mut rv_sub = test.follow(Feed::RuntimeVersion).await;
        let mut storage_sub =
            test.module.subscribe("state_subscribeStorage", [json!(["0x01"])], 8).await.unwrap();

        assert_eq!(next_head("monotonic initial head", &mut head_sub).await["number"], "0x1");
        assert_eq!(
            next_head("monotonic initial runtimeVersion", &mut rv_sub).await,
            serde_json::to_value(&v100).unwrap()
        );
        let storage_init = next_json("monotonic initial storage", &mut storage_sub).await;
        assert_eq!(storage_init["block"], json!(b1_hash));
        assert_eq!(storage_init["changes"], json!([["0x01", "0x11"]]));

        for (header, expected_num, expected_val) in
            [(block2, "0x2", "0x22"), (block3, "0x3", "0x33")]
        {
            let hash = header.hash();
            test.import_live(header, HeadRole::NewBest);
            assert_eq!(
                next_head("next monotonic head", &mut head_sub).await["number"],
                expected_num
            );
            let next_storage = next_json("next monotonic storage", &mut storage_sub).await;
            assert_eq!(next_storage["block"], json!(hash));
            assert_eq!(next_storage["changes"], json!([["0x01", expected_val]]));
        }
        assert_eq!(
            next_head("monotonic upgraded runtimeVersion", &mut rv_sub).await,
            serde_json::to_value(&v101).unwrap()
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn fork_import_does_not_move_storage_snapshot_off_canonical_best() {
        let test = harness(DenyUnsafe::No);
        let best = make_header(&test.genesis.hash(), 1, 21);
        let best_hash = best.hash();
        let fork = make_header(&test.genesis.hash(), 1, 99);
        let fork_hash = fork.hash();
        {
            let mut guard = test.state.lock();
            let _ = guard.storage.insert((best_hash, vec![0x01]), vec![0xAA]);
            let _ = guard.storage.insert((fork_hash, vec![0x01]), vec![0xFF]);
            let _ = guard.block_changes.insert(
                fork_hash,
                BlockChangesReply { top: vec![(vec![0x01], Some(vec![0xFF]))], has_more: false },
            );
        }
        test.publish_store_state(Some(&best), None);
        test.import_live(best, HeadRole::NewBest);

        let mut active =
            test.module.subscribe("state_subscribeStorage", [json!(["0x01"])], 4).await.unwrap();
        assert_eq!(next_json("canonical snapshot", &mut active).await["block"], json!(best_hash));

        test.import_live(fork, HeadRole::Fork);
        assert_eq!(next_json("fork storage diff", &mut active).await["block"], json!(fork_hash));

        // A new subscriber joining after the fork must still snapshot canonical `best_hash`.
        let mut late =
            test.module.subscribe("state_subscribeStorage", [json!(["0x01"])], 4).await.unwrap();
        let late_init = next_json("post-fork canonical snapshot", &mut late).await;
        assert_eq!(late_init["block"], json!(best_hash));
        assert_eq!(late_init["changes"], json!([["0x01", "0xaa"]]));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn storage_snapshot_admits_through_connection_and_serving_pool() {
        let mut test = harness(DenyUnsafe::No);
        let genesis_hash = test.genesis.hash();
        let _ = test.state.lock().storage.insert((genesis_hash, vec![0x01]), vec![0xAB]);

        let pool = Arc::new(tokio::sync::Semaphore::new(1));
        let held = Arc::clone(&pool).acquire_owned().await.unwrap();
        let _ = test.module.extensions_mut().insert(Connection::new(Arc::clone(&pool), 2));

        let rpc = test.module.clone();
        let subscribing = tokio::spawn(async move {
            rpc.subscribe("state_subscribeStorage", [json!(["0x01"])], 4).await.unwrap()
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(test.counters.state_get_batch.load(Ordering::Relaxed), 0);
        assert!(!subscribing.is_finished());

        drop(held);
        let mut sub =
            shukuzo_test_utils::wait::completed("admitted storage sub", subscribing).await.unwrap();
        assert_eq!(
            next_json("admitted snapshot", &mut sub).await,
            json!({"block": genesis_hash, "changes": [["0x01", "0xab"]]})
        );
        assert_eq!(pool.available_permits(), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn major_sync_runtime_upgrade_still_notifies_existing_subscriber() {
        let test = harness(DenyUnsafe::No);
        let genesis_hash = test.genesis.hash();
        let synced = make_header(&genesis_hash, 1, 1);
        let synced_hash = synced.hash();
        let live = make_header(&synced_hash, 2, 2);
        let live_hash = live.hash();
        let next = make_header(&live_hash, 3, 3);
        let next_hash = next.hash();
        let v100 = make_version(100);
        let v101 = make_version(101);
        let v102 = make_version(102);
        {
            let mut guard = test.state.lock();
            let _ = guard.codes.insert(genesis_hash, ([0xAA; wire::CODE_HASH_BYTES], v100.clone()));
            let _ = guard.codes.insert(synced_hash, ([0xBB; wire::CODE_HASH_BYTES], v101.clone()));
            let _ = guard.codes.insert(live_hash, ([0xBB; wire::CODE_HASH_BYTES], v101.clone()));
            let _ = guard.codes.insert(next_hash, ([0xCC; wire::CODE_HASH_BYTES], v102.clone()));
        }

        // Start with no prior live import (`last_delivered == None`), matching restart/major sync.
        let mut active = test.follow(Feed::RuntimeVersion).await;
        assert_eq!(
            next_head("initial runtimeVersion", &mut active).await,
            serde_json::to_value(&v100).unwrap()
        );

        test.publish_store_state(Some(&synced), None);
        test.client
            .notify_block_import(
                synced,
                BlockOrigin::NetworkBroadcast,
                HeadRole::NewBest,
                None,
                ImportSync::MajorSync,
                None,
            )
            .unwrap();

        let mut late = test.follow(Feed::RuntimeVersion).await;
        assert_eq!(
            next_head("late initial runtimeVersion", &mut late).await,
            serde_json::to_value(&v101).unwrap()
        );

        test.publish_store_state(Some(&live), None);
        test.import_live(live, HeadRole::NewBest);
        assert_eq!(
            next_head("upgraded runtimeVersion after major sync", &mut active).await,
            serde_json::to_value(&v101).unwrap()
        );

        test.publish_store_state(Some(&next), None);
        test.import_live(next, HeadRole::NewBest);
        assert_eq!(
            next_head("subsequent upgrade on active", &mut active).await,
            serde_json::to_value(&v102).unwrap()
        );
        assert_eq!(
            next_head("subsequent upgrade on late without duplicate v101", &mut late).await,
            serde_json::to_value(&v102).unwrap()
        );
    }

    #[tokio::test]
    async fn storage_subscription_charges_keys_and_drops_initial_snapshot_after_send() {
        let test = harness(DenyUnsafe::No);
        let genesis_hash = test.genesis.hash();
        let big_value: Vec<u8> = vec![0xAB; 128 << 10];
        let _ = test.state.lock().storage.insert((genesis_hash, b":code".to_vec()), big_value);

        // Many keys are watched; the memory they hold is their only bound.
        let keys: Vec<String> = (0..5_000).map(|index| format!("0x{index:04x}")).collect();
        let mut many =
            test.module.subscribe("state_subscribeStorage", [json!(keys)], 4).await.unwrap();
        let initial = next_json("initial snapshot of many keys", &mut many).await;
        assert_eq!(initial["changes"].as_array().unwrap().len(), keys.len());
        drop(many);

        // Large watched snapshot (`:code`) is delivered and dropped immediately after send.
        let mut rpc = test.module.clone();
        let root = crate::rpc::server::root_budget(4 << 20).unwrap();
        let gate = Arc::new(NotificationGate::new(Arc::clone(&root)));
        let _ = rpc.extensions_mut().insert(Arc::clone(&gate));
        let mut subscription =
            rpc.subscribe("state_subscribeStorage", [json!(["0x3a636f6465"])], 4).await.unwrap();
        let initial = next_json("initial :code snapshot", &mut subscription).await;
        assert_eq!(initial["block"], json!(genesis_hash));
        let hex_len = initial["changes"][0][1].as_str().unwrap().len();
        assert_eq!(hex_len, 2 + (128 << 10) * 2);
        // After draining from NotificationGate (simulating WS poll_message), gate holds 0 bytes.
        let encoded_len = serde_json::to_string(&initial).unwrap().len();
        let wire_len = call::notification_wire_len(
            "state_storage",
            subscription.subscription_id(),
            encoded_len,
        );
        let expected = call::notification_charge_bytes(wire_len);
        let taken = take_ready(&gate, expected, expected);
        drop(taken);
        // Only the watched-key vector remains charged while the subscription stays open.
        assert_eq!(root.limit() - root.remaining(), size_of::<Vec<u8>>() + b":code".len());
        drop(subscription);
        shukuzo_test_utils::wait::completed("subscription releases watched keys", async {
            while root.remaining() != root.limit() {
                tokio::task::yield_now().await;
            }
        })
        .await;

        // Keys that can take more than there is are refused before any is decoded.
        let refused = rpc.subscribe("state_subscribeStorage", [json!(vec![""; 50_000])], 4).await;
        assert!(matches!(refused.unwrap_err(), MethodsError::JsonRpc(_)));

        // A subscriber that has left ends the reads of its snapshot.
        let (output, paused) = tokio::sync::watch::channel(false);
        let pool = Arc::new(tokio::sync::Semaphore::new(1));
        let connection = Connection::new(pool, 1).with_pause(Some(paused));
        let _ = rpc.extensions_mut().insert(connection);
        drop(output);
        let read = test.counters.state_get_batch.load(Ordering::Relaxed);
        let gone = rpc.subscribe("state_subscribeStorage", [json!(["0x01"])], 4).await;
        assert!(matches!(gone.unwrap_err(), MethodsError::JsonRpc(_)));
        assert_eq!(test.counters.state_get_batch.load(Ordering::Relaxed), read);
        assert_eq!(root.remaining(), root.limit());

        // Filtered diff exceeding ResponseLimit is rejected before allocation.
        let huge_pair = format!(r#"["0x01","0x{}"]"#, "ab".repeat(4096));
        let batch = BlockTopChanges {
            block: genesis_hash,
            prefix_json: Box::from(r#"{"block":"0x00","changes":["#),
            entries: vec![client::EncodedStorageEntry {
                key: vec![0x01],
                pair_json: huge_pair.into_boxed_str(),
            }],
            held: Charge::default(),
        };
        assert!(matches!(
            filtered_encoded_len(&batch, &[vec![0x01]], ResponseLimit::new(512, 0)),
            FilteredSize::Close
        ));
    }

    #[tokio::test]
    async fn notification_gate_waits_for_drain_and_rejects_unadmitted_initial_snapshot() {
        let root = crate::rpc::server::root_budget(4 << 20).unwrap();
        let gate = Arc::new(NotificationGate::new(Arc::clone(&root)));
        let large = crate::rpc::server::PER_CONN_NOTIFICATION_BYTES + 4096;

        // Fill the connection ledger past 256 KiB with one large in-flight notification.
        let first = call::tests::try_admit(&gate, large).unwrap();
        first.commit();
        assert!(call::tests::try_admit(&gate, 1024).is_none());

        // A sibling notification waits for ledger drain and succeeds once `take` frees it.
        let waiter_gate = Arc::clone(&gate);
        let waiter = tokio::spawn(async move {
            let AdmitOutcome::Admitted(permit) =
                waiter_gate.admit(1024, Duration::from_secs(5)).await
            else {
                panic!("expected waiting notification to be admitted after drain");
            };
            permit.commit();
        });
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished());
        let drained = take_ready(&gate, large, large);
        drop(drained);
        waiter.await.unwrap();
        let second = take_ready(&gate, 1024, 1024);
        drop(second);
        assert_eq!(root.remaining(), root.limit());

        // Initial storage snapshot admission failure rejects before accept with Busy.
        let test = harness(DenyUnsafe::No);
        let genesis_hash = test.genesis.hash();
        let _ = test
            .state
            .lock()
            .storage
            .insert((genesis_hash, b":code".to_vec()), vec![0xAB; 64 << 10]);
        let mut rpc = test.module.clone();
        let closed_gate = Arc::new(NotificationGate::new(Arc::clone(&root)));
        closed_gate.close();
        let _ = rpc.extensions_mut().insert(closed_gate);
        let error = rpc
            .subscribe("state_subscribeStorage", [json!(["0x3a636f6465"])], 4)
            .await
            .unwrap_err();
        assert!(matches!(error, MethodsError::JsonRpc(_)), "expected Busy error, got {error:?}");
        assert_eq!(root.remaining(), root.limit());
    }

    fn take_ready(gate: &NotificationGate, actual: usize, expected: usize) -> Charge {
        match gate.take_or_wait(actual, expected) {
            call::Taken::Ready(charge) => charge,
            call::Taken::Wait { taken: _, wait: _ } => {
                panic!("expected ready notification charge")
            }
        }
    }

    #[tokio::test]
    async fn notification_gate_zero_shortfall_and_small_reserve_isolation() {
        let root = crate::rpc::server::root_budget(32 << 20).unwrap();
        let gate = Arc::new(NotificationGate::new(Arc::clone(&root)));
        let sub_id = jsonrpsee::types::SubscriptionId::from(String::from(
            "0x0123456789abcdef0123456789abcdef",
        ));
        // Verify serde_json capacity stays within the upper bound across small, medium, and large payloads.
        for pad in [0_usize, 10, 120, 200, 1024, 128 << 10] {
            let text = format!(r#"{{"pad":"{}"}}"#, "x".repeat(pad));
            let raw = RawValue::from_string(text).unwrap();
            let serialized = serde_json::to_string(&jsonrpsee::types::SubscriptionResponse::new(
                std::borrow::Cow::Borrowed("state_storage"),
                jsonrpsee::types::SubscriptionPayload {
                    subscription: sub_id.clone(),
                    result: &raw,
                },
            ))
            .unwrap();
            let wire_len = call::notification_wire_len("state_storage", &sub_id, raw.get().len());
            assert_eq!(wire_len, serialized.len());
            let expected = call::notification_charge_bytes(wire_len);
            let bytes = serialized.into_bytes();
            let actual =
                bytes.capacity().saturating_add(call::tests::notification_chunk_metadata());
            assert!(actual <= expected, "pad={pad}: actual={actual} > expected={expected}");
            let permit = call::tests::try_admit(&gate, expected).unwrap();
            permit.commit();
            // Even with zero remaining large budget, take_or_wait has zero shortfall and clears excess.
            let taken = take_ready(&gate, actual, expected);
            drop(taken);
            assert_eq!(root.remaining(), root.limit(), "pad={pad}");
        }
        assert_eq!(root.remaining(), root.limit());

        // A connection already holding > 64 KiB cannot drain SMALL_RESERVE_BYTES for another small notification.
        let large_free = root.limit() - shukuzo_workers::budget::SMALL_RESERVE_BYTES;
        let _fill = root.charge(large_free - (80 << 10)).unwrap();
        let first = call::tests::try_admit(&gate, 80 << 10).unwrap();
        first.commit();
        assert_eq!(
            root.remaining(),
            shukuzo_workers::budget::SMALL_RESERVE_BYTES,
            "large pool is now exhausted while small reserve stays intact"
        );
        let blocked = gate.admit(4096, Duration::from_millis(20)).await;
        assert!(
            matches!(blocked, AdmitOutcome::TimedOut),
            "slow subscriber holding > 64 KiB must not draw from SMALL_RESERVE_BYTES"
        );
        drop(take_ready(&gate, 80 << 10, 80 << 10));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_slow_large_storage_subscriptions_stay_within_budget() {
        let test = harness(DenyUnsafe::No);
        let genesis_hash = test.genesis.hash();
        let code_value = vec![0xAB_u8; 256 << 10];
        let _ = test
            .state
            .lock()
            .storage
            .insert((genesis_hash, Vec::from(b":code".as_slice())), code_value);

        // Budget fits at most 1-2 concurrent large `:code` snapshots (~1.75 MiB peak each: raw +
        // encoded + doubled notification buffer), forcing excess concurrent subscribers to reject
        // with Busy while every raw and encoded snapshot stays charged against `root`.
        let limit = 3 << 20;
        let peak_charged = Arc::new(AtomicUsize::new(0));
        let peak_seen = Arc::clone(&peak_charged);
        let root = Arc::new(
            Budget::with_account(
                limit,
                move |bytes| {
                    let _ = peak_seen.fetch_max(bytes, Ordering::AcqRel);
                    Ok(())
                },
                |_bytes| {},
            )
            .unwrap(),
        );
        let mut handles = Vec::new();
        for _ in 0..8 {
            let mut rpc = test.module.clone();
            let gate = Arc::new(NotificationGate::new(Arc::clone(&root)));
            let _ = rpc.extensions_mut().insert(Arc::clone(&gate));
            handles.push(tokio::spawn(async move {
                let outcome =
                    rpc.subscribe("state_subscribeStorage", [json!(["0x3a636f6465"])], 1).await;
                (outcome, gate)
            }));
        }

        let mut accepted = Vec::new();
        let mut rejected = 0_usize;
        for handle in handles {
            let (outcome, gate) = handle.await.unwrap();
            match outcome {
                Ok(sub) => accepted.push((sub, gate)),
                Err(MethodsError::JsonRpc(error)) => {
                    assert_eq!(
                        error.code(),
                        jsonrpsee::types::error::ErrorCode::ServerIsBusy.code()
                    );
                    rejected += 1;
                }
                Err(other) => panic!("unexpected subscription error: {other:?}"),
            }
        }
        assert!(!accepted.is_empty(), "at least one subscription fits within the budget");
        assert!(rejected > 0, "excess concurrent slow snapshots must refuse with Busy");
        let peak = peak_charged.load(Ordering::Acquire);
        assert!(peak <= limit, "peak charged bytes {peak} exceeded budget {limit}");
        assert!(
            peak >= accepted.len() * (512 << 10),
            "peak charged bytes {peak} did not account for {} admitted snapshots",
            accepted.len()
        );
        let live_charged = root.limit() - root.remaining();
        assert!(
            live_charged >= accepted.len() * (512 << 10) && live_charged <= limit,
            "live unread snapshots charged {live_charged} bytes outside expected range"
        );

        for (mut sub, gate) in accepted {
            let initial = next_json("admitted :code snapshot", &mut sub).await;
            assert_eq!(initial["block"], json!(genesis_hash));
            gate.close();
            drop(sub);
        }
        shukuzo_test_utils::wait::completed("subscription tasks release watched keys", async {
            while root.remaining() != root.limit() {
                tokio::task::yield_now().await;
            }
        })
        .await;
    }
}
