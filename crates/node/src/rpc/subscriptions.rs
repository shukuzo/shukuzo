//! Shared zero-reencode Substrate subscriptions (`chain_subscribe*`, `state_subscribe*`).
//!
//! Each head, runtime-version, and storage feed is encoded once per block in `RemoteClient` and
//! fanned out as a shared `Arc<RawValue>` (or pre-encoded storage diff batch) so subscribers only
//! wrap their own JSON-RPC notification envelope. All initial snapshots run asynchronously off the
//! connection event-loop threads.

use core::fmt;
use core::time::Duration;
use std::sync::Arc;

use jsonrpsee::core::RegisterMethodError;
use jsonrpsee::core::server::{
    SendTimeoutError, SubscriptionCloseResponse, SubscriptionMessage, SubscriptionSink,
};
use jsonrpsee::types::ErrorObjectOwned;
use jsonrpsee::{Extensions, PendingSubscriptionSink, RpcModule};
use sc_rpc_api::{DenyUnsafe, state};
use serde::de::{self, Deserializer, SeqAccess, Visitor};
use serde_json::value::RawValue;
use shukuzo_core::memory::{Budget, Charge};
use sp_core::storage::StorageKey;
use tokio::sync::broadcast;

use crate::rpc::RpcError;
use crate::rpc::answer::{Response, ResponseLimit};
use crate::rpc::concurrency::{self, Connection, Subscription};
use crate::rpc::remote::client::{
    self, BlockTopChanges, ChargedRaw, EncodedHeader, HeadFeedKind, RemoteClient,
    RuntimeVersionUpdate, StorageSnapshotError,
};
use crate::rpc::server::{AdmitOutcome, NotificationGate, NotificationPermit, call};

/// Maximum storage keys a single `state_subscribeStorage` subscription may watch.
const MAX_WATCHED_STORAGE_KEYS: usize = 1_024;

/// Maximum aggregate raw key bytes a single `state_subscribeStorage` subscription may watch.
const MAX_WATCHED_STORAGE_BYTES: usize = 128 << 10;

struct BoundedStorageKeys(Vec<StorageKey>);

struct KeysVisitor;

impl<'de> Visitor<'de> for KeysVisitor {
    type Value = BoundedStorageKeys;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a bounded array of storage keys")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let mut keys = Vec::new();
        let mut total_bytes: usize = 0;
        // Bound: terminates when `seq` ends or `MAX_WATCHED_STORAGE_KEYS` / `MAX_WATCHED_STORAGE_BYTES` is exceeded.
        while let Some(key) = seq.next_element::<StorageKey>()? {
            if keys.len() >= MAX_WATCHED_STORAGE_KEYS {
                return Err(de::Error::custom(format!(
                    "storage subscription exceeds {MAX_WATCHED_STORAGE_KEYS} keys"
                )));
            }
            total_bytes = total_bytes.saturating_add(key.0.len());
            if total_bytes > MAX_WATCHED_STORAGE_BYTES {
                return Err(de::Error::custom(format!(
                    "storage subscription keys exceed {MAX_WATCHED_STORAGE_BYTES} bytes"
                )));
            }
            keys.push(key);
        }
        Ok(BoundedStorageKeys(keys))
    }
}

impl<'de> serde::Deserialize<'de> for BoundedStorageKeys {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_seq(KeysVisitor)
    }
}

enum FeedPayload {
    Shared(Arc<RawValue>),
    Charged(Arc<ChargedRaw>),
}

impl FeedPayload {
    fn as_raw(&self) -> &RawValue {
        match self {
            Self::Shared(raw) => raw,
            Self::Charged(charged) => charged.as_raw(),
        }
    }
}

/// Result of admitting and delivering one gated subscription notification.
pub(crate) enum SendOutcome {
    Sent,
    Closed,
    TimedOut,
}

#[derive(serde::Deserialize)]
struct StorageSubscriptionParams {
    keys: Option<BoundedStorageKeys>,
}

/// Builds the Substrate subscription RPC module with all exact SDK method and unsubscribe aliases.
pub(crate) fn module(client: Arc<RemoteClient>) -> Result<RpcModule<()>, RegisterMethodError> {
    let mut rpc = RpcModule::new(client);
    register_heads(&mut rpc)?;
    register_state(&mut rpc)?;
    Ok(rpc.remove_context())
}

fn register_heads(rpc: &mut RpcModule<Arc<RemoteClient>>) -> Result<(), RegisterMethodError> {
    let _ = rpc.register_subscription(
        "chain_subscribeNewHeads",
        "chain_newHead",
        "chain_unsubscribeNewHeads",
        async |_params, pending, client, ext| {
            let gate = ext.get::<Arc<NotificationGate>>().cloned();
            drop(ext);
            serve_heads(Arc::clone(client.as_ref()), HeadFeedKind::New, gate, pending).await
        },
    )?;
    rpc.register_alias("subscribe_newHead", "chain_subscribeNewHeads")?;
    rpc.register_alias("chain_subscribeNewHead", "chain_subscribeNewHeads")?;
    rpc.register_alias("unsubscribe_newHead", "chain_unsubscribeNewHeads")?;
    rpc.register_alias("chain_unsubscribeNewHead", "chain_unsubscribeNewHeads")?;

    let _ = rpc.register_subscription(
        "chain_subscribeAllHeads",
        "chain_allHead",
        "chain_unsubscribeAllHeads",
        async |_params, pending, client, ext| {
            let gate = ext.get::<Arc<NotificationGate>>().cloned();
            drop(ext);
            serve_heads(Arc::clone(client.as_ref()), HeadFeedKind::All, gate, pending).await
        },
    )?;

    let _ = rpc.register_subscription(
        "chain_subscribeFinalizedHeads",
        "chain_finalizedHead",
        "chain_unsubscribeFinalizedHeads",
        async |_params, pending, client, ext| {
            let gate = ext.get::<Arc<NotificationGate>>().cloned();
            drop(ext);
            serve_heads(Arc::clone(client.as_ref()), HeadFeedKind::Finalized, gate, pending).await
        },
    )?;
    rpc.register_alias("chain_subscribeFinalisedHeads", "chain_subscribeFinalizedHeads")?;
    rpc.register_alias("chain_unsubscribeFinalisedHeads", "chain_unsubscribeFinalizedHeads")?;
    Ok(())
}

fn register_state(rpc: &mut RpcModule<Arc<RemoteClient>>) -> Result<(), RegisterMethodError> {
    let _ = rpc.register_subscription(
        "state_subscribeRuntimeVersion",
        "state_runtimeVersion",
        "state_unsubscribeRuntimeVersion",
        async |_params, pending, client, ext| {
            let gate = ext.get::<Arc<NotificationGate>>().cloned();
            drop(ext);
            serve_runtime_version(Arc::clone(client.as_ref()), gate, pending).await
        },
    )?;
    rpc.register_alias("chain_subscribeRuntimeVersion", "state_subscribeRuntimeVersion")?;
    rpc.register_alias("chain_unsubscribeRuntimeVersion", "state_unsubscribeRuntimeVersion")?;

    let _ = rpc.register_subscription(
        "state_subscribeStorage",
        "state_storage",
        "state_unsubscribeStorage",
        async |params, pending, client, ext| {
            let deny_unsafe = ext.get::<DenyUnsafe>().copied().unwrap_or(DenyUnsafe::Yes);
            let limit = response_limit(&ext);
            let admission = ext.get::<Connection>().cloned().map(Connection::subscription);
            let gate = ext.get::<Arc<NotificationGate>>().cloned();
            let root = match ext.get::<Response>() {
                Some(response) => Some(Arc::clone(response.root())),
                None => gate.as_ref().map(|gate| Arc::clone(gate.root())),
            };
            // Keep `ext` (and its input `Charge`) alive through parameter deserialization.
            let parsed = crate::rpc::parameters(&params, |sequence| {
                Ok(StorageSubscriptionParams { keys: sequence.optional_next().map_err(Box::new)? })
            });
            drop(params);
            drop(ext);
            let keys = match parsed {
                Ok(StorageSubscriptionParams { keys }) => keys.map(|bounded| bounded.0),
                Err(error) => {
                    pending.reject(*error).await;
                    return SubscriptionCloseResponse::None;
                }
            };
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
                        keys,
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
    drive_feed(sink, None, gate, &mut updates, |item: Arc<ChargedRaw>| {
        Some(FeedPayload::Charged(item))
    })
    .await
}

fn state_client_error(error: Box<sp_blockchain::Error>) -> ErrorObjectOwned {
    ErrorObjectOwned::from(state::Error::Client(error))
}

fn response_limit(extensions: &Extensions) -> Option<ResponseLimit> {
    match extensions.get::<Response>() {
        Some(response) => Some(response.limit()),
        None => extensions.get::<ResponseLimit>().copied(),
    }
}

async fn serve_heads(
    client: Arc<RemoteClient>,
    kind: HeadFeedKind,
    gate: Option<Arc<NotificationGate>>,
    pending: PendingSubscriptionSink,
) -> SubscriptionCloseResponse {
    let (initial_hash, cached, mut updates) = client.subscribe_head_feed(kind);
    let Ok(sink) = pending.accept().await else { return SubscriptionCloseResponse::None };
    let initial = match cached {
        Some(encoded) => Some(encoded),
        None => {
            tokio::select! {
                biased;
                () = sink.closed() => return SubscriptionCloseResponse::None,
                loaded = client.load_initial_header(kind, &initial_hash) => loaded,
            }
        }
    };
    let mut skip = initial.as_ref().map(|header| header.hash);
    let raw = initial.map(|header| FeedPayload::Shared(header.json));
    drive_feed(sink, raw, gate.as_deref(), &mut updates, |item: EncodedHeader| {
        if skip.take().is_some_and(|sent| sent == item.hash) {
            None
        } else {
            Some(FeedPayload::Shared(item.json))
        }
    })
    .await
}

async fn serve_runtime_version(
    client: Arc<RemoteClient>,
    gate: Option<Arc<NotificationGate>>,
    pending: PendingSubscriptionSink,
) -> SubscriptionCloseResponse {
    let (best, cached, mut updates) = client.subscribe_runtime_version();
    let initial = match cached {
        Some(update) => update,
        None => match client.load_initial_runtime_version(&best).await {
            Ok(update) => update,
            Err(error) => {
                pending.reject(state_client_error(error)).await;
                return SubscriptionCloseResponse::None;
            }
        },
    };
    let Ok(sink) = pending.accept().await else { return SubscriptionCloseResponse::None };
    let mut code_hash = initial.code_hash;
    let mut json = Arc::clone(&initial.json);
    drive_feed(
        sink,
        Some(FeedPayload::Shared(initial.json)),
        gate.as_deref(),
        &mut updates,
        |item: RuntimeVersionUpdate| {
            if item.code_hash == code_hash || item.json.get() == json.get() {
                return None;
            }
            code_hash = item.code_hash;
            json = Arc::clone(&item.json);
            Some(FeedPayload::Shared(item.json))
        },
    )
    .await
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

async fn prepare_watched_keys(
    keys: &[StorageKey],
    root: Option<&Arc<Budget>>,
) -> Result<(Vec<Vec<u8>>, Option<Charge>), RpcError> {
    let mut watched: Vec<Vec<u8>> = keys.iter().map(|key| key.0.clone()).collect();
    watched.sort_unstable();
    watched.dedup();
    watched.shrink_to_fit();
    let watched_bytes = watched
        .capacity()
        .saturating_mul(size_of::<Vec<u8>>())
        .saturating_add(watched.iter().map(Vec::capacity).sum::<usize>());
    let charge = match root {
        Some(budget) => match budget.try_charge(watched_bytes) {
            Ok(charge) => Some(charge),
            Err(_) => {
                match tokio::time::timeout(concurrency::TARGET, budget.charge_wait(watched_bytes))
                    .await
                {
                    Ok(Ok(charge)) => Some(charge),
                    Ok(Err(error)) => return Err(RpcError::ChargeAnswer(error)),
                    Err(_) => return Err(RpcError::Busy),
                }
            }
        },
        None => None,
    };
    Ok((watched, charge))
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
    keys: Vec<StorageKey>,
    pending: PendingSubscriptionSink,
) -> SubscriptionCloseResponse {
    let permit = match admission.as_ref() {
        Some(subscription) => Some(subscription.admit().await),
        None => None,
    };
    let (initial_block, mut updates) = client.subscribe_storage_filtered();
    let (watched, _watched_charge_guard) = match prepare_watched_keys(&keys, root.as_ref()).await {
        Ok(parts) => parts,
        Err(error) => {
            drop((permit, admission));
            pending.reject(ErrorObjectOwned::from(error)).await;
            return SubscriptionCloseResponse::None;
        }
    };
    let reader = Arc::clone(&client);
    let read_root = root.clone();
    let initial = crate::blocking::run(move || {
        reader.read_storage_snapshot(&initial_block, &keys, limit, read_root.as_ref())
    })
    .await;
    drop((permit, admission));
    let Some((pending, snapshot)) = unwrap_or_reject_snapshot(initial, pending).await else {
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

async fn unwrap_or_reject_snapshot(
    initial: Result<Result<client::StorageSnapshot, StorageSnapshotError>, tokio::task::JoinError>,
    pending: PendingSubscriptionSink,
) -> Option<(PendingSubscriptionSink, client::StorageSnapshot)> {
    match initial {
        Ok(Ok(snapshot)) => Some((pending, snapshot)),
        Ok(Err(StorageSnapshotError::Exceeded { maximum })) => {
            pending.reject(ErrorObjectOwned::from(RpcError::Exceeded { maximum })).await;
            None
        }
        Ok(Err(StorageSnapshotError::Busy)) => {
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

fn add_matched_entry(
    total: &mut usize,
    matched: &mut usize,
    pair_len: usize,
    limit: ResponseLimit,
) -> bool {
    *total = total.saturating_add(usize::from(*matched > 0)).saturating_add(pair_len);
    if !limit.fits(*total) {
        return false;
    }
    *matched += 1;
    true
}

fn scan_sorted_entries(
    batch: &BlockTopChanges,
    watched: &[Vec<u8>],
    limit: ResponseLimit,
    total: &mut usize,
    matched: &mut usize,
) -> bool {
    let mut left: usize = 0;
    let mut right: usize = 0;
    // Bound: advances at least one index toward `batch.entries.len()` or `watched.len()`.
    while let (Some(entry), Some(key)) = (batch.entries.get(left), watched.get(right)) {
        match entry.key.as_slice().cmp(key.as_slice()) {
            core::cmp::Ordering::Less => left += 1,
            core::cmp::Ordering::Greater => right += 1,
            core::cmp::Ordering::Equal => {
                if !add_matched_entry(total, matched, entry.pair_json.len(), limit) {
                    return false;
                }
                left += 1;
                right += 1;
            }
        }
    }
    true
}

/// Checks whether a filtered JSON `StorageChangeSet` fits `limit` and returns its exact byte
/// length before allocating or encoding it.
fn filtered_encoded_len(
    batch: &BlockTopChanges,
    watched: &[Vec<u8>],
    limit: ResponseLimit,
) -> FilteredSize {
    if batch.entries.is_empty() || watched.is_empty() {
        return FilteredSize::Skip;
    }
    let mut matched: usize = 0;
    let mut total = batch.prefix_json.len().saturating_add(2);
    if watched.len().saturating_mul(8) < batch.entries.len() {
        for key in watched {
            let Ok(index) =
                batch.entries.binary_search_by(|entry| entry.key.as_slice().cmp(key.as_slice()))
            else {
                continue;
            };
            let Some(entry) = batch.entries.get(index) else { continue };
            if !add_matched_entry(&mut total, &mut matched, entry.pair_json.len(), limit) {
                return FilteredSize::Close;
            }
        }
    } else if !scan_sorted_entries(batch, watched, limit, &mut total, &mut matched) {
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

async fn drive_feed<T: Clone, F: FnMut(T) -> Option<FeedPayload>>(
    sink: SubscriptionSink,
    initial: Option<FeedPayload>,
    gate: Option<&NotificationGate>,
    updates: &mut broadcast::Receiver<T>,
    mut accept: F,
) -> SubscriptionCloseResponse {
    if let Some(payload) = initial {
        let sent =
            send_gated(&sink, payload.as_raw(), gate, crate::sockets::KEEPALIVE_TIMEOUT).await;
        drop(payload);
        if !matches!(sent, SendOutcome::Sent) {
            return SubscriptionCloseResponse::None;
        }
    }
    // Bound: exits when the subscriber closes, unsubscribes, or lags past broadcast capacity.
    loop {
        let next = tokio::select! {
            biased;
            () = sink.closed() => return SubscriptionCloseResponse::None,
            event = updates.recv() => event,
        };
        let Ok(item) = next else { return SubscriptionCloseResponse::None };
        let Some(payload) = accept(item) else { continue };
        if !matches!(
            send_gated(&sink, payload.as_raw(), gate, crate::sockets::KEEPALIVE_TIMEOUT).await,
            SendOutcome::Sent
        ) {
            return SubscriptionCloseResponse::None;
        }
    }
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
    #[cfg(not(target_os = "linux"))]
    use shukuzo_workers::shared_page::SharedPageReader;
    use shukuzo_workers::shared_page::Snapshot;
    #[cfg(target_os = "linux")]
    use shukuzo_workers::shared_page::{SharedPageWriter, StoreStateUpdate};
    use sp_consensus::BlockOrigin;
    use sp_core::H256;
    use sp_core::storage::{StorageChangeSet, StorageData};
    use sp_runtime::{Digest, DigestItem};
    use sp_version::RuntimeVersion;

    use super::*;
    use crate::boundary::wire::{self, BlockChangesReply, Request, StateCodeReply, WireError};
    use crate::boundary::{
        BoundaryClient, BoundaryError, BoundaryTransport, CallLane, PendingFlightHandle,
    };
    use crate::rpc::remote::backend::RemoteBackend;
    use crate::rpc::remote::client::{HeadRole, ImportSync};
    use crate::rpc::remote::executor::RemoteCallExecutor;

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
                    Ok(state.headers.get(&op.block).cloned().encode())
                }
                Request::StateCode(op) => {
                    let _ = self.counters.state_code.fetch_add(1, Ordering::Relaxed);
                    let Some((code_hash, version)) = state.codes.get(&op.block) else {
                        return Err(BoundaryError::Remote(WireError::StateDiscarded {
                            hash: op.block,
                        }));
                    };
                    Ok(StateCodeReply {
                        root: H256::zero(),
                        code_hash: *code_hash,
                        version: RecordedVersion(version.clone()),
                    }
                    .encode())
                }
                Request::StateGet(op) => {
                    let _ = self.counters.state_get.fetch_add(1, Ordering::Relaxed);
                    Ok(state.storage.get(&(op.block, op.key)).cloned().encode())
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
                    Ok(values.encode())
                }
                Request::BlockChanges(op) => {
                    let _ = self.counters.block_changes.fetch_add(1, Ordering::Relaxed);
                    let reply =
                        state.block_changes.get(&op.block).cloned().unwrap_or(BlockChangesReply {
                            top: Vec::new(),
                            children: Vec::new(),
                            next: None,
                        });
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

        fn open_flight(
            &self,
            _encoded_request: &[u8],
        ) -> Result<Box<dyn PendingFlightHandle>, BoundaryError> {
            Err(BoundaryError::Unsupported)
        }

        fn notify_fatal(&self, _error: &BoundaryError) {}
    }

    struct Harness {
        client: Arc<RemoteClient>,
        module: RpcModule<()>,
        state: Arc<Mutex<MockChain>>,
        counters: Arc<Counters>,
        #[cfg(target_os = "linux")]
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
        #[cfg(target_os = "linux")]
        let (writer, reader) = {
            let writer = SharedPageWriter::try_new(&initial_snap).unwrap();
            let reader = writer.reader().unwrap();
            (writer, reader)
        };
        #[cfg(not(target_os = "linux"))]
        let reader = SharedPageReader::from_snapshot(&initial_snap);
        let reader = Arc::new(reader);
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
        Harness {
            client,
            module: rpc,
            state,
            counters,
            #[cfg(target_os = "linux")]
            writer,
            genesis,
        }
    }

    impl Harness {
        fn publish_store_state(&self, best: Option<&Header>, finalized: Option<&Header>) {
            {
                let mut guard = self.state.lock();
                for header in [best, finalized].into_iter().flatten() {
                    let _ = guard.headers.insert(header.hash(), header.clone());
                }
            }
            #[cfg(target_os = "linux")]
            {
                let snap = self.writer.snapshot();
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
        }

        fn import_live(&self, header: Header, head_role: HeadRole) {
            self.client
                .notify_block_import(
                    header,
                    BlockOrigin::NetworkBroadcast,
                    head_role,
                    None,
                    ImportSync::Live,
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
        let replacement_names: BTreeSet<String> =
            replacement.method_names().map(String::from).collect();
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
        let methods = ["chain_subscribeNewHeads", "chain_subscribeNewHead", "subscribe_newHead"];

        let mut join_subs = Vec::with_capacity(total);
        for index in 0..total {
            let rpc = test.module.clone();
            let method = methods[index % methods.len()];
            join_subs.push(tokio::spawn(async move {
                rpc.subscribe(method, EmptyServerParams::new(), 8).await.unwrap()
            }));
        }
        let mut new_subs = Vec::with_capacity(total);
        for handle in join_subs {
            new_subs.push(handle.await.unwrap());
        }
        let mut all_sub = test
            .module
            .subscribe("chain_subscribeAllHeads", EmptyServerParams::new(), 8)
            .await
            .unwrap();
        let mut fin_sub = test
            .module
            .subscribe("chain_subscribeFinalisedHeads", EmptyServerParams::new(), 8)
            .await
            .unwrap();

        let expected_genesis = serde_json::to_value(&test.genesis).unwrap();
        for sub in &mut new_subs {
            assert_eq!(next_json("initial newHead", sub).await, expected_genesis);
        }
        assert_eq!(next_json("initial allHead", &mut all_sub).await, expected_genesis);
        assert_eq!(next_json("initial finalizedHead", &mut fin_sub).await, expected_genesis);

        let init_ipcs = test.counters.header.load(Ordering::Relaxed);
        assert!(init_ipcs <= 2, "expected <= 2 cold HeaderRequest IPCs, got {init_ipcs}");

        // Fork block reaches allHeads only.
        let fork = make_header(&test.genesis.hash(), 1, 99);
        test.import_live(fork.clone(), HeadRole::Fork);
        assert_eq!(
            next_json("fork allHead", &mut all_sub).await,
            serde_json::to_value(&fork).unwrap()
        );

        // New-best block reaches every newHeads and allHeads subscriber.
        let block1 = make_header(&test.genesis.hash(), 1, 2);
        test.publish_store_state(Some(&block1), None);
        test.import_live(block1.clone(), HeadRole::NewBest);
        let expected_b1 = serde_json::to_value(&block1).unwrap();
        for sub in &mut new_subs {
            assert_eq!(next_json("block 1 newHead", sub).await, expected_b1);
        }
        assert_eq!(next_json("block 1 allHead", &mut all_sub).await, expected_b1);

        // Finalized block reaches finalizedHeads with zero extra HeaderRequest IPCs.
        test.emit_finalized(block1);
        assert_eq!(next_json("block 1 finalizedHead", &mut fin_sub).await, expected_b1);
        assert_eq!(test.counters.header.load(Ordering::Relaxed), init_ipcs);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_runtime_version_subscribers_dedup_ipc_and_broadcast_upgrades_only() {
        let test = harness(DenyUnsafe::No);
        let total = 16_usize;
        let v100 = make_version(100);
        let v101 = make_version(101);
        let methods = ["state_subscribeRuntimeVersion", "chain_subscribeRuntimeVersion"];

        let mut handles = Vec::with_capacity(total);
        for index in 0..total {
            let rpc = test.module.clone();
            let method = methods[index % methods.len()];
            handles.push(tokio::spawn(async move {
                rpc.subscribe(method, EmptyServerParams::new(), 4).await.unwrap()
            }));
        }
        let mut subs = Vec::with_capacity(total);
        for handle in handles {
            subs.push(handle.await.unwrap());
        }

        let expected_v100 = serde_json::to_value(&v100).unwrap();
        for sub in &mut subs {
            assert_eq!(next_json("initial runtimeVersion", sub).await, expected_v100);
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
        let _ = tokio::time::timeout(Duration::from_millis(50), subs[0].next::<Value>())
            .await
            .unwrap_err();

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
            assert_eq!(next_json("upgraded runtimeVersion", sub).await, expected_v101);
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
        assert!(!test.client.has_storage_subscribers());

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
                children: Vec::new(),
                next: None,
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
        assert!(!test.client.has_storage_subscribers());
        let block2 = make_header(&b1_hash, 2, 8);
        test.publish_store_state(Some(&block2), None);
        test.import_live(block2, HeadRole::NewBest);
        assert_eq!(test.counters.block_changes.load(Ordering::Relaxed), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn slow_subscriber_closes_without_blocking_fast_subscribers_and_lag_closes_cleanly() {
        let test = harness(DenyUnsafe::No);
        let mut fast = test
            .module
            .subscribe("chain_subscribeNewHeads", EmptyServerParams::new(), 64)
            .await
            .unwrap();
        let mut slow = test
            .module
            .subscribe("chain_subscribeNewHeads", EmptyServerParams::new(), 1)
            .await
            .unwrap();

        let _ = next_json("initial fast head", &mut fast).await;
        let mut parent = test.genesis.hash();
        let total_blocks = u32::try_from(client::SHARED_FEED_CAPACITY + 2).unwrap();
        for number in 1..=total_blocks {
            let header = make_header(&parent, number, u8::try_from(number + 20).unwrap());
            let hash = header.hash();
            test.publish_store_state(Some(&header), None);
            test.import_live(header.clone(), HeadRole::NewBest);
            assert_eq!(
                next_json("fast head", &mut fast).await,
                serde_json::to_value(&header).unwrap()
            );
            parent = hash;
        }

        let mut drained = 0_usize;
        // Bound: slow subscriber channel holds at most two items before closing.
        while let Ok(Some(_)) =
            tokio::time::timeout(Duration::from_millis(200), slow.next::<Value>()).await
        {
            drained += 1;
            assert!(drained <= 2, "slow subscriber must close instead of buffering unboundedly");
        }
        assert!(
            shukuzo_test_utils::wait::completed("slow subscription closes", slow.next::<Value>())
                .await
                .is_none()
        );

        #[cfg(target_os = "linux")]
        {
            test.client.close_chain_subscriptions();
            assert!(
                shukuzo_test_utils::wait::completed(
                    "lagged subscription closes",
                    fast.next::<Value>()
                )
                .await
                .is_none()
            );
            let mut fresh = test
                .module
                .subscribe("chain_subscribeNewHeads", EmptyServerParams::new(), 4)
                .await
                .unwrap();
            assert_eq!(
                next_json("fresh head after lag", &mut fresh).await["number"],
                format!("{total_blocks:#x}")
            );
        }
        #[cfg(not(target_os = "linux"))]
        drop(fast);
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

    #[cfg(target_os = "linux")]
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
                        children: Vec::new(),
                        next: None,
                    },
                );
            }
        }

        // Wakeup delivered block1 while SharedPage is already ahead at block3.
        test.publish_store_state(Some(&block1), None);
        test.import_live(block1, HeadRole::NewBest);
        test.publish_store_state(Some(&block3), None);

        let mut head_sub = test
            .module
            .subscribe("chain_subscribeNewHeads", EmptyServerParams::new(), 8)
            .await
            .unwrap();
        let mut rv_sub = test
            .module
            .subscribe("state_subscribeRuntimeVersion", EmptyServerParams::new(), 8)
            .await
            .unwrap();
        let mut storage_sub =
            test.module.subscribe("state_subscribeStorage", [json!(["0x01"])], 8).await.unwrap();

        assert_eq!(next_json("monotonic initial head", &mut head_sub).await["number"], "0x1");
        assert_eq!(
            next_json("monotonic initial runtimeVersion", &mut rv_sub).await,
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
                next_json("next monotonic head", &mut head_sub).await["number"],
                expected_num
            );
            let next_storage = next_json("next monotonic storage", &mut storage_sub).await;
            assert_eq!(next_storage["block"], json!(hash));
            assert_eq!(next_storage["changes"], json!([["0x01", expected_val]]));
        }
        assert_eq!(
            next_json("monotonic upgraded runtimeVersion", &mut rv_sub).await,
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
                BlockChangesReply {
                    top: vec![(vec![0x01], Some(vec![0xFF]))],
                    children: Vec::new(),
                    next: None,
                },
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
        let mut active = test
            .module
            .subscribe("state_subscribeRuntimeVersion", EmptyServerParams::new(), 4)
            .await
            .unwrap();
        assert_eq!(
            next_json("initial runtimeVersion", &mut active).await,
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
            )
            .unwrap();

        let mut late = test
            .module
            .subscribe("state_subscribeRuntimeVersion", EmptyServerParams::new(), 4)
            .await
            .unwrap();
        assert_eq!(
            next_json("late initial runtimeVersion", &mut late).await,
            serde_json::to_value(&v101).unwrap()
        );

        test.publish_store_state(Some(&live), None);
        test.import_live(live, HeadRole::NewBest);
        assert_eq!(
            next_json("upgraded runtimeVersion after major sync", &mut active).await,
            serde_json::to_value(&v101).unwrap()
        );

        test.publish_store_state(Some(&next), None);
        test.import_live(next, HeadRole::NewBest);
        assert_eq!(
            next_json("subsequent upgrade on active", &mut active).await,
            serde_json::to_value(&v102).unwrap()
        );
        assert_eq!(
            next_json("subsequent upgrade on late without duplicate v101", &mut late).await,
            serde_json::to_value(&v102).unwrap()
        );
    }

    #[tokio::test]
    async fn storage_subscription_bounds_keys_and_drops_initial_snapshot_after_send() {
        let test = harness(DenyUnsafe::No);
        let genesis_hash = test.genesis.hash();
        let big_value: Vec<u8> = vec![0xAB; 128 << 10];
        let _ = test.state.lock().storage.insert((genesis_hash, b":code".to_vec()), big_value);

        // Over MAX_WATCHED_STORAGE_KEYS must be rejected during deserialization.
        let too_many: Vec<String> =
            (0..=MAX_WATCHED_STORAGE_KEYS).map(|index| format!("0x{index:04x}")).collect();
        let error = test
            .module
            .subscribe("state_subscribeStorage", [json!(too_many)], 4)
            .await
            .unwrap_err();
        assert!(matches!(error, MethodsError::JsonRpc(_)), "expected param error, got {error:?}");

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
            call::Taken::Wait { taken: _, wait: _ } | call::Taken::Exhausted => {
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
