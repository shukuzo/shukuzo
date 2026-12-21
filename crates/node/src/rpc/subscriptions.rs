//! Shared zero-reencode Substrate subscriptions (`chain_subscribe*`, `state_subscribe*`).
//!
//! Each head, runtime-version, and storage feed is encoded once per block in `RemoteClient` and
//! fanned out as a shared `Arc<RawValue>` (or pre-encoded storage diff batch) so subscribers only
//! wrap their own JSON-RPC notification envelope. All initial snapshots run asynchronously off the
//! connection event-loop threads.

use std::collections::VecDeque;
use std::sync::Arc;

use jsonrpsee::core::RegisterMethodError;
use jsonrpsee::core::server::{
    SubscriptionCloseResponse, SubscriptionMessage, SubscriptionSink, TrySendError,
};
use jsonrpsee::types::ErrorObjectOwned;
use jsonrpsee::{Extensions, PendingSubscriptionSink, RpcModule};
use sc_rpc_api::{DenyUnsafe, state};
use serde::Deserialize;
use serde_json::value::RawValue;
use sp_core::storage::StorageKey;
use tokio::sync::broadcast;

use crate::rpc::RpcError;
use crate::rpc::answer::{Response, ResponseLimit};
use crate::rpc::concurrency::{Connection, Subscription};
use crate::rpc::remote::client::{
    self, BlockTopChanges, EncodedHeader, HeadFeedKind, RemoteClient, RuntimeVersionUpdate,
    StorageSnapshotError,
};

/// Maximum queued notifications per slow subscriber before dropping the subscription, matching
/// `sc-rpc`'s `DEFAULT_BUF_SIZE = 16`.
const MAX_BUFFERED_ITEMS: usize = 16;

#[derive(Deserialize)]
struct StorageSubscriptionParams {
    keys: Option<Vec<StorageKey>>,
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
            drop(ext);
            serve_heads(Arc::clone(client.as_ref()), HeadFeedKind::New, pending).await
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
            drop(ext);
            serve_heads(Arc::clone(client.as_ref()), HeadFeedKind::All, pending).await
        },
    )?;

    let _ = rpc.register_subscription(
        "chain_subscribeFinalizedHeads",
        "chain_finalizedHead",
        "chain_unsubscribeFinalizedHeads",
        async |_params, pending, client, ext| {
            drop(ext);
            serve_heads(Arc::clone(client.as_ref()), HeadFeedKind::Finalized, pending).await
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
            drop(ext);
            serve_runtime_version(Arc::clone(client.as_ref()), pending).await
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
            drop(ext);
            let parsed = crate::rpc::parameters(&params, |sequence| {
                Ok(StorageSubscriptionParams { keys: sequence.optional_next().map_err(Box::new)? })
            });
            drop(params);
            let keys = match parsed {
                Ok(StorageSubscriptionParams { keys }) => keys,
                Err(error) => {
                    pending.reject(*error).await;
                    return SubscriptionCloseResponse::None;
                }
            };
            match keys {
                None => {
                    if let Err(error) = deny_unsafe.check_if_safe() {
                        pending.reject(ErrorObjectOwned::from(error)).await;
                        return SubscriptionCloseResponse::None;
                    }
                    let mut updates = client.subscribe_storage_wildcard();
                    let Ok(sink) = pending.accept().await else {
                        return SubscriptionCloseResponse::None;
                    };
                    drive_feed(sink, None, &mut updates, Some).await
                }
                Some(keys) if keys.is_empty() => {
                    let limit = limit.expect("dispatch installs the response limit");
                    serve_storage_empty(client.as_ref(), limit, pending).await
                }
                Some(keys) => {
                    let limit = limit.expect("dispatch installs the response limit");
                    serve_storage_filtered(
                        Arc::clone(client.as_ref()),
                        limit,
                        admission,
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
    let raw = initial.as_ref().map(|header| header.json.as_ref());
    drive_feed(sink, raw, &mut updates, |item: EncodedHeader| {
        if skip.take().is_some_and(|sent| sent == item.hash) { None } else { Some(item.json) }
    })
    .await
}

async fn serve_runtime_version(
    client: Arc<RemoteClient>,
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
    drive_feed(sink, Some(&initial.json), &mut updates, |item: RuntimeVersionUpdate| {
        if item.code_hash == code_hash || item.json.get() == json.get() {
            return None;
        }
        code_hash = item.code_hash;
        json = Arc::clone(&item.json);
        Some(item.json)
    })
    .await
}

async fn serve_storage_empty(
    client: &RemoteClient,
    limit: ResponseLimit,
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
    let Ok(sink) = pending.accept().await else { return SubscriptionCloseResponse::None };
    if sink.send(notification_message(&sink, &initial)).await.is_err() {
        return SubscriptionCloseResponse::None;
    }
    sink.closed().await;
    SubscriptionCloseResponse::None
}

async fn serve_storage_filtered(
    client: Arc<RemoteClient>,
    limit: ResponseLimit,
    admission: Option<Subscription>,
    keys: Vec<StorageKey>,
    pending: PendingSubscriptionSink,
) -> SubscriptionCloseResponse {
    let permit = match admission.as_ref() {
        Some(subscription) => Some(subscription.admit().await),
        None => None,
    };
    let (initial_block, mut updates) = client.subscribe_storage_filtered();

    let mut watched: Vec<Vec<u8>> = keys.iter().map(|key| key.0.clone()).collect();
    watched.sort_unstable();
    watched.dedup();

    let reader = Arc::clone(&client);
    let initial = crate::blocking::run(move || {
        reader.read_storage_snapshot(&initial_block, &keys, limit).map(Arc::<RawValue>::from)
    })
    .await;
    drop(permit);
    drop(admission);
    let initial_json = match initial {
        Ok(Ok(json)) => json,
        Ok(Err(StorageSnapshotError::Exceeded { maximum })) => {
            pending.reject(ErrorObjectOwned::from(RpcError::Exceeded { maximum })).await;
            return SubscriptionCloseResponse::None;
        }
        Ok(Err(StorageSnapshotError::Boundary(error))) => {
            pending.reject(state_client_error(Box::new(error.into_blockchain_error()))).await;
            return SubscriptionCloseResponse::None;
        }
        Err(error) => {
            pending
                .reject(state_client_error(Box::new(sp_blockchain::Error::Backend(format!(
                    "{error}"
                )))))
                .await;
            return SubscriptionCloseResponse::None;
        }
    };

    let Ok(sink) = pending.accept().await else { return SubscriptionCloseResponse::None };
    let mut skip = Some(initial_block);
    drive_feed(sink, Some(&initial_json), &mut updates, |batch: Arc<BlockTopChanges>| {
        if skip.take().is_some_and(|sent| sent == batch.block) {
            return None;
        }
        batch.encode_filtered(&watched).map(Arc::<RawValue>::from)
    })
    .await
}

fn notification_message(sink: &SubscriptionSink, raw: &RawValue) -> SubscriptionMessage {
    SubscriptionMessage::new(sink.method_name(), sink.subscription_id(), &raw)
        .expect("pre-encoded RawValue serializes infallibly")
}

async fn drive_feed<T: Clone, F: FnMut(T) -> Option<Arc<RawValue>>>(
    mut sink: SubscriptionSink,
    initial: Option<&RawValue>,
    updates: &mut broadcast::Receiver<T>,
    mut accept: F,
) -> SubscriptionCloseResponse {
    if let Some(raw) = initial
        && !send_raw(&mut sink, raw, updates, &mut accept).await
    {
        return SubscriptionCloseResponse::None;
    }
    // Bound: exits when the subscriber closes, unsubscribes, or lags past buffer capacity.
    loop {
        let next = tokio::select! {
            biased;
            () = sink.closed() => return SubscriptionCloseResponse::None,
            event = updates.recv() => event,
        };
        let Ok(item) = next else { return SubscriptionCloseResponse::None };
        let Some(json) = accept(item) else { continue };
        if !send_raw(&mut sink, &json, updates, &mut accept).await {
            return SubscriptionCloseResponse::None;
        }
    }
}

/// Sends `initial` on the fast path via `try_send`; if the sink is backpressured, drains incoming
/// broadcast items into a bounded buffer (`MAX_BUFFERED_ITEMS`) and closes slow subscribers.
async fn send_raw<T: Clone, F: FnMut(T) -> Option<Arc<RawValue>>>(
    sink: &mut SubscriptionSink,
    initial: &RawValue,
    updates: &mut broadcast::Receiver<T>,
    accept: &mut F,
) -> bool {
    let message = notification_message(sink, initial);
    match sink.try_send(message) {
        Ok(()) => true,
        Err(TrySendError::Closed(_)) => false,
        Err(TrySendError::Full(first)) => send_buffered(sink, first, updates, accept).await,
    }
}

async fn send_buffered<T: Clone, F: FnMut(T) -> Option<Arc<RawValue>>>(
    sink: &SubscriptionSink,
    first: SubscriptionMessage,
    updates: &mut broadcast::Receiver<T>,
    accept: &mut F,
) -> bool {
    let mut queued: VecDeque<Arc<RawValue>> = VecDeque::new();
    let mut current = Some(first);
    // Bound: drains at most `MAX_BUFFERED_ITEMS` queued messages per slow stall before closing.
    while let Some(message) = current.take() {
        let send_fut = sink.send(message);
        tokio::pin!(send_fut);
        // Bound: exits when `send_fut` completes, sink closes, or `queued` overflows.
        loop {
            tokio::select! {
                biased;
                () = sink.closed() => return false,
                result = &mut send_fut => match result {
                    Ok(()) => break,
                    Err(_disconnect) => return false,
                },
                event = updates.recv() => {
                    let Ok(item) = event else { return false };
                    if let Some(raw) = accept(item) {
                        if queued.len() >= MAX_BUFFERED_ITEMS {
                            return false;
                        }
                        queued.push_back(raw);
                    }
                }
            }
        }
        current = queued.pop_front().map(|raw| notification_message(sink, &raw));
    }
    true
}

#[cfg(test)]
mod tests {
    use core::sync::atomic::{AtomicUsize, Ordering};
    use core::time::Duration;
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
        let total_blocks = u32::try_from(MAX_BUFFERED_ITEMS + 6).unwrap();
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
}
