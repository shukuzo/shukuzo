//! `transaction_v1_broadcast` and `transaction_v1_stop`.

use core::time::Duration;
use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use futures::{Stream, StreamExt as _};
use jsonrpsee::core::RegisterMethodError;
use jsonrpsee::core::server::ConnectionId;
use jsonrpsee::types::ErrorObjectOwned;
use jsonrpsee::{Extensions, RpcModule};
use parity_scale_codec::{Compact, Decode as _};
use parking_lot::Mutex;
use sc_rpc_spec_v2::transaction::error::ErrorBroadcast;
use sc_service::SpawnTaskHandle;
use sc_transaction_pool_api::TransactionStatus;
use sc_transaction_pool_api::error::IntoPoolError as _;
use serde::Deserialize;
use shukuzo_core::memory::{Budget, Charge};
use sp_core::H256;
use tokio::sync::{Semaphore, oneshot};
use tokio::time::Instant;

use crate::boundary::wire::WireTransactionSource;
use crate::rpc::answer::Response;
use crate::rpc::concurrency::{self, Connection};
use crate::rpc::remote::cache::{self, Leased};
use crate::rpc::remote::client::RemoteClient;
use crate::rpc::remote::services::RemotePool;
use crate::rpc::{RpcError, server};

/// Broadcasts one connection runs, the SDK's own limit.
const CONNECTION_BROADCASTS: usize = 16;

/// Broadcasts the node runs. Each new block wakes them all, and each submits its transaction.
const BROADCASTS: usize = 1024;

/// How long a broadcast submits its transaction again, past the 64 blocks of a usual mortal era.
const BROADCAST_AGE: Duration = Duration::from_mins(15);

struct Broadcast {
    /// The encoded transaction, one copy for all its broadcasts and submissions, charged for as
    /// long as one of them holds it.
    transaction: Bytes,
    started: Instant,
    /// Whether the client's session ends the broadcast when it closes.
    attended: bool,
    stop: oneshot::Sender<()>,
}

/// Each broadcast by its connection and operation.
type Running = BTreeMap<(usize, String), Broadcast>;

struct Broadcasts {
    client: Arc<RemoteClient>,
    pool: Arc<RemotePool>,
    /// The control requests that run at a time. A submission takes one, as its request copies the
    /// transaction.
    permits: Arc<Semaphore>,
    spawner: SpawnTaskHandle,
    running: Arc<Mutex<Running>>,
}

impl Broadcasts {
    /// The operation that broadcasts the encoded `transaction`, or `None` at the limits and where
    /// `root` has no memory for it. A transaction that does not decode gets an operation that does
    /// nothing, as the specification has it.
    async fn start(
        &self,
        connection: usize,
        peer: Option<Connection>,
        root: &Arc<Budget>,
        transaction: Option<Bytes>,
    ) -> Option<String> {
        let transaction = match transaction {
            Some(encoded) => Some(self.held(root, encoded).await?),
            None => None,
        };
        let id = format!("{:032x}", rand::random::<u128>());
        let mut running = self.running.lock();
        if running.keys().filter(|(owner, _)| *owner == connection).count() >= CONNECTION_BROADCASTS
        {
            return None;
        }
        let evict = if running.len() >= BROADCASTS {
            // The oldest that no session attends makes room: its transaction has had the longest.
            let unattended = running.iter().filter(|(_, broadcast)| !broadcast.attended);
            let (oldest, _) = unattended.min_by_key(|(_, broadcast)| broadcast.started)?;
            Some(oldest.clone())
        } else {
            None
        };
        let Some(transaction) = transaction else { return Some(id) };
        let evicted = evict.and_then(|oldest| running.remove(&oldest));
        let (transaction, duplicate) = match kept(&running, &transaction) {
            Some(existing) => (existing, Some(transaction)),
            None => (transaction, None),
        };
        let (stop, stopped) = oneshot::channel();
        let ended = (connection, id.clone());
        let broadcast = Broadcast {
            transaction: transaction.clone(),
            started: Instant::now(),
            attended: peer.as_ref().is_some_and(Connection::is_session),
            stop,
        };
        let _ = running.insert(ended.clone(), broadcast);
        drop(running);
        drop((evicted, duplicate));
        let task = submit_until_settled(
            Arc::clone(&self.client),
            Arc::clone(&self.pool),
            Arc::clone(&self.permits),
            transaction,
            stopped,
            peer,
        );
        let table = Arc::clone(&self.running);
        self.spawner.spawn("transaction-broadcast", Some("rpc"), async move {
            task.await;
            let _ = table.lock().remove(&ended);
        });
        Some(id)
    }

    /// `encoded` as another broadcast holds it, or charged to `root`; `None` where it has no room.
    async fn held(&self, root: &Arc<Budget>, encoded: Bytes) -> Option<Bytes> {
        let existing = kept(&self.running.lock(), &encoded);
        if let Some(existing) = existing {
            return Some(existing);
        }
        let charge = root
            .charge_async_for(server::LASTING, Leased::<Charge>::bytes(encoded.len()))
            .await
            .ok()?;
        Some(cache::charged(encoded, charge))
    }

    fn stop(&self, connection: usize, id: String) -> Result<(), RpcError> {
        let stopped = self.running.lock().remove(&(connection, id));
        let Some(broadcast) = stopped else {
            let refusal = ErrorObjectOwned::from(ErrorBroadcast::InvalidOperationID);
            return Err(RpcError::Refuse(Box::new(refusal)));
        };
        // The task may have ended by itself.
        let _ = broadcast.stop.send(()).ok();
        Ok(())
    }
}

fn kept(running: &Running, encoded: &[u8]) -> Option<Bytes> {
    running
        .values()
        .map(|broadcast| &broadcast.transaction)
        .find(|transaction| transaction.as_ref() == encoded)
        .cloned()
}

async fn peer_closed(peer: Option<&Connection>) {
    match peer {
        Some(connection) => connection.closed().await,
        None => core::future::pending().await,
    }
}

/// Submits `transaction` at the best block, and again at a later one while the pool says it may
/// still enter, until its client stops it, its connection closes or it is too old. Stopping
/// removes from the pool only a transaction that this broadcast brought there.
async fn submit_until_settled(
    client: Arc<RemoteClient>,
    pool: Arc<RemotePool>,
    permits: Arc<Semaphore>,
    transaction: Bytes,
    stopped: oneshot::Receiver<()>,
    peer: Option<Connection>,
) {
    let mut ended = core::pin::pin!(tokio::time::timeout(BROADCAST_AGE, stopped));
    let mut gone = core::pin::pin!(peer_closed(peer.as_ref()));
    // Bound: each turn waits for a new best block, and `ended` completes after `BROADCAST_AGE`.
    loop {
        let ((_, best), mut heads) = client.subscribe_best_heads();
        let permit = tokio::select! {
            biased;
            () = &mut gone => return,
            _ = &mut ended => return,
            permit = concurrency::owned_permit(&permits) => permit,
        };
        let submitted =
            pool.watch(&best, WireTransactionSource::External, transaction.clone()).await;
        drop(permit);
        match submitted {
            Ok(statuses) => tokio::select! {
                biased;
                end = &mut ended => {
                    if matches!(end, Ok(Ok(()))) {
                        let hash = H256(sp_core::blake2_256(&transaction));
                        let invalid = core::iter::once((hash, None)).collect();
                        let removal = move || pool.remove_invalid(None, invalid);
                        // Only runtime shutdown or a boundary refusal skips the removal.
                        let _ = crate::blocking::run(removal).await.ok();
                    }
                    return;
                }
                () = &mut gone => return,
                settled = settled(statuses) => {
                    if settled {
                        return;
                    }
                }
            },
            Err(error) => {
                if !error.into_pool_error().is_ok_and(|refused| refused.is_retriable()) {
                    return;
                }
            }
        }
        tokio::select! {
            biased;
            () = &mut gone => return,
            _ = &mut ended => return,
            // A lagged or rotated feed also means the best block moved.
            _ = heads.recv() => {}
        }
    }
}

/// Whether `statuses` end with the transaction settled rather than out of the pool.
async fn settled<Statuses: Stream<Item = TransactionStatus<H256, H256>> + Unpin>(
    mut statuses: Statuses,
) -> bool {
    // Bound: ends with the pool's stream or its first settling status.
    while let Some(status) = statuses.next().await {
        if status.is_retriable() {
            return false;
        }
        if status.is_final() {
            return true;
        }
    }
    false
}

#[derive(Deserialize)]
struct BroadcastParams {
    bytes: sp_core::Bytes,
}

#[derive(Deserialize)]
struct StopParams {
    #[serde(alias = "operationId")]
    operation_id: String,
}

/// The encoded transaction that `bytes` begin with.
fn encoded(bytes: Vec<u8>) -> Option<Bytes> {
    let mut rest = bytes.as_slice();
    let payload = crate::cast::widen_u32_to_usize(Compact::<u32>::decode(&mut rest).ok()?.0);
    if rest.len() < payload {
        return None;
    }
    let length = bytes.len() - rest.len() + payload;
    if bytes.capacity() > length {
        return Some(Bytes::copy_from_slice(bytes.get(..length)?));
    }
    Some(Bytes::from(bytes))
}

fn connection(extensions: &Extensions) -> usize {
    extensions.get::<ConnectionId>().expect("dispatch installs the connection's id").0
}

pub(crate) fn module(
    client: Arc<RemoteClient>,
    pool: Arc<RemotePool>,
    permits: Arc<Semaphore>,
    spawner: SpawnTaskHandle,
) -> Result<RpcModule<()>, RegisterMethodError> {
    let mut module = RpcModule::new(Broadcasts {
        client,
        pool,
        permits,
        spawner,
        running: Arc::new(Mutex::new(BTreeMap::new())),
    });
    let _ = module.register_async_method(
        "transaction_v1_broadcast",
        async |params, broadcasts, extensions| {
            let BroadcastParams { bytes } = crate::rpc::parameters(&params, |sequence| {
                Ok(BroadcastParams { bytes: sequence.next().map_err(Box::new)? })
            })?;
            let peer = extensions.get::<Connection>().cloned();
            let root = Response::of(&extensions).root();
            let connection = connection(&extensions);
            Ok::<_, RpcError>(broadcasts.start(connection, peer, root, encoded(bytes.0)).await)
        },
    )?;
    let _ = module.register_method("transaction_v1_stop", |params, broadcasts, extensions| {
        let StopParams { operation_id } = crate::rpc::parameters(&params, |sequence| {
            Ok(StopParams { operation_id: sequence.next().map_err(Box::new)? })
        })?;
        broadcasts.stop(connection(extensions), operation_id)
    })?;
    Ok(crate::rpc::answer::pool_exempt(module.remove_context(), &["transaction_v1_broadcast"]))
}

#[cfg(test)]
mod tests {
    use core::sync::atomic::{AtomicUsize, Ordering};

    use jsonrpsee::types::Id;
    use parity_scale_codec::Encode as _;
    use shukuzo_test_utils::{allocations, wait};
    use shukuzo_workers::shared_page::Snapshot;
    use sp_runtime::OpaqueExtrinsic;

    use super::*;
    use crate::boundary::wire::{
        PoolSubmitReply, PooledTransaction, Request, WireError, WirePoolError,
    };
    use crate::boundary::{BoundaryClient, BoundaryError};
    use crate::rpc::answer;
    use crate::rpc::remote::tests;
    use crate::rpc::server::call::{self, Inline, Shape};

    fn broadcasts(
        client: Arc<RemoteClient>,
        pool: Arc<RemotePool>,
        tasks: &sc_service::TaskManager,
    ) -> Broadcasts {
        Broadcasts {
            client,
            pool,
            permits: Arc::new(Semaphore::new(1)),
            spawner: tasks.spawn_handle(),
            running: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    fn running(broadcasts: &Broadcasts, owner: usize, count: usize, attended: bool) {
        let mut running = broadcasts.running.lock();
        for _ in 0..count {
            let (stop, _) = oneshot::channel();
            let id = format!("{owner}/{}", running.len());
            let transaction = Bytes::from_static(b"kept");
            let broadcast = Broadcast { transaction, started: Instant::now(), attended, stop };
            let _ = running.insert((owner, id), broadcast);
        }
    }

    fn session() -> (tokio::sync::watch::Sender<bool>, Connection) {
        let (paused, pause) = tokio::sync::watch::channel(false);
        let connection = Connection::new(Arc::new(concurrency::Pool::new(1, None)), 1);
        (paused, connection.with_pause(Some(pause)))
    }

    #[tokio::test]
    async fn broadcasts_are_bounded_and_stopped_only_by_their_connection() {
        let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
        let (client, pool) = RemoteClient::point_client_with_pool();
        let broadcasts = broadcasts(client, pool, &tasks);
        running(&broadcasts, 0, CONNECTION_BROADCASTS, true);
        let root = Arc::new(Budget::try_new(1 << 20).unwrap());
        let start = async |owner, bytes: Option<Vec<u8>>| {
            broadcasts.start(owner, None, &root, bytes.map(Bytes::from)).await
        };
        assert!(start(0, None).await.is_none());
        assert!(start(1, None).await.is_some());

        let _ = broadcasts.stop(1, "0/0".to_owned()).unwrap_err();
        broadcasts.stop(0, "0/0".to_owned()).unwrap();
        let _ = broadcasts.stop(0, "0/0".to_owned()).unwrap_err();
        assert!(start(0, None).await.is_some());

        assert!(start(1, Some(vec![0; 600 << 10])).await.is_some());
        assert!(start(1, Some(vec![1; 600 << 10])).await.is_none());

        let left = BROADCASTS - broadcasts.running.lock().len();
        running(&broadcasts, 2, left, true);
        let first = start(3, Some(vec![1])).await.unwrap();
        assert!(!broadcasts.running.lock().keys().any(|(owner, _)| *owner == 1));
        assert!(start(4, Some(vec![2])).await.is_some());
        assert!(!broadcasts.running.lock().contains_key(&(3, first)));
        broadcasts.running.lock().retain(|(owner, _), _| *owner != 4);
        running(&broadcasts, 5, 1, true);
        assert!(start(3, Some(vec![1])).await.is_none());
        assert!(start(3, None).await.is_none());
    }

    #[test]
    fn encoded_releases_excess_trailing_capacity() {
        let tracker = allocations::peak(1_usize);
        let mut raw = vec![0_u8; 1 << 20];
        raw[0] = 0x04;
        raw[1] = 0xAB;
        let trimmed = encoded(raw).unwrap();
        assert_eq!(trimmed.as_ref(), &[0x04, 0xAB]);
        assert!(usize::try_from(tracker.live()).unwrap() < 4096);
        assert!(encoded(Vec::new()).is_none());
        assert!(encoded(vec![0x04]).is_none());
    }

    #[tokio::test]
    async fn concurrent_duplicate_broadcasts_keep_one_charge() {
        let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
        let transport = tests::scripted(|request, _| match request {
            Request::PoolSubmit(_) => {
                Err(BoundaryError::Remote(WireError::Pool(WirePoolError::TemporarilyBanned)))
            }
            other => panic!("unexpected request: {other:?}"),
        });
        let (client, _) = RemoteClient::point_client_with_pool();
        let reader = tests::make_reader(&Snapshot::initial(&[1; 32], 0));
        let pool =
            Arc::new(RemotePool::new(&tests::memory(), BoundaryClient::new(transport), reader));
        let broadcasts = broadcasts(client, pool, &tasks);
        let payload = vec![7_u8; 64 << 10];
        let room = Leased::<Charge>::bytes(payload.len());
        let allowed = Arc::new(AtomicUsize::new(0));
        let limit = Arc::clone(&allowed);
        let root = Arc::new(
            Budget::with_reservation(2 * room, move |bytes| {
                if bytes <= limit.load(Ordering::Relaxed) {
                    Ok(())
                } else {
                    Err(shukuzo_core::memory::MemoryError::Exhausted)
                }
            })
            .unwrap()
            .with_grower(),
        );

        let mut first = Box::pin(broadcasts.start(0, None, &root, Some(payload.clone().into())));
        let mut second = Box::pin(broadcasts.start(1, None, &root, Some(payload.into())));
        assert!(futures::poll!(first.as_mut()).is_pending());
        assert!(futures::poll!(second.as_mut()).is_pending());
        allowed.store(2 * room, Ordering::Relaxed);
        let mut id_a = None;
        let mut id_b = None;
        // Bound: at most two grower steps grant both concurrent charges.
        while id_a.is_none() || id_b.is_none() {
            let _ = root.step_grower(|_| true);
            if id_a.is_none()
                && let core::task::Poll::Ready(found) = futures::poll!(first.as_mut())
            {
                id_a = Some(found.unwrap());
            }
            if id_b.is_none()
                && let core::task::Poll::Ready(found) = futures::poll!(second.as_mut())
            {
                id_b = Some(found.unwrap());
            }
        }
        let id_a = id_a.unwrap();
        let id_b = id_b.unwrap();
        assert_eq!(root.limit() - root.remaining(), room);
        let running = broadcasts.running.lock();
        assert_eq!(
            running.get(&(0, id_a)).unwrap().transaction.as_ptr(),
            running.get(&(1, id_b)).unwrap().transaction.as_ptr()
        );
    }

    #[tokio::test]
    async fn a_stopped_broadcast_waiting_for_a_permit_never_submits() {
        let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
        let submissions = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&submissions);
        let transport = tests::scripted(move |request, _| match request {
            Request::PoolSubmit(_) => {
                let _ = seen.fetch_add(1, Ordering::Relaxed);
                Err(BoundaryError::Remote(WireError::Pool(WirePoolError::ImmediatelyDropped)))
            }
            other => panic!("unexpected request: {other:?}"),
        });
        let (client, _) = RemoteClient::point_client_with_pool();
        let reader = tests::make_reader(&Snapshot::initial(&[1; 32], 0));
        let pool =
            Arc::new(RemotePool::new(&tests::memory(), BoundaryClient::new(transport), reader));
        let broadcasts = broadcasts(client, pool, &tasks);
        let held_permit = Arc::clone(&broadcasts.permits).acquire_owned().await.unwrap();
        let id = broadcasts.start(0, None, &tests::memory(), Some(vec![0x04, 0x01].into())).await;
        let id = id.unwrap();
        broadcasts.stop(0, id).unwrap();
        wait::completed("the stopped broadcast exits without taking a permit", async {
            while Arc::strong_count(&broadcasts.permits) > 2 {
                tokio::task::yield_now().await;
            }
        })
        .await;
        drop(held_permit);
        assert_eq!(submissions.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn equal_transactions_are_held_once_until_their_last_broadcast_ends() {
        let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
        let (submitted_tx, mut submitted_rx) = tokio::sync::mpsc::unbounded_channel();
        let transport = tests::scripted(move |request, _| match request {
            Request::PoolSubmit(_) => {
                submitted_tx.send(()).unwrap();
                Err(BoundaryError::Remote(WireError::Pool(WirePoolError::TemporarilyBanned)))
            }
            other => panic!("unexpected request: {other:?}"),
        });
        let (client, _) = RemoteClient::point_client_with_pool();
        let reader = tests::make_reader(&Snapshot::initial(&[1; 32], 0));
        let pool =
            Arc::new(RemotePool::new(&tests::memory(), BoundaryClient::new(transport), reader));
        let broadcasts = broadcasts(client, pool, &tasks);
        let room = Leased::<Charge>::bytes(300 << 10);
        let root = Arc::new(Budget::try_new(room).unwrap());
        let used = || root.limit() - root.remaining();
        let mut ids = Vec::new();
        for owner in 0..3 {
            let id = broadcasts.start(owner, None, &root, Some(vec![7; 300 << 10].into())).await;
            ids.push(id.expect("an equal transaction needs no room of its own"));
            let _ = wait::completed("a broadcast submits", submitted_rx.recv()).await;
        }
        assert_eq!(used(), room);
        for (owner, id) in ids.into_iter().enumerate() {
            broadcasts.stop(owner, id).unwrap();
        }
        wait::completed("the last broadcast releases the transaction", async {
            while used() > 0 {
                tokio::task::yield_now().await;
            }
        })
        .await;
    }

    #[tokio::test]
    async fn closing_the_connection_ends_its_broadcast() {
        let extrinsic = OpaqueExtrinsic::from_bytes(&0_u8.encode()).unwrap();
        let (submitted_tx, mut submitted_rx) = tokio::sync::mpsc::unbounded_channel();
        let transport = tests::scripted(move |request, _| match request {
            Request::PoolSubmit(_) => {
                submitted_tx.send(()).unwrap();
                Err(BoundaryError::Remote(WireError::Pool(WirePoolError::ImmediatelyDropped)))
            }
            other => panic!("unexpected request: {other:?}"),
        });
        let (client, _) = RemoteClient::point_client_with_pool();
        let reader = tests::make_reader(&Snapshot::initial(&[1; 32], 0));
        let pool =
            Arc::new(RemotePool::new(&tests::memory(), BoundaryClient::new(transport), reader));
        let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
        let broadcasts = broadcasts(client, pool, &tasks);
        let (paused, peer) = session();
        let transaction = Some(extrinsic.encode().into());
        let id = broadcasts.start(7, Some(peer), &tests::memory(), transaction).await.unwrap();
        let _ = wait::completed("the broadcast submitted once", submitted_rx.recv()).await;
        assert!(broadcasts.running.lock().contains_key(&(7, id.clone())));
        drop(paused);
        wait::completed("closing the connection clears its broadcast", async {
            while broadcasts.running.lock().contains_key(&(7, id.clone())) {
                tokio::task::yield_now().await;
            }
        })
        .await;
    }

    #[tokio::test]
    async fn a_stopped_broadcast_removes_only_the_transaction_it_submitted() {
        let extrinsic = OpaqueExtrinsic::from_bytes(&0_u8.encode()).unwrap();
        let hash = sp_core::blake2_256(&extrinsic.encode()).into();
        let (seen, mut requests) = tokio::sync::mpsc::unbounded_channel();
        let submissions = AtomicUsize::new(0);
        let transport = tests::scripted(move |request, _| match request {
            Request::PoolSubmit(_) => {
                seen.send("submitted").unwrap();
                match submissions.fetch_add(1, Ordering::Relaxed) {
                    0 => Err(BoundaryError::Remote(WireError::Pool(
                        WirePoolError::ImmediatelyDropped,
                    ))),
                    _ => Ok(PoolSubmitReply { hash, start_index: 0 }.encode()),
                }
            }
            Request::PoolRemove(removed) => {
                assert_eq!(removed.invalid, [hash]);
                seen.send("removed").unwrap();
                Ok(Vec::<PooledTransaction>::new().encode())
            }
            other => panic!("unexpected request: {other:?}"),
        });
        let (client, _) = RemoteClient::point_client_with_pool();
        let reader = tests::make_reader(&Snapshot::initial(&[1; 32], 0));
        let pool =
            Arc::new(RemotePool::new(&tests::memory(), BoundaryClient::new(transport), reader));
        let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
        let mut module =
            module(client, pool, Arc::new(Semaphore::new(1)), tasks.spawn_handle()).unwrap();
        let _ = module.extensions_mut().insert(answer::tests::response(4096, &Id::Number(1)));
        let call = async |method: &str, params: serde_json::Value| -> serde_json::Value {
            let request =
                serde_json::json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
            let (answer, _) = module.raw_json_request(&request.to_string(), 1).await.unwrap();
            serde_json::from_str(&answer).unwrap()
        };
        let bytes = serde_json::json!({"bytes": sp_core::Bytes(extrinsic.encode())});
        for expected in [["submitted"].as_slice(), &["submitted", "removed"]] {
            let started = call("transaction_v1_broadcast", bytes.clone()).await;
            let (submitted, removed) = expected.split_first().unwrap();
            let next = wait::completed("the transaction is submitted", requests.recv()).await;
            assert_eq!(next.as_ref(), Some(submitted));
            let operation = serde_json::json!({"operationId": started["result"]});
            let stopped = call("transaction_v1_stop", operation).await;
            assert_eq!(stopped["result"], serde_json::Value::Null);
            for removed in removed {
                let next = wait::completed("the transaction is removed", requests.recv()).await;
                assert_eq!(next.as_ref(), Some(removed));
            }
        }
    }

    #[tokio::test]
    async fn broadcast_and_stop_run_without_serving_permits() {
        let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
        let (client, pool) = RemoteClient::point_client_with_pool();
        let module =
            module(client, pool, Arc::new(Semaphore::new(1)), tasks.spawn_handle()).unwrap();
        let calls = call::tests::calls(module, Vec::new(), 4096);
        let _ = calls.extensions.borrow_mut().insert(calls.id);
        let _held = calls.connection.acquire().await;

        let start_body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "transaction_v1_broadcast",
            "params": ["0x"],
        })
        .to_string();
        let start = calls.answer(Shape::Single, start_body.as_bytes(), None, None);
        let reply = wait::completed("a broadcast needs no permit", start).await.unwrap();
        let started: serde_json::Value = serde_json::from_slice(&reply.into_bytes()).unwrap();
        let operation = started["result"].as_str().unwrap();

        let stop_body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "transaction_v1_stop",
            "params": [operation],
        })
        .to_string();
        let Inline::Answered(Some(reply)) = calls.inline(Shape::Single, stop_body.as_bytes(), None)
        else {
            panic!("transaction_v1_stop must answer inline without waiting for a permit")
        };
        let stopped: serde_json::Value = serde_json::from_slice(&reply.into_bytes()).unwrap();
        assert_eq!(
            stopped["error"]["code"],
            ErrorObjectOwned::from(ErrorBroadcast::InvalidOperationID).code()
        );
    }
}
