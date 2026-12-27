//! `transaction_v1_broadcast` and `transaction_v1_stop`.

use core::time::Duration;
use std::collections::BTreeMap;
use std::sync::Arc;

use futures::{Stream, StreamExt as _};
use jsonrpsee::core::RegisterMethodError;
use jsonrpsee::core::server::ConnectionId;
use jsonrpsee::types::ErrorObjectOwned;
use jsonrpsee::{Extensions, RpcModule};
use parity_scale_codec::{Decode as _, Encode as _};
use parking_lot::Mutex;
use sc_rpc_spec_v2::transaction::error::ErrorBroadcast;
use sc_service::SpawnTaskHandle;
use sc_transaction_pool_api::error::IntoPoolError as _;
use sc_transaction_pool_api::{TransactionPool as _, TransactionSource, TransactionStatus};
use serde::Deserialize;
use shukuzo_core::memory::Budget;
use sp_core::H256;
use sp_runtime::OpaqueExtrinsic;
use tokio::sync::oneshot;

use crate::rpc::RpcError;
use crate::rpc::answer::Response;
use crate::rpc::concurrency::Connection;
use crate::rpc::remote::client::RemoteClient;
use crate::rpc::remote::services::RemotePool;

/// Broadcasts one connection runs, the SDK's own limit.
const CONNECTION_BROADCASTS: usize = 16;

/// Broadcasts the node runs. Each new block wakes them all, and each submits its transaction.
const BROADCASTS: usize = 1024;

/// How long a broadcast submits its transaction again, past the 64 blocks of a usual mortal era.
const BROADCAST_AGE: Duration = Duration::from_mins(15);

/// What stops each broadcast, by its connection and operation.
type Running = BTreeMap<(usize, String), oneshot::Sender<()>>;

struct Broadcasts {
    client: Arc<RemoteClient>,
    pool: Arc<RemotePool>,
    spawner: SpawnTaskHandle,
    running: Arc<Mutex<Running>>,
}

impl Broadcasts {
    /// The operation that broadcasts `extrinsic`, or `None` at the limits and where `root` has no
    /// memory for it. A transaction that does not decode gets an operation that does nothing, as
    /// the specification has it.
    async fn start(
        &self,
        connection: usize,
        peer: Option<Connection>,
        root: Option<Arc<Budget>>,
        extrinsic: Option<OpaqueExtrinsic>,
    ) -> Option<String> {
        let charge = match (root, &extrinsic) {
            (Some(root), Some(sent)) => Some(root.charge_async(sent.encoded_size()).await.ok()?),
            _ => None,
        };
        let id = format!("{:032x}", rand::random::<u128>());
        let mut running = self.running.lock();
        let held = running.keys().filter(|(owner, _)| *owner == connection).count();
        if held >= CONNECTION_BROADCASTS || running.len() >= BROADCASTS {
            return None;
        }
        let Some(extrinsic) = extrinsic else { return Some(id) };
        let (stop, stopped) = oneshot::channel();
        let ended = (connection, id.clone());
        let _ = running.insert(ended.clone(), stop);
        drop(running);
        let task =
            broadcast(Arc::clone(&self.client), Arc::clone(&self.pool), extrinsic, stopped, peer);
        let table = Arc::clone(&self.running);
        self.spawner.spawn("transaction-broadcast", Some("rpc"), async move {
            task.await;
            drop(charge);
            let _ = table.lock().remove(&ended);
        });
        Some(id)
    }

    fn stop(&self, connection: usize, id: String) -> Result<(), RpcError> {
        let stopped = self.running.lock().remove(&(connection, id));
        let Some(stop) = stopped else {
            let refusal = ErrorObjectOwned::from(ErrorBroadcast::InvalidOperationID);
            return Err(RpcError::Refuse(Box::new(refusal)));
        };
        // The task may have ended by itself.
        let _ = stop.send(()).ok();
        Ok(())
    }
}

async fn peer_closed(peer: Option<&Connection>) {
    match peer {
        Some(connection) => connection.closed().await,
        None => core::future::pending().await,
    }
}

/// Submits `extrinsic` at the best block, and again at a later one while the pool says it may
/// still enter, until its client stops it, its connection closes or it is too old. Stopping
/// removes from the pool only a transaction that this broadcast brought there.
async fn broadcast(
    client: Arc<RemoteClient>,
    pool: Arc<RemotePool>,
    extrinsic: OpaqueExtrinsic,
    stopped: oneshot::Receiver<()>,
    peer: Option<Connection>,
) {
    let mut ended = core::pin::pin!(tokio::time::timeout(BROADCAST_AGE, stopped));
    let mut gone = core::pin::pin!(peer_closed(peer.as_ref()));
    // Bound: each turn waits for a new best block, and `ended` completes after `BROADCAST_AGE`.
    loop {
        let ((_, best), mut heads) = client.subscribe_best_heads();
        let submitted =
            pool.submit_and_watch(best, TransactionSource::External, extrinsic.clone()).await;
        match submitted {
            Ok(statuses) => tokio::select! {
                biased;
                end = &mut ended => {
                    if matches!(end, Ok(Ok(()))) {
                        let invalid = core::iter::once((pool.hash_of(&extrinsic), None)).collect();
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

fn connection(extensions: &Extensions) -> usize {
    extensions.get::<ConnectionId>().expect("dispatch installs the connection's id").0
}

pub(crate) fn module(
    client: Arc<RemoteClient>,
    pool: Arc<RemotePool>,
    spawner: SpawnTaskHandle,
) -> Result<RpcModule<()>, RegisterMethodError> {
    let mut module = RpcModule::new(Broadcasts {
        client,
        pool,
        spawner,
        running: Arc::new(Mutex::new(BTreeMap::new())),
    });
    let _ = module.register_async_method(
        "transaction_v1_broadcast",
        async |params, broadcasts, extensions| {
            let BroadcastParams { bytes } = crate::rpc::parameters(&params, |sequence| {
                Ok(BroadcastParams { bytes: sequence.next().map_err(Box::new)? })
            })?;
            let extrinsic = OpaqueExtrinsic::decode(&mut &*bytes).ok();
            let peer = extensions.get::<Connection>().cloned();
            let root = extensions.get::<Response>().map(|response| Arc::clone(response.root()));
            let connection = connection(&extensions);
            Ok::<_, RpcError>(broadcasts.start(connection, peer, root, extrinsic).await)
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

    use shukuzo_test_utils::wait;
    use shukuzo_workers::shared_page::Snapshot;

    use super::*;
    use crate::boundary::wire::{
        PoolSubmitReply, PooledTransaction, Request, WireError, WirePoolError,
    };
    use crate::boundary::{BoundaryClient, BoundaryError};
    use crate::rpc::remote::tests;
    use crate::rpc::server::call::{self, Inline, Shape};

    fn running(broadcasts: &Broadcasts, owner: usize, count: usize) {
        let mut running = broadcasts.running.lock();
        for _ in 0..count {
            let (stop, _) = oneshot::channel();
            let id = format!("{owner}/{}", running.len());
            let _ = running.insert((owner, id), stop);
        }
    }

    #[tokio::test]
    async fn broadcasts_are_bounded_and_stopped_only_by_their_connection() {
        let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
        let (client, pool) = RemoteClient::point_client_with_pool();
        let broadcasts = Broadcasts {
            client,
            pool,
            spawner: tasks.spawn_handle(),
            running: Arc::new(Mutex::new(BTreeMap::new())),
        };
        running(&broadcasts, 0, CONNECTION_BROADCASTS);
        let root = Arc::new(Budget::try_new(1 << 20).unwrap());
        let start = async |owner, bytes: Option<Vec<u8>>| {
            let extrinsic = bytes.map(|bytes| OpaqueExtrinsic::from_bytes(&bytes.encode()));
            let extrinsic = extrinsic.transpose().unwrap();
            broadcasts.start(owner, None, Some(Arc::clone(&root)), extrinsic).await
        };
        assert!(start(0, None).await.is_none());
        assert!(start(1, None).await.is_some());

        let _ = broadcasts.stop(1, "0/0".to_owned()).unwrap_err();
        broadcasts.stop(0, "0/0".to_owned()).unwrap();
        let _ = broadcasts.stop(0, "0/0".to_owned()).unwrap_err();
        assert!(start(0, None).await.is_some());

        assert!(start(1, Some(vec![0; 600 << 10])).await.is_some());
        assert!(start(1, Some(vec![0; 600 << 10])).await.is_none());

        let left = BROADCASTS - broadcasts.running.lock().len();
        running(&broadcasts, 2, left);
        assert!(start(3, None).await.is_none());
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
        let broadcasts = Broadcasts {
            client,
            pool,
            spawner: tasks.spawn_handle(),
            running: Arc::new(Mutex::new(BTreeMap::new())),
        };
        let (pause_tx, pause_rx) = tokio::sync::watch::channel(false);
        let peer =
            Connection::new(Arc::new(tokio::sync::Semaphore::new(1)), 1).with_pause(Some(pause_rx));
        let id = broadcasts.start(7, Some(peer), None, Some(extrinsic)).await.unwrap();
        let _ = wait::completed("the broadcast submitted once", submitted_rx.recv()).await;
        assert!(broadcasts.running.lock().contains_key(&(7, id.clone())));
        drop(pause_tx);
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
        let module = module(client, pool, tasks.spawn_handle()).unwrap();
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
        let module = module(client, pool, tasks.spawn_handle()).unwrap();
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
