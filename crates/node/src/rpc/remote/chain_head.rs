//! The SDK's subscriptions of the JSON-RPC specification, bounded across the process.

use core::task::Context;
use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use futures::task::ArcWake;
use jsonrpsee::RpcModule;
use jsonrpsee::core::RegisterMethodError;
use jsonrpsee::core::server::{MethodCallback, MethodResponse, ResponsePayload};
use jsonrpsee::types::{ErrorObjectOwned, Params};
use parking_lot::Mutex;
use sc_rpc_spec_v2::chain_head::{
    ChainHead, ChainHeadApiServer as _, ChainHeadConfig, error, event,
};
use sc_service::SpawnTaskHandle;
use serde::Deserialize;
use serde::de::IgnoredAny;
use sp_core::traits::SpawnNamed;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};

use crate::rpc::remote::archive::StorageQuery;
use crate::rpc::remote::executor;
use crate::rpc::{self, ArchiveCallParams, RuntimeCalls, concurrency, memo};

/// Follow subscriptions the process serves at once.
const FOLLOWS: usize = 1024;

/// Events a follow subscription queues before the SDK stops it. The SDK allocates all of them when
/// the subscription starts, and the subscription opens with at most two for each of the 128 blocks
/// it may lag.
const FOLLOW_EVENTS: usize = 256;

tokio::task_local! {
    /// The runtime call that the running method starts.
    static CALL: Mutex<Option<ArchiveCallParams>>;
    /// The place of the task that the running method spawns.
    static PLACE: Mutex<Option<OwnedSemaphorePermit>>;
}

/// `chainHead_v1`, whose runtime calls are answered as any other runtime call.
pub(crate) fn module(
    calls: RuntimeCalls,
    spawner: SpawnTaskHandle,
) -> Result<RpcModule<()>, RegisterMethodError> {
    let client = Arc::clone(&calls.client);
    // The blocking pool has two threads for each serving permit, so at least two thirds stay free
    // of operations that wait for their client.
    let scans = calls.memo.serving().available_permits().div_ceil(2);
    let backend = Arc::clone(client.backend());
    let operations = Operations { spawner, calls };
    let config =
        ChainHeadConfig { subscription_buffer_cap: FOLLOW_EVENTS, ..ChainHeadConfig::default() };
    let mut module =
        ChainHead::new(client, backend, Arc::new(operations), config).into_rpc().remove_context();
    limit_follows(&mut module, FOLLOWS)?;
    limit_scans(&mut module, scans)?;
    mark_calls(&mut module)?;
    Ok(module)
}

/// Serves at most `places` follow subscriptions at once.
fn limit_follows(module: &mut RpcModule<()>, places: usize) -> Result<(), RegisterMethodError> {
    let name = "chainHead_v1_follow";
    let Some(MethodCallback::Subscription(subscribe)) = module.remove_method(name) else {
        return Err(RegisterMethodError::MethodNotFound(String::from(name)));
    };
    let places = Arc::new(Semaphore::new(places));
    let _ = module.verify_and_insert(
        name,
        MethodCallback::Subscription(Arc::new(move |id, params, sink, state, extensions| {
            let Ok(place) = Arc::clone(&places).try_acquire_owned() else {
                let refusal = ErrorObjectOwned::from(error::Error::ReachedLimits);
                let refused = MethodResponse::subscription_error(id, refusal);
                return async move {
                    // As jsonrpsee's own rejection, the sink carries the answer too.
                    let _ = sink.send(refused.to_result()).await.ok();
                    refused.with_extensions(extensions)
                }
                .boxed();
            };
            PLACE.sync_scope(Mutex::new(Some(place)), || {
                subscribe(id, params, sink, state, extensions)
            })
        })),
    )?;
    Ok(())
}

/// Runs at most `places` storage operations that may wait for their client at once.
fn limit_scans(module: &mut RpcModule<()>, places: usize) -> Result<(), RegisterMethodError> {
    let name = "chainHead_v1_storage";
    let Some(MethodCallback::Async(start)) = module.remove_method(name) else {
        return Err(RegisterMethodError::MethodNotFound(String::from(name)));
    };
    let places = Arc::new(Semaphore::new(places));
    let _ = module.verify_and_insert(
        name,
        MethodCallback::Async(Arc::new(move |id, params, connection, maximum, extensions| {
            let place = if waits(&params) {
                let Ok(free) = Arc::clone(&places).try_acquire_owned() else {
                    let limited = ResponsePayload::success(event::MethodResponse::LimitReached);
                    let limited = MethodResponse::response(id, limited, maximum);
                    return core::future::ready(limited.with_extensions(extensions)).boxed();
                };
                Some(free)
            } else {
                None
            };
            let started = start(id, params, connection, maximum, extensions);
            PLACE.scope(Mutex::new(place), started).boxed()
        })),
    )?;
    Ok(())
}

#[derive(Deserialize)]
struct StorageItems {
    items: Vec<StorageQuery<IgnoredAny>>,
}

/// Whether the thread that reads the items of `params` may wait for the client: the SDK queues
/// [`rpc::STORAGE_QUERY_BUF`] results. It answers for `params` that do not parse.
fn waits(params: &Params<'_>) -> bool {
    let parsed = rpc::parameters(params, |sequence| {
        let _: IgnoredAny = sequence.next().map_err(Box::new)?;
        let _: IgnoredAny = sequence.next().map_err(Box::new)?;
        Ok(StorageItems { items: sequence.next().map_err(Box::new)? })
    });
    parsed.is_ok_and(|StorageItems { items }| {
        items.len() > rpc::STORAGE_QUERY_BUF || items.iter().any(|item| item.query_type.descends())
    })
}

fn mark_calls(module: &mut RpcModule<()>) -> Result<(), RegisterMethodError> {
    let name = "chainHead_v1_call";
    let Some(MethodCallback::Async(start)) = module.remove_method(name) else {
        return Err(RegisterMethodError::MethodNotFound(String::from(name)));
    };
    let _ = module.verify_and_insert(
        name,
        MethodCallback::Async(Arc::new(move |id, params, connection, maximum, extensions| {
            let call = rpc::parameters(&params, |sequence| {
                let _: IgnoredAny = sequence.next().map_err(Box::new)?;
                Ok(ArchiveCallParams {
                    hash: sequence.next().map_err(Box::new)?,
                    function: sequence.next().map_err(Box::new)?,
                    call_parameters: sequence.next().map_err(Box::new)?,
                })
            });
            let started = start(id, params, connection, maximum, extensions);
            CALL.scope(Mutex::new(call.ok()), started).boxed()
        })),
    )?;
    Ok(())
}

/// Runs the tasks `ChainHead` spawns. Its blocking tasks also wait for the client to read, which
/// must not hold a thread.
#[derive(Clone)]
struct Operations {
    spawner: SpawnTaskHandle,
    calls: RuntimeCalls,
}

impl SpawnNamed for Operations {
    fn spawn_blocking(
        &self,
        name: &'static str,
        group: Option<&'static str>,
        future: BoxFuture<'static, ()>,
    ) {
        match CALL.try_with(|call| call.lock().take()).unwrap_or(None) {
            Some(call) => {
                self.spawner.spawn(name, group, answered(self.calls.clone(), call, future))
            }
            None => self.spawner.spawn(name, group, step(future)),
        }
    }

    fn spawn(
        &self,
        name: &'static str,
        group: Option<&'static str>,
        future: BoxFuture<'static, ()>,
    ) {
        let place = PLACE.try_with(|place| place.lock().take()).unwrap_or(None);
        self.spawner.spawn(name, group, async move {
            let _place_guard = place;
            future.await;
        });
    }
}

/// Runs the operation of `call` once its answer is there, so that it blocks no thread.
async fn answered(calls: RuntimeCalls, call: ArchiveCallParams, operation: BoxFuture<'static, ()>) {
    let ArchiveCallParams { hash, function, call_parameters } = call;
    // reason: the SDK starts an operation only for parameters that parse.
    let input = rpc::parse_hex_param(&call_parameters).expect("the parameters are hex digits");
    let waiting = concurrency::Subscription::new(None, Arc::clone(calls.memo.serving()));
    let output = memo::Output::Subscription(&waiting);
    let answer = calls.execute_bytes(output, function, sp_core::Bytes(input), &hash).await;
    executor::ANSWER.scope(answer, operation).await;
}

struct Woken(Notify);

impl ArcWake for Woken {
    fn wake_by_ref(arc_self: &Arc<Self>) {
        arc_self.0.notify_one();
    }
}

/// Polls `future` on the blocking pool and returns the thread while it is pending.
async fn step(mut future: BoxFuture<'static, ()>) {
    let woken = Arc::new(Woken(Notify::new()));
    let waker = futures::task::waker(Arc::clone(&woken));
    // Bound: each turn follows a wake of `future` and the last one completes it.
    loop {
        let waker = waker.clone();
        let polled = crate::blocking::run(move || {
            let polled = future.as_mut().poll(&mut Context::from_waker(&waker));
            if polled.is_ready() { None } else { Some(future) }
        })
        .await;
        // The runtime cancels a step only when it shuts down.
        let Ok(Some(pending)) = polled else { return };
        future = pending;
        woken.0.notified().await;
    }
}

#[cfg(test)]
mod tests {
    use jsonrpsee::core::server::{
        BoundedSubscriptions, ConnectionId, MethodSink, SubscriptionState,
    };
    use jsonrpsee::types::{Id, SubscriptionId};
    use jsonrpsee::{Extensions, SubscriptionCloseResponse};
    use sc_client_api::{CallExecutor as _, ExecutorProvider as _};
    use sp_core::traits::CallContext;

    use super::*;
    use crate::rpc::remote::archive;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_call_runs_once_and_fails_in_the_executors_words() {
        let (_directory, store, client, fork) = rpc::tests::runtime_client_at_fork();
        shukuzo_store::testing::commit_empty(&store, &fork).unwrap();
        let hash = fork.header().hash();
        let remote = rpc::tests::RemoteFixture::new(store, client);
        let memo = memo::tests::memo(1 << 20);
        let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
        let module = module(remote.calls(Arc::clone(&memo)), tasks.spawn_handle()).unwrap();
        let mut follow = module.subscribe_unbounded("chainHead_v1_follow", [true]).await.unwrap();
        let id = match follow.subscription_id() {
            SubscriptionId::Num(id) => id.to_string(),
            SubscriptionId::Str(id) => id.to_string(),
        };
        let _initialized = follow.next::<serde_json::Value>().await.unwrap().unwrap();
        for (function, executions) in [("Core_version", 1), ("Core_version", 1), ("absent", 2)] {
            let started: serde_json::Value =
                module.call("chainHead_v1_call", (&id, hash, function, "0x")).await.unwrap();
            let ended = async {
                loop {
                    let (event, _) = follow.next::<serde_json::Value>().await.unwrap().unwrap();
                    if event["operationId"] == started["operationId"] {
                        return event;
                    }
                }
            };
            let event = shukuzo_test_utils::wait::completed("the call ends", ended).await;
            let direct = remote.client.executor().call(hash, function, &[], CallContext::Offchain);
            match direct {
                Ok(output) => {
                    assert_eq!(event["output"], serde_json::json!(sp_core::Bytes(output)));
                }
                Err(error) => assert_eq!(event["error"], format!("{error}")),
            }
            assert_eq!(memo.executions(), executions);
        }
    }

    #[tokio::test]
    async fn follows_beyond_their_places_are_refused() {
        let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
        let (_directory, store, client, _) = rpc::tests::runtime_client_at_fork();
        let remote = rpc::tests::RemoteFixture::new(store, client);
        let calls = remote.calls(memo::tests::memo(1));
        let operations = Operations { spawner: tasks.spawn_handle(), calls };
        let name = "chainHead_v1_follow";
        let mut module = RpcModule::new(operations);
        let _ = module
            .register_subscription_raw(name, "event", "unfollow", |_, pending, operations, _| {
                let followed = async move {
                    let Ok(sink) = pending.accept().await else { return };
                    sink.closed().await;
                };
                operations.spawn("follow", None, followed.boxed());
                SubscriptionCloseResponse::None
            })
            .unwrap();
        let mut module = module.remove_context();
        limit_follows(&mut module, 1).unwrap();
        let first = module.subscribe_unbounded(name, [(); 0]).await.unwrap();
        let _ = module.subscribe_unbounded(name, [(); 0]).await.unwrap_err();
        drop(first);
        shukuzo_test_utils::wait::completed("the place is free again", async {
            while module.subscribe_unbounded(name, [(); 0]).await.is_err() {
                tokio::task::yield_now().await;
            }
        })
        .await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn subscriptions_hold_their_connections_permit() {
        let (_directory, store, client, fork) = rpc::tests::runtime_client_at_fork();
        shukuzo_store::testing::commit_empty(&store, &fork).unwrap();
        let hash = archive::tests::commit(&store, fork.header());
        let remote = rpc::tests::RemoteFixture::new(store, client);
        let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
        let calls = remote.calls(memo::tests::memo(1));
        let follow = module(calls, tasks.spawn_handle()).unwrap();
        let storage = archive::module(Arc::clone(&remote.client), tasks.spawn_handle()).unwrap();
        let items = serde_json::json!([{"key": "0xcc", "type": "descendantsValues"}]);
        for (module, name, params) in [
            (follow, "chainHead_v1_follow", serde_json::json!([false])),
            (storage, "archive_v1_storage", serde_json::json!([hash, items])),
        ] {
            let Some(MethodCallback::Subscription(subscribe)) = module.method(name) else {
                panic!("{name} subscribes")
            };
            let connection = BoundedSubscriptions::new(1);
            let (sink, mut sent) = tokio::sync::mpsc::channel(1);
            let state = SubscriptionState {
                conn_id: ConnectionId(0),
                id_provider: &jsonrpsee::server::RandomIntegerIdProvider,
                subscription_permit: connection.acquire().unwrap(),
            };
            let params = params.to_string();
            let mut extensions = Extensions::new();
            let _ = extensions.insert(ConnectionId(0));
            let answer = subscribe(
                Id::Number(1),
                Params::new(Some(&params)),
                MethodSink::new(sink),
                state,
                extensions,
            );
            let answer = shukuzo_test_utils::wait::completed("the subscription opens", answer);
            assert!(answer.await.is_success(), "{name}");
            let _ = shukuzo_test_utils::wait::completed("an event arrives", sent.recv()).await;
            assert!(connection.acquire().is_none(), "{name} takes the connection's one place");
            drop(sent);
            shukuzo_test_utils::wait::completed("the place is free again", async {
                while connection.acquire().is_none() {
                    tokio::task::yield_now().await;
                }
            })
            .await;
        }
    }

    #[tokio::test]
    async fn storage_operations_that_may_wait_take_a_place_or_answer_the_limit() {
        let name = "chainHead_v1_storage";
        let mut module = RpcModule::new(());
        let _ = module
            .register_async_method(name, async |_, _, _| {
                PLACE.with(|place| place.lock().take()).map(|place| place.num_permits())
            })
            .unwrap();
        limit_scans(&mut module, 0).unwrap();
        let limited = serde_json::json!({"result": "limitReached"});
        let point = serde_json::json!({"key": "0x00", "type": "value"});
        let below = serde_json::json!({"key": "0x00", "type": "descendantsHashes"});
        for (items, expected) in [
            (vec![point.clone(); rpc::STORAGE_QUERY_BUF], &serde_json::Value::Null),
            (vec![point.clone(); rpc::STORAGE_QUERY_BUF + 1], &limited),
            (vec![point, below], &limited),
        ] {
            let answer: serde_json::Value =
                module.call(name, ("follow", sp_core::H256::zero(), items)).await.unwrap();
            assert_eq!(&answer, expected);
        }
    }
}
