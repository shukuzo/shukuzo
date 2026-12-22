//! The SDK's subscriptions of the JSON-RPC specification, bounded across the process.

use core::pin::Pin;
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
use crate::rpc::remote::client::RemoteClient;
use crate::rpc::{self, concurrency};

/// Follow subscriptions the process serves at once.
const FOLLOWS: usize = 1024;

/// Events a follow subscription queues before the SDK stops it. The SDK allocates all of them when
/// the subscription starts, and the subscription opens with at most two for each of the 128 blocks
/// it may lag.
const FOLLOW_EVENTS: usize = 256;

tokio::task_local! {
    /// Set while a method that starts a runtime call runs.
    static CALL: ();
    /// The place of the task that the running method spawns.
    static PLACE: Mutex<Option<OwnedSemaphorePermit>>;
}

/// `chainHead_v1`, whose runtime calls take the permits of any other runtime call.
pub(crate) fn module(
    client: &Arc<RemoteClient>,
    spawner: SpawnTaskHandle,
    serving: Arc<Semaphore>,
    runtime: Arc<Semaphore>,
) -> Result<RpcModule<()>, RegisterMethodError> {
    // The blocking pool has two threads for each serving permit, so at least two thirds stay free
    // of operations that wait for their client.
    let scans = serving.available_permits().div_ceil(2);
    let operations = Operations { spawner, serving, runtime };
    let config =
        ChainHeadConfig { subscription_buffer_cap: FOLLOW_EVENTS, ..ChainHeadConfig::default() };
    let mut module = ChainHead::new(
        Arc::clone(client),
        Arc::clone(client.backend()),
        Arc::new(operations),
        config,
    )
    .into_rpc()
    .remove_context();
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
            CALL.scope((), start(id, params, connection, maximum, extensions)).boxed()
        })),
    )?;
    Ok(())
}

/// Runs the tasks `ChainHead` spawns. Its blocking tasks also wait for the client to read, which
/// must hold neither a thread nor a permit.
#[derive(Clone)]
struct Operations {
    spawner: SpawnTaskHandle,
    serving: Arc<Semaphore>,
    runtime: Arc<Semaphore>,
}

impl SpawnNamed for Operations {
    fn spawn_blocking(
        &self,
        name: &'static str,
        group: Option<&'static str>,
        future: BoxFuture<'static, ()>,
    ) {
        let pools = CALL
            .try_with(|()| Pools {
                serving: Arc::clone(&self.serving),
                runtime: Arc::clone(&self.runtime),
            })
            .ok();
        self.spawner.spawn(name, group, step(pools, future));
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

struct Pools {
    serving: Arc<Semaphore>,
    runtime: Arc<Semaphore>,
}

struct Woken(Notify);

impl ArcWake for Woken {
    fn wake_by_ref(arc_self: &Arc<Self>) {
        arc_self.0.notify_one();
    }
}

/// Polls `future` on the blocking pool, each time under one permit of both `pools`, and returns
/// thread and permits while it is pending.
async fn step(pools: Option<Pools>, mut future: Pin<Box<dyn Future<Output = ()> + Send>>) {
    let woken = Arc::new(Woken(Notify::new()));
    let waker = futures::task::waker(Arc::clone(&woken));
    // Bound: each turn follows a wake of `future` and the last one completes it.
    loop {
        let permits = match &pools {
            Some(Pools { serving, runtime }) => {
                let slot = concurrency::owned_permit(runtime).await;
                Some((slot, concurrency::owned_permit(serving).await))
            }
            None => None,
        };
        let waker = waker.clone();
        let polled = crate::blocking::run(move || {
            let _permits_guard = permits;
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
    use core::task::Poll;

    use jsonrpsee::core::server::{
        BoundedSubscriptions, ConnectionId, MethodSink, SubscriptionState,
    };
    use jsonrpsee::types::Id;
    use jsonrpsee::{Extensions, SubscriptionCloseResponse};

    use super::*;
    use crate::rpc::remote::archive;

    #[tokio::test]
    async fn a_pending_operation_holds_no_permit() {
        let (serving, runtime) = (Arc::new(Semaphore::new(1)), Arc::new(Semaphore::new(1)));
        let (resume, mut resumed) = tokio::sync::oneshot::channel::<()>();
        let (seen, mut polls) = tokio::sync::mpsc::unbounded_channel();
        let held = [Arc::clone(&serving), Arc::clone(&runtime)];
        let future = core::future::poll_fn(move |context| {
            seen.send(held.each_ref().map(|pool| pool.available_permits())).unwrap();
            resumed.poll_unpin(context).map(|resumed| resumed.unwrap())
        });
        let pools = Pools { serving: Arc::clone(&serving), runtime: Arc::clone(&runtime) };
        let mut operation = Box::pin(step(Some(pools), future.boxed()));

        let slot = Arc::clone(&runtime).acquire_owned().await.unwrap();
        assert_eq!(futures::poll!(operation.as_mut()), Poll::Pending);
        assert!(polls.try_recv().is_err(), "the operation waits for a runtime slot");
        drop(slot);

        let waiting = async {
            assert_eq!(polls.recv().await, Some([0, 0]));
            drop(serving.acquire().await.unwrap());
            drop(runtime.acquire().await.unwrap());
            resume.send(()).unwrap();
            assert_eq!(polls.recv().await, Some([0, 0]));
        };
        shukuzo_test_utils::wait::completed("the operation ends", async {
            tokio::join!(operation, waiting)
        })
        .await;
    }

    #[tokio::test]
    async fn follows_beyond_their_places_are_refused() {
        let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
        let operations = Operations {
            spawner: tasks.spawn_handle(),
            serving: Arc::new(Semaphore::new(1)),
            runtime: Arc::new(Semaphore::new(1)),
        };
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
        let pools = [Arc::new(Semaphore::new(1)), Arc::new(Semaphore::new(1))];
        let [serving, runtime] = pools;
        let follow = module(&remote.client, tasks.spawn_handle(), serving, runtime).unwrap();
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
