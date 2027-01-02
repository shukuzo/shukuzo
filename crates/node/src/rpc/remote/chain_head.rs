//! The SDK's `chainHead_v1`, bounded across the process. The SDK follows the chain and gives every
//! operation its block, place and id; what an operation answers is read and written here, once the
//! subscriber has room for it.

use std::collections::HashMap;
use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use jsonrpsee::core::RegisterMethodError;
use jsonrpsee::core::server::{
    AsyncMethod, ConnectionId, MethodCallback, MethodResponse, ResponsePayload, SubscriptionState,
};
use jsonrpsee::core::traits::IdProvider;
use jsonrpsee::types::{ErrorObjectOwned, Id, Params, ParamsSequence, SubscriptionId};
use jsonrpsee::{Extensions, RpcModule};
use parking_lot::Mutex;
use sc_rpc_spec_v2::chain_head::{
    ChainHead, ChainHeadApiServer as _, ChainHeadConfig, FollowEvent, error, event,
};
use sc_service::SpawnTaskHandle;
use serde::de::IgnoredAny;
use serde::{Deserialize, Serialize};
use shukuzo_core::memory::Charge;
use sp_core::H256;
use sp_core::traits::SpawnNamed;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};

use crate::rpc::remote::archive::{
    self, Page, Reader, StorageCursor, StorageParams, StorageResult,
};
use crate::rpc::server::call;
use crate::rpc::server::outlet::{self, Outlet};
use crate::rpc::{
    self, ArchiveBodyParams, ArchiveCallParams, ArchiveStorageMethodErr, BlockReads, Hex, RpcError,
    RuntimeCalls, answer, concurrency, memo, server,
};

/// Follow subscriptions the process serves at once.
const FOLLOWS: usize = 1024;

/// Events a follow subscription queues before the SDK stops it. The SDK allocates all of them when
/// the subscription starts, and the subscription opens with at most two for each of the 128 blocks
/// it may lag.
const FOLLOW_EVENTS: usize = 256;

const FOLLOW: &str = "chainHead_v1_follow";
const FOLLOW_EVENT: &str = "chainHead_v1_followEvent";
const BODY: &str = "chainHead_v1_body";
const CALL: &str = "chainHead_v1_call";
const STORAGE: &str = "chainHead_v1_storage";
const CONTINUE: &str = "chainHead_v1_continue";

tokio::task_local! {
    /// What the task that the running subscription spawns holds.
    static FOLLOWING: Mutex<Option<Following>>;
    /// Takes the task that the running method spawns.
    static TASK: Arc<Mutex<Option<BoxFuture<'static, ()>>>>;
}

/// `chainHead_v1`, whose runtime calls are answered as any other runtime call.
pub(crate) fn module(
    calls: RuntimeCalls,
    spawner: SpawnTaskHandle,
) -> Result<RpcModule<()>, RegisterMethodError> {
    let client = Arc::clone(&calls.client);
    let backend = Arc::clone(client.backend());
    let config =
        ChainHeadConfig { subscription_buffer_cap: FOLLOW_EVENTS, ..ChainHeadConfig::default() };
    let tasks = Arc::new(Tasks(spawner.clone()));
    let mut module = ChainHead::new(client, backend, tasks, config).into_rpc().remove_context();
    let follows = Follows::default();
    register_follows(&mut module, &follows, FOLLOWS)?;
    register_operations(&mut module, follows, calls, spawner)?;
    Ok(module)
}

/// The follow subscriptions served, by their ids as the methods name them.
type Follows = Arc<Mutex<HashMap<String, Follow>>>;

/// Where the events of a follow subscription go.
#[derive(Clone)]
struct Follow {
    id: SubscriptionId<'static>,
    outlet: Arc<Outlet>,
    /// Closed once the subscription has ended.
    ended: watch::Receiver<()>,
}

/// What a follow subscription holds until it ends.
#[clippy::has_significant_drop]
struct Following {
    follows: Follows,
    id: String,
    #[expect(dead_code, reason = "the drop ends the operations of the subscription")]
    end: watch::Sender<()>,
    #[expect(dead_code, reason = "the drop frees the place and the memory")]
    held: (OwnedSemaphorePermit, Charge),
}

impl Drop for Following {
    fn drop(&mut self) {
        let _ = self.follows.lock().remove(&self.id);
    }
}

/// The id given to a subscription before the SDK asks for it.
#[derive(Debug)]
struct Given(SubscriptionId<'static>);

impl IdProvider for Given {
    fn next_id(&self) -> SubscriptionId<'static> {
        self.0.clone()
    }
}

/// Inserts `follow` under `name` only when no live subscription already uses that id.
fn insert_follow(follows: &Follows, name: String, follow: Follow) -> bool {
    let mut table = follows.lock();
    if table.contains_key(&name) {
        return false;
    }
    let _ = table.insert(name, follow);
    true
}

/// Serves at most `places` follow subscriptions at once and keeps them in `follows`.
fn register_follows(
    module: &mut RpcModule<()>,
    follows: &Follows,
    places: usize,
) -> Result<(), RegisterMethodError> {
    let Some(MethodCallback::Subscription(subscribe)) = module.remove_method(FOLLOW) else {
        return Err(RegisterMethodError::MethodNotFound(String::from(FOLLOW)));
    };
    let places = Arc::new(Semaphore::new(places));
    let follows = Arc::clone(follows);
    let _ = module.verify_and_insert(
        FOLLOW,
        MethodCallback::Subscription(Arc::new(move |id, params, sink, state, extensions| {
            let (id, params) = (id.into_owned(), params.into_owned());
            let given = Given(state.id_provider.next_id());
            let (conn_id, permit) = (state.conn_id, state.subscription_permit);
            let (places, follows, subscribe) =
                (Arc::clone(&places), Arc::clone(&follows), Arc::clone(&subscribe));
            async move {
                let outlet = outlet::of(&extensions);
                let events = FOLLOW_EVENTS * size_of::<FollowEvent<H256>>();
                let held = match places.try_acquire_owned() {
                    Ok(place) => outlet
                        .root()
                        .charge_async_for(server::LASTING, events)
                        .await
                        .ok()
                        .map(|charge| (place, charge)),
                    Err(_) => None,
                };
                let Some((place, charge)) = held else {
                    let refusal = ErrorObjectOwned::from(error::Error::ReachedLimits);
                    let refused = MethodResponse::subscription_error(id, refusal);
                    // As jsonrpsee's own rejection, the sink carries the answer too.
                    let _ = sink.send(refused.to_result()).await.ok();
                    return refused.with_extensions(extensions);
                };
                let name = match &given.0 {
                    SubscriptionId::Num(number) => format!("{number}"),
                    SubscriptionId::Str(text) => String::from(&**text),
                };
                let (end, ended) = watch::channel(());
                let follow = Follow { id: given.0.clone(), outlet, ended };
                if !insert_follow(&follows, name.clone(), follow) {
                    let refusal = ErrorObjectOwned::from(error::Error::ReachedLimits);
                    let refused = MethodResponse::subscription_error(id, refusal);
                    let _ = sink.send(refused.to_result()).await.ok();
                    return refused.with_extensions(extensions);
                }
                let following = Following { follows, id: name, end, held: (place, charge) };
                let subscription =
                    SubscriptionState { conn_id, id_provider: &given, subscription_permit: permit };
                let future = FOLLOWING.sync_scope(Mutex::new(Some(following)), || {
                    subscribe(id, params, sink, subscription, extensions)
                });
                future.await
            }
            .boxed()
        })),
    )?;
    Ok(())
}

/// Runs the tasks `ChainHead` spawns, but for those of operations, which it hands to [`TASK`].
#[derive(Clone)]
struct Tasks(SpawnTaskHandle);

impl SpawnNamed for Tasks {
    fn spawn_blocking(
        &self,
        name: &'static str,
        group: Option<&'static str>,
        future: BoxFuture<'static, ()>,
    ) {
        match TASK.try_with(Arc::clone) {
            Ok(task) => *task.lock() = Some(future),
            Err(_) => self.0.spawn_blocking(name, group, future),
        }
    }

    fn spawn(
        &self,
        name: &'static str,
        group: Option<&'static str>,
        future: BoxFuture<'static, ()>,
    ) {
        if let Ok(task) = TASK.try_with(Arc::clone) {
            *task.lock() = Some(future);
            return;
        }
        let following = FOLLOWING.try_with(|following| following.lock().take()).unwrap_or(None);
        self.0.spawn(name, group, async move {
            let _following_guard = following;
            future.await;
        });
    }
}

/// The follow subscription that a method's parameters name first.
#[derive(Deserialize)]
struct Follower {
    #[serde(alias = "followSubscription")]
    follow_subscription: String,
}

/// The answer to a method that starts an operation.
#[derive(Deserialize)]
struct Answer {
    result: event::MethodResponse,
}

/// The call of a method, as jsonrpsee hands it over.
struct Request {
    id: Id<'static>,
    params: Params<'static>,
    connection: ConnectionId,
    maximum: usize,
    extensions: Extensions,
}

impl Request {
    /// The follow subscription a call names first and its other parameters, by name or in order.
    fn parse<Named: for<'de> Deserialize<'de>>(
        &self,
        positional: fn(&mut ParamsSequence<'_>) -> Result<Named, Box<ErrorObjectOwned>>,
    ) -> Option<(String, Named)> {
        let follower = rpc::parameters(&self.params, |sequence| {
            Ok(Follower { follow_subscription: sequence.next().map_err(Box::new)? })
        });
        let named = rpc::parameters(&self.params, |sequence| {
            let _: IgnoredAny = sequence.next().map_err(Box::new)?;
            positional(sequence)
        });
        Some((follower.ok()?.follow_subscription, named.ok()?))
    }

    fn call(self, method: &AsyncMethod<'static>) -> BoxFuture<'static, MethodResponse> {
        method(self.id, self.params, self.connection, self.maximum, self.extensions)
    }
}

/// An operation the SDK has started and answered, until its own answer is out.
#[clippy::has_significant_drop]
struct Started {
    follow: Follow,
    answer: event::MethodResponseStarted,
    id: Id<'static>,
    connection: ConnectionId,
    maximum: usize,
    extensions: Extensions,
    held: Held,
}

/// What an operation holds until it ends.
#[clippy::has_significant_drop]
struct Held {
    #[expect(dead_code, reason = "the SDK's task, never run, keeps the block, place and id")]
    task: BoxFuture<'static, ()>,
    #[expect(dead_code, reason = "the drop returns the bytes")]
    charge: Charge,
}

impl Started {
    /// Answers the call, then runs `work` until the subscription ends.
    fn run<Work: Future<Output = ()> + Send + 'static>(
        self,
        spawner: &SpawnTaskHandle,
        work: Work,
    ) -> MethodResponse {
        let Self { mut follow, answer, id, connection: _, maximum, extensions, held } = self;
        let answer = ResponsePayload::success(event::MethodResponse::Started(answer));
        let (answer, sent) = answer.notify_on_completion();
        let operation = async move {
            let _held_guard = held;
            if sent.await.is_ok() {
                tokio::select! {
                    _ = follow.ended.changed() => (),
                    () = work => (),
                }
            }
        };
        spawner.spawn("substrate-rpc-subscription", Some("rpc"), operation.boxed());
        MethodResponse::response(id, answer, maximum).with_extensions(extensions)
    }
}

/// The SDK's `FollowEvent` (`event.rs:283-319`) of an operation.
#[derive(Serialize)]
#[serde(rename_all = "camelCase", rename_all_fields = "camelCase", tag = "event")]
#[expect(
    clippy::enum_variant_names,
    reason = "the SDK's variant names, which its serde attributes turn into the wire's event names"
)]
enum OperationEvent<'read> {
    OperationBodyDone { operation_id: String, value: Vec<Hex<Vec<u8>>> },
    OperationCallDone { operation_id: String, output: Hex<bytes::Bytes> },
    OperationStorageItems { operation_id: String, items: [StorageResult<'read>; 1] },
    OperationStorageDone { operation_id: String },
    OperationError { operation_id: String, error: String },
}

impl OperationEvent<'_> {
    fn storage_end(operation_id: String, result: &Result<(), ArchiveStorageMethodErr>) -> Self {
        match result {
            Ok(()) => Self::OperationStorageDone { operation_id },
            Err(ArchiveStorageMethodErr { error }) => {
                Self::OperationError { operation_id, error: error.clone() }
            }
        }
    }
}

/// A storage operation while its items are read.
pub(crate) struct Operation {
    id: String,
    connection: ConnectionId,
    /// The parameters that name it.
    params: Params<'static>,
    /// `chainHead_v1_continue`, which refuses an operation that runs.
    resume: AsyncMethod<'static>,
}

impl Operation {
    pub(crate) fn is_stopped(&self) -> bool {
        let mut extensions = Extensions::new();
        let _ = extensions.insert(self.connection);
        let resume = &self.resume;
        let answer = resume(Id::Null, self.params.clone(), self.connection, usize::MAX, extensions);
        answer.now_or_never().expect("the SDK answers without waiting").is_success()
    }

    /// Writes the event of `item`, or nothing where it does not fit.
    pub(crate) fn write(&self, page: &mut Page, item: StorageResult<'_>) -> bool {
        let operation_id = self.id.clone();
        page.write(&[OperationEvent::OperationStorageItems { operation_id, items: [item] }])
    }
}

type Start = fn(Arc<Operations>, Request) -> BoxFuture<'static, MethodResponse>;

/// The methods that start operations.
struct Operations {
    follows: Follows,
    calls: RuntimeCalls,
    spawner: SpawnTaskHandle,
    body: AsyncMethod<'static>,
    call: AsyncMethod<'static>,
    storage: AsyncMethod<'static>,
    resume: AsyncMethod<'static>,
}

fn async_method(
    module: &RpcModule<()>,
    name: &'static str,
) -> Result<AsyncMethod<'static>, RegisterMethodError> {
    match module.method(name) {
        Some(MethodCallback::Async(method)) => Ok(Arc::clone(method)),
        _ => Err(RegisterMethodError::MethodNotFound(String::from(name))),
    }
}

fn register_operations(
    module: &mut RpcModule<()>,
    follows: Follows,
    calls: RuntimeCalls,
    spawner: SpawnTaskHandle,
) -> Result<(), RegisterMethodError> {
    let operations = Arc::new(Operations {
        follows,
        calls,
        spawner,
        body: async_method(module, BODY)?,
        call: async_method(module, CALL)?,
        storage: async_method(module, STORAGE)?,
        resume: async_method(module, CONTINUE)?,
    });
    register_start(module, BODY, &operations, |served, request| {
        async move { served.body(request).await }.boxed()
    })?;
    register_start(module, CALL, &operations, |served, request| {
        async move { served.call(request).await }.boxed()
    })?;
    register_start(module, STORAGE, &operations, |served, request| {
        async move { served.storage(request).await }.boxed()
    })
}

/// Answers `name` with `start` in place of the SDK's method.
fn register_start(
    module: &mut RpcModule<()>,
    name: &'static str,
    operations: &Arc<Operations>,
    start: Start,
) -> Result<(), RegisterMethodError> {
    let operations = Arc::clone(operations);
    let _ = module.remove_method(name);
    let _ = module.verify_and_insert(
        name,
        MethodCallback::Async(Arc::new(move |id, params, connection, maximum, extensions| {
            let request = Request { id, params, connection, maximum, extensions };
            start(Arc::clone(&operations), request)
        })),
    )?;
    Ok(())
}

impl Operations {
    /// Has the SDK start `request` for `follow` with `method`; its answer where it does not.
    async fn start(
        &self,
        method: &AsyncMethod<'static>,
        request: Request,
        follow: &str,
    ) -> Result<Started, Box<MethodResponse>> {
        let (id, length) = (request.id.clone(), request.params.len_bytes());
        let (connection, maximum) = (request.connection, request.maximum);
        let task = Arc::default();
        let mut answer = TASK.scope(Arc::clone(&task), request.call(method)).await;
        let started = serde_json::from_str(answer.as_result());
        let task = task.lock().take();
        let follow = self.follows.lock().get(follow).cloned();
        let (
            Ok(Answer { result: event::MethodResponse::Started(started) }),
            Some(task),
            Some(follow),
        ) = (started, task, follow)
        else {
            return Err(Box::new(answer));
        };
        let extensions = core::mem::take(answer.extensions_mut());
        let bytes = call::SUBSCRIPTION_BYTES + 2 * length;
        let Ok(charge) = follow.outlet.root().charge_async_for(server::LASTING, bytes).await else {
            let limited = ResponsePayload::success(event::MethodResponse::LimitReached);
            let limited = MethodResponse::response(id, limited, maximum);
            return Err(Box::new(limited.with_extensions(extensions)));
        };
        let held = Held { task, charge };
        Ok(Started { follow, answer: started, id, connection, maximum, extensions, held })
    }

    async fn body(&self, request: Request) -> MethodResponse {
        let Some((name, ArchiveBodyParams { hash })) = request.parse(ArchiveBodyParams::positional)
        else {
            return request.call(&self.body).await;
        };
        // The SDK reads a body before it answers and holds it until the subscriber took it. An
        // operation on one storage item is checked, counted and named the same.
        let item = serde_json::json!([name, hash, [{ "key": "0x", "type": "value" }]]);
        let place = Request {
            id: request.id.clone(),
            params: Params::new(Some(&format!("{item}"))).into_owned(),
            connection: request.connection,
            maximum: request.maximum,
            extensions: request.extensions.clone(),
        };
        let mut started = match self.start(&self.storage, place, &name).await {
            Ok(started) => started,
            Err(answer) => return *answer,
        };
        started.answer.discarded_items = None;
        let admission = archive::admission(&started.extensions);
        let reads = BlockReads::new(Arc::clone(&self.calls.client));
        let (follow, operation) = (started.follow.clone(), started.answer.operation_id.clone());
        let work = send(follow, async move || {
            let operation_id = operation.clone();
            let reads = reads.clone();
            let read = archive::admitted(admission.as_ref(), move || reads.raw_extrinsics(&hash));
            let error = match read.await? {
                Ok(Some(value)) => {
                    return Some(OperationEvent::OperationBodyDone { operation_id, value });
                }
                Ok(None) => String::from("the block has no body"),
                Err(error) => format!("{error}"),
            };
            Some(OperationEvent::OperationError { operation_id, error })
        });
        started.run(&self.spawner, work)
    }

    async fn call(&self, request: Request) -> MethodResponse {
        let Some((name, named)) = request.parse(ArchiveCallParams::positional) else {
            return request.call(&self.call).await;
        };
        let started = match self.start(&self.call, request, &name).await {
            Ok(started) => started,
            Err(answer) => return *answer,
        };
        let ArchiveCallParams { hash, function, call_parameters } = named;
        // reason: the SDK starts an operation only for parameters that parse.
        let input = rpc::parse_hex_param(&call_parameters).expect("the parameters are hex digits");
        let (follow, operation) = (started.follow.clone(), started.answer.operation_id.clone());
        let calls = self.calls.clone();
        let connection = started.extensions.get::<concurrency::Connection>().cloned();
        let admission =
            concurrency::Subscription::new(connection, Arc::clone(calls.memo.serving()));
        let work = send(follow, async move || {
            let output = memo::Output::Subscription(&admission);
            let (function, input) = (function.clone(), sp_core::Bytes(input.clone()));
            let operation_id = operation.clone();
            Some(match calls.execute_bytes(output, function, input, &hash).await {
                Ok(output) => {
                    OperationEvent::OperationCallDone { operation_id, output: Hex(output) }
                }
                Err(memo::Failure::Execution(error)) => {
                    OperationEvent::OperationError { operation_id, error: format!("{error}") }
                }
                Err(failure) => OperationEvent::OperationError {
                    operation_id,
                    error: format!("{}", ErrorObjectOwned::from(RpcError::Call(failure))),
                },
            })
        });
        started.run(&self.spawner, work)
    }

    async fn storage(&self, request: Request) -> MethodResponse {
        let Some((name, named)) = request.parse(StorageParams::positional) else {
            return request.call(&self.storage).await;
        };
        let started = match self.start(&self.storage, request, &name).await {
            Ok(started) => started,
            Err(answer) => return *answer,
        };
        let id = started.answer.operation_id.clone();
        let operation = Operation {
            id: id.clone(),
            connection: started.connection,
            params: Params::new(Some(&format!("{}", serde_json::json!([name, id])))).into_owned(),
            resume: Arc::clone(&self.resume),
        };
        let client = Arc::clone(&self.calls.client);
        let admission = archive::admission(&started.extensions);
        let Follow { id: follow, outlet, ended: _ } = started.follow.clone();
        let work = async move {
            let (reader, _taken) = Reader::new(FOLLOW_EVENT, follow);
            archive::run(
                &outlet,
                reader,
                admission.as_ref(),
                move |_| StorageCursor::open(&client, named, Some(operation)).map(Some),
                |page, result| page.write(&[OperationEvent::storage_end(id.clone(), result)]),
            )
            .await;
        };
        started.run(&self.spawner, work)
    }
}

/// Initial read, one backpressure retry, and one resize retry if a transient error grows.
const SEND_ATTEMPTS: u8 = 3;

/// Sends `follow` the event that `read` makes. While the subscriber has no room for it the event
/// is dropped, and it is made again once there is.
async fn send<Read: AsyncFn() -> Option<OperationEvent<'static>>>(follow: Follow, read: Read) {
    let Follow { id, outlet, ended: _ } = follow;
    let mut reserved = None;
    // Bound: at most `SEND_ATTEMPTS` passes cover an initial read, a backpressure retry, and one
    // size growth if an earlier transient error turns into a larger answer.
    for _ in 0..SEND_ATTEMPTS {
        let Some(event) = read().await else { return };
        let length = answer::length(&event).expect("every event serializes to JSON");
        let bytes = outlet::envelope(FOLLOW_EVENT, &id) + length;
        let place = match reserved.take() {
            Some(place) => Some(Some(place)),
            None => outlet.reserve(bytes, bytes / 2).now_or_never(),
        };
        if let Some(place) = place {
            let Some(mut place) = place else { return };
            if place.write(FOLLOW_EVENT, &id, &[&event]).is_ok() {
                let _ = place.send();
                return;
            }
        }
        drop(event);
        reserved = outlet.reserve(bytes, bytes / 2).await;
        if reserved.is_none() {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use jsonrpsee::SubscriptionCloseResponse;
    use jsonrpsee::core::server::{BoundedSubscriptions, MethodSink};
    use sc_client_api::{CallExecutor as _, ExecutorProvider as _};
    use sp_core::traits::CallContext;

    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_call_runs_once_and_fails_in_the_executors_words() {
        let (_directory, store, client, fork) = rpc::tests::runtime_client_at_fork();
        shukuzo_store::testing::commit_empty(&store, &fork).unwrap();
        let hash = fork.header().hash();
        let remote = rpc::tests::RemoteFixture::new(store, client);
        let memo = memo::tests::memo(1 << 20);
        let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
        let mut module = module(remote.calls(Arc::clone(&memo)), tasks.spawn_handle()).unwrap();
        outlet::tests::serve(&mut module, FOLLOW);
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
        let name = FOLLOW;
        let mut module = RpcModule::new(Tasks(tasks.spawn_handle()));
        let _ = module
            .register_subscription_raw(name, "event", "unfollow", |_, pending, tasks, _| {
                let followed = async move {
                    let Ok(sink) = pending.accept().await else { return };
                    sink.closed().await;
                };
                tasks.spawn("follow", None, followed.boxed());
                SubscriptionCloseResponse::None
            })
            .unwrap();
        let mut module = module.remove_context();
        register_follows(&mut module, &Follows::default(), 1).unwrap();
        outlet::tests::serve(&mut module, name);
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
        let mut follow = module(calls, tasks.spawn_handle()).unwrap();
        let mut storage =
            archive::module(Arc::clone(&remote.client), tasks.spawn_handle()).unwrap();
        outlet::tests::serve(&mut follow, FOLLOW);
        outlet::tests::serve(&mut storage, "archive_v1_storage");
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

    /// A follow subscription that queues `queued` texts and the block it starts at.
    async fn followed(
        module: &RpcModule<()>,
        queued: usize,
    ) -> (serde_json::Value, H256, tokio::sync::mpsc::Receiver<String>) {
        let request = r#"{"jsonrpc":"2.0","id":1,"method":"chainHead_v1_follow","params":[true]}"#;
        let (answer, mut texts) = module.raw_json_request(request, queued).await.unwrap();
        let answer: serde_json::Value = serde_json::from_str(&answer).unwrap();
        let initialized = event(&mut texts, "finalizedBlockHashes").await.unwrap();
        let hashes = initialized["finalizedBlockHashes"].as_array().unwrap();
        let hash = serde_json::from_value(hashes.last().unwrap().clone()).unwrap();
        let id = match &answer["result"] {
            serde_json::Value::String(id) => serde_json::json!(id),
            id => serde_json::json!(id.to_string()),
        };
        (id, hash, texts)
    }

    /// The next event with the field `field`.
    async fn event(
        texts: &mut tokio::sync::mpsc::Receiver<String>,
        field: &str,
    ) -> Option<serde_json::Value> {
        loop {
            let text = shukuzo_test_utils::wait::completed("a text arrives", texts.recv()).await?;
            let text: serde_json::Value = serde_json::from_str(&text).unwrap();
            let event = &text["params"]["result"];
            if event.get(field).is_some() {
                return Some(event.clone());
            }
        }
    }

    async fn answer(module: &RpcModule<()>, method: &str, params: serde_json::Value) -> String {
        let request = serde_json::json!(
            {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
        );
        module.raw_json_request(&request.to_string(), 1).await.unwrap().0
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn operations_match_the_sdk() {
        let (_directory, store, client, fork) = rpc::tests::runtime_client_at_fork();
        shukuzo_store::testing::commit_empty(&store, &fork).unwrap();
        let hash = archive::tests::commit(&store, fork.header());
        let remote = rpc::tests::RemoteFixture::new(Arc::clone(&store), Arc::clone(&client));
        let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
        let calls = remote.calls(memo::tests::memo(1 << 20));
        let mut served = module(calls, tasks.spawn_handle()).unwrap();
        outlet::tests::serve(&mut served, FOLLOW);
        let executor = Arc::new(tasks.spawn_handle());
        let sdk = ChainHead::new(client, store, executor, ChainHeadConfig::default());
        let sdk = sdk.into_rpc().remove_context();
        let (served_id, served_hash, mut served_texts) = followed(&served, 128).await;
        let (sdk_id, sdk_hash, mut sdk_texts) = followed(&sdk, 128).await;
        assert_eq!((served_hash, sdk_hash), (hash, hash));

        let query = |key: &str, kind: &str| serde_json::json!({"key": key, "type": kind});
        let main = [
            query("0xcc01", "value"),
            query("0xcc02", "hash"),
            query("0xcd", "value"),
            query("0xce", "value"),
            query("0xcc", "descendantsValues"),
            query("0xcc", "closestDescendantMerkleValue"),
            query("0xcc", "descendantsHashes"),
        ];
        let absent = H256::repeat_byte(9);
        for (method, rest, events) in [
            (BODY, serde_json::json!([hash]), 1),
            (BODY, serde_json::json!([absent]), 0),
            (BODY, serde_json::json!([]), 0),
            (STORAGE, serde_json::json!([hash, main]), 85),
            (STORAGE, serde_json::json!([hash, [query("0x10", "value")], "0x6331"]), 2),
            (STORAGE, serde_json::json!([hash, []]), 0),
            (STORAGE, serde_json::json!([hash, [query("0xzz", "value")]]), 0),
            (STORAGE, serde_json::json!([absent, main]), 0),
            (CALL, serde_json::json!([hash, "Core_version", "0x"]), 1),
            (CALL, serde_json::json!([hash, "absent", "0x"]), 1),
            (CALL, serde_json::json!([hash, "Core_version", "0xzz"]), 0),
        ] {
            let named = |id: &serde_json::Value| {
                let mut params = vec![id.clone()];
                params.extend(rest.as_array().unwrap().iter().cloned());
                serde_json::Value::Array(params)
            };
            let expected = answer(&sdk, method, named(&sdk_id)).await;
            assert_eq!(answer(&served, method, named(&served_id)).await, expected);
            assert_eq!(expected.contains("started"), events != 0, "{expected}");
            for _ in 0..events {
                let expected = event(&mut sdk_texts, "operationId").await.unwrap();
                assert_eq!(event(&mut served_texts, "operationId").await.unwrap(), expected);
            }
        }
        let unknown = serde_json::json!(["0", hash]);
        let expected = answer(&sdk, BODY, unknown.clone()).await;
        assert_eq!(answer(&served, BODY, unknown).await, expected);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_storage_operation_ends_when_it_is_stopped_or_its_subscription_ends() {
        let (_directory, store, client, fork) = rpc::tests::runtime_client_at_fork();
        shukuzo_store::testing::commit_empty(&store, &fork).unwrap();
        let hash = archive::tests::commit(&store, fork.header());
        let remote = rpc::tests::RemoteFixture::new(store, client);
        let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
        let calls = remote.calls(memo::tests::memo(1));
        let mut module = module(calls, tasks.spawn_handle()).unwrap();
        outlet::tests::serve(&mut module, FOLLOW);
        let long = serde_json::json!({"key": "0xce", "type": "value"});
        for (method, last) in [
            ("chainHead_v1_stopOperation", Some("operationStorageDone")),
            ("chainHead_v1_unfollow", None),
        ] {
            let (id, _, mut texts) = followed(&module, 1).await;
            let items = vec![long.clone(); 8];
            let started = answer(&module, STORAGE, serde_json::json!([id, hash, items])).await;
            let started: serde_json::Value = serde_json::from_str(&started).unwrap();
            let operation = &started["result"]["operationId"];
            let params = match last {
                Some(_) => serde_json::json!([id, operation]),
                None => serde_json::json!([id.as_str().unwrap().parse::<u64>().unwrap()]),
            };
            let _ = answer(&module, method, params).await;
            let mut events = Vec::new();
            while let Some(event) = event(&mut texts, "operationId").await {
                events.push(event["event"].clone());
                if event["event"] == "operationStorageDone" {
                    break;
                }
            }
            assert!(events.len() < 8, "{events:?}");
            assert_eq!(events.iter().any(|event| event == "operationStorageDone"), last.is_some());
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn subscriptions_grow_the_serving_budget() {
        let (_directory, store, client, fork) = rpc::tests::runtime_client_at_fork();
        shukuzo_store::testing::commit_empty(&store, &fork).unwrap();
        let hash = archive::tests::commit(&store, fork.header());
        let remote = rpc::tests::RemoteFixture::new(store, client);
        let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
        let root = Arc::new(
            shukuzo_core::memory::Budget::with_account(
                8 << 20,
                |_| Err(shukuzo_core::memory::MemoryError::Exhausted),
                |_| {},
            )
            .unwrap()
            .with_grower(),
        );
        let grower = {
            let root = Arc::clone(&root);
            std::thread::spawn(move || root.drive_grower(|_| true))
        };
        let (outlet, texts) = Outlet::new(Arc::clone(&root), Arc::default());
        let mut follow = module(remote.calls(memo::tests::memo(1)), tasks.spawn_handle()).unwrap();
        let _ = follow.extensions_mut().insert(Arc::clone(&outlet));
        let (id, _, following) = followed(&follow, 8).await;
        let started = answer(&follow, BODY, serde_json::json!([id, hash])).await;
        assert!(started.contains("started"), "{started}");
        let mut storage =
            archive::module(Arc::clone(&remote.client), tasks.spawn_handle()).unwrap();
        let _ = storage.extensions_mut().insert(outlet);
        let request = serde_json::json!(
            {"jsonrpc": "2.0", "id": 1, "method": "archive_v1_storage", "params": [hash, []]}
        );
        let accepted = storage.raw_json_request(&request.to_string(), 1).await.unwrap().0;
        assert!(accepted.contains("result"), "{accepted}");
        drop((following, follow, storage, texts));
        root.stop_grower();
        grower.join().unwrap();
    }
}
