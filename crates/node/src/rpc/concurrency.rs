use core::time::Duration;
use std::sync::Arc;

use jsonrpsee::Extensions;
use jsonrpsee::core::server::MethodCallback;
use parking_lot::Mutex;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tokio::time::Instant;

use crate::rpc::RpcError;

pub(crate) const TARGET: Duration = Duration::from_secs(1);

/// An owned permit of `semaphore`, waited for; no path closes an RPC semaphore.
pub(crate) async fn owned_permit(semaphore: &Arc<Semaphore>) -> OwnedSemaphorePermit {
    Arc::clone(semaphore).acquire_owned().await.expect("no path closes an RPC semaphore")
}
pub(crate) type Permits = Arc<(Option<OwnedSemaphorePermit>, OwnedSemaphorePermit)>;

/// Whether dispatch acquires a serving-pool permit for the call.
#[derive(Clone, Copy)]
pub(crate) enum Admission {
    Pool,
    Exempt,
}

/// The connection's running and waiting calls occupy its supplied slots, the SDK's
/// `--rpc-message-buffer-capacity-per-connection`. A call beyond them waits for one, as the SDK's
/// server queues every message rather than refusing it; admitted calls join the serving pool's
/// FIFO queue until capacity is available or their future is dropped.
#[derive(Clone)]
pub(crate) struct Connection {
    calls: Arc<Semaphore>,
    pool: Arc<Semaphore>,
    paused: Option<watch::Receiver<bool>>,
}

impl Connection {
    pub(crate) fn new(pool: Arc<Semaphore>, calls: usize) -> Self {
        Self { calls: Arc::new(Semaphore::new(calls)), pool, paused: None }
    }

    pub(crate) fn of(extensions: &Extensions) -> &Self {
        extensions.get().expect("dispatch installs the connection")
    }

    pub(crate) async fn ready(&self) {
        let Some(paused) = self.live_pause() else { return };
        if !*paused.borrow() {
            return;
        }
        let mut paused = paused.clone();
        drop(paused.wait_for(|full| !*full).await);
    }

    /// Completes once the connection's output watch closes; stays pending without one.
    pub(crate) async fn closed(&self) {
        let Some(paused) = &self.paused else { return core::future::pending().await };
        drop(paused.clone().wait_for(|_| false).await);
    }

    pub(crate) async fn slot(&self) -> OwnedSemaphorePermit {
        owned_permit(&self.calls).await
    }

    /// A slot of the connection, then pool weight, each waited for in turn; steps out of the
    /// queue while the connection's output is full.
    pub(crate) async fn acquire(&self) -> Permits {
        // Bound: retry after each full-output pause until a slot and pool permit are acquired.
        loop {
            self.ready().await;
            let call = self.slot().await;
            if let Some(work) = self.take_pool().await {
                return Arc::new((Some(call), work));
            }
        }
    }

    /// Acquires a connection slot, an off-chain runtime slot, and serving-pool weight in order,
    /// returning `None` on full output so waiting for a runtime slot never holds a pool permit.
    pub(crate) async fn acquire_runtime_unpaused(
        &self,
        runtime: &Arc<Semaphore>,
    ) -> Option<(OwnedSemaphorePermit, Permits)> {
        if self.live_pause().is_some_and(|paused| *paused.borrow()) {
            return None;
        }
        let call = self.slot().await;
        let runtime = self.take_unpaused(runtime).await?;
        let work = self.take_pool().await?;
        Some((runtime, Arc::new((Some(call), work))))
    }

    /// Like `acquire_runtime_unpaused`, retrying after each full-output pause until all permits
    /// are acquired.
    pub(crate) async fn acquire_runtime(
        &self,
        runtime: &Arc<Semaphore>,
    ) -> (OwnedSemaphorePermit, Permits) {
        // Bound: retry after each full-output pause until slot, runtime, and pool permits are acquired.
        loop {
            if let Some(permits) = self.acquire_runtime_unpaused(runtime).await {
                return permits;
            }
            self.ready().await;
        }
    }

    /// The permits a call of `callback` holds while it runs. Pool-exempt methods, `Sync`
    /// callbacks and unsubscriptions take none here: `Sync` callbacks run on the bounded serving
    /// threads without touching the serving pool FIFO, and queueing an unsubscription behind the
    /// work it cancels would prevent release.
    pub(crate) async fn admit(
        &self,
        callback: &MethodCallback,
        admission: Admission,
    ) -> Option<Permits> {
        if matches!(admission, Admission::Exempt)
            || matches!(callback, MethodCallback::Sync(_) | MethodCallback::Unsubscription(_))
        {
            self.ready().await;
            return None;
        }
        Some(self.acquire().await)
    }

    /// Acquires pool weight unless output is (or becomes) full, dropping out of the FIFO queue
    /// immediately on full output; a gone sender is treated as never full.
    pub(crate) async fn take_pool(&self) -> Option<OwnedSemaphorePermit> {
        self.take_unpaused(&self.pool).await
    }

    /// Acquires one permit from `semaphore` unless output is (or becomes) full, dropping out of
    /// the FIFO queue immediately on full output; a gone sender is treated as never full.
    pub(crate) async fn take_unpaused(
        &self,
        semaphore: &Arc<Semaphore>,
    ) -> Option<OwnedSemaphorePermit> {
        if self.live_pause().is_some_and(|paused| *paused.borrow()) {
            return None;
        }
        if let Ok(permit) = Arc::clone(semaphore).try_acquire_owned() {
            return Some(permit);
        }
        let waiting = owned_permit(semaphore);
        let Some(paused) = self.live_pause() else { return Some(waiting.await) };
        let mut paused = paused.clone();
        tokio::select! {
            biased;
            Ok(_) = paused.wait_for(|full| *full) => None,
            permit = waiting => Some(permit),
        }
    }

    pub(crate) fn with_pause(mut self, paused: Option<watch::Receiver<bool>>) -> Self {
        self.paused = paused;
        self
    }

    pub(crate) fn subscription(self) -> Subscription {
        let pool = Arc::clone(&self.pool);
        Subscription::new(Some(self), pool)
    }

    /// The live output-full watch; a dropped sender means the connection is gone and never full.
    fn live_pause(&self) -> Option<&watch::Receiver<bool>> {
        self.paused.as_ref().filter(|paused| paused.has_changed().is_ok())
    }
}

/// The admission of an accepted subscription, including one without a transport connection.
pub(crate) struct Subscription {
    connection: Option<Connection>,
    pool: Arc<Semaphore>,
    waiting: Mutex<Duration>,
}

impl Subscription {
    pub(crate) fn new(connection: Option<Connection>, pool: Arc<Semaphore>) -> Self {
        Self { connection, pool, waiting: Mutex::new(Duration::ZERO) }
    }

    pub(crate) fn start_update(&self) {
        *self.waiting.lock() = Duration::ZERO;
    }

    pub(crate) fn wait_time(&self) -> Duration {
        *self.waiting.lock()
    }

    pub(crate) fn exclude_wait(&self, wait: Duration) {
        let mut waiting = self.waiting.lock();
        *waiting = waiting.saturating_add(wait);
    }

    pub(crate) async fn admit(&self) -> Permits {
        let since = Instant::now();
        let permits = match &self.connection {
            Some(connection) => connection.acquire().await,
            None => Arc::new((None, owned_permit(&self.pool).await)),
        };
        self.exclude_wait(since.elapsed());
        permits
    }
}

/// Admits a pool-exempt async handler that executes the runtime: acquires an off-chain runtime
/// slot before a serving-pool permit so waiting for an executor instance never holds pool weight.
pub(crate) async fn admit_runtime(
    extensions: &Extensions,
    pool: &Arc<Semaphore>,
    runtime: &Arc<Semaphore>,
) -> (OwnedSemaphorePermit, Permits) {
    match extensions.get::<Connection>() {
        Some(connection) => connection.acquire_runtime(runtime).await,
        None => {
            let runtime = owned_permit(runtime).await;
            let work = owned_permit(pool).await;
            (runtime, Arc::new((None, work)))
        }
    }
}

/// Admits and offloads a blocking boundary read onto Tokio's blocking pool for an active
/// subscription or a pool-exempt RPC call.
pub(crate) async fn read<T: Send + 'static, F: FnOnce() -> Result<T, RpcError> + Send + 'static>(
    extensions: &Extensions,
    work: F,
) -> Result<T, RpcError> {
    let permit = if let Some(subscription) = extensions.get::<Arc<Subscription>>() {
        Some(subscription.admit().await)
    } else if extensions.get::<Permits>().is_none()
        && let Some(connection) = extensions.get::<Connection>()
    {
        Some(connection.acquire().await)
    } else {
        None
    };
    crate::blocking::run(move || {
        let _permit_guard = permit;
        work()
    })
    .await
    .map_err(RpcError::Task)?
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use jsonrpsee::RpcModule;
    use jsonrpsee::core::server::Methods;
    use tokio::sync::Semaphore;

    use crate::rpc::concurrency::{self, Admission, Connection};

    const CAPACITY: usize = 3;

    impl Connection {
        /// The semaphore that bounds the connection's calls.
        pub(crate) fn calls(&self) -> &Arc<Semaphore> {
            &self.calls
        }

        /// The serving pool the connection draws weight from.
        pub(crate) fn pool(&self) -> &Arc<Semaphore> {
            &self.pool
        }
    }

    /// A table with one `Async` method and its alias, one `Sync` and one unsubscription method.
    fn module() -> RpcModule<()> {
        let mut module = RpcModule::new(());
        let _ = module.register_async_method("work", async |_, _, _| "done").unwrap();
        let _ = module.register_method("read", |_, _, _| "read").unwrap();
        module.register_alias("again", "work").unwrap();
        let _ = module
            .register_subscription("sub", "item", "unsub", async |_, pending, _, _| {
                drop(pending);
                Ok(())
            })
            .unwrap();
        module
    }

    fn methods() -> Methods {
        Methods::from(module())
    }

    #[tokio::test(start_paused = true)]
    async fn calls_beyond_the_slots_wait_before_the_pool() {
        let pool = Arc::new(Semaphore::new(1));
        let held = Arc::clone(&pool).acquire_owned().await.unwrap();
        let connection = Connection::new(Arc::clone(&pool), 2);
        let mut first = Box::pin(connection.acquire());
        let mut second = Box::pin(connection.acquire());
        assert!(futures::poll!(first.as_mut()).is_pending());
        assert!(futures::poll!(second.as_mut()).is_pending());
        assert_eq!(connection.calls.available_permits(), 0);
        let mut excess = Box::pin(connection.acquire());
        assert!(
            futures::poll!(excess.as_mut()).is_pending(),
            "a call beyond the connection's slots waits for one"
        );
        drop(excess);
        tokio::time::advance(2 * concurrency::TARGET).await;
        assert!(futures::poll!(first.as_mut()).is_pending());
        assert!(futures::poll!(second.as_mut()).is_pending());
        drop(first);
        assert_eq!(connection.calls.available_permits(), 1);
        let mut replacement = Box::pin(connection.acquire());
        assert!(futures::poll!(replacement.as_mut()).is_pending());
        assert_eq!(connection.calls.available_permits(), 0);
        drop(held);
        assert!(futures::poll!(replacement.as_mut()).is_pending());
        let second = tokio::time::timeout(3 * concurrency::TARGET, second).await.unwrap();
        assert!(futures::poll!(replacement.as_mut()).is_pending());
        drop(second);
        drop(tokio::time::timeout(3 * concurrency::TARGET, replacement).await.unwrap());
        assert_eq!(connection.calls.available_permits(), 2);
        assert_eq!(pool.available_permits(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn sync_calls_never_queue_behind_the_serving_pool() {
        let methods = methods();
        let read = methods.method("read").unwrap();
        let pool = Arc::new(Semaphore::new(1));
        let held = Arc::clone(&pool).acquire_owned().await.unwrap();
        let connection = Connection::new(Arc::clone(&pool), 1);
        let slot = connection.slot().await;
        assert!(
            shukuzo_test_utils::wait::completed(
                "a Sync call is admitted while the pool and connection slots are full",
                connection.admit(read, Admission::Pool),
            )
            .await
            .is_none()
        );
        drop((slot, held));
        assert_eq!(connection.calls.available_permits(), 1);
        assert_eq!(pool.available_permits(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_waiting_call_takes_the_slot_another_call_releases() {
        let pool = Arc::new(Semaphore::new(1));
        let connection = Connection::new(Arc::clone(&pool), 1);
        let subscription = connection.acquire().await;
        drop(subscription);
        let call = connection.acquire().await;
        let mut continuation = Box::pin(connection.acquire());
        assert!(futures::poll!(continuation.as_mut()).is_pending());
        tokio::time::advance(2 * concurrency::TARGET).await;
        assert!(futures::poll!(continuation.as_mut()).is_pending());
        drop(call);
        let continuation =
            tokio::time::timeout(3 * concurrency::TARGET, continuation).await.unwrap();
        assert_eq!(connection.calls.available_permits(), 0);
        assert_eq!(pool.available_permits(), 0);
        drop(continuation);
        assert_eq!(connection.calls.available_permits(), 1);
        assert_eq!(pool.available_permits(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn waiting_calls_take_slots_in_order_and_cancel_without_work() {
        let pool = Arc::new(Semaphore::new(1));
        let connection = Connection::new(Arc::clone(&pool), 1);
        let call = connection.acquire().await;
        let mut first = Box::pin(connection.acquire());
        let mut second = Box::pin(connection.acquire());
        assert!(futures::poll!(first.as_mut()).is_pending());
        assert!(futures::poll!(second.as_mut()).is_pending());
        drop(call);
        assert!(futures::poll!(second.as_mut()).is_pending());
        drop(first);
        let second = tokio::time::timeout(3 * concurrency::TARGET, second).await.unwrap();
        assert_eq!(connection.calls.available_permits(), 0);
        assert_eq!(pool.available_permits(), 0);
        drop(second);
        let held = Arc::clone(&pool).acquire_owned().await.unwrap();
        let mut waiting = Box::pin(connection.acquire());
        assert!(futures::poll!(waiting.as_mut()).is_pending());
        assert_eq!(connection.calls.available_permits(), 0);
        drop(waiting);
        assert_eq!(connection.calls.available_permits(), 1);
        drop(held);
        assert_eq!(pool.available_permits(), 1);
    }

    /// Calls of two connections are admitted in arrival order once the pool frees.
    #[tokio::test]
    async fn concurrency_limit_is_fair() {
        let methods = methods();
        let work = methods.method("work").unwrap();
        let pool = Arc::new(Semaphore::new(1));
        let held = shukuzo_test_utils::wait::completed(
            "the available RPC permit is acquired",
            Arc::clone(&pool).acquire_owned(),
        )
        .await
        .unwrap();
        let first = Connection::new(Arc::clone(&pool), 1);
        let second = Connection::new(Arc::clone(&pool), 1);
        let mut one = Box::pin(first.admit(work, Admission::Pool));
        let mut two = Box::pin(second.admit(work, Admission::Pool));
        assert!(futures::poll!(one.as_mut()).is_pending());
        assert!(futures::poll!(two.as_mut()).is_pending());
        drop(held);
        assert!(futures::poll!(two.as_mut()).is_pending());
        let one = shukuzo_test_utils::wait::completed("the first RPC call is admitted", one)
            .await
            .unwrap();
        assert!(futures::poll!(two.as_mut()).is_pending());
        drop(one);
        let two = shukuzo_test_utils::wait::completed("the second RPC call is admitted", two)
            .await
            .unwrap();
        drop(two);
        assert_eq!(pool.available_permits(), 1);
    }

    /// A connection's slots bound its calls even when the pool has weight to spare. An inline
    /// `Sync` call and an unsubscription need no waiting slot.
    #[tokio::test]
    async fn connection_calls_never_exceed_its_slots() {
        let methods = methods();
        let (work, read, unsub) = (
            methods.method("work").unwrap(),
            methods.method("read").unwrap(),
            methods.method("unsub").unwrap(),
        );
        let pool = Arc::new(Semaphore::new(4));
        let connection = Connection::new(Arc::clone(&pool), 2);
        let one = shukuzo_test_utils::wait::completed(
            "the RPC call is admitted",
            connection.admit(work, Admission::Pool),
        )
        .await
        .unwrap();
        let two = shukuzo_test_utils::wait::completed(
            "the RPC call is admitted",
            connection.admit(work, Admission::Pool),
        )
        .await
        .unwrap();
        let mut excess = Box::pin(connection.admit(work, Admission::Pool));
        assert!(
            futures::poll!(excess.as_mut()).is_pending(),
            "a call beyond the connection's slots waits for one"
        );
        drop(excess);
        assert_eq!(pool.available_permits(), 2);
        assert!(connection.admit(read, Admission::Pool).await.is_none());
        assert_eq!(pool.available_permits(), 2);
        assert!(connection.admit(unsub, Admission::Pool).await.is_none());
        drop(one);
        let three = shukuzo_test_utils::wait::completed(
            "the third RPC call is admitted",
            connection.admit(work, Admission::Pool),
        )
        .await
        .unwrap();
        drop((two, three));
        assert_eq!(pool.available_permits(), 4);
    }

    /// A method the memo answers is admitted without permits under its name and the alias it
    /// takes over from the table it replaces, while the pool and the connection's calls are all
    /// held.
    #[tokio::test]
    async fn memo_methods_take_no_permits_under_any_name() {
        let mut module = module();
        let mut replacement = RpcModule::new(());
        let _ = replacement.register_async_method("work", async |_, _, _| "memo").unwrap();
        crate::rpc::replace(&mut module, crate::rpc::answer::pool_exempt(replacement, &["work"]))
            .unwrap();
        let pool_exempt =
            module.extensions_mut().remove::<crate::rpc::answer::PoolExempt>().unwrap().0;
        let admission =
            |name| if pool_exempt.contains(name) { Admission::Exempt } else { Admission::Pool };
        let methods = Methods::from(module);
        let (work, again, read) = (
            methods.method("work").unwrap(),
            methods.method("again").unwrap(),
            methods.method("read").unwrap(),
        );
        let pool = Arc::new(Semaphore::new(1));
        let connection = Connection::new(Arc::clone(&pool), 1);
        let held = shukuzo_test_utils::wait::completed(
            "the available RPC permit is acquired",
            Arc::clone(&pool).acquire_owned(),
        )
        .await
        .unwrap();
        let calls = shukuzo_test_utils::wait::completed(
            "the available RPC permit is acquired",
            Arc::clone(&connection.calls).acquire_owned(),
        )
        .await
        .unwrap();
        assert!(
            shukuzo_test_utils::wait::completed(
                "the RPC call is admitted",
                connection.admit(work, admission("work"))
            )
            .await
            .is_none()
        );
        assert!(
            shukuzo_test_utils::wait::completed(
                "the RPC call is admitted",
                connection.admit(again, admission("again"))
            )
            .await
            .is_none()
        );
        assert!(
            shukuzo_test_utils::wait::completed(
                "a Sync call is admitted while the pool is held",
                connection.admit(read, admission("read")),
            )
            .await
            .is_none()
        );
        drop((held, calls));
    }

    /// Admitted calls from every connection share one FIFO queue.
    #[tokio::test]
    async fn calls_from_every_connection_keep_their_arrival_order() {
        let methods = methods();
        let work = methods.method("work").unwrap();
        let pool = Arc::new(Semaphore::new(1));
        let held = shukuzo_test_utils::wait::completed(
            "the available RPC permit is acquired",
            Arc::clone(&pool).acquire_owned(),
        )
        .await
        .unwrap();
        let heavy = Connection::new(Arc::clone(&pool), 3);
        let light = Connection::new(Arc::clone(&pool), 3);
        let mut heavy_calls: Vec<_> =
            (0..3).map(|_| Box::pin(heavy.admit(work, Admission::Pool))).collect();
        for call in &mut heavy_calls {
            assert!(futures::poll!(call.as_mut()).is_pending());
        }
        let mut light_call = Box::pin(light.admit(work, Admission::Pool));
        assert!(futures::poll!(light_call.as_mut()).is_pending());
        drop(held);
        let mut order = Vec::new();
        let mut light_call = Some(light_call);
        let mut heavy_calls: Vec<_> = heavy_calls.into_iter().map(Some).collect();
        while order.len() < 4 {
            let mut admitted = None;
            for (index, call) in heavy_calls.iter_mut().enumerate() {
                if let Some(pending) = call
                    && let core::task::Poll::Ready(permits) = futures::poll!(pending.as_mut())
                {
                    admitted = Some((format!("heavy {index}"), permits.unwrap()));
                    *call = None;
                    break;
                }
            }
            if admitted.is_none()
                && let Some(pending) = &mut light_call
                && let core::task::Poll::Ready(permits) = futures::poll!(pending.as_mut())
            {
                admitted = Some(("light".to_owned(), permits.unwrap()));
                light_call = None;
            }
            let (name, permits) = admitted.expect("the freed permit admits a waiting call");
            order.push(name);
            drop(permits);
        }
        assert_eq!(order, ["heavy 0", "heavy 1", "heavy 2", "light"]);
        assert_eq!(pool.available_permits(), 1);
    }

    #[tokio::test]
    async fn serving_weight_never_exceeds_p() {
        let pool = Arc::new(Semaphore::new(CAPACITY));
        let mut held = Vec::with_capacity(CAPACITY);
        for _ in 0..CAPACITY {
            let connection = Connection::new(Arc::clone(&pool), 1);
            held.push(
                shukuzo_test_utils::wait::completed(
                    "the RPC permit is acquired",
                    connection.acquire(),
                )
                .await,
            );
        }
        let first = Connection::new(Arc::clone(&pool), 1);
        let second = Connection::new(Arc::clone(&pool), 1);
        let mut one = Box::pin(first.acquire());
        let mut two = Box::pin(second.acquire());
        assert!(futures::poll!(one.as_mut()).is_pending());
        assert!(futures::poll!(two.as_mut()).is_pending());
        assert_eq!(pool.available_permits(), 0);
        drop(held.pop().unwrap());
        assert!(futures::poll!(two.as_mut()).is_pending());
        let one = shukuzo_test_utils::wait::completed("the first RPC call is admitted", one).await;
        assert_eq!(pool.available_permits(), 0);
        assert!(futures::poll!(two.as_mut()).is_pending());
        drop(held.pop().unwrap());
        let two = shukuzo_test_utils::wait::completed("the second RPC call is admitted", two).await;
        assert_eq!(pool.available_permits(), 0);
        drop((held, one, two));
        assert_eq!(pool.available_permits(), CAPACITY);
    }

    #[tokio::test]
    async fn a_closed_pause_watch_does_not_block_or_spin_acquire() {
        let pool = Arc::new(Semaphore::new(1));
        let (sender, receiver) = tokio::sync::watch::channel(true);
        drop(sender);
        let connection = Connection::new(Arc::clone(&pool), 1).with_pause(Some(receiver));
        let held = Arc::clone(&pool).acquire_owned().await.unwrap();
        let mut waiting = Box::pin(connection.acquire());
        assert!(futures::poll!(waiting.as_mut()).is_pending());
        drop(held);
        let permits =
            shukuzo_test_utils::wait::completed("closed pause watch acquires", waiting).await;
        drop(permits);
        assert_eq!(pool.available_permits(), 1);
    }

    #[tokio::test]
    async fn runtime_slot_waiters_never_hold_serving_pool_permits() {
        let pool = Arc::new(Semaphore::new(4));
        let runtime = Arc::new(Semaphore::new(2));
        let connection = Connection::new(Arc::clone(&pool), 8);
        let first = connection.acquire_runtime(&runtime).await;
        let second = connection.acquire_runtime(&runtime).await;
        assert_eq!(runtime.available_permits(), 0);
        assert_eq!(pool.available_permits(), 2);

        let mut third = Box::pin(connection.acquire_runtime(&runtime));
        let mut fourth = Box::pin(connection.acquire_runtime(&runtime));
        assert!(futures::poll!(third.as_mut()).is_pending());
        assert!(futures::poll!(fourth.as_mut()).is_pending());
        // Waiting runtime calls must not consume the remaining serving-pool permits.
        assert_eq!(pool.available_permits(), 2);
        let other_connection = Connection::new(Arc::clone(&pool), 2);
        let non_runtime_one = other_connection.acquire().await;
        let non_runtime_two = other_connection.acquire().await;
        assert_eq!(pool.available_permits(), 0);

        drop((non_runtime_one, non_runtime_two, first, second));
        let third = shukuzo_test_utils::wait::completed("third runtime call admitted", third).await;
        let fourth =
            shukuzo_test_utils::wait::completed("fourth runtime call admitted", fourth).await;
        drop((third, fourth));
        assert_eq!(runtime.available_permits(), 2);
        assert_eq!(pool.available_permits(), 4);
    }

    #[tokio::test]
    async fn read_admits_pool_exempt_connection_without_double_acquiring_held_permits() {
        let pool = Arc::new(Semaphore::new(1));
        let connection = Connection::new(Arc::clone(&pool), 1);

        // Pool-exempt call: `Connection` without `Permits` must wait for the serving pool.
        let mut exempt = jsonrpsee::Extensions::new();
        let _ = exempt.insert(connection.clone());
        let held = Arc::clone(&pool).acquire_owned().await.unwrap();
        let mut waiting = Box::pin(concurrency::read(&exempt, || Ok(7_u8)));
        assert!(futures::poll!(waiting.as_mut()).is_pending());
        drop(held);
        assert_eq!(
            shukuzo_test_utils::wait::completed("admitted blocking read", waiting).await.unwrap(),
            7
        );
        assert_eq!(pool.available_permits(), 1);
        assert_eq!(connection.calls.available_permits(), 1);

        // Non-exempt call: existing `Permits` must not acquire a second slot or pool permit.
        let permits = connection.acquire().await;
        let mut admitted = jsonrpsee::Extensions::new();
        let _ = admitted.insert(connection);
        let _ = admitted.insert(permits);
        assert_eq!(
            shukuzo_test_utils::wait::completed(
                "already-admitted blocking read",
                concurrency::read(&admitted, || Ok(9_u8)),
            )
            .await
            .unwrap(),
            9
        );
    }
}
