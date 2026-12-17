use core::time::Duration;
use std::sync::Arc;

use jsonrpsee::Extensions;
use jsonrpsee::core::server::MethodCallback;
use parking_lot::Mutex;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, SemaphorePermit, watch};
use tokio::time::Instant;

use crate::rpc::RpcError;

pub(crate) const TARGET: Duration = Duration::from_secs(1);

/// An owned permit of `semaphore`, waited for; no path closes an RPC semaphore.
pub(crate) async fn owned_permit(semaphore: &Arc<Semaphore>) -> OwnedSemaphorePermit {
    Arc::clone(semaphore).acquire_owned().await.expect("no path closes an RPC semaphore")
}
pub(crate) type Permits = Arc<(Option<OwnedSemaphorePermit>, OwnedSemaphorePermit)>;

/// Whether dispatch or the method acquires serving permits.
#[derive(Clone, Copy)]
pub(crate) enum Admission {
    Pool,
    Method,
}

/// How a call answered where it arrived is admitted.
#[derive(Debug)]
pub(crate) enum Immediate<'pool> {
    /// Admission waits.
    Deferred,
    /// The call is admitted without permits.
    Exempt,
    /// The call holds this pool weight while it runs.
    Weight(SemaphorePermit<'pool>),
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

    pub(crate) async fn ready(&self) {
        let Some(paused) = self.live_pause() else { return };
        if !*paused.borrow() {
            return;
        }
        let mut paused = paused.clone();
        match paused.wait_for(|full| !*full).await {
            Ok(_) | Err(_) => {}
        }
    }

    pub(crate) async fn slot(&self) -> OwnedSemaphorePermit {
        owned_permit(&self.calls).await
    }

    /// A slot of the connection, then pool weight, each waited for in turn; steps out of the
    /// queue while the connection's output is full.
    pub(crate) async fn acquire(&self) -> Permits {
        // Bound: retry after each full-output pause until a slot and pool permit are acquired.
        loop {
            if let Some(permits) = self.acquire_unpaused().await {
                return permits;
            }
            self.ready().await;
        }
    }

    /// Like `acquire`, returning `None` on full output so a memo producer can abandon its election.
    pub(crate) async fn acquire_unpaused(&self) -> Option<Permits> {
        if self.live_pause().is_some_and(|paused| *paused.borrow()) {
            return None;
        }
        let call = self.slot().await;
        let work = self.take_pool().await?;
        Some(Arc::new((Some(call), work)))
    }

    /// The pool weight a batch's point read holds while it answers in place. It is taken at
    /// once where the pool has room: a waiting acquisition spends the task's cooperative budget,
    /// once per element of the batch.
    pub(crate) async fn weight(&self) -> OwnedSemaphorePermit {
        // Bound: retry after each full-output pause until pool weight is acquired.
        loop {
            if let Some(work) = self.take_pool().await {
                return work;
            }
            self.ready().await;
        }
    }

    /// The permits a call of `callback` holds while it runs. Methods that admit their own
    /// work and unsubscriptions take none here. Queueing an unsubscription behind the work it
    /// cancels would prevent release.
    /// A waiting callback holds a connection slot, except a subscription waiting on the root. A
    /// `Sync` callback answered immediately holds pool weight only (`admit_now`), as a batch's
    /// point read does (`weight`); a single point read answered in place uses neither
    /// (`Calls::point`).
    pub(crate) async fn admit(
        &self,
        callback: &MethodCallback,
        admission: Admission,
    ) -> Option<Permits> {
        if matches!(admission, Admission::Method)
            || matches!(callback, MethodCallback::Unsubscription(_))
        {
            self.ready().await;
            return None;
        }
        Some(self.acquire().await)
    }

    /// `admit` without waiting, for a call answered where it arrived: the pool weight it holds
    /// while it runs, borrowed from the pool; `None` where admission waits.
    pub(crate) fn admit_now(
        &self,
        callback: &MethodCallback,
        admission: Admission,
    ) -> Immediate<'_> {
        if matches!(admission, Admission::Method)
            || matches!(callback, MethodCallback::Unsubscription(_))
        {
            return Immediate::Exempt;
        }
        if !matches!(callback, MethodCallback::Sync(_)) {
            return Immediate::Deferred;
        }
        match self.pool.try_acquire() {
            Ok(work) => Immediate::Weight(work),
            Err(_) => Immediate::Deferred,
        }
    }

    /// Acquires pool weight unless output is (or becomes) full, dropping out of the FIFO queue
    /// immediately on full output; a gone sender is treated as never full.
    pub(crate) async fn take_pool(&self) -> Option<OwnedSemaphorePermit> {
        if self.live_pause().is_some_and(|paused| *paused.borrow()) {
            return None;
        }
        if let Ok(work) = Arc::clone(&self.pool).try_acquire_owned() {
            return Some(work);
        }
        let work = owned_permit(&self.pool);
        let Some(paused) = self.live_pause() else { return Some(work.await) };
        let mut paused = paused.clone();
        tokio::select! {
            biased;
            Ok(_) = paused.wait_for(|full| *full) => None,
            permit = work => Some(permit),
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

/// Admits the synchronous reads a subscription performs between waiting for events and
/// executing a separately admitted runtime call.
pub(crate) async fn subscription_read<T, F: FnOnce() -> Result<T, RpcError>>(
    extensions: &Extensions,
    read: F,
) -> Result<T, RpcError> {
    let Some(subscription) = extensions.get::<Arc<Subscription>>() else { return read() };
    let _guard = subscription.admit().await;
    read()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use jsonrpsee::RpcModule;
    use jsonrpsee::core::server::Methods;
    use tokio::sync::Semaphore;

    use crate::rpc::concurrency::{self, Admission, Connection, Immediate};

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
    async fn waiting_sync_calls_use_the_connection_slots() {
        let methods = methods();
        let read = methods.method("read").unwrap();
        let pool = Arc::new(Semaphore::new(1));
        let held = Arc::clone(&pool).acquire_owned().await.unwrap();
        let connection = Connection::new(Arc::clone(&pool), 1);
        let mut waiting = Box::pin(connection.admit(read, Admission::Pool));
        assert!(futures::poll!(waiting.as_mut()).is_pending());
        assert_eq!(connection.calls.available_permits(), 0);
        let mut excess = Box::pin(connection.admit(read, Admission::Pool));
        assert!(
            futures::poll!(excess.as_mut()).is_pending(),
            "a waiting Sync call holds a connection slot"
        );
        drop(excess);
        assert_eq!(connection.calls.available_permits(), 0);
        tokio::time::advance(2 * concurrency::TARGET).await;
        assert!(futures::poll!(waiting.as_mut()).is_pending());
        drop(waiting);
        assert_eq!(connection.calls.available_permits(), 1);
        drop(held);
        drop(
            tokio::time::timeout(3 * concurrency::TARGET, connection.admit(read, Admission::Pool))
                .await
                .unwrap()
                .unwrap(),
        );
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
        let Immediate::Weight(sync) = connection.admit_now(read, Admission::Pool) else {
            panic!("an inline Sync call holds pool weight")
        };
        assert_eq!(sync.num_permits(), 1, "pool weight only");
        assert_eq!(pool.available_permits(), 1);
        assert!(matches!(connection.admit_now(unsub, Admission::Pool), Immediate::Exempt));
        assert!(matches!(connection.admit_now(work, Admission::Pool), Immediate::Deferred));
        drop(one);
        let three = shukuzo_test_utils::wait::completed(
            "the third RPC call is admitted",
            connection.admit(work, Admission::Pool),
        )
        .await
        .unwrap();
        drop((two, three, sync));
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
        crate::rpc::replace(&mut module, crate::rpc::answer::self_admitted(replacement, &["work"]))
            .unwrap();
        let self_admitted =
            module.extensions_mut().remove::<crate::rpc::answer::SelfAdmitted>().unwrap().0;
        let admission =
            |name| if self_admitted.contains(name) { Admission::Method } else { Admission::Pool };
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
        assert!(matches!(connection.admit_now(again, admission("again")), Immediate::Exempt));
        assert!(matches!(connection.admit_now(read, admission("read")), Immediate::Deferred));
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
}
