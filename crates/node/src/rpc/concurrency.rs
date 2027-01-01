use core::time::Duration;
use std::sync::Arc;

use jsonrpsee::Extensions;
use jsonrpsee::core::server::MethodCallback;
use parking_lot::Mutex;
use shukuzo_wasm_memory::Stop;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, watch};
use tokio::task::{AbortHandle, JoinError};
use tokio::time::Instant;

use crate::rpc::RpcError;
use crate::rpc::memo::Failure;

pub(crate) const TARGET: Duration = Duration::from_secs(1);

/// How long a waiter gives a recently stopped call to unwind and release its place before stopping
/// another due call.
const GRACE: Duration = Duration::from_millis(200);

/// An owned permit of `semaphore`, waited for; no path closes an RPC semaphore.
pub(crate) async fn owned_permit(semaphore: &Arc<Semaphore>) -> OwnedSemaphorePermit {
    Arc::clone(semaphore).acquire_owned().await.expect("no path closes an RPC semaphore")
}
pub(crate) type Permits = Arc<(Option<OwnedSemaphorePermit>, OwnedSemaphorePermit)>;

struct Placed {
    stop: Arc<Stop>,
    stopped_at: Option<Instant>,
}

enum Action {
    Stop { stop: Arc<Stop>, until: Instant },
    Wait(Instant),
}

/// The places that all calls share.
pub struct Pool {
    calls: Arc<Semaphore>,
    /// The time that the chain gives a block, if it gives one. A call that runs for longer keeps
    /// its place only as long as nobody waits.
    block: Option<Duration>,
    /// The calls that hold a [`Place`].
    placed: Mutex<Vec<Placed>>,
    /// Notified whenever a [`Place`] drops after releasing its permits.
    freed: Notify,
}

impl Pool {
    #[must_use]
    pub fn new(places: usize, block: Option<Duration>) -> Self {
        Self {
            calls: Arc::new(Semaphore::new(places)),
            block,
            placed: Mutex::default(),
            freed: Notify::new(),
        }
    }

    pub fn calls(&self) -> &Arc<Semaphore> {
        &self.calls
    }

    pub(crate) async fn acquire(&self) -> OwnedSemaphorePermit {
        self.wait(&self.calls).await
    }

    /// A place for a call that executes the runtime. A call that waits for a slot of `runtime` holds
    /// no place of the pool.
    pub(crate) async fn place(self: &Arc<Self>, runtime: &Arc<Semaphore>) -> Place {
        let permits = vec![self.wait(runtime).await, self.acquire().await];
        let stop = Arc::new(Stop::of_calls());
        self.placed.lock().push(Placed { stop: Arc::clone(&stop), stopped_at: None });
        Place { permits, stop, pool: Arc::clone(self) }
    }

    /// A permit of `places`, which every [`Place`] holds one of.
    async fn wait(&self, places: &Arc<Semaphore>) -> OwnedSemaphorePermit {
        let waiting = owned_permit(places);
        tokio::pin!(waiting);
        tokio::select! {
            biased;
            permit = &mut waiting => permit,
            never = self.end_longest() => match never {},
        }
    }

    /// Ends the call that runs longest once it has run for longer than a block, repeating until the
    /// caller acquires a permit.
    async fn end_longest(&self) -> core::convert::Infallible {
        let Some(block) = self.block else { core::future::pending().await };
        // Bound: cancelled by `wait` once the caller acquires a permit.
        loop {
            let freed = self.freed.notified();
            tokio::pin!(freed);
            let _ = freed.as_mut().enable();
            let until = match self.next_action(block) {
                Action::Stop { stop, until } => {
                    stop.stop();
                    until
                }
                Action::Wait(until) => until,
            };
            tokio::select! {
                () = freed => tokio::task::yield_now().await,
                () = tokio::time::sleep_until(until) => {}
            }
        }
    }

    /// Selects the longest due call to stop outside the lock, or returns when to re-check.
    fn next_action(&self, block: Duration) -> Action {
        let now = Instant::now();
        let mut placed = self.placed.lock();
        let mut grace: Option<Instant> = None;
        let mut longest: Option<(std::time::Instant, usize)> = None;
        for (index, entry) in placed.iter_mut().enumerate() {
            if entry.stopped_at.is_some() || entry.stop.is_stopped() {
                let end = *entry.stopped_at.get_or_insert(now) + GRACE;
                if end > now {
                    grace = Some(grace.map(|earliest| earliest.min(end)).unwrap_or(end));
                }
                continue;
            }
            if let Some(began) = entry.stop.began()
                && longest.is_none_or(|(earliest, _)| began < earliest)
            {
                longest = Some((began, index));
            }
        }
        let Some((began, index)) = longest else { return Action::Wait(now + block) };
        let due = Instant::from_std(began) + block;
        if due > now {
            return Action::Wait(due);
        }
        if let Some(until) = grace {
            return Action::Wait(until);
        }
        let entry = placed.get_mut(index).expect("selected index lies within placed");
        entry.stopped_at = Some(now);
        Action::Stop { stop: Arc::clone(&entry.stop), until: now + GRACE }
    }
}

/// The place of one call that executes the runtime, until the call ends.
#[clippy::has_significant_drop]
pub(crate) struct Place {
    permits: Vec<OwnedSemaphorePermit>,
    stop: Arc<Stop>,
    pool: Arc<Pool>,
}

impl Drop for Place {
    fn drop(&mut self) {
        // Release permits in reverse acquisition order (`calls` before `runtime`) before leaving
        // `placed`, so a waiter woken by `runtime` finds `calls` already free instead of stopping
        // an unrelated running call in the gap between permits.
        // Bound: `permits` holds at most three entries (runtime, pool, and connection slot).
        while self.permits.pop().is_some() {}
        self.pool.placed.lock().retain(|entry| !Arc::ptr_eq(&entry.stop, &self.stop));
        self.pool.freed.notify_waiters();
    }
}

impl Place {
    /// The place of a call that also holds its slot of its connection.
    pub(crate) fn with(mut self, call: OwnedSemaphorePermit) -> Self {
        self.permits.push(call);
        self
    }

    /// Runs `work` on the blocking pool until it is done or the caller drops the future. Returns
    /// `None` where it ran for longer than a block and somebody waited for its place.
    pub(crate) async fn run<T: Send + 'static, W: FnOnce() -> T + Send + 'static>(
        self,
        work: W,
    ) -> Result<Option<T>, JoinError> {
        let caller_stop = Arc::clone(&self.stop);
        let queued = Arc::new(Mutex::new(Some((self, work))));
        let payload = Arc::clone(&queued);
        let task = tokio::task::spawn_blocking(move || {
            let (place, run) = payload.lock().take()?;
            let stop = Arc::clone(&place.stop);
            if stop.is_stopped() {
                return None;
            }
            let result = shukuzo_executor::stopped_by(Arc::clone(&stop), run);
            let stopped = stop.is_stopped();
            drop(place);
            if stopped { None } else { Some(result) }
        });
        let _asked_guard = Asked { abort: task.abort_handle(), stop: caller_stop, queued };
        task.await
    }

    /// [`Self::run`] for a call that nobody shares.
    pub(crate) async fn answer<
        T: Send + 'static,
        W: FnOnce() -> Result<T, RpcError> + Send + 'static,
    >(
        self,
        work: W,
    ) -> Result<T, RpcError> {
        crate::blocking::unwound(self.run(work).await)
            .map_err(RpcError::Task)?
            .unwrap_or(Err(RpcError::Call(Failure::Stopped)))
    }
}

/// Ends the call when whoever asked for it is gone, dropping a queued call's place and payload
/// immediately even if the blocking pool is busy.
#[clippy::has_significant_drop]
struct Asked<W> {
    abort: AbortHandle,
    stop: Arc<Stop>,
    queued: Arc<Mutex<Option<(Place, W)>>>,
}

impl<W> Drop for Asked<W> {
    fn drop(&mut self) {
        self.abort.abort();
        // Drop any unstarted `(Place, W)` after the mutex guard releases.
        {
            let _queued_guard = self.queued.lock().take();
        }
        self.stop.stop();
    }
}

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
    pool: Arc<Pool>,
    paused: Option<watch::Receiver<bool>>,
}

impl Connection {
    pub(crate) fn new(pool: Arc<Pool>, calls: usize) -> Self {
        Self { calls: Arc::new(Semaphore::new(calls)), pool, paused: None }
    }

    pub(crate) fn of(extensions: &Extensions) -> &Self {
        extensions.get().expect("dispatch installs the connection")
    }

    /// Whether the connection's output is full.
    pub(crate) fn is_paused(&self) -> bool {
        self.live_pause().is_some_and(|paused| *paused.borrow())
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
            if let Some(work) = self.unpaused(self.pool.acquire()).await {
                return Arc::new((Some(call), work));
            }
        }
    }

    /// Acquires a connection slot, an off-chain runtime slot, and serving-pool weight in order,
    /// returning `None` on full output so waiting for a runtime slot never holds a pool permit.
    pub(crate) async fn acquire_runtime_unpaused(&self, runtime: &Arc<Semaphore>) -> Option<Place> {
        if self.is_paused() {
            return None;
        }
        let call = self.slot().await;
        Some(self.unpaused(self.pool.place(runtime)).await?.with(call))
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

    /// What `waiting` acquires unless output is (or becomes) full, dropping out of the FIFO queue
    /// immediately on full output; a gone sender is treated as never full.
    pub(crate) async fn unpaused<F: Future>(&self, waiting: F) -> Option<F::Output> {
        let Some(paused) = self.live_pause() else { return Some(waiting.await) };
        let mut paused = paused.clone();
        tokio::select! {
            biased;
            Ok(_) = paused.wait_for(|full| *full) => None,
            acquired = waiting => Some(acquired),
        }
    }

    /// Whether the connection is a session, whose client can be written to at any time.
    pub(crate) const fn is_session(&self) -> bool {
        self.paused.is_some()
    }

    pub(crate) fn with_pause(mut self, paused: Option<watch::Receiver<bool>>) -> Self {
        self.paused = paused;
        self
    }

    pub(crate) fn subscription(self) -> Subscription {
        let pool = Arc::clone(&self.pool);
        Subscription::new(Some(self), pool)
    }

    /// Like `acquire_runtime_unpaused`, retrying after each full-output pause until all permits
    /// are acquired.
    async fn acquire_runtime(&self, runtime: &Arc<Semaphore>) -> Place {
        // Bound: retry after each full-output pause until slot, runtime, and pool permits are acquired.
        loop {
            if let Some(place) = self.acquire_runtime_unpaused(runtime).await {
                return place;
            }
            self.ready().await;
        }
    }

    /// Whether the connection's output watch has closed.
    fn is_closed(&self) -> bool {
        self.paused.as_ref().is_some_and(|paused| paused.has_changed().is_err())
    }

    /// The live output-full watch; a dropped sender means the connection is gone and never full.
    fn live_pause(&self) -> Option<&watch::Receiver<bool>> {
        self.paused.as_ref().filter(|_| !self.is_closed())
    }
}

/// The admission of an accepted subscription, including one without a transport connection.
pub(crate) struct Subscription {
    connection: Option<Connection>,
    pool: Arc<Pool>,
    waiting: Mutex<Duration>,
}

impl Subscription {
    pub(crate) fn new(connection: Option<Connection>, pool: Arc<Pool>) -> Self {
        Self { connection, pool, waiting: Mutex::new(Duration::ZERO) }
    }

    /// Whether the connection of the subscriber is gone.
    pub(crate) fn is_closed(&self) -> bool {
        self.connection.as_ref().is_some_and(Connection::is_closed)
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
            None => Arc::new((None, self.pool.acquire().await)),
        };
        self.exclude_wait(since.elapsed());
        permits
    }
}

/// Admits a pool-exempt async handler that executes the runtime: acquires an off-chain runtime
/// slot before a serving-pool permit so waiting for an executor instance never holds pool weight.
pub(crate) async fn admit_runtime(
    extensions: &Extensions,
    pool: &Arc<Pool>,
    runtime: &Arc<Semaphore>,
) -> Place {
    match extensions.get::<Connection>() {
        Some(connection) => connection.acquire_runtime(runtime).await,
        None => pool.place(runtime).await,
    }
}

/// Admits one boundary call of an active subscription or a pool-exempt RPC call. A call admitted at
/// dispatch holds its permits already.
pub(crate) async fn admit(extensions: &Extensions) -> Option<Permits> {
    if let Some(subscription) = extensions.get::<Arc<Subscription>>() {
        Some(subscription.admit().await)
    } else if extensions.get::<Permits>().is_none()
        && let Some(connection) = extensions.get::<Connection>()
    {
        Some(connection.acquire().await)
    } else {
        None
    }
}

/// Admits and offloads a blocking boundary read onto Tokio's blocking pool.
pub(crate) async fn read<T: Send + 'static, F: FnOnce() -> Result<T, RpcError> + Send + 'static>(
    extensions: &Extensions,
    work: F,
) -> Result<T, RpcError> {
    let permit = admit(extensions).await;
    crate::blocking::run(move || {
        let _permit_guard = permit;
        work()
    })
    .await
    .map_err(RpcError::Task)?
}

#[cfg(test)]
pub(crate) mod tests {
    use core::num::NonZeroU32;
    use core::time::Duration;
    use std::sync::Arc;

    use jsonrpsee::RpcModule;
    use jsonrpsee::core::server::Methods;
    use parking_lot::Mutex;
    use shukuzo_executor::{Executor, Worker};
    use sp_core::offchain::{DbExternalities, OffchainDbExt, StorageKind};
    use sp_state_machine::BasicExternalities;
    use tokio::sync::Semaphore;

    use crate::rpc::concurrency::{self, Admission, Connection, Pool};

    impl Pool {
        /// Waits until the guests of `count` calls run.
        pub(crate) async fn begun(&self, count: usize) {
            let begun =
                || self.placed.lock().iter().filter(|entry| entry.stop.began().is_some()).count();
            shukuzo_test_utils::wait::completed("the guests run", async {
                while begun() != count {
                    tokio::time::sleep(shukuzo_test_utils::process::INTERVAL).await;
                }
            })
            .await;
        }
    }

    /// A runtime call whose guest never returns.
    pub(crate) fn spinning() -> impl FnOnce() + Clone + Send + 'static {
        let wasm = wat::parse_str(
            r#"(module (memory (export "memory") 1)
                (global (export "__heap_base") i32 (i32.const 1024))
                (func (export "spin") (param i32 i32) (result i64)
                    (loop $more (drop (i32.load (i32.const 8))) (br $more)) (i64.const 0)))"#,
        )
        .unwrap();
        let forms = shukuzo_test_utils::directory::scratch();
        let one = NonZeroU32::MIN;
        let compiler = Executor::try_new(8, one, one, Some(forms.path())).unwrap();
        let hash = sp_crypto_hashing::blake2_256(&wasm);
        let form = compiler.worker_form(&hash, move || Ok(Arc::from(wasm.as_slice()))).unwrap();
        let worker = Worker::in_process().unwrap();
        let linked = worker.link(form.wait(None).unwrap()).unwrap();
        let guest = Arc::new((worker, linked));
        move || {
            let (worker, linked) = &*guest;
            let _ =
                worker.call(linked, &mut BasicExternalities::new_empty(), "spin", &[]).unwrap_err();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_call_that_ran_longest_gives_way_after_a_block() {
        let block = Duration::from_millis(50);
        let pool = Arc::new(Pool::new(2, Some(block)));
        let runtime = Arc::new(Semaphore::new(2));
        let spin = spinning();
        let mut calls = Vec::new();
        for count in [1, 2] {
            let place = pool.place(&runtime).await;
            calls.push(tokio::spawn(place.run(spin.clone())));
            pool.begun(count).await;
        }
        tokio::time::sleep(block * 2).await;
        assert!(calls.iter().all(|call| !call.is_finished()), "nobody waits");
        let place =
            shukuzo_test_utils::wait::completed("a place is free", pool.place(&runtime)).await;
        let [first, second] = <[_; 2]>::try_from(calls).unwrap();
        assert!(first.await.unwrap().unwrap().is_none());
        assert!(!second.is_finished());
        second.abort();
        assert!(second.await.unwrap_err().is_cancelled());
        drop(
            shukuzo_test_utils::wait::completed(
                "the place of a dropped call is free",
                pool.acquire(),
            )
            .await,
        );
        assert_eq!(place.run(|| 1).await.unwrap(), Some(1));
    }

    struct WaitGate(Mutex<Option<std::sync::mpsc::Receiver<()>>>);

    impl DbExternalities for WaitGate {
        fn local_storage_set(&mut self, _: StorageKind, _: &[u8], _: &[u8]) {}
        fn local_storage_clear(&mut self, _: StorageKind, _: &[u8]) {}
        fn local_storage_compare_and_set(
            &mut self,
            _: StorageKind,
            _: &[u8],
            _: Option<&[u8]>,
            _: &[u8],
        ) -> bool {
            false
        }
        fn local_storage_get(&mut self, _: StorageKind, _: &[u8]) -> Option<Vec<u8>> {
            if let Some(receiver) = self.0.lock().take() {
                let _ = receiver.recv();
            }
            None
        }
    }

    /// A runtime call that enters Wasm (recording `began`), then waits on `release` before
    /// returning to Wasm memory so tests can simulate a non-yielding or slow-unwinding call.
    fn gated(release: std::sync::mpsc::Receiver<()>) -> impl FnOnce() + Send + 'static {
        let wasm = wat::parse_str(
            r#"(module
                (import "env" "ext_offchain_local_storage_get_version_1" (func $hook (param i32 i64) (result i64)))
                (memory (export "memory") 1)
                (global (export "__heap_base") i32 (i32.const 1024))
                (data (i32.const 0) "gate")
                (func (export "wait") (param i32 i32) (result i64)
                    (drop (call $hook (i32.const 0) (i64.const 0x400000000)))
                    (drop (i32.load (i32.const 8)))
                    (i64.const 0)))"#,
        )
        .unwrap();
        let forms = shukuzo_test_utils::directory::scratch();
        let one = NonZeroU32::MIN;
        let compiler = Executor::try_new(8, one, one, Some(forms.path())).unwrap();
        let hash = sp_crypto_hashing::blake2_256(&wasm);
        let form = compiler.worker_form(&hash, move || Ok(Arc::from(wasm.as_slice()))).unwrap();
        let worker = Worker::in_process().unwrap();
        let linked = worker.link(form.wait(None).unwrap()).unwrap();
        move || {
            let mut ext = BasicExternalities::new_empty();
            ext.register_extension(OffchainDbExt::new(WaitGate(Mutex::new(Some(release)))));
            let _ = worker.call(&linked, &mut ext, "wait", &[]);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn waiter_keeps_policing_after_fifo_handoff_to_another_waiter() {
        let block = Duration::from_millis(60);
        let pool = Arc::new(Pool::new(2, Some(block)));
        let runtime = Arc::new(Semaphore::new(2));
        let spin = spinning();

        let place1 = pool.place(&runtime).await;
        let call1 = tokio::spawn(place1.run(spin.clone()));
        pool.begun(1).await;

        tokio::time::sleep(Duration::from_millis(35)).await;
        let place2 = pool.place(&runtime).await;
        let call2 = tokio::spawn(place2.run(spin.clone()));
        pool.begun(2).await;

        // First waiter enters the semaphore FIFO queue before call1 is due.
        let pool1 = Arc::clone(&pool);
        let runtime1 = Arc::clone(&runtime);
        let spin1 = spin.clone();
        let (started_sender, started_receiver) = tokio::sync::oneshot::channel();
        let mut waiter1 = Box::pin(async move {
            let place = pool1.place(&runtime1).await;
            let _ = started_sender.send(tokio::spawn(place.run(spin1)));
        });
        assert!(futures::poll!(waiter1.as_mut()).is_pending());

        // Advance until call1 is due, then start a second waiter behind waiter1.
        tokio::time::sleep(Duration::from_millis(35)).await;
        let waiter1_task = tokio::spawn(waiter1);
        let waiter2 = tokio::spawn({
            let pool = Arc::clone(&pool);
            let runtime = Arc::clone(&runtime);
            async move { pool.place(&runtime).await }
        });

        // Waiter 1 takes call1's freed slot and starts a third spinning call; waiter 2 must keep
        // policing and acquire a place once call2 becomes due.
        shukuzo_test_utils::wait::completed("waiter 1 acquires", waiter1_task).await.unwrap();
        let call3 = started_receiver.await.unwrap();
        let place_for_waiter2 =
            shukuzo_test_utils::wait::completed("waiter 2 acquires after handoff", waiter2)
                .await
                .unwrap();
        assert!(call1.await.unwrap().unwrap().is_none());
        assert!(call2.await.unwrap().unwrap().is_none());
        call3.abort();
        drop(place_for_waiter2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn waiter_moves_past_a_nonyielding_stopped_call_after_grace() {
        let block = Duration::from_millis(50);
        let pool = Arc::new(Pool::new(2, Some(block)));
        let runtime = Arc::new(Semaphore::new(2));
        let (release, receiver) = std::sync::mpsc::sync_channel(1);

        let place1 = pool.place(&runtime).await;
        let blocked = tokio::spawn(place1.run(gated(receiver)));
        pool.begun(1).await;

        tokio::time::sleep(Duration::from_millis(10)).await;
        let place2 = pool.place(&runtime).await;
        let spinner = tokio::spawn(place2.run(spinning()));
        pool.begun(2).await;

        tokio::time::sleep(block + Duration::from_millis(20)).await;
        let place = shukuzo_test_utils::wait::completed(
            "waiter stops second call after grace expires",
            pool.place(&runtime),
        )
        .await;
        assert!(spinner.await.unwrap().unwrap().is_none());
        assert!(!blocked.is_finished());
        let _ = release.send(());
        let _ = blocked.await;
        drop(place);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn burst_waiters_do_not_cascade_stop_while_first_call_unwinds() {
        let block = Duration::from_millis(50);
        let pool = Arc::new(Pool::new(2, Some(block)));
        let runtime = Arc::new(Semaphore::new(2));
        let (release, receiver) = std::sync::mpsc::sync_channel(1);

        let place1 = pool.place(&runtime).await;
        let first = tokio::spawn(place1.run(gated(receiver)));
        pool.begun(1).await;

        tokio::time::sleep(Duration::from_millis(10)).await;
        let place2 = pool.place(&runtime).await;
        let second = tokio::spawn(place2.run(spinning()));
        pool.begun(2).await;

        tokio::time::sleep(block + Duration::from_millis(20)).await;
        // Launch a burst of waiters while first takes longer than a millisecond to unwind.
        let mut waiters: Vec<_> = (0..4)
            .map(|_| {
                let pool = Arc::clone(&pool);
                tokio::spawn(async move { pool.acquire().await })
            })
            .collect();
        tokio::time::sleep(Duration::from_millis(40)).await;
        // Only the first call may be stopped during its grace window; the second stays running.
        assert!(!second.is_finished(), "second call was cascade-stopped during grace");
        let kept = waiters.remove(0);
        for waiter in waiters {
            waiter.abort();
        }
        let _ = release.send(());
        assert!(first.await.unwrap().unwrap().is_none());
        let permit =
            shukuzo_test_utils::wait::completed("first waiter acquires", kept).await.unwrap();
        assert!(!second.is_finished(), "second call stayed alive once first freed a slot");
        drop(permit);
        second.abort();
        let _ = second.await;
    }

    #[test]
    fn dropping_a_queued_run_aborts_the_blocking_task_and_frees_its_place() {
        let executor = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();
        executor.block_on(async {
            let pool = Arc::new(Pool::new(1, None));
            let runtime = Arc::new(Semaphore::new(1));
            let (entered, started) = tokio::sync::oneshot::channel();
            let (release, gate) = std::sync::mpsc::sync_channel(1);
            // Occupy the single blocking thread so the next spawn_blocking stays queued.
            let occupier = tokio::task::spawn_blocking(move || {
                let _ = entered.send(());
                let _ = gate.recv();
            });
            started.await.unwrap();

            let place = pool.place(&runtime).await;
            let mut queued = Box::pin(place.run(|| 42_u32));
            assert!(futures::poll!(queued.as_mut()).is_pending());
            assert_eq!(pool.calls().available_permits(), 0);
            assert_eq!(runtime.available_permits(), 0);

            drop(queued);
            // The queued task must abort and drop its Place even while the blocking thread is busy.
            shukuzo_test_utils::wait::completed("permits released", async {
                while pool.calls().available_permits() == 0 || runtime.available_permits() == 0 {
                    tokio::time::sleep(shukuzo_test_utils::process::INTERVAL).await;
                }
            })
            .await;
            let _ = release.send(());
            occupier.await.unwrap();
        });
    }

    impl Connection {
        /// The semaphore that bounds the connection's calls.
        pub(crate) fn calls(&self) -> &Arc<Semaphore> {
            &self.calls
        }

        /// The serving pool the connection draws weight from.
        pub(crate) fn pool(&self) -> &Arc<Pool> {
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
        let pool = Arc::new(Pool::new(1, None));
        let held = Arc::clone(pool.calls()).acquire_owned().await.unwrap();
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
        assert!(futures::poll!(first.as_mut()).is_pending());
        assert!(futures::poll!(second.as_mut()).is_pending());
        drop(first);
        assert_eq!(connection.calls.available_permits(), 1);
        let mut replacement = Box::pin(connection.acquire());
        assert!(futures::poll!(replacement.as_mut()).is_pending());
        assert_eq!(connection.calls.available_permits(), 0);
        drop(held);
        assert!(futures::poll!(replacement.as_mut()).is_pending());
        let second = shukuzo_test_utils::wait::completed("second call admitted", second).await;
        assert!(futures::poll!(replacement.as_mut()).is_pending());
        drop(second);
        drop(shukuzo_test_utils::wait::completed("replacement call admitted", replacement).await);
        assert_eq!(connection.calls.available_permits(), 2);
        assert_eq!(pool.calls().available_permits(), 1);
    }

    #[tokio::test]
    async fn sync_calls_never_queue_behind_the_serving_pool() {
        let methods = methods();
        let read = methods.method("read").unwrap();
        let unsub = methods.method("unsub").unwrap();
        let pool = Arc::new(Pool::new(1, None));
        let held = Arc::clone(pool.calls()).acquire_owned().await.unwrap();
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
        assert!(
            shukuzo_test_utils::wait::completed(
                "an unsubscription is admitted while the pool and connection slots are full",
                connection.admit(unsub, Admission::Pool),
            )
            .await
            .is_none()
        );
        drop((slot, held));
        assert_eq!(connection.calls.available_permits(), 1);
        assert_eq!(pool.calls().available_permits(), 1);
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
        let pool = Arc::new(Pool::new(1, None));
        let connection = Connection::new(Arc::clone(&pool), 1);
        let held = shukuzo_test_utils::wait::completed(
            "the available RPC permit is acquired",
            Arc::clone(pool.calls()).acquire_owned(),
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
        let pool = Arc::new(Pool::new(1, None));
        let held = shukuzo_test_utils::wait::completed(
            "the available RPC permit is acquired",
            Arc::clone(pool.calls()).acquire_owned(),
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
        assert_eq!(pool.calls().available_permits(), 1);
    }

    #[tokio::test]
    async fn a_closed_pause_watch_does_not_block_or_spin_acquire() {
        let pool = Arc::new(Pool::new(1, None));
        let (sender, receiver) = tokio::sync::watch::channel(true);
        drop(sender);
        let connection = Connection::new(Arc::clone(&pool), 1).with_pause(Some(receiver));
        let held = Arc::clone(pool.calls()).acquire_owned().await.unwrap();
        let mut waiting = Box::pin(connection.acquire());
        assert!(futures::poll!(waiting.as_mut()).is_pending());
        drop(held);
        let permits =
            shukuzo_test_utils::wait::completed("closed pause watch acquires", waiting).await;
        drop(permits);
        assert_eq!(pool.calls().available_permits(), 1);
    }

    #[tokio::test]
    async fn runtime_slot_waiters_never_hold_serving_pool_permits() {
        let pool = Arc::new(Pool::new(4, None));
        let runtime = Arc::new(Semaphore::new(2));
        let connection = Connection::new(Arc::clone(&pool), 8);
        let first = connection.acquire_runtime(&runtime).await;
        let second = connection.acquire_runtime(&runtime).await;
        assert_eq!(runtime.available_permits(), 0);
        assert_eq!(pool.calls().available_permits(), 2);

        let mut third = Box::pin(connection.acquire_runtime(&runtime));
        let mut fourth = Box::pin(connection.acquire_runtime(&runtime));
        assert!(futures::poll!(third.as_mut()).is_pending());
        assert!(futures::poll!(fourth.as_mut()).is_pending());
        // Waiting runtime calls must not consume the remaining serving-pool permits.
        assert_eq!(pool.calls().available_permits(), 2);
        let other_connection = Connection::new(Arc::clone(&pool), 2);
        let non_runtime_one = other_connection.acquire().await;
        let non_runtime_two = other_connection.acquire().await;
        assert_eq!(pool.calls().available_permits(), 0);

        drop((non_runtime_one, non_runtime_two, first, second));
        let third = shukuzo_test_utils::wait::completed("third runtime call admitted", third).await;
        let fourth =
            shukuzo_test_utils::wait::completed("fourth runtime call admitted", fourth).await;
        drop((third, fourth));
        assert_eq!(runtime.available_permits(), 2);
        assert_eq!(pool.calls().available_permits(), 4);
    }

    #[tokio::test]
    async fn read_admits_pool_exempt_connection_without_double_acquiring_held_permits() {
        let pool = Arc::new(Pool::new(1, None));
        let connection = Connection::new(Arc::clone(&pool), 1);

        // Pool-exempt call: `Connection` without `Permits` must wait for the serving pool.
        let mut exempt = jsonrpsee::Extensions::new();
        let _ = exempt.insert(connection.clone());
        let held = Arc::clone(pool.calls()).acquire_owned().await.unwrap();
        let mut waiting = Box::pin(concurrency::read(&exempt, || Ok(7_u8)));
        assert!(futures::poll!(waiting.as_mut()).is_pending());
        drop(held);
        assert_eq!(
            shukuzo_test_utils::wait::completed("admitted blocking read", waiting).await.unwrap(),
            7
        );
        assert_eq!(pool.calls().available_permits(), 1);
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
