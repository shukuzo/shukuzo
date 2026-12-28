use core::hash::BuildHasher as _;
use std::collections::HashMap;
use std::sync::Arc;

use futures::future::Either;
use parking_lot::Mutex;
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_store::SeedableRandomState;
use shukuzo_store::cache::{Lease, PoolKey, Resident, SharedPool};
use sp_core::H256;
use substrate_prometheus_endpoint::prometheus::core::{Collector, Desc};
use substrate_prometheus_endpoint::prometheus::proto::MetricFamily;
use substrate_prometheus_endpoint::{Gauge, PrometheusError, Registry, U64};
use tokio::sync::{Semaphore, watch};
use tokio::time::Instant;

use crate::rpc::answer::Response;
use crate::rpc::concurrency::{self, Pool, Subscription};
use crate::rpc::remote::cache::{self, Leased, ReadCache};

mod pending;
pub(crate) use pending::{PendingKey, PendingPrefix};

/// The most calls whose callers share one execution. Past it a call runs for its own caller.
const RUNNING_KEYS: usize = 1024;

#[derive(PartialEq, Eq, Hash)]
#[expect(
    clippy::field_scoped_visibility_modifiers,
    reason = "the key is built field by field by every call site of the crate, and `pub` fields would reach no further than the type"
)]
pub(crate) struct Key {
    pub(crate) block: H256,
    pub(crate) method: String,
    pub(crate) arguments: Vec<u8>,
}

#[derive(Clone, Copy)]
pub(crate) enum Output<'response> {
    /// In-process SDK calls have no socket or transport response limit.
    Direct,
    Json(&'response Response),
    Scale(&'response Response),
    Subscription(&'response Subscription),
}

impl<'response> Output<'response> {
    pub(crate) fn admit(self, answer: &[u8]) -> Result<(), Failure> {
        // reason: `0x` and two digits a byte, quoted.
        let serialized = answer.len().saturating_mul(2).saturating_add(4);
        match self {
            Self::Json(response) if !response.fits(serialized) => {
                Err(Failure::Exceeded { maximum: response.maximum() })
            }
            // reason: a SCALE adapter determines its JSON size only after decoding.
            Self::Direct | Self::Json(_) | Self::Scale(_) | Self::Subscription(_) => Ok(()),
        }
    }

    const fn connection(self) -> Option<&'response concurrency::Connection> {
        match self {
            Self::Json(response) | Self::Scale(response) => Some(response.connection()),
            Self::Direct | Self::Subscription(_) => None,
        }
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct KeptKey(Arc<Key>);

impl PoolKey for KeptKey {
    type State = ();
}

impl Resident for KeptKey {
    fn bytes(&self) -> usize {
        // reason: the key's Arc owns two counts beside it.
        size_of::<Key>()
            + 2 * size_of::<usize>()
            + self.0.method.capacity()
            + self.0.arguments.capacity()
    }
}

#[derive(Clone)]
struct KeptAnswer(bytes::Bytes);

impl Resident for KeptAnswer {
    fn bytes(&self) -> usize {
        Leased::<Lease>::bytes(self.0.len())
    }

    fn leased(&self) -> usize {
        self.bytes()
    }
}

type Answers = SharedPool<KeptKey, KeptAnswer, SeedableRandomState>;

const SHORT_BYTES: usize = 32;
/// Bytes as `sp_core::Bytes` serializes them: a `0x` hex string.
pub(crate) fn serialize_hex<S: serde::Serializer>(
    bytes: &[u8],
    serializer: S,
) -> Result<S::Ok, S::Error> {
    if bytes.len() > SHORT_BYTES {
        // reason: `collect_str` streams long results into the response buffer.
        return serializer.collect_str(&Hex(bytes));
    }
    let mut buffer = [0; 2 + 2 * SHORT_BYTES];
    let encoded = buffer.get_mut(..2 + 2 * bytes.len()).expect("the buffer holds any short result");
    let (prefix, digits) = encoded.split_first_chunk_mut::<2>().expect("the result includes 0x");
    *prefix = *b"0x";
    hex::encode_to_slice(bytes, digits).map_err(serde::ser::Error::custom)?;
    serializer.serialize_str(core::str::from_utf8(encoded).map_err(serde::ser::Error::custom)?)
}

const CHUNK_BYTES: usize = 2048;

/// Bytes as `sp_core::bytes::serialize` prints them: `0x` and two lowercase digits a byte.
struct Hex<'bytes>(&'bytes [u8]);

impl core::fmt::Display for Hex<'_> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str("0x")?;
        let (chunks, remainder) = self.0.as_chunks::<CHUNK_BYTES>();
        let mut digits = [0; 2 * CHUNK_BYTES];
        for chunk in chunks.iter().map(<[u8; CHUNK_BYTES]>::as_slice).chain([remainder]) {
            let Some(digits) = digits.get_mut(..2 * chunk.len()) else {
                return Err(core::fmt::Error);
            };
            let Ok(()) = hex::encode_to_slice(chunk, digits) else { return Err(core::fmt::Error) };
            let Ok(text) = core::str::from_utf8(digits) else { return Err(core::fmt::Error) };
            f.write_str(text)?;
        }
        Ok(())
    }
}

/// Completed answers use one byte LRU; async waiters occupy no blocking thread or permit.
pub(crate) struct Memo {
    /// One shard, so that eviction follows the use of all answers.
    answers: Arc<Answers>,
    memory: Arc<Budget>,
    /// Locked before `answers`, so that a call finds either the producer or its answer.
    running: Mutex<Producers>,
    pool: Arc<Pool>,
    runtime: Arc<Semaphore>,
    pending: pending::Prefix,
    /// The executions the memo ran, which the tests read to prove a kept answer runs nothing.
    counts: crate::Counted,
}

/// Only the callers of an execution hold its receivers.
type Producers = HashMap<Arc<Key>, watch::Sender<Publication>, SeedableRandomState>;

#[derive(Clone)]
enum Outcome {
    Pending,
    Abandoned,
    /// The elected producer timed out waiting for admission before running.
    Refused,
    Answer(Result<bytes::Bytes, Failure>),
}

struct Publication {
    outcome: Outcome,
    admission_ended: Option<Instant>,
}

/// Removing an unstarted producer lets exactly one waiter elect its replacement.
#[clippy::has_significant_drop]
struct Running {
    memo: Arc<Memo>,
    key: Arc<Key>,
    sender: watch::Sender<Publication>,
    /// Whether other callers can find this execution.
    shared: bool,
    active: bool,
}

impl Running {
    fn finish(&mut self, outcome: Outcome) {
        if self.shared {
            let _ = self.memo.running.lock().remove(&self.key);
        }
        self.active = false;
        self.sender.send_modify(|publication| {
            let _ = publication.admission_ended.get_or_insert_with(Instant::now);
            publication.outcome = outcome;
        });
    }
    fn admitted(&self) {
        // reason: this stamp alone leaves the answer pending, so waiters need no wakeup.
        let _ = self.sender.send_if_modified(|publication| {
            publication.admission_ended = Some(Instant::now());
            false
        });
    }

    /// Waits until no caller is left. None finds the execution afterwards.
    async fn forsaken(&mut self) {
        // Bound: a caller that comes after the last one left begins another wait.
        loop {
            self.sender.closed().await;
            let mut running = self.memo.running.lock();
            if self.sender.receiver_count() == 0 {
                if self.shared {
                    let _ = running.remove(&self.key);
                    self.shared = false;
                }
                return;
            }
        }
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        if self.active {
            self.finish(Outcome::Abandoned);
        }
    }
}

/// A cache's bytes, sampled at each gather. The registry keeps the collector for the process's
/// life, so `sample` must not keep the cache alive; a cache that is gone reports nothing.
struct Occupancy<F> {
    sample: F,
    bytes: Gauge<U64>,
}

pub(crate) fn occupancy(registry: &Registry, memo: &Memo) -> Result<(), PrometheusError> {
    let answers = Arc::downgrade(&memo.answers);
    registry.register(Box::new(Occupancy {
        sample: move || Some(answers.upgrade()?.budget().used()),
        bytes: Gauge::new("shukuzo_call_memo_bytes", "Bytes held by the JSON-RPC call memo")?,
    }))
}

pub(crate) fn read_occupancy(
    registry: &Registry,
    cache: &Arc<ReadCache>,
) -> Result<(), PrometheusError> {
    let cache = Arc::downgrade(cache);
    registry.register(Box::new(Occupancy {
        sample: move || Some(cache.upgrade()?.used_bytes()),
        bytes: Gauge::new(
            "shukuzo_read_cache_bytes",
            "Bytes held by the serving process's cache of store reads",
        )?,
    }))
}

impl<F: Fn() -> Option<u64> + Send + Sync> Collector for Occupancy<F> {
    fn desc(&self) -> Vec<&Desc> {
        self.bytes.desc()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let Some(bytes) = (self.sample)() else { return Vec::new() };
        self.bytes.set(bytes);
        self.bytes.collect()
    }
}

impl Memo {
    /// Keeps answers of at most `capacity` bytes in room that `memory` holds free.
    pub(crate) fn within(
        memory: &Arc<Budget>,
        capacity: usize,
        pool: Arc<Pool>,
        runtime: Arc<Semaphore>,
        hasher: SeedableRandomState,
    ) -> Self {
        let capacity = u64::try_from(capacity).expect("a byte count fits in sixty-four bits");
        Self {
            answers: Arc::new(SharedPool::within(memory, capacity, 1, None, hasher)),
            memory: Arc::clone(memory),
            running: Mutex::new(HashMap::with_hasher(hasher)),
            pool,
            runtime,
            pending: pending::Prefix::default(),
            counts: crate::Counted::default(),
        }
    }

    /// Off-chain runtime execution permits shared by runtime-executing RPC paths.
    pub(crate) fn runtime_slots(&self) -> &Arc<Semaphore> {
        &self.runtime
    }

    pub(crate) async fn pending_prefix(&self, key: &PendingKey) -> Option<PendingPrefix> {
        let changes = self.pending.publication(key)?;
        // Election precedes pool weight. No holder of pool weight waits for election.
        Some(changes.lock_owned().await)
    }

    pub(crate) fn count_pending(&self) {
        self.count(crate::probe::Site::Executed, 1);
    }

    /// Looks up the key before building the asynchronous producer state.
    pub(crate) fn answer<
        Execute: FnOnce(&Key) -> Result<bytes::Bytes, Box<sp_blockchain::Error>> + Send + 'static,
        Prepare: FnOnce() -> Execute + Send,
        Verify: Future<Output = Result<(), Failure>> + Send,
    >(
        self: &Arc<Self>,
        key: Key,
        response: Output<'_>,
        verify: Verify,
        prepare: Prepare,
    ) -> impl Future<Output = Result<bytes::Bytes, Failure>> + Send {
        let mut running = self.running.lock();
        if let Some(answer) = self.kept(&running, &key) {
            drop(running);
            return Either::Left(async move {
                verify.await?;
                response.admit(&answer)?;
                Ok(answer)
            });
        }
        let key = Arc::new(key);
        let entry = self.waiting(&mut running, &key);
        Either::Right(self.answer_waiting(key, entry, response, verify, prepare))
    }

    pub(crate) fn serving(&self) -> &Arc<Pool> {
        &self.pool
    }

    /// Adds `amount` to the count of `site`, which the tests read once the calls that add to it
    /// have answered.
    fn count(&self, site: crate::probe::Site, amount: usize) {
        cfg_select! {
            test => self.counts.count(site, amount),
            _ => {
                let _ = (&self.counts, site, amount);
            }
        }
    }

    async fn answer_waiting<
        Execute: FnOnce(&Key) -> Result<bytes::Bytes, Box<sp_blockchain::Error>> + Send + 'static,
        Prepare: FnOnce() -> Execute + Send,
        Verify: Future<Output = Result<(), Failure>> + Send,
    >(
        self: &Arc<Self>,
        key: Arc<Key>,
        mut entry: Entry,
        response: Output<'_>,
        verify: Verify,
        prepare: Prepare,
    ) -> Result<bytes::Bytes, Failure> {
        let mut prepare = Some(prepare);
        // Bound: one producer per pass until the call gets a result or its future is dropped.
        loop {
            let (receiver, producer) = match entry {
                Entry::Kept(answer) => {
                    verify.await?;
                    response.admit(&answer)?;
                    return Ok(answer);
                }
                Entry::Waiting { receiver, producer } => (receiver, producer),
            };
            self.produce(producer, response, &mut prepare).await;
            let retry_refused = match wait(receiver, response).await? {
                Wait::Answer(answer) => {
                    if let Some(connection) = response.connection() {
                        connection.ready().await;
                    }
                    return Ok(answer);
                }
                Wait::Abandoned => false,
                Wait::Retry => true,
            };
            if retry_refused {
                tokio::task::consume_budget().await;
            }
            if let Some(connection) = response.connection() {
                connection.ready().await;
            }
            entry = self.enter(&key);
        }
    }

    fn enter(self: &Arc<Self>, key: &Arc<Key>) -> Entry {
        let mut running = self.running.lock();
        if let Some(answer) = self.kept(&running, key) {
            return Entry::Kept(answer);
        }
        self.waiting(&mut running, key)
    }

    fn kept(&self, running: &Producers, key: &Key) -> Option<bytes::Bytes> {
        // reason: both tables take the same state, so one precomputed hash finds the answer.
        let hash = running.hasher().hash_one(key);
        let answer = self.answers.lookup_by_hash(0, hash, |stored, _| stored.0.as_ref() == key);
        answer.map(|KeptAnswer(answer)| answer)
    }

    /// Keeps the answer, or charges it alone when the memo lacks the room.
    async fn retain(&self, key: Arc<Key>, answer: bytes::Bytes) -> Result<bytes::Bytes, Failure> {
        let answer = match cache::leased(&self.answers, answer) {
            Ok(answer) => answer,
            Err(answer) => {
                let charge = self.memory.charge_async(Leased::<Charge>::bytes(answer.len())).await;
                return Ok(cache::charged(answer, charge.map_err(|_error| Failure::Busy)?));
            }
        };
        self.answers.replace(0, &KeptKey(key), &KeptAnswer(answer.clone()));
        Ok(answer)
    }

    /// Finds or elects a producer while still holding the lock from the cache lookup.
    fn waiting(self: &Arc<Self>, running: &mut Producers, key: &Arc<Key>) -> Entry {
        if let Some(sender) = running.get(key) {
            return Entry::Waiting { receiver: sender.subscribe(), producer: None };
        }
        let (sender, receiver) =
            watch::channel(Publication { outcome: Outcome::Pending, admission_ended: None });
        let shared = running.len() < RUNNING_KEYS;
        if shared {
            let _ = running.insert(Arc::clone(key), sender.clone());
        }
        let producer =
            Running { memo: Arc::clone(self), key: Arc::clone(key), sender, shared, active: true };
        Entry::Waiting { receiver, producer: Some(producer) }
    }

    /// Starts the call's execution when this call was elected producer.
    async fn produce<
        Execute: FnOnce(&Key) -> Result<bytes::Bytes, Box<sp_blockchain::Error>> + Send + 'static,
        Prepare: FnOnce() -> Execute + Send,
    >(
        &self,
        producer: Option<Running>,
        response: Output<'_>,
        prepare: &mut Option<Prepare>,
    ) {
        let Some(mut running) = producer else { return };
        let place = match response {
            Output::Json(response) | Output::Scale(response) => {
                let connection = response.connection();
                let Some(place) = connection.acquire_runtime_unpaused(&self.runtime).await else {
                    return;
                };
                place
            }
            Output::Subscription(subscription) => {
                let since = Instant::now();
                let place = self.pool.place(&self.runtime).await;
                subscription.exclude_wait(since.elapsed());
                place
            }
            Output::Direct => {
                let place = self.pool.place(&self.runtime);
                let Ok(place) = tokio::time::timeout(concurrency::TARGET, place).await else {
                    return running.finish(Outcome::Refused);
                };
                place
            }
        };
        running.admitted();
        // reason: a kept answer never moves captured state into a blocking task.
        let prepare = prepare.take().expect("a call prepares its execution once");
        let execute = prepare();
        let key = Arc::clone(&running.key);
        drop(tokio::spawn(async move {
            let memo = Arc::clone(&running.memo);
            let retain_key = Arc::clone(&running.key);
            let answer = tokio::select! {
                answer = async {
                    let executed = place.run(move || execute(&key)).await;
                    if let Ok(Some(executed)) = &executed
                        && counts_as_execution(executed)
                    {
                        memo.count(crate::probe::Site::Executed, 1);
                    }
                    match executed {
                        Ok(Some(Ok(answer))) => memo.retain(retain_key, answer).await,
                        Ok(Some(Err(error))) => Err(Failure::Execution(Arc::from(error))),
                        Ok(None) => Err(Failure::Stopped),
                        Err(error) => Err(Failure::Join(Arc::new(error))),
                    }
                } => answer,
                () = running.forsaken() => return,
            };
            running.finish(Outcome::Answer(answer));
        }));
    }
}

enum Entry {
    Kept(bytes::Bytes),
    Waiting { receiver: watch::Receiver<Publication>, producer: Option<Running> },
}

fn counts_as_execution(executed: &Result<bytes::Bytes, Box<sp_blockchain::Error>>) -> bool {
    executed.is_ok()
        || matches!(
            executed.as_ref().err().map(Box::as_ref),
            Some(sp_blockchain::Error::Execution(_))
        )
}

enum Wait {
    Answer(bytes::Bytes),
    Abandoned,
    Retry,
}

/// The answer of the running producer, or whether the call must elect again.
#[expect(
    clippy::disallowed_methods,
    reason = "a waiter raises the producer's panic again at its own call, as the task's join would"
)]
async fn wait(
    mut receiver: watch::Receiver<Publication>,
    response: Output<'_>,
) -> Result<Wait, Failure> {
    let since = matches!(response, Output::Subscription(_)).then(Instant::now);
    // Bound: the producer publishes an answer or abandonment before its sender drops.
    loop {
        let outcome = {
            let publication = receiver.borrow_and_update();
            if !matches!(publication.outcome, Outcome::Pending)
                && let Output::Subscription(subscription) = response
                && let (Some(since), Some(ended)) = (since, publication.admission_ended)
            {
                subscription.exclude_wait(ended.saturating_duration_since(since));
            }
            publication.outcome.clone()
        };
        match outcome {
            Outcome::Pending => {
                // reason: the producer's drop always sends an outcome before closing the sender.
                receiver.changed().await.expect("the producer's drop sends an outcome first");
            }
            Outcome::Abandoned => return Ok(Wait::Abandoned),
            Outcome::Refused => {
                if matches!(response, Output::Subscription(_)) {
                    return Ok(Wait::Retry);
                }
                return Err(Failure::Busy);
            }
            Outcome::Answer(Err(Failure::Join(error))) if error.is_panic() => {
                std::panic::resume_unwind(Box::new(error));
            }
            Outcome::Answer(answer) => {
                let answer = answer?;
                response.admit(&answer)?;
                return Ok(Wait::Answer(answer));
            }
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) enum Failure {
    Execution(Arc<sp_blockchain::Error>),
    Busy,
    /// The answer is longer than the call's response limit `maximum`.
    Exceeded {
        maximum: usize,
    },
    /// The call ran for longer than a block and another waited for its place.
    Stopped,
    Join(Arc<tokio::task::JoinError>),
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::Arc;

    use futures::FutureExt as _;
    use jsonrpsee::core::server::{MethodResponse, ResponsePayload};
    use jsonrpsee::types::{ErrorObjectOwned, Id};
    use parity_scale_codec::{DecodeAll as _, Encode as _};
    use shukuzo_core::memory::Budget;
    use shukuzo_test_utils::{allocations, wait};
    use sp_core::{H256, U256};
    use substrate_prometheus_endpoint::Registry;
    use tokio::sync::oneshot;

    use crate::rpc::answer::tests::response;
    use crate::rpc::memo::{self, Failure, Key, Memo, Output, serialize_hex};

    pub(crate) const CALL_MEMO_BYTES: usize = 64 << 20;
    const MAX_RESPONSE_BYTES: usize = 1 << 20;

    impl Memo {
        pub(crate) fn new(
            capacity: usize,
            pool: Arc<crate::rpc::concurrency::Pool>,
            runtime: Arc<tokio::sync::Semaphore>,
            hasher: shukuzo_store::SeedableRandomState,
        ) -> Self {
            let memory = Arc::new(Budget::try_new(capacity + CALL_MEMO_BYTES).unwrap());
            Self::within(&memory, capacity, pool, runtime, hasher)
        }

        pub(crate) async fn call<
            F: FnOnce(&Key) -> Result<bytes::Bytes, Box<sp_blockchain::Error>> + Send + 'static,
        >(
            self: &Arc<Self>,
            key: Key,
            response: Output<'_>,
            execute: F,
        ) -> Result<bytes::Bytes, Failure> {
            self.answer(key, response, async { Ok(()) }, || execute).await
        }

        pub(crate) fn resident_bytes(&self) -> usize {
            usize::try_from(self.answers.budget().used()).unwrap()
        }

        /// The executions the memo ran so far, on any thread.
        pub(crate) fn executions(&self) -> usize {
            self.counts.counted(crate::probe::Site::Executed)
        }

        /// The memo's counts, which its executions add to from any thread.
        pub(crate) fn counts(&self) -> crate::Counted {
            self.counts.clone()
        }
    }

    #[test]
    fn memo_bytes_match_sdk_hex_across_the_short_answer_boundary() {
        for length in [0, 1, 4, 32, 33, 2049] {
            let bytes: Vec<u8> = (0_u8..=u8::MAX).cycle().take(length).collect();
            let expected = serde_json::to_vec(&sp_core::Bytes(bytes.clone())).unwrap();
            let mut written = Vec::new();
            serialize_hex(&bytes, &mut serde_json::Serializer::new(&mut written)).unwrap();
            assert_eq!(written, expected);
        }
    }

    #[tokio::test]
    async fn memo_publishes_the_worker_panic_to_every_waiter() {
        let memo = Arc::new(Memo::new(
            CALL_MEMO_BYTES,
            Arc::new(crate::rpc::concurrency::Pool::new(1, None)),
            Arc::new(tokio::sync::Semaphore::new(1)),
            shukuzo_store::SeedableRandomState::fixed(),
        ));
        let key = || key("panic");
        // reason: answer selects the producer and registers the other waiter before either polls.
        let producer = memo.answer(key(), Output::Direct, async { Ok(()) }, || {
            |_| panic!("the blocking producer panicked")
        });
        let waiter = memo.answer(key(), Output::Direct, async { Ok(()) }, || {
            |_| panic!("an existing producer was bypassed")
        });
        let (producer, waiter) =
            tokio::time::timeout(shukuzo_test_utils::process::PROGRESS, async {
                tokio::join!(
                    core::panic::AssertUnwindSafe(producer).catch_unwind(),
                    core::panic::AssertUnwindSafe(waiter).catch_unwind()
                )
            })
            .await
            .expect("the producer and the waiter both finish");
        let producer = producer.err().unwrap().downcast::<Arc<tokio::task::JoinError>>().unwrap();
        let waiter = waiter.err().unwrap().downcast::<Arc<tokio::task::JoinError>>().unwrap();
        assert!(producer.is_panic());
        assert!(producer.to_string().contains("the blocking producer panicked"));
        assert!(Arc::ptr_eq(&producer, &waiter));

        let answer = memo
            .call(key(), Output::Direct, |_| Ok(bytes::Bytes::from_static(b"ok")))
            .await
            .unwrap();
        assert_eq!(answer.as_ref(), b"ok");
    }

    /// An in-process call refuses once the pool stays full for `TARGET`; its follower
    /// shares the refusal, and a subscription produces the answer itself once weight is free.
    #[tokio::test(start_paused = true)]
    async fn a_subscription_produces_its_answer_when_the_shared_call_is_refused() {
        let memo = Arc::new(Memo::new(
            CALL_MEMO_BYTES,
            Arc::new(crate::rpc::concurrency::Pool::new(1, None)),
            Arc::new(tokio::sync::Semaphore::new(1)),
            shukuzo_store::SeedableRandomState::fixed(),
        ));
        let key = || key("read");
        let held = Arc::clone(memo.serving().calls()).try_acquire_owned().unwrap();
        let call = response(1 << 20, &Id::Number(1));
        let refused = memo.answer(key(), Output::Direct, async { Ok(()) }, || {
            |_| panic!("a refused call must never execute")
        });
        let produce = async move {
            let refused = refused.await;
            drop(held);
            refused
        };
        let follow = memo.answer(key(), Output::Scale(&call), async { Ok(()) }, || {
            |_| panic!("a call following a refused producer must receive the refusal")
        });
        let subscription =
            crate::rpc::concurrency::Subscription::new(None, Arc::clone(memo.serving()));
        let continue_subscription =
            memo.answer(key(), Output::Subscription(&subscription), async { Ok(()) }, || {
                |_| Ok(bytes::Bytes::from_static(b"ok"))
            });
        let (produce, follow, continued) = tokio::join!(produce, follow, continue_subscription);
        assert!(matches!(produce, Err(Failure::Busy)));
        assert!(matches!(follow, Err(Failure::Busy)));
        let bytes = continued.unwrap();
        assert_eq!(bytes.as_ref(), b"ok");
    }

    #[tokio::test]
    async fn a_subscription_does_not_retry_when_retaining_the_answer_is_refused() {
        let memory = Arc::new(Budget::try_new(1024).unwrap());
        let memo = Arc::new(Memo::within(
            &memory,
            512,
            Arc::new(crate::rpc::concurrency::Pool::new(1, None)),
            Arc::new(tokio::sync::Semaphore::new(1)),
            shukuzo_store::SeedableRandomState::fixed(),
        ));
        let subscription =
            crate::rpc::concurrency::Subscription::new(None, Arc::clone(memo.serving()));
        let outcome = memo
            .call(key("oversized"), Output::Subscription(&subscription), |_| {
                Ok(bytes::Bytes::from(vec![7; 4096]))
            })
            .await;
        assert!(matches!(outcome, Err(Failure::Busy)));
        assert_eq!(memo.executions(), 1);
    }

    #[tokio::test]
    async fn large_scale_memo_hits_preserve_the_cold_answer() {
        for length in [10 << 20, 20 << 20] {
            let response = response(1 << 20, &Id::Number(1));
            let memo = Arc::new(Memo::new(
                CALL_MEMO_BYTES,
                Arc::new(crate::rpc::concurrency::Pool::new(1, None)),
                Arc::new(tokio::sync::Semaphore::new(1)),
                shukuzo_store::SeedableRandomState::fixed(),
            ));
            let key = || key("count");
            let cold = memo
                .call(key(), Output::Scale(&response), move |_| {
                    Ok(vec![vec![7_u8; length]].encode().into())
                })
                .await
                .unwrap();
            let before = response.budget().remaining();
            let (warm, peak) = allocations::peak(|| {
                memo.call(key(), Output::Scale(&response), |_| {
                    panic!("a retained SCALE result executed again")
                })
                .now_or_never()
            });
            let warm = match warm {
                Some(Ok(answer)) => answer,
                Some(Err(error)) => {
                    panic!(
                        "a successful {length}-byte SCALE result became {error:?}; peak {peak:?}; resident {}",
                        memo.resident_bytes()
                    )
                }
                None => panic!("a retained SCALE result waited for execution"),
            };
            assert!(cold == warm, "the retained result changed");
            assert_eq!(cold.as_ptr(), warm.as_ptr());
            assert_eq!(Vec::<Vec<u8>>::decode_all(&mut &warm[..]).unwrap().len(), 1);
            let peak = peak.unwrap();
            assert!(peak <= 4096, "reading {length} bytes allocated {peak} bytes");
            assert_eq!(response.budget().remaining(), before);
            assert!(memo.resident_bytes() <= CALL_MEMO_BYTES);
        }
    }

    #[tokio::test]
    async fn scale_memo_results_fit_after_decoding_on_a_miss_and_a_hit() {
        let id = Id::Str("a".repeat(MAX_RESPONSE_BYTES - 128).into());
        let response = response(MAX_RESPONSE_BYTES, &id);
        let memo = Arc::new(Memo::new(
            MAX_RESPONSE_BYTES,
            Arc::new(crate::rpc::concurrency::Pool::new(1, None)),
            Arc::new(tokio::sync::Semaphore::new(1)),
            shukuzo_store::SeedableRandomState::fixed(),
        ));
        let key = || Key {
            block: H256::zero(),
            method: "EthereumRuntimeRPCApi_account_basic".to_owned(),
            arguments: Vec::new(),
        };
        let cold = memo
            .call(key(), Output::Scale(&response), |_| {
                Ok((U256::zero(), U256::zero()).encode().into())
            })
            .await
            .unwrap();
        let mut prepared = false;
        let key = key();
        let before = allocations::thread().unwrap();
        let warm = memo
            .answer(key, Output::Scale(&response), async { Ok(()) }, || {
                prepared = true;
                |_: &Key| panic!("a kept SCALE result executed")
            })
            .await
            .unwrap();
        let allocated = allocations::thread().unwrap().since(before);
        assert_eq!(allocated.allocations, 0);
        assert!(!prepared);
        for bytes in [cold, warm] {
            let (balance, nonce) = <(U256, U256)>::decode_all(&mut &bytes[..]).unwrap();
            assert_eq!(nonce, U256::zero());
            let answer = MethodResponse::response(
                id.clone(),
                ResponsePayload::success(balance),
                MAX_RESPONSE_BYTES,
            );
            assert!(answer.is_success());
            assert_eq!(answer.as_result().len(), 1_048_488);
        }
        assert_eq!(memo.executions(), 1);
    }

    #[test]
    fn inserting_raw_memo_answers_allocates_only_their_owners() {
        shukuzo_test_utils::process::alone(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    let memo = Arc::new(Memo::new(
                        CALL_MEMO_BYTES,
                        Arc::new(crate::rpc::concurrency::Pool::new(1, None)),
                        Arc::new(tokio::sync::Semaphore::new(1)),
                        shukuzo_store::SeedableRandomState::fixed(),
                    ));
                    let _ = memo
                        .call(key("warm"), Output::Direct, |_| Ok(vec![7].into()))
                        .await
                        .unwrap();
                    for (method, length) in [("ten", 10 << 20), ("twenty", 20 << 20)] {
                        let source = bytes::Bytes::from(vec![7; length]);
                        let inserted = source.clone();
                        let before = allocations::process().unwrap();
                        let answer = memo
                            .call(key(method), Output::Direct, move |_| Ok(inserted))
                            .await
                            .unwrap();
                        let allocated = allocations::process().unwrap().since(before).bytes;
                        assert!(
                            allocated <= 16 * 1024,
                            "inserting {length} raw bytes allocated {allocated} bytes"
                        );
                        assert_eq!(answer, source);
                        assert_eq!(answer.as_ptr(), source.as_ptr());
                        assert!(memo.resident_bytes() >= length);
                        assert!(memo.resident_bytes() <= CALL_MEMO_BYTES);
                    }
                });
        });
    }

    #[test]
    fn memo_residency_follows_borrowers_after_eviction_and_drop() {
        let memory = Arc::new(Budget::try_new(8192).unwrap());
        let pool = Arc::new(crate::rpc::concurrency::Pool::new(1, None));
        let runtime = Arc::new(tokio::sync::Semaphore::new(1));
        let hasher = shukuzo_store::SeedableRandomState::fixed();
        let memo = Memo::within(&memory, 8192, pool, runtime, hasher);
        let used = || memory.limit() - memory.remaining();
        let retain = |method, length| {
            let answer = memo.retain(Arc::new(key(method)), vec![7; length].into());
            answer.now_or_never().expect("the budget has no grower to wait for")
        };
        let kept = |method| memo.kept(&memo.running.lock(), &key(method)).is_some();

        let held = retain("held", 3000).unwrap();
        // reason: a borrower keeps the cache's allowance even after its entry is evicted.
        assert!(matches!(retain("cannot_fit", 6000), Err(Failure::Busy)));
        assert!(!kept("held") && !kept("cannot_fit"));
        let evicted = used();
        assert!((3000..6000).contains(&evicted));
        assert!(matches!(retain("cannot_fit", 6000), Err(Failure::Busy)));
        assert_eq!(used(), evicted, "a refused answer takes no room");
        let other = held.clone();
        drop(held);
        assert_eq!(used(), evicted);
        drop(other);
        assert!(used() < 1000);

        let held = retain("after_release", 6000).unwrap();
        assert!(kept("after_release"));
        drop(memo);
        assert!(used() > 6000);
        drop(held);
        assert_eq!(used(), 0);
    }

    #[tokio::test]
    async fn oversized_raw_memo_hits_allocate_only_their_refusal() {
        let length = 8 << 20;
        let memo = Arc::new(Memo::new(
            CALL_MEMO_BYTES,
            Arc::new(crate::rpc::concurrency::Pool::new(1, None)),
            Arc::new(tokio::sync::Semaphore::new(1)),
            shukuzo_store::SeedableRandomState::fixed(),
        ));
        let key = || key("large");
        let _ =
            memo.call(key(), Output::Direct, move |_| Ok(vec![7; length].into())).await.unwrap();
        let response = response(1024, &Id::Null);
        let before = response.budget().remaining();
        let allocated = allocations::thread().unwrap();
        let answer = memo
            .call(key(), Output::Json(&response), |_| panic!("a retained result executed again"))
            .now_or_never()
            .unwrap();
        let allocated = allocations::thread().unwrap().since(allocated).bytes;
        let Err(failure @ Failure::Exceeded { maximum: _ }) = answer else {
            panic!("an answer beyond the response allowance must be refused")
        };
        assert_eq!(
            ErrorObjectOwned::from(crate::rpc::RpcError::Call(failure)).code(),
            jsonrpsee::types::error::OVERSIZED_RESPONSE_CODE
        );
        assert!(allocated <= 1024, "refusal allocated {allocated} bytes");
        assert_eq!(response.budget().remaining(), before);
    }

    /// The JSON a runtime call's answer writes to its response.
    pub(crate) fn rendered(answer: &bytes::Bytes) -> String {
        serde_json::to_string(&crate::rpc::Hex(answer.clone())).unwrap()
    }

    pub(crate) fn memo(bytes: usize) -> Arc<Memo> {
        Arc::new(Memo::new(
            bytes,
            Arc::new(crate::rpc::concurrency::Pool::new(4, None)),
            Arc::new(tokio::sync::Semaphore::new(7)),
            shukuzo_store::SeedableRandomState::fixed(),
        ))
    }

    fn key(method: &str) -> Key {
        Key { block: H256::zero(), method: method.to_owned(), arguments: Vec::new() }
    }

    /// Oversize answers execute successfully, while kept key, answer and map bytes stay bounded.
    #[tokio::test]
    async fn runtime_call_memo_is_bounded() {
        let memo = memo(8192);
        for method in ["one", "two", "three"] {
            let _ = wait::completed(
                "the memoized runtime call returns",
                memo.call(key(method), Output::Direct, |_| Ok(vec![3; 1500].into())),
            )
            .await
            .unwrap();
            assert!(memo.resident_bytes() <= 8192);
        }
        for _ in 0..2 {
            let _ = wait::completed(
                "the memoized runtime call returns",
                memo.call(key("oversize"), Output::Direct, |_| Ok(vec![3; 8192].into())),
            )
            .await
            .unwrap();
            assert!(memo.resident_bytes() <= 8192);
        }
    }

    /// Dropping a producer queued before work lets one waiter take over with no leaked permit.
    #[tokio::test]
    async fn memo_abandoned_before_start_retries_once() {
        let pool = Arc::new(crate::rpc::concurrency::Pool::new(1, None));
        let occupied = wait::completed(
            "the query acquires its pool permit",
            Arc::clone(pool.calls()).acquire_owned(),
        )
        .await
        .unwrap();
        let memo = Arc::new(Memo::new(
            8192,
            Arc::clone(&pool),
            Arc::new(tokio::sync::Semaphore::new(7)),
            shukuzo_store::SeedableRandomState::fixed(),
        ));
        let mut first =
            Box::pin(memo.call(key("call"), Output::Direct, |_| panic!("abandoned work started")));
        assert!(futures::poll!(first.as_mut()).is_pending());
        let mut second = Box::pin(
            memo.call(key("call"), Output::Direct, |_| Ok(bytes::Bytes::from_static(&[1]))),
        );
        assert!(futures::poll!(second.as_mut()).is_pending());
        drop(first);
        drop(occupied);
        assert_eq!(
            rendered(&wait::completed("the second memo caller returns", second).await.unwrap()),
            "\"0x01\""
        );
        assert_eq!(pool.calls().available_permits(), 1);
    }

    /// The memo's gauge reads what its eviction counts at each gather, through insertion and the
    /// eviction of the least recently used answer; a dropped memo reports nothing.
    #[tokio::test]
    async fn memo_occupancy_follows_insertion_and_eviction() {
        let registry = Registry::new();
        let memo = memo(8192);
        memo::occupancy(&registry, &memo).unwrap();
        let gathered = || {
            let families = registry.gather();
            let [family] = families.as_slice() else { panic!("one memo gauge") };
            assert_eq!(family.get_name(), "shukuzo_call_memo_bytes");
            let [sample] = family.get_metric() else { panic!("one memo sample") };
            assert_eq!(sample.get_label(), &[]);
            sample.get_gauge().get_value() as u64
        };
        assert_eq!(gathered(), 0);
        for method in ["hot", "cold"] {
            let _ = wait::completed(
                "the memoized runtime call returns",
                memo.call(key(method), Output::Direct, |_| Ok(vec![7; 3000].into())),
            )
            .await
            .unwrap();
        }
        // reason: 8192 bytes hold two raw answers, their keys, owners and map.
        let both = gathered();
        assert!((6000..=8192).contains(&both));
        let _ = wait::completed(
            "the memoized runtime call returns",
            memo.call(key("hot"), Output::Direct, |_| panic!("hot answer missed")),
        )
        .await
        .unwrap();
        let _ = wait::completed(
            "the memoized runtime call returns",
            memo.call(key("new"), Output::Direct, |_| Ok(vec![7; 3000].into())),
        )
        .await
        .unwrap();
        assert_eq!(gathered(), both - 1, "the shorter key replaced the longer");
        drop(memo);
        assert_eq!(registry.gather(), []);
    }

    /// A call still queued in Tokio's blocking pool runs for the caller that is left.
    #[test]
    fn a_queued_memo_call_outlives_its_first_caller() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let (started, ready) = oneshot::channel();
            let (release, held) = std::sync::mpsc::sync_channel(1);
            let occupied = tokio::task::spawn_blocking(move || {
                started.send(()).unwrap();
                wait::receive("the runtime call is released", &held).unwrap();
            });
            wait::completed("the runtime call starts", ready).await.unwrap();
            let pool = Arc::new(crate::rpc::concurrency::Pool::new(1, None));
            let memo = Arc::new(Memo::new(
                8192,
                Arc::clone(&pool),
                Arc::new(tokio::sync::Semaphore::new(7)),
                shukuzo_store::SeedableRandomState::fixed(),
            ));
            let mut first = Box::pin(
                memo.call(key("queued"), Output::Direct, |_| Ok(bytes::Bytes::from_static(&[7]))),
            );
            assert!(futures::poll!(first.as_mut()).is_pending());
            let mut second = Box::pin(
                memo.call(key("queued"), Output::Direct, |_| panic!("queued work ran twice")),
            );
            assert!(futures::poll!(second.as_mut()).is_pending());
            drop(first);
            release.send(()).unwrap();
            wait::completed("the occupied blocking worker stops", occupied).await.unwrap();
            assert_eq!(
                rendered(&wait::completed("the second memo caller returns", second).await.unwrap()),
                "\"0x07\""
            );
            assert_eq!(pool.calls().available_permits(), 1);
        });
    }

    /// Cancelling the original caller after execution starts preserves its answer for current waiters.
    #[tokio::test]
    async fn memo_started_work_survives_caller_drop() {
        let memo = memo(8192);
        let (started, ready) = oneshot::channel();
        let (release, held) = std::sync::mpsc::sync_channel(1);
        let first = {
            let memo = Arc::clone(&memo);
            tokio::spawn(async move {
                wait::completed(
                    "the memoized runtime call returns",
                    memo.call(key("detached"), Output::Direct, move |_| {
                        started.send(()).unwrap();
                        wait::receive("the runtime call is released", &held).unwrap();
                        Ok(bytes::Bytes::from_static(&[8]))
                    }),
                )
                .await
            })
        };
        wait::completed("the runtime call starts", ready).await.unwrap();
        let mut second = Box::pin(
            memo.call(key("detached"), Output::Direct, |_| panic!("started work executed twice")),
        );
        assert!(futures::poll!(second.as_mut()).is_pending());
        first.abort();
        assert!(
            wait::completed("the first memo caller returns", first)
                .await
                .unwrap_err()
                .is_cancelled()
        );
        release.send(()).unwrap();
        assert_eq!(
            rendered(&wait::completed("the second memo caller returns", second).await.unwrap()),
            "\"0x08\""
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_memo_call_ends_with_its_last_caller() {
        let pool = Arc::new(crate::rpc::concurrency::Pool::new(1, None));
        let runtime = Arc::new(tokio::sync::Semaphore::new(1));
        let hasher = shukuzo_store::SeedableRandomState::fixed();
        let memo = Arc::new(Memo::new(8192, Arc::clone(&pool), runtime, hasher));
        let spin = crate::rpc::concurrency::tests::spinning();
        let mut callers = [(); 2].map(|()| {
            let spin = spin.clone();
            Box::pin(memo.call(key("spin"), Output::Direct, move |_| {
                spin();
                Ok(bytes::Bytes::new())
            }))
        });
        for caller in &mut callers {
            assert!(futures::poll!(caller.as_mut()).is_pending());
        }
        pool.begun(1).await;
        for caller in callers {
            assert_eq!(pool.calls().available_permits(), 0);
            drop(caller);
        }
        drop(wait::completed("the call gives its place back", pool.acquire()).await);
        let again = memo.call(key("spin"), Output::Direct, |_| Ok(bytes::Bytes::from_static(&[1])));
        assert_eq!(wait::completed("a later call runs anew", again).await.unwrap().as_ref(), [1]);
    }

    #[tokio::test]
    async fn memo_join_failure_is_an_outer_error() {
        let task = tokio::spawn(core::future::pending::<()>());
        task.abort();
        let joined = wait::completed("the memo task ends", task).await.unwrap_err();
        assert_eq!(
            ErrorObjectOwned::from(crate::rpc::RpcError::Call(Failure::Join(Arc::new(joined))))
                .code(),
            -32603
        );
    }

    #[tokio::test]
    async fn memo_waiters_do_not_take_permits() {
        let pool = Arc::new(crate::rpc::concurrency::Pool::new(2, None));
        let memo = Arc::new(Memo::new(
            64 << 20,
            Arc::clone(&pool),
            Arc::new(tokio::sync::Semaphore::new(7)),
            shukuzo_store::SeedableRandomState::fixed(),
        ));
        let producer = crate::rpc::concurrency::Connection::new(Arc::clone(&pool), 1);
        let waiter = crate::rpc::concurrency::Connection::new(Arc::clone(&pool), 1);
        let producer = crate::rpc::answer::Response::new(1 << 20, &Id::Null, producer).unwrap();
        let response =
            crate::rpc::answer::Response::new(1 << 20, &Id::Null, waiter.clone()).unwrap();
        let (started, ready) = oneshot::channel();
        let (release, blocked) = std::sync::mpsc::sync_channel(1);
        let first = {
            let memo = Arc::clone(&memo);
            tokio::spawn(async move {
                wait::completed(
                    "the memoized runtime call returns",
                    memo.call(key("wait"), Output::Json(&producer), move |_| {
                        started.send(()).unwrap();
                        wait::receive("the memo caller is released", &blocked).unwrap();
                        Ok(bytes::Bytes::from_static(&[1]))
                    }),
                )
                .await
                .unwrap()
            })
        };
        wait::completed("the runtime call starts", ready).await.unwrap();
        let mut second = Box::pin(
            memo.call(key("wait"), Output::Json(&response), |_| panic!("waiter executed")),
        );
        assert!(futures::poll!(second.as_mut()).is_pending());
        assert_eq!(waiter.calls().available_permits(), 1);
        assert_eq!(pool.calls().available_permits(), 1);
        release.send(()).unwrap();
        assert_eq!(
            rendered(&wait::completed("the first memo caller returns", first).await.unwrap()),
            rendered(&wait::completed("the second memo caller returns", second).await.unwrap())
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn memo_waiters_apply_their_own_response_allowances() {
        let pool = Arc::new(crate::rpc::concurrency::Pool::new(2, None));
        let memo = Arc::new(Memo::new(
            1 << 20,
            Arc::clone(&pool),
            Arc::new(tokio::sync::Semaphore::new(7)),
            shukuzo_store::SeedableRandomState::fixed(),
        ));
        let response = |maximum| {
            crate::rpc::answer::Response::new(
                maximum,
                &Id::Number(1),
                crate::rpc::concurrency::Connection::new(Arc::clone(&pool), 1),
            )
            .unwrap()
        };
        let small = response(1024);
        let large = response(16 << 10);
        let (started, ready) = oneshot::channel();
        let (release, blocked) = std::sync::mpsc::sync_channel(1);
        let first = {
            let memo = Arc::clone(&memo);
            let small = small.clone();
            tokio::spawn(async move {
                memo.call(key("sized"), Output::Json(&small), move |_| {
                    started.send(()).unwrap();
                    blocked.recv().unwrap();
                    Ok(vec![7; 4096].into())
                })
                .await
            })
        };
        wait::completed("the sized runtime call starts", ready).await.unwrap();
        let mut second = Box::pin(memo.call(key("sized"), Output::Json(&large), |_| {
            panic!("a waiter must share the running call")
        }));
        assert!(futures::poll!(second.as_mut()).is_pending());
        release.send(()).unwrap();
        let first = wait::completed("the small memo caller returns", first).await.unwrap();
        let Err(failure @ Failure::Exceeded { maximum: _ }) = first else {
            panic!("the small response allowance must refuse its answer")
        };
        assert_eq!(
            ErrorObjectOwned::from(crate::rpc::RpcError::Call(failure)).code(),
            jsonrpsee::types::error::OVERSIZED_RESPONSE_CODE
        );
        let answer = wait::completed("the large memo caller returns", second).await.unwrap();
        assert_eq!(
            rendered(&answer),
            serde_json::to_string(&sp_core::Bytes(vec![7; 4096])).unwrap()
        );
        let refused = memo
            .call(key("sized"), Output::Json(&small), |_| {
                panic!("a refused hit must remain cached")
            })
            .await;
        assert!(matches!(refused, Err(Failure::Exceeded { maximum: _ })));
        let hit = memo
            .call(key("sized"), Output::Json(&large), |_| {
                panic!("an affordable hit must remain cached")
            })
            .await
            .unwrap();
        assert_eq!(rendered(&hit), rendered(&answer));
        assert_eq!(memo.executions(), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn abandoning_callers_during_retain_drops_the_running_entry() {
        let pool = Arc::new(crate::rpc::concurrency::Pool::new(2, None));
        let budget = Arc::new(
            Budget::with_account(
                64 << 10,
                |bytes| {
                    if bytes == 0 {
                        Ok(())
                    } else {
                        Err(shukuzo_core::memory::MemoryError::Exhausted)
                    }
                },
                |_| {},
            )
            .unwrap()
            .with_grower(),
        );
        let memo = Arc::new(Memo::within(
            &budget,
            0,
            Arc::clone(&pool),
            Arc::new(tokio::sync::Semaphore::new(2)),
            shukuzo_store::SeedableRandomState::fixed(),
        ));
        let (started, ready) = oneshot::channel();
        let (release, blocked) = std::sync::mpsc::sync_channel(1);
        let mut caller = Box::pin(memo.call(key("retain"), Output::Direct, move |_| {
            started.send(()).unwrap();
            blocked.recv().unwrap();
            Ok(vec![9; 4096].into())
        }));
        assert!(futures::poll!(caller.as_mut()).is_pending());
        wait::completed("the call starts", ready).await.unwrap();
        release.send(()).unwrap();
        wait::completed("the call finishes execution and enters retain", async {
            while memo.executions() == 0 {
                tokio::time::sleep(core::time::Duration::from_millis(5)).await;
            }
        })
        .await;
        assert!(futures::poll!(caller.as_mut()).is_pending(), "retain waits on budget grower");
        drop(caller);
        wait::completed("the abandoned retain removes its running entry", async {
            while !memo.running.lock().is_empty() {
                tokio::time::sleep(core::time::Duration::from_millis(5)).await;
            }
        })
        .await;
    }
}
