use core::hash::BuildHasher as _;
use core::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::collections::HashMap;
use std::sync::{Arc, Weak};

use futures::future::Either;
use parking_lot::Mutex;
use schnellru::{Limiter, LruMap};
use shukuzo_store::SeedableRandomState;
use sp_core::H256;
use substrate_prometheus_endpoint::prometheus::core::{Collector, Desc};
use substrate_prometheus_endpoint::prometheus::proto::MetricFamily;
use substrate_prometheus_endpoint::{Gauge, PrometheusError, Registry, U64};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tokio::time::Instant;

use crate::rpc::answer::Response;
use crate::rpc::concurrency::{self, Permits, Subscription};

mod pending;
pub(crate) use pending::{PendingKey, PendingPrefix};

pub(crate) const CALL_MEMO_BYTES: usize = 64 << 20;
const QUEUED: u8 = 0;
const STARTED: u8 = 1;
const ABANDONED: u8 = 2;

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

struct Bytes {
    capacity: usize,
    #[expect(
        clippy::disallowed_types,
        reason = "retained answers on any thread release their bytes from the one payload count"
    )]
    payload: Arc<AtomicUsize>,
    table: usize,
}

fn bytes(key: &Key, answer: &bytes::Bytes) -> usize {
    let owner = size_of::<CachedBytes>() + size_of::<usize>();
    size_of::<Key>()
        + key.method.capacity()
        + key.arguments.capacity()
        + answer.len()
        // reason: the key's Arc and the source's shared allocation own at most six words.
        // The table allocation is admitted separately by on_grow.
        + 6 * size_of::<usize>()
        + owner
}

#[clippy::has_significant_drop]
struct Retained {
    #[expect(dead_code, reason = "the charged key stays alive until the last answer is dropped")]
    key: Arc<Key>,
    #[expect(
        clippy::disallowed_types,
        reason = "the count that the limiter's `payload` declares, shared with every retained answer"
    )]
    payload: Arc<AtomicUsize>,
    bytes: usize,
}

impl Drop for Retained {
    fn drop(&mut self) {
        // reason: the payload is a statistic of the cache's size; no other memory is published through it.
        let _ = self.payload.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

struct CachedBytes {
    value: bytes::Bytes,
    #[expect(dead_code, reason = "the last shared answer releases its payload charge on drop")]
    retained: Retained,
}

// plainstyle-allow(banned-trait-impl): `bytes::Bytes::from_owner` takes the cached answer as its owner and requires `AsRef<[u8]>`.
impl AsRef<[u8]> for CachedBytes {
    fn as_ref(&self) -> &[u8] {
        &self.value
    }
}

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

impl Limiter<Arc<Key>, bytes::Bytes> for Bytes {
    type KeyToInsert<'key> = Arc<Key>;
    type LinkType = u32;

    fn is_over_the_limit(&self, _: usize) -> bool {
        // reason: the payload is a statistic of the cache's size; no other memory is published through it.
        self.payload.load(Ordering::Relaxed) > self.capacity.saturating_sub(self.table)
    }

    fn on_insert(
        &mut self,
        _: usize,
        key: Arc<Key>,
        value: bytes::Bytes,
    ) -> Option<(Arc<Key>, bytes::Bytes)> {
        Some((key, value))
    }

    fn on_replace(
        &mut self,
        _: usize,
        old_key: &mut Arc<Key>,
        new_key: Arc<Key>,
        _: &mut bytes::Bytes,
        _: &mut bytes::Bytes,
    ) -> bool {
        *old_key = new_key;
        true
    }

    fn on_removed(&mut self, _: &mut Arc<Key>, _: &mut bytes::Bytes) {}

    fn on_cleared(&mut self) {}

    fn on_grow(&mut self, new_memory_usage: usize) -> bool {
        // reason: schnellru grows with the new table, old table and old-bucket index map
        // alive together; each is bounded by the new allocation reported here.
        let Some(table) = new_memory_usage.checked_mul(3) else { return false };
        // reason: the payload is a statistic of the cache's size; no other memory is published through it.
        if table > self.capacity.saturating_sub(self.payload.load(Ordering::Relaxed)) {
            return false;
        }
        self.table = table;
        true
    }
}

/// Completed answers use one byte LRU; async waiters occupy no blocking thread or permit.
pub(crate) struct Memo {
    entries: Mutex<Entries>,
    pool: Arc<Semaphore>,
    runtime: Arc<Semaphore>,
    pending: pending::Prefix,
    /// The executions the memo ran, which the tests read to prove a kept answer runs nothing.
    counts: crate::Counted,
}

struct Entries {
    answers: LruMap<Arc<Key>, bytes::Bytes, Bytes, SeedableRandomState>,
    running: HashMap<Arc<Key>, watch::Receiver<Publication>, SeedableRandomState>,
}

impl Entries {
    fn kept(&mut self, key: &Key) -> Option<bytes::Bytes> {
        // reason: both tables take the same state, so one precomputed hash finds the answer.
        let hash = self.running.hasher().hash_one(key);
        self.answers.get_by_hash(hash, |stored, _| stored.as_ref() == key).cloned()
    }

    fn retain(&mut self, key: Arc<Key>, answer: bytes::Bytes) -> bytes::Bytes {
        let owned = bytes(&key, &answer);
        let limiter = self.answers.limiter();
        let available = limiter.capacity.saturating_sub(limiter.table);
        if owned > available {
            return answer;
        }
        // reason: the payload is a statistic of the cache's size; no other memory is published through it.
        // Bound: evict one entry per pass until the answer fits or the cache is empty.
        while owned
            > available.saturating_sub(self.answers.limiter().payload.load(Ordering::Relaxed))
        {
            match self.answers.pop_oldest() {
                Some(entry) => drop(entry),
                None => return answer,
            }
        }
        let payload = Arc::clone(&self.answers.limiter().payload);
        // reason: the payload is a statistic of the cache's size; no other memory is published through it.
        let _ = payload.fetch_add(owned, Ordering::Relaxed);
        let retained = Retained { key: Arc::clone(&key), payload, bytes: owned };
        let answer = bytes::Bytes::from_owner(CachedBytes { value: answer, retained });
        let _ = self.answers.insert(key, answer.clone());
        answer
    }
}

#[derive(Clone)]
enum Outcome {
    Pending,
    Abandoned,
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
    active: bool,
}

impl Running {
    fn finish(&mut self, outcome: Outcome) {
        let _ = self.memo.entries.lock().running.remove(&self.key);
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
}

/// Tokio can abort a blocking job only before its closure starts.
#[clippy::has_significant_drop]
struct Queued {
    abort: tokio::task::AbortHandle,
    #[expect(
        clippy::disallowed_types,
        reason = "the caller and the blocking task race to move the phase from queued"
    )]
    phase: Arc<AtomicU8>,
}

impl Drop for Queued {
    fn drop(&mut self) {
        // reason: the winner of the exchange owns the job's start or abort; the failed load needs no other memory.
        if self
            .phase
            .compare_exchange(QUEUED, ABANDONED, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            self.abort.abort();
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

/// The memo's payload bytes, the figure its eviction counts, sampled at each gather without
/// keeping the count between gathers; a dropped memo whose answers are all released reports
/// nothing.
struct Occupancy {
    #[expect(
        clippy::disallowed_types,
        reason = "the registry keeps the collector for the process's life and must not keep the count alive"
    )]
    payload: Weak<AtomicUsize>,
    bytes: Gauge<U64>,
}

pub(crate) fn occupancy(registry: &Registry, memo: &Memo) -> Result<(), PrometheusError> {
    let payload = Arc::downgrade(&memo.entries.lock().answers.limiter().payload);
    registry.register(Box::new(Occupancy {
        payload,
        bytes: Gauge::new(
            "shukuzo_call_memo_bytes",
            "Payload bytes held by the JSON-RPC call memo",
        )?,
    }))
}

impl Collector for Occupancy {
    fn desc(&self) -> Vec<&Desc> {
        self.bytes.desc()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let Some(payload) = self.payload.upgrade() else { return Vec::new() };
        // reason: the payload is a statistic of the cache's size; no other memory is published through it.
        let bytes = payload.load(Ordering::Relaxed);
        self.bytes.set(u64::try_from(bytes).expect("a byte count fits in sixty-four bits"));
        self.bytes.collect()
    }
}

impl Memo {
    pub(crate) fn new(
        capacity: usize,
        pool: Arc<Semaphore>,
        runtime: Arc<Semaphore>,
        hasher: SeedableRandomState,
    ) -> Self {
        #[expect(clippy::disallowed_types, reason = "the count that `Bytes::payload` declares")]
        let payload = Arc::new(AtomicUsize::new(0));
        Self {
            entries: Mutex::new(Entries {
                answers: LruMap::with_hasher(Bytes { capacity, payload, table: 0 }, hasher),
                running: HashMap::with_hasher(hasher),
            }),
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
        let mut entries = self.entries.lock();
        if let Some(answer) = entries.kept(&key) {
            drop(entries);
            return Either::Left(async move {
                verify.await?;
                response.admit(&answer)?;
                Ok(answer)
            });
        }
        let key = Arc::new(key);
        let entry = self.waiting(&mut entries, &key);
        Either::Right(self.answer_waiting(key, entry, response, verify, prepare))
    }

    pub(crate) fn serving(&self) -> &Arc<Semaphore> {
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
            let queued = self.produce(producer, response, &mut prepare).await;
            let retry_refused = match wait(receiver, queued, response).await {
                Ok(Some(answer)) => {
                    if let Some(connection) = response.connection() {
                        connection.ready().await;
                    }
                    return Ok(answer);
                }
                Ok(None) => false,
                // reason: another connection's producer can refuse before starting.
                Err(Failure::Busy) if matches!(response, Output::Subscription(_)) => true,
                Err(error) => return Err(error),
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
        let mut entries = self.entries.lock();
        if let Some(answer) = entries.kept(key) {
            return Entry::Kept(answer);
        }
        self.waiting(&mut entries, key)
    }

    /// Finds or elects a producer while still holding the lock from the cache lookup.
    fn waiting(self: &Arc<Self>, entries: &mut Entries, key: &Arc<Key>) -> Entry {
        if let Some(receiver) = entries.running.get(key) {
            return Entry::Waiting { receiver: receiver.clone(), producer: None };
        }
        let (sender, receiver) =
            watch::channel(Publication { outcome: Outcome::Pending, admission_ended: None });
        let _ = entries.running.insert(Arc::clone(key), receiver.clone());
        let running =
            Running { memo: Arc::clone(self), key: Arc::clone(key), sender, active: true };
        Entry::Waiting { receiver, producer: Some(running) }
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
    ) -> Option<Queued> {
        let mut running = producer?;
        let permits = match response {
            Output::Json(response) | Output::Scale(response) => {
                response.connection().acquire_runtime_unpaused(&self.runtime).await?
            }
            Output::Subscription(subscription) => {
                let since = Instant::now();
                let permits = self.acquire().await;
                subscription.exclude_wait(since.elapsed());
                permits
            }
            Output::Direct => match tokio::time::timeout(concurrency::TARGET, self.acquire()).await
            {
                Ok(permits) => permits,
                Err(_) => {
                    running.finish(Outcome::Answer(Err(Failure::Busy)));
                    return None;
                }
            },
        };
        running.admitted();
        // reason: a kept answer never moves captured state into a blocking task.
        let prepare = prepare.take().expect("a call prepares its execution once");
        let execute = prepare();
        let key = Arc::clone(&running.key);
        #[expect(clippy::disallowed_types, reason = "the phase that `Queued::phase` declares")]
        let phase = Arc::new(AtomicU8::new(QUEUED));
        let entering = Arc::clone(&phase);
        let work = tokio::task::spawn_blocking(move || {
            // reason: the winner of the exchange owns the job's start or abort; the failed load needs no other memory.
            if entering
                .compare_exchange(QUEUED, STARTED, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                return None;
            }
            let _permits_guard = permits;
            Some(execute(&key))
        });
        let queued = Queued { abort: work.abort_handle(), phase: Arc::clone(&phase) };
        drop(tokio::spawn(async move {
            // reason: the abort that cancelled the job was made after the phase became abandoned.
            let outcome = match work.await {
                Ok(Some(executed)) => {
                    if counts_as_execution(&executed) {
                        running.memo.count(crate::probe::Site::Executed, 1);
                    }
                    match executed {
                        Ok(answer) => {
                            let answer = running
                                .memo
                                .entries
                                .lock()
                                .retain(Arc::clone(&running.key), answer);
                            Outcome::Answer(Ok(answer))
                        }
                        Err(error) => Outcome::Answer(Err(Failure::Execution(Arc::from(error)))),
                    }
                }
                Ok(None) => Outcome::Abandoned,
                Err(error)
                    if error.is_cancelled() && phase.load(Ordering::Acquire) == ABANDONED =>
                {
                    Outcome::Abandoned
                }
                Err(error) => Outcome::Answer(Err(Failure::Join(Arc::new(error)))),
            };
            running.finish(outcome);
        }));
        Some(queued)
    }

    async fn acquire(&self) -> (OwnedSemaphorePermit, Permits) {
        let runtime = concurrency::owned_permit(&self.runtime).await;
        let permit = concurrency::owned_permit(&self.pool).await;
        (runtime, Arc::new((None, permit)))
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

/// The answer of the running producer, or `None` when it was abandoned and the call must elect again.
#[expect(
    clippy::disallowed_methods,
    reason = "a waiter raises the producer's panic again at its own call, as the task's join would"
)]
async fn wait(
    mut receiver: watch::Receiver<Publication>,
    queued: Option<Queued>,
    response: Output<'_>,
) -> Result<Option<bytes::Bytes>, Failure> {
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
            Outcome::Abandoned => {
                drop(queued);
                return Ok(None);
            }
            Outcome::Answer(Err(Failure::Join(error))) if error.is_panic() => {
                std::panic::resume_unwind(Box::new(error));
            }
            Outcome::Answer(answer) => {
                drop(queued);
                let answer = answer?;
                response.admit(&answer)?;
                return Ok(Some(answer));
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
    Join(Arc<tokio::task::JoinError>),
}

#[cfg(test)]
pub(crate) mod tests {
    use core::sync::atomic::Ordering;
    use core::time::Duration;
    use std::sync::Arc;

    use futures::FutureExt as _;
    use jsonrpsee::core::server::{MethodResponse, ResponsePayload};
    use jsonrpsee::types::{ErrorObjectOwned, Id};
    use parity_scale_codec::{DecodeAll as _, Encode as _};
    use shukuzo_test_utils::{allocations, wait};
    use sp_core::{H256, U256};
    use substrate_prometheus_endpoint::Registry;
    use tokio::sync::oneshot;

    use crate::rpc::answer::tests::response;
    use crate::rpc::memo::{self, Failure, Key, Memo, Output, serialize_hex};

    const MAX_RESPONSE_BYTES: usize = 1 << 20;

    impl Memo {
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
            let entries = self.entries.lock();
            let bytes = entries.answers.limiter();
            // reason: the count is read by tests after the call returns; no other memory is published through it.
            bytes.payload.load(Ordering::Relaxed) + bytes.table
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
            memo::CALL_MEMO_BYTES,
            Arc::new(tokio::sync::Semaphore::new(1)),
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
            memo::CALL_MEMO_BYTES,
            Arc::new(tokio::sync::Semaphore::new(1)),
            Arc::new(tokio::sync::Semaphore::new(1)),
            shukuzo_store::SeedableRandomState::fixed(),
        ));
        let key = || key("read");
        let held = Arc::clone(memo.serving()).try_acquire_owned().unwrap();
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
    async fn large_scale_memo_hits_preserve_the_cold_answer() {
        for length in [10 << 20, 20 << 20] {
            let response = response(1 << 20, &Id::Number(1));
            let memo = Arc::new(Memo::new(
                memo::CALL_MEMO_BYTES,
                Arc::new(tokio::sync::Semaphore::new(1)),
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
            assert!(memo.resident_bytes() <= memo::CALL_MEMO_BYTES);
        }
    }

    #[tokio::test]
    async fn scale_memo_results_fit_after_decoding_on_a_miss_and_a_hit() {
        let id = Id::Str("a".repeat(MAX_RESPONSE_BYTES - 128).into());
        let response = response(MAX_RESPONSE_BYTES, &id);
        let memo = Arc::new(Memo::new(
            MAX_RESPONSE_BYTES,
            Arc::new(tokio::sync::Semaphore::new(1)),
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
                        memo::CALL_MEMO_BYTES,
                        Arc::new(tokio::sync::Semaphore::new(1)),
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
                        assert!(memo.resident_bytes() <= memo::CALL_MEMO_BYTES);
                    }
                });
        });
    }

    #[test]
    fn memo_residency_follows_borrowers_after_eviction_and_drop() {
        let source = bytes::Bytes::from(vec![7; 3000]);
        let memo = Memo::new(
            8192,
            Arc::new(tokio::sync::Semaphore::new(1)),
            Arc::new(tokio::sync::Semaphore::new(1)),
            shukuzo_store::SeedableRandomState::fixed(),
        );
        let key = |method: &str| {
            Arc::new(Key { block: H256::zero(), method: method.to_owned(), arguments: Vec::new() })
        };
        let expected = source.clone();
        let mut entries = memo.entries.lock();
        let held = entries.retain(key("held"), source);
        let payload = Arc::clone(&entries.answers.limiter().payload);
        let charged = payload.load(Ordering::Relaxed);
        assert!(charged > 3000);
        drop(entries.answers.pop_oldest().unwrap());
        assert_eq!(payload.load(Ordering::Relaxed), charged);
        assert_eq!(held, expected);
        let other = held.clone();
        drop(held);
        assert_eq!(payload.load(Ordering::Relaxed), charged);

        // reason: a borrower keeps the cache's allowance even after its entry is evicted.
        let uncached = entries.retain(key("cannot_fit"), vec![8; 6000].into());
        assert!(entries.answers.is_empty());
        assert_eq!(payload.load(Ordering::Relaxed), charged);
        assert_eq!(&uncached[..], &[8; 6000]);
        drop(uncached);
        drop(other);
        assert_eq!(payload.load(Ordering::Relaxed), 0);

        let held = entries.retain(key("after_release"), vec![9; 6000].into());
        assert_eq!(entries.answers.len(), 1);
        let charged = payload.load(Ordering::Relaxed);
        assert!(charged > 6000);
        drop(entries);
        drop(memo);
        assert_eq!(payload.load(Ordering::Relaxed), charged);
        let other = held.clone();
        drop(held);
        assert_eq!(payload.load(Ordering::Relaxed), charged);
        drop(other);
        assert_eq!(payload.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn oversized_raw_memo_hits_allocate_only_their_refusal() {
        let length = 8 << 20;
        let memo = Arc::new(Memo::new(
            memo::CALL_MEMO_BYTES,
            Arc::new(tokio::sync::Semaphore::new(1)),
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
        serde_json::to_string(&crate::rpc::Answered::Bytes(answer.clone())).unwrap()
    }

    pub(crate) fn memo(bytes: usize) -> Arc<Memo> {
        Arc::new(Memo::new(
            bytes,
            Arc::new(tokio::sync::Semaphore::new(4)),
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
        let pool = Arc::new(tokio::sync::Semaphore::new(1));
        let occupied = wait::completed(
            "the query acquires its pool permit",
            Arc::clone(&pool).acquire_owned(),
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
        assert_eq!(pool.available_permits(), 1);
    }

    /// The memo's gauge reads the payload its eviction counts at each gather: per answer the key's
    /// size and owned bytes, the answer and its shared owner, through
    /// insertion and the eviction of the least recently used answer; a dropped memo whose answers are
    /// all released reports nothing.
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
        // reason: 8192 bytes hold two raw answers, their keys, owners and map.
        let answer = |method: &str| memo::bytes(&key(method), &vec![7; 3000].into()) as u64;
        for method in ["hot", "cold"] {
            let _ = wait::completed(
                "the memoized runtime call returns",
                memo.call(key(method), Output::Direct, |_| Ok(vec![7; 3000].into())),
            )
            .await
            .unwrap();
        }
        assert_eq!(gathered(), answer("hot") + answer("cold"));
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
        assert_eq!(gathered(), answer("hot") + answer("new"));
        drop(memo);
        assert_eq!(registry.gather(), []);
    }

    /// A dropped producer still queued in Tokio's blocking pool is replaced before execution starts.
    #[test]
    fn memo_abandoned_in_blocking_queue_retries_once() {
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
            let pool = Arc::new(tokio::sync::Semaphore::new(1));
            let memo = Arc::new(Memo::new(
                8192,
                Arc::clone(&pool),
                Arc::new(tokio::sync::Semaphore::new(7)),
                shukuzo_store::SeedableRandomState::fixed(),
            ));
            let mut first = Box::pin(memo.call(key("queued"), Output::Direct, |_| {
                panic!("abandoned queued producer executed")
            }));
            assert!(futures::poll!(first.as_mut()).is_pending());
            let mut second = Box::pin(
                memo.call(key("queued"), Output::Direct, |_| Ok(bytes::Bytes::from_static(&[7]))),
            );
            assert!(futures::poll!(second.as_mut()).is_pending());
            drop(first);
            release.send(()).unwrap();
            wait::completed("the occupied blocking worker stops", occupied).await.unwrap();
            assert_eq!(
                rendered(&wait::completed("the second memo caller returns", second).await.unwrap()),
                "\"0x07\""
            );
            assert_eq!(pool.available_permits(), 1);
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
        let pool = Arc::new(tokio::sync::Semaphore::new(2));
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
        assert_eq!(pool.available_permits(), 1);
        release.send(()).unwrap();
        assert_eq!(
            rendered(&wait::completed("the first memo caller returns", first).await.unwrap()),
            rendered(&wait::completed("the second memo caller returns", second).await.unwrap())
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn memo_waiters_apply_their_own_response_allowances() {
        let pool = Arc::new(tokio::sync::Semaphore::new(2));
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
        tokio::time::timeout(Duration::from_secs(3), ready).await.unwrap().unwrap();
        let mut second = Box::pin(memo.call(key("sized"), Output::Json(&large), |_| {
            panic!("a waiter must share the running call")
        }));
        assert!(futures::poll!(second.as_mut()).is_pending());
        release.send(()).unwrap();
        let first = tokio::time::timeout(Duration::from_secs(3), first).await.unwrap().unwrap();
        let Err(failure @ Failure::Exceeded { maximum: _ }) = first else {
            panic!("the small response allowance must refuse its answer")
        };
        assert_eq!(
            ErrorObjectOwned::from(crate::rpc::RpcError::Call(failure)).code(),
            jsonrpsee::types::error::OVERSIZED_RESPONSE_CODE
        );
        let answer = tokio::time::timeout(Duration::from_secs(3), second).await.unwrap().unwrap();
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
}
