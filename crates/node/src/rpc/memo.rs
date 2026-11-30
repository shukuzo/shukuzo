use crate::rpc::RpcError;
use crate::rpc::answer::Response;
use crate::rpc::concurrency::{Permits, Subscription, TARGET};
use core::future::ready;
use core::hash::BuildHasher as _;
use core::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use futures::future::Either;
use parking_lot::Mutex;
use schnellru::{Limiter, LruMap};
use serde_json::value::RawValue;
use shukuzo_store::SeedableRandomState;
use sp_core::H256;
use std::collections::HashMap;
use std::sync::{Arc, Weak};
use substrate_prometheus_endpoint::prometheus::core::{Collector, Desc};
use substrate_prometheus_endpoint::prometheus::proto::MetricFamily;
use substrate_prometheus_endpoint::{Gauge, PrometheusError, Registry, U64};
use tokio::sync::{Semaphore, watch};
use tokio::time::Instant;

mod pending;
pub(crate) use pending::PendingKey;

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
    Json(&'response Response),
    Scale(&'response Response),
    Subscription(&'response Subscription),
}

impl Output<'_> {
    fn admit(self, serialized: usize) -> Result<(), Failure> {
        match self {
            Self::Json(response) if !response.fits(serialized) => {
                Err(Failure::Exceeded { maximum: response.maximum() })
            }
            // reason: a SCALE adapter determines its JSON size only after decoding.
            Self::Json(_) | Self::Scale(_) | Self::Subscription(_) => Ok(()),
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

fn bytes(key: &Key, answer: &Answer) -> usize {
    let owner = match answer {
        Answer::Rendered(_) => size_of::<Retained>() + 2 * size_of::<usize>(),
        Answer::Bytes(_) => size_of::<CachedBytes>() + size_of::<usize>(),
    };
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
    _key: Arc<Key>,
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
    _retained: Retained,
}

// claim(banned-trait-impl): `bytes::Bytes::from_owner` accepts an owner only through `AsRef<[u8]>`.
impl AsRef<[u8]> for CachedBytes {
    fn as_ref(&self) -> &[u8] {
        &self.value
    }
}

#[derive(Clone)]
pub(crate) struct Rendered {
    value: Arc<RawValue>,
    retained: Option<Arc<Retained>>,
}

impl From<Arc<RawValue>> for Rendered {
    fn from(value: Arc<RawValue>) -> Self {
        Self { value, retained: None }
    }
}

impl Rendered {
    pub(crate) fn get(&self) -> &str {
        self.value.get()
    }
}

impl core::fmt::Debug for Rendered {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        core::fmt::Debug::fmt(&self.value, f)
    }
}

/// A runtime call's answer: its SCALE bytes, written out as the `0x` hex string
/// `sp_core::Bytes` serializes, or the store's per-code answer, already rendered.
#[derive(Debug, Clone)]
pub(crate) enum Answer {
    Rendered(Rendered),
    Bytes(bytes::Bytes),
}

impl Answer {
    /// The bytes the answer keeps.
    fn len(&self) -> usize {
        match self {
            Self::Rendered(rendered) => rendered.get().len(),
            Self::Bytes(bytes) => bytes.len(),
        }
    }

    fn serialized_length(&self) -> usize {
        match self {
            Self::Rendered(rendered) => rendered.get().len(),
            Self::Bytes(bytes) => bytes.len().saturating_mul(2).saturating_add(4),
        }
    }
}

impl serde::Serialize for Answer {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Rendered(rendered) => rendered.value.serialize(serializer),
            Self::Bytes(bytes) => serialize_hex(bytes, serializer),
        }
    }
}

fn serialize_hex<S: serde::Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
    const SHORT_BYTES: usize = 32;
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

impl Limiter<Arc<Key>, Answer> for Bytes {
    type KeyToInsert<'key> = Arc<Key>;
    type LinkType = u32;

    fn is_over_the_limit(&self, _: usize) -> bool {
        // reason: the payload is a statistic of the cache's size; no other memory is published through it.
        self.payload.load(Ordering::Relaxed) > self.capacity.saturating_sub(self.table)
    }

    fn on_insert(&mut self, _: usize, key: Arc<Key>, value: Answer) -> Option<(Arc<Key>, Answer)> {
        Some((key, value))
    }

    fn on_replace(
        &mut self,
        _: usize,
        old_key: &mut Arc<Key>,
        new_key: Arc<Key>,
        _: &mut Answer,
        _: &mut Answer,
    ) -> bool {
        *old_key = new_key;
        true
    }

    fn on_removed(&mut self, _: &mut Arc<Key>, _: &mut Answer) {}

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

/// The length of a count that only the tests read: one counter in a test build, none in
/// production.
const fn test_counters() -> usize {
    cfg_select! {
        test => 1,
        _ => 0,
    }
}

/// Completed answers use one byte LRU; async waiters occupy no blocking thread or permit.
pub(crate) struct Memo {
    entries: Mutex<Entries>,
    pool: Arc<Semaphore>,
    pending: pending::Prefix,
    /// The executions the memo ran, which the tests read to prove a kept answer runs nothing;
    /// none outside them.
    #[expect(
        clippy::disallowed_types,
        reason = "blocking tasks on any thread add to the count that tests read"
    )]
    executions: [Arc<AtomicUsize>; test_counters()],
}

struct Entries {
    answers: LruMap<Arc<Key>, Answer, Bytes, SeedableRandomState>,
    running: HashMap<Arc<Key>, watch::Receiver<Publication>, SeedableRandomState>,
}

impl Entries {
    fn kept(&mut self, key: &Key) -> Option<Answer> {
        // reason: both tables take the same state, so one precomputed hash finds the answer.
        let hash = self.running.hasher().hash_one(key);
        self.answers.get_by_hash(hash, |stored, _| stored.as_ref() == key).cloned()
    }

    fn retain(&mut self, key: Arc<Key>, answer: Answer) -> Answer {
        let owned = bytes(&key, &answer);
        let limiter = self.answers.limiter();
        let available = limiter.capacity.saturating_sub(limiter.table);
        if owned > available {
            return answer;
        }
        // reason: the payload is a statistic of the cache's size; no other memory is published through it.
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
        let retained = Retained { _key: Arc::clone(&key), payload, bytes: owned };
        let answer = match answer {
            Answer::Bytes(value) => {
                Answer::Bytes(bytes::Bytes::from_owner(CachedBytes { value, _retained: retained }))
            }
            Answer::Rendered(mut value) => {
                value.retained = Some(Arc::new(retained));
                Answer::Rendered(value)
            }
        };
        let _ = self.answers.insert(key, answer.clone());
        answer
    }
}

#[derive(Clone)]
enum Outcome {
    Pending,
    Abandoned,
    Answer(Result<Answer, Failure>),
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
/// keeping the memo between gathers.
struct Occupancy {
    #[expect(
        clippy::disallowed_types,
        reason = "the registry keeps the collector for the process's life and must not keep the memo"
    )]
    memo: Weak<Memo>,
    bytes: Gauge<U64>,
}

pub(crate) fn occupancy(registry: &Registry, memo: &Arc<Memo>) -> Result<(), PrometheusError> {
    registry.register(Box::new(Occupancy {
        memo: Arc::downgrade(memo),
        bytes: shukuzo_store::metrics::cache_bytes("call_memo")?,
    }))
}

impl Collector for Occupancy {
    fn desc(&self) -> Vec<&Desc> {
        self.bytes.desc()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let Some(memo) = self.memo.upgrade() else { return Vec::new() };
        // reason: the payload is a statistic of the cache's size; no other memory is published through it.
        let payload = memo.entries.lock().answers.limiter().payload.load(Ordering::Relaxed);
        self.bytes.set(u64::try_from(payload).expect("a byte count fits in sixty-four bits"));
        self.bytes.collect()
    }
}

impl Memo {
    pub(crate) fn new(capacity: usize, pool: Arc<Semaphore>, hasher: SeedableRandomState) -> Self {
        #[expect(clippy::disallowed_types, reason = "the count that `Bytes::payload` declares")]
        let payload = Arc::new(AtomicUsize::new(0));
        Self {
            entries: Mutex::new(Entries {
                answers: LruMap::with_hasher(Bytes { capacity, payload, table: 0 }, hasher),
                running: HashMap::with_hasher(hasher),
            }),
            pool,
            pending: pending::Prefix::default(),
            executions: core::array::from_fn(|_| Arc::default()),
        }
    }

    pub(crate) fn pending_prefix(
        &self,
        key: PendingKey,
        build: impl FnOnce() -> Result<pending::Changes, RpcError>,
    ) -> Result<pending::Changes, RpcError> {
        let Some(changes) = self.pending.publication(key) else { return build() };
        // Overlay clones stay private to each simulation. The lock also elects one constructor.
        let mut changes = changes.lock();
        if let Some(kept) = &*changes {
            return Ok(kept.clone());
        }
        let built = build()?;
        *changes = Some(built.clone());
        Ok(built)
    }

    pub(crate) fn count_pending(&self) {
        for count in &self.executions {
            // reason: this statistic only counts prefix constructions, without publishing other memory.
            let _ = count.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Looks up the key before building the asynchronous producer state.
    pub(crate) fn answer<
        Execute: FnOnce(&Key) -> Result<Answer, Box<sp_blockchain::Error>> + Send + 'static,
    >(
        self: &Arc<Self>,
        key: Key,
        response: Option<Output<'_>>,
        prepare: impl FnOnce() -> Execute + Send,
    ) -> impl Future<Output = Result<Answer, Failure>> + Send {
        let mut entries = self.entries.lock();
        if let Some(answer) = entries.kept(&key) {
            drop(entries);
            return Either::Left(ready(admit(response, &answer).map(|()| answer)));
        }
        let key = Arc::new(key);
        let entry = self.waiting(&mut entries, &key);
        Either::Right(self.answer_waiting(key, entry, response, prepare))
    }

    async fn answer_waiting<
        Execute: FnOnce(&Key) -> Result<Answer, Box<sp_blockchain::Error>> + Send + 'static,
    >(
        self: &Arc<Self>,
        key: Arc<Key>,
        mut entry: Entry,
        response: Option<Output<'_>>,
        prepare: impl FnOnce() -> Execute + Send,
    ) -> Result<Answer, Failure> {
        let mut prepare = Some(prepare);
        loop {
            let (receiver, producer) = match entry {
                Entry::Kept(answer) => {
                    admit(response, &answer)?;
                    return Ok(answer);
                }
                Entry::Waiting { receiver, producer } => (receiver, producer),
            };
            let queued = self.produce(producer, response, &mut prepare).await;
            let retry_refused = match wait(receiver, queued, response).await {
                Ok(Some(answer)) => return Ok(answer),
                Ok(None) => false,
                // reason: another connection's producer can refuse before starting.
                Err(Failure::Busy)
                    if matches!(response, Some(Output::Subscription(_)))
                        && !self.pool.is_closed() =>
                {
                    true
                }
                Err(error) => return Err(error),
            };
            if retry_refused {
                tokio::task::consume_budget().await;
            }
            entry = self.enter(&key);
        }
    }

    pub(crate) fn serving(&self) -> &Arc<Semaphore> {
        &self.pool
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
        Execute: FnOnce(&Key) -> Result<Answer, Box<sp_blockchain::Error>> + Send + 'static,
    >(
        &self,
        producer: Option<Running>,
        response: Option<Output<'_>>,
        prepare: &mut Option<impl FnOnce() -> Execute + Send>,
    ) -> Option<Queued> {
        let mut running = producer?;
        let permits = match response {
            Some(Output::Json(response) | Output::Scale(response)) => {
                match response.acquire().await {
                    Ok(permits) => Ok(permits),
                    Err(_) => Err(Failure::Busy),
                }
            }
            Some(Output::Subscription(subscription)) => self.admit_subscription(subscription).await,
            None => {
                match tokio::time::timeout(TARGET, Arc::clone(&self.pool).acquire_owned()).await {
                    Ok(Ok(permit)) => Ok(Arc::new((None, permit))),
                    _ => Err(Failure::Busy),
                }
            }
        };
        let permits = match permits {
            Ok(permits) => permits,
            Err(error) => {
                running.finish(Outcome::Answer(Err(error)));
                return None;
            }
        };
        running.admitted();
        // reason: a kept answer never moves captured state into a blocking task.
        let prepare = prepare.take().expect("a call prepares its execution once");
        let execute = prepare();
        let key = Arc::clone(&running.key);
        #[expect(clippy::disallowed_types, reason = "the phase that `Queued::phase` declares")]
        let phase = Arc::new(AtomicU8::new(QUEUED));
        let entering = Arc::clone(&phase);
        let executions = self.executions.clone();
        let work = tokio::task::spawn_blocking(move || {
            // reason: the winner of the exchange owns the job's start or abort; the failed load needs no other memory.
            if entering
                .compare_exchange(QUEUED, STARTED, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                return None;
            }
            let _permits_guard = permits;
            for count in &executions {
                // reason: the count is read by tests after the call returns; no other memory is published through it.
                let _ = count.fetch_add(1, Ordering::Relaxed);
            }
            Some(execute(&key))
        });
        let queued = Queued { abort: work.abort_handle(), phase: Arc::clone(&phase) };
        drop(tokio::spawn(async move {
            // reason: the abort that cancelled the job was made after the phase became abandoned.
            let outcome = match work.await {
                Ok(Some(Ok(answer))) => {
                    let answer =
                        running.memo.entries.lock().retain(Arc::clone(&running.key), answer);
                    Outcome::Answer(Ok(answer))
                }
                Ok(Some(Err(error))) => Outcome::Answer(Err(Failure::Execution(Arc::from(error)))),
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
    async fn admit_subscription(&self, subscription: &Subscription) -> Result<Permits, Failure> {
        let since = Instant::now();
        let permit = Arc::clone(&self.pool).acquire_owned().await;
        subscription.exclude_wait(since.elapsed());
        let Ok(permit) = permit else { return Err(Failure::Busy) };
        Ok(Arc::new((None, permit)))
    }
}

enum Entry {
    Kept(Answer),
    Waiting { receiver: watch::Receiver<Publication>, producer: Option<Running> },
}

fn admit(response: Option<Output<'_>>, answer: &Answer) -> Result<(), Failure> {
    let Some(output) = response else { return Ok(()) };
    output.admit(answer.serialized_length())
}

/// The answer of the running producer, or `None` when it was abandoned and the call must elect again.
#[expect(
    clippy::disallowed_methods,
    reason = "a waiter raises the producer's panic again at its own call, as the task's join would"
)]
async fn wait(
    mut receiver: watch::Receiver<Publication>,
    queued: Option<Queued>,
    response: Option<Output<'_>>,
) -> Result<Option<Answer>, Failure> {
    let since = matches!(response, Some(Output::Subscription(_))).then(Instant::now);
    loop {
        let outcome = {
            let publication = receiver.borrow_and_update();
            if !matches!(publication.outcome, Outcome::Pending)
                && let Some(Output::Subscription(subscription)) = response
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
                admit(response, &answer)?;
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
mod tests {
    use crate::rpc::answer::tests::response;
    use crate::rpc::memo::{Answer, CALL_MEMO_BYTES, Failure, Key, Memo, Output};
    use core::sync::atomic::{AtomicUsize, Ordering};
    use futures::FutureExt as _;
    use jsonrpsee::core::server::{MethodResponse, ResponsePayload};
    use jsonrpsee::types::Id;
    use jsonrpsee::types::error::OVERSIZED_RESPONSE_CODE;
    use parity_scale_codec::{DecodeAll as _, Encode as _};
    use serde_json::value::RawValue;
    use shukuzo_test_utils::allocations;
    use sp_core::{H256, U256};
    use std::sync::Arc;

    impl Memo {
        pub(crate) async fn call(
            self: &Arc<Self>,
            key: Key,
            response: Option<Output<'_>>,
            execute: impl FnOnce(&Key) -> Result<Answer, Box<sp_blockchain::Error>> + Send + 'static,
        ) -> Result<Answer, Failure> {
            self.answer(key, response, || execute).await
        }

        pub(crate) fn resident_bytes(&self) -> usize {
            let entries = self.entries.lock();
            let bytes = entries.answers.limiter();
            // reason: the count is read by tests after the call returns; no other memory is published through it.
            bytes.payload.load(Ordering::Relaxed) + bytes.table
        }

        #[expect(
            clippy::disallowed_types,
            reason = "blocking tasks on any thread add to the count that tests read"
        )]
        pub(crate) fn executions(&self) -> &Arc<AtomicUsize> {
            &self.executions[0]
        }
    }

    #[test]
    fn memo_bytes_match_sdk_hex_across_the_short_answer_boundary() {
        for length in [0, 1, 4, 32, 33, 2049] {
            let bytes: Vec<u8> = (0_u8..=u8::MAX).cycle().take(length).collect();
            let expected = serde_json::to_vec(&sp_core::Bytes(bytes.clone())).unwrap();
            let answer = Answer::Bytes(bytes.into());
            assert_eq!(serde_json::to_vec(&answer).unwrap(), expected);
        }
    }

    impl Memo {
        pub(crate) fn is_running(&self, block: &H256, method: &str) -> bool {
            self.entries
                .lock()
                .running
                .keys()
                .any(|key| &key.block == block && key.method == method)
        }
    }

    #[tokio::test]
    async fn memo_publishes_the_worker_panic_to_every_waiter() {
        let memo = Arc::new(Memo::new(
            CALL_MEMO_BYTES,
            Arc::new(tokio::sync::Semaphore::new(1)),
            shukuzo_store::SeedableRandomState::fixed(),
        ));
        let key = || Key { block: H256::zero(), method: "panic".to_owned(), arguments: Vec::new() };
        // reason: answer selects the producer and registers the other waiter before either polls.
        let producer = memo.answer(key(), None, || |_| panic!("the blocking producer panicked"));
        let waiter = memo.answer(key(), None, || |_| panic!("an existing producer was bypassed"));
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
        assert!(Arc::ptr_eq(&producer, &waiter));

        let answer = memo
            .call(key(), None, |_| Ok(Answer::Bytes(bytes::Bytes::from_static(b"ok"))))
            .await
            .unwrap();
        let Answer::Bytes(bytes) = answer else { panic!("the new producer answered with bytes") };
        assert_eq!(bytes.as_ref(), b"ok");
    }

    #[tokio::test]
    async fn a_subscription_produces_its_answer_when_the_shared_call_is_refused() {
        let memo = Arc::new(Memo::new(
            CALL_MEMO_BYTES,
            Arc::new(tokio::sync::Semaphore::new(1)),
            shukuzo_store::SeedableRandomState::fixed(),
        ));
        let key = || Key { block: H256::zero(), method: "read".to_owned(), arguments: Vec::new() };
        let call = response(1 << 20, &Id::Number(1));
        let _held = call.acquire().await.unwrap();
        let produce = memo.answer(key(), Some(Output::Scale(&call)), || {
            |_| panic!("a refused call must never execute")
        });
        let follow = memo.answer(key(), Some(Output::Scale(&call)), || {
            |_| panic!("a call following a refused producer must receive the refusal")
        });
        let subscription =
            crate::rpc::concurrency::Subscription::new(None, Arc::clone(memo.serving()));
        let continue_subscription =
            memo.answer(key(), Some(Output::Subscription(&subscription)), || {
                |_| Ok(Answer::Bytes(bytes::Bytes::from_static(b"ok")))
            });
        let (produce, follow, continued) = tokio::join!(produce, follow, continue_subscription);
        assert!(matches!(produce, Err(Failure::Busy)));
        assert!(matches!(follow, Err(Failure::Busy)));
        let Answer::Bytes(bytes) = continued.unwrap() else {
            panic!("the continuation reads bytes")
        };
        assert_eq!(bytes.as_ref(), b"ok");
    }

    #[tokio::test]
    async fn large_scale_memo_hits_preserve_the_cold_answer() {
        for length in [10 << 20, 20 << 20] {
            let response = response(1 << 20, &Id::Number(1));
            let memo = Arc::new(Memo::new(
                CALL_MEMO_BYTES,
                Arc::new(tokio::sync::Semaphore::new(1)),
                shukuzo_store::SeedableRandomState::fixed(),
            ));
            let key =
                || Key { block: H256::zero(), method: "count".to_owned(), arguments: Vec::new() };
            let cold = memo
                .call(key(), Some(Output::Scale(&response)), move |_| {
                    Ok(Answer::Bytes(vec![vec![7_u8; length]].encode().into()))
                })
                .await
                .unwrap();
            let before = response.budget().remaining();
            let (warm, peak) = allocations::peak(|| {
                memo.call(key(), Some(Output::Scale(&response)), |_| {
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
            let (Answer::Bytes(cold), Answer::Bytes(warm)) = (cold, warm) else {
                panic!("runtime results contain SCALE bytes")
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
        const MAX_RESPONSE_BYTES: usize = 1 << 20;
        let id = Id::Str("a".repeat(MAX_RESPONSE_BYTES - 128).into());
        let response = response(MAX_RESPONSE_BYTES, &id);
        let memo = Arc::new(Memo::new(
            MAX_RESPONSE_BYTES,
            Arc::new(tokio::sync::Semaphore::new(1)),
            shukuzo_store::SeedableRandomState::fixed(),
        ));
        let key = || Key {
            block: H256::zero(),
            method: "EthereumRuntimeRPCApi_account_basic".to_owned(),
            arguments: Vec::new(),
        };
        let cold = memo
            .call(key(), Some(Output::Scale(&response)), |_| {
                Ok(Answer::Bytes((U256::zero(), U256::zero()).encode().into()))
            })
            .await
            .unwrap();
        let mut prepared = false;
        let key = key();
        let before = allocations::thread().unwrap();
        let warm = memo
            .answer(key, Some(Output::Scale(&response)), || {
                prepared = true;
                |_: &Key| panic!("a kept SCALE result executed")
            })
            .await
            .unwrap();
        let allocated = allocations::thread().unwrap().since(before);
        assert_eq!(allocated.allocations, 0);
        assert!(!prepared);
        for answer in [cold, warm] {
            let Answer::Bytes(bytes) = answer else { panic!("a runtime API returns SCALE bytes") };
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
        assert_eq!(memo.executions().load(Ordering::Relaxed), 1);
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
                        Arc::new(tokio::sync::Semaphore::new(1)),
                        shukuzo_store::SeedableRandomState::fixed(),
                    ));
                    let key = |method: &str| Key {
                        block: H256::zero(),
                        method: method.to_owned(),
                        arguments: Vec::new(),
                    };
                    let _ = memo
                        .call(key("warm"), None, |_| Ok(Answer::Bytes(vec![7].into())))
                        .await
                        .unwrap();
                    for (method, length) in [("ten", 10 << 20), ("twenty", 20 << 20)] {
                        let source = bytes::Bytes::from(vec![7; length]);
                        let inserted = source.clone();
                        let before = allocations::process().unwrap();
                        let answer = memo
                            .call(key(method), None, move |_| Ok(Answer::Bytes(inserted)))
                            .await
                            .unwrap();
                        let allocated = allocations::process().unwrap().since(before).bytes;
                        assert!(
                            allocated <= 16 * 1024,
                            "inserting {length} raw bytes allocated {allocated} bytes"
                        );
                        let Answer::Bytes(answer) = answer else {
                            panic!("runtime answers contain bytes")
                        };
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
        for source in [
            Answer::Bytes(vec![7; 3000].into()),
            Answer::Rendered(
                Arc::<RawValue>::from(
                    RawValue::from_string(format!("\"{}\"", "a".repeat(3000))).unwrap(),
                )
                .into(),
            ),
        ] {
            let memo = Memo::new(
                8192,
                Arc::new(tokio::sync::Semaphore::new(1)),
                shukuzo_store::SeedableRandomState::fixed(),
            );
            let key = |method: &str| {
                Arc::new(Key {
                    block: H256::zero(),
                    method: method.to_owned(),
                    arguments: Vec::new(),
                })
            };
            let expected = serde_json::to_vec(&source).unwrap();
            let mut entries = memo.entries.lock();
            let held = entries.retain(key("held"), source);
            let payload = Arc::clone(&entries.answers.limiter().payload);
            let charged = payload.load(Ordering::Relaxed);
            assert!(charged > 3000);
            drop(entries.answers.pop_oldest().unwrap());
            assert_eq!(payload.load(Ordering::Relaxed), charged);
            assert_eq!(serde_json::to_vec(&held).unwrap(), expected);
            let other = held.clone();
            drop(held);
            assert_eq!(payload.load(Ordering::Relaxed), charged);

            // reason: a borrower keeps the cache's allowance even after its entry is evicted.
            let uncached = entries.retain(key("cannot_fit"), Answer::Bytes(vec![8; 6000].into()));
            assert!(entries.answers.is_empty());
            assert_eq!(payload.load(Ordering::Relaxed), charged);
            let Answer::Bytes(uncached) = uncached else { panic!("runtime answers contain bytes") };
            assert_eq!(&uncached[..], &[8; 6000]);
            drop(uncached);
            drop(other);
            assert_eq!(payload.load(Ordering::Relaxed), 0);

            let held = entries.retain(key("after_release"), Answer::Bytes(vec![9; 6000].into()));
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
    }

    #[tokio::test]
    async fn oversized_raw_memo_hits_allocate_only_their_refusal() {
        let length = 8 << 20;
        let memo = Arc::new(Memo::new(
            CALL_MEMO_BYTES,
            Arc::new(tokio::sync::Semaphore::new(1)),
            shukuzo_store::SeedableRandomState::fixed(),
        ));
        let key = || Key { block: H256::zero(), method: "large".to_owned(), arguments: Vec::new() };
        let _ = memo
            .call(key(), None, move |_| Ok(Answer::Bytes(vec![7; length].into())))
            .await
            .unwrap();
        let response = response(1024, &Id::Null);
        let before = response.budget().remaining();
        let allocated = allocations::thread().unwrap();
        let answer = memo
            .call(key(), Some(Output::Json(&response)), |_| {
                panic!("a retained result executed again")
            })
            .now_or_never()
            .unwrap();
        let allocated = allocations::thread().unwrap().since(allocated).bytes;
        let Err(failure @ Failure::Exceeded { .. }) = answer else {
            panic!("an answer beyond the response allowance must be refused")
        };
        assert_eq!(
            jsonrpsee::types::ErrorObjectOwned::from(crate::rpc::RpcError::Call(failure)).code(),
            OVERSIZED_RESPONSE_CODE
        );
        assert!(allocated <= 1024, "refusal allocated {allocated} bytes");
        assert_eq!(response.budget().remaining(), before);
    }
}
