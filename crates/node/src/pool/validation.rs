use core::fmt;
use std::collections::HashMap;
use std::sync::{Arc, OnceLock, Weak};

use futures::FutureExt as _;
use parity_scale_codec::{Decode as _, Encode as _, Input};
use parking_lot::Mutex;
use sc_client_api::HeaderBackend as _;
use sc_client_api::backend::Backend as _;
use sc_transaction_pool_api::InPoolTransaction;
use sc_transaction_pool_api::error::Error;
use shukuzo_core::block::{Block, Header};
use shukuzo_core::memory::{Budget, Charge, MemoryError};
use shukuzo_store::{SeedableRandomState, Store};
use sp_api::{ApiError, ApiExt as _, Core as _, ProvideRuntimeApi};
use sp_blockchain::HashAndNumber;
use sp_core::H256;
use sp_core::traits::SpawnNamed;
use sp_runtime::transaction_validity::{
    TransactionSource, TransactionValidity, TransactionValidityError, ValidTransaction,
};
use sp_runtime::{Digest, OpaqueExtrinsic};
use sp_transaction_pool::runtime_api::TaggedTransactionQueue;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot, watch};

use crate::pool::{PoolError, Transaction};
use crate::service::Client;

// reason: the SDK's validator has two execution workers; two more admitted jobs may wait.
// `JOBS` must strictly exceed the worker's two polled validating futures (`pruning` and
// `mempool`) so a submission awaiting a permit behind them cannot deadlock the worker loop.
const WORKERS: usize = 2;
const JOBS: usize = WORKERS * 2;
/// Nice increment placing transaction validation at peers' scheduling weight on Linux.
#[cfg(target_os = "linux")]
const PEERS_NICE: i32 = 10;
// reason: includes completion, watch state, shared validity and their Arc allocations.
const COMPLETION_BYTES: usize = 1024;
// reason: weak completions retain their allocation; table growth also overlaps its old slots.
#[expect(clippy::disallowed_types, reason = "the cache must not keep a validation alive")]
const CACHE_ENTRY_BYTES: usize = COMPLETION_BYTES + 4 * size_of::<(Key, Weak<Validation>)>();
// reason: provisional common ceiling for validation facts, fork admissions and ready publications.
const METADATA_BYTES: usize = 64 << 20;
// reason: a wasm32 return fits u32; SDK initialization can clone it into a decoding error.
const OUTPUT_BYTES: usize = 2 * crate::cast::widen_u32_to_usize(u32::MAX);
// reason: older transaction APIs initialize a child header before encoding the transaction.
const ARGUMENT_BYTES: usize = size_of::<Header>() + 1 + size_of::<H256>();
const METHOD: &str = "TaggedTransactionQueue_validate_transaction";
/// First version of the transaction queue API that validates without an initialized block.
const INITIALIZATION_FREE_VERSION: u32 = 3;
const _: () = assert!(
    COMPLETION_BYTES
        >= size_of::<Validation>()
            + size_of::<Valid>()
            + size_of::<Mutex<Charge>>()
            + 6 * size_of::<usize>(),
    "a completion covers Validation, Valid, the shared charge and their three Arc headers"
);

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct Key {
    hash: H256,
    source: TransactionSource,
    at: H256,
}

type Validity = Result<Arc<Valid>, TransactionValidityError>;

/// A transaction the runtime found valid in the state of one block, with what it said of it.
#[derive(Clone)]
pub struct Valid {
    transaction: Arc<Transaction>,
    at: HashAndNumber<Block>,
    source: TransactionSource,
    validity: ValidTransaction,
    valid_till: u64,
    #[expect(dead_code, reason = "keeps the shared validation answer charged for its lifetime")]
    charge: Arc<Mutex<Charge>>,
}

impl fmt::Debug for Valid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut shown = f.debug_struct("Valid");
        let _ = shown.field("hash", &self.transaction.hash).field("at", &self.at);
        let _ = shown.field("source", &self.source).field("validity", &self.validity);
        shown.finish_non_exhaustive()
    }
}

impl InPoolTransaction for Valid {
    type Transaction = Arc<OpaqueExtrinsic>;
    type Hash = H256;

    fn data(&self) -> &Self::Transaction {
        &self.transaction.data
    }
    fn hash(&self) -> &H256 {
        &self.transaction.hash
    }
    fn priority(&self) -> &u64 {
        &self.validity.priority
    }
    fn longevity(&self) -> &u64 {
        &self.valid_till
    }
    fn requires(&self) -> &[Vec<u8>] {
        &self.validity.requires
    }
    fn provides(&self) -> &[Vec<u8>] {
        &self.validity.provides
    }
    fn is_propagable(&self) -> bool {
        self.validity.propagate
    }
}

impl Valid {
    pub(crate) fn at(&self) -> &HashAndNumber<Block> {
        &self.at
    }
    pub(crate) fn source(&self) -> TransactionSource {
        self.source
    }
    pub(crate) fn transaction(&self) -> &Arc<Transaction> {
        &self.transaction
    }
}

#[clippy::has_significant_drop]
pub(crate) struct At {
    client: Arc<Client>,
    store: Arc<Store>,
    block: HashAndNumber<Block>,
}

impl At {
    pub(crate) fn try_new(
        client: Arc<Client>,
        store: Arc<Store>,
        hash: &H256,
    ) -> Result<Arc<Self>, PoolError> {
        let Some(number) =
            client.number(*hash).map_err(Box::new).map_err(PoolError::ReadBlockNumber)?
        else {
            return Err(PoolError::UnknownBlock { hash: *hash });
        };
        store.pin_block(*hash).map_err(Box::new).map_err(PoolError::PinBlock)?;
        Ok(Arc::new(Self { client, store, block: HashAndNumber { hash: *hash, number } }))
    }

    pub(crate) fn block(&self) -> HashAndNumber<Block> {
        self.block.clone()
    }
}

impl Drop for At {
    fn drop(&mut self) {
        self.store.unpin_block(self.block.hash);
    }
}

pub(crate) struct Validation {
    key: Key,
    at: Arc<At>,
    transaction: Arc<Transaction>,
    #[expect(
        clippy::disallowed_types,
        reason = "the blocking job sets each result once and waiters read it"
    )]
    result: OnceLock<Result<Validity, ApiError>>,
    completed: watch::Receiver<()>,
    charge: Arc<Mutex<Charge>>,
    #[expect(
        clippy::disallowed_types,
        reason = "the blocking job sets the retained workspace once on an operational failure"
    )]
    retained_workspace: OnceLock<Charge>,
    /// The table of the queue that made it, which the tests count and hold at a named point.
    counts: crate::Counted,
}

#[derive(Clone)]
pub(crate) struct Completed(Arc<Validation>);

#[derive(Clone)]
pub(crate) struct Validated(Completed);

impl Validation {
    pub(crate) async fn wait(this: Arc<Self>) -> Result<Completed, PoolError> {
        let mut completed = this.completed.clone();
        // Bound: the sole producer signals once after storing the result or closes the watch.
        loop {
            if this.result.get().is_some() {
                return Ok(Completed(this));
            }
            let Ok(()) = completed.changed().await else {
                return Err(PoolError::ValidationClosed);
            };
        }
    }

    /// Adds `amount` to the count of `site` in its queue's table, and runs the hook a test set.
    fn count(&self, site: crate::probe::Site, amount: usize) {
        cfg_select! {
            test => self.counts.count(site, amount),
            _ => {
                let _ = (&self.counts, site, amount);
            }
        }
    }

    /// Runs the hook a test set for `site` in its queue's table.
    fn reach(&self, site: crate::probe::Site) {
        cfg_select! {
            test => self.counts.reach(site),
            _ => {
                let _ = (&self.counts, site);
            }
        }
    }

    fn valid(&self, validity: ValidTransaction) -> Valid {
        let valid_till = u64::from(self.at.block.number).saturating_add(validity.longevity);
        Valid {
            transaction: Arc::clone(&self.transaction),
            at: self.at.block(),
            source: self.key.source,
            validity,
            valid_till,
            charge: Arc::clone(&self.charge),
        }
    }

    fn reusable(&self) -> bool {
        match self.result.get() {
            Some(Ok(_)) => true,
            Some(Err(_)) => false,
            None => self.completed.has_changed().is_ok(),
        }
    }
}

impl Completed {
    pub(crate) fn source(&self) -> TransactionSource {
        self.0.key.source
    }
    pub(crate) fn at(&self) -> H256 {
        self.0.key.at
    }
    pub(crate) fn result(&self) -> &Result<Validity, ApiError> {
        // reason: only wait, after reading the completed result, constructs Completed.
        self.0.result.get().expect("an awaited validation result")
    }

    pub(crate) fn accepted(&self) -> Option<&Arc<Valid>> {
        self.result().as_ref().ok()?.as_ref().ok()
    }

    pub(crate) fn validated(self) -> Result<Validated, Self> {
        match self.result() {
            Ok(_) => Ok(Validated(self)),
            Err(_) => Err(self),
        }
    }
}

impl Validated {
    pub(crate) fn hash(&self) -> H256 {
        self.0.0.key.hash
    }
    pub(crate) fn source(&self) -> TransactionSource {
        self.0.source()
    }
    pub(crate) fn at(&self) -> H256 {
        self.0.at()
    }
    pub(crate) fn result(&self) -> &Validity {
        // reason: only a runtime validity answer reaches Validated in Completed::validated.
        self.0.result().as_ref().expect("a runtime validity answer")
    }
}

struct Cache {
    #[expect(clippy::disallowed_types, reason = "the cache must not keep a validation alive")]
    values: HashMap<Key, Weak<Validation>, SeedableRandomState>,
    charge: Charge,
}

impl Cache {
    fn reserve(&mut self) -> Result<(), PoolError> {
        if self.values.len() == self.values.capacity() {
            self.values.retain(|_, value| value.strong_count() != 0);
        }
        if self.values.len() == self.values.capacity() {
            let bytes = (self.values.len() + 1).next_power_of_two().max(4) * CACHE_ENTRY_BYTES;
            self.charge.grow(bytes.saturating_sub(self.charge.bytes()))?;
            let Ok(()) = self.values.try_reserve(1) else { return Err(PoolError::OutOfMemory) };
        }
        Ok(())
    }
}

/// Owns at most two runtime calls and four admitted jobs. A wait may last until the runtime
/// returns: the executor bounds memory and concurrency, not instructions or elapsed time.
#[clippy::has_significant_drop]
pub(crate) struct Queue {
    spawn: Arc<dyn SpawnNamed>,
    validators: Arc<rayon::ThreadPool>,
    max_input_bytes: usize,
    cache: Mutex<Cache>,
    jobs: Arc<Semaphore>,
    work: Arc<Semaphore>,
    metadata: Arc<Budget>,
    workspace: Arc<Budget>,
    /// The validations' calls, which the tests count and hold at a named point.
    counts: crate::Counted,
}

#[cfg(target_os = "linux")]
fn worker_start() -> impl Fn(usize) + Send + Sync {
    // reason: reading the calling thread's own priority cannot fail on Linux.
    let nice =
        rustix::process::getpriority_process(None).expect("a thread can read its own priority");
    move |_| {
        // reason: nice is in [-20, 19], so nice + PEERS_NICE stays at or above the inherited
        // priority and Linux clamps values above 19.
        rustix::process::setpriority_process(None, nice + PEERS_NICE)
            .expect("a thread can lower its own priority");
    }
}

#[cfg(not(target_os = "linux"))]
fn worker_start() -> impl Fn(usize) + Send + Sync {
    |_| {}
}

/// Builds the dedicated validation thread pool, running at peers' scheduling weight on Linux.
pub(crate) fn threads() -> Result<Arc<rayon::ThreadPool>, PoolError> {
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(WORKERS)
        .thread_name(|index| format!("shukuzo-val-{index}"))
        .start_handler(worker_start())
        .build()
        .map_err(|error| PoolError::StartValidationThreads(Box::new(error)))?;
    Ok(Arc::new(pool))
}

impl Queue {
    pub(crate) fn try_new(
        spawn: Arc<dyn SpawnNamed>,
        validators: Arc<rayon::ThreadPool>,
        max_input_bytes: usize,
        hasher: SeedableRandomState,
    ) -> Result<Self, PoolError> {
        let Some(workspace) = OUTPUT_BYTES
            .checked_add(max_input_bytes)
            .and_then(|bytes| bytes.checked_add(ARGUMENT_BYTES))
            .and_then(|bytes| bytes.checked_mul(WORKERS))
        else {
            return Err(PoolError::LimitOverflow);
        };
        let metadata =
            Arc::new(Budget::try_new(METADATA_BYTES).map_err(shukuzo_store::StoreError::from)?);
        let values = HashMap::with_hasher(hasher);
        let cache = Cache { values, charge: metadata.charge(0)? };
        Ok(Self {
            spawn,
            validators,
            max_input_bytes,
            cache: Mutex::new(cache),
            jobs: Arc::new(Semaphore::new(JOBS)),
            work: Arc::new(Semaphore::new(WORKERS)),
            metadata,
            workspace: Arc::new(
                Budget::try_new(workspace).map_err(shukuzo_store::StoreError::from)?,
            ),
            counts: crate::Counted::default(),
        })
    }

    pub(crate) fn budget(&self) -> &Arc<Budget> {
        &self.metadata
    }

    /// Validates `transaction` at `at`, waiting asynchronously for a validation job permit.
    pub(crate) async fn validate(
        &self,
        transaction: &Arc<Transaction>,
        source: TransactionSource,
        at: Arc<At>,
    ) -> Result<Arc<Validation>, Error> {
        let key = self.key(transaction, source, &at)?;
        if let Some(cached) = self.cached(&key) {
            return Ok(cached);
        }
        let Ok(job) = Arc::clone(&self.jobs).acquire_owned().await else {
            return Err(Error::ImmediatelyDropped);
        };
        self.admit(&key, transaction, at, Some(job))
    }

    /// Starts validation of `transaction` at `at` without waiting when all job permits are busy.
    pub(crate) fn try_validate(
        &self,
        transaction: &Arc<Transaction>,
        source: TransactionSource,
        at: Arc<At>,
    ) -> Result<Arc<Validation>, Error> {
        let key = self.key(transaction, source, &at)?;
        self.admit(&key, transaction, at, None)
    }

    fn key(
        &self,
        transaction: &Transaction,
        source: TransactionSource,
        at: &At,
    ) -> Result<Key, Error> {
        if transaction.encoded_len() > self.max_input_bytes {
            return Err(Error::ImmediatelyDropped);
        }
        Ok(Key { hash: transaction.hash, source, at: at.block.hash })
    }

    fn cached(&self, key: &Key) -> Option<Arc<Validation>> {
        #[expect(clippy::disallowed_types, reason = "the cache must not keep a validation alive")]
        let cached = {
            let cache = self.cache.lock();
            cache.values.get(key).and_then(Weak::upgrade)
        };
        match cached {
            Some(value) if value.reusable() => Some(value),
            Some(_) | None => None,
        }
    }

    fn admit(
        &self,
        key: &Key,
        transaction: &Arc<Transaction>,
        at: Arc<At>,
        permit: Option<OwnedSemaphorePermit>,
    ) -> Result<Arc<Validation>, Error> {
        let mut expired = None;
        let (validation, completed, job) = {
            let mut cache = self.cache.lock();
            #[expect(
                clippy::disallowed_types,
                reason = "the cache must not keep a validation alive"
            )]
            let cached = cache.values.get(key).and_then(Weak::upgrade);
            if let Some(value) = cached {
                if value.reusable() {
                    drop(cache);
                    drop(permit);
                    return Ok(value);
                }
                expired = Some(value);
            }
            let job = match permit {
                Some(job) => job,
                None => {
                    let Ok(job) = Arc::clone(&self.jobs).try_acquire_owned() else {
                        drop(cache);
                        drop(expired);
                        return Err(Error::ImmediatelyDropped);
                    };
                    job
                }
            };
            let Ok(charge) = self.metadata.charge(COMPLETION_BYTES) else {
                drop(cache);
                drop(expired);
                return Err(Error::ImmediatelyDropped);
            };
            let Ok(()) = cache.reserve() else {
                drop(cache);
                drop(expired);
                return Err(Error::ImmediatelyDropped);
            };
            let (sender, receiver) = watch::channel(());
            #[expect(
                clippy::disallowed_types,
                reason = "the blocking job sets each result once and waiters read it"
            )]
            let validation = Arc::new(Validation {
                key: *key,
                at,
                transaction: Arc::clone(transaction),
                result: OnceLock::new(),
                completed: receiver,
                charge: Arc::new(Mutex::new(charge)),
                retained_workspace: OnceLock::new(),
                counts: self.shared_counts(),
            });
            let _ = cache.values.insert(*key, Arc::downgrade(&validation));
            (validation, sender, job)
        };
        drop(expired);
        self.dispatch(&validation, completed, job);
        Ok(validation)
    }

    fn dispatch(
        &self,
        validation: &Arc<Validation>,
        completed: watch::Sender<()>,
        job: OwnedSemaphorePermit,
    ) {
        let queued = Arc::downgrade(validation);
        let work = Arc::clone(&self.work);
        let validators = Arc::clone(&self.validators);
        let workspace = Arc::clone(&self.workspace);
        let store = Arc::downgrade(&validation.at.store);
        self.spawn.spawn(
            "transaction-validation",
            Some("transaction-pool"),
            crate::service::supervised(store, "transaction-validation", async move {
                let (running, slot) = tokio::select! {
                    biased;
                    () = completed.closed() => return Ok::<(), PoolError>(()),
                    permit = work.acquire_owned() => {
                        let Ok(slot) = permit else { return Ok(()) };
                        let Some(running) = queued.upgrade() else { return Ok(()) };
                        (running, slot)
                    }
                };
                let (done, finished) = oneshot::channel();
                validators.spawn(move || {
                    let result = complete(&running, &workspace)
                        .map_err(|error| ApiError::Application(Box::new(error)));
                    drop((job, slot));
                    // reason: waiters can start another validation as soon as they see this result.
                    running.result.set(result).expect("one validation completion per job");
                    completed.send_replace(());
                    // reason: a dropped receiver means the supervised task ended on shutdown.
                    done.send(()).unwrap_or(());
                });
                let Ok(()) = finished.await else { return Err(PoolError::ValidationClosed) };
                Ok(())
            })
            .boxed(),
        );
    }

    /// The table a validation of this queue counts into: the queue's own, under test.
    fn shared_counts(&self) -> crate::Counted {
        cfg_select! {
            test => self.counts.clone(),
            _ => {
                let _ = (&self.counts,);
            }
        }
    }
}

impl Drop for Queue {
    fn drop(&mut self) {
        self.jobs.close();
        self.work.close();
    }
}

fn complete(running: &Validation, workspace: &Arc<Budget>) -> Result<Validity, PoolError> {
    let output =
        workspace.charge(OUTPUT_BYTES + running.transaction.encoded_len() + ARGUMENT_BYTES);
    running.reach(crate::probe::Site::Validating);
    let (result, retained) = match output {
        Ok(output) => match validate(running) {
            Ok(result) => (Ok(result.map(|validity| Arc::new(running.valid(validity)))), None),
            Err(error) => (Err(error), Some(output)),
        },
        Err(error) => (Err(PoolError::from(error)), None),
    };
    if let Some(retained) = retained {
        // reason: the blocking closure that calls this is the completion's sole producer.
        running.retained_workspace.set(retained).expect("one operational failure owner");
    }
    result
}

fn validate(validation: &Validation) -> Result<TransactionValidity, PoolError> {
    let at = &validation.at;
    let api = at.client.runtime_api();
    let Some(version) = api
        .api_version::<dyn TaggedTransactionQueue<Block>>(at.block.hash)
        .map_err(|error| PoolError::ReadVersion(Box::new(error)))?
    else {
        return Err(PoolError::MissingApi);
    };
    if version < INITIALIZATION_FREE_VERSION {
        let header = Header {
            parent_hash: at.block.hash,
            number: at.block.number + 1,
            state_root: H256::default(),
            extrinsics_root: H256::default(),
            digest: Digest::default(),
        };
        let _ = api
            .initialize_block(at.block.hash, &header)
            .map_err(|error| PoolError::InitializeBlock(Box::new(error)))?;
    }
    let arguments = match version {
        0 | 1 => validation.transaction.data.as_ref().encode(),
        2 => (validation.key.source, validation.transaction.data.as_ref()).encode(),
        _ => (validation.key.source, validation.transaction.data.as_ref(), at.block.hash).encode(),
    };
    validation.count(crate::probe::Site::ValidationCall, 1);
    let encoded = <<Client as ProvideRuntimeApi<Block>>::Api as TaggedTransactionQueue<Block>>::__runtime_api_internal_call_api_at(
        &*api,
        at.block.hash,
        arguments,
        &|_| METHOD,
    )
    .map_err(|error| PoolError::ValidateTransaction(Box::new(error)))?;
    let mut input =
        Charged { input: &encoded, charge: validation.charge.lock().split(0), refused: None };
    match TransactionValidity::decode(&mut input) {
        Ok(result) => {
            validation.charge.lock().absorb(input.charge);
            Ok(result)
        }
        Err(error) => Err(match input.refused {
            Some(refused) => PoolError::from(refused),
            None => PoolError::MalformedValidity(error),
        }),
    }
}

/// Validity bytes whose decoded allocations are charged to the validation before they are made.
struct Charged<'bytes> {
    input: &'bytes [u8],
    charge: Charge,
    refused: Option<MemoryError>,
}

impl Input for Charged<'_> {
    fn remaining_len(&mut self) -> Result<Option<usize>, parity_scale_codec::Error> {
        self.input.remaining_len()
    }

    fn read(&mut self, into: &mut [u8]) -> Result<(), parity_scale_codec::Error> {
        self.input.read(into)
    }

    fn on_before_alloc_mem(&mut self, size: usize) -> Result<(), parity_scale_codec::Error> {
        match self.charge.grow(size) {
            Ok(()) => Ok(()),
            Err(error) => {
                self.refused = Some(error);
                Err(parity_scale_codec::Error::from(
                    "the metadata budget refused a decoded allocation",
                ))
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod tests;
