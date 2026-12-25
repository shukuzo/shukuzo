//! Sharded, byte-bounded serving-side read cache with single-flight miss coalescing.
//!
//! One cache instance is shared across `RemoteBackend`, `RemoteBlockchain`, `RemoteCallExecutor`,
//! and point-read handlers. Every shard accounts entry payloads and table growth against one
//! global `SharedBudget` using single-shard-at-a-time clock-hand eviction, so large values such as
//! 2 MiB `:code` blobs stay resident beside small headers and storage values without ever exceeding
//! the configured byte cap.

use core::hash::{BuildHasher, Hash, Hasher};
use core::sync::atomic::{AtomicBool, Ordering};
use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::{Condvar, Mutex};
use shukuzo_core::block::Header;
use shukuzo_core::memory::Budget;
use shukuzo_store::SeedableRandomState;
use shukuzo_store::cache::{Lease, PoolKey, Resident, SharedPool};
use shukuzo_workers::shared_page::Snapshot;
use sp_core::H256;
use sp_runtime::generic::DigestItem;
use sp_version::RuntimeVersion;

use crate::boundary::BoundaryError;
use crate::boundary::wire::StateCodeReply;

/// Number of independently locked cache and single-flight shards.
pub(crate) const SHARDS: usize = 32;

// Keep hashbrown's low bucket bits and top seven tag bits independent of the shard.
const SHARD_SHIFT: u32 = 64 - 7 - SHARDS.trailing_zeros();
const API_ID_BYTES: usize = 8;

/// Reads a shard keeps room for once a burst has drained.
const IDLE_FLIGHTS: usize = 16;

fn widen(bytes: usize) -> u64 {
    u64::try_from(bytes).expect("usize fits inside u64 on 64-bit targets")
}

/// Heap overhead of one `Arc<T>` or `Bytes` shared allocation beyond its payload.
const fn shared(length: usize) -> usize {
    length.saturating_add(3 * size_of::<usize>() - 1)
}

fn header_bytes(header: &Header) -> usize {
    let mut digest = header.digest.logs.capacity().saturating_mul(size_of::<DigestItem>());
    for item in &header.digest.logs {
        let extra = match item {
            DigestItem::Other(data)
            | DigestItem::Consensus(_, data)
            | DigestItem::Seal(_, data)
            | DigestItem::PreRuntime(_, data) => data.capacity(),
            DigestItem::RuntimeEnvironmentUpdated => 0,
        };
        digest = digest.saturating_add(extra);
    }
    shared(size_of::<Header>().saturating_add(digest))
}

fn version_bytes(version: &RuntimeVersion, json_len: usize) -> usize {
    let spec = version.spec_name.len();
    let impl_name = version.impl_name.len();
    let apis = version.apis.len().saturating_mul(size_of::<([u8; API_ID_BYTES], u32)>());
    shared(
        size_of::<StateCodeReply>()
            .saturating_add(spec)
            .saturating_add(impl_name)
            .saturating_add(apis),
    )
    .saturating_add(shared(json_len))
}

/// Finality provenance recorded on cached storage values and runtime code metadata.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StateProvenance {
    /// Proven canonical finalized block at `number` (checked against `SharedPage` or finalized `BlockHash`).
    FinalizedCanonical(u32),
    /// Not yet proven finalized canonical; valid on hit only while `block == snap.best_hash`.
    Unfinalized,
}

impl StateProvenance {
    /// Returns `true` iff `SharedPage` synchronously proves state at `block` is live and unpruned.
    pub(crate) fn is_state_live(self, block: &H256, snap: &Snapshot) -> bool {
        if !block.is_zero() && *block == H256(snap.best_hash) {
            return true;
        }
        match self {
            Self::FinalizedCanonical(number) => {
                snap.has_finalized_state()
                    && number <= snap.finalized_number
                    && snap.first_kept_state().is_some_and(|floor| number >= floor)
            }
            Self::Unfinalized => false,
        }
    }
}

#[derive(PartialEq, Eq, Hash)]
pub(crate) struct StorageRead {
    pub block: H256,
    pub child: Option<Vec<u8>>,
    pub key: Vec<u8>,
}

impl StorageRead {
    pub(crate) fn new(block: &H256, child: Option<&[u8]>, key: &[u8]) -> Arc<Self> {
        Arc::new(Self { block: *block, child: child.map(Vec::from), key: Vec::from(key) })
    }
}

/// Owned cache key across all serving read domains.
#[derive(Clone, PartialEq, Eq)]
enum CacheKey {
    Header(H256),
    BlockHash(u32),
    CanonicalNumber(H256),
    Storage(Arc<StorageRead>),
    StateCode(H256),
}

/// Borrowed lookup view matching [`CacheKey`] with identical hash bytes and zero heap allocation.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum CacheKeyRef<'lookup> {
    Header(H256),
    BlockHash(u32),
    CanonicalNumber(H256),
    Storage { block: H256, child: Option<&'lookup [u8]>, key: &'lookup [u8] },
    StateCode(H256),
}

impl Hash for CacheKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_ref().hash(state);
    }
}

impl CacheKey {
    fn as_ref(&self) -> CacheKeyRef<'_> {
        match self {
            Self::Header(hash) => CacheKeyRef::Header(*hash),
            Self::BlockHash(number) => CacheKeyRef::BlockHash(*number),
            Self::CanonicalNumber(hash) => CacheKeyRef::CanonicalNumber(*hash),
            Self::Storage(read) => CacheKeyRef::Storage {
                block: read.block,
                child: read.child.as_deref(),
                key: &read.key,
            },
            Self::StateCode(hash) => CacheKeyRef::StateCode(*hash),
        }
    }
}

impl PoolKey for CacheKey {
    type State = ();
}

impl Resident for CacheKey {
    fn bytes(&self) -> usize {
        match self {
            Self::Storage(read) => shared(size_of::<StorageRead>())
                .saturating_add(read.child.as_ref().map(Vec::capacity).unwrap_or(0))
                .saturating_add(read.key.capacity()),
            Self::Header(_)
            | Self::BlockHash(_)
            | Self::CanonicalNumber(_)
            | Self::StateCode(_) => 0,
        }
    }
}

#[derive(Clone)]
enum CachedEntry {
    Header(Arc<Header>),
    BlockHash(H256),
    CanonicalNumber(u32),
    Storage { provenance: StateProvenance, value: StorageBytes },
    StateCode { provenance: StateProvenance, reply: Arc<StateCodeReply>, version_json: Arc<[u8]> },
}

/// The JSON of `version` that `state_getRuntimeVersion` answers.
pub(crate) fn runtime_version_json(version: &RuntimeVersion) -> Arc<[u8]> {
    Arc::from(serde_json::to_vec(version).expect("RuntimeVersion serializes to JSON"))
}

impl Resident for CachedEntry {
    fn bytes(&self) -> usize {
        match self {
            Self::Header(header) => header_bytes(header),
            Self::BlockHash(_) | Self::CanonicalNumber(_) => 0,
            Self::Storage { provenance: _, value } => {
                value.as_ref().map(|bytes| leased_bytes(bytes.len())).unwrap_or(0)
            }
            Self::StateCode { provenance: _, reply, version_json } => {
                version_bytes(&reply.version.0, version_json.len())
            }
        }
    }

    fn leased(&self) -> usize {
        match self {
            Self::Storage { provenance: _, value: _ } => self.bytes(),
            Self::Header(_)
            | Self::BlockHash(_)
            | Self::CanonicalNumber(_)
            | Self::StateCode { provenance: _, reply: _, version_json: _ } => 0,
        }
    }
}

/// Returns `value` as `pool` accounts it, so that a reader still holding it after its eviction
/// keeps its bytes counted, or unchanged when the pool lacks the room.
pub(crate) fn leased<K: PoolKey, V: Resident, S: BuildHasher + Clone>(
    pool: &SharedPool<K, V, S>,
    value: bytes::Bytes,
) -> Result<bytes::Bytes, bytes::Bytes> {
    match pool.lease(leased_bytes(value.len())) {
        Some(lease) => Ok(bytes::Bytes::from_owner(Leased { value, lease })),
        None => Err(value),
    }
}

/// The bytes behind a leased value: its own allocation and the owner that leases it.
pub(crate) const fn leased_bytes(length: usize) -> usize {
    shared(length) + shared(size_of::<Leased>())
}

struct Leased {
    value: bytes::Bytes,
    #[expect(dead_code, reason = "the last reader of the value returns its bytes on drop")]
    lease: Lease,
}

// plainstyle-allow(banned-trait-impl): `bytes::Bytes::from_owner` takes the leased value as its owner and requires `AsRef<[u8]>`.
impl AsRef<[u8]> for Leased {
    fn as_ref(&self) -> &[u8] {
        &self.value
    }
}

#[derive(Debug, Clone)]
pub(crate) enum FlightError {
    Aborted,
    Boundary(Arc<BoundaryError>),
}

impl FlightError {
    pub(crate) fn into_blockchain_error(self) -> sp_blockchain::Error {
        match self {
            Self::Boundary(error) => error.to_blockchain_error(),
            Self::Aborted => sp_blockchain::Error::Backend(String::from("serving read aborted")),
        }
    }
}

#[derive(Clone, Copy)]
enum Reader {
    Async,
    Blocking,
}

type FlightResult<V> = Result<V, FlightError>;

struct Flight<V> {
    result: Mutex<Option<FlightResult<V>>>,
    ready: Condvar,
    notified: tokio::sync::Notify,
    #[expect(clippy::disallowed_types, reason = "standalone flag electing one blocking reader")]
    claimed: AtomicBool,
}

impl<V: Clone> Flight<V> {
    fn claim(&self) -> bool {
        // reason: exactly one running thread takes ownership of the pending read.
        !self.claimed.swap(true, Ordering::AcqRel)
    }

    async fn wait_async(&self) -> FlightResult<V> {
        let notified = self.notified.notified();
        if let Some(outcome) = self.result.lock().as_ref() {
            return outcome.clone();
        }
        notified.await;
        self.result.lock().as_ref().expect("the result precedes notification").clone()
    }

    fn wait_sync(&self) -> FlightResult<V> {
        let mut result = self.result.lock();
        // Bound: the owner's drop publishes a result even on unwind.
        loop {
            if let Some(outcome) = &*result {
                return outcome.clone();
            }
            self.ready.wait(&mut result);
        }
    }
}

type Flights<K, V, S> = Mutex<HashMap<K, Arc<Flight<V>>, S>>;

#[clippy::has_significant_drop]
struct FlightGuard<K: Eq + Hash, V: Clone, S: BuildHasher> {
    shard: Arc<Flights<K, V, S>>,
    key: K,
    flight: Arc<Flight<V>>,
    outcome: Option<FlightResult<V>>,
}

impl<K: Eq + Hash, V: Clone, S: BuildHasher> FlightGuard<K, V, S> {
    fn run<F: FnOnce(&K) -> Result<V, BoundaryError>>(mut self, fetch: F) {
        if self.outcome.is_some() || self.flight.claim() {
            self.outcome = Some(Err(FlightError::Aborted));
            self.outcome =
                Some(fetch(&self.key).map_err(|error| FlightError::Boundary(Arc::new(error))));
        }
    }
}

impl<K: Eq + Hash, V: Clone, S: BuildHasher> Drop for FlightGuard<K, V, S> {
    fn drop(&mut self) {
        let outcome = match self.outcome.take() {
            Some(result) => result,
            // A queued task dropped at shutdown can abort only an unclaimed read.
            None if self.flight.claim() => Err(FlightError::Aborted),
            None => return,
        };
        {
            let mut flights = self.shard.lock();
            let _ = flights.remove(&self.key);
            if flights.is_empty() {
                flights.shrink_to(IDLE_FLIGHTS);
            }
        }
        *self.flight.result.lock() = Some(outcome);
        let _ = self.flight.ready.notify_all();
        self.flight.notified.notify_waiters();
    }
}

struct Claim<K: Eq + Hash, V: Clone, S: BuildHasher> {
    flight: Arc<Flight<V>>,
    owner: Option<FlightGuard<K, V, S>>,
}

pub(crate) struct InFlight<K, V, S> {
    shards: Vec<Arc<Flights<K, V, S>>>,
    hasher: S,
}

fn shard_index(hash: u64) -> usize {
    usize::try_from((hash >> SHARD_SHIFT) % widen(SHARDS)).expect("SHARDS remainder fits usize")
}

impl<
    K: Eq + Hash + Clone + Send + 'static,
    V: Clone + Send + 'static,
    S: BuildHasher + Copy + Send + 'static,
> InFlight<K, V, S>
{
    /// A blocking caller takes over a queued read before waiting, even on a saturated pool.
    pub(crate) fn coalesce_sync<Fetch: FnOnce(&K) -> Result<V, BoundaryError>>(
        &self,
        key: K,
        fetch: Fetch,
    ) -> FlightResult<V> {
        let Claim { flight, owner } = self.enter_flight(key, Reader::Blocking);
        if let Some(guard) = owner {
            guard.run(fetch);
        }
        flight.wait_sync()
    }

    pub(crate) async fn coalesce_async<
        Fetch: FnOnce(&K) -> Result<V, BoundaryError> + Send + 'static,
    >(
        &self,
        key: K,
        permits: crate::rpc::concurrency::Permits,
        fetch: Fetch,
    ) -> FlightResult<V> {
        let Claim { flight, owner } = self.enter_flight(key, Reader::Async);
        if let Some(guard) = owner {
            // reason: the worker owns admission until it returns, even if the caller disconnects.
            drop(tokio::task::spawn_blocking(move || {
                let _permits_guard = permits;
                guard.run(fetch);
            }));
        }
        flight.wait_async().await
    }

    fn new(hasher: S) -> Self {
        let shards = core::iter::repeat_with(|| Arc::new(Mutex::new(HashMap::with_hasher(hasher))))
            .take(SHARDS)
            .collect();
        Self { shards, hasher }
    }

    fn enter_flight(&self, key: K, reader: Reader) -> Claim<K, V, S> {
        let index = shard_index(self.hasher.hash_one(&key));
        let shard = self.shards.get(index).expect("shard index lies within SHARDS");
        let mut map = shard.lock();
        let flight = match map.get(&key) {
            Some(existing) if matches!(reader, Reader::Async) => {
                return Claim { flight: Arc::clone(existing), owner: None };
            }
            Some(existing) => Arc::clone(existing),
            None => {
                let flight = Arc::new(Flight {
                    result: Mutex::new(None),
                    ready: Condvar::new(),
                    notified: tokio::sync::Notify::new(),
                    #[expect(
                        clippy::disallowed_types,
                        reason = "the standalone flag declared by Flight"
                    )]
                    claimed: AtomicBool::new(false),
                });
                let _ = map.insert(key.clone(), Arc::clone(&flight));
                flight
            }
        };
        drop(map);
        let outcome = if matches!(reader, Reader::Blocking) {
            if !flight.claim() {
                return Claim { flight, owner: None };
            }
            Some(Err(FlightError::Aborted))
        } else {
            None
        };
        let guard =
            FlightGuard { shard: Arc::clone(shard), key, flight: Arc::clone(&flight), outcome };
        Claim { flight, owner: Some(guard) }
    }
}

pub(crate) type Reads<K, V> = InFlight<K, V, SeedableRandomState>;

/// A read can report absence. A cache miss has no read result yet.
pub(crate) type StorageBytes = Option<bytes::Bytes>;

pub(crate) struct PendingReads {
    pub headers: Reads<H256, Option<Arc<Header>>>,
    pub hashes: Reads<u32, Option<H256>>,
    pub values: Reads<Arc<StorageRead>, StorageBytes>,
    pub codes: Reads<H256, Arc<StateCodeReply>>,
}

/// Entry and flight locks are never held together.
pub(crate) struct ReadCache {
    entries: SharedPool<CacheKey, CachedEntry, SeedableRandomState>,
    hasher: SeedableRandomState,
    pending: PendingReads,
}

impl ReadCache {
    pub(crate) fn new(
        memory: &Arc<Budget>,
        capacity_bytes: usize,
        hasher: SeedableRandomState,
    ) -> Arc<Self> {
        let capacity = widen(capacity_bytes);
        let table_cap = capacity / 4 / widen(SHARDS);
        let entries = SharedPool::within(memory, capacity, SHARDS, Some(table_cap), hasher);
        Arc::new(Self {
            entries,
            hasher,
            pending: PendingReads {
                headers: InFlight::new(hasher),
                hashes: InFlight::new(hasher),
                values: InFlight::new(hasher),
                codes: InFlight::new(hasher),
            },
        })
    }

    /// Bytes of entries, tables and evicted values that readers still hold.
    pub(crate) fn used_bytes(&self) -> u64 {
        self.entries.budget().used()
    }

    pub(crate) const fn pending(&self) -> &PendingReads {
        &self.pending
    }

    /// Returns the finalized canonical block number of `block` if provable purely from `snap` or cache.
    pub(crate) fn known_finalized_canonical(&self, block: &H256, snap: &Snapshot) -> Option<u32> {
        if block.is_zero() {
            return None;
        }
        if *block == H256(snap.finalized_hash) {
            return Some(snap.finalized_number);
        }
        if *block == H256(snap.genesis_hash) {
            return Some(0);
        }
        match self.lookup_raw(&CacheKeyRef::CanonicalNumber(*block)) {
            Some(CachedEntry::CanonicalNumber(number)) if number <= snap.finalized_number => {
                Some(number)
            }
            _ => None,
        }
    }

    /// Returns `true` iff `SharedPage` + cached canonical provenance synchronously prove `block`'s
    /// state is live and unpruned.
    pub(crate) fn is_state_live(&self, block: &H256, snap: &Snapshot) -> bool {
        if !block.is_zero() && *block == H256(snap.best_hash) {
            return true;
        }
        let Some(number) = self.known_finalized_canonical(block, snap) else { return false };
        StateProvenance::FinalizedCanonical(number).is_state_live(block, snap)
    }

    /// Records a finalized canonical `(number, hash)` mapping (`number <= snap.finalized_number`).
    pub(crate) fn put_finalized_block_hash(&self, number: u32, hash: &H256) {
        if !hash.is_zero() {
            self.insert(&CacheKey::BlockHash(number), &CachedEntry::BlockHash(*hash));
            self.insert(&CacheKey::CanonicalNumber(*hash), &CachedEntry::CanonicalNumber(number));
        }
    }

    /// Looks up a finalized canonical block hash without IPC.
    pub(crate) fn block_hash(&self, number: u32, snap: &Snapshot) -> Option<H256> {
        if number == 0 {
            let genesis = H256(snap.genesis_hash);
            if !genesis.is_zero() {
                return Some(genesis);
            }
        }
        if number == snap.finalized_number {
            let finalized = H256(snap.finalized_hash);
            if !finalized.is_zero() {
                return Some(finalized);
            }
        }
        if number == snap.best_number {
            let best = H256(snap.best_hash);
            if !best.is_zero() {
                return Some(best);
            }
        }
        if number > snap.finalized_number {
            return None;
        }
        match self.lookup_raw(&CacheKeyRef::BlockHash(number)) {
            Some(CachedEntry::BlockHash(hash)) => Some(hash),
            _ => None,
        }
    }

    /// A header's hash identifies its contents even across a reorg.
    pub(crate) fn header(&self, hash: &H256) -> Option<Arc<Header>> {
        match self.lookup_raw(&CacheKeyRef::Header(*hash)) {
            Some(CachedEntry::Header(header)) => Some(header),
            _ => None,
        }
    }

    /// Stores a header and, when finalized canonical with `number > 0`, records its parent as finalized canonical too.
    pub(crate) fn put_header(&self, hash: &H256, header: Arc<Header>, provenance: StateProvenance) {
        if let StateProvenance::FinalizedCanonical(number) = provenance {
            self.put_finalized_block_hash(number, hash);
            if number > 0 && !header.parent_hash.is_zero() {
                self.put_finalized_block_hash(number - 1, &header.parent_hash);
            }
        }
        self.insert(&CacheKey::Header(*hash), &CachedEntry::Header(header));
    }

    /// Looks up a cached storage value if proven live and unpruned against `snap`.
    pub(crate) fn storage(
        &self,
        block: &H256,
        child: Option<&[u8]>,
        key: &[u8],
        snap: &Snapshot,
    ) -> Option<StorageBytes> {
        let Some(CachedEntry::Storage { provenance, value }) =
            self.lookup_raw(&CacheKeyRef::Storage { block: *block, child, key })
        else {
            return None;
        };
        self.check_or_upgrade(block, snap, provenance, |upgraded| {
            let entry = CachedEntry::Storage { provenance: upgraded, value: value.clone() };
            self.insert(&CacheKey::Storage(StorageRead::new(block, child, key)), &entry);
        })?;
        Some(value)
    }

    /// Caches a storage value and returns it as the cache accounts it.
    pub(crate) fn put_storage(
        &self,
        read: Arc<StorageRead>,
        value: StorageBytes,
        provenance: StateProvenance,
    ) -> StorageBytes {
        let value = match value {
            Some(bytes) => match leased(&self.entries, bytes) {
                Ok(bytes) => Some(bytes),
                Err(bytes) => return Some(bytes),
            },
            None => None,
        };
        let entry = CachedEntry::Storage { provenance, value: value.clone() };
        self.insert(&CacheKey::Storage(read), &entry);
        value
    }

    /// Looks up a cached `StateCodeReply` if proven live and unpruned against `snap`.
    pub(crate) fn state_code(&self, block: &H256, snap: &Snapshot) -> Option<Arc<StateCodeReply>> {
        self.state_code_entry(block, snap).map(|(reply, _)| reply)
    }

    /// Looks up pre-encoded `RuntimeVersion` JSON bytes if proven live and unpruned against `snap`.
    pub(crate) fn runtime_version_json(&self, block: &H256, snap: &Snapshot) -> Option<Arc<[u8]>> {
        self.state_code_entry(block, snap).map(|(_, json)| json)
    }

    /// Stores a `StateCodeReply` tagged with its `StateProvenance` and pre-encoded version JSON.
    pub(crate) fn put_state_code(
        &self,
        block: &H256,
        reply: Arc<StateCodeReply>,
        provenance: StateProvenance,
    ) {
        let version_json = runtime_version_json(&reply.version.0);
        self.insert(
            &CacheKey::StateCode(*block),
            &CachedEntry::StateCode { provenance, reply, version_json },
        );
    }

    fn state_code_entry(
        &self,
        block: &H256,
        snap: &Snapshot,
    ) -> Option<(Arc<StateCodeReply>, Arc<[u8]>)> {
        let Some(CachedEntry::StateCode { provenance, reply, version_json }) =
            self.lookup_raw(&CacheKeyRef::StateCode(*block))
        else {
            return None;
        };
        self.check_or_upgrade(block, snap, provenance, |upgraded| {
            self.insert(
                &CacheKey::StateCode(*block),
                &CachedEntry::StateCode {
                    provenance: upgraded,
                    reply: Arc::clone(&reply),
                    version_json: Arc::clone(&version_json),
                },
            );
        })?;
        Some((reply, version_json))
    }

    fn check_or_upgrade<F: FnOnce(StateProvenance)>(
        &self,
        block: &H256,
        snap: &Snapshot,
        provenance: StateProvenance,
        upgrade: F,
    ) -> Option<()> {
        if provenance.is_state_live(block, snap) {
            return Some(());
        }
        let number = self.known_finalized_canonical(block, snap)?;
        let upgraded = StateProvenance::FinalizedCanonical(number);
        if !upgraded.is_state_live(block, snap) {
            return None;
        }
        upgrade(upgraded);
        Some(())
    }

    fn hash_key<K: Hash>(&self, key: &K) -> (u64, usize) {
        let hash = self.hasher.hash_one(key);
        (hash, shard_index(hash))
    }

    fn lookup_raw(&self, key: &CacheKeyRef<'_>) -> Option<CachedEntry> {
        let (hash, shard_index) = self.hash_key(key);
        self.entries.lookup_by_hash(shard_index, hash, |stored, _| stored.as_ref() == *key)
    }

    fn insert(&self, key: &CacheKey, value: &CachedEntry) {
        let (_, index) = self.hash_key(key);
        self.entries.replace(index, key, value);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn memory() -> Arc<Budget> {
        Arc::new(Budget::try_new(32 << 20).unwrap())
    }

    #[tokio::test]
    async fn blocking_reader_claims_a_queued_flight_once() {
        let cache = ReadCache::new(&memory(), 4096, SeedableRandomState::fixed());
        let Claim { flight, owner: queued } = cache.pending.hashes.enter_flight(1, Reader::Async);
        let found = H256::repeat_byte(1);
        assert_eq!(
            cache.pending.hashes.coalesce_sync(1, |_| Ok(Some(found))).unwrap(),
            Some(found)
        );
        queued.unwrap().run(|_| panic!("already fetched"));
        assert_eq!(flight.wait_async().await.unwrap(), Some(found));
    }

    #[test]
    fn one_fetch_serves_every_blocking_reader() {
        let cache = ReadCache::new(&memory(), 4096, SeedableRandomState::fixed());
        let hashes = &cache.pending.hashes;
        let found = Some(H256::repeat_byte(1));
        let Claim { flight, owner } = hashes.enter_flight(1, Reader::Blocking);
        std::thread::scope(|scope| {
            let readers = [(); 7].map(|()| {
                scope.spawn(|| hashes.coalesce_sync(1, |_| panic!("duplicate fetch")).unwrap())
            });
            // Bound: every reader joins the flight, which the map, its owner and this test hold too.
            while Arc::strong_count(&flight) < 7 + 3 {
                std::thread::yield_now();
            }
            owner.unwrap().run(|_| Ok(found));
            assert_eq!(readers.map(|reader| reader.join().unwrap()), [found; 7]);
        });
    }

    #[tokio::test]
    async fn cancelled_leader_keeps_admission_until_fetch_returns() {
        let cache = ReadCache::new(&memory(), 4096, SeedableRandomState::fixed());
        let pool = Arc::new(tokio::sync::Semaphore::new(2));
        let connection = crate::rpc::concurrency::Connection::new(Arc::clone(&pool), 2);
        let (start, started) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let mut leader = Box::pin(cache.pending.hashes.coalesce_async(
            1,
            connection.acquire().await,
            move |_| {
                start.send(()).unwrap();
                wait.recv().unwrap();
                Ok(None)
            },
        ));
        assert!(futures::poll!(&mut leader).is_pending());
        started.await.unwrap();
        let mut waiter = Box::pin(cache.pending.hashes.coalesce_async(
            1,
            connection.acquire().await,
            |_| panic!("duplicate fetch"),
        ));
        assert!(futures::poll!(&mut waiter).is_pending());
        assert_eq!(pool.available_permits(), 0);
        drop(waiter);
        drop(leader);
        assert_eq!(pool.available_permits(), 1);
        release.send(()).unwrap();
        let _both = pool.acquire_many(2).await.unwrap();
    }

    #[test]
    fn finalized_hash_sweep_leaves_room_for_runtime_code() {
        let cache = ReadCache::new(&memory(), 16 << 20, SeedableRandomState::fixed());
        let snap = Snapshot::initial(&[0x11; 32], 0);
        let block = H256(snap.best_hash);
        for number in 1..=50_000 {
            cache.put_finalized_block_hash(number, &H256::from_low_u64_be(u64::from(number)));
        }
        let code = bytes::Bytes::from(vec![0xAB; 2 << 20]);
        let _ = cache.put_storage(
            StorageRead::new(&block, None, b":code"),
            Some(code.clone()),
            StateProvenance::Unfinalized,
        );
        cache.put_finalized_block_hash(50_001, &H256::from_low_u64_be(50_001));
        assert_eq!(cache.storage(&block, None, b":code", &snap), Some(Some(code)));
        assert!(cache.used_bytes() <= 16 << 20);
    }

    const VALUE: usize = 1 << 20;

    #[test]
    fn a_reader_keeps_an_evicted_value_counted() {
        let memory = memory();
        let cache = ReadCache::new(&memory, 4 * VALUE, SeedableRandomState::fixed());
        let put = |key: u8| {
            let read = StorageRead::new(&H256::zero(), None, &[key]);
            let value = Some(bytes::Bytes::from(vec![key; VALUE]));
            cache.put_storage(read, value, StateProvenance::Unfinalized).unwrap()
        };
        let held: Vec<_> = (0..3).map(put).collect();
        let _ = (3..32).map(put).count();
        assert!(cache.used_bytes() > widen(3 * VALUE), "held values left the count");
        assert!(cache.used_bytes() <= widen(4 * VALUE));
        drop(held);
        assert!(cache.used_bytes() <= widen(2 * VALUE));
        assert!(memory.limit() - memory.remaining() <= 4 * VALUE);
    }

    #[test]
    fn a_refused_value_displaces_and_charges_nothing() {
        let memory = Arc::new(Budget::try_new(8 * VALUE).unwrap());
        let cache = ReadCache::new(&memory, 4 * VALUE, SeedableRandomState::fixed());
        let put = |key: u8, bytes: usize| {
            let read = StorageRead::new(&H256::zero(), None, &[key]);
            let value = Some(bytes::Bytes::from(vec![key; bytes]));
            cache.put_storage(read, value, StateProvenance::Unfinalized).unwrap()
        };
        let charged = || widen(memory.limit() - memory.remaining());
        let held: Vec<_> = (0..3).map(|key| put(key, VALUE)).collect();
        for key in 3..32 {
            let _ = put(key, VALUE);
        }
        assert_eq!(charged(), cache.used_bytes());

        let before = charged();
        let hash = H256::repeat_byte(1);
        let snap = Snapshot { finalized_number: 9, ..Snapshot::initial(&[0; 32], 0) };
        cache.put_finalized_block_hash(1, &hash);
        let _ = put(32, 2 * VALUE);
        assert_eq!(cache.block_hash(1, &snap), Some(hash));
        assert!(charged() < before + 4096 && charged() == cache.used_bytes());
        drop(held);
        assert_eq!(charged(), cache.used_bytes());
        assert!(charged() < widen(VALUE));
    }

    #[test]
    fn the_cache_fills_only_room_its_budget_holds_free() {
        let memory = Arc::new(Budget::try_new(1 << 20).unwrap());
        let request = memory.charge(1 << 20).unwrap();
        let cache = ReadCache::new(&memory, 1 << 20, SeedableRandomState::fixed());
        let hash = H256::repeat_byte(1);
        let snap = Snapshot { finalized_number: 9, ..Snapshot::initial(&[0; 32], 0) };
        cache.put_finalized_block_hash(1, &hash);
        assert_eq!(cache.block_hash(1, &snap), None);
        drop(request);
        cache.put_finalized_block_hash(1, &hash);
        assert_eq!(cache.block_hash(1, &snap), Some(hash));
    }
}
