//! Sharded LRU storage with one byte budget across all shards.

use core::hash::{BuildHasher as _, BuildHasherDefault, Hash, Hasher};
use std::hash::DefaultHasher;
use std::sync::Arc;

use parking_lot::Mutex;
use schnellru::LruMap;
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_core::merkle::StorageBytes;
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};

use crate::cast;

/// The shard count of the value cache and the native frame cache. Map locks never cover file I/O or
/// decompression, and `Cache` and `Values` enforce a shared global byte budget with clock-hand
/// eviction so oversized entries such as large `PageIndex` sections or `:code` blobs stay resident
/// beside small entries without exceeding their total byte budgets.
pub(crate) const CACHE_SHARDS: usize = 32;

/// The cache budget's shares, one for each of its owners.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Shares {
    /// redb's page cache.
    pub redb: u64,
    /// The native file sections.
    pub native: u64,
    /// The storage values and rebuilt trie nodes.
    pub values: u64,
}

/// Half for redb and a quarter for each of the others; the remainder keeps even zero and tiny
/// budgets exact.
pub(crate) fn split(bytes: u64) -> Shares {
    let (redb, native) = (bytes / 2, bytes / 4);
    Shares { redb, native, values: bytes - redb - native }
}

/// The heap bytes an entry's key or value owns beyond its slot in the table, which `on_grow`
/// charges.
pub trait Resident {
    /// Returns the heap charge beyond the table slot.
    fn bytes(&self) -> usize;

    /// The part of [`Resident::bytes`] that a [`Lease`] holds, so that removal leaves it charged
    /// until the last reader drops the value.
    fn leased(&self) -> usize {
        0
    }
}

impl Resident for H256 {
    fn bytes(&self) -> usize {
        0
    }
}

impl Resident for Key {
    fn bytes(&self) -> usize {
        0
    }
}

impl Resident for Vec<u8> {
    fn bytes(&self) -> usize {
        self.capacity()
    }
}

/// Arc's two reference counts and allocation padding, which belong to the cache owner.
pub(crate) const SHARED_OVERHEAD: usize = 3 * size_of::<usize>() - 1;

/// The bytes a shared allocation of `length` bytes owns.
pub(crate) fn shared(length: usize) -> usize {
    length.saturating_add(SHARED_OVERHEAD)
}

/// Checked decoded bytes, an `ArrayIndex` with its parsed offsets, or a prepared Keys dictionary.
#[derive(Clone)]
pub(crate) enum Frame {
    Payload { bytes: Arc<[u8]>, runs: Option<Arc<[crate::file::raw::paged::Header]>> },
    ArrayIndex(crate::file::raw::paged::ArrayIndex),
    Dictionary(Arc<zstd::zstd_safe::DDict<'static>>),
}

impl Frame {
    pub(crate) fn payload(self) -> (Arc<[u8]>, Option<Arc<[crate::file::raw::paged::Header]>>) {
        match self {
            Self::Payload { bytes, runs } => (bytes, runs),
            // reason: payload and PageIndex roles are inserted only as decoded bytes.
            Self::ArrayIndex(_) | Self::Dictionary(_) => unreachable!("a decoded payload"),
        }
    }

    fn runs_len(runs: Option<&Arc<[crate::file::raw::paged::Header]>>) -> usize {
        match runs {
            Some(runs) => size_of_val::<[_]>(runs),
            None => 0,
        }
    }
}

impl Resident for Frame {
    fn bytes(&self) -> usize {
        match self {
            Self::Payload { bytes, runs } => {
                let headers = match runs {
                    Some(_) => shared(Self::runs_len(runs.as_ref())),
                    None => 0,
                };
                shared(bytes.len()).saturating_add(headers)
            }
            Self::ArrayIndex(arrays) => arrays.allocated(),
            Self::Dictionary(dictionary) => {
                shared(size_of_val(&**dictionary)).saturating_add(dictionary.sizeof())
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Role {
    Payload,
    /// A paged region's `PageIndex`, which only a paged reader's open inserts, once the index
    /// passed its check, so a later open of the region takes it checked.
    PageIndex,
    /// A paged region's checked `ArrayIndex` and parsed offsets.
    ArrayIndex,
    /// A file's Keys dictionary, held as its prepared decoder dictionary.
    Dictionary,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct Key {
    hash: H256,
    file_bytes: u64,
    role: Role,
    offset: u64,
    bytes: u32,
    crc: u32,
}

/// Raises a cache's charge to `bytes` from room its budget holds free. A cache keeps what it
/// has taken and evicts its own entries first, so it never takes room from other owners.
pub fn cover(held: &mut Charge, bytes: usize) -> bool {
    let more = bytes.saturating_sub(held.bytes());
    if more == 0 {
        return true;
    }
    let charged = match held.budget() {
        Some(budget) => budget.charge_spare(more),
        None => return true,
    };
    match charged {
        Some(charge) => {
            held.absorb(charge);
            true
        }
        None => false,
    }
}

/// Bytes of a cached value that readers may hold after its entry is gone.
#[clippy::has_significant_drop]
#[derive(Debug)]
pub struct Lease {
    budget: Arc<SharedBudget>,
    bytes: u64,
}

impl Drop for Lease {
    fn drop(&mut self) {
        let _operation_guard = self.budget.operation();
        self.budget.adjust_fixed(self.bytes, 0);
        self.budget.release(self.bytes);
    }
}

/// A cache's account with the process budget. It holds what the cache uses, and during an
/// operation also what the operation has freed, so that eviction makes room for the insertion.
trait Account: Send + Sync {
    fn enter(&self);

    /// Whether the account holds `bytes` in all, which it takes from room that the budget holds free.
    fn cover(&self, bytes: u64) -> bool;

    /// Ends an operation. The last one returns what the cache does not use.
    fn leave(&self, used: &dyn Fn() -> u64);
}

struct Held {
    charge: Charge,
    operations: usize,
}

impl Account for Mutex<Held> {
    fn enter(&self) {
        self.lock().operations += 1;
    }

    fn cover(&self, bytes: u64) -> bool {
        usize::try_from(bytes).is_ok_and(|bytes| cover(&mut self.lock().charge, bytes))
    }

    fn leave(&self, used: &dyn Fn() -> u64) {
        let mut held = self.lock();
        held.operations -= 1;
        if held.operations == 0 {
            // reason: every byte in use was covered as a usize.
            let used = usize::try_from(used()).expect("the bytes in use fit usize");
            let unused = held.charge.bytes().saturating_sub(used);
            held.charge.shrink(unused);
        }
    }
}

/// Keeps what the cache frees in its account until the last operation ends.
#[clippy::has_significant_drop]
struct Operation<'budget>(&'budget SharedBudget);

impl Drop for Operation<'_> {
    fn drop(&mut self) {
        if let Some(account) = &self.0.account {
            account.leave(&|| self.0.used());
        }
    }
}

/// Accounts payload and peak table storage across independently locked shards.
#[derive(Default)]
#[expect(
    clippy::disallowed_types,
    reason = "standalone counters shared across independently locked shards"
)]
pub struct SharedBudget {
    capacity: u64,
    table_cap: Option<u64>,
    /// `None` for a cache of fixed size.
    account: Option<Box<dyn Account>>,
    used: core::sync::atomic::AtomicU64,
    /// The used bytes that evicting every entry leaves: tables, and leases that no entry holds.
    fixed: core::sync::atomic::AtomicU64,
    cursor: core::sync::atomic::AtomicUsize,
}

impl core::fmt::Debug for SharedBudget {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("SharedBudget").field("capacity", &self.capacity).finish_non_exhaustive()
    }
}

impl SharedBudget {
    /// Bytes charged to entries, tables and in-progress admissions.
    pub fn used(&self) -> u64 {
        // reason: only the atomic total is observed.
        self.used.load(core::sync::atomic::Ordering::Relaxed)
    }

    fn free(&self) -> u64 {
        self.capacity.saturating_sub(self.used())
    }

    fn operation(&self) -> Operation<'_> {
        if let Some(account) = &self.account {
            account.enter();
        }
        Operation(self)
    }

    /// Whether emptying every shard could make room for a payload of `bytes`.
    fn attainable(&self, bytes: u64) -> bool {
        // reason: the precheck needs only atomic visibility of the bytes that eviction leaves.
        let fixed = self.fixed.load(core::sync::atomic::Ordering::Relaxed);
        fixed.checked_add(bytes).is_some_and(|total| total <= self.capacity && self.cover(total))
    }

    fn cover(&self, bytes: u64) -> bool {
        self.account.as_ref().is_none_or(|account| account.cover(bytes))
    }

    fn try_reserve(&self, bytes: u64) -> bool {
        if bytes == 0 {
            return true;
        }
        // reason: exact byte-budget accounting only needs atomicity on `used`, not inter-thread ordering.
        let mut current = self.used.load(core::sync::atomic::Ordering::Relaxed);
        // Bound: CAS retries only on concurrent `used` updates.
        loop {
            let Some(next) = current.checked_add(bytes) else { return false };
            if next > self.capacity {
                return false;
            }
            // reason: CAS enforces `used <= capacity` without needing cross-thread happens-before edges.
            match self.used.compare_exchange_weak(
                current,
                next,
                core::sync::atomic::Ordering::Relaxed,
                core::sync::atomic::Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(observed) => current = observed,
            }
        }
        let covered = self.cover(current + bytes);
        if !covered {
            self.release(bytes);
        }
        covered
    }

    fn release(&self, bytes: u64) {
        if bytes > 0 {
            // reason: releasing previously reserved bytes only maintains the `used` counter.
            let _ = self.used.fetch_sub(bytes, core::sync::atomic::Ordering::Relaxed);
        }
    }

    fn adjust_fixed(&self, old: u64, new: u64) {
        if old != new {
            // reason: a standalone counter, whose changes each have one owner.
            let _ =
                self.fixed.fetch_add(new.wrapping_sub(old), core::sync::atomic::Ordering::Relaxed);
        }
    }

    fn next_shard(&self, count: usize) -> usize {
        // reason: rotating eviction cursor is a best-effort hint and needs no cross-thread ordering.
        self.cursor.fetch_add(1, core::sync::atomic::Ordering::Relaxed) % count
    }
}

/// Per-shard limiter accounting payload and table growth against one shared `SharedBudget`.
#[derive(Debug)]
pub(crate) struct ShardBytes<T> {
    state: T,
    budget: Arc<SharedBudget>,
    payload: u64,
    /// The part of `payload` that leases hold.
    leased: u64,
    table: u64,
    reserved: u64,
}

impl<T> ShardBytes<T> {
    fn payload(&self) -> u64 {
        self.payload
    }

    fn new(budget: Arc<SharedBudget>, state: T) -> Self {
        Self { state, budget, payload: 0, leased: 0, table: 0, reserved: 0 }
    }

    fn take_budget(&mut self, bytes: u64) -> bool {
        if self.reserved >= bytes {
            self.reserved -= bytes;
            return true;
        }
        let extra = bytes - self.reserved;
        if !self.budget.try_reserve(extra) {
            return false;
        }
        self.reserved = 0;
        true
    }

    fn release_reserved(&mut self) {
        let unused = self.reserved;
        self.reserved = 0;
        self.budget.release(unused);
    }

    fn reconcile(&mut self, memory_usage: usize, actual_payload: u64, actual_leased: u64) {
        let actual_table = cast::widen_usize_to_u64(memory_usage);
        let old_total = self.payload - self.leased + self.table + self.reserved;
        let new_total = actual_payload - actual_leased + actual_table;
        self.budget.adjust_fixed(self.table + actual_leased, actual_table + self.leased);
        self.payload = actual_payload;
        self.leased = actual_leased;
        self.table = actual_table;
        self.reserved = 0;
        if old_total > new_total {
            self.budget.release(old_total - new_total);
        }
    }
}

impl<K: PoolKey, V: Resident> schnellru::Limiter<K, V> for ShardBytes<K::State> {
    type KeyToInsert<'insert> = K;
    type LinkType = u32;

    fn is_over_the_limit(&self, _: usize) -> bool {
        false
    }

    fn on_insert(&mut self, _: usize, key: K, value: V) -> Option<(K, V)> {
        let bytes = cast::widen_usize_to_u64(key.bytes() + value.bytes());
        let leased = cast::widen_usize_to_u64(value.leased());
        if !self.take_budget(bytes - leased) {
            return None;
        }
        self.payload += bytes;
        self.leased += leased;
        self.budget.adjust_fixed(leased, 0);
        Some((key, value))
    }

    fn on_replace(
        &mut self,
        _: usize,
        old_key: &mut K,
        new_key: K,
        old_value: &mut V,
        new_value: &mut V,
    ) -> bool {
        let old_bytes = cast::widen_usize_to_u64(old_key.bytes() + old_value.bytes());
        let new_bytes = cast::widen_usize_to_u64(new_key.bytes() + new_value.bytes());
        let old_leased = cast::widen_usize_to_u64(old_value.leased());
        let new_leased = cast::widen_usize_to_u64(new_value.leased());
        let (old_own, new_own) = (old_bytes - old_leased, new_bytes - new_leased);
        if !self.take_budget(new_own.saturating_sub(old_own)) {
            return false;
        }
        self.budget.release(old_own.saturating_sub(new_own));
        *old_key = new_key;
        self.payload = self.payload - old_bytes + new_bytes;
        self.leased = self.leased - old_leased + new_leased;
        self.budget.adjust_fixed(new_leased, old_leased);
        true
    }

    fn on_removed(&mut self, key: &mut K, value: &mut V) {
        let bytes = cast::widen_usize_to_u64(key.bytes() + value.bytes());
        let leased = cast::widen_usize_to_u64(value.leased());
        self.payload -= bytes;
        self.leased -= leased;
        self.budget.adjust_fixed(0, leased);
        self.budget.release(bytes - leased);
    }

    fn on_cleared(&mut self) {
        let freed = self.payload - self.leased;
        self.budget.adjust_fixed(0, self.leased);
        self.payload = 0;
        self.leased = 0;
        self.budget.release(freed);
    }

    fn on_grow(&mut self, new_memory_usage: usize) -> bool {
        // schnellru grows with old and new tables plus one u32 remapping slot per old bucket.
        // Three new allocations bound that peak, and the insertion returns all but the new table.
        let new_table = cast::widen_usize_to_u64(new_memory_usage);
        let Some(peak) = new_table.checked_mul(3) else { return false };
        if self.table != 0 && self.budget.table_cap.is_some_and(|cap| peak > cap) {
            return false;
        }
        if !self.take_budget(peak - self.table) {
            return false;
        }
        self.budget.adjust_fixed(self.table, new_table);
        self.reserved += peak - new_table;
        self.table = new_table;
        true
    }
}

/// Reconcile a refused insertion, since schnellru may consume the payload without
/// calling `on_removed` when its first allocation fails.
fn insert_reserved<K: PoolKey, V: Resident, S: core::hash::BuildHasher>(
    map: &mut Map<K, V, S>,
    reserved: u64,
    key: K,
    value: V,
) -> bool {
    map.limiter_mut().reserved += reserved;
    if map.insert(key, value) {
        map.limiter_mut().release_reserved();
        return true;
    }
    let table = map.memory_usage();
    let payload = map
        .iter()
        .map(|(held, entry)| cast::widen_usize_to_u64(held.bytes() + entry.bytes()))
        .sum();
    let leased = map.iter().map(|(_, entry)| cast::widen_usize_to_u64(entry.leased())).sum();
    map.limiter_mut().reconcile(table, payload, leased);
    false
}

fn pop_until_reserved<K: PoolKey, V: Resident, S: core::hash::BuildHasher>(
    map: &mut Map<K, V, S>,
    budget: &SharedBudget,
    needed: u64,
) -> bool {
    // Bound: each pop removes one entry from this shard until `needed` reserves or the shard empties.
    while map.pop_oldest().is_some() {
        if budget.try_reserve(needed) {
            return true;
        }
    }
    false
}

type Map<K, V, S> = LruMap<K, V, ShardBytes<<K as PoolKey>::State>, S>;

/// Keys select the state kept under each shard lock alongside its map.
pub trait PoolKey: Resident + Hash + PartialEq {
    /// Use `()` for immutable key spaces.
    type State: Default;
}

impl PoolKey for Key {
    type State = ();
}

impl PoolKey for H256 {
    type State = ();
}

impl PoolKey for u64 {
    type State = Option<[u8; BLOCK_BYTES]>;
}

type Shard<K, V, S> = Mutex<Map<K, V, S>>;

/// Byte-bounded LRU shards. Eviction holds only one shard lock at a time.
pub struct SharedPool<K: PoolKey, V: Resident, S> {
    nodes: Vec<Shard<K, V, S>>,
    first_table: u64,
    budget: Arc<SharedBudget>,
}

impl<K: PoolKey, V: Resident, S> core::fmt::Debug for SharedPool<K, V, S> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("SharedPool")
            .field("budget", &self.budget)
            .field("shards", &self.nodes.len())
            .finish()
    }
}

impl<K: PoolKey, V: Resident, S: core::hash::BuildHasher + Clone> SharedPool<K, V, S> {
    /// Deducts shard storage from `bytes`. The optional per-shard cap limits table
    /// growth after the first allocation, leaving room for large payloads.
    pub fn with_hasher(bytes: u64, count: usize, table_cap: Option<u64>, hasher: S) -> Self {
        Self::with_account(bytes, count, table_cap, hasher, None)
    }

    /// As [`SharedPool::with_hasher`], taking what the entries and tables use from room that
    /// `memory` holds free.
    pub fn within(
        memory: &Arc<Budget>,
        bytes: u64,
        count: usize,
        table_cap: Option<u64>,
        hasher: S,
    ) -> Self {
        let charge = memory.charge(0).expect("a budget admits an empty charge");
        let account = Box::new(Mutex::new(Held { charge, operations: 0 }));
        Self::with_account(bytes, count, table_cap, hasher, Some(account))
    }

    /// Shared accounting, excluding the fixed shard headers.
    pub fn budget(&self) -> &SharedBudget {
        &self.budget
    }

    /// Total heap bytes owned by keys and values.
    pub fn payload(&self) -> u64 {
        self.nodes.iter().map(|shard| shard.lock().limiter().payload()).sum()
    }

    /// Reserves `bytes` for a value that readers may hold after its entry is evicted.
    pub fn lease(&self, bytes: usize) -> Option<Lease> {
        let leased = cast::widen_usize_to_u64(bytes);
        let _operation_guard = self.budget.operation();
        if !self.budget.try_reserve(leased) && !self.evict_for(leased) {
            return None;
        }
        self.budget.adjust_fixed(0, leased);
        Some(Lease { budget: Arc::clone(&self.budget), bytes: leased })
    }

    /// Returns a copy of a resident value and promotes the entry.
    pub fn lookup(&self, index: usize, key: &K) -> Option<V>
    where
        V: Clone,
    {
        self.nodes.get(index)?.lock().get(key).cloned()
    }

    /// Looks up a borrowed key by its map hash and promotes the matching entry.
    pub fn lookup_by_hash<F: FnMut(&K, &V) -> bool>(
        &self,
        index: usize,
        hash: u64,
        matches: F,
    ) -> Option<V>
    where
        V: Clone,
    {
        self.nodes.get(index)?.lock().get_by_hash(hash, matches).cloned()
    }

    /// Removes an entry, returning its byte charge to the pool.
    pub fn remove(&self, index: usize, key: &K) {
        if let Some(shard) = self.nodes.get(index) {
            let _operation_guard = self.budget.operation();
            let _ = shard.lock().remove(key);
        }
    }

    /// Replaces a cached value, removing the old entry even if the new one cannot fit.
    pub fn replace(&self, index: usize, key: &K, value: &V)
    where
        K: Clone,
        V: Clone,
    {
        self.admit(
            index,
            |shard| {
                let _ = shard.remove(key);
                Some((key.bytes() + value.bytes() - value.leased(), ()))
            },
            |()| (key.clone(), value.clone()),
        );
    }

    // Recheck identity and charge under the lock after eviction, since the head can advance.
    pub(crate) fn admit<
        T,
        F: FnMut(&mut Map<K, V, S>) -> Option<(usize, T)>,
        G: FnOnce(T) -> (K, V),
    >(
        &self,
        index: usize,
        mut prepare: F,
        make: G,
    ) {
        let Some(shard) = self.nodes.get(index) else { return };
        let _operation_guard = self.budget.operation();
        let mut reserved: u64 = 0;
        for attempt in 0..=2_u8 {
            let mut state = shard.lock();
            let Some((bytes, input)) = prepare(&mut state) else {
                self.budget.release(reserved);
                return;
            };
            let mut needed = cast::widen_usize_to_u64(bytes);
            if state.limiter().table == 0 {
                needed = needed.saturating_add(self.first_table);
            }
            if self.budget.try_reserve(needed.saturating_sub(reserved)) {
                let (key, value) = make(input);
                let _ = insert_reserved(&mut state, reserved.max(needed), key, value);
                return;
            }
            self.budget.release(reserved);
            drop(state);
            if attempt == 2 || !self.evict_for(needed) {
                return;
            }
            reserved = needed;
        }
    }

    fn with_account(
        bytes: u64,
        count: usize,
        table_cap: Option<u64>,
        hasher: S,
        account: Option<Box<dyn Account>>,
    ) -> Self {
        assert!(count > 0, "a cache needs at least one shard");
        let headers = cast::widen_usize_to_u64(count.saturating_mul(size_of::<Shard<K, V, S>>()));
        let capacity = bytes.saturating_sub(headers);
        let budget =
            Arc::new(SharedBudget { capacity, table_cap, account, ..SharedBudget::default() });
        let count = if bytes < headers { 0 } else { count };
        let nodes = core::iter::repeat_n(hasher, count)
            .map(|shard_hasher| {
                Mutex::new(LruMap::with_hasher(
                    ShardBytes::new(Arc::clone(&budget), K::State::default()),
                    shard_hasher,
                ))
            })
            .collect();
        // Reserve the first table with its payload. A refused first allocation consumes
        // the value, whereas later growth can always evict in place.
        let first = (0..usize::BITS)
            .map(|shift| {
                Map::<K, V, S>::memory_usage_for_memory_budget(1_usize.unbounded_shl(shift))
            })
            .find(|&size| size != 0)
            .expect("one table fits in the address space");
        Self { nodes, first_table: 3 * cast::widen_usize_to_u64(first), budget }
    }

    fn evict_for(&self, needed: u64) -> bool {
        if !self.budget.attainable(needed) {
            return false;
        }
        if self.budget.try_reserve(needed) {
            return true;
        }
        let count = self.nodes.len();
        let first = self.budget.next_shard(count);
        let (before, after) =
            self.nodes.split_at_checked(first).expect("the clock hand is within the shard count");
        // Prefer one donor that can cover the entry before emptying smaller shards.
        for minimum in [needed, 0] {
            for shard in after.iter().chain(before) {
                let mut entries = shard.lock();
                if entries.limiter().payload >= minimum
                    && pop_until_reserved(&mut entries, &self.budget, needed)
                {
                    return true;
                }
            }
        }
        self.budget.try_reserve(needed)
    }
}

type FramePool = SharedPool<Key, Frame, BuildHasherDefault<DefaultHasher>>;

pub(crate) struct Cache {
    pool: FramePool,
    preparing: [Mutex<()>; CACHE_SHARDS],
}

impl Cache {
    pub(crate) fn new(bytes: u64) -> Self {
        Self {
            pool: FramePool::with_hasher(bytes, CACHE_SHARDS, None, BuildHasherDefault::new()),
            preparing: core::array::from_fn(|_| Mutex::new(())),
        }
    }

    /// Takes the admitted value, or initializes it while the key's preparation slot is held.
    /// Colliding keys serialize only their cold initialization; a disabled cache keeps the
    /// result with its reader. The stall is one bounded section read and preparation for each
    /// preceding cold initializer on the same shard, with no map guard held over that work.
    pub(crate) fn or_insert<F: FnOnce() -> Result<Frame, crate::StoreError>>(
        cache: Option<(&Self, &crate::File)>,
        role: Role,
        offset: u64,
        bytes: u32,
        crc: u32,
        initialize: F,
    ) -> Result<Frame, crate::StoreError> {
        let Some((cache, file)) = cache else { return initialize() };
        let key = Self::key(file, role, offset, bytes, crc);
        let index = Self::shard(&key);
        if cache.pool.nodes.is_empty() {
            return initialize();
        }
        if let Some(value) = cache.pool.lookup(index, &key) {
            return Ok(value);
        }
        let _preparing_guard =
            cache.preparing.get(index).expect("the index is below CACHE_SHARDS").lock();
        if let Some(value) = cache.pool.lookup(index, &key) {
            return Ok(value);
        }
        let value = initialize()?;
        cache.share(file, role, offset, bytes, crc, &value);
        Ok(value)
    }

    /// The file bytes the shards' eviction counts, as `ShardBytes` estimates them.
    pub(crate) fn payload(&self) -> u64 {
        self.pool.payload()
    }

    pub(crate) fn get(
        &self,
        file: &crate::File,
        role: Role,
        offset: u64,
        bytes: u32,
        crc: u32,
    ) -> Option<Frame> {
        let key = Self::key(file, role, offset, bytes, crc);
        self.pool.lookup(Self::shard(&key), &key)
    }

    /// Inserts `value` itself, a share of a frame its reader already owns.
    pub(crate) fn share(
        &self,
        file: &crate::File,
        role: Role,
        offset: u64,
        bytes: u32,
        crc: u32,
        value: &Frame,
    ) {
        let key = Self::key(file, role, offset, bytes, crc);
        self.pool.admit(
            Self::shard(&key),
            |shard| {
                if shard.peek(&key).is_some() {
                    return None;
                }
                Some((value.bytes(), ()))
            },
            |()| (key, value.clone()),
        );
    }

    fn key(file: &crate::File, role: Role, offset: u64, bytes: u32, crc: u32) -> Key {
        Key { hash: file.hash(), file_bytes: file.bytes(), role, offset, bytes, crc }
    }

    fn shard(key: &Key) -> usize {
        usize::from(key.hash.0[0] ^ key.offset.to_le_bytes()[0]) & (CACHE_SHARDS - 1)
    }
}

/// A storage entry at a block or at the advancing head: the block's hash fixes its header, the
/// header its state root, and the root every main and child value and absence.
/// The length of a block hash.
const BLOCK_BYTES: usize = crate::block::HASH_BYTES;

/// The length of a stored length.
const LENGTH_BYTES: usize = 4;

const ABSENT: u8 = 0;
const CHILD: u8 = 1;
const PRESENT: u8 = 2;
const HASHED: u8 = 4;
const HEAD: u8 = 8;
/// A rebuilt trie node, whose entry is this tag, its hash and its bytes.
const NODE: u8 = 16;
const OUTCOME_MASK: u8 = PRESENT | HASHED;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Scope<'bytes> {
    Head,
    Block(&'bytes [u8; BLOCK_BYTES]),
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct KeyIdentity<'bytes> {
    child: Option<&'bytes [u8]>,
    key: &'bytes [u8],
}

impl Hash for KeyIdentity<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self.child {
            None => state.write_u8(0),
            Some(child) => {
                state.write_u8(1);
                state.write_usize(child.len());
                state.write(child);
            }
        }
        state.write(self.key);
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct EntryKey<'bytes> {
    scope: Scope<'bytes>,
    target: KeyIdentity<'bytes>,
}

impl EntryKey<'_> {
    /// The byte length of an entry holding this key and a value of `value` bytes.
    #[inline]
    fn charge(&self, value: usize) -> usize {
        let scope = match self.scope {
            Scope::Head => 0,
            Scope::Block(_) => BLOCK_BYTES,
        };
        let child = match self.target.child {
            None => 0,
            Some(child) => LENGTH_BYTES + child.len(),
        };
        1 + scope + child + LENGTH_BYTES + self.target.key.len() + value
    }

    /// Packs this key and `outcome` into one exact-size allocation: a tag naming scope, child and
    /// outcome, optional 32-byte block hash, optional child length and bytes, key length and
    /// bytes, then value bytes.
    fn encode(&self, outcome: Option<&StorageBytes<&[u8]>>) -> Box<[u8]> {
        let (outcome_bits, value) = match outcome {
            None => (ABSENT, &[][..]),
            Some(&StorageBytes { hashed: false, bytes: value }) => (PRESENT, value),
            Some(&StorageBytes { hashed: true, bytes: value }) => (HASHED, value),
        };
        let head_bit = match self.scope {
            Scope::Head => HEAD,
            Scope::Block(_) => 0,
        };
        let child_bit = match self.target.child {
            None => 0,
            Some(_) => CHILD,
        };
        let mut entry = Vec::with_capacity(self.charge(value.len()));
        entry.push(head_bit | child_bit | outcome_bits);
        if let Scope::Block(block) = self.scope {
            entry.extend_from_slice(block);
        }
        // reason: SCALE bounds a storage key's length, a child trie's storage key included, by u32.
        if let Some(child) = self.target.child {
            entry.extend_from_slice(
                &u32::try_from(child.len()).expect("a child key length fits u32").to_le_bytes(),
            );
            entry.extend_from_slice(child);
        }
        entry.extend_from_slice(
            &u32::try_from(self.target.key.len()).expect("a key length fits u32").to_le_bytes(),
        );
        entry.extend_from_slice(self.target.key);
        entry.extend_from_slice(value);
        entry.into_boxed_slice()
    }
}

/// A length an entry stores.
#[inline]
fn stored(length: [u8; LENGTH_BYTES]) -> usize {
    cast::widen_u32_to_usize(u32::from_le_bytes(length))
}

/// Whether `entry` carries `expected`'s exact scope, child and key.
#[inline]
fn matches(entry: &[u8], expected: &EntryKey<'_>) -> bool {
    let Some((&tag, rest)) = entry.split_first() else { return false };
    let expected_flags = match expected.scope {
        Scope::Head => HEAD,
        Scope::Block(_) => 0,
    } | match expected.target.child {
        None => 0,
        Some(_) => CHILD,
    };
    if tag & (HEAD | CHILD | NODE) != expected_flags {
        return false;
    }
    let rest = match expected.scope {
        Scope::Head => rest,
        Scope::Block(block) => {
            let Some((stored, rest)) = rest.split_first_chunk::<BLOCK_BYTES>() else {
                return false;
            };
            if stored != block {
                return false;
            }
            rest
        }
    };
    let rest = match expected.target.child {
        None => rest,
        Some(child) => {
            let Some((length, rest)) = rest.split_first_chunk::<LENGTH_BYTES>() else {
                return false;
            };
            let Some((stored, rest)) = rest.split_at_checked(stored(*length)) else {
                return false;
            };
            if stored != child {
                return false;
            }
            rest
        }
    };
    let Some((length, rest)) = rest.split_first_chunk::<LENGTH_BYTES>() else { return false };
    let Some((key, _)) = rest.split_at_checked(stored(*length)) else { return false };
    key == expected.target.key
}

/// The node `entry` holds, if it is the one `hash` names.
#[inline]
fn node_of<'entry>(entry: &'entry [u8], hash: &H256) -> Option<&'entry [u8]> {
    let (&tag, rest) = entry.split_first()?;
    let (stored, node) = rest.split_at_checked(H256::len_bytes())?;
    if tag == NODE && stored == hash.as_bytes() { Some(node) } else { None }
}

/// The outcome of `entry` whose key already matched `expected`.
#[inline]
fn outcome_after<'entry>(
    entry: &'entry [u8],
    expected: &EntryKey<'_>,
) -> Option<StorageBytes<&'entry [u8]>> {
    let tag = *entry.first().expect("a matched entry holds its tag");
    match tag & OUTCOME_MASK {
        ABSENT => None,
        outcome => {
            let value =
                entry.get(expected.charge(0)..).expect("a matched entry holds its key header");
            Some(StorageBytes { hashed: outcome == HASHED, bytes: value })
        }
    }
}

impl Resident for u64 {
    fn bytes(&self) -> usize {
        0
    }
}

impl Resident for Box<[u8]> {
    fn bytes(&self) -> usize {
        self.len()
    }
}

/// A shard map's hasher: an entry's key is the hash its lookup computed.
#[derive(Default)]
struct Computed(u64);

impl Hasher for Computed {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.0 = self.0.rotate_left(8) ^ u64::from(*byte);
        }
    }

    fn write_u64(&mut self, i: u64) {
        self.0 = i;
    }
}

/// One shard of the value cache: the block hash whose `Scope::Head` entries are valid in this
/// shard, plus the bounded LRU holding both current-head and non-head block-scoped entries.
type ValueEntries = Map<u64, Box<[u8]>, BuildHasherDefault<Computed>>;

/// Entries keyed by their hash, one entry per hash: a later entry with an equal hash replaces the
/// earlier, and a lookup confirms the key it finds.
type ValueShard = Mutex<ValueEntries>;

// reason: hashbrown places an entry by the hash's low bits and tags it with the top seven, so the
// shard takes the bits beneath the tag.
const SHARD_SHIFT: u32 = 64 - 7 - CACHE_SHARDS.trailing_zeros();
const _: () = assert!(
    CACHE_SHARDS.is_power_of_two() && CACHE_SHARDS <= 256,
    "the shard count is a power of two and its index fits in a byte",
);

struct PendingWrite {
    shard: usize,
    hash: u64,
    item: u32,
}

/// Storage values shared by every State of the store. Entries at the current best head carry no
/// block hash and move forward across imported blocks via `advance`, updating keys written by each
/// block in place and clearing on re-organisations; reads at other blocks use block-scoped entries
/// in the same bounded shards. So do the trie nodes rebuilt from a historical state's rows, without
/// which a proof walking down from a root would rebuild each subtree again; the head's nodes are
/// its tries' in memory and never enter. Guards span no I/O and nothing escapes them.
pub(crate) struct Values {
    pool: SharedPool<u64, Box<[u8]>, BuildHasherDefault<Computed>>,
    select: crate::SeedableRandomState,
}

impl Values {
    pub(crate) fn new(bytes: u64, select: crate::SeedableRandomState) -> Self {
        Self {
            pool: SharedPool::with_hasher(bytes, CACHE_SHARDS, None, BuildHasherDefault::new()),
            select,
        }
    }

    /// Lends the cached outcome at `(block, child, key)` to `receive` without copying value bytes:
    /// `None` on a miss. Callers keep `receive` free of I/O and cache re-entry.
    pub(crate) fn with<T, F: FnMut(Option<StorageBytes<&[u8]>>) -> T>(
        &self,
        block: &[u8; BLOCK_BYTES],
        child: Option<&[u8]>,
        key: &[u8],
        receive: &mut F,
    ) -> Option<T> {
        let target = KeyIdentity { child, key };
        let key_hash = self.key_hash(&target);
        let mut shard = self.shard_by_hash(key_hash)?.lock();
        let outcome = Self::lookup(&mut shard, self.select, block, &target, key_hash)?;
        Some(receive(outcome))
    }

    /// Whether `(block, child, key)` holds a value, without copying value bytes on a cache hit.
    pub(crate) fn exists(
        &self,
        block: &[u8; BLOCK_BYTES],
        child: Option<&[u8]>,
        key: &[u8],
    ) -> Option<bool> {
        self.with(block, child, key, &mut |outcome| outcome.is_some())
    }

    /// The Blake2-256 digest of `(block, child, key)` without copying value bytes on a hit.
    /// A miss returns `None` and a cached absence returns `Some(None)`.
    #[expect(
        clippy::option_option,
        reason = "a miss and a cached absence differ, and the reader matches both"
    )]
    pub(crate) fn value_hash(
        &self,
        block: &[u8; BLOCK_BYTES],
        child: Option<&[u8]>,
        key: &[u8],
    ) -> Option<Option<H256>> {
        self.with(block, child, key, &mut |outcome| {
            outcome.map(|value| BlakeTwo256::hash(value.bytes))
        })
    }

    /// Caches a successful read's outcome unless already resident or oversized; evicts before it
    /// allocates, so the global cache budget is never exceeded.
    pub(crate) fn insert(
        &self,
        block: &[u8; BLOCK_BYTES],
        child: Option<&[u8]>,
        key: &[u8],
        outcome: Option<&StorageBytes<&[u8]>>,
    ) {
        let target = KeyIdentity { child, key };
        let key_hash = self.key_hash(&target);
        self.pool.admit(
            Self::shard_index(key_hash),
            |entries| {
                let (scope, hash) = Self::scope_and_hash(entries, self.select, block, key_hash);
                let entry = EntryKey { scope, target };
                if entries.peek_by_hash(hash, |_, bytes| matches(bytes, &entry)).is_some() {
                    return None;
                }
                let value_len = match outcome {
                    None => 0,
                    Some(value) => value.bytes.len(),
                };
                Some((entry.charge(value_len), (hash, entry)))
            },
            |(hash, entry)| (hash, entry.encode(outcome)),
        );
    }

    /// Lends the rebuilt trie node that `hash` names to `receive`, which stays free of I/O and
    /// cache re-entry: `None` on a miss.
    pub(crate) fn with_node<T, F: FnOnce(&[u8]) -> T>(&self, hash: &H256, receive: F) -> Option<T> {
        let key = self.select.hash_one(hash);
        let mut shard = self.shard_by_hash(key)?.lock();
        let entry = shard.get_by_hash(key, |_, entry| node_of(entry, hash).is_some())?;
        node_of(entry, hash).map(receive)
    }

    /// Caches a rebuilt trie node under its hash unless already resident or oversized.
    pub(crate) fn insert_node(&self, hash: &H256, node: &[u8]) {
        let key = self.select.hash_one(hash);
        self.pool.admit(
            Self::shard_index(key),
            |entries| {
                if entries.get_by_hash(key, |_, entry| node_of(entry, hash).is_some()).is_some() {
                    return None;
                }
                Some((1 + H256::len_bytes() + node.len(), ()))
            },
            |()| (key, [&[NODE][..], hash.as_bytes(), node].concat().into_boxed_slice()),
        );
    }

    /// The bytes the shards' eviction counts.
    pub(crate) fn payload(&self) -> u64 {
        self.pool.payload()
    }

    /// Advances the cached head from `parent` to `next` using `next`'s canonical `changes`.
    /// Cached entries written by `next` are updated in place (or evicted if oversized); all other
    /// head entries remain valid. If a shard's head does not match `parent`, it clears before
    /// switching to `next`, so no stale entry can ever be observed.
    pub(crate) fn advance(
        &self,
        parent: &[u8; BLOCK_BYTES],
        next: &[u8; BLOCK_BYTES],
        changes: &crate::changes::Changes,
    ) {
        if self.pool.nodes.is_empty() {
            return;
        }
        let mut pending = self.collect_writes(changes);
        pending.sort_unstable_by_key(|write| write.shard);
        let mut remaining = pending.as_slice();
        for (index, shard) in self.pool.nodes.iter().enumerate() {
            let count = remaining.iter().take_while(|write| write.shard == index).count();
            let Some((batch, rest)) = remaining.split_at_checked(count) else { break };
            remaining = rest;
            let mut entries = shard.lock();
            if entries.limiter().state.as_ref() == Some(parent) {
                for write in batch {
                    apply_write(&mut entries, &self.pool.budget, changes, write);
                }
            } else {
                entries.clear();
            }
            entries.limiter_mut().state = Some(*next);
        }
    }

    /// Retargets the cached head without a single-parent delta (open, state reset, revert, or
    /// re-organisation), clearing every shard whose head changes.
    pub(crate) fn retarget(&self, next: Option<&[u8; BLOCK_BYTES]>) {
        for shard in &self.pool.nodes {
            let mut state = shard.lock();
            if state.limiter().state.as_ref() != next {
                state.clear();
                state.limiter_mut().state = next.copied();
            }
        }
    }

    fn scope_and_hash<'bytes>(
        entries: &ValueEntries,
        select: crate::SeedableRandomState,
        block: &'bytes [u8; BLOCK_BYTES],
        key_hash: u64,
    ) -> (Scope<'bytes>, u64) {
        match &entries.limiter().state {
            Some(head) if head == block => (Scope::Head, key_hash),
            Some(_) | None => (Scope::Block(block), select.hash_one((block, key_hash))),
        }
    }

    #[expect(
        clippy::option_option,
        reason = "a miss and a cached absence differ, and the reader matches both"
    )]
    fn lookup<'entries>(
        entries: &'entries mut ValueEntries,
        select: crate::SeedableRandomState,
        block: &[u8; BLOCK_BYTES],
        target: &KeyIdentity<'_>,
        key_hash: u64,
    ) -> Option<Option<StorageBytes<&'entries [u8]>>> {
        let (scope, hash) = Self::scope_and_hash(entries, select, block, key_hash);
        let expected = EntryKey { scope, target: *target };
        let entry = entries.get_by_hash(hash, |_, bytes| matches(bytes, &expected))?;
        Some(outcome_after(entry, &expected))
    }

    fn update_if_resident(
        entries: &mut ValueEntries,
        budget: &SharedBudget,
        hash: u64,
        target: &KeyIdentity<'_>,
        outcome: Option<&StorageBytes<&[u8]>>,
    ) {
        let key = EntryKey { scope: Scope::Head, target: *target };
        let Some(existing) = entries.peek_by_hash(hash, |_, bytes| matches(bytes, &key)) else {
            return;
        };
        if outcome_after(existing, &key) == outcome.copied() {
            return;
        }
        let _ = entries.remove(&hash);
        let value_len = match outcome {
            None => 0,
            Some(value) => value.bytes.len(),
        };
        let charge = cast::widen_usize_to_u64(key.charge(value_len));
        if budget.try_reserve(charge)
            || (charge.saturating_sub(budget.free()) <= entries.limiter().payload
                && pop_until_reserved(entries, budget, charge))
        {
            let _ = insert_reserved(entries, charge, hash, key.encode(outcome));
        }
    }

    fn key_hash(&self, target: &KeyIdentity<'_>) -> u64 {
        self.select.hash_one(target)
    }

    fn shard_index(hash: u64) -> usize {
        usize::from((hash >> SHARD_SHIFT).to_le_bytes()[0]) & (CACHE_SHARDS - 1)
    }

    fn shard_by_hash(&self, key_hash: u64) -> Option<&ValueShard> {
        self.pool.nodes.get(Self::shard_index(key_hash))
    }

    fn collect_writes(&self, changes: &crate::changes::Changes) -> Vec<PendingWrite> {
        let total = cast::widen_u32_to_usize(changes.merkle_item());
        let mut pending = Vec::with_capacity(total);
        let main = changes.main();
        for offset in 0..main.len() {
            let item = main.item(offset);
            let hash = self.key_hash(&KeyIdentity { child: None, key: changes.storage_key(item) });
            pending.push(PendingWrite { shard: Self::shard_index(hash), hash, item });
        }
        for (child_key, rows) in changes.children() {
            for offset in 0..rows.len() {
                let item = rows.item(offset);
                let hash = self.key_hash(&KeyIdentity {
                    child: Some(child_key),
                    key: changes.storage_key(item),
                });
                pending.push(PendingWrite { shard: Self::shard_index(hash), hash, item });
            }
        }
        pending
    }
}

fn apply_write(
    entries: &mut ValueEntries,
    budget: &SharedBudget,
    changes: &crate::changes::Changes,
    write: &PendingWrite,
) {
    let child = changes.child_of(write.item).map(|child| changes.child(child).0);
    let (key, value) = changes.storage_row(write.item);
    let outcome = value.map(|bytes| StorageBytes {
        hashed: crate::state::hashed(changes.version(), bytes.len()),
        bytes,
    });
    Values::update_if_resident(
        entries,
        budget,
        write.hash,
        &KeyIdentity { child, key },
        outcome.as_ref(),
    );
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::BTreeMap;

    use crate::cache::{
        Arc, BLOCK_BYTES, BlakeTwo256, Cache, EntryKey, Frame, H256, KeyIdentity, Role, Scope,
        SharedBudget, Shares, StorageBytes, ValueShard, Values, matches, node_of, outcome_after,
        split,
    };

    type FrameShard = crate::cache::Shard<
        crate::cache::Key,
        Frame,
        core::hash::BuildHasherDefault<std::hash::DefaultHasher>,
    >;

    impl Frame {
        /// The decoded bytes and parsed facts the frame holds, without shared-allocation
        /// overhead.
        pub(crate) fn len(&self) -> usize {
            match self {
                Self::Payload { bytes, runs } => bytes.len() + Self::runs_len(runs.as_ref()),
                Self::ArrayIndex(arrays) => arrays.memory_usage(),
                Self::Dictionary(dictionary) => size_of_val(&**dictionary) + dictionary.sizeof(),
            }
        }
    }

    impl Cache {
        pub(crate) fn clear(&self) {
            for shard in &self.pool.nodes {
                shard.lock().clear();
            }
        }

        pub(crate) fn allocated(&self) -> u64 {
            let mut total = crate::cast::widen_usize_to_u64(
                self.pool.nodes.capacity() * size_of::<FrameShard>(),
            );
            for shard in &self.pool.nodes {
                let frames = shard.lock();
                total += crate::cast::widen_usize_to_u64(frames.memory_usage())
                    + frames.limiter().payload;
            }
            total
        }

        pub(crate) fn insert(
            &self,
            file: &crate::File,
            role: Role,
            offset: u64,
            bytes: u32,
            crc: u32,
            value: &[u8],
        ) {
            let frame = Frame::Payload { bytes: Arc::from(value), runs: None };
            self.share(file, role, offset, bytes, crc, &frame);
        }
    }

    impl Values {
        /// The outcome cached at `(block, child, key)`, copied out of the shard: `None` on a miss.
        #[expect(
            clippy::option_option,
            reason = "a miss and a cached absence differ, and the reader matches both"
        )]
        pub(crate) fn get(
            &self,
            block: &[u8; BLOCK_BYTES],
            child: Option<&[u8]>,
            key: &[u8],
        ) -> Option<Option<StorageBytes<Vec<u8>>>> {
            self.with(block, child, key, &mut |outcome| outcome.map(StorageBytes::into_owned))
        }

        /// The rebuilt trie node that `hash` names.
        pub(crate) fn node(&self, hash: &H256) -> Option<Vec<u8>> {
            self.with_node(hash, <[u8]>::to_vec)
        }

        /// Every rebuilt trie node held.
        pub(crate) fn nodes(&self) -> BTreeMap<H256, Vec<u8>> {
            let mut nodes = BTreeMap::new();
            for shard in &self.pool.nodes {
                nodes.extend(shard.lock().iter().filter_map(|(_, entry)| {
                    let hash = H256::from_slice(entry.get(1..=H256::len_bytes())?);
                    Some((hash, node_of(entry, &hash)?.to_vec()))
                }));
            }
            nodes
        }

        /// Empties every shard, so the next reads reach their sources.
        pub(crate) fn clear(&self) {
            for shard in &self.pool.nodes {
                shard.lock().clear();
            }
        }

        pub(crate) fn allocated(&self) -> u64 {
            let mut total = crate::cast::widen_usize_to_u64(
                self.pool.nodes.capacity() * size_of::<ValueShard>(),
            );
            for shard in &self.pool.nodes {
                let shard = shard.lock();
                total += shard.limiter().table + shard.limiter().payload;
            }
            total
        }

        fn is_resident(&self, block: &[u8; BLOCK_BYTES], child: Option<&[u8]>, key: &[u8]) -> bool {
            let target = KeyIdentity { child, key };
            let key_hash = self.key_hash(&target);
            let Some(shard) = self.shard_by_hash(key_hash) else { return false };
            let shard = shard.lock();
            let (scope, hash) = Self::scope_and_hash(&shard, self.select, block, key_hash);
            let expected = EntryKey { scope, target };
            shard.peek_by_hash(hash, |_, entry| matches(entry, &expected)).is_some()
        }
    }

    #[test]
    fn capped_single_shard_reuses_its_table_and_forgets_oversized_replacements() {
        let pool = crate::cache::SharedPool::<H256, Vec<u8>, _>::with_hasher(
            64 << 10,
            1,
            Some(0),
            core::hash::BuildHasherDefault::<std::hash::DefaultHasher>::new(),
        );
        for byte in 0..64 {
            pool.replace(0, &H256::repeat_byte(byte), &vec![byte]);
        }
        let last = H256::repeat_byte(63);
        assert_eq!(pool.lookup(0, &H256::zero()), None);
        assert_eq!(pool.lookup(0, &last), Some(vec![63]));
        pool.replace(0, &last, &vec![0; 64 << 10]);
        assert_eq!(pool.lookup(0, &last), None);
    }

    #[test]
    fn refused_first_table_growth_releases_charge_for_later_insert() {
        let file = crate::File::import(&mut b"identity".as_slice()).unwrap();
        let key = Cache::key(&file, Role::Payload, 0, 4, 0);
        let mut probe = schnellru::LruMap::with_hasher(
            crate::cache::ShardBytes::new(
                Arc::new(SharedBudget { capacity: u64::MAX, ..SharedBudget::default() }),
                (),
            ),
            core::hash::BuildHasherDefault::<std::hash::DefaultHasher>::new(),
        );
        assert!(probe.insert(key, Frame::Payload { bytes: Arc::from([1; 4]), runs: None }));
        let capacity = 3 * probe.memory_usage() as u64 + 8 + (3 * size_of::<usize>() - 1) as u64;
        let cache =
            Cache::new((crate::cache::CACHE_SHARDS * size_of::<FrameShard>()) as u64 + capacity);
        {
            let mut shard = cache.pool.nodes[Cache::shard(&key)].lock();
            let bytes = vec![7; capacity as usize - (3 * size_of::<usize>() - 1)];
            let frame = Frame::Payload { bytes: Arc::from(bytes), runs: None };
            assert!(cache.pool.budget.try_reserve(capacity));
            assert!(!crate::cache::insert_reserved(&mut shard, capacity, key, frame));
            assert_eq!(cache.pool.budget.used(), 0);
            assert_eq!(shard.len(), 0);
            assert_eq!(shard.limiter().payload, 0);
            assert_eq!(shard.memory_usage(), 0);
        }
        cache.insert(&file, Role::Payload, 0, 4, 0, &[1; 4]);
        assert_eq!(
            cache.get(&file, Role::Payload, 0, 4, 0).map(|frame| frame.payload().0),
            Some(Arc::<[u8]>::from([1; 4]))
        );
        assert_eq!(
            cache.pool.nodes[Cache::shard(&key)].lock().limiter().payload,
            4 + (3 * size_of::<usize>() - 1) as u64
        );
        cache.insert(
            &file,
            Role::Payload,
            0,
            capacity as u32,
            1,
            &vec![7; capacity as usize - (3 * size_of::<usize>() - 1)],
        );
        assert_eq!(
            cache.get(&file, Role::Payload, 0, 4, 0).map(|frame| frame.payload().0),
            Some(Arc::<[u8]>::from([1; 4]))
        );
    }

    #[test]
    fn one_budget_bounds_its_owners() {
        for bytes in [0, 1, 2, 3, 63, 4096, 1 << 20] {
            let Shares { redb, native, values } = split(bytes);
            assert_eq!(redb + native + values, bytes);
            let cache = Cache::new(native);
            let values = Values::new(values, crate::SeedableRandomState::fixed());
            let file = crate::File::import(&mut b"identity".as_slice()).unwrap();
            for number in 0_u32..1000 {
                let value = number.to_le_bytes().repeat(64);
                cache.insert(&file, Role::Payload, 0, value.len() as u32, number, &value);
                values.insert_node(&H256::from_low_u64_be(u64::from(number)), &value);
                let block = [0; 32];
                values.insert(&block, None, &value[..4], Some(&StorageBytes::inline(&value)));
                assert!(redb + cache.allocated() + values.allocated() <= bytes);
            }
        }
        for bytes in [u64::MAX, u64::MAX - 1] {
            let Shares { redb, native, values } = split(bytes);
            assert_eq!(redb + native + values, bytes);
        }
    }

    #[test]
    fn identity_roles_eviction_and_shared_results_are_independent() {
        let cache = Cache::new(16 << 20);
        let first = crate::File::import(&mut b"first".as_slice()).unwrap();
        let second = crate::File::import(&mut b"second".as_slice()).unwrap();
        let value = vec![7; 1024];
        let roles = [Role::Payload, Role::PageIndex, Role::ArrayIndex, Role::Dictionary];
        for (byte, role) in (7_u8..).zip(roles) {
            cache.insert(&first, role, 0, 1024, 0, &[byte; 1024]);
        }
        for (byte, role) in (7_u8..).zip(roles) {
            assert_eq!(
                cache.get(&first, role, 0, 1024, 0).unwrap().payload().0.as_ref(),
                &[byte; 1024]
            );
            assert!(cache.get(&second, role, 0, 1024, 0).is_none());
            assert!(cache.get(&first, role, 1, 1024, 0).is_none());
            assert!(cache.get(&first, role, 0, 1023, 0).is_none());
            assert!(cache.get(&first, role, 0, 1024, 1).is_none());
        }
        let held = cache.get(&first, Role::Payload, 0, 1024, 0).unwrap().payload().0;
        let again = cache.get(&first, Role::Payload, 0, 1024, 0).unwrap().payload().0;
        assert!(core::ptr::eq(held.as_ptr(), again.as_ptr()));
        drop(again);
        // reason: frames at one offset share a shard, which the whole budget's worth overfills.
        let last = 16 << 10;
        for crc in 1..=last {
            cache.insert(&first, Role::Payload, 0, 1024, crc, &value);
            assert!(cache.allocated() <= 16 << 20);
        }
        assert!(cache.get(&first, Role::Payload, 0, 1024, 0).is_none());
        assert_eq!(
            cache.get(&first, Role::Payload, 0, 1024, last).map(|frame| frame.payload().0),
            Some(Arc::<[u8]>::from(value.clone()))
        );
        let occupied = cache.allocated();
        cache.clear();
        assert!(cache.allocated() < occupied);
        assert!(cache.get(&first, Role::Payload, 0, 1024, last).is_none());
        assert_eq!(held.as_ref(), value);
    }

    /// A shard of the native share of the node's 256 MiB budget, filled with changes indexes of
    /// 3,600 bytes, their average, and its table grown for them, admits the largest `PageIndex`
    /// measured, 6,992,032 bytes.
    #[test]
    fn a_full_shard_admits_the_largest_page_index() {
        let cache = Cache::new(split(256 << 20).native);
        let file = crate::File::import(&mut b"largest index".as_slice()).unwrap();
        let shard = |offset| Cache::shard(&Cache::key(&file, Role::PageIndex, offset, 0, 0));
        let mut offsets = (0_u64..).filter(|offset| shard(*offset) == shard(0));
        let small = vec![5; 3_600];
        for offset in offsets.by_ref().take(20_000) {
            cache.insert(&file, Role::PageIndex, offset, 3_600, 0, &small);
        }
        assert!(cache.get(&file, Role::PageIndex, 0, 3_600, 0).is_none(), "the shard is full");
        let largest = vec![7; 6_992_032];
        let offset = offsets.next().unwrap();
        cache.insert(&file, Role::PageIndex, offset, 6_992_032, 0, &largest);
        assert_eq!(
            cache.get(&file, Role::PageIndex, offset, 6_992_032, 0).map(|frame| frame.payload().0),
            Some(Arc::<[u8]>::from(largest.clone()))
        );
        for extra in offsets.by_ref().take(64) {
            cache.insert(&file, Role::PageIndex, extra, 3_600, 0, &small);
        }
        assert_eq!(
            cache.get(&file, Role::PageIndex, offset, 6_992_032, 0).map(|frame| frame.payload().0),
            Some(Arc::<[u8]>::from(largest)),
            "largest PageIndex must stay resident after subsequent small inserts into the same shard"
        );
        assert!(cache.allocated() <= split(256 << 20).native);
    }

    fn check_values_budget(values: &Values, budget: u64, shards: u64, held: u64) {
        let live = crate::tests::live().max(0) as u64;
        let accounted = values.allocated();
        assert!(shards + live - held <= accounted, "live {live} held {held} accounted {accounted}");
        assert!(accounted <= budget, "accounted {accounted} budget {budget}");
        let mut total_used = 0_u64;
        for shard in &values.pool.nodes {
            let shard = shard.lock();
            let limiter = shard.limiter();
            assert_eq!(
                limiter.payload,
                shard.iter().map(|(_, entry)| entry.len() as u64).sum::<u64>()
            );
            assert_eq!(limiter.table, shard.memory_usage() as u64);
            total_used += limiter.payload + limiter.table;
        }
        assert_eq!(
            values.pool.budget.used(),
            total_used,
            "shared budget counter must match shards"
        );
    }

    fn shard_ptr(values: &Values, key: &[u8]) -> Option<*const ValueShard> {
        values
            .shard_by_hash(values.key_hash(&KeyIdentity { child: None, key }))
            .map(core::ptr::from_ref)
    }

    /// The value cache's whole heap stays within its budget, measured by the allocator: identity
    /// and value allocations, table reservations and shard storage, through pressure on one shard,
    /// oversized entries, duplicates and results held across eviction and growth. A hit copies
    /// its value out, a refreshed entry outlives older ones, and tiny budgets admit nothing.
    #[test]
    fn value_cache_stays_within_its_allowance() {
        let fixed = (crate::cache::CACHE_SHARDS * size_of::<ValueShard>()) as u64;
        let block = [7; 32];
        let (long, small, kilo) = (vec![0xC0; 10 << 10], vec![0xAB; 100], vec![0x5A; 1024]);
        for (budget, admits) in [
            (0, false),
            (fixed - 1, false),
            (fixed + 256, false),
            (fixed + (64 << 10), true),
            (fixed + (256 << 10), true),
        ] {
            let values = Values::new(budget, crate::SeedableRandomState::fixed());
            let first = shard_ptr(&values, &0_u32.to_le_bytes());
            let mut keys =
                (0_u32..).map(u32::to_le_bytes).filter(|key| shard_ptr(&values, key) == first);
            let (keys, fresh): (Vec<_>, Vec<_>) =
                (keys.by_ref().take(256).collect(), keys.take(4096).collect());
            let oversized = vec![1; values.pool.budget.capacity as usize + 1];
            let shards = (values.pool.nodes.capacity() * size_of::<ValueShard>()) as u64;
            let mut held = Vec::with_capacity(keys.len());
            let mut held_bytes = 0;
            let ((hits, refreshed), peak) = crate::tests::allocated(|| {
                let mut hits = 0;
                values.insert(&block, None, &keys[0], Some(&StorageBytes::inline(&oversized)));
                assert_eq!(crate::tests::peak(), 0, "an oversized entry allocates nothing");
                assert!(values.get(&block, None, &keys[0]).is_none());
                for (index, key) in keys.iter().enumerate() {
                    match index % 3 {
                        0 => values.insert(&block, None, key, None),
                        1 => values.insert(
                            &block,
                            None,
                            key,
                            Some(&StorageBytes { hashed: index % 2 == 0, bytes: small.as_slice() }),
                        ),
                        _ => values.insert(
                            &block,
                            Some(&long),
                            key,
                            Some(&StorageBytes::hashed(small.as_slice())),
                        ),
                    }
                    check_values_budget(&values, budget, shards, held_bytes);
                    if index % 4 == 3 {
                        let before = crate::tests::live();
                        if let Some(outcome) = values.get(&block, None, &keys[index / 2]) {
                            hits += 1;
                            let bytes =
                                outcome.iter().map(|value| value.bytes.len()).sum::<usize>();
                            assert_eq!(
                                crate::tests::live() - before,
                                bytes as isize,
                                "a hit allocates exactly its copy"
                            );
                            held_bytes += bytes as u64;
                            held.push(outcome);
                        }
                    }
                }
                let mut survivors =
                    keys.iter().filter(|key| values.is_resident(&block, None, key.as_slice()));
                let (Some(oldest), Some(next)) = (survivors.next(), survivors.next()) else {
                    return (hits, false);
                };
                let outcome = values.get(&block, None, oldest).unwrap();
                let before = crate::tests::live();
                values.insert(&block, None, oldest, Some(&StorageBytes::hashed(&long)));
                assert_eq!(crate::tests::live(), before, "a duplicate allocates nothing");
                assert_eq!(
                    values.get(&block, None, oldest).unwrap(),
                    outcome,
                    "a duplicate keeps the first entry"
                );
                held_bytes += outcome.iter().map(|value| value.bytes.len()).sum::<usize>() as u64;
                held.push(outcome);
                let mut fresh = fresh.iter();
                for key in fresh.by_ref() {
                    values.insert(&block, None, key, Some(&StorageBytes::inline(&small)));
                    check_values_budget(&values, budget, shards, held_bytes);
                    if !values.is_resident(&block, None, next) {
                        assert!(
                            values.is_resident(&block, None, oldest),
                            "a refreshed entry outlives older ones"
                        );
                        break;
                    }
                }
                if values.is_resident(&block, None, next) {
                    return (hits, false);
                }
                let free = |_key: &[u8]| values.pool.budget.free();
                let charge = |key: &[u8]| {
                    EntryKey {
                        scope: Scope::Block(&block),
                        target: KeyIdentity { child: None, key },
                    }
                    .charge(kilo.len()) as u64
                };
                let mut last = None;
                for key in fresh.by_ref() {
                    values.insert(&block, None, key, Some(&StorageBytes::inline(&kilo)));
                    last = Some(key);
                    // reason: a child's entry shares the shard at times, and evicting its 10 KiB
                    // identity leaves room for more than the next entry.
                    if !keys.iter().any(|key| values.is_resident(&block, None, key))
                        && free(key) < charge(key)
                    {
                        break;
                    }
                }
                let outcome = values.get(&block, None, last.unwrap()).unwrap();
                let key = fresh.next().unwrap();
                held_bytes += outcome.iter().map(|value| value.bytes.len()).sum::<usize>() as u64;
                held.push(outcome);
                let (free, entry_charge) = (free(key), charge(key));
                assert!(free < entry_charge, "the insertion evicts");
                let earlier = crate::tests::peak() as u64;
                assert!(
                    earlier <= budget - shards + held_bytes,
                    "budget {budget}: peak {earlier} through insertion, growth and refill"
                );
                let before = crate::tests::live();
                crate::tests::reset_peak();
                values.insert(&block, None, key, Some(&StorageBytes::inline(&kilo)));
                assert!(
                    crate::tests::peak() as isize - before <= free as isize,
                    "an eviction frees its entry before the replacement allocates"
                );
                check_values_budget(&values, budget, shards, held_bytes);
                (hits, true)
            });
            check_values_budget(&values, budget, shards, held_bytes);
            assert!(
                peak as u64 <= budget - shards + held_bytes,
                "budget {budget}: peak {peak} held {held_bytes}"
            );
            assert_eq!(hits > 0, admits, "budget {budget}: hits {hits}");
            assert_eq!(refreshed, admits, "budget {budget}");
            drop(held);
        }
    }

    /// Two identities with one hash share one entry: the later replaces the earlier, and a lookup
    /// of the earlier misses rather than answering the later's outcome.
    #[test]
    fn value_cache_confirms_the_identity_its_hash_finds() {
        let values = Values::new(16 << 20, crate::SeedableRandomState::fixed());
        let block = [9; 32];
        let key_hash = values.key_hash(&KeyIdentity { child: None, key: b"first" });
        let shard = values.shard_by_hash(key_hash).unwrap();
        let first = EntryKey {
            scope: Scope::Block(&block),
            target: KeyIdentity { child: None, key: b"first" },
        };
        let second = EntryKey {
            scope: Scope::Block(&block),
            target: KeyIdentity { child: Some(b"first"), key: b"" },
        };
        let hash = core::hash::BuildHasher::hash_one(&values.select, (&block, key_hash));
        {
            let mut entries = shard.lock();
            let one = Some(StorageBytes::inline(&b"one"[..]));
            let charge = crate::cast::widen_usize_to_u64(first.charge(3));
            assert!(values.pool.budget.try_reserve(charge));
            assert!(crate::cache::insert_reserved(
                &mut entries,
                charge,
                hash,
                first.encode(one.as_ref())
            ));
            let found = entries.get_by_hash(hash, |_, entry| matches(entry, &first));
            assert_eq!(
                outcome_after(found.unwrap(), &first),
                Some(StorageBytes::inline(&b"one"[..]))
            );
            assert!(entries.get_by_hash(hash, |_, entry| matches(entry, &second)).is_none());
            let charge = crate::cast::widen_usize_to_u64(second.charge(0));
            assert!(values.pool.budget.try_reserve(charge));
            assert!(crate::cache::insert_reserved(&mut entries, charge, hash, second.encode(None)));
            let found = entries.get_by_hash(hash, |_, entry| matches(entry, &second));
            assert_eq!(outcome_after(found.unwrap(), &second), None);
            assert!(entries.get_by_hash(hash, |_, entry| matches(entry, &first)).is_none());
        }
    }

    #[test]
    fn growing_head_value_evicts_only_when_the_shard_can_make_room() {
        for pressure in [0, 2048] {
            let values = Values::new(64 << 10, crate::SeedableRandomState::fixed());
            let block = [1; 32];
            values.retarget(Some(&block));
            let key = b"hot";
            let other = (0_u32..)
                .map(u32::to_le_bytes)
                .find(|candidate| shard_ptr(&values, candidate) == shard_ptr(&values, key))
                .unwrap();
            values.insert(&block, None, &other, Some(&StorageBytes::hashed(&[1; 1024])));
            values.insert(&block, None, key, None);
            let grown = vec![7; values.pool.budget.free() as usize + 1];
            // A concurrent admission can hold more than the older entry would release.
            assert!(values.pool.budget.try_reserve(pressure));
            let changes = crate::changes::Changes::try_new(
                2,
                sp_storage::StateVersion::V1,
                vec![(key.to_vec(), Some(grown.clone()))],
                Vec::new(),
                &[],
            )
            .unwrap();
            let next = [2; 32];
            values.advance(&block, &next, &changes);
            values.pool.budget.release(pressure);
            assert_eq!(
                values.get(&next, None, key),
                (pressure == 0).then_some(Some(StorageBytes::hashed(grown)))
            );
            assert_eq!(values.is_resident(&next, None, &other), pressure != 0);
        }
    }

    /// Advancing the head keeps untouched keys cached across blocks, updates written/deleted keys
    /// in place (including removing stale oversized overwrites), isolates non-head blocks, clears
    /// on re-organisation, and serves `exists` and `value_hash` without allocating.
    #[test]
    fn head_cache_advances_updates_in_place_and_resets_on_reorg() {
        let values = Values::new(4 << 20, crate::SeedableRandomState::fixed());
        let (b1, b2, b3, fork_b2) = ([1; 32], [2; 32], [3; 32], [9; 32]);
        let child = b"child-a";
        values.retarget(Some(&b1));
        values.insert(&b1, None, b"keep", Some(&StorageBytes::inline(b"v1")));
        values.insert(&b1, None, b"update", Some(&StorageBytes::inline(b"old")));
        values.insert(&b1, None, b"delete", Some(&StorageBytes::inline(b"gone")));
        values.insert(&b1, None, b"oversize", Some(&StorageBytes::inline(b"small")));
        values.insert(&b1, None, b"absent", None);
        values.insert(&b1, Some(child), b"ck", Some(&StorageBytes::inline(b"cv1")));
        values.insert(&fork_b2, None, b"keep", Some(&StorageBytes::inline(b"fork-v")));

        let (_, peak) = crate::tests::allocated(|| {
            assert_eq!(
                values.with(&b1, None, b"keep", &mut |outcome| {
                    outcome.map(|value| (value.hashed, value.bytes.len()))
                }),
                Some(Some((false, 2)))
            );
            assert_eq!(
                values.with(&b1, None, b"absent", &mut |outcome| outcome.is_none()),
                Some(true)
            );
            assert_eq!(values.exists(&b1, None, b"keep"), Some(true));
            assert_eq!(values.exists(&b1, None, b"absent"), Some(false));
            assert_eq!(
                values.value_hash(&b1, None, b"keep"),
                Some(Some(<BlakeTwo256 as sp_runtime::traits::Hash>::hash(b"v1")))
            );
            assert_eq!(values.value_hash(&b1, None, b"absent"), Some(None));
        });
        assert_eq!(peak, 0, "with, exists and value_hash allocate nothing on cache hits");

        let huge = vec![0xEE; 4 << 20];
        let changes_b2 = crate::changes::Changes::try_new(
            2,
            sp_storage::StateVersion::V1,
            vec![
                (Vec::from(b"delete".as_slice()), None),
                (Vec::from(b"oversize".as_slice()), Some(huge)),
                (Vec::from(b"unseen".as_slice()), Some(vec![4; 8])),
                (Vec::from(b"update".as_slice()), Some(vec![7; 40])),
            ],
            vec![(
                Vec::from(child.as_slice()),
                vec![(Vec::from(b"ck".as_slice()), Some(Vec::from(b"cv2".as_slice())))],
            )],
            &[],
        )
        .unwrap();
        values.advance(&b1, &b2, &changes_b2);

        assert_eq!(
            values.get(&b2, None, b"keep"),
            Some(Some(StorageBytes::inline(Vec::from(b"v1".as_slice()))))
        );
        assert_eq!(values.get(&b2, None, b"update"), Some(Some(StorageBytes::hashed(vec![7; 40]))));
        assert_eq!(values.get(&b2, None, b"delete"), Some(None));
        assert_eq!(
            values.get(&b2, None, b"oversize"),
            None,
            "oversized overwrite evicts stale value"
        );
        assert_eq!(values.get(&b2, None, b"absent"), Some(None));
        assert_eq!(
            values.get(&b2, None, b"unseen"),
            None,
            "unread writes do not pollute head cache"
        );
        assert_eq!(
            values.get(&b2, Some(child), b"ck"),
            Some(Some(StorageBytes::inline(Vec::from(b"cv2".as_slice()))))
        );
        assert_eq!(
            values.get(&b1, None, b"keep"),
            None,
            "old head cannot read advanced head entries"
        );
        assert_eq!(
            values.get(&fork_b2, None, b"keep"),
            Some(Some(StorageBytes::inline(Vec::from(b"fork-v".as_slice()))))
        );

        let changes_reorg = crate::changes::Changes::try_new(
            3,
            sp_storage::StateVersion::V1,
            vec![(Vec::from(b"keep".as_slice()), Some(Vec::from(b"reorg".as_slice())))],
            Vec::new(),
            &[],
        )
        .unwrap();
        values.advance(&fork_b2, &b3, &changes_reorg);
        assert_eq!(
            values.get(&b3, None, b"keep"),
            None,
            "reorg clears mismatched parent head entries"
        );
        assert_eq!(values.get(&b3, None, b"update"), None);
    }

    #[test]
    fn large_value_stays_resident_beside_small_inserts_in_same_shard() {
        let budget: u64 = 16 << 20;
        let values = Values::new(budget, crate::SeedableRandomState::fixed());
        let block = [0x42; 32];
        values.retarget(Some(&block));
        let runtime_code = vec![0xCD_u8; 2 << 20];
        values.insert(&block, None, b":code", Some(&StorageBytes::hashed(&runtime_code)));
        let code_shard = shard_ptr(&values, b":code");
        let small = vec![0x55_u8; 4 << 10];
        let same_shard_keys: Vec<[u8; 4]> = (0_u32..)
            .map(u32::to_le_bytes)
            .filter(|key| shard_ptr(&values, key) == code_shard)
            .take(64)
            .collect();
        for key in &same_shard_keys {
            values.insert(&block, None, key, Some(&StorageBytes::hashed(&small)));
        }
        assert_eq!(
            values.get(&block, None, b":code"),
            Some(Some(StorageBytes::hashed(runtime_code.clone()))),
            "2 MiB :code must remain resident after dozens of small inserts into the same shard"
        );
        assert!(values.allocated() <= budget);
        assert!(values.pool.budget.used() <= values.pool.budget.capacity);

        // Pressuring the full 16 MiB cache across all 32 shards triggers clock-hand eviction
        // without exceeding total_capacity while keeping refreshed :code resident.
        let medium = vec![0x77_u8; 32 << 10];
        for index in 0_u32..600 {
            values.insert(&block, None, &index.to_le_bytes(), Some(&StorageBytes::hashed(&medium)));
            if index % 64 == 0 {
                assert_eq!(values.exists(&block, None, b":code"), Some(true));
            }
            assert!(values.allocated() <= budget);
            assert!(values.pool.budget.used() <= values.pool.budget.capacity);
        }
        assert_eq!(
            values.get(&block, None, b":code"),
            Some(Some(StorageBytes::hashed(runtime_code)))
        );
    }
}
