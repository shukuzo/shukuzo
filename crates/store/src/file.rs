#![expect(
    clippy::pub_use,
    reason = "readers across the workspace name the row types at `file::Row` and `file::Reads`, and tests the test support at `file::`"
)]

use core::fmt;
use core::num::NonZeroU32;
use core::ops::RangeInclusive;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::{fs, io};

use parity_scale_codec::{Decode, DecodeWithMemTracking, Encode};
use shukuzo_core::merkle::{Entry, StorageBytes};
use sp_core::H256;

use crate::StoreError;
use crate::store::{Stored, named, regular};

/// The version of the index files this binary derives, carried in their files-table kind.
pub(crate) const INDEX_VERSION: u8 = 2;

/// The rows one batch of a history read holds at most.
pub const PAGE_ROWS: u32 = 512;
/// The row bytes one batch of a point read holds at most.
pub(crate) const PAGE_BYTES: usize = 32 << 10;
pub(crate) mod packed;
pub mod raw;
#[cfg(any(test, feature = "testing"))]
pub mod testing;
#[cfg(any(test, feature = "testing"))]
pub use testing::{ReadFile, read_selected_test, read_test, write_test};

#[cfg(test)]
pub(crate) mod tests;

/// A counted kept descriptor: its file, then its place in the managed bound, so the file closes
/// before the place is free.
pub(crate) struct Descriptor {
    input: fs::File,
    slot: Slot,
}

impl Descriptor {
    pub(crate) fn input(&self) -> &fs::File {
        &self.input
    }
}

/// One managed descriptor's place in `OPEN_FILES`. A weak owner: the cache inside `Shared` holds
/// descriptors, so a strong one would keep the store's descriptors alive forever.
#[clippy::has_significant_drop]
#[expect(
    clippy::disallowed_types,
    reason = "the cache inside `Shared` owns descriptors, so a slot that owned `Shared` would keep them alive forever"
)]
struct Slot(std::sync::Weak<Shared>);

impl Drop for Slot {
    fn drop(&mut self) {
        if let Some(shared) = self.0.upgrade() {
            let waiting = {
                let mut state = lock(&shared.state);
                state.open -= 1;
                state.slot_arrived != state.slot_served
            };
            if waiting {
                let _ = shared.slot_freed.notify_all();
            }
        }
    }
}

/// Native writers and external import readers are outside the managed kept-descriptor account.
pub(crate) enum Input<'pin> {
    Shared(Arc<fs::File>),
    Identity(std::borrow::Cow<'pin, Arc<crate::pin::Identity>>),
}

impl Input<'_> {
    /// Kept and spill cursors keep their identity between reads and hold a descriptor only
    /// for one read. The identity keeps a retired file from removal.
    pub(crate) fn with<R>(
        &mut self,
        read: impl FnOnce(&fs::File) -> Result<R, StoreError>,
    ) -> Result<R, StoreError> {
        match self {
            Self::Shared(input) => read(input),
            Self::Identity(identity) => identity.with(read),
        }
    }
}

type DescriptorMap = schnellru::LruMap<
    H256,
    Arc<Descriptor>,
    schnellru::ByLength,
    core::hash::BuildHasherDefault<std::hash::DefaultHasher>,
>;

/// One shard of the descriptor cache. Hits clone under its lock, so a descriptor an opener
/// holding every shard lock sees idle stays idle until the opener releases them.
struct Shard {
    map: DescriptorMap,
    /// Opens beyond retention that readers still hold. Dead entries are pruned on insertion.
    #[expect(
        clippy::disallowed_types,
        reason = "overflow opens must be visible only as long as an active reader holds them"
    )]
    active: BTreeMap<H256, std::sync::Weak<Descriptor>>,
    /// Advanced by each removal, so an open it overtook, which may hold the removed inode,
    /// inserts nothing.
    removals: u64,
}

/// The managed descriptors' bound and the waits on it, under one lock.
struct Occupancy {
    /// Live descriptors, an open's unpublished one included.
    open: usize,
    /// The cache's strong references. Only publication and eviction change retention, so hits
    /// never need to consult it.
    retained: usize,
    /// Reads outside the store's pools holding a permit.
    permits: usize,
    /// Arrival and service counts of permit requests, served in arrival order.
    arrived: u64,
    served: u64,
    /// Arrival and service counts of opens needing a slot, served in arrival order.
    slot_arrived: u64,
    slot_served: u64,
    /// Reads waiting for a permit.
    permit_waiters: usize,
}

struct Shared {
    state: parking_lot::Mutex<Occupancy>,
    permit_released: parking_lot::Condvar,
    slot_freed: parking_lot::Condvar,
}

/// The descriptors that can stay open without a reader, within the shared open-file limit.
const IDLE_DESCRIPTORS: usize = 192;

/// The store's managed kept descriptors: a sharded LRU cache and their bound. A thread of either
/// pool reads under its own permit; any other thread takes one of the permits the pools leave,
/// for one read, so at most `OPEN_FILES` descriptors are held and a pool read never waits for a
/// permit. Locks are taken state first, then shards in index order. No guard spans file I/O or
/// descriptor destruction.
pub(crate) struct Descriptors {
    shared: Arc<Shared>,
    shards: Vec<parking_lot::Mutex<Shard>>,
    limit: usize,
    /// The permits the pools leave to every other reading thread.
    permitted: usize,
    /// The pools whose threads read under their own permits. A thread of another store's pools
    /// reads here as any external reader.
    pools: [Arc<rayon::ThreadPool>; 2],
    _lock: Arc<crate::store::Lock>,
    /// The identity clones this store's holders made, which reads never make.
    #[expect(
        clippy::disallowed_types,
        reason = "holders on any thread add to the count while a test reads it"
    )]
    identity_clones: core::sync::atomic::AtomicUsize,
}

/// Counts one length check of an open, for the tests that prove how many an open makes.
fn length_checked() {
    cfg_select! {
        test => tests::LENGTH_CHECKS.set(tests::LENGTH_CHECKS.get() + 1),
        _ => {}
    }
}

/// Runs the test hook that interleaves another open between publishing and releasing.
fn publish_hook() {
    cfg_select! {
        test => {
            if let Some(hook) = tests::PUBLISHED.with_borrow_mut(Option::take) {
                hook();
            }
        }
        _ => {}
    }
}

/// Reports a descriptor in use to a test's hook.
fn examined(key: &H256) {
    cfg_select! {
        test => tests::EXAMINED.with_borrow_mut(|hook| {
            if let Some(hook) = hook {
                hook(*key);
            }
        }),
        _ => {
            let _ = key;
        }
    }
}

/// Reports to a test's hook that the lock of a `T` is held, before a thread waits for it.
fn contended<T: 'static>(mutex: &parking_lot::Mutex<T>) {
    cfg_select! {
        test => {
            if mutex.is_locked() {
                tests::CONTENDED.with_borrow_mut(|hook| {
                    if let Some(hook) = hook {
                        hook(core::any::TypeId::of::<T>());
                    }
                });
            }
        }
        _ => {
            let _ = mutex;
        }
    }
}

/// Locks `mutex`, reporting to a test when another thread holds it.
fn lock<T: 'static>(mutex: &parking_lot::Mutex<T>) -> parking_lot::MutexGuard<'_, T> {
    contended(mutex);
    mutex.lock()
}

/// An open's outcome: the published descriptor, an absent file, or a file whose length differs
/// from its catalogue identity's, which is never published.
pub(crate) enum Opened {
    Descriptor(Arc<Descriptor>),
    Missing,
    Length,
}

/// A managed kept-descriptor limit: one descriptor for each of the store's pool threads, each of
/// which reads through at most one at a time without a permit, and beside them the permits every
/// other reading thread shares.
pub(crate) struct Capacity {
    limit: u32,
    pools: [Arc<rayon::ThreadPool>; 2],
}

impl Capacity {
    pub(crate) fn new(share: NonZeroU32, pools: [&Arc<rayon::ThreadPool>; 2]) -> Self {
        let threads: usize = pools.iter().map(|pool| pool.current_num_threads()).sum();
        let threads = u32::try_from(threads).expect("a pool's thread count fits in 32 bits");
        Self { limit: threads.saturating_add(share.get()), pools: pools.map(Arc::clone) }
    }
}

/// A read outside the store's pools, holding one of their permits.
#[clippy::has_significant_drop]
pub(crate) struct Permit<'descriptors>(&'descriptors Descriptors);

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        let shared = &self.0.shared;
        let waiting = {
            let mut state = lock(&shared.state);
            state.permits -= 1;
            state.arrived != state.served
        };
        if waiting {
            let _ = shared.permit_released.notify_all();
        }
    }
}

impl Descriptors {
    pub(crate) fn new(capacity: Capacity, lock: Arc<crate::store::Lock>) -> Arc<Self> {
        let limit = usize::try_from(capacity.limit).expect("a 32 bit limit fits the pointer width");
        let threads: usize = capacity.pools.iter().map(|pool| pool.current_num_threads()).sum();
        let count = limit.min(crate::cache::CACHE_SHARDS);
        let mut shards = Vec::with_capacity(count);
        for index in 0..count {
            let mut map = DescriptorMap::with_hasher(
                // Only the slot count evicts, closing an idle descriptor before its slot is
                // taken again; a shard evicting on insert would hold the old slot beside the
                // new one.
                schnellru::ByLength::new(capacity.limit),
                core::hash::BuildHasherDefault::default(),
            );
            // Reserving twice a shard's even share of the slots keeps native tombstone
            // rehashing in place while hashes spread evenly.
            map.reserve_or_panic(2 * (limit / count + usize::from(index < limit % count) + 1));
            shards.push(parking_lot::Mutex::new(Shard {
                map,
                active: BTreeMap::new(),
                removals: 0,
            }));
        }
        Arc::new(Self {
            shared: Arc::new(Shared {
                state: parking_lot::Mutex::new(Occupancy {
                    open: 0,
                    retained: 0,
                    permits: 0,
                    arrived: 0,
                    served: 0,
                    slot_arrived: 0,
                    slot_served: 0,
                    permit_waiters: 0,
                }),
                permit_released: parking_lot::Condvar::new(),
                slot_freed: parking_lot::Condvar::new(),
            }),
            shards,
            limit,
            permitted: limit - threads,
            pools: capacity.pools,
            _lock: lock,
            #[expect(
                clippy::disallowed_types,
                reason = "the counter that the `identity_clones` field declares"
            )]
            identity_clones: core::sync::atomic::AtomicUsize::new(0),
        })
    }

    pub(crate) fn used(&self) -> usize {
        lock(&self.shared.state).open
    }
    pub(crate) fn limit(&self) -> usize {
        self.limit
    }

    /// The inputs a snapshot merge opens beside its writer's staging and output.
    pub(crate) fn scratch_fan_in(&self) -> usize {
        // reason: `Capacity` keeps the limit above the threads of two pools, each holding one or
        // more, so above two.
        self.limit - 2
    }

    fn shard(&self, hash: &H256) -> &parking_lot::Mutex<Shard> {
        // reason: `Capacity` keeps the limit, so the shard count, above zero.
        let [b0, b1, b2, b3, b4, b5, b6, b7, ..] = hash.0;
        let low = u64::from_le_bytes([b0, b1, b2, b3, b4, b5, b6, b7]);
        let count = u64::try_from(self.shards.len()).expect("a shard count fits 64 bits");
        let index = usize::try_from(low % count).expect("a remainder below the shard count fits");
        self.shards.get(index).expect("the remainder is below the shard count")
    }

    /// Counts one identity clone a holder of this store made.
    pub(crate) fn count_identity_clone(&self) {
        // reason: the count is read only as a number; no other memory depends on it.
        let _ = self.identity_clones.fetch_add(1, core::sync::atomic::Ordering::Relaxed);
    }

    /// The identity clones this store's holders made so far.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn identity_clones(&self) -> usize {
        // reason: the count is read only as a number; no other memory depends on it.
        self.identity_clones.load(core::sync::atomic::Ordering::Relaxed)
    }

    /// The cached descriptor of the file `hash`, cloned under its shard's lock.
    pub(crate) fn cached(&self, hash: &H256) -> Option<Arc<Descriptor>> {
        lock(self.shard(hash)).map.get(hash).map(|input| Arc::clone(input))
    }

    /// A permit for one read on this thread, or none for a thread of the store's pools, whose
    /// own threads bound their reads. Requests are served in arrival order.
    pub(crate) fn permit(&self) -> Option<Permit<'_>> {
        if self.pools.iter().any(|pool| pool.current_thread_index().is_some()) {
            return None;
        }
        let shared = &self.shared;
        let mut state = lock(&shared.state);
        let turn = state.arrived;
        state.arrived += 1;
        if !(turn == state.served && state.permits < self.permitted) {
            state.permit_waiters += 1;
            while !(turn == state.served && state.permits < self.permitted) {
                shared.permit_released.wait(&mut state);
            }
            state.permit_waiters -= 1;
        }
        state.served += 1;
        state.permits += 1;
        let waiting = state.arrived != state.served;
        drop(state);
        if waiting {
            let _ = shared.permit_released.notify_all();
        }
        Some(Permit(self))
    }

    pub(crate) fn remove(&self, hash: &H256) {
        let removed = {
            let mut state = lock(&self.shared.state);
            let mut shard = lock(self.shard(hash));
            shard.removals += 1;
            let _ = shard.active.remove(hash);
            let removed = shard.map.remove(hash);
            state.retained -= usize::from(removed.is_some());
            removed
        };
        drop(removed);
    }

    /// Opens and publishes the descriptor of the file `hash` at `path`, checking once that it
    /// holds `length` bytes, so cache hits reuse a checked descriptor.
    pub(crate) fn open(
        &self,
        hash: &H256,
        path: impl Fn() -> std::path::PathBuf,
        length: u64,
    ) -> Result<Opened, StoreError> {
        let shared = &self.shared;
        let shard = self.shard(hash);
        loop {
            let removals = {
                let mut shard = lock(shard);
                if let Some(found) = shard.map.get(hash) {
                    return Ok(Opened::Descriptor(Arc::clone(found)));
                }
                if let Some(active) = shard.active.get(hash)
                    && let Some(found) = active.upgrade()
                {
                    return Ok(Opened::Descriptor(found));
                }
                shard.removals
            };
            let evicted = {
                let mut state = lock(&shared.state);
                let turn = state.slot_arrived;
                state.slot_arrived += 1;
                // Every reader holds at most one descriptor and readers are at most the limit,
                // so this opener, holding none, finds a free slot, an idle descriptor or one
                // being destroyed, whose slot's release wakes it.
                let evicted = self.slot(&mut state, turn);
                state.slot_served += 1;
                let waiting = state.slot_arrived != state.slot_served;
                drop(state);
                if waiting {
                    let _ = shared.slot_freed.notify_all();
                }
                evicted
            };
            let slot = match evicted {
                Some(evicted) => {
                    // reason: an idle entry has no owner beside the cache, and only the cache,
                    // under its shard's lock, clones it, so its removal leaves this the sole
                    // owner.
                    let Descriptor { input, slot } =
                        Arc::into_inner(evicted).expect("idle descriptor has one owner");
                    drop(input);
                    slot
                }
                None => Slot(Arc::downgrade(shared)),
            };
            let path = path();
            let (input, metadata) = match regular(&path, rustix::fs::OFlags::RDONLY) {
                Ok(Some(opened)) => opened,
                Ok(None) => return Err(StoreError::MistypedEntry { name: named(&path) }),
                Err(StoreError::Open(error)) if error.kind() == io::ErrorKind::NotFound => {
                    return Ok(Opened::Missing);
                }
                Err(error) => return Err(error),
            };
            length_checked();
            if metadata.len() != length {
                return Ok(Opened::Length);
            }
            let opened = Arc::new(Descriptor { input, slot });
            // An open another thread published first is taken from the cache on the next pass,
            // once this thread's duplicate has released its slot, so no thread holds two.
            let published = self.publish(shard, hash, removals, &opened);
            publish_hook();
            if published {
                return Ok(Opened::Descriptor(opened));
            }
            drop(opened);
        }
    }

    fn publish(
        &self,
        shard: &parking_lot::Mutex<Shard>,
        hash: &H256,
        removals: u64,
        opened: &Arc<Descriptor>,
    ) -> bool {
        let evicted = {
            let mut state = lock(&self.shared.state);
            let mut target = lock(shard);
            if target.removals != removals
                || target.map.peek(hash).is_some()
                || target.active.get(hash).is_some_and(|input| input.strong_count() != 0)
            {
                return false;
            }
            let evicted = if state.retained == IDLE_DESCRIPTORS {
                // reason: publication and removal take state first, so the checks above
                // still hold when the eviction walk releases the target shard.
                drop(target);
                let evicted = self.idle(&mut state);
                target = lock(shard);
                evicted
            } else {
                None
            };
            if state.retained < IDLE_DESCRIPTORS {
                // reason: the unpublished descriptor already holds a slot, so the shard has room for it.
                assert!(target.map.insert(*hash, Arc::clone(opened)), "admitted descriptor");
                state.retained += 1;
            } else {
                // All retained descriptors are in use. Share this open among its readers and
                // release its slot with the last reader.
                target.active.retain(|_, input| input.strong_count() != 0);
                let _ = target.active.insert(*hash, Arc::downgrade(opened));
            }
            evicted
        };
        drop(evicted);
        true
    }

    /// Waits for this opener's turn and a slot: `None` once a free slot is counted, or the idle
    /// descriptor evicted to give up its slot.
    fn slot(
        &self,
        state: &mut parking_lot::MutexGuard<'_, Occupancy>,
        turn: u64,
    ) -> Option<Arc<Descriptor>> {
        loop {
            if turn == state.slot_served {
                if state.open < self.limit {
                    state.open += 1;
                    return None;
                }
                if let Some(evicted) = self.idle(state) {
                    return Some(evicted);
                }
            }
            self.shared.slot_freed.wait(state);
        }
    }

    /// Removes and returns the least recently used idle descriptor of the first shard holding
    /// one: one only the cache holds. Every shard stays locked through the choice, so no hit
    /// clones a descriptor seen idle.
    fn idle(&self, state: &mut Occupancy) -> Option<Arc<Descriptor>> {
        let mut shards: Vec<_> = self.shards.iter().map(lock).collect();
        for shard in &mut shards {
            let mut found = None;
            for (key, input) in shard.map.iter().rev() {
                if Arc::strong_count(input) == 1 {
                    found = Some(*key);
                    break;
                }
                examined(key);
            }
            if let Some(key) = found {
                state.retained -= 1;
                return shard.map.remove(&key);
            }
        }
        None
    }
}

pub(crate) use raw::block_payload;
pub use raw::{Reads, Row};

/// Fixed Rust page and metadata workspace admitted before a raw cursor is opened.
pub const READ_BYTES: usize = 384 << 10;

/// One stored version borrowed while its reader holds the bytes.
///
/// A body is never deleted; its value holds the body, and `hashed` whether its block's state
/// version is 1.
#[derive(Debug, Clone, Copy)]
pub struct Version<'row> {
    /// The complete stored key.
    pub key: &'row [u8],
    /// The block of this version.
    pub block: u32,
    /// The checked native value, absent for a deletion.
    pub value: Option<StorageBytes<&'row [u8]>>,
}

impl<'row> Version<'row> {
    pub(crate) fn checked(
        key: &'row [u8],
        block: u32,
        payload: &'row [u8],
    ) -> Result<Self, StoreError> {
        Ok(Self { key, block, value: storage(payload)? })
    }

    /// The version a native payload of `kind` holds.
    pub(crate) fn native(
        kind: raw::PayloadKind,
        key: &'row [u8],
        block: u32,
        payload: &'row [u8],
    ) -> Result<Self, StoreError> {
        match kind {
            raw::PayloadKind::Storage | raw::PayloadKind::Merkle | raw::PayloadKind::Index => {
                Self::checked(key, block, payload)
            }
            raw::PayloadKind::Extrinsic => {
                let (version, body) = body_payload(payload)?;
                Ok(Self::body(key, block, version, body))
            }
            raw::PayloadKind::Block => {
                Ok(Self { key, block, value: Some(StorageBytes { hashed: false, bytes: payload }) })
            }
        }
    }

    /// The version of a block's body.
    pub(crate) fn body(
        key: &'row [u8],
        block: u32,
        version: sp_storage::StateVersion,
        body: &'row [u8],
    ) -> Self {
        let hashed = version == sp_storage::StateVersion::V1;
        Self { key, block, value: Some(StorageBytes { hashed, bytes: body }) }
    }

    /// The extrinsics of a body's version, as [`extrinsics`] walks a body file's row.
    pub fn extrinsics(&self) -> Result<Extrinsics<'row>, StoreError> {
        let Some(StorageBytes { hashed, bytes }) = self.value else {
            return Err(StoreError::InvalidTag);
        };
        let version =
            if hashed { sp_storage::StateVersion::V1 } else { sp_storage::StateVersion::V0 };
        body_extrinsics(self.key, version, bytes)
    }
}

/// A native storage value, borrowed without allocating.
pub fn storage(payload: &[u8]) -> Result<Option<StorageBytes<&[u8]>>, StoreError> {
    let Some((&tag, bytes)) = payload.split_first() else {
        return Err(StoreError::UnexpectedEnd);
    };
    if tag == 0 && bytes.is_empty() {
        return Ok(None);
    }
    let Some((prefix, value)) = bytes.split_first_chunk::<4>() else {
        return Err(StoreError::InvalidTag);
    };
    if !matches!(tag, 1 | 2) {
        return Err(StoreError::InvalidTag);
    }
    let Ok(length) = usize::try_from(u32::from_le_bytes(*prefix)) else {
        return Err(StoreError::MalformedPage);
    };
    if value.len() != length {
        return Err(StoreError::MalformedPage);
    }
    Ok(Some(StorageBytes { hashed: tag == 2, bytes: value }))
}

/// The bytes of the key of a body file's row: its block number.
const BODY_KEY_BYTES: usize = 4;

/// The extrinsics of a body file's row, in order.
///
/// A block's number keys the row, which holds its state version's tag and its body as the network
/// encodes it. Each item is one extrinsic's ordinal, whether its extrinsics root hashes it and its
/// SCALE encoding, found by reading each length; an empty body yields the one item
/// `(None, false, [])` that stands for it.
pub fn extrinsics<'payload>(
    key: &[u8],
    payload: &'payload [u8],
) -> Result<Extrinsics<'payload>, StoreError> {
    let (version, body) = body_payload(payload)?;
    body_extrinsics(key, version, body)
}

/// A body file row's state version and body.
fn body_payload(payload: &[u8]) -> Result<(sp_storage::StateVersion, &[u8]), StoreError> {
    let Some((tag, body)) = payload.split_first() else { return Err(StoreError::InvalidTag) };
    let version = match tag {
        1 => sp_storage::StateVersion::V0,
        2 => sp_storage::StateVersion::V1,
        _ => return Err(StoreError::InvalidTag),
    };
    Ok((version, body))
}

fn body_extrinsics<'body>(
    key: &[u8],
    version: sp_storage::StateVersion,
    body: &'body [u8],
) -> Result<Extrinsics<'body>, StoreError> {
    if key.len() != BODY_KEY_BYTES {
        return Err(StoreError::MalformedPage);
    }
    let walk = crate::block::extrinsics(body, || StoreError::MalformedBody)?;
    let empty = walk.left() == 0;
    Ok(Extrinsics { walk, version, empty, next: 0 })
}

/// One extrinsic of a body file row; the empty body's one item has no ordinal and no bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Extrinsic<'payload> {
    /// The extrinsic's position in its body.
    pub ordinal: Option<u32>,
    /// Whether the extrinsics root hashes the extrinsic.
    pub hashed: bool,
    /// The extrinsic's SCALE encoding.
    pub encoded: &'payload [u8],
}

/// A walk over a body file row's extrinsics: see [`extrinsics`].
pub struct Extrinsics<'payload> {
    walk: crate::block::Extrinsics<'payload>,
    version: sp_storage::StateVersion,
    empty: bool,
    next: u32,
}

impl fmt::Debug for Extrinsics<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Extrinsics").field("next", &self.next).finish_non_exhaustive()
    }
}

impl Extrinsics<'_> {
    /// Where the next extrinsic starts in its body.
    pub(crate) fn offset(&self) -> usize {
        self.walk.offset()
    }

    /// The extrinsics the walk has left to yield, the empty body's one item counted.
    pub(crate) fn left(&self) -> u32 {
        self.walk.left() + u32::from(self.empty)
    }
}

impl<'payload> Iterator for Extrinsics<'payload> {
    type Item = Result<Extrinsic<'payload>, StoreError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.empty {
            self.empty = false;
            // reason: a walk with no extrinsic left yields only trailing bytes' refusal.
            let marker = Extrinsic { ordinal: None, hashed: false, encoded: &[] };
            return Some(match self.walk.next() {
                None => Ok(marker),
                Some(end) => end.map(|_| marker),
            });
        }
        let (encoded, _) = match self.walk.next()? {
            Ok(extrinsic) => extrinsic,
            Err(error) => return Some(Err(error)),
        };
        let index = self.next;
        self.next += 1;
        let hashed = crate::state::hashed(self.version, encoded.len());
        Some(Ok(Extrinsic { ordinal: Some(index), hashed, encoded }))
    }
}

/// Whether a file of `kind` holds a trie's storage: changes or a snapshot of the main trie or a
/// child trie, whose regions share a Keys dictionary and whose segments form arrays.
pub(crate) fn trie(kind: &Kind) -> bool {
    matches!(
        kind,
        Kind::Storage(
            Storage::Changes(Entry::Main(_) | Entry::Child(_))
                | Storage::Snapshot(Entry::Main(_) | Entry::Child(_))
        )
    )
}

pub(crate) fn payload_kind(kind: &Kind) -> raw::PayloadKind {
    packed::RegionRole::of(kind).payload()
}

/// The blocks a file's or a region's payload spans, both ends inside.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub(crate) struct Domain {
    /// The first block.
    pub first: u32,
    /// The last block.
    pub last: u32,
}

impl Domain {
    /// The blocks from the first to the last.
    pub(crate) const fn blocks(self) -> RangeInclusive<u32> {
        self.first..=self.last
    }
}

/// Native payload domain, including a Merkle changes file's verification base.
pub(crate) fn domain(kind: &Kind, range: &Range) -> Domain {
    packed::Kind::of(kind).domain(range)
}

/// A catalogued file's record with its logical writes decoded.
pub type Record = RecordOf<LogicalWrites>;

/// A catalogued file's identity, range, footer CRC and logical writes, stored in the layout of the
/// tuple of its fields in order. `Writes` is the logical writes, or their undecoded encoding.
#[derive(Debug, Clone, PartialEq, Eq, Encode)]
pub struct RecordOf<Writes> {
    /// The file's identity.
    pub file: File,
    /// The blocks and kind of the file.
    pub range: Range,
    /// The CRC of the file's footer.
    pub crc: u32,
    /// The logical writes the file keeps.
    pub writes: Writes,
}

impl<Writes: redb::Value + 'static> redb::Value for RecordOf<Writes> {
    type SelfType<'value>
        = RecordOf<Writes::SelfType<'value>>
    where
        Self: 'value;
    type AsBytes<'value>
        = Vec<u8>
    where
        Self: 'value;

    fn fixed_width() -> Option<usize> {
        // claim(wide-tuple): records written before are redb's encoding of this tuple.
        <(File, Range, u32, Writes) as redb::Value>::fixed_width()
    }

    fn from_bytes<'data>(data: &'data [u8]) -> Self::SelfType<'data>
    where
        Self: 'data,
    {
        // claim(wide-tuple): records written before are redb's encoding of this tuple.
        let stored = <(File, Range, u32, Writes) as redb::Value>::from_bytes(data);
        RecordOf { file: stored.0, range: stored.1, crc: stored.2, writes: stored.3 }
    }

    fn as_bytes<'value, 'stored: 'value>(
        value: &'value Self::SelfType<'stored>,
    ) -> Self::AsBytes<'value>
    where
        Self: 'stored,
    {
        // Each field's own encoding, framed as the tuple frames its fields, so no field is cloned
        // into a tuple of values.
        let file = <File as redb::Value>::as_bytes(&value.file);
        let range = <Range as redb::Value>::as_bytes(&value.range);
        let writes = Writes::as_bytes(&value.writes);
        // claim(wide-tuple): records written before are redb's encoding of this tuple.
        let encoded = (file.as_ref(), range.as_ref(), value.crc, writes.as_ref());
        // claim(wide-tuple): records written before are redb's encoding of this tuple.
        <(Stored<File>, Stored<Range>, u32, Stored<Writes>) as redb::Value>::as_bytes(&encoded)
    }

    fn type_name() -> redb::TypeName {
        // claim(wide-tuple): records written before are redb's encoding of this tuple.
        <(File, Range, u32, Writes) as redb::Value>::type_name()
    }
}

/// Logical writes kept by one local generation file, in native entry order.
#[derive(Debug, Clone, Default, PartialEq, Eq, Decode, DecodeWithMemTracking, Encode)]
pub struct LogicalWrites(Vec<(Entry, u64)>);

impl LogicalWrites {
    pub(crate) fn new(rows: Vec<(Entry, u64)>) -> Result<Self, StoreError> {
        if rows.iter().any(|(_, count)| *count == 0)
            || rows.array_windows().any(|[left, right]| left.0 >= right.0)
        {
            return Err(StoreError::InvalidOrder);
        }
        Ok(Self(rows))
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = &(Entry, u64)> {
        self.0.iter()
    }
}

/// A state history file's contents for one storage entry.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, DecodeWithMemTracking)]
pub enum Storage {
    /// The entry's changes over a block range.
    Changes(Entry),
    /// The entry's complete state at one block.
    Snapshot(Entry),
}

impl Encode for Storage {
    fn size_hint(&self) -> usize {
        match self {
            Self::Changes(entry) | Self::Snapshot(entry) => 1 + entry.size_hint(),
        }
    }

    fn encode_to<T: parity_scale_codec::Output + ?Sized>(&self, dest: &mut T) {
        match self {
            Self::Changes(entry) => {
                0_u8.encode_to(dest);
                entry.encode_to(dest);
            }
            Self::Snapshot(entry) => {
                1_u8.encode_to(dest);
                entry.encode_to(dest);
            }
        }
    }
}

impl parity_scale_codec::EncodeLike for Storage {}

impl Decode for Storage {
    fn decode<I: parity_scale_codec::Input>(
        input: &mut I,
    ) -> Result<Self, parity_scale_codec::Error> {
        match u8::decode(input)? {
            0 => Ok(Self::Changes(Entry::decode(input)?)),
            1 => Ok(Self::Snapshot(Entry::decode(input)?)),
            _ => Err(parity_scale_codec::Error::from(
                "Could not decode `Storage`, variant doesn't exist",
            )),
        }
    }
}

/// A chain history file's contents, whose tags follow those of [`Storage`] in a [`Kind`].
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, DecodeWithMemTracking)]
pub enum Chain {
    /// A full canonical boundary inventory at the first domain block, then changes whose
    /// Prefix and `ChildRoots` nodes are standalone suffix roots at their entry's full key depth.
    /// Short rows keep their inline value or V1 hash; a deletion removes the entry.
    Merkle,
    /// Canonical headers, bodies and justifications.
    Block,
}

impl Encode for Chain {
    fn size_hint(&self) -> usize {
        1
    }

    fn encode_to<T: parity_scale_codec::Output + ?Sized>(&self, dest: &mut T) {
        match self {
            Self::Merkle => 2_u8.encode_to(dest),
            Self::Block => 3_u8.encode_to(dest),
        }
    }
}

impl parity_scale_codec::EncodeLike for Chain {}

impl Decode for Chain {
    fn decode<I: parity_scale_codec::Input>(
        input: &mut I,
    ) -> Result<Self, parity_scale_codec::Error> {
        match u8::decode(input)? {
            2 => Ok(Self::Merkle),
            3 => Ok(Self::Block),
            _ => Err(parity_scale_codec::Error::from(
                "Could not decode `Chain`, variant doesn't exist",
            )),
        }
    }
}

/// A file's kind: state history of one storage entry, or chain history.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Kind {
    /// State history of one storage entry.
    Storage(Storage),
    /// Chain history.
    Chain(Chain),
}

impl From<Storage> for Kind {
    fn from(kind: Storage) -> Self {
        Self::Storage(kind)
    }
}

impl TryFrom<Kind> for Storage {
    type Error = StoreError;
    fn try_from(kind: Kind) -> Result<Self, StoreError> {
        match kind {
            Kind::Storage(kind) => Ok(kind),
            Kind::Chain(_) => Err(StoreError::InvalidTag),
        }
    }
}

impl fmt::Debug for Kind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Storage(kind) => kind.fmt(f),
            Self::Chain(kind) => kind.fmt(f),
        }
    }
}

impl Kind {
    /// The version this binary writes for a derived kind, which only the index files are; kept
    /// kinds carry none.
    pub(crate) fn derived(&self) -> Option<u8> {
        if matches!(
            self,
            Self::Storage(Storage::Changes(Entry::Index(_)) | Storage::Snapshot(Entry::Index(_)))
        ) {
            Some(INDEX_VERSION)
        } else {
            None
        }
    }
}

impl Encode for Kind {
    fn size_hint(&self) -> usize {
        #[expect(
            clippy::disallowed_methods,
            reason = "a kind that is not derived encodes no version"
        )]
        let derived = self.derived().map_or(0, |version| version.size_hint());
        match self {
            Self::Storage(kind) => kind.size_hint() + derived,
            Self::Chain(kind) => kind.size_hint(),
        }
    }

    fn encode_to<T: parity_scale_codec::Output + ?Sized>(&self, dest: &mut T) {
        match self {
            Self::Storage(kind) => kind.encode_to(dest),
            Self::Chain(kind) => kind.encode_to(dest),
        }
        if let Some(version) = self.derived() {
            version.encode_to(dest);
        }
    }
}

impl DecodeWithMemTracking for Kind {}
impl Decode for Kind {
    fn decode<I: parity_scale_codec::Input>(
        input: &mut I,
    ) -> Result<Self, parity_scale_codec::Error> {
        let kind = match u8::decode(input)? {
            0 => Self::Storage(Storage::Changes(Entry::decode(input)?)),
            1 => Self::Storage(Storage::Snapshot(Entry::decode(input)?)),
            2 => Self::Chain(Chain::Merkle),
            3 => Self::Chain(Chain::Block),
            _ => return Err(parity_scale_codec::Error::from("invalid Kind variant")),
        };
        match kind.derived() {
            Some(version) if u8::decode(input)? != version => {
                Err(parity_scale_codec::Error::from("derived Kind of another version"))
            }
            Some(_) | None => Ok(kind),
        }
    }
}

/// Files block facts; this value does not authenticate a file.
#[derive(Debug, Clone, PartialEq, Eq, DecodeWithMemTracking)]
pub enum Range {
    /// The complete state at one block.
    Snapshot(u32),
    /// Changes over a block range.
    Changes(RangeInclusive<u32>),
    /// A kept segment of a small close or an execution interval, which its range merge
    /// replaces; its file declares the `Changes` range of the same blocks.
    Segment(RangeInclusive<u32>),
}

impl Encode for Range {
    fn size_hint(&self) -> usize {
        match self {
            Self::Snapshot(block) => 1 + block.size_hint(),
            Self::Changes(blocks) | Self::Segment(blocks) => 1 + Encode::size_hint(blocks),
        }
    }

    fn encode_to<T: parity_scale_codec::Output + ?Sized>(&self, dest: &mut T) {
        match self {
            Self::Snapshot(block) => {
                0_u8.encode_to(dest);
                block.encode_to(dest);
            }
            Self::Changes(blocks) => {
                1_u8.encode_to(dest);
                blocks.encode_to(dest);
            }
            Self::Segment(blocks) => {
                2_u8.encode_to(dest);
                blocks.encode_to(dest);
            }
        }
    }
}

impl parity_scale_codec::EncodeLike for Range {}

impl Decode for Range {
    fn decode<I: parity_scale_codec::Input>(
        input: &mut I,
    ) -> Result<Self, parity_scale_codec::Error> {
        match u8::decode(input)? {
            0 => Ok(Self::Snapshot(u32::decode(input)?)),
            1 => Ok(Self::Changes(RangeInclusive::decode(input)?)),
            2 => Ok(Self::Segment(RangeInclusive::decode(input)?)),
            _ => Err(parity_scale_codec::Error::from(
                "Could not decode `Range`, variant doesn't exist",
            )),
        }
    }
}

impl Range {
    pub(crate) fn blocks(&self) -> RangeInclusive<u32> {
        match self {
            Self::Snapshot(block) => *block..=*block,
            Self::Changes(blocks) | Self::Segment(blocks) => blocks.clone(),
        }
    }

    /// The range a file of this record declares: a segment's file is a changes file.
    pub(crate) fn file(&self) -> Self {
        match self {
            Self::Snapshot(block) => Self::Snapshot(*block),
            Self::Changes(blocks) | Self::Segment(blocks) => Self::Changes(blocks.clone()),
        }
    }
}

impl redb::Key for Kind {
    fn compare(data1: &[u8], data2: &[u8]) -> core::cmp::Ordering {
        data1.cmp(data2)
    }
}

/// Implements `redb::Value` for each listed type, stored as its SCALE encoding under the given
/// type name.
///
/// `scale_value!(Kind => "shukuzo::file::Kind")` expands to:
///
/// ```text
/// impl redb::Value for Kind {
///     type SelfType<'value> = Self;
///     type AsBytes<'value> = Vec<u8>;
///
///     fn fixed_width() -> Option<usize> {
///         None
///     }
///
///     fn from_bytes<'data>(mut data: &'data [u8]) -> Self
///     where
///         Self: 'data,
///     {
///         // reason: redb hands back only the bytes `as_bytes` wrote.
///         Self::decode(&mut data).expect("a stored value decodes as encoded")
///     }
///
///     fn as_bytes<'value, 'stored: 'value>(value: &'value Self) -> Vec<u8>
///     where
///         Self: 'stored,
///     {
///         value.encode()
///     }
///
///     fn type_name() -> redb::TypeName {
///         redb::TypeName::new("shukuzo::file::Kind")
///     }
/// }
/// ```
macro_rules! scale_value {
    ($($stored:ty => $name:literal),+ $(,)?) => {
        $(
            impl redb::Value for $stored {
                type SelfType<'value> = Self;
                type AsBytes<'value> = Vec<u8>;

                fn fixed_width() -> Option<usize> {
                    None
                }

                fn from_bytes<'data>(mut data: &'data [u8]) -> Self
                where
                    Self: 'data,
                {
                    // reason: redb hands back only the bytes `as_bytes` wrote.
                    Self::decode(&mut data).expect("a stored value decodes as encoded")
                }

                fn as_bytes<'value, 'stored: 'value>(value: &'value Self) -> Vec<u8>
                where
                    Self: 'stored,
                {
                    value.encode()
                }

                fn type_name() -> redb::TypeName {
                    redb::TypeName::new($name)
                }
            }
        )+
    };
}

scale_value!(
    Kind => "shukuzo::file::Kind",
    Range => "shukuzo::file::Range",
    LogicalWrites => "shukuzo::file::LogicalWrites",
);

/// A decoded identity claims bytes; it proves no file content.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, DecodeWithMemTracking, Encode)]
pub struct File {
    hash: H256,
    bytes: u64,
}

/// A writer passing its bytes to `output` while computing their [`File`] identity, so a file
/// written here is hashed as it is written; [`File::import`] hashes a reader through it.
pub(crate) struct Identity<W> {
    output: W,
    hash: blake2b_simd::State,
    bytes: u64,
}

impl<W> Identity<W> {
    pub(crate) fn new(output: W) -> Self {
        Self { output, hash: blake2b_simd::Params::new().hash_length(32).to_state(), bytes: 0 }
    }

    /// The identity of the bytes written, and the output they went to.
    pub(crate) fn finish(self) -> (File, W) {
        let file =
            File { hash: H256::from_slice(self.hash.finalize().as_bytes()), bytes: self.bytes };
        (file, self.output)
    }
}

impl<W: io::Write> io::Write for Identity<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let written = self.output.write(buf)?;
        let kept = buf.get(..written).expect("a write reports at most the bytes it was given");
        let _ = self.hash.update(kept);
        self.bytes += u64::try_from(written).expect("a written length fits 64 bits");
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.output.flush()
    }
}

impl File {
    /// Hashes from the caller's current position through EOF without seeking.
    #[cfg(any(test, feature = "testing"))]
    pub fn import(reader: &mut dyn io::Read) -> io::Result<Self> {
        let mut identity = Identity::new(io::sink());
        let _ = io::copy(reader, &mut identity)?;
        Ok(identity.finish().0)
    }

    /// The BLAKE2b-256 hash of the file's bytes.
    pub fn hash(&self) -> H256 {
        self.hash
    }

    /// The file's length in bytes.
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// The file's name: its hash in lowercase hex.
    pub fn name(&self) -> String {
        format!("{:x}", self.hash)
    }
}

/// The bytes of a file's hash.
const HASH_BYTES: usize = 32;

impl redb::Value for File {
    type SelfType<'value> = Self;
    type AsBytes<'value> = <([u8; HASH_BYTES], u64) as redb::Value>::AsBytes<'value>;

    fn fixed_width() -> Option<usize> {
        <([u8; HASH_BYTES], u64) as redb::Value>::fixed_width()
    }

    fn from_bytes<'data>(data: &'data [u8]) -> Self::SelfType<'data>
    where
        Self: 'data,
    {
        let (hash, bytes) = <([u8; HASH_BYTES], u64) as redb::Value>::from_bytes(data);
        Self { hash: H256::from(hash), bytes }
    }

    fn as_bytes<'value, 'stored: 'value>(
        value: &'value Self::SelfType<'stored>,
    ) -> Self::AsBytes<'value>
    where
        Self: 'stored,
    {
        <([u8; HASH_BYTES], u64) as redb::Value>::as_bytes(&(value.hash.0, value.bytes))
    }

    fn type_name() -> redb::TypeName {
        redb::TypeName::new("shukuzo::File")
    }
}
