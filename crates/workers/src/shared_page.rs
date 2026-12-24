//! Read-only shared status page and wakeup descriptor between node and serving process.
//!
//! One task in the serving process owns `wakeup_fd()` and drains it after each wakeup, then
//! dispatches changes in `chain_seq`, `pool_seq`, `ready_revision`, `forms_seq`, and `sync_seq`
//! to local consumers.

#[cfg(target_os = "linux")]
use core::sync::atomic;
#[cfg(target_os = "linux")]
use std::os::fd::{AsFd as _, AsRawFd as _, BorrowedFd, OwnedFd};

#[cfg(target_os = "linux")]
use rustix::event::{self, EventfdFlags};
#[cfg(target_os = "linux")]
use rustix::fs::{self, MemfdFlags, Mode, OFlags, SealFlags};
use rustix::io::Errno;
#[cfg(target_os = "linux")]
use rustix::mm::{self, MapFlags, ProtFlags};

/// Size of the shared status page in bytes.
pub const PAGE_BYTES: usize = 4096;

#[cfg(target_os = "linux")]
const PAGE_BYTES_U64: u64 = 4096;

#[cfg(target_os = "linux")]
const PAGE_BYTES_I64: i64 = 4096;

/// Length of a block hash in bytes.
pub const HASH_BYTES: usize = 32;

/// The node is performing major synchronization.
pub const IS_MAJOR_SYNCING: u32 = 1 << 0;

/// The chain uses BABE block authorship.
pub const IS_BABE: u32 = 1 << 1;

/// The store holds finalized state.
pub const HAS_FINALIZED_STATE: u32 = 1 << 2;

/// The network is listening on at least one address.
pub const IS_LISTENING: u32 = 1 << 3;

/// The node's chain configuration expects network peers (static for `system_health`).
pub const SHOULD_HAVE_PEERS: u32 = 1 << 4;

/// `pool_maintained_hash` and `pool_maintained_number` hold a published pool fork block.
pub const HAS_POOL_MAINTAINED: u32 = 1 << 5;

/// `block_gap_start` and `block_gap_end` hold a non-empty store block gap range.
pub const HAS_BLOCK_GAP: u32 = 1 << 6;

/// `first_kept_state` holds the store's synchronous kept-state floor.
pub const HAS_STATE_FLOOR: u32 = 1 << 7;

/// Consistent lock-free snapshot read from the shared status page.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Snapshot {
    /// Latest 1-based chain event log sequence assigned by the node before publishing.
    pub chain_seq: u64,
    /// Contiguous latest 1-based sequence of the node's ready-promotion log (`PoolReady`).
    pub pool_seq: u64,
    /// Monotonic counter bumped on every watched-transaction status append (`PoolStatuses`).
    pub status_seq: u64,
    /// Monotonic pool ready-publication revision matching `pool.rs` `ready_revision`.
    pub ready_revision: u64,
    /// Monotonic counter bumped whenever the node's runtime-forms thread finishes or fails compiling a form.
    pub forms_seq: u64,
    /// Monotonic counter bumped on every sync, peer count, or listener status change.
    pub sync_seq: u64,
    /// Current best block hash.
    pub best_hash: [u8; HASH_BYTES],
    /// Current finalized block hash.
    pub finalized_hash: [u8; HASH_BYTES],
    /// Immutable genesis block hash.
    pub genesis_hash: [u8; HASH_BYTES],
    /// Native block hash of the pool's current maintained ready view (valid when `HAS_POOL_MAINTAINED`).
    pub pool_maintained_hash: [u8; HASH_BYTES],
    /// Current best block number.
    pub best_number: u32,
    /// Current finalized block number.
    pub finalized_number: u32,
    /// Native block number of the pool's current maintained ready view (valid when `HAS_POOL_MAINTAINED`).
    pub pool_maintained_number: u32,
    /// Inclusive start block number of any store block gap (valid when `HAS_BLOCK_GAP`).
    pub block_gap_start: u32,
    /// Inclusive end block number of any store block gap (valid when `HAS_BLOCK_GAP`).
    pub block_gap_end: u32,
    /// Count of current unfinalized leaves in the block tree.
    pub number_leaves: u32,
    /// Bitmask of status flags (`IS_MAJOR_SYNCING`, `IS_BABE`, `HAS_FINALIZED_STATE`,
    /// `IS_LISTENING`, `SHOULD_HAVE_PEERS`, `HAS_POOL_MAINTAINED`, `HAS_BLOCK_GAP`,
    /// `HAS_STATE_FLOOR`).
    pub flags: u32,
    /// Lowest finalized canonical block number guaranteed unpruned (valid when `HAS_STATE_FLOOR`).
    pub first_kept_state: u32,
    /// Number of transactions currently in the ready pool queue.
    pub ready: u64,
    /// Total encoded bytes in the ready pool queue.
    pub ready_bytes: u64,
    /// Number of transactions currently in the future pool queue.
    pub future: u64,
    /// Total encoded bytes in the future pool queue.
    pub future_bytes: u64,
    /// Number of connected network peers for lock-free `system_health` and `net_peerCount`.
    pub connected_peers: u64,
}

impl Snapshot {
    /// Returns a zeroed snapshot seeded with `genesis_hash` and `flags`.
    pub const fn initial(genesis_hash: &[u8; HASH_BYTES], flags: u32) -> Self {
        Self {
            chain_seq: 0,
            pool_seq: 0,
            status_seq: 0,
            ready_revision: 0,
            forms_seq: 0,
            sync_seq: 0,
            best_hash: *genesis_hash,
            finalized_hash: *genesis_hash,
            genesis_hash: *genesis_hash,
            pool_maintained_hash: [0; HASH_BYTES],
            best_number: 0,
            finalized_number: 0,
            pool_maintained_number: 0,
            block_gap_start: 0,
            block_gap_end: 0,
            number_leaves: 1,
            flags,
            first_kept_state: 0,
            ready: 0,
            ready_bytes: 0,
            future: 0,
            future_bytes: 0,
            connected_peers: 0,
        }
    }

    /// Whether the node is currently performing major synchronization.
    pub const fn is_major_syncing(&self) -> bool {
        self.flags & IS_MAJOR_SYNCING != 0
    }

    /// Whether the chain uses BABE block authorship.
    pub const fn is_babe(&self) -> bool {
        self.flags & IS_BABE != 0
    }

    /// Whether the store currently holds finalized state.
    pub const fn has_finalized_state(&self) -> bool {
        self.flags & HAS_FINALIZED_STATE != 0
    }

    /// Whether the network is listening on at least one address.
    pub const fn is_listening(&self) -> bool {
        self.flags & IS_LISTENING != 0
    }

    /// Whether the node's chain configuration expects network peers (`system_health`).
    pub const fn should_have_peers(&self) -> bool {
        self.flags & SHOULD_HAVE_PEERS != 0
    }

    /// Returns the pool's current maintained `(number, hash)` when the pool is not parked.
    pub const fn pool_maintained(&self) -> Option<(u32, [u8; HASH_BYTES])> {
        if self.flags & HAS_POOL_MAINTAINED != 0 {
            Some((self.pool_maintained_number, self.pool_maintained_hash))
        } else {
            None
        }
    }

    /// Returns the store's inclusive `(start, end)` warp-sync/backfill block gap range
    /// (`MissingHeaderAndBody`) when present.
    pub const fn block_gap(&self) -> Option<(u32, u32)> {
        if self.flags & HAS_BLOCK_GAP != 0 {
            Some((self.block_gap_start, self.block_gap_end))
        } else {
            None
        }
    }

    /// Whether `first_kept_state` carries a synchronous kept-state floor.
    pub const fn has_state_floor(&self) -> bool {
        self.flags & HAS_STATE_FLOOR != 0
    }

    /// Returns the lowest finalized canonical block number guaranteed unpruned when published.
    pub const fn first_kept_state(&self) -> Option<u32> {
        if self.has_state_floor() { Some(self.first_kept_state) } else { None }
    }
}

/// Number of 64-bit words in one [`Snapshot`].
#[cfg(target_os = "linux")]
const SNAPSHOT_WORDS: usize = size_of::<Snapshot>() / size_of::<u64>();

const _: () = assert!(
    size_of::<Snapshot>()
        == size_of::<[u64; 11]>() + size_of::<[[u8; HASH_BYTES]; 4]>() + size_of::<[u32; 8]>(),
    "Snapshot has no implicit padding bytes",
);
const _: () = assert!(size_of::<Snapshot>() == 248, "Snapshot C layout must remain 248 bytes");
const _: () = assert!(
    align_of::<Snapshot>() == align_of::<u64>(),
    "Snapshot must have 8-byte alignment for word-wise seqlock transfer",
);

/// Explicit C-ABI layout mapped into the 4 KiB shared status page.
///
/// The seqlock word `seq` is odd while a single writer updates `words` and even when
/// all payload words form a consistent [`Snapshot`].
#[cfg(target_os = "linux")]
#[expect(
    clippy::disallowed_types,
    reason = "seqlock fields live in a mapped cross-process shared page"
)]
#[repr(C)]
#[derive(Debug)]
struct RawPage {
    seq: atomic::AtomicU64,
    words: [atomic::AtomicU64; SNAPSHOT_WORDS],
}

/// Transaction-pool sequences, ready revision, maintained block, and queue counts published by the
/// node's single pool actor in monotonic order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PoolUpdate {
    /// Contiguous latest 1-based sequence of the ready-promotion log (`0` while empty).
    pub seq: u64,
    /// Monotonic counter bumped on every watched-transaction status append (`0` while empty).
    pub status_seq: u64,
    /// Monotonic pool ready-publication revision matching `pool.rs` `ready_revision`.
    pub ready_revision: u64,
    /// Current maintained `(block_number, block_hash)`, or `None` when the pool is parked.
    pub maintained: Option<(u32, [u8; HASH_BYTES])>,
    /// Number of transactions currently in the ready queue.
    pub ready: u64,
    /// Total encoded bytes in the ready queue.
    pub ready_bytes: u64,
    /// Number of transactions currently in the future queue.
    pub future: u64,
    /// Total encoded bytes in the future queue.
    pub future_bytes: u64,
}

/// Synchronous store head, block gap, and kept-state floor published on commit, finalize, revert,
/// backfill, close, and prune.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoreStateUpdate {
    /// Current best block hash.
    pub best_hash: [u8; HASH_BYTES],
    /// Current best block number.
    pub best_number: u32,
    /// Current finalized block hash.
    pub finalized_hash: [u8; HASH_BYTES],
    /// Current finalized block number.
    pub finalized_number: u32,
    /// Count of current unfinalized leaves in the block tree.
    pub number_leaves: u32,
    /// Optional inclusive store block gap range `(start, end)`.
    pub block_gap: Option<(u32, u32)>,
    /// Whether the store holds finalized state.
    pub has_finalized_state: bool,
    /// Lowest finalized canonical block number guaranteed unpruned, when finalized state is held.
    pub first_kept_state: Option<u32>,
}

/// Chain event sequence and consensus metadata published without overwriting synchronous store heads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChainEventUpdate {
    /// Monotonic 1-based sequence assigned by the node's chain event log before publishing.
    pub seq: u64,
    /// Whether the active consensus engine is BABE.
    pub is_babe: bool,
}

/// Sync, peer count, and listener status flags published to the shared page.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SyncUpdate {
    /// Whether the node is performing major synchronization.
    pub is_major_syncing: bool,
    /// Whether the network is listening on at least one address.
    pub is_listening: bool,
    /// Number of connected network peers.
    pub connected_peers: u64,
}

#[cfg(target_os = "linux")]
const _: () = assert!(size_of::<RawPage>() <= PAGE_BYTES, "RawPage must fit inside one 4 KiB page");
#[cfg(target_os = "linux")]
const _: () = assert!(size_of::<RawPage>() == 256, "RawPage C layout must remain 256 bytes");
#[cfg(target_os = "linux")]
const _: () = assert!(
    align_of::<RawPage>() == align_of::<u64>(),
    "RawPage must have 8-byte alignment for atomic u64 words"
);

#[cfg(target_os = "linux")]
impl RawPage {
    fn write(&self, seqlock: &mut u64, snapshot: &Snapshot) {
        let writing = seqlock.wrapping_add(1);
        let finished = seqlock.wrapping_add(2);
        *seqlock = finished;
        // reason: paired with the release fence below so readers see the odd sequence before payload writes.
        self.seq.store(writing, atomic::Ordering::Relaxed);
        // reason: prevents payload stores from reordering before the odd seqlock announcement.
        atomic::fence(atomic::Ordering::Release);
        // SAFETY: `Snapshot` is `#[repr(C)]`, 8-byte aligned, has no padding bytes, and matches `[u64; SNAPSHOT_WORDS]`.
        let words = unsafe { &*core::ptr::from_ref(snapshot).cast::<[u64; SNAPSHOT_WORDS]>() };
        // reason: both arrays have length SNAPSHOT_WORDS.
        for (target, word) in self.words.iter().zip(words) {
            // reason: protected by the surrounding seqlock release fence and even release store.
            target.store(*word, atomic::Ordering::Relaxed);
        }
        // reason: publishes all payload stores to readers acquiring `seq`.
        self.seq.store(finished, atomic::Ordering::Release);
    }

    fn read(&self) -> Snapshot {
        // Bound: each retry observes a completed write from the serialized writer and spins while odd.
        loop {
            // reason: synchronizes with writer's even release store before reading payload words.
            let before = self.seq.load(atomic::Ordering::Acquire);
            if before & 1 != 0 {
                core::hint::spin_loop();
                continue;
            }
            let mut words = [0_u64; SNAPSHOT_WORDS];
            // reason: both arrays have length SNAPSHOT_WORDS.
            for (slot, source) in words.iter_mut().zip(&self.words) {
                // reason: validated by matching even `before`/`after` sequence numbers and acquire fence.
                *slot = source.load(atomic::Ordering::Relaxed);
            }
            // reason: prevents payload loads from reordering after the concluding sequence check.
            atomic::fence(atomic::Ordering::Acquire);
            // reason: paired with the acquire fence above to detect any concurrent write.
            let after = self.seq.load(atomic::Ordering::Relaxed);
            if before == after {
                // SAFETY: `Snapshot` is `#[repr(C)]`, 8-byte aligned, has no padding bytes, and accepts any bit pattern.
                return unsafe { *core::ptr::from_ref(&words).cast::<Snapshot>() };
            }
            core::hint::spin_loop();
        }
    }
}

#[cfg(target_os = "linux")]
#[clippy::has_significant_drop]
#[derive(Debug)]
struct PageMemory {
    pointer: *mut core::ffi::c_void,
}

// SAFETY: `PageMemory` owns a page-aligned `PAGE_BYTES` mapping from a sealed `memfd` whose
// contents are accessed solely through atomic words in `RawPage`.
#[cfg(target_os = "linux")]
unsafe impl Send for PageMemory {}

// SAFETY: shared references access `RawPage` only through atomic operations.
#[cfg(target_os = "linux")]
unsafe impl Sync for PageMemory {}

#[cfg(target_os = "linux")]
impl PageMemory {
    fn map(fd: BorrowedFd<'_>, protection: ProtFlags) -> Result<Self, Errno> {
        // SAFETY: the kernel chooses an unused page-aligned address for `PAGE_BYTES` backed by `fd`.
        let pointer = unsafe {
            mm::mmap(core::ptr::null_mut(), PAGE_BYTES, protection, MapFlags::SHARED, fd, 0)
        }?;
        Ok(Self { pointer })
    }

    fn page(&self) -> &RawPage {
        // SAFETY: `mmap` returns a page-aligned mapping of `PAGE_BYTES >= size_of::<RawPage>()`
        // backed by zero-initialized `memfd` memory sealed against shrinking.
        unsafe { &*self.pointer.cast::<RawPage>() }
    }
}

#[cfg(target_os = "linux")]
impl Drop for PageMemory {
    fn drop(&mut self) {
        // SAFETY: `self.pointer` was returned by `mmap` with length `PAGE_BYTES` and is unmapped once.
        let unmap = unsafe { mm::munmap(self.pointer, PAGE_BYTES) };
        // reason: drop cannot propagate an error and the mapping is no longer referenced.
        unmap.unwrap_or(());
    }
}

#[cfg(target_os = "linux")]
#[derive(Debug)]
struct Published {
    snapshot: Snapshot,
    seqlock: u64,
}

/// Node-side read-write publisher for the shared status page and wakeup `eventfd`.
#[cfg(target_os = "linux")]
#[derive(Debug)]
pub struct SharedPageWriter {
    memfd: OwnedFd,
    memory: PageMemory,
    wakeup: OwnedFd,
    #[expect(clippy::disallowed_types, reason = "serializes concurrent node-side publishers")]
    state: std::sync::Mutex<Published>,
}

#[cfg(target_os = "linux")]
impl SharedPageWriter {
    /// Creates a sealed 4 KiB `memfd` and non-blocking `eventfd`, seeded with `initial`.
    ///
    /// Maps the node's read-write page first and then seals `FUTURE_WRITE` so no subsequent
    /// descriptor reopen or mapping can obtain write access to the page.
    pub fn try_new(initial: &Snapshot) -> Result<Self, Errno> {
        let memfd = fs::memfd_create(
            c"shukuzo-shared-page",
            MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING,
        )?;
        fs::ftruncate(&memfd, PAGE_BYTES_U64)?;
        let memory = PageMemory::map(memfd.as_fd(), ProtFlags::READ | ProtFlags::WRITE)?;
        fs::fcntl_add_seals(
            &memfd,
            SealFlags::SHRINK | SealFlags::GROW | SealFlags::FUTURE_WRITE | SealFlags::SEAL,
        )?;
        let mut seqlock: u64 = 0;
        memory.page().write(&mut seqlock, initial);
        let wakeup = event::eventfd(0, EventfdFlags::CLOEXEC | EventfdFlags::NONBLOCK)?;
        #[expect(clippy::disallowed_types, reason = "the mutex that the `state` field declares")]
        let state = std::sync::Mutex::new(Published { snapshot: *initial, seqlock });
        Ok(Self { memfd, memory, wakeup, state })
    }

    /// Synchronously publishes store heads, block gap, and the kept-state floor into the shared
    /// page without altering `chain_seq`, signaling the wakeup `eventfd` only when a field changes.
    pub fn publish_store_state(&self, update: &StoreStateUpdate) {
        self.publish(|snapshot| {
            snapshot.best_hash = update.best_hash;
            snapshot.best_number = update.best_number;
            snapshot.finalized_hash = update.finalized_hash;
            snapshot.finalized_number = update.finalized_number;
            snapshot.number_leaves = update.number_leaves;
            snapshot.first_kept_state = update.first_kept_state.unwrap_or(0);
            let (start, end) = update.block_gap.unwrap_or((0, 0));
            snapshot.block_gap_start = start;
            snapshot.block_gap_end = end;
            let mut active = 0;
            if update.block_gap.is_some() {
                active |= HAS_BLOCK_GAP;
            }
            if update.has_finalized_state {
                active |= HAS_FINALIZED_STATE;
            }
            if update.first_kept_state.is_some() {
                active |= HAS_STATE_FLOOR;
            }
            update_flags(
                &mut snapshot.flags,
                HAS_BLOCK_GAP | HAS_FINALIZED_STATE | HAS_STATE_FLOOR,
                active,
            );
        });
    }

    /// Publishes an updated `chain_seq` and consensus engine flag without overwriting synchronous
    /// store head, block gap, or kept-state floor fields.
    pub fn publish_chain_event(&self, update: ChainEventUpdate) {
        self.publish(|snapshot| {
            assert!(
                update.seq >= snapshot.chain_seq,
                "chain_seq published out of order by single chain event writer"
            );
            snapshot.chain_seq = update.seq;
            update_flags(&mut snapshot.flags, IS_BABE, if update.is_babe { IS_BABE } else { 0 });
        });
    }

    /// Publishes the latest monotonic ready-log sequence, watched-status sequence, ready revision,
    /// maintained block, and counts from the node's single pool actor.
    pub fn publish_pool(&self, update: &PoolUpdate) {
        self.publish(|snapshot| {
            assert!(
                update.seq >= snapshot.pool_seq,
                "pool_seq published out of order by single pool writer"
            );
            assert!(
                update.status_seq >= snapshot.status_seq,
                "status_seq published out of order by single pool writer"
            );
            assert!(
                update.ready_revision >= snapshot.ready_revision,
                "ready_revision published out of order by single pool writer"
            );
            snapshot.pool_seq = update.seq;
            snapshot.status_seq = update.status_seq;
            snapshot.ready_revision = update.ready_revision;
            let (number, hash) = update.maintained.unwrap_or((0, [0; HASH_BYTES]));
            snapshot.pool_maintained_number = number;
            snapshot.pool_maintained_hash = hash;
            update_flags(
                &mut snapshot.flags,
                HAS_POOL_MAINTAINED,
                if update.maintained.is_some() { HAS_POOL_MAINTAINED } else { 0 },
            );
            snapshot.ready = update.ready;
            snapshot.ready_bytes = update.ready_bytes;
            snapshot.future = update.future;
            snapshot.future_bytes = update.future_bytes;
        });
    }

    /// Bumps `forms_seq` after the node's runtime-forms thread finishes compiling a queued form.
    pub fn publish_form_ready(&self) {
        self.publish(|snapshot| {
            snapshot.forms_seq = snapshot.forms_seq.wrapping_add(1);
        });
    }

    /// Publishes major-sync, listener, and connected-peer status and bumps `sync_seq` on change.
    pub fn publish_sync(&self, update: SyncUpdate) {
        self.publish(|snapshot| {
            let previous = *snapshot;
            let mut active = 0;
            if update.is_major_syncing {
                active |= IS_MAJOR_SYNCING;
            }
            if update.is_listening {
                active |= IS_LISTENING;
            }
            update_flags(&mut snapshot.flags, IS_MAJOR_SYNCING | IS_LISTENING, active);
            snapshot.connected_peers = update.connected_peers;
            if *snapshot != previous {
                snapshot.sync_seq = snapshot.sync_seq.wrapping_add(1);
            }
        });
    }

    /// Returns the most recently published snapshot.
    pub fn snapshot(&self) -> Snapshot {
        self.lock().snapshot
    }

    /// Reopens the `memfd` read-only and duplicates the wakeup `eventfd` for a serving process.
    pub fn open_readonly(&self) -> Result<(OwnedFd, OwnedFd), Errno> {
        let path = format!("/proc/self/fd/{}", self.memfd.as_raw_fd());
        let page = fs::open(path.as_str(), OFlags::RDONLY | OFlags::CLOEXEC, Mode::empty())?;
        let wakeup = rustix::io::fcntl_dupfd_cloexec(&self.wakeup, 0)?;
        Ok((page, wakeup))
    }

    /// Creates a read-only reader mapped from this writer's `O_RDONLY` reopened `memfd`.
    pub fn reader(&self) -> Result<SharedPageReader, Errno> {
        let (page, wakeup) = self.open_readonly()?;
        SharedPageReader::try_from_fds(page.as_fd(), wakeup)
    }

    fn publish<F: FnOnce(&mut Snapshot)>(&self, update: F) {
        let mut guard = self.lock();
        let previous = guard.snapshot;
        update(&mut guard.snapshot);
        if guard.snapshot == previous {
            return;
        }
        let snapshot = guard.snapshot;
        self.memory.page().write(&mut guard.seqlock, &snapshot);
        drop(guard);
        self.signal();
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Published> {
        match self.state.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    fn signal(&self) {
        #[expect(
            clippy::host_endian_bytes,
            reason = "Linux eventfd writes a host-endian u64 counter"
        )]
        let tick = 1_u64.to_ne_bytes();
        let result = rustix::io::retry_on_intr(|| rustix::io::write(&self.wakeup, &tick));
        // reason: on a valid non-blocking eventfd the only failure is EAGAIN at counter saturation.
        let _ = result.unwrap_or(0);
    }
}

/// Node-side shared status page publisher (Linux-only; unconstructible on other platforms).
#[cfg(not(target_os = "linux"))]
#[derive(Debug)]
pub struct SharedPageWriter(core::convert::Infallible);

#[cfg(not(target_os = "linux"))]
impl SharedPageWriter {
    /// Returns `ENOSYS` on non-Linux platforms where `memfd` and `eventfd` are unavailable.
    pub const fn try_new(_initial: &Snapshot) -> Result<Self, Errno> {
        Err(Errno::NOSYS)
    }

    /// Synchronously publishes store heads, block gap, and the kept-state floor.
    pub const fn publish_store_state(&self, _update: &StoreStateUpdate) {
        match self.0 {}
    }

    /// Publishes a chain event sequence and consensus metadata update.
    pub const fn publish_chain_event(&self, _update: ChainEventUpdate) {
        match self.0 {}
    }

    /// Records the latest pool sequence, ready revision, maintained block, and counts.
    pub const fn publish_pool(&self, _update: &PoolUpdate) {
        match self.0 {}
    }

    /// Bumps `forms_seq` after a compiled runtime form becomes ready.
    pub const fn publish_form_ready(&self) {
        match self.0 {}
    }

    /// Publishes major-sync, listener, and connected-peer status, bumping `sync_seq` on change.
    pub const fn publish_sync(&self, _update: SyncUpdate) {
        match self.0 {}
    }

    /// Returns the most recently published snapshot.
    pub const fn snapshot(&self) -> Snapshot {
        match self.0 {}
    }

    /// Creates a read-only reader mapped from this writer.
    pub const fn reader(&self) -> Result<SharedPageReader, Errno> {
        match self.0 {}
    }
}

/// Serving-process read-only view of the shared status page and its wakeup descriptor.
#[cfg(target_os = "linux")]
#[derive(Debug)]
pub struct SharedPageReader {
    memory: PageMemory,
    wakeup: OwnedFd,
}

#[cfg(target_os = "linux")]
impl SharedPageReader {
    /// Maps a read-only shared page descriptor and attaches its non-blocking wakeup `eventfd`.
    pub fn try_from_fds(page: BorrowedFd<'_>, wakeup: OwnedFd) -> Result<Self, Errno> {
        let stat = fs::fstat(page)?;
        if stat.st_size < PAGE_BYTES_I64 {
            return Err(Errno::INVAL);
        }
        let memory = PageMemory::map(page, ProtFlags::READ)?;
        Ok(Self { memory, wakeup })
    }

    /// Reads a consistent lock-free snapshot from the shared page.
    pub fn snapshot(&self) -> Snapshot {
        self.memory.page().read()
    }

    /// Borrows the non-blocking wakeup `eventfd` for readiness polling.
    pub fn wakeup_fd(&self) -> BorrowedFd<'_> {
        self.wakeup.as_fd()
    }

    /// Drains accumulated wakeup signals without blocking.
    pub fn drain_wakeup(&self) -> Result<(), Errno> {
        let mut raw = [0_u8; size_of::<u64>()];
        match rustix::io::retry_on_intr(|| rustix::io::read(&self.wakeup, &mut raw)) {
            Ok(_) | Err(Errno::AGAIN) => Ok(()),
            Err(error) => Err(error),
        }
    }
}

#[cfg(target_os = "linux")]
const fn update_flags(flags: &mut u32, clear: u32, set: u32) {
    *flags = (*flags & !clear) | set;
}

/// Serving-process read-only view of the shared status page on non-Linux hosts.
#[cfg(not(target_os = "linux"))]
#[derive(Debug)]
pub struct SharedPageReader {
    snapshot: Snapshot,
}

#[cfg(not(target_os = "linux"))]
impl SharedPageReader {
    /// Constructs an in-process static reader for tests on platforms without `memfd`.
    pub const fn from_snapshot(snapshot: &Snapshot) -> Self {
        Self { snapshot: *snapshot }
    }

    /// Reads the stored snapshot.
    pub const fn snapshot(&self) -> Snapshot {
        self.snapshot
    }

    /// Returns `ENOSYS` on platforms without `eventfd`.
    pub const fn drain_wakeup(&self) -> Result<(), Errno> {
        let _ = self.snapshot;
        Err(Errno::NOSYS)
    }
}
