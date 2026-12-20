//! Read-only shared status page and wakeup descriptor between node and serving process.
//!
//! One task in the serving process owns `wakeup_fd()` and drains it after each wakeup, then
//! dispatches changes in `chain_seq`, `pool_seq`, `ready_revision`, `forms_seq`, and `sync_seq`
//! to local consumers.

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

/// Words holding one 32-byte hash.
const HASH_WORDS: usize = HASH_BYTES / size_of::<u64>();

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

/// Consistent lock-free snapshot read from the shared status page.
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
    /// Current best block number.
    pub best_number: u32,
    /// Current finalized block hash.
    pub finalized_hash: [u8; HASH_BYTES],
    /// Current finalized block number.
    pub finalized_number: u32,
    /// Immutable genesis block hash.
    pub genesis_hash: [u8; HASH_BYTES],
    /// Native block hash of the pool's current maintained ready view (valid when `HAS_POOL_MAINTAINED`).
    pub pool_maintained_hash: [u8; HASH_BYTES],
    /// Native block number of the pool's current maintained ready view (valid when `HAS_POOL_MAINTAINED`).
    pub pool_maintained_number: u32,
    /// Inclusive start block number of any store block gap (valid when `HAS_BLOCK_GAP`).
    pub block_gap_start: u32,
    /// Inclusive end block number of any store block gap (valid when `HAS_BLOCK_GAP`).
    pub block_gap_end: u32,
    /// Count of current unfinalized leaves in the block tree.
    pub number_leaves: u32,
    /// Bitmask of status flags (`IS_MAJOR_SYNCING`, `IS_BABE`, `HAS_FINALIZED_STATE`,
    /// `IS_LISTENING`, `SHOULD_HAVE_PEERS`, `HAS_POOL_MAINTAINED`, `HAS_BLOCK_GAP`).
    pub flags: u32,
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
            best_number: 0,
            finalized_hash: *genesis_hash,
            finalized_number: 0,
            genesis_hash: *genesis_hash,
            pool_maintained_hash: [0; HASH_BYTES],
            pool_maintained_number: 0,
            block_gap_start: 0,
            block_gap_end: 0,
            number_leaves: 1,
            flags,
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
}

/// Explicit C-ABI layout mapped into the 4 KiB shared status page.
///
/// The seqlock word `seq` is odd while a single writer updates the payload fields and even when
/// all payload fields form a consistent snapshot.
#[expect(
    clippy::disallowed_types,
    reason = "seqlock fields live in a mapped cross-process shared page"
)]
#[repr(C)]
#[derive(Debug)]
struct RawPage {
    seq: atomic::AtomicU64,
    chain_seq: atomic::AtomicU64,
    pool_seq: atomic::AtomicU64,
    status_seq: atomic::AtomicU64,
    ready_revision: atomic::AtomicU64,
    forms_seq: atomic::AtomicU64,
    sync_seq: atomic::AtomicU64,
    best_hash: [atomic::AtomicU64; HASH_WORDS],
    finalized_hash: [atomic::AtomicU64; HASH_WORDS],
    genesis_hash: [atomic::AtomicU64; HASH_WORDS],
    pool_maintained_hash: [atomic::AtomicU64; HASH_WORDS],
    best_number: atomic::AtomicU32,
    finalized_number: atomic::AtomicU32,
    pool_maintained_number: atomic::AtomicU32,
    block_gap_start: atomic::AtomicU32,
    block_gap_end: atomic::AtomicU32,
    number_leaves: atomic::AtomicU32,
    flags: atomic::AtomicU32,
    reserved: atomic::AtomicU32,
    ready: atomic::AtomicU64,
    ready_bytes: atomic::AtomicU64,
    future: atomic::AtomicU64,
    future_bytes: atomic::AtomicU64,
    connected_peers: atomic::AtomicU64,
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

/// Chain-head update published to the shared page after appending to the node's chain event log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChainUpdate {
    /// Monotonic 1-based sequence assigned by the node's chain event log before publishing.
    pub seq: u64,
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
    /// Whether the active consensus engine is BABE (updated dynamically across Aura-to-BABE transitions).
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

const _: () = assert!(size_of::<RawPage>() <= PAGE_BYTES, "RawPage must fit inside one 4 KiB page");
const _: () = assert!(size_of::<RawPage>() == 256, "RawPage C layout must remain 256 bytes");
const _: () = assert!(
    align_of::<RawPage>() == align_of::<u64>(),
    "RawPage must have 8-byte alignment for atomic u64 words"
);

impl RawPage {
    #[cfg(not(target_os = "linux"))]
    #[expect(
        clippy::disallowed_types,
        reason = "seqlock fields live in a mapped cross-process shared page"
    )]
    fn zeroed() -> Self {
        Self {
            seq: atomic::AtomicU64::new(0),
            chain_seq: atomic::AtomicU64::new(0),
            pool_seq: atomic::AtomicU64::new(0),
            status_seq: atomic::AtomicU64::new(0),
            ready_revision: atomic::AtomicU64::new(0),
            forms_seq: atomic::AtomicU64::new(0),
            sync_seq: atomic::AtomicU64::new(0),
            best_hash: core::array::from_fn(|_| atomic::AtomicU64::new(0)),
            finalized_hash: core::array::from_fn(|_| atomic::AtomicU64::new(0)),
            genesis_hash: core::array::from_fn(|_| atomic::AtomicU64::new(0)),
            pool_maintained_hash: core::array::from_fn(|_| atomic::AtomicU64::new(0)),
            best_number: atomic::AtomicU32::new(0),
            finalized_number: atomic::AtomicU32::new(0),
            pool_maintained_number: atomic::AtomicU32::new(0),
            block_gap_start: atomic::AtomicU32::new(0),
            block_gap_end: atomic::AtomicU32::new(0),
            number_leaves: atomic::AtomicU32::new(0),
            flags: atomic::AtomicU32::new(0),
            reserved: atomic::AtomicU32::new(0),
            ready: atomic::AtomicU64::new(0),
            ready_bytes: atomic::AtomicU64::new(0),
            future: atomic::AtomicU64::new(0),
            future_bytes: atomic::AtomicU64::new(0),
            connected_peers: atomic::AtomicU64::new(0),
        }
    }

    fn write(&self, seqlock: &mut u64, snapshot: &Snapshot) {
        let writing = seqlock.wrapping_add(1);
        let finished = seqlock.wrapping_add(2);
        *seqlock = finished;
        // reason: paired with the release fence below so readers see the odd sequence before payload writes.
        self.seq.store(writing, atomic::Ordering::Relaxed);
        // reason: prevents payload stores from reordering before the odd seqlock announcement.
        atomic::fence(atomic::Ordering::Release);

        // reason: protected by the surrounding seqlock release fence and even release store.
        self.chain_seq.store(snapshot.chain_seq, atomic::Ordering::Relaxed);
        // reason: protected by the surrounding seqlock release fence and even release store.
        self.pool_seq.store(snapshot.pool_seq, atomic::Ordering::Relaxed);
        // reason: protected by the surrounding seqlock release fence and even release store.
        self.status_seq.store(snapshot.status_seq, atomic::Ordering::Relaxed);
        // reason: protected by the surrounding seqlock release fence and even release store.
        self.ready_revision.store(snapshot.ready_revision, atomic::Ordering::Relaxed);
        // reason: protected by the surrounding seqlock release fence and even release store.
        self.forms_seq.store(snapshot.forms_seq, atomic::Ordering::Relaxed);
        // reason: protected by the surrounding seqlock release fence and even release store.
        self.sync_seq.store(snapshot.sync_seq, atomic::Ordering::Relaxed);
        store_hash(&self.best_hash, &snapshot.best_hash);
        store_hash(&self.finalized_hash, &snapshot.finalized_hash);
        store_hash(&self.genesis_hash, &snapshot.genesis_hash);
        store_hash(&self.pool_maintained_hash, &snapshot.pool_maintained_hash);
        // reason: protected by the surrounding seqlock release fence and even release store.
        self.best_number.store(snapshot.best_number, atomic::Ordering::Relaxed);
        // reason: protected by the surrounding seqlock release fence and even release store.
        self.finalized_number.store(snapshot.finalized_number, atomic::Ordering::Relaxed);
        // reason: protected by the surrounding seqlock release fence and even release store.
        self.pool_maintained_number
            .store(snapshot.pool_maintained_number, atomic::Ordering::Relaxed);
        // reason: protected by the surrounding seqlock release fence and even release store.
        self.block_gap_start.store(snapshot.block_gap_start, atomic::Ordering::Relaxed);
        // reason: protected by the surrounding seqlock release fence and even release store.
        self.block_gap_end.store(snapshot.block_gap_end, atomic::Ordering::Relaxed);
        // reason: protected by the surrounding seqlock release fence and even release store.
        self.number_leaves.store(snapshot.number_leaves, atomic::Ordering::Relaxed);
        // reason: protected by the surrounding seqlock release fence and even release store.
        self.flags.store(snapshot.flags, atomic::Ordering::Relaxed);
        // reason: protected by the surrounding seqlock release fence and even release store.
        self.ready.store(snapshot.ready, atomic::Ordering::Relaxed);
        // reason: protected by the surrounding seqlock release fence and even release store.
        self.ready_bytes.store(snapshot.ready_bytes, atomic::Ordering::Relaxed);
        // reason: protected by the surrounding seqlock release fence and even release store.
        self.future.store(snapshot.future, atomic::Ordering::Relaxed);
        // reason: protected by the surrounding seqlock release fence and even release store.
        self.future_bytes.store(snapshot.future_bytes, atomic::Ordering::Relaxed);
        // reason: protected by the surrounding seqlock release fence and even release store.
        self.connected_peers.store(snapshot.connected_peers, atomic::Ordering::Relaxed);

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
            // reason: validated by matching even `before`/`after` sequence numbers and acquire fence.
            let chain_seq = self.chain_seq.load(atomic::Ordering::Relaxed);
            // reason: validated by matching even `before`/`after` sequence numbers and acquire fence.
            let pool_seq = self.pool_seq.load(atomic::Ordering::Relaxed);
            // reason: validated by matching even `before`/`after` sequence numbers and acquire fence.
            let status_seq = self.status_seq.load(atomic::Ordering::Relaxed);
            // reason: validated by matching even `before`/`after` sequence numbers and acquire fence.
            let ready_revision = self.ready_revision.load(atomic::Ordering::Relaxed);
            // reason: validated by matching even `before`/`after` sequence numbers and acquire fence.
            let forms_seq = self.forms_seq.load(atomic::Ordering::Relaxed);
            // reason: validated by matching even `before`/`after` sequence numbers and acquire fence.
            let sync_seq = self.sync_seq.load(atomic::Ordering::Relaxed);
            let best_hash = load_hash(&self.best_hash);
            // reason: validated by matching even `before`/`after` sequence numbers and acquire fence.
            let best_number = self.best_number.load(atomic::Ordering::Relaxed);
            let finalized_hash = load_hash(&self.finalized_hash);
            // reason: validated by matching even `before`/`after` sequence numbers and acquire fence.
            let finalized_number = self.finalized_number.load(atomic::Ordering::Relaxed);
            let genesis_hash = load_hash(&self.genesis_hash);
            let pool_maintained_hash = load_hash(&self.pool_maintained_hash);
            // reason: validated by matching even `before`/`after` sequence numbers and acquire fence.
            let pool_maintained_number =
                self.pool_maintained_number.load(atomic::Ordering::Relaxed);
            // reason: validated by matching even `before`/`after` sequence numbers and acquire fence.
            let block_gap_start = self.block_gap_start.load(atomic::Ordering::Relaxed);
            // reason: validated by matching even `before`/`after` sequence numbers and acquire fence.
            let block_gap_end = self.block_gap_end.load(atomic::Ordering::Relaxed);
            // reason: validated by matching even `before`/`after` sequence numbers and acquire fence.
            let number_leaves = self.number_leaves.load(atomic::Ordering::Relaxed);
            // reason: validated by matching even `before`/`after` sequence numbers and acquire fence.
            let flags = self.flags.load(atomic::Ordering::Relaxed);
            // reason: validated by matching even `before`/`after` sequence numbers and acquire fence.
            let ready = self.ready.load(atomic::Ordering::Relaxed);
            // reason: validated by matching even `before`/`after` sequence numbers and acquire fence.
            let ready_bytes = self.ready_bytes.load(atomic::Ordering::Relaxed);
            // reason: validated by matching even `before`/`after` sequence numbers and acquire fence.
            let future = self.future.load(atomic::Ordering::Relaxed);
            // reason: validated by matching even `before`/`after` sequence numbers and acquire fence.
            let future_bytes = self.future_bytes.load(atomic::Ordering::Relaxed);
            // reason: validated by matching even `before`/`after` sequence numbers and acquire fence.
            let connected_peers = self.connected_peers.load(atomic::Ordering::Relaxed);
            let snapshot = Snapshot {
                chain_seq,
                pool_seq,
                status_seq,
                ready_revision,
                forms_seq,
                sync_seq,
                best_hash,
                best_number,
                finalized_hash,
                finalized_number,
                genesis_hash,
                pool_maintained_hash,
                pool_maintained_number,
                block_gap_start,
                block_gap_end,
                number_leaves,
                flags,
                ready,
                ready_bytes,
                future,
                future_bytes,
                connected_peers,
            };
            // reason: prevents payload loads from reordering after the concluding sequence check.
            atomic::fence(atomic::Ordering::Acquire);
            // reason: paired with the acquire fence above to detect any concurrent write.
            let after = self.seq.load(atomic::Ordering::Relaxed);
            if before == after {
                return snapshot;
            }
            core::hint::spin_loop();
        }
    }
}

#[expect(clippy::disallowed_types, reason = "helper writes RawPage atomic hash words")]
fn store_hash(target: &[atomic::AtomicU64; HASH_WORDS], bytes: &[u8; HASH_BYTES]) {
    let (chunks, _) = bytes.as_chunks::<{ size_of::<u64>() }>();
    // reason: `HASH_BYTES` is `HASH_WORDS * size_of::<u64>()`, so both slices have equal length.
    for (word, chunk) in target.iter().zip(chunks) {
        // reason: protected by the enclosing seqlock release fence and even release store.
        word.store(u64::from_le_bytes(*chunk), atomic::Ordering::Relaxed);
    }
}

#[expect(clippy::disallowed_types, reason = "helper reads RawPage atomic hash words")]
fn load_hash(source: &[atomic::AtomicU64; HASH_WORDS]) -> [u8; HASH_BYTES] {
    let mut output = [0_u8; HASH_BYTES];
    let (chunks, _) = output.as_chunks_mut::<{ size_of::<u64>() }>();
    // reason: `HASH_BYTES` is `HASH_WORDS * size_of::<u64>()`, so both slices have equal length.
    for (word, chunk) in source.iter().zip(chunks) {
        // reason: validated by the enclosing seqlock acquire load and concluding acquire fence.
        *chunk = word.load(atomic::Ordering::Relaxed).to_le_bytes();
    }
    output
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

    /// Publishes an imported or finalized block update with the monotonic sequence assigned by the
    /// node's single chain event log writer.
    pub fn publish_chain(&self, update: &ChainUpdate) {
        let mut guard = self.lock();
        assert!(
            update.seq >= guard.snapshot.chain_seq,
            "chain_seq published out of order by single chain event writer"
        );
        guard.snapshot.chain_seq = update.seq;
        guard.snapshot.best_hash = update.best_hash;
        guard.snapshot.best_number = update.best_number;
        guard.snapshot.finalized_hash = update.finalized_hash;
        guard.snapshot.finalized_number = update.finalized_number;
        guard.snapshot.number_leaves = update.number_leaves;
        match update.block_gap {
            Some((start, end)) => {
                guard.snapshot.block_gap_start = start;
                guard.snapshot.block_gap_end = end;
                guard.snapshot.flags |= HAS_BLOCK_GAP;
            }
            None => {
                guard.snapshot.block_gap_start = 0;
                guard.snapshot.block_gap_end = 0;
                guard.snapshot.flags &= !HAS_BLOCK_GAP;
            }
        }
        if update.has_finalized_state {
            guard.snapshot.flags |= HAS_FINALIZED_STATE;
        } else {
            guard.snapshot.flags &= !HAS_FINALIZED_STATE;
        }
        if update.is_babe {
            guard.snapshot.flags |= IS_BABE;
        } else {
            guard.snapshot.flags &= !IS_BABE;
        }
        let snapshot = guard.snapshot;
        self.memory.page().write(&mut guard.seqlock, &snapshot);
        self.signal();
    }

    /// Publishes the latest monotonic ready-log sequence, watched-status sequence, ready revision,
    /// maintained block, and counts from the node's single pool actor.
    pub fn publish_pool(&self, update: &PoolUpdate) {
        let mut guard = self.lock();
        assert!(
            update.seq >= guard.snapshot.pool_seq,
            "pool_seq published out of order by single pool writer"
        );
        assert!(
            update.status_seq >= guard.snapshot.status_seq,
            "status_seq published out of order by single pool writer"
        );
        assert!(
            update.ready_revision >= guard.snapshot.ready_revision,
            "ready_revision published out of order by single pool writer"
        );
        guard.snapshot.pool_seq = update.seq;
        guard.snapshot.status_seq = update.status_seq;
        guard.snapshot.ready_revision = update.ready_revision;
        match update.maintained {
            Some((number, hash)) => {
                guard.snapshot.pool_maintained_number = number;
                guard.snapshot.pool_maintained_hash = hash;
                guard.snapshot.flags |= HAS_POOL_MAINTAINED;
            }
            None => {
                guard.snapshot.pool_maintained_number = 0;
                guard.snapshot.pool_maintained_hash = [0; HASH_BYTES];
                guard.snapshot.flags &= !HAS_POOL_MAINTAINED;
            }
        }
        guard.snapshot.ready = update.ready;
        guard.snapshot.ready_bytes = update.ready_bytes;
        guard.snapshot.future = update.future;
        guard.snapshot.future_bytes = update.future_bytes;
        let snapshot = guard.snapshot;
        self.memory.page().write(&mut guard.seqlock, &snapshot);
        self.signal();
    }

    /// Bumps `forms_seq` after the node's runtime-forms thread finishes compiling a queued form.
    pub fn publish_form_ready(&self) {
        let mut guard = self.lock();
        guard.snapshot.forms_seq = guard.snapshot.forms_seq.wrapping_add(1);
        let snapshot = guard.snapshot;
        self.memory.page().write(&mut guard.seqlock, &snapshot);
        self.signal();
    }

    /// Publishes major-sync, listener, and connected-peer status and bumps `sync_seq`.
    pub fn publish_sync(&self, update: SyncUpdate) {
        let mut guard = self.lock();
        guard.snapshot.sync_seq = guard.snapshot.sync_seq.wrapping_add(1);
        if update.is_major_syncing {
            guard.snapshot.flags |= IS_MAJOR_SYNCING;
        } else {
            guard.snapshot.flags &= !IS_MAJOR_SYNCING;
        }
        if update.is_listening {
            guard.snapshot.flags |= IS_LISTENING;
        } else {
            guard.snapshot.flags &= !IS_LISTENING;
        }
        guard.snapshot.connected_peers = update.connected_peers;
        let snapshot = guard.snapshot;
        self.memory.page().write(&mut guard.seqlock, &snapshot);
        self.signal();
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

    /// Publishes an imported or finalized block update.
    pub const fn publish_chain(&self, _update: &ChainUpdate) {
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

    /// Publishes major-sync, listener, and connected-peer status and bumps `sync_seq`.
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

/// Serving-process read-only view of the shared status page on non-Linux hosts.
#[cfg(not(target_os = "linux"))]
#[derive(Debug)]
pub struct SharedPageReader {
    page: RawPage,
}

#[cfg(not(target_os = "linux"))]
impl SharedPageReader {
    /// Constructs an in-process static reader for tests on platforms without `memfd`.
    pub fn from_snapshot(snapshot: &Snapshot) -> Self {
        let page = RawPage::zeroed();
        let mut seqlock: u64 = 0;
        page.write(&mut seqlock, snapshot);
        Self { page }
    }

    /// Reads the stored snapshot through the seqlock layout.
    pub fn snapshot(&self) -> Snapshot {
        self.page.read()
    }

    /// Returns `ENOSYS` on platforms without `eventfd`.
    pub fn drain_wakeup(&self) -> Result<(), Errno> {
        let _ = self.page.read();
        Err(Errno::NOSYS)
    }
}
