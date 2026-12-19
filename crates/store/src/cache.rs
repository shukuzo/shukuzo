use core::hash::{BuildHasher as _, BuildHasherDefault, Hash, Hasher};
use std::hash::DefaultHasher;
use std::sync::Arc;

use parking_lot::Mutex;
use schnellru::LruMap;
use shukuzo_core::merkle::StorageBytes;
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};

/// The shard count: a shard of the node's 60 MiB native share admits the largest `PageIndex`
/// measured, 6,992,032 bytes, beside a table charged for 14,000 frames. Map locks never cover
/// file I/O or decompression.
pub(crate) const CACHE_SHARDS: usize = 4;

/// The value cache receives one sixteenth of the budget: 16 MiB of the node's 256 MiB, which a
/// replay of historical runtime calls found to hold all but 1,757 of 2.39 million repeated reads.
pub(crate) const VALUE_SHARE: u64 = 16;

/// A length or count as a wide integer.
fn wide(length: usize) -> u64 {
    u64::try_from(length).expect("a usize fits in u64")
}

/// The cache budget's shares, one for each of its owners.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Shares {
    /// redb's page cache.
    pub redb: u64,
    /// The decoded trie nodes.
    pub nodes: u64,
    /// The native file sections.
    pub native: u64,
    /// The value cache.
    pub values: u64,
}

/// Unmeasured defaults besides the value share; the remainder keeps even zero and tiny budgets
/// exact.
pub(crate) fn split(bytes: u64) -> Shares {
    let values = bytes / VALUE_SHARE;
    let rest = bytes - values;
    Shares { redb: rest / 2, nodes: rest / 4, native: rest - rest / 2 - rest / 4, values }
}

pub(crate) struct Bytes {
    capacity: u64,
    payload: u64,
    table: u64,
}

impl Bytes {
    pub(crate) fn new(capacity: u64) -> Self {
        Self { capacity, payload: 0, table: 0 }
    }

    pub(crate) fn payload(&self) -> u64 {
        self.payload
    }

    /// The bytes this cache may hold now.
    pub(crate) fn limit(&self) -> u64 {
        self.capacity
    }

    pub(crate) fn fits(&self, bytes: usize) -> bool {
        wide(bytes) <= self.limit().saturating_sub(self.table).saturating_sub(self.payload)
    }

    pub(crate) fn reconcile(&mut self, table: usize, payload: u64) {
        self.table = 3 * wide(table);
        self.payload = payload;
    }
}

/// The heap bytes an entry's key or value owns beyond its slot in the table, which `on_grow`
/// charges.
pub(crate) trait Resident {
    fn bytes(&self) -> usize;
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

/// The bytes a shared allocation of `length` bytes owns: Arc's two reference counts and
/// allocation padding belong to the cache owner.
pub(crate) fn shared(length: usize) -> usize {
    length.saturating_add(3 * size_of::<usize>() - 1)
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

/// `CACHE_SHARDS` shards, each made by `shard` from an even part of what `bytes` leaves after the
/// shards themselves; none when the shards alone exceed `bytes`.
pub(crate) fn shards<S, F: FnMut(Bytes) -> S>(bytes: u64, shard: F) -> Vec<S> {
    let Some(bytes) = bytes.checked_sub(wide(CACHE_SHARDS * size_of::<S>())) else {
        return Vec::new();
    };
    let count = wide(CACHE_SHARDS);
    (0..count)
        .map(|index| Bytes::new(bytes / count + u64::from(index < bytes % count)))
        .map(shard)
        .collect()
}

/// Admits the entry `make` returns, of `charge` bytes, at `key` into `map`, evicting its oldest
/// entries before the entry is made, so the map never exceeds its capacity; an entry larger
/// than the map holds is not made.
pub(crate) fn admit<
    K: Resident + Hash + PartialEq,
    V: Resident,
    S: core::hash::BuildHasher,
    F: FnOnce() -> V,
>(
    map: &mut LruMap<K, V, Bytes, S>,
    charge: usize,
    key: K,
    make: F,
) {
    if wide(charge) > map.limiter().limit().saturating_sub(map.limiter().table) {
        return;
    }
    // Bound: each pass evicts the oldest entry until the charge fits or the map is empty.
    while !map.limiter().fits(charge) {
        if map.pop_oldest().is_none() {
            return;
        }
    }
    if !map.insert(key, make()) {
        // schnellru can refuse its first table allocation without calling on_removed.
        let table = map.memory_usage();
        let payload = map.iter().map(|(held, value)| wide(held.bytes() + value.bytes())).sum();
        map.limiter_mut().reconcile(table, payload);
    }
}

impl<K: Resident, V: Resident> schnellru::Limiter<K, V> for Bytes {
    type KeyToInsert<'insert> = K;
    type LinkType = u32;

    fn is_over_the_limit(&self, _: usize) -> bool {
        self.payload > self.limit().saturating_sub(self.table)
    }

    fn on_insert(&mut self, _: usize, key: K, value: V) -> Option<(K, V)> {
        let bytes = wide(key.bytes() + value.bytes());
        if bytes > self.limit().saturating_sub(self.table) {
            return None;
        }
        self.payload += bytes;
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
        let bytes = wide(new_key.bytes() + new_value.bytes());
        if bytes > self.limit().saturating_sub(self.table) {
            return false;
        }
        self.payload = self.payload - wide(old_key.bytes() + old_value.bytes()) + bytes;
        true
    }

    fn on_removed(&mut self, key: &mut K, value: &mut V) {
        self.payload -= wide(key.bytes() + value.bytes());
    }

    fn on_cleared(&mut self) {
        self.payload = 0;
    }

    fn on_grow(&mut self, new_memory_usage: usize) -> bool {
        // schnellru grows with old and new tables plus one u32 remapping slot per old bucket.
        // Three new allocations bound that peak, including table allocation after eviction.
        let Some(table) = wide(new_memory_usage).checked_mul(3) else { return false };
        if table > self.limit().saturating_sub(self.payload) {
            return false;
        }
        self.table = table;
        true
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

struct Shard {
    /// Initialization is serialized separately from the map: a cold section can read and
    /// prepare its bounded contents while unrelated cache lookups continue.
    preparing: Mutex<()>,
    frames: Mutex<LruMap<Key, Frame, Bytes, BuildHasherDefault<DefaultHasher>>>,
}

const _: () = assert!(size_of::<Shard>() == 80, "a shard is two locks and the LRU map's header");

pub(crate) struct Cache {
    shards: Vec<Shard>,
}

impl Cache {
    pub(crate) fn new(bytes: u64) -> Self {
        let shards = shards(bytes, |limit| Shard {
            preparing: Mutex::new(()),
            frames: Mutex::new(LruMap::with_hasher(limit, BuildHasherDefault::new())),
        });
        Self { shards }
    }

    /// The file bytes the shards' eviction counts, as `Bytes` estimates them.
    pub(crate) fn payload(&self) -> u64 {
        self.shards.iter().map(|shard| shard.frames.lock().limiter().payload).sum()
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
        self.shard(&key)?.frames.lock().get(&key).cloned()
    }

    /// Takes the admitted value, or initializes it while the key's preparation slot is held.
    /// Colliding keys serialize only their cold initialization; a disabled cache keeps the
    /// result with its reader. The stall is one bounded section read and preparation for each
    /// preceding cold initializer on the same shard, with no map guard held over that work.
    pub(crate) fn or_insert<F: FnOnce() -> Result<Frame, crate::StoreError>>(
        &self,
        file: &crate::File,
        role: Role,
        offset: u64,
        bytes: u32,
        crc: u32,
        initialize: F,
    ) -> Result<Frame, crate::StoreError> {
        let key = Self::key(file, role, offset, bytes, crc);
        let Some(shard) = self.shard(&key) else { return initialize() };
        let resident = shard.frames.lock().get(&key).cloned();
        if let Some(value) = resident {
            return Ok(value);
        }
        let _preparing_guard = shard.preparing.lock();
        let prepared = shard.frames.lock().get(&key).cloned();
        if let Some(value) = prepared {
            return Ok(value);
        }
        let value = initialize()?;
        self.share(file, role, offset, bytes, crc, &value);
        Ok(value)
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
        let Some(shard) = self.shard(&key) else { return };
        let mut shard = shard.frames.lock();
        if shard.peek(&key).is_some() {
            return;
        }
        admit(&mut shard, value.bytes(), key, || value.clone());
    }

    fn key(file: &crate::File, role: Role, offset: u64, bytes: u32, crc: u32) -> Key {
        Key { hash: file.hash(), file_bytes: file.bytes(), role, offset, bytes, crc }
    }

    fn shard(&self, key: &Key) -> Option<&Shard> {
        let hash = u64::from_le_bytes(*key.hash.0.first_chunk().expect("a hash holds 8 bytes"));
        let index = (hash ^ key.offset) % wide(CACHE_SHARDS);
        self.shards.get(usize::try_from(index).expect("a remainder of CACHE_SHARDS fits usize"))
    }
}

/// A storage entry at a block or at the advancing head: the block's hash fixes its header, the
/// header its state root, and the root every main and child value and absence.
/// The length of a block hash.
const BLOCK_BYTES: usize = 32;

/// The length of a stored length.
const LENGTH_BYTES: usize = 4;

const ABSENT: u8 = 0;
const CHILD: u8 = 1;
const PRESENT: u8 = 2;
const HASHED: u8 = 4;
const HEAD: u8 = 8;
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
    usize::try_from(u32::from_le_bytes(length)).expect("a u32 fits in usize")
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
    if tag & (HEAD | CHILD) != expected_flags {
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

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReplaceMode {
    KeepExisting,
    Overwrite,
}

/// One shard of the value cache: the block hash whose `Scope::Head` entries are valid in this
/// shard, plus the bounded LRU holding both current-head and non-head block-scoped entries.
struct ShardEntries {
    head: Option<[u8; BLOCK_BYTES]>,
    entries: LruMap<u64, Box<[u8]>, Bytes, BuildHasherDefault<Computed>>,
}

impl ShardEntries {
    fn scope_and_hash<'bytes>(
        &self,
        select: crate::SeedableRandomState,
        block: &'bytes [u8; BLOCK_BYTES],
        key_hash: u64,
    ) -> (Scope<'bytes>, u64) {
        match &self.head {
            Some(head) if head == block => (Scope::Head, key_hash),
            Some(_) | None => (Scope::Block(block), select.hash_one((block, key_hash))),
        }
    }

    #[expect(
        clippy::option_option,
        reason = "a miss and a cached absence differ, and the reader matches both"
    )]
    fn lookup<'entries>(
        &'entries mut self,
        select: crate::SeedableRandomState,
        block: &[u8; BLOCK_BYTES],
        target: &KeyIdentity<'_>,
        key_hash: u64,
    ) -> Option<Option<StorageBytes<&'entries [u8]>>> {
        let (scope, hash) = self.scope_and_hash(select, block, key_hash);
        let expected = EntryKey { scope, target: *target };
        let entry = self.entries.get_by_hash(hash, |_, bytes| matches(bytes, &expected))?;
        Some(outcome_after(entry, &expected))
    }

    fn put(
        &mut self,
        hash: u64,
        key: &EntryKey<'_>,
        outcome: Option<&StorageBytes<&[u8]>>,
        mode: ReplaceMode,
    ) {
        match mode {
            ReplaceMode::KeepExisting => {
                if self.entries.peek_by_hash(hash, |_, bytes| matches(bytes, key)).is_some() {
                    return;
                }
            }
            ReplaceMode::Overwrite => {
                if let Some(existing) =
                    self.entries.peek_by_hash(hash, |_, bytes| matches(bytes, key))
                    && outcome_after(existing, key) == outcome.copied()
                {
                    return;
                }
                let _ = self.entries.remove(&hash);
            }
        }
        let value_len = match outcome {
            None => 0,
            Some(value) => value.bytes.len(),
        };
        admit(&mut self.entries, key.charge(value_len), hash, || key.encode(outcome));
    }

    fn update_if_resident(
        &mut self,
        hash: u64,
        target: &KeyIdentity<'_>,
        outcome: Option<&StorageBytes<&[u8]>>,
    ) {
        let key = EntryKey { scope: Scope::Head, target: *target };
        if self.entries.peek_by_hash(hash, |_, bytes| matches(bytes, &key)).is_none() {
            return;
        }
        self.put(hash, &key, outcome, ReplaceMode::Overwrite);
    }
}

/// Entries keyed by their hash, one entry per hash: a later entry with an equal hash replaces the
/// earlier, and a lookup confirms the key it finds.
type ValueShard = Mutex<ShardEntries>;

// reason: hashbrown places an entry by the hash's low bits and tags it with the top seven, so the
// shard takes the bits beneath the tag.
const SHARD_SHIFT: u32 = 64 - 7 - CACHE_SHARDS.trailing_zeros();
const _: () = assert!(
    CACHE_SHARDS.is_power_of_two() && CACHE_SHARDS <= 1 << 16,
    "the shard count is a power of two and its index fits in 16 bits",
);

struct PendingWrite {
    shard: usize,
    hash: u64,
    item: u32,
}

/// Storage values shared by every State of the store. Entries at the current best head carry no
/// block hash and move forward across imported blocks via `advance`, updating keys written by each
/// block in place and clearing on re-organisations; reads at other blocks use block-scoped entries
/// in the same bounded shards. Guards span no I/O and nothing escapes them.
pub(crate) struct Values {
    shards: Vec<ValueShard>,
    select: crate::SeedableRandomState,
}

impl Values {
    pub(crate) fn new(bytes: u64, select: crate::SeedableRandomState) -> Self {
        let shards = shards(bytes, |limit| {
            Mutex::new(ShardEntries {
                head: None,
                entries: LruMap::with_hasher(limit, BuildHasherDefault::new()),
            })
        });
        Self { shards, select }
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
        let outcome = shard.lookup(self.select, block, &target, key_hash)?;
        Some(receive(outcome))
    }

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
    /// allocates, so the shard never exceeds its capacity.
    pub(crate) fn insert(
        &self,
        block: &[u8; BLOCK_BYTES],
        child: Option<&[u8]>,
        key: &[u8],
        outcome: Option<&StorageBytes<&[u8]>>,
    ) {
        let target = KeyIdentity { child, key };
        let key_hash = self.key_hash(&target);
        let Some(shard) = self.shard_by_hash(key_hash) else { return };
        let mut shard = shard.lock();
        let (scope, hash) = shard.scope_and_hash(self.select, block, key_hash);
        shard.put(hash, &EntryKey { scope, target }, outcome, ReplaceMode::KeepExisting);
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
        if self.shards.is_empty() {
            return;
        }
        let mut pending = self.collect_writes(changes);
        pending.sort_unstable_by_key(|write| write.shard);
        let mut remaining = pending.as_slice();
        for (index, shard) in self.shards.iter().enumerate() {
            let count = remaining.iter().take_while(|write| write.shard == index).count();
            let Some((batch, rest)) = remaining.split_at_checked(count) else { break };
            remaining = rest;
            let mut entries = shard.lock();
            if entries.head.as_ref() == Some(parent) {
                for write in batch {
                    apply_write(&mut entries, changes, write);
                }
            } else {
                entries.entries.clear();
            }
            entries.head = Some(*next);
        }
    }

    /// Retargets the cached head without a single-parent delta (open, state reset, revert, or
    /// re-organisation), clearing every shard whose head changes.
    pub(crate) fn retarget(&self, next: Option<&[u8; BLOCK_BYTES]>) {
        for shard in &self.shards {
            let mut state = shard.lock();
            if state.head.as_ref() != next {
                state.entries.clear();
                state.head = next.copied();
            }
        }
    }

    fn key_hash(&self, target: &KeyIdentity<'_>) -> u64 {
        self.select.hash_one(target)
    }

    fn shard_index(hash: u64) -> usize {
        let index = (hash >> SHARD_SHIFT) % wide(CACHE_SHARDS);
        usize::try_from(index).expect("a remainder of CACHE_SHARDS fits usize")
    }

    fn shard_by_hash(&self, key_hash: u64) -> Option<&ValueShard> {
        self.shards.get(Self::shard_index(key_hash))
    }

    fn collect_writes(&self, changes: &crate::changes::Changes) -> Vec<PendingWrite> {
        let total = usize::try_from(changes.merkle_item()).expect("item count fits usize");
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
    entries: &mut ShardEntries,
    changes: &crate::changes::Changes,
    write: &PendingWrite,
) {
    let child = changes.child_of(write.item).map(|child| changes.child(child).0);
    let (key, value) = changes.storage_row(write.item);
    let outcome = value.map(|bytes| StorageBytes {
        hashed: crate::state::hashed(changes.version(), bytes.len()),
        bytes,
    });
    entries.update_if_resident(write.hash, &KeyIdentity { child, key }, outcome.as_ref());
}

#[cfg(test)]
pub(crate) mod tests {
    use hash_db::HashDB as _;

    use crate::cache::{
        Arc, BLOCK_BYTES, BlakeTwo256, Cache, EntryKey, Frame, KeyIdentity, ReplaceMode, Role,
        Scope, Shares, StorageBytes, ValueShard, Values, matches, outcome_after, split,
    };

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
            for shard in &self.shards {
                shard.frames.lock().clear();
            }
        }

        pub(crate) fn allocated(&self) -> u64 {
            let mut total =
                crate::cache::wide(self.shards.capacity() * size_of::<crate::cache::Shard>());
            for shard in &self.shards {
                let frames = shard.frames.lock();
                total += crate::cache::wide(frames.memory_usage()) + frames.limiter().payload;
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
        /// Empties every shard, so the next reads reach their sources.
        pub(crate) fn clear(&self) {
            for shard in &self.shards {
                shard.lock().entries.clear();
            }
        }

        pub(crate) fn allocated(&self) -> u64 {
            let mut total = crate::cache::wide(self.shards.capacity() * size_of::<ValueShard>());
            for shard in &self.shards {
                let shard = shard.lock();
                total += shard.entries.limiter().table + shard.entries.limiter().payload;
            }
            total
        }

        fn is_resident(&self, block: &[u8; BLOCK_BYTES], child: Option<&[u8]>, key: &[u8]) -> bool {
            let target = KeyIdentity { child, key };
            let key_hash = self.key_hash(&target);
            let Some(shard) = self.shard_by_hash(key_hash) else { return false };
            let shard = shard.lock();
            let (scope, hash) = shard.scope_and_hash(self.select, block, key_hash);
            let expected = EntryKey { scope, target };
            shard.entries.peek_by_hash(hash, |_, entry| matches(entry, &expected)).is_some()
        }
    }

    #[test]
    fn refused_first_table_growth_releases_charge_for_later_insert() {
        let file = crate::File::import(&mut b"identity".as_slice()).unwrap();
        let key = Cache::key(&file, Role::Payload, 0, 4, 0);
        let mut probe = schnellru::LruMap::with_hasher(
            crate::cache::Bytes::new(u64::MAX),
            core::hash::BuildHasherDefault::<std::hash::DefaultHasher>::new(),
        );
        assert!(probe.insert(key, Frame::Payload { bytes: Arc::from([1; 4]), runs: None }));
        let capacity = 3 * probe.memory_usage() as u64 + 8 + (3 * size_of::<usize>() - 1) as u64;
        let cache = Cache::new(
            (crate::cache::CACHE_SHARDS * size_of::<crate::cache::Shard>()) as u64
                + crate::cache::CACHE_SHARDS as u64 * capacity,
        );
        for _ in 0..2 {
            cache.insert(
                &file,
                Role::Payload,
                0,
                capacity as u32,
                0,
                &vec![7; capacity as usize - (3 * size_of::<usize>() - 1)],
            );
            let shard = cache.shard(&key).unwrap().frames.lock();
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
            cache.shard(&key).unwrap().frames.lock().limiter().payload,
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
    fn one_budget_bounds_native_and_node_owners() {
        for bytes in [0, 1, 2, 3, 63, 4096, 1 << 20] {
            let Shares { redb, nodes, native, values } = split(bytes);
            assert_eq!(redb + nodes + native + values, bytes);
            let nodes = crate::nodes::SharedCache::new(nodes, crate::SeedableRandomState::fixed());
            let cache = Cache::new(native);
            let values = Values::new(values, crate::SeedableRandomState::fixed());
            let file = crate::File::import(&mut b"identity".as_slice()).unwrap();
            for number in 0_u32..1000 {
                let value = number.to_le_bytes().repeat(64);
                cache.insert(&file, Role::Payload, 0, value.len() as u32, number, &value);
                let mut incoming = sp_trie::MemoryDB::<BlakeTwo256>::default();
                let _ = incoming.insert(hash_db::EMPTY_PREFIX, &value);
                nodes.consolidate(incoming, &shukuzo_core::memory::Charge::default()).unwrap();
                let block = [0; 32];
                values.insert(&block, None, &value[..4], Some(&StorageBytes::inline(&value)));
                assert!(
                    redb + crate::nodes::tests::allocated(&nodes)
                        + cache.allocated()
                        + values.allocated()
                        <= bytes
                );
            }
        }
        for bytes in [u64::MAX, u64::MAX - 1] {
            let Shares { redb, nodes, native, values } = split(bytes);
            assert_eq!(redb + nodes + native + values, bytes);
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
        let shard = |offset| {
            cache.shard(&Cache::key(&file, Role::PageIndex, offset, 0, 0)).map(core::ptr::from_ref)
        };
        let mut offsets = (0_u64..).filter(|offset| shard(*offset) == shard(0));
        let small = vec![5; 3_600];
        for offset in offsets.by_ref().take(10_000) {
            cache.insert(&file, Role::PageIndex, offset, 3_600, 0, &small);
        }
        assert!(cache.get(&file, Role::PageIndex, 0, 3_600, 0).is_none(), "the shard is full");
        let largest = vec![7; 6_992_032];
        let offset = offsets.next().unwrap();
        cache.insert(&file, Role::PageIndex, offset, 6_992_032, 0, &largest);
        assert_eq!(
            cache.get(&file, Role::PageIndex, offset, 6_992_032, 0).map(|frame| frame.payload().0),
            Some(Arc::<[u8]>::from(largest))
        );
    }

    fn check_values_budget(values: &Values, budget: u64, shards: u64, held: u64) {
        let live = crate::tests::live().max(0) as u64;
        let accounted = values.allocated();
        assert!(shards + live - held <= accounted, "live {live} held {held} accounted {accounted}");
        assert!(accounted <= budget, "accounted {accounted} budget {budget}");
        for shard in &values.shards {
            let shard = shard.lock();
            assert_eq!(
                shard.entries.limiter().payload,
                shard.entries.iter().map(|(_, entry)| entry.len() as u64).sum::<u64>()
            );
        }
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
        let count = crate::cache::CACHE_SHARDS as u64;
        let block = [7; 32];
        let (long, small, kilo) = (vec![0xC0; 10 << 10], vec![0xAB; 100], vec![0x5A; 1024]);
        for (budget, admits) in [
            (0, false),
            (fixed - 1, false),
            (fixed + count * 256, false),
            (fixed + count * (16 << 10), true),
            (fixed + count * (64 << 10), true),
        ] {
            let values = Values::new(budget, crate::SeedableRandomState::fixed());
            let first = shard_ptr(&values, &0_u32.to_le_bytes());
            let mut keys =
                (0_u32..).map(u32::to_le_bytes).filter(|key| shard_ptr(&values, key) == first);
            let (keys, fresh): (Vec<_>, Vec<_>) =
                (keys.by_ref().take(256).collect(), keys.take(4096).collect());
            let capacity = values
                .shard_by_hash(values.key_hash(&KeyIdentity { child: None, key: &keys[0] }))
                .into_iter()
                .map(|shard| shard.lock().entries.limiter().capacity)
                .sum::<u64>();
            let oversized = vec![1; capacity as usize + 1];
            let shards = (values.shards.capacity() * size_of::<ValueShard>()) as u64;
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
                let free = |key: &[u8]| {
                    let shard = values
                        .shard_by_hash(values.key_hash(&KeyIdentity { child: None, key }))
                        .unwrap()
                        .lock();
                    let limiter = shard.entries.limiter();
                    limiter.capacity - limiter.payload - limiter.table
                };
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
            entries.put(
                hash,
                &first,
                Some(&StorageBytes::inline(b"one")),
                ReplaceMode::KeepExisting,
            );
            let found = entries.entries.get_by_hash(hash, |_, entry| matches(entry, &first));
            assert_eq!(
                outcome_after(found.unwrap(), &first),
                Some(StorageBytes::inline(&b"one"[..]))
            );
            assert!(
                entries.entries.get_by_hash(hash, |_, entry| matches(entry, &second)).is_none()
            );
            entries.put(hash, &second, None, ReplaceMode::Overwrite);
            let found = entries.entries.get_by_hash(hash, |_, entry| matches(entry, &second));
            assert_eq!(outcome_after(found.unwrap(), &second), None);
            assert!(entries.entries.get_by_hash(hash, |_, entry| matches(entry, &first)).is_none());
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
}
