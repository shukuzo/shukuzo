use core::hash::{BuildHasher as _, BuildHasherDefault, Hash, Hasher};
use parking_lot::{Mutex, RwLock};
use schnellru::LruMap;
use shukuzo_core::merkle::StorageBytes;
use sp_core::H256;
use std::hash::DefaultHasher;
use std::sync::Arc;

/// The shard count, an unmeasured default; map locks never cover file I/O or decompression.
pub(crate) const CACHE_SHARDS: usize = 64;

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
    /// The part of `capacity` another owner of the same share holds, which this cache yields.
    yielded: u64,
}

impl Bytes {
    pub(crate) fn new(capacity: u64) -> Self {
        Self { capacity, payload: 0, table: 0, yielded: 0 }
    }

    pub(crate) fn capacity(&self) -> u64 {
        self.capacity
    }

    pub(crate) fn payload(&self) -> u64 {
        self.payload
    }

    /// Sets the part of the capacity another owner of the share holds.
    pub(crate) fn yield_to(&mut self, yielded: u64) {
        self.yielded = yielded;
    }

    /// The bytes this cache may hold now.
    pub(crate) fn limit(&self) -> u64 {
        self.capacity.saturating_sub(self.yielded)
    }

    pub(crate) fn reconcile(&mut self, table: usize, payload: u64) {
        self.table = 3 * wide(table);
        self.payload = payload;
    }

    pub(crate) fn fits(&self, bytes: usize) -> bool {
        wide(bytes) <= self.limit().saturating_sub(self.table).saturating_sub(self.payload)
    }
}

/// The heap bytes an entry's key or value owns beyond its slot in the table, which `on_grow`
/// charges.
trait Resident {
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
    /// The decoded bytes and parsed facts the frame holds, without shared-allocation overhead.
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Payload { bytes, runs } => bytes.len() + Self::runs_len(runs.as_ref()),
            Self::ArrayIndex(arrays) => arrays.memory_usage(),
            Self::Dictionary(dictionary) => size_of_val(&**dictionary) + dictionary.sizeof(),
        }
    }

    fn runs_len(runs: Option<&Arc<[crate::file::raw::paged::Header]>>) -> usize {
        match runs {
            Some(runs) => size_of_val::<[_]>(runs),
            None => 0,
        }
    }

    pub(crate) fn payload(self) -> (Arc<[u8]>, Option<Arc<[crate::file::raw::paged::Header]>>) {
        match self {
            Self::Payload { bytes, runs } => (bytes, runs),
            // reason: payload and PageIndex roles are inserted only as decoded bytes.
            Self::ArrayIndex(_) | Self::Dictionary(_) => unreachable!("a decoded payload"),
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

const _: () = assert!(size_of::<Shard>() == 88, "a shard is two locks and the LRU map's header");

pub(crate) struct Cache {
    shards: Vec<Shard>,
}

/// Runs the hook a test set for this thread, after a cache miss and before its preparation slot.
fn missed(preparing: &Mutex<()>) {
    cfg_select! {
        test => {
            if let Some(hook) = tests::PREPARING.take() {
                hook(preparing);
            }
        }
        _ => {
            let _ = preparing;
        }
    }
}

impl Cache {
    pub(crate) fn new(bytes: u64) -> Self {
        let fixed = wide(CACHE_SHARDS * size_of::<Shard>());
        let Some(bytes) = bytes.checked_sub(fixed) else { return Self { shards: Vec::new() } };
        let count = wide(CACHE_SHARDS);
        let shards = (0..CACHE_SHARDS)
            .map(|index| Shard {
                preparing: Mutex::new(()),
                frames: Mutex::new(LruMap::with_hasher(
                    Bytes::new(bytes / count + u64::from(wide(index) < bytes % count)),
                    BuildHasherDefault::new(),
                )),
            })
            .collect();
        Self { shards }
    }

    /// The file bytes the shards' eviction counts, as `Bytes` estimates them.
    pub(crate) fn payload(&self) -> u64 {
        self.shards.iter().map(|shard| shard.frames.lock().limiter().payload).sum()
    }

    fn key(file: &crate::File, role: Role, offset: u64, bytes: u32, crc: u32) -> Key {
        Key { hash: file.hash(), file_bytes: file.bytes(), role, offset, bytes, crc }
    }

    fn shard(&self, key: &Key) -> Option<&Shard> {
        let hash = u64::from_le_bytes(*key.hash.0.first_chunk().expect("a hash holds 8 bytes"));
        let index = (hash ^ key.offset) % wide(CACHE_SHARDS);
        self.shards.get(usize::try_from(index).expect("a remainder of CACHE_SHARDS fits usize"))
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
    pub(crate) fn or_insert(
        &self,
        file: &crate::File,
        role: Role,
        offset: u64,
        bytes: u32,
        crc: u32,
        initialize: impl FnOnce() -> Result<Frame, crate::StoreError>,
    ) -> Result<Frame, crate::StoreError> {
        let key = Self::key(file, role, offset, bytes, crc);
        let Some(shard) = self.shard(&key) else { return initialize() };
        let resident = shard.frames.lock().get(&key).cloned();
        if let Some(value) = resident {
            return Ok(value);
        }
        missed(&shard.preparing);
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
        let owned_bytes = value.bytes();
        if wide(owned_bytes) > shard.limiter().capacity.saturating_sub(shard.limiter().table) {
            return;
        }
        while !shard.limiter().fits(owned_bytes) {
            if shard.pop_oldest().is_none() {
                return;
            }
        }
        if !shard.insert(key, value.clone()) {
            // schnellru can refuse its first table allocation without calling on_removed.
            let table = shard.memory_usage();
            let payload = shard.iter().map(|(_, frame)| wide(frame.bytes())).sum();
            shard.limiter_mut().reconcile(table, payload);
        }
    }
}

/// A storage entry at a block: the block's hash fixes its header, the header its state root, and
/// the root every main and child value and absence, as the SDK's `ValueCacheKey` keys its shared
/// value cache by the root (`sp-trie` `cache/shared_cache.rs:363`).
/// The length of a block hash.
const BLOCK_BYTES: usize = 32;

/// The length of a stored length.
const LENGTH_BYTES: usize = 4;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Identity<'bytes> {
    block: &'bytes [u8; BLOCK_BYTES],
    child: Option<&'bytes [u8]>,
    key: &'bytes [u8],
}

impl<'bytes> Identity<'bytes> {
    pub(crate) fn new(
        block: &'bytes [u8; BLOCK_BYTES],
        child: Option<&'bytes [u8]>,
        key: &'bytes [u8],
    ) -> Self {
        Self { block, child, key }
    }

    /// The length of its entry holding a value of `value` bytes.
    fn charge(&self, value: usize) -> usize {
        let child = match self.child {
            None => 0,
            Some(child) => 4 + child.len(),
        };
        37 + child + self.key.len() + value
    }

    /// An entry holding this identity and `outcome` in one allocation: block hash, a tag naming
    /// the trie and the outcome, a child's length and bytes, the key's length and bytes, then the
    /// value.
    fn entry(&self, outcome: Option<&StorageBytes<&[u8]>>) -> Box<[u8]> {
        let (outcome, value) = match outcome {
            None => (ABSENT, &[][..]),
            Some(&StorageBytes { hashed: false, bytes: value }) => (PRESENT, value),
            Some(&StorageBytes { hashed: true, bytes: value }) => (HASHED, value),
        };
        let mut entry = Vec::with_capacity(self.charge(value.len()));
        entry.extend_from_slice(self.block);
        // reason: SCALE bounds a storage key's length, a child trie's storage key included, by u32.
        match self.child {
            None => entry.push(outcome),
            Some(child) => {
                entry.push(CHILD | outcome);
                entry.extend_from_slice(
                    &u32::try_from(child.len()).expect("a child key length fits u32").to_le_bytes(),
                );
                entry.extend_from_slice(child);
            }
        }
        entry.extend_from_slice(
            &u32::try_from(self.key.len()).expect("a key length fits u32").to_le_bytes(),
        );
        entry.extend_from_slice(self.key);
        entry.extend_from_slice(value);
        entry.into_boxed_slice()
    }
}

impl Hash for Identity<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write(self.block);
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

const ABSENT: u8 = 0;
const PRESENT: u8 = 2;
const HASHED: u8 = 4;
const CHILD: u8 = 1;

/// A length an entry stores.
fn stored(length: [u8; LENGTH_BYTES]) -> usize {
    usize::try_from(u32::from_le_bytes(length)).expect("a u32 fits in usize")
}

/// An entry's identity and outcome, read back from the layout `Identity::entry` writes.
fn parts(entry: &[u8]) -> (Identity<'_>, Option<StorageBytes<&[u8]>>) {
    // reason: `Identity::entry` writes the block hash, the tag, a child tag's length and the key's
    // length.
    let (block, rest) = entry.split_first_chunk::<32>().expect("an entry holds its block hash");
    let (tag, rest) = rest.split_first().expect("an entry holds its tag");
    let (child, rest) = match tag & CHILD {
        0 => (None, rest),
        _ => {
            let (length, rest) = rest.split_first_chunk::<4>().expect("a child holds its length");
            let (child, rest) =
                rest.split_at_checked(stored(*length)).expect("an entry holds its child");
            (Some(child), rest)
        }
    };
    let (length, rest) = rest.split_first_chunk::<4>().expect("an entry holds its key length");
    let (key, value) = rest.split_at_checked(stored(*length)).expect("an entry holds its key");
    let outcome = match tag & !CHILD {
        ABSENT => None,
        outcome => Some(StorageBytes { hashed: outcome == HASHED, bytes: value }),
    };
    (Identity { block, child, key }, outcome)
}

/// An identity with the one hash its lookup computes: the hash selects the shard and keys the
/// shard map, whose entry the identity then confirms.
pub(crate) struct Hashed<'bytes> {
    identity: Identity<'bytes>,
    hash: u64,
}

impl Hashed<'_> {
    fn holds(&self, entry: &[u8]) -> bool {
        parts(entry).0 == self.identity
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

/// Entries keyed by their identity's hash, one entry per hash: a later identity with an equal
/// hash replaces the earlier, and a lookup confirms the identity it finds.
type ValueShard = RwLock<LruMap<u64, Box<[u8]>, Bytes, BuildHasherDefault<Computed>>>;

// reason: hashbrown places an entry by the hash's low bits and tags it with the top seven, so the
// shard takes the six bits beneath the tag.
const SHARD_SHIFT: u32 = 64 - 7 - CACHE_SHARDS.trailing_zeros();
const _: () = assert!(CACHE_SHARDS.is_power_of_two() && CACHE_SHARDS <= 1 << 16);

/// Storage values by identity, shared by every State of the store. An entry is reachable only
/// through a State of its block, which `state_at` admitted and whose lease it holds, so the cache
/// holds no lease. Guards span neither I/O nor a callback, and nothing escapes them: a hit copies
/// its value out, and an eviction drops what it uncharges.
pub(crate) struct Values {
    shards: Vec<ValueShard>,
    select: crate::SeedableRandomState,
}

impl Values {
    pub(crate) fn new(bytes: u64, select: crate::SeedableRandomState) -> Self {
        let fixed = wide(CACHE_SHARDS * size_of::<ValueShard>());
        let Some(bytes) = bytes.checked_sub(fixed) else {
            return Self { shards: Vec::new(), select };
        };
        let count = wide(CACHE_SHARDS);
        let shards = (0..CACHE_SHARDS)
            .map(|index| {
                RwLock::new(LruMap::with_hasher(
                    Bytes::new(bytes / count + u64::from(wide(index) < bytes % count)),
                    BuildHasherDefault::new(),
                ))
            })
            .collect();
        Self { shards, select }
    }

    /// `identity` with its hash, computed once for its shard and its entry.
    pub(crate) fn hashed<'bytes>(&self, identity: &Identity<'bytes>) -> Hashed<'bytes> {
        Hashed { identity: *identity, hash: self.select.hash_one(identity) }
    }

    fn shard(&self, hashed: &Hashed<'_>) -> Option<&ValueShard> {
        self.shards.get(Self::shard_index(hashed))
    }

    fn shard_index(hashed: &Hashed<'_>) -> usize {
        let index = (hashed.hash >> SHARD_SHIFT) % wide(CACHE_SHARDS);
        usize::try_from(index).expect("a remainder of CACHE_SHARDS fits usize")
    }

    /// The outcome cached at `hashed`, copied out of the shard: `None` on a miss.
    #[expect(
        clippy::option_option,
        reason = "a miss and a cached absence differ, and the reader matches both"
    )]
    pub(crate) fn get(&self, hashed: &Hashed<'_>) -> Option<Option<StorageBytes<Vec<u8>>>> {
        let mut shard = self.shard(hashed)?.write();
        let entry = shard.get_by_hash(hashed.hash, |_, entry| hashed.holds(entry))?;
        Some(parts(entry).1.map(StorageBytes::into_owned))
    }

    /// Caches a successful read's outcome unless the identity is resident or the entry exceeds
    /// its shard; evicts before it allocates, so the shard never exceeds its capacity.
    pub(crate) fn insert(&self, hashed: &Hashed<'_>, outcome: Option<&StorageBytes<&[u8]>>) {
        let Some(shard) = self.shard(hashed) else { return };
        let mut shard = shard.write();
        if shard.peek_by_hash(hashed.hash, |_, entry| hashed.holds(entry)).is_some() {
            return;
        }
        let charge = hashed.identity.charge(match outcome {
            None => 0,
            Some(value) => value.bytes.len(),
        });
        if wide(charge) > shard.limiter().capacity.saturating_sub(shard.limiter().table) {
            return;
        }
        while !shard.limiter().fits(charge) {
            if shard.pop_oldest().is_none() {
                return;
            }
        }
        if !shard.insert(hashed.hash, hashed.identity.entry(outcome)) {
            // schnellru can refuse its first table allocation without calling on_removed.
            let table = shard.memory_usage();
            let payload = shard.iter().map(|(_, entry)| wide(entry.len())).sum();
            shard.limiter_mut().reconcile(table, payload);
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use crate::cache::{
        Arc, CACHE_SHARDS, Cache, Hashed, Identity, Mutex, Role, Shares, StorageBytes, ValueShard,
        Values, split,
    };
    use hash_db::{EMPTY_PREFIX, HashDB as _};

    type Preparing = Box<dyn FnOnce(&Mutex<()>)>;

    std::thread_local! {
        /// Runs after a cache miss, before acquiring its preparation slot.
        #[expect(
            clippy::disallowed_types,
            reason = "a test hook taken out of its thread-local slot by `take` and run once; the slot is per thread"
        )]
        pub(crate) static PREPARING: core::cell::Cell<Option<Preparing>> =
            const { core::cell::Cell::new(None) };
    }

    impl Cache {
        pub(crate) fn clear(&self) {
            for shard in &self.shards {
                shard.frames.lock().clear();
            }
        }

        pub(crate) fn allocated(&self) -> u64 {
            let mut total = super::wide(self.shards.capacity() * size_of::<super::Shard>());
            for shard in &self.shards {
                let frames = shard.frames.lock();
                total += super::wide(frames.memory_usage()) + frames.limiter().payload;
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
            let frame = super::Frame::Payload { bytes: Arc::from(value), runs: None };
            self.share(file, role, offset, bytes, crc, &frame);
        }
    }

    impl Values {
        pub(crate) fn shard_for(&self, identity: &Identity<'_>) -> usize {
            Self::shard_index(&self.hashed(identity))
        }

        /// Empties every shard, so the next reads reach their sources.
        pub(crate) fn clear(&self) {
            for shard in &self.shards {
                shard.write().clear();
            }
        }

        pub(crate) fn allocated(&self) -> u64 {
            let mut total = super::wide(self.shards.capacity() * size_of::<ValueShard>());
            for shard in &self.shards {
                let shard = shard.read();
                total += shard.limiter().table + shard.limiter().payload;
            }
            total
        }
    }

    #[test]
    fn refused_first_table_growth_releases_charge_for_later_insert() {
        let file = crate::File::import(&mut b"identity".as_slice()).unwrap();
        let key = Cache::key(&file, Role::Payload, 0, 4, 0);
        let mut probe = schnellru::LruMap::with_hasher(
            super::Bytes::new(u64::MAX),
            core::hash::BuildHasherDefault::<std::hash::DefaultHasher>::new(),
        );
        assert!(probe.insert(key, super::Frame::Payload { bytes: Arc::from([1; 4]), runs: None }));
        let capacity = 3 * probe.memory_usage() as u64 + 8 + (3 * size_of::<usize>() - 1) as u64;
        let cache = Cache::new(
            (CACHE_SHARDS * size_of::<super::Shard>()) as u64 + CACHE_SHARDS as u64 * capacity,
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
                // Halfway, journals take half the node share from a full node cache, and then the
                // whole of it.
                if number == 500 || number == 750 {
                    nodes.hold(nodes.capacity() / 2);
                    nodes.yield_to_journals();
                }
                let value = number.to_le_bytes().repeat(64);
                cache.insert(&file, Role::Payload, 0, value.len() as u32, number, &value);
                let mut incoming = sp_trie::MemoryDB::<sp_runtime::traits::BlakeTwo256>::default();
                let _ = incoming.insert(EMPTY_PREFIX, &value);
                nodes.consolidate(incoming);
                let block = [0; 32];
                let identity =
                    values.hashed(&Identity { block: &block, child: None, key: &value[..4] });
                values.insert(&identity, Some(&StorageBytes::inline(&value)));
                assert!(
                    redb + crate::nodes::tests::allocated(&nodes)
                        + nodes.journals()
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
        for role in [Role::Payload, Role::PageIndex, Role::ArrayIndex, Role::Dictionary] {
            cache.insert(&first, role, 0, 1024, 0, &value);
            assert_eq!(
                cache.get(&first, role, 0, 1024, 0).map(|frame| frame.payload().0),
                Some(Arc::<[u8]>::from(value.clone()))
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
        for crc in 1..1000 {
            cache.insert(&first, Role::Payload, 0, 1024, crc, &value);
            assert!(cache.allocated() <= 16 << 20);
        }
        assert!(cache.get(&first, Role::Payload, 0, 1024, 0).is_none());
        assert_eq!(
            cache.get(&first, Role::Payload, 0, 1024, 999).map(|frame| frame.payload().0),
            Some(Arc::<[u8]>::from(value.clone()))
        );
        let occupied = cache.allocated();
        cache.clear();
        assert!(cache.allocated() < occupied);
        assert!(cache.get(&first, Role::Payload, 0, 1024, 999).is_none());
        assert_eq!(held.as_ref(), value);
    }

    /// The value cache's whole heap stays within its budget, measured by the allocator: identity
    /// and value allocations, table reservations and shard storage, through pressure on one shard,
    /// oversized entries, duplicates and results held across eviction and growth. A hit copies
    /// its value out, a refreshed entry outlives older ones, and tiny budgets admit nothing.
    #[test]
    fn value_cache_stays_within_its_allowance() {
        fn at<'a>(block: &'a [u8; 32], key: &'a [u8], child: Option<&'a [u8]>) -> Identity<'a> {
            Identity { block, child, key }
        }
        let fixed = (CACHE_SHARDS * size_of::<ValueShard>()) as u64;
        let block = [7; 32];
        let long = vec![0xC0; 10 << 10];
        let small = vec![0xAB; 100];
        let kilo = vec![0x5A; 1024];
        for (budget, admits) in [
            (0, false),
            (fixed - 1, false),
            (fixed + 64 * 256, false),
            (fixed + 64 * (16 << 10), true),
            (fixed + 64 * (64 << 10), true),
        ] {
            let values = Values::new(budget, crate::SeedableRandomState::fixed());
            let target = |key: &[u8]| {
                values.shard(&values.hashed(&at(&block, key, None))).map(core::ptr::from_ref)
            };
            let first = target(&0_u32.to_le_bytes());
            let mut keys = (0_u32..).map(u32::to_le_bytes).filter(|key| target(key) == first);
            let (keys, fresh): (Vec<_>, Vec<_>) =
                (keys.by_ref().take(256).collect(), keys.take(4096).collect());
            let capacity = values
                .shard(&values.hashed(&at(&block, &keys[0], None)))
                .into_iter()
                .map(|shard| shard.read().limiter().capacity)
                .sum::<u64>();
            let oversized = vec![1; capacity as usize + 1];
            let resident = |identity: &Identity<'_>| {
                let hashed = values.hashed(identity);
                values
                    .shard(&hashed)
                    .filter(|shard| {
                        shard
                            .read()
                            .peek_by_hash(hashed.hash, |_, entry| hashed.holds(entry))
                            .is_some()
                    })
                    .is_some()
            };
            let shards = (values.shards.capacity() * size_of::<ValueShard>()) as u64;
            let check = |held: u64| {
                let live = crate::tests::live().max(0) as u64;
                let accounted = values.allocated();
                assert!(
                    shards + live - held <= accounted,
                    "live {live} held {held} accounted {accounted}"
                );
                assert!(accounted <= budget, "accounted {accounted} budget {budget}");
                for shard in &values.shards {
                    let shard = shard.read();
                    assert_eq!(
                        shard.limiter().payload,
                        shard.iter().map(|(_, entry)| entry.len() as u64).sum::<u64>()
                    );
                }
            };
            let mut held = Vec::with_capacity(keys.len());
            let mut held_bytes = 0;
            let ((hits, refreshed), peak) = crate::tests::allocated(|| {
                let mut hits = 0;
                values.insert(
                    &values.hashed(&at(&block, &keys[0], None)),
                    Some(&StorageBytes::inline(&oversized)),
                );
                assert_eq!(crate::tests::peak(), 0, "an oversized entry allocates nothing");
                assert!(values.get(&values.hashed(&at(&block, &keys[0], None))).is_none());
                for (index, key) in keys.iter().enumerate() {
                    match index % 3 {
                        0 => values.insert(&values.hashed(&at(&block, key, None)), None),
                        1 => values.insert(
                            &values.hashed(&at(&block, key, None)),
                            Some(&StorageBytes { hashed: index % 2 == 0, bytes: small.as_slice() }),
                        ),
                        _ => values.insert(
                            &values.hashed(&at(&block, key, Some(&long))),
                            Some(&StorageBytes::hashed(small.as_slice())),
                        ),
                    }
                    check(held_bytes);
                    if index % 4 == 3 {
                        let before = crate::tests::live();
                        if let Some(outcome) =
                            values.get(&values.hashed(&at(&block, &keys[index / 2], None)))
                        {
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
                let mut survivors = keys
                    .iter()
                    .map(|key| at(&block, key, None))
                    .filter(|identity| resident(identity));
                let (Some(oldest), Some(next)) = (survivors.next(), survivors.next()) else {
                    return (hits, false);
                };
                let outcome = values.get(&values.hashed(&oldest)).unwrap();
                let before = crate::tests::live();
                values.insert(&values.hashed(&oldest), Some(&StorageBytes::hashed(&long)));
                assert_eq!(crate::tests::live(), before, "a duplicate allocates nothing");
                assert_eq!(
                    values.get(&values.hashed(&oldest)).unwrap(),
                    outcome,
                    "a duplicate keeps the first entry"
                );
                held_bytes += outcome.iter().map(|value| value.bytes.len()).sum::<usize>() as u64;
                held.push(outcome);
                let mut fresh = fresh.iter();
                for key in fresh.by_ref() {
                    values.insert(
                        &values.hashed(&at(&block, key, None)),
                        Some(&StorageBytes::inline(&small)),
                    );
                    check(held_bytes);
                    if !resident(&next) {
                        assert!(resident(&oldest), "a refreshed entry outlives older ones");
                        break;
                    }
                }
                if resident(&next) {
                    return (hits, false);
                }
                // reason: once only equal fresh entries remain, each insertion evicts exactly one.
                let mut last = None;
                for key in fresh.by_ref() {
                    values.insert(
                        &values.hashed(&at(&block, key, None)),
                        Some(&StorageBytes::inline(&kilo)),
                    );
                    last = Some(key);
                    if !keys.iter().any(|key| resident(&at(&block, key, None))) {
                        break;
                    }
                }
                let outcome = values.get(&values.hashed(&at(&block, last.unwrap(), None))).unwrap();
                let key = fresh.next().unwrap();
                held_bytes += outcome.iter().map(|value| value.bytes.len()).sum::<usize>() as u64;
                held.push(outcome);
                let free = {
                    let shard =
                        values.shard(&values.hashed(&at(&block, key, None))).unwrap().read();
                    let limiter = shard.limiter();
                    limiter.capacity - limiter.payload - limiter.table
                };
                assert!(
                    free < at(&block, key, None).charge(kilo.len()) as u64,
                    "the insertion evicts"
                );
                let earlier = crate::tests::peak() as u64;
                assert!(
                    earlier <= budget - shards + held_bytes,
                    "budget {budget}: peak {earlier} through insertion, growth and refill"
                );
                let before = crate::tests::live();
                crate::tests::reset_peak();
                values.insert(
                    &values.hashed(&at(&block, key, None)),
                    Some(&StorageBytes::inline(&kilo)),
                );
                assert!(
                    crate::tests::peak() as isize - before <= free as isize,
                    "an eviction frees its entry before the replacement allocates"
                );
                check(held_bytes);
                (hits, true)
            });
            check(held_bytes);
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
        let hash = values.hashed(&Identity { block: &block, child: None, key: b"first" }).hash;
        let first =
            Hashed { identity: Identity { block: &block, child: None, key: b"first" }, hash };
        let second =
            Hashed { identity: Identity { block: &block, child: Some(b"first"), key: b"" }, hash };
        values.insert(&first, Some(&StorageBytes::inline(b"one")));
        assert_eq!(values.get(&first), Some(Some(StorageBytes::inline(b"one".to_vec()))));
        assert_eq!(values.get(&second), None);
        values.insert(&second, None);
        assert_eq!(values.get(&second), Some(None));
        assert_eq!(values.get(&first), None);
    }
}
