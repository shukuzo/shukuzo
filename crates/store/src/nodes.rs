pub(crate) mod bootstrap;
pub(crate) mod branches;
pub(crate) mod delta;
pub(crate) mod file;
pub(crate) mod read;
pub(crate) mod stored;
pub(crate) mod update;

use core::num::NonZero;

use parking_lot::RwLock;
use schnellru::LruMap;
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_trie::MemoryDB;

/// The nodes an update writes, keyed by their hash: the SDK's `MemoryDB` with the seeded hasher
/// memory-db and sp-trie give it without `std`. Unkeyed, a block writing chosen values could
/// cluster this table, which no capacity bounds.
pub(crate) type Table = MemoryDB<BlakeTwo256, crate::SeedableRandomState>;
pub(crate) fn get<S: core::hash::BuildHasher + Default>(
    nodes: &MemoryDB<BlakeTwo256, S>,
    hash: &H256,
) -> Option<Vec<u8>> {
    nodes
        .raw(hash, hash_db::EMPTY_PREFIX)
        .filter(|(_, count)| *count > 0_i32)
        .map(|(node, _)| node.clone())
}

pub(crate) fn materialize(
    merkle: &shukuzo_core::merkle::MerkleValues,
    hasher: &crate::SeedableRandomState,
) -> Result<Table, crate::StoreError> {
    let mut nodes = delta::Delta::over(|_: &H256, _| Ok(None), *hasher);
    let root = merkle.materialize(&mut nodes);
    let _ = nodes.finish(Ok(root))?;
    Ok(nodes.into_table())
}

type Map = LruMap<H256, Vec<u8>, crate::cache::Bytes, crate::SeedableRandomState>;
type Shard = RwLock<Map>;

/// The store's trie nodes in memory, within one share of its cache budget: held blocks' journals
/// take the share first. The hash-addressed node cache uses the remainder through independent
/// shard locks. The journal byte counter couples them without a lock spanning both.
pub(crate) struct SharedCache {
    hasher: crate::SeedableRandomState,
    nodes: Vec<Shard>,
    /// The bytes of the held blocks' journals in memory.
    #[expect(
        clippy::disallowed_types,
        reason = "journals charge and release the count from any thread while others read it"
    )]
    journals: core::sync::atomic::AtomicU64,
}

impl SharedCache {
    pub(crate) fn new(capacity: u64, hasher: crate::SeedableRandomState) -> Self {
        let count = crate::cache::CACHE_SHARDS;
        let shards = u64::try_from(count).expect("the shard count fits in 64 bits");
        let structs =
            u64::try_from(count * size_of::<Shard>()).expect("the shards' structs fit in 64 bits");
        let nodes = match capacity.checked_sub(structs) {
            Some(capacity) => (0..shards)
                .map(|index| {
                    RwLock::new(LruMap::with_hasher(
                        crate::cache::Bytes::new(
                            capacity / shards + u64::from(index < capacity % shards),
                        ),
                        hasher,
                    ))
                })
                .collect(),
            None => Vec::new(),
        };
        #[expect(
            clippy::disallowed_types,
            reason = "the counter that the `journals` field declares"
        )]
        let journals = core::sync::atomic::AtomicU64::default();
        Self { hasher, nodes, journals }
    }

    pub(crate) fn hasher(&self) -> &crate::SeedableRandomState {
        &self.hasher
    }

    fn shard(&self, hash: &H256) -> Option<&Shard> {
        let position = usize::from(hash.0[0]).checked_rem(self.nodes.len())?;
        self.nodes.get(position)
    }

    /// The bytes journals in memory may take: the share less the shards' own
    /// structs.
    pub(crate) fn capacity(&self) -> u64 {
        self.nodes.iter().map(|shard| shard.read().limiter().capacity()).sum()
    }

    /// The bytes of the held blocks' journals in memory.
    pub(crate) fn journals(&self) -> u64 {
        // reason: the count is a standalone statistic; no other memory is published through it.
        self.journals.load(core::sync::atomic::Ordering::Relaxed)
    }

    /// Charges a journal now in memory to the share.
    pub(crate) fn hold(&self, bytes: u64) {
        // reason: the count is a standalone statistic; no other memory is published through it.
        let _ = self.journals.fetch_add(bytes, core::sync::atomic::Ordering::Relaxed);
    }

    /// Every shard yields its part of the journals' bytes at once.
    pub(crate) fn yield_to_journals(&self) {
        for shard in &self.nodes {
            self.fit(&mut shard.write());
        }
    }

    /// Returns a journal's bytes to the share; each shard takes its part back at its next insert.
    pub(crate) fn release(&self, bytes: u64) {
        // reason: the count is a standalone statistic; no other memory is published through it.
        let _ = self.journals.fetch_sub(bytes, core::sync::atomic::Ordering::Relaxed);
    }

    /// Sets the shard's yielded part to its even part of the bytes taken, rounded up so the
    /// parts cover them, and evicts its oldest nodes until it fits. schnellru keeps its table
    /// when it evicts, so a shard whose table outgrows what the journals leave starts an empty
    /// one.
    fn fit(&self, shard: &mut Map) {
        let shards = u64::try_from(self.nodes.len()).expect("the shard count fits in 64 bits");
        let shards = NonZero::new(shards).expect("a shard is fitted only in a cache with shards");
        let yielded = self.journals().div_ceil(shards.get());
        shard.limiter_mut().yield_to(yielded);
        // reason: an empty shard holds no payload, so it is never over its limit.
        while schnellru::Limiter::<H256, Vec<u8>>::is_over_the_limit(shard.limiter(), shard.len()) {
            let _ = shard.pop_oldest();
        }
        // The growth charge `cache::Bytes` takes for a table: three times its allocation.
        let table = u64::try_from(shard.memory_usage()).expect("a table size fits in 64 bits");
        if 3 * table > shard.limiter().limit() {
            let mut limiter = crate::cache::Bytes::new(shard.limiter().capacity());
            limiter.yield_to(yielded);
            *shard = LruMap::with_hasher(limiter, self.hasher);
        }
    }

    pub(crate) fn get(&self, hash: &H256) -> Option<Vec<u8>> {
        let shard = self.shard(hash)?;
        // reason: a miss needs only the shared guard; a hit refreshes its recency.
        let _ = shard.read().peek(hash)?;
        shard.write().get(hash).cloned()
    }

    /// The node bytes the shards' eviction counts, as `cache::Bytes` estimates them.
    pub(crate) fn payload(&self) -> u64 {
        self.nodes.iter().map(|shard| shard.read().limiter().payload()).sum()
    }

    pub(crate) fn enabled(&self) -> bool {
        !self.nodes.is_empty()
    }

    /// Keeps a copy of `node` under `hash`, where the cache holds anything.
    pub(crate) fn insert_copy(&self, hash: &H256, node: &[u8]) {
        if self.enabled() {
            self.insert(hash, Vec::from(node));
        }
    }

    pub(crate) fn insert(&self, hash: &H256, value: Vec<u8>) {
        if let Some(shard) = self.shard(hash) {
            let mut shard = shard.write();
            self.fit(&mut shard);
            if !shard.insert(*hash, value) {
                // schnellru can refuse its first table allocation without calling on_removed.
                let table = shard.memory_usage();
                let payload = shard
                    .iter()
                    .map(|(_, cached)| {
                        u64::try_from(cached.capacity()).expect("a capacity fits in 64 bits")
                    })
                    .sum();
                shard.limiter_mut().reconcile(table, payload);
            }
        }
    }

    pub(crate) fn consolidate<S: core::hash::BuildHasher + Default>(
        &self,
        mut incoming: MemoryDB<BlakeTwo256, S>,
    ) {
        #[expect(
            clippy::iter_over_hash_type,
            reason = "each node enters a cache whose recency order no result depends on"
        )]
        for (hash, (value, count)) in incoming.drain() {
            if count > 0_i32 {
                self.insert(&hash, value);
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod tests;
