pub(crate) mod bootstrap;
pub(crate) mod delta;
pub(crate) mod head;
pub(crate) mod read;
pub(crate) mod stored;
pub(crate) mod update;

use parking_lot::Mutex;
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
    hasher: crate::SeedableRandomState,
) -> Result<Table, crate::StoreError> {
    let mut nodes = delta::Delta::over(|_: &H256, _| Ok(None), hasher);
    let root = merkle.materialize(&mut nodes);
    let _ = nodes.finish(Ok(root))?;
    Ok(nodes.into_table())
}

type Map = LruMap<H256, Vec<u8>, crate::cache::Bytes, crate::SeedableRandomState>;
type Shard = Mutex<Map>;

/// Rebuilt subtrees of historical states, within one share of the store's cache budget, keyed by
/// hash in independently locked shards. A historical node is derived from that state's rows, so a
/// proof walking down from a root would rebuild each subtree again without them. The head's
/// nodes are its tries' in memory and never enter it.
pub(crate) struct SharedCache {
    hasher: crate::SeedableRandomState,
    nodes: Vec<Shard>,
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
                    Mutex::new(LruMap::with_hasher(
                        crate::cache::Bytes::new(
                            capacity / shards + u64::from(index < capacity % shards),
                        ),
                        hasher,
                    ))
                })
                .collect(),
            None => Vec::new(),
        };
        Self { hasher, nodes }
    }

    pub(crate) fn hasher(&self) -> &crate::SeedableRandomState {
        &self.hasher
    }

    fn shard(&self, hash: &H256) -> Option<&Shard> {
        let position = usize::from(hash.0[0]).checked_rem(self.nodes.len())?;
        self.nodes.get(position)
    }

    pub(crate) fn get(&self, hash: &H256) -> Option<Vec<u8>> {
        self.shard(hash)?.lock().get(hash).cloned()
    }

    /// The node bytes the shards' eviction counts, as `cache::Bytes` estimates them.
    pub(crate) fn payload(&self) -> u64 {
        self.nodes.iter().map(|shard| shard.lock().limiter().payload()).sum()
    }

    pub(crate) fn enabled(&self) -> bool {
        !self.nodes.is_empty()
    }

    pub(crate) fn insert(&self, hash: &H256, value: Vec<u8>) {
        if let Some(shard) = self.shard(hash) {
            let mut shard = shard.lock();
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
