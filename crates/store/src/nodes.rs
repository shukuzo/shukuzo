pub(crate) mod delta;
pub(crate) mod head;
pub(crate) mod read;
pub(crate) mod stored;
pub(crate) mod update;

use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_trie::MemoryDB;

use crate::cache::{self, SharedPool};

/// The nodes an update writes, keyed by their hash: the SDK's `MemoryDB` with the seeded hasher
/// memory-db and sp-trie give it without `std`. Unkeyed, a block writing chosen values could
/// cluster this table, which no capacity bounds.
pub(crate) type Table = MemoryDB<BlakeTwo256, crate::SeedableRandomState>;
pub(crate) fn get<'nodes, S: core::hash::BuildHasher + Default>(
    nodes: &'nodes MemoryDB<BlakeTwo256, S>,
    hash: &H256,
) -> Option<&'nodes [u8]> {
    nodes
        .raw(hash, hash_db::EMPTY_PREFIX)
        .filter(|(_, count)| *count > 0_i32)
        .map(|(node, _)| node.as_slice())
}

pub(crate) fn materialize(
    merkle: &shukuzo_core::merkle::MerkleValues,
    hasher: crate::SeedableRandomState,
    charge: &shukuzo_core::memory::Charge,
) -> Result<Table, crate::StoreError> {
    let mut nodes = delta::Delta::over(|_: &H256, _| Ok(None), hasher);
    let root = crate::verify::fold(merkle, Some(&mut nodes), charge)?;
    let _ = nodes.finish(Ok(root))?;
    Ok(nodes.into_table())
}

type Shard = cache::Shard<H256, Vec<u8>, crate::SeedableRandomState>;

/// Rebuilt subtrees of historical states, within one share of the store's cache budget, keyed by
/// hash in independently locked shards. A historical node is derived from that state's rows, so a
/// proof walking down from a root would rebuild each subtree again without them. The head's
/// nodes are its tries' in memory and never enter it.
pub(crate) type SharedCache = SharedPool<H256, Vec<u8>, crate::SeedableRandomState>;

impl SharedCache {
    pub(crate) fn new(capacity: u64, hasher: crate::SeedableRandomState) -> Self {
        Self::with_hasher(capacity, cache::CACHE_SHARDS, None, hasher)
    }

    pub(crate) fn hasher(&self) -> &crate::SeedableRandomState {
        &self.hasher
    }

    pub(crate) fn get(&self, hash: &H256) -> Option<Vec<u8>> {
        self.with_node(hash, |bytes| Vec::from(bytes))
    }

    pub(crate) fn read(
        &self,
        hash: &H256,
        charge: &mut shukuzo_core::memory::Charge,
    ) -> Result<Option<Vec<u8>>, crate::StoreError> {
        self.with_node(hash, |node| {
            charge.grow(node.len())?;
            Ok(Vec::from(node))
        })
        .transpose()
    }

    pub(crate) fn enabled(&self) -> bool {
        !self.nodes.is_empty()
    }

    pub(crate) fn insert(&self, hash: &H256, value: Vec<u8>) {
        let charge = value.capacity();
        self.admit(
            Self::shard(hash),
            |shard| {
                if shard.get(hash).is_some() {
                    return None;
                }
                Some((charge, ()))
            },
            |()| (*hash, value),
        );
    }

    pub(crate) fn consolidate<S: core::hash::BuildHasher + Default>(
        &self,
        mut incoming: MemoryDB<BlakeTwo256, S>,
        charge: &shukuzo_core::memory::Charge,
    ) -> Result<(), crate::StoreError> {
        let mut pass = crate::import::Pass::default();
        #[expect(
            clippy::iter_over_hash_type,
            reason = "each node enters a cache whose recency order no result depends on"
        )]
        for (hash, (value, count)) in incoming.drain() {
            pass.row(charge, H256::len_bytes() + value.len())?;
            if count > 0_i32 {
                self.insert(&hash, value);
            }
        }
        Ok(())
    }

    fn with_node<T, F: FnOnce(&[u8]) -> T>(&self, hash: &H256, read: F) -> Option<T> {
        let shard: &Shard = self.nodes.get(Self::shard(hash))?;
        let mut nodes = shard.lock();
        Some(read(nodes.get(hash)?))
    }

    fn shard(hash: &H256) -> usize {
        usize::from(hash.0[0]) % cache::CACHE_SHARDS
    }
}

#[cfg(test)]
pub(crate) mod tests;
