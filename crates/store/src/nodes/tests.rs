use hash_db::HashDB as _;
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_trie::MemoryDB;

use crate::nodes::SharedCache;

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

impl SharedCache {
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
}

pub(crate) fn snapshot(cache: &SharedCache) -> (MemoryDB<BlakeTwo256>, u64) {
    let mut nodes = MemoryDB::default();
    let mut charge = 0;
    for shard in &cache.nodes {
        let shard = shard.lock();
        for (hash, value) in shard.iter() {
            nodes.emplace(*hash, hash_db::EMPTY_PREFIX, value.clone());
        }
        charge += shard.limiter().payload();
    }
    (nodes, charge)
}

pub(crate) fn clear(cache: &SharedCache) {
    for shard in &cache.nodes {
        shard.lock().clear();
    }
}

pub(crate) fn allocated(cache: &SharedCache) -> u64 {
    (cache.nodes.capacity() * size_of::<crate::nodes::Shard>()) as u64
        + cache
            .nodes
            .iter()
            .map(|shard| {
                let shard = shard.lock();
                shard.memory_usage() as u64 + shard.limiter().payload()
            })
            .sum::<u64>()
}
