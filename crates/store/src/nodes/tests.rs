use hash_db::HashDB as _;
use sp_runtime::traits::BlakeTwo256;
use sp_trie::MemoryDB;

use crate::nodes::SharedCache;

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
