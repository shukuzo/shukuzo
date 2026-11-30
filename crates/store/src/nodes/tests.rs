pub(crate) fn snapshot(cache: &SharedCache) -> (MemoryDB<BlakeTwo256>, u64) {
    let mut nodes = MemoryDB::default();
    let mut charge = 0;
    for shard in &cache.nodes {
        let shard = shard.read();
        for (hash, value) in shard.iter() {
            nodes.emplace(*hash, EMPTY_PREFIX, value.clone());
        }
        charge += shard.limiter().payload();
    }
    (nodes, charge)
}

pub(crate) fn clear(cache: &SharedCache) {
    for shard in &cache.nodes {
        shard.write().clear();
    }
}

pub(crate) fn allocated(cache: &SharedCache) -> u64 {
    (cache.nodes.capacity() * size_of::<crate::nodes::Shard>()) as u64
        + cache
            .nodes
            .iter()
            .map(|shard| {
                let shard = shard.read();
                shard.memory_usage() as u64 + shard.limiter().payload()
            })
            .sum::<u64>()
}

use crate::nodes::SharedCache;
use hash_db::{EMPTY_PREFIX, HashDB as _};
use shukuzo_core::merkle::{Entry, MerkleValues, Row, StorageBytes};
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_trie::MemoryDB;

fn get(cache: &SharedCache, hash: &sp_core::H256) -> Option<Vec<u8>> {
    cache.get(hash)
}

#[test]
fn node_tables_seed_chain_influenced_keys() {
    use core::hash::BuildHasher as _;

    let key = BlakeTwo256::hash(&[7; 64]);
    let mut first = crate::nodes::Table::with_hasher(crate::SeedableRandomState::fixed());
    let other = crate::SeedableRandomState::with_seed(7, foldhash::SharedSeed::global_fixed());
    let mut second = crate::nodes::Table::with_hasher(other);
    assert_ne!(first.drain().hasher().hash_one(key), second.drain().hasher().hash_one(key));
}

#[test]
fn cache_accounting_visits_changed_nodes() {
    let merkle = |value: u32| {
        MerkleValues::new(vec![Row {
            entry: Entry::of(b"k").into_owned(),
            value: StorageBytes::inline(value.to_le_bytes().to_vec()),
        }])
        .unwrap()
    };
    let cache = SharedCache::new(u64::MAX, crate::SeedableRandomState::fixed());
    let mut initial = MemoryDB::with_hasher(crate::SeedableRandomState::fixed());
    for value in 0u32..4096 {
        let _ = merkle(value).materialize(&mut initial);
    }
    cache.consolidate(initial);
    let (resident, charge) = snapshot(&cache);
    assert_eq!(resident.keys().len(), 4096);
    let mut incoming_nodes = 0;
    for value in 0u32..11 {
        let mut incoming = MemoryDB::with_hasher(crate::SeedableRandomState::fixed());
        let root = merkle(value).materialize(&mut incoming);
        let encoded = incoming.get(&root, EMPTY_PREFIX).unwrap();
        let zero = incoming.insert(EMPTY_PREFIX, b"cancelled local write");
        incoming.remove(&zero, EMPTY_PREFIX);
        let negative = BlakeTwo256::hash(b"unavailable local node");
        incoming.remove(&negative, EMPTY_PREFIX);
        incoming_nodes += incoming.keys().values().filter(|count| **count > 0).count();
        cache.consolidate(incoming);
        assert_eq!(snapshot(&cache).1, charge);
        assert_eq!(get(&cache, &zero), None);
        assert_eq!(get(&cache, &negative), None);
        assert_eq!(get(&cache, &root), Some(encoded));
    }
    assert_eq!(incoming_nodes, 11);
}

#[test]
fn refused_first_node_growth_releases_charge_for_later_insert() {
    let mut probe = schnellru::LruMap::<
        sp_core::H256,
        Vec<u8>,
        crate::cache::Bytes,
        crate::SeedableRandomState,
    >::with_hasher(
        crate::cache::Bytes::new(u64::MAX), crate::SeedableRandomState::fixed()
    );
    assert!(probe.insert(sp_core::H256::zero(), vec![0; 4]));
    let capacity = 3 * probe.memory_usage() as u64 + 8;
    let cache = SharedCache {
        hasher: crate::SeedableRandomState::fixed(),
        nodes: vec![parking_lot::RwLock::new(schnellru::LruMap::with_hasher(
            crate::cache::Bytes::new(capacity),
            crate::SeedableRandomState::fixed(),
        ))],
        journals: Default::default(),
    };
    for _ in 0..2 {
        let mut nodes = MemoryDB::with_hasher(crate::SeedableRandomState::fixed());
        let _ = nodes.insert(EMPTY_PREFIX, &vec![7; capacity as usize]);
        cache.consolidate(nodes);
        assert_eq!(snapshot(&cache).1, 0);
        assert_eq!(cache.nodes[0].read().memory_usage(), 0);
    }
    let mut nodes = MemoryDB::with_hasher(crate::SeedableRandomState::fixed());
    let hash = nodes.insert(EMPTY_PREFIX, b"tiny");
    cache.consolidate(nodes);
    assert_eq!(get(&cache, &hash), Some(b"tiny".to_vec()));
    assert_eq!(snapshot(&cache).1, 4);
}

#[test]
fn cache_read_refreshes_eviction_recency() {
    use crate::SeedableRandomState;
    use crate::cache::Bytes;
    use parking_lot::RwLock;
    use schnellru::LruMap;

    let mut probe = LruMap::<sp_core::H256, Vec<u8>, Bytes, SeedableRandomState>::with_hasher(
        Bytes::new(u64::MAX),
        SeedableRandomState::fixed(),
    );
    assert!(probe.insert(sp_core::H256::zero(), vec![0; 4]));
    let table = probe.memory_usage();
    let cache = SharedCache {
        hasher: SeedableRandomState::fixed(),
        nodes: vec![RwLock::new(LruMap::with_hasher(
            Bytes::new(3 * table as u64 + 8),
            SeedableRandomState::fixed(),
        ))],
        journals: Default::default(),
    };
    let hashes = [b"aaaa", b"bbbb", b"cccc"].map(|value| BlakeTwo256::hash(value));
    cache.insert(&hashes[0], b"aaaa".to_vec());
    cache.insert(&hashes[1], b"bbbb".to_vec());
    assert_eq!(get(&cache, &hashes[0]), Some(b"aaaa".to_vec()));
    cache.insert(&hashes[2], b"cccc".to_vec());
    assert_eq!(get(&cache, &hashes[1]), None);
    assert_eq!(get(&cache, &hashes[0]), Some(b"aaaa".to_vec()));
    assert_eq!(get(&cache, &hashes[2]), Some(b"cccc".to_vec()));
    assert_eq!(snapshot(&cache).1, 8);
}

#[test]
fn cache_evicts_least_recent_bytes() {
    let mut probe = schnellru::LruMap::<
        sp_core::H256,
        Vec<u8>,
        crate::cache::Bytes,
        crate::SeedableRandomState,
    >::with_hasher(
        crate::cache::Bytes::new(u64::MAX), crate::SeedableRandomState::fixed()
    );
    let _ = probe.insert(sp_core::H256::zero(), vec![0; 4]);
    let table = probe.memory_usage();
    let cache = SharedCache {
        hasher: crate::SeedableRandomState::fixed(),
        nodes: vec![parking_lot::RwLock::new(schnellru::LruMap::with_hasher(
            crate::cache::Bytes::new(3 * table as u64 + 8),
            crate::SeedableRandomState::fixed(),
        ))],
        journals: Default::default(),
    };
    let mut hashes = Vec::new();
    for value in [b"aaaa", b"bbbb"] {
        let mut nodes = MemoryDB::with_hasher(crate::SeedableRandomState::fixed());
        hashes.push(nodes.insert(EMPTY_PREFIX, value));
        cache.consolidate(nodes);
    }
    assert_eq!(snapshot(&cache).1, 8);
    // Reads and commits refresh recency; committing the first node makes the second oldest.
    let held = get(&cache, &hashes[1]).unwrap();
    let mut nodes = MemoryDB::with_hasher(crate::SeedableRandomState::fixed());
    let _ = nodes.insert(EMPTY_PREFIX, b"aaaa");
    cache.consolidate(nodes);
    let mut nodes = MemoryDB::with_hasher(crate::SeedableRandomState::fixed());
    let last = nodes.insert(EMPTY_PREFIX, b"cccc");
    cache.consolidate(nodes);
    assert_eq!(get(&cache, &hashes[1]), None);
    assert_eq!(get(&cache, &hashes[0]), Some(b"aaaa".to_vec()));
    assert_eq!(get(&cache, &last), Some(b"cccc".to_vec()));
    assert_eq!(snapshot(&cache).1, 8);
    assert_eq!(held, b"bbbb");
    let before = snapshot(&cache);
    let mut nodes = MemoryDB::with_hasher(crate::SeedableRandomState::fixed());
    let _ = nodes.insert(EMPTY_PREFIX, &vec![7; 3 * table + 9]);
    cache.consolidate(nodes);
    assert!(before == snapshot(&cache));
    let mut nodes = MemoryDB::with_hasher(crate::SeedableRandomState::fixed());
    let _ = nodes.insert(EMPTY_PREFIX, &held);
    cache.consolidate(nodes);
    assert_eq!(get(&cache, &hashes[1]), Some(held));
    assert_eq!(get(&cache, &hashes[0]), None);
    assert_eq!(get(&cache, &last), Some(b"cccc".to_vec()));
    assert_eq!(snapshot(&cache).1, 8);
}

/// Journals in memory take the share first: the node cache yields their bytes at once, holds
/// within what they leave while they stay, and takes the whole share back once they go.
#[test]
fn journals_take_the_share_before_cached_nodes() {
    let cache = SharedCache::new(1 << 20, crate::SeedableRandomState::fixed());
    let share = cache.capacity();
    let fill = |from: u32| {
        for number in from..from + 4096 {
            let node = number.to_le_bytes().repeat(256);
            cache.insert(&BlakeTwo256::hash(&node), node);
        }
    };
    fill(0);
    let full = cache.payload();
    assert!(full > share / 2);
    cache.hold(share / 2);
    cache.yield_to_journals();
    assert!(cache.journals() + allocated(&cache) <= 1 << 20);
    fill(4096);
    assert!(cache.journals() + allocated(&cache) <= 1 << 20);
    cache.hold(share - share / 2);
    cache.yield_to_journals();
    assert_eq!(cache.payload(), 0);
    assert!(cache.journals() + allocated(&cache) <= 1 << 20);
    cache.release(share - share / 2);
    cache.release(share / 2);
    assert_eq!(cache.journals(), 0);
    fill(8192);
    assert!(cache.payload() > share / 2);
}
