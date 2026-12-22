pub(crate) mod delta;
pub(crate) mod head;
pub(crate) mod read;
pub(crate) mod stored;
pub(crate) mod update;

use sp_core::H256;

use crate::cache::{self, SharedPool};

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
