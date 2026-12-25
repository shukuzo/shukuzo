use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_trie::MemoryDB;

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
