use hash_db::HashDB as _;
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use trie_db::NodeCodec as _;
use trie_db::node::{Node, NodeHandle, Value};

use crate::StoreError;

/// The value a trie node holds, with the node's own partial key appended to `path`.
pub(crate) fn node_value<'node>(
    node: Node<'node>,
    path: &mut trie_db::NibbleVec,
) -> Option<Value<'node>> {
    match node {
        Node::Leaf(partial, value) => {
            path.append_partial(partial.right());
            Some(value)
        }
        Node::NibbledBranch(partial, _, value) => {
            path.append_partial(partial.right());
            value
        }
        Node::Branch(_, value) => value,
        Node::Empty | Node::Extension(..) => None,
    }
}

/// The root a value names, refused unless it is 32 bytes.
pub(crate) fn child_root(bytes: &[u8]) -> Result<H256, StoreError> {
    let Ok(root) = <[u8; size_of::<H256>()]>::try_from(bytes) else {
        return Err(StoreError::InvalidChildRoot);
    };
    Ok(H256::from(root))
}

/// The first key of each subtree past `key` that a branch on its path names, in the trie of `root`
/// whose proof `nodes` holds the path.
pub(crate) fn beyond(
    nodes: &sp_trie::MemoryDB<BlakeTwo256>,
    root: &H256,
    key: &[u8],
) -> Result<Vec<Vec<u8>>, StoreError> {
    let mut beyond = Vec::new();
    let mut data = proven(nodes, root)?;
    let mut depth = 0;
    // Bound: each pass descends one branch of the path, whose nibbles are finite.
    loop {
        let node = sp_trie::NodeCodec::<BlakeTwo256>::decode(&data)
            .map_err(|_undecodable| StoreError::InvalidProof)?;
        let Node::NibbledBranch(partial, children, _) = node else { return Ok(beyond) };
        depth += partial.len();
        // reason: the branch is on the key's path, so its first `depth` nibbles are the key's.
        let (above, rest) = key.split_at_checked(depth / 2).ok_or(StoreError::InvalidProof)?;
        let (high, taken) = match (depth % 2, rest.first()) {
            (0, byte) => (0, byte.map(|byte| usize::from(byte >> 4_u8))),
            (_, Some(byte)) => (byte & 0xF0, Some(usize::from(byte & 0xF))),
            (_, None) => return Err(StoreError::InvalidProof),
        };
        let past = taken.map(|taken| taken + 1).unwrap_or(0);
        for (nibble, _) in (0_u8..).zip(children).skip(past).filter(|(_, child)| child.is_some()) {
            let first = if depth % 2 == 0 { nibble << 4_u8 } else { high | nibble };
            beyond.push([above, &[first]].concat());
        }
        data = match taken.and_then(|taken| children.into_iter().nth(taken)) {
            Some(Some(NodeHandle::Hash(hash))) => proven(nodes, &H256::from_slice(hash))?,
            Some(Some(NodeHandle::Inline(inline))) => Vec::from(inline),
            Some(None) | None => return Ok(beyond),
        };
        depth += 1;
    }
}

/// The node at `hash` in a proof's `nodes`.
fn proven(nodes: &sp_trie::MemoryDB<BlakeTwo256>, hash: &H256) -> Result<Vec<u8>, StoreError> {
    nodes.get(hash, hash_db::EMPTY_PREFIX).ok_or(StoreError::InvalidProof)
}
