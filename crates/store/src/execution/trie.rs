use sp_core::H256;
use trie_db::node::{Node, Value};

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
