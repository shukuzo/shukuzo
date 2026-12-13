//! The raw-row trie rebuild that tests and benches build expected tries with.

use hash_db::{HashDB, Prefix};
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_trie::LayoutV1;
use trie_db::node::{Node, NodeHandle, Value};
use trie_db::{ChildReference, NibbleSlice, NodeCodec as _, ProcessEncodedNode, TrieRoot};

use crate::merkle::{MerkleError, StorageBytes};

/// One key's value as a trie holds it, the input of [`rebuild`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawRow {
    /// The full key.
    pub key: Vec<u8>,
    /// The original value bytes and how the trie keeps them.
    pub value: StorageBytes<Vec<u8>>,
}

/// The smallest value length that `LayoutV1` stores as a value node.
fn value_node_threshold() -> usize {
    usize::try_from(sp_storage::TRIE_VALUE_NODE_THRESHOLD)
        .expect("the value node threshold fits usize")
}

/// Rebuild raw values, given in strictly ascending key order, preserving each row's representation.
///
/// Reception accepts a hashed row only at or above the value-node
/// threshold, below which `LayoutV1` inlines it. When every row at or above the threshold is hashed,
/// or none is, the rows share that layout. Mixed rows substitute their borrowed raw values into
/// the same `trie_visit` pass, preserving each value's representation without reading nodes back.
pub fn rebuild<D: HashDB<BlakeTwo256, Vec<u8>>>(
    db: &mut D,
    rows: &[RawRow],
) -> Result<H256, MerkleError> {
    if let Some(at) = rows.array_windows().position(|[left, right]| left.key >= right.key) {
        return Err(MerkleError::InvalidOrder { index: at + 1 });
    }
    let mut hashed = rows
        .iter()
        .filter(|row| row.value.bytes.len() >= value_node_threshold())
        .map(|row| row.value.hashed);
    let layout = hashed.next();
    if hashed.all(|hashed| Some(hashed) == layout) {
        return Ok(if layout == Some(false) {
            visit::<sp_trie::LayoutV0<BlakeTwo256>, _>(db, rows)
        } else {
            visit::<LayoutV1<BlakeTwo256>, _>(db, rows)
        });
    }
    let mut substitution = RowSubstitution { rows, db, root: TrieRoot::default() };
    trie_db::trie_visit::<LayoutV1<BlakeTwo256>, _, _, _, _>(
        rows.iter().enumerate().map(|(index, row)| (&row.key, index.to_le_bytes())),
        &mut substitution,
    );
    // reason: trie_visit always emits a root, including the empty input.
    Ok(substitution.root.root.expect("trie_visit emitted its root"))
}

fn visit<L: trie_db::TrieLayout<Hash = BlakeTwo256>, D: HashDB<BlakeTwo256, Vec<u8>>>(
    db: &mut D,
    rows: &[RawRow],
) -> H256 {
    let mut builder = trie_db::TrieBuilder::<L, _>::new(db);
    trie_db::trie_visit::<L, _, _, _, _>(
        rows.iter().map(|row| (&row.key, &row.value.bytes)),
        &mut builder,
    );
    // reason: trie_visit always emits a root, including the empty input.
    builder.root.expect("trie_visit emitted its root")
}

/// The `trie_visit` sink of [`rebuild`]'s mixed rows, which puts each row's value, in its own
/// form, where its placeholder stands.
struct RowSubstitution<'rows> {
    rows: &'rows [RawRow],
    db: &'rows mut dyn HashDB<BlakeTwo256, Vec<u8>>,
    root: TrieRoot<LayoutV1<BlakeTwo256>>,
}

impl RowSubstitution<'_> {
    /// The leaf or branch at `partial` whose placeholder names one row.
    fn value<'node>(
        &mut self,
        partial: &NibbleSlice<'node>,
        children: Option<&[Option<NodeHandle<'node>>; crate::merkle::BRANCH_CHILDREN]>,
        index: &[u8],
    ) -> Vec<u8> {
        let rows = self.rows;
        let RawRow { key, value: StorageBytes { hashed, bytes: value } } = rows
            .get(crate::merkle::placeholder(index))
            .expect("an index names one row of the batch");
        if *hashed && value.len() >= value_node_threshold() {
            // reason: SDK value nodes are stored under the full key, unlike the node's own prefix.
            let hash = self.db.insert((key, None), value);
            crate::merkle::holding(partial, children, Value::Node(hash.as_bytes()))
        } else {
            crate::merkle::holding(partial, children, Value::Inline(value))
        }
    }
}

impl ProcessEncodedNode<H256> for RowSubstitution<'_> {
    fn process(
        &mut self,
        prefix: Prefix<'_>,
        encoded_node: Vec<u8>,
        is_root: bool,
    ) -> ChildReference<H256> {
        // reason: trie_visit produced this node with the same SDK codec.
        let node = sp_trie::NodeCodec::<BlakeTwo256>::decode(&encoded_node)
            .expect("the SDK codec decodes its own encoding");
        let encoded_node = match node {
            Node::Leaf(partial, Value::Inline(index)) => self.value(&partial, None, index),
            Node::NibbledBranch(partial, children, Some(Value::Inline(index))) => {
                self.value(&partial, Some(&children), index)
            }
            Node::Empty
            | Node::Leaf(..)
            | Node::Extension(..)
            | Node::Branch(..)
            | Node::NibbledBranch(..) => encoded_node,
        };
        if is_root || encoded_node.len() >= H256::len_bytes() {
            let _ = self.db.insert(prefix, &encoded_node);
        }
        self.root.process(prefix, encoded_node, is_root)
    }

    fn process_inner_hashed_value(&mut self, prefix: Prefix<'_>, value: &[u8]) -> H256 {
        self.root.process_inner_hashed_value(prefix, value)
    }
}
