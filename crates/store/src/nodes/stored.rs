//! A trie built from rows in their stored form, each value inline or hashed as it was received,
//! since an authenticated state can mix both and no block-wide `StateVersion` rebuilds it
//! (SUBSTRATE.md section 14). The SDK's V0 visitor builds it over values tagged with their form, which
//! it keeps inline, and each node it emits is restored to its rows' forms.
#[expect(
    clippy::disallowed_types,
    reason = "the failure flag is a Copy bool read by the row iterator and the visitor on one thread"
)]
use core::cell::Cell;
use core::iter;
use shukuzo_core::merkle::StorageBytes;

use hash_db::Prefix;
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use trie_db::node::{Node, Value};
use trie_db::{
    ChildReference, NibbleSlice, NibbleVec, NodeCodec as _, ProcessEncodedNode, trie_visit,
};

use crate::StoreError;

type Codec = sp_trie::NodeCodec<BlakeTwo256>;

/// The children of a branch node.
pub(crate) const CHILDREN: usize = 16;

/// One row of a trie in its stored form: its key and its value with the `hashed` fact.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredRow {
    /// The row's key.
    pub key: Vec<u8>,
    /// The row's value, inline or hashed as it was received.
    pub value: StorageBytes<Vec<u8>>,
}

/// Whether a node the visitor emits is the root.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Position {
    Root,
    Inner,
}

/// A value's stored form: its inline bytes, or the hash its value node is stored under.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Form<'bytes> {
    Inline(&'bytes [u8]),
    Hashed(H256),
}

/// Visits `rows`, which are in key order, and hands every node and hashed value to `sink`, a
/// `TrieBuilder` to keep them or a `TrieRoot` for the root alone; returns the root.
pub(crate) fn build<P: ProcessEncodedNode<H256>>(
    rows: impl Iterator<Item = Result<StoredRow, StoreError>>,
    sink: &mut P,
) -> Result<H256, StoreError> {
    let rows = rows.map(|row| row.map(|row| (row.key, tag(&row.value.as_slice()))));
    visit(rows, |prefix, visited, position| {
        let encoded = match restore(&visited, |partial, value| {
            // trie-db keeps a hashed value under its full key (`iter_build.rs:136,203`).
            sink.process_inner_hashed_value(path(&prefix, &partial).as_prefix(), value)
        })? {
            Some(restored) => restored.encoded,
            None => visited,
        };
        Ok(sink.process(prefix, encoded, position == Position::Root))
    })
}

/// A value as the visitor carries it: one byte saying whether it is stored hashed, then the value.
pub(crate) fn tag(value: &StorageBytes<&[u8]>) -> Vec<u8> {
    let mut tagged = Vec::with_capacity(value.bytes.len() + 1);
    tagged.push(u8::from(value.hashed));
    tagged.extend_from_slice(value.bytes);
    tagged
}

/// Visits `rows`, which are in key order with tagged values (`tag`), through the SDK's V0
/// visitor and hands each node it emits to `node`; returns the root. The first error, of a row
/// or of a node, ends the visit.
pub(crate) fn visit<K: AsRef<[u8]> + Ord, V: AsRef<[u8]>>(
    mut rows: impl Iterator<Item = Result<(K, V), StoreError>>,
    node: impl FnMut(Prefix<'_>, Vec<u8>, Position) -> Result<ChildReference<H256>, StoreError>,
) -> Result<H256, StoreError> {
    #[expect(
        clippy::disallowed_types,
        reason = "the row iterator and the visitor both set the flag while sharing it"
    )]
    let failed = Cell::new(false);
    let mut row_error = None;
    let input = iter::from_fn(|| {
        if failed.get() {
            return None;
        }
        match rows.next()? {
            Ok(row) => Some(row),
            Err(error) => {
                row_error = Some(error);
                failed.set(true);
                None
            }
        }
    });
    let mut visitor = Visitor { node, failed: &failed, refused: None, root: None };
    trie_visit::<sp_trie::LayoutV0<BlakeTwo256>, _, _, _, _>(input, &mut visitor);
    let Visitor { node: _, failed: _, refused: node_error, root } = visitor;
    if let Some(error) = row_error.or(node_error) {
        return Err(error);
    }
    // reason: trie_visit always emits a root, including for empty input, and errors returned above.
    Ok(root.expect("SDK emitted the root"))
}

/// The visitor's node callback and the first node error, with the flag that ends the visit when
/// either a row or a node fails.
struct Visitor<'flag, F> {
    node: F,
    #[expect(
        clippy::disallowed_types,
        reason = "the flag is shared with the row iterator, which sets it too"
    )]
    failed: &'flag Cell<bool>,
    refused: Option<StoreError>,
    root: Option<H256>,
}

impl<F: FnMut(Prefix<'_>, Vec<u8>, Position) -> Result<ChildReference<H256>, StoreError>>
    ProcessEncodedNode<H256> for Visitor<'_, F>
{
    fn process(
        &mut self,
        prefix: Prefix<'_>,
        encoded_node: Vec<u8>,
        is_root: bool,
    ) -> ChildReference<H256> {
        if !self.failed.get() {
            let position = if is_root { Position::Root } else { Position::Inner };
            match (self.node)(prefix, encoded_node, position) {
                Ok(reference) => {
                    if is_root && let ChildReference::Hash(root) = reference {
                        self.root = Some(root);
                    }
                    return reference;
                }
                Err(error) => {
                    self.refused = Some(error);
                    self.failed.set(true);
                }
            }
        }
        // The SDK callback is infallible. `visit` returns the first error before this root can
        // escape.
        ChildReference::Hash(H256::zero())
    }

    fn process_inner_hashed_value(&mut self, _: Prefix<'_>, _: &[u8]) -> H256 {
        // reason: V0 has no maximum inline value size, so its visitor hashes no value.
        unreachable!("the V0 visitor inlines every value")
    }
}

/// A node the visitor emitted, restored: its partial key, its value in its stored form, whether
/// it is a branch, and its encoding.
pub(crate) struct Restored<'visited> {
    pub partial: NibbleSlice<'visited>,
    pub value: Option<Form<'visited>>,
    pub branch: bool,
    pub encoded: Vec<u8>,
}

/// `visited`, a node the visitor emitted, with its value in its stored form: inline, or where
/// its tag says hashed, under the hash `hashed` gives from the node's partial key and the value.
/// None for the empty node, which has no value.
pub(crate) fn restore<'visited>(
    visited: &'visited [u8],
    hashed: impl FnOnce(NibbleSlice<'visited>, &'visited [u8]) -> H256,
) -> Result<Option<Restored<'visited>>, StoreError> {
    let node = Codec::decode(visited).map_err(shukuzo_core::merkle::MerkleError::from)?;
    let (partial, children, tagged) = match node {
        Node::Leaf(partial, Value::Inline(tagged)) => (partial, None, Some(tagged)),
        Node::NibbledBranch(partial, children, value) => {
            let tagged = match value {
                Some(Value::Inline(tagged)) => Some(tagged),
                None => None,
                // reason: the V0 visitor never makes a hashed placeholder.
                Some(Value::Node(_)) => unreachable!("SDK V0 hashed placeholder"),
            };
            (partial, Some(children), tagged)
        }
        Node::Empty => return Ok(None),
        // reason: trie_visit with the Substrate V0 layout emits only the variants above.
        Node::Leaf(_, Value::Node(_)) | Node::Extension(..) | Node::Branch(..) => {
            unreachable!("SDK V0 node")
        }
    };
    let value = match tagged {
        Some(tagged) => {
            // reason: `visit` reads only tagged values.
            let (&tag, value) = tagged.split_first().expect("a tagged value starts with its tag");
            Some(match tag {
                0 => Form::Inline(value),
                _ => Form::Hashed(hashed(partial, value)),
            })
        }
        None => None,
    };
    let stored = value.as_ref().map(|value| match value {
        Form::Inline(bytes) => Value::Inline(bytes),
        Form::Hashed(hash) => Value::Node(hash.as_bytes()),
    });
    let branch = children.is_some();
    let encoded = match children {
        Some(children) => {
            let mut references = [None; CHILDREN];
            // reason: both sides are the sixteen children of a branch.
            for (reference, child) in references.iter_mut().zip(children) {
                let Ok(parsed) = child.map(ChildReference::<H256>::try_from).transpose() else {
                    return Err(StoreError::MalformedRecord);
                };
                *reference = parsed;
            }
            Codec::branch_node_nibbled(
                partial.right_iter(),
                partial.len(),
                references.iter(),
                stored,
            )
        }
        // reason: a leaf emitted by trie_visit always carries its row's value.
        None => Codec::leaf_node(
            partial.right_iter(),
            partial.len(),
            stored.expect("a leaf the visitor emits has a value"),
        ),
    };
    Ok(Some(Restored { partial, value, branch, encoded }))
}

/// The full path of a node at `prefix` with the `partial` key: the key of its value.
pub(crate) fn path(prefix: &Prefix<'_>, partial: &NibbleSlice<'_>) -> NibbleVec {
    let mut path = NibbleVec::new();
    path.append_partial(NibbleSlice::new(prefix.0).right());
    if let Some(nibble) = prefix.1 {
        path.push(nibble >> 4);
    }
    path.append_partial(partial.right());
    path
}

/// A parent's reference to `encoded` where the SDK's `TrieRoot` embeds it: a node shorter than a
/// hash, other than the root.
pub(crate) fn inline(encoded: &[u8], position: Position) -> Option<ChildReference<H256>> {
    if position == Position::Root || encoded.len() >= H256::len_bytes() {
        return None;
    }
    let mut inline = H256::zero();
    // reason: `encoded` is shorter than the hash, so it bounds the copy.
    for (slot, byte) in inline.as_bytes_mut().iter_mut().zip(encoded) {
        *slot = *byte;
    }
    Some(ChildReference::Inline(inline, encoded.len()))
}

#[cfg(test)]
mod tests;
