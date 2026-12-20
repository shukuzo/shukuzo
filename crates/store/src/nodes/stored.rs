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

use hash_db::Prefix;
use shukuzo_core::merkle::StorageBytes;
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use trie_db::node::{Node, Value};
use trie_db::{ChildReference, NibbleSlice, NibbleVec, NodeCodec as _, ProcessEncodedNode};

use crate::StoreError;

type Codec = sp_trie::NodeCodec<BlakeTwo256>;

/// The children of a branch node.
pub(crate) const CHILDREN: usize = trie_db::nibble_ops::NIBBLE_LENGTH;

pub(crate) fn within(key: &[u8], path: &NibbleVec) -> bool {
    let (bytes, nibble) = path.as_prefix();
    key.starts_with(bytes)
        && nibble.is_none_or(|nibble| {
            key.get(bytes.len()).is_some_and(|byte| trie_db::nibble_ops::pad_left(*byte) == nibble)
        })
}

/// One row of a trie in its stored form: its key and its value with the `hashed` fact.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StoredRow {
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
pub(crate) fn build<
    P: ProcessEncodedNode<H256>,
    R: Iterator<Item = Result<StoredRow, StoreError>>,
>(
    rows: R,
    sink: &mut P,
) -> Result<H256, StoreError> {
    let rows = rows.map(|row| row.map(|row| (row.key, tag(&row.value.as_slice()))));
    visit(rows, |prefix, visited, position| {
        let encoded = restore(&visited, |partial, value| {
            // trie-db keeps a hashed value under its full key (`iter_build.rs:136,203`).
            sink.process_inner_hashed_value(path(&prefix, &partial).as_prefix(), value)
        })?
        .unwrap_or(visited);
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
pub(crate) fn visit<
    K: AsRef<[u8]> + Ord,
    V: AsRef<[u8]>,
    R: Iterator<Item = Result<(K, V), StoreError>>,
    F: FnMut(Prefix<'_>, Vec<u8>, Position) -> Result<ChildReference<H256>, StoreError>,
>(
    mut rows: R,
    node: F,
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
    trie_db::trie_visit::<sp_trie::LayoutV0<BlakeTwo256>, _, _, _, _>(input, &mut visitor);
    let Visitor { node: _, failed: _, refused: node_error, root } = visitor;
    match (row_error, node_error) {
        (Some(error), _) | (None, Some(error)) => return Err(error),
        (None, None) => {}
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

/// The encoding of `visited`, a node the visitor emitted, with its value in its stored form:
/// inline, or where its tag says hashed, under the hash `hashed` gives from the node's partial
/// key and the value. None where the visitor's bytes are already the stored form: the empty node
/// and a branch without a value.
pub(crate) fn restore<'visited, F: FnOnce(NibbleSlice<'visited>, &'visited [u8]) -> H256>(
    visited: &'visited [u8],
    hashed: F,
) -> Result<Option<Vec<u8>>, StoreError> {
    let node = Codec::decode(visited).map_err(shukuzo_core::merkle::MerkleError::from)?;
    let (partial, children, tagged) = match node {
        Node::Leaf(partial, Value::Inline(tagged)) => (partial, None, tagged),
        Node::NibbledBranch(partial, children, Some(Value::Inline(tagged))) => {
            (partial, Some(children), tagged)
        }
        // reason: the V0 visitor never makes a hashed placeholder.
        Node::NibbledBranch(_, _, Some(Value::Node(_))) => {
            unreachable!("SDK V0 hashed placeholder")
        }
        Node::Empty | Node::NibbledBranch(_, _, None) => return Ok(None),
        // reason: trie_visit with the Substrate V0 layout emits only the variants above.
        Node::Leaf(_, Value::Node(_)) | Node::Extension(..) | Node::Branch(..) => {
            unreachable!("SDK V0 node")
        }
    };
    // reason: `visit` reads only tagged values.
    let (&tag, value) = tagged.split_first().expect("a tagged value starts with its tag");
    let hash;
    let stored = match tag {
        0 => Value::Inline(value),
        _ => {
            hash = hashed(partial, value);
            Value::Node(hash.as_bytes())
        }
    };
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
                Some(stored),
            )
        }
        None => Codec::leaf_node(partial.right_iter(), partial.len(), stored),
    };
    Ok(Some(encoded))
}

/// The full path of a node at `prefix` with the `partial` key: the key of its value.
fn path(prefix: &Prefix<'_>, partial: &NibbleSlice<'_>) -> NibbleVec {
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
    Some(embedded(encoded))
}

pub(crate) fn embedded(bytes: &[u8]) -> ChildReference<H256> {
    let mut padded = H256::zero();
    let slot = padded.as_mut().get_mut(..bytes.len()).expect("an inline node fits its slot");
    #[expect(clippy::disallowed_methods, reason = "the slot is cut to the length of the bytes")]
    slot.copy_from_slice(bytes);
    ChildReference::Inline(padded, bytes.len())
}

#[cfg(test)]
mod tests;
