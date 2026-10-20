use shukuzo_core::merkle::StorageBytes;
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_trie::NodeCodec;
use trie_db::node::Value;
use trie_db::{ChildReference, NibbleSlice, NodeCodec as _};

use crate::StoreError;
use crate::nodes::stored::{self, Position, StoredRow};

type Codec = NodeCodec<BlakeTwo256>;

/// A row as the visitor reads it: its key and its tagged value (`stored::tag`).
fn tagged(row: Result<StoredRow, StoreError>) -> Result<(Vec<u8>, Vec<u8>), StoreError> {
    let StoredRow { key, value: StorageBytes { hashed, bytes } } = row?;
    Ok((key, stored::tag(&StorageBytes { hashed, bytes: &bytes })))
}

struct Read<'cache> {
    output: H256,
    cache: Option<&'cache crate::nodes::SharedCache>,
    depth: usize,
    found: Option<Vec<u8>>,
}

impl Read<'_> {
    /// Hashes `bytes` once, a node or value its parent refers to by that hash, and keeps it in
    /// the requested node and in the shared cache, which takes the bytes.
    fn keep(&mut self, bytes: Vec<u8>) -> H256 {
        let hash = BlakeTwo256::hash(&bytes);
        let requested = self.found.is_none() && hash == self.output;
        if let Some(cache) = self.cache {
            if requested {
                self.found = Some(bytes.clone());
            }
            cache.insert(&hash, bytes);
        } else if requested {
            self.found = Some(bytes);
        }
        hash
    }

    fn node(
        &mut self,
        visited: Vec<u8>,
        position: Position,
    ) -> Result<ChildReference<H256>, StoreError> {
        let encoded = match stored::restore(&visited, |_, value| self.keep(Vec::from(value)))? {
            Some(restored) if position == Position::Root && self.depth > 0 => {
                shukuzo_core::merkle::reposition(&restored.encoded, self.depth)?
            }
            Some(restored) => restored.encoded,
            None => visited,
        };
        // reason: as the SDK's TrieRoot, a parent embeds a node shorter than a hash, so no read
        // asks for it by hash.
        if let Some(inline) = stored::inline(&encoded, position) {
            return Ok(inline);
        }
        Ok(ChildReference::Hash(self.keep(encoded)))
    }
}

/// Rebuilds the root, keeping the requested node and any enabled shared cache entries. Input
/// rows are consumed as the SDK's visitor advances.
pub(crate) fn rebuild(
    output: &H256,
    depth: usize,
    rows: impl Iterator<Item = Result<StoredRow, StoreError>>,
    cache: Option<&crate::nodes::SharedCache>,
) -> Result<(H256, Option<Vec<u8>>), StoreError> {
    let mut rows = rows.fuse();
    let first = rows.next().map(tagged).transpose()?;
    let second = match first {
        Some(_) => rows.next(),
        // reason: the visitor's empty input emits the empty root.
        None => None,
    };
    let mut read = Read {
        output: *output,
        cache: cache.filter(|shared| shared.enabled()),
        depth,
        found: None,
    };
    let input = match (first, second) {
        (Some((key, mut bytes)), None) => {
            // reason: one row's trie is one leaf, which the SDK's visitor encodes by itself
            // (iter_build.rs:307-325); encoding it at its depth needs neither the visitor's
            // depth stack nor a re-encoding of its partial.
            if depth > NibbleSlice::new(&key).len() {
                return Err(StoreError::from(shukuzo_core::merkle::MerkleError::DepthTooLarge));
            }
            let partial = NibbleSlice::new_offset(&key, depth);
            // reason: every visitor input starts with the explicit representation byte.
            assert_ne!(bytes, Vec::<u8>::new());
            #[expect(
                clippy::disallowed_methods,
                reason = "the assertion above leaves a first byte to remove"
            )]
            let tag = bytes.remove(0);
            let hash;
            let value = if tag == 1 {
                hash = read.keep(bytes);
                Value::Node(hash.as_bytes())
            } else {
                Value::Inline(&bytes)
            };
            let encoded = Codec::leaf_node(partial.right_iter(), partial.len(), value);
            let root = read.keep(encoded);
            return Ok((root, read.found));
        }
        (first, second) => {
            let rest = second.into_iter().chain(rows).map(tagged);
            first.into_iter().map(Ok).chain(rest)
        }
    };
    let root = stored::visit(input, |_, visited, position| read.node(visited, position))?;
    Ok((root, read.found))
}

#[cfg(test)]
mod tests;
