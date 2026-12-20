use shukuzo_core::merkle::StorageBytes;
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_trie::NodeCodec;
use trie_db::{ChildReference, NibbleSlice, NodeCodec as _};

use crate::StoreError;
use crate::nodes::stored::{self, Position, StoredRow};

type Codec = NodeCodec<BlakeTwo256>;

struct Read<'cache> {
    output: H256,
    cache: Option<&'cache crate::nodes::SharedCache>,
    depth: usize,
}

impl Read<'_> {
    /// Hashes `bytes` once, a node or value its parent refers to by that hash, and keeps it in
    /// the requested node and in the shared cache, which takes the bytes.
    fn keep(&self, bytes: Vec<u8>, found: &mut Option<Vec<u8>>) -> H256 {
        let hash = BlakeTwo256::hash(&bytes);
        let requested = found.is_none() && hash == self.output;
        if let Some(cache) = self.cache {
            if requested {
                *found = Some(bytes.clone());
            }
            cache.insert(&hash, bytes);
        } else if requested {
            *found = Some(bytes);
        }
        hash
    }

    fn tagged(
        &self,
        row: Result<StoredRow, StoreError>,
        found: &mut Option<Vec<u8>>,
    ) -> Result<(Vec<u8>, Vec<u8>), StoreError> {
        let StoredRow { key, value } = row?;
        if self.depth > NibbleSlice::new(&key).len() {
            return Err(StoreError::from(shukuzo_core::merkle::MerkleError::DepthTooLarge));
        }
        // Pass only the digest through the visitor so the cache can take the original value.
        let tagged = if value.hashed {
            let hash = self.keep(value.bytes, found);
            stored::tag(&StorageBytes::hashed(hash.as_bytes()))
        } else {
            stored::tag(&value.as_slice())
        };
        Ok((key, tagged))
    }

    fn node(
        &self,
        visited: Vec<u8>,
        position: Position,
        found: &mut Option<Vec<u8>>,
    ) -> Result<ChildReference<H256>, StoreError> {
        let restored =
            stored::restore(&visited, |_, value| H256::from_slice(value))?.unwrap_or(visited);
        // reason: the empty root has no partial to move, and `reposition` refuses it.
        let encoded =
            if position == Position::Root && self.depth > 0 && restored != Codec::empty_node() {
                shukuzo_core::merkle::reposition(&restored, self.depth)?
            } else {
                restored
            };
        // reason: as the SDK's TrieRoot, a parent embeds a node shorter than a hash, so no read
        // asks for it by hash.
        if let Some(inline) = stored::inline(&encoded, position) {
            return Ok(inline);
        }
        Ok(ChildReference::Hash(self.keep(encoded, found)))
    }
}

/// Rebuilds the root, keeping the requested node and any enabled shared cache entries. Input
/// rows are consumed as the SDK's visitor advances.
pub(crate) fn rebuild<Rows: Iterator<Item = Result<StoredRow, StoreError>>>(
    output: &H256,
    depth: usize,
    rows: Rows,
    cache: Option<&crate::nodes::SharedCache>,
) -> Result<(H256, Option<Vec<u8>>), StoreError> {
    let read = Read { output: *output, cache: cache.filter(|shared| shared.enabled()), depth };
    let mut found_value = None;
    let mut found_node = None;
    let input = rows.map(|row| read.tagged(row, &mut found_value));
    let root =
        stored::visit(input, |_, visited, position| read.node(visited, position, &mut found_node))?;
    let found = match found_value {
        Some(bytes) => Some(bytes),
        None => found_node,
    };
    Ok((root, found))
}

#[cfg(test)]
mod tests;
