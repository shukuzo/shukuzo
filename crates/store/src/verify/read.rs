//! Reads values out of a verified state proof.

use core::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::sync::Arc;

use hash_db::HashDBRef;
use shukuzo_core::memory::{Budget, Charge};
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::ChildInfo;
use sp_trie::StorageProof;
use trie_db::{NodeCodec as _, Trie as _};

use crate::StoreError;
use crate::finality::Finalized;
use crate::verify::Read;

type Layout = sp_trie::LayoutV1<BlakeTwo256>;

/// The SDK lookup borrows decoded nodes without a cache or recorder. Its only successful-path
/// allocations are `HashDBRef::get`'s encoded node and the Query's returned value.
#[expect(
    clippy::disallowed_types,
    reason = "HashDBRef::get takes &self, so the charge and the failure of a lookup are written through it"
)]
struct Nodes<'proof> {
    nodes: BTreeMap<H256, &'proof [u8]>,
    scratch: RefCell<Charge>,
    failure: Cell<Option<StoreError>>,
    #[expect(dead_code, reason = "keeps the proof node map charged until the lookup ends")]
    charge: Charge,
}

impl Nodes<'_> {
    fn value(
        &self,
        root: &H256,
        key: &[u8],
        charge: &mut Charge,
    ) -> Result<Option<Vec<u8>>, StoreError> {
        self.scratch.borrow_mut().grow(size_of::<sp_trie::TrieError<Layout>>())?;
        let result = sp_trie::TrieDBBuilder::<Layout>::new(self, root).build().get_with(
            key,
            |bytes: &[u8]| {
                charge.grow(bytes.len())?;
                Ok::<_, StoreError>(Vec::from(bytes))
            },
        );
        let mut scratch = self.scratch.borrow_mut();
        let bytes = scratch.bytes();
        scratch.shrink(bytes);
        if let Some(error) = self.failure.take() {
            return Err(error);
        }
        let Ok(found) = result else { return Err(StoreError::InvalidProof) };
        found.transpose()
    }
}

impl HashDBRef<BlakeTwo256, Vec<u8>> for Nodes<'_> {
    fn get(&self, key: &H256, _prefix: hash_db::Prefix<'_>) -> Option<Vec<u8>> {
        let bytes = if *key == shukuzo_core::merkle::EMPTY_TRIE_ROOT {
            sp_trie::NodeCodec::<BlakeTwo256>::empty_node()
        } else {
            self.nodes.get(key).copied()?
        };
        // reason: an `InvalidHash` error can copy a slice of this node into its boxed error.
        let Some(owned) = bytes
            .len()
            .checked_mul(2)
            .and_then(|bytes| bytes.checked_add(size_of::<sp_trie::TrieError<Layout>>()))
        else {
            self.failure.set(Some(StoreError::SizeOverflow));
            return None;
        };
        let grown = self.scratch.borrow_mut().grow(owned);
        if let Err(error) = grown {
            self.failure.set(Some(StoreError::from(error)));
            return None;
        }
        Some(Vec::from(bytes))
    }

    fn contains(&self, key: &H256, _prefix: hash_db::Prefix<'_>) -> bool {
        *key == shukuzo_core::merkle::EMPTY_TRIE_ROOT || self.nodes.contains_key(key)
    }
}

fn child_root(value: &[u8]) -> Result<H256, StoreError> {
    let Ok(bytes) = <[u8; H256::len_bytes()]>::try_from(value) else {
        return Err(StoreError::InvalidProof);
    };
    Ok(H256::from(bytes))
}

/// Reads `keys` from `proof` against `finalized`'s state root, in `child`'s trie where given.
pub fn read<'key, Keys: IntoIterator<Item = &'key Vec<u8>>>(
    finalized: &Finalized,
    child: Option<&ChildInfo>,
    proof: &StorageProof,
    keys: Keys,
    budget: &Arc<Budget>,
) -> Result<Read, StoreError> {
    let mut ownership = budget.charge(0)?;
    let mut nodes = BTreeMap::new();
    for node in proof.iter_nodes() {
        ownership.grow(2 * (11 * size_of::<(H256, &[u8])>() + 16 * size_of::<usize>()))?;
        let _ = nodes.insert(BlakeTwo256::hash(node), node.as_slice());
    }
    #[expect(
        clippy::disallowed_types,
        reason = "HashDBRef::get takes &self, so the charge and the failure of a lookup are written through it"
    )]
    let nodes = Nodes {
        nodes,
        scratch: RefCell::new(budget.charge(0)?),
        failure: Cell::new(None),
        charge: ownership,
    };
    let root = finalized.header().state_root;
    if !nodes.contains(&root, hash_db::EMPTY_PREFIX) {
        return Err(StoreError::InvalidProof);
    }
    let mut charge = budget.charge(0)?;
    let root = if let Some(child) = child {
        charge.grow(
            3 * (sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX.len()
                + child.storage_key().len()),
        )?;
        let key = child.prefixed_storage_key();
        let found = nodes.value(&root, key.as_slice(), &mut charge)?;
        match found {
            Some(value) => Some(child_root(&value)?),
            None => None,
        }
    } else {
        Some(root)
    };
    let mut values = BTreeMap::new();
    for key in keys {
        charge.grow(
            key.len()
                + 2 * (11 * size_of::<(Vec<u8>, Option<Vec<u8>>)>() + 16 * size_of::<usize>()),
        )?;
        let value = match root {
            Some(root) => nodes.value(&root, key, &mut charge)?,
            None => None,
        };
        let _ = values.insert(key.clone(), value);
    }
    let child_bytes = match child {
        Some(child) => child.storage_key().len(),
        None => 0,
    };
    charge.grow(child_bytes)?;
    Ok(Read { finalized: finalized.clone(), child: child.cloned(), values, charge })
}
