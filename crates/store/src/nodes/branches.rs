//! Main and child branch records by the SDK's prefixed keys. Generations carry signed branch
//! reference deltas; drain applies them with the flat changes in one transaction. Historical
//! states reconstruct from kept history. Leaves and raw values remain derived from flat rows.

use core::num::{NonZeroI64, NonZeroU64};

use hash_db::EMPTY_PREFIX;
use redb::TableDefinition;
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_trie::MemoryDB;

use crate::StoreError;

/// Each kept branch record by its SDK prefixed key, with its reference count, version 1.
pub(crate) const BRANCHES: TableDefinition<'_, &'static [u8], (i32, &'static [u8])> =
    TableDefinition::new("branches/1");

/// A nonzero SDK branch-reference delta; every positive delta supplies its canonical node.
#[derive(Clone, Copy)]
pub(crate) enum Delta<'node> {
    Positive {
        /// The references added.
        count: NonZeroU64,
        /// The node's canonical encoding.
        node: &'node [u8],
    },
    Negative {
        /// The references removed.
        count: NonZeroU64,
        /// The node's canonical encoding, where the delta has it.
        node: Option<&'node [u8]>,
    },
}

impl<'node> Delta<'node> {
    pub(crate) fn count(self) -> i64 {
        match self {
            Self::Positive { count, node: _ } => count.get().cast_signed(),
            Self::Negative { count, node: _ } => -(count.get().cast_signed()),
        }
    }

    pub(crate) fn node(count: NonZeroI64, value: &'node [u8]) -> Self {
        if count.get() > 0 {
            Self::Positive { count: count.unsigned_abs(), node: value }
        } else {
            Self::Negative { count: count.unsigned_abs(), node: Some(value) }
        }
    }
}

/// Applies one trie context's nonzero reference delta to the bytes in the same family row.
/// The SDK's live reference count is i32; a generation's negative leaf-only deltas may sum wider.
pub(crate) fn apply(
    table: &mut redb::Table<'_, &'static [u8], (i32, &'static [u8])>,
    key: &[u8],
    delta: &Delta<'_>,
) -> Result<(), StoreError> {
    let previous = table.remove(key)?;
    let change = delta.count();
    let replacement = match (previous.as_ref().map(redb::AccessGuard::value), *delta) {
        (Some((count, _)), Delta::Positive { node, count: _ }) => {
            Some((live(i64::from(count) + change)?, std::borrow::Cow::Borrowed(node)))
        }
        (None, Delta::Positive { node, count: _ }) => {
            Some((live(change)?, std::borrow::Cow::Borrowed(node)))
        }
        (Some((count, old)), Delta::Negative { node, count: _ }) => {
            let count = i64::from(count) + change;
            if count > 0 {
                let bytes = match node {
                    Some(bytes) => std::borrow::Cow::Borrowed(bytes),
                    // reason: redb's removed row borrows the table until its guard is dropped.
                    None => std::borrow::Cow::Owned(Vec::from(old)),
                };
                Some((live(count)?, bytes))
            } else {
                None
            }
        }
        (None, Delta::Negative { count: _, node: _ }) => None,
    };
    drop(previous);
    if let Some((count, bytes)) = replacement {
        let _ = table.insert(key, (count, bytes.as_ref()))?;
    }
    Ok(())
}

/// A row's live count, which the SDK keeps in an i32.
fn live(count: i64) -> Result<i32, StoreError> {
    let Ok(live) = i32::try_from(count) else { return Err(StoreError::CountOverflow) };
    Ok(live)
}

/// The bytes `nodes` holds for `hash`, whatever its count. The trie's commit removes the nodes it
/// replaces before it writes its new ones, so a written node holds its encoding even where it
/// equals a node the commit removed, whose count it cancels; a removal of an absent node holds no
/// bytes.
pub(crate) fn held<'nodes, S: core::hash::BuildHasher + Default>(
    nodes: &'nodes MemoryDB<BlakeTwo256, S>,
    hash: &H256,
) -> Option<&'nodes [u8]> {
    nodes.raw(hash, EMPTY_PREFIX).map(|(node, _)| node.as_slice()).filter(|node| !node.is_empty())
}

#[cfg(test)]
pub(crate) mod tests;
