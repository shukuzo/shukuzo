//! Verification of SDK storage proofs at finalized states.

use core::ops::RangeInclusive;
use std::collections::BTreeMap;
use std::sync::Arc;

#[cfg(any(test, feature = "testing"))]
use shukuzo_core::block::Header;
use shukuzo_core::merkle::{MerkleValues, StorageBytes};
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_storage::ChildInfo;
use sp_trie::TrieConfiguration as _;

use crate::StoreError;
use crate::finality::{self, Finalized};

/// Values obtained from an SDK proof at one finalized state; absence is a proved value.
///
#[derive(Debug)]
pub struct Read {
    finalized: Finalized,
    child: Option<ChildInfo>,
    values: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    #[expect(
        dead_code,
        reason = "keeps the proved values and child info charged until the read drops"
    )]
    charge: shukuzo_core::memory::Charge,
}

impl Read {
    /// The finalized header whose state root the proof was checked against.
    pub fn finalized(&self) -> &Finalized {
        &self.finalized
    }

    /// The child trie read, or `None` for the main trie.
    pub fn child(&self) -> Option<&ChildInfo> {
        self.child.as_ref()
    }

    /// Each requested key with its proved value, `None` where the proof shows it absent.
    pub fn values(&self) -> &BTreeMap<Vec<u8>, Option<Vec<u8>>> {
        &self.values
    }
}

/// Canonical boundary nodes authenticated against a contiguous range of finalized headers.
///
/// Each block's values are checked against its header's state root as they are folded in; only
/// the last block's are kept.
#[derive(Debug)]
pub struct Proven {
    blocks: Vec<Finalized>,
    values: MerkleValues,
    held: shukuzo_core::memory::Charge,
    code: Vec<(u32, Option<H256>)>,
    charge: shukuzo_core::memory::Charge,
}

impl Proven {
    /// The first of `count` blocks, `finalized`, whose `values` fold to its state root. `step`,
    /// which admitted `values`, then holds what they retain; `charge` admits every block's slots
    /// before they are allocated.
    pub(crate) fn try_new(
        values: MerkleValues,
        finalized: Finalized,
        mut step: shukuzo_core::memory::Charge,
        count: usize,
        mut charge: shukuzo_core::memory::Charge,
    ) -> Result<Self, StoreError> {
        let Some(slots) =
            count.checked_mul(size_of::<Finalized>() + size_of::<(u32, Option<H256>)>())
        else {
            return Err(StoreError::CountOverflow);
        };
        charge.grow(slots)?;
        authenticate(&values, &finalized, &mut step)?;
        let mut code = Vec::with_capacity(count);
        code.push((
            finalized.header().number,
            crate::code::history::authenticated_value(code_value(&values).as_ref()),
        ));
        let mut blocks = Vec::with_capacity(count);
        blocks.push(finalized);
        Ok(Self { blocks, values, held: step, code, charge })
    }

    /// Code identities computed where the proof's state roots were authenticated.
    pub(crate) fn code_hash(&self, number: u32) -> Result<Option<H256>, StoreError> {
        let _ = self.covering(number..=number)?;
        let Some((_, hash)) = self.code.iter().take_while(|(at, _)| *at <= number).last() else {
            return Err(StoreError::InvalidProof);
        };
        Ok(*hash)
    }

    /// The operation budget kept by this authenticated proof.
    pub fn budget(&self) -> Option<&Arc<shukuzo_core::memory::Budget>> {
        self.charge.budget()
    }

    /// The authenticated finalized headers, in order.
    pub fn blocks(&self) -> &[Finalized] {
        &self.blocks
    }

    /// The last authenticated block's canonical inventory.
    pub fn values(&self) -> &MerkleValues {
        &self.values
    }

    /// The authenticated headers of `range`, in order.
    pub fn covering(&self, range: RangeInclusive<u32>) -> Result<&[Finalized], StoreError> {
        let first = self.blocks.first().expect("new holds the first block").header().number;
        if let (Some(from), Some(to)) =
            (range.start().checked_sub(first), range.end().checked_sub(first))
            && let (Ok(from), Ok(to)) = (usize::try_from(from), usize::try_from(to))
            && let Some(found) = self.blocks.get(from..=to)
        {
            return Ok(found);
        }
        Err(StoreError::MissingAncestry)
    }

    /// Folds in the next block, `finalized`, whose `values`, admitted under `step`, fold to its
    /// state root and replace the last block's.
    pub(crate) fn push(
        &mut self,
        values: MerkleValues,
        finalized: Finalized,
        mut step: shukuzo_core::memory::Charge,
    ) -> Result<(), StoreError> {
        authenticate(&values, &finalized, &mut step)?;
        let value = code_value(&values);
        if code_value(&self.values) != value {
            let hash = crate::code::history::authenticated_value(value.as_ref());
            if self.code.last().is_none_or(|(_, before)| *before != hash) {
                self.code.push((finalized.header().number, hash));
            }
        }
        self.blocks.push(finalized);
        self.values = values;
        self.held = step;
        Ok(())
    }
}

/// Checks that `values` fold to `finalized`'s state root under `step`, which then holds what
/// they retain.
fn authenticate(
    values: &MerkleValues,
    finalized: &Finalized,
    step: &mut shukuzo_core::memory::Charge,
) -> Result<(), StoreError> {
    let found = root(values, step)?;
    let header = finalized.header();
    if found != header.state_root {
        return Err(StoreError::StateRootMismatch { block: header.number, found });
    }
    retain(values, step)
}

/// The `:code` value `values` hold.
fn code_value(values: &MerkleValues) -> Option<StorageBytes<&[u8]>> {
    values
        .position(sp_storage::well_known_keys::CODE)
        .map(|at| values.elements().get(at).expect("position indexes the elements").value())
}

pub mod read;

/// Checks `encoded`, a body as the network encodes it, against `finalized`'s extrinsics root in
/// `version`'s layout, over slices of `encoded`, and returns the layout the body is kept under.
pub(crate) fn body(
    encoded: &[u8],
    finalized: &Finalized,
    version: sp_storage::StateVersion,
) -> Result<sp_storage::StateVersion, StoreError> {
    let extrinsics: Result<Vec<_>, _> =
        crate::block::extrinsics(encoded, || StoreError::MalformedBody)?
            .map(|extrinsic| extrinsic.map(|(slice, _)| slice))
            .collect();
    let extrinsics = extrinsics?;
    let layout = crate::store::gap::layout(&extrinsics, version);
    let actual = match version {
        sp_storage::StateVersion::V0 => {
            sp_trie::LayoutV0::<BlakeTwo256>::ordered_trie_root(extrinsics)
        }
        sp_storage::StateVersion::V1 => {
            sp_trie::LayoutV1::<BlakeTwo256>::ordered_trie_root(extrinsics)
        }
    };
    let header = finalized.header();
    if actual != header.extrinsics_root {
        return Err(StoreError::ExtrinsicsRootMismatch { block: header.number, found: actual });
    }
    Ok(layout)
}

/// Authenticates `rows` ending at `finalized` through their parent links, then their roots.
#[cfg(any(test, feature = "testing"))]
pub fn merkle_values(
    rows: Vec<(Header, MerkleValues)>,
    finalized: &Finalized,
    charge: shukuzo_core::memory::Charge,
) -> Result<Proven, StoreError> {
    let count = rows.len();
    let mut blocks = linked(rows, finalized)?.into_iter();
    let Some((base, first)) = blocks.next() else { return Err(StoreError::ProofRangeMismatch) };
    let step = crate::import::charge(charge.budget(), 0)?;
    let mut proven = Proven::try_new(base, first, step, count, charge)?;
    for (values, block) in blocks {
        proven.push(values, block, crate::import::charge(proven.budget(), 0)?)?;
    }
    Ok(proven)
}

/// `rows` ending at `finalized`, each header authenticated as its child's parent.
#[cfg(any(test, feature = "testing"))]
pub(crate) fn linked(
    rows: Vec<(Header, MerkleValues)>,
    finalized: &Finalized,
) -> Result<Vec<(MerkleValues, Finalized)>, StoreError> {
    let mut blocks: Vec<(MerkleValues, Finalized)> = Vec::with_capacity(rows.len());
    for (header, merkle) in rows.into_iter().rev() {
        let block = match blocks.last() {
            Some((_, child)) => child.parent(header)?,
            None if &header == finalized.header() => finalized.clone(),
            None => {
                return Err(StoreError::ProofRangeMismatch);
            }
        };
        blocks.push((merkle, block));
    }
    blocks.reverse();
    Ok(blocks)
}

/// Admits `trie_visit`'s depth stack and its encoded/substituted node buffers before folding.
pub(crate) fn root(
    values: &MerkleValues,
    charge: &mut shukuzo_core::memory::Charge,
) -> Result<H256, StoreError> {
    let workspace = workspace(values)?;
    charge.grow(workspace)?;
    let root = fold(values, None, charge);
    charge.shrink(workspace);
    root
}

pub(crate) fn fold<'fold>(
    values: &'fold MerkleValues,
    db: Option<&'fold mut dyn hash_db::HashDB<BlakeTwo256, Vec<u8>>>,
    charge: &shukuzo_core::memory::Charge,
) -> Result<H256, StoreError> {
    let mut pass = crate::import::Pass::default();
    values.try_fold(db, |element| {
        pass.row(charge, element.key().len() + element.value().bytes.len() + 1)
    })
}

/// Children of a branch node in the trie layout.
const BRANCH_CHILDREN: usize = 16;

/// Words in the fixed header that a merkle structure keeps besides its elements.
const STRUCTURE_WORDS: usize = 8;

/// `trie_visit`'s depth stack and its encoded/substituted node buffers for folding `values`;
/// nothing once their root is computed.
fn workspace(values: &MerkleValues) -> Result<usize, StoreError> {
    if values.computed_root().is_some() {
        return Ok(0);
    }
    let keys = values.elements().iter().map(|value| value.key().len()).fold(0, usize::max);
    let value = values.elements().iter().map(|value| value.value().bytes.len()).fold(0, usize::max);
    trie_workspace(keys, value, values.elements().len())
}

/// Branch header, partial key, child references and value of one encoded node.
pub(crate) fn node_bytes(keys: usize, value: usize) -> Option<usize> {
    5_usize
        .checked_add(keys.checked_mul(2)?.div_ceil(255))?
        .checked_add(keys)?
        .checked_add(5)?
        .checked_add(BRANCH_CHILDREN * (1 + 32))?
        .checked_add(value)
}

/// Workspace shared by commitment folding and native proof trie construction.
pub(crate) fn trie_workspace(
    keys: usize,
    value: usize,
    elements: usize,
) -> Result<usize, StoreError> {
    let workspace = (|| {
        let depth = keys.checked_mul(2)?.checked_add(1)?.min(elements);
        let stack = depth.checked_mul(2)?.max(10).checked_mul(3)?.checked_mul(size_of::<(
            [Option<trie_db::ChildReference<H256>>; BRANCH_CHILDREN],
            Option<[u8; size_of::<usize>()]>,
            usize,
        )>())?;
        let node = node_bytes(keys, value)?;
        stack
            .checked_add(node.checked_mul(5)?)?
            .checked_add(3 * BRANCH_CHILDREN * size_of::<Option<trie_db::ChildReference<H256>>>())?
            .checked_add(keys.checked_mul(3)?)
    })();
    let Some(workspace) = workspace else { return Err(StoreError::SizeOverflow) };
    Ok(workspace)
}

/// Admits a successor's immutable arrays and boundary repositioning before applying native Open deltas.
#[expect(
    clippy::type_complexity,
    reason = "native Merkle deltas keep their key and optional flagged value"
)]
pub(crate) fn apply(
    previous: &MerkleValues,
    changes: Vec<(shukuzo_core::merkle::Key<Box<[u8]>>, Option<StorageBytes<Vec<u8>>>)>,
    admit: &mut shukuzo_core::memory::Charge,
) -> Result<MerkleValues, StoreError> {
    if changes.is_empty() {
        return Ok(previous.clone());
    }
    let Some(count) = previous.elements().len().checked_add(changes.len()) else {
        return Err(StoreError::SizeOverflow);
    };
    let mut bytes = merkle_structure(count)?;
    let plan = size_of::<trie_db::node::OwnedNode<Vec<u8>>>() + 2 * size_of::<usize>();
    // Each changed entry can reposition its two immediate unchanged neighbours.
    let Some(doubled) = changes.len().checked_mul(2) else {
        return Err(StoreError::SizeOverflow);
    };
    let neighbors = previous.elements().len().min(doubled);
    // Short values share their payload even when entry adjacency changes.
    let largest = previous
        .elements()
        .iter()
        .filter_map(|element| match element {
            shukuzo_core::merkle::Element::Prefix { node, id: _ }
            | shukuzo_core::merkle::Element::ChildRoots { node } => Some(node.data().len()),
            shukuzo_core::merkle::Element::Short { key: _, hashed: _, value: _ } => None,
        })
        .fold(0, usize::max);
    let Some(moved) = largest
        .checked_add(64 + plan)
        .and_then(|each| each.checked_mul(2))
        .and_then(|pair| pair.checked_mul(neighbors))
    else {
        return Err(StoreError::SizeOverflow);
    };
    let Some(grown) = bytes.checked_add(moved) else { return Err(StoreError::SizeOverflow) };
    bytes = grown;
    for (key, value) in &changes {
        let keyed = key.bytes().len().checked_mul(2);
        let valued = keyed.and_then(|key_bytes| match value {
            Some(value) => {
                value.bytes.len().checked_mul(3).and_then(|value| key_bytes.checked_add(value))
            }
            None => Some(key_bytes),
        });
        let Some(entry) = valued.and_then(|sized| sized.checked_add(128 + 2 * plan)) else {
            return Err(StoreError::SizeOverflow);
        };
        let Some(sum) = bytes.checked_add(entry) else { return Err(StoreError::SizeOverflow) };
        bytes = sum;
    }
    finality::admission(admit, bytes)?;
    let mut pass = crate::import::Pass::default();
    previous.try_apply(changes, |key, _| key.len() * 2, |size| pass.row(admit, size))
}

/// Kept immutable arrays, shared payloads, native node plans and their owning charge.
pub(crate) fn retained(values: &[shukuzo_core::merkle::Element]) -> Result<usize, StoreError> {
    let Ok(bytes) = usize::try_from(retained_bytes(values)) else {
        return Err(StoreError::SizeOverflow);
    };
    Ok(bytes)
}

/// Leaves `charge` holding what `values` retain.
pub(crate) fn retain(
    values: &MerkleValues,
    charge: &mut shukuzo_core::memory::Charge,
) -> Result<(), StoreError> {
    Ok(charge.resize(retained(values.elements())?)?)
}

/// The full kept payload, before either an address-sized budget or a cache admits it.
pub(crate) fn retained_bytes(values: &[shukuzo_core::merkle::Element]) -> u128 {
    let arc = wide(2 * size_of::<usize>() + align_of::<usize>() - 1);
    wide(values.len()) * wide(MerkleValues::ELEMENT_BYTES)
        + 4 * arc
        + wide(MerkleValues::ROOT_BYTES)
        + wide(size_of::<shukuzo_core::memory::Charge>())
        + values
            .iter()
            .map(|element| match element {
                shukuzo_core::merkle::Element::Short { key, value, hashed: _ } => {
                    wide(key.len()) + wide(value.len()) + 2 * arc
                }
                shukuzo_core::merkle::Element::Prefix { node, id: _ }
                | shukuzo_core::merkle::Element::ChildRoots { node } => {
                    wide(node.data().len())
                        + wide(size_of::<trie_db::node::OwnedNode<Vec<u8>>>())
                        + arc
                }
            })
            .sum::<u128>()
}

fn wide(size: usize) -> u128 {
    u128::try_from(size).expect("a usize fits in u128")
}

fn merkle_structure(count: usize) -> Result<usize, StoreError> {
    let Some(bytes) =
        count.checked_mul(2 * MerkleValues::ELEMENT_BYTES + size_of::<usize>()).and_then(|bytes| {
            bytes.checked_add(
                size_of::<[usize; STRUCTURE_WORDS]>()
                    + 4 * (align_of::<usize>() - 1)
                    + MerkleValues::ROOT_BYTES
                    + size_of::<shukuzo_core::memory::Charge>(),
            )
        })
    else {
        return Err(StoreError::SizeOverflow);
    };
    Ok(bytes)
}

pub(crate) fn canonical(
    rows: Vec<shukuzo_core::merkle::Row>,
    admit: &mut shukuzo_core::memory::Charge,
) -> Result<MerkleValues, StoreError> {
    let mut bytes = merkle_structure(rows.len())?;
    for shukuzo_core::merkle::Row { entry, value: StorageBytes { hashed: _, bytes: value } } in
        &rows
    {
        let Some(row) = value
            .len()
            .checked_mul(2)
            .and_then(|doubled| doubled.checked_add(entry.bytes().len()))
            .and_then(|sized| {
                sized.checked_add(
                    size_of::<trie_db::node::OwnedNode<Vec<u8>>>() + 2 * size_of::<usize>(),
                )
            })
        else {
            return Err(StoreError::SizeOverflow);
        };
        let Some(sum) = bytes.checked_add(row) else { return Err(StoreError::SizeOverflow) };
        bytes = sum;
    }
    finality::admission(admit, bytes)?;
    let mut pass = crate::import::Pass::default();
    let mut elements = Vec::with_capacity(rows.len());
    for shukuzo_core::merkle::Row { entry, value } in rows {
        pass.row(admit, entry.bytes().len() + 1 + value.bytes.len())?;
        elements.push(shukuzo_core::merkle::Element::try_new(entry, value)?);
    }
    Ok(MerkleValues::try_from_elements(elements)?)
}

#[cfg(test)]
pub(crate) mod tests;
