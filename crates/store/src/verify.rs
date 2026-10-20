use crate::finality::Finalized;
use crate::{StoreError, file, finality, import};
use core::ops::RangeInclusive;
use shukuzo_core::block::Header;
use shukuzo_core::merkle::{MerkleValues, StorageBytes};
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_storage::{ChildInfo, StateVersion};
use sp_trie::TrieConfiguration as _;
use std::collections::BTreeMap;
use std::sync::Arc;

/// Values obtained from an SDK proof at one finalized state; absence is a proved value.
///
#[derive(Debug)]
pub struct Read {
    finalized: Finalized,
    child: Option<ChildInfo>,
    values: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    _charge: shukuzo_core::memory::Charge,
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
#[derive(Debug)]
pub struct Proven {
    blocks: Vec<(MerkleValues, Finalized)>,
    code: Vec<(u32, Option<H256>)>,
    charge: shukuzo_core::memory::Charge,
}

impl Proven {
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

    /// The authenticated inventories and finalized headers, in order.
    pub fn blocks(&self) -> &[(MerkleValues, Finalized)] {
        &self.blocks
    }

    /// The first authenticated block and its canonical inventory.
    pub fn first(&self) -> &(MerkleValues, Finalized) {
        self.blocks.first().expect("roots refuses an empty range")
    }

    /// The authenticated inventories and headers of `range`, in order.
    pub fn covering(
        &self,
        range: RangeInclusive<u32>,
    ) -> Result<&[(MerkleValues, Finalized)], StoreError> {
        let first = self.first().1.header().number;
        if let (Some(from), Some(to)) =
            (range.start().checked_sub(first), range.end().checked_sub(first))
            && let (Ok(from), Ok(to)) = (usize::try_from(from), usize::try_from(to))
            && let Some(found) = self.blocks.get(from..=to)
        {
            return Ok(found);
        }
        Err(StoreError::MissingAncestry)
    }

    /// Owns a complete point inventory and its allocation charge.
    pub fn merkle(
        &self,
        number: u32,
    ) -> Result<(MerkleValues, shukuzo_core::memory::Charge), StoreError> {
        let [(values, _)] = self.covering(number..=number)? else {
            unreachable!("a single number covers one block")
        };
        let charge = import::charge(self.budget(), retained(values.elements())?)?;
        Ok((values.clone(), charge))
    }
}

/// Reads values out of a verified state proof.
pub mod read;

/// Checks `encoded`, a body as the network encodes it, against `finalized`'s extrinsics root in
/// `version`'s layout, over slices of `encoded`.
pub(crate) fn body(
    encoded: &[u8],
    finalized: &Finalized,
    version: StateVersion,
) -> Result<(), StoreError> {
    let extrinsics: Result<Vec<_>, _> =
        crate::block::extrinsics(encoded, || StoreError::MalformedBody)?
            .map(|extrinsic| extrinsic.map(|(slice, _)| slice))
            .collect();
    let extrinsics = extrinsics?;
    let actual = match version {
        StateVersion::V0 => sp_trie::LayoutV0::<BlakeTwo256>::ordered_trie_root(extrinsics),
        StateVersion::V1 => sp_trie::LayoutV1::<BlakeTwo256>::ordered_trie_root(extrinsics),
    };
    let header = finalized.header();
    if actual != header.extrinsics_root {
        return Err(StoreError::ExtrinsicsRootMismatch { block: header.number, found: actual });
    }
    Ok(())
}

/// Authenticates `rows` ending at `finalized` through their parent links, then their roots.
#[cfg(any(test, feature = "testing"))]
pub fn merkle_values(
    rows: Vec<(Header, MerkleValues)>,
    finalized: &Finalized,
    mut charge: shukuzo_core::memory::Charge,
) -> Result<Proven, StoreError> {
    let Some(bytes) = rows.len().checked_mul(size_of::<(MerkleValues, Finalized)>()) else {
        return Err(StoreError::CountOverflow);
    };
    charge.grow(bytes)?;
    charged_roots(linked(rows, finalized)?, charge)
}

/// `rows` ending at `finalized`, each header authenticated as its child's parent.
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

/// [`roots`] under the rows' `charge`: the largest root workspace and code identities, at most
/// one per block, are charged before the fold; the identities stay charged after it.
pub(crate) fn charged_roots(
    blocks: Vec<(MerkleValues, Finalized)>,
    mut charge: shukuzo_core::memory::Charge,
) -> Result<Proven, StoreError> {
    let mut workspace_peak: usize = 0;
    for (merkle, _) in &blocks {
        workspace_peak = workspace_peak.max(workspace(merkle)?);
    }
    let Some(code) = blocks.len().checked_mul(size_of::<(u32, Option<H256>)>()) else {
        return Err(StoreError::CountOverflow);
    };
    let Some(peak) = workspace_peak.checked_add(code) else {
        return Err(StoreError::CountOverflow);
    };
    charge.grow(peak)?;
    let mut proven = roots(blocks)?;
    charge.shrink(peak - code);
    proven.charge = charge;
    Ok(proven)
}

/// Mints `Proven` from consecutive finalized blocks whose merkle values fold to their state roots.
pub(crate) fn roots(blocks: Vec<(MerkleValues, Finalized)>) -> Result<Proven, StoreError> {
    if blocks.is_empty() {
        return Err(StoreError::ProofRangeMismatch);
    }
    for (merkle, finalized) in &blocks {
        let actual = merkle.root();
        let expected = finalized.header().state_root;
        if actual != expected {
            return Err(StoreError::StateRootMismatch {
                block: finalized.header().number,
                found: actual,
            });
        }
    }
    let mut code = Vec::with_capacity(blocks.len());
    let mut previous = None;
    for (merkle, header) in &blocks {
        let value = merkle
            .position(sp_storage::well_known_keys::CODE)
            .map(|at| merkle.elements().get(at).expect("position indexes the elements").value());
        if code.is_empty() || previous != value {
            let hash = crate::code::history::authenticated_value(value.as_ref());
            if code.last().is_none_or(|(_, before)| *before != hash) {
                code.push((header.header().number, hash));
            }
        }
        previous = value;
    }
    Ok(Proven { blocks, code, charge: shukuzo_core::memory::Charge::default() })
}

/// Admits `trie_visit`'s depth stack and its encoded/substituted node buffers before folding.
pub(crate) fn root(
    values: &MerkleValues,
    charge: &mut shukuzo_core::memory::Charge,
) -> Result<H256, StoreError> {
    let workspace = workspace(values)?;
    charge.grow(workspace)?;
    let root = values.root();
    charge.shrink(workspace);
    Ok(root)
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
        let node = 5_usize
            .checked_add(keys.checked_mul(2)?.div_ceil(255))?
            .checked_add(keys)?
            .checked_add(5)?
            .checked_add(BRANCH_CHILDREN * (1 + 32))?
            .checked_add(value)?;
        stack
            .checked_add(node.checked_mul(5)?)?
            .checked_add(3 * BRANCH_CHILDREN * size_of::<Option<trie_db::ChildReference<H256>>>())?
            .checked_add(keys.checked_mul(3)?)
    })();
    let Some(workspace) = workspace else { return Err(StoreError::SizeOverflow) };
    Ok(workspace)
}

/// Native boundary rows grouped by block.
pub(crate) type Grouped = BTreeMap<u32, BTreeMap<Vec<u8>, Option<StorageBytes<Vec<u8>>>>>;

/// Native boundary rows selected before any payload allocation.
pub(crate) fn grouped(
    mut rows: file::raw::paged::rows::BlockRows<'_>,
    admit: &mut shukuzo_core::memory::Charge,
) -> Result<Grouped, StoreError> {
    let mut output = Grouped::new();
    let mut capacity = rows.block_scan_bytes()?;
    finality::admission(admit, capacity)?;
    while let Some(required) = rows.required()? {
        if required > capacity {
            finality::admission(admit, required - capacity)?;
            capacity = required;
        }
        let Some(page) = rows.read(required)? else { break };
        for row in page {
            let value = file::storage(row.payload())?;
            let value_bytes = match value {
                Some(StorageBytes { hashed: _, bytes }) => bytes.len(),
                None => 0,
            };
            finality::admission(
                admit,
                2 * (11 * size_of::<(Vec<u8>, Option<StorageBytes<Vec<u8>>>)>()
                    + 16 * size_of::<usize>())
                    + row.key().len()
                    + value_bytes,
            )?;
            if output
                .entry(row.block)
                .or_insert(BTreeMap::new())
                .insert(Vec::from(row.key()), value.map(StorageBytes::into_owned))
                .is_some()
            {
                return Err(StoreError::InvalidProof);
            }
        }
    }
    Ok(output)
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
    Ok(previous.apply(changes, |key, _| key.len() * 2)?)
}

/// Kept immutable arrays, shared payloads, native node plans and their owning charge.
pub(crate) fn retained(values: &[shukuzo_core::merkle::Element]) -> Result<usize, StoreError> {
    let Ok(bytes) = usize::try_from(retained_bytes(values)) else {
        return Err(StoreError::SizeOverflow);
    };
    Ok(bytes)
}

/// The full kept payload, before either an address-sized budget or a cache admits it.
#[expect(
    clippy::disallowed_types,
    reason = "the charge is the size of the merkle node's own once-initialized cells"
)]
pub(crate) fn retained_bytes(values: &[shukuzo_core::merkle::Element]) -> u128 {
    let arc = wide(2 * size_of::<usize>() + align_of::<usize>() - 1);
    let derived =
        wide(size_of::<(usize, std::sync::OnceLock<(bool, trie_db::ChildReference<H256>)>)>());
    wide(values.len()) * (wide(size_of::<shukuzo_core::merkle::Element>()) + derived)
        + 4 * arc
        + wide(size_of::<std::sync::OnceLock<H256>>())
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

#[expect(
    clippy::disallowed_types,
    reason = "the charge is the size of the merkle node's own once-initialized cells"
)]
fn merkle_structure(count: usize) -> Result<usize, StoreError> {
    let element = size_of::<shukuzo_core::merkle::Element>();
    let derived = size_of::<(usize, std::sync::OnceLock<(bool, trie_db::ChildReference<H256>)>)>();
    let Some(bytes) =
        count.checked_mul(2 * (element + derived) + size_of::<usize>()).and_then(|bytes| {
            bytes.checked_add(
                size_of::<[usize; STRUCTURE_WORDS]>()
                    + 4 * (align_of::<usize>() - 1)
                    + size_of::<std::sync::OnceLock<H256>>()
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
    Ok(MerkleValues::new(rows)?)
}

#[cfg(test)]
pub(crate) mod tests;
