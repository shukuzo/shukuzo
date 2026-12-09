use crate::chain::extension::Extension;
use crate::schema::Pallet;
use crate::{StoreError, runtime};
use frame_decode::storage::StorageInfo;
use parity_scale_codec::{DecodeAll as _, Encode as _};
use scale_info::PortableRegistry;
use std::sync::Arc;

use core::num::NonZeroU32;
use shukuzo_core::merkle::Entry;
use sp_storage::well_known_keys::{CODE, DEFAULT_CHILD_STORAGE_KEY_PREFIX, HEAP_PAGES};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

/// The pruning a store keeps, created once with the store.
///
/// It is two counts of the last finalized blocks, decided apart: `states` keeps every storage
/// entry's history of that many, and `blocks` keeps the body of that many. `None` keeps every
/// finalized block's.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Pruning {
    /// How many of the last finalized blocks keep their state; `None` keeps every state.
    pub states: Option<NonZeroU32>,
    /// How many of the last finalized blocks keep their body; `None` keeps every body.
    pub blocks: Option<NonZeroU32>,
}

/// What a command asks of one of a store's two counts.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Count {
    /// The command leaves the count out: an existing store keeps its own, and a new store keeps
    /// every block.
    #[default]
    Stored,
    /// Every finalized block.
    All,
    /// The last blocks of this number.
    Last(NonZeroU32),
}

impl Count {
    /// The request of the count a pruning holds: its blocks, or all where none.
    pub fn stated(count: Option<NonZeroU32>) -> Self {
        match count {
            Some(blocks) => Self::Last(blocks),
            None => Self::All,
        }
    }

    /// The count this request makes of a store recording `stored`.
    fn over(self, stored: Option<NonZeroU32>) -> Option<NonZeroU32> {
        match self {
            Self::Stored => stored,
            Self::All => None,
            Self::Last(blocks) => Some(blocks),
        }
    }
}

/// What a command asks a store to keep: each of its two counts, stated or left out.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Request {
    /// The request of the count of states.
    pub states: Count,
    /// The request of the count of bodies.
    pub blocks: Count,
}

/// The request that states both counts of `pruning`.
impl From<&Pruning> for Request {
    fn from(pruning: &Pruning) -> Self {
        Self { states: Count::stated(pruning.states), blocks: Count::stated(pruning.blocks) }
    }
}

impl Request {
    /// The pruning this request makes of a store recording `stored`.
    pub fn over(self, stored: &Pruning) -> Pruning {
        Pruning { states: self.states.over(stored.states), blocks: self.blocks.over(stored.blocks) }
    }

    /// The pruning this request makes of a store recording `stored`, refused where it would
    /// change a store that keeps every state into one that keeps a window, or the reverse.
    pub(crate) fn admit(self, stored: &Pruning) -> Result<Pruning, StoreError> {
        let requested = self.over(stored);
        if requested.states.is_some() != stored.states.is_some() {
            return Err(StoreError::PruningMismatch { stored: stored.states });
        }
        Ok(requested)
    }
}

/// The first byte of the record a store persists. It is neither first byte of the one-window
/// record a store of an earlier development layout holds, so that record does not read as two
/// counts.
const RECORD: u8 = 2;

impl Pruning {
    /// The record a store persists: its tag, the count of states and the count of bodies.
    pub(crate) fn encode(&self) -> Vec<u8> {
        (RECORD, self.states, self.blocks).encode()
    }

    /// Reads a stored record; SCALE refuses a zero count as it decodes. The record of an earlier
    /// development layout, one window with a selection of items, is refused: no read of this
    /// release can tell an item it did not keep from an empty one.
    pub(crate) fn decode(mut stored: &[u8]) -> Result<Self, StoreError> {
        match <(u8, Option<NonZeroU32>, Option<NonZeroU32>)>::decode_all(&mut stored) {
            Ok((RECORD, states, blocks)) => Ok(Self { states, blocks }),
            Ok(_) | Err(_) => Err(StoreError::UnsupportedPruning),
        }
    }

    /// The first of the blocks through the finalized `head` whose body the declaration keeps.
    pub(crate) fn first_body(&self, head: &crate::store::FinalHead) -> u32 {
        match self.blocks {
            Some(count) => head.number().saturating_sub(count.get() - 1),
            None => 0,
        }
    }
}

/// The pruning as the flags that state it are spelled: `--state-pruning` and `--blocks-pruning`,
/// each with its count, or `all`, which keeps every block.
impl fmt::Display for Pruning {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.states {
            Some(states) => write!(f, "--state-pruning {states}")?,
            None => f.write_str("--state-pruning archive-canonical")?,
        }
        match self.blocks {
            Some(blocks) => write!(f, " --blocks-pruning {blocks}"),
            None => f.write_str(" --blocks-pruning archive-canonical"),
        }
    }
}

/// The index candidates `metadata` declares: each index's source entries and key positions. The
/// event entry metadata selects is a source of every index with no key position, because its
/// values, not its keys, hold occurrences.
pub(crate) fn candidates(
    runtimes: &runtime::Cache,
    metadata: &runtime::Metadata,
    extension: &Extension,
    selected: Option<&BTreeSet<Entry>>,
    charge: &mut shukuzo_core::memory::Charge,
) -> Result<BTreeMap<Entry, BTreeMap<Entry, Vec<usize>>>, StoreError> {
    let Some(facts) = runtimes.facts(&metadata.identity(), || Ok(Some(metadata.clone())))? else {
        return Err(StoreError::UnsupportedMetadata);
    };
    let mut indices = indices(facts.registry(), facts.pallets()?, extension, selected, charge)?;
    if let Some(events) = metadata.events()
        && !indices.is_empty()
    {
        for sources in indices.values_mut() {
            if !sources.contains_key(events) {
                charge.grow(with_entry(
                    crate::availability::tree_bytes::<(Entry, Vec<usize>)>(1)?,
                    events,
                )?)?;
                let _ = sources.insert(events.clone(), Vec::new());
            }
        }
    }
    Ok(indices)
}

/// `node` bytes of tree and the bytes of `entry`.
fn with_entry(node: usize, entry: &Entry) -> Result<usize, StoreError> {
    let Some(bytes) = node.checked_add(crate::availability::entry_bytes(entry)?) else {
        return Err(StoreError::SizeOverflow);
    };
    Ok(bytes)
}

/// Adds what every kept item depends on: the SDK `RuntimeCode` pair, `:code` and
/// `:heappages`, which code history derives from, and the child roots of kept child tries.
pub(crate) fn dependencies(entries: &mut BTreeSet<Entry>) {
    let _ = entries.insert(Entry::Main(Entry::of(CODE).into_owned()));
    let _ = entries.insert(Entry::Main(Entry::of(HEAP_PAGES).into_owned()));
    if entries.iter().any(|entry| matches!(entry, Entry::Child(_))) {
        let _ =
            entries.insert(Entry::Main(Entry::of(DEFAULT_CHILD_STORAGE_KEY_PREFIX).into_owned()));
    }
}

#[cfg(test)]
pub(crate) mod tests;

/// The index candidates that `pallets` declare over `types`, under the chain's index aliases.
pub(crate) fn indices(
    types: &PortableRegistry,
    pallets: &[Arc<Pallet>],
    extension: &Extension,
    selected: Option<&BTreeSet<Entry>>,
    output: &mut shukuzo_core::memory::Charge,
) -> Result<BTreeMap<Entry, BTreeMap<Entry, Vec<usize>>>, StoreError> {
    let mut charge = crate::import::charge(output.budget(), 0)?;
    let mut indices: BTreeMap<Entry, BTreeMap<Entry, Vec<usize>>> = BTreeMap::new();
    let scope = Scope { types, extension, selected };
    for pallet in pallets {
        for (_, entry, info) in pallet.entries() {
            add_entry(&scope, &mut charge, &mut indices, entry, info)?;
        }
    }
    let mut released: usize = 0;
    for (index, sources) in indices.extract_if(.., |_, sources| sources.len() < 2) {
        let discarded = discarded_bytes(&index, sources)?;
        drop(index);
        let Some(total) = released.checked_add(discarded) else {
            return Err(StoreError::SizeOverflow);
        };
        released = total;
    }
    if indices.is_empty() {
        indices = BTreeMap::new();
    }
    charge.shrink(released);
    for sources in indices.values_mut() {
        charge.grow(crate::availability::tree_bytes::<(Entry, Vec<usize>)>(1)?)?;
        let _ = sources.insert(Entry::Extrinsics, Vec::new());
    }
    output.absorb(charge);
    Ok(indices)
}

/// The bytes the charge held for the index `index` with its `sources`.
fn discarded_bytes(
    index: &Entry,
    sources: BTreeMap<Entry, Vec<usize>>,
) -> Result<usize, StoreError> {
    let node = crate::availability::tree_bytes::<(Entry, Vec<usize>)>(1)?;
    let mut bytes = with_entry(
        crate::availability::tree_bytes::<(Entry, BTreeMap<Entry, Vec<usize>>)>(1)?,
        index,
    )?;
    for (entry, positions) in sources {
        let Some(held) = positions.capacity().checked_mul(size_of::<usize>()) else {
            return Err(StoreError::SizeOverflow);
        };
        let named = crate::availability::entry_bytes(&entry)?;
        let Some(total) = bytes
            .checked_add(node)
            .and_then(|bytes| bytes.checked_add(named))
            .and_then(|bytes| bytes.checked_add(held))
        else {
            return Err(StoreError::SizeOverflow);
        };
        bytes = total;
    }
    Ok(bytes)
}

/// What index candidates are found under.
#[derive(Clone, Copy)]
struct Scope<'scope> {
    /// The registry the key types resolve in.
    types: &'scope PortableRegistry,
    /// The chain's index aliases.
    extension: &'scope Extension,
    /// The indices kept, or none to keep every one.
    selected: Option<&'scope BTreeSet<Entry>>,
}

/// Records in `indices` each key position of `entry`, declared as `info`, that an index can be
/// built from.
fn add_entry(
    scope: &Scope<'_>,
    charge: &mut shukuzo_core::memory::Charge,
    indices: &mut BTreeMap<Entry, BTreeMap<Entry, Vec<usize>>>,
    entry: &Entry,
    info: &StorageInfo<'static, u32>,
) -> Result<(), StoreError> {
    let Scope { types, extension, selected } = *scope;
    for (position, key) in
        info.keys.iter().enumerate().filter(|(_, key)| key.hasher.ends_with_key())
    {
        let Some(ty) = types.resolve(key.key_id) else {
            return Err(StoreError::UnknownType { id: key.key_id });
        };
        if ty.path.segments.is_empty() || ty.path.segments.iter().any(String::is_empty) {
            continue;
        }
        let path = extension.index_path(&ty.path);
        if selected.is_some_and(|selected| {
            !selected.iter().any(|kept| matches!(kept, Entry::Index(wanted) if wanted == path))
        }) {
            continue;
        }
        let Some(mut path_bytes) = path.segments.len().checked_mul(size_of::<String>()) else {
            return Err(StoreError::SizeOverflow);
        };
        for segment in &path.segments {
            let Some(total) = path_bytes.checked_add(segment.len()) else {
                return Err(StoreError::SizeOverflow);
            };
            path_bytes = total;
        }
        let path_charge = crate::import::charge(charge.budget(), path_bytes)?;
        let index = Entry::Index(path.clone());
        if !indices.contains_key(&index) {
            let Some(bytes) =
                crate::availability::tree_bytes::<(Entry, BTreeMap<Entry, Vec<usize>>)>(1)?
                    .checked_add(path_bytes)
            else {
                return Err(StoreError::SizeOverflow);
            };
            charge.grow(bytes)?;
        }
        let sources = indices.entry(index).or_insert(BTreeMap::new());
        drop(path_charge);
        if !sources.contains_key(entry) {
            charge.grow(with_entry(
                crate::availability::tree_bytes::<(Entry, Vec<usize>)>(1)?,
                entry,
            )?)?;
            let _ = sources.insert(entry.clone(), Vec::new());
        }
        // reason: the vacant branch inserts this source before lookup.
        let positions = sources.get_mut(entry).expect("the source was inserted");
        charge.reserve(positions, 1)?;
        positions.push(position);
    }
    Ok(())
}
