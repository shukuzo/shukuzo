//! The pruning a store keeps: which storage entries and how many finalized blocks.

use core::num::NonZeroU32;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use frame_decode::storage::StorageInfo;
use parity_scale_codec::{DecodeAll as _, Encode as _};
use scale_info::PortableRegistry;
use shukuzo_core::merkle::Entry;

use crate::StoreError;
use crate::schema::Pallet;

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

impl Pruning {
    /// Reads a stored record; SCALE refuses a zero count and any trailing bytes as it decodes.
    pub(crate) fn decode(mut stored: &[u8]) -> Result<Self, StoreError> {
        match <(Option<NonZeroU32>, Option<NonZeroU32>)>::decode_all(&mut stored) {
            Ok((states, blocks)) => Ok(Self { states, blocks }),
            Err(_) => Err(StoreError::MalformedRecord),
        }
    }

    /// The record a store persists: the count of states and the count of bodies.
    pub(crate) fn encode(&self) -> Vec<u8> {
        (self.states, self.blocks).encode()
    }
}

/// The pruning as the flags that state it are spelled: `--state-pruning` and `--blocks-pruning`,
/// each with its count, or `archive-canonical`, which keeps every block.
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

pub(crate) fn runtime_code() -> [Entry; 2] {
    [sp_storage::well_known_keys::CODE, sp_storage::well_known_keys::HEAP_PAGES]
        .map(|key| Entry::Main(Entry::of(key).into_owned()))
}

/// Adds what every kept item depends on: the SDK `RuntimeCode` pair, `:code` and
/// `:heappages`, which code history derives from, and the child roots of kept child tries.
pub(crate) fn dependencies(entries: &mut BTreeSet<Entry>) {
    entries.extend(runtime_code());
    if entries.iter().any(|entry| matches!(entry, Entry::Child(_))) {
        let _ = entries.insert(Entry::Main(
            Entry::of(sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX).into_owned(),
        ));
    }
}

#[cfg(test)]
pub(crate) mod tests;

/// The index candidates that `pallets` declare over `types`.
pub(crate) fn indices(
    types: &PortableRegistry,
    pallets: &[Pallet],
) -> Result<BTreeMap<Entry, BTreeMap<Entry, Vec<usize>>>, StoreError> {
    let mut indices: BTreeMap<Entry, BTreeMap<Entry, Vec<usize>>> = BTreeMap::new();
    for pallet in pallets {
        for (_, entry, info) in pallet.entries() {
            let info = info.map_err(|error| StoreError::from(error.clone()))?;
            add_entry(types, &mut indices, entry, info)?;
        }
    }
    indices.retain(|_, sources| sources.len() >= 2);
    for sources in indices.values_mut() {
        let _ = sources.insert(Entry::Extrinsics, Vec::new());
    }
    Ok(indices)
}

/// Records in `indices` each key position of `entry`, declared as `info`, that an index can be
/// built from.
fn add_entry(
    types: &PortableRegistry,
    indices: &mut BTreeMap<Entry, BTreeMap<Entry, Vec<usize>>>,
    entry: &Entry,
    info: &StorageInfo<'static, u32>,
) -> Result<(), StoreError> {
    for (position, key) in
        info.keys.iter().enumerate().filter(|(_, key)| key.hasher.ends_with_key())
    {
        let Some(ty) = types.resolve(key.key_id) else {
            return Err(StoreError::UnknownType { id: key.key_id });
        };
        if ty.path.segments.is_empty() || ty.path.segments.iter().any(String::is_empty) {
            continue;
        }
        let sources = indices.entry(Entry::Index(ty.path.clone())).or_insert(BTreeMap::new());
        sources.entry(entry.clone()).or_insert(Vec::new()).push(position);
    }
    Ok(())
}
