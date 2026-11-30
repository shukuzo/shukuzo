use crate::StoreError;
use crate::chain::AuthoritySetHardFork;
use parity_scale_codec::{Decode, Encode};
use scale_info::form::PortableForm;
use scale_info::{Path, TypeDefPrimitive};
use shukuzo_core::merkle::{Entry, Key};
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};

use std::collections::BTreeSet;

/// Length in bytes of the timestamp storage key.
const TIMESTAMP_KEY_BYTES: usize = 32;

/// The chain inputs the store keeps and binds into identities, in encoding order.
#[derive(Decode, Encode)]
pub(crate) struct Inputs<Forks, Primitive, Aliases> {
    pub hard_forks: Forks,
    pub timestamp: Option<Binding<Primitive>>,
    pub index_aliases: Aliases,
}

/// The timestamp binding: a main-trie prefix entry and its primitive type.
#[derive(Decode, Encode)]
pub(crate) struct Binding<Primitive> {
    pub entry: Entry,
    pub primitive: Primitive,
}

/// The chain input's validated Shukuzo extension: hard forks, timestamp binding and index alias
/// groups, with the hash identifying them.
#[derive(Debug)]
pub struct Extension {
    hash: H256,
    hard_forks: Vec<AuthoritySetHardFork>,
    timestamp: Option<([u8; TIMESTAMP_KEY_BYTES], TypeDefPrimitive)>,
    index_aliases: Vec<BTreeSet<Path<PortableForm>>>,
}

impl Extension {
    /// Validates the declared fields, merging overlapping alias groups; each group names two or
    /// more complete type paths.
    pub fn new(
        hard_forks: Vec<AuthoritySetHardFork>,
        timestamp: Option<([u8; TIMESTAMP_KEY_BYTES], TypeDefPrimitive)>,
        index_aliases: Vec<BTreeSet<Path<PortableForm>>>,
    ) -> Result<Self, StoreError> {
        let mut groups: Vec<BTreeSet<Path<PortableForm>>> = Vec::new();
        for mut aliases in index_aliases {
            if aliases.len() < 2
                || aliases.iter().any(|path| {
                    path.segments.is_empty() || path.segments.iter().any(String::is_empty)
                })
            {
                return Err(StoreError::InvalidAliases);
            }
            let (overlapping, disjoint): (Vec<_>, Vec<_>) =
                groups.into_iter().partition(|group| !group.is_disjoint(&aliases));
            groups = disjoint;
            aliases.extend(overlapping.into_iter().flatten());
            groups.push(aliases);
        }
        groups.sort_unstable();
        let hash = BlakeTwo256::hash_of(&(&hard_forks, binding(timestamp.as_ref()), &groups));
        Ok(Self { hash, hard_forks, timestamp, index_aliases: groups })
    }

    pub(crate) fn inputs(
        &self,
        at: u32,
    ) -> Inputs<&[AuthoritySetHardFork], &TypeDefPrimitive, &[BTreeSet<Path<PortableForm>>]> {
        let declared = self.hard_forks.iter().take_while(|fork| fork.block.1 <= at).count();
        Inputs {
            hard_forks: self.hard_forks.get(..declared).expect("a prefix's length is within it"),
            timestamp: binding(self.timestamp.as_ref()),
            index_aliases: &self.index_aliases,
        }
    }

    /// The hash identifying the hard forks, timestamp binding and alias groups together.
    pub fn hash(&self) -> H256 {
        self.hash
    }

    /// The declared authority set hard forks, including the trusted checkpoint, by block number.
    pub fn hard_forks(&self) -> &[AuthoritySetHardFork] {
        &self.hard_forks
    }

    /// The timestamp storage key and its primitive type, where declared.
    pub fn timestamp(&self) -> Option<&([u8; TIMESTAMP_KEY_BYTES], TypeDefPrimitive)> {
        self.timestamp.as_ref()
    }

    /// The merged index alias groups, sorted.
    #[cfg(any(test, feature = "testing"))]
    pub fn index_aliases(&self) -> &[BTreeSet<Path<PortableForm>>] {
        &self.index_aliases
    }

    pub(crate) fn index_group(
        &self,
        path: &Path<PortableForm>,
    ) -> Option<&BTreeSet<Path<PortableForm>>> {
        self.index_aliases.iter().find(|aliases| aliases.contains(path))
    }

    /// The first path of `path`'s alias group, or `path` itself when no group lists it.
    pub fn index_path<'call>(
        &'call self,
        path: &'call Path<PortableForm>,
    ) -> &'call Path<PortableForm> {
        self.index_group(path).and_then(BTreeSet::first).unwrap_or(path)
    }

    /// `entry` with an index type path named by its alias group, the one identity every declared
    /// or requested index has.
    pub fn index_entry(&self, entry: Entry) -> Entry {
        match entry {
            Entry::Index(path) => Entry::Index(self.index_path(&path).clone()),
            unchanged @ (Entry::Main(_) | Entry::Child(_) | Entry::Extrinsics) => unchanged,
        }
    }
}

/// The timestamp binding as the extension identity encodes it: a main-trie prefix entry.
fn binding(
    timestamp: Option<&([u8; TIMESTAMP_KEY_BYTES], TypeDefPrimitive)>,
) -> Option<Binding<&TypeDefPrimitive>> {
    timestamp.map(|(key, primitive)| Binding { entry: Entry::Main(Key::Prefix(*key)), primitive })
}
