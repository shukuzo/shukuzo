use crate::chain::AuthoritySetHardFork;
use parity_scale_codec::{Decode, Encode};
use scale_info::TypeDefPrimitive;
use shukuzo_core::merkle::{Entry, Key};
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};

/// Length in bytes of the timestamp storage key.
const TIMESTAMP_KEY_BYTES: usize = 32;

/// The chain inputs the store keeps and binds into identities, in encoding order.
#[derive(Decode, Encode)]
pub(crate) struct Inputs<Forks, Primitive> {
    pub hard_forks: Forks,
    pub timestamp: Option<Binding<Primitive>>,
}

/// The timestamp binding: a main-trie prefix entry and its primitive type.
#[derive(Decode, Encode)]
pub(crate) struct Binding<Primitive> {
    pub entry: Entry,
    pub primitive: Primitive,
}

/// The chain input's Shukuzo extension: hard forks and timestamp binding, with the hash
/// identifying them.
#[derive(Debug)]
pub struct Extension {
    hash: H256,
    hard_forks: Vec<AuthoritySetHardFork>,
    timestamp: Option<([u8; TIMESTAMP_KEY_BYTES], TypeDefPrimitive)>,
}

impl Extension {
    /// The extension declaring `hard_forks` and the `timestamp` binding.
    pub fn new(
        hard_forks: Vec<AuthoritySetHardFork>,
        timestamp: Option<([u8; TIMESTAMP_KEY_BYTES], TypeDefPrimitive)>,
    ) -> Self {
        let hash = BlakeTwo256::hash_of(&(&hard_forks, binding(timestamp.as_ref())));
        Self { hash, hard_forks, timestamp }
    }

    pub(crate) fn inputs(&self, at: u32) -> Inputs<&[AuthoritySetHardFork], &TypeDefPrimitive> {
        let declared = self.hard_forks.iter().take_while(|fork| fork.block.1 <= at).count();
        Inputs {
            hard_forks: self.hard_forks.get(..declared).expect("a prefix's length is within it"),
            timestamp: binding(self.timestamp.as_ref()),
        }
    }

    /// The hash identifying the hard forks and timestamp binding together.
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
}

/// The timestamp binding as the extension identity encodes it: a main-trie prefix entry.
fn binding(
    timestamp: Option<&([u8; TIMESTAMP_KEY_BYTES], TypeDefPrimitive)>,
) -> Option<Binding<&TypeDefPrimitive>> {
    timestamp.map(|(key, primitive)| Binding { entry: Entry::Main(Key::Prefix(*key)), primitive })
}
