//! The hard forks declared in the chain input.

use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};

use crate::chain::AuthoritySetHardFork;

/// The hard forks the chain declares and their identity.
#[derive(Debug)]
pub struct Extension {
    hash: H256,
    hard_forks: Vec<AuthoritySetHardFork>,
}

impl Extension {
    /// The extension declaring these hard forks.
    pub fn new(hard_forks: Vec<AuthoritySetHardFork>) -> Self {
        Self { hash: BlakeTwo256::hash_of(&hard_forks), hard_forks }
    }

    pub(crate) fn inputs(&self, at: u32) -> &[AuthoritySetHardFork] {
        let declared = self.hard_forks.partition_point(|fork| fork.block.1 <= at);
        self.hard_forks.get(..declared).expect("a prefix's length is within it")
    }

    /// The hash identifying the hard forks.
    pub fn hash(&self) -> H256 {
        self.hash
    }

    /// The declared authority set hard forks, including the trusted checkpoint, by block number.
    pub fn hard_forks(&self) -> &[AuthoritySetHardFork] {
        &self.hard_forks
    }
}
