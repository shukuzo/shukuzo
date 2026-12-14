//! The store's hold on import: code this binary cannot prepare, which nothing in this process
//! lets go on, or a block branching below the committed head, until a block imports.
use core::fmt;

use crate::store::Unsupported;

/// A block refused at import because its parent is a committed block below the committed head:
/// a chain this node can no longer follow, as `sc-client-db` refuses a block below its
/// canonical front.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BelowCommitted {
    /// The refused block.
    pub block: u32,
    /// Its parent, a committed block.
    pub branch: u32,
    /// The committed head.
    pub committed: u32,
}

impl fmt::Display for BelowCommitted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "#{} branches at #{} below committed #{}; if the network finalized that chain, sync into a new base path",
            crate::store::unsupported::grouped(self.block),
            crate::store::unsupported::grouped(self.branch),
            crate::store::unsupported::grouped(self.committed)
        )
    }
}

/// Why import refused the last block it was given.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ImportHold {
    /// Code this binary cannot prepare, for the rest of the process.
    Code(Unsupported),
    /// A block branching below the committed head, until a block imports.
    Branch(BelowCommitted),
}

impl fmt::Display for ImportHold {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Code(unsupported) => fmt::Display::fmt(unsupported, f),
            Self::Branch(branch) => fmt::Display::fmt(branch, f),
        }
    }
}

/// The store's hold, set by the import it refuses. A hold for code never ends; a branch's ends
/// once a block imports. In memory only, so after a restart the first refused block sets it
/// again.
#[derive(Debug, Default)]
pub struct Holding(tokio::sync::watch::Sender<Option<ImportHold>>);

impl Holding {
    /// The store's hold, none while import admits blocks.
    pub fn watch(&self) -> tokio::sync::watch::Receiver<Option<ImportHold>> {
        self.0.subscribe()
    }

    /// Records that import refused a block for code this binary cannot prepare; the first such
    /// refusal stays.
    pub(crate) fn unsupported(&self, unsupported: Unsupported) {
        let _ = self.0.send_if_modified(|held| match held {
            Some(ImportHold::Code(_)) => false,
            Some(ImportHold::Branch(_)) | None => {
                *held = Some(ImportHold::Code(unsupported));
                true
            }
        });
    }

    /// Records that import refused `branch`; a hold for code stays.
    pub(crate) fn branched(&self, branch: BelowCommitted) {
        let _ = self.0.send_if_modified(|held| match held {
            Some(ImportHold::Code(_)) => false,
            Some(ImportHold::Branch(refused)) if *refused == branch => false,
            Some(ImportHold::Branch(_)) | None => {
                *held = Some(ImportHold::Branch(branch));
                true
            }
        });
    }

    /// Ends a branch's hold once a block imports.
    pub(crate) fn imported(&self) {
        let _ = self.0.send_if_modified(|held| match held {
            Some(ImportHold::Branch(_)) => {
                *held = None;
                true
            }
            Some(ImportHold::Code(_)) | None => false,
        });
    }
}
