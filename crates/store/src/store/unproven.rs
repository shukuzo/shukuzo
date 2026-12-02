//! The store's one hold on import: the held blocks at its bound, which only the proof of a
//! descendant lets go on by finalizing them by ancestry, or code this binary cannot prepare,
//! which nothing in this process lets go on.
use core::fmt;

use sp_core::H256;

use super::Unsupported;
use super::unsupported::grouped;

/// The bound the refused block would have passed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Limit {
    /// [`crate::UNFINALIZED_BLOCKS`] held blocks.
    Blocks,
    /// The index nodes held blocks bring to a finality write.
    IndexNodes,
}

/// What lets the held blocks be finalized.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Awaiting {
    /// The GRANDPA proof of a descendant, which a peer supplies.
    Proof,
    /// A forced GRANDPA authority change at `block`, between the held blocks and the newest
    /// proof a peer gave, which only a declared hard fork verifies.
    Declaration {
        /// The block whose header forces the change.
        block: u32,
    },
}

/// The held blocks from the import refused at the store's bound until a finality commit passes
/// their finalized head.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Unproven {
    /// The finalized head the held blocks extend.
    pub finalized: (H256, u32),
    /// The best held block's number when import was refused.
    pub best: u32,
    /// The bound the refused block would have passed.
    pub limit: Limit,
    /// What lets the held blocks be finalized.
    pub awaiting: Awaiting,
}

impl fmt::Display for Unproven {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.awaiting {
            Awaiting::Proof => write!(
                f,
                "holds #{} to #{} at its {} limit until a peer proves a later block final",
                grouped(self.finalized.1.saturating_add(1)),
                grouped(self.best),
                match self.limit {
                    Limit::Blocks => "block",
                    Limit::IndexNodes => "index-node",
                }
            ),
            Awaiting::Declaration { block } => write!(
                f,
                "#{} forces a GRANDPA authority change, which this Shukuzo lacks; a newer Shukuzo declares it",
                grouped(block)
            ),
        }
    }
}

/// Why import admits no block above the store's best, as the store refused one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ImportHold {
    /// The held blocks at the store's bound, until a finality commit passes their head.
    Limit(Unproven),
    /// Code this binary cannot prepare, for the rest of the process.
    Code(Unsupported),
}

impl fmt::Display for ImportHold {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Limit(held) => fmt::Display::fmt(held, f),
            Self::Code(unsupported) => fmt::Display::fmt(unsupported, f),
        }
    }
}

/// The store's hold, set by the import it refuses.
///
/// A hold at the bound ends with the finality commit that passes its head; a hold for code this
/// binary cannot prepare replaces it and never ends. In memory only, so after a restart the first
/// refused block sets it again.
#[derive(Debug, Default)]
pub struct Holding(tokio::sync::watch::Sender<Option<ImportHold>>);

impl Holding {
    /// The store's hold, none while import admits blocks.
    pub fn watch(&self) -> tokio::sync::watch::Receiver<Option<ImportHold>> {
        self.0.subscribe()
    }

    /// Records that import refused a block at `limit` above the head `finalized`, with `best` the
    /// best held block; a refusal above the same head keeps what it already awaits, and a hold
    /// for code stays.
    pub(crate) fn refused(&self, finalized: &(H256, u32), best: u32, limit: Limit) {
        let _ = self.0.send_if_modified(|held| match held {
            Some(ImportHold::Code(_)) => false,
            Some(ImportHold::Limit(held)) if held.finalized == *finalized => false,
            Some(ImportHold::Limit(_)) | None => {
                *held = Some(ImportHold::Limit(Unproven {
                    finalized: *finalized,
                    best,
                    limit,
                    awaiting: Awaiting::Proof,
                }));
                true
            }
        });
    }

    /// Records that import refused a block for code this binary cannot prepare; the first such
    /// refusal stays.
    pub(crate) fn unsupported(&self, unsupported: Unsupported) {
        let _ = self.0.send_if_modified(|held| match held {
            Some(ImportHold::Code(_)) => false,
            Some(ImportHold::Limit(_)) | None => {
                *held = Some(ImportHold::Code(unsupported));
                true
            }
        });
    }

    /// Records that the newest proof a peer gave lies past a forced change at `block`.
    pub fn undeclared(&self, block: u32) {
        let _ = self.0.send_if_modified(|held| match held {
            Some(ImportHold::Limit(held)) if held.awaiting == Awaiting::Proof => {
                held.awaiting = Awaiting::Declaration { block };
                true
            }
            Some(ImportHold::Limit(_) | ImportHold::Code(_)) | None => false,
        });
    }

    /// Ends a hold at the bound once a commit finalizes a block above its finalized head.
    pub(crate) fn passed(&self, finalized: u32) {
        let _ = self.0.send_if_modified(|held| match held {
            Some(ImportHold::Limit(unproven)) if unproven.finalized.1 < finalized => {
                *held = None;
                true
            }
            Some(ImportHold::Limit(_) | ImportHold::Code(_)) | None => false,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::{Awaiting, Limit, Unproven};
    use sp_core::H256;

    fn held(awaiting: Awaiting) -> Unproven {
        Unproven {
            finalized: (H256::zero(), 3_604_480),
            best: 3_605_504,
            limit: Limit::Blocks,
            awaiting,
        }
    }

    #[test]
    fn a_hold_awaiting_a_proof_names_its_blocks_and_limit() {
        assert_eq!(
            held(Awaiting::Proof).to_string(),
            "holds #3,604,481 to #3,605,504 at its block limit until a peer proves a later block final"
        );
    }

    #[test]
    fn a_hold_awaiting_a_declaration_names_the_forcing_block_and_a_newer_shukuzo() {
        assert_eq!(
            held(Awaiting::Declaration { block: 3_606_000 }).to_string(),
            "#3,606,000 forces a GRANDPA authority change, which this Shukuzo lacks; a newer Shukuzo declares it"
        );
    }
}
