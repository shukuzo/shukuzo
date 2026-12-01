//! The held blocks at the store's bound: import refused the next block, and only the proof of a
//! descendant, which finalizes the held blocks by ancestry, lets import go on.
use sp_core::H256;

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

/// The store's held blocks at its bound, set by the import it refuses and ended by the finality
/// commit that passes their head; in memory only, so after a restart the first refused block
/// sets it again.
#[derive(Debug, Default)]
pub struct Holding(tokio::sync::watch::Sender<Option<Unproven>>);

impl Holding {
    /// The held blocks at the store's bound, none while import admits blocks.
    pub fn watch(&self) -> tokio::sync::watch::Receiver<Option<Unproven>> {
        self.0.subscribe()
    }

    /// Records that import refused a block at `limit` above the head `finalized`, with `best` the
    /// best held block; a refusal above the same head keeps what it already awaits.
    pub(crate) fn refused(&self, finalized: &(H256, u32), best: u32, limit: Limit) {
        let _ = self.0.send_if_modified(|held| {
            if held.is_some_and(|held| held.finalized == *finalized) {
                return false;
            }
            *held =
                Some(Unproven { finalized: *finalized, best, limit, awaiting: Awaiting::Proof });
            true
        });
    }

    /// Records that the newest proof a peer gave lies past a forced change at `block`.
    pub fn undeclared(&self, block: u32) {
        let _ = self.0.send_if_modified(|held| match held {
            Some(held) if held.awaiting == Awaiting::Proof => {
                held.awaiting = Awaiting::Declaration { block };
                true
            }
            Some(_) | None => false,
        });
    }

    /// Ends the hold once a commit finalizes a block above its finalized head.
    pub(crate) fn passed(&self, finalized: u32) {
        let _ = self.0.send_if_modified(|held| {
            if held.is_some_and(|held| held.finalized.1 < finalized) {
                *held = None;
                return true;
            }
            false
        });
    }
}
