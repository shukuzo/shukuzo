use core::num::NonZeroU32;

use sc_service::{BlocksPruning, PruningMode};
use shukuzo_store::pruning::{Count, Pruning, Request};

/// Whether the store a command opens exists yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Existence {
    /// The store is created by this command.
    New,
    /// The store is already on disk.
    Existing,
}

/// A stated pruning mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// `archive-canonical`: every finalized block from genesis.
    ArchiveCanonical,
    /// The SDK's `archive`, which also keeps displaced forks; the store keeps finalized history
    /// alone, so it keeps what `archive-canonical` keeps, and the start says so.
    Archive,
    /// The last `N` finalized blocks.
    Last(NonZeroU32),
}

impl Mode {
    /// The mode `text` names: `archive-canonical`, `archive` or a positive number of blocks.
    pub fn named(text: &str) -> Option<Self> {
        match text {
            "archive-canonical" => Some(Self::ArchiveCanonical),
            "archive" => Some(Self::Archive),
            number => number.parse().ok().map(Self::Last),
        }
    }

    /// The count the store keeps.
    fn count(self) -> Count {
        match self {
            Self::ArchiveCanonical | Self::Archive => Count::All,
            Self::Last(blocks) => Count::Last(blocks),
        }
    }
}

/// `--state-pruning` and `--blocks-pruning` as given.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Retention {
    pub states: Option<Mode>,
    pub blocks: Option<Mode>,
}

impl Retention {
    /// Whether either flag states the SDK's `archive`.
    pub fn archive(self) -> bool {
        self.states == Some(Mode::Archive) || self.blocks == Some(Mode::Archive)
    }
}

/// The pruning `retention` requests of a store, by its `existence`.
///
/// The store keeps states and bodies by two counts. `--state-pruning` states the first and
/// `--blocks-pruning` the second, each as `archive-canonical`, which keeps it for every finalized
/// block from genesis, or a positive `N`, keeping it for the last `N` blocks. Where a flag is
/// absent, an existing store keeps its own count, and a new store keeps the SDK's own window of
/// states, [`sdk_window`], and every body, as an SDK node started without the flags does.
/// History reaches genesis whatever the chain's first hard fork.
pub fn parse(retention: Retention, existence: Existence) -> Request {
    Request {
        states: count(retention.states, existence, Count::Last(sdk_window())),
        blocks: count(retention.blocks, existence, Count::All),
    }
}

/// The count `mode` states, or where it is absent, `new` for a new store and the stored one for
/// an existing store.
fn count(mode: Option<Mode>, existence: Existence, new: Count) -> Count {
    match (mode, existence) {
        (Some(mode), _) => mode.count(),
        (None, Existence::New) => new,
        (None, Existence::Existing) => Count::Stored,
    }
}

/// The window a new store keeps where `--state-pruning` is absent.
///
/// It is the SDK's own, `PruningMode::default()`, which sc-state-db constrains to its `DEFAULT_MAX_BLOCK_CONSTRAINT`
/// blocks (`state-db/src/lib.rs:65,273-283`), as an SDK node started without the flag keeps.
pub fn sdk_window() -> NonZeroU32 {
    match PruningMode::default() {
        PruningMode::Constrained(constraints) => constraints.max_blocks.and_then(NonZeroU32::new),
        PruningMode::ArchiveAll | PruningMode::ArchiveCanonical => None,
    }
    .expect("the SDK's default state pruning keeps a positive window")
}

/// The SDK's state and block pruning of a store keeping `pruning`.
///
/// They select the SDK's JSON-RPC set: a count of `N` blocks is the SDK's `N`, and every block
/// the SDK's archive of finalized blocks, `ArchiveCanonical` and `KeepFinalized`, as the store
/// keeps only finalized history.
pub fn sdk(pruning: &Pruning) -> (PruningMode, BlocksPruning) {
    let states = match pruning.states {
        Some(states) => PruningMode::blocks_pruning(states.get()),
        None => PruningMode::ArchiveCanonical,
    };
    let blocks = match pruning.blocks {
        Some(blocks) => BlocksPruning::Some(blocks.get()),
        None => BlocksPruning::KeepFinalized,
    };
    (states, blocks)
}
