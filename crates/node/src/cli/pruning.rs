use crate::cli::StoreParams;
use core::num::NonZeroU32;
use core::{error, fmt};
use sc_cli::DatabasePruningMode;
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

/// The pruning `params` request of a store, by its `existence`.
///
/// The store keeps states and bodies by two counts. `--state-pruning` states the first and
/// `--blocks-pruning` the second, each as `all`, which keeps it for every finalized block from
/// genesis, or a positive `N`, keeping it for the last `N` blocks; the compatibility boundary
/// refuses every other value. Where a flag is not on the command line, an existing store keeps
/// its own count, and a new store keeps the SDK's own window of states, [`sdk_window`], and
/// every body, as an SDK node started without the flags does. History reaches genesis whatever
/// the chain's first hard fork, so keeping all is honoured over every chain.
pub fn parse(params: &StoreParams, existence: Existence) -> Request {
    let states = match (params.pruning_params.state_pruning, existence) {
        (None, Existence::New) => Count::Last(sdk_window()),
        (None, Existence::Existing) => Count::Stored,
        (Some(mode), _) => count(mode),
    };
    // reason: the SDK's parser gives the flag its own default where it is absent, and the
    // compatibility boundary refuses that spelling on the command line, so only an absent flag
    // carries it.
    let blocks = match (params.pruning_params.blocks_pruning, existence) {
        (DatabasePruningMode::ArchiveCanonical, Existence::New) => Count::All,
        (DatabasePruningMode::ArchiveCanonical, Existence::Existing) => Count::Stored,
        (mode @ (DatabasePruningMode::Archive | DatabasePruningMode::Custom(_)), _) => count(mode),
    };
    Request { states, blocks }
}

/// The count a stated mode keeps: its blocks, or every block.
fn count(mode: DatabasePruningMode) -> Count {
    match mode {
        // reason: all keeps finalized history; the catalogue refuses the SDK's old spellings.
        DatabasePruningMode::Archive | DatabasePruningMode::ArchiveCanonical => Count::All,
        DatabasePruningMode::Custom(blocks) => Count::Last(
            NonZeroU32::new(blocks)
                .expect("the compatibility boundary permits only a positive number of blocks"),
        ),
    }
}

/// A pruning value the SDK does not read, with its parser's message.
#[derive(Debug)]
pub(crate) struct PruningModeError(String);

impl fmt::Display for PruningModeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl error::Error for PruningModeError {}

pub(crate) fn mode(value: &str) -> Result<DatabasePruningMode, PruningModeError> {
    match value {
        "all" => Ok(DatabasePruningMode::ArchiveCanonical),
        other => other.parse().map_err(PruningModeError),
    }
}

/// A `--blocks-pruning` value. `all` reads as the SDK's `archive`, which keeps every block as
/// its `archive-canonical` does, so a stated `all` differs from the flag's absence, whose value
/// is the SDK's default `archive-canonical`.
pub(crate) fn bodies(value: &str) -> Result<DatabasePruningMode, PruningModeError> {
    match value {
        "all" => Ok(DatabasePruningMode::Archive),
        other => other.parse().map_err(PruningModeError),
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
