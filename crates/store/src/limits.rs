//! Block limits for segments, held chains and the drain.

/// The blocks of one generation and one segment, the only cut besides a file range's end.
///
/// 32 is the largest power of two dividing the product file range length whose generations on
/// recorded Finney blocks are no larger than those the former 64 MiB byte cut froze (45,191,907
/// against 67,105,873 bytes).
pub const SEGMENT_BLOCKS: u32 = 32;

/// The depth of the best chain a store holds above its committed head.
///
/// Past it the store commits the lowest `SEGMENT_BLOCKS` of its best chain, as `sc-client-db`
/// canonicalizes the best chain's blocks below its pruning delay (`lib.rs:1438-1459`), so a stall
/// of finality holds at most this many blocks on each branch and import goes on. Before its first
/// state it has no state to commit, and import refuses another block held without state once it
/// holds this many.
pub const UNFINALIZED_BLOCKS: usize = 1024;

/// The committed blocks the drain has not applied plus the held blocks at which a held import
/// waits for the drain: the held limit and two segments, the most finality's admission leaves
/// undrained.
#[expect(
    clippy::as_conversions,
    reason = "const fn: From is not callable in a constant, and 32 fits every usize"
)]
pub(crate) const BACKLOG_BLOCKS: usize = UNFINALIZED_BLOCKS + 2 * SEGMENT_BLOCKS as usize;
