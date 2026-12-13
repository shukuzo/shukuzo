//! The identities of the kept formats.
//!
//! The store keeps chain records and flat state in two redb databases, each with its own version
//! in its `metadata[0]` and holding exactly the tables its format declares. Kept files declare
//! their packed layout independently.

/// The chain database version, written in its `metadata[0]` at creation; open upgrades each
/// version from [`STORE_UPGRADED`] in place and refuses every other.
///
/// It covers the chain database's layout, the records it keeps and the store identity.
pub const STORE: u32 = 9;

/// The oldest chain database version open upgrades to [`STORE`]. Version 3 recorded one head,
/// both committed and finalized, where later versions record the finalized head apart; versions
/// 3 and 4 kept the Merkle values at the drained block in a table, which version 5 derives at
/// open; version 6 holds the declaration history, which the upgrade from an earlier version
/// derives from the recorded codes; versions 3 to 6 left the index files of ranges closed before
/// their index's derivation existed to a lookup, which the closing worker derives after the
/// upgrade, in ascending file ranges behind `metadata[27]`, the first block it has not reached:
/// the upgrade writes 0, each range advances it in the transaction recording the range's files,
/// and the range reaching the blocks closing has closed removes it, so a lookup derives a missing
/// file at or above it as version 6 did and finds one below it damaged; versions 3 to 7 also wrote
/// an index snapshot wherever the changes since the last one grew large, so the upgrade forgets
/// every index file whose blocks the fill derives again, which derives them without. Version 9
/// derives slots from headers and records each runtime's slot duration at admission.
pub(crate) const STORE_UPGRADED: u32 = 3;

/// The first chain database version holding the declaration history.
pub(crate) const DECLARED: u32 = 6;

/// The first chain database version whose `CHAIN[0]` keeps the chain inputs without index alias
/// groups.
pub(crate) const INPUTS: u32 = 8;

/// The state database version, written in its `metadata[0]` at creation; open refuses every
/// other.
pub const STATE: u32 = 3;

/// Logs the upgrade at open of `format`, a database's versioned format, from `from` to `to`, the
/// one line an operator sees for a change open makes in place.
pub(crate) fn upgrading(format: &str, from: u32, to: u32) {
    log::info!("Upgrading {format} from {from} to {to}");
}

/// The magic opening every kept file's packed footer, file format 1; native readers refuse every
/// other.
pub(crate) const FILE: &[u8; 8] = b"SZPKD001";
