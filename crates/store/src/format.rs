//! The identities of the kept formats.
//!
//! The store keeps chain records and flat state in two redb databases, each with its own version
//! in its `metadata[0]` and holding exactly the tables its format declares. Kept files declare
//! their packed layout independently.

/// The chain database version, written in its `metadata[0]` at creation; open upgrades each
/// version from [`STORE_UPGRADED`] in place and refuses every other.
///
/// It covers the chain database's layout, the records it keeps and the store identity.
pub const STORE: u32 = 6;

/// The oldest chain database version open upgrades to [`STORE`]. Version 3 recorded one head,
/// both committed and finalized, where later versions record the finalized head apart; versions
/// 3 and 4 kept the Merkle values at the drained block in a table, which version 5 derives at
/// open; version 6 holds the declaration history, which the upgrade derives from the recorded
/// codes.
pub(crate) const STORE_UPGRADED: u32 = 3;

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
