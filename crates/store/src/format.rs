//! The identities of the kept formats.
//!
//! The store keeps chain records and flat state in two redb databases, each with its own version
//! in its `metadata[0]` and holding exactly the tables its format declares. Kept files declare
//! their packed layout independently.

/// The chain database version, written in its `metadata[0]` at creation; open upgrades each
/// version from [`STORE_UPGRADED`] in place and refuses every other.
///
/// It covers the chain database's layout, the records it keeps and the store identity.
pub const STORE: u32 = 10;

/// The first chain database version with slot durations and no timestamp binding.
pub(crate) const SLOTS: u32 = 9;

/// The oldest chain database version open upgrades to [`STORE`]. Version 7 wrote index snapshots
/// that no read needs. The upgrade forgets the files the closing worker derives again, marking
/// its first unfilled block in `metadata[27]`. The fill starts at zero, advances with each range
/// and removes the mark when it catches up. A lookup derives a missing file at or above the mark
/// and reports one below it as damaged. Version 9 derives slots from headers and records each
/// runtime's slot duration at admission. Version 10 records structural outcomes, derives
/// declaration trees and rebuilds indexes under the declared account rule.
pub(crate) const STORE_UPGRADED: u32 = 7;

/// The first chain database version whose `CHAIN[0]` keeps the chain inputs without index alias
/// groups.
pub(crate) const INPUTS: u32 = 8;

/// The version of the state database's tables and the fields derived for flat rows. Open
/// requires this version in `metadata[0]`.
pub const STATE: u32 = 3;

/// Logs the upgrade at open of `format`, a database's versioned format, from `from` to `to`, the
/// one line an operator sees for a change open makes in place.
pub(crate) fn upgrading(format: &str, from: u32, to: u32) {
    log::info!("Upgrading {format} from {from} to {to}");
}

/// The magic opening every kept file's packed footer, file format 1; native readers refuse every
/// other.
pub(crate) const FILE: &[u8; 8] = b"SZPKD001";
