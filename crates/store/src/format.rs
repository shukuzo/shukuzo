//! The identities of the kept formats.
//!
//! The store keeps chain records and flat state in two redb databases. The store version
//! covers both databases, each holding exactly the tables its format declares. Kept files declare
//! their packed layout independently.

/// The store version, written in `metadata[0]` at creation; open refuses every other.
///
/// It covers the chain and state database layouts, the records they keep, and their shared
/// store identity.
pub const STORE: u32 = 3;

/// The magic opening every kept file's packed footer, file format 1; native readers refuse every
/// other.
pub(crate) const FILE: &[u8; 8] = b"SZPKD001";
