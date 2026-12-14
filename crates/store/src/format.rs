//! The identities of the kept formats.
//!
//! The store keeps chain records and flat state in two redb databases, each with its own version
//! in its `version[()]` table and holding exactly the tables its format declares. Kept files
//! declare their packed layout independently.

/// The chain database version, written in `version[()]` at creation; open accepts only this
/// version and refuses every other.
///
/// It covers the chain database's layout, the records it keeps and the store identity.
pub const STORE: u32 = 1;

/// The version of the state database's tables and the fields derived for flat rows. Open
/// requires this version in `version[()]`.
pub const STATE: u32 = 1;

/// The development chain database version the one-time converter accepts in `metadata[0]`.
pub(crate) const SOURCE_STORE: u32 = 11;

/// The development state database version the one-time converter accepts in `state_metadata[0]`.
pub(crate) const SOURCE_STATE: u32 = 3;

/// The magic opening every kept file's packed footer, file format 1; native readers refuse every
/// other.
pub(crate) const FILE: &[u8; 8] = b"SZPKD001";
