//! Limits a format or a walk sets.

/// The end of a changes record of `used` bytes after `added` more, where the format's 32-bit
/// offsets reach it.
pub fn changes_end(used: u64, added: u64) -> Option<u64> {
    let end = used.checked_add(added)?;
    if end > u64::from(u32::MAX) { None } else { Some(end) }
}
