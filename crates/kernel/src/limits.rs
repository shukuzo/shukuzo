//! Limits a format or a walk sets.

/// The end of a changes record of `used` bytes after `added` more, where the format's 32-bit
/// offsets reach it.
pub fn changes_end(used: u64, added: u64) -> Option<u64> {
    let end = used.checked_add(added)?;
    if end > u64::from(u32::MAX) { None } else { Some(end) }
}

/// The levels left on one path of a walk, the next node included.
#[derive(Debug, Clone, Copy)]
pub struct Depth(pub u16);

impl Depth {
    /// The depth of a child of this node, where a level is left for it.
    pub const fn descend(self) -> Option<Self> {
        if self.0 == 0 { None } else { Some(Self(self.0 - 1)) }
    }
}
