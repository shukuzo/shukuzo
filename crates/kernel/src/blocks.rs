//! Blocks, the windows that cover them and the files that hold them.

/// The first block a store keeps at finalized `head` when asked for `count` blocks, `head`
/// included, with nothing below `kept` left to keep; a `count` of zero asks for all.
pub fn floor(head: u32, count: u32, kept: u32) -> u32 {
    if count == 0 || count > head {
        return kept;
    }
    (head - (count - 1)).max(kept)
}

/// The first block not covered once the window `first..=last` joins a cover that reaches every
/// block below `next`; `None` where the window starts beyond `next`.
pub fn advance(next: u64, first: u32, last: u32) -> Option<u64> {
    if u64::from(first) > next { None } else { Some(next.max(u64::from(last) + 1)) }
}

/// Whether a key is a member: in an index's membership, or held by an index row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Presence {
    /// The key is not a member; its index row is a deletion.
    Absent,
    /// The key is a member; its index row holds an empty value.
    Present,
}

/// The declaration numbering a key's sources, before a removal or after an addition.
pub const fn source_block(block: u32, presence: Presence) -> Option<u32> {
    match presence {
        Presence::Present => Some(block),
        Presence::Absent => block.checked_sub(1),
    }
}

/// A source slot with the low bit reserved for presence.
pub fn key_tag(slot: u32, presence: Presence) -> Option<u32> {
    let offset = slot.checked_mul(2)?;
    Some(if presence == Presence::Present { offset + 1 } else { offset })
}

/// The slot in the declaration selected by the key's presence.
pub const fn key_slot(tag: u32) -> u32 {
    tag >> 1_u32
}

/// Whether the key is present after the block.
pub const fn key_presence(tag: u32) -> Presence {
    if tag & 1 != 0 { Presence::Present } else { Presence::Absent }
}
