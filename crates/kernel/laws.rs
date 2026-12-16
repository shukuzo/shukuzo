//! What the kernel promises for every input.

use shukuzo_kernel::blocks::{Presence, advance, floor, key_presence, key_slot, key_tag, source_block};
use shukuzo_kernel::limits::{Depth, changes_end};

/// A changes record is admitted exactly while its end fits the format's 32-bit offsets.
pub fn a_record_is_admitted_exactly_within_its_offsets(used: u64, added: u64) {
    let limit = u64::from(u32::MAX);
    assert_eq!(changes_end(used, added).is_some(), used <= limit && added <= limit - used);
}

/// An admitted end counts every byte once.
pub fn an_admitted_end_counts_every_byte_once(used: u64, added: u64) {
    if let Some(end) = changes_end(used, added) {
        assert_eq!(end - used, added);
    }
}

/// A path with no level left alone refuses a child.
pub fn only_an_exhausted_path_refuses_a_child(parent: Depth) {
    assert_eq!(parent.descend().is_none(), parent.0 == 0);
}

/// A child has exactly one level fewer than its parent.
pub fn a_child_has_one_level_fewer(parent: Depth) {
    if let Some(child) = parent.descend() {
        assert_eq!(child.0 + 1, parent.0);
    }
}

/// A finalized block is kept exactly when it is not already gone and the count reaches it.
pub fn a_block_is_kept_exactly_when_not_gone_and_within_the_count(head: u32, count: u32, kept: u32, block: u32) {
    if block > head {
        return;
    }
    assert_eq!(block >= floor(head, count, kept), block >= kept && (count == 0 || head - block < count));
}

/// A floor above the head stays.
pub fn a_floor_above_the_head_stays(head: u32, count: u32, kept: u32) {
    if kept <= head {
        return;
    }
    assert_eq!(floor(head, count, kept), kept);
}

/// A window stops a cover exactly when it starts beyond the first block not covered.
pub fn a_window_stops_a_cover_exactly_beyond_its_first_hole(next: u64, first: u32, last: u32) {
    assert_eq!(advance(next, first, last).is_none(), u64::from(first) > next);
}

/// A joined window adds exactly its blocks not yet covered.
pub fn a_joined_window_adds_exactly_its_uncovered_blocks(next: u64, first: u32, last: u32, block: u32) {
    if first > last {
        return;
    }
    if let Some(after) = advance(next, first, last) {
        let at = u64::from(block);
        assert!(next <= after);
        assert_eq!(next <= at && at < after, next <= at && first <= block && block <= last);
    }
}

/// A cover never passes the end of the block domain.
pub fn a_cover_never_passes_the_last_block(next: u64, first: u32, last: u32) {
    let end = u64::from(u32::MAX) + 1;
    if next > end {
        return;
    }
    if let Some(after) = advance(next, first, last) {
        assert!(after <= end);
    }
}

/// A removal refers to the parent's slot and an addition to the current slot.
pub fn a_key_uses_its_source_on_the_side_where_it_exists(block: u32, slot: u32, present: bool) {
    let presence = if present { Presence::Present } else { Presence::Absent };
    let encoded = key_tag(slot, presence);
    assert_eq!(encoded.is_some(), slot <= u32::MAX / 2);
    if let Some(tag) = encoded {
        assert_eq!(key_slot(tag), slot);
        assert_eq!(key_presence(tag), presence);
        let source = source_block(block, key_presence(tag));
        if present {
            assert_eq!(source, Some(block));
        } else if block == 0 {
            assert!(source.is_none());
        } else {
            assert_eq!(source, Some(block - 1));
        }
    }
}
