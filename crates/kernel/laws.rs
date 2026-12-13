//! What the kernel promises for every input.

use shukuzo_kernel::blocks::advance;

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
