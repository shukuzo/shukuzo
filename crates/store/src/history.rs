//! Probes of the history reads.

/// Counts one flat row got by a point read or a version walk, for the tests that prove how many rows a
/// read touches.
pub(crate) fn point_got() {
    cfg_select! {
        test => tests::POINT_GETS.set(tests::POINT_GETS.get() + 1),
        _ => {}
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use core::cell::Cell;

    thread_local! {
        /// The flat rows point reads and version walks get.
        #[expect(
            clippy::disallowed_types,
            reason = "a per-thread counter of a Copy value, read and written by one thread"
        )]
        pub(crate) static POINT_GETS: Cell<u64> = const { Cell::new(0) };
    }
}
