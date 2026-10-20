std::thread_local! {
    /// The lost children whose tries an update on this thread walked.
    #[expect(clippy::disallowed_types, reason = "a count of one thread, read by that thread's tests")]
    pub(super) static ENUMERATED: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
}
