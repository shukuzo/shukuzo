thread_local! {
    /// Stored rows typed by `storage` on this thread.
    #[expect(
        clippy::disallowed_types,
        reason = "a per-thread count of typed rows, written and read by the one thread that decodes"
    )]
    pub(crate) static DECODES: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
}
