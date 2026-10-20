thread_local! {
    /// Projections derived from a publication's open history.
    #[expect(
        clippy::disallowed_types,
        reason = "a test counter that only the thread running the test reads"
    )]
    pub(crate) static PROJECTIONS: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
}
