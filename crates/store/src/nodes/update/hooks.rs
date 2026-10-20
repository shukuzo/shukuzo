type Observer = fn(&'static str, bool);

std::thread_local! {
    #[expect(clippy::disallowed_types, reason = "a hook of one thread, set and read by that thread's tests")]
    pub(crate) static OBSERVER: core::cell::Cell<Option<Observer>> = const { core::cell::Cell::new(None) };
}
