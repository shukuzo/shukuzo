#[expect(
    clippy::disallowed_types,
    reason = "a per-thread count of one thread, a Copy value read only by tests"
)]
use core::cell::Cell;
use parking_lot::Mutex;
use std::collections::BTreeMap;

/// The calls each method of a runtime received through `CodeExecutor::call`, by method name.
static CALLS: Mutex<BTreeMap<String, usize>> = Mutex::new(BTreeMap::new());

/// The modules created from each binary, by the BLAKE2-256 hash of the binary: with a cache
/// configured, each creation is one lookup in it.
static MODULES: Mutex<BTreeMap<sp_core::H256, usize>> = Mutex::new(BTreeMap::new());

/// Counts one call of `method`. Only its first call allocates, so the executor's tests that count
/// the allocations of a repeated call count none here.
pub(crate) fn called(method: &str) {
    let mut calls = CALLS.lock();
    count(&mut calls, method);
    drop(calls);
    THREAD_CALLS.with(|calls| {
        let Some(mut recorded) = calls.take() else { return };
        count(&mut recorded, method);
        calls.set(Some(recorded));
    });
}

/// Adds one call of `method` to `calls`; only its first call allocates.
fn count(calls: &mut BTreeMap<String, usize>, method: &str) {
    match calls.get_mut(method) {
        Some(count) => *count += 1,
        None => {
            let _ = calls.insert(String::from(method), 1);
        }
    }
}

/// The calls each method of a runtime received through `CodeExecutor::call` on this thread while
/// `calls` ran, by method name.
pub fn thread_calls<T>(calls: impl FnOnce() -> T) -> (T, BTreeMap<String, usize>) {
    THREAD_CALLS.with(|recorded| recorded.set(Some(BTreeMap::new())));
    let result = calls();
    let recorded = THREAD_CALLS
        .with(Cell::take)
        .expect("the calls of this thread are recorded until `calls` returns");
    (result, recorded)
}

/// Counts one module created from `binary`.
pub(crate) fn created(binary: &[u8]) {
    *MODULES.lock().entry(sp_core::H256(sp_crypto_hashing::blake2_256(binary))).or_insert(0) += 1;
}

/// The calls `method` has received so far, on any thread.
pub fn calls(method: &str) -> usize {
    CALLS.lock().get(method).copied().unwrap_or(0)
}

/// The modules created so far, on any thread, by the BLAKE2-256 hash of their binary.
pub fn modules() -> BTreeMap<sp_core::H256, usize> {
    MODULES.lock().clone()
}

/// The modules created so far, on any thread, from the runtime `code` for a static heap of
/// `heap_pages`.
pub fn made(code: &[u8], heap_pages: u32) -> usize {
    let blob = sc_executor_common::runtime_blob::RuntimeBlob::uncompress_if_needed(code)
        .expect("a runtime the executor prepares is a blob");
    let binary = crate::sized(blob, heap_pages).expect("a runtime the executor prepares is sized");
    MODULES.lock().get(&sp_core::H256(sp_crypto_hashing::blake2_256(&binary))).copied().unwrap_or(0)
}

std::thread_local! {
    /// The calls each method received through `CodeExecutor::call` on this thread while this
    /// thread records them, `None` while it does not.
    #[expect(clippy::disallowed_types, reason = "a per-thread record of one thread, read only by tests")]
    static THREAD_CALLS: Cell<Option<BTreeMap<String, usize>>> = const { Cell::new(None) };
    /// The target and name of each span the host functions of this thread's runtime calls opened
    /// while this thread records them, `None` while it does not.
    #[expect(clippy::disallowed_types, reason = "a per-thread record of one thread, read only by tests")]
    static SPANS: Cell<Option<Vec<(&'static str, &'static str)>>> = const { Cell::new(None) };
}

/// Records the target and name of the span `span` builds, which no subscriber sees, while this
/// thread records spans.
pub(crate) fn spanned(span: &dyn Fn() -> tracing::Span) {
    SPANS.with(|spans| {
        let Some(mut recorded) = spans.take() else { return };
        let span =
            tracing::subscriber::with_default(tracing::subscriber::NoSubscriber::default(), span);
        let metadata = span.metadata().expect("a host function's span has its callsite's metadata");
        recorded.push((metadata.target(), metadata.name()));
        spans.set(Some(recorded));
    });
}

/// Records the spans the host functions of this thread's runtime calls open during `calls`, and
/// returns their targets and names in order.
pub fn spans(calls: impl FnOnce()) -> Vec<(&'static str, &'static str)> {
    SPANS.with(|spans| spans.set(Some(Vec::new())));
    calls();
    SPANS.with(Cell::take).expect("the spans of this thread are recorded until the calls return")
}
