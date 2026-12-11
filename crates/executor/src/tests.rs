use crate::{CallError, Executor, Site};
#[expect(
    clippy::disallowed_types,
    reason = "the per-thread counts and records of the tests of one thread"
)]
use core::cell::Cell;
use core::num::NonZeroU32;
use core::panic::AssertUnwindSafe;
use parity_scale_codec::Encode as _;
use shukuzo_test_utils::allocations::{Counting, counted};
use sp_core::traits::{
    CallContext, CodeExecutor as _, Externalities as _, FetchRuntimeCode, RuntimeCode,
    WrappedRuntimeCode,
};
use sp_core::{Pair as _, ecdsa, ed25519, sr25519};
use sp_state_machine::BasicExternalities;
use sp_wasm_interface::{FunctionContext as _, HostFunctions as _};
use std::alloc::System;
use std::borrow::Cow;
use std::collections::BTreeMap;

#[global_allocator]
static ALLOCATOR: Counting<System> = Counting(System);

std::thread_local! {
    /// The calls each method received on this test thread, by method name.
    #[expect(clippy::disallowed_types, reason = "a per-thread count read by this thread's tests")]
    static CALLS: Cell<BTreeMap<String, usize>> = const { Cell::new(BTreeMap::new()) };
    /// The modules created on this test thread, by the BLAKE2-256 hash of their binary.
    #[expect(clippy::disallowed_types, reason = "a per-thread count read by this thread's tests")]
    static MODULES: Cell<BTreeMap<[u8; 32], usize>> = const { Cell::new(BTreeMap::new()) };
    /// Specialized host wrappers entered by runtime calls on this test thread.
    #[expect(clippy::disallowed_types, reason = "a per-thread count read by its own hot-path test")]
    static HOST_CALLS: Cell<usize> = const { Cell::new(0) };
    /// The target and name of each span the host functions of this thread's runtime calls opened
    /// while this thread records them, `None` while it does not.
    #[expect(clippy::disallowed_types, reason = "a per-thread record of one thread, read only by its test")]
    static SPANS: Cell<Option<Vec<(&'static str, &'static str)>>> = const { Cell::new(None) };
}

/// Adds `amount` to the count of `site` on this thread.
pub(crate) fn count(site: &Site<'_>, amount: usize) {
    match *site {
        // reason: a method this thread counted before takes no allocation, which the allocation
        // tests of a call would see.
        Site::Called(method) => CALLS.with(|calls| {
            let mut held = calls.take();
            match held.get_mut(method) {
                Some(count) => *count += amount,
                None => {
                    let _ = held.insert(method.to_owned(), amount);
                }
            }
            calls.set(held);
        }),
        Site::Created(binary) => add(&MODULES, sp_crypto_hashing::blake2_256(binary), amount),
        Site::HostCall => HOST_CALLS.set(HOST_CALLS.get() + amount),
    }
}

/// Adds `amount` to the count of `key` in one of this thread's counts.
fn add<K: Ord>(
    counts: &'static std::thread::LocalKey<Cell<BTreeMap<K, usize>>>,
    key: K,
    amount: usize,
) {
    counts.with(|counts| {
        let mut held = counts.take();
        *held.entry(key).or_default() += amount;
        counts.set(held);
    });
}

/// The count of `key` in one of this thread's counts.
fn count_of<K: Ord>(
    counts: &'static std::thread::LocalKey<Cell<BTreeMap<K, usize>>>,
    key: &K,
) -> usize {
    counts.with(|counts| {
        let held = counts.take();
        let count = held.get(key).copied().unwrap_or(0);
        counts.set(held);
        count
    })
}

/// The calls `method` received on this thread so far.
fn calls(method: &str) -> usize {
    count_of(&CALLS, &method.to_owned())
}

/// The specialized host wrappers entered on this thread so far.
fn host_calls() -> usize {
    HOST_CALLS.get()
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
fn spans(calls: impl FnOnce()) -> Vec<(&'static str, &'static str)> {
    SPANS.with(|spans| spans.set(Some(Vec::new())));
    calls();
    SPANS.with(Cell::take).expect("the spans of this thread are recorded until the calls return")
}

const MODULE: &str = r#"(module
    (import "env" "ext_storage_get_version_1" (func $get (param i64) (result i64)))
    (import "env" "ext_storage_set_version_1" (func $set (param i64 i64)))
    (memory (export "memory") 1)
    (global (export "__heap_base") i32 (i32.const 1024))
    (data (i32.const 0) "key")
    (data (i32.const 16) "value")
    (func (export "empty") (param i32 i32) (result i64) (i64.const 0))
    (func (export "read") (param $input i32) (param i32) (result i64) (local $at i32)
        (block $done (loop $next
            (br_if $done (i32.ge_u (local.get $at) (i32.load (local.get $input))))
            (drop (call $get (i64.const 0x300000000)))
            (local.set $at (i32.add (local.get $at) (i32.const 1)))
            (br $next)))
        (i64.const 0))
    (func (export "write") (param $input i32) (param i32) (result i64) (local $at i32)
        (block $done (loop $next
            (br_if $done (i32.ge_u (local.get $at) (i32.load (local.get $input))))
            (call $set (i64.const 0x300000000) (i64.const 0x500000010))
            (local.set $at (i32.add (local.get $at) (i32.const 1)))
            (br $next)))
        (i64.const 0)))"#;

fn executor() -> Executor {
    let one = NonZeroU32::new(1).expect("one instance and runtime");
    Executor::new(2, one, one, None).expect("executor")
}

fn code<'a>(fetcher: &'a WrappedRuntimeCode<'a>) -> RuntimeCode<'a> {
    RuntimeCode {
        code_fetcher: fetcher,
        hash: sp_core::hashing::blake2_256(&fetcher.0).to_vec(),
        heap_pages: None,
    }
}

/// The engine self-test passes on every target Shukuzo runs on, so the engine initializes
/// memory copy-on-write, as the SDK's does there.
#[test]
fn reused_slots_present_the_initial_image() {
    let config = crate::config(None).expect("config");
    assert!(crate::reuse_restores_memory(&config).expect("self-test"));
}

#[test]
fn host_bounds_errors_allocate_only_their_message() {
    let engine = wasmtime::Engine::default();
    let mut store = wasmtime::Store::new(&engine, ());
    let memory = wasmtime::Memory::new(&mut store, wasmtime::MemoryType::new(1, Some(1)))
        .expect("linear memory");
    let mut heap =
        crate::Heap { allocator: crate::allocator::HeapAllocator::new(0), allocating: false };
    let mut panic_message = None;
    let mut context = crate::HostCall {
        heap: Some((memory.data_mut(&mut store), &mut heap)),
        panic_message: &mut panic_message,
    };
    let (read, read_calls) = counted(|| {
        context
            .read_memory_into(sp_wasm_interface::Pointer::new(u32::MAX), &mut [0; 2])
            .expect_err("read beyond linear memory")
    });
    let (write, write_calls) = counted(|| {
        context
            .write_memory(sp_wasm_interface::Pointer::new(u32::MAX), &[0; 2])
            .expect_err("write beyond linear memory")
    });
    assert_eq!(read, "Other: memory read is out of bounds");
    assert_eq!(write, "Other: memory write is out of bounds");
    assert_eq!(
        [read_calls.allocations, write_calls.allocations],
        [1, 1],
        "read {read_calls:?}; write {write_calls:?}"
    );
}

#[test]
fn exports_answer_as_a_call_finds_the_method_without_running_it() {
    let executor = executor();
    let wasm = wat::parse_str(MODULE).expect("module");
    let fetcher = WrappedRuntimeCode(Cow::Borrowed(&wasm));
    let code = code(&fetcher);
    let mut ext = BasicExternalities::new_empty();
    for (method, exported) in [("empty", true), ("write", true), ("absent", false)] {
        for context in [CallContext::Offchain, CallContext::Onchain] {
            assert_eq!(executor.exports(&mut ext, &code, method, context).unwrap(), exported);
        }
        let mut overlay = BasicExternalities::new_empty();
        let called = executor
            .call_if_present(&mut overlay, &code, method, &1_u32.encode(), CallContext::Offchain)
            .unwrap();
        assert_eq!(called.is_some(), exported, "{method}");
        assert_eq!(overlay.storage(b"key").is_some(), method == "write", "{method}");
    }
    assert!(ext.storage(b"key").is_none(), "an export check runs no code");
}

#[test]
fn runtime_cache_hits_allocate_nothing() {
    let executor = executor();
    let wasm = wat::parse_str(MODULE).expect("module");
    let fetcher = WrappedRuntimeCode(Cow::Borrowed(&wasm));
    let code = code(&fetcher);
    let mut ext = BasicExternalities::new_empty();
    let runtime = executor.runtime(&mut ext, &code, 2).expect("runtime");
    drop(
        executor.call(&mut ext, &code, "empty", &[], CallContext::Offchain).0.expect("empty call"),
    );
    let (_, empty) = counted(|| {
        executor.call(&mut ext, &code, "empty", &[], CallContext::Offchain).0.expect("empty call")
    });
    let (cached, calls) = counted(|| executor.runtime(&mut ext, &code, 2).expect("runtime"));
    assert!(std::sync::Arc::ptr_eq(&runtime, &cached));
    assert_eq!(calls.allocations, 0, "cache hit: {calls:?}; empty call: {empty:?}");
    let (_, instance) = counted(|| {
        sc_executor::with_externalities_safe(
            &mut ext,
            AssertUnwindSafe(|| runtime.call(&executor.shared, "empty", &[], None)),
        )
        .expect("externalities scope")
        .expect("instance call")
    });
    assert_eq!(
        empty.allocations, instance.allocations,
        "empty call: {empty:?}; instance call: {instance:?}"
    );
}

/// `MODULE` with `tag` in its data, so each tag is a code of its own.
fn tagged(tag: u32) -> Vec<u8> {
    let key = r#"(data (i32.const 0) "key")"#;
    let module = MODULE.replacen(key, &format!(r#"{key} (data (i32.const 32) "{tag}")"#), 1);
    wat::parse_str(module).expect("module")
}

/// The modules created on this thread so far from `wasm` for the test executor's heap.
fn made(wasm: &[u8]) -> usize {
    let blob = sc_executor_common::runtime_blob::RuntimeBlob::uncompress_if_needed(wasm)
        .expect("a runtime the executor prepares is a blob");
    let binary = crate::sized(blob, 2).expect("a runtime the executor prepares is sized");
    count_of(&MODULES, &sp_crypto_hashing::blake2_256(&binary))
}

/// An importer runs the runtime it ran last again without the cache: however many runtimes readers
/// prepare past the cache's one place, it prepares that runtime once, and across an upgrade it
/// prepares the new runtime once and lets the old one go.
#[test]
fn readers_never_make_an_importer_prepare_its_runtime_again() {
    let reader = executor();
    let importer = reader.importing();
    let [old, new, first, second, third] = [1, 2, 3, 4, 5].map(tagged);
    let run = |executor: &Executor, wasm: &[u8]| {
        let fetcher = WrappedRuntimeCode(Cow::Borrowed(wasm));
        drop(
            executor
                .call(
                    &mut BasicExternalities::new_empty(),
                    &code(&fetcher),
                    "empty",
                    &[],
                    CallContext::Onchain,
                )
                .0
                .expect("empty call"),
        );
    };
    run(&importer, &old);
    for wasm in [&first, &second, &third] {
        run(&reader, wasm);
    }
    run(&importer, &old);
    assert_eq!(made(&old), 1, "the importer ran its held runtime after the readers evicted it");
    assert_eq!([made(&first), made(&second), made(&third)], [1, 1, 1]);
    run(&reader, &old);
    assert_eq!(made(&old), 2, "a reader finds only the cache");

    run(&importer, &new);
    for wasm in [&first, &second, &third] {
        run(&reader, wasm);
    }
    run(&importer, &new);
    assert_eq!(made(&new), 1, "the upgrade prepared the new runtime once");
    run(&importer, &old);
    assert_eq!(made(&old), 3, "the importer let the old runtime go");
}

/// Each call through `CodeExecutor::call` counts once for its method: one that runs, one whose
/// export the runtime lacks, and one refused before it enters Wasm, for an on-chain heap past Wasm's
/// memory limit.
#[test]
fn every_call_counts_once_whether_it_runs_fails_or_is_refused() {
    let executor = executor();
    let wasm = wat::parse_str(MODULE).expect("module");
    let fetcher = WrappedRuntimeCode(Cow::Borrowed(&wasm));
    for (method, heap_pages, runs) in
        [("empty", None, true), ("absent", None, false), ("empty", Some(1_u64 << 20), false)]
    {
        let runtime = RuntimeCode {
            code_fetcher: &fetcher,
            hash: sp_core::hashing::blake2_256(&wasm).to_vec(),
            heap_pages,
        };
        let before = calls(method);
        let answer = executor
            .call(&mut BasicExternalities::new_empty(), &runtime, method, &[], CallContext::Onchain)
            .0;
        assert_eq!(answer.is_ok(), runs, "{method} {heap_pages:?}: {answer:?}");
        assert_eq!(calls(method) - before, 1, "{method} {heap_pages:?}");
    }
}

/// The host functions open sp-io's spans, in the order the runtime calls them, as the SDK's
/// generated host functions do, in every profile: the probe records each span's target and name
/// where the host function builds it, whether or not a subscriber enables the trace level. The
/// SDK's executor runs sp-io's own host functions, which open these spans where the trace level is
/// on, and passes no probe.
#[test]
fn host_functions_open_the_sdk_spans() {
    let sdk = sc_executor::WasmExecutor::<sp_io::SubstrateHostFunctions>::builder().build();
    let ours = executor();
    let wasm = wat::parse_str(
        r#"(module
            (import "env" "ext_allocator_malloc_version_1" (func $malloc (param i32) (result i32)))
            (import "env" "ext_allocator_free_version_1" (func $free (param i32)))
            (import "env" "ext_hashing_twox_128_version_1" (func $twox_128 (param i64) (result i32)))
            (import "env" "ext_storage_get_version_1" (func $get (param i64) (result i64)))
            (import "env" "ext_storage_set_version_1" (func $set (param i64 i64)))
            (memory (export "memory") 1)
            (global (export "__heap_base") i32 (i32.const 1024))
            (func (export "spans") (param i32 i32) (result i64)
                (call $free (call $malloc (i32.const 8)))
                (drop (call $twox_128 (i64.const 0x400000000)))
                (drop (call $get (i64.const 0)))
                (call $set (i64.const 0) (i64.const 0))
                (i64.const 0)))"#,
    )
    .expect("module");
    let fetcher = WrappedRuntimeCode(Cow::Borrowed(&wasm));
    let code = code(&fetcher);
    let sdk = spans(|| {
        let answer = sdk
            .call(&mut BasicExternalities::default(), &code, "spans", &[], CallContext::Onchain)
            .0;
        assert_eq!(format!("{answer:?}"), "Ok([])");
    });
    let ours = spans(|| {
        let answer = ours
            .call(&mut BasicExternalities::default(), &code, "spans", &[], CallContext::Onchain)
            .0;
        assert_eq!(format!("{answer:?}"), "Ok([])");
    });
    assert!(sdk.is_empty(), "{sdk:?}");
    assert_eq!(
        ours,
        [
            ("sp_io::allocator", "malloc_version_1"),
            ("sp_io::allocator", "free_version_1"),
            ("sp_io::hashing", "twox_128_version_1"),
            ("sp_io::storage", "get_version_1"),
            ("sp_io::storage", "set_version_1"),
        ]
    );
}

#[test]
fn storage_reads_allocate_only_the_returned_value() {
    storage_allocations("read", |ext| drop(ext.storage(b"key")));
}

#[test]
fn storage_writes_allocate_as_the_externalities() {
    storage_allocations("write", |ext| {
        ext.set_storage(b"key".to_vec(), b"value".to_vec());
    });
}

fn storage_allocations(method: &str, mut direct: impl FnMut(&mut BasicExternalities)) {
    let _subscriber =
        tracing::subscriber::set_default(tracing::subscriber::NoSubscriber::default());
    let executor = executor();
    let wasm = wat::parse_str(MODULE).expect("module");
    let fetcher = WrappedRuntimeCode(Cow::Borrowed(&wasm));
    let code = code(&fetcher);
    let mut ext = BasicExternalities::new_empty();
    ext.insert(b"key".to_vec(), b"value".to_vec());
    let mut call = |count: u32| {
        executor
            .call(&mut ext, &code, method, &count.to_le_bytes(), CallContext::Offchain)
            .0
            .expect("storage call")
    };
    drop(call(10));
    drop(call(0));
    let (_, empty) = counted(|| call(0));
    let (_, ten) = counted(|| call(10));
    direct(&mut ext);
    let (_, externalities) = counted(|| {
        for _ in 0..10 {
            direct(&mut ext);
        }
    });
    assert_eq!(
        ten.allocations,
        empty.allocations + externalities.allocations,
        "{method}: empty call {empty:?}; ten host calls {ten:?}; ten externalities calls {externalities:?}"
    );
}

#[test]
fn hashing_host_calls_allocate_no_input_buffers() {
    let _subscriber =
        tracing::subscriber::set_default(tracing::subscriber::NoSubscriber::default());
    let hashes = [
        ("keccak_256", 32),
        ("keccak_512", 64),
        ("sha2_256", 32),
        ("blake2_128", 16),
        ("blake2_256", 32),
        ("twox_64", 8),
        ("twox_128", 16),
        ("twox_256", 32),
    ];
    let mut imports = String::new();
    let mut exports = String::new();
    for (name, bytes) in hashes {
        imports.push_str(&format!(
            r#"(import "env" "ext_hashing_{name}_version_1"
                (func ${name} (param i64) (result i32)))"#
        ));
        exports.push_str(&format!(
            r#"(func (export "{name}") (param $input i32) (param $length i32) (result i64)
                (local $at i32) (local $digest i32)
                (block $done (loop $next
                    (br_if $done (i32.ge_u (local.get $at) (i32.load (local.get $input))))
                    (local.set $digest (call ${name}
                        (i64.or
                            (i64.extend_i32_u (i32.add (local.get $input) (i32.const 4)))
                            (i64.shl
                                (i64.extend_i32_u (i32.sub (local.get $length) (i32.const 4)))
                                (i64.const 32)))))
                    (local.set $at (i32.add (local.get $at) (i32.const 1)))
                    (br $next)))
                (i64.or (i64.extend_i32_u (local.get $digest))
                    (i64.shl (i64.const {bytes}) (i64.const 32))))"#
        ));
    }
    let wasm = wat::parse_str(format!(
        r#"(module {imports}
            (memory (export "memory") 1)
            (global (export "__heap_base") i32 (i32.const 8192))
            {exports})"#
    ))
    .expect("hashing module");
    let executor = executor();
    let heap = sc_executor::HeapAllocStrategy::Static { extra_pages: 2 };
    let sdk = sc_executor::WasmExecutor::<sp_io::SubstrateHostFunctions>::builder()
        .with_onchain_heap_alloc_strategy(heap)
        .with_offchain_heap_alloc_strategy(heap)
        .build();
    let fetcher = WrappedRuntimeCode(Cow::Borrowed(&wasm));
    let code = code(&fetcher);
    let mut ext = BasicExternalities::new_empty();
    for (name, _) in hashes {
        for bytes in [0, 32, 4096] {
            let data = vec![0xAB; bytes];
            let mut input = vec![0; 4];
            input.extend_from_slice(&data);
            let mut call = |count: u32| {
                input[..4].copy_from_slice(&count.to_le_bytes());
                executor
                    .call(&mut ext, &code, name, &input, CallContext::Offchain)
                    .0
                    .expect("hashing call")
            };
            drop(call(16));
            drop(call(0));
            let (_, empty) = counted(|| call(0));
            for count in [1, 16] {
                {
                    let before = host_calls();
                    drop(call(count));
                    assert_eq!(
                        host_calls() - before,
                        usize::try_from(count).unwrap(),
                        "{name}: host invocations"
                    );
                }
                let (answer, host) = counted(|| call(count));
                assert_eq!(
                    host, empty,
                    "{name}, {bytes} bytes, {count} host calls: {host:?}; no host calls: {empty:?}"
                );
                let mut sdk_input = count.to_le_bytes().to_vec();
                sdk_input.extend_from_slice(&data);
                let expected = sdk
                    .call(
                        &mut BasicExternalities::new_empty(),
                        &code,
                        name,
                        &sdk_input,
                        CallContext::Offchain,
                    )
                    .0
                    .expect("SDK hashing call");
                assert_eq!(answer, expected, "{name}, {bytes} bytes, {count} host calls");
            }
        }
    }
}

#[test]
fn hashing_host_errors_answer_as_the_sdk() {
    let executor = executor();
    let heap = sc_executor::HeapAllocStrategy::Static { extra_pages: 0 };
    let sdk = sc_executor::WasmExecutor::<sp_io::SubstrateHostFunctions>::builder()
        .with_onchain_heap_alloc_strategy(heap)
        .with_offchain_heap_alloc_strategy(heap)
        .build();
    for name in [
        "keccak_256",
        "keccak_512",
        "sha2_256",
        "blake2_128",
        "blake2_256",
        "twox_64",
        "twox_128",
        "twox_256",
    ] {
        for (heap_base, data, error) in [
            (
                1024,
                "0x00000010fffffff8",
                format!(
                    "memory read is out of bounds: could not marshal the 'data' argument through the WASM FFI boundary while executing '{name}' from interface 'Hashing'"
                ),
            ),
            (65520, "0", "Allocator ran out of space".to_owned()),
        ] {
            let wasm = wat::parse_str(format!(
                r#"(module
                    (import "env" "ext_hashing_{name}_version_1"
                        (func $hash (param i64) (result i32)))
                    (memory (export "memory") 1)
                    (global (export "__heap_base") i32 (i32.const {heap_base}))
                    (func (export "run") (param i32 i32) (result i64)
                        (drop (call $hash (i64.const {data})))
                        (i64.const 0)))"#
            ))
            .expect("hashing module");
            let fetcher = WrappedRuntimeCode(Cow::Borrowed(&wasm));
            let mut code = code(&fetcher);
            code.heap_pages = Some(0);
            let sdk = sdk
                .call(&mut BasicExternalities::new_empty(), &code, "run", &[], CallContext::Onchain)
                .0
                .expect_err("SDK hashing error");
            let ours = executor
                .call(&mut BasicExternalities::new_empty(), &code, "run", &[], CallContext::Onchain)
                .0
                .expect_err("hashing error");
            assert!(sdk.to_string().contains(&error), "{name}: {sdk}");
            assert_eq!(format!("{ours:?}"), format!("{sdk:?}"), "{name}");
        }
    }
}

#[test]
fn signature_host_calls_allocate_no_input_buffers() {
    let _subscriber =
        tracing::subscriber::set_default(tracing::subscriber::NoSubscriber::default());
    let executor = executor();
    let heap = sc_executor::HeapAllocStrategy::Static { extra_pages: 2 };
    let sdk = sc_executor::WasmExecutor::<sp_io::SubstrateHostFunctions>::builder()
        .with_onchain_heap_alloc_strategy(heap)
        .with_offchain_heap_alloc_strategy(heap)
        .build();
    let ed25519 = ed25519::Pair::from_seed(&[7; 32]);
    let sr25519 = sr25519::Pair::from_seed(&[7; 32]);
    let ecdsa = ecdsa::Pair::from_seed(&[7; 32]);
    for bytes in [0, 32, 4096] {
        let message = vec![0xAB; bytes];
        for (name, signature, public, other) in [
            (
                "ed25519_verify_version_1",
                ed25519.sign(&message).0.to_vec(),
                ed25519.public().0.to_vec(),
                ed25519::Pair::from_seed(&[8; 32]).public().0.to_vec(),
            ),
            (
                "sr25519_verify_version_1",
                sr25519.sign(&message).0.to_vec(),
                sr25519.public().0.to_vec(),
                sr25519::Pair::from_seed(&[8; 32]).public().0.to_vec(),
            ),
            (
                "sr25519_verify_version_2",
                sr25519.sign(&message).0.to_vec(),
                sr25519.public().0.to_vec(),
                sr25519::Pair::from_seed(&[8; 32]).public().0.to_vec(),
            ),
            (
                "ecdsa_verify_version_1",
                ecdsa.sign(&message).0.to_vec(),
                ecdsa.public().0.to_vec(),
                ecdsa::Pair::from_seed(&[8; 32]).public().0.to_vec(),
            ),
            (
                "ecdsa_verify_version_2",
                ecdsa.sign(&message).0.to_vec(),
                ecdsa.public().0.to_vec(),
                ecdsa::Pair::from_seed(&[8; 32]).public().0.to_vec(),
            ),
        ] {
            let public_offset = 4 + signature.len();
            let message_offset = public_offset + public.len();
            let wasm = wat::parse_str(format!(
                r#"(module
                    (import "env" "ext_crypto_{name}"
                        (func $verify (param i32 i64 i32) (result i32)))
                    (memory (export "memory") 1)
                    (global (export "__heap_base") i32 (i32.const 8192))
                    (func (export "run") (param $input i32) (param $length i32) (result i64)
                        (local $at i32) (local $passed i32)
                        (block $done (loop $next
                            (br_if $done (i32.ge_u (local.get $at) (i32.load (local.get $input))))
                            (local.set $passed (i32.add (local.get $passed)
                                (call $verify
                                    (i32.add (local.get $input) (i32.const 4))
                                    (i64.or
                                        (i64.extend_i32_u (i32.add (local.get $input) (i32.const {message_offset})))
                                        (i64.shl
                                            (i64.extend_i32_u (i32.sub (local.get $length) (i32.const {message_offset})))
                                            (i64.const 32)))
                                    (i32.add (local.get $input) (i32.const {public_offset})))))
                            (local.set $at (i32.add (local.get $at) (i32.const 1)))
                            (br $next)))
                        (i32.store (i32.const 0) (local.get $passed))
                        (i64.const 0x400000000)))"#
            ))
            .expect("signature module");
            let fetcher = WrappedRuntimeCode(Cow::Borrowed(&wasm));
            let code = code(&fetcher);
            for (public, valid) in [(public, true), (other, false)] {
                let mut ext = BasicExternalities::new_empty();
                let mut input = vec![0; 4];
                input.extend_from_slice(&signature);
                input.extend_from_slice(&public);
                input.extend_from_slice(&message);
                let mut call = |count: u32| {
                    input[..4].copy_from_slice(&count.to_le_bytes());
                    executor
                        .call(&mut ext, &code, "run", &input, CallContext::Offchain)
                        .0
                        .expect("signature call")
                };
                drop(call(16));
                drop(call(0));
                let (_, empty) = counted(|| call(0));
                for count in [1_u32, 16] {
                    {
                        let before = host_calls();
                        drop(call(count));
                        assert_eq!(
                            host_calls() - before,
                            usize::try_from(count).unwrap(),
                            "{name}: host invocations"
                        );
                    }
                    let (answer, host) = counted(|| call(count));
                    assert_eq!(answer, (if valid { count } else { 0 }).to_le_bytes());
                    let mut sdk_input = count.to_le_bytes().to_vec();
                    sdk_input.extend_from_slice(&signature);
                    sdk_input.extend_from_slice(&public);
                    sdk_input.extend_from_slice(&message);
                    let expected = sdk
                        .call(
                            &mut BasicExternalities::new_empty(),
                            &code,
                            "run",
                            &sdk_input,
                            CallContext::Offchain,
                        )
                        .0
                        .expect("SDK signature call");
                    assert_eq!(answer, expected, "{name}, {bytes} bytes, {count} calls");
                    assert_eq!(
                        host, empty,
                        "{name}, {bytes} bytes, {count} calls: {host:?}; no host calls: {empty:?}"
                    );
                }
            }
        }
    }
}

#[test]
fn signature_host_errors_answer_as_the_sdk() {
    let executor = executor();
    let heap = sc_executor::HeapAllocStrategy::Static { extra_pages: 2 };
    let sdk = sc_executor::WasmExecutor::<sp_io::SubstrateHostFunctions>::builder()
        .with_onchain_heap_alloc_strategy(heap)
        .with_offchain_heap_alloc_strategy(heap)
        .build();
    for (name, method, public_arg) in [
        ("ed25519_verify_version_1", "ed25519_verify", "pub_key"),
        ("sr25519_verify_version_1", "sr25519_verify", "pubkey"),
        ("sr25519_verify_version_2", "sr25519_verify", "pub_key"),
        ("ecdsa_verify_version_1", "ecdsa_verify", "pub_key"),
        ("ecdsa_verify_version_2", "ecdsa_verify", "pub_key"),
    ] {
        let wasm = wat::parse_str(format!(
            r#"(module
                (import "env" "ext_crypto_{name}"
                    (func $verify (param i32 i64 i32) (result i32)))
                (memory (export "memory") 1)
                (global (export "__heap_base") i32 (i32.const 1024))
                (func (export "run") (param $input i32) (param i32) (result i64)
                    (drop (call $verify
                        (i32.load (local.get $input))
                        (i64.load offset=4 (local.get $input))
                        (i32.load offset=12 (local.get $input))))
                    (i64.const 0)))"#
        ))
        .expect("signature module");
        let fetcher = WrappedRuntimeCode(Cow::Borrowed(&wasm));
        let code = code(&fetcher);
        for (signature, message, public, argument) in [
            (u32::MAX, u64::MAX, u32::MAX, "sig"),
            (0, u64::MAX, u32::MAX, "msg"),
            (0, 0, u32::MAX, public_arg),
        ] {
            let mut input = signature.to_le_bytes().to_vec();
            input.extend_from_slice(&message.to_le_bytes());
            input.extend_from_slice(&public.to_le_bytes());
            let sdk = sdk
                .call(
                    &mut BasicExternalities::new_empty(),
                    &code,
                    "run",
                    &input,
                    CallContext::Offchain,
                )
                .0
                .expect_err("SDK argument error");
            let ours = executor
                .call(
                    &mut BasicExternalities::new_empty(),
                    &code,
                    "run",
                    &input,
                    CallContext::Offchain,
                )
                .0
                .expect_err("argument error");
            let error = format!(
                "memory read is out of bounds: could not marshal the '{argument}' argument through the WASM FFI boundary while executing '{method}' from interface 'Crypto'"
            );
            assert!(sdk.to_string().contains(&error), "{name}: {sdk}");
            assert_eq!(format!("{ours:?}"), format!("{sdk:?}"), "{name}");
        }
    }
}

#[test]
fn ed25519_host_uses_the_sdk_verification_extension() {
    let wasm = wat::parse_str(
        r#"(module
            (import "env" "ext_crypto_ed25519_verify_version_1"
                (func $verify (param i32 i64 i32) (result i32)))
            (memory (export "memory") 1)
            (global (export "__heap_base") i32 (i32.const 1024))
            (func (export "run") (param i32 i32) (result i64)
                (i32.store (i32.const 128)
                    (call $verify (i32.const 0) (i64.const 0) (i32.const 64)))
                (i64.const 0x400000080)))"#,
    )
    .expect("Ed25519 module");
    let fetcher = WrappedRuntimeCode(Cow::Borrowed(&wasm));
    let code = code(&fetcher);
    let executor = executor();
    let sdk = sc_executor::WasmExecutor::<sp_io::SubstrateHostFunctions>::builder().build();
    for dalek in [false, true] {
        let mut sdk_ext = BasicExternalities::new_empty();
        let mut ext = BasicExternalities::new_empty();
        if dalek {
            sdk_ext.register_extension(sp_io::UseDalekExt);
            ext.register_extension(sp_io::UseDalekExt);
        }
        let expected = sdk
            .call(&mut sdk_ext, &code, "run", &[], CallContext::Offchain)
            .0
            .expect("SDK Ed25519 call");
        assert_eq!(expected, u32::from(!dalek).to_le_bytes());
        let answer = executor
            .call(&mut ext, &code, "run", &[], CallContext::Offchain)
            .0
            .expect("Ed25519 call");
        assert_eq!(answer, expected);
    }
}

type Recover<const N: usize> = fn(&[u8; 65], &[u8; 32]) -> Result<[u8; N], sp_io::EcdsaVerifyError>;

#[test]
fn recovery_host_calls_allocate_no_output_buffers() {
    recovery_allocations(
        "secp256k1_ecdsa_recover_version_2",
        sp_io::crypto::secp256k1_ecdsa_recover,
    );
    recovery_allocations(
        "secp256k1_ecdsa_recover_compressed_version_2",
        sp_io::crypto::secp256k1_ecdsa_recover_compressed,
    );
}

fn recovery_allocations<const N: usize>(name: &str, recover: Recover<N>) {
    let _subscriber =
        tracing::subscriber::set_default(tracing::subscriber::NoSubscriber::default());
    let wasm = wat::parse_str(format!(
        r#"(module
            (import "env" "ext_crypto_{name}"
                (func $recover (param i32 i32) (result i64)))
            (memory (export "memory") 1)
            (global (export "__heap_base") i32 (i32.const 1024))
            (func (export "run") (param $input i32) (param i32) (result i64)
                (local $at i32) (local $result i64)
                (local.set $result
                    (i64.shl (i64.extend_i32_u (i32.load offset=4 (local.get $input)))
                        (i64.const 32)))
                (block $done (loop $next
                    (br_if $done (i32.ge_u (local.get $at) (i32.load (local.get $input))))
                    (local.set $result (call $recover
                        (i32.add (local.get $input) (i32.const 8))
                        (i32.add (local.get $input) (i32.const 73))))
                    (local.set $at (i32.add (local.get $at) (i32.const 1)))
                    (br $next)))
                (local.get $result)))"#
    ))
    .expect("recovery module");
    let executor = executor();
    let heap = sc_executor::HeapAllocStrategy::Static { extra_pages: 2 };
    let sdk = sc_executor::WasmExecutor::<sp_io::SubstrateHostFunctions>::builder()
        .with_onchain_heap_alloc_strategy(heap)
        .with_offchain_heap_alloc_strategy(heap)
        .build();
    let fetcher = WrappedRuntimeCode(Cow::Borrowed(&wasm));
    let code = code(&fetcher);
    let pair = ecdsa::Pair::from_seed(&[7; 32]);
    let message = [0xAB; 32];
    let signature = pair.sign_prehashed(&message).to_raw();
    let mut ethereum = signature;
    ethereum[64] += 27;
    let mut invalid_id = signature;
    invalid_id[64] = 255;
    let mut overflowing = [0xFF; 65];
    overflowing[64] = 0;
    for (signature, error) in [
        (signature, None),
        (ethereum, None),
        (invalid_id, Some(sp_io::EcdsaVerifyError::BadV)),
        (overflowing, Some(sp_io::EcdsaVerifyError::BadRS)),
        ([0; 65], Some(sp_io::EcdsaVerifyError::BadSignature)),
    ] {
        let native = recover(&signature, &message);
        let expected = native.encode();
        match error {
            None => {
                let Ok(public) = native else { panic!("recovered public key") };
                assert_eq!(
                    ecdsa::Public::from_full(&public).expect("ECDSA public key"),
                    pair.public()
                );
            }
            Some(error) => assert_eq!(expected, Err::<[u8; N], _>(error).encode()),
        }
        let length = u32::try_from(expected.len()).expect("encoded recovery length");
        let mut ext = BasicExternalities::new_empty();
        let mut input = vec![0; 4];
        input.extend_from_slice(&length.to_le_bytes());
        input.extend_from_slice(&signature);
        input.extend_from_slice(&message);
        let mut call = |count: u32| {
            input[..4].copy_from_slice(&count.to_le_bytes());
            executor
                .call(&mut ext, &code, "run", &input, CallContext::Offchain)
                .0
                .expect("recovery call")
        };
        drop(call(16));
        drop(call(0));
        let (_, empty) = counted(|| call(0));
        for count in [1_u32, 16] {
            {
                let before = host_calls();
                drop(call(count));
                assert_eq!(
                    host_calls() - before,
                    usize::try_from(count).unwrap(),
                    "{name}: host invocations"
                );
            }
            let (answer, host) = counted(|| call(count));
            assert_eq!(answer, expected, "{name}, {count} calls");
            let mut sdk_input = count.to_le_bytes().to_vec();
            sdk_input.extend_from_slice(&length.to_le_bytes());
            sdk_input.extend_from_slice(&signature);
            sdk_input.extend_from_slice(&message);
            let sdk_answer = sdk
                .call(
                    &mut BasicExternalities::new_empty(),
                    &code,
                    "run",
                    &sdk_input,
                    CallContext::Offchain,
                )
                .0
                .expect("SDK recovery call");
            assert_eq!(answer, sdk_answer, "{name}, {count} calls");
            assert_eq!(host, empty, "{name}, {count} calls: {host:?}; no host calls: {empty:?}");
        }
    }
}

#[test]
fn recovery_host_errors_answer_as_the_sdk() {
    let executor = executor();
    let heap = sc_executor::HeapAllocStrategy::Static { extra_pages: 0 };
    let sdk = sc_executor::WasmExecutor::<sp_io::SubstrateHostFunctions>::builder()
        .with_onchain_heap_alloc_strategy(heap)
        .with_offchain_heap_alloc_strategy(heap)
        .build();
    for method in ["secp256k1_ecdsa_recover", "secp256k1_ecdsa_recover_compressed"] {
        for (heap_base, signature, message, error) in [
            (
                1024,
                u32::MAX,
                u32::MAX,
                format!(
                    "memory read is out of bounds: could not marshal the 'sig' argument through the WASM FFI boundary while executing '{method}' from interface 'Crypto'"
                ),
            ),
            (
                1024,
                0,
                u32::MAX,
                format!(
                    "memory read is out of bounds: could not marshal the 'msg' argument through the WASM FFI boundary while executing '{method}' from interface 'Crypto'"
                ),
            ),
            (65520, 0, 0, "Allocator ran out of space".to_owned()),
        ] {
            let wasm = wat::parse_str(format!(
                r#"(module
                    (import "env" "ext_crypto_{method}_version_2"
                        (func $recover (param i32 i32) (result i64)))
                    (memory (export "memory") 1)
                    (global (export "__heap_base") i32 (i32.const {heap_base}))
                    (func (export "run") (param i32 i32) (result i64)
                        (call $recover (i32.const {signature}) (i32.const {message}))))"#
            ))
            .expect("recovery module");
            let fetcher = WrappedRuntimeCode(Cow::Borrowed(&wasm));
            let mut code = code(&fetcher);
            code.heap_pages = Some(0);
            let sdk = sdk
                .call(&mut BasicExternalities::new_empty(), &code, "run", &[], CallContext::Onchain)
                .0
                .expect_err("SDK recovery error");
            let ours = executor
                .call(&mut BasicExternalities::new_empty(), &code, "run", &[], CallContext::Onchain)
                .0
                .expect_err("recovery error");
            assert!(sdk.to_string().contains(&error), "{method}: {sdk}");
            assert_eq!(format!("{ours:?}"), format!("{sdk:?}"), "{method}");
        }
    }
}

#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test owns bounded worker completion and its deadline only fails a stalled caller"
)]
fn preparation_failures_release_waiters_and_allow_later_calls() {
    use core::sync::atomic::{AtomicUsize, Ordering};
    use core::time::Duration;
    use std::sync::Arc;
    use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
    use std::time::Instant;

    const DEADLINE: Duration = Duration::from_secs(10);

    struct Fetch {
        wasm: Vec<u8>,
        count: AtomicUsize,
        entered: SyncSender<usize>,
        released: parking_lot::Mutex<Receiver<()>>,
    }

    impl FetchRuntimeCode for Fetch {
        fn fetch_runtime_code(&self) -> Option<Cow<'_, [u8]>> {
            let number = self.count.fetch_add(1, Ordering::SeqCst) + 1;
            self.entered.send(number).expect("preparation entered");
            self.released.lock().recv_timeout(DEADLINE).expect("preparation released");
            Some(Cow::Borrowed(&self.wasm))
        }
    }

    let executor = executor();
    let (entered, preparing) = sync_channel(1);
    let (release, released) = sync_channel(1);
    let fetcher = Arc::new(Fetch {
        wasm: wat::parse_str(
            r#"(module
                (memory (export "memory") 1)
                (global (export "__heap_base") i32 (i32.const 1024))
                (func (export "Core_version") (param i32 i32) (result i64) (i64.const 0)))"#,
        )
        .expect("module"),
        count: AtomicUsize::new(0),
        entered,
        released: parking_lot::Mutex::new(released),
    });
    let id = crate::Id {
        code_hash: sp_core::hashing::blake2_256(&fetcher.wasm).to_vec(),
        heap_pages: 2,
    };
    let start = || {
        let executor = executor.clone();
        let fetcher = Arc::clone(&fetcher);
        let hash = id.code_hash.clone();
        let (send, receive) = sync_channel(1);
        let _worker = std::thread::spawn(move || {
            let answer = std::panic::catch_unwind(AssertUnwindSafe(|| {
                let code = RuntimeCode { code_fetcher: fetcher.as_ref(), hash, heap_pages: None };
                executor.runtime(&mut BasicExternalities::default(), &code, 2).map(|_| ())
            }));
            let _sent = send.send(answer);
        });
        receive
    };
    let first = start();
    assert_eq!(preparing.recv_timeout(DEADLINE).expect("first preparation entered"), 1);
    let second = start();
    let deadline = Instant::now() + DEADLINE;
    loop {
        // The map and both callers must hold the same pending cell before the first fetch returns.
        let joined = executor.shared.runtimes.try_lock().is_some_and(|runtimes| {
            runtimes.preparing.get(&id).is_some_and(|prepared| {
                prepared.runtime.get().is_none() && Arc::strong_count(prepared) == 3
            })
        });
        if joined {
            break;
        }
        assert!(Instant::now() < deadline, "second caller did not join the pending preparation");
        std::thread::yield_now();
    }
    assert_eq!(fetcher.count.load(Ordering::SeqCst), 1);
    release.send(()).expect("first preparation released");
    for (number, result) in (1..=2).zip([first, second]) {
        let answer = match result.recv_timeout(DEADLINE).expect("caller completed") {
            Ok(answer) => answer,
            Err(panic) => std::panic::resume_unwind(panic),
        };
        let error = answer.unwrap_err();
        assert!(
            matches!(error, CallError::Prepare(sc_executor::error::WasmError::Instantiation(ref message))
                if message == "failed to decode \"Core_version\" result using old runtime version"),
            "{error:?}"
        );
        if number == 1 {
            assert_eq!(
                preparing.recv_timeout(DEADLINE).expect("waiting caller retries preparation"),
                2
            );
            release.send(()).expect("second preparation released");
        }
    }
    assert_eq!(fetcher.count.load(Ordering::SeqCst), 2);
    assert!(executor.shared.runtimes.lock().preparing.is_empty());
    let (send, completion) = sync_channel(1);
    let _worker = std::thread::spawn(move || {
        let wasm = wat::parse_str(MODULE).expect("module");
        let fetcher = WrappedRuntimeCode(Cow::Borrowed(&wasm));
        let answer = executor
            .call(
                &mut BasicExternalities::default(),
                &code(&fetcher),
                "empty",
                &[],
                CallContext::Onchain,
            )
            .0;
        let _sent = send.send(answer);
    });
    assert_eq!(
        completion.recv_timeout(DEADLINE).expect("later caller completed").expect("later call"),
        Vec::<u8>::new()
    );
}

/// The executing tuple is Subtensor's, function for function: the executor declares the
/// `frame-benchmarking` interface itself, and every name and signature equals the SDK crate's.
#[test]
fn executing_tuple_is_subtensors() {
    type Subtensor = (
        sp_io::SubstrateHostFunctions,
        frame_benchmarking::benchmarking::HostFunctions,
        sp_crypto_ec_utils::bls12_381::host_calls::HostFunctions,
        cumulus_primitives_proof_size_hostfunction::storage_proof_size::HostFunctions,
    );
    let signatures = |functions: Vec<&'static dyn sp_wasm_interface::Function>| {
        functions
            .into_iter()
            .map(|function| (function.name(), function.signature()))
            .collect::<Vec<_>>()
    };
    let subtensor = signatures(Subtensor::host_functions());
    assert!(subtensor.iter().any(|(name, _)| name.starts_with("ext_benchmarking_")));
    assert_eq!(signatures(crate::HostFunctions::host_functions()), subtensor);
}
