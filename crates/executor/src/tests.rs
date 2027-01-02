use core::num::NonZeroU32;
use core::panic::AssertUnwindSafe;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use std::alloc::System;
use std::borrow::Cow;
use std::sync::Arc;
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::time::Instant;

use parity_scale_codec::Encode as _;
use shukuzo_test_utils::allocations::Counting;
use sp_core::traits::{
    CallContext, CodeExecutor as _, Externalities as _, FetchRuntimeCode, RuntimeCode,
    WrappedRuntimeCode,
};
use sp_core::{Pair as _, ecdsa, ed25519, sr25519};
use sp_state_machine::BasicExternalities;
use sp_wasm_interface::{FunctionContext as _, HostFunctions as _};

use crate::{CallError, Executor, FormError};

#[global_allocator]
static ALLOCATOR: Counting<System> = Counting(System);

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
    Executor::try_new(2, one, one, None).expect("executor")
}

fn code<'a>(fetcher: &'a WrappedRuntimeCode<'a>) -> RuntimeCode<'a> {
    RuntimeCode {
        code_fetcher: fetcher,
        hash: sp_core::hashing::blake2_256(&fetcher.0).to_vec(),
        heap_pages: None,
    }
}

#[test]
fn host_bounds_errors_allocate_only_their_message() {
    let engine = wasmtime::Engine::new(&crate::config()).unwrap();
    let module = wasmtime::Module::new(&engine, crate::PROBE).unwrap();
    let pre = crate::linker::<crate::FixedView>(&engine).unwrap().instantiate_pre(&module).unwrap();
    let mut store = crate::BoundStore::instantiate(
        &pre,
        "memory",
        crate::FixedView::default(),
        crate::Guest::default(),
    )
    .unwrap();
    store.data_mut().heap = Some(crate::allocator::HeapAllocator::new(0));
    let mut context = crate::HostCall(store.context());
    let (read, read_calls) = shukuzo_test_utils::allocations::counted(|| {
        context
            .read_memory_into(sp_wasm_interface::Pointer::new(u32::MAX), &mut [0; 2])
            .expect_err("read beyond linear memory")
    });
    let (write, write_calls) = shukuzo_test_utils::allocations::counted(|| {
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
    let (_, empty) = shukuzo_test_utils::allocations::counted(|| {
        executor.call(&mut ext, &code, "empty", &[], CallContext::Offchain).0.expect("empty call")
    });
    let (cached, calls) = shukuzo_test_utils::allocations::counted(|| {
        executor.runtime(&mut ext, &code, 2).expect("runtime")
    });
    assert!(Arc::ptr_eq(&runtime, &cached));
    assert_eq!(calls.allocations, 0, "cache hit: {calls:?}; empty call: {empty:?}");
    let (_, instance) = shukuzo_test_utils::allocations::counted(|| {
        sc_executor::with_externalities_safe(
            &mut ext,
            AssertUnwindSafe(|| {
                runtime.call(&executor.shared, "empty", &[], CallContext::Offchain)
            }),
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

fn storage_allocations<F: FnMut(&mut BasicExternalities)>(method: &str, mut direct: F) {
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
    let (_, empty) = shukuzo_test_utils::allocations::counted(|| call(0));
    let (_, ten) = shukuzo_test_utils::allocations::counted(|| call(10));
    direct(&mut ext);
    let (_, externalities) = shukuzo_test_utils::allocations::counted(|| {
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
            let (_, empty) = shukuzo_test_utils::allocations::counted(|| call(0));
            for count in [1, 16] {
                let (answer, host) = shukuzo_test_utils::allocations::counted(|| call(count));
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
                let (_, empty) = shukuzo_test_utils::allocations::counted(|| call(0));
                for count in [1_u32, 16] {
                    let (answer, host) = shukuzo_test_utils::allocations::counted(|| call(count));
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
        let (_, empty) = shukuzo_test_utils::allocations::counted(|| call(0));
        for count in [1_u32, 16] {
            let (answer, host) = shukuzo_test_utils::allocations::counted(|| call(count));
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

/// Longest wait for a worker to enter or finish a call.
const DEADLINE: Duration = Duration::from_secs(10);

#[test]
#[expect(clippy::disallowed_methods, reason = "deadline for observing the offchain waiter")]
fn offchain_calls_leave_the_last_instance_for_onchain_calls() {
    let two = NonZeroU32::new(2).unwrap();
    let executor = Executor::try_new(2, two, two, None).unwrap();
    let warm = tagged(1);
    let cold = tagged(2);
    let call = |wasm: &[u8], mut ext: BasicExternalities, context| {
        let fetcher = WrappedRuntimeCode(Cow::Borrowed(wasm));
        executor.call(&mut ext, &code(&fetcher), "empty", &[], context).0.unwrap()
    };
    for wasm in [&warm, &cold] {
        std::thread::scope(|scope| {
            let held = executor.occupy_offchain();
            let next = std::thread::Builder::new()
                .spawn_scoped(scope, || {
                    call(wasm, BasicExternalities::default(), CallContext::Offchain)
                })
                .unwrap();
            let deadline = Instant::now() + DEADLINE;
            while !executor.shared.instances.offchain.notify_one() {
                assert!(Instant::now() < deadline, "the second off-chain call waits");
                std::thread::yield_now();
            }
            assert_eq!(call(wasm, BasicExternalities::default(), CallContext::Onchain), b"");
            assert!(!next.is_finished());
            drop(held);
            assert_eq!(next.join().unwrap(), b"");
        });
    }
}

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

type Answer = std::thread::Result<Result<Arc<crate::Runtime>, CallError>>;

/// Two calls sharing one preparation of `module`, the first held in its fetch and the second
/// waiting on it.
struct Pair {
    fetcher: Arc<Fetch>,
    entered: Receiver<usize>,
    release: SyncSender<()>,
    answers: [Receiver<Answer>; 2],
}

impl Pair {
    #[expect(
        clippy::disallowed_methods,
        reason = "the test owns bounded worker completion and its deadline only fails a stalled caller"
    )]
    fn start(executor: &Executor, module: &str) -> Self {
        let (enter, entered) = mpsc::sync_channel(1);
        let (release, released) = mpsc::sync_channel(1);
        let fetcher = Arc::new(Fetch {
            wasm: wat::parse_str(module).expect("module"),
            count: AtomicUsize::new(0),
            entered: enter,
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
            let (send, receive) = mpsc::sync_channel(1);
            let _worker = std::thread::spawn(move || {
                let answer = std::panic::catch_unwind(AssertUnwindSafe(|| {
                    let code =
                        RuntimeCode { code_fetcher: fetcher.as_ref(), hash, heap_pages: None };
                    executor.runtime(&mut BasicExternalities::default(), &code, 2)
                }));
                let _sent = send.send(answer);
            });
            receive
        };
        let first = start();
        assert_eq!(entered.recv_timeout(DEADLINE).expect("first preparation entered"), 1);
        let second = start();
        let deadline = Instant::now() + DEADLINE;
        // The map must hold both callers before the first fetch returns.
        while !executor.shared.runtimes.try_lock().is_some_and(|runtimes| {
            runtimes.preparing.get(&id).is_some_and(|entry| entry.waiters == 2)
        }) {
            assert!(
                Instant::now() < deadline,
                "second caller did not join the pending preparation"
            );
            std::thread::yield_now();
        }
        assert_eq!(fetcher.count.load(Ordering::SeqCst), 1);
        Self { fetcher, entered, release, answers: [first, second] }
    }
}

#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test owns bounded worker completion and its deadline only fails a stalled caller"
)]
fn preparation_failures_release_waiters_and_allow_later_calls() {
    let executor = executor();
    let invalid = r#"(module
        (memory (export "memory") 1)
        (global (export "__heap_base") i32 (i32.const 1024))
        (func (export "Core_version") (param i32 i32) (result i64) (i64.const 0)))"#;
    let held = MODULE.replace("empty", "held");
    for (module, succeeds) in [(invalid, false), (held.as_str(), true)] {
        let Pair { fetcher: pending, entered, release, answers } = Pair::start(&executor, module);
        if succeeds {
            let wasm = wat::parse_str(MODULE).expect("other module");
            let fetcher = WrappedRuntimeCode(Cow::Borrowed(&wasm));
            let other = executor
                .call(
                    &mut BasicExternalities::default(),
                    &code(&fetcher),
                    "empty",
                    &[],
                    CallContext::Onchain,
                )
                .0
                .expect("other runtime completes while both callers wait");
            assert_eq!(other, b"");
        }
        release.send(()).expect("first preparation released");
        let mut shared = None;
        for (number, result) in (1..=2).zip(answers) {
            let answer = match result.recv_timeout(DEADLINE).expect("caller completed") {
                Ok(answer) => answer,
                Err(panic) => std::panic::resume_unwind(panic),
            };
            if succeeds {
                let runtime = answer.expect("shared preparation");
                if let Some(first) = &shared {
                    assert!(Arc::ptr_eq(first, &runtime));
                }
                shared = Some(runtime);
                continue;
            }
            let Err(error) = answer else { panic!("invalid version accepted") };
            assert!(
                matches!(error, CallError::Prepare(sc_executor::error::WasmError::Instantiation(ref message))
                    if message == "failed to decode \"Core_version\" result using old runtime version"),
                "{error:?}"
            );
            if number == 1 {
                assert_eq!(
                    entered.recv_timeout(DEADLINE).expect("waiting caller retries preparation"),
                    2
                );
                release.send(()).expect("second preparation released");
            }
        }
        assert_eq!(pending.count.load(Ordering::SeqCst), if succeeds { 1 } else { 2 });
        assert!(executor.shared.runtimes.lock().preparing.is_empty());
    }
    let (send, completion) = mpsc::sync_channel(1);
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

#[test]
fn concurrent_import_refusal_settles_once() {
    let executor = executor();
    let missing = r#"(module
        (import "env" "missing_host_fn" (func))
        (memory (export "memory") 1)
        (global (export "__heap_base") i32 (i32.const 1024)))"#;
    let pair = Pair::start(&executor, missing);
    pair.release.send(()).expect("first preparation released");
    let [first, second] = pair.answers.map(|answer| {
        match answer.recv_timeout(DEADLINE).expect("caller completed").expect("no panic") {
            Err(CallError::Unpreparable(refusal)) => refusal,
            _ => panic!("expected import refusal"),
        }
    });
    assert!(Arc::ptr_eq(&first, &second));
    assert_eq!(pair.fetcher.count.load(Ordering::SeqCst), 1);
    assert!(executor.shared.runtimes.lock().preparing.is_empty());
}

struct Panicking;

impl FetchRuntimeCode for Panicking {
    fn fetch_runtime_code(&self) -> Option<Cow<'_, [u8]>> {
        panic!("simulated fetch panic")
    }
}

#[test]
#[expect(clippy::disallowed_methods, reason = "the test verifies unwind cleanup on fetch panic")]
fn prepare_panic_clears_preparing_entry() {
    let executor = executor();
    let code = RuntimeCode { code_fetcher: &Panicking, hash: vec![7; 32], heap_pages: None };
    let unwound = std::panic::catch_unwind(AssertUnwindSafe(|| {
        executor.runtime(&mut BasicExternalities::default(), &code, 2)
    }));
    assert!(unwound.is_err());
    assert!(executor.shared.runtimes.lock().preparing.is_empty());
}

type Subtensor = (
    sp_io::SubstrateHostFunctions,
    frame_benchmarking::benchmarking::HostFunctions,
    sp_crypto_ec_utils::bls12_381::host_calls::HostFunctions,
    cumulus_primitives_proof_size_hostfunction::storage_proof_size::HostFunctions,
);

/// The executing tuple is Subtensor's, function for function: the executor declares the
/// `frame-benchmarking` interface itself, and every name and signature equals the SDK crate's.
#[test]
fn executing_tuple_is_subtensors() {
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

fn opened(path: &std::path::Path) -> Executor {
    Executor::try_new(2, NonZeroU32::MIN, NonZeroU32::MIN, Some(path)).unwrap()
}

fn run(executor: &Executor, wasm: &[u8]) {
    let fetcher = WrappedRuntimeCode(Cow::Borrowed(wasm));
    let mut ext = BasicExternalities::new_empty();
    assert_eq!(
        executor.call(&mut ext, &code(&fetcher), "empty", &[], CallContext::Onchain).0.unwrap(),
        Vec::<u8>::new()
    );
}

#[test]
fn reopened_forms_skip_compilation() {
    let directory = shukuzo_test_utils::directory::scratch();
    let old = tagged(11);
    let new = tagged(12);
    for reopened in [false, true] {
        let reader = opened(directory.path());
        run(&reader, &old);
        run(&reader, &new);
        run(&reader, &old);
        for wasm in [&old, &new] {
            assert_eq!(
                reader.shared.forms.lock().announce(&sp_core::hashing::blake2_256(wasm)),
                reopened
            );
        }
    }
    let fetcher = WrappedRuntimeCode(Cow::Borrowed(&old));
    let substitute = RuntimeCode { hash: vec![1; 8], ..code(&fetcher) };
    let mut ext = BasicExternalities::new_empty();
    let reader = opened(directory.path());
    let _ = reader.call(&mut ext, &substitute, "empty", &[], CallContext::Onchain).0.unwrap();
    assert!(reader.shared.forms.lock().announce(&sp_core::hashing::blake2_256(&old)));
}

#[test]
fn a_walk_spares_forms_written_since_the_executor_opened() {
    let directory = shukuzo_test_utils::directory::scratch();
    let wasm = tagged(14);
    run(&opened(directory.path()), &wasm);
    let engine = std::fs::read_dir(directory.path()).unwrap().next().unwrap().unwrap().path();
    let names = || {
        std::fs::read_dir(&engine)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect::<std::collections::BTreeSet<_>>()
    };
    let held = names();
    for stale in [".tmpstale", ".tmpgone", "unheld.cwasm"] {
        std::fs::write(engine.join(stale), []).unwrap();
    }
    let executor = opened(directory.path());
    std::fs::remove_file(engine.join(".tmpgone")).unwrap();
    std::fs::write(engine.join(".tmplive"), []).unwrap();
    let mut walk = executor.walk().unwrap();
    walk.retain(&sp_core::hashing::blake2_256(&wasm));
    walk.finish().unwrap();
    let mut expected = held;
    assert!(expected.insert(String::from(".tmplive")));
    assert_eq!(names(), expected);
}

#[test]
fn an_incomplete_form_is_rebuilt() {
    let directory = shukuzo_test_utils::directory::scratch();
    let wasm = tagged(13);
    let reload = || {
        let reader = opened(directory.path());
        run(&reader, &wasm);
        reader.shared.forms.lock().announce(&sp_core::hashing::blake2_256(&wasm))
    };
    assert!(!reload());
    let engine = std::fs::read_dir(directory.path()).unwrap().next().unwrap().unwrap().path();
    let marker = std::fs::read_dir(engine)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|ext| ext == "version"))
        .unwrap();
    std::fs::remove_file(&marker).unwrap();
    assert!(!reload());
    assert!(marker.exists());
    assert!(reload());
}

#[test]
fn the_recorded_binary_matches_the_form() {
    let code = shukuzo_test_utils::vectors::protected("shapes/finney/runtime.code");
    let blob = sc_executor_common::runtime_blob::RuntimeBlob::uncompress_if_needed(&code).unwrap();
    let mut binary = crate::sized(blob, crate::Heap::Fixed(60_000)).unwrap();
    binary.push(crate::form::FORM);
    assert_eq!(
        hex::encode(sp_crypto_hashing::blake2_256(&binary)),
        "977f7c548648d775d430ab3f274f61fa121b362485293a41d502f07b0922410d"
    );
}

#[test]
fn worker_memory_ceiling_fits_the_reservation() {
    let config = crate::compiler();
    let engine = crate::engine(&config).unwrap();
    let executor = Executor::try_new(60_000, NonZeroU32::MIN, NonZeroU32::MIN, None).unwrap();
    for initial in [1, 5536, 5537] {
        let wasm =
            wat::parse_str(format!(r#"(module (memory (export "memory") {initial}))"#)).unwrap();
        let form = executor
            .worker_form(&sp_crypto_hashing::blake2_256(&wasm), move || Ok(Arc::from(wasm)))
            .unwrap();
        let file = form.wait(None);
        if initial == 5537 {
            assert!(file.is_err());
            continue;
        }
        let module = file.unwrap().link(&engine).unwrap();
        let wasmtime::ExternType::Memory(memory) = module.get_export("memory").unwrap() else {
            panic!("missing memory")
        };
        assert_eq!(memory.minimum(), initial);
        assert_eq!(memory.maximum(), Some(initial + 60_000));
        assert!(memory.maximum().unwrap() * memory.page_size() <= engine.get_memory_reservation());
    }
}

#[test]
fn stopping_leaves_the_running_compile() {
    let executor = Executor::try_new(2, NonZeroU32::MIN, NonZeroU32::MIN, None).unwrap();
    let (started, running) = mpsc::sync_channel(1);
    let (release, wait) = mpsc::sync_channel(1);
    let first = executor
        .worker_form(&[1; 32], move || {
            started.send(()).unwrap();
            wait.recv_timeout(DEADLINE).unwrap();
            Ok(Arc::from(tagged(1)))
        })
        .unwrap();
    running.recv_timeout(DEADLINE).unwrap();
    let (peer, client) = std::os::unix::net::UnixStream::pair().unwrap();
    drop(client);
    assert!(first.wait(Some(&peer)).is_err());
    let queued = executor.worker_form(&[2; 32], || panic!("loaded queued code")).unwrap();
    drop(executor);
    let Err(error) = queued.wait(None) else { panic!("compiled queued code") };
    assert!(
        matches!(&error, FormError::MissingForm(source) if format!("{source}").contains("runtime compiler stopped"))
    );
    release.send(()).unwrap();
    drop(first.wait(None).unwrap());
}

#[test]
fn a_failed_install_can_be_requested_again() {
    let directory = shukuzo_test_utils::directory::scratch();
    let cache = directory.path().join("cache");
    let executor = opened(&cache);
    let wasm = tagged(3);
    let hash = sp_crypto_hashing::blake2_256(&wasm);
    let blocked = cache.clone();
    let first = executor
        .worker_form(&hash, move || {
            std::fs::write(blocked, []).unwrap();
            Ok(Arc::from(wasm))
        })
        .unwrap();
    let Err(error) = first.wait(None) else { panic!("installed through a file") };
    assert!(
        matches!(&error, FormError::MissingForm(source) if format!("{source}").contains("cannot access compiled runtime"))
    );
    std::fs::remove_file(cache).unwrap();
    let next = executor.worker_form(&hash, || Ok(Arc::from(tagged(3)))).unwrap();
    drop(next.wait(None).unwrap());
    let Err(old) = first.wait(None) else { panic!("the first result changed") };
    assert_eq!(format!("{error}"), format!("{old}"));
}

#[test]
fn worker_form_compiles_when_priority_change_fails() {
    let executor = Executor::try_new(2, NonZeroU32::MIN, NonZeroU32::MIN, None).unwrap();
    let wasm = tagged(15);
    let hash = sp_crypto_hashing::blake2_256(&wasm);
    #[expect(
        clippy::disallowed_methods,
        reason = "isolate thread priority mutation to a child thread"
    )]
    std::thread::spawn(move || {
        for _ in 0..2 {
            shukuzo_wasm_form::PeerWeight::below_caller().take().unwrap();
        }
        let form = executor.worker_form(&hash, move || Ok(Arc::from(wasm))).unwrap();
        drop(form.wait(None).unwrap());
    })
    .join()
    .unwrap();
}

#[test]
fn background_compiles_run_below_their_caller() {
    let nice = || shukuzo_platform::process::thread_nice().unwrap();
    let weight = shukuzo_wasm_form::PeerWeight::below_caller();
    assert!(crate::form::pool(1, weight).unwrap().is_none());
    let threads = crate::form::pool(3, weight).unwrap().unwrap();
    let lowered = (nice() + 10).min(shukuzo_platform::process::MAX_NICE);
    assert_eq!(threads.broadcast(|_| nice()), [lowered; 3]);
}

#[test]
fn an_advanced_form_compiles_before_those_that_wait() {
    let executor = Executor::try_new(2, NonZeroU32::MIN, NonZeroU32::MIN, None).unwrap();
    let (loaded, order) = mpsc::channel();
    let (release, wait) = mpsc::sync_channel(1);
    let running = executor
        .worker_form(&[0; 32], move || {
            wait.recv_timeout(DEADLINE).unwrap();
            Ok(Arc::from(tagged(0)))
        })
        .unwrap();
    let forms = [1, 2, 3].map(|tag: u8| {
        let loaded = loaded.clone();
        executor
            .worker_form(&[tag; 32], move || {
                loaded.send(tag).unwrap();
                Ok(Arc::from(tagged(u32::from(tag))))
            })
            .unwrap()
    });
    executor.advance(&forms[2]);
    release.send(()).unwrap();
    for form in forms.iter().chain([&running]) {
        drop(form.wait(None).unwrap());
    }
    drop(loaded);
    assert_eq!(order.iter().next(), Some(3));
}

#[test]
fn compiler_panic_fails_in_flight_and_queued_forms() {
    let executor = Executor::try_new(2, NonZeroU32::MIN, NonZeroU32::MIN, None).unwrap();
    let (started, running) = mpsc::sync_channel(1);
    let (release, wait) = mpsc::sync_channel(1);
    let panicking = executor
        .worker_form(&[9; 32], move || {
            started.send(()).unwrap();
            wait.recv_timeout(DEADLINE).unwrap();
            panic!("simulated compiler panic");
        })
        .unwrap();
    running.recv_timeout(DEADLINE).unwrap();
    let queued = executor.worker_form(&[10; 32], || Ok(Arc::from(tagged(10)))).unwrap();
    release.send(()).unwrap();
    for form in [panicking, queued] {
        let Err(error) = form.wait(None) else { panic!("compiled after compiler panic") };
        assert!(
            matches!(&error, FormError::MissingForm(source) if format!("{source}").contains("runtime compiler stopped")),
            "{error}"
        );
    }
    let after = executor.worker_form(&[11; 32], || Ok(Arc::from(tagged(11))));
    assert!(after.is_err());
}
