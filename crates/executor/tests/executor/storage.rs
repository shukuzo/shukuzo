use std::borrow::Cow;

use parity_scale_codec::Encode as _;
use sc_executor::error::Error;
use sp_core::storage::{StateVersion, Storage};
use sp_core::traits::{CallContext, CodeExecutor, WrappedRuntimeCode};
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::{
    Backend as _, BasicExternalities, Ext, OverlayedChanges, StateMachine, TrieBackendBuilder,
};

use crate::wasm::code;

fn module(heap_base: u32, body: &str) -> Vec<u8> {
    crate::wasm::runtime(&[
        r#"(import "env" "ext_storage_get_version_1" (func $get (param i64) (result i64)))"#,
        r#"(import "env" "ext_storage_set_version_1" (func $set (param i64 i64)))"#,
        r#"(import "env" "ext_allocator_malloc_version_1" (func $malloc (param i32) (result i32)))"#,
        crate::wasm::MEMORY,
        &format!(r#"(global (export "__heap_base") i32 (i32.const {heap_base}))"#),
        r#"(data (i32.const 0) "abcdef")"#,
        &format!(r#"(func (export "run") (param i32 i32) (result i64) {body})"#),
    ])
}

fn answer<E: CodeExecutor<Error = Error>>(
    executor: &E,
    wasm: &[u8],
    storage: Storage,
) -> (Result<Vec<u8>, Error>, Storage) {
    let fetcher = WrappedRuntimeCode(Cow::Borrowed(wasm));
    let code = code(&fetcher, Some(0));
    let mut ext = BasicExternalities::new(storage);
    let result = executor.call(&mut ext, &code, "run", &[], CallContext::Onchain).0;
    (result, ext.into_storages())
}

fn compare(wasm: &[u8], storage: Storage) -> (Result<Vec<u8>, Error>, Storage) {
    let sdk = answer(&crate::sdk(), wasm, storage.clone());
    let ours = answer(&crate::ours(), wasm, storage);
    assert_eq!(
        ours.0.as_ref().map_err(|error| format!("{error:?}")),
        sdk.0.as_ref().map_err(|error| format!("{error:?}"))
    );
    assert_eq!(ours.1.top, sdk.1.top);
    assert_eq!(ours.1.children_default, sdk.1.children_default);
    ours
}

#[test]
fn storage_get_bytes_and_pointers_answer_as_the_sdk() {
    let get = module(1024, "(call $get (i64.const 0x600000000))");
    let pointers = module(
        1024,
        "(i64.store (i32.const 64) (call $get (i64.const 0x600000000)))
        (i32.store (i32.const 72) (call $malloc (i32.const 8)))
        (i64.const 0xc00000040)",
    );
    for length in [None, Some(0), Some(1), Some(63), Some(64), Some(16383), Some(16384)] {
        let value = length.map(|length| vec![0xA5; length]);
        let mut storage = Storage::default();
        if let Some(value) = &value {
            let _ = storage.top.insert(b"abcdef".to_vec(), value.clone());
        }
        let encoded = value.encode();
        let (bytes, unchanged) = compare(&get, storage.clone());
        assert_eq!(bytes.expect("get"), encoded);
        assert_eq!(unchanged.top, storage.top);
        let (bytes, _) = compare(&pointers, storage);
        let bytes = bytes.expect("pointers");
        let returned = u64::from_le_bytes(bytes[..8].try_into().expect("fat pointer"));
        assert_eq!(returned, sp_runtime_interface::pack_ptr_and_len(1048, encoded.len() as u32));
    }
    let end = module(1024, "(call $get (i64.const 65536))");
    let mut storage = Storage::default();
    let _ = storage.top.insert(Vec::new(), Vec::new());
    assert_eq!(
        compare(&end, storage).0.expect("empty key at the memory end"),
        Some(Vec::<u8>::new()).encode()
    );
    let overlapping = module(
        1024,
        "(i32.store (i32.const 1040) (i32.const 0x64636261))
        (i32.store16 (i32.const 1044) (i32.const 0x6665))
        (call $get (i64.const 0x600000410))",
    );
    let mut storage = Storage::default();
    let _ = storage.top.insert(b"abcdef".to_vec(), b"value".to_vec());
    assert_eq!(
        compare(&overlapping, storage).0.expect("key read before allocating"),
        Some(b"value".to_vec()).encode()
    );
}

#[test]
fn storage_set_overlapping_inputs_answer_as_the_sdk() {
    let bytes = b"abcdef";
    for (key, value, expected_key, expected_value) in [
        (0x400000000_u64, 0x400000002_u64, &bytes[..4], &bytes[2..]),
        (0, 0, &b""[..], &b""[..]),
        (65536, 65536, &b""[..], &b""[..]),
        (0x600000000, 0x600000000, &bytes[..], &bytes[..]),
        (0x100000000, 0x600000000, &bytes[..1], &bytes[..]),
    ] {
        let wasm = module(
            1024,
            &format!("(call $set (i64.const {key}) (i64.const {value})) (i64.const 0x600000000)"),
        );
        let (result, storage) = compare(&wasm, Storage::default());
        assert_eq!(result.expect("set"), bytes);
        assert_eq!(storage.top, [(expected_key.to_vec(), expected_value.to_vec())].into());
    }
}

#[test]
fn storage_pointer_refusals_answer_as_the_sdk_in_argument_order() {
    for (body, argument, method) in [
        ("(call $get (i64.const 0x2ffffffff))", "key", "get"),
        ("(call $get (i64.const 0xffffffff))", "key", "get"),
        ("(call $set (i64.const 0x2ffffffff) (i64.const 0x2ffffffff)) (i64.const 0)", "key", "set"),
        (
            "(call $set (i64.const 0x600000000) (i64.const 0x2ffffffff)) (i64.const 0)",
            "value",
            "set",
        ),
    ] {
        let (result, storage) = compare(&module(1024, body), Storage::default());
        let error = format!("{:?}", result.expect_err("invalid pointer"));
        assert!(
            error.contains(&format!(
                "memory read is out of bounds: could not marshal the '{argument}' argument through the WASM FFI boundary while executing '{method}' from interface 'Storage'"
            )),
            "{error}"
        );
        assert!(storage.top.is_empty());
    }
}

#[test]
fn storage_get_allocation_refusals_answer_as_the_sdk() {
    let body = "(call $get (i64.const 0x600000000))";
    let (result, _) = compare(&module(65520, body), Storage::default());
    let error = format!("{:?}", result.expect_err("the input filled the heap"));
    assert!(error.contains("Allocator ran out of space"), "{error}");
    let invalid = "(call $get (i64.const 0x2ffffffff))";
    let (result, _) = compare(&module(65520, invalid), Storage::default());
    let error = format!("{:?}", result.expect_err("the key is read before allocating"));
    assert!(error.contains("could not marshal the 'key' argument"), "{error}");
}

#[track_caller]
fn check_host_panic<E: CodeExecutor<Error = Error>>(executor: &E) -> String {
    let wasm = crate::wasm::runtime(&[
        r#"(import "env" "ext_storage_get_version_1" (func $get (param i64) (result i64)))"#,
        r#"(import "env" "ext_storage_set_version_1" (func $set (param i64 i64)))"#,
        crate::wasm::MEMORY,
        crate::wasm::HEAP_BASE,
        r#"(data (i32.const 0) "abcdefstaged")
        (func (export "run") (param i32 i32) (result i64)
            (call $get (i64.const 0x600000000)))
        (func (export "stage_then_read") (param i32 i32) (result i64)
            (call $set (i64.const 0x600000006) (i64.const 0x600000000))
            (i32.store8 (i32.const 0) (i32.const 0))
            (call $get (i64.const 0x600000000)))"#,
    ]);
    let fetcher = WrappedRuntimeCode(Cow::Borrowed(&wasm));
    let code = code(&fetcher, Some(0));

    let mut healthy = sp_state_machine::new_in_mem::<BlakeTwo256>();
    let value = Vec::from(*b"value");
    healthy.insert([(None, vec![(Vec::from(*b"abcdef"), Some(value.clone()))])], StateVersion::V1);
    let root = *healthy.root();
    let missing =
        TrieBackendBuilder::new(healthy.backend_storage(), sp_core::H256::repeat_byte(1)).build();
    let refusal = {
        let mut overlay = OverlayedChanges::default();
        let mut ext = Ext::new(&mut overlay, &missing, None);
        let result = {
            // The SDK's corrupt-read assertion forces the hook to abort. The check isolates the
            // executor's unwinding; the store tests exercise root refusal under the stock hook.
            let _guard = sp_panic_handler::AbortGuard::never_abort();
            executor.call(&mut ext, &code, "stage_then_read", &[], CallContext::Onchain).0
        };
        assert_eq!(overlay.storage(b"staged"), Some(Some(b"abcdef".as_slice())));
        result.expect_err("the storage root has no trie node")
    };

    let Error::AbortedDueToTrap(trap) = &refusal else {
        panic!("expected the SDK host-panic trap, got {refusal:?}");
    };
    assert!(trap.message.starts_with("host code panicked while being called by the runtime: "));
    assert!(trap.message.contains("Externalities not allowed to fail within runtime"));
    assert!(trap.backtrace.is_some());
    assert!(sp_externalities::with_externalities(|_| ()).is_none());
    assert_eq!(*healthy.root(), root);
    assert_eq!(healthy.storage(b"staged").expect("read committed storage"), None);

    let mut overlay = OverlayedChanges::default();
    let mut ext = Ext::new(&mut overlay, &healthy, None);
    let answer = executor.call(&mut ext, &code, "run", &[], CallContext::Onchain).0;
    assert_eq!(answer.expect("same runtime after the failed call"), Some(value).encode());
    format!("{refusal:?}")
}

#[test]
fn storage_reads_panicking_in_externalities_answer_as_the_sdk() {
    let sdk = check_host_panic(&crate::sdk());
    assert_eq!(check_host_panic(&crate::ours()), sdk);
}

#[test]
fn benchmark_storage_functions_end_the_call_and_keep_its_changes() {
    for name in ["wipe_db", "commit_db"] {
        let wasm = crate::wasm::runtime(&[
            r#"(import "env" "ext_storage_set_version_1" (func $set (param i64 i64)))"#,
            &format!(r#"(import "env" "ext_benchmarking_{name}_version_1" (func $end))"#),
            crate::wasm::MEMORY,
            crate::wasm::HEAP_BASE,
            r#"(data (i32.const 0) "abcdef")
            (func (export "run") (param i32 i32) (result i64)
                (call $set (i64.const 0x600000000) (i64.const 0x600000000))
                (call $end)
                (i64.const 0))"#,
        ]);
        let fetcher = WrappedRuntimeCode(Cow::Borrowed(&wasm));
        let state = sp_state_machine::new_in_mem::<BlakeTwo256>();
        let mut overlay = OverlayedChanges::default();
        let error = StateMachine::new(
            &state,
            &mut overlay,
            &crate::ours(),
            "run",
            &[],
            &mut sp_externalities::Extensions::default(),
            &code(&fetcher, Some(0)),
            CallContext::Onchain,
        )
        .execute()
        .expect_err("no benchmark runs");
        assert!(error.to_string().contains(&format!("`{name}` is available only in a benchmark")));
        assert_eq!(overlay.storage(b"abcdef"), Some(Some(b"abcdef".as_slice())));
    }
}
