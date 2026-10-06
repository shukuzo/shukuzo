use parity_scale_codec::Encode as _;
use sc_executor::error::Error;
use sp_core::storage::Storage;
use sp_core::traits::{CallContext, CodeExecutor, WrappedRuntimeCode};
use sp_state_machine::BasicExternalities;
use std::borrow::Cow;

use crate::wasm::{MEMORY, code, runtime};

mod overlay;

fn module(heap_base: u32, body: &str) -> Vec<u8> {
    runtime(&[
        r#"(import "env" "ext_storage_get_version_1" (func $get (param i64) (result i64)))"#,
        r#"(import "env" "ext_storage_set_version_1" (func $set (param i64 i64)))"#,
        r#"(import "env" "ext_allocator_malloc_version_1" (func $malloc (param i32) (result i32)))"#,
        MEMORY,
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

#[test]
fn storage_reads_panicking_in_externalities_answer_as_the_sdk() {
    let sdk = crate::host_panic::check(&crate::sdk());
    assert_eq!(crate::host_panic::check(&crate::ours()), sdk);
}

#[test]
fn storage_get_overrides_answer_as_the_sdk() {
    type HostFunctions = sp_wasm_interface::ExtendedHostFunctions<
        sp_io::SubstrateHostFunctions,
        overlay::storage::HostFunctions,
    >;
    let wasm = module(1024, "(call $get (i64.const 0x600000000))");
    let mut storage = Storage::default();
    let _ = storage.top.insert(b"abcdef".to_vec(), b"value".to_vec());
    let native =
        BasicExternalities::execute_with_storage(&mut storage, || overlay::storage::get(b"abcdef"));
    assert_eq!(native, None);
    let sdk = answer(&crate::sdk_with::<HostFunctions>(0), &wasm, storage.clone());
    assert_eq!(sdk.0.as_ref().expect("overridden get"), &[0]);
    assert_eq!(sdk.1.top, storage.top);
    let ours =
        answer(&crate::ours_with::<HostFunctions>(0, crate::LIVE, crate::KEPT), &wasm, storage);
    assert_eq!(ours.0.expect("overridden get"), sdk.0.expect("SDK get"));
    assert_eq!(ours.1.top, sdk.1.top);
}

#[test]
fn storage_set_overrides_answer_as_the_sdk() {
    type HostFunctions = sp_wasm_interface::ExtendedHostFunctions<
        sp_io::SubstrateHostFunctions,
        overlay::storage::HostFunctions,
    >;
    let wasm =
        module(1024, "(call $set (i64.const 0x600000000) (i64.const 0x300000000)) (i64.const 0)");
    let mut storage = Storage::default();
    let _ = storage.top.insert(b"abcdef".to_vec(), b"value".to_vec());
    let unchanged = storage.top.clone();
    BasicExternalities::execute_with_storage(&mut storage, || {
        overlay::storage::set(b"abcdef", b"abc");
    });
    assert_eq!(storage.top, unchanged);
    let sdk = answer(&crate::sdk_with::<HostFunctions>(0), &wasm, storage.clone());
    assert_eq!(sdk.0.as_ref().expect("overridden set"), &[0_u8; 0]);
    assert_eq!(sdk.1.top, storage.top);
    let ours =
        answer(&crate::ours_with::<HostFunctions>(0, crate::LIVE, crate::KEPT), &wasm, storage);
    assert_eq!(ours.0.expect("overridden set"), sdk.0.expect("SDK set"));
    assert_eq!(ours.1.top, sdk.1.top);
}
