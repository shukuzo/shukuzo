//! Generated Wasm runtimes: modules whose exports return fixed SCALE bytes, which is all the
//! store, the client and the node ask of a runtime; queue runtimes may also write storage.

use core::num::NonZeroU32;
use std::path::PathBuf;
use std::sync::LazyLock;

use frame_metadata::v14::{
    ExtrinsicMetadata, PalletMetadata, PalletStorageMetadata, RuntimeMetadataV14,
    StorageEntryMetadata, StorageEntryModifier, StorageEntryType,
};
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use parity_scale_codec::Encode as _;
use scale_info::{PortableRegistry, meta_type};
use sp_runtime::generic::UncheckedExtrinsic;
use sp_version::RuntimeVersion;

/// The SDK's on-disk cache of compiled runtimes under the build directory, which every test process
/// of the build reads, so a runtime compiles once per build directory.
pub fn executor_cache() -> PathBuf {
    shukuzo_test_utils::directory::build().0.join("executor")
}

/// The process's executor at `DEFAULT_HEAP_ALLOC_PAGES`, whose clones share its runtime cache and
/// whose compiled runtimes persist in `executor_cache`. It runs the SDK's 64 calls at once and
/// keeps the SDK builder's 4 runtimes (`sc-executor` `executor.rs:109-110`,
/// `sc-executor-wasmtime` `MAX_INSTANCE_COUNT`).
pub fn executor() -> shukuzo_executor::Executor {
    static EXECUTOR: LazyLock<shukuzo_executor::Executor> = LazyLock::new(|| {
        shukuzo_executor::Executor::new(
            sc_executor_common::wasm_runtime::DEFAULT_HEAP_ALLOC_PAGES,
            NonZeroU32::new(64).expect("64 is not zero"),
            NonZeroU32::new(4).expect("4 is not zero"),
            Some(&executor_cache()),
        )
        .expect("the test executor's engine")
    });
    EXECUTOR.clone()
}

/// Main and child writes executed by a generated runtime.
pub type Changes = (Option<sp_storage::ChildInfo>, Vec<(Vec<u8>, Option<Vec<u8>>)>);

/// A module with one export per `(name, bytes)`, each returning its `bytes`.
pub fn module(exports: &[(&str, Vec<u8>)]) -> Vec<u8> {
    build(exports, Write::Changes(&[]), None, None, None)
}

/// Fixed exports and one export selecting its result by the byte at `offset` in its input.
pub fn selecting(
    exports: &[(&str, Vec<u8>)],
    method: &str,
    offset: usize,
    results: &[(u8, Vec<u8>)],
) -> Vec<u8> {
    let mut data = Vec::new();
    let mut put = |bytes: &[u8]| {
        let packed = sp_runtime_interface::pack_ptr_and_len(data.len() as u32, bytes.len() as u32);
        data.extend_from_slice(bytes);
        packed
    };
    let mut functions = String::new();
    for (name, bytes) in exports {
        let packed = put(bytes);
        functions.push_str(&format!(
            r#"(func (export "{name}") (param i32 i32) (result i64) i64.const {packed})"#
        ));
    }
    let mut select = String::new();
    for (byte, result) in results {
        let packed = put(result);
        select.push_str(&format!(
            "(if (i32.eq (local.get $byte) (i32.const {byte})) (then (return (i64.const {packed}))))"
        ));
    }
    let heap = data.len().div_ceil(65536).max(1) * 65536;
    let data: String = data.iter().map(|byte| format!("\\{byte:02x}")).collect();
    wat::parse_str(format!(
        r#"(module
        (memory (export "memory") {pages})
        (global (export "__heap_base") i32 (i32.const {heap}))
        (data (i32.const 0) "{data}") {functions}
        (func (export "{method}") (param $input i32) (param i32) (result i64)
            (local $byte i32)
            (local.set $byte (i32.load8_u (i32.add (local.get $input) (i32.const {offset}))))
            {select} unreachable))"#,
        pages = heap / 65536 + 1,
    ))
    .unwrap()
}

/// Fixed exports and calls that return their answer only for the exact supplied input.
pub fn checking(exports: &[(&str, Vec<u8>)], calls: &[(&str, Vec<u8>, Vec<u8>)]) -> Vec<u8> {
    let mut data = Vec::new();
    let mut put = |bytes: &[u8]| {
        let pointer = data.len();
        data.extend_from_slice(bytes);
        pointer
    };
    let mut functions = String::new();
    for (name, bytes) in exports {
        let pointer = put(bytes);
        let packed = sp_runtime_interface::pack_ptr_and_len(pointer as u32, bytes.len() as u32);
        functions.push_str(&format!(
            r#"(func (export "{name}") (param i32 i32) (result i64) i64.const {packed})"#
        ));
    }
    let mut methods = std::collections::BTreeMap::<&str, String>::new();
    for (method, input, answer) in calls {
        let pointer = put(input);
        let output = put(answer);
        let packed = sp_runtime_interface::pack_ptr_and_len(output as u32, answer.len() as u32);
        methods.entry(method).or_default().push_str(&format!(
            "(if (i32.and (i32.eq (local.get $length) (i32.const {length}))
                (call $equal (local.get $input) (i32.const {pointer}) (i32.const {length})))
                (then (return (i64.const {packed}))))",
            length = input.len(),
        ));
    }
    for (name, body) in methods {
        functions.push_str(&format!(
            r#"(func (export "{name}") (param $input i32) (param $length i32) (result i64)
                {body} unreachable)"#
        ));
    }
    let heap = data.len().div_ceil(65536).max(1) * 65536;
    let data: String = data.iter().map(|byte| format!("\\{byte:02x}")).collect();
    wat::parse_str(format!(
        r#"(module
        (memory (export "memory") {pages})
        (global (export "__heap_base") i32 (i32.const {heap}))
        (data (i32.const 0) "{data}") {functions}
        (func $equal (param $left i32) (param $right i32) (param $length i32) (result i32)
            (local $i i32)
            (block $end (loop $compare
                (br_if $end (i32.eq (local.get $i) (local.get $length)))
                (if (i32.ne (i32.load8_u (i32.add (local.get $left) (local.get $i)))
                            (i32.load8_u (i32.add (local.get $right) (local.get $i))))
                    (then (return (i32.const 0))))
                (local.set $i (i32.add (local.get $i) (i32.const 1)))
                (br $compare)))
            i32.const 1))"#,
        pages = heap / 65536 + 1,
    ))
    .unwrap()
}

/// The generated queue runtime's `execute_block` writes one exact storage value through the SDK.
pub(crate) fn writing(exports: &[(&str, Vec<u8>)], key: &[u8], value: &[u8]) -> Vec<u8> {
    build(
        exports,
        Write::Changes(&[(None, vec![(key.to_vec(), Some(value.to_vec()))])]),
        None,
        None,
        None,
    )
}

/// `code` with `version` in the `runtime_version` and `runtime_apis` custom sections that
/// `sp_version::runtime_version` and `sp_api::impl_runtime_apis` emit, which the SDK reads instead
/// of calling `Core_version` (`substrate/client/executor/src/wasm_runtime.rs:336-382`).
pub fn embedded(mut code: Vec<u8>, version: &RuntimeVersion) -> Vec<u8> {
    let leb128 = |mut value: usize, bytes: &mut Vec<u8>| loop {
        let low = (value & 0x7F) as u8;
        value >>= 7;
        if value == 0 {
            bytes.push(low);
            break;
        }
        bytes.push(low | 0x80);
    };
    let apis = version
        .apis
        .iter()
        .flat_map(|(id, api)| id.iter().copied().chain(api.to_le_bytes()))
        .collect::<Vec<_>>();
    for (name, payload) in [("runtime_version", version.encode()), ("runtime_apis", apis)] {
        let mut section = Vec::new();
        leb128(name.len(), &mut section);
        section.extend_from_slice(name.as_bytes());
        section.extend(payload);
        code.push(0);
        leb128(section.len(), &mut code);
        code.extend(section);
    }
    code
}

/// Copies a stored four-byte input to the output key during `execute_block`.
pub(crate) fn copying(exports: &[(&str, Vec<u8>)], input: &[u8], output: &[u8]) -> Vec<u8> {
    build(exports, Write::Storage(output, input), None, None, None)
}

pub(crate) enum Write<'a> {
    Changes(&'a [Changes]),
    Storage(&'a [u8], &'a [u8]),
}

pub(crate) fn counting(
    exports: &[(&str, Vec<u8>)],
    write: Option<(&[u8], &[u8])>,
    method: &str,
    target: &str,
) -> Vec<u8> {
    let writes = write
        .map(|(key, value)| (None, vec![(key.to_vec(), Some(value.to_vec()))]))
        .into_iter()
        .collect::<Vec<_>>();
    build(exports, Write::Changes(&writes), None, Some((method, target)), None)
}

/// Exports fixed SCALE results, replaying `writes` and checking the encoded header root when supplied.
pub(crate) fn build(
    exports: &[(&str, Vec<u8>)],
    write: Write<'_>,
    root: Option<(sp_storage::StateVersion, u32)>,
    count: Option<(&str, &str)>,
    read: Option<&str>,
) -> Vec<u8> {
    let mut data = Vec::<u8>::new();
    let mut put = |bytes: &[u8]| {
        let packed = sp_runtime_interface::pack_ptr_and_len(data.len() as u32, bytes.len() as u32);
        data.extend_from_slice(bytes);
        packed
    };
    let target = count.map(|(_, target)| put(target.as_bytes()));
    let mut functions = String::new();
    let executing = match &write {
        Write::Changes(writes) => !writes.is_empty() || root.is_some(),
        Write::Storage(..) => true,
    };
    for (name, bytes) in exports {
        if executing && *name == "Core_execute_block" {
            continue;
        }
        let packed = put(bytes);
        let log = match (count, target) {
            (Some((method, _)), Some(target)) if method == *name => {
                format!("(call $log (i32.const 2) (i64.const {target}) (i64.const {target}))")
            }
            _ => String::new(),
        };
        functions.push_str(&format!(
            r#"(func (export "{name}") (param i32 i32) (result i64) {log} i64.const {packed})"#
        ));
    }
    let mut imports = if executing {
        r#"
        (import "env" "ext_storage_set_version_1" (func $set (param i64 i64)))
        (import "env" "ext_storage_clear_version_1" (func $clear (param i64)))
        (import "env" "ext_storage_exists_version_1" (func $exists (param i64) (result i32)))
        (import "env" "ext_default_child_storage_set_version_1" (func $child_set (param i64 i64 i64)))
        (import "env" "ext_default_child_storage_clear_version_1" (func $child_clear (param i64 i64)))
        (import "env" "ext_storage_root_version_2" (func $root (param i32) (result i64)))"#
    } else {
        ""
    }.to_owned();
    if let Some(method) = read {
        imports.push_str(
            r#"(import "env" "ext_storage_get_version_1" (func $read (param i64) (result i64)))"#,
        );
        functions.push_str(&format!(
            r#"(func (export "{method}") (param $input i32) (param $length i32) (result i64)
                (call $read (i64.or (i64.extend_i32_u (local.get $input))
                    (i64.shl (i64.extend_i32_u (local.get $length)) (i64.const 32)))))"#
        ));
    }
    let mut body = String::new();
    match write {
        Write::Changes(writes) => {
            if root.is_some() {
                let absent = put(&writes[0].1[0].0);
                body.push_str(&format!(
                    "(if (call $exists (i64.const {absent})) (then unreachable))"
                ));
            }
            for (child, changes) in writes {
                let child = child.as_ref().map(|child| put(child.storage_key()));
                for (key, value) in changes {
                    let key = put(key);
                    let value = value.as_ref().map(|value| put(value));
                    body.push_str(&match (child, value) {
                        (None, Some(value)) => format!("(call $set (i64.const {key}) (i64.const {value}))"),
                        (None, None) => format!("(call $clear (i64.const {key}))"),
                        (Some(child), Some(value)) => format!(
                            "(call $child_set (i64.const {child}) (i64.const {key}) (i64.const {value}))"
                        ),
                        (Some(child), None) => {
                            format!("(call $child_clear (i64.const {child}) (i64.const {key}))")
                        }
                    });
                }
            }
        }
        Write::Storage(key, input) => {
            let key = put(key);
            let input = put(input);
            imports.push_str(r#"(import "env" "ext_storage_get_version_1" (func $get (param i64) (result i64)))"#);
            // reason: Some<Vec<u8>> containing four bytes has a two-byte SCALE prefix.
            body.push_str(&format!(
                "(call $set (i64.const {key})
                (i64.or (i64.const 17179869184)
                (i64.extend_i32_u (i32.add (i32.wrap_i64 (call $get (i64.const {input}))) (i32.const 2)))))"
            ));
        }
    }
    if let Some((version, number)) = root {
        let offset = 32 + parity_scale_codec::Compact(number).encoded_size();
        body.push_str(&format!("
            (local.set $root (i32.wrap_i64 (call $root (i32.const {version}))))
            (local.set $expected (i32.add (local.get $input) (i32.const {offset})))
            (loop $compare
                (if (i32.ne (i32.load8_u (i32.add (local.get $root) (local.get $i)))
                            (i32.load8_u (i32.add (local.get $expected) (local.get $i)))) (then unreachable))
                (local.set $i (i32.add (local.get $i) (i32.const 1)))
                (br_if $compare (i32.lt_u (local.get $i) (i32.const 32))))", version=version as u8));
    }
    if executing {
        functions.push_str(&format!(
            r#"(func (export "Core_execute_block") (param $input i32) (param i32) (result i64)
            (local $root i32) (local $expected i32) (local $i i32) {body} i64.const 0)"#
        ));
    }
    let heap = data.len().div_ceil(65536).max(1) * 65536;
    let data: String = data.iter().map(|byte| format!("\\{byte:02x}")).collect();
    wat::parse_str(format!(
        r#"(module {imports} {logging}
        (memory (export "memory") {pages})
        (global (export "__heap_base") i32 (i32.const {heap}))
        (data (i32.const 0) "{data}") {functions})"#,
        pages = heap / 65536 + 1,
        logging = if count.is_some() {
            r#"(import "env" "ext_logging_log_version_1" (func $log (param i32 i64 i64)))"#
        } else {
            ""
        },
    ))
    .unwrap()
}

/// A module whose `Core_version` traps.
pub fn trapping() -> Vec<u8> {
    wat::parse_str(
        r#"(module
        (memory (export "memory") 2)
        (global (export "__heap_base") i32 (i32.const 65536))
        (func (export "Core_version") (param i32 i32) (result i64) unreachable))"#,
    )
    .unwrap()
}

/// A runtime version named `name` that implements `apis`.
pub fn version(
    name: &'static str,
    spec_version: u32,
    system_version: u8,
    apis: &[(&str, u32)],
) -> RuntimeVersion {
    RuntimeVersion {
        spec_name: name.into(),
        impl_name: name.into(),
        authoring_version: 1,
        spec_version,
        impl_version: 1,
        apis: apis
            .iter()
            .map(|(name, version)| (sp_crypto_hashing::blake2_64(name.as_bytes()), *version))
            .collect::<Vec<_>>()
            .into(),
        transaction_version: 1,
        system_version,
    }
}

/// Metadata of `pallets` and the SDK extrinsic whose components are units.
pub fn pallets_metadata(pallets: Vec<PalletMetadata>) -> RuntimeMetadataPrefixed {
    RuntimeMetadataV14::new(
        pallets,
        ExtrinsicMetadata {
            ty: meta_type::<UncheckedExtrinsic<(), (), (), ()>>(),
            version: 4,
            signed_extensions: Vec::new(),
        },
        meta_type::<()>(),
    )
    .into()
}

/// Metadata of no pallets and the SDK extrinsic whose components are units.
pub fn empty_metadata() -> RuntimeMetadataPrefixed {
    pallets_metadata(Vec::new())
}

/// Metadata of no pallets whose type registry is `types`, with type 0 for the extrinsic and the
/// runtime.
pub fn registry_metadata(types: PortableRegistry) -> RuntimeMetadataPrefixed {
    RuntimeMetadataPrefixed(
        frame_metadata::META_RESERVED,
        RuntimeMetadata::V14(RuntimeMetadataV14 {
            types,
            pallets: Vec::new(),
            extrinsic: ExtrinsicMetadata {
                ty: 0.into(),
                version: 4,
                signed_extensions: Vec::new(),
            },
            ty: 0.into(),
        }),
    )
}

/// Metadata of the one pallet `name` at `index`, whose storage `prefix` has the one optional
/// `entry` of type `ty`.
pub fn storage_metadata(
    (name, index): (&'static str, u8),
    prefix: &'static str,
    entry: &'static str,
    ty: StorageEntryType,
) -> RuntimeMetadataPrefixed {
    pallets_metadata(vec![PalletMetadata {
        name,
        storage: Some(PalletStorageMetadata {
            prefix,
            entries: vec![StorageEntryMetadata {
                name: entry,
                modifier: StorageEntryModifier::Optional,
                ty,
                default: Vec::new(),
                docs: Vec::new(),
            }],
        }),
        calls: None,
        event: None,
        constants: Vec::new(),
        error: None,
        index,
    }])
}

/// A runtime that exports its version and `metadata`, which closing types storage with.
pub fn metadata_code(
    spec_version: u32,
    system_version: u8,
    metadata: RuntimeMetadataPrefixed,
) -> Vec<u8> {
    module(&[
        (
            "Core_version",
            version("generated", spec_version, system_version, &[("Core", 4), ("Metadata", 1)])
                .encode(),
        ),
        ("Metadata_metadata", metadata.encode().encode()),
    ])
}
