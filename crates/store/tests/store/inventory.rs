//! The host functions every kept `:code` blob imports, which the executing tuple must provide.

use crate::support::executor;
use sc_executor_common::runtime_blob::RuntimeBlob;
use shukuzo_executor::MissingImports;
use shukuzo_store::runtime::HostFunctions;
use shukuzo_test_utils::vectors::protected;
use sp_state_machine::BasicExternalities;
use sp_wasm_interface::HostFunctions as _;
use std::collections::BTreeSet;
use wasmparser::{Parser, Payload, TypeRef};

/// The function imports of a `:code` value, as `module:name`.
fn imports(code: &[u8]) -> BTreeSet<String> {
    let wasm =
        sp_maybe_compressed_blob::decompress(code, sp_maybe_compressed_blob::CODE_BLOB_BOMB_LIMIT)
            .unwrap();
    let mut imports = BTreeSet::new();
    for payload in Parser::new(0).parse_all(&wasm) {
        if let Payload::ImportSection(section) = payload.unwrap() {
            for import in section.into_imports() {
                let import = import.unwrap();
                if let TypeRef::Func(_) = import.ty {
                    let _ = imports.insert(format!("{}:{}", import.module, import.name));
                }
            }
        }
    }
    imports
}

/// Calls `export` of `code` on an executor of `HostFunctions` that refuses missing host functions.
fn call(code: &[u8], export: &str) -> Result<Vec<u8>, Box<sc_executor::error::Error>> {
    executor().uncached_call(
        RuntimeBlob::uncompress_if_needed(code).unwrap(),
        &mut BasicExternalities::new_empty(),
        MissingImports::Reject,
        export,
        &[],
    )
}

/// Every kept `:code` blob: the protected recorded runtime, checked against its hash, and
/// the Finney chain spec's genesis code and code substitutes.
fn kept() -> Vec<Vec<u8>> {
    let blob = protected("shapes/finney/runtime.code");
    assert_eq!(
        hex::encode(sp_crypto_hashing::blake2_256(&blob)),
        "2cd343bec81ad88125ebc68a76e176fb566da800dabc0c2421a10bd6ff90f189"
    );
    let mut blobs = vec![blob];
    let spec = shukuzo_test_support::spec::finney_source();
    let substitutes = spec["codeSubstitutes"].as_object().unwrap().values();
    for code in core::iter::once(&spec["genesis"]["raw"]["top"]["0x3a636f6465"]).chain(substitutes)
    {
        blobs.push(hex::decode(code.as_str().unwrap().strip_prefix("0x").unwrap()).unwrap());
    }
    blobs
}

/// Every kept blob, Finney's genesis code with its `frame-benchmarking` imports among them,
/// imports only `HostFunctions` and instantiates on an executor of them, which refuses a blob
/// importing anything else with the import named.
#[test]
fn executing_tuple_runs_every_kept_runtime() {
    let tuple: BTreeSet<_> = HostFunctions::host_functions()
        .iter()
        .map(|function| format!("env:{}", function.name()))
        .collect();
    let kept = kept();
    assert!(
        kept.iter()
            .any(|blob| hex::encode(sp_crypto_hashing::blake2_256(blob)).starts_with("47f71cea"))
    );
    for blob in &kept {
        let missing: Vec<_> = imports(blob).difference(&tuple).cloned().collect();
        assert!(missing.is_empty(), "{missing:?}");
        let _ = call(blob, "Core_version").unwrap();
    }

    let synthetic = wat::parse_str(
        r#"(module
        (import "env" "ext_absent_version_1" (func $absent))
        (memory (export "memory") 2)
        (global (export "__heap_base") i32 (i32.const 65536))
        (func (export "Core_version") (param i32 i32) (result i64)
            call $absent
            i64.const 0))"#,
    )
    .unwrap();
    let refused = call(&synthetic, "Core_version").unwrap_err();
    assert!(refused.to_string().contains("'env:ext_absent_version_1'"), "{refused}");
}

/// The executing tuple is Subtensor's, function for function: the store declares the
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
    assert_eq!(signatures(HostFunctions::host_functions()), subtensor);
}
