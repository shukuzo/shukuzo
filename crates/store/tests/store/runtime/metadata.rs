use shukuzo_test_support::runtime::executor;

use frame_metadata::RuntimeMetadataPrefixed;
use parity_scale_codec::{DecodeAll as _, Encode as _};
use scale_info::MetaType;

use shukuzo_store::runtime::Code;
use shukuzo_store::{ErrorKind, StoreError};
use shukuzo_test_utils::vectors::protected;
use sp_core::OpaqueMetadata;
use sp_runtime_interface::pack_ptr_and_len;
use sp_version::RuntimeVersion;
use sp_wasm_interface::{HostFunctions as _, ValueType};
use std::borrow::Cow;
use std::collections::BTreeMap;

fn bytes(data: &[u8]) -> String {
    data.iter().map(|byte| format!("\\{byte:02x}")).collect()
}

pub(crate) fn module(
    api: u32,
    versions: &[u32],
    metadata: &[u8],
    imports: &str,
    body: &str,
) -> Vec<u8> {
    let version = RuntimeVersion {
        spec_name: "generated".into(),
        impl_name: "generated".into(),
        authoring_version: 1,
        spec_version: 17,
        impl_version: 1,
        apis: Cow::Owned(vec![
            (sp_crypto_hashing::blake2_64(b"Core"), 4),
            (sp_crypto_hashing::blake2_64(b"Metadata"), api),
        ]),
        transaction_version: 1,
        system_version: 1,
    }
    .encode();
    let versions = versions.encode();
    let opaque = OpaqueMetadata::new(metadata.to_vec());
    let metadata = if api == 2 { Some(opaque).encode() } else { opaque.encode() };
    let exports = if api == 2 {
        format!(
            r#"
        (func (export "Metadata_metadata_versions") (param i32 i32) (result i64)
            i64.const {})
        (func (export "Metadata_metadata_at_version") (param i32 i32) (result i64)
            {body}
            local.get 0 i32.load i32.const 16 i32.ne if unreachable end
            i64.const {})"#,
            pack_ptr_and_len(4_096, versions.len() as u32),
            pack_ptr_and_len(8_192, metadata.len() as u32)
        )
    } else {
        format!(
            r#"(func (export "Metadata_metadata") (param i32 i32) (result i64) {body} i64.const {})"#,
            pack_ptr_and_len(8_192, metadata.len() as u32)
        )
    };
    wat::parse_str(format!(
        r#"(module
        {imports}
        (memory (export "memory") 2)
        (global (export "__heap_base") i32 (i32.const 65536))
        (data (i32.const 0) "{}")
        (data (i32.const 4096) "{}")
        (data (i32.const 8192) "{}")
        (func (export "Core_version") (param i32 i32) (result i64)
            i64.const {})
        {exports})"#,
        bytes(&version),
        bytes(&versions),
        bytes(&metadata),
        pack_ptr_and_len(0, version.len() as u32)
    ))
    .unwrap()
}

fn metadata() -> Vec<u8> {
    let ty = MetaType::new::<()>();
    let metadata = frame_metadata::v16::RuntimeMetadataV16::new(
        vec![],
        frame_metadata::v16::ExtrinsicMetadata {
            versions: vec![4],
            address_ty: ty,
            call_ty: ty,
            signature_ty: ty,
            transaction_extensions_by_version: BTreeMap::new(),
            transaction_extensions: vec![],
        },
        vec![],
        frame_metadata::v16::OuterEnums { call_enum_ty: ty, event_enum_ty: ty, error_enum_ty: ty },
        frame_metadata::v16::CustomMetadata { map: BTreeMap::new() },
    );
    RuntimeMetadataPrefixed::from(metadata).encode()
}

#[test]
fn metadata_negotiation_uses_the_declared_api() {
    let metadata = metadata();
    for api in [1, 2] {
        let wasm = module(api, &[14, u32::MAX, 16, 15], &metadata, "", "");

        let code = Code::new(&wasm, &executor()).unwrap();
        assert_eq!(code.version().spec_version, 17);

        assert_eq!(code.metadata().unwrap().original().encode(), metadata);
    }
    for api in [0, 3] {
        let wasm = module(api, &[16], &metadata, "", "");

        let code = Code::new(&wasm, &executor()).unwrap();
        assert!(
            matches!(metadata_of(&code), Err(error) if error.kind() == ErrorKind::Source && matches!(error, StoreError::UnsupportedMetadata))
        );
    }
    let wasm = module(2, &[13, 17, u32::MAX], &metadata, "", "");

    let code = Code::new(&wasm, &executor()).unwrap();
    assert!(
        matches!(metadata_of(&code), Err(error) if error.kind() == ErrorKind::Source && matches!(error, StoreError::UnsupportedMetadata))
    );
    let mut trailing = metadata.clone();
    trailing.push(1);
    let wasm = module(1, &[], &trailing, "", "");

    let code = Code::new(&wasm, &executor()).unwrap();
    let error = metadata_of(&code).err().unwrap();
    assert_eq!(error.kind(), ErrorKind::Source);
    assert!(
        matches!(
            &error,
            StoreError::InvalidScale(shukuzo_core::scale::ScaleError::UnexpectedBytes { count: 1 })
        ),
        "{error:?}"
    );
    assert!(
        shukuzo_core::error::report(&error).contains("SCALE value is followed by 1 trailing bytes")
    );
    let mut invalid = metadata;
    invalid[0] = 0;
    let wasm = module(1, &[], &invalid, "", "");

    let code = Code::new(&wasm, &executor()).unwrap();
    assert!(
        matches!(metadata_of(&code), Err(error) if error.kind() == ErrorKind::Source && matches!(error, StoreError::Decode(_)))
    );
}

/// The metadata call runs on the process's one executor, which links every SDK storage function,
/// over empty externalities: a runtime calling one reaches it and reads the empty state, so the
/// call fails only on its own answer and names no import.
#[test]
fn metadata_call_sees_only_empty_state() {
    let functions = <(
        sp_io::storage::HostFunctions,
        sp_io::default_child_storage::HostFunctions,
    )>::host_functions();
    assert!(!functions.is_empty());
    for function in functions {
        let signature = function.signature();
        let name = function.name();
        let mut params = String::new();
        let mut body = String::new();
        for value in signature.args.iter() {
            let ty = match value {
                ValueType::I32 => "i32",
                ValueType::I64 => "i64",
                ValueType::F32 => "f32",
                ValueType::F64 => "f64",
            };
            params.push_str(&format!(" (param {ty})"));
            body.push_str(&format!(" {ty}.const 0"));
        }
        let result = match signature.return_value {
            Some(ValueType::I32) => " (result i32)",
            Some(ValueType::I64) => " (result i64)",
            Some(ValueType::F32) => " (result f32)",
            Some(ValueType::F64) => " (result f64)",
            None => "",
        };
        let imports = format!(r#"(import "env" "{name}" (func $forbidden {params} {result}))"#);
        body.push_str(" call $forbidden");
        if signature.return_value.is_some() {
            body.push_str(" drop");
        }
        let wasm = module(1, &[], &[], &imports, "");
        let _ = Code::new(&wasm, &executor()).unwrap();
        let wasm = module(1, &[], &[], &imports, &body);

        let code = Code::new(&wasm, &executor()).unwrap();
        let error = metadata_of(&code).err().unwrap();
        assert_eq!(error.kind(), ErrorKind::Source, "{error:?}");
        assert!(!shukuzo_core::error::report(&error).contains(name), "{error}");
    }
}

#[test]
fn metadata_call_is_stateless() {
    let manifest_bytes = protected("runtime/metadata.json");
    let manifest: serde_json::Value = serde_json::from_slice(&manifest_bytes).unwrap();
    let version_bytes = protected("runtime/version.json");
    let versions: serde_json::Value = serde_json::from_slice(&version_bytes).unwrap();
    for record in manifest["records"].as_array().unwrap() {
        let hash = record["code_hash"].as_str().unwrap();
        let blob = protected(format!("runtime/{hash}.blob"));
        let expected = protected(format!("runtime/{hash}.metadata"));
        assert_eq!(hex::encode(sp_crypto_hashing::blake2_256(&blob)), hash);
        assert_eq!(
            hex::encode(sp_crypto_hashing::blake2_256(&expected)),
            record["hash"].as_str().unwrap()
        );

        let code = Code::new(&blob, &executor()).unwrap();
        let version = versions["records"]
            .as_array()
            .unwrap()
            .iter()
            .find(|version| version["code_hash"].as_str() == Some(hash))
            .unwrap();
        let encoded = hex::decode(version["version"].as_str().unwrap()).unwrap();
        assert_eq!(code.version(), &RuntimeVersion::decode_all(&mut &encoded[..]).unwrap());
        assert_eq!(code.version().spec_name.as_ref(), record["spec_name"].as_str().unwrap());
        assert_eq!(
            u64::from(code.version().spec_version),
            record["spec_version"].as_u64().unwrap()
        );
        assert_eq!(
            u64::from(code.version().system_version),
            record["system_version"].as_u64().unwrap()
        );
        let result = code.metadata().unwrap();
        assert_eq!(result.original().encode(), expected);
        assert_eq!(result.identity(), sp_crypto_hashing::blake2_256(&expected));
    }
    let relay_bytes = protected("chain/polkadot/relay.json");
    let relay: serde_json::Value = serde_json::from_slice(&relay_bytes).unwrap();
    let relay_hash = relay["code_hash"].as_str().unwrap();
    let blob = protected(format!("runtime/{relay_hash}.blob"));
    let expected = protected(format!("runtime/{relay_hash}.metadata"));
    assert_eq!(hex::encode(sp_crypto_hashing::blake2_256(&blob)), relay_hash);
    assert_eq!(
        hex::encode(sp_crypto_hashing::blake2_256(&expected)),
        relay["metadata_hash"].as_str().unwrap()
    );

    let code = Code::new(&blob, &executor()).unwrap();
    assert_eq!(u64::from(code.version().spec_version), relay["spec_version"].as_u64().unwrap());
    assert_eq!(code.metadata().unwrap().original().encode(), expected);

    let genesis_bytes = protected("chain/asset-hub/runtimes.json");
    let genesis: serde_json::Value = serde_json::from_slice(&genesis_bytes).unwrap();
    for runtime in genesis.as_array().unwrap() {
        let hash = runtime["code_hash"].as_str().unwrap();
        let blob = protected(format!("runtime/{hash}.blob"));
        assert_eq!(hex::encode(sp_crypto_hashing::blake2_256(&blob)), hash);
        assert_eq!(
            hex::encode(sp_crypto_hashing::sha2_256(&blob)),
            runtime["sha256"].as_str().unwrap()
        );

        let code = Code::new(&blob, &executor()).unwrap();
        assert_ne!(code.metadata().unwrap().original().encode(), Vec::<u8>::new());
    }
    let blob = protected("shapes/finney/runtime.code");
    let expected = protected("shapes/finney/metadata.scale");

    let code = Code::new(&blob, &executor()).unwrap();
    assert_eq!(
        hex::encode(code.hash()),
        "2cd343bec81ad88125ebc68a76e176fb566da800dabc0c2421a10bd6ff90f189"
    );
    let result = code.metadata().unwrap();
    assert_eq!(result.original().encode(), expected);
    assert_eq!(result.identity(), sp_crypto_hashing::blake2_256(&expected));
    assert_eq!(result.original().1.version(), 16);
    assert_eq!(code.version().spec_version, 447);
}

#[test]
fn metadata_negotiation_refuses_a_different_returned_version() {
    let ty = MetaType::new::<()>();
    let returned = RuntimeMetadataPrefixed::from(frame_metadata::v14::RuntimeMetadataV14::new(
        Vec::new(),
        frame_metadata::v14::ExtrinsicMetadata { ty, version: 4, signed_extensions: Vec::new() },
        ty,
    ))
    .encode();
    let decoded = RuntimeMetadataPrefixed::decode_all(&mut returned.as_slice()).unwrap();
    assert_eq!(decoded.1.version(), 14);
    let legacy = Code::new(&module(1, &[], &returned, "", ""), &executor()).unwrap();
    assert_eq!(legacy.metadata().unwrap().original().encode(), returned);
    let matching = metadata();
    let code = Code::new(&module(2, &[16], &matching, "", ""), &executor()).unwrap();
    assert_eq!(code.metadata().unwrap().original().encode(), matching);
    let code = Code::new(&module(2, &[16], &returned, "", ""), &executor()).unwrap();
    let error = metadata_of(&code).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Source);
    assert!(matches!(error, StoreError::UnsupportedMetadata), "{error:?}");
}

fn metadata_of(code: &Code) -> Result<shukuzo_store::runtime::Metadata, StoreError> {
    code.metadata()
}
