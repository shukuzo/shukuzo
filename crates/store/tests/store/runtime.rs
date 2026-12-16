use core::assert_matches;
use std::path::Path;

use parity_scale_codec::{DecodeAll as _, Encode as _};
use sc_executor_common::runtime_blob::RuntimeBlob;
use shukuzo_executor::Executor;
use shukuzo_store::runtime::Code;
use shukuzo_store::{ErrorKind, StoreError};
use shukuzo_test_support::runtime::executor;
use sp_core::traits::{CallContext, CodeExecutor as _, RuntimeCode, WrappedRuntimeCode};
use sp_state_machine::BasicExternalities;
use sp_version::RuntimeVersion;

mod metadata;

#[test]
fn runtime_code_has_one_identity_and_blob_limit() {
    let wasm = metadata::module(1, &[], &[], "", "");
    let compressed = sp_maybe_compressed_blob::compress(&wasm, 1_048_576).unwrap();
    let executor = executor();
    for blob in [&wasm, &compressed] {
        let code = Code::try_new(blob, &executor).unwrap();
        assert_eq!(code.hash(), sp_crypto_hashing::blake2_256(blob));
        assert_eq!(code.blob(), blob);
        assert_eq!(code.version().spec_version, 17);
    }

    let oversized = vec![0; sp_maybe_compressed_blob::CODE_BLOB_BOMB_LIMIT + 1];
    let bomb = sp_maybe_compressed_blob::compress(&oversized, oversized.len()).unwrap();
    assert!(
        matches!(new(&bomb, &executor), Err(error) if error.kind() == ErrorKind::Source && matches!(error, StoreError::Decompress(sp_maybe_compressed_blob::Error::PossibleBomb)))
    );
    assert!(
        matches!(new(&compressed[..8], &executor), Err(error) if error.kind() == ErrorKind::Source && matches!(error, StoreError::Decompress(sp_maybe_compressed_blob::Error::Invalid)))
    );
    assert!(
        matches!(new(b"invalid wasm", &executor), Err(error) if error.kind() == ErrorKind::Source && matches!(error, StoreError::CreateRuntime(_)))
    );
}

#[test]
fn embedded_version_equals_core_version() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut paths = std::fs::read_dir(root.join("vectors/runtime"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|extension| extension == "blob"))
        .collect::<Vec<_>>();
    paths.push(root.join("vectors/shapes/finney/runtime.code"));
    paths.sort();
    assert_matches!(paths.as_slice(), [_, ..]);
    let executor = executor();
    let mut embedded = 0;
    let mut without_section = 0;
    for path in paths {
        let blob = std::fs::read(&path).unwrap();
        let hash = sp_crypto_hashing::blake2_256(&blob);
        let version =
            sc_executor::read_embedded_version(&RuntimeBlob::uncompress_if_needed(&blob).unwrap())
                .unwrap();
        let bytes = executor
            .call(
                &mut BasicExternalities::new_empty(),
                &RuntimeCode {
                    code_fetcher: &WrappedRuntimeCode(blob.as_slice().into()),
                    hash: hash.to_vec(),
                    heap_pages: None,
                },
                "Core_version",
                &[],
                CallContext::Offchain,
            )
            .0
            .unwrap();
        let called = RuntimeVersion::decode_all(&mut &bytes[..]).unwrap();
        // reason: `Code::try_new` reads the embedded section where one exists, so its equality with
        // `Core_version` covers both kinds of blob.
        if version.is_some() {
            embedded += 1;
        } else {
            without_section += 1;
        }
        let code = Code::try_new(&blob, &executor).unwrap();
        assert_eq!(code.version().encode(), called.encode(), "{}", path.display());
    }
    assert!(embedded > 0);
    assert!(without_section > 0);
}

#[test]
fn blob_without_version_section_falls_back() {
    let executor = executor();
    let wasm = metadata::module(1, &[], &[], "", "");
    assert!(
        sc_executor::read_embedded_version(&RuntimeBlob::new(&wasm).unwrap()).unwrap().is_none()
    );
    let code = Code::try_new(&wasm, &executor).unwrap();
    assert_eq!(code.version().spec_version, 17);
    let version = code.version().clone();
    let trapped = shukuzo_test_support::runtime::trapping();
    assert!(
        matches!(new(&trapped, &executor), Err(error) if error.kind() == ErrorKind::Source && matches!(error, StoreError::CallRuntime(_)))
    );
    let embedded = sp_version::embed::embed_runtime_version(&trapped, version.clone()).unwrap();
    let code = Code::try_new(&embedded, &executor).unwrap();
    assert_eq!(code.version().encode(), version.encode());
}

#[test]
fn runtime_heap_refuses_oversized_allocation() {
    let executor = Executor::try_new(
        0,
        core::num::NonZeroU32::new(64).unwrap(),
        core::num::NonZeroU32::new(4).unwrap(),
        Some(&shukuzo_test_support::runtime::executor_cache()),
    )
    .unwrap();
    let wasm = metadata::module(
        1,
        &[],
        &[],
        r#"(import "env" "ext_allocator_malloc_version_1" (func $malloc (param i32) (result i32)))"#,
        "i32.const 1048576 call $malloc drop",
    );

    let code = Code::try_new(&wasm, &executor).unwrap();
    let error = code.metadata().err().unwrap();
    assert_eq!(error.kind(), ErrorKind::Source);
    assert!(matches!(&error, StoreError::CallRuntime(_)), "{error:?}");
    assert!(shukuzo_core::error::report(&error).contains("Allocator ran out of space"), "{error}");
    let valid =
        metadata::module(1, &[], &shukuzo_test_support::runtime::empty_metadata().encode(), "", "");
    let code = Code::try_new(&valid, &executor).unwrap();
    let _ = code.metadata().unwrap();
}

#[test]
fn aura_slot_duration_preserves_missing_and_malformed_results() {
    let version = shukuzo_test_support::runtime::version("aura-errors", 1, 1, &[("Core", 4)]);
    for answer in [None, Some(vec![1]), Some(vec![0; 9])] {
        let mut exports = vec![("Core_version", version.encode())];
        if let Some(answer) = answer {
            exports.push(("AuraApi_slot_duration", answer));
        }
        let blob = shukuzo_test_support::runtime::module(&exports);
        let code = Code::try_new(&blob, &executor()).unwrap();
        for _ in 0..2 {
            let error = code.aura_slot_duration().unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Source);
            if exports.len() == 1 {
                assert!(matches!(error, StoreError::CallRuntime(_)), "{error:?}");
                assert!(shukuzo_core::error::report(&error).contains("AuraApi_slot_duration"));
            } else {
                assert!(
                    matches!(
                        error,
                        StoreError::InvalidScale(
                            shukuzo_core::scale::ScaleError::Decode(_)
                                | shukuzo_core::scale::ScaleError::UnexpectedBytes { count: 1 }
                        )
                    ),
                    "the malformed response keeps its codec error: {error:?}"
                );
            }
        }
    }
}

fn new(blob: &[u8], executor: &Executor) -> Result<Code, StoreError> {
    Code::try_new(blob, executor)
}
