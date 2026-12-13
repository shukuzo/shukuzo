//! The tracked runtimes under `vectors/runtime` (Finney's, Polkadot's and its
//! asset hub's) through both executors: their versions, read and prepared, and their stateless
//! calls, each the SDK executor's and, for the metadata, the recorded `OpaqueMetadata`'s bytes.

use std::borrow::Cow;

use parity_scale_codec::DecodeAll as _;
use sc_executor::RuntimeVersionOf as _;
use sp_core::traits::{
    CallContext, CodeExecutor as _, ReadRuntimeVersion as _, WrappedRuntimeCode,
};
use sp_state_machine::BasicExternalities;

#[test]
fn tracked_runtimes_answer_as_the_sdk() {
    let sdk = crate::sdk();
    let ours = crate::ours();
    let directory = shukuzo_test_utils::vectors::protected_path("runtime");
    let mut blobs: Vec<_> = std::fs::read_dir(&directory)
        .expect("runtime vectors")
        .map(|entry| entry.expect("runtime vector").path())
        .filter(|path| path.extension().is_some_and(|extension| extension == "blob"))
        .collect();
    blobs.sort();
    assert!(blobs.len() >= 3, "{blobs:?}");
    for path in blobs {
        let wasm = std::fs::read(&path).expect("runtime blob");
        let fetcher = WrappedRuntimeCode(Cow::Borrowed(&wasm));
        let code = crate::wasm::code(&fetcher, None);
        let mut ext = BasicExternalities::default();
        let version = sdk.runtime_version(&mut ext, &code).expect("SDK version");
        assert_eq!(
            ours.runtime_version(&mut ext, &code).expect("version"),
            version,
            "{}",
            path.display()
        );
        assert_eq!(
            ours.read_runtime_version(&wasm, &mut ext),
            sdk.read_runtime_version(&wasm, &mut ext),
            "{}",
            path.display()
        );
        let metadata = path.with_extension("metadata");
        for method in ["Core_version", "Metadata_metadata"] {
            let expected =
                sdk.call(&mut ext, &code, method, &[], CallContext::Onchain).0.expect("SDK answer");
            let answer =
                ours.call(&mut ext, &code, method, &[], CallContext::Onchain).0.expect("answer");
            // Compared without printing: a runtime's metadata is hundreds of kilobytes.
            assert!(answer == expected, "{}: {method}", path.display());
            if method == "Metadata_metadata" && metadata.try_exists().expect("metadata path") {
                let opaque = Vec::<u8>::decode_all(&mut answer.as_slice()).expect("OpaqueMetadata");
                let recorded = std::fs::read(&metadata).expect("recorded metadata");
                assert!(opaque == recorded, "{}", metadata.display());
            }
        }
    }
}
