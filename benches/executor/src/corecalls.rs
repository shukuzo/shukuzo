//! Warm recorded version and metadata exports beside SDK execution and codec components.

use parity_scale_codec::{DecodeAll as _, Encode as _};
use sc_executor::RuntimeVersionOf as _;
use shukuzo_executor::Executor;
use sp_state_machine::BasicExternalities;
use sp_version::RuntimeVersion;

use crate::{historical, runtime, versions};

const CALLS: u32 = 16;

pub(crate) fn run() {
    let core_id = sp_crypto_hashing::blake2_64(b"Core");
    for recorded in historical::codes() {
        let code_bytes = recorded.bytes.len();
        let source = versions::Code::new(recorded.bytes);
        let code = source.runtime();
        let executor =
            Executor::try_new(crate::HEAP_PAGES, crate::LIVE, crate::KEPT, None).unwrap();
        let sdk = versions::sdk(crate::KEPT.get() as usize);
        let mut ext = BasicExternalities::new_empty();
        let version = sdk.runtime_version(&mut ext, &code).unwrap();
        assert_eq!(version.spec_version, recorded.spec);
        assert_eq!(executor.runtime_version(&mut ext, &code).unwrap(), version);
        let core_version = version.apis.iter().find(|(id, _)| *id == core_id).unwrap().1;
        let encoded_version = encode_version(&version, core_version);
        assert_eq!(RuntimeVersion::decode_all(&mut encoded_version.as_slice()).unwrap(), version);
        let encoded_metadata = runtime::call(&sdk, &mut ext, &code, "Metadata_metadata", &[]);
        let metadata = Vec::<u8>::decode_all(&mut encoded_metadata.as_slice()).unwrap();
        assert_eq!(&metadata[..4], b"meta");
        assert_eq!(metadata.encode(), encoded_metadata);
        let cached = source.fetches();
        for method in ["Core_version", "Metadata_metadata"] {
            let expected =
                if method == "Core_version" { &encoded_version } else { &encoded_metadata };
            let name = format!(
                "call {method} of the recorded Finney spec {} {} runtime from {code_bytes} code bytes returning {} bytes",
                recorded.spec,
                recorded.form,
                expected.len()
            );
            let mut ours = || runtime::call(&executor, &mut ext, &code, method, &[]);
            assert_eq!(ours(), *expected);
            shukuzo_test_utils::bench::bench(&format!("{name} in the executor"), CALLS, ours);
            let mut reference = || runtime::call(&sdk, &mut ext, &code, method, &[]);
            assert_eq!(reference(), *expected);
            shukuzo_test_utils::bench::bench(
                &format!("{name} with the SDK executor"),
                CALLS,
                reference,
            );
            let serialize = || {
                if method == "Core_version" {
                    encode_version(&version, core_version)
                } else {
                    metadata.encode()
                }
            };
            assert_eq!(serialize(), *expected);
            shukuzo_test_utils::bench::bench(
                &format!(
                    "serialize the declared response component of {name} with the native codec"
                ),
                CALLS,
                serialize,
            );
            assert_eq!(source.fetches(), cached, "warm API calls fetch no code");
        }
    }
}

fn encode_version(version: &RuntimeVersion, core: u32) -> Vec<u8> {
    let prefix = (
        &version.spec_name,
        &version.impl_name,
        version.authoring_version,
        version.spec_version,
        version.impl_version,
        &version.apis,
    );
    let extra = if core >= 4 {
        5
    } else if core >= 3 {
        4
    } else {
        0
    };
    let mut output = Vec::with_capacity(prefix.encoded_size() + extra);
    prefix.encode_to(&mut output);
    if core >= 3 {
        version.transaction_version.encode_to(&mut output);
    }
    if core >= 4 {
        version.system_version.encode_to(&mut output);
    }
    output
}
