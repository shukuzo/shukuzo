//! Direct runtime-version inspection of plain and Zstd code blobs.

use parity_scale_codec::Encode as _;
use sc_executor_common::runtime_blob::RuntimeBlob;
use shukuzo_executor::Executor;
use sp_core::traits::ReadRuntimeVersion as _;
use sp_state_machine::BasicExternalities;

use crate::versions;

const CALLS: u32 = 16;
// reason: the SDK distinguishes compressed code from Wasm by this prefix before reading Zstd.
const ZSTD_PREFIX: [u8; 8] = [82, 188, 83, 118, 70, 219, 142, 5];

pub(crate) fn run() {
    let executor = Executor::try_new(crate::HEAP_PAGES, crate::LIVE, crate::KEPT, None).unwrap();
    let sdk = versions::sdk(crate::KEPT.get() as usize);
    for (name_bytes, apis, padding) in versions::CASES {
        let version = versions::version(name_bytes, apis, 2468, 11);
        let expected = version.encode();
        let legacy = versions::module(&version, padding);
        for embedded in [true, false] {
            let plain = if embedded {
                sp_version::embed::embed_runtime_version(&legacy, version.clone()).unwrap()
            } else {
                legacy.clone()
            };
            for compressed in [false, true] {
                let input = if compressed {
                    let mut bytes = ZSTD_PREFIX.to_vec();
                    bytes.extend(zstd::encode_all(plain.as_slice(), 3).unwrap());
                    assert_eq!(zstd::decode_all(&bytes[ZSTD_PREFIX.len()..]).unwrap(), plain);
                    bytes
                } else {
                    plain.clone()
                };
                assert_eq!(
                    sc_executor::read_embedded_version(
                        &RuntimeBlob::uncompress_if_needed(&input).unwrap()
                    )
                    .unwrap(),
                    embedded.then(|| version.clone())
                );
                let encoding = if compressed { "Zstd" } else { "plain" };
                let form = if embedded { "embedded metadata" } else { "Core_version" };
                let name = format!(
                    "inspect the version of a {encoding} runtime through {form} with {name_bytes} byte names and {apis} APIs and {padding} padding bytes in {} blob bytes",
                    input.len()
                );
                let mut ext = BasicExternalities::new_empty();
                let mut ours = || executor.read_runtime_version(&input, &mut ext).unwrap();
                assert_eq!(ours(), expected);
                shukuzo_test_utils::bench::bench(&format!("{name} in the executor"), CALLS, ours);
                let mut sdk_read = || sdk.read_runtime_version(&input, &mut ext).unwrap();
                assert_eq!(sdk_read(), expected);
                shukuzo_test_utils::bench::bench(
                    &format!("{name} with the SDK executor"),
                    CALLS,
                    sdk_read,
                );
                if embedded {
                    let direct = || {
                        let blob = RuntimeBlob::uncompress_if_needed(&input).unwrap();
                        sc_executor::read_embedded_version(&blob).unwrap().unwrap().encode()
                    };
                    assert_eq!(direct(), expected);
                    shukuzo_test_utils::bench::bench(
                        &format!("{name} with the SDK parser and codec"),
                        CALLS,
                        direct,
                    );
                }
            }
        }
    }
}
