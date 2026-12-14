use frame_metadata::v14::StorageEntryType;
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use jsonrpsee::rpc_params;
use sc_rpc_api::state::StateApiServer as _;
use serde_json::json;
use shukuzo_test_support::runtime;
use sp_core::Bytes;
use sp_core::traits::CallContext;

use crate::{calls, network};

pub(crate) fn run() {
    for entries in [1, 16, 256] {
        let metadatas: [_; network::CODES] =
            core::array::from_fn(|index| metadata(entries, index as u32 + 1));
        let encoded = metadatas.each_ref().map(parity_scale_codec::Encode::encode);
        assert!(encoded.windows(2).all(|pair| pair[0] != pair[1]));
        let mut metadatas = metadatas.into_iter();
        let codes: [_; network::CODES] = core::array::from_fn(|index| {
            runtime::metadata_code(index as u32 + 1, 1, metadatas.next().unwrap())
        });
        calls::run_codes(&codes, |calls| {
            let (sdk, _) = calls::state(&calls.built.client, calls::executor());
            for (place, number) in network::runtime_places() {
                let hash = calls.built.headers[number as usize].hash();
                let spec = number / network::BLOCKS_PER_FILE + 1;
                let expected = Bytes(encoded[(spec - 1) as usize].clone());
                let bytes = expected.0.len();
                assert_eq!(sdk.metadata(Some(hash)).unwrap(), expected);
                let state = calls.built.client.state_at(hash).unwrap();
                let selected = state.code(CallContext::Offchain).unwrap();
                assert_eq!(selected.code().version().spec_version, spec);
                let cached: serde_json::Value =
                    serde_json::from_str(selected.code().serialized_metadata().unwrap().get())
                        .unwrap();
                let json = serde_json::to_value(&expected).unwrap();
                assert_eq!(cached, json);
                assert_eq!(calls.call("state_getMetadata", rpc_params![hash]), json);
                let request = serde_json::to_string(&json!({"jsonrpc": "2.0", "id": 1,
                    "method": "state_getMetadata", "params": [hash]}))
                .unwrap();
                let local: serde_json::Value =
                    serde_json::from_str(&calls.local(&request)).unwrap();
                assert_eq!(local["result"], json);
                let name = format!("{entries} entries and {bytes} bytes of spec {spec} {place}");
                shukuzo_test_utils::bench::bench(
                    &format!("state_getMetadata of {name}"),
                    100,
                    || calls.call("state_getMetadata", rpc_params![hash]),
                );
                shukuzo_test_utils::bench::bench(
                    &format!("transportless metadata of {name}"),
                    100,
                    || calls.local(&request),
                );
                shukuzo_test_utils::bench::bench(&format!("SDK metadata of {name}"), 100, || {
                    sdk.metadata(Some(hash)).unwrap()
                });
                shukuzo_test_utils::bench::bench(
                    &format!("stored metadata of {name}"),
                    1_000,
                    || {
                        calls
                            .built
                            .client
                            .state_at(hash)
                            .unwrap()
                            .code(CallContext::Offchain)
                            .unwrap()
                            .code()
                            .serialized_metadata()
                            .unwrap()
                    },
                );
                shukuzo_test_utils::bench::bench(
                    &format!("cached metadata of {name}"),
                    1_000,
                    || selected.code().serialized_metadata().unwrap(),
                );
                shukuzo_test_utils::bench::bench(
                    &format!("encode metadata of {name} as JSON"),
                    1_000,
                    || serde_json::to_vec(&expected).unwrap(),
                );
            }
        });
    }
}

fn metadata(entries: u32, spec: u32) -> RuntimeMetadataPrefixed {
    let mut result = runtime::storage_metadata(
        ("System", 0),
        "System",
        "Number",
        StorageEntryType::Plain(scale_info::meta_type::<u32>()),
    );
    // reason: storage_metadata constructs version 14 with one pallet and one storage entry.
    let RuntimeMetadata::V14(metadata) = &mut result.1 else { panic!("version 14 metadata") };
    let storage = metadata.pallets[0].storage.as_mut().unwrap();
    let entry = storage.entries[0].clone();
    storage.entries = (0..entries)
        .map(|index| {
            let mut entry = entry.clone();
            entry.name = format!("Number{index}");
            entry.docs = vec![format!("Runtime spec {spec}")];
            entry
        })
        .collect();
    result
}
