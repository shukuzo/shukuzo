use frame_metadata::v14::StorageEntryType;
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use jsonrpsee::rpc_params;
use shukuzo_test_support::runtime;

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
        calls::run(network::Fixture { codes: Some(&codes), ..Default::default() }, |calls| {
            for (place, number) in network::runtime_places() {
                let hash = calls.headers[number as usize].hash();
                let spec = number / network::BLOCKS_PER_FILE + 1;
                let bytes = encoded[(spec - 1) as usize].len();
                let name = format!("{entries} entries and {bytes} bytes of spec {spec} {place}");
                shukuzo_test_utils::bench::bench(
                    &format!("state_getMetadata of {name}"),
                    100,
                    || calls.call("state_getMetadata", rpc_params![hash]),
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
