//! Finney's recorded V16 metadata, `System.Events` values and blocks.

use std::sync::Arc;

use frame_decode::storage::StorageTypeInfo as _;
use frame_metadata::v16::RuntimeMetadataV16;
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use parity_scale_codec::{Compact, Decode as _, DecodeAll};
use scale_info::TypeDef;
use shukuzo_core::block::Header;
use shukuzo_test_utils::vectors;
use sp_runtime::OpaqueExtrinsic;

/// One slice block: its header, body and justification.
pub(crate) type Block = (Header, Vec<OpaqueExtrinsic>, Option<Vec<u8>>);

pub(crate) fn metadata() -> Arc<RuntimeMetadataPrefixed> {
    let encoded = vectors::protected("shapes/finney/metadata.scale");
    Arc::new(RuntimeMetadataPrefixed::decode_all(&mut encoded.as_slice()).unwrap())
}

pub(crate) fn v16(metadata: &RuntimeMetadataPrefixed) -> &RuntimeMetadataV16 {
    let RuntimeMetadata::V16(native) = &metadata.1 else { panic!("the metadata is V16") };
    native
}

/// One part of the recorded slice of consecutive blocks.
pub(crate) fn slice<T: DecodeAll>(part: &str) -> T {
    T::decode_all(&mut vectors::protected(format!("slice/{part}.scale")).as_slice()).unwrap()
}

/// The types of the `System.Events` value and of one record in it.
pub(crate) fn events(native: &RuntimeMetadataV16) -> [u32; 2] {
    let value = native.storage_info("System", "Events").unwrap().value_id;
    let TypeDef::Sequence(records) = &native.types.resolve(value).unwrap().type_def else {
        panic!("System.Events is a sequence")
    };
    [value, records.type_param.id]
}

/// The encoded event records of three blocks, by block number.
pub(crate) fn blocks(native: &RuntimeMetadataV16) -> [(u32, Vec<Vec<u8>>); 3] {
    let [_, record] = events(native);
    [8_870_129, 8_870_204, 8_874_603].map(|number| {
        let block = vectors::protected(format!("shapes/finney/{number}.json"));
        let block: serde_json::Value = serde_json::from_slice(&block).unwrap();
        let encoded = hex::decode(block["events"].as_str().unwrap()).unwrap();
        let mut input = encoded.as_slice();
        let Compact(count) = Compact::<u32>::decode(&mut input).unwrap();
        let records = (0..count)
            .map(|_| {
                let start = input;
                crate::columns::skip(&mut input, record, &native.types);
                start[..start.len() - input.len()].to_vec()
            })
            .collect();
        assert_eq!(input, b"");
        (number, records)
    })
}
