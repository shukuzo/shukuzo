//! Recorded event reconstruction from Arrow beside the codec and opaque event validation.

use std::sync::Arc;

use arrow::array::{
    Array, BinaryViewArray, FixedSizeBinaryArray, ListArray, StringViewArray, StructArray,
    UInt32Array,
};
use arrow::datatypes::Field;
use frame_decode::storage::StorageTypeInfo as _;
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use parity_scale_codec::{Compact, Decode as _, DecodeAll as _, Encode as _};
use scale_decode::visitor::IgnoreVisitor;
use scale_info::{PortableRegistry, TypeDef};

use crate::columns::Declared;
use crate::events::{self, Phase};

const WORK: usize = 1024;

pub(crate) fn run() {
    let bytes = shukuzo_test_utils::vectors::protected("shapes/finney/metadata.scale");
    let metadata = Arc::new(RuntimeMetadataPrefixed::decode_all(&mut bytes.as_slice()).unwrap());
    let RuntimeMetadata::V16(native) = &metadata.1 else { panic!("Finney V16 metadata") };
    let value_id = native.storage_info("System", "Events").unwrap().value_id;
    let TypeDef::Sequence(sequence) = &native.types.resolve(value_id).unwrap().type_def else {
        panic!("events are a sequence")
    };
    let declared = [
        Declared::from_metadata(Arc::clone(&metadata), sequence.type_param.id),
        Declared::from_metadata(Arc::clone(&metadata), value_id),
    ];
    let event_id = native.outer_enums.event_enum_ty.id;
    for (number, expected_count) in [(8_870_129, 186), (8_870_204, 174), (8_874_603, 128)] {
        let block: serde_json::Value = serde_json::from_slice(
            &shukuzo_test_utils::vectors::protected(format!("shapes/finney/{number}.json")),
        )
        .unwrap();
        let bytes = hex::decode(block["events"].as_str().unwrap()).unwrap();
        let mut input = bytes.as_slice();
        let count = Compact::<u32>::decode(&mut input).unwrap().0 as usize;
        assert_eq!(count, expected_count);
        let original = events::records(&mut input, count, event_id, &native.types);
        assert_eq!(input, <&[u8]>::default());
        for count in [1, 16, original.len(), 256] {
            let chunks: Vec<_> =
                original.iter().cycle().take(count).map(|record| record.encoded).collect();
            let bytes = chunks.concat();
            let mut input = bytes.as_slice();
            let records = events::records(&mut input, count, event_id, &native.types);
            assert_eq!(input, <&[u8]>::default());
            for (whole, declared) in [false, true].into_iter().zip(&declared) {
                let field = &declared.field;
                let column = events::array(&records, field, whole);
                let expected = if whole {
                    let mut encoded = Compact(count as u32).encode();
                    encoded.extend_from_slice(&bytes);
                    vec![encoded]
                } else {
                    chunks.iter().map(|chunk| chunk.to_vec()).collect::<Vec<_>>()
                };
                let library =
                    Native::new(column.as_ref(), field, whole, &native.types, event_id).unwrap();
                let ours = || {
                    (0..column.len())
                        .map(|row| declared.encode(column.as_ref(), row))
                        .collect::<Vec<_>>()
                };
                let direct =
                    || (0..column.len()).map(|row| library.row(row).unwrap()).collect::<Vec<_>>();
                assert_eq!(ours(), expected);
                assert_eq!(direct(), expected);
                let form = if whole {
                    "one System.Events value"
                } else {
                    "separate System.Events records"
                };
                let name = format!(
                    "{count} records from block {number} as {form} in {} encoded bytes",
                    expected.iter().map(Vec::len).sum::<usize>()
                );
                let iterations = (WORK / count) as u32;
                shukuzo_test_utils::bench::bench(&format!("encode {name}"), iterations, ours);
                shukuzo_test_utils::bench::bench(
                    &format!("encode {name} with a bound codec and scale-decode"),
                    iterations,
                    direct,
                );
            }
        }
    }
}

struct Native<'a> {
    root: &'a dyn Array,
    list: Option<&'a ListArray>,
    records: &'a StructArray,
    registry: &'a PortableRegistry,
    event_id: u32,
}

impl<'a> Native<'a> {
    fn new(
        root: &'a dyn Array,
        field: &Field,
        whole: bool,
        registry: &'a PortableRegistry,
        event_id: u32,
    ) -> Result<Self, &'static str> {
        require(root.data_type() == field.data_type(), "root shape")?;
        let list: Option<&ListArray> = if whole { Some(cast(root)) } else { None };
        let records = match list {
            Some(list) => cast(list.values().as_ref()),
            None => cast(root),
        };
        Ok(Self { root, list, records, registry, event_id })
    }

    fn row(&self, index: usize) -> Result<Vec<u8>, &'static str> {
        require(index < self.root.len() && self.root.is_valid(index), "root row")?;
        let range = match self.list {
            Some(list) => {
                list.value_offsets()[index] as usize..list.value_offsets()[index + 1] as usize
            }
            None => index..index + 1,
        };
        let mut length =
            if self.list.is_some() { Compact(range.len() as u32).encoded_size() } else { 0 };
        for row in range.clone() {
            length += self.validate(row)?;
        }
        let mut output = Vec::with_capacity(length);
        if self.list.is_some() {
            Compact(range.len() as u32).encode_to(&mut output);
        }
        for row in range {
            self.write(row, &mut output);
        }
        Ok(output)
    }

    fn validate(&self, row: usize) -> Result<usize, &'static str> {
        require(self.records.is_valid(row), "record null")?;
        let phase: &StructArray = cast(self.records.column(0).as_ref());
        let variant: &StringViewArray = cast(phase.column(0).as_ref());
        let applied: &UInt32Array = cast(phase.column(1).as_ref());
        require(phase.is_valid(row) && variant.is_valid(row), "phase null")?;
        let phase_size = match variant.value(row) {
            "ApplyExtrinsic" => {
                require(applied.is_valid(row), "phase number null")?;
                Phase::ApplyExtrinsic(applied.value(row)).encoded_size()
            }
            "Finalization" | "Initialization" => {
                require(applied.is_null(row), "phase payload presence")?;
                1
            }
            _ => return Err("phase tag"),
        };
        let event: &StructArray = cast(self.records.column(1).as_ref());
        let encoded: &BinaryViewArray = cast(event.column(2).as_ref());
        require(event.is_valid(row) && encoded.is_valid(row), "event null")?;
        let bytes = encoded.value(row);
        let mut input = bytes;
        scale_decode::visitor::decode_with_visitor(
            &mut input,
            self.event_id,
            self.registry,
            IgnoreVisitor::new(),
        )
        .map_err(|_| "event bytes")?;
        require(input.is_empty(), "event trailing bytes")?;
        let topics: &ListArray = cast(self.records.column(2).as_ref());
        require(topics.is_valid(row), "topics null")?;
        let values: &FixedSizeBinaryArray = cast(topics.values().as_ref());
        let range = topics.value_offsets()[row] as usize..topics.value_offsets()[row + 1] as usize;
        require(range.clone().all(|index| values.is_valid(index)), "topic null")?;
        Ok(phase_size + bytes.len() + Compact(range.len() as u32).encoded_size() + range.len() * 32)
    }

    fn write(&self, row: usize, output: &mut Vec<u8>) {
        let phase: &StructArray = cast(self.records.column(0).as_ref());
        let variant: &StringViewArray = cast(phase.column(0).as_ref());
        match variant.value(row) {
            "ApplyExtrinsic" => {
                let applied: &UInt32Array = cast(phase.column(1).as_ref());
                0_u8.encode_to(output);
                applied.value(row).encode_to(output);
            }
            "Finalization" => 1_u8.encode_to(output),
            "Initialization" => 2_u8.encode_to(output),
            _ => unreachable!("validated phase"),
        }
        let event: &StructArray = cast(self.records.column(1).as_ref());
        let bytes: &BinaryViewArray = cast(event.column(2).as_ref());
        output.extend_from_slice(bytes.value(row));
        let topics: &ListArray = cast(self.records.column(2).as_ref());
        let values: &FixedSizeBinaryArray = cast(topics.values().as_ref());
        let range = topics.value_offsets()[row] as usize..topics.value_offsets()[row + 1] as usize;
        Compact(range.len() as u32).encode_to(output);
        for index in range {
            output.extend_from_slice(values.value(index));
        }
    }
}

fn require(valid: bool, reason: &'static str) -> Result<(), &'static str> {
    if valid { Ok(()) } else { Err(reason) }
}

fn cast<T: Array + 'static>(array: &dyn Array) -> &T {
    array.as_any().downcast_ref().unwrap()
}
