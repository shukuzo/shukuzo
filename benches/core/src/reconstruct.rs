//! Recorded event reconstruction from Arrow beside the codec and opaque event validation.

use std::sync::Arc;

use arrow::array::{
    Array, BinaryArray, BooleanArray, FixedSizeBinaryArray, ListArray, StringViewArray,
    StructArray, UInt8Array, UInt32Array,
};
use arrow::datatypes::{DataType, Field};
use frame_decode::storage::StorageTypeInfo as _;
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use parity_scale_codec::{Compact, Decode as _, DecodeAll as _, Encode as _};
use scale_decode::visitor::IgnoreVisitor;
use scale_info::{PortableRegistry, TypeDef};
use shukuzo_core::decode::program::Program;
use shukuzo_core::encode;
use shukuzo_core::error::ErrorKind;
use shukuzo_core::schema::Schema;

use crate::events::{self, Phase, Record};

const WORK: usize = 1024;

pub(crate) fn run() {
    let bytes = shukuzo_test_utils::vectors::protected("shapes/finney/metadata.scale");
    let identity = sp_crypto_hashing::blake2_256(&bytes);
    let metadata = Arc::new(RuntimeMetadataPrefixed::decode_all(&mut bytes.as_slice()).unwrap());
    let RuntimeMetadata::V16(native) = &metadata.1 else { panic!("Finney V16 metadata") };
    let value_id = native.storage_info("System", "Events").unwrap().value_id;
    let TypeDef::Sequence(sequence) = &native.types.resolve(value_id).unwrap().type_def else {
        panic!("events are a sequence")
    };
    let schemas = [
        Schema::try_new(Arc::clone(&metadata), &identity, &[("record", sequence.type_param.id)])
            .unwrap(),
        Schema::try_new(Arc::clone(&metadata), &identity, &[("events", value_id)]).unwrap(),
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
            for (whole, schema) in [false, true].into_iter().zip(&schemas) {
                let program = Program::try_new(schema, 0).unwrap();
                let field = program.field();
                let column = events::array(&records, field, identity, whole);
                let expected = if whole {
                    let mut encoded = Compact(count as u32).encode();
                    encoded.extend_from_slice(&bytes);
                    vec![encoded]
                } else {
                    chunks.iter().map(|chunk| chunk.to_vec()).collect::<Vec<_>>()
                };
                let bound = encode::rows(schema, 0, column.as_ref()).unwrap();
                let library =
                    Native::new(column.as_ref(), field, whole, &native.types, event_id, identity)
                        .unwrap();
                let ours =
                    || (0..column.len()).map(|row| bound.row(row).unwrap()).collect::<Vec<_>>();
                let direct =
                    || (0..column.len()).map(|row| library.row(row).unwrap()).collect::<Vec<_>>();
                assert_eq!(ours(), expected);
                assert_eq!(direct(), expected);
                if count == 1 {
                    refuse(schema, whole, &records[0], &native.types, event_id, identity);
                }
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
                shukuzo_test_utils::bench::bench(
                    &format!("encode {name} with a bound program"),
                    iterations,
                    ours,
                );
                shukuzo_test_utils::bench::bench(
                    &format!("encode {name} with a bound codec and scale-decode"),
                    iterations,
                    direct,
                );
                shukuzo_test_utils::bench::bench(
                    &format!("bind and encode {name}"),
                    iterations,
                    || {
                        let bound = encode::rows(schema, 0, column.as_ref()).unwrap();
                        (0..column.len()).map(|row| bound.row(row).unwrap()).collect::<Vec<_>>()
                    },
                );
                shukuzo_test_utils::bench::bench(
                    &format!("bind and encode {name} with the codec and scale-decode"),
                    iterations,
                    || {
                        let bound = Native::new(
                            column.as_ref(),
                            field,
                            whole,
                            &native.types,
                            event_id,
                            identity,
                        )
                        .unwrap();
                        (0..column.len()).map(|row| bound.row(row).unwrap()).collect::<Vec<_>>()
                    },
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
    identity: [u8; 32],
}

impl<'a> Native<'a> {
    fn new(
        root: &'a dyn Array,
        field: &Field,
        whole: bool,
        registry: &'a PortableRegistry,
        event_id: u32,
        identity: [u8; 32],
    ) -> Result<Self, &'static str> {
        require(root.data_type() == field.data_type(), "root shape")?;
        let list: Option<&ListArray> = if whole { Some(cast(root)) } else { None };
        let records = match list {
            Some(list) => cast(list.values().as_ref()),
            None => cast(root),
        };
        Ok(Self { root, list, records, registry, event_id, identity })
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
        let tag: &UInt8Array = cast(phase.column(0).as_ref());
        let variants: &StructArray = cast(phase.column(1).as_ref());
        require(phase.is_valid(row) && tag.is_valid(row) && variants.is_valid(row), "phase null")?;
        let selected =
            variants.columns().iter().filter(|array| array.is_valid(row)).take(2).count();
        require(selected == 1, "phase payload presence")?;
        let phase_size = match tag.value(row) {
            0 => {
                let applied: &StructArray = cast(variants.column(0).as_ref());
                let number: &UInt32Array = cast(applied.column(0).as_ref());
                require(applied.is_valid(row) && number.is_valid(row), "phase number null")?;
                Phase::ApplyExtrinsic(number.value(row)).encoded_size()
            }
            index @ (1 | 2) => {
                let unit: &BooleanArray = cast(variants.column(index as usize).as_ref());
                require(unit.is_valid(row) && unit.value(row), "phase unit")?;
                1
            }
            _ => return Err("phase tag"),
        };
        let event: &StructArray = cast(self.records.column(1).as_ref());
        let encoded: &BinaryArray = cast(event.column(2).as_ref());
        let identities: &FixedSizeBinaryArray = cast(event.column(3).as_ref());
        require(
            event.is_valid(row) && encoded.is_valid(row) && identities.is_valid(row),
            "event null",
        )?;
        require(identities.value(row) == self.identity, "metadata identity")?;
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
        let TypeDef::Variant(pallets) = &self.registry.resolve(self.event_id).unwrap().type_def
        else {
            panic!("outer events are variants")
        };
        let pallet = pallets.variants.iter().find(|variant| variant.index == bytes[0]).unwrap();
        let [wrapped] = &pallet.fields[..] else { panic!("a pallet wraps one event enum") };
        let TypeDef::Variant(variants) = &self.registry.resolve(wrapped.ty.id).unwrap().type_def
        else {
            panic!("pallet events are variants")
        };
        let name =
            &variants.variants.iter().find(|variant| variant.index == bytes[1]).unwrap().name;
        for (index, expected) in [(0, &pallet.name), (1, name)] {
            let names: &StringViewArray = cast(event.column(index).as_ref());
            require(names.is_null(row) || names.value(row) == expected, "event name")?;
        }
        let topics: &ListArray = cast(self.records.column(2).as_ref());
        require(topics.is_valid(row), "topics null")?;
        let values: &FixedSizeBinaryArray = cast(topics.values().as_ref());
        let range = topics.value_offsets()[row] as usize..topics.value_offsets()[row + 1] as usize;
        require(range.clone().all(|index| values.is_valid(index)), "topic null")?;
        Ok(phase_size + bytes.len() + Compact(range.len() as u32).encoded_size() + range.len() * 32)
    }

    fn write(&self, row: usize, output: &mut Vec<u8>) {
        let phase: &StructArray = cast(self.records.column(0).as_ref());
        let tags: &UInt8Array = cast(phase.column(0).as_ref());
        let tag = tags.value(row);
        tag.encode_to(output);
        if tag == 0 {
            let variants: &StructArray = cast(phase.column(1).as_ref());
            let applied: &StructArray = cast(variants.column(0).as_ref());
            let number: &UInt32Array = cast(applied.column(0).as_ref());
            number.value(row).encode_to(output);
        }
        let event: &StructArray = cast(self.records.column(1).as_ref());
        let bytes: &BinaryArray = cast(event.column(2).as_ref());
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

fn refuse(
    schema: &Schema,
    whole: bool,
    record: &Record<'_>,
    registry: &PortableRegistry,
    event_id: u32,
    identity: [u8; 32],
) {
    let field = &schema.columns()[0].1;
    let mut wrong_identity = identity;
    wrong_identity[0] ^= 1;
    let mut trailing = record.event.to_vec();
    trailing.push(0);
    for (event, identity, reason) in [
        (record.event, wrong_identity, "metadata identity"),
        (trailing.as_slice(), identity, "event trailing bytes"),
    ] {
        let record = Record {
            phase: record.phase,
            pallet: record.pallet,
            name: record.name,
            event,
            topics: record.topics.clone(),
            encoded: record.encoded,
        };
        let column = events::array(&[record], field, identity, whole);
        let bound = encode::rows(schema, 0, column.as_ref()).unwrap();
        assert_eq!(bound.row(0).map_err(|error| error.kind()), Err(ErrorKind::Source));
        let native =
            Native::new(column.as_ref(), field, whole, registry, event_id, schema.identity())
                .unwrap();
        assert_eq!(native.row(0), Err(reason));
    }
    let columns =
        [Phase::ApplyExtrinsic(0), Phase::Finalization, Phase::Initialization].map(|phase| {
            events::array(
                &[Record {
                    phase,
                    pallet: record.pallet,
                    name: record.name,
                    event: record.event,
                    topics: record.topics.clone(),
                    encoded: record.encoded,
                }],
                field,
                identity,
                whole,
            )
        });
    let records = |column: &dyn Array| -> StructArray {
        if whole {
            let list: &ListArray = cast(column);
            cast::<StructArray>(list.values().as_ref()).clone()
        } else {
            cast::<StructArray>(column).clone()
        }
    };
    for (selected, column) in columns.iter().enumerate() {
        for (extra, other) in columns.iter().enumerate() {
            if selected == extra {
                continue;
            }
            let root = records(column.as_ref());
            let other = records(other.as_ref());
            let phase: &StructArray = cast(root.column(0).as_ref());
            let other_phase: &StructArray = cast(other.column(0).as_ref());
            let variants: &StructArray = cast(phase.column(1).as_ref());
            let other_variants: &StructArray = cast(other_phase.column(1).as_ref());
            let variants = replace(variants, extra, Arc::clone(other_variants.column(extra)));
            let phase = replace(phase, 1, Arc::new(variants));
            let root = replace(&root, 0, Arc::new(phase));
            let column: Arc<dyn Array> = if whole {
                let DataType::List(item) = field.data_type() else {
                    panic!("System.Events is an Arrow list")
                };
                let list: &ListArray = cast(column.as_ref());
                Arc::new(ListArray::new(
                    Arc::clone(item),
                    list.offsets().clone(),
                    Arc::new(root),
                    list.nulls().cloned(),
                ))
            } else {
                Arc::new(root)
            };
            let bound = encode::rows(schema, 0, column.as_ref()).unwrap();
            assert_eq!(bound.row(0).map_err(|error| error.kind()), Err(ErrorKind::Source));
            let native =
                Native::new(column.as_ref(), field, whole, registry, event_id, identity).unwrap();
            assert_eq!(native.row(0), Err("phase payload presence"));
        }
    }
}

fn replace(array: &StructArray, index: usize, column: Arc<dyn Array>) -> StructArray {
    let mut columns = array.columns().to_vec();
    columns[index] = column;
    StructArray::new(array.fields().clone(), columns, array.nulls().cloned())
}
