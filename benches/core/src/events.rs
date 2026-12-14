//! Recorded Finney event records and whole values beside codec traversal and Arrow construction.

use std::sync::Arc;

use arrow::array::{
    ArrayRef, BinaryArray, BooleanArray, FixedSizeBinaryBuilder, ListArray, StringViewArray,
    StructArray, UInt8Array, UInt32Array,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::datatypes::{DataType, Field, Fields};
use frame_decode::storage::StorageTypeInfo as _;
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use parity_scale_codec::{Compact, Decode as _, DecodeAll as _, Encode as _};
use scale_decode::visitor::IgnoreVisitor;
use scale_info::{PortableRegistry, TypeDef};
use shukuzo_core::decode::program::Program;
use shukuzo_core::encode;
use shukuzo_core::schema::Schema;

const WORK: usize = 1024;

#[expect(trivial_numeric_casts, reason = "the derived encoder casts each variant index")]
mod phase;

pub(crate) use phase::Phase;

pub(crate) struct Record<'a> {
    pub phase: Phase,
    pub pallet: &'a str,
    pub name: &'a str,
    pub event: &'a [u8],
    pub topics: Vec<[u8; 32]>,
    pub encoded: &'a [u8],
}

pub(crate) fn run() {
    let bytes = shukuzo_test_utils::vectors::protected("shapes/finney/metadata.scale");
    let identity = sp_crypto_hashing::blake2_256(&bytes);
    let metadata = Arc::new(RuntimeMetadataPrefixed::decode_all(&mut bytes.as_slice()).unwrap());
    let RuntimeMetadata::V16(native) = &metadata.1 else { panic!("Finney V16 metadata") };
    let value_id = native.storage_info("System", "Events").unwrap().value_id;
    let TypeDef::Sequence(sequence) = &native.types.resolve(value_id).unwrap().type_def else {
        panic!("System.Events is a sequence")
    };
    let record_id = sequence.type_param.id;
    let TypeDef::Composite(record) = &native.types.resolve(record_id).unwrap().type_def else {
        panic!("an event record is a composite")
    };
    assert_eq!(
        record.fields.iter().map(|field| field.name.as_deref().unwrap()).collect::<Vec<_>>(),
        ["phase", "event", "topics"]
    );
    let event_id = native.outer_enums.event_enum_ty.id;
    assert_eq!(record.fields[1].ty.id, event_id);
    let TypeDef::Variant(phase) = &native.types.resolve(record.fields[0].ty.id).unwrap().type_def
    else {
        panic!("event phases are variants")
    };
    assert_eq!(
        phase
            .variants
            .iter()
            .map(|variant| (variant.index, variant.name.as_str(), variant.fields.len()))
            .collect::<Vec<_>>(),
        [(0, "ApplyExtrinsic", 1), (1, "Finalization", 0), (2, "Initialization", 0)]
    );
    assert!(matches!(
        native.types.resolve(phase.variants[0].fields[0].ty.id).unwrap().type_def,
        TypeDef::Primitive(scale_info::TypeDefPrimitive::U32)
    ));
    let records_schema =
        Schema::try_new(Arc::clone(&metadata), &identity, &[("record", record_id)]).unwrap();
    let values_schema =
        Schema::try_new(Arc::clone(&metadata), &identity, &[("events", value_id)]).unwrap();
    for (number, expected_count) in [(8_870_129, 186), (8_870_204, 174), (8_874_603, 128)] {
        let block: serde_json::Value = serde_json::from_slice(
            &shukuzo_test_utils::vectors::protected(format!("shapes/finney/{number}.json")),
        )
        .unwrap();
        let encoded = hex::decode(block["events"].as_str().unwrap()).unwrap();
        let mut input = encoded.as_slice();
        let count = Compact::<u32>::decode(&mut input).unwrap().0 as usize;
        assert_eq!(count, expected_count);
        let original = records(&mut input, count, event_id, &native.types);
        assert_eq!(input, [0_u8; 0]);
        for record in &original {
            let mut encoded = record.phase.encode();
            encoded.extend_from_slice(record.event);
            record.topics.encode_to(&mut encoded);
            assert_eq!(encoded, record.encoded);
        }
        for count in [1, 16, 256] {
            let chunks: Vec<_> =
                original.iter().cycle().take(count).map(|record| record.encoded).collect();
            let mut whole = Compact(count as u32).encode();
            whole.extend(chunks.iter().flat_map(|chunk| chunk.iter()).copied());
            for is_whole in [false, true] {
                let schema = if is_whole { &values_schema } else { &records_schema };
                let program = Program::try_new(schema, 0).unwrap();
                let field = program.field();
                let record_field = if is_whole {
                    let DataType::List(item) = field.data_type() else {
                        panic!("events are a list")
                    };
                    item.as_ref()
                } else {
                    field.as_ref()
                };
                assert_eq!(
                    fields(record_field)
                        .iter()
                        .map(|field| field.name().as_str())
                        .collect::<Vec<_>>(),
                    ["phase", "event", "topics"]
                );
                let inputs: Vec<_> = if is_whole { vec![whole.as_slice()] } else { chunks.clone() };
                let bytes = inputs.iter().map(|input| input.len()).sum();
                let mut cursors = inputs.clone();
                let mut ours = || {
                    crate::columns::finish(crate::columns::fill(
                        &program,
                        &inputs,
                        &mut cursors,
                        bytes,
                    ))
                };
                let library = || {
                    let decoded = if is_whole {
                        let mut input = inputs[0];
                        let count = Compact::<u32>::decode(&mut input).unwrap().0 as usize;
                        let decoded = records(&mut input, count, event_id, &native.types);
                        assert_eq!(input, [0_u8; 0]);
                        decoded
                    } else {
                        inputs
                            .iter()
                            .map(|input| {
                                let mut input = *input;
                                let decoded = parse_record(&mut input, event_id, &native.types);
                                assert_eq!(input, [0_u8; 0]);
                                decoded
                            })
                            .collect::<Vec<_>>()
                    };
                    array(&decoded, field, identity, is_whole)
                };
                let expected = library();
                let actual = ours();
                assert_eq!(actual.value().as_ref(), expected.as_ref());
                let bound = encode::rows(schema, 0, actual.value().as_ref()).unwrap();
                for (index, input) in inputs.iter().enumerate() {
                    assert_eq!(bound.row(index).unwrap(), *input);
                }
                let form = if is_whole {
                    "one System.Events value"
                } else {
                    "separate System.Events records"
                };
                let name = format!(
                    "{count} records from block {number} as {form} in {bytes} encoded bytes"
                );
                shukuzo_test_utils::bench::bench(
                    &format!("decode {name}"),
                    (WORK / count) as u32,
                    ours,
                );
                shukuzo_test_utils::bench::bench(
                    &format!("decode {name} with the codec, scale-decode and Arrow"),
                    (WORK / count) as u32,
                    library,
                );
            }
        }
    }
}

pub(crate) fn records<'a>(
    input: &mut &'a [u8],
    count: usize,
    event_id: u32,
    registry: &'a PortableRegistry,
) -> Vec<Record<'a>> {
    (0..count).map(|_| parse_record(input, event_id, registry)).collect()
}

fn parse_record<'a>(
    input: &mut &'a [u8],
    event_id: u32,
    registry: &'a PortableRegistry,
) -> Record<'a> {
    let TypeDef::Variant(pallets) = &registry.resolve(event_id).unwrap().type_def else {
        panic!("outer events are variants")
    };
    let start = *input;
    let phase = Phase::decode(input).unwrap();
    let event = *input;
    scale_decode::visitor::decode_with_visitor(input, event_id, registry, IgnoreVisitor::new())
        .unwrap();
    let event = &event[..event.len() - input.len()];
    let pallet = pallets.variants.iter().find(|variant| variant.index == event[0]).unwrap();
    let [wrapped] = &pallet.fields[..] else { panic!("a pallet event wraps one enum") };
    let TypeDef::Variant(variants) = &registry.resolve(wrapped.ty.id).unwrap().type_def else {
        panic!("pallet events are variants")
    };
    let name = &variants.variants.iter().find(|variant| variant.index == event[1]).unwrap().name;
    let topics = Vec::<[u8; 32]>::decode(input).unwrap();
    Record {
        phase,
        pallet: &pallet.name,
        name,
        event,
        topics,
        encoded: &start[..start.len() - input.len()],
    }
}

pub(crate) fn fields(field: &Field) -> &Fields {
    let DataType::Struct(fields) = field.data_type() else {
        panic!("event containers are structs")
    };
    fields
}

pub(crate) fn array(
    records: &[Record<'_>],
    field: &Field,
    identity: [u8; 32],
    whole: bool,
) -> ArrayRef {
    if whole {
        let DataType::List(item) = field.data_type() else {
            panic!("System.Events is an Arrow list")
        };
        return Arc::new(ListArray::new(
            Arc::clone(item),
            OffsetBuffer::new(vec![0, records.len() as i32].into()),
            record_array(records, item, identity),
            None,
        ));
    }
    record_array(records, field, identity)
}

fn record_array(records: &[Record<'_>], field: &Field, identity: [u8; 32]) -> ArrayRef {
    let root = fields(field);
    let phase = fields(&root[0]);
    let variants = fields(&phase[1]);
    let applied: Vec<_> = records
        .iter()
        .map(|record| match record.phase {
            Phase::ApplyExtrinsic(number) => Some(number),
            Phase::Finalization | Phase::Initialization => None,
        })
        .collect();
    let valid = NullBuffer::from(applied.iter().map(Option::is_some).collect::<Vec<_>>());
    let applied = Arc::new(StructArray::new(
        fields(&variants[0]).clone(),
        vec![Arc::new(UInt32Array::from(applied))],
        Some(valid),
    ));
    let arms: Vec<ArrayRef> = vec![
        applied,
        Arc::new(BooleanArray::from(
            records
                .iter()
                .map(|record| matches!(record.phase, Phase::Finalization).then_some(true))
                .collect::<Vec<_>>(),
        )),
        Arc::new(BooleanArray::from(
            records
                .iter()
                .map(|record| matches!(record.phase, Phase::Initialization).then_some(true))
                .collect::<Vec<_>>(),
        )),
    ];
    let phases = Arc::new(StructArray::new(
        phase.clone(),
        vec![
            Arc::new(UInt8Array::from_iter_values(records.iter().map(
                |record| match record.phase {
                    Phase::ApplyExtrinsic(_) => 0,
                    Phase::Finalization => 1,
                    Phase::Initialization => 2,
                },
            ))),
            Arc::new(StructArray::new(variants.clone(), arms, None)),
        ],
        None,
    ));
    let mut identities = FixedSizeBinaryBuilder::with_capacity(records.len(), 32);
    let mut topics = FixedSizeBinaryBuilder::with_capacity(
        records.iter().map(|record| record.topics.len()).sum(),
        32,
    );
    let mut offsets = Vec::with_capacity(records.len() + 1);
    offsets.push(0);
    let mut length = 0;
    for record in records {
        identities.append_value(identity).unwrap();
        for topic in &record.topics {
            topics.append_value(topic).unwrap();
        }
        length += record.topics.len() as i32;
        offsets.push(length);
    }
    let events = Arc::new(StructArray::new(
        fields(&root[1]).clone(),
        vec![
            Arc::new(StringViewArray::from_iter_values(records.iter().map(|record| record.pallet))),
            Arc::new(StringViewArray::from_iter_values(records.iter().map(|record| record.name))),
            Arc::new(BinaryArray::from_iter_values(records.iter().map(|record| record.event))),
            Arc::new(identities.finish()),
        ],
        None,
    ));
    let DataType::List(item) = root[2].data_type() else { panic!("topics are an Arrow list") };
    let topics = Arc::new(ListArray::new(
        Arc::clone(item),
        OffsetBuffer::new(offsets.into()),
        Arc::new(topics.finish()),
        None,
    ));
    Arc::new(StructArray::new(root.clone(), vec![phases, events, topics], None))
}
