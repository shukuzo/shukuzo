//! Recorded Finney event records, separate and as whole `System.Events` values, beside
//! scale-decode finding each opaque event's end and arrow holding the parts.

use std::sync::Arc;

use arrow::array::{
    Array as _, ArrayRef, AsArray as _, BinaryArray, FixedSizeBinaryArray, ListArray, StringArray,
    StructArray, UInt32Array,
};
use arrow::buffer::OffsetBuffer;
use arrow::datatypes::{DataType, Field, UInt32Type};
use parity_scale_codec::{Compact, Decode as _, Encode as _};
use scale_info::{PortableRegistry, TypeDef};

use crate::support::schema::Declared;
use crate::{columns, finney, payload_cases};

/// The phases by index; only the first holds a value, the extrinsic's number.
const PHASES: [&str; 3] = ["ApplyExtrinsic", "Finalization", "Initialization"];

struct Record<'a> {
    phase: &'static str,
    applied: Option<u32>,
    pallet: &'a str,
    name: &'a str,
    event: &'a [u8],
    topics: Vec<[u8; 32]>,
}

pub(crate) fn run() {
    let metadata = finney::metadata();
    let native = finney::v16(&metadata);
    let (types, event) = (&native.types, native.outer_enums.event_enum_ty.id);
    let [value, record] =
        finney::events(native).map(|id| Declared::try_new(Arc::clone(&metadata), id).unwrap());
    for (number, records) in finney::blocks(native) {
        for count in payload_cases::BATCHES {
            let inputs: Vec<_> = records.iter().cycle().take(count).map(Vec::as_slice).collect();
            columns::round_trip(
                &record,
                &format!("{count} System.Events records of block {number}"),
                &inputs,
                ("scale-decode", |inputs| {
                    let records: Vec<_> =
                        inputs.iter().map(|input| read(&mut &input[..], event, types)).collect();
                    array(&records, &record.field)
                }),
                ("scale-decode", |column| {
                    let records = column.as_struct();
                    (0..count)
                        .map(|row| {
                            let mut output = Vec::new();
                            write(records, row, event, types, &mut output);
                            output
                        })
                        .collect()
                }),
            );
            let whole = [Compact(count as u32).encode(), inputs.concat()].concat();
            columns::round_trip(
                &value,
                &format!("one System.Events value of {count} records of block {number}"),
                &[&whole],
                ("scale-decode", |inputs| {
                    let mut input = inputs[0];
                    let Compact(count) = Compact::<u32>::decode(&mut input).unwrap();
                    let records: Vec<_> =
                        (0..count).map(|_| read(&mut input, event, types)).collect();
                    let DataType::List(item) = value.field.data_type() else {
                        panic!("System.Events is a list")
                    };
                    Arc::new(ListArray::new(
                        Arc::clone(item),
                        OffsetBuffer::from_lengths([records.len()]),
                        array(&records, item),
                        None,
                    ))
                }),
                ("scale-decode", |column| {
                    let records = column.as_list::<i32>().value(0);
                    let mut output = Compact(records.len() as u32).encode();
                    for row in 0..records.len() {
                        write(records.as_struct(), row, event, types, &mut output);
                    }
                    vec![output]
                }),
            );
        }
    }
}

fn read<'a>(input: &mut &'a [u8], event: u32, types: &'a PortableRegistry) -> Record<'a> {
    let phase = PHASES[usize::from(u8::decode(input).unwrap())];
    let applied = (phase == PHASES[0]).then(|| u32::decode(input).unwrap());
    let start = *input;
    columns::skip(input, event, types);
    let encoded = &start[..start.len() - input.len()];
    let variant = |id: u32, index: u8| {
        let TypeDef::Variant(choices) = &types.resolve(id).unwrap().type_def else {
            panic!("events are enums of enums")
        };
        choices.variants.iter().find(|variant| variant.index == index).unwrap()
    };
    let pallet = variant(event, encoded[0]);
    Record {
        phase,
        applied,
        pallet: &pallet.name,
        name: &variant(pallet.fields[0].ty.id, encoded[1]).name,
        event: encoded,
        topics: Vec::decode(input).unwrap(),
    }
}

fn array(records: &[Record<'_>], field: &Field) -> ArrayRef {
    let members = columns::fields(field);
    let phases = StructArray::new(
        columns::fields(&members[0]).clone(),
        vec![
            Arc::new(StringArray::from_iter_values(records.iter().map(|record| record.phase))),
            Arc::new(UInt32Array::from_iter(records.iter().map(|record| record.applied))),
        ],
        None,
    );
    let events = StructArray::new(
        columns::fields(&members[1]).clone(),
        vec![
            Arc::new(StringArray::from_iter_values(records.iter().map(|record| record.pallet))),
            Arc::new(StringArray::from_iter_values(records.iter().map(|record| record.name))),
            Arc::new(BinaryArray::from_iter_values(records.iter().map(|record| record.event))),
        ],
        None,
    );
    let DataType::List(topic) = members[2].data_type() else { panic!("topics are a list") };
    let topics: Vec<_> =
        records.iter().flat_map(|record| record.topics.as_flattened()).copied().collect();
    let topics = ListArray::new(
        Arc::clone(topic),
        OffsetBuffer::from_lengths(records.iter().map(|record| record.topics.len())),
        Arc::new(FixedSizeBinaryArray::new(32, topics.into(), None)),
        None,
    );
    Arc::new(StructArray::new(
        members.clone(),
        vec![Arc::new(phases), Arc::new(events), Arc::new(topics)],
        None,
    ))
}

fn write(
    records: &StructArray,
    row: usize,
    event: u32,
    types: &PortableRegistry,
    output: &mut Vec<u8>,
) {
    let phases = records.column(0).as_struct();
    let phase = phases.column(0).as_string::<i32>().value(row);
    let index = PHASES.iter().position(|name| *name == phase).unwrap();
    (index as u8).encode_to(output);
    if index == 0 {
        phases.column(1).as_primitive::<UInt32Type>().value(row).encode_to(output);
    }
    let encoded = records.column(1).as_struct().column(2).as_binary::<i32>().value(row);
    let mut rest = encoded;
    columns::skip(&mut rest, event, types);
    assert_eq!(rest, b"");
    output.extend_from_slice(encoded);
    let topics = records.column(2).as_list::<i32>().value(row);
    Compact(topics.len() as u32).encode_to(output);
    for topic in topics.as_fixed_size_binary().iter() {
        output.extend_from_slice(topic.unwrap());
    }
}
