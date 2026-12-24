//! Selected struct fields, including nested fields and no fields, beside a metadata visitor
//! that validates omitted values and constructs the same Arrow output.

use std::sync::Arc;

use arrow::array::{ArrayRef, NullArray, StructArray, UInt32Array, UInt64Array};
use arrow::datatypes::Field;
use parity_scale_codec::Encode;
use scale_decode::visitor::types::Composite;
use scale_decode::visitor::{DecodeError, IgnoreVisitor, Visitor};
use scale_info::{PortableRegistry, TypeInfo};

use crate::support::schema;
use crate::{columns, payload_cases};

#[derive(Encode, TypeInfo)]
struct Record {
    number: u32,
    payload: Vec<u8>,
    pair: Pair,
    tail: Vec<u16>,
}

#[derive(Encode, TypeInfo)]
struct Pair {
    amount: u64,
    flag: bool,
}

pub(crate) fn run() {
    let declared = schema::schema::<Record>();
    let id = declared.id;
    let sizes = [0, 32, 4096].map(|bytes| {
        let encoded: Vec<_> = (0..payload_cases::MAX_ROWS)
            .map(|row| {
                Record {
                    number: row as u32,
                    payload: vec![row as u8; bytes],
                    pair: Pair { amount: (row as u64) << 32, flag: row % 2 == 0 },
                    tail: vec![row as u16; 4],
                }
                .encode()
            })
            .collect();
        (bytes, encoded)
    });
    for (name, paths, selected) in [
        ("nothing", &[][..], [false, false]),
        ("number", &[&[0][..]][..], [true, false]),
        ("pair amount", &[&[2, 0][..]][..], [false, true]),
        ("number and pair amount", &[&[0][..], &[2, 0][..]][..], [true, true]),
    ] {
        let program = declared.selected(paths);
        for (bytes, encoded) in &sizes {
            for count in payload_cases::BATCHES {
                let inputs: Vec<_> = encoded[..count].iter().map(Vec::as_slice).collect();
                let mut rest = inputs.clone();
                let mut decode = || columns::finish(columns::fill(&program, &inputs, &mut rest));
                let library = || {
                    let values: Vec<_> = inputs
                        .iter()
                        .map(|input| {
                            let mut input = *input;
                            scale_decode::visitor::decode_with_visitor(
                                &mut input,
                                id,
                                declared.registry(),
                                RecordVisitor(selected),
                            )
                            .unwrap()
                        })
                        .collect();
                    array(&values, program.field(), selected)
                };
                assert_eq!(decode().value().as_ref(), library().as_ref());
                let name = format!("{count} structs with {bytes} omitted bytes selecting {name}");
                let iterations = columns::iterations(count);
                shukuzo_test_utils::bench::bench(&format!("decode {name}"), iterations, decode);
                shukuzo_test_utils::bench::bench(
                    &format!("visit {name} with scale-decode and Arrow"),
                    iterations,
                    library,
                );
            }
        }
    }
}

fn array(values: &[(Option<u64>, Option<u64>)], field: &Field, selected: [bool; 2]) -> ArrayRef {
    if selected == [false, false] {
        return Arc::new(NullArray::new(values.len()));
    }
    let members = columns::fields(field);
    let mut columns: Vec<ArrayRef> = Vec::new();
    if selected[0] {
        columns.push(Arc::new(UInt32Array::from_iter_values(
            values.iter().map(|value| value.0.unwrap() as u32),
        )));
    }
    if selected[1] {
        let pair = &members[columns.len()];
        let amounts =
            Arc::new(UInt64Array::from_iter_values(values.iter().map(|value| value.1.unwrap())));
        columns.push(Arc::new(StructArray::new(
            columns::fields(pair).clone(),
            vec![amounts],
            None,
        )));
    }
    Arc::new(StructArray::new(members.clone(), columns, None))
}

struct RecordVisitor([bool; 2]);

impl Visitor for RecordVisitor {
    type Value<'scale, 'resolver> = (Option<u64>, Option<u64>);
    type Error = DecodeError;
    type TypeResolver = PortableRegistry;

    fn visit_composite<'scale, 'resolver>(
        self,
        value: &mut Composite<'scale, 'resolver, PortableRegistry>,
        _: u32,
    ) -> Result<Self::Value<'scale, 'resolver>, DecodeError> {
        let number = if self.0[0] {
            Some(value.decode_item(Integer).unwrap()?)
        } else {
            value.decode_item(IgnoreVisitor::new()).unwrap()?;
            None
        };
        value.decode_item(IgnoreVisitor::new()).unwrap()?;
        let amount = value.decode_item(PairVisitor(self.0[1])).unwrap()?;
        value.decode_item(IgnoreVisitor::new()).unwrap()?;
        Ok((number, amount))
    }
}

struct PairVisitor(bool);

impl Visitor for PairVisitor {
    type Value<'scale, 'resolver> = Option<u64>;
    type Error = DecodeError;
    type TypeResolver = PortableRegistry;

    fn visit_composite<'scale, 'resolver>(
        self,
        value: &mut Composite<'scale, 'resolver, PortableRegistry>,
        _: u32,
    ) -> Result<Self::Value<'scale, 'resolver>, DecodeError> {
        let amount = if self.0 {
            Some(value.decode_item(Integer).unwrap()?)
        } else {
            value.decode_item(IgnoreVisitor::new()).unwrap()?;
            None
        };
        value.decode_item(IgnoreVisitor::new()).unwrap()?;
        Ok(amount)
    }
}

struct Integer;

impl Visitor for Integer {
    type Value<'scale, 'resolver> = u64;
    type Error = DecodeError;
    type TypeResolver = PortableRegistry;

    fn visit_u32<'scale, 'resolver>(
        self,
        value: u32,
        _: u32,
    ) -> Result<Self::Value<'scale, 'resolver>, Self::Error> {
        Ok(u64::from(value))
    }

    fn visit_u64<'scale, 'resolver>(
        self,
        value: u64,
        _: u32,
    ) -> Result<Self::Value<'scale, 'resolver>, Self::Error> {
        Ok(value)
    }
}
