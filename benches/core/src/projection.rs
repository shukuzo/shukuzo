//! Selected struct fields, including nested fields and no fields, beside a metadata visitor
//! that validates omitted values and constructs the same Arrow output.

use std::sync::Arc;

use arrow::array::{ArrayRef, NullArray, StructArray, UInt32Array, UInt64Array};
use arrow::datatypes::{DataType, Field, Fields};
use parity_scale_codec::Encode;
use scale_decode::visitor::types::Composite;
use scale_decode::visitor::{DecodeError, IgnoreVisitor, Visitor};
use scale_info::{PortableRegistry, Registry, TypeInfo};
use shukuzo_core::decode::program::Program;
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::Schema;

const COUNT: usize = 256;
const ROWS: usize = 4096;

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
    let mut registry = Registry::new();
    let id = registry.register_type(&scale_info::meta_type::<Record>()).id;
    let metadata = crate::columns::metadata(registry.into());
    let schema = Schema::try_new(Arc::new(metadata), &[0; 32], &[("value", id)]).unwrap();
    let sizes = [0, 32, 4096].map(|bytes| {
        let values: Vec<_> = (0..COUNT)
            .map(|row| Record {
                number: row as u32,
                payload: vec![row as u8; bytes],
                pair: Pair { amount: (row as u64) << 32, flag: row % 2 == 0 },
                tail: vec![row as u16; 4],
            })
            .collect();
        let encoded: Vec<_> = values.iter().map(Encode::encode).collect();
        (bytes, values, encoded)
    });
    for (name, paths, selected) in [
        ("nothing", vec![], [false, false]),
        ("number", vec![vec![0]], [true, false]),
        ("pair amount", vec![vec![2, 0]], [false, true]),
        ("number and pair amount", vec![vec![0], vec![2, 0]], [true, true]),
    ] {
        let program = Program::selected(&schema, 0, &paths).unwrap();
        for count in [1, 16, COUNT] {
            let nulls = || {
                let mut charge = Charge::default();
                let mut decoder = program.decoder(count, 0, &mut charge).unwrap();
                for _ in 0..count {
                    decoder.append_null(&mut charge).unwrap();
                }
                decoder.finish(&mut charge).unwrap()
            };
            let expected = arrow::array::new_null_array(program.field().data_type(), count);
            assert_eq!(nulls().value().as_ref(), expected.as_ref());
            let iterations = (ROWS / count) as u32;
            shukuzo_test_utils::bench::bench(
                &format!("append and finish {count} null rows selecting {name}"),
                iterations,
                nulls,
            );
            shukuzo_test_utils::bench::bench(
                &format!("build {count} null rows selecting {name} with Arrow"),
                iterations,
                || arrow::array::new_null_array(program.field().data_type(), count),
            );
        }
        for (bytes, values, encoded) in &sizes {
            for count in [1, 16, COUNT] {
                let inputs: Vec<_> = encoded[..count].iter().map(Vec::as_slice).collect();
                let bytes_total = inputs.iter().map(|input| input.len()).sum();
                let mut rest = inputs.clone();
                let mut decode = || {
                    crate::columns::finish(crate::columns::fill(
                        &program,
                        &inputs,
                        &mut rest,
                        bytes_total,
                    ))
                };
                let library = || {
                    let values: Vec<_> = inputs
                        .iter()
                        .map(|input| {
                            let mut input = *input;
                            let value = scale_decode::visitor::decode_with_visitor(
                                &mut input,
                                id,
                                schema.registry(),
                                RecordVisitor(selected),
                            )
                            .unwrap();
                            assert_eq!(input, <&[u8]>::default());
                            value
                        })
                        .collect();
                    array(&values, program.field(), selected)
                };
                let expected: Vec<_> = values[..count]
                    .iter()
                    .map(|value| (Some(u64::from(value.number)), Some(value.pair.amount)))
                    .collect();
                let expected = array(&expected, program.field(), selected);
                assert_eq!(decode().value().as_ref(), expected.as_ref());
                assert_eq!(library().as_ref(), expected.as_ref());
                let name = format!("{count} structs with {bytes} omitted bytes selecting {name}");
                let iterations = (ROWS / count) as u32;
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

fn fields(field: &Field) -> &Fields {
    let DataType::Struct(fields) = field.data_type() else {
        panic!("selected members form a struct")
    };
    fields
}

fn array(values: &[(Option<u64>, Option<u64>)], field: &Field, selected: [bool; 2]) -> ArrayRef {
    if selected == [false, false] {
        return Arc::new(NullArray::new(values.len()));
    }
    let members = fields(field);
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
        columns.push(Arc::new(StructArray::new(fields(pair).clone(), vec![amounts], None)));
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
