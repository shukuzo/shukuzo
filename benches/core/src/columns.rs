//! Values of one declared type decoded, encoded and passed over by the core library, beside
//! another library doing the same work on the same bytes.

use std::sync::Arc;

use arrow::array::ArrayRef;
use arrow::datatypes::{DataType, Field, FieldRef, Fields};
use parity_scale_codec::{Decode, DecodeAll as _, Encode};
use scale_decode::visitor::IgnoreVisitor;
use scale_info::form::PortableForm;
use scale_info::{
    Path, PortableRegistry, PortableType, Type, TypeDef, TypeDefComposite, TypeDefPrimitive,
};
use shukuzo_core::decode::Column;
use shukuzo_core::decode::program::declared::Binding;
use shukuzo_core::decode::program::{Decoder, Program};
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::alignment::{Declaration, Domain};

use crate::payload_cases;
use crate::support::schema::Declared;

/// The rows each line works through, so that every batch size takes about as long.
const ROWS: usize = 1024;

pub(crate) fn iterations(count: usize) -> u32 {
    (ROWS / count) as u32
}

pub(crate) fn fields(field: &Field) -> &Fields {
    let DataType::Struct(fields) = field.data_type() else { panic!("{field} is a struct") };
    fields
}

/// A record of `count` integers, each a type of its own, and the record's id.
pub(crate) fn integers(count: usize) -> (PortableRegistry, u32) {
    let ty = |id, definition: TypeDef<PortableForm>| {
        PortableType::new(id, Type::new(Path::default(), [], definition, Vec::new()))
    };
    let id = count as u32;
    let fields = (0..id).map(|index| {
        scale_info::Field::new(Some(format!("field_{index}")), index.into(), None, Vec::new())
    });
    let record = ty(id, TypeDefComposite::new(fields).into());
    let integers = (0..id).map(|index| ty(index, TypeDefPrimitive::U32.into()));
    (PortableRegistry { types: integers.chain([record]).collect() }, id)
}

pub(crate) fn declare(name: &str, binding: &Binding<'_>) -> FieldRef {
    let mut charge = Charge::default();
    let declaration = Declaration::bound(name, binding, &mut charge).unwrap();
    Arc::clone(Domain::new_charged(&[declaration], &mut charge).unwrap().field())
}

pub(crate) fn fill<'p, 'i>(
    program: &'p Program,
    inputs: &[&'i [u8]],
    rest: &mut [&'i [u8]],
) -> (Decoder<'p, 'i>, Charge) {
    rest.copy_from_slice(inputs);
    let mut charge = Charge::default();
    let decoder = program
        .decoder(inputs.len(), &mut charge)
        .unwrap()
        .extend(&mut *rest, &mut charge)
        .unwrap();
    (decoder, charge)
}

pub(crate) fn finish((decoder, mut charge): (Decoder<'_, '_>, Charge)) -> Column {
    decoder.finish(&mut charge).unwrap()
}

pub(crate) fn skip(input: &mut &[u8], id: u32, types: &PortableRegistry) {
    scale_decode::visitor::decode_with_visitor(input, id, types, IgnoreVisitor::new()).unwrap();
}

/// Measures `values` of a Rust type, whose codec and arrow's own `array` are the other library.
pub(crate) fn measure<T: Encode + Decode>(
    declared: &Declared,
    shape: &str,
    values: &[T],
    array: impl Fn(&[T], &Field) -> ArrayRef,
) {
    let encoded: Vec<_> = values.iter().map(Encode::encode).collect();
    for count in payload_cases::BATCHES {
        let inputs: Vec<_> = encoded[..count].iter().map(Vec::as_slice).collect();
        round_trip(
            declared,
            &format!("{count} {shape}"),
            &inputs,
            ("parity-scale-codec", |inputs| {
                let values: Vec<_> =
                    inputs.iter().map(|input| T::decode_all(&mut &input[..]).unwrap()).collect();
                array(&values, &declared.field)
            }),
            ("parity-scale-codec", |_| values[..count].iter().map(Encode::encode).collect()),
        );
    }
}

/// Measures `inputs`, values of `declared`, in both directions beside `read` and `write`.
pub(crate) fn round_trip(
    declared: &Declared,
    name: &str,
    inputs: &[&[u8]],
    (reader, read): (&str, impl Fn(&[&[u8]]) -> ArrayRef),
    (writer, write): (&str, impl Fn(&ArrayRef) -> Vec<Vec<u8>>),
) {
    let program = declared.program();
    let mut rest = inputs.to_vec();
    let mut decode = || finish(fill(&program, inputs, &mut rest));
    let column = Arc::clone(decode().value());
    let encode = || {
        (0..inputs.len())
            .map(|row| declared.encode(column.as_ref(), row).unwrap().unwrap())
            .collect::<Vec<_>>()
    };
    assert_eq!(column.as_ref(), read(inputs).as_ref(), "{name}");
    assert_eq!(encode(), inputs, "{name}");
    assert_eq!(write(&column), inputs, "{name}");

    let iterations = iterations(inputs.len());
    shukuzo_test_utils::bench::bench(&format!("decode {name}"), iterations, decode);
    shukuzo_test_utils::bench::bench(
        &format!("read {name} into Arrow with {reader}"),
        iterations,
        || read(inputs),
    );
    shukuzo_test_utils::bench::bench(&format!("encode {name}"), iterations, encode);
    shukuzo_test_utils::bench::bench(&format!("write {name} with {writer}"), iterations, || {
        write(&column)
    });
    shukuzo_test_utils::bench::bench(&format!("pass over {name}"), iterations, || {
        for &input in inputs {
            let mut input = input;
            program.pass(&mut input, &mut Charge::default()).unwrap();
            assert_eq!(input, b"");
        }
    });
    shukuzo_test_utils::bench::bench(&format!("skip {name} with scale-decode"), iterations, || {
        for &input in inputs {
            let mut input = input;
            skip(&mut input, declared.id, declared.registry());
            assert_eq!(input, b"");
        }
    });
}
