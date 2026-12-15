//! Byte length and map width varied independently of batch length, with the same SCALE input
//! decoded by the codec into Arrow and the same values encoded by the codec directly.

use std::sync::Arc;

use arrow::array::ArrayRef;
use arrow::datatypes::Field;
use parity_scale_codec::{DecodeAll, Encode};
use scale_info::TypeInfo;

use crate::payload_cases;

const ROWS: usize = 4096;

pub(crate) fn run() {
    series(
        "byte strings",
        "bytes",
        &payload_cases::BYTE_WIDTHS,
        payload_cases::bytes,
        payload_cases::binary_column,
    );
    series(
        "maps",
        "entries",
        &payload_cases::MAP_WIDTHS,
        payload_cases::map,
        payload_cases::map_column,
    );
}

fn series<T: Encode + DecodeAll + TypeInfo + 'static>(
    shape: &str,
    unit: &str,
    widths: &[usize],
    value: impl Fn(usize, usize) -> T,
    array: impl Fn(&[T], &Field) -> ArrayRef,
) {
    let declared = crate::columns::schema::<T>();
    let program = declared.program();
    let field = &declared.field;
    for &width in widths {
        let values: Vec<_> = (0..payload_cases::MAX_ROWS).map(|row| value(row, width)).collect();
        let encoded: Vec<_> = values.iter().map(Encode::encode).collect();
        for count in payload_cases::BATCHES {
            let name = format!("{count} {shape} of {width} {unit}");
            let iterations = (ROWS / count) as u32;
            let values = &values[..count];
            let inputs: Vec<_> = encoded[..count].iter().map(Vec::as_slice).collect();
            let mut rest = inputs.clone();
            let mut decode =
                || crate::columns::finish(crate::columns::fill(&program, &inputs, &mut rest));
            let column = decode();
            let column = Arc::clone(column.value());
            let encode = || {
                (0..count).map(|index| declared.encode(column.as_ref(), index)).collect::<Vec<_>>()
            };

            shukuzo_test_utils::bench::bench(&format!("decode {name}"), iterations, &mut decode);
            shukuzo_test_utils::bench::bench(
                &format!("read {name} with parity-scale-codec into Arrow"),
                iterations,
                || {
                    let decoded: Vec<_> = inputs
                        .iter()
                        .map(|input| T::decode_all(&mut &input[..]).unwrap())
                        .collect();
                    array(&decoded, field)
                },
            );
            shukuzo_test_utils::bench::bench(&format!("encode {name}"), iterations, encode);
            shukuzo_test_utils::bench::bench(
                &format!("write {name} with parity-scale-codec"),
                iterations,
                || values.iter().map(Encode::encode).collect::<Vec<_>>(),
            );
            crate::columns::measure_pass(&declared, &program, &inputs, &name, iterations);
        }
    }
}
