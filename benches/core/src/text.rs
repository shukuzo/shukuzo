//! UTF-8 byte lengths and Unicode scalar widths varied independently of row count, beside
//! codec conversion, direct Arrow columns and metadata-driven skipping.

use std::sync::Arc;

use arrow::array::{StringArray, StringBuilder};

const COUNT: usize = 256;

pub(crate) fn run() {
    let strings = crate::columns::schema::<String>();
    for repeats in [0, 4, 512] {
        let values: Vec<_> = (0..COUNT)
            .map(|row| ["a\u{1f980}\u{d55c}", "b\u{1f980}\u{ae00}"][row % 2].repeat(repeats))
            .collect();
        crate::columns::measure(
            &strings,
            &format!("UTF8 strings of {} bytes", repeats * 8),
            &values,
            |values, _| Arc::new(StringArray::from_iter_values(values)),
        );
    }
    let characters = crate::columns::schema::<char>();
    for character in ['A', '\u{e9}', '\u{d55c}', '\u{1f980}'] {
        let values = vec![u32::from(character); COUNT];
        crate::columns::measure(
            &characters,
            &format!("Unicode scalars of {} UTF8 bytes", character.len_utf8()),
            &values,
            |values, _| {
                let mut builder = StringBuilder::with_capacity(values.len(), values.len() * 4);
                for &value in values {
                    let mut bytes = [0; 4];
                    builder.append_value(char::from_u32(value).unwrap().encode_utf8(&mut bytes));
                }
                Arc::new(builder.finish())
            },
        );
    }
}
