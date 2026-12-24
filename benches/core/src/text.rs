//! UTF-8 byte lengths and Unicode scalar widths varied independently of row count, beside
//! codec conversion, direct Arrow columns and metadata-driven skipping.

use std::sync::Arc;

use arrow::array::{StringArray, StringBuilder};

use crate::support::schema;
use crate::{columns, payload_cases};

pub(crate) fn run() {
    let strings = schema::schema::<String>();
    for repeats in [0, 4, 512] {
        let values: Vec<_> = (0..payload_cases::MAX_ROWS)
            .map(|row| ["a\u{1f980}\u{d55c}", "b\u{1f980}\u{ae00}"][row % 2].repeat(repeats))
            .collect();
        columns::measure(
            &strings,
            &format!("UTF8 strings of {} bytes", repeats * 8),
            &values,
            |values, _| Arc::new(StringArray::from_iter_values(values)),
        );
    }
    let characters = schema::schema::<char>();
    for character in ['A', '\u{e9}', '\u{d55c}', '\u{1f980}'] {
        let values = vec![u32::from(character); payload_cases::MAX_ROWS];
        columns::measure(
            &characters,
            &format!("Unicode scalars of {} UTF8 bytes", character.len_utf8()),
            &values,
            |values, _| {
                let mut builder = StringBuilder::with_capacity(values.len(), 0);
                for &value in values {
                    let mut bytes = [0; 4];
                    builder.append_value(char::from_u32(value).unwrap().encode_utf8(&mut bytes));
                }
                Arc::new(builder.finish())
            },
        );
    }
}
