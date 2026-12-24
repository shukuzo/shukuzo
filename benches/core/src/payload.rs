//! Byte length and map width varied independently of batch length.

use crate::support::schema;
use crate::{columns, payload_cases};

pub(crate) fn run() {
    let bytes = schema::schema::<Vec<u8>>();
    for width in payload_cases::BYTE_WIDTHS {
        let values: Vec<_> =
            (0..payload_cases::MAX_ROWS).map(|row| payload_cases::bytes(row, width)).collect();
        columns::measure(
            &bytes,
            &format!("byte strings of {width} bytes"),
            &values,
            payload_cases::binary_column,
        );
    }
    let maps = schema::schema::<std::collections::BTreeMap<u32, u64>>();
    for width in payload_cases::MAP_WIDTHS {
        let values: Vec<_> =
            (0..payload_cases::MAX_ROWS).map(|row| payload_cases::map(row, width)).collect();
        columns::measure(
            &maps,
            &format!("maps of {width} entries"),
            &values,
            payload_cases::map_column,
        );
    }
}
