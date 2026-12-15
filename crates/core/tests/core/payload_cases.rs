//! The widths and batch sizes of the byte string and map payloads.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{ArrayRef, BinaryViewArray, ListArray, StructArray, UInt32Array, UInt64Array};
use arrow::buffer::OffsetBuffer;
use arrow::datatypes::{DataType, Field};

pub(crate) const MAX_ROWS: usize = 256;
pub(crate) const BATCHES: [usize; 3] = [1, 16, MAX_ROWS];
pub(crate) const BYTE_WIDTHS: [usize; 3] = [0, 32, 4096];
pub(crate) const MAP_WIDTHS: [usize; 3] = [0, 4, 64];

pub(crate) fn bytes(row: usize, width: usize) -> Vec<u8> {
    vec![u8::try_from(row).unwrap(); width]
}

pub(crate) fn map(row: usize, width: usize) -> BTreeMap<u32, u64> {
    (0..width).map(|key| (u32::try_from(key).unwrap(), (row * width + key) as u64)).collect()
}

pub(crate) fn binary_column(values: &[Vec<u8>], _: &Field) -> ArrayRef {
    Arc::new(BinaryViewArray::from_iter_values(values))
}

pub(crate) fn map_column(values: &[BTreeMap<u32, u64>], field: &Field) -> ArrayRef {
    let DataType::List(entry) = field.data_type() else { panic!("a map is a list of entries") };
    let DataType::Struct(fields) = entry.data_type() else {
        panic!("a map entry is a key and value")
    };
    let entries = StructArray::new(
        fields.clone(),
        vec![
            Arc::new(UInt32Array::from_iter_values(
                values.iter().flat_map(|map| map.keys().copied()),
            )),
            Arc::new(UInt64Array::from_iter_values(
                values.iter().flat_map(|map| map.values().copied()),
            )),
        ],
        None,
    );
    Arc::new(ListArray::new(
        Arc::clone(entry),
        OffsetBuffer::from_lengths(values.iter().map(BTreeMap::len)),
        Arc::new(entries),
        None,
    ))
}
