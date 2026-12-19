//! Text and binary columns with one offset per row and one contiguous payload.

use std::sync::Arc;

use arrow::array::{
    ArrayBuilder as _, ArrayRef, BinaryBuilder, GenericByteBuilder, StringArray, StringBuilder,
};
use arrow::datatypes::ByteArrayType;
use parity_scale_codec::{Compact, Decode as _};

use crate::decode::program::{self, Padded};
use crate::decode::{DecodeError, admission};
use crate::memory::Charge;

impl<T: ByteArrayType> Padded for GenericByteBuilder<T> {
    fn written(&self) -> usize {
        self.len()
    }

    fn pad(&mut self, count: usize) {
        self.append_nulls(count);
    }
}

pub(crate) fn read<'input>(input: &mut &'input [u8]) -> Result<&'input [u8], DecodeError> {
    let length = Compact::<u32>::decode(input)?.0;
    program::take(input, program::to_usize(length))
}

/// Admits one offset per row and the final offset before building a byte column.
pub fn offsets(rows: usize, charge: &mut Charge) -> Result<(), DecodeError> {
    admission::reserve(charge, (rows + 1) * size_of::<i32>())
}

/// Copies the selected byte strings into a single allocation of known size.
pub fn binary<'input, I: ExactSizeIterator<Item = Option<&'input [u8]>> + Clone>(
    values: I,
    charge: &mut Charge,
) -> Result<ArrayRef, DecodeError> {
    let bytes = values.clone().flatten().map(<[u8]>::len).sum();
    program::extent(bytes, 0)?;
    offsets(values.len(), charge)?;
    admission::reserve(charge, bytes + values.len().div_ceil(8))?;
    let mut column = BinaryBuilder::with_capacity(values.len(), bytes);
    column.extend(values);
    Ok(Arc::new(column.finish()))
}

/// The caller admits offsets and starts with zero payload capacity.
pub fn append<T: ByteArrayType<Offset = i32>>(
    column: &mut GenericByteBuilder<T>,
    value: &T::Native,
    charge: &mut Charge,
) -> Result<(), DecodeError> {
    let bytes: &[u8] = value.as_ref();
    program::extent(column.values_slice().len(), program::to_u64(bytes.len()))?;
    let needed = column.values_slice().len() + bytes.len();
    let capacity = column.values_capacity();
    let held = charge.bytes();
    if needed > capacity {
        let next = needed.max(8).max(capacity.saturating_mul(2));
        admission::reserve(charge, next)?;
    }
    column.append_value(value);
    if needed > capacity {
        charge.record(held + (column.values_capacity() - capacity));
    }
    Ok(())
}

pub(crate) fn tags<'name, Names: ExactSizeIterator<Item = &'name str> + Clone>(
    names: Names,
    charge: &mut Charge,
) -> Result<StringArray, DecodeError> {
    let bytes = names.clone().map(str::len).sum();
    program::extent(bytes, 0)?;
    admission::reserve(charge, bytes + (names.len() + 1) * size_of::<i32>())?;
    let mut column = StringBuilder::with_capacity(names.len(), bytes);
    for name in names {
        column.append_value(name);
    }
    Ok(column.finish())
}

/// Builds one text column from the selected pallet or variant names.
pub fn outer<I: ExactSizeIterator<Item = u32>>(
    outer: &program::walk::Stored,
    ids: I,
    charge: &mut Charge,
) -> Result<ArrayRef, DecodeError> {
    offsets(ids.len(), charge)?;
    let mut column = StringBuilder::with_capacity(ids.len(), 0);
    for id in ids {
        append(&mut column, outer.label(id), charge)?;
    }
    Ok(Arc::new(column.finish()))
}
