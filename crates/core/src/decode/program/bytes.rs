//! Text and binary columns with one offset per row and one contiguous payload.

use std::sync::Arc;

use arrow::array::{
    ArrayBuilder, ArrayRef, BinaryBuilder, GenericByteBuilder, StringArray, StringBuilder,
};
use arrow::datatypes::ByteArrayType;
use parity_scale_codec::{Compact, Decode as _};

use crate::decode::program::{self, Padded};
use crate::decode::{DecodeError, admission};
use crate::memory::{Charge, MemoryError};

impl<T: ByteArrayType> Padded for GenericByteBuilder<T> {
    #[inline]
    fn rows(&self) -> usize {
        ArrayBuilder::len(self)
    }

    #[inline]
    fn pad(&mut self, count: usize) -> Result<(), MemoryError> {
        self.append_nulls(count);
        Ok(())
    }
}

pub(crate) fn read<'input>(input: &mut &'input [u8]) -> Result<&'input [u8], DecodeError> {
    let length = Compact::<u32>::decode(input)?.0;
    program::take(input, program::to_usize(length))
}

/// Copies the selected byte strings into a single allocation of known size.
pub fn binary<'input, I: ExactSizeIterator<Item = Option<&'input [u8]>> + Clone>(
    values: I,
) -> Result<ArrayRef, DecodeError> {
    let bytes = values.clone().flatten().map(<[u8]>::len).sum();
    program::extent(bytes, 0)?;
    let mut column = BinaryBuilder::with_capacity(values.len(), bytes);
    column.extend(values);
    Ok(Arc::new(column.finish()))
}

/// Appends one value while the column's payload keeps within its offsets.
pub fn append<T: ByteArrayType<Offset = i32>>(
    column: &mut GenericByteBuilder<T>,
    value: &T::Native,
) -> Result<(), DecodeError> {
    let bytes: &[u8] = value.as_ref();
    program::extent(column.values_slice().len(), program::to_u64(bytes.len()))?;
    column.append_value(value);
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
pub fn outer<I: ExactSizeIterator<Item = u32> + Clone>(
    outer: &program::walk::Stored,
    ids: I,
) -> Result<ArrayRef, DecodeError> {
    Ok(Arc::new(tags(ids.map(|id| outer.label(id)), &mut Charge::default())?))
}
