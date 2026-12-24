//! Encodes Arrow scalar leaves as canonical SCALE values.

use core::ops::Range;

use arrow::array::{
    Array, BooleanArray, Decimal256Array, FixedSizeBinaryArray, Int8Array, Int16Array, Int32Array,
    Int64Array, ListArray, StringArray, StringViewArray, UInt8Array, UInt16Array, UInt32Array,
    UInt64Array,
};
use arrow::datatypes::DataType;
use parity_scale_codec::{Compact, Encode as _};
use scale_bits::scale::format::Format;

use crate::decode::program::{Leaf, Width};
use crate::memory::{Charge, MemoryError};

pub(crate) fn append_bits(
    list: &ListArray,
    range: Range<usize>,
    format: Format,
    output: &mut Vec<u8>,
) -> bool {
    let values = cast::<BooleanArray>(list.values().as_ref());
    if range.clone().any(|bit| values.is_null(bit)) {
        return false;
    }
    scale_bits::scale::encode_using_format_to(range.map(|bit| values.value(bit)), format, output);
    true
}

/// Writes one non-null scalar of its declared Arrow type when the value fits.
pub(crate) fn write_leaf(
    leaf: Leaf,
    array: &dyn Array,
    index: usize,
    charge: &mut Charge,
    output: &mut Vec<u8>,
) -> Result<bool, MemoryError> {
    match leaf {
        Leaf::Bool => {
            append(&[u8::from(cast::<BooleanArray>(array).value(index))], charge, output)?
        }
        Leaf::Unsigned(Width::U8) => {
            append(&cast::<UInt8Array>(array).value(index).to_le_bytes(), charge, output)?
        }
        Leaf::Unsigned(Width::U16) => {
            append(&cast::<UInt16Array>(array).value(index).to_le_bytes(), charge, output)?
        }
        Leaf::Unsigned(Width::U32) => {
            append(&cast::<UInt32Array>(array).value(index).to_le_bytes(), charge, output)?
        }
        Leaf::Unsigned(Width::U64) => {
            append(&cast::<UInt64Array>(array).value(index).to_le_bytes(), charge, output)?
        }
        Leaf::Signed(Width::U8) => {
            append(&cast::<Int8Array>(array).value(index).to_le_bytes(), charge, output)?
        }
        Leaf::Signed(Width::U16) => {
            append(&cast::<Int16Array>(array).value(index).to_le_bytes(), charge, output)?
        }
        Leaf::Signed(Width::U32) => {
            append(&cast::<Int32Array>(array).value(index).to_le_bytes(), charge, output)?
        }
        Leaf::Signed(Width::U64) => {
            append(&cast::<Int64Array>(array).value(index).to_le_bytes(), charge, output)?
        }
        Leaf::Unsigned(Width::U128) => {
            let (value, high) = cast::<Decimal256Array>(array).value(index).to_parts();
            if high != 0 {
                return Ok(false);
            }
            append(&value.to_le_bytes(), charge, output)?;
        }
        Leaf::Signed(Width::U128) => {
            let Some(value) = cast::<Decimal256Array>(array).value(index).to_i128() else {
                return Ok(false);
            };
            append(&value.to_le_bytes(), charge, output)?;
        }
        Leaf::Char => {
            let mut chars = text(array, index).chars();
            let (Some(char), None) = (chars.next(), chars.next()) else { return Ok(false) };
            append(&u32::from(char).to_le_bytes(), charge, output)?;
        }
        Leaf::Str => append_prefixed(text(array, index).as_bytes(), charge, output)?,
        Leaf::Wide => {
            let value = cast::<FixedSizeBinaryArray>(array).value(index);
            charge.reserve(output, value.len())?;
            output.extend(value.iter().rev().copied());
        }
        Leaf::Account(_) | Leaf::Bytes(_) | Leaf::Compact(_) => {
            unreachable!("alignment writes accounts, bytes and compacts directly")
        }
    }
    Ok(true)
}

/// Writes `bytes` behind their compact length.
pub(crate) fn append_prefixed(
    bytes: &[u8],
    charge: &mut Charge,
    output: &mut Vec<u8>,
) -> Result<(), MemoryError> {
    let length = Compact(u32::try_from(bytes.len()).expect("an Arrow length fits in 32 bits"));
    charge.reserve(output, length.encoded_size() + bytes.len())?;
    length.encode_to(output);
    output.extend_from_slice(bytes);
    Ok(())
}

pub(crate) fn append(
    bytes: &[u8],
    charge: &mut Charge,
    output: &mut Vec<u8>,
) -> Result<(), MemoryError> {
    charge.reserve(output, bytes.len())?;
    output.extend_from_slice(bytes);
    Ok(())
}

pub(crate) fn offsets(array: &ListArray, index: usize) -> Range<usize> {
    let pair = array.value_offsets().get(index..).and_then(<[i32]>::first_chunk::<2>);
    // reason: an Arrow list has one offset at each end of every row.
    let Some(&[from, to]) = pair else { unreachable!("list row has two offsets") };
    // reason: an Arrow list offset is never negative.
    let (Ok(from), Ok(to)) = (usize::try_from(from), usize::try_from(to)) else {
        unreachable!("list offsets are not negative")
    };
    from..to
}

fn text(array: &dyn Array, index: usize) -> &str {
    if array.data_type() == &DataType::Utf8View {
        cast::<StringViewArray>(array).value(index)
    } else {
        cast::<StringArray>(array).value(index)
    }
}

fn cast<T: Array + 'static>(array: &dyn Array) -> &T {
    // reason: alignment checks the Arrow datatype before calling write_leaf or append_bits.
    array.as_any().downcast_ref().expect("declared Arrow array matches the leaf")
}
