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

/// Writes `bytes` behind their compact length.
pub(crate) fn append_prefixed(bytes: &[u8], output: &mut Vec<u8>) {
    let length = Compact(u32::try_from(bytes.len()).expect("an Arrow length fits in 32 bits"));
    output.reserve(length.encoded_size() + bytes.len());
    length.encode_to(output);
    output.extend_from_slice(bytes);
}

/// Writes one non-null scalar of its declared Arrow type when the value fits.
pub(crate) fn write_leaf(
    leaf: Leaf,
    array: &dyn Array,
    index: usize,
    output: &mut Vec<u8>,
) -> bool {
    match leaf {
        Leaf::Bool => {
            output.extend_from_slice(&[u8::from(cast::<BooleanArray>(array).value(index))])
        }
        Leaf::Unsigned(Width::U8) => {
            output.extend_from_slice(&cast::<UInt8Array>(array).value(index).to_le_bytes())
        }
        Leaf::Unsigned(Width::U16) => {
            output.extend_from_slice(&cast::<UInt16Array>(array).value(index).to_le_bytes())
        }
        Leaf::Unsigned(Width::U32) => {
            output.extend_from_slice(&cast::<UInt32Array>(array).value(index).to_le_bytes())
        }
        Leaf::Unsigned(Width::U64) => {
            output.extend_from_slice(&cast::<UInt64Array>(array).value(index).to_le_bytes())
        }
        Leaf::Signed(Width::U8) => {
            output.extend_from_slice(&cast::<Int8Array>(array).value(index).to_le_bytes())
        }
        Leaf::Signed(Width::U16) => {
            output.extend_from_slice(&cast::<Int16Array>(array).value(index).to_le_bytes())
        }
        Leaf::Signed(Width::U32) => {
            output.extend_from_slice(&cast::<Int32Array>(array).value(index).to_le_bytes())
        }
        Leaf::Signed(Width::U64) => {
            output.extend_from_slice(&cast::<Int64Array>(array).value(index).to_le_bytes())
        }
        Leaf::Unsigned(Width::U128) => {
            let (value, high) = cast::<Decimal256Array>(array).value(index).to_parts();
            if high != 0 {
                return false;
            }
            output.extend_from_slice(&value.to_le_bytes());
        }
        Leaf::Signed(Width::U128) => {
            let Some(value) = cast::<Decimal256Array>(array).value(index).to_i128() else {
                return false;
            };
            output.extend_from_slice(&value.to_le_bytes());
        }
        Leaf::Char => {
            let mut chars = text(array, index).chars();
            let (Some(char), None) = (chars.next(), chars.next()) else { return false };
            output.extend_from_slice(&u32::from(char).to_le_bytes());
        }
        Leaf::Str => append_prefixed(text(array, index).as_bytes(), output),
        Leaf::Wide => {
            let value = cast::<FixedSizeBinaryArray>(array).value(index);
            output.extend(value.iter().rev().copied());
        }
        Leaf::Account(_) | Leaf::Bytes(_) | Leaf::Compact(_) => {
            unreachable!("alignment writes accounts, bytes and compacts directly")
        }
    }
    true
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
