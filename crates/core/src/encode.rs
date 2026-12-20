//! Encodes Arrow scalar leaves as canonical SCALE values.

use core::ops::Range;

use arrow::array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, Decimal256Array, FixedSizeBinaryArray,
    Int8Array, Int16Array, Int32Array, Int64Array, ListArray, StringArray, StringViewArray,
    UInt8Array, UInt16Array, UInt32Array, UInt64Array,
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

/// Writes one non-null scalar of its declared Arrow type when the value fits.
pub(crate) fn write_leaf(
    leaf: Leaf,
    array: &dyn Array,
    index: usize,
    output: &mut Vec<u8>,
) -> bool {
    match leaf {
        Leaf::Bool => cast::<BooleanArray>(array).value(index).encode_to(output),
        Leaf::Unsigned(Width::U8) => cast::<UInt8Array>(array).value(index).encode_to(output),
        Leaf::Unsigned(Width::U16) => cast::<UInt16Array>(array).value(index).encode_to(output),
        Leaf::Unsigned(Width::U32) => cast::<UInt32Array>(array).value(index).encode_to(output),
        Leaf::Unsigned(Width::U64) => cast::<UInt64Array>(array).value(index).encode_to(output),
        Leaf::Signed(Width::U8) => cast::<Int8Array>(array).value(index).encode_to(output),
        Leaf::Signed(Width::U16) => cast::<Int16Array>(array).value(index).encode_to(output),
        Leaf::Signed(Width::U32) => cast::<Int32Array>(array).value(index).encode_to(output),
        Leaf::Signed(Width::U64) => cast::<Int64Array>(array).value(index).encode_to(output),
        Leaf::Unsigned(Width::U128) | Leaf::Compact(Width::U128) => {
            let (value, high) = cast::<Decimal256Array>(array).value(index).to_parts();
            if high != 0 {
                return false;
            }
            if matches!(leaf, Leaf::Compact(_)) {
                Compact(value).encode_to(output);
            } else {
                value.encode_to(output);
            }
        }
        Leaf::Signed(Width::U128) => {
            let Some(value) = cast::<Decimal256Array>(array).value(index).to_i128() else {
                return false;
            };
            value.encode_to(output);
        }
        Leaf::Compact(Width::U8) => {
            Compact(cast::<UInt8Array>(array).value(index)).encode_to(output)
        }
        Leaf::Compact(Width::U16) => {
            Compact(cast::<UInt16Array>(array).value(index)).encode_to(output)
        }
        Leaf::Compact(Width::U32) => {
            Compact(cast::<UInt32Array>(array).value(index)).encode_to(output)
        }
        Leaf::Compact(Width::U64) => {
            Compact(cast::<UInt64Array>(array).value(index)).encode_to(output)
        }
        Leaf::Char => {
            let mut chars = text(array, index).chars();
            let (Some(char), None) = (chars.next(), chars.next()) else { return false };
            u32::from(char).encode_to(output);
        }
        Leaf::Str => {
            let value = text(array, index).as_bytes();
            compact(value.len()).encode_to(output);
            output.extend_from_slice(value);
        }
        Leaf::Wide => {
            let value = cast::<FixedSizeBinaryArray>(array).value(index);
            output.extend(value.iter().rev().copied());
        }
        Leaf::Account(_) => unreachable!("leaf encoding handles accounts directly"),
        Leaf::Bytes(count) => {
            let value = bytes(array, index);
            match count {
                Some(0) if !value.is_empty() => return false,
                Some(_) => {}
                None => compact(value.len()).encode_to(output),
            }
            output.extend_from_slice(value);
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

fn compact(len: usize) -> Compact<u32> {
    // reason: every length an Arrow array holds fits in 32 bits.
    Compact(u32::try_from(len).expect("an Arrow length fits in 32 bits"))
}

fn text(array: &dyn Array, index: usize) -> &str {
    if array.data_type() == &DataType::Utf8View {
        cast::<StringViewArray>(array).value(index)
    } else {
        cast::<StringArray>(array).value(index)
    }
}

fn bytes(array: &dyn Array, index: usize) -> &[u8] {
    if array.data_type() == &DataType::BinaryView {
        cast::<BinaryViewArray>(array).value(index)
    } else if matches!(array.data_type(), DataType::FixedSizeBinary(_)) {
        cast::<FixedSizeBinaryArray>(array).value(index)
    } else {
        cast::<BinaryArray>(array).value(index)
    }
}

fn cast<T: Array + 'static>(array: &dyn Array) -> &T {
    // reason: alignment checks the Arrow datatype before calling write_leaf or append_bits.
    array.as_any().downcast_ref().expect("declared Arrow array matches the leaf")
}
