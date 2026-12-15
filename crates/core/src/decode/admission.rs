use arrow::array::{
    ArrayBuilder, ArrayData, ArrayRef, BinaryBuilder, BooleanBuilder, Decimal256Builder,
    FixedSizeBinaryBuilder, FixedSizeListBuilder, ListBuilder, StringViewBuilder, StructBuilder,
};
use arrow::buffer::Buffer;
use arrow::datatypes::DataType;
use shukuzo_kernel::limits::Depth;

use crate::decode::DecodeError;
use crate::memory::{Charge, MemoryError};

pub(crate) fn reserve(admit: &mut Charge, bytes: usize) -> Result<(), DecodeError> {
    admit.grow(bytes).map_err(|error| match error {
        MemoryError::Exhausted => DecodeError::InsufficientMemory { requested: bytes },
        MemoryError::Overflow
        | MemoryError::Reservation(_)
        | MemoryError::Allocation
        | MemoryError::InvalidLimit
        | MemoryError::CannotWait => DecodeError::Memory(error),
    })
}

pub(crate) fn multiply(count: usize, bytes: usize) -> Result<usize, DecodeError> {
    let Some(product) = count.checked_mul(bytes) else {
        return Err(DecodeError::Memory(MemoryError::Overflow));
    };
    Ok(product)
}

/// The pinned Vec and Arrow buffers double capacity; three copies cover the old and new
/// allocations together. The initial eight elements and Arrow's 64-byte rounding are charged
/// at construction. These are allocation requests and capacities, not a process RSS bound.
pub(crate) fn vector<T>(admit: &mut Charge, count: usize) -> Result<(), DecodeError> {
    reserve(admit, multiply(count, 3 * size_of::<T>())?)
}

pub(crate) fn builder_header(admit: &mut Charge) -> Result<(), DecodeError> {
    let fixed = size_of::<BinaryBuilder>()
        .max(size_of::<BooleanBuilder>())
        .max(size_of::<Decimal256Builder>())
        .max(size_of::<FixedSizeBinaryBuilder>());
    let bytes = fixed
        .max(size_of::<FixedSizeListBuilder<Box<dyn ArrayBuilder>>>())
        .max(size_of::<ListBuilder<Box<dyn ArrayBuilder>>>())
        .max(size_of::<StructBuilder>());
    // reason: native builders, finished arrays and buffer owners coexist;
    // eight slots cover initial Vec growth and 512 covers buffer alignment.
    reserve(admit, 3 * bytes + 4 * size_of::<ArrayData>() + 8 * size_of::<Buffer>() + 512)
}

pub(crate) fn builder(
    admit: &mut Charge,
    data: &DataType,
    depth: Depth,
) -> Result<(), DecodeError> {
    let below = depth.descend().expect("a schema's column nests within the walk budget");
    builder_node(admit, data)?;
    #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
    match data {
        DataType::List(field) | DataType::FixedSizeList(field, _) => {
            builder(admit, field.data_type(), below)?;
        }
        DataType::Struct(fields) => {
            for field in fields {
                builder(admit, field.data_type(), below)?;
            }
        }
        DataType::Binary
        | DataType::BinaryView
        | DataType::Utf8
        | DataType::Utf8View
        | DataType::Null
        | DataType::Boolean
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::Decimal256(_, _)
        | DataType::FixedSizeBinary(_) => {}
        // reason: the schema admits only these Arrow datatypes.
        _ => unreachable!("accepted SCALE Arrow mapping"),
    }
    Ok(())
}

pub(crate) fn builder_node(admit: &mut Charge, data: &DataType) -> Result<(), DecodeError> {
    builder_header(admit)?;
    if matches!(data, DataType::Utf8View) {
        // reason: a view builder outgrows the header every builder is charged; only the
        // columns that build one pay for it, as the header charges three of each.
        reserve(admit, 3 * size_of::<StringViewBuilder>())?;
    }
    if let DataType::Struct(fields) = data {
        vector::<(usize, Option<(usize, usize, u64)>)>(admit, 1)?;
        vector::<(Box<dyn ArrayBuilder>, ArrayRef)>(admit, fields.len() + 8)?;
    }
    Ok(())
}

/// Variable lists admit their own children when their lengths become known. Structs and
/// fixed arrays have a declared multiplicity, including positions padded with nulls.
pub(crate) fn growth(
    admit: &mut Charge,
    data: &DataType,
    count: usize,
    depth: Depth,
) -> Result<(), DecodeError> {
    let below = depth.descend().expect("a schema's column nests within the walk budget");
    rows(admit, data, count)?;
    #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
    match data {
        DataType::Struct(fields) => {
            for field in fields {
                growth(admit, field.data_type(), count, below)?;
            }
            Ok(())
        }
        DataType::FixedSizeList(field, length) => {
            growth(admit, field.data_type(), multiply(count, units(*length))?, below)
        }
        _ => Ok(()),
    }
}

/// The bytes [`growth`] admits per row of `data`, or `None` where they exceed `usize`.
pub(crate) fn coefficient(data: &DataType, depth: Depth) -> Option<usize> {
    let below = depth.descend().expect("a schema's column nests within the walk budget");
    let own = 3_usize.checked_mul(width(data))?;
    #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
    match data {
        DataType::Struct(fields) => {
            let mut sum = own;
            for field in fields {
                sum = sum.checked_add(coefficient(field.data_type(), below)?)?;
            }
            Some(sum)
        }
        DataType::FixedSizeList(field, length) => {
            own.checked_add(coefficient(field.data_type(), below)?.checked_mul(units(*length))?)
        }
        _ => Some(own),
    }
}

/// Admits [`growth`] of `count` rows through a compiled [`coefficient`].
pub(crate) fn grow(
    admit: &mut Charge,
    coefficient: Option<usize>,
    count: usize,
) -> Result<(), DecodeError> {
    match coefficient {
        Some(bytes) => reserve(admit, multiply(count, bytes)?),
        None if count == 0 => Ok(()),
        None => Err(DecodeError::Memory(MemoryError::Overflow)),
    }
}

pub(crate) fn rows(admit: &mut Charge, data: &DataType, count: usize) -> Result<(), DecodeError> {
    reserve(admit, multiply(count, 3 * width(data))?)
}

pub(crate) fn width(data: &DataType) -> usize {
    #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
    match data {
        DataType::Null => 0,
        DataType::UInt8 | DataType::Int8 => 2,
        DataType::UInt16 | DataType::Int16 => 3,
        DataType::UInt64 | DataType::Int64 => 9,
        DataType::Decimal256(_, _) => 33,
        DataType::FixedSizeBinary(width) => units(*width) + 1,
        DataType::UInt32
        | DataType::Int32
        | DataType::Binary
        | DataType::Utf8
        | DataType::List(_) => 5,
        DataType::BinaryView | DataType::Utf8View => 17,
        DataType::Boolean | DataType::Struct(_) | DataType::FixedSizeList(_, _) => 1,
        // reason: the schema admits only these Arrow datatypes.
        _ => unreachable!("accepted SCALE Arrow mapping"),
    }
}

fn units(declared: i32) -> usize {
    usize::try_from(declared).expect("Schema admits only non-negative Arrow lengths")
}
