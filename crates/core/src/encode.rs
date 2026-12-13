//! Encodes Arrow rows as canonical SCALE values.

use arrow::array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, Decimal256Array, FixedSizeBinaryArray,
    FixedSizeListArray, Int8Array, Int16Array, Int32Array, Int64Array, ListArray, StringArray,
    StringViewArray, StructArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, Field};

use crate::decode::fixed::{Column, Fixed};
use crate::decode::program::{Leaf, Op, Outer, Program, Sequence, Variant, Width};
use crate::decode::{DecodeError, Depth};
use crate::error::ErrorKind;
use crate::schema::{Schema, SchemaError};
#[expect(
    clippy::disallowed_types,
    reason = "`Rows::row` takes `&self` and reuses one recursion workspace across calls"
)]
use core::cell::RefCell;
use core::ops::Range;
use core::{error, fmt};

use parity_scale_codec::{Compact, CompactLen as _, Encode as _};
use scale_bits::scale::format::Format;
use scale_type_resolver::BitsStoreFormat;

#[cfg(test)]
#[expect(
    clippy::disallowed_macros,
    reason = "the derive of parity_scale_codec::Encode expands to a module path in its error text"
)]
mod tests;

/// Initial output room for a variable-width record or enum value.
const VARIABLE_ROW_BYTES: usize = 64;

/// Reasons Arrow values are not encoded as SCALE.
#[derive(Debug)]
pub enum EncodeError {
    /// An opaque value names metadata other than the schema's.
    IdentityMismatch {
        /// The opaque portable type.
        ty: u32,
    },
    /// A `char` value is empty or holds more than one Unicode scalar value.
    InvalidChar {
        /// The `char` portable type.
        ty: u32,
    },
    /// A 128-bit integer value is outside its range.
    InvalidInteger {
        /// The integer portable type.
        ty: u32,
    },
    /// An opaque value's encoded bytes do not decode; the inner error says why.
    InvalidOpaque {
        /// The opaque portable type.
        ty: u32,
        /// Why the bytes do not decode.
        source: DecodeError,
    },
    /// An enum value selects other than exactly one variant payload.
    InvalidPayload {
        /// The enum portable type.
        ty: u32,
    },
    /// The schema's root does not compile; the inner error says why.
    InvalidProgram(DecodeError),
    /// The schema refused the root; the inner error says why.
    InvalidSchema(SchemaError),
    /// A unit value is false.
    InvalidUnit {
        /// The unit portable type.
        ty: u32,
    },
    /// A fixed-length value holds a different number of items.
    LengthMismatch {
        /// The array portable type.
        ty: u32,
    },
    /// A row position is beyond the root's rows.
    MissingRow {
        /// The root portable type.
        ty: u32,
    },
    /// An opaque value's pallet or name differs from the one its index bytes select.
    NameMismatch {
        /// The opaque portable type.
        ty: u32,
    },
    /// The Arrow values are not of the root's Arrow type.
    ShapeMismatch {
        /// The root portable type.
        ty: u32,
    },
    /// An opaque value's encoded bytes continue after one value.
    UnexpectedBytes {
        /// The opaque portable type.
        ty: u32,
        /// Bytes after the value.
        count: usize,
    },
    /// A value that SCALE always encodes is null.
    UnexpectedNull {
        /// The value's portable type.
        ty: u32,
    },
    /// An opaque value names a pallet or name its index bytes do not declare.
    UnknownName {
        /// The opaque portable type.
        ty: u32,
    },
    /// An enum value's tag names no declared variant.
    UnknownVariant {
        /// The enum portable type.
        ty: u32,
    },
}

impl EncodeError {
    /// The class a caller acts on.
    pub const fn kind(&self) -> ErrorKind {
        match self {
            Self::IdentityMismatch { ty: _ }
            | Self::InvalidChar { ty: _ }
            | Self::InvalidInteger { ty: _ }
            | Self::InvalidPayload { ty: _ }
            | Self::InvalidUnit { ty: _ }
            | Self::LengthMismatch { ty: _ }
            | Self::MissingRow { ty: _ }
            | Self::NameMismatch { ty: _ }
            | Self::ShapeMismatch { ty: _ }
            | Self::UnexpectedBytes { ty: _, count: _ }
            | Self::UnexpectedNull { ty: _ }
            | Self::UnknownName { ty: _ }
            | Self::UnknownVariant { ty: _ } => ErrorKind::Source,
            Self::InvalidOpaque { ty: _, source } | Self::InvalidProgram(source) => source.kind(),
            Self::InvalidSchema(source) => source.kind(),
        }
    }
}

impl From<SchemaError> for EncodeError {
    fn from(source: SchemaError) -> Self {
        Self::InvalidSchema(source)
    }
}

impl fmt::Display for EncodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::IdentityMismatch { ty } => {
                write!(f, "opaque value of portable type {ty} names other metadata")
            }
            Self::InvalidChar { ty } => {
                write!(f, "char of portable type {ty} is not one Unicode scalar value")
            }
            Self::InvalidInteger { ty } => {
                write!(f, "integer of portable type {ty} is outside its range")
            }
            Self::InvalidOpaque { ty, source: _ } => {
                write!(f, "opaque value of portable type {ty} does not decode")
            }
            Self::InvalidPayload { ty } => {
                write!(f, "enum value of portable type {ty} selects other than one payload")
            }
            Self::InvalidProgram(_) => f.write_str("schema root does not compile"),
            Self::InvalidSchema(_) => f.write_str("schema root is not encoded"),
            Self::InvalidUnit { ty } => write!(f, "unit value of portable type {ty} is false"),
            Self::LengthMismatch { ty } => {
                write!(f, "array of portable type {ty} has another length")
            }
            Self::MissingRow { ty } => write!(f, "root of portable type {ty} has no such row"),
            Self::NameMismatch { ty } => write!(
                f,
                "opaque value of portable type {ty} names other than its index bytes select"
            ),
            Self::ShapeMismatch { ty } => {
                write!(f, "Arrow values are not of the type of portable type {ty}")
            }
            Self::UnexpectedBytes { ty, count } => {
                write!(f, "opaque value of portable type {ty} has {count} bytes after one value")
            }
            Self::UnexpectedNull { ty } => write!(f, "value of portable type {ty} is null"),
            Self::UnknownName { ty } => write!(
                f,
                "opaque value of portable type {ty} names what its index bytes do not declare"
            ),
            Self::UnknownVariant { ty } => {
                write!(f, "enum value of portable type {ty} has an undeclared tag")
            }
        }
    }
}

impl error::Error for EncodeError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::InvalidOpaque { ty: _, source } | Self::InvalidProgram(source) => Some(source),
            Self::InvalidSchema(source) => Some(source),
            Self::IdentityMismatch { ty: _ }
            | Self::InvalidChar { ty: _ }
            | Self::InvalidInteger { ty: _ }
            | Self::InvalidPayload { ty: _ }
            | Self::InvalidUnit { ty: _ }
            | Self::LengthMismatch { ty: _ }
            | Self::MissingRow { ty: _ }
            | Self::NameMismatch { ty: _ }
            | Self::ShapeMismatch { ty: _ }
            | Self::UnexpectedBytes { ty: _, count: _ }
            | Self::UnexpectedNull { ty: _ }
            | Self::UnknownName { ty: _ }
            | Self::UnknownVariant { ty: _ } => None,
        }
    }
}

/// Bind one immutable Arrow root.
pub fn rows<'root>(
    schema: &'root Schema,
    column: usize,
    value: &'root dyn Array,
) -> Result<Rows<'root>, EncodeError> {
    prefixed(schema, column, value, 0)
}

pub(crate) fn prefixed<'root>(
    schema: &'root Schema,
    column: usize,
    value: &'root dyn Array,
    prefix: usize,
) -> Result<Rows<'root>, EncodeError> {
    let (ty, field) = schema.column(column)?;
    check_type(*ty, field.data_type(), value)?;
    Ok(compiled(schema.program(column).map_err(EncodeError::InvalidProgram)?, *ty, value, prefix))
}

fn check_type(ty: u32, datatype: &DataType, value: &dyn Array) -> Result<(), EncodeError> {
    if !accepts_input(value.data_type(), datatype) {
        return Err(EncodeError::ShapeMismatch { ty });
    }
    Ok(())
}

pub(crate) fn charged_row(
    schema: &Schema,
    value: &dyn Array,
    index: usize,
    charge: &mut crate::memory::Charge,
) -> Result<Vec<u8>, EncodeError> {
    let (ty, field) = schema.column(0)?;
    check_type(*ty, field.data_type(), value)?;
    let program = schema.charged_program(0, charge).map_err(EncodeError::InvalidProgram)?;
    compiled(&program, *ty, value, 0).row(index)
}

fn compiled<'root>(
    program: &'root Program,
    root_ty: u32,
    value: &'root dyn Array,
    prefix: usize,
) -> Rows<'root> {
    let root = bind(program, value);
    Rows { root, root_ty, nulls: value.nulls(), prefix }
}

/// One Arrow column bound to its schema, returned by [`rows`]: it encodes any of its rows.
pub struct Rows<'root> {
    /// The column's values, read by the shape of its root type.
    root: Root<'root>,
    /// The column's root type, named by a refusal of a missing row.
    root_ty: u32,
    /// The column's top-level nulls.
    nulls: Option<&'root NullBuffer>,
    /// Zeroed bytes written before each encoded row.
    prefix: usize,
}

impl fmt::Debug for Rows<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Rows")
            .field("root_ty", &self.root_ty)
            .field("prefix", &self.prefix)
            .finish_non_exhaustive()
    }
}

impl Rows<'_> {
    /// The SCALE bytes of row `index`, after the bound prefix.
    // plainstyle-allow(recursion-limit): the call is to the free function `row`, which encodes one bound value; this method does not call itself.
    pub fn row(&self, index: usize) -> Result<Vec<u8>, EncodeError> {
        let Self { root: _, root_ty, nulls, prefix } = *self;
        match &self.root {
            Root::Empty { len, ty } => {
                if index >= *len {
                    return Err(EncodeError::MissingRow { ty: root_ty });
                }
                if nulls.is_some_and(|nulls| nulls.is_null(index)) {
                    return Err(EncodeError::UnexpectedNull { ty: *ty });
                }
                Ok(vec![0; prefix])
            }
            Root::Bytes { array, count, ty, len } => {
                if index >= *len {
                    return Err(EncodeError::MissingRow { ty: root_ty });
                }
                if nulls.is_some_and(|nulls| nulls.is_null(index)) {
                    return Err(EncodeError::UnexpectedNull { ty: **ty });
                }
                byte_row(array.value(index), **count, **ty, prefix)
            }
            Root::Program { program: compiled, at: start, array, checked, depths } => {
                if index >= array.len() {
                    return Err(EncodeError::MissingRow { ty: root_ty });
                }
                row(
                    compiled,
                    *start,
                    *array,
                    index,
                    prefix,
                    nulls,
                    *checked,
                    &mut depths.borrow_mut(),
                    Depth::ROOT,
                )
            }
            Root::List { program: compiled, sequence, array, checked, depths } => {
                if index >= array.len() {
                    return Err(EncodeError::MissingRow { ty: root_ty });
                }
                if nulls.is_some_and(|nulls| nulls.is_null(index)) {
                    return Err(EncodeError::UnexpectedNull { ty: sequence.ty });
                }
                let (values, range) = array.parts(index);
                list_row(
                    compiled,
                    sequence,
                    values,
                    range,
                    prefix,
                    *checked,
                    &mut depths.borrow_mut(),
                )
            }
            Root::Integer { array, count, len, ty } => {
                if index >= *len {
                    return Err(EncodeError::MissingRow { ty: root_ty });
                }
                if nulls.is_some_and(|nulls| nulls.is_null(index)) {
                    return Err(EncodeError::UnexpectedNull { ty: *ty });
                }
                Ok(array.row(index * count..(index + 1) * count, prefix))
            }
        }
    }
}

#[expect(
    clippy::disallowed_types,
    reason = "`Rows::row` takes `&self` and reuses one recursion workspace across calls"
)]
fn bind<'root>(program: &'root Program, value: &'root dyn Array) -> Root<'root> {
    let at = program.root();
    let op = program.op(at);
    if let Op::List(sequence) = op {
        let list = List::new(value, sequence.length);
        if let List::Variable(array) = &list
            && sequence.length == Some(0)
            // Arrow offsets are monotone, so equal endpoints leave every selected row empty.
            && array.value_offsets().first() == array.value_offsets().last()
        {
            return Root::Empty { len: array.len(), ty: sequence.ty };
        }
        let checked = Validation::from(prevalidated(program, op, Some(&list), value));
        return list_root(program, sequence, list, checked);
    }
    if let Op::Leaf { leaf: Leaf::Bytes(count), ty, node: _ } = op {
        return Root::Bytes { array: Bytes::new(value), count, ty, len: value.len() };
    }
    let mut inner = op;
    // Bound: each option points to an earlier op, ending at the payload.
    while let Op::Option { some, scratch: _ } = inner {
        inner = program.op(*some);
    }
    let checked = Validation::from(prevalidated(program, inner, None, value));
    Root::Program { program, at, array: value, checked, depths: RefCell::new(program.depths()) }
}

fn prevalidated(program: &Program, inner: &Op, list: Option<&List<'_>>, value: &dyn Array) -> bool {
    let Op::List(sequence) = inner else { return false };
    let Some(fixed) = sequence.fixed.as_deref().filter(|fixed| !fixed.validate()) else {
        return false;
    };
    let values = match list {
        Some(list) => list.values(),
        None => List::new(value, sequence.length).values(),
    };
    valid(program, fixed, values, &(0..values.len()), Depth::ROOT)
}

#[expect(
    clippy::disallowed_types,
    reason = "`Rows::row` takes `&self` and reuses one recursion workspace across calls"
)]
fn list_root<'root>(
    program: &'root Program,
    sequence: &'root Sequence,
    array: List<'root>,
    checked: Validation,
) -> Root<'root> {
    if matches!(checked, Validation::Checked)
        && let (Some(count @ 1..), Some(fixed)) = (sequence.length, &sequence.fixed)
        && let [only] = fixed.columns()
        && only.path().is_empty()
        && let Op::Leaf { leaf, node: _, ty: _ } = program.op(only.op())
        && let Some(integer) = Integer::bind(*leaf, array.values())
        && let Ok(count) = usize::try_from(count)
    {
        Root::Integer { array: integer, count, len: array.len(), ty: sequence.ty }
    } else {
        Root::List { program, sequence, array, checked, depths: RefCell::new(program.depths()) }
    }
}

/// Whether a list's fixed-width items are already known to be free of nulls.
#[derive(Clone, Copy)]
enum Validation {
    Checked,
    Unchecked,
}

impl From<bool> for Validation {
    fn from(checked: bool) -> Self {
        if checked { Self::Checked } else { Self::Unchecked }
    }
}

#[expect(
    clippy::disallowed_types,
    reason = "`Rows::row` takes `&self` and reuses one recursion workspace across calls"
)]
enum Root<'root> {
    Empty {
        len: usize,
        ty: u32,
    },
    Bytes {
        array: Bytes<'root>,
        count: &'root Option<u32>,
        ty: &'root u32,
        len: usize,
    },
    List {
        program: &'root Program,
        sequence: &'root Sequence,
        array: List<'root>,
        checked: Validation,
        depths: RefCell<Vec<usize>>,
    },
    Program {
        program: &'root Program,
        at: u32,
        array: &'root dyn Array,
        checked: Validation,
        depths: RefCell<Vec<usize>>,
    },
    Integer {
        array: Integer<'root>,
        count: usize,
        len: usize,
        ty: u32,
    },
}

enum Integer<'array> {
    U8(&'array [u8]),
    U16(&'array [u16]),
    U32(&'array [u32]),
    U64(&'array [u64]),
    I8(&'array [i8]),
    I16(&'array [i16]),
    I32(&'array [i32]),
    I64(&'array [i64]),
}

impl<'array> Integer<'array> {
    fn bind(leaf: Leaf, array: &'array dyn Array) -> Option<Self> {
        Some(match leaf {
            Leaf::U8 => Self::U8(cast::<UInt8Array>(array).values()),
            Leaf::U16 => Self::U16(cast::<UInt16Array>(array).values()),
            Leaf::U32 => Self::U32(cast::<UInt32Array>(array).values()),
            Leaf::U64 => Self::U64(cast::<UInt64Array>(array).values()),
            Leaf::I8 => Self::I8(cast::<Int8Array>(array).values()),
            Leaf::I16 => Self::I16(cast::<Int16Array>(array).values()),
            Leaf::I32 => Self::I32(cast::<Int32Array>(array).values()),
            Leaf::I64 => Self::I64(cast::<Int64Array>(array).values()),
            Leaf::Bool
            | Leaf::Char
            | Leaf::U128
            | Leaf::I128
            | Leaf::Wide { codec: _ }
            | Leaf::Compact(_)
            | Leaf::Bytes(_)
            | Leaf::Str => return None,
        })
    }

    fn row(&self, range: Range<usize>, prefix: usize) -> Vec<u8> {
        match self {
            Self::U8(values) => integer_row(cut(values, range), prefix, u8::to_le_bytes),
            Self::U16(values) => integer_row(cut(values, range), prefix, u16::to_le_bytes),
            Self::U32(values) => integer_row(cut(values, range), prefix, u32::to_le_bytes),
            Self::U64(values) => integer_row(cut(values, range), prefix, u64::to_le_bytes),
            Self::I8(values) => integer_row(cut(values, range), prefix, i8::to_le_bytes),
            Self::I16(values) => integer_row(cut(values, range), prefix, i16::to_le_bytes),
            Self::I32(values) => integer_row(cut(values, range), prefix, i32::to_le_bytes),
            Self::I64(values) => integer_row(cut(values, range), prefix, i64::to_le_bytes),
        }
    }
}

fn integer_row<T: Copy, const WIDTH: usize, F: FnMut(T) -> [u8; WIDTH]>(
    values: &[T],
    prefix: usize,
    mut encode: F,
) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(prefix + values.len() * WIDTH);
    bytes.resize(prefix, 0);
    for &value in values {
        bytes.extend_from_slice(&encode(value));
    }
    bytes
}

#[expect(
    clippy::too_many_arguments,
    reason = "root rows borrow their program, Arrow value and validity, output prefix and recursion workspace"
)]
fn row(
    program: &Program,
    at: u32,
    array: &dyn Array,
    index: usize,
    prefix: usize,
    nulls: Option<&NullBuffer>,
    checked: Validation,
    depths: &mut [usize],
    depth: Depth,
) -> Result<Vec<u8>, EncodeError> {
    let below = depth.descend().expect("a schema's column nests within the walk budget");
    let op = program.op(at);
    match op {
        Op::Option { some, scratch: _ } => {
            if program.field().data_type() == &DataType::Null
                || nulls.is_some_and(|nulls| nulls.is_null(index))
            {
                Ok(vec![0; prefix + 1])
            } else {
                let mut bytes =
                    row(program, *some, array, index, prefix + 1, nulls, checked, depths, below)?;
                // reason: the inner row starts with the slot reserved for this option's tag.
                *bytes.get_mut(prefix).expect("row reserves its option tag slot") = 1;
                Ok(bytes)
            }
        }
        Op::Leaf { leaf, ty, node: _ } => {
            if nulls.is_some_and(|nulls| nulls.is_null(index)) {
                return Err(EncodeError::UnexpectedNull { ty: *ty });
            }
            if let Leaf::Bytes(count) = leaf {
                return byte_row(bytes(array, index), *count, *ty, prefix);
            }
            if matches!(leaf, Leaf::Str) {
                return byte_row(text(array, index).as_bytes(), None, *ty, prefix);
            }
            let compact = size_of::<u128>() + 1;
            let width =
                crate::decode::fixed::leaf_width(*leaf).map(|(width, _)| width).unwrap_or(compact);
            let mut bytes = Vec::with_capacity(prefix + width);
            bytes.resize(prefix, 0);
            encode_leaf(*leaf, *ty, array, index, &mut bytes)?;
            Ok(bytes)
        }
        Op::List(sequence) => {
            if nulls.is_some_and(|nulls| nulls.is_null(index)) {
                return Err(EncodeError::UnexpectedNull { ty: sequence.ty });
            }
            let (values, range) = list(array, index, sequence.length);
            list_row(program, sequence, values, range, prefix, checked, depths)
        }
        Op::Bits { format, ty, node: _ } => {
            if nulls.is_some_and(|nulls| nulls.is_null(index)) {
                return Err(EncodeError::UnexpectedNull { ty: *ty });
            }
            bits_row(cast::<ListArray>(array), index, *ty, *format, prefix)
        }
        Op::Unit { node: _, ty: _ }
        | Op::Constant { node: _, ty: _ }
        | Op::Struct { node: _, ty: _, members: _ }
        | Op::Variant(_)
        | Op::Outer(_)
        | Op::Null(_) => {
            let records = matches!(op, Op::Struct { node: _, ty: _, members: _ } | Op::Variant(_));
            let capacity = usize::from(records) * VARIABLE_ROW_BYTES;
            let width = program.width().unwrap_or(capacity);
            let mut bytes = Vec::with_capacity(prefix + width);
            bytes.resize(prefix, 0);
            encode(program, at, 0, array, index, depth, depths, &mut bytes)?;
            Ok(bytes)
        }
        // reason: whole-root programs select every value.
        Op::Skip(_) => unreachable!("selected encoding operation"),
    }
}

/// Encodes a root bit sequence into one allocation, including its prefix.
fn bits_row(
    list: &ListArray,
    index: usize,
    ty: u32,
    format: Format,
    prefix: usize,
) -> Result<Vec<u8>, EncodeError> {
    let range = offsets(list, index);
    let stored = match format.store {
        BitsStoreFormat::U8 => range.len().div_ceil(8),
        BitsStoreFormat::U16 => range.len().div_ceil(16) * size_of::<u16>(),
        BitsStoreFormat::U32 => range.len().div_ceil(32) * size_of::<u32>(),
        BitsStoreFormat::U64 => range.len().div_ceil(64) * size_of::<u64>(),
    };
    let mut bytes = Vec::with_capacity(prefix + compact_len(range.len()) + stored);
    bytes.resize(prefix, 0);
    write_bits(list, range, ty, format, &mut bytes)?;
    Ok(bytes)
}

fn list_row(
    program: &Program,
    sequence: &Sequence,
    values: &dyn Array,
    range: Range<usize>,
    prefix: usize,
    checked: Validation,
    depths: &mut [usize],
) -> Result<Vec<u8>, EncodeError> {
    if range.is_empty() {
        let header = sequence.length.is_none();
        let mut bytes = Vec::with_capacity(prefix + usize::from(header));
        bytes.resize(prefix, 0);
        if header {
            bytes.push(0);
        }
        return Ok(bytes);
    }
    if sequence.length == Some(0) {
        return Err(EncodeError::LengthMismatch { ty: sequence.ty });
    }
    let bulk = sequence.fixed.as_deref().filter(|fixed| {
        !fixed.validate()
            && (matches!(checked, Validation::Checked)
                || valid(program, fixed, values, &range, Depth::ROOT))
    });
    let header = if sequence.length.is_none() { compact_len(range.len()) } else { 0 };
    let body = bulk.map(|fixed| fixed.byte_len() * range.len()).unwrap_or(0);
    let mut bytes = Vec::with_capacity(prefix + header + body);
    bytes.resize(prefix, 0);
    if sequence.length.is_none() {
        compact(range.len()).encode_to(&mut bytes);
    }
    match bulk {
        Some(fixed) => {
            let start = bytes.len();
            bytes.resize(start + body, 0);
            write_fixed(program, fixed, values, range, Depth::ROOT, tail(&mut bytes, start));
        }
        None => {
            let node = item_node(program, 0);
            for index in range {
                encode(
                    program,
                    sequence.item,
                    node,
                    values,
                    index,
                    Depth::ROOT,
                    depths,
                    &mut bytes,
                )?;
            }
        }
    }
    Ok(bytes)
}

fn byte_row(
    value: &[u8],
    count: Option<u32>,
    ty: u32,
    prefix: usize,
) -> Result<Vec<u8>, EncodeError> {
    let length = match count {
        Some(0) if !value.is_empty() => return Err(EncodeError::LengthMismatch { ty }),
        Some(_) => value.len(),
        None => compact_len(value.len()) + value.len(),
    };
    let mut bytes = Vec::with_capacity(prefix + length);
    bytes.resize(prefix, 0);
    if value.is_empty() {
        if count.is_none() {
            bytes.push(0);
        }
    } else {
        if count.is_none() {
            compact(value.len()).encode_to(&mut bytes);
        }
        bytes.extend_from_slice(value);
    }
    Ok(bytes)
}

fn null(array: &dyn Array, index: usize) -> bool {
    array.data_type() == &DataType::Null || array.is_null(index)
}

fn id(program: &Program, op: &Op, node: u32) -> u32 {
    match op {
        Op::Leaf { ty, node: _, leaf: _ }
        | Op::Bits { ty, node: _, format: _ }
        | Op::Unit { ty, node: _ }
        | Op::Constant { ty, node: _ }
        | Op::Struct { ty, node: _, members: _ } => *ty,
        Op::List(sequence) => sequence.ty,
        Op::Outer(outer) => outer.ty(),
        Op::Variant(variant) => variant.ty(),
        Op::Null(_) | Op::Skip(_) | Op::Option { some: _, scratch: _ } => type_id(program, node),
    }
}

/// Appends the SCALE bytes of row `index` of `array` to `output`, refusing the first value that
/// does not fit the schema; a refused row leaves `output` partly written.
#[expect(
    clippy::too_many_arguments,
    reason = "each value borrows its program, Arrow value, output and recursion workspace"
)]
fn encode(
    program: &Program,
    at: u32,
    node: u32,
    array: &dyn Array,
    index: usize,
    depth: Depth,
    depths: &mut [usize],
    output: &mut Vec<u8>,
) -> Result<(), EncodeError> {
    let below = depth.descend().expect("a schema's column nests within the walk budget");
    let op = program.op(at);
    if let Op::Option { some, scratch: _ } = op {
        if null(array, index) {
            output.push(0);
            return Ok(());
        }
        output.push(1);
        return encode(program, *some, node, array, index, below, depths, output);
    }
    if null(array, index) {
        return Err(EncodeError::UnexpectedNull { ty: id(program, op, node) });
    }
    match op {
        Op::Leaf { leaf, ty, node: _ } => encode_leaf(*leaf, *ty, array, index, output),
        Op::Unit { node: _, ty: _ } => {
            if !cast::<BooleanArray>(array).value(index) {
                return Err(EncodeError::InvalidUnit { ty: id(program, op, node) });
            }
            Ok(())
        }
        Op::Constant { ty, node: _ } => constant(program, node, array, index, Some(*ty), depth),
        Op::Struct { members, node: _, ty: _ } => {
            let columns = cast::<StructArray>(array).columns();
            // reason: the struct array holds one column for each member of the program.
            for ((&member, &child), column) in
                members.iter().zip(program.node(node).children()).zip(columns)
            {
                encode(program, member, child, column.as_ref(), index, below, depths, output)?;
            }
            Ok(())
        }
        Op::List(sequence) => {
            encode_list(program, sequence, node, array, index, below, depths, output)
        }
        Op::Variant(variant) => {
            encode_variant(program, variant, array, index, below, depths, output)
        }
        Op::Bits { format, ty, node: _ } => {
            let list = cast::<ListArray>(array);
            let range = offsets(list, index);
            write_bits(list, range, *ty, *format, output)
        }
        Op::Outer(op) => encode_outer(program, op, array, index, depths, output),
        // reason: a whole program has no unselected operations, and null roots returned above.
        Op::Skip(_) | Op::Null(_) | Op::Option { some: _, scratch: _ } => {
            unreachable!("selected encoding operation")
        }
    }
}

/// Writes a bit sequence after checking every bit in its Arrow value.
fn write_bits(
    list: &ListArray,
    range: Range<usize>,
    ty: u32,
    format: Format,
    output: &mut Vec<u8>,
) -> Result<(), EncodeError> {
    let values = cast::<BooleanArray>(list.values().as_ref());
    if range.clone().any(|bit| values.is_null(bit)) {
        return Err(EncodeError::UnexpectedNull { ty });
    }
    scale_bits::scale::encode_using_format_to(range.map(|bit| values.value(bit)), format, output);
    Ok(())
}

#[expect(
    clippy::too_many_arguments,
    reason = "each list borrows its program, Arrow value, output and recursion workspace"
)]
fn encode_list(
    program: &Program,
    sequence: &Sequence,
    node: u32,
    array: &dyn Array,
    index: usize,
    depth: Depth,
    depths: &mut [usize],
    output: &mut Vec<u8>,
) -> Result<(), EncodeError> {
    let (values, range) = list(array, index, sequence.length);
    match sequence.length {
        Some(0) if !range.is_empty() => {
            return Err(EncodeError::LengthMismatch { ty: sequence.ty });
        }
        Some(_) => {}
        None => compact(range.len()).encode_to(output),
    }
    match &sequence.fixed {
        Some(fixed) if !fixed.validate() && valid(program, fixed, values, &range, depth) => {
            let start = output.len();
            output.resize(start + fixed.byte_len() * range.len(), 0);
            write_fixed(program, fixed, values, range, depth, tail(output, start));
        }
        Some(_) | None => {
            let child = item_node(program, node);
            for row in range {
                encode(program, sequence.item, child, values, row, depth, depths, output)?;
            }
        }
    }
    Ok(())
}

fn encode_variant(
    program: &Program,
    variant: &Variant,
    array: &dyn Array,
    index: usize,
    depth: Depth,
    depths: &mut [usize],
    output: &mut Vec<u8>,
) -> Result<(), EncodeError> {
    let array = cast::<StructArray>(array);
    let tags = array.column(0).as_ref();
    if tags.is_null(index) {
        return Err(EncodeError::UnexpectedNull { ty: variant.ty() });
    }
    let numeric = tags.as_any().downcast_ref::<UInt8Array>();
    let (tag, position) = match numeric {
        Some(numeric) => {
            let tag = numeric.value(index);
            (tag, position(variant.positions(), tag))
        }
        None => named_variant(program, variant, text(tags, index))?,
    };
    let Some(arm) = variant.arms().get(position) else {
        return Err(EncodeError::UnknownVariant { ty: variant.ty() });
    };
    let payloads = cast::<StructArray>(array.column(1).as_ref());
    if payloads.is_null(index) {
        return Err(EncodeError::UnexpectedNull { ty: variant.ty() });
    }
    let selected = payloads
        .columns()
        .iter()
        .filter(|column| column.nulls().is_none_or(|nulls| !nulls.is_null(index)))
        .take(2)
        .count();
    let payload = if numeric.is_some() {
        payloads.column(position)
    } else {
        let field = program.node(arm.payload().expect("a whole variant has its payload")).field();
        let Some(payload) = payloads.column_by_name(field.name()) else {
            return Err(EncodeError::InvalidPayload { ty: variant.ty() });
        };
        payload
    };
    if selected != 1 || payload.nulls().is_some_and(|nulls| nulls.is_null(index)) {
        return Err(EncodeError::InvalidPayload { ty: variant.ty() });
    }
    output.push(tag);
    if arm.fields().is_empty() {
        if !cast::<BooleanArray>(payload.as_ref()).value(index) {
            return Err(EncodeError::InvalidUnit { ty: variant.ty() });
        }
        return Ok(());
    }
    // reason: a whole-root program selects every declared variant payload.
    let payload_node = arm.payload().expect("selected variant has its payload node");
    let payload = cast::<StructArray>(payload.as_ref());
    // reason: the payload struct holds one column for each of the arm's fields.
    for ((&field_op, &field_node), column) in
        arm.fields().iter().zip(program.node(payload_node).children()).zip(payload.columns())
    {
        encode(program, field_op, field_node, column.as_ref(), index, depth, depths, output)?;
    }
    Ok(())
}

fn named_variant(
    program: &Program,
    variant: &Variant,
    name: &str,
) -> Result<(u8, usize), EncodeError> {
    for (position, arm) in variant.arms().iter().enumerate() {
        let Some(payload) = arm.payload() else { continue };
        let field = program.node(payload).field();
        if field.name() == name {
            let tag = variant.positions().iter().position(|&at| usize::from(at) == position);
            if let Some(tag) = tag {
                let tag = u8::try_from(tag).expect("the variant index table has 256 slots");
                return Ok((tag, position));
            }
        }
    }
    Err(EncodeError::UnknownVariant { ty: variant.ty() })
}

fn constant(
    program: &Program,
    node: u32,
    array: &dyn Array,
    index: usize,
    ty: Option<u32>,
    depth: Depth,
) -> Result<(), EncodeError> {
    let below = depth.descend().expect("a schema's column nests within the walk budget");
    if null(array, index) {
        let id = match ty {
            Some(id) => id,
            None => type_id(program, node),
        };
        return Err(EncodeError::UnexpectedNull { ty: id });
    }
    if array.data_type() == &DataType::Boolean {
        if !cast::<BooleanArray>(array).value(index) {
            let id = match ty {
                Some(id) => id,
                None => type_id(program, node),
            };
            return Err(EncodeError::InvalidUnit { ty: id });
        }
    } else {
        let columns = cast::<StructArray>(array).columns();
        // reason: the struct array holds one column for each child node of the program.
        for (&child, column) in program.node(node).children().iter().zip(columns) {
            constant(program, child, column.as_ref(), index, None, below)?;
        }
    }
    Ok(())
}

fn encode_leaf(
    leaf: Leaf,
    ty: u32,
    array: &dyn Array,
    index: usize,
    output: &mut Vec<u8>,
) -> Result<(), EncodeError> {
    match leaf {
        Leaf::Bool => cast::<BooleanArray>(array).value(index).encode_to(output),
        Leaf::U8 => cast::<UInt8Array>(array).value(index).encode_to(output),
        Leaf::U16 => cast::<UInt16Array>(array).value(index).encode_to(output),
        Leaf::U32 => cast::<UInt32Array>(array).value(index).encode_to(output),
        Leaf::U64 => cast::<UInt64Array>(array).value(index).encode_to(output),
        Leaf::I8 => cast::<Int8Array>(array).value(index).encode_to(output),
        Leaf::I16 => cast::<Int16Array>(array).value(index).encode_to(output),
        Leaf::I32 => cast::<Int32Array>(array).value(index).encode_to(output),
        Leaf::I64 => cast::<Int64Array>(array).value(index).encode_to(output),
        Leaf::U128 | Leaf::Compact(Width::U128) => {
            let (value, high) = cast::<Decimal256Array>(array).value(index).to_parts();
            if high != 0 {
                return Err(EncodeError::InvalidInteger { ty });
            }
            if matches!(leaf, Leaf::Compact(_)) {
                Compact(value).encode_to(output);
            } else {
                value.encode_to(output);
            }
        }
        Leaf::I128 => {
            let Some(value) = cast::<Decimal256Array>(array).value(index).to_i128() else {
                return Err(EncodeError::InvalidInteger { ty });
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
            let (Some(char), None) = (chars.next(), chars.next()) else {
                return Err(EncodeError::InvalidChar { ty });
            };
            u32::from(char).encode_to(output);
        }
        Leaf::Str => {
            let value = text(array, index).as_bytes();
            compact(value.len()).encode_to(output);
            output.extend_from_slice(value);
        }
        Leaf::Wide { codec: _ } => {
            let value = cast::<FixedSizeBinaryArray>(array).value(index);
            output.extend(value.iter().rev().copied());
        }
        Leaf::Bytes(count) => {
            let value = bytes(array, index);
            match count {
                Some(0) if !value.is_empty() => return Err(EncodeError::LengthMismatch { ty }),
                Some(_) => {}
                None => compact(value.len()).encode_to(output),
            }
            output.extend_from_slice(value);
        }
    }
    Ok(())
}

fn encode_outer(
    program: &Program,
    op: &Outer,
    array: &dyn Array,
    index: usize,
    depths: &mut [usize],
    output: &mut Vec<u8>,
) -> Result<(), EncodeError> {
    let (names, encoded, identity) = outer_columns(op, array);
    let identity = cast::<FixedSizeBinaryArray>(identity);
    if identity.is_null(index) {
        return Err(EncodeError::UnexpectedNull { ty: op.ty() });
    }
    if identity.value(index) != op.identity() {
        return Err(EncodeError::IdentityMismatch { ty: op.ty() });
    }
    if encoded.is_null(index) {
        return Err(EncodeError::UnexpectedNull { ty: op.ty() });
    }
    let encoded = bytes(encoded, index);
    let mut rest = encoded;
    program
        .pass_opaque(op.skip(), &mut rest, depths)
        .map_err(|source| EncodeError::InvalidOpaque { ty: op.ty(), source })?;
    if !rest.is_empty() {
        return Err(EncodeError::UnexpectedBytes { ty: op.ty(), count: rest.len() });
    }
    if let Some((pallet, name)) = names {
        let selected = names_of(op, encoded);
        for (column, expected) in [(pallet, selected.0), (name, selected.1)] {
            if column.is_null(index) {
                continue;
            }
            match expected {
                Some(expected) if text(column, index) != expected => {
                    return Err(EncodeError::NameMismatch { ty: op.ty() });
                }
                None => return Err(EncodeError::UnknownName { ty: op.ty() }),
                Some(_) => {}
            }
        }
    }
    output.extend_from_slice(encoded);
    Ok(())
}

fn valid(
    program: &Program,
    fixed: &Fixed,
    root: &dyn Array,
    range: &Range<usize>,
    depth: Depth,
) -> bool {
    let below = depth.descend().expect("a schema's column nests within the walk budget");
    if range.is_empty() {
        return true;
    }
    if !nonnull(root, range) {
        return false;
    }
    for column in fixed.columns() {
        let mut array = root;
        for &index in column.path() {
            array = cast::<StructArray>(array).column(index).as_ref();
            if !nonnull(array, range) {
                return false;
            }
        }
        if let Op::List(sequence) = program.op(column.op())
            && let (Some(count @ 1..), Some(item)) = (sequence.length, &sequence.fixed)
        {
            let values = cast::<FixedSizeListArray>(array).values();
            let Ok(count) = usize::try_from(count) else { return false };
            let items = range.start * count..range.end * count;
            if !valid(program, item, values.as_ref(), &items, below) {
                return false;
            }
        }
    }
    true
}

fn nonnull(array: &dyn Array, range: &Range<usize>) -> bool {
    match array.nulls() {
        Some(nulls) if nulls.null_count() != 0 => {
            let bits = nulls.inner();
            bits.inner().count_set_bits_offset(bits.offset() + range.start, range.len())
                == range.len()
        }
        Some(_) | None => true,
    }
}

fn write_fixed(
    program: &Program,
    fixed: &Fixed,
    root: &dyn Array,
    range: Range<usize>,
    depth: Depth,
    output: &mut [u8],
) {
    let below = depth.descend().expect("a schema's column nests within the walk budget");
    if output.is_empty() {
        return;
    }
    for column in fixed.columns() {
        let mut array = root;
        for &index in column.path() {
            array = cast::<StructArray>(array).column(index).as_ref();
        }
        match program.op(column.op()) {
            Op::Leaf { leaf, node: _, ty: _ } => {
                write_fixed_leaf(*leaf, column, array, range.clone(), fixed.byte_len(), output);
            }
            Op::List(sequence) => {
                let Some(item) = &sequence.fixed else {
                    // reason: a list is a fixed column only when its items are.
                    unreachable!("fixed-width column")
                };
                // reason: the output holds one row for each index of the range.
                for (index, row) in range.clone().zip(strides(fixed.byte_len(), output)) {
                    let (values, inner) = list(array, index, sequence.length);
                    write_fixed(program, item, values, inner, below, cell(row, column));
                }
            }
            // reason: structs become paths, units are validated one value at a time, and the
            // remaining operations have variable-width items.
            Op::Unit { node: _, ty: _ }
            | Op::Constant { node: _, ty: _ }
            | Op::Skip(_)
            | Op::Null(_)
            | Op::Struct { node: _, ty: _, members: _ }
            | Op::Bits { node: _, ty: _, format: _ }
            | Op::Option { some: _, scratch: _ }
            | Op::Variant(_)
            | Op::Outer(_) => unreachable!("fixed-width column"),
        }
    }
}

fn write_integers<T: parity_scale_codec::Encode>(
    values: &[T],
    column: &Column,
    stride: usize,
    output: &mut [u8],
) {
    // reason: the output holds one row for each value of the range.
    for (value, row) in values.iter().zip(strides(stride, output)) {
        value.using_encoded(|value| store(row, column, value));
    }
}

fn write_fixed_leaf(
    leaf: Leaf,
    column: &Column,
    array: &dyn Array,
    range: Range<usize>,
    stride: usize,
    output: &mut [u8],
) {
    match leaf {
        Leaf::U8 => {
            write_integers(cut(cast::<UInt8Array>(array).values(), range), column, stride, output)
        }
        Leaf::U16 => {
            write_integers(cut(cast::<UInt16Array>(array).values(), range), column, stride, output)
        }
        Leaf::U32 => {
            write_integers(cut(cast::<UInt32Array>(array).values(), range), column, stride, output)
        }
        Leaf::U64 => {
            write_integers(cut(cast::<UInt64Array>(array).values(), range), column, stride, output)
        }
        Leaf::I8 => {
            write_integers(cut(cast::<Int8Array>(array).values(), range), column, stride, output)
        }
        Leaf::I16 => {
            write_integers(cut(cast::<Int16Array>(array).values(), range), column, stride, output)
        }
        Leaf::I32 => {
            write_integers(cut(cast::<Int32Array>(array).values(), range), column, stride, output)
        }
        Leaf::I64 => {
            write_integers(cut(cast::<Int64Array>(array).values(), range), column, stride, output)
        }
        Leaf::Bool => {
            let values = cast::<BooleanArray>(array);
            // reason: the output holds one row for each index of the range.
            for (index, row) in range.zip(strides(stride, output)) {
                values.value(index).using_encoded(|value| store(row, column, value));
            }
        }
        Leaf::Wide { codec: _ } => {
            let values = cast::<FixedSizeBinaryArray>(array);
            // reason: the output holds one row for each index of the range.
            for (index, row) in range.zip(strides(stride, output)) {
                store(row, column, values.value(index));
                cell(row, column).reverse();
            }
        }
        Leaf::Bytes(Some(1..)) => {
            let values = cast::<FixedSizeBinaryArray>(array);
            // reason: the output holds one row for each index of the range.
            for (index, row) in range.zip(strides(stride, output)) {
                store(row, column, values.value(index));
            }
        }
        // reason: validated leaves are encoded one value at a time, and variable-width leaves do
        // not construct fixed columns.
        Leaf::U128
        | Leaf::I128
        | Leaf::Char
        | Leaf::Bytes(Some(0) | None)
        | Leaf::Str
        | Leaf::Compact(_) => {
            unreachable!("fixed-width column")
        }
    }
}

fn list(array: &dyn Array, index: usize, length: Option<u32>) -> (&dyn Array, Range<usize>) {
    List::new(array, length).parts(index)
}

enum List<'array> {
    Variable(&'array ListArray),
    Fixed(&'array FixedSizeListArray),
}

impl<'array> List<'array> {
    fn new(array: &'array dyn Array, length: Option<u32>) -> Self {
        match length {
            Some(1..) => Self::Fixed(cast(array)),
            Some(0) | None => Self::Variable(cast(array)),
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Variable(array) => array.len(),
            Self::Fixed(array) => array.len(),
        }
    }

    fn values(&self) -> &'array dyn Array {
        match self {
            Self::Variable(array) => array.values().as_ref(),
            Self::Fixed(array) => array.values().as_ref(),
        }
    }

    fn parts(&self, index: usize) -> (&'array dyn Array, Range<usize>) {
        let range = match self {
            Self::Variable(array) => offsets(array, index),
            Self::Fixed(array) => {
                // reason: a fixed-size Arrow list has a non-negative value length.
                let width = usize::try_from(array.value_length())
                    .expect("fixed list length is not negative");
                let from = index * width;
                from..from + width
            }
        };
        (self.values(), range)
    }
}

fn text(array: &dyn Array, index: usize) -> &str {
    if array.data_type() == &DataType::Utf8View {
        cast::<StringViewArray>(array).value(index)
    } else {
        cast::<StringArray>(array).value(index)
    }
}

fn bytes(array: &dyn Array, index: usize) -> &[u8] {
    Bytes::new(array).value(index)
}

enum Bytes<'array> {
    Binary(&'array BinaryArray),
    View(&'array BinaryViewArray),
    Fixed(&'array FixedSizeBinaryArray),
}

impl<'array> Bytes<'array> {
    fn new(array: &'array dyn Array) -> Self {
        if array.data_type() == &DataType::BinaryView {
            Self::View(cast(array))
        } else if matches!(array.data_type(), DataType::FixedSizeBinary(_)) {
            Self::Fixed(cast(array))
        } else {
            Self::Binary(cast(array))
        }
    }

    fn value(&self, index: usize) -> &'array [u8] {
        match self {
            Self::Binary(array) => array.value(index),
            Self::View(array) => array.value(index),
            Self::Fixed(array) => array.value(index),
        }
    }
}

fn type_id(program: &Program, node: u32) -> u32 {
    // reason: the schema annotates every value field with its portable type before compilation.
    program.node(node).field().metadata()["scale_type"]
        .parse()
        .expect("compiled field has portable type")
}

fn names_of<'outer>(
    op: &'outer Outer,
    encoded: &[u8],
) -> (Option<&'outer str>, Option<&'outer str>) {
    let Some((pallet, names)) =
        encoded.first().and_then(|index| op.pallets().get(position(op.positions(), *index)))
    else {
        return (None, None);
    };
    let name = if let (Some(names), Some(index)) = (names, encoded.get(1)) {
        names.names().get(position(names.positions(), *index)).map(String::as_str)
    } else {
        None
    };
    (Some(pallet), name)
}

fn cast<T: Array + 'static>(array: &dyn Array) -> &T {
    // reason: binding compared the root with the full program's field tree.
    array.as_any().downcast_ref().expect("declared Arrow array matches the program")
}

fn item_node(program: &Program, node: u32) -> u32 {
    // reason: a list node always has one child node for its items.
    *program.node(node).children().first().expect("list node has an item child")
}

fn cut<T>(values: &[T], range: Range<usize>) -> &[T] {
    // reason: list offsets and row ranges lie inside the values array.
    values.get(range).expect("range lies inside the values")
}

fn tail(bytes: &mut [u8], start: usize) -> &mut [u8] {
    // reason: callers extend the buffer past start before cutting it.
    bytes.get_mut(start..).expect("buffer extends past the cut")
}

fn compact_len(len: usize) -> usize {
    // reason: list and byte offsets in Arrow are 32-bit and its view lengths are `u32`, so every
    // length an array holds fits a compact `u32`.
    Compact::<u32>::compact_len(&u32::try_from(len).expect("an Arrow length fits in 32 bits"))
}

fn compact(len: usize) -> Compact<u32> {
    // reason: every length an Arrow array holds fits in 32 bits.
    Compact(u32::try_from(len).expect("an Arrow length fits in 32 bits"))
}

/// How many values a tag byte takes.
const TAG_VALUES: usize = 256;

fn position(positions: &[u16; TAG_VALUES], tag: u8) -> usize {
    // reason: a byte is below the 256 positions.
    usize::from(*positions.get(usize::from(tag)).expect("byte tag is below 256 positions"))
}

fn offsets(array: &ListArray, index: usize) -> Range<usize> {
    let pair = array.value_offsets().get(index..).and_then(<[i32]>::first_chunk::<2>);
    // reason: an Arrow list has one offset at each end of every row.
    let Some(&[from, to]) = pair else { unreachable!("list row has two offsets") };
    // reason: an Arrow list offset is never negative.
    let (Ok(from), Ok(to)) = (usize::try_from(from), usize::try_from(to)) else {
        unreachable!("list offsets are not negative")
    };
    from..to
}

type Names<'array> = Option<(&'array dyn Array, &'array dyn Array)>;

/// An outer array's optional pallet and name columns, its encoded value and its identity.
fn outer_columns<'array>(
    op: &Outer,
    array: &'array dyn Array,
) -> (Names<'array>, &'array dyn Array, &'array dyn Array) {
    let columns = cast::<StructArray>(array).columns();
    // reason: an outer array holds its optional names, then its encoded value and identity.
    match (op.members().first(), columns) {
        (Some(Some(_)), [pallet, name, encoded, identity, ..]) => {
            (Some((pallet.as_ref(), name.as_ref())), encoded.as_ref(), identity.as_ref())
        }
        (Some(None), [encoded, identity, ..]) => (None, encoded.as_ref(), identity.as_ref()),
        _ => unreachable!("outer array columns"),
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "write_fixed returns on an empty output, so a non-empty output has a stride of at least one byte"
)]
fn strides(size: usize, output: &mut [u8]) -> impl Iterator<Item = &mut [u8]> {
    output.chunks_exact_mut(size)
}

fn cell<'row>(row: &'row mut [u8], column: &Column) -> &'row mut [u8] {
    // reason: every row spans each column's offset and size.
    row.get_mut(column.offset()..column.offset() + column.byte_len())
        .expect("row holds every column")
}

fn store(row: &mut [u8], column: &Column, value: &[u8]) {
    let slot = cell(row, column);
    // reason: an encoded value is as wide as its column.
    let Some(value) = value.get(..slot.len()) else {
        unreachable!("encoded value fills its column")
    };
    #[expect(
        clippy::disallowed_methods,
        reason = "value was cut to the slot's length on the line above"
    )]
    slot.copy_from_slice(value);
}

/// Whether an Arrow input can be encoded with the declared layout, including enum arm names.
pub fn accepts_input(actual: &DataType, declared: &DataType) -> bool {
    if actual == declared || view(actual, declared) {
        return true;
    }
    let mut named = false;
    named_type(actual, declared, Depth::ROOT, &mut named) && named
}

pub(crate) fn view(actual: &DataType, declared: &DataType) -> bool {
    match (actual, declared) {
        (DataType::BinaryView, DataType::Binary) | (DataType::Utf8View, DataType::Utf8) => true,
        (_, DataType::Binary | DataType::Utf8) => false,
        (DataType::Struct(actual), DataType::Struct(declared)) => {
            // reason: the length comparison decides before the pairs are visited.
            actual.len() == declared.len()
                && actual.iter().zip(declared).all(|(have, want)| field(have, want))
        }
        (DataType::List(actual), DataType::List(declared)) => field(actual, declared),
        (
            DataType::FixedSizeList(actual, actual_len),
            DataType::FixedSizeList(declared, declared_len),
        ) => actual_len == declared_len && field(actual, declared),
        _ => actual == declared,
    }
}

fn named_layout(
    actual: &arrow::datatypes::Fields,
    declared: &arrow::datatypes::Fields,
    depth: Depth,
    named: &mut bool,
) -> Option<bool> {
    let [tag, value] = actual.as_ref() else { return None };
    let [declared_tag, declared_value] = declared.as_ref() else { return None };
    if tag.name() != "tag" || !matches!(tag.data_type(), DataType::Utf8 | DataType::Utf8View) {
        return None;
    }
    if declared_tag.name() != "tag" || declared_tag.data_type() != &DataType::UInt8 {
        return None;
    }
    if value.name() != "variants" || declared_value.name() != "variants" {
        return None;
    }
    let (DataType::Struct(actual_arms), DataType::Struct(declared_arms)) =
        (value.data_type(), declared_value.data_type())
    else {
        return Some(false);
    };
    if declared_arms.is_empty()
        || !declared_arms.iter().all(|field| field.metadata().contains_key("scale_variant_index"))
    {
        return None;
    }
    *named = true;
    Some(actual_arms.iter().all(|field| {
        declared_arms.find(field.name()).is_none_or(|(_, target)| {
            named_type(field.data_type(), target.data_type(), depth, named)
        })
    }))
}

fn named_type(actual: &DataType, declared: &DataType, depth: Depth, named: &mut bool) -> bool {
    let Some(below) = depth.descend() else { return false };
    match (actual, declared) {
        (DataType::Struct(actual), DataType::Struct(declared)) => {
            if let Some(valid) = named_layout(actual, declared, below, named) {
                return valid;
            }
            // reason: both structs must have the same count before comparing each field.
            actual.len() == declared.len()
                && actual.iter().zip(declared).all(|(actual, expected)| {
                    actual.name() == expected.name()
                        && named_type(actual.data_type(), expected.data_type(), below, named)
                })
        }
        (DataType::List(actual), DataType::List(declared)) => {
            named_type(actual.data_type(), declared.data_type(), below, named)
        }
        (
            DataType::FixedSizeList(actual, actual_len),
            DataType::FixedSizeList(declared, declared_len),
        ) => {
            actual_len == declared_len
                && named_type(actual.data_type(), declared.data_type(), below, named)
        }
        _ => actual == declared || view(actual, declared),
    }
}

fn field(actual: &Field, declared: &Field) -> bool {
    let same = actual.name() == declared.name()
        && actual.is_nullable() == declared.is_nullable()
        && actual.metadata() == declared.metadata();
    same && view(actual.data_type(), declared.data_type())
}
