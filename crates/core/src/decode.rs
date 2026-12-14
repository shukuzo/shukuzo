//! Decodes SCALE values into Arrow columns using runtime metadata.

use core::str::Utf8Error;
use core::{error, fmt};
use std::sync::Arc;

use arrow::array::ArrayRef;
use arrow::datatypes::{DataType, FieldRef, Fields};

use crate::error::ErrorKind;
use crate::schema::SchemaError;

pub(crate) mod admission;
pub(crate) mod fixed;
pub mod program;
#[cfg(test)]
mod tests;

/// Levels the extrinsic table nests a schema's columns below its value: the value, its
/// extensions, their variants and one version's struct.
const TABLE_NESTING: usize = 4;

/// Remaining levels a recursive walk may still enter, so that a value nested deeper than the
/// walk's limit is refused, not walked on a growing stack.
#[derive(Debug, Clone, Copy)]
pub struct Depth {
    /// Levels that may still be entered.
    remaining: usize,
}

impl Depth {
    /// The budget of a walk over Arrow types built from a schema: a schema's column nests at most
    /// [`MAX_DEPTH`](crate::scale::MAX_DEPTH) levels, counting itself, and the extrinsic table
    /// holds its columns at most four levels below its value.
    pub const ROOT: Self = Self::new(crate::scale::MAX_DEPTH + TABLE_NESTING);

    /// The budget of a walk that may enter `limit` levels.
    pub const fn new(limit: usize) -> Self {
        Self { remaining: limit }
    }

    /// Spends one level, or returns `None` when the budget is used up.
    pub const fn descend(self) -> Option<Self> {
        match self.remaining.checked_sub(1) {
            Some(remaining) => Some(Self { remaining }),
            None => None,
        }
    }
}

/// Types a walk over a value nests on the native stack, all of them together: as many as four types
/// of a recursive group, such as a call enum, a pallet's call and the sequence of calls it holds, at
/// each of the runtime's nested call levels. The recorded chain values nest at most three values of
/// recursive types, and a Finney call 256 batches deep nests 257, so no value a runtime accepts
/// comes near it; at about a kilobyte of stack a level, the deepest walk fits a thread's two
/// megabytes.
const MAX_NESTED_TYPES: usize = 4 * (crate::scale::MAX_RECURSION + 1);

/// The budget of the types a walk over a value may enter: every type a resolution enters, and
/// every value of a recursive type a program's walk enters. Each type also bounds its own levels;
/// this bounds them together.
pub(crate) const NESTED_TYPES: Depth = Depth::new(MAX_NESTED_TYPES);

/// Reasons SCALE values are not decoded into Arrow columns.
#[derive(Debug)]
pub enum DecodeError {
    /// An input refused while writing a declared column.
    Column {
        /// The selected destination.
        field: FieldRef,
        /// Position within the original group of inputs, before any split or expansion.
        position: usize,
        /// The refusal at this position.
        source: Box<Self>,
    },
    /// A declared list or byte column exceeds the range of its offsets.
    Extent {
        /// The number of items the column would need.
        items: u64,
    },
    /// A declared bit sequence sets unused bits in its last word.
    NonzeroPadding,
    /// A column would hold more items than an Arrow list addresses.
    ColumnTooLong {
        /// Portable type of the column's values.
        ty: u32,
        /// Items the column would hold.
        items: u64,
    },
    /// The codec refused the bytes of a value.
    Decode(parity_scale_codec::Error),
    /// The byte limit refused an allocation.
    InsufficientMemory {
        /// Bytes the refused allocation requested.
        requested: usize,
    },
    /// A `char` value is not a Unicode scalar value.
    InvalidChar {
        /// The code the bytes encode.
        code: u32,
    },
    /// A compact type wraps neither unit nor an unsigned integer through single fields.
    InvalidCompact {
        /// The compact portable type.
        ty: u32,
    },
    /// A bit sequence sets bits in the padding of its last store word.
    InvalidPadding {
        /// Portable type of the bit sequence.
        ty: u32,
    },
    /// A selected field path descends through a leaf.
    InvalidPath {
        /// Depth of the path step below the leaf.
        depth: usize,
    },
    /// The schema refused the root; the inner error says why.
    InvalidSchema(SchemaError),
    /// A sequence declares more items than `usize` counts.
    LengthOverflow,
    /// A string value is not UTF-8.
    MalformedText(Utf8Error),
    /// An external reservation or the allocator refused the operation.
    Memory(crate::memory::MemoryError),
    /// Portable types nest deeper than the runtime's call depth.
    NestingTooDeep {
        /// The type met beyond the bound.
        ty: u32,
    },
    /// A recursive value nests deeper than the runtime's call depth.
    RecursionTooDeep,
    /// The input ends inside a value.
    UnexpectedEnd,
    /// Bytes remain after a delimited value.
    UnexpectedTrailingBytes,
    /// A member needs a declaration that was not bound.
    MissingDeclaration {
        /// The path within the declared root.
        path: String,
    },
    /// A selected field path names a position outside its field.
    UnknownField {
        /// Depth of the path step that names the position.
        depth: usize,
    },
    /// An enum value's index byte names no declared variant.
    UnknownVariant {
        /// The index byte.
        index: u8,
    },
    /// An outer type is a bit sequence, which no runtime declares.
    UnsupportedBitSequence {
        /// The outer portable type.
        ty: u32,
    },
    /// A value nests more values of recursive types, all of them together, than a walk enters.
    ValueTooDeep,
}

impl DecodeError {
    /// The class a caller acts on.
    pub const fn kind(&self) -> ErrorKind {
        match self {
            Self::Column { source, field: _, position: _ } => source.kind(),
            Self::Memory(_)
            | Self::Extent { items: _ }
            | Self::ColumnTooLong { ty: _, items: _ }
            | Self::InsufficientMemory { requested: _ }
            | Self::LengthOverflow => ErrorKind::Exhausted,
            Self::Decode(_)
            | Self::InvalidChar { code: _ }
            | Self::InvalidCompact { ty: _ }
            | Self::NonzeroPadding
            | Self::InvalidPadding { ty: _ }
            | Self::InvalidPath { depth: _ }
            | Self::MalformedText(_)
            | Self::NestingTooDeep { ty: _ }
            | Self::RecursionTooDeep
            | Self::UnexpectedEnd
            | Self::UnexpectedTrailingBytes
            | Self::MissingDeclaration { path: _ }
            | Self::UnknownField { depth: _ }
            | Self::UnknownVariant { index: _ }
            | Self::UnsupportedBitSequence { ty: _ }
            | Self::ValueTooDeep => ErrorKind::Source,
            Self::InvalidSchema(source) => source.kind(),
        }
    }
}

impl From<parity_scale_codec::Error> for DecodeError {
    fn from(source: parity_scale_codec::Error) -> Self {
        Self::Decode(source)
    }
}

impl From<SchemaError> for DecodeError {
    fn from(source: SchemaError) -> Self {
        Self::InvalidSchema(source)
    }
}

impl From<Utf8Error> for DecodeError {
    fn from(source: Utf8Error) -> Self {
        Self::MalformedText(source)
    }
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Column { field, position, source: _ } => {
                write!(f, "column {} at input {position}", field.name())
            }
            Self::Extent { items } => {
                write!(f, "column needs {items} items, beyond Arrow's i32 extent")
            }
            Self::NonzeroPadding => f.write_str("bit sequence has nonzero padding"),
            Self::Memory(source) => source.fmt(f),
            Self::ColumnTooLong { ty, items } => write!(
                f,
                "column for portable type {ty} needs {items} items, beyond Arrow's i32 extent"
            ),
            Self::Decode(_) => f.write_str("SCALE value does not decode"),
            Self::InsufficientMemory { requested } => {
                write!(f, "decoding was refused {requested} bytes")
            }
            Self::InvalidChar { code } => write!(f, "{code} is not a valid char"),
            Self::InvalidCompact { ty } => write!(
                f,
                "compact type {ty} does not contain unit or an unsigned integer through single fields"
            ),
            Self::InvalidPadding { ty } => {
                write!(f, "bit sequence of portable type {ty} has nonzero padding")
            }
            Self::InvalidPath { depth } => {
                write!(f, "field path descends through a leaf at depth {depth}")
            }
            Self::InvalidSchema(_) => f.write_str("schema root is not decoded"),
            Self::LengthOverflow => f.write_str("sequence length exceeds usize"),
            Self::MalformedText(_) => f.write_str("string is not UTF-8"),
            Self::NestingTooDeep { ty } => {
                write!(
                    f,
                    "portable type {ty} nests more than {} types deep",
                    crate::scale::MAX_RECURSION
                )
            }
            Self::RecursionTooDeep => {
                f.write_str("decoding exceeds the runtime's nested call depth")
            }
            Self::UnexpectedEnd => f.write_str("input ends inside a value"),
            Self::UnexpectedTrailingBytes => f.write_str("bytes follow the declared value"),
            Self::MissingDeclaration { path } => write!(f, "missing declaration for {path}"),
            Self::UnknownField { depth } => {
                write!(f, "field position at depth {depth} is outside the schema")
            }
            Self::UnknownVariant { index } => write!(f, "no variant has index {index}"),
            Self::UnsupportedBitSequence { ty } => {
                write!(f, "the outer type {ty} is a bit sequence, which no runtime declares")
            }
            Self::ValueTooDeep => {
                write!(f, "a value nests more than {MAX_NESTED_TYPES} values of recursive types")
            }
        }
    }
}

impl error::Error for DecodeError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::Column { source, field: _, position: _ } => Some(source.as_ref()),
            Self::Memory(source) => error::Error::source(source),
            Self::Decode(source) => Some(source),
            Self::InvalidSchema(source) => Some(source),
            Self::MalformedText(source) => Some(source),
            Self::Extent { items: _ }
            | Self::ColumnTooLong { ty: _, items: _ }
            | Self::InsufficientMemory { requested: _ }
            | Self::InvalidChar { code: _ }
            | Self::InvalidCompact { ty: _ }
            | Self::NonzeroPadding
            | Self::InvalidPadding { ty: _ }
            | Self::InvalidPath { depth: _ }
            | Self::LengthOverflow
            | Self::NestingTooDeep { ty: _ }
            | Self::RecursionTooDeep
            | Self::UnexpectedEnd
            | Self::UnexpectedTrailingBytes
            | Self::MissingDeclaration { path: _ }
            | Self::UnknownField { depth: _ }
            | Self::UnknownVariant { index: _ }
            | Self::UnsupportedBitSequence { ty: _ }
            | Self::ValueTooDeep => None,
        }
    }
}

/// Reconstructed rows, bound to one schema root.
///
#[derive(Debug)]
pub struct Column<'program> {
    program: core::marker::PhantomData<&'program ()>,
    field: FieldRef,
    value: ArrayRef,
}

impl Column<'_> {
    /// The Arrow field of the rows.
    pub fn field(&self) -> &FieldRef {
        &self.field
    }

    /// The rows.
    pub fn value(&self) -> &ArrayRef {
        &self.value
    }
}

/// An all-null Arrow column, admitted before its buffers are constructed.
pub fn null_column(
    data: &DataType,
    rows: usize,
    charge: &mut crate::memory::Charge,
) -> Result<ArrayRef, DecodeError> {
    admission::builder(charge, data, Depth::ROOT)?;
    admission::growth(charge, data, rows, Depth::ROOT)?;
    Ok(arrow::array::new_null_array(data, rows))
}

/// `field` narrowed to the Arrow field `paths` select, as
/// [`program::Program::selected`] selects them.
pub fn select(field: &FieldRef, paths: &[&[usize]]) -> Result<FieldRef, DecodeError> {
    if paths.iter().any(|path| path.is_empty()) {
        return Ok(Arc::clone(field));
    }
    let mut ordered;
    let paths = if paths.is_sorted() {
        paths
    } else {
        ordered = Vec::from(paths);
        ordered.sort_unstable();
        &ordered
    };
    select_at(field, paths, 0, Depth::ROOT)
}

fn select_at(
    field: &FieldRef,
    paths: &[&[usize]],
    depth: usize,
    levels: Depth,
) -> Result<FieldRef, DecodeError> {
    if paths.first().is_some_and(|path| path.len() == depth) {
        return Ok(Arc::clone(field));
    }
    let below = levels.descend().expect("a schema's field nests within the walk budget");
    if paths.is_empty() {
        return Ok(Arc::new(
            field.as_ref().clone().with_data_type(DataType::Null).with_nullable(true),
        ));
    }
    #[expect(clippy::wildcard_enum_match_arm, reason = "selection follows Arrow's field tree")]
    let children: &[FieldRef] = match field.data_type() {
        DataType::Struct(fields) => fields,
        DataType::List(child) | DataType::FixedSizeList(child, _) => core::slice::from_ref(child),
        _ => return Err(DecodeError::InvalidPath { depth }),
    };
    if paths.iter().any(|path| position(path, depth) >= children.len()) {
        return Err(DecodeError::UnknownField { depth });
    }
    // reason: the right side is the left shifted by one, so the loop visits each adjacent pair.
    let groups = 1 + paths
        .iter()
        .zip(paths.iter().skip(1))
        .filter(|(left, right)| position(left, depth) != position(right, depth))
        .count();
    let mut selected = Vec::with_capacity(groups);
    let mut rest = paths;
    // Bound: each group removes at least its first path until none remain.
    while let Some(first) = rest.first() {
        let index = position(first, depth);
        let end = rest.iter().take_while(|path| position(path, depth) == index).count();
        let (group, tail) = rest.split_at_checked(end).expect("a group is a prefix of the paths");
        let child = children.get(index).expect("the checked position is inside the children");
        selected.push(select_at(child, group, depth + 1, below)?);
        rest = tail;
    }
    let first = selected.first().expect("a selection keeps at least one child");
    #[expect(clippy::wildcard_enum_match_arm, reason = "selection preserves the source container")]
    let data = match field.data_type() {
        DataType::Struct(_) => DataType::Struct(Fields::from(selected)),
        DataType::List(_) => DataType::List(Arc::clone(first)),
        DataType::FixedSizeList(_, width) => DataType::FixedSizeList(Arc::clone(first), *width),
        _ => unreachable!("selection accepted a container"),
    };
    Ok(Arc::new(field.as_ref().clone().with_data_type(data)))
}

/// The position `path` takes at `depth`.
fn position(path: &[usize], depth: usize) -> usize {
    *path.get(depth).expect("sorted paths are longer than the depth")
}
