//! A decode program: the SCALE layout of one root type and its selected Arrow columns.
//!
//! It is compiled once per schema, root and selection. Running it reads each value's bytes once: a selected
//! leaf is a typed write into its column, an unselected subtree of fixed size is one bump of the
//! cursor, and a column is extended with nulls in bulk only when it is next written or finished.
//! The values of a batch decode together, each op once over all of them: a leaf is one loop
//! over its column, the rows of an enum are split by variant, and the items of sequences are cut,
//! at once where their size is fixed and by a walk of their layout where it varies, and decoded
//! as one group.

use core::ops::{ControlFlow, Range};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow::array::{
    ArrayBuilder as _, ArrayRef, BinaryBuilder, BooleanBuilder, Decimal256Builder,
    FixedSizeBinaryBuilder, FixedSizeListArray, GenericByteBuilder, Int8Builder, Int16Builder,
    Int32Builder, Int64Builder, ListArray, NullBufferBuilder, PrimitiveBuilder, StringBuilder,
    StringViewBuilder, StructArray, UInt8Builder, UInt16Builder, UInt32Array, UInt32Builder,
    UInt64Builder,
};
use arrow::buffer::{Buffer, OffsetBuffer, ScalarBuffer};
use arrow::datatypes::{ArrowPrimitiveType, ByteArrayType, DataType, FieldRef, i256};
use parity_scale_codec::{Compact, Decode};
use scale_bits::scale::format::Format;
use scale_info::form::PortableForm;
use scale_info::{TypeDef, TypeDefPrimitive, TypeDefVariant};
use scale_type_resolver::{BitsOrderFormat, BitsStoreFormat};

use crate::decode::program::views::{Tags, Views};
use crate::decode::{Column, DecodeError, Depth, admission, select};
use crate::memory::{Charge, MemoryError};
use crate::schema::{Mapping, Schema};

pub use declared::{Binding, SelectedArm, Selection};

mod declared;
mod views;

/// The values of the index byte that tags a variant.
const INDEX_VALUES: usize = 256;

/// The members an opaque value can select: `pallet`, `name`, `encoded` and `metadata_identity`.
const OUTER_MEMBERS: usize = 4;

/// The bytes of a metadata identity.
const IDENTITY_BYTES: usize = 32;

/// The largest value of a compact in its one-byte mode.
const MAX_COMPACT_SINGLE: u32 = 0b0011_1111;

/// The largest value of a compact in its two-byte mode.
const MAX_COMPACT_DOUBLE: u32 = 0b0011_1111_1111_1111;

/// The most bytes one character takes in UTF-8.
const CHAR_UTF8_BYTES: usize = 4;

/// The width a compact integer decodes at, which is also its column's type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Width {
    U8,
    U16,
    U32,
    U64,
    U128,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Leaf {
    Bool,
    U8,
    U16,
    U32,
    U64,
    U128,
    I8,
    I16,
    I32,
    I64,
    I128,
    Char,
    Str,
    /// A 256-bit integer's 32 bytes.
    Wide {
        codec: bool,
    },
    /// A byte sequence (`None`) or a byte array of its length.
    Bytes(Option<u32>),
    Compact(Width),
}

impl Leaf {
    pub(crate) fn primitive(primitive: &TypeDefPrimitive) -> Self {
        match primitive {
            TypeDefPrimitive::Bool => Self::Bool,
            TypeDefPrimitive::Char => Self::Char,
            TypeDefPrimitive::Str => Self::Str,
            TypeDefPrimitive::U8 => Self::U8,
            TypeDefPrimitive::U16 => Self::U16,
            TypeDefPrimitive::U32 => Self::U32,
            TypeDefPrimitive::U64 => Self::U64,
            TypeDefPrimitive::U128 => Self::U128,
            TypeDefPrimitive::I8 => Self::I8,
            TypeDefPrimitive::I16 => Self::I16,
            TypeDefPrimitive::I32 => Self::I32,
            TypeDefPrimitive::I64 => Self::I64,
            TypeDefPrimitive::I128 => Self::I128,
            TypeDefPrimitive::U256 | TypeDefPrimitive::I256 => Self::Wide { codec: false },
        }
    }
}

/// How an unselected value is passed over: a fixed number of bytes, or a walk of its layout.
#[derive(Clone, Copy)]
pub(crate) enum Skip {
    /// The value's size and the walk of its leaves, which a short input runs to fail as its first
    /// incomplete leaf does.
    Bytes {
        size: usize,
        exact: u32,
    },
    Walk(u32),
}

/// The layout of a value whose size its bytes decide.
enum Walk {
    /// A fixed-size leaf: integers fail short input as the codec does, raw bytes as missing input.
    Leaf {
        size: usize,
        codec: bool,
    },
    /// A fixed-size item repeated, on the short-input path of a fixed array.
    Repeat {
        size: usize,
        exact: u32,
        length: u32,
    },
    Bool,
    Char,
    /// A length-prefixed run of bytes, validating UTF-8 for text in a checked pass.
    Prefixed {
        text: bool,
    },
    Compact(Width),
    Fields(Box<[Skip]>),
    Sequence {
        item: Branch,
        length: Option<u32>,
    },
    Variant {
        positions: Box<[u16; INDEX_VALUES]>,
        arms: Box<[Branch]>,
    },
    Bits(Format),
    /// A value of a recursive type: it takes one level of its depth.
    Nested {
        recursive: u32,
        inner: Skip,
    },
    /// A value of a type a scan reports, with its range, before the values inside it.
    Report {
        ty: u32,
        inner: Skip,
        compact: Option<Width>,
    },
    /// An opaque member of a list's items, walked by the list's cut: the input left after it is
    /// kept in the list's marks, so its op takes the value's bytes without walking it again.
    Mark {
        scratch: u32,
        inner: Skip,
    },
}

impl Walk {
    /// The separately allocated tables a scanner retains for a walk.
    fn owned_bytes(&self) -> usize {
        match self {
            Self::Fields(fields) => size_of_val(&**fields),
            Self::Variant { positions, arms } => size_of_val(&**positions) + size_of_val(&**arms),
            Self::Leaf { size: _, codec: _ }
            | Self::Repeat { size: _, exact: _, length: _ }
            | Self::Bool
            | Self::Char
            | Self::Prefixed { text: _ }
            | Self::Compact(_)
            | Self::Sequence { item: _, length: _ }
            | Self::Bits(_)
            | Self::Nested { recursive: _, inner: _ }
            | Self::Report { ty: _, inner: _, compact: _ }
            | Self::Mark { scratch: _, inner: _ } => 0,
        }
    }
}

/// A part's fixed region, ordinary layout, nested choice, or fixed-width report.
#[derive(Clone, Copy)]
enum Branch {
    Bytes { size: usize, exact: u32 },
    Walk(u32),
    Variant(u32),
    Report(u32),
}

impl Branch {
    fn skip(self) -> Skip {
        match self {
            Self::Bytes { size, exact } => Skip::Bytes { size, exact },
            Self::Walk(walk) | Self::Variant(walk) | Self::Report(walk) => Skip::Walk(walk),
        }
    }
}

/// The continuation of a composite walk: its next field or remaining items.
#[derive(Clone, Copy, Default)]
struct Entered {
    walk: u32,
    position: usize,
}

pub(crate) enum Op {
    Skip(Skip),
    /// A value that is validated and written as null: an uninhabited type or a root selected away.
    Null {
        node: u32,
        skip: Skip,
        ty: Option<u32>,
    },
    Leaf {
        node: u32,
        leaf: Leaf,
        ty: Option<u32>,
    },
    Unit {
        node: u32,
        ty: Option<u32>,
    },
    Struct {
        node: u32,
        ty: Option<u32>,
        members: Box<[u32]>,
    },
    List(Sequence),
    Bits {
        node: u32,
        ty: Option<u32>,
        format: Format,
    },
    /// A root `Option`: `None` leaves the row null.
    Option {
        some: u32,
        scratch: u32,
    },
    Variant(Box<Variant>),
    Outer(Box<Outer>),
    /// The exact bytes of a recursive or outer value, with its selected names.
    Encoded(declared::Encoded),
}

impl Op {
    /// A nullable option shares the destination of its payload.
    fn destination(&self) -> Option<u32> {
        match self {
            Self::Encoded(value) => Some(value.node),
            Self::Leaf { node, leaf: _, ty: _ }
            | Self::Unit { node, ty: _ }
            | Self::Bits { node, format: _, ty: _ }
            | Self::Struct { node, members: _, ty: _ } => Some(*node),
            Self::List(list) => Some(list.node),
            Self::Variant(variant) => Some(variant.node),
            Self::Outer(outer) => Some(outer.node),
            Self::Null { node, .. } => Some(*node),
            Self::Skip(_) | Self::Option { some: _, scratch: _ } => None,
        }
    }

    fn owned_bytes(&self) -> usize {
        match self {
            Self::Struct { members, node: _, ty: _ } => size_of_val(members.as_ref()),
            Self::List(sequence) => {
                sequence.fixed.as_deref().map(crate::decode::fixed::Fixed::owned_bytes).unwrap_or(0)
            }
            Self::Variant(variant) => {
                size_of_val(variant.as_ref())
                    + match &variant.tag {
                        Some(Tag::Name { names, node: _ }) => names.bytes(),
                        Some(Tag::Index(_)) | None => 0,
                    }
                    + match &variant.dispatch {
                        Dispatch::Walk { arms, walk: _ } => size_of_val(arms.as_ref()),
                        Dispatch::Registry { positions, arms, ty: _ } => {
                            size_of_val(positions.as_ref())
                                + size_of_val(arms.as_ref())
                                + arms.iter().map(|arm| size_of_val(arm.fields())).sum::<usize>()
                        }
                    }
            }
            Self::Outer(outer) => {
                size_of_val(outer.as_ref())
                    + size_of_val(outer.positions.as_ref())
                    + size_of_val(outer.pallets.as_ref())
                    + size_of_val(outer.firsts.as_ref())
                    + size_of_val(outer.keys.as_ref())
                    + outer.pallets.iter().map(pallet_owned_bytes).sum::<usize>()
            }
            Self::Encoded(value) => value.owned_bytes(),
            Self::Skip(_)
            | Self::Null { .. }
            | Self::Leaf { node: _, leaf: _, ty: _ }
            | Self::Unit { node: _, ty: _ }
            | Self::Bits { node: _, ty: _, format: _ }
            | Self::Option { some: _, scratch: _ } => 0,
        }
    }
}

fn pallet_owned_bytes(pallet: &(String, Option<Names>)) -> usize {
    let (name, variants) = pallet;
    let Some(variants) = variants else { return name.capacity() };
    name.capacity()
        + size_of_val(variants.positions.as_ref())
        + size_of_val(variants.names.as_ref())
        + variants.names.iter().map(String::capacity).sum::<usize>()
}

pub(crate) struct Sequence {
    pub node: u32,
    pub ty: Option<u32>,
    pub item: u32,
    pub length: Option<u32>,
    /// How an item is passed over: the items of a batch are cut by it, at once where their
    /// layout is fixed, and decoded together.
    pub cut: Skip,
    /// The bytes admitted per item of a sequence, compiled from its item's columns.
    pub growth: Option<usize>,
    pub scratch: u32,
    pub fixed: Option<Box<crate::decode::fixed::Fixed>>,
}

enum Tag {
    Index(u32),
    Name { node: u32, names: Tags },
}

enum Dispatch {
    Registry { ty: u32, positions: Box<[u16; INDEX_VALUES]>, arms: Box<[Arm]> },
    Walk { walk: u32, arms: Box<[Option<u32>]> },
}

pub(crate) struct Variant {
    node: u32,
    dispatch: Dispatch,
    scratch: u32,
    tag: Option<Tag>,
    variants: Option<u32>,
    /// Whether every arm's fields write at most one leaf or validity per input: each arm then
    /// writes the inputs that chose it in place, rather than gathered copies of them.
    flat: bool,
}

/// A pallet enum's variant positions by index byte and its variant names.
pub(crate) struct Names {
    positions: Box<[u16; INDEX_VALUES]>,
    names: Box<[String]>,
}

/// An opaque value: an outer enum value's pallet and variant names, or none for a recursive value,
/// its bytes and the identity of the metadata it was decoded under.
pub(crate) struct Outer {
    node: u32,
    ty: u32,
    skip: Skip,
    positions: Box<[u16; INDEX_VALUES]>,
    /// Each pallet's name and, where it wraps one enum, that enum's variant positions and names.
    pallets: Box<[(String, Option<Names>)]>,
    /// Each pallet's first variant among all pallets' variants, each variant's key in the name
    /// column, one per distinct name text, and how many distinct texts there are.
    firsts: Box<[u32]>,
    keys: Box<[u32]>,
    variants: u32,
    /// The nodes of the selected `pallet`, `name`, `encoded` and `metadata_identity` members.
    members: [Option<u32>; OUTER_MEMBERS],
    identity: [u8; IDENTITY_BYTES],
    /// The scratch of the list whose cut marks where each of its items' value ends, where the
    /// value is a member of those items.
    marks: Option<u32>,
    /// The scratch holding each input's value, all cut before any member is written.
    scratch: u32,
}

pub(crate) struct Arm {
    payload: Option<u32>,
    fields: Box<[u32]>,
}

pub(crate) struct Node {
    field: FieldRef,
    children: Vec<u32>,
    /// Values per root row where the parent fixes it; `None` below a sequence.
    rows: Option<usize>,
    /// The position among its parent's children of the sibling just before it, where that sibling
    /// has its type: unwritten, it is the same array of nulls as that sibling's, if it is one.
    like: Option<u32>,
    /// Instructions compiled for this column, including those of its descendants.
    walks: Range<u32>,
}

impl Variant {
    pub(crate) fn ty(&self) -> u32 {
        let Dispatch::Registry { ty, positions: _, arms: _ } = &self.dispatch else {
            unreachable!("only registry programs carry a portable type")
        };
        *ty
    }

    fn positions<'a>(&'a self, layout: &'a Layout) -> &'a [u16; INDEX_VALUES] {
        match &self.dispatch {
            Dispatch::Registry { positions, ty: _, arms: _ } => positions,
            Dispatch::Walk { walk, arms: _ } => {
                let Walk::Variant { positions, arms: _ } = entry(&layout.walks, *walk) else {
                    unreachable!("a variant refers to its own walk")
                };
                positions
            }
        }
    }

    pub(crate) fn arms(&self) -> &[Arm] {
        let Dispatch::Registry { arms, positions: _, ty: _ } = &self.dispatch else {
            unreachable!("only registry programs encode nested payloads")
        };
        arms
    }

    fn count(&self) -> usize {
        match &self.dispatch {
            Dispatch::Registry { arms, ty: _, positions: _ } => arms.len(),
            Dispatch::Walk { arms, walk: _ } => arms.len(),
        }
    }

    fn arm(&self, position: usize) -> (Option<u32>, &[u32]) {
        match &self.dispatch {
            Dispatch::Registry { arms, ty: _, positions: _ } => {
                let arm = arms.get(position).expect("a position names an arm");
                (arm.payload, &arm.fields)
            }
            Dispatch::Walk { arms, walk: _ } => {
                let op = arms.get(position).expect("a position names an arm");
                (None, op.as_slice())
            }
        }
    }
}

impl Names {
    pub(crate) fn positions(&self) -> &[u16; INDEX_VALUES] {
        &self.positions
    }

    pub(crate) fn names(&self) -> &[String] {
        &self.names
    }
}

impl Outer {
    pub(crate) const fn ty(&self) -> u32 {
        self.ty
    }

    pub(crate) const fn skip(&self) -> Skip {
        self.skip
    }

    pub(crate) fn positions(&self) -> &[u16; INDEX_VALUES] {
        &self.positions
    }

    pub(crate) fn pallets(&self) -> &[(String, Option<Names>)] {
        &self.pallets
    }

    pub(crate) const fn members(&self) -> &[Option<u32>; OUTER_MEMBERS] {
        &self.members
    }

    pub(crate) const fn identity(&self) -> &[u8; IDENTITY_BYTES] {
        &self.identity
    }
}

impl Arm {
    pub(crate) const fn payload(&self) -> Option<u32> {
        self.payload
    }

    pub(crate) fn fields(&self) -> &[u32] {
        &self.fields
    }
}

impl Node {
    pub(crate) const fn field(&self) -> &FieldRef {
        &self.field
    }

    pub(crate) const fn children(&self) -> &[u32] {
        self.children.as_slice()
    }
}

/// A compiled decode of one schema root and selection. It holds no schema or registry: running
/// it resolves no type. Built once and shared by every batch that decodes the same selection.
#[derive(Clone)]
pub struct Program {
    layout: Arc<Layout>,
}

const _: () = assert!(
    size_of::<Op>() <= 128 && size_of::<Walk>() <= 64 && size_of::<Node>() <= 64,
    "the op, walk and column tables hold their elements in bulk: an element stays small",
);

struct Layout {
    field: FieldRef,
    declared: bool,
    ops: Vec<Op>,
    walks: Vec<Walk>,
    /// Retained bytes of the compiled program, estimated once at construction.
    bytes: usize,
    /// The continuations beyond the local cursor needed by the deepest list cut.
    frames: usize,
    /// The columns of the root and its members.
    nodes: Vec<Node>,
    /// The root's op.
    root: u32,
    /// The bytes admitted per row beyond the batch's capacity.
    growth: Option<usize>,
    /// The ops that split or expand their inputs, each with its own scratch lists.
    scratches: u32,
    recursive: usize,
    /// The columns that copy variable-width bytes from inputs.
    copies: ByteColumns,
    /// How the root type is passed over unselected.
    pass: Skip,
    allocation: Charge,
    #[expect(dead_code, reason = "the projected fields stay charged until the last layout drops")]
    projection: Option<Arc<Charge>>,
}

impl Layout {
    fn refusal(&self, node: Option<u32>, position: usize, source: DecodeError) -> DecodeError {
        if !self.declared {
            return source;
        }
        if matches!(source, DecodeError::Column { .. }) {
            return source.remap(|_| position);
        }
        let field = match node {
            Some(node) => &entry(&self.nodes, node).field,
            None => &self.field,
        };
        DecodeError::Column { field: Arc::clone(field), position, source: Box::new(source) }
    }

    /// The innermost selected field owns a failed instruction, even when its enclosing record
    /// reduced to the same walk. The caller supplies the position of this one input.
    fn walk_refusal(&self, step: Skip, source: DecodeError) -> DecodeError {
        if !self.declared || matches!(source, DecodeError::Column { .. }) {
            return source;
        }
        let walk = match step {
            Skip::Bytes { size: _, exact } => exact,
            Skip::Walk(walk) => walk,
        };
        let Some(node) = self.nodes.iter().rposition(|node| node.walks.contains(&walk)) else {
            return source;
        };
        self.refusal(Some(to_id(node)), 0, source)
    }
}

impl DecodeError {
    /// Undo one gather or list expansion only on the error path.
    fn remap(mut self, parent: impl FnOnce(usize) -> usize) -> Self {
        if let Self::Column { position, field: _, source: _ } = &mut self {
            *position = parent(*position);
        }
        self
    }
}

enum ByteColumns {
    None,
    One(usize),
    Multiple,
}

fn byte_columns(nodes: &[Node]) -> ByteColumns {
    let mut columns = nodes
        .iter()
        .enumerate()
        .filter(|(_, node)| matches!(node.field.data_type(), DataType::Binary | DataType::Utf8));
    let Some((first, _)) = columns.next() else { return ByteColumns::None };
    if columns.next().is_some() { ByteColumns::Multiple } else { ByteColumns::One(first) }
}

/// A program is shown by the field it decodes: its ops are indices meaningful only together.
impl core::fmt::Debug for Program {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        core::fmt::Debug::fmt(self.layout.as_ref(), f)
    }
}

impl core::fmt::Debug for Layout {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Program").field("field", &self.field).finish_non_exhaustive()
    }
}

/// An id the compiler issues for the next entry of a table, or a count of them.
fn to_id(count: usize) -> u32 {
    u32::try_from(count).expect("a table holds fewer entries than ids")
}

/// An id as the position of its entry.
fn to_usize(id: u32) -> usize {
    usize::try_from(id).expect("an id fits a position")
}

/// The entry of `table` an id the compiler issued names.
fn entry<T>(table: &[T], id: u32) -> &T {
    table.get(to_usize(id)).expect("an id names an entry of its table")
}

/// The entry of `table` an id the compiler issued names, to change.
fn entry_mut<T>(table: &mut [T], id: u32) -> &mut T {
    table.get_mut(to_usize(id)).expect("an id names an entry of its table")
}

/// Where a list column's items end so far: its last offset.
fn last_offset(offsets: &[i32]) -> usize {
    let last = offsets.last().expect("a list column starts with its zero offset");
    usize::try_from(*last).expect("an offset is not negative")
}

/// The item column of a list node, its first child.
fn first_child(node: &Node) -> u32 {
    *node.children.first().expect("a list node has its item column")
}

impl Program {
    /// The whole root at `column`.
    pub fn try_new(schema: &Schema, column: usize) -> Result<Self, DecodeError> {
        schema.program(column).cloned()
    }

    /// The root at `column` passed over as an unselected value is, reporting the range of every
    /// value of the `reported` types inside it to [`Program::scan`].
    /// `admit` reserves the program and its compilation workspace before either is allocated.
    /// The caller releases the reservation on error and may shrink it to [`Program::retained_bytes`]
    /// after successful construction.
    pub fn scanner(
        schema: &Schema,
        column: usize,
        reported: &BTreeSet<u32>,
        admit: &mut Charge,
    ) -> Result<Self, DecodeError> {
        Self::scan_root(schema, schema.column(column)?, reported, admit)
    }

    /// Scans one item of a list root using that root's cached field and type mappings.
    pub fn scanner_item(
        schema: &Schema,
        column: usize,
        reported: &BTreeSet<u32>,
        admit: &mut Charge,
    ) -> Result<Self, DecodeError> {
        let (id, root) = schema.column(column)?;
        let DataType::List(item) = root.data_type() else {
            return Err(DecodeError::InvalidPath { depth: 0 });
        };
        let Some(TypeDef::Sequence(sequence)) =
            schema.registry().resolve(*id).map(|ty| &ty.type_def)
        else {
            return Err(DecodeError::InvalidPath { depth: 0 });
        };
        Self::scan_root(schema, &(sequence.type_param.id, Arc::clone(item)), reported, admit)
    }

    /// Arrow field paths relative to the root, in schema order: an empty path selects its whole
    /// subtree, no paths produce a null column, and struct positions and list child position zero
    /// follow the schema's finite Arrow field tree. Unselected values are validated and passed
    /// over.
    pub fn selected(
        schema: &Schema,
        column: usize,
        paths: &[Vec<usize>],
    ) -> Result<Self, DecodeError> {
        let field = select(
            &schema.column(column)?.1,
            &paths.iter().map(Vec::as_slice).collect::<Vec<_>>(),
        )?;
        Self::compile(schema, column, field)
    }

    /// Compiles one selected root under the statement's budget. The caller retains the charge
    /// for the selected field while it uses the program.
    pub fn selected_charged(
        schema: &Schema,
        column: usize,
        paths: &[Vec<usize>],
        charge: &mut Charge,
    ) -> Result<Self, DecodeError> {
        let root = schema.column(column)?;
        let width =
            root.1.size().checked_mul(3).ok_or(DecodeError::Memory(MemoryError::Overflow))?;
        let path_bytes = paths
            .len()
            .checked_mul(2 * size_of::<&[usize]>())
            .ok_or(DecodeError::Memory(MemoryError::Overflow))?;
        let mut fields = charge.split(0);
        admission::reserve(
            &mut fields,
            width.checked_add(path_bytes).ok_or(DecodeError::Memory(MemoryError::Overflow))?,
        )?;
        let field = select(&root.1, &paths.iter().map(Vec::as_slice).collect::<Vec<_>>())?;
        if field == root.1 {
            return schema.charged_program(column, charge);
        }
        let mut allocation = charge.split(0);
        Self::reserve_build(schema, root.0, &field, &mut allocation)?;
        let retained = field
            .size()
            .checked_add(2 * size_of::<usize>())
            .ok_or(DecodeError::Memory(MemoryError::Overflow))?;
        fields.resize(retained).map_err(DecodeError::Memory)?;
        let program = Self::build(schema, root, field, &BTreeSet::new())
            .map_err(CompileError::decode)?
            .own_build(allocation);
        charge.absorb(fields);
        Ok(program)
    }

    /// The root with an already selected field of its schema field.
    pub(crate) fn compile(
        schema: &Schema,
        column: usize,
        field: FieldRef,
    ) -> Result<Self, DecodeError> {
        let root = schema.column(column)?;
        if field == root.1 {
            Self::try_new(schema, column)
        } else {
            Self::build(schema, root, field, &BTreeSet::new()).map_err(CompileError::decode)
        }
    }

    /// Compiles the selected root to decode `field`, reporting the values of the `reported`
    /// types inside it; [`Schema`] keeps the whole root's program and [`Program::try_new`] shares it.
    pub(crate) fn build(
        schema: &Schema,
        column: &(u32, FieldRef),
        field: FieldRef,
        reported: &BTreeSet<u32>,
    ) -> Result<Self, CompileError> {
        Self::build_position(schema, column, field, reported, RootPosition::Column)
    }

    pub(crate) fn build_member(
        schema: &Schema,
        column: &(u32, FieldRef),
    ) -> Result<Self, CompileError> {
        Self::build_position(
            schema,
            column,
            Arc::clone(&column.1),
            &BTreeSet::new(),
            RootPosition::Member,
        )
    }

    /// Admits the width of the walk compiler and every occurrence of a selected field.
    pub(crate) fn reserve_build(
        schema: &Schema,
        id: u32,
        field: &FieldRef,
        charge: &mut Charge,
    ) -> Result<(), DecodeError> {
        let walks = scanner_workspace(schema, field, 0)
            .ok_or(DecodeError::Memory(MemoryError::Overflow))?;
        let positions =
            whole_workspace(schema, id, field).ok_or(DecodeError::Memory(MemoryError::Overflow))?;
        let bytes =
            walks.checked_add(positions).ok_or(DecodeError::Memory(MemoryError::Overflow))?;
        charge.grow(bytes).map_err(DecodeError::Memory)
    }

    /// About the bytes this program holds: itself, its field and its op, walk and column tables.
    /// A holder of the program charges them for as long as it keeps it.
    pub fn retained_bytes(&self) -> usize {
        size_of::<Self>() + self.layout.field.size() + self.layout.bytes
    }

    /// Passes over one value of the root type, validated as an unselected value is.
    pub fn pass(&self, input: &mut &[u8], admit: &mut Charge) -> Result<(), DecodeError> {
        self.pass_value::<false>(input, admit)
    }

    /// Validates one value of the root type without building its column.
    pub fn pass_checked(&self, input: &mut &[u8], admit: &mut Charge) -> Result<(), DecodeError> {
        self.pass_value::<true>(input, admit)
    }

    pub(crate) fn root(&self) -> u32 {
        self.layout.root
    }

    /// The encoded size of every value of the root type, when it has one.
    pub(crate) fn width(&self) -> Option<usize> {
        match self.layout.pass {
            Skip::Bytes { size, exact: _ } => Some(size),
            Skip::Walk(_) => None,
        }
    }

    pub(crate) fn positions<'a>(&'a self, variant: &'a Variant) -> &'a [u16; INDEX_VALUES] {
        variant.positions(&self.layout)
    }

    pub(crate) fn op(&self, index: u32) -> &Op {
        entry(&self.layout.ops, index)
    }

    pub(crate) fn node(&self, index: u32) -> &Node {
        entry(&self.layout.nodes, index)
    }

    pub(crate) fn depths(&self) -> Vec<usize> {
        vec![0; self.layout.recursive]
    }

    pub(crate) fn pass_opaque(
        &self,
        skip: Skip,
        input: &mut &[u8],
        depths: &mut [usize],
    ) -> Result<(), DecodeError> {
        Run {
            program: &self.layout,
            admit: &mut Charge::default(),
            capacity: 0,
            bytes: 0,
            columns: &mut [],
            depths,
            scratch: &mut [],
            frames: &mut [],
            checked: false,
            labels: None,
            found: None,
        }
        .skip(skip, input, crate::decode::NESTED_TYPES)
    }

    /// Passes over `count` values of the root, each validated as an unselected value is, and
    /// lends each value's position, its bytes and the values of the types this program reports
    /// to `each`: each as its type and its range in those bytes, in encoding order, a value before
    /// the values inside it. A callback break returns its value with the input just past that record.
    /// `admit` holds the count, walk and report allocations.
    pub fn scan<
        'input,
        Stop,
        Each: FnMut(u32, &'input [u8], &[(u32, Range<usize>)]) -> ControlFlow<Stop>,
    >(
        &self,
        input: &mut &'input [u8],
        count: u32,
        admit: &mut Charge,
        mut each: Each,
    ) -> Result<ControlFlow<Stop>, DecodeError> {
        self.scan_values(input, count, admit, Reports::Ranges(Vec::new()), |at, value, reports| {
            let Reports::Ranges(ranges) = reports else { unreachable!("range scan") };
            each(at, value, ranges)
        })
    }

    /// Validates each value and reports the encoding of each selected member.
    pub fn scan_members<
        'input,
        Stop,
        Each: FnMut(u32, &'input [u8], &[ScannedMember]) -> ControlFlow<Stop>,
    >(
        &self,
        input: &mut &'input [u8],
        count: u32,
        admit: &mut Charge,
        mut each: Each,
    ) -> Result<ControlFlow<Stop>, DecodeError> {
        self.scan_values(input, count, admit, Reports::Members(Vec::new()), |at, value, reports| {
            let Reports::Members(members) = reports else { unreachable!("member scan") };
            each(at, value, members)
        })
    }

    /// The decoded root field, after selection.
    pub fn field(&self) -> &FieldRef {
        &self.layout.field
    }

    /// A batch of `rows` values whose encodings together take `bytes`. The batch's workspace and
    /// the bytes its byte and string columns copy from those encodings are admitted at once;
    /// rows past `rows` and lists' items are admitted as they are reached, and bytes past
    /// `bytes` once the columns containing them have been written.
    /// The program itself is not charged.
    pub fn decoder<'program, 'input>(
        &'program self,
        rows: usize,
        bytes: usize,
        admit: &mut Charge,
    ) -> Result<Decoder<'program, 'input>, DecodeError> {
        let layout = &self.layout;
        let copied = if matches!(layout.copies, ByteColumns::None) { 0 } else { bytes };
        let workspace = [
            admission::multiply(layout.nodes.len(), size_of::<Option<Values>>())?,
            admission::multiply(layout.recursive, size_of::<usize>())?,
            admission::multiply(to_usize(layout.scratches), size_of::<Scratch<'_>>())?,
            admission::multiply(layout.frames, size_of::<Entered>())?,
            copied,
        ];
        let mut total: usize = 0;
        for part in workspace {
            total = total.checked_add(part).ok_or(DecodeError::Memory(MemoryError::Overflow))?;
        }
        // A copied byte column doubles as it grows: its old and new buffers coexist.
        admission::reserve(admit, admission::multiply(total, 3)?)?;
        Ok(Decoder {
            program: layout,
            capacity: rows,
            copied,
            rows: 0,
            columns: core::iter::repeat_with(|| None).take(self.layout.nodes.len()).collect(),
            depths: vec![0; self.layout.recursive],
            scratch: core::iter::repeat_with(Scratch::default)
                .take(to_usize(self.layout.scratches))
                .collect(),
            frames: vec![Entered::default(); self.layout.frames],
        })
    }

    /// The allocation follows the Arc layout. The field tree was already owned by the schema.
    pub(crate) fn own_build(mut self, mut allocation: Charge) -> Self {
        if allocation.budget().is_some() {
            let layout = Arc::get_mut(&mut self.layout).expect("a fresh program owns its layout");
            allocation.shrink(
                allocation
                    .bytes()
                    .checked_sub(layout.bytes)
                    .expect("the compiler bound covers its layout"),
            );
            layout.allocation = allocation;
        }
        self
    }

    fn scan_root(
        schema: &Schema,
        root: &(u32, FieldRef),
        reported: &BTreeSet<u32>,
        admit: &mut Charge,
    ) -> Result<Self, DecodeError> {
        let full = &root.1;
        let requested = scanner_workspace(schema, full, reported.len())
            .ok_or(DecodeError::Memory(MemoryError::Overflow))?;
        admission::reserve(admit, requested)?;
        let field = select(full, &[])?;
        Self::build(schema, root, field, reported).map_err(CompileError::decode)
    }

    fn build_position(
        schema: &Schema,
        column: &(u32, FieldRef),
        field: FieldRef,
        reported: &BTreeSet<u32>,
        position: RootPosition,
    ) -> Result<Self, CompileError> {
        let mut compiler = Compiler::new(schema, reported);
        let (id, full) = column;
        let root = compiler.position(&Position {
            id: *id,
            full,
            output: Some(&field),
            node: None,
            rows: Some(1),
            outer: position == RootPosition::Column,
            compact: Form::Plain,
        });
        let pass = compiler.skip(*id, Form::Plain);
        if let Some(error) = compiler.refused.take() {
            return Err(error);
        }
        let recursive = compiler.recursive_of.len();
        Ok(compiler.finish(field, root, pass, schema.program_fields().cloned(), false, recursive))
    }

    fn pass_value<const CHECKED: bool>(
        &self,
        input: &mut &[u8],
        admit: &mut Charge,
    ) -> Result<(), DecodeError> {
        admission::vector::<usize>(admit, self.layout.recursive)?;
        Run {
            program: &self.layout,
            admit,
            capacity: 0,
            bytes: 0,
            columns: &mut [],
            depths: &mut vec![0; self.layout.recursive],
            scratch: &mut [],
            frames: &mut [],
            checked: CHECKED,
            labels: None,
            found: None,
        }
        .skip(self.layout.pass, input, crate::decode::NESTED_TYPES)
        .map_err(|error| self.layout.refusal(None, 0, error))
    }

    fn scan_values<'input, Stop, F: FnMut(u32, &'input [u8], &Reports) -> ControlFlow<Stop>>(
        &self,
        input: &mut &'input [u8],
        count: u32,
        admit: &mut Charge,
        mut reports: Reports,
        mut each: F,
    ) -> Result<ControlFlow<Stop>, DecodeError> {
        // reason: zero-sized values consume no input, so their count bounds the work.
        admission::reserve(admit, to_usize(count))?;
        admission::vector::<usize>(admit, self.layout.recursive)?;
        let mut depths = vec![0; self.layout.recursive];
        let checked = matches!(&reports, Reports::Members(_));
        for position in 0..count {
            let start = *input;
            reports.clear();
            Run {
                program: &self.layout,
                admit,
                capacity: 0,
                bytes: 0,
                columns: &mut [],
                depths: &mut depths,
                scratch: &mut [],
                frames: &mut [],
                checked,
                labels: None,
                found: Some(Found { reports: &mut reports, length: start.len() }),
            }
            .skip(self.layout.pass, input, crate::decode::NESTED_TYPES)
            .map_err(|error| self.layout.refusal(None, to_usize(position), error))?;
            let (value, _) = start
                .split_at_checked(start.len() - input.len())
                .expect("a walk consumes a prefix of its input");
            if let ControlFlow::Break(stop) = each(position, value, &reports) {
                return Ok(ControlFlow::Break(stop));
            }
        }
        Ok(ControlFlow::Continue(()))
    }
}

/// A type's compiler maps, base walks and frame, including a compact form and table growth.
const SCANNER_TYPE_BYTES: usize = 4 * 1024;

/// A variant type covers its index table. Each arm holds a field vector and a branch.
const SCANNER_ARM_BYTES: usize =
    3 * (size_of::<Vec<u32>>() + size_of::<Branch>() + size_of::<Walk>());

/// A declared field can inline two walks, with frame, skip and short-input tables growing beside them.
const SCANNER_FIELD_BYTES: usize =
    6 * (size_of::<Frame>() + size_of::<Walk>() + size_of::<Skip>() + size_of::<u32>());

/// Bounds the scanner's transient storage from the already decoded registry, without allocating
/// another graph. Each declared compact can report a type at most once along its target chain.
fn scanner_workspace(schema: &Schema, field: &FieldRef, reported: usize) -> Option<usize> {
    let types = &schema.registry().types;
    let reports = types.len().min(reported).checked_mul(3 * size_of::<Walk>())?;
    let maps = (types.len() + 1).checked_mul(SCANNER_TYPE_BYTES)?;
    let mut bytes = maps.checked_add(field.name().len())?;
    for ty in types {
        let fields = match &ty.ty.type_def {
            TypeDef::Composite(composite) => composite.fields.len(),
            TypeDef::Tuple(tuple) => tuple.fields.len(),
            TypeDef::Variant(declared) => {
                let arms = declared.variants.len().checked_mul(SCANNER_ARM_BYTES)?;
                bytes = bytes.checked_add(arms)?;
                for arm in &declared.variants {
                    let fields = arm.fields.len().checked_mul(SCANNER_FIELD_BYTES)?;
                    bytes = bytes.checked_add(fields)?;
                }
                0
            }
            TypeDef::Compact(_) => {
                bytes = bytes.checked_add(reports)?;
                0
            }
            TypeDef::Array(_)
            | TypeDef::BitSequence(_)
            | TypeDef::Primitive(_)
            | TypeDef::Sequence(_) => 0,
        };
        bytes = bytes.checked_add(fields.checked_mul(SCANNER_FIELD_BYTES)?)?;
    }
    Some(bytes)
}

const ARM_WORDS: usize = 8;
const ARM_WORKSPACE: usize = 3 * size_of::<String>() + size_of::<[usize; ARM_WORDS]>();
/// One selected occurrence can compile ops and derive a fixed item's column paths. An opaque
/// outer occurrence also copies names and slot tables; the same portable type may occur twice.
fn whole_workspace(schema: &Schema, id: u32, field: &FieldRef) -> Option<usize> {
    let mut opaque: usize = 0;
    for portable in &schema.registry().types {
        if let TypeDef::Variant(declaration) = &portable.ty.type_def {
            opaque = opaque.checked_add(SCANNER_TYPE_BYTES)?;
            for arm in &declaration.variants {
                opaque = opaque.checked_add(arm.name.len())?.checked_add(ARM_WORKSPACE)?;
            }
        }
    }
    selected_workspace(schema, id, field, opaque, Depth::ROOT)
}

fn selected_workspace(
    schema: &Schema,
    id: u32,
    field: &FieldRef,
    opaque: usize,
    depth: Depth,
) -> Option<usize> {
    let below = depth.descend()?;
    let id = resolved(schema, id);
    let mut bytes = SCANNER_TYPE_BYTES + crate::scale::MAX_RECURSION * (2 * size_of::<usize>());
    if schema.recursive(id) {
        return Some(bytes);
    }
    match schema.mapping(id) {
        Mapping::Outer { pallets: _, positions: _, event: _ } => {
            bytes = bytes.checked_add(opaque)?;
        }
        Mapping::Compact { target, unit: _ } => {
            return selected_workspace(schema, *target, field, opaque, below);
        }
        Mapping::Struct(declared) => {
            if let DataType::Struct(children) = field.data_type() {
                for child in children {
                    if let Some((_, child_id)) =
                        declared.iter().find(|(name, _)| name == child.name())
                    {
                        bytes = bytes.checked_add(selected_workspace(
                            schema, *child_id, child, opaque, below,
                        )?)?;
                    }
                }
            }
        }
        Mapping::Variant { variants, positions: _, option } => {
            if option.is_some()
                && !matches!(
                    field.data_type(),
                    DataType::Struct(children)
                        if children.find("tag").is_some() && children.find("variants").is_some()
                )
            {
                if let Some((_, _, fields)) = variants.iter().find(|(_, name, _)| name == "Some")
                    && let Some((_, inner)) = fields.first()
                {
                    bytes = bytes
                        .checked_add(selected_workspace(schema, *inner, field, opaque, below)?)?;
                }
            } else if let DataType::Struct(children) = field.data_type()
                && let Some((_, variants_field)) = children.find("variants")
                && let DataType::Struct(arms) = variants_field.data_type()
            {
                for arm_field in arms {
                    if let Some((_, _, members)) =
                        variants.iter().find(|(_, name, _)| name == arm_field.name())
                        && let DataType::Struct(fields) = arm_field.data_type()
                    {
                        for child in fields {
                            if let Some((_, child_id)) =
                                members.iter().find(|(name, _)| name == child.name())
                            {
                                bytes = bytes.checked_add(selected_workspace(
                                    schema, *child_id, child, opaque, below,
                                )?)?;
                            }
                        }
                    }
                }
            }
        }
        Mapping::List { element, length: _ } => {
            if let DataType::List(child) | DataType::FixedSizeList(child, _) = field.data_type() {
                bytes = bytes
                    .checked_add(selected_workspace(schema, *element, child, opaque, below)?)?;
            }
        }
        Mapping::Primitive(_)
        | Mapping::Unit
        | Mapping::Bits(_)
        | Mapping::Bytes { element: _, length: _ }
        | Mapping::Newtype(_) => {}
    }
    Some(bytes)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RootPosition {
    Column,
    Member,
}

struct Position<'field> {
    id: u32,
    full: &'field FieldRef,
    output: Option<&'field FieldRef>,
    /// The parent's node; `None` at a tree's root.
    node: Option<u32>,
    rows: Option<usize>,
    outer: bool,
    compact: Form,
}

/// Whether a type is walked as a compact over its target or as it is.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Form {
    Plain,
    Compact,
}

struct Compiler<'schema, Source> {
    schema: Source,
    /// The types whose values a scan reports.
    reported: &'schema BTreeSet<u32>,
    ops: Vec<Op>,
    walks: Vec<Walk>,
    nodes: Vec<Node>,
    /// Each type's walk, by compact.
    walk_of: BTreeMap<(u32, Form), Skip>,
    /// The types whose layout is compiling, with the slot of one met again inside it.
    compiling: BTreeMap<u32, Option<Skip>>,
    /// How many of the layouts compiling are of types outside recursive groups.
    acyclic: usize,
    /// Of each walk compiled, by type and compact, the most walks of types outside recursive
    /// groups one path of it nests, its own included: a compact counts the types it reports.
    heights: BTreeMap<(u32, Form), usize>,
    /// A layout the program cannot walk.
    refused: Option<CompileError>,
    scratches: u32,
    recursive_of: BTreeMap<u32, u32>,
}

/// The members of a Struct field.
fn members(field: &FieldRef) -> &arrow::datatypes::Fields {
    let DataType::Struct(fields) = field.data_type() else {
        // reason: the schema maps structs, tuples, variant payloads and enums to Struct.
        unreachable!("accepted Struct mapping")
    };
    fields
}

/// The type `id` stands for through newtypes.
fn resolved(schema: &Schema, mut id: u32) -> u32 {
    // Bound: follow one newtype per pass, stopping at a recursive type or a non-newtype.
    while let (false, Mapping::Newtype(target)) = (schema.recursive(id), schema.mapping(id)) {
        id = *target;
    }
    id
}

/// The member and the type of the opaque value `member` writes, where it writes one.
fn opaque_member(ops: &[Op], member: u32) -> Option<(u32, u32)> {
    if let Op::Outer(outer) = entry(ops, member) { Some((member, outer.ty)) } else { None }
}

/// The selected field of `name` among a selected Struct's members, in declaration order.
fn chosen<'field>(output: Option<&'field FieldRef>, name: &str) -> Option<&'field FieldRef> {
    output.and_then(|output| members(output).iter().find(|field| field.name() == name))
}

/// The position among `parent`'s children of its last child, where that child has the type of
/// `field`.
fn sibling_like(nodes: &[Node], parent: u32, field: &FieldRef) -> Option<u32> {
    let siblings = &entry(nodes, parent).children;
    let last = entry(nodes, *siblings.last()?);
    if last.field.data_type() == field.data_type() { Some(to_id(siblings.len() - 1)) } else { None }
}

impl<'schema, Source> Compiler<'schema, Source> {
    fn new(schema: Source, reported: &'schema BTreeSet<u32>) -> Self {
        Self {
            schema,
            reported,
            ops: Vec::new(),
            walks: Vec::new(),
            nodes: Vec::new(),
            walk_of: BTreeMap::new(),
            compiling: BTreeMap::new(),
            acyclic: 0,
            heights: BTreeMap::new(),
            refused: None,
            scratches: 0,
            recursive_of: BTreeMap::new(),
        }
    }

    fn finish(
        self,
        field: FieldRef,
        root: u32,
        pass: Skip,
        projection: Option<Arc<Charge>>,
        declared: bool,
        recursive: usize,
    ) -> Program {
        let frames = continuations(&self.walks, &self.ops);
        let growth = admission::coefficient(field.data_type(), Depth::ROOT);
        let copies = byte_columns(&self.nodes);
        let scratches = self.scratches;
        let bytes = size_of::<Layout>()
            + 2 * size_of::<usize>()
            + self.ops.capacity() * size_of::<Op>()
            + self.walks.capacity() * size_of::<Walk>()
            + self.nodes.capacity() * size_of::<Node>()
            + self.ops.iter().map(Op::owned_bytes).sum::<usize>()
            + self.walks.iter().map(Walk::owned_bytes).sum::<usize>()
            + self
                .nodes
                .iter()
                .map(|node| node.children.capacity() * size_of::<u32>())
                .sum::<usize>();
        let program = Layout {
            field,
            declared,
            ops: self.ops,
            walks: self.walks,
            bytes,
            frames,
            nodes: self.nodes,
            root,
            growth,
            scratches,
            recursive,
            copies,
            pass,
            allocation: Charge::default(),
            projection,
        };
        Program { layout: Arc::new(program) }
    }

    /// A new op's own scratch lists: no op runs inside itself, so each holds them alone.
    fn scratch(&mut self) -> u32 {
        self.scratches += 1;
        self.scratches - 1
    }

    fn push(&mut self, op: Op) -> u32 {
        self.ops.push(op);
        to_id(self.ops.len() - 1)
    }

    fn node(&mut self, parent: Option<u32>, field: &FieldRef, rows: Option<usize>) -> u32 {
        let nodes = &mut self.nodes;
        let like = parent.and_then(|parent| sibling_like(nodes, parent, field));
        nodes.push(Node {
            field: Arc::clone(field),
            children: Vec::new(),
            rows,
            like,
            walks: 0..0,
        });
        let node = to_id(nodes.len() - 1);
        if let Some(parent) = parent {
            entry_mut(nodes, parent).children.push(node);
        }
        node
    }

    fn recursive(&mut self, id: u32) -> u32 {
        let next = to_id(self.recursive_of.len());
        *self.recursive_of.entry(id).or_insert(next)
    }
}

impl Compiler<'_, &Schema> {
    fn position(&mut self, at: &Position<'_>) -> u32 {
        let Some(output) = at.output else {
            let skip = self.skip(at.id, at.compact);
            return self.push(Op::Skip(skip));
        };
        let node = self.node(at.node, output, at.rows);
        if output.data_type() == &DataType::Null && at.full.data_type() != &DataType::Null {
            let skip = self.skip(at.id, at.compact);
            return self.push(Op::Null { node, skip, ty: None });
        }
        self.op(at, node)
    }

    /// The op of a selected position whose node exists; transparent mappings recur on it.
    fn op(&mut self, at: &Position<'_>, node: u32) -> u32 {
        let schema = self.schema;
        let id = at.id;
        if schema.recursive(id) {
            return self.opaque(at, node, Box::default(), Box::new([u16::MAX; INDEX_VALUES]));
        }
        self.body(at, node)
    }

    /// An opaque value's op: its bytes are passed over and kept, with the selected members.
    fn opaque(
        &mut self,
        at: &Position<'_>,
        node: u32,
        pallets: Box<[(String, Option<Names>)]>,
        positions: Box<[u16; INDEX_VALUES]>,
    ) -> u32 {
        let skip = self.skip(at.id, Form::Plain);
        let mut slots = [None; OUTER_MEMBERS];
        // reason: `position` compiles an op only for a selected field.
        for field in members(at.output.expect("a compiled position is selected")).iter() {
            let slot = ["pallet", "name", "encoded", "metadata_identity"]
                .iter()
                .position(|member| member == field.name())
                // reason: the schema maps an opaque value to these members.
                .expect("an opaque value has these members");
            *slots.get_mut(slot).expect("a member has one of four slots") =
                Some(self.node(Some(node), field, at.rows));
        }
        let mut texts = BTreeMap::new();
        let mut keys = Vec::new();
        let mut firsts = Vec::with_capacity(pallets.len());
        for (_, wrapped) in pallets.iter() {
            firsts.push(to_id(keys.len()));
            for name in wrapped.iter().flat_map(|wrapped| wrapped.names.iter()) {
                let next = to_id(texts.len());
                keys.push(*texts.entry(name.as_str()).or_insert(next));
            }
        }
        let variants = to_id(texts.len());
        let scratch = self.scratch();
        self.push(Op::Outer(Box::new(Outer {
            node,
            ty: at.id,
            skip,
            positions,
            pallets,
            firsts: firsts.into_boxed_slice(),
            keys: keys.into_boxed_slice(),
            variants,
            members: slots,
            identity: self.schema.identity(),
            marks: None,
            scratch,
        })))
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one match over every mapping, each arm compiling its op in place"
    )]
    fn body(&mut self, at: &Position<'_>, node: u32) -> u32 {
        let schema = self.schema;
        let id = at.id;
        let output = at.output.expect("a compiled position is selected");
        match schema.mapping(id) {
            Mapping::Primitive(primitive) => {
                let leaf = if at.compact == Form::Compact {
                    Leaf::Compact(width(primitive))
                } else if *primitive == TypeDefPrimitive::U256 && schema.wide_limbs(id).is_some() {
                    Leaf::Wide { codec: true }
                } else {
                    Leaf::primitive(primitive)
                };
                self.push(Op::Leaf { node, leaf, ty: Some(id) })
            }
            Mapping::Compact { target, unit } => {
                let inner = Position {
                    id: *target,
                    full: at.full,
                    output: at.output,
                    node: at.node,
                    rows: at.rows,
                    outer: at.outer,
                    compact: Form::Compact,
                };
                let root = self.op(&inner, node);
                if *unit {
                    let (Op::Struct { ty, .. } | Op::Unit { ty, .. }) =
                        entry_mut(&mut self.ops, root)
                    else {
                        unreachable!("a compact unit is a unit or a record")
                    };
                    *ty = Some(id);
                }
                root
            }
            Mapping::Newtype(target) => {
                let inner = Position {
                    id: *target,
                    full: at.full,
                    output: at.output,
                    node: at.node,
                    rows: at.rows,
                    outer: at.outer,
                    compact: at.compact,
                };
                self.op(&inner, node)
            }
            Mapping::Bytes { element: _, length } => {
                self.push(Op::Leaf { node, leaf: Leaf::Bytes(*length), ty: Some(id) })
            }
            Mapping::Unit => self.push(Op::Unit { node, ty: Some(id) }),
            Mapping::Struct(declared) => {
                let full = members(at.full);
                let mut ops = Vec::new();
                // reason: the schema maps each struct field to one Arrow member.
                for ((name, ty), field) in declared.iter().zip(full.iter()) {
                    let op = self.position(&Position {
                        id: *ty,
                        full: field,
                        output: chosen(Some(output), name),
                        node: Some(node),
                        rows: at.rows,
                        outer: false,
                        compact: at.compact,
                    });
                    ops.push(op);
                }
                let members = self.folded(ops);
                self.push(Op::Struct { node, ty: Some(id), members })
            }
            Mapping::List { element: item_id, length } => {
                #[expect(
                    clippy::wildcard_enum_match_arm,
                    reason = "this match consumes an upstream enum"
                )]
                let (full, rows) = match at.full.data_type() {
                    DataType::List(item) => (item, None),
                    DataType::FixedSizeList(item, width) => {
                        // A multiplicity beyond `usize` is reached by no batch: it is not preallocated.
                        let multiplied =
                            if let (Some(rows), Ok(width)) = (at.rows, usize::try_from(*width)) {
                                rows.checked_mul(width)
                            } else {
                                None
                            };
                        (item, multiplied)
                    }
                    // reason: the schema maps sequences and non-byte arrays to lists.
                    _ => unreachable!("accepted list mapping"),
                };
                let (DataType::List(out_item) | DataType::FixedSizeList(out_item, _)) =
                    output.data_type()
                else {
                    // reason: a selected list keeps its one child.
                    unreachable!("selected list")
                };
                let item = self.position(&Position {
                    id: *item_id,
                    full,
                    output: Some(out_item),
                    node: Some(node),
                    rows,
                    outer: false,
                    compact: Form::Plain,
                });
                let scratch = self.scratch();
                let cut = self.cut(*item_id, item, scratch);
                let fixed = crate::decode::fixed::fixed(
                    &self.ops,
                    &self.nodes,
                    item,
                    first_child(entry(&self.nodes, node)),
                );
                self.push(Op::List(Sequence {
                    node,
                    ty: Some(id),
                    item,
                    length: *length,
                    cut,
                    growth: admission::coefficient(out_item.data_type(), Depth::ROOT),
                    scratch,
                    fixed,
                }))
            }
            Mapping::Outer { pallets, positions, event: _ } => {
                let mut named = Vec::with_capacity(pallets.len());
                for (_, pallet, wrapped) in pallets.iter() {
                    named.push((pallet.clone(), wrapped.map(|ty| pallet_names(schema, ty))));
                }
                self.opaque(at, node, named.into_boxed_slice(), positions.clone())
            }
            Mapping::Bits(format) => {
                let DataType::List(item) = output.data_type() else {
                    unreachable!("bit sequence list")
                };
                let _ = self.node(Some(node), item, None);
                self.push(Op::Bits { node, ty: Some(id), format: *format })
            }
            Mapping::Variant { variants: declared, option: _, positions: _ }
                if declared.is_empty() =>
            {
                let skip = self.skip(id, at.compact);
                self.push(Op::Null { node, skip, ty: Some(id) })
            }
            Mapping::Variant { option: Some(some_id), variants: _, positions: _ } if at.outer => {
                let inner = Position {
                    id: *some_id,
                    full: at.full,
                    output: at.output,
                    node: at.node,
                    rows: at.rows,
                    outer: false,
                    compact: at.compact,
                };
                let some = self.op(&inner, node);
                let scratch = self.scratch();
                self.push(Op::Option { some, scratch })
            }
            Mapping::Variant { variants: declared, positions, option: _ } => {
                let [tag_field, variants_field] = &**members(at.full) else {
                    // reason: the schema maps a variant to a struct of its tag and its payloads.
                    unreachable!("variant tag and payloads")
                };
                let tag = chosen(Some(output), tag_field.name())
                    .map(|field| self.node(Some(node), field, at.rows));
                let out_variants = chosen(Some(output), variants_field.name());
                let variants = out_variants.map(|field| self.node(Some(node), field, at.rows));
                let mut arms = Vec::new();
                // reason: the schema maps each declared variant to one payload member.
                for ((_, name, fields), payload) in
                    declared.iter().zip(members(variants_field).iter())
                {
                    let out_payload = chosen(out_variants, name);
                    let payload_node = out_payload.map(|field| self.node(variants, field, at.rows));
                    let ops = self.arm_ops(at, fields, payload, payload_node, out_payload);
                    arms.push(Arm { payload: payload_node, fields: self.folded(ops) });
                }
                let scratch = self.scratch();
                let flat = arms.iter().all(|arm| arm.fields.iter().all(|&field| self.flat(field)));
                self.push(Op::Variant(Box::new(Variant {
                    node,
                    dispatch: Dispatch::Registry {
                        ty: id,
                        positions: positions.clone(),
                        arms: arms.into_boxed_slice(),
                    },
                    scratch,
                    tag: tag.map(Tag::Index),
                    variants,
                    flat,
                })))
            }
        }
    }

    /// The ops of a variant arm's fields, below its payload node where one is selected.
    fn arm_ops(
        &mut self,
        at: &Position<'_>,
        fields: &[(String, u32)],
        payload: &FieldRef,
        payload_node: Option<u32>,
        out_payload: Option<&FieldRef>,
    ) -> Vec<u32> {
        if out_payload.is_some_and(|field| field.data_type() == &DataType::Boolean) {
            return Vec::new();
        }
        #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
        let full_fields = match payload.data_type() {
            DataType::Struct(members) => members.iter().collect::<Vec<_>>(),
            DataType::Boolean => Vec::new(),
            // reason: the schema maps a variant's payload to its fields' struct, or to
            // a boolean for a variant without fields.
            _ => unreachable!("variant payload"),
        };
        let mut ops = Vec::new();
        // reason: the schema maps each variant field to one member of its payload struct.
        for ((field_name, ty), full) in fields.iter().zip(full_fields) {
            let op = match payload_node {
                Some(payload_node) => self.position(&Position {
                    id: *ty,
                    full,
                    output: chosen(out_payload, field_name),
                    node: Some(payload_node),
                    rows: at.rows,
                    outer: false,
                    compact: Form::Plain,
                }),
                None => {
                    let skip = self.skip(*ty, Form::Plain);
                    self.push(Op::Skip(skip))
                }
            };
            ops.push(op);
        }
        ops
    }

    /// How a list's items of `id` are cut. Where the item is a struct with exactly one field of
    /// an opaque type its op writes, the cut walks the item field by field and marks where that
    /// field ends, and the field's op takes its bytes from the marks.
    fn cut(&mut self, id: u32, item: u32, scratch: u32) -> Skip {
        let cut = self.skip(id, Form::Plain);
        let schema = self.schema;
        let Mapping::Struct(declared) = schema.mapping(resolved(schema, id)) else { return cut };
        let Op::Struct { members, node: _, ty: _ } = entry(&self.ops, item) else { return cut };
        let mut opaque = members.iter().filter_map(|&member| opaque_member(&self.ops, member));
        let (Some((member, ty)), None) = (opaque.next(), opaque.next()) else { return cut };
        let mut fields = declared.iter().map(|(_, field)| *field);
        let mut found = fields.clone().filter(|&field| resolved(schema, field) == ty);
        let (Some(_), None) = (found.next(), found.next()) else { return cut };
        let mut skips = Vec::with_capacity(declared.len());
        for field in &mut fields {
            let skip = self.compiled(field, Form::Plain);
            skips.push(if resolved(schema, field) == ty {
                self.walk(Walk::Mark { scratch, inner: skip })
            } else {
                skip
            });
        }
        let Op::Outer(outer) = entry_mut(&mut self.ops, member) else {
            unreachable!("opaque member op")
        };
        outer.marks = Some(scratch);
        self.walk(Walk::Fields(skips.into_boxed_slice()))
    }
}

impl<Source> Compiler<'_, Source> {
    /// Whether `op` writes at most one leaf or validity per input: a variant arm of such fields
    /// writes the inputs that chose it in place.
    fn flat(&self, op: u32) -> bool {
        match entry(&self.ops, op) {
            Op::Skip(_)
            | Op::Null { .. }
            | Op::Leaf { node: _, leaf: _, ty: _ }
            | Op::Unit { node: _, ty: _ } => true,
            Op::Struct { node: _, ty: _, members: _ }
            | Op::List(_)
            | Op::Bits { node: _, ty: _, format: _ }
            | Op::Option { some: _, scratch: _ }
            | Op::Variant(_)
            | Op::Encoded(_)
            | Op::Outer(_) => false,
        }
    }

    /// Adjacent fixed-size skips become one.
    fn folded(&mut self, ops: Vec<u32>) -> Box<[u32]> {
        let mut folded: Vec<u32> = Vec::new();
        let mut region = Region::default();
        let mut last = 0;
        for op in ops {
            if let Op::Skip(Skip::Bytes { size, exact }) = *entry(&self.ops, op) {
                if !region.extend(size, exact) {
                    self.close(&mut region, last, &mut folded);
                    let _ = region.extend(size, exact);
                }
                last = op;
                continue;
            }
            self.close(&mut region, last, &mut folded);
            folded.push(op);
        }
        self.close(&mut region, last, &mut folded);
        folded.into_boxed_slice()
    }

    /// Ends a region of skip ops: its one op as it is, or the skip of all of them.
    fn close(&mut self, region: &mut Region, last: u32, folded: &mut Vec<u32>) {
        match region.exacts.len() {
            0 => {}
            1 => folded.push(last),
            _ => {
                let joined = self.joined(region);
                folded.push(self.push(Op::Skip(joined)));
            }
        }
        *region = Region::default();
    }

    /// A fixed-size leaf whose short input is missing input.
    fn fixed(&mut self, size: usize) -> Skip {
        let Skip::Walk(exact) = self.walk(Walk::Leaf { size, codec: false }) else {
            unreachable!("walk slot")
        };
        Skip::Bytes { size, exact }
    }

    /// A fixed-size leaf whose short input fails as the codec does.
    fn fixed_codec(&mut self, size: usize) -> Skip {
        let Skip::Walk(exact) = self.walk(Walk::Leaf { size, codec: true }) else {
            unreachable!("walk slot")
        };
        Skip::Bytes { size, exact }
    }

    /// A region of adjacent fixed-size skips as one, whose short-input walk passes each in turn
    /// at one level however many there are.
    fn joined(&mut self, region: &Region) -> Skip {
        match region.exacts[..] {
            [exact] => Skip::Bytes { size: region.size, exact },
            _ => {
                let exacts = region.exacts.iter().map(|&exact| Skip::Walk(exact));
                let Skip::Walk(exact) = self.walk(Walk::Fields(exacts.collect())) else {
                    unreachable!("walk slot")
                };
                Skip::Bytes { size: region.size, exact }
            }
        }
    }

    fn walk(&mut self, walk: Walk) -> Skip {
        self.walks.push(walk);
        Skip::Walk(to_id(self.walks.len() - 1))
    }
}

impl Compiler<'_, &Schema> {
    /// How a value of `id` is passed over, compiled once per type.
    ///
    /// Layouts compile from an explicit stack of frames: a type's parts compile before the frame
    /// that assembles its walk, so the depth of a type graph costs heap, never the call stack.
    fn skip(&mut self, id: u32, compact: Form) -> Skip {
        if let Some(&skip) = self.walk_of.get(&(id, compact)) {
            return skip;
        }
        let mut frames = vec![Frame::Enter { id, compact }];
        // Bound: pop a frame until empty. Each type expands once per encoding.
        while let Some(frame) = frames.pop() {
            match frame {
                Frame::Enter { id: part, compact: compacted } => {
                    self.enter(&mut frames, part, compacted);
                }
                Frame::Exit { id: exited, shape } => self.exit(exited, shape),
            }
        }
        self.compiled(id, compact)
    }

    /// Assembles the walk of a layout whose parts have compiled.
    fn exit(&mut self, id: u32, shape: Shape) {
        let below = shape
            .parts()
            .filter_map(|part| self.heights.get(&part))
            .fold(0, |most, &height| most.max(height));
        let recursive = self.schema.recursive(id);
        let _ = self.heights.insert((id, Form::Plain), usize::from(!recursive) + below);
        let inner = self.assemble(shape);
        let inner = self.report(id, inner, None);
        self.acyclic -= usize::from(!recursive);
        let skip = match self.compiling.remove(&id) {
            Some(Some(slot)) => {
                let level = self.recursive(id);
                let Skip::Walk(index) = slot else { unreachable!("walk slot") };
                *entry_mut(&mut self.walks, index) = Walk::Nested { recursive: level, inner };
                slot
            }
            // Every type of a recursive group takes a level of its own depth, not
            // only the one its walk met again: a cycle through many of them nests
            // no further between two stack checks than one type does.
            Some(None) | None if recursive => {
                let level = self.recursive(id);
                self.walk(Walk::Nested { recursive: level, inner })
            }
            Some(None) | None => inner,
        };
        let _ = self.walk_of.insert((id, Form::Plain), skip);
    }

    /// Starts the walk of a value of `id`: compiled at once where it has no parts, or an exit
    /// frame above the frames of its parts.
    fn enter(&mut self, frames: &mut Vec<Frame>, id: u32, compact: Form) {
        let schema = self.schema;
        if self.walk_of.contains_key(&(id, compact)) {
            // A layout compiled once is reused wherever its type recurs, so the types its walk
            // passes through count here as well as where it first compiled.
            if let Some(&height) = self.heights.get(&(id, compact)) {
                self.nests(id, height);
            }
            return;
        }
        if compact == Form::Compact {
            let mut through = Vec::new();
            let width = compact_width(schema, id, &mut through);
            let (mut skip, encoding) = match width {
                Ok(Some(width)) => (self.walk(Walk::Compact(width)), Some(width)),
                Ok(None) => (self.fixed(0), None),
                Err(error) => {
                    let _ = self.refused.get_or_insert(error);
                    (self.fixed(0), None)
                }
            };
            // The types a compact is encoded through are each reported at the compact's range,
            // the outermost first.
            let reports = through.iter().filter(|&&ty| self.reported.contains(&ty)).count();
            let mut plain = encoding;
            for &ty in through.iter().rev() {
                if matches!(schema.mapping(ty), Mapping::Compact { target: _, unit: _ }) {
                    plain = None;
                }
                skip = self.report(ty, skip, plain);
            }
            let _ = self.heights.insert((id, compact), reports);
            self.nests(id, reports);
            let _ = self.walk_of.insert((id, compact), skip);
            return;
        }
        // A type met again while its own layout compiles is recursive: its walk is a slot filled
        // once the layout is known.
        match self.compiling.get(&id) {
            Some(Some(_)) => return,
            Some(None) => {
                let slot = self.walk(Walk::Fields(Box::new([])));
                let _ = self.compiling.insert(id, Some(slot));
                return;
            }
            None => {}
        }
        // Distinct types nested inside an opaque value have no Arrow field to bound their
        // depth: the runtime refuses a value nested deeper than its call depth. A recursive
        // group's types are bounded per value, by its depth, so a large group still compiles.
        let recursive = schema.recursive(id);
        if !recursive && self.acyclic >= crate::scale::MAX_RECURSION {
            let _ = self.refused.get_or_insert(CompileError::NestingTooDeep { ty: id });
            let skip = self.fixed(0);
            let _ = self.walk_of.insert((id, Form::Plain), skip);
            return;
        }
        let _ = self.compiling.insert(id, None);
        self.acyclic += usize::from(!recursive);
        let shape = self.shape(id);
        let at = frames.len();
        frames.extend(
            shape
                .parts()
                .rev()
                .map(|(part, compacted)| Frame::Enter { id: part, compact: compacted }),
        );
        #[expect(
            clippy::disallowed_methods,
            reason = "at is the length of the frames before the extend, which only grew them"
        )]
        frames.insert(at, Frame::Exit { id, shape });
    }

    /// Refuses a walk of `id` nesting `height` walks below the layouts compiling where, with
    /// them, it nests beyond the limit.
    fn nests(&mut self, id: u32, height: usize) {
        if self.acyclic + height > crate::scale::MAX_RECURSION {
            let _ = self.refused.get_or_insert(CompileError::NestingTooDeep { ty: id });
        }
    }

    /// `skip` as the walk of a value of `id`, which reports its range where a scan reports `id`.
    fn report(&mut self, id: u32, skip: Skip, compact: Option<Width>) -> Skip {
        if self.reported.contains(&id) {
            self.walk(Walk::Report { ty: id, inner: skip, compact })
        } else {
            skip
        }
    }

    /// The walk of a part whose frames have run: its own, or the slot of a layout compiling.
    fn compiled(&self, id: u32, compact: Form) -> Skip {
        match self.walk_of.get(&(id, compact)) {
            Some(&skip) => skip,
            // reason: a part not yet compiled is a layout compiling, which met it again.
            None => *self
                .compiling
                .get(&id)
                .and_then(Option::as_ref)
                .expect("a layout compiling holds a slot"),
        }
    }
}

impl<Source> Compiler<'_, Source> {
    fn primitive(&mut self, primitive: &TypeDefPrimitive) -> Skip {
        match primitive {
            TypeDefPrimitive::Bool => self.walk(Walk::Bool),
            TypeDefPrimitive::Char => self.walk(Walk::Char),
            TypeDefPrimitive::Str => self.walk(Walk::Prefixed { text: true }),
            TypeDefPrimitive::U8 | TypeDefPrimitive::I8 => self.fixed_codec(1),
            TypeDefPrimitive::U16 | TypeDefPrimitive::I16 => self.fixed_codec(2),
            TypeDefPrimitive::U32 | TypeDefPrimitive::I32 => self.fixed_codec(4),
            TypeDefPrimitive::U64 | TypeDefPrimitive::I64 => self.fixed_codec(8),
            TypeDefPrimitive::U128 | TypeDefPrimitive::I128 => self.fixed_codec(16),
            TypeDefPrimitive::U256 | TypeDefPrimitive::I256 => self.fixed(32),
        }
    }
}

impl Compiler<'_, &Schema> {
    /// The layout of `id` in terms of the types it is built from.
    #[expect(
        clippy::too_many_lines,
        reason = "one match over every mapping, each arm naming the shape of its type"
    )]
    fn shape(&mut self, id: u32) -> Shape {
        let schema = self.schema;
        match schema.mapping(id) {
            Mapping::Primitive(TypeDefPrimitive::U256) => match schema.wide_limbs(id) {
                Some(array) => Shape::Part { id: array, compact: Form::Plain },
                None => Shape::Walk(self.fixed(WIDE_BYTES)),
            },
            Mapping::Primitive(primitive) => Shape::Walk(self.primitive(primitive)),
            // Bytes whose element a scan reports are walked byte by byte, each reported.
            Mapping::Bytes { element, length: None } if self.reported.contains(element) => {
                Shape::Sequence(*element)
            }
            Mapping::Bytes { element, length: Some(length) } if self.reported.contains(element) => {
                Shape::Array { item: *element, length: *length }
            }
            Mapping::Bytes { element: _, length: None } => {
                Shape::Walk(self.walk(Walk::Prefixed { text: false }))
            }
            Mapping::Bytes { element: _, length: Some(length) } => {
                Shape::Walk(self.fixed(to_usize(*length)))
            }
            Mapping::Unit => Shape::Walk(self.fixed(0)),
            // The codec writes nothing for a compact over unit; its target's fields are walked as
            // declared, each passing over nothing, so a scan reports the values they hold.
            Mapping::Compact { target, unit: true } => {
                let mut current = *target;
                // Bound: strip one compact at a time along the validated path to unit.
                while let Mapping::Compact { target: inner, unit: true } = schema.mapping(current) {
                    current = *inner;
                }
                // Schema marks a compact unit only over unit through single fields.
                if let Mapping::Newtype(inner) = schema.mapping(current) {
                    Shape::Part { id: *inner, compact: Form::Plain }
                } else if let Mapping::Struct(members) = schema.mapping(current) {
                    Shape::Fields(members.iter().map(|(_, ty)| *ty).collect())
                } else {
                    Shape::Walk(self.fixed(0))
                }
            }
            Mapping::Compact { target, unit: _ } => {
                Shape::Part { id: *target, compact: Form::Compact }
            }
            Mapping::Newtype(target) => Shape::Part { id: *target, compact: Form::Plain },
            Mapping::Struct(members) => Shape::Fields(members.iter().map(|(_, ty)| *ty).collect()),
            Mapping::List { element: item, length: None } => Shape::Sequence(*item),
            Mapping::List { element: item, length: Some(length) } => {
                Shape::Array { item: *item, length: *length }
            }
            Mapping::Variant { variants, positions, option: _ } => Shape::Variant {
                positions: positions.clone(),
                variants: variants
                    .iter()
                    .map(|(_, _, fields)| fields.iter().map(|(_, ty)| *ty).collect())
                    .collect(),
            },
            Mapping::Bits(format) => Shape::Walk(self.walk(Walk::Bits(*format))),
            Mapping::Outer { pallets, positions, event: _ } => {
                // reason: the schema maps an outer enum from a type of its registry.
                let declared = &schema
                    .registry()
                    .resolve(id)
                    .expect("an outer enum type is registered")
                    .type_def;
                match declared {
                    TypeDef::Variant(declared) => Shape::Variant {
                        positions: positions.clone(),
                        variants: pallets
                            .iter()
                            .map(|(index, _, _)| declared_fields(declared, *index))
                            .collect(),
                    },
                    // A declared outer type that is not an enum is walked as it is declared.
                    TypeDef::Composite(composite) => {
                        Shape::Fields(composite.fields.iter().map(|field| field.ty.id).collect())
                    }
                    TypeDef::Tuple(tuple) => {
                        Shape::Fields(tuple.fields.iter().map(|field| field.id).collect())
                    }
                    TypeDef::Sequence(sequence) => Shape::Sequence(sequence.type_param.id),
                    TypeDef::Array(array) => {
                        Shape::Array { item: array.type_param.id, length: array.len }
                    }
                    TypeDef::Compact(compact) => {
                        Shape::Part { id: compact.type_param.id, compact: Form::Compact }
                    }
                    TypeDef::Primitive(primitive) => Shape::Walk(self.primitive(primitive)),
                    TypeDef::BitSequence(_) => {
                        self.refused = Some(CompileError::UnsupportedBitSequence { ty: id });
                        Shape::Walk(self.fixed(0))
                    }
                }
            }
        }
    }

    /// The walk of a layout whose parts are compiled.
    fn assemble(&mut self, shape: Shape) -> Skip {
        match shape {
            Shape::Walk(skip) => skip,
            Shape::Part { id, compact } => self.compiled(id, compact),
            Shape::Fields(types) => self.fields(&types),
            Shape::Sequence(item) => self.repeat(self.compiled(item, Form::Plain), None),
            Shape::Array { item, length } => {
                self.repeat(self.compiled(item, Form::Plain), Some(length))
            }
            Shape::Variant { positions, variants } => {
                let mut arms = Vec::with_capacity(variants.len());
                for fields in &variants {
                    let skip = self.fields(fields);
                    arms.push(self.branch(skip));
                }
                self.walk(Walk::Variant { positions, arms: arms.into_boxed_slice() })
            }
        }
    }
}

impl<Source> Compiler<'_, Source> {
    fn repeat(&mut self, skip: Skip, length: Option<u32>) -> Skip {
        if let (Skip::Bytes { size, exact }, Some(length)) = (skip, length)
            && let Some(total) = size.checked_mul(to_usize(length))
        {
            let Skip::Walk(repeated) = self.walk(Walk::Repeat { size, exact, length }) else {
                unreachable!("walk slot")
            };
            return Skip::Bytes { size: total, exact: repeated };
        }
        let item = self.branch(skip);
        self.walk(Walk::Sequence { item, length })
    }

    fn branch(&self, skip: Skip) -> Branch {
        match skip {
            Skip::Bytes { size, exact } => Branch::Bytes { size, exact },
            Skip::Walk(walk)
                if matches!(entry(&self.walks, walk), Walk::Variant { positions: _, arms: _ }) =>
            {
                Branch::Variant(walk)
            }
            Skip::Walk(walk)
                if matches!(
                    entry(&self.walks, walk),
                    Walk::Report { inner: Skip::Bytes { size: _, exact: _ }, ty: _, compact: _ }
                ) =>
            {
                Branch::Report(walk)
            }
            Skip::Walk(walk) => Branch::Walk(walk),
        }
    }
}

impl Compiler<'_, &Schema> {
    fn fields(&mut self, types: &[u32]) -> Skip {
        let mut skips = Vec::new();
        let mut region = Region::default();
        for ty in types {
            self.add_field(self.compiled(*ty, Form::Plain), &mut region, &mut skips);
        }
        self.end_fields(region, skips)
    }
}

impl<Source> Compiler<'_, Source> {
    fn add_field(&mut self, skip: Skip, region: &mut Region, skips: &mut Vec<Skip>) {
        let parts = match skip {
            Skip::Walk(walk) => match entry(&self.walks, walk) {
                Walk::Fields(parts)
                    if (1..=2).contains(&parts.len())
                        && parts.iter().all(|part| match *part {
                            Skip::Bytes { size: _, exact: _ } => true,
                            Skip::Walk(child) => !matches!(
                                entry(&self.walks, child),
                                Walk::Fields(_) | Walk::Mark { scratch: _, inner: _ }
                            ),
                        }) =>
                {
                    [parts.first().copied(), parts.get(1).copied()]
                }
                Walk::Fields(_)
                | Walk::Leaf { size: _, codec: _ }
                | Walk::Repeat { size: _, exact: _, length: _ }
                | Walk::Bool
                | Walk::Char
                | Walk::Prefixed { text: _ }
                | Walk::Compact(_)
                | Walk::Sequence { item: _, length: _ }
                | Walk::Variant { positions: _, arms: _ }
                | Walk::Bits(_)
                | Walk::Nested { recursive: _, inner: _ }
                | Walk::Report { ty: _, inner: _, compact: _ }
                | Walk::Mark { scratch: _, inner: _ } => [Some(skip), None],
            },
            Skip::Bytes { size: _, exact: _ } => [Some(skip), None],
        };
        for part in parts.into_iter().flatten() {
            self.gather(part, region, skips);
        }
    }

    fn end_fields(&mut self, region: Region, mut skips: Vec<Skip>) -> Skip {
        if !region.exacts.is_empty() {
            skips.push(self.joined(&region));
        }
        match &skips[..] {
            [] => self.fixed(0),
            [skip] => *skip,
            _ => self.walk(Walk::Fields(skips.into_boxed_slice())),
        }
    }

    /// Adds a part of a field list to the region being gathered, or ends the region before it.
    fn gather(&mut self, skip: Skip, region: &mut Region, skips: &mut Vec<Skip>) {
        match skip {
            Skip::Bytes { size: 0, exact: _ } => {}
            Skip::Bytes { size, exact } => {
                if !region.extend(size, exact) {
                    skips.push(self.joined(region));
                    *region = Region::default();
                    let _ = region.extend(size, exact);
                }
            }
            Skip::Walk(_) => {
                if !region.exacts.is_empty() {
                    skips.push(self.joined(region));
                    *region = Region::default();
                }
                skips.push(skip);
            }
        }
    }
}

/// Outer continuations required by the deepest variable list cut. Walks are placed after
/// their parts; recursive placeholders become native nested walks, which need no continuation.
fn continuations(walks: &[Walk], ops: &[Op]) -> usize {
    if !ops.iter().any(|op| cut_walk(op).is_some()) {
        return 0;
    }
    let mut depths: Vec<usize> = Vec::with_capacity(walks.len());
    for current in walks {
        let next = match current {
            Walk::Fields(fields) => fields
                .iter()
                .enumerate()
                .map(|(index, &part)| {
                    cut_depth(&depths, part) + usize::from(index + 1 < fields.len())
                })
                .fold(0, usize::max),
            Walk::Sequence { item, length }
                if !matches!(item, Branch::Bytes { size: _, exact: _ }) =>
            {
                cut_depth(&depths, item.skip())
                    + match length {
                        None => 1,
                        Some(length) => usize::from(*length > 1),
                    }
            }
            Walk::Variant { arms, positions: _ } => arms
                .iter()
                .map(|arm| match *arm {
                    Branch::Bytes { size: _, exact: _ } => 0,
                    Branch::Walk(walk) | Branch::Variant(walk) | Branch::Report(walk) => {
                        *entry(&depths, walk)
                    }
                })
                .fold(0, usize::max),
            Walk::Report { inner, ty: _, compact: _ } => cut_depth(&depths, *inner),
            Walk::Mark { inner, scratch: _ } => 1 + cut_depth(&depths, *inner),
            Walk::Leaf { size: _, codec: _ }
            | Walk::Repeat { size: _, exact: _, length: _ }
            | Walk::Bool
            | Walk::Char
            | Walk::Prefixed { text: _ }
            | Walk::Compact(_)
            | Walk::Sequence { item: _, length: _ }
            | Walk::Bits(_)
            | Walk::Nested { recursive: _, inner: _ } => 0,
        };
        depths.push(next);
    }
    ops.iter()
        .filter_map(cut_walk)
        .fold(0, |most, walk| most.max(entry(&depths, walk).saturating_sub(1)))
}

/// The continuations the layout `skip` needs, from those of the walks compiled before it.
fn cut_depth(depths: &[usize], skip: Skip) -> usize {
    match skip {
        Skip::Bytes { size: _, exact: _ } => 0,
        Skip::Walk(walk) => *entry(depths, walk),
    }
}

/// The positions and names of the variants of the pallet enum `ty` an outer enum wraps.
fn pallet_names(schema: &Schema, ty: u32) -> Names {
    let Mapping::Variant { variants, positions, option: _ } = schema.mapping(ty) else {
        // reason: an outer enum maps with the pallet enums it wraps, and a wrapped type is a
        // variant type other than an outer enum.
        unreachable!("wrapped pallet enum")
    };
    Names {
        positions: positions.clone(),
        names: variants.iter().map(|(_, name, _)| name.clone()).collect(),
    }
}

/// The walk that cuts the items of a list, where `op` is a list of items of varying layout.
fn cut_walk(op: &Op) -> Option<u32> {
    if let Op::List(list) = op
        && let Skip::Walk(walk) = list.cut
    {
        Some(walk)
    } else {
        None
    }
}

/// Adjacent fixed-size regions gathered to be passed as one.
#[derive(Default)]
struct Region {
    size: usize,
    /// Each region's short-input walk, in order.
    exacts: Vec<u32>,
}

impl Region {
    /// Adds a region; `false` where the total size would exceed `usize`, which no input reaches,
    /// so the regions stay apart.
    fn extend(&mut self, size: usize, exact: u32) -> bool {
        let Some(total) = self.size.checked_add(size) else { return false };
        self.size = total;
        self.exacts.push(exact);
        true
    }
}

/// A layout in terms of the types it is built from, whose walks compile first.
enum Shape {
    /// A layout with no parts.
    Walk(Skip),
    /// A compact's target or a newtype's inner type, walked as it is.
    Part {
        id: u32,
        compact: Form,
    },
    Fields(Vec<u32>),
    Sequence(u32),
    Array {
        item: u32,
        length: u32,
    },
    Variant {
        positions: Box<[u16; INDEX_VALUES]>,
        variants: Vec<Vec<u32>>,
    },
}

impl Shape {
    /// The types the layout is built from, with whether each is compact, in walk order.
    fn parts(&self) -> impl DoubleEndedIterator<Item = (u32, Form)> {
        let (single, fields): (Option<(u32, Form)>, &[Vec<u32>]) = match self {
            Self::Walk(_) => (None, &[]),
            Self::Part { id, compact } => (Some((*id, *compact)), &[]),
            Self::Fields(types) => (None, core::slice::from_ref(types)),
            Self::Sequence(item) | Self::Array { item, length: _ } => {
                (Some((*item, Form::Plain)), &[])
            }
            Self::Variant { positions: _, variants } => (None, variants),
        };
        single.into_iter().chain(fields.iter().flatten().map(|&ty| (ty, Form::Plain)))
    }
}

/// One step of compiling layouts.
enum Frame {
    /// A type whose walk is wanted.
    Enter { id: u32, compact: Form },
    /// A layout whose parts have compiled.
    Exit { id: u32, shape: Shape },
}

fn width(primitive: &TypeDefPrimitive) -> Width {
    match primitive {
        TypeDefPrimitive::U8 => Width::U8,
        TypeDefPrimitive::U16 => Width::U16,
        TypeDefPrimitive::U32 => Width::U32,
        TypeDefPrimitive::U64 => Width::U64,
        TypeDefPrimitive::U128 => Width::U128,
        // reason: the schema accepts a compact only over an unsigned integer or unit.
        TypeDefPrimitive::Bool
        | TypeDefPrimitive::Char
        | TypeDefPrimitive::Str
        | TypeDefPrimitive::U256
        | TypeDefPrimitive::I8
        | TypeDefPrimitive::I16
        | TypeDefPrimitive::I32
        | TypeDefPrimitive::I64
        | TypeDefPrimitive::I128
        | TypeDefPrimitive::I256 => unreachable!("accepted compact integer"),
    }
}

/// The types of the fields of the variant `declared` holds at `index`.
fn declared_fields(declared: &TypeDefVariant<PortableForm>, index: u8) -> Vec<u32> {
    let variant = declared.variants.iter().find(|variant| variant.index == index);
    let variant = variant.expect("an outer variant is declared");
    variant.fields.iter().map(|field| field.ty.id).collect()
}

/// Failures determined entirely by the schema, cached with its compiled program.
#[derive(Debug, Clone, Copy)]
pub(crate) enum CompileError {
    InvalidCompact { ty: u32 },
    NestingTooDeep { ty: u32 },
    UnsupportedBitSequence { ty: u32 },
}

impl CompileError {
    pub(crate) fn decode(self) -> DecodeError {
        match self {
            Self::InvalidCompact { ty } => DecodeError::InvalidCompact { ty },
            Self::NestingTooDeep { ty } => DecodeError::NestingTooDeep { ty },
            Self::UnsupportedBitSequence { ty } => DecodeError::UnsupportedBitSequence { ty },
        }
    }
}

/// The integer a compact value of `id` is encoded as, through single fields; `None` for unit.
/// Schema validates the targets of the compacts it maps; an outer type that is itself a compact
/// is walked from its declaration alone, so a target that is no unsigned integer is refused.
/// `through` receives the types passed, `id` first.
fn compact_width(
    schema: &Schema,
    mut id: u32,
    through: &mut Vec<u32>,
) -> Result<Option<Width>, CompileError> {
    // Bound: each pass unwraps one type until an integer, unit or invalid target.
    loop {
        // A recursive type's single fields lead back to it, never to an integer.
        if schema.recursive(id) {
            return Err(CompileError::InvalidCompact { ty: id });
        }
        through.push(id);
        match schema.mapping(id) {
            Mapping::Primitive(
                primitive @ (TypeDefPrimitive::U8
                | TypeDefPrimitive::U16
                | TypeDefPrimitive::U32
                | TypeDefPrimitive::U64
                | TypeDefPrimitive::U128),
            ) => return Ok(Some(width(primitive))),
            Mapping::Newtype(target) | Mapping::Compact { target, unit: false } => id = *target,
            Mapping::Struct(members) if members.len() == 1 => {
                id = members.first().expect("a one-field struct has its field").1;
            }
            Mapping::Compact { unit: true, target: _ } | Mapping::Unit => return Ok(None),
            Mapping::Primitive(_)
            | Mapping::Struct(_)
            | Mapping::Bytes { element: _, length: _ }
            | Mapping::List { element: _, length: _ }
            | Mapping::Variant { variants: _, option: _, positions: _ }
            | Mapping::Bits(_)
            | Mapping::Outer { event: _, pallets: _, positions: _ } => {
                return Err(CompileError::InvalidCompact { ty: id });
            }
        }
    }
}

/// Several long names can share one small view payload block.
const NAME_BLOCK_BYTES: u32 = 256;
/// The pinned Arrow view's inline byte width.
const INLINE_NAME_BYTES: usize = 12;

/// A name column of a batch: each row's position among the batch's distinct names, which are
/// written once each.
struct NameColumn {
    rows: Vec<u32>,
    nulls: NullBufferBuilder,
    distinct: StringViewBuilder,
    space: usize,
    /// Each of the program's names' position in `distinct`, `u32::MAX` until the batch writes it;
    /// empty until the batch writes its second distinct name, as one name needs no table.
    seen: Vec<u32>,
    /// The last name written and its position.
    last: Option<(usize, u32)>,
}

/// One node's column of a batch, created when first written.
enum Values {
    Boolean(BooleanBuilder),
    UInt8(UInt8Builder),
    UInt16(UInt16Builder),
    UInt32(UInt32Builder),
    UInt64(UInt64Builder),
    Int8(Int8Builder),
    Int16(Int16Builder),
    Int32(Int32Builder),
    Int64(Int64Builder),
    Decimal(Decimal256Builder),
    Fixed(FixedSizeBinaryBuilder),
    Binary(BinaryBuilder),
    Utf8(StringBuilder),
    Views(Box<Views>),
    /// Boxed: a name column holds two builders, and only name columns pay for that size, through
    /// the view builders a `Utf8View` column's header is charged for.
    Names(Box<NameColumn>),
    Struct(NullBufferBuilder),
    List {
        offsets: Vec<i32>,
        nulls: NullBufferBuilder,
    },
    FixedList(NullBufferBuilder),
}

impl Values {
    fn new(data: &DataType, rows: usize, bytes: usize) -> Self {
        #[expect(
            clippy::wildcard_enum_match_arm,
            reason = "Schema maps SCALE to the Arrow types listed"
        )]
        match data {
            DataType::Boolean => Self::Boolean(BooleanBuilder::with_capacity(rows)),
            DataType::UInt8 => Self::UInt8(UInt8Builder::with_capacity(rows)),
            DataType::UInt16 => Self::UInt16(UInt16Builder::with_capacity(rows)),
            DataType::UInt32 => Self::UInt32(UInt32Builder::with_capacity(rows)),
            DataType::UInt64 => Self::UInt64(UInt64Builder::with_capacity(rows)),
            DataType::Int8 => Self::Int8(Int8Builder::with_capacity(rows)),
            DataType::Int16 => Self::Int16(Int16Builder::with_capacity(rows)),
            DataType::Int32 => Self::Int32(Int32Builder::with_capacity(rows)),
            DataType::Int64 => Self::Int64(Int64Builder::with_capacity(rows)),
            DataType::Decimal256(_, _) => {
                Self::Decimal(Decimal256Builder::with_capacity(rows).with_data_type(data.clone()))
            }
            DataType::FixedSizeBinary(width) => {
                Self::Fixed(FixedSizeBinaryBuilder::with_capacity(rows, *width))
            }
            DataType::Binary => Self::Binary(BinaryBuilder::with_capacity(rows, bytes)),
            DataType::Utf8 => Self::Utf8(StringBuilder::with_capacity(rows, bytes)),
            DataType::Utf8View => Self::Names(Box::new(NameColumn {
                rows: Vec::with_capacity(rows),
                nulls: NullBufferBuilder::new(rows),
                distinct: StringViewBuilder::with_capacity(0)
                    .with_fixed_block_size(NAME_BLOCK_BYTES),
                space: 0,
                seen: Vec::new(),
                last: None,
            })),
            DataType::Struct(_) => Self::Struct(NullBufferBuilder::new(rows)),
            DataType::List(_) => {
                let mut offsets = Vec::with_capacity(rows + 1);
                offsets.push(0);
                Self::List { offsets, nulls: NullBufferBuilder::new(rows) }
            }
            DataType::FixedSizeList(_, _) => Self::FixedList(NullBufferBuilder::new(rows)),
            // reason: a Null node is never written; the rest are Schema's accepted types.
            _ => unreachable!("accepted written Arrow type"),
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Boolean(values) => values.len(),
            Self::UInt8(values) => values.len(),
            Self::UInt16(values) => values.len(),
            Self::UInt32(values) => values.len(),
            Self::UInt64(values) => values.len(),
            Self::Int8(values) => values.len(),
            Self::Int16(values) => values.len(),
            Self::Int32(values) => values.len(),
            Self::Int64(values) => values.len(),
            Self::Decimal(values) => values.len(),
            Self::Fixed(values) => values.len(),
            Self::Binary(values) => values.len(),
            Self::Utf8(values) => values.len(),
            Self::Views(values) => values.written(),
            Self::Names(names) => names.rows.len(),
            Self::Struct(nulls) | Self::List { offsets: _, nulls } | Self::FixedList(nulls) => {
                nulls.len()
            }
        }
    }

    /// The validity of a struct or list column.
    fn nulls(&mut self) -> &mut NullBufferBuilder {
        match self {
            Self::Struct(nulls) | Self::List { offsets: _, nulls } | Self::FixedList(nulls) => {
                nulls
            }
            // reason: only struct and list columns are written as valid without a value.
            Self::Boolean(_)
            | Self::UInt8(_)
            | Self::UInt16(_)
            | Self::UInt32(_)
            | Self::UInt64(_)
            | Self::Int8(_)
            | Self::Int16(_)
            | Self::Int32(_)
            | Self::Int64(_)
            | Self::Decimal(_)
            | Self::Fixed(_)
            | Self::Binary(_)
            | Self::Utf8(_)
            | Self::Views(_)
            | Self::Names(_) => unreachable!("struct or list column"),
        }
    }

    /// Extends the column with nulls up to `rows`, in one fill.
    fn pad(&mut self, rows: usize) {
        let count = rows.saturating_sub(self.len());
        if count == 0 {
            return;
        }
        match self {
            Self::Boolean(values) => values.append_nulls(count),
            Self::UInt8(values) => values.append_nulls(count),
            Self::UInt16(values) => values.append_nulls(count),
            Self::UInt32(values) => values.append_nulls(count),
            Self::UInt64(values) => values.append_nulls(count),
            Self::Int8(values) => values.append_nulls(count),
            Self::Int16(values) => values.append_nulls(count),
            Self::Int32(values) => values.append_nulls(count),
            Self::Int64(values) => values.append_nulls(count),
            Self::Decimal(values) => values.append_nulls(count),
            Self::Fixed(values) => values.append_nulls(count),
            Self::Binary(values) => values.append_nulls(count),
            Self::Utf8(values) => values.append_nulls(count),
            Self::Views(values) => values.pad(count),
            Self::Names(names) => names.pad(count),
            Self::Struct(nulls) | Self::FixedList(nulls) => nulls.append_n_nulls(count),
            Self::List { offsets, nulls } => {
                // reason: a List column starts with its zero offset.
                let last = *offsets.last().expect("a list column starts with its zero offset");
                offsets.resize(offsets.len() + count, last);
                nulls.append_n_nulls(count);
            }
        }
    }
}

/// Whether the items of every list lie whole within its input, `size` bytes each: `counts` holds
/// one count for each input.
fn fits_whole(inputs: &[&[u8]], counts: &[usize], size: usize) -> bool {
    // reason: `counts` holds one count for each input, so `zip` visits every list.
    inputs.iter().zip(counts).all(|(input, &count)| {
        count == 0 || count.checked_mul(size).is_some_and(|bytes| bytes <= input.len())
    })
}

/// The input left from the item at `index` of the items of `size` bytes each that start at `start`.
fn item_at(start: &[u8], index: usize, size: usize) -> &[u8] {
    start.get(index * size..).expect("a counted group lies within its input")
}

/// The position of the pallet the first byte of `value` selects, with its names, where the
/// metadata declares one.
fn pallet_of<'outer>(
    outer: &'outer Outer,
    value: &[u8],
) -> Option<(usize, &'outer (String, Option<Names>))> {
    let index = usize::from(*value.first()?);
    let position = usize::from(*outer.positions.get(index).expect("a position per byte"));
    Some((position, outer.pallets.get(position)?))
}

/// The arm chosen by the input at `start`.
fn arm_of(choices: &[usize], start: usize) -> usize {
    *choices.get(start).expect("a start names an input")
}

/// The rows of its columns an op writes for the inputs it decodes together: consecutive from the
/// first, or one listed per input in ascending order, the rows between left null.
#[derive(Clone, Copy)]
enum At<'rows> {
    From(usize),
    Each(&'rows [usize]),
}

impl At<'_> {
    fn row(self, index: usize) -> usize {
        match self {
            Self::From(first) => first + index,
            Self::Each(rows) => *rows.get(index).expect("a row is listed for each input"),
        }
    }

    /// Pads a column for a listed row. Consecutive rows are padded when the column opens.
    fn pad<P: Padded>(self, index: usize, column: &mut P) {
        if let Self::Each(_) = self {
            let gap = self.row(index).saturating_sub(column.written());
            if gap != 0 {
                column.pad(gap);
            }
        }
    }

    /// The rows of the inputs at `range`.
    fn part(self, range: Range<usize>) -> Self {
        match self {
            Self::From(first) => Self::From(first + range.start),
            Self::Each(rows) => {
                Self::Each(rows.get(range).expect("the part lies within the inputs"))
            }
        }
    }
}

/// An unfinished batch of one program's values. A failed append consumes it before arrays
/// can escape. Pass the same charge to each operation and retain it with the returned arrays.
pub struct Decoder<'program, 'input> {
    program: &'program Layout,
    capacity: usize,
    /// The input bytes admitted for copying into byte and string columns.
    copied: usize,
    rows: usize,
    columns: Vec<Option<Values>>,
    depths: Vec<usize>,
    /// Each splitting or expanding op's lists, reused by every append.
    scratch: Vec<Scratch<'input>>,
    /// Outer continuations of a list's cut, room for the deepest cut.
    frames: Vec<Entered>,
}

/// The lists an op splits or expands its inputs with.
#[derive(Default)]
struct Scratch<'input> {
    /// Each input's arm or item count.
    choices: Vec<usize>,
    /// The inputs in arm order.
    order: Vec<usize>,
    /// Where each arm's inputs end in `order`.
    ends: Vec<usize>,
    /// The rows of a split or expanded group.
    rows: Vec<usize>,
    cursors: Vec<&'input [u8]>,
    /// The input left after each item's opaque member, where the list's cut marks it.
    marks: Vec<usize>,
}

const _: () = assert!(
    size_of::<Scratch<'_>>() == size_of::<[Vec<usize>; 6]>(),
    "each decoder scratch holds six vector headers",
);

/// Empties `list` and admits room for `count` elements before it grows.
fn room<T>(admit: &mut Charge, list: &mut Vec<T>, count: usize) -> Result<(), DecodeError> {
    list.clear();
    if list.capacity() < count {
        admission::vector::<T>(admit, count)?;
        list.reserve_exact(count);
    }
    Ok(())
}

/// The items of `encoded`, `size` bytes each.
#[expect(
    clippy::disallowed_methods,
    reason = "chunks_exact panics on a zero size, and size is NonZero"
)]
fn whole_items(encoded: &[u8], size: usize) -> core::slice::ChunksExact<'_, u8> {
    let size = core::num::NonZero::new(size).expect("a fixed item has bytes");
    encoded.chunks_exact(size.get())
}

/// The bytes of the column at `offset` in one fixed-width item.
fn field_bytes(item: &[u8], offset: usize, size: usize) -> &[u8] {
    item.get(offset..offset + size).expect("a compiled column lies within its item")
}

fn integers<T: ArrowPrimitiveType, const WIDTH: usize, F: FnMut([u8; WIDTH]) -> T::Native>(
    values: &mut PrimitiveBuilder<T>,
    grouped: &Grouped<'_>,
    column: &crate::decode::fixed::Column,
    mut decode: F,
) {
    groups(values, grouped, |builder, encoded, count| {
        let start = builder.len();
        builder.append_value_n(T::Native::default(), count);
        let output = builder
            .values_slice_mut()
            .get_mut(start..)
            .expect("the column holds the values appended");
        if grouped.size == WIDTH {
            // reason: the group holds one item for each value appended.
            for (value, bytes) in output.iter_mut().zip(encoded.as_chunks::<WIDTH>().0) {
                *value = decode(*bytes);
            }
        } else {
            // reason: the group holds one item for each value appended.
            for (value, bytes) in output.iter_mut().zip(whole_items(encoded, grouped.size)) {
                // reason: the compiled column fits in the complete fixed-width item.
                let bytes =
                    <[u8; WIDTH]>::try_from(field_bytes(bytes, column.offset(), column.byte_len()))
                        .expect("a fixed scalar has its width");
                *value = decode(bytes);
            }
        }
    });
}

/// Appends the 128-bit field of each grouped item to a decimal column, read as unsigned for
/// `Leaf::U128` and as signed otherwise.
fn decimals(
    values: &mut Decimal256Builder,
    grouped: &Grouped<'_>,
    column: &crate::decode::fixed::Column,
    leaf: Leaf,
) {
    groups(values, grouped, |builder, encoded, _| {
        for bytes in whole_items(encoded, grouped.size) {
            // reason: the compiled 128-bit column fits in the complete item.
            let bytes = <[u8; size_of::<u128>()]>::try_from(field_bytes(
                bytes,
                column.offset(),
                column.byte_len(),
            ))
            .expect("a fixed decimal has its width");
            builder.append_value(if matches!(leaf, Leaf::U128) {
                i256::from_parts(u128::from_le_bytes(bytes), 0)
            } else {
                i256::from_i128(i128::from_le_bytes(bytes))
            });
        }
    });
}

/// Appends the field of each grouped item to a fixed-width byte column.
fn fields(
    values: &mut FixedSizeBinaryBuilder,
    grouped: &Grouped<'_>,
    column: &crate::decode::fixed::Column,
) {
    groups(values, grouped, |builder, encoded, _| {
        for bytes in whole_items(encoded, grouped.size) {
            builder
                .append_value(field_bytes(bytes, column.offset(), column.byte_len()))
                .expect("a fixed column is as wide as its field");
        }
    });
}

const WIDE_BYTES: usize = 32;

fn wide_values(
    values: &mut FixedSizeBinaryBuilder,
    grouped: &Grouped<'_>,
    column: &crate::decode::fixed::Column,
) {
    groups(values, grouped, |builder, encoded, _| {
        for bytes in whole_items(encoded, grouped.size) {
            let bytes = field_bytes(bytes, column.offset(), column.byte_len());
            let mut value =
                <[u8; WIDE_BYTES]>::try_from(bytes).expect("a wide integer has 32 bytes");
            value.reverse();
            builder.append_value(value).expect("a wide column is 32 bytes wide");
        }
    });
}

/// Appends an empty value for each grouped item to a byte column.
fn empties(values: &mut BinaryBuilder, grouped: &Grouped<'_>) {
    groups(values, grouped, |builder, _, items| {
        for _ in 0..items {
            builder.append_value([]);
        }
    });
}

fn short() -> DecodeError {
    // reason: the codec's refusal of an empty input is its short-input error.
    DecodeError::Decode(u8::decode(&mut &[][..]).expect_err("an empty input is refused"))
}

fn take<'input>(input: &mut &'input [u8], count: usize) -> Result<&'input [u8], DecodeError> {
    let (taken, rest) = input.split_at_checked(count).ok_or(DecodeError::UnexpectedEnd)?;
    *input = rest;
    Ok(taken)
}

fn array<const N: usize>(input: &mut &[u8]) -> Result<[u8; N], DecodeError> {
    let Some((taken, rest)) = input.split_first_chunk::<N>() else { return Err(short()) };
    *input = rest;
    Ok(*taken)
}

fn to_u64(length: usize) -> u64 {
    u64::try_from(length).expect("a length fits 64 bits")
}

/// An offset of an Arrow list, which `extent` keeps below `i32::MAX`.
fn to_offset(position: usize) -> i32 {
    i32::try_from(position).expect("a column extent is within Arrow's i32")
}

fn widen<Integer: Decode, T: ArrowPrimitiveType>(
    values: &mut PrimitiveBuilder<T>,
    input: &mut &[u8],
) -> Result<(), DecodeError>
where
    T::Native: From<Integer>,
{
    values.append_value(T::Native::from(Integer::decode(input)?));
    Ok(())
}

fn decimal<Integer: Decode + Into<u128>>(
    values: &mut Decimal256Builder,
    input: &mut &[u8],
) -> Result<(), DecodeError> {
    values.append_value(i256::from_parts(Integer::decode(input)?.into(), 0));
    Ok(())
}

/// A compact value at the width of the column it is written to.
fn narrow<T: TryFrom<u128>>(value: u128) -> T {
    let Ok(narrow) = T::try_from(value) else { unreachable!("a compact fits its column") };
    narrow
}

fn padding(
    encoded: &[u8],
    length: usize,
    format: Format,
    ty: Option<u32>,
) -> Result<(), DecodeError> {
    let width = match format.store {
        BitsStoreFormat::U8 => 1,
        BitsStoreFormat::U16 => 2,
        BitsStoreFormat::U32 => 4,
        BitsStoreFormat::U64 => 8,
    };
    // reason: scale-bits ignores unused bits; Arrow cannot preserve them.
    let used = length % (width * 8);
    if used != 0 {
        let used = u32::try_from(used).expect("a partial word has fewer than 64 bits");
        let word_bits = u32::try_from(width * 8).expect("a word has at most 64 bits");
        let mut word = [0_u8; size_of::<u64>()];
        let (slot, _) = word.split_at_mut_checked(width).expect("a store is at most a word");
        let last =
            encoded.get(encoded.len() - width..).expect("the encoding ends with a whole word");
        #[expect(
            clippy::disallowed_methods,
            reason = "slot was cut to width bytes, and last is the range of width bytes"
        )]
        slot.copy_from_slice(last);
        let word = u64::from_le_bytes(word);
        let padding = match format.order {
            BitsOrderFormat::Lsb0 => word.unbounded_shr(used),
            BitsOrderFormat::Msb0 => word & u64::MAX.unbounded_shr(64 - (word_bits - used)),
        };
        if padding != 0 {
            return Err(match ty {
                Some(ty) => DecodeError::InvalidPadding { ty },
                None => DecodeError::NonzeroPadding,
            });
        }
    }
    Ok(())
}

fn extent(ty: Option<u32>, current: usize, additional: u64) -> Result<(), DecodeError> {
    let length = to_u64(current) + additional;
    if length > u64::from(i32::MAX.unsigned_abs()) {
        return Err(match ty {
            Some(ty) => DecodeError::ColumnTooLong { ty, items: length },
            None => DecodeError::Extent { items: length },
        });
    }
    Ok(())
}

fn compact(width: Width, input: &mut &[u8]) -> Result<u128, DecodeError> {
    Ok(match width {
        Width::U8 => u128::from(Compact::<u8>::decode(input)?.0),
        Width::U16 => u128::from(Compact::<u16>::decode(input)?.0),
        Width::U32 => u128::from(Compact::<u32>::decode(input)?.0),
        Width::U64 => u128::from(Compact::<u64>::decode(input)?.0),
        Width::U128 => Compact::<u128>::decode(input)?.0,
    })
}

/// A compact read in place where its prefix and value are those of a canonical one-, two- or
/// four-byte encoding at `width`; any other is read by the codec, which refuses as it does.
fn small(width: Width, input: &mut &[u8]) -> Result<u128, DecodeError> {
    let bytes = *input;
    match bytes {
        [first, rest @ ..] if first & 3 == 0 => {
            *input = rest;
            return Ok(u128::from(first >> 2));
        }
        [first, second, rest @ ..] if first & 3 == 1 => {
            let value = u32::from(u16::from_le_bytes([*first, *second]) >> 2_u32);
            if value > MAX_COMPACT_SINGLE && fits(width, value) {
                *input = rest;
                return Ok(u128::from(value));
            }
        }
        [first, second, third, fourth, rest @ ..] if first & 3 == 2 => {
            let value = u32::from_le_bytes([*first, *second, *third, *fourth]) >> 2_u32;
            if value > MAX_COMPACT_DOUBLE && fits(width, value) {
                *input = rest;
                return Ok(u128::from(value));
            }
        }
        _ => {}
    }
    compact(width, input)
}

/// Whether a compact of `value` is within the integer of `width`.
fn fits(width: Width, value: u32) -> bool {
    match width {
        Width::U8 => u8::try_from(value).is_ok(),
        Width::U16 => u16::try_from(value).is_ok(),
        Width::U32 | Width::U64 | Width::U128 => true,
    }
}

/// A variant's SCALE index and its position in declaration order.
fn index(input: &mut &[u8], positions: &[u16; INDEX_VALUES]) -> Result<(u8, usize), DecodeError> {
    let (&index, rest) = input.split_first().ok_or(DecodeError::UnexpectedEnd)?;
    let position = *positions.get(usize::from(index)).expect("a position for every index byte");
    if position == u16::MAX {
        return Err(DecodeError::UnknownVariant { index });
    }
    *input = rest;
    Ok((index, usize::from(position)))
}

/// A sequence's declared item count, refused where `usize` does not count it.
fn item_count(count: u128) -> Result<usize, DecodeError> {
    let Ok(count) = usize::try_from(count) else { return Err(DecodeError::LengthOverflow) };
    Ok(count)
}

/// How many variable-width bytes a column builder has copied from inputs.
fn copied(value: &Values) -> usize {
    if let Values::Binary(column) = value {
        column.values_slice().len()
    } else if let Values::Utf8(column) = value {
        column.values_slice().len()
    } else {
        0
    }
}

/// A batch is shown by its program's field and the rows appended so far.
impl core::fmt::Debug for Decoder<'_, '_> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Decoder")
            .field("program", self.program)
            .field("rows", &self.rows)
            .finish_non_exhaustive()
    }
}

fn grow<T: Default>(
    list: &mut Vec<T>,
    count: usize,
    admit: &mut Charge,
) -> Result<(), MemoryError> {
    if count > list.len() {
        admit.reserve(list, count - list.len())?;
        list.resize_with(count, T::default);
    }
    Ok(())
}

impl<'program, 'input> Decoder<'program, 'input> {
    /// Appends a null row, leaving the batch intact if growth is refused.
    pub fn append_null(&mut self, admit: &mut Charge) -> Result<(), DecodeError> {
        self.grow_rows(1, admit)
    }

    /// Continues the batch with another declaration of the same selected column.
    pub fn bind(
        mut self,
        program: &'program Program,
        admit: &mut Charge,
    ) -> Result<Self, crate::schema::alignment::AlignmentError> {
        let next = &program.layout;
        if !Arc::ptr_eq(&self.program.field, &next.field) {
            return Err(crate::schema::alignment::AlignmentError::Incompatible);
        }
        grow(&mut self.scratch, to_usize(next.scratches), admit)?;
        grow(&mut self.frames, next.frames, admit)?;
        grow(&mut self.depths, next.recursive, admit)?;
        self.program = next;
        Ok(self)
    }

    /// Appends one canonical SCALE value from each input, in order, and leaves each input at the
    /// bytes after its value. The values decode together: each op runs once over all of them.
    /// A refused value consumes the batch: the error is that value's own refusal, the decoder and
    /// its rows are gone, and the inputs' positions are unspecified.
    pub fn extend(
        mut self,
        inputs: &mut [&'input [u8]],
        admit: &mut Charge,
    ) -> Result<Self, DecodeError> {
        let (root, at) = (self.program.root, At::From(self.rows));
        self.grow_rows(inputs.len(), admit)?;
        self.run(admit).op(root, inputs, at, Depth::ROOT)?;
        match self.program.copies {
            ByteColumns::None => {}
            ByteColumns::One(node) => {
                let value = self.columns.get(node).expect("a byte column has its builder slot");
                let bytes = value.as_ref().map(copied).unwrap_or(0);
                self.admit_copied(bytes, admit)?;
            }
            ByteColumns::Multiple => {
                let bytes = self.columns.iter().flatten().map(copied).sum();
                self.admit_copied(bytes, admit)?;
            }
        }
        Ok(self)
    }

    /// Appends a canonical SCALE value and returns its unconsumed input.
    pub fn append(
        self,
        input: &'input [u8],
        admit: &mut Charge,
    ) -> Result<(Self, &'input [u8]), DecodeError> {
        let mut inputs = [input];
        let decoder = self.extend(&mut inputs, admit)?;
        Ok((decoder, inputs[0]))
    }

    /// Appends a call delimited by its extrinsic, with its index bytes first. The extrinsic table
    /// admits the length of every extrinsic before this decoder can copy its call bytes.
    pub(crate) fn append_outer(
        mut self,
        value: &'input [u8],
        admit: &mut Charge,
    ) -> Result<Self, DecodeError> {
        let program = self.program;
        let at = self.rows;
        self.grow_rows(1, admit)?;
        match entry(&program.ops, program.root) {
            Op::Outer(outer) => {
                self.run(admit).outer(outer, &mut [value], At::From(at), |_, _, value| {
                    Ok(core::mem::take(value))
                })?;
            }
            Op::Encoded(encoded) => encoded
                .delimited(&mut self.run(admit), value, at)
                .map_err(|error| program.refusal(Some(encoded.node), at, error))?,
            Op::Null { .. } => {}
            // reason: the caller appends only a root whose type maps as an outer enum.
            Op::Skip(_)
            | Op::Leaf { node: _, leaf: _, ty: _ }
            | Op::Unit { node: _, ty: _ }
            | Op::Struct { node: _, ty: _, members: _ }
            | Op::List(_)
            | Op::Bits { node: _, ty: _, format: _ }
            | Op::Option { some: _, scratch: _ }
            | Op::Variant(_) => unreachable!("outer enum root"),
        }
        Ok(self)
    }

    /// The batch's arrays, each column extended with nulls to the batch's rows.
    pub fn finish(self, admit: &mut Charge) -> Result<Column<'program>, DecodeError> {
        let program = self.program;
        let mut columns = self.columns;
        let value = build(program, &mut columns, 0, self.rows, admit, Depth::ROOT)?;
        Ok(Column { program: core::marker::PhantomData, field: Arc::clone(&program.field), value })
    }

    /// Admits and counts `count` more rows. The first row past the batch's capacity
    /// charges every row so far, as the builders then outgrow their first allocation.
    fn grow_rows(&mut self, count: usize, admit: &mut Charge) -> Result<(), DecodeError> {
        let rows = self.rows + count;
        if rows > self.capacity {
            let grown = if self.rows > self.capacity { count } else { rows };
            admission::grow(admit, self.program.growth, grown)?;
        }
        self.rows = rows;
        Ok(())
    }

    /// Admits the columns' `bytes` beyond the copies already reserved for the batch.
    fn admit_copied(&mut self, bytes: usize, admit: &mut Charge) -> Result<(), DecodeError> {
        if bytes > self.copied {
            admission::reserve(admit, admission::multiply(bytes - self.copied, 3)?)?;
            self.copied = bytes;
        }
        Ok(())
    }

    fn run<'run>(&'run mut self, admit: &'run mut Charge) -> Run<'run, 'program, 'input> {
        // A single byte column can use the whole reservation when it first opens.
        let bytes =
            if matches!(self.program.copies, ByteColumns::One(_)) { self.copied } else { 0 };
        Run {
            program: self.program,
            admit,
            capacity: self.capacity,
            bytes,
            columns: &mut self.columns,
            depths: &mut self.depths,
            scratch: &mut self.scratch,
            frames: &mut self.frames,
            checked: false,
            labels: None,
            found: None,
        }
    }
}

/// Finishes a node's column at `rows`, its children first.
#[expect(
    clippy::too_many_lines,
    reason = "one match over every column kind, each arm building its array"
)]
fn build(
    program: &Layout,
    columns: &mut [Option<Values>],
    node: u32,
    rows: usize,
    admit: &mut Charge,
    depth: Depth,
) -> Result<ArrayRef, DecodeError> {
    let below = depth.descend().expect("a schema's column nests within the walk budget");
    let node_entry = entry(&program.nodes, node);
    let data = node_entry.field.data_type();
    let Some(mut values) = entry_mut(columns, node).take() else {
        admission::builder(admit, data, depth)?;
        admission::growth(admit, data, rows, depth)?;
        return Ok(arrow::array::new_null_array(data, rows));
    };
    values.pad(rows);
    Ok(match values {
        Values::Boolean(mut values) => Arc::new(values.finish()),
        Values::UInt8(mut values) => Arc::new(values.finish()),
        Values::UInt16(mut values) => Arc::new(values.finish()),
        Values::UInt32(mut values) => Arc::new(values.finish()),
        Values::UInt64(mut values) => Arc::new(values.finish()),
        Values::Int8(mut values) => Arc::new(values.finish()),
        Values::Int16(mut values) => Arc::new(values.finish()),
        Values::Int32(mut values) => Arc::new(values.finish()),
        Values::Int64(mut values) => Arc::new(values.finish()),
        Values::Decimal(mut values) => Arc::new(values.finish()),
        Values::Fixed(mut values) => Arc::new(values.finish()),
        Values::Binary(mut values) => Arc::new(values.finish()),
        Values::Utf8(mut values) => Arc::new(values.finish()),
        Values::Views(values) => values.finish(data),
        Values::Names(names) => {
            let NameColumn { rows: positions, mut nulls, mut distinct, space: _, seen: _, last: _ } =
                *names;
            // reason: the array takes each row's sixteen-byte view from the distinct names.
            admission::reserve(admit, admission::multiply(rows, size_of::<u128>())?)?;
            let positions = UInt32Array::new(ScalarBuffer::from(positions), nulls.finish());
            arrow::compute::take(&distinct.finish(), &positions, None)
                .expect("each row's position names one of the distinct names")
        }
        Values::Struct(mut nulls) => {
            let fields = members(&node_entry.field);
            let mut arrays: Vec<ArrayRef> = Vec::with_capacity(node_entry.children.len());
            for &child in &node_entry.children {
                // An unwritten column whose previous sibling of its type is all nulls shares that
                // sibling's array, as an enum's unchosen arms of one type do.
                let like = match entry(&program.nodes, child).like {
                    Some(like) if entry(columns, child).is_none() => {
                        Some(entry(&arrays, like)).filter(|like| like.logical_null_count() == rows)
                    }
                    Some(_) | None => None,
                };
                arrays.push(match like {
                    Some(like) => Arc::clone(like),
                    None => build(program, columns, child, rows, admit, below)?,
                });
            }
            Arc::new(
                StructArray::try_new(fields.clone(), arrays, nulls.finish())
                    .expect("the decoder builds a struct's columns as its fields declare them"),
            )
        }
        Values::List { offsets, mut nulls } => {
            let DataType::List(item) = data else { unreachable!("list column") };
            // reason: a List column starts with its zero offset.
            let end = last_offset(&offsets);
            let child = build(program, columns, first_child(node_entry), end, admit, below)?;
            Arc::new(
                ListArray::try_new(
                    Arc::clone(item),
                    OffsetBuffer::new(ScalarBuffer::from(offsets)),
                    child,
                    nulls.finish(),
                )
                .expect("the decoder builds a list's offsets over its items"),
            )
        }
        Values::FixedList(mut nulls) => {
            let DataType::FixedSizeList(item, width) = data else {
                unreachable!("fixed list column")
            };
            let child = build(
                program,
                columns,
                first_child(node_entry),
                admission::multiply(
                    rows,
                    usize::try_from(*width).expect("a width is not negative"),
                )?,
                admit,
                below,
            )?;
            Arc::new(
                FixedSizeListArray::try_new(Arc::clone(item), *width, child, nulls.finish())
                    .expect("the decoder builds a fixed list's items at its width"),
            )
        }
    })
}

/// A typed column builder the decoder writes values into, its skipped rows left null.
trait Padded {
    /// The rows the column holds.
    fn written(&self) -> usize;

    /// Leaves the next `count` rows null.
    fn pad(&mut self, count: usize);
}

impl Padded for BooleanBuilder {
    fn written(&self) -> usize {
        self.len()
    }

    fn pad(&mut self, count: usize) {
        self.append_nulls(count);
    }
}

impl<T: ArrowPrimitiveType> Padded for PrimitiveBuilder<T> {
    fn written(&self) -> usize {
        self.len()
    }

    fn pad(&mut self, count: usize) {
        self.append_nulls(count);
    }
}

impl<T: ByteArrayType> Padded for GenericByteBuilder<T> {
    fn written(&self) -> usize {
        self.len()
    }

    fn pad(&mut self, count: usize) {
        self.append_nulls(count);
    }
}

impl Padded for FixedSizeBinaryBuilder {
    fn written(&self) -> usize {
        self.len()
    }

    fn pad(&mut self, count: usize) {
        self.append_nulls(count);
    }
}

/// Leaves the rows of `values` before `row` not yet written null.
fn pad_before<P: Padded>(values: &mut P, row: usize) {
    let gap = row - values.written();
    if gap > 0 {
        values.pad(gap);
    }
}

/// Writes the kept inputs into a column already padded to the first input's row.
fn each<
    'input,
    Builder: Padded,
    K: Keep,
    F: FnMut(&mut Builder, &mut &'input [u8]) -> Result<(), DecodeError>,
>(
    inputs: &mut [&'input [u8]],
    at: At<'_>,
    keep: K,
    values: &mut Builder,
    mut write: F,
) -> Result<(), (usize, DecodeError)> {
    for run in keep.runs(inputs.len()) {
        let rows = match at {
            At::From(first) => {
                if run.start != 0 {
                    pad_before(values, first + run.start);
                }
                &[][..]
            }
            At::Each(rows) => rows.get(run.clone()).expect("a run lies within the rows"),
        };
        // Both slices cover the same run when its rows are listed.
        let mut sparse = rows.iter();
        let start = run.start;
        let group = inputs.get_mut(run).expect("a run lies within the inputs");
        for (index, input) in group.iter_mut().enumerate() {
            if let Some(&row) = sparse.next() {
                pad_before(values, row);
            }
            write(values, input).map_err(|source| (start + index, source))?;
        }
    }
    Ok(())
}

/// The groups of fixed-width items a flat column's inputs hold, and the rows they are written at.
struct Grouped<'group> {
    /// The inputs, each holding its group first.
    inputs: &'group [&'group [u8]],
    /// The items of each input's group.
    counts: &'group [usize],
    /// The row of the first group, where `rows` is empty.
    first: usize,
    /// The row of each item, where listed.
    rows: &'group [usize],
    /// The bytes of one item.
    size: usize,
}

/// Writes each input's group of `count` fixed-width items of `size` bytes into `values` at its
/// row, the rows between left null; each group is one source list, and gaps belong only to fixed
/// arrays in sparse rows.
fn groups<Builder: Padded, F: FnMut(&mut Builder, &[u8], usize)>(
    values: &mut Builder,
    grouped: &Grouped<'_>,
    mut write: F,
) {
    let Grouped { inputs, counts, first, rows, size } = *grouped;
    let mut position = 0;
    // reason: the counts hold one count for each input.
    for (input, &count) in inputs.iter().zip(counts) {
        if count != 0 {
            let row = if rows.is_empty() {
                first + position
            } else {
                *rows.get(position).expect("a row is listed for each item")
            };
            let gap = row.saturating_sub(values.written());
            if gap != 0 {
                values.pad(gap);
            }
            let encoded = input.get(..count * size).expect("a counted group lies within its input");
            write(values, encoded, count);
        }
        position += count;
    }
}

/// Which inputs of a group an op writes.
trait Keep {
    /// The runs of the inputs written, in row order.
    type Runs: Iterator<Item = Range<usize>>;

    /// The runs of consecutive inputs written, in row order, of `count` inputs.
    fn runs(self, count: usize) -> Self::Runs;
}

/// Every input, the rows from the first consecutive.
#[derive(Clone, Copy)]
struct Every;

impl Keep for Every {
    type Runs = core::iter::Once<Range<usize>>;

    fn runs(self, count: usize) -> Self::Runs {
        core::iter::once(0..count)
    }
}

/// The inputs that chose one arm of a variant: the runs at `runs`, each from its start in
/// `starts` to the next run's, the other inputs' rows left null.
#[derive(Clone, Copy)]
struct Chose<'runs> {
    starts: &'runs [usize],
    runs: &'runs [usize],
}

/// The runs one arm's inputs make: each from its start to the next run's.
struct ChoseRuns<'runs> {
    starts: &'runs [usize],
    runs: core::slice::Iter<'runs, usize>,
}

impl Iterator for ChoseRuns<'_> {
    type Item = Range<usize>;

    fn next(&mut self) -> Option<Range<usize>> {
        let &run = self.runs.next()?;
        let &[start, end] = self
            .starts
            .get(run..)
            .and_then(|rest| rest.first_chunk::<2>())
            .expect("a run has its start and the next start");
        Some(start..end)
    }
}

impl<'runs> Keep for Chose<'runs> {
    type Runs = ChoseRuns<'runs>;

    fn runs(self, _: usize) -> Self::Runs {
        ChoseRuns { starts: self.starts, runs: self.runs.iter() }
    }
}

impl NameColumn {
    fn pad(&mut self, count: usize) {
        self.rows.resize(self.rows.len() + count, 0);
        self.nulls.append_n_nulls(count);
    }

    /// Writes the name `named` finds in each of `values`, NULL where it finds none, to the rows
    /// `at` names. `count` is how many names the program has, each a key below it.
    fn write<'name, F: FnMut(&[u8]) -> Option<(usize, &'name str)>>(
        &mut self,
        at: At<'_>,
        count: usize,
        values: &[&[u8]],
        admit: &mut Charge,
        mut named: F,
    ) -> Result<(), DecodeError> {
        for (index, value) in values.iter().enumerate() {
            if matches!(at, At::Each(_)) {
                self.pad(at.row(index).saturating_sub(self.rows.len()));
            }
            let Some((key, text)) = named(value) else {
                self.pad(1);
                continue;
            };
            let position = match (self.last, self.seen.get(key)) {
                (Some((last, position)), _) if last == key => position,
                (_, Some(&position)) if position != u32::MAX => position,
                _ => self.insert(count, key, text, admit)?,
            };
            self.last = Some((key, position));
            self.rows.push(position);
            self.nulls.append_non_null();
        }
        Ok(())
    }

    /// Writes the name `text` of `key` to the distinct names and returns its position.
    fn insert(
        &mut self,
        count: usize,
        key: usize,
        text: &str,
        admit: &mut Charge,
    ) -> Result<u32, DecodeError> {
        if let (Some((last, position)), true) = (self.last, self.seen.is_empty()) {
            admission::vector::<u32>(admit, count)?;
            self.seen.resize(count, u32::MAX);
            *self.seen.get_mut(last).expect("a key is below the count of names") = position;
        }
        admission::vector::<u128>(admit, 1)?;
        if text.len() > INLINE_NAME_BYTES {
            if self.space < text.len() {
                let bytes = text.len().max(to_usize(NAME_BLOCK_BYTES));
                // The completed payload stays in the view; the builder also grows its list of blocks.
                admission::reserve(admit, bytes + 3 * size_of::<Buffer>())?;
                self.space = bytes;
            }
            self.space -= text.len();
        }
        let position = to_id(self.distinct.len());
        self.distinct.append_value(text);
        if let Some(seen) = self.seen.get_mut(key) {
            *seen = position;
        }
        Ok(position)
    }
}

/// The items of one input that a list's cut walked before it refused one of them.
struct Refused<'input, 'rows> {
    /// The input's bytes at its first item.
    start: &'input [u8],
    /// The positions of the walked items among the list's items.
    walked: core::ops::RangeInclusive<usize>,
    /// The rows of the list's items.
    at: At<'rows>,
}

struct Run<'run, 'program, 'input> {
    program: &'program Layout,
    admit: &'run mut Charge,
    capacity: usize,
    bytes: usize,
    columns: &'run mut [Option<Values>],
    depths: &'run mut [usize],
    scratch: &'run mut [Scratch<'input>],
    /// Outer continuations of a list's cut; passing and scanning use the native stack.
    frames: &'run mut [Entered],
    /// Validates text and bit padding while passing over unselected values.
    checked: bool,
    /// Positions consumed by the first two variant steps of a selected outer.
    labels: Option<[Option<u8>; 2]>,
    /// A scan's reports of the value it walks; a decode reports nothing.
    found: Option<Found<'run>>,
}

/// The values a scan has reported in one value so far, each with its range, and the length of the
/// input at the value's start.
struct Found<'run> {
    reports: &'run mut Reports,
    length: usize,
}

/// One value reported by a scan, with its declared type and encoding.
#[derive(Debug)]
pub struct ScannedMember {
    ty: u32,
    descendants: usize,
    range: Range<usize>,
    compact: Option<Width>,
}

impl ScannedMember {
    /// The number of following reports inside this value, including empty values at its end.
    pub const fn descendants(&self) -> usize {
        self.descendants
    }

    /// The local binding at this position in the decoded value.
    pub const fn ty(&self) -> u32 {
        self.ty
    }

    /// The member's range, relative to the bytes of the root value.
    pub const fn range(&self) -> &Range<usize> {
        &self.range
    }

    /// The member in the encoding of the declaration with type id [`Self::ty`].
    /// It uses `integer` when a compact supplied a type normally encoded as a plain integer.
    pub fn plain<'value>(
        &self,
        record: &'value [u8],
        integer: &'value mut [u8; size_of::<u128>()],
    ) -> Result<&'value [u8], DecodeError> {
        let mut input = record.get(self.range.clone()).ok_or(DecodeError::UnexpectedEnd)?;
        let Some(width) = self.compact else { return Ok(input) };
        *integer = small(width, &mut input)?.to_le_bytes();
        let bytes = match width {
            Width::U8 => 1,
            Width::U16 => 2,
            Width::U32 => 4,
            Width::U64 => 8,
            Width::U128 => 16,
        };
        Ok(integer.get(..bytes).expect("each compact width fits in the integer buffer"))
    }
}

enum Reports {
    Ranges(Vec<(u32, Range<usize>)>),
    Members(Vec<ScannedMember>),
}

impl Reports {
    fn clear(&mut self) {
        match self {
            Self::Ranges(values) => values.clear(),
            Self::Members(values) => values.clear(),
        }
    }

    fn push(&mut self, member: ScannedMember, admit: &mut Charge) -> Result<usize, DecodeError> {
        match self {
            Self::Ranges(values) => report(values, (member.ty, member.range), admit),
            Self::Members(values) => report(values, member, admit),
        }
    }

    fn finish(&mut self, position: usize, end: usize) {
        let range = match self {
            Self::Ranges(values) => {
                &mut values.get_mut(position).expect("the report was inserted above").1
            }
            Self::Members(values) => {
                let count = values.len();
                let member = values.get_mut(position).expect("the report was inserted above");
                member.descendants = count - position - 1;
                &mut member.range
            }
        };
        range.end = end;
    }
}

fn report<T>(values: &mut Vec<T>, value: T, admit: &mut Charge) -> Result<usize, DecodeError> {
    let position = values.len();
    if position == values.capacity() {
        let additional = position.max(8);
        admission::vector::<T>(admit, additional)?;
        values.reserve_exact(additional);
    }
    values.push(value);
    Ok(position)
}

impl<'input> Run<'_, '_, 'input> {
    /// The column of `node`, created on first use and extended with nulls to row `at`.
    fn column(&mut self, node: u32, at: usize) -> Result<&mut Values, DecodeError> {
        self.charged_column(node, at, Values::output).map(|(column, _)| column)
    }

    fn charged_column(
        &mut self,
        node: u32,
        at: usize,
        create: impl FnOnce(&DataType, usize, usize) -> Values,
    ) -> Result<(&mut Values, &mut Charge), DecodeError> {
        let slot = entry_mut(self.columns, node);
        if slot.is_none() {
            let described = entry(&self.program.nodes, node);
            let data = described.field.data_type();
            let rows = match described.rows {
                Some(rows) => admission::multiply(rows, self.capacity)?,
                None => 0,
            };
            admission::builder_node(self.admit, data)?;
            admission::reserve(self.admit, admission::multiply(rows, admission::width(data))?)?;
            *slot = Some(create(data, rows, self.bytes));
        }
        // reason: the slot was filled above.
        let values = slot.as_mut().expect("the slot was filled above");
        values.pad(at);
        Ok((values, self.admit))
    }

    /// Writes `count` rows valid from `at`.
    fn valid(&mut self, node: u32, at: At<'_>, count: usize) -> Result<(), DecodeError> {
        let values = self.column(node, at.row(0))?;
        match (values, at) {
            (Values::Boolean(values), At::From(_)) => values.append_n(count, true),
            (Values::Boolean(values), At::Each(rows)) => {
                for &row in rows {
                    values.append_nulls(row - values.len());
                    values.append_value(true);
                }
            }
            (values, At::From(_)) => values.nulls().append_n_non_nulls(count),
            (values, At::Each(rows)) => {
                for &row in rows {
                    values.pad(row);
                    values.nulls().append_non_null();
                }
            }
        }
        Ok(())
    }

    /// Decodes one value from each input with `op`, writing the rows `at` names.
    #[expect(
        clippy::too_many_lines,
        reason = "one match over every op, each arm running its op over the whole batch"
    )]
    fn op(
        &mut self,
        op: u32,
        inputs: &mut [&'input [u8]],
        at: At<'_>,
        depth: Depth,
    ) -> Result<(), DecodeError> {
        let below = depth.descend().expect("a schema's column nests within the walk budget");
        let program = self.program;
        match entry(&program.ops, op) {
            operation @ (Op::Skip(skip) | Op::Null { skip, .. }) => {
                self.skip_kept(*skip, operation, Every, inputs)
            }
            Op::Leaf { node, leaf, ty } => self.leaf(*node, *leaf, *ty, inputs, at, Every),
            Op::Encoded(value) => {
                for (position, input) in inputs.iter_mut().enumerate() {
                    value
                        .read(self, input, at.row(position))
                        .map_err(|error| program.refusal(Some(value.node), position, error))?;
                }
                Ok(())
            }
            Op::Unit { node, ty: _ } => self.valid(*node, at, inputs.len()),
            // A list's cut marked each item's value, except on the path that decodes the items of
            // a refused input one at a time, which leaves the marks empty.
            Op::Outer(outer) => match outer.marks {
                Some(scratch) if !entry(self.scratch, scratch).marks.is_empty() => {
                    let marks = core::mem::take(&mut entry_mut(self.scratch, scratch).marks);
                    let written = self.outer(outer, inputs, at, |_, index, input| {
                        let kept = *marks.get(index).expect("a mark is kept for each item");
                        let (encoded, rest) = input
                            .split_at_checked(input.len() - kept)
                            .expect("a mark lies within its input");
                        *input = rest;
                        Ok(encoded)
                    });
                    entry_mut(self.scratch, scratch).marks = marks;
                    written
                }
                Some(_) | None => self.outer(outer, inputs, at, |run, _, input| {
                    let start = *input;
                    run.skip(outer.skip, input, crate::decode::NESTED_TYPES)?;
                    Ok(start
                        .get(..start.len() - input.len())
                        .expect("a walk consumes a prefix of its input"))
                }),
            },
            Op::Struct { node, members, ty: _ } => {
                self.valid(*node, at, inputs.len())?;
                for &member in members.iter() {
                    self.op(member, inputs, at, below)?;
                }
                Ok(())
            }
            Op::List(list) => self.list(list, inputs, at, below),
            Op::Bits { node, ty, format } => {
                for (index, input) in inputs.iter_mut().enumerate() {
                    self.bits(*node, *ty, *format, at.row(index), input)
                        .map_err(|error| program.refusal(Some(*node), index, error))?;
                }
                Ok(())
            }
            Op::Option { some, scratch } => {
                let mut lists = core::mem::take(entry_mut(self.scratch, *scratch));
                room(self.admit, &mut lists.choices, inputs.len())?;
                for (position, input) in inputs.iter_mut().enumerate() {
                    let refuse = |error| {
                        program.refusal(entry(&program.ops, *some).destination(), position, error)
                    };
                    let (&index, rest) =
                        input.split_first().ok_or_else(|| refuse(DecodeError::UnexpectedEnd))?;
                    if index > 1 {
                        return Err(refuse(DecodeError::UnknownVariant { index }));
                    }
                    *input = rest;
                    lists.choices.push(usize::from(index));
                }
                let inner = *some;
                self.arms(&mut lists, inputs, at, |run, arm, inputs, at| match arm {
                    0 => Ok(()),
                    _ => run.op(inner, inputs, at, below),
                })?;
                *entry_mut(self.scratch, *scratch) = lists;
                Ok(())
            }
            Op::Variant(variant) => {
                let positions = variant.positions(program);
                let mut lists = core::mem::take(entry_mut(self.scratch, variant.scratch));
                room(self.admit, &mut lists.choices, inputs.len())?;
                let choices = &mut lists.choices;
                match &variant.tag {
                    Some(Tag::Name { node, names }) => {
                        let (Values::Views(values), admit) =
                            self.charged_column(*node, at.row(0), Values::output)?
                        else {
                            unreachable!("declared enum tags are text views")
                        };
                        let block = values.block(names, admit)?;
                        each(inputs, at, Every, values.as_mut(), |column, input| {
                            let (_, position) = index(input, positions)?;
                            column.tag(names, block, position);
                            choices.push(position);
                            Ok(())
                        })
                        .map_err(|(position, error)| {
                            program.refusal(Some(variant.node), position, error)
                        })?;
                    }
                    Some(Tag::Index(tag)) => {
                        let Values::UInt8(values) = self.column(*tag, at.row(0))? else {
                            unreachable!("tag column")
                        };
                        each(inputs, at, Every, values, |column, input| {
                            let (index, position) = index(input, positions)?;
                            column.append_value(index);
                            choices.push(position);
                            Ok(())
                        })
                        .map_err(|(_, error)| error)?;
                    }
                    None => {
                        for (row, input) in inputs.iter_mut().enumerate() {
                            let (_, position) = index(input, positions)
                                .map_err(|error| program.refusal(Some(variant.node), row, error))?;
                            choices.push(position);
                        }
                    }
                }
                self.valid(variant.node, at, inputs.len())?;
                if let Some(variants) = variant.variants {
                    self.valid(variants, at, inputs.len())?;
                }
                if variant.flat {
                    self.chosen(variant, &mut lists, inputs, at, below)?;
                } else {
                    self.arms(&mut lists, inputs, at, |run, arm, inputs, at| {
                        run.arm(variant.arm(arm), inputs, at, below)
                    })?;
                }
                *entry_mut(self.scratch, variant.scratch) = lists;
                Ok(())
            }
        }
    }

    /// Runs each arm once over the inputs that chose it, in row order: all of them where they
    /// chose one arm, else gathered per arm and their cursors returned after.
    fn arms<F: FnMut(&mut Self, usize, &mut [&'input [u8]], At<'_>) -> Result<(), DecodeError>>(
        &mut self,
        lists: &mut Scratch<'input>,
        inputs: &mut [&'input [u8]],
        at: At<'_>,
        mut decode: F,
    ) -> Result<(), DecodeError> {
        let arms = &lists.choices;
        let Some(&first) = arms.first() else { return Ok(()) };
        if arms.iter().all(|&arm| arm == first) {
            return decode(self, first, inputs, at);
        }
        // The inputs in arm order, each arm's in row order: counted, then placed.
        let choices = arms.iter().fold(first, |most, &arm| most.max(arm)) + 1;
        room(self.admit, &mut lists.ends, choices)?;
        room(self.admit, &mut lists.order, arms.len())?;
        room(self.admit, &mut lists.rows, arms.len())?;
        room(self.admit, &mut lists.cursors, arms.len())?;
        lists.ends.resize(choices, 0);
        for &arm in arms {
            *lists.ends.get_mut(arm).expect("an arm is below the count of arms") += 1;
        }
        let mut total = 0;
        for count in &mut lists.ends {
            total += *count;
            *count = total - *count;
        }
        lists.order.resize(arms.len(), 0);
        for (index, &arm) in arms.iter().enumerate() {
            let place = lists.ends.get_mut(arm).expect("an arm is below the count of arms");
            *lists.order.get_mut(*place).expect("a place lies within the order") = index;
            *place += 1;
        }
        let mut start = 0;
        for &end in &lists.ends {
            let group = lists.order.get(start..end).expect("a group lies within the order");
            start = end;
            let Some(&head) = group.first() else { continue };
            lists.cursors.clear();
            lists.rows.clear();
            for &index in group {
                lists.cursors.push(*inputs.get(index).expect("an index names an input"));
                lists.rows.push(at.row(index));
            }
            let arm = *arms.get(head).expect("an index names a choice");
            decode(self, arm, &mut lists.cursors, At::Each(&lists.rows)).map_err(|error| {
                error.remap(|position| {
                    *group.get(position).expect("the refused input was gathered from this arm")
                })
            })?;
            // reason: a cursor was pushed for each index of the group.
            for (&index, cursor) in group.iter().zip(&lists.cursors) {
                *inputs.get_mut(index).expect("an index names an input") = cursor;
            }
        }
        Ok(())
    }

    /// Writes a flat variant's arms in place: the arms in order, each over the inputs that chose
    /// it, its payload validity first and then its fields one at a time, so values are written and
    /// refused in the order the arms' gathered inputs would be.
    #[expect(
        clippy::too_many_lines,
        reason = "the split of a batch by variant, its gathers and its writes keep one order of effects"
    )]
    fn chosen(
        &mut self,
        variant: &Variant,
        lists: &mut Scratch<'input>,
        inputs: &mut [&'input [u8]],
        at: At<'_>,
        depth: Depth,
    ) -> Result<(), DecodeError> {
        let choices = &lists.choices;
        let Some(&first) = choices.first() else { return Ok(()) };
        if choices.iter().all(|&arm| arm == first) {
            return self.arm(variant.arm(first), inputs, at, depth);
        }
        // Where each run of inputs that chose one arm starts, and the inputs' end after the last.
        let starts = &mut lists.rows;
        room(self.admit, starts, choices.len() + 1)?;
        starts.push(0);
        // reason: the second side is the first without its head, so each pair is two neighbours.
        let changes = choices.iter().zip(choices.iter().skip(1)).enumerate();
        starts.extend(
            changes.filter(|(_, (before, after))| before != after).map(|(index, _)| index + 1),
        );
        starts.push(choices.len());
        // The runs in arm order, each arm's in row order: counted, then placed. An arm no input
        // chose has no runs and writes nothing, its columns not even created.
        let runs = starts.len() - 1;
        room(self.admit, &mut lists.ends, variant.count())?;
        room(self.admit, &mut lists.order, runs)?;
        lists.ends.resize(variant.count(), 0);
        let heads = starts.get(..runs).expect("the runs are the starts before the end");
        for &start in heads {
            *lists
                .ends
                .get_mut(arm_of(choices, start))
                .expect("an arm is below the count of arms") += 1;
        }
        let mut total = 0;
        for count in &mut lists.ends {
            total += *count;
            *count = total - *count;
        }
        lists.order.resize(runs, 0);
        for (run, &start) in heads.iter().enumerate() {
            let place = lists
                .ends
                .get_mut(arm_of(choices, start))
                .expect("an arm is below the count of arms");
            *lists.order.get_mut(*place).expect("a place lies within the order") = run;
            *place += 1;
        }
        let program = self.program;
        let mut start = 0;
        for (position, &end) in lists.ends.iter().enumerate() {
            let kept = lists.order.get(start..end).expect("a group lies within the order");
            let keep = Chose { starts: starts.as_slice(), runs: kept };
            start = end;
            if keep.runs.is_empty() {
                continue;
            }
            let (payload, fields) = variant.arm(position);
            if let Some(payload) = payload {
                self.chosen_valid(payload, at, keep, inputs.len())?;
            }
            for &field in fields {
                match entry(&program.ops, field) {
                    Op::Leaf { node, leaf, ty } => {
                        self.leaf(*node, *leaf, *ty, inputs, at, keep)?;
                    }
                    operation @ (Op::Skip(skip) | Op::Null { skip, .. }) => {
                        self.skip_kept(*skip, operation, keep, inputs)?;
                    }
                    Op::Unit { node, ty: _ } => self.chosen_valid(*node, at, keep, inputs.len())?,
                    // reason: a variant is flat where its arms' fields are the ops above.
                    Op::Struct { node: _, ty: _, members: _ }
                    | Op::List(_)
                    | Op::Bits { node: _, ty: _, format: _ }
                    | Op::Option { some: _, scratch: _ }
                    | Op::Variant(_)
                    | Op::Encoded(_)
                    | Op::Outer(_) => unreachable!("flat variant field"),
                }
            }
        }
        Ok(())
    }

    /// Passes the inputs `keep` names over `skip`.
    fn skip_kept<K: Keep>(
        &mut self,
        skip: Skip,
        operation: &Op,
        keep: K,
        inputs: &mut [&'input [u8]],
    ) -> Result<(), DecodeError> {
        for run in keep.runs(inputs.len()) {
            let start = run.start;
            let group = inputs.get_mut(run).expect("a run lies within the inputs");
            for (index, input) in group.iter_mut().enumerate() {
                self.skip(skip, input, crate::decode::NESTED_TYPES).map_err(|error| {
                    self.program.refusal(operation.destination(), start + index, error)
                })?;
            }
        }
        Ok(())
    }

    /// Writes the rows of the inputs `keep` names, of `count`, valid: each run at once.
    fn chosen_valid<K: Keep>(
        &mut self,
        node: u32,
        at: At<'_>,
        keep: K,
        count: usize,
    ) -> Result<(), DecodeError> {
        for run in keep.runs(count) {
            self.valid(node, at.part(run.clone()), run.len())?;
        }
        Ok(())
    }

    /// Writes an arm's payload validity and fields for inputs that all chose it.
    fn arm(
        &mut self,
        (payload, fields): (Option<u32>, &[u32]),
        inputs: &mut [&'input [u8]],
        at: At<'_>,
        depth: Depth,
    ) -> Result<(), DecodeError> {
        if let Some(payload) = payload {
            self.valid(payload, at, inputs.len())?;
        }
        for &field in fields {
            self.op(field, inputs, at, depth)?;
        }
        Ok(())
    }

    fn fixed(
        &mut self,
        fixed: &crate::decode::fixed::Fixed,
        validity: &[u32],
        inputs: &[&[u8]],
        counts: &[usize],
        first: usize,
        rows: &[usize],
    ) -> Result<(), DecodeError> {
        let count = counts.iter().sum();
        let at = if rows.is_empty() { At::From(first) } else { At::Each(rows) };
        for &node in validity {
            self.valid(node, at, count)?;
        }
        let program = self.program;
        let grouped = Grouped { inputs, counts, first, rows, size: fixed.byte_len() };
        for column in fixed.columns() {
            match entry(&program.ops, column.op()) {
                Op::Leaf { node, leaf, ty: _ } => {
                    let values = self.column(*node, at.row(0))?;
                    match (leaf, values) {
                        (Leaf::U8, Values::UInt8(values)) => {
                            integers(values, &grouped, column, u8::from_le_bytes)
                        }
                        (Leaf::U16, Values::UInt16(values)) => {
                            integers(values, &grouped, column, u16::from_le_bytes)
                        }
                        (Leaf::U32, Values::UInt32(values)) => {
                            integers(values, &grouped, column, u32::from_le_bytes)
                        }
                        (Leaf::U64, Values::UInt64(values)) => {
                            integers(values, &grouped, column, u64::from_le_bytes)
                        }
                        (Leaf::I8, Values::Int8(values)) => {
                            integers(values, &grouped, column, i8::from_le_bytes)
                        }
                        (Leaf::I16, Values::Int16(values)) => {
                            integers(values, &grouped, column, i16::from_le_bytes)
                        }
                        (Leaf::I32, Values::Int32(values)) => {
                            integers(values, &grouped, column, i32::from_le_bytes)
                        }
                        (Leaf::I64, Values::Int64(values)) => {
                            integers(values, &grouped, column, i64::from_le_bytes)
                        }
                        (Leaf::U128 | Leaf::I128, Values::Decimal(values)) => {
                            decimals(values, &grouped, column, *leaf);
                        }
                        (Leaf::Wide { codec: _ }, Values::Fixed(values)) => {
                            wide_values(values, &grouped, column);
                        }
                        (Leaf::Bytes(Some(1..)), Values::Fixed(values)) => {
                            fields(values, &grouped, column);
                        }
                        (Leaf::Bytes(Some(0)), Values::Binary(values)) => {
                            empties(values, &grouped);
                        }
                        // reason: a fixed byte cut contains no compact, boolean or character validation.
                        _ => unreachable!("fixed byte column"),
                    }
                }
                Op::Unit { node: _, ty: _ } => {}
                // reason: list selected only flat fixed columns from the compiled table.
                Op::Skip(_)
                | Op::Null { .. }
                | Op::Struct { node: _, ty: _, members: _ }
                | Op::List(_)
                | Op::Bits { node: _, ty: _, format: _ }
                | Op::Option { some: _, scratch: _ }
                | Op::Variant(_)
                | Op::Encoded(_)
                | Op::Outer(_) => unreachable!("flat fixed column"),
            }
        }
        Ok(())
    }

    #[expect(
        clippy::too_many_lines,
        reason = "the cut, the offsets and the decode of a batch's items keep one order of effects"
    )]
    fn list(
        &mut self,
        list: &Sequence,
        inputs: &mut [&'input [u8]],
        at: At<'_>,
        depth: Depth,
    ) -> Result<(), DecodeError> {
        let &Sequence { node, ty, item, length, cut, growth, scratch, fixed: _ } = list;
        let fixed = list.fixed.as_deref();
        let mut lists = core::mem::take(entry_mut(self.scratch, scratch));
        room(self.admit, &mut lists.choices, inputs.len())?;
        let mut items: usize = 0;
        for (position, input) in inputs.iter_mut().enumerate() {
            let refuse = |error| self.program.refusal(Some(node), position, error);
            let count = match length {
                None => {
                    let count = u64::try_from(small(Width::U64, input).map_err(refuse)?)
                        .expect("a compact of 64 bits fits 64 bits");
                    extent(ty, 0, count).map_err(refuse)?;
                    item_count(u128::from(count)).map_err(refuse)?
                }
                Some(length) => to_usize(length),
            };
            let Some(total) = items.checked_add(count) else {
                return Err(refuse(DecodeError::LengthOverflow));
            };
            items = total;
            lists.choices.push(count);
        }
        let program = self.program;
        let count_refusal = |error| {
            // A shared workspace has no single input owner.
            let mut owners = lists.choices.iter().enumerate().filter(|&(_, count)| *count != 0);
            match (owners.next(), owners.next()) {
                (Some((position, _)), None) => program.refusal(Some(node), position, error),
                _ => error,
            }
        };
        admission::reserve(self.admit, items).map_err(count_refusal)?;
        // A sequence's items follow the column's items so far, as do an empty array's none; an
        // array's sit at its row's multiple, listed where the rows are.
        lists.rows.clear();
        let first = match length {
            Some(0) | None => {
                admission::grow(self.admit, growth, items).map_err(count_refusal)?;
                self.offsets(node, ty, at, &lists.choices)?
            }
            Some(length @ 1..) => {
                self.valid(node, at, inputs.len())?;
                let length = to_usize(length);
                match at {
                    At::From(first) => first * length,
                    At::Each(rows) => {
                        room(self.admit, &mut lists.rows, items).map_err(count_refusal)?;
                        for &row in rows {
                            lists.rows.extend(row * length..(row + 1) * length);
                        }
                        0
                    }
                }
            }
        };
        // Lists that are all empty, as most are, have no items to cut or decode.
        if items == 0 {
            *entry_mut(self.scratch, scratch) = lists;
            return Ok(());
        }
        let size = match cut {
            Skip::Bytes { size: size @ 1.., exact: _ } => Some(size),
            Skip::Bytes { size: 0, exact: _ } | Skip::Walk(_) => None,
        };
        let whole = size.is_some_and(|size| fits_whole(inputs, &lists.choices, size));
        if whole
            && let Some(fixed) = fixed
            && let Some(validity) = fixed.validity()
        {
            self.fixed(fixed, validity, inputs, &lists.choices, first, &lists.rows)?;
            // reason: the choices hold one count for each input.
            for (input, &count) in inputs.iter_mut().zip(&lists.choices) {
                *input = input
                    .get(count * fixed.byte_len()..)
                    .expect("a counted group lies within its input");
            }
            *entry_mut(self.scratch, scratch) = lists;
            return Ok(());
        }
        room(self.admit, &mut lists.cursors, items).map_err(count_refusal)?;
        let list_at = if lists.rows.is_empty() { At::From(first) } else { At::Each(&lists.rows) };
        match size {
            Some(size) if whole => {
                // reason: the choices hold one count for each input.
                for (input, &count) in inputs.iter_mut().zip(&lists.choices) {
                    if count == 0 {
                        continue;
                    }
                    let start = *input;
                    lists.cursors.extend((0..count).map(|index| item_at(start, index, size)));
                    *input = item_at(start, count, size);
                }
            }
            // Items of a varying layout, or of a short input, are cut by walking them.
            Some(_) | None => {
                let marks = &mut entry_mut(self.scratch, scratch).marks;
                *marks = core::mem::take(&mut lists.marks);
                room(self.admit, marks, items).map_err(count_refusal)?;
                let mut position = 0;
                // reason: the choices hold one count for each input.
                for (row, (input, &count)) in inputs.iter_mut().zip(&lists.choices).enumerate() {
                    let start = *input;
                    for index in 0..count {
                        lists.cursors.push(*input);
                        if let Err(error) = self.cut_item(cut, input) {
                            if self.program.declared {
                                return Err(error.remap(|_| row));
                            }
                            let walked = position - index..=position;
                            let refused = Refused { start, walked, at: list_at };
                            return self.in_turn(error, item, scratch, refused, depth);
                        }
                        position += 1;
                    }
                }
            }
        }
        self.op(item, &mut lists.cursors, list_at, depth).map_err(|error| {
            error.remap(|position| {
                let mut end = 0;
                lists
                    .choices
                    .iter()
                    .position(|count| {
                        end += count;
                        position < end
                    })
                    .expect("the refused item belongs to an input list")
            })
        })?;
        lists.marks = core::mem::take(&mut entry_mut(self.scratch, scratch).marks);
        *entry_mut(self.scratch, scratch) = lists;
        Ok(())
    }

    /// Appends the offsets of the lists of a sequence column, `counts` of items each, at the
    /// rows `at` names, and returns where its items begin.
    fn offsets(
        &mut self,
        node: u32,
        ty: Option<u32>,
        at: At<'_>,
        counts: &[usize],
    ) -> Result<usize, DecodeError> {
        let program = self.program;
        let values = self.column(node, at.row(0))?;
        let Values::List { offsets: written, nulls: _ } = &*values else {
            unreachable!("list column")
        };
        let first = last_offset(written);
        match at {
            // Consecutive rows follow the column's last at once.
            At::From(_) => {
                let Values::List { offsets, nulls } = values else { unreachable!("list column") };
                let mut start = first;
                for (position, &count) in counts.iter().enumerate() {
                    extent(ty, start, to_u64(count))
                        .map_err(|error| program.refusal(Some(node), position, error))?;
                    start += count;
                    offsets.push(to_offset(start));
                }
                nulls.append_n_non_nulls(counts.len());
            }
            At::Each(rows) => {
                // reason: the rows list one row for each input.
                for (position, (&row, &count)) in rows.iter().zip(counts).enumerate() {
                    values.pad(row);
                    let Values::List { offsets, nulls } = &mut *values else {
                        unreachable!("list column")
                    };
                    let start = last_offset(offsets);
                    extent(ty, start, to_u64(count))
                        .map_err(|error| program.refusal(Some(node), position, error))?;
                    offsets.push(to_offset(start + count));
                    nulls.append_non_null();
                }
            }
        }
        Ok(first)
    }

    /// Cuts one item of a list by walking its layout.
    fn cut_item(&mut self, cut: Skip, input: &mut &[u8]) -> Result<(), DecodeError> {
        match cut {
            Skip::Bytes { size, exact } => {
                self.bump(size, exact, input, crate::decode::NESTED_TYPES)
            }
            Skip::Walk(walk) => self.walk::<true>(walk, input, crate::decode::NESTED_TYPES),
        }
    }

    /// Where a walk of a list's items refused, decodes the items `refused` names one at a time
    /// and returns the refusal: a walk checks less than a decode does, so the value refuses as
    /// its items, decoded in turn, refuse.
    fn in_turn(
        &mut self,
        error: DecodeError,
        item: u32,
        scratch: u32,
        refused: Refused<'input, '_>,
        depth: Depth,
    ) -> Result<(), DecodeError> {
        entry_mut(self.scratch, scratch).marks.clear();
        let Refused { start, walked, at } = refused;
        let mut alone = start;
        for position in walked {
            let row = At::From(at.row(position));
            self.op(item, core::slice::from_mut(&mut alone), row, depth)?;
        }
        Err(error)
    }

    /// Writes one opaque value per input, `cut` taking exactly its bytes: an outer enum value's
    /// pallet and variant names its index bytes select (NULL where the metadata declares none),
    /// the bytes, and the metadata identity. Every input is cut first; each member column is then
    /// written for the whole group in turn. Where an input is refused, the inputs before it are
    /// written before its refusal is returned, as when each is written after its own cut.
    fn outer<F: FnMut(&mut Self, usize, &mut &'input [u8]) -> Result<&'input [u8], DecodeError>>(
        &mut self,
        outer: &Outer,
        inputs: &mut [&'input [u8]],
        at: At<'_>,
        mut cut: F,
    ) -> Result<(), DecodeError> {
        let Some(head) = inputs.first_mut() else { return Ok(()) };
        let first = cut(self, 0, head)?;
        self.valid(outer.node, at, inputs.len())?;
        if inputs.len() == 1 {
            return self.members(outer, &[first], at);
        }
        let mut values = core::mem::take(&mut entry_mut(self.scratch, outer.scratch).cursors);
        room(self.admit, &mut values, inputs.len())?;
        values.push(first);
        let mut refused = Ok(());
        for (index, input) in inputs.iter_mut().enumerate().skip(1) {
            match cut(self, index, input) {
                Ok(value) => values.push(value),
                Err(error) => {
                    refused = Err(error);
                    break;
                }
            }
        }
        let written = self.members(outer, &values, at);
        entry_mut(self.scratch, outer.scratch).cursors = values;
        written?;
        refused
    }

    /// Writes the member columns of the opaque `values`, one column at a time.
    fn members(&mut self, outer: &Outer, values: &[&[u8]], at: At<'_>) -> Result<(), DecodeError> {
        for (slot, node) in outer.members.iter().enumerate() {
            let Some(node) = *node else { continue };
            let (column, admit) = self.charged_column(node, at.row(0), Values::new)?;
            match (slot, column) {
                (0, Values::Names(names)) => {
                    names.write(at, outer.pallets.len(), values, admit, |value| {
                        pallet_of(outer, value)
                            .map(|(position, (name, _))| (position, name.as_str()))
                    })?;
                }
                (1, Values::Names(names)) => {
                    names.write(at, to_usize(outer.variants), values, admit, |value| {
                        let (position, (_, wrapped)) = pallet_of(outer, value)?;
                        let wrapped = wrapped.as_ref()?;
                        let index = usize::from(*value.get(1)?);
                        let variant = usize::from(
                            *wrapped.positions.get(index).expect("a position per byte"),
                        );
                        let name = wrapped.names.get(variant)?;
                        let first =
                            to_usize(*outer.firsts.get(position).expect("a first per pallet"));
                        let key = *outer.keys.get(first + variant).expect("a key per variant");
                        Some((to_usize(key), name.as_str()))
                    })?;
                }
                (2, Values::Binary(column)) => {
                    for (index, value) in values.iter().enumerate() {
                        at.pad(index, column);
                        extent(Some(outer.ty), column.values_slice().len(), to_u64(value.len()))?;
                        column.append_value(value);
                    }
                }
                (3, Values::Fixed(column)) => {
                    for index in 0..values.len() {
                        at.pad(index, column);
                        column
                            .append_value(outer.identity)
                            .expect("an identity column is as wide as an identity");
                    }
                }
                // reason: the schema maps an outer enum's members to these Arrow types.
                _ => unreachable!("outer enum member column"),
            }
        }
        Ok(())
    }

    fn enter(&mut self, recursive: u32) -> Result<(), DecodeError> {
        let depth = entry_mut(self.depths, recursive);
        if *depth > crate::scale::MAX_RECURSION {
            return Err(DecodeError::RecursionTooDeep);
        }
        *depth += 1;
        Ok(())
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one match over every leaf kind and column type, each arm one typed loop"
    )]
    fn leaf<K: Keep>(
        &mut self,
        node: u32,
        leaf: Leaf,
        ty: Option<u32>,
        inputs: &mut [&'input [u8]],
        at: At<'_>,
        keep: K,
    ) -> Result<(), DecodeError> {
        let program = self.program;
        let (values, admit) = self.charged_column(node, at.row(0), Values::output)?;
        match (leaf, values) {
            (Leaf::Bool, Values::Boolean(values)) => {
                each(inputs, at, keep, values, |column, input| {
                    column.append_value(bool::decode(input)?);
                    Ok(())
                })
            }
            (Leaf::U8, Values::UInt8(values)) => each(inputs, at, keep, values, |column, input| {
                column.append_value(array::<1>(input)?[0]);
                Ok(())
            }),
            (Leaf::U16, Values::UInt16(values)) => {
                each(inputs, at, keep, values, |column, input| {
                    column.append_value(u16::from_le_bytes(array(input)?));
                    Ok(())
                })
            }
            (Leaf::U32, Values::UInt32(values)) => {
                each(inputs, at, keep, values, |column, input| {
                    column.append_value(u32::from_le_bytes(array(input)?));
                    Ok(())
                })
            }
            (Leaf::U64, Values::UInt64(values)) => {
                each(inputs, at, keep, values, |column, input| {
                    column.append_value(u64::from_le_bytes(array(input)?));
                    Ok(())
                })
            }
            (Leaf::I8, Values::Int8(values)) => each(inputs, at, keep, values, |column, input| {
                column.append_value(i8::from_le_bytes(array(input)?));
                Ok(())
            }),
            (Leaf::I16, Values::Int16(values)) => {
                each(inputs, at, keep, values, |column, input| {
                    column.append_value(i16::from_le_bytes(array(input)?));
                    Ok(())
                })
            }
            (Leaf::I32, Values::Int32(values)) => {
                each(inputs, at, keep, values, |column, input| {
                    column.append_value(i32::from_le_bytes(array(input)?));
                    Ok(())
                })
            }
            (Leaf::I64, Values::Int64(values)) => {
                each(inputs, at, keep, values, |column, input| {
                    column.append_value(i64::from_le_bytes(array(input)?));
                    Ok(())
                })
            }
            (Leaf::U8, Values::UInt16(values)) => each(inputs, at, keep, values, widen::<u8, _>),
            (Leaf::U8, Values::UInt32(values)) => each(inputs, at, keep, values, widen::<u8, _>),
            (Leaf::U8, Values::UInt64(values)) => each(inputs, at, keep, values, widen::<u8, _>),
            (Leaf::U8, Values::Decimal(values)) => each(inputs, at, keep, values, decimal::<u8>),
            (Leaf::U16, Values::UInt32(values)) => each(inputs, at, keep, values, widen::<u16, _>),
            (Leaf::U16, Values::UInt64(values)) => each(inputs, at, keep, values, widen::<u16, _>),
            (Leaf::U16, Values::Decimal(values)) => each(inputs, at, keep, values, decimal::<u16>),
            (Leaf::U32, Values::UInt64(values)) => each(inputs, at, keep, values, widen::<u32, _>),
            (Leaf::U32, Values::Decimal(values)) => each(inputs, at, keep, values, decimal::<u32>),
            (Leaf::U64, Values::Decimal(values)) => each(inputs, at, keep, values, decimal::<u64>),
            (Leaf::I8, Values::Int16(values)) => each(inputs, at, keep, values, widen::<i8, _>),
            (Leaf::I8, Values::Int32(values)) => each(inputs, at, keep, values, widen::<i8, _>),
            (Leaf::I8, Values::Int64(values)) => each(inputs, at, keep, values, widen::<i8, _>),
            (Leaf::I8, Values::Decimal(values)) => each(inputs, at, keep, values, widen::<i8, _>),
            (Leaf::I16, Values::Int32(values)) => each(inputs, at, keep, values, widen::<i16, _>),
            (Leaf::I16, Values::Int64(values)) => each(inputs, at, keep, values, widen::<i16, _>),
            (Leaf::I16, Values::Decimal(values)) => each(inputs, at, keep, values, widen::<i16, _>),
            (Leaf::I32, Values::Int64(values)) => each(inputs, at, keep, values, widen::<i32, _>),
            (Leaf::I32, Values::Decimal(values)) => each(inputs, at, keep, values, widen::<i32, _>),
            (Leaf::I64, Values::Decimal(values)) => each(inputs, at, keep, values, widen::<i64, _>),
            (Leaf::U128, Values::Decimal(values)) => {
                each(inputs, at, keep, values, |column, input| {
                    column.append_value(i256::from_parts(u128::from_le_bytes(array(input)?), 0));
                    Ok(())
                })
            }
            (Leaf::I128, Values::Decimal(values)) => {
                each(inputs, at, keep, values, |column, input| {
                    column.append_value(i256::from_i128(i128::from_le_bytes(array(input)?)));
                    Ok(())
                })
            }
            (Leaf::Compact(width), Values::UInt8(values)) => {
                each(inputs, at, keep, values, |column, input| {
                    column.append_value(narrow(compact(width, input)?));
                    Ok(())
                })
            }
            (Leaf::Compact(width), Values::UInt16(values)) => {
                each(inputs, at, keep, values, |column, input| {
                    column.append_value(narrow(compact(width, input)?));
                    Ok(())
                })
            }
            (Leaf::Compact(width), Values::UInt32(values)) => {
                each(inputs, at, keep, values, |column, input| {
                    column.append_value(narrow(compact(width, input)?));
                    Ok(())
                })
            }
            (Leaf::Compact(width), Values::UInt64(values)) => {
                each(inputs, at, keep, values, |column, input| {
                    column.append_value(narrow(compact(width, input)?));
                    Ok(())
                })
            }
            (Leaf::Compact(width), Values::Decimal(values)) => {
                each(inputs, at, keep, values, |column, input| {
                    column.append_value(i256::from_parts(compact(width, input)?, 0));
                    Ok(())
                })
            }
            (Leaf::Str | Leaf::Char | Leaf::Bytes(_), Values::Views(values)) => {
                each(inputs, at, keep, values.as_mut(), |column, input| {
                    column.write(leaf, input, admit)
                })
            }
            (Leaf::Char, Values::Utf8(values)) => {
                each(inputs, at, keep, values, |column, input| {
                    let code = u32::decode(input)?;
                    let char = char::from_u32(code).ok_or(DecodeError::InvalidChar { code })?;
                    extent(ty, column.values_slice().len(), to_u64(char.len_utf8()))?;
                    column.append_value(char.encode_utf8(&mut [0_u8; CHAR_UTF8_BYTES]));
                    Ok(())
                })
            }
            (Leaf::Str, Values::Utf8(values)) => each(inputs, at, keep, values, |column, input| {
                let length = Compact::<u32>::decode(input)?.0;
                let text = if length == 0 {
                    ""
                } else {
                    let bytes = take(input, to_usize(length))?;
                    extent(ty, column.values_slice().len(), u64::from(length))?;
                    core::str::from_utf8(bytes)?
                };
                column.append_value(text);
                Ok(())
            }),
            (Leaf::Wide { codec }, Values::Fixed(values)) => {
                each(inputs, at, keep, values, |column, input| {
                    let mut value = if codec {
                        array::<WIDE_BYTES>(input)?
                    } else {
                        <[u8; WIDE_BYTES]>::try_from(take(input, WIDE_BYTES)?)
                            .expect("a wide integer has 32 bytes")
                    };
                    value.reverse();
                    column.append_value(value).expect("a wide column is 32 bytes wide");
                    Ok(())
                })
            }
            (Leaf::Bytes(Some(length @ 1..)), Values::Fixed(values)) => {
                each(inputs, at, keep, values, |column, input| {
                    column
                        .append_value(take(input, to_usize(length))?)
                        .expect("a fixed byte column is as wide as its length");
                    Ok(())
                })
            }
            (Leaf::Bytes(length), Values::Binary(values)) => {
                each(inputs, at, keep, values, |column, input| {
                    let length = match length {
                        Some(length) => length,
                        None => Compact::<u32>::decode(input)?.0,
                    };
                    let bytes = take(input, to_usize(length))?;
                    extent(ty, column.values_slice().len(), to_u64(bytes.len()))?;
                    column.append_value(bytes);
                    Ok(())
                })
            }
            // reason: each leaf's column type follows from the same mapping.
            _ => unreachable!("leaf column"),
        }
        .map_err(|(position, error)| program.refusal(Some(node), position, error))
    }

    fn bits(
        &mut self,
        node: u32,
        ty: Option<u32>,
        format: Format,
        at: usize,
        input: &mut &[u8],
    ) -> Result<(), DecodeError> {
        let bits = scale_bits::scale::decode_using_format_from(input, format)?;
        let end = bits.encoded_size();
        let encoded = input.get(..end).ok_or(DecodeError::UnexpectedEnd)?;
        padding(encoded, bits.len(), format, ty)?;
        let child = first_child(entry(&self.program.nodes, node));
        let Values::List { offsets: written, nulls: _ } = self.column(node, at)? else {
            unreachable!("bit list column")
        };
        let start = last_offset(written);
        extent(ty, start, to_u64(bits.len()))?;
        admission::rows(self.admit, &DataType::Boolean, bits.len())?;
        let count = bits.len();
        let Values::Boolean(values) = self.column(child, start)? else {
            unreachable!("bit column")
        };
        for bit in bits {
            values.append_value(bit?);
        }
        let Values::List { offsets, nulls } = self.column(node, at)? else {
            unreachable!("bit list column")
        };
        offsets.push(to_offset(start + count));
        nulls.append_non_null();
        *input = input.get(end..).expect("the encoding lies within its input");
        Ok(())
    }

    fn skip(&mut self, skip: Skip, input: &mut &[u8], depth: Depth) -> Result<(), DecodeError> {
        match skip {
            Skip::Bytes { size, exact } => self.bump(size, exact, input, depth),
            Skip::Walk(walk) => self.walk::<false>(walk, input, depth),
        }
    }

    /// Passes a fixed-size region; a short input fails as its first incomplete leaf does.
    fn bump(
        &mut self,
        size: usize,
        exact: u32,
        input: &mut &[u8],
        depth: Depth,
    ) -> Result<(), DecodeError> {
        match input.get(size..) {
            Some(rest) => {
                *input = rest;
                Ok(())
            }
            None => {
                self.skip(Skip::Walk(exact), input, depth)?;
                unreachable!("a region longer than its input fails its leaves' walk")
            }
        }
    }

    fn walk<const CUT: bool>(
        &mut self,
        start: u32,
        input: &mut &[u8],
        nesting: Depth,
    ) -> Result<(), DecodeError> {
        let mut next = Skip::Walk(start);
        self.advance::<CUT>(&mut next, input, nesting)
            .map_err(|error| self.program.walk_refusal(next, error))
    }

    /// Runs a layout with its innermost continuation in a local, and outer continuations in
    /// the decoder's admitted workspace. Passing and scanning use the native stack instead.
    #[expect(
        clippy::too_many_lines,
        reason = "one match over every walk, run as a loop on an explicit stack"
    )]
    fn advance<const CUT: bool>(
        &mut self,
        next: &mut Skip,
        input: &mut &[u8],
        nesting: Depth,
    ) -> Result<(), DecodeError> {
        let program = self.program;
        let checked = !CUT && (program.declared || self.checked);
        let mut active = None;
        let mut depth = 0;
        // Bound: take one layout step until no continuation remains. Fields and items
        // have counts, variants consume tags and recursive calls spend a depth level.
        loop {
            let mut entered = None;
            let child = match *next {
                Skip::Bytes { size, exact } => {
                    self.bump(size, exact, input, nesting)?;
                    None
                }
                Skip::Walk(walk) => match entry(&program.walks, walk) {
                    // A fixed region the input may be too short for.
                    Walk::Leaf { size, codec: false } => {
                        let Some(rest) = input.get(*size..) else {
                            return Err(DecodeError::UnexpectedEnd);
                        };
                        *input = rest;
                        None
                    }
                    // A codec leaf fails as the codec does.
                    Walk::Leaf { size, codec: true } => {
                        let Some(rest) = input.get(*size..) else { return Err(short()) };
                        *input = rest;
                        None
                    }
                    Walk::Bool => {
                        let _ = bool::decode(input)?;
                        None
                    }
                    Walk::Char => {
                        let code = u32::decode(input)?;
                        let _ = char::from_u32(code).ok_or(DecodeError::InvalidChar { code })?;
                        None
                    }
                    Walk::Prefixed { text } => {
                        let length = usize::try_from(small(Width::U32, input)?)
                            .expect("a compact of 32 bits fits a length");
                        let bytes = take(input, length)?;
                        if checked && *text {
                            let _ = core::str::from_utf8(bytes)?;
                        }
                        None
                    }
                    Walk::Compact(width) => {
                        let _ = small(*width, input)?;
                        None
                    }
                    Walk::Fields(fields) if !CUT => {
                        for &field in fields.iter() {
                            self.skip(field, input, nesting)?;
                        }
                        None
                    }
                    Walk::Fields(fields) => {
                        if fields.len() > 1 {
                            entered = Some(Entered { walk, position: 1 });
                        }
                        fields.first().copied()
                    }
                    Walk::Repeat { size, exact, length } => {
                        let item = Branch::Bytes { size: *size, exact: *exact };
                        self.items(item, to_usize(*length), input, nesting)?;
                        None
                    }
                    Walk::Sequence { item, length } => {
                        let count = match length {
                            None => item_count(small(Width::U64, input)?)?,
                            Some(length) => to_usize(*length),
                        };
                        admission::reserve(self.admit, count)?;
                        if !CUT || matches!(item, Branch::Bytes { size: _, exact: _ }) {
                            self.items(*item, count, input, nesting)?;
                            None
                        } else if count == 0 {
                            None
                        } else {
                            entered = count
                                .checked_sub(1)
                                .filter(|position| *position > 0)
                                .map(|position| Entered { walk, position });
                            Some(item.skip())
                        }
                    }
                    Walk::Variant { positions: _, arms: _ } => self.select(walk, input, nesting)?,
                    Walk::Bits(format) => {
                        let bits = scale_bits::scale::decode_using_format_from(input, *format)?;
                        let count = bits.len();
                        let encoded = take(input, bits.encoded_size())?;
                        if checked {
                            padding(encoded, count, *format, None)?;
                        }
                        None
                    }
                    Walk::Nested { recursive, inner } => {
                        self.nested(*recursive, *inner, input, nesting)?;
                        None
                    }
                    Walk::Report { ty, inner, compact } => {
                        self.reported(*ty, *inner, *compact, input, nesting)?
                    }
                    Walk::Mark { scratch, inner } if !CUT => {
                        self.skip(*inner, input, nesting)?;
                        entry_mut(self.scratch, *scratch).marks.push(input.len());
                        None
                    }
                    Walk::Mark { inner, scratch: _ } => {
                        entered = Some(Entered { walk, position: 0 });
                        Some(*inner)
                    }
                },
            };
            if let Some(child) = child {
                if let Some(inner) = entered
                    && let Some(outer) = active.replace(inner)
                {
                    *self.frames.get_mut(depth).expect("the frames hold the deepest cut") = outer;
                    depth += 1;
                }
                *next = child;
                continue;
            }
            // Bound: resume one continuation, popping marks until a child or the root.
            loop {
                let Some(mut resuming) = active else { return Ok(()) };
                let (upcoming, keep) = self.resume(&mut resuming, input);
                active = if keep {
                    Some(resuming)
                } else if depth > 0 {
                    depth -= 1;
                    Some(*self.frames.get(depth).expect("the frames hold the deepest cut"))
                } else {
                    None
                };
                if let Some(upcoming) = upcoming {
                    *next = upcoming;
                    break;
                }
            }
        }
    }

    /// Selects the branch of a variant layout, following variants nested directly in it: a fixed
    /// branch is passed over, and the walk of any other is returned for the caller to take.
    fn select(
        &mut self,
        start: u32,
        input: &mut &[u8],
        depth: Depth,
    ) -> Result<Option<Skip>, DecodeError> {
        let program = self.program;
        let mut selected = start;
        // Bound: each nested variant consumes a tag until a payload or end of input.
        loop {
            // reason: variant branches are classified when compiled.
            let Walk::Variant { positions, arms } = entry(&program.walks, selected) else {
                unreachable!("a directly nested variant layout")
            };
            let (_, position) = index(input, positions)
                .map_err(|error| program.walk_refusal(Skip::Walk(selected), error))?;
            if let Some(labels) = &mut self.labels
                && let Some(slot) = labels.iter_mut().find(|slot| slot.is_none())
            {
                *slot = Some(u8::try_from(position).expect("distinct indices fit a byte"));
            }
            match *arms.get(position).expect("a position names an arm") {
                Branch::Bytes { size, exact } => {
                    self.bump(size, exact, input, depth)?;
                    return Ok(None);
                }
                Branch::Walk(walk) => return Ok(Some(Skip::Walk(walk))),
                Branch::Variant(walk) => selected = walk,
                item @ Branch::Report(_) => {
                    self.items(item, 1, input, depth)?;
                    return Ok(None);
                }
            }
        }
    }

    /// Reports the range of a value of a type a scan reports, where this is a scan, around the
    /// walk of its `inner` layout; otherwise `inner` is returned for the caller to take.
    fn reported(
        &mut self,
        ty: u32,
        inner: Skip,
        compact: Option<Width>,
        input: &mut &[u8],
        depth: Depth,
    ) -> Result<Option<Skip>, DecodeError> {
        let Some(found) = &mut self.found else { return Ok(Some(inner)) };
        let start = found.length - input.len();
        let position = found
            .reports
            .push(ScannedMember { ty, range: start..start, compact, descendants: 0 }, self.admit)?;
        self.skip(inner, input, depth)?;
        // reason: a scan retains its reports throughout the value's walk.
        let retained = self.found.as_mut().expect("a scan retains its reports");
        let end = retained.length - input.len();
        retained.reports.finish(position, end);
        Ok(None)
    }

    fn resume(&mut self, entered: &mut Entered, input: &[u8]) -> (Option<Skip>, bool) {
        match entry(&self.program.walks, entered.walk) {
            Walk::Fields(fields) => {
                let child = *fields.get(entered.position).expect("a position names a field");
                entered.position += 1;
                (Some(child), entered.position < fields.len())
            }
            Walk::Sequence { item, length: _ } => {
                entered.position -= 1;
                (Some(item.skip()), entered.position > 0)
            }
            Walk::Mark { scratch, inner: _ } => {
                // The list admitted a mark per item before its cut began.
                entry_mut(self.scratch, *scratch).marks.push(input.len());
                (None, false)
            }
            // reason: walk enters continuations only for the composite layouts above.
            Walk::Leaf { size: _, codec: _ }
            | Walk::Repeat { size: _, exact: _, length: _ }
            | Walk::Bool
            | Walk::Char
            | Walk::Prefixed { text: _ }
            | Walk::Compact(_)
            | Walk::Variant { positions: _, arms: _ }
            | Walk::Bits(_)
            | Walk::Nested { recursive: _, inner: _ }
            | Walk::Report { ty: _, inner: _, compact: _ } => {
                unreachable!("only composite layouts have continuations")
            }
        }
    }

    /// Walks a value of a recursive type, one level of its depth and of the walk's `depth`. Only
    /// recursion nests walks without bound, so only it spends the walk's budget. A value deeper
    /// than its own type's bound is refused as such before the walk's budget is.
    fn nested(
        &mut self,
        recursive: u32,
        inner: Skip,
        input: &mut &[u8],
        depth: Depth,
    ) -> Result<(), DecodeError> {
        let below = depth.descend();
        self.enter(recursive)?;
        // A refused walk leaves the depth as it found it: a list's items are decoded in turn
        // after a walk refuses one.
        let walked = match below {
            Some(below) => self.skip(inner, input, below),
            None => Err(DecodeError::ValueTooDeep),
        };
        *entry_mut(self.depths, recursive) -= 1;
        walked
    }

    fn items(
        &mut self,
        item: Branch,
        count: usize,
        input: &mut &[u8],
        depth: Depth,
    ) -> Result<(), DecodeError> {
        if count == 0 {
            return Ok(());
        }
        match item {
            Branch::Bytes { size, exact } => self.fixed_items(size, exact, count, input, depth),
            Branch::Walk(walk) | Branch::Variant(walk) => {
                for _ in 0..count {
                    self.skip(Skip::Walk(walk), input, depth)?;
                }
                Ok(())
            }
            Branch::Report(walk) => {
                // reason: compilation classifies only reports of fixed regions here.
                let Walk::Report { ty, inner: Skip::Bytes { size, exact }, compact } =
                    entry(&self.program.walks, walk)
                else {
                    unreachable!("fixed-width report")
                };
                let (ty, size, exact) = (*ty, *size, *exact);
                let encoding = *compact;
                let Some(found) = &mut self.found else {
                    return self.fixed_items(size, exact, count, input, depth);
                };
                for _ in 0..count {
                    let Some(rest) = input.get(size..) else {
                        return self.bump(size, exact, input, depth);
                    };
                    let start = found.length - input.len();
                    let end = found.length - rest.len();
                    let _ = found.reports.push(
                        ScannedMember { ty, range: start..end, compact: encoding, descendants: 0 },
                        self.admit,
                    )?;
                    *input = rest;
                }
                Ok(())
            }
        }
    }

    /// Passes over `count` items of `size` bytes each.
    fn fixed_items(
        &mut self,
        size: usize,
        exact: u32,
        count: usize,
        input: &mut &[u8],
        depth: Depth,
    ) -> Result<(), DecodeError> {
        match size.checked_mul(count) {
            Some(total) if total <= input.len() => {
                *input = input.get(total..).expect("a total within the input");
                Ok(())
            }
            _ => {
                let whole = input.len() / size.max(1) * size;
                *input = input.get(whole..).expect("whole items within the input");
                self.bump(size, exact, input, depth)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use core::ops::ControlFlow;
    use std::collections::BTreeSet;
    use std::sync::Arc;

    use arrow::array::ArrayBuilder as _;
    use arrow::datatypes::DataType;
    use parity_scale_codec::{Decode as _, Encode};
    use scale_info::Registry;

    use crate::decode::DecodeError;
    use crate::decode::program::{Program, Values};
    use crate::memory::{Budget, Charge};
    use crate::schema::Schema;

    fn reported<T: scale_info::TypeInfo + 'static, E: scale_info::TypeInfo + 'static>()
    -> (Program, u32, u32) {
        let mut registry = Registry::new();
        let root = registry.register_type(&scale_info::meta_type::<T>()).id;
        let element = registry.register_type(&scale_info::meta_type::<E>()).id;
        let schema = Schema::try_new(
            crate::schema::tests::metadata(registry.into()),
            &crate::schema::tests::IDENTITY,
            &[("value", root)],
        )
        .unwrap();
        let program =
            Program::scanner(&schema, 0, &BTreeSet::from([root, element]), &mut Charge::default())
                .unwrap();
        (program, root, element)
    }

    #[test]
    fn an_option_at_the_call_root_selects_and_checks_both_indices() {
        use crate::decode::program::{Binding, SelectedArm, Selection};
        use crate::schema::OuterEnum;
        use crate::schema::declaration::{Arm, Tree, Wire};
        use arrow::array::AsArray as _;
        use arrow::datatypes::{Field, UInt8Type};

        let deep = Arm {
            index: 0,
            name: "Deep".into(),
            fields: vec![(None, Tree::Primitive(scale_info::TypeDefPrimitive::U8))],
        };
        let outer = Arc::new(Wire {
            root: Tree::Option(Box::new(Tree::Enum(vec![deep]))),
            definitions: Vec::new(),
        });
        let source =
            Binding { tree: &Tree::OuterCall, definitions: &[], outer: [Some(&outer), None] };
        let fields = ["pallet", "name"].map(|name| Field::new(name, DataType::Utf8View, true));
        let field = Arc::new(Field::new("call", DataType::Struct(Vec::from(fields).into()), false));
        let mut charge = Charge::default();
        let program =
            Program::declared(source, &Selection::new(Arc::clone(&field)), &mut charge).unwrap();
        let inputs: [&[u8]; 2] = [&[1, 0, 7], &[0]];
        for delimited in [false, true] {
            let mut rows = program.decoder(2, 0, &mut charge).unwrap();
            for input in inputs {
                rows = if delimited {
                    rows.append_outer(input, &mut charge).unwrap()
                } else {
                    let (next, rest) = rows.append(input, &mut charge).unwrap();
                    assert!(rest.is_empty());
                    next
                };
            }
            let column = rows.finish(&mut charge).unwrap();
            let labels = column.value().as_struct();
            assert_eq!(
                labels.column(0).as_string_view().iter().collect::<Vec<_>>(),
                [Some("Some"), Some("None")]
            );
            assert_eq!(
                labels.column(1).as_string_view().iter().collect::<Vec<_>>(),
                [Some("Deep"), None]
            );
            for input in [&[9][..], &[1], &[1, 9]] {
                let rows = program.decoder(1, 0, &mut charge).unwrap();
                let error = if delimited {
                    rows.append_outer(input, &mut charge).unwrap_err()
                } else {
                    rows.append(input, &mut charge).unwrap_err()
                };
                let DecodeError::Column { field: target, position: 0, source } = error else {
                    panic!("{error:?}");
                };
                assert!(Arc::ptr_eq(&field, &target));
                if input == [1] {
                    assert!(matches!(*source, DecodeError::UnexpectedEnd));
                } else {
                    assert!(matches!(*source, DecodeError::UnknownVariant { index: 9 }));
                }
            }
        }
        let selection = Selection::new(Arc::new(Field::new("deep", DataType::UInt8, true)));
        let selected = SelectedArm::new(
            &[Some(outer), None],
            OuterEnum::Call,
            "Some",
            "Deep",
            &selection,
            &mut charge,
        )
        .unwrap();
        let mut rows = selected.decoder(2, 0, &mut charge).unwrap();
        for input in inputs {
            rows = selected.append(rows, input, &mut charge).unwrap();
        }
        let column = rows.finish(&mut charge).unwrap();
        assert_eq!(
            column.value().as_primitive::<UInt8Type>().iter().collect::<Vec<_>>(),
            [Some(7), None]
        );
    }

    #[test]
    fn delimited_headers_refuse_at_the_call_column() {
        use crate::decode::program::{Binding, Selection};
        use crate::schema::declaration::{Arm, Tree, Wire};

        let outer = Arc::new(Wire {
            root: Tree::Enum(vec![Arm {
                index: 2,
                name: "Second".into(),
                fields: vec![(None, Tree::Option(Box::new(Tree::Record(Vec::new()))))],
            }]),
            definitions: Vec::new(),
        });
        let source =
            Binding { tree: &Tree::OuterCall, definitions: &[], outer: [Some(&outer), None] };
        let name = arrow::datatypes::Field::new("name", DataType::Utf8View, true);
        let field = Arc::new(arrow::datatypes::Field::new(
            "call",
            DataType::Struct(vec![name].into()),
            false,
        ));
        let mut charge = Charge::default();
        let program =
            Program::declared(source, &Selection::new(Arc::clone(&field)), &mut charge).unwrap();
        for input in [&[2][..], &[2, 9]] {
            let rows = program.decoder(2, 0, &mut charge).unwrap();
            let rows = rows.append_outer(&[2, 0], &mut charge).unwrap();
            let error = rows.append_outer(input, &mut charge).unwrap_err();
            let DecodeError::Column { field: target, position: 1, source } = error else {
                panic!("{error:?}");
            };
            assert!(Arc::ptr_eq(&field, &target));
            if input.len() == 1 {
                assert!(matches!(*source, DecodeError::UnexpectedEnd));
            } else {
                assert!(matches!(*source, DecodeError::UnknownVariant { index: 9 }));
            }
        }
    }

    #[test]
    fn long_column_names_admit_their_backing_block_before_append() {
        let Values::Names(mut names) = Values::new(&DataType::Utf8View, 1, 0) else {
            unreachable!("a text view uses distinct names");
        };
        let mut limit = Arc::new(Budget::new(128).unwrap());
        let mut charge = limit.charge(0).unwrap();
        let name = "return_to_ledger_with_a_wide_name";
        let error = names.insert(1, 0, name, &mut charge).unwrap_err();
        assert!(matches!(error, DecodeError::InsufficientMemory { requested: _ }));
        assert_eq!(names.distinct.len(), 0);
        drop(charge);
        let limit = Arc::get_mut(&mut limit).unwrap();
        assert_eq!(limit.remaining(), limit.limit());

        let mut admitted = Charge::default();
        assert_eq!(names.insert(1, 0, name, &mut admitted).unwrap(), 0);
        let values = names.distinct.finish();
        assert_eq!(values.value(0), name);
        assert!(admitted.bytes() >= values.data_buffers()[0].capacity());
    }

    fn check<T: scale_info::TypeInfo + Encode + 'static, E: scale_info::TypeInfo + 'static>(
        value: T,
        count: usize,
        width: usize,
    ) {
        let (program, root, element) = reported::<T, E>();
        let encoded = value.encode();
        let prefix = encoded.len() - count * width;
        let mut expected = vec![(root, 0..encoded.len())];
        expected.extend(
            (0..count).map(|index| (element, prefix + index * width..prefix + (index + 1) * width)),
        );
        let mut bytes = encoded.clone();
        bytes.push(0xAF);
        let mut input = bytes.as_slice();
        let mut calls = 0;
        let _ = program
            .scan::<(), _>(&mut input, 1, &mut Charge::default(), |_, value, reports| {
                assert_eq!(value, encoded);
                assert_eq!(reports, expected);
                calls += 1;
                ControlFlow::Continue(())
            })
            .unwrap();
        assert_eq!(calls, 1);
        assert_eq!(input, [0xAF]);
    }
    #[test]
    fn reported_fixed_leaf_batches_report_each_item() {
        check::<_, u8>(Vec::<u8>::new(), 0, 1);
        check::<_, u8>(vec![5_u8], 1, 1);
        check::<_, u8>(vec![5_u8; 64], 64, 1);
        check::<_, u16>([7_u16; 32], 32, 2);
        check::<_, ()>(vec![(); 64], 64, 0);
    }

    #[test]
    fn reported_fixed_leaf_batches_preserve_validation_and_short_inputs() {
        let (program, _, _) = reported::<[bool; 3], bool>();
        let encoded = [0, 2, 0];
        let mut input = encoded.as_slice();
        let error = program
            .scan::<(), _>(&mut input, 1, &mut Charge::default(), |_, _, _| {
                panic!("invalid boolean was reported")
            })
            .unwrap_err();
        assert!(
            matches!(error, DecodeError::Decode(source) if source == bool::decode(&mut &encoded[1..]).unwrap_err())
        );
        assert_eq!(input, &encoded[2..]);

        let (program, _, _) = reported::<[u16; 4], u16>();
        let encoded = [7_u16; 4].encode();
        for end in 0..encoded.len() {
            let mut input = &encoded[..end];
            let error = program
                .scan::<(), _>(&mut input, 1, &mut Charge::default(), |_, _, _| {
                    panic!("short array was reported")
                })
                .unwrap_err();
            let expected = u16::decode(&mut &encoded[end - end % 2..end]).unwrap_err();
            assert!(matches!(error, DecodeError::Decode(source) if source == expected));
            assert_eq!(input, &encoded[end - end % 2..end]);
        }
    }
}
