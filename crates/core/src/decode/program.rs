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
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{
    Array as _, ArrayBuilder as _, ArrayRef, BinaryBuilder, BooleanBuilder, Decimal256Builder,
    FixedSizeBinaryBuilder, FixedSizeListArray, Int8Builder, Int16Builder, Int32Builder,
    Int64Builder, ListArray, NullBufferBuilder, PrimitiveBuilder, StringArray, StringBuilder,
    StructArray, UInt8Builder, UInt16Builder, UInt32Builder, UInt64Builder,
};
use arrow::buffer::{OffsetBuffer, ScalarBuffer};
use arrow::datatypes::{ArrowPrimitiveType, DataType, FieldRef, i256};
use parity_scale_codec::{Compact, Decode, Encode as _};
use scale_bits::scale::format::Format;
use scale_info::TypeDefPrimitive;
use scale_type_resolver::{BitsOrderFormat, BitsStoreFormat};
use shukuzo_kernel::limits::Depth;

use crate::decode::program::declared::{Binding, OuterLink, Report, Selection};
use crate::decode::{self, Column, DecodeError, admission};
use crate::memory::{Charge, MemoryError};

pub mod bytes;
pub mod declared;
pub mod walk;

/// The largest value of a compact in its one-byte mode.
const MAX_COMPACT_SINGLE: u32 = 0b0011_1111;

/// The largest value of a compact in its two-byte mode.
const MAX_COMPACT_DOUBLE: u32 = 0b0011_1111_1111_1111;

mod lowered;

pub(crate) use lowered::{Branch, Skip, Span, Walk, Width};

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
    Wide,
    /// A 32-byte SDK account encoded in the chain's SS58 format.
    Account(crate::ss58::Format),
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
            TypeDefPrimitive::U256 | TypeDefPrimitive::I256 => Self::Wide,
        }
    }
}

impl Skip {
    pub(crate) const fn id(self) -> u32 {
        match self {
            Self::Bytes { size: _, exact } | Self::Walk(exact) => exact,
        }
    }
}

impl Branch {
    pub(crate) fn as_skip(self) -> Skip {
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

const _: () = assert!(size_of::<Entered>() == 16, "each list frame stores a walk and a position");

/// A resolved SDK `ModuleError` ready to write into `{pallet, name, value}`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedError {
    /// The declaring pallet's name.
    pub pallet: String,
    /// The declared error variant's name.
    pub name: String,
    /// The export-formatted payload, or `None` for a unit error or unselected `value`.
    pub value: Option<String>,
}

/// Byte width of an encoded SDK `sp_runtime::ModuleError` (`[pallet, error; 4]`).
pub const MODULE_ERROR_BYTES: usize = 5;

/// Whether a `ModuleError` resolution also formats the error's payload value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueMode {
    /// Omit the error's payload column.
    Omit,
    /// Format the error's payload when present.
    Include,
}

/// Resolves SDK `ModuleError` wire bytes at a row's execution block.
pub trait ErrorResolver: 'static {
    /// Resolves `[pallet_index, error[0], error[1], error[2], error[3]]` at `block`.
    fn resolve(
        &mut self,
        block: u32,
        bytes: [u8; MODULE_ERROR_BYTES],
        mode: ValueMode,
        admit: &mut Charge,
    ) -> Result<ResolvedError, DecodeError>;
}

pub(crate) enum Op {
    Skip(Skip),
    /// A value that is validated and written as null: an uninhabited type or a root selected away.
    Null {
        node: u32,
        skip: Skip,
    },
    Leaf {
        node: u32,
        leaf: Leaf,
    },
    Unit {
        node: u32,
    },
    Struct {
        node: u32,
        members: Box<[u32]>,
    },
    List(Sequence),
    Bits {
        node: u32,
        format: Format,
    },
    /// A root `Option`: `None` leaves the row null.
    Option {
        some: u32,
        scratch: u32,
    },
    Variant(Box<Variant>),
    /// The exact bytes of a recursive or outer value, with its selected names.
    Encoded(declared::outer::Encoded),
    /// An SDK `ModuleError` resolved against the error declarations at the row's execution block.
    ModuleError {
        node: u32,
        pallet: Option<u32>,
        name: Option<u32>,
        value: Option<u32>,
    },
}

impl Op {
    /// A nullable option shares the destination of its payload.
    fn destination(&self) -> Option<u32> {
        match self {
            Self::Encoded(value) => Some(value.node()),
            Self::ModuleError { node, pallet: _, name: _, value: _ }
            | Self::Leaf { node, leaf: _ }
            | Self::Unit { node }
            | Self::Bits { node, format: _ }
            | Self::Struct { node, members: _ }
            | Self::Null { node, skip: _ } => Some(*node),
            Self::List(list) => Some(list.node),
            Self::Variant(variant) => Some(variant.node),
            Self::Skip(_) | Self::Option { some: _, scratch: _ } => None,
        }
    }

    fn owned_bytes(&self) -> usize {
        match self {
            Self::Struct { members, node: _ } => size_of_val(members.as_ref()),
            Self::List(sequence) => {
                sequence.fixed.as_deref().map(decode::fixed::Fixed::owned_bytes).unwrap_or(0)
            }
            Self::Variant(variant) => {
                size_of_val(variant.as_ref())
                    + variant
                        .tag
                        .as_ref()
                        .map(|tag| tag.names.get_buffer_memory_size())
                        .unwrap_or(0)
                    + size_of_val(variant.arms.as_ref())
            }
            Self::Encoded(value) => value.owned_bytes(),
            Self::ModuleError { node: _, pallet: _, name: _, value: _ }
            | Self::Skip(_)
            | Self::Null { node: _, skip: _ }
            | Self::Leaf { node: _, leaf: _ }
            | Self::Unit { node: _ }
            | Self::Bits { node: _, format: _ }
            | Self::Option { some: _, scratch: _ } => 0,
        }
    }
}

pub(crate) struct Sequence {
    pub node: u32,
    pub item: u32,
    pub length: Option<u32>,
    /// How an item is passed over: the items of a batch are cut by it, at once where their
    /// layout is fixed, and decoded together.
    pub cut: Skip,
    /// The bytes admitted per item of a sequence, compiled from its item's columns.
    pub growth: Option<usize>,
    pub scratch: u32,
    pub fixed: Option<Box<decode::fixed::Fixed>>,
}

struct Tag {
    node: u32,
    names: StringArray,
}

pub(crate) struct Variant {
    node: u32,
    walk: u32,
    arms: Box<[Option<u32>]>,
    scratch: u32,
    tag: Option<Tag>,
    /// Whether every arm's fields write at most one leaf or validity per input: each arm then
    /// writes the inputs that chose it in place, rather than gathered copies of them.
    flat: bool,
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
    fn tags<'layout>(&self, layout: &'layout Layout) -> &'layout [u8] {
        let Walk::Variant(span) = entry(&layout.walks, self.walk) else {
            unreachable!("a variant refers to its own walk")
        };
        span_slice(&layout.arm_tags, *span)
    }

    fn count(&self) -> usize {
        self.arms.len()
    }

    fn arm(&self, position: usize) -> Option<u32> {
        *self.arms.get(position).expect("a position names an arm")
    }
}

impl Node {
    pub(crate) const fn children(&self) -> &[u32] {
        self.children.as_slice()
    }
}

/// A compiled decode of one declared root and selection. It holds no schema or registry: running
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
    ops: Vec<Op>,
    walks: Vec<Walk>,
    fields: Vec<Skip>,
    arm_tags: Vec<u8>,
    arm_branches: Vec<Branch>,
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
    /// Whether any selected op resolves an SDK `ModuleError`.
    uses_errors: bool,
    /// How the root type is passed over unselected.
    pass: Skip,
    allocation: Charge,
}

fn span_slice<T>(table: &[T], span: Span) -> &[T] {
    let range = span.range().expect("compiled span fits usize");
    table.get(range).expect("compiled span lies in table")
}

impl Layout {
    fn refusal(&self, node: Option<u32>, position: usize, source: DecodeError) -> DecodeError {
        if matches!(
            source,
            DecodeError::InsufficientMemory { requested: _ } | DecodeError::Memory(_)
        ) {
            return source;
        }
        if matches!(source, DecodeError::Column { field: _, position: _, source: _ }) {
            return source.remap(|_| position);
        }
        let field = match node {
            Some(node) => &entry(&self.nodes, node).field,
            None => &self.field,
        };
        DecodeError::Column { field: Arc::clone(field), position, source: Box::new(source) }
    }

    fn count_refusal(&self, node: u32, counts: &[usize], error: DecodeError) -> DecodeError {
        // A shared workspace has no single input owner.
        let mut owners = counts.iter().enumerate().filter(|&(_, count)| *count != 0);
        match (owners.next(), owners.next()) {
            (Some((position, _)), None) => self.refusal(Some(node), position, error),
            _ => error,
        }
    }

    /// The innermost selected field owns a failed instruction, even when its enclosing record
    /// reduced to the same walk. The caller supplies the position of this one input.
    fn walk_refusal(&self, step: Skip, source: DecodeError) -> DecodeError {
        if matches!(
            source,
            DecodeError::Column { field: _, position: _, source: _ }
                | DecodeError::InsufficientMemory { requested: _ }
                | DecodeError::Memory(_)
        ) {
            return source;
        }
        let walk = step.id();
        let Some(node) = self.nodes.iter().rposition(|node| node.walks.contains(&walk)) else {
            return source;
        };
        self.refusal(Some(to_id(node)), 0, source)
    }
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
    /// Compiles a wire declaration into the selected column.
    pub fn declared(
        source: &Binding<'_>,
        selection: &Selection,
        charge: &mut Charge,
    ) -> Result<Self, crate::schema::alignment::AlignmentError> {
        declared::compile(source, selection, None, OuterLink::Link, charge)
    }

    pub(crate) fn delimited(
        source: &Binding<'_>,
        selection: &Selection,
        charge: &mut Charge,
    ) -> Result<Self, crate::schema::alignment::AlignmentError> {
        declared::compile(source, selection, None, OuterLink::Delimited, charge)
    }

    /// Compiles a wire walk that reports each occurrence of the SDK account type.
    pub fn address(
        source: &Binding<'_>,
        charge: &mut Charge,
    ) -> Result<Self, crate::schema::alignment::AlignmentError> {
        let selection =
            Selection::new(Arc::new(arrow::datatypes::Field::new("address", DataType::Null, true)));
        declared::compile(source, &selection, Some(Report::Account), OuterLink::Link, charge)
    }

    /// Compiles a wire walk that validates one value without writing output columns.
    pub fn skip_declared(
        source: &Binding<'_>,
        charge: &mut Charge,
    ) -> Result<Self, crate::schema::alignment::AlignmentError> {
        let field = Arc::new(arrow::datatypes::Field::new("skip", DataType::Null, true));
        declared::compile(source, &Selection::new(field), None, OuterLink::Link, charge)
    }

    /// Compiles the local member reports and binds classes of the linked walks.
    pub fn reporting(
        source: &Binding<'_>,
        selection: &Selection,
        report: Report<'_>,
        charge: &mut Charge,
    ) -> Result<Self, crate::schema::alignment::AlignmentError> {
        declared::compile(source, selection, Some(report), OuterLink::Link, charge)
    }

    /// About the bytes this program holds: itself, its field and its op, walk and column tables.
    /// A holder of the program charges them for as long as it keeps it.
    pub fn retained_bytes(&self) -> usize {
        size_of::<Self>() + self.layout.field.size() + self.layout.bytes
    }

    /// Passes over one value of the root type, validated as an unselected value is.
    pub fn pass(&self, input: &mut &[u8], admit: &mut Charge) -> Result<(), DecodeError> {
        self.pass_value(input, admit)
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

    /// Whether decoding with this program resolves an SDK `ModuleError`.
    pub fn uses_errors(&self) -> bool {
        self.layout.uses_errors
    }

    /// A batch of `rows` values. The batch's workspace is admitted at once; rows past `rows`
    /// and lists' items are admitted as they are reached. The program itself is not charged.
    pub fn decoder<'program, 'input>(
        &'program self,
        rows: usize,
        admit: &mut Charge,
    ) -> Result<Decoder<'program, 'input>, DecodeError> {
        let layout = &self.layout;
        let workspace = [
            admission::multiply(layout.nodes.len(), size_of::<Option<Values>>())?,
            admission::multiply(layout.recursive, size_of::<usize>())?,
            admission::multiply(to_usize(layout.scratches), size_of::<Scratch<'_>>())?,
            admission::multiply(layout.frames, size_of::<Entered>())?,
        ];
        let mut total: usize = 0;
        for part in workspace {
            total = total.checked_add(part).ok_or(DecodeError::Memory(MemoryError::Overflow))?;
        }
        admission::reserve(admit, admission::multiply(total, 3)?)?;
        Ok(Decoder {
            program: layout,
            capacity: rows,
            rows: 0,
            columns: core::iter::repeat_with(|| None).take(self.layout.nodes.len()).collect(),
            depths: vec![0; self.layout.recursive],
            scratch: core::iter::repeat_with(Scratch::default)
                .take(to_usize(self.layout.scratches))
                .collect(),
            frames: vec![Entered::default(); self.layout.frames],
        })
    }

    /// The allocation follows the Arc layout.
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

    fn pass_value(&self, input: &mut &[u8], admit: &mut Charge) -> Result<(), DecodeError> {
        admission::vector::<usize>(admit, self.layout.recursive)?;
        Run {
            program: &self.layout,
            admit,
            capacity: 0,
            columns: &mut [],
            depths: &mut vec![0; self.layout.recursive],
            scratch: &mut [],
            frames: &mut [],
            calls: (&[], &[]),
            found: None,
            errors: None,
        }
        .skip(self.layout.pass, input, decode::NESTED_TYPES)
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
        for position in 0..count {
            let start = *input;
            reports.clear();
            Run {
                program: &self.layout,
                admit,
                capacity: 0,
                columns: &mut [],
                depths: &mut depths,
                scratch: &mut [],
                frames: &mut [],
                calls: (&[], &[]),
                found: Some(Found { reports: &mut reports, length: start.len() }),
                errors: None,
            }
            .skip(self.layout.pass, input, decode::NESTED_TYPES)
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

pub(crate) struct Compiler<Source> {
    schema: Source,
    ops: Vec<Op>,
    walks: Vec<Walk>,
    fields: Vec<Skip>,
    arm_tags: Vec<u8>,
    arm_branches: Vec<Branch>,
    nodes: Vec<Node>,
    scratches: u32,
    intern: Option<BTreeMap<Vec<u8>, u32>>,
}

/// The members of a Struct field.
fn members(field: &FieldRef) -> &arrow::datatypes::Fields {
    let DataType::Struct(fields) = field.data_type() else {
        // reason: declared structs and enums map to Struct.
        unreachable!("accepted Struct mapping")
    };
    fields
}

/// The position among `parent`'s children of its last child, where that child has the type of
/// `field`.
fn sibling_like(nodes: &[Node], parent: u32, field: &FieldRef) -> Option<u32> {
    let siblings = &entry(nodes, parent).children;
    let last = entry(nodes, *siblings.last()?);
    if last.field.data_type() == field.data_type() { Some(to_id(siblings.len() - 1)) } else { None }
}

impl<Source> Compiler<Source> {
    fn new(schema: Source) -> Self {
        Self {
            schema,
            ops: Vec::new(),
            walks: Vec::new(),
            fields: Vec::new(),
            arm_tags: Vec::new(),
            arm_branches: Vec::new(),
            nodes: Vec::new(),
            scratches: 0,
            intern: None,
        }
    }

    fn finish(self, field: FieldRef, root: u32, pass: Skip, recursive: usize) -> Program {
        let frames = continuations(&self.walks, &self.fields, &self.arm_branches, &self.ops);
        let growth = admission::coefficient(field.data_type(), decode::ARROW);
        let uses_errors = self
            .ops
            .iter()
            .any(|op| matches!(op, Op::ModuleError { node: _, pallet: _, name: _, value: _ }));
        let scratches = self.scratches;
        let bytes = size_of::<Layout>()
            + 2 * size_of::<usize>()
            + self.ops.capacity() * size_of::<Op>()
            + self.walks.capacity() * size_of::<Walk>()
            + self.fields.capacity() * size_of::<Skip>()
            + self.arm_tags.capacity()
            + self.arm_branches.capacity() * size_of::<Branch>()
            + self.nodes.capacity() * size_of::<Node>()
            + self.ops.iter().map(Op::owned_bytes).sum::<usize>()
            + self
                .nodes
                .iter()
                .map(|node| node.children.capacity() * size_of::<u32>())
                .sum::<usize>();
        let program = Layout {
            field,
            ops: self.ops,
            walks: self.walks,
            fields: self.fields,
            arm_tags: self.arm_tags,
            arm_branches: self.arm_branches,
            bytes,
            frames,
            nodes: self.nodes,
            root,
            growth,
            scratches,
            recursive,
            uses_errors,
            pass,
            allocation: Charge::default(),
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

    /// Whether `op` writes at most one leaf or validity per input: a variant arm of such fields
    /// writes the inputs that chose it in place.
    fn flat(&self, op: u32) -> bool {
        match entry(&self.ops, op) {
            Op::Skip(_)
            | Op::Null { node: _, skip: _ }
            | Op::Leaf { node: _, leaf: _ }
            | Op::Unit { node: _ } => true,
            Op::Struct { node: _, members: _ }
            | Op::List(_)
            | Op::Bits { node: _, format: _ }
            | Op::Option { some: _, scratch: _ }
            | Op::Variant(_)
            | Op::Encoded(_)
            | Op::ModuleError { node: _, pallet: _, name: _, value: _ } => false,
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
        let size = to_u64(size);
        let Skip::Walk(exact) = self.walk(Walk::Leaf { size, codec: false }) else {
            unreachable!("walk slot")
        };
        Skip::Bytes { size, exact }
    }

    /// A fixed-size leaf whose short input fails as the codec does.
    fn fixed_codec(&mut self, size: usize) -> Skip {
        let size = to_u64(size);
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
                let skips: Vec<_> = region.exacts.iter().map(|&exact| Skip::Walk(exact)).collect();
                Skip::Bytes { size: region.size, exact: self.push_fields(&skips).id() }
            }
        }
    }

    fn interned<F: FnOnce() -> Vec<u8>>(&mut self, key: F) -> Option<Skip> {
        let map = self.intern.as_mut()?;
        let key = key();
        if let Some(&id) = map.get(&key) {
            return Some(Skip::Walk(id));
        }
        let _ = map.insert(key, to_id(self.walks.len()));
        None
    }

    fn push_fields(&mut self, skips: &[Skip]) -> Skip {
        if let Some(hit) = self.interned(|| (1_u8, skips).encode()) {
            return hit;
        }
        let start = to_id(self.fields.len());
        self.fields.extend_from_slice(skips);
        self.raw_walk(Walk::Fields(Span { start, len: to_id(skips.len()) }))
    }

    fn push_variant(&mut self, tags: &[u8], branches: &[Branch]) -> Skip {
        if let Some(hit) = self.interned(|| (2_u8, tags, branches).encode()) {
            return hit;
        }
        let start = to_id(self.arm_tags.len());
        self.arm_tags.extend_from_slice(tags);
        self.arm_branches.extend_from_slice(branches);
        self.raw_walk(Walk::Variant(Span { start, len: to_id(tags.len()) }))
    }

    fn raw_walk(&mut self, walk: Walk) -> Skip {
        self.walks.push(walk);
        Skip::Walk(to_id(self.walks.len() - 1))
    }

    fn walk(&mut self, walk: Walk) -> Skip {
        if let Some(hit) = self.interned(|| (0_u8, &walk).encode()) {
            return hit;
        }
        self.raw_walk(walk)
    }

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

    fn repeat(&mut self, skip: Skip, length: Option<u32>) -> Skip {
        if let (Skip::Bytes { size, exact }, Some(length)) = (skip, length)
            && let Some(total) = size.checked_mul(u64::from(length))
            && usize::try_from(total).is_ok()
        {
            let Skip::Walk(repeated) = self.walk(Walk::Repeat { size, exact, length }) else {
                unreachable!("walk slot")
            };
            return Skip::Bytes { size: total, exact: repeated };
        }
        let item = self.branch(skip);
        let (length, fixed) = match length {
            Some(length) => (length, true),
            None => (0, false),
        };
        self.walk(Walk::Sequence { item, length, fixed })
    }

    fn branch(&self, skip: Skip) -> Branch {
        match skip {
            Skip::Walk(walk) if matches!(entry(&self.walks, walk), Walk::Variant(_)) => {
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
            Skip::Bytes { size, exact } => Branch::Bytes { size, exact },
            Skip::Walk(walk) => Branch::Walk(walk),
        }
    }

    fn add_field(&mut self, skip: Skip, region: &mut Region, skips: &mut Vec<Skip>) {
        let parts = match skip {
            Skip::Walk(walk) => match entry(&self.walks, walk) {
                Walk::Fields(span) if (1..=2).contains(&span.len) => {
                    let range = span.range().expect("compiled fields span fits usize");
                    let slice =
                        self.fields.get(range).expect("compiled fields span lies in fields");
                    let flat = slice.iter().all(|part| match *part {
                        Skip::Bytes { size: _, exact: _ } => true,
                        Skip::Walk(child) => !matches!(entry(&self.walks, child), Walk::Fields(_)),
                    });
                    if flat {
                        [slice.first().copied(), slice.get(1).copied()]
                    } else {
                        [Some(skip), None]
                    }
                }
                Walk::Fields(_)
                | Walk::Leaf { size: _, codec: _ }
                | Walk::Repeat { size: _, exact: _, length: _ }
                | Walk::Bool
                | Walk::Char
                | Walk::Prefixed { text: _ }
                | Walk::Compact(_)
                | Walk::Sequence { item: _, length: _, fixed: _ }
                | Walk::Variant(_)
                | Walk::Bits(_)
                | Walk::Nested { recursive: _, inner: _ }
                | Walk::Report { ty: _, inner: _, compact: _ } => [Some(skip), None],
            },
            Skip::Bytes { size: _, exact: _ } => [Some(skip), None],
        };
        for part in parts.into_iter().flatten() {
            self.gather(part, region, skips);
        }
    }

    fn end_fields(&mut self, region: &Region, skips: &mut Vec<Skip>) -> Skip {
        if !region.exacts.is_empty() {
            skips.push(self.joined(region));
        }
        match skips.as_slice() {
            [] => self.fixed(0),
            [skip] => *skip,
            all => self.push_fields(all),
        }
    }

    /// Adds a part of a field list to the region being gathered, or ends the region before it.
    fn gather(&mut self, skip: Skip, region: &mut Region, skips: &mut Vec<Skip>) {
        match skip {
            Skip::Bytes { size: 0, exact: _ } => {}
            Skip::Bytes { size, exact } => {
                if !region.extend(size, exact) {
                    skips.push(self.joined(region));
                    region.clear();
                    let _ = region.extend(size, exact);
                }
            }
            Skip::Walk(_) => {
                if !region.exacts.is_empty() {
                    skips.push(self.joined(region));
                    region.clear();
                }
                skips.push(skip);
            }
        }
    }
}

/// Outer continuations required by the deepest variable list cut. Walks are placed after
/// their parts; recursive placeholders become native nested walks, which need no continuation.
fn continuations(walks: &[Walk], fields: &[Skip], arm_branches: &[Branch], ops: &[Op]) -> usize {
    if !ops.iter().any(|op| cut_walk(op).is_some()) {
        return 0;
    }
    let mut depths: Vec<usize> = Vec::with_capacity(walks.len());
    for current in walks {
        let next = match current {
            Walk::Fields(span) => {
                let slice = fields
                    .get(span.range().expect("compiled fields span fits usize"))
                    .expect("compiled fields span lies in fields");
                slice
                    .iter()
                    .enumerate()
                    .map(|(index, &part)| {
                        cut_depth(&depths, part) + usize::from(index + 1 < slice.len())
                    })
                    .fold(0, usize::max)
            }
            Walk::Sequence { item, length, fixed }
                if !matches!(item, Branch::Bytes { size: _, exact: _ }) =>
            {
                cut_depth(&depths, item.as_skip())
                    + if *fixed { usize::from(*length > 1) } else { 1 }
            }
            Walk::Variant(span) => {
                let arms = arm_branches
                    .get(span.range().expect("compiled variant span fits usize"))
                    .expect("compiled variant span lies in branches");
                arms.iter()
                    .map(|&arm| match arm {
                        Branch::Bytes { size: _, exact: _ } => 0,
                        Branch::Walk(walk) | Branch::Variant(walk) | Branch::Report(walk) => {
                            *entry(&depths, walk)
                        }
                    })
                    .fold(0, usize::max)
            }
            Walk::Report { inner, ty: _, compact: _ } => cut_depth(&depths, *inner),
            Walk::Leaf { size: _, codec: _ }
            | Walk::Repeat { size: _, exact: _, length: _ }
            | Walk::Bool
            | Walk::Char
            | Walk::Prefixed { text: _ }
            | Walk::Compact(_)
            | Walk::Sequence { item: _, length: _, fixed: _ }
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
    size: u64,
    /// Each region's short-input walk, in order.
    exacts: Vec<u32>,
}

impl Region {
    fn clear(&mut self) {
        self.size = 0;
        self.exacts.clear();
    }

    /// Adds a region; `false` where the total size would exceed `usize`, which no input reaches,
    /// so the regions stay apart.
    fn extend(&mut self, size: u64, exact: u32) -> bool {
        let Some(total) = self.size.checked_add(size) else { return false };
        if usize::try_from(total).is_err() {
            return false;
        }
        self.size = total;
        self.exacts.push(exact);
        true
    }
}

fn fixed_len(size: u64) -> usize {
    usize::try_from(size).expect("admitted fixed size fits usize")
}

fn width(primitive: &TypeDefPrimitive) -> Width {
    match primitive {
        TypeDefPrimitive::U8 => Width::U8,
        TypeDefPrimitive::U16 => Width::U16,
        TypeDefPrimitive::U32 => Width::U32,
        TypeDefPrimitive::U64 => Width::U64,
        TypeDefPrimitive::U128 => Width::U128,
        // reason: a compact only wraps an unsigned integer or unit.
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
    Text(StringBuilder),
    Binary(BinaryBuilder),
    Struct(NullBufferBuilder),
    List { offsets: Vec<i32>, nulls: NullBufferBuilder },
    FixedList(NullBufferBuilder),
}

impl Values {
    fn new(data: &DataType, rows: usize) -> Self {
        #[expect(
            clippy::wildcard_enum_match_arm,
            reason = "declared schemas map SCALE to the Arrow types listed"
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
            DataType::Utf8 => Self::Text(StringBuilder::with_capacity(rows, 0)),
            DataType::Binary => Self::Binary(BinaryBuilder::with_capacity(rows, 0)),
            DataType::Struct(_) => Self::Struct(NullBufferBuilder::new(rows)),
            DataType::List(_) => {
                let mut offsets = Vec::with_capacity(rows + 1);
                offsets.push(0);
                Self::List { offsets, nulls: NullBufferBuilder::new(rows) }
            }
            DataType::FixedSizeList(_, _) => Self::FixedList(NullBufferBuilder::new(rows)),
            // reason: a Null node is never written; the rest are declared Arrow types.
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
            Self::Text(values) => values.len(),
            Self::Binary(values) => values.len(),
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
            | Self::Text(_)
            | Self::Binary(_) => unreachable!("struct or list column"),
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
            Self::Text(values) => values.append_nulls(count),
            Self::Binary(values) => values.append_nulls(count),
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
}

const _: () = assert!(
    size_of::<Scratch<'_>>() == size_of::<[Vec<usize>; 5]>(),
    "each decoder scratch holds five vector headers",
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
    column: &decode::fixed::Column,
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
    column: &decode::fixed::Column,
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
    column: &decode::fixed::Column,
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
    column: &decode::fixed::Column,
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

fn decimal<Integer: Decode>(
    values: &mut Decimal256Builder,
    input: &mut &[u8],
) -> Result<(), DecodeError>
where
    u128: From<Integer>,
{
    values.append_value(i256::from_parts(u128::from(Integer::decode(input)?), 0));
    Ok(())
}

/// A compact value at the width of the column it is written to.
fn narrow<T: TryFrom<u128>>(value: u128) -> T {
    let Ok(narrow) = T::try_from(value) else { unreachable!("a compact fits its column") };
    narrow
}

fn padding(encoded: &[u8], length: usize, format: Format) -> Result<(), DecodeError> {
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
            return Err(DecodeError::NonzeroPadding);
        }
    }
    Ok(())
}

fn extent(current: usize, additional: u64) -> Result<(), DecodeError> {
    let length = to_u64(current) + additional;
    if length > u64::from(i32::MAX.unsigned_abs()) {
        return Err(DecodeError::Extent { items: length });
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

fn option_index(input: &mut &[u8]) -> Result<usize, DecodeError> {
    let (&index, rest) = input.split_first().ok_or(DecodeError::UnexpectedEnd)?;
    if index > 1 {
        return Err(DecodeError::UnknownVariant { index });
    }
    *input = rest;
    Ok(usize::from(index))
}

fn list_owner(counts: &[usize], position: usize) -> usize {
    let mut end = 0;
    for (row, count) in counts.iter().enumerate() {
        end += count;
        if position < end {
            return row;
        }
    }
    unreachable!("the refused item belongs to an input list")
}

fn list_count(input: &mut &[u8]) -> Result<usize, DecodeError> {
    let count =
        u64::try_from(small(Width::U64, input)?).expect("a compact of 64 bits fits 64 bits");
    extent(0, count)?;
    item_count(u128::from(count))
}

/// Position of a SCALE variant tag in a sorted tag slice.
pub(crate) fn find_tag<T, F: Fn(&T) -> u8>(
    tags: &[T],
    tag: u8,
    key: F,
) -> Result<usize, DecodeError> {
    let at = usize::from(tag);
    if tags.get(at).map(&key) == Some(tag) {
        return Ok(at);
    }
    tags.binary_search_by_key(&tag, key)
        .map_err(|_missing| DecodeError::UnknownVariant { index: tag })
}

/// A variant's SCALE index and its position in declaration order.
fn index(input: &mut &[u8], tags: &[u8]) -> Result<usize, DecodeError> {
    let (&tag, rest) = input.split_first().ok_or(DecodeError::UnexpectedEnd)?;
    let position = find_tag(tags, tag, |value| *value)?;
    *input = rest;
    Ok(position)
}

/// A sequence's declared item count, refused where `usize` does not count it.
fn item_count(count: u128) -> Result<usize, DecodeError> {
    let Ok(count) = usize::try_from(count) else { return Err(DecodeError::LengthOverflow) };
    Ok(count)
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
        self,
        inputs: &mut [&'input [u8]],
        admit: &mut Charge,
    ) -> Result<Self, DecodeError> {
        self.extend_with(inputs, None, admit)
    }

    /// Like [`Self::extend`], supplying a block-bound resolver for any selected `ModuleError`.
    pub fn extend_with(
        mut self,
        inputs: &mut [&'input [u8]],
        errors: Option<(u32, &mut dyn ErrorResolver)>,
        admit: &mut Charge,
    ) -> Result<Self, DecodeError> {
        let (root, at) = (self.program.root, At::From(self.rows));
        self.grow_rows(inputs.len(), admit)?;
        self.run_with(admit, errors).op(root, inputs, at, decode::ARROW)?;
        Ok(self)
    }

    /// Appends a canonical SCALE value and returns its unconsumed input.
    pub fn append(
        self,
        input: &'input [u8],
        admit: &mut Charge,
    ) -> Result<(Self, &'input [u8]), DecodeError> {
        self.append_with(input, None, admit)
    }

    /// Like [`Self::append`], supplying a block-bound resolver for any selected `ModuleError`.
    pub fn append_with(
        self,
        input: &'input [u8],
        errors: Option<(u32, &mut dyn ErrorResolver)>,
        admit: &mut Charge,
    ) -> Result<(Self, &'input [u8]), DecodeError> {
        let mut inputs = [input];
        let decoder = self.extend_with(&mut inputs, errors, admit)?;
        Ok((decoder, inputs[0]))
    }

    /// Decodes the arguments of one scanned call. All positions refer to the same outer call.
    pub fn append_call(
        mut self,
        input: &'input [u8],
        origin: &[u8],
        reports: &[ScannedMember],
        errors: Option<(u32, &mut dyn ErrorResolver)>,
        admit: &mut Charge,
    ) -> Result<(Self, &'input [u8]), DecodeError> {
        let (root, at) = (self.program.root, At::From(self.rows));
        self.grow_rows(1, admit)?;
        let mut inputs = [input];
        let mut run = self.run_with(admit, errors);
        run.calls = (origin, reports);
        run.op(root, &mut inputs, at, decode::ARROW)?;
        Ok((self, inputs[0]))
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
            Op::Encoded(encoded) => encoded
                .delimited(&mut self.run(admit), value, at)
                .map_err(|error| program.refusal(Some(encoded.node()), at, error))?,
            Op::Null { node: _, skip: _ } => {}
            // reason: the caller appends only a root whose type maps as an outer enum.
            Op::Skip(_)
            | Op::Leaf { node: _, leaf: _ }
            | Op::Unit { node: _ }
            | Op::Struct { node: _, members: _ }
            | Op::List(_)
            | Op::Bits { node: _, format: _ }
            | Op::Option { some: _, scratch: _ }
            | Op::ModuleError { node: _, pallet: _, name: _, value: _ }
            | Op::Variant(_) => unreachable!("outer enum root"),
        }
        Ok(self)
    }

    /// The batch's arrays, each column extended with nulls to the batch's rows.
    pub fn finish(self, admit: &mut Charge) -> Result<Column<'program>, DecodeError> {
        let program = self.program;
        let mut columns = self.columns;
        let value = build(program, &mut columns, 0, self.rows, admit, decode::ARROW)?;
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

    fn run<'run>(&'run mut self, admit: &'run mut Charge) -> Run<'run, 'program, 'input> {
        self.run_with(admit, None)
    }

    fn run_with<'run>(
        &'run mut self,
        admit: &'run mut Charge,
        errors: Option<(u32, &'run mut dyn ErrorResolver)>,
    ) -> Run<'run, 'program, 'input> {
        Run {
            program: self.program,
            admit,
            capacity: self.capacity,
            columns: &mut self.columns,
            depths: &mut self.depths,
            scratch: &mut self.scratch,
            frames: &mut self.frames,
            calls: (&[], &[]),
            found: None,
            errors,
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
        Values::Text(mut values) => Arc::new(values.finish()),
        Values::Binary(mut values) => Arc::new(values.finish()),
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

pub(crate) struct Run<'run, 'program, 'input> {
    program: &'program Layout,
    admit: &'run mut Charge,
    capacity: usize,
    columns: &'run mut [Option<Values>],
    depths: &'run mut [usize],
    scratch: &'run mut [Scratch<'input>],
    /// Outer continuations of a list's cut; passing and scanning use the native stack.
    frames: &'run mut [Entered],
    /// The extrinsic's root call and the reports of its completed scan.
    calls: (&'run [u8], &'run [ScannedMember]),
    /// A scan's reports of the value it walks; a decode reports nothing.
    found: Option<Found<'run>>,
    /// Block-bound resolver for selected `sp_runtime::ModuleError` values.
    errors: Option<(u32, &'run mut dyn ErrorResolver)>,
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
        let len = match width {
            Width::U8 => 1,
            Width::U16 => 2,
            Width::U32 => 4,
            Width::U64 => 8,
            Width::U128 => 16,
        };
        Ok(integer.get(..len).expect("each compact width fits in the integer buffer"))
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
        self.charged_column(node, at).map(|(column, _)| column)
    }

    fn charged_column(
        &mut self,
        node: u32,
        at: usize,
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
            *slot = Some(Values::new(data, rows));
        }
        // reason: the slot was filled above.
        let values = slot.as_mut().expect("the slot was filled above");
        values.pad(at);
        Ok((values, self.admit))
    }

    fn module_error(
        &mut self,
        node: u32,
        pallet: Option<u32>,
        name: Option<u32>,
        value: Option<u32>,
        inputs: &mut [&'input [u8]],
        at: At<'_>,
    ) -> Result<(), DecodeError> {
        let program = self.program;
        let mode = if value.is_some() { ValueMode::Include } else { ValueMode::Omit };
        for (position, input) in inputs.iter_mut().enumerate() {
            let Some((bytes, rest)) = input.split_first_chunk::<MODULE_ERROR_BYTES>() else {
                return Err(program.refusal(Some(node), position, DecodeError::UnexpectedEnd));
            };
            *input = rest;
            let resolved = match self.errors.as_mut() {
                Some((block, resolver)) => resolver.resolve(*block, *bytes, mode, self.admit),
                None => Err(DecodeError::MissingDeclaration {
                    path: String::from("sp_runtime::ModuleError"),
                }),
            }
            .map_err(|error| program.refusal(Some(node), position, error))?;
            let row = at.row(position);
            self.valid(node, At::From(row), 1)
                .map_err(|error| program.refusal(Some(node), position, error))?;
            if let Some(target) = pallet {
                self.write_text(target, row, &resolved.pallet)
                    .map_err(|error| program.refusal(Some(node), position, error))?;
            }
            if let Some(target) = name {
                self.write_text(target, row, &resolved.name)
                    .map_err(|error| program.refusal(Some(node), position, error))?;
            }
            if let (Some(target), Some(text)) = (value, resolved.value) {
                self.write_text(target, row, &text)
                    .map_err(|error| program.refusal(Some(node), position, error))?;
            }
        }
        Ok(())
    }

    fn write_text(&mut self, node: u32, row: usize, text: &str) -> Result<(), DecodeError> {
        let (column, charge) = self.charged_column(node, row)?;
        let Values::Text(values) = column else { unreachable!("a label is text") };
        bytes::append(values, text, charge)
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
            operation @ (Op::Skip(skip) | Op::Null { node: _, skip }) => {
                self.skip_kept(*skip, operation, Every, inputs)
            }
            Op::Leaf { node, leaf } => self.leaf(*node, *leaf, inputs, at, Every),
            Op::Encoded(value) => {
                for (position, input) in inputs.iter_mut().enumerate() {
                    value
                        .read(self, input, at.row(position))
                        .map_err(|error| program.refusal(Some(value.node()), position, error))?;
                }
                Ok(())
            }
            &Op::ModuleError { node, pallet, name, value } => {
                self.module_error(node, pallet, name, value, inputs, at)
            }
            Op::Unit { node } => self.valid(*node, at, inputs.len()),
            Op::Struct { node, members } => {
                self.valid(*node, at, inputs.len())?;
                for &member in members.iter() {
                    self.op(member, inputs, at, below)?;
                }
                Ok(())
            }
            Op::List(list) => self.list(list, inputs, at, below),
            Op::Bits { node, format } => {
                for (index, input) in inputs.iter_mut().enumerate() {
                    self.bits(*node, *format, at.row(index), input)
                        .map_err(|error| program.refusal(Some(*node), index, error))?;
                }
                Ok(())
            }
            Op::Option { some, scratch } => {
                let mut lists = core::mem::take(entry_mut(self.scratch, *scratch));
                room(self.admit, &mut lists.choices, inputs.len())?;
                for (position, input) in inputs.iter_mut().enumerate() {
                    let choice = option_index(input).map_err(|error| {
                        program.refusal(entry(&program.ops, *some).destination(), position, error)
                    })?;
                    lists.choices.push(choice);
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
                let tags = variant.tags(program);
                let mut lists = core::mem::take(entry_mut(self.scratch, variant.scratch));
                room(self.admit, &mut lists.choices, inputs.len())?;
                let choices = &mut lists.choices;
                match &variant.tag {
                    Some(Tag { node, names }) => {
                        let (Values::Text(values), admit) =
                            self.charged_column(*node, at.row(0))?
                        else {
                            unreachable!("declared enum tags are text")
                        };

                        each(inputs, at, Every, values, |column, input| {
                            let position = index(input, tags)?;
                            bytes::append(column, names.value(position), admit)?;
                            choices.push(position);
                            Ok(())
                        })
                        .map_err(|(position, error)| {
                            program.refusal(Some(variant.node), position, error)
                        })?;
                    }
                    None => {
                        for (row, input) in inputs.iter_mut().enumerate() {
                            let position = index(input, tags)
                                .map_err(|error| program.refusal(Some(variant.node), row, error))?;
                            choices.push(position);
                        }
                    }
                }
                self.valid(variant.node, at, inputs.len())?;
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
            if let Some(field) = variant.arm(position) {
                match entry(&program.ops, field) {
                    Op::Leaf { node, leaf } => {
                        self.leaf(*node, *leaf, inputs, at, keep)?;
                    }
                    operation @ (Op::Skip(skip) | Op::Null { node: _, skip }) => {
                        self.skip_kept(*skip, operation, keep, inputs)?;
                    }
                    Op::Unit { node } => self.chosen_valid(*node, at, keep, inputs.len())?,
                    // reason: a variant is flat where its arms' fields are the ops above.
                    Op::Struct { node: _, members: _ }
                    | Op::List(_)
                    | Op::Bits { node: _, format: _ }
                    | Op::Option { some: _, scratch: _ }
                    | Op::Variant(_)
                    | Op::Encoded(_)
                    | Op::ModuleError { node: _, pallet: _, name: _, value: _ } => {
                        unreachable!("flat variant field")
                    }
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
                self.skip(skip, input, decode::NESTED_TYPES).map_err(|error| {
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

    /// Writes an arm's op for inputs that all chose it.
    fn arm(
        &mut self,
        field: Option<u32>,
        inputs: &mut [&'input [u8]],
        at: At<'_>,
        depth: Depth,
    ) -> Result<(), DecodeError> {
        if let Some(field) = field {
            self.op(field, inputs, at, depth)?;
        }
        Ok(())
    }

    fn fixed(
        &mut self,
        fixed: &decode::fixed::Fixed,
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
                Op::Leaf { node, leaf } => {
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
                        (Leaf::Wide, Values::Fixed(values)) => {
                            wide_values(values, &grouped, column);
                        }
                        (Leaf::Bytes(Some(1..)), Values::Fixed(values)) => {
                            fields(values, &grouped, column);
                        }
                        // reason: a fixed byte cut contains no compact, boolean or character validation.
                        _ => unreachable!("fixed byte column"),
                    }
                }
                Op::Unit { node: _ } => {}
                // reason: list selected only flat fixed columns from the compiled table.
                Op::Skip(_)
                | Op::Null { node: _, skip: _ }
                | Op::Struct { node: _, members: _ }
                | Op::List(_)
                | Op::Bits { node: _, format: _ }
                | Op::Option { some: _, scratch: _ }
                | Op::Variant(_)
                | Op::Encoded(_)
                | Op::ModuleError { node: _, pallet: _, name: _, value: _ } => {
                    unreachable!("flat fixed column")
                }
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
        let &Sequence { node, item, length, cut, growth, scratch, fixed: _ } = list;
        let fixed = list.fixed.as_deref();
        let mut lists = core::mem::take(entry_mut(self.scratch, scratch));
        room(self.admit, &mut lists.choices, inputs.len())?;
        let mut items: usize = 0;
        for (position, input) in inputs.iter_mut().enumerate() {
            let count = match length {
                None => list_count(input)
                    .map_err(|error| self.program.refusal(Some(node), position, error))?,
                Some(length) => to_usize(length),
            };
            let Some(total) = items.checked_add(count) else {
                return Err(self.program.refusal(
                    Some(node),
                    position,
                    DecodeError::LengthOverflow,
                ));
            };
            items = total;
            lists.choices.push(count);
        }
        let program = self.program;
        admission::reserve(self.admit, items)
            .map_err(|error| program.count_refusal(node, &lists.choices, error))?;
        // A sequence's items follow the column's items so far, as do an empty array's none; an
        // array's sit at its row's multiple, listed where the rows are.
        lists.rows.clear();
        let first = match length {
            Some(0) | None => {
                admission::grow(self.admit, growth, items)
                    .map_err(|error| program.count_refusal(node, &lists.choices, error))?;
                self.offsets(node, at, &lists.choices)?
            }
            Some(length @ 1..) => {
                self.valid(node, at, inputs.len())?;
                let length = to_usize(length);
                match at {
                    At::From(first) => first * length,
                    At::Each(rows) => {
                        room(self.admit, &mut lists.rows, items)
                            .map_err(|error| program.count_refusal(node, &lists.choices, error))?;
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
            Skip::Bytes { size: size @ 1.., exact: _ } => Some(fixed_len(size)),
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
        room(self.admit, &mut lists.cursors, items)
            .map_err(|error| program.count_refusal(node, &lists.choices, error))?;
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
                self.cut_varying(cut, inputs, &lists.choices, &mut lists.cursors)?;
            }
        }
        self.op(item, &mut lists.cursors, list_at, depth)
            .map_err(|error| error.remap(|position| list_owner(&lists.choices, position)))?;
        *entry_mut(self.scratch, scratch) = lists;
        Ok(())
    }

    fn cut_varying(
        &mut self,
        cut: Skip,
        inputs: &mut [&'input [u8]],
        counts: &[usize],
        cursors: &mut Vec<&'input [u8]>,
    ) -> Result<(), DecodeError> {
        // reason: the counts hold one item count for each input.
        for (row, (input, &count)) in inputs.iter_mut().zip(counts).enumerate() {
            for _ in 0..count {
                cursors.push(*input);
                if let Err(error) = self.cut_item(cut, input) {
                    return Err(error.remap(|_| row));
                }
            }
        }
        Ok(())
    }

    /// Appends the offsets of the lists of a sequence column, `counts` of items each, at the
    /// rows `at` names, and returns where its items begin.
    fn offsets(&mut self, node: u32, at: At<'_>, counts: &[usize]) -> Result<usize, DecodeError> {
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
                    extent(start, to_u64(count))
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
                    extent(start, to_u64(count))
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
            Skip::Bytes { size, exact } => self.bump(size, exact, input, decode::NESTED_TYPES),
            Skip::Walk(walk) => self.walk::<true>(walk, input, decode::NESTED_TYPES),
        }
    }

    fn enter(&mut self, recursive: u32) -> Result<(), DecodeError> {
        let depth = entry_mut(self.depths, recursive);
        if *depth > usize::from(crate::scale::MAX_RECURSION) {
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
        inputs: &mut [&'input [u8]],
        at: At<'_>,
        keep: K,
    ) -> Result<(), DecodeError> {
        let program = self.program;
        let (values, admit) = self.charged_column(node, at.row(0))?;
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
            (Leaf::Str, Values::Text(values)) => each(inputs, at, keep, values, |column, input| {
                let text = core::str::from_utf8(bytes::read(input)?)?;
                bytes::append(column, text, admit)
            }),
            (Leaf::Char, Values::Text(values)) => {
                each(inputs, at, keep, values, |column, input| {
                    let code = u32::decode(input)?;
                    let value = char::from_u32(code).ok_or(DecodeError::InvalidChar { code })?;
                    bytes::append(column, value.encode_utf8(&mut [0; char::MAX.len_utf8()]), admit)
                })
            }
            (Leaf::Account(format), Values::Text(values)) => {
                each(inputs, at, keep, values, |column, input| {
                    let raw = take(input, crate::ss58::ACCOUNT_BYTES)?;
                    let account = <&[u8; crate::ss58::ACCOUNT_BYTES]>::try_from(raw)
                        .expect("an account leaf reads 32 bytes");
                    bytes::append(
                        column,
                        format.encode(account, &mut [0; crate::ss58::MAX_TEXT]),
                        admit,
                    )
                })
            }
            (Leaf::Bytes(length), Values::Binary(values)) => {
                each(inputs, at, keep, values, |column, input| {
                    let value = match length {
                        Some(size) => take(input, to_usize(size))?,
                        None => bytes::read(input)?,
                    };
                    bytes::append(column, value, admit)
                })
            }
            (Leaf::Wide, Values::Fixed(values)) => {
                each(inputs, at, keep, values, |column, input| {
                    let mut value = <[u8; WIDE_BYTES]>::try_from(take(input, WIDE_BYTES)?)
                        .expect("a wide integer has 32 bytes");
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
            // reason: each leaf's column type follows from the same mapping.
            _ => unreachable!("leaf column"),
        }
        .map_err(|(position, error)| program.refusal(Some(node), position, error))
    }

    fn bits(
        &mut self,
        node: u32,
        format: Format,
        at: usize,
        input: &mut &[u8],
    ) -> Result<(), DecodeError> {
        let bits = scale_bits::scale::decode_using_format_from(input, format)?;
        let end = bits.encoded_size();
        let encoded = input.get(..end).ok_or(DecodeError::UnexpectedEnd)?;
        padding(encoded, bits.len(), format)?;
        let child = first_child(entry(&self.program.nodes, node));
        let Values::List { offsets: written, nulls: _ } = self.column(node, at)? else {
            unreachable!("bit list column")
        };
        let start = last_offset(written);
        extent(start, to_u64(bits.len()))?;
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
        size: u64,
        exact: u32,
        input: &mut &[u8],
        depth: Depth,
    ) -> Result<(), DecodeError> {
        match input.get(fixed_len(size)..) {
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
        let checked = !CUT;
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
                Skip::Walk(walk) => match entry(&self.program.walks, walk) {
                    // A fixed region the input may be too short for.
                    Walk::Leaf { size, codec: false } => {
                        let Some(rest) = input.get(fixed_len(*size)..) else {
                            return Err(DecodeError::UnexpectedEnd);
                        };
                        *input = rest;
                        None
                    }
                    // A codec leaf fails as the codec does.
                    Walk::Leaf { size, codec: true } => {
                        let Some(rest) = input.get(fixed_len(*size)..) else { return Err(short()) };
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
                    Walk::Fields(span) if !CUT => {
                        for &field in span_slice(&self.program.fields, *span) {
                            self.skip(field, input, nesting)?;
                        }
                        None
                    }
                    Walk::Fields(span) => {
                        let fields = span_slice(&self.program.fields, *span);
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
                    Walk::Sequence { item, length, fixed } => {
                        let count = if *fixed {
                            to_usize(*length)
                        } else {
                            item_count(small(Width::U64, input)?)?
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
                            Some(item.as_skip())
                        }
                    }
                    Walk::Variant(_) => self.select(walk, input, nesting)?,
                    Walk::Bits(format) => {
                        let format = format.0;
                        let bits = scale_bits::scale::decode_using_format_from(input, format)?;
                        let count = bits.len();
                        let encoded = take(input, bits.encoded_size())?;
                        if checked {
                            padding(encoded, count, format)?;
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
                let (upcoming, keep) = self.resume(&mut resuming);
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
            let Walk::Variant(span) = entry(&program.walks, selected) else {
                unreachable!("a directly nested variant layout")
            };
            let position = index(input, span_slice(&program.arm_tags, *span))
                .map_err(|error| program.walk_refusal(Skip::Walk(selected), error))?;
            match *span_slice(&program.arm_branches, *span)
                .get(position)
                .expect("a position names an arm")
            {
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
            .push(ScannedMember { ty, descendants: 0, range: start..start, compact }, self.admit)?;
        self.skip(inner, input, depth)?;
        // reason: a scan retains its reports throughout the value's walk.
        let retained = self.found.as_mut().expect("a scan retains its reports");
        let end = retained.length - input.len();
        retained.reports.finish(position, end);
        Ok(None)
    }

    fn resume(&self, entered: &mut Entered) -> (Option<Skip>, bool) {
        match entry(&self.program.walks, entered.walk) {
            Walk::Fields(span) => {
                let fields = span_slice(&self.program.fields, *span);
                let child = *fields.get(entered.position).expect("a position names a field");
                entered.position += 1;
                (Some(child), entered.position < fields.len())
            }
            Walk::Sequence { item, length: _, fixed: _ } => {
                entered.position -= 1;
                (Some(item.as_skip()), entered.position > 0)
            }
            // reason: walk enters continuations only for the composite layouts above.
            Walk::Leaf { size: _, codec: _ }
            | Walk::Repeat { size: _, exact: _, length: _ }
            | Walk::Bool
            | Walk::Char
            | Walk::Prefixed { text: _ }
            | Walk::Compact(_)
            | Walk::Variant(_)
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
                    let Some(rest) = input.get(fixed_len(size)..) else {
                        return self.bump(size, exact, input, depth);
                    };
                    let start = found.length - input.len();
                    let end = found.length - rest.len();
                    let _ = found.reports.push(
                        ScannedMember { ty, descendants: 0, range: start..end, compact: encoding },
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
        size: u64,
        exact: u32,
        count: usize,
        input: &mut &[u8],
        depth: Depth,
    ) -> Result<(), DecodeError> {
        let len = fixed_len(size);
        match len.checked_mul(count) {
            Some(total) if total <= input.len() => {
                *input = input.get(total..).expect("a total within the input");
                Ok(())
            }
            _ => {
                let whole = input.len() / len.max(1) * len;
                *input = input.get(whole..).expect("whole items within the input");
                self.bump(size, exact, input, depth)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use core::ops::ControlFlow;
    use std::sync::Arc;

    use arrow::array::AsArray as _;
    use arrow::datatypes::{DataType, Field, UInt8Type};
    use parity_scale_codec::{Decode as _, Encode};
    use scale_info::Registry;

    use crate::decode::DecodeError;
    use crate::decode::program::declared::{Binding, Report, Selection, Site};
    use crate::decode::program::walk::{self, Stored};
    use crate::decode::program::{Branch, Program, Skip, Walk, to_usize};
    use crate::memory::Charge;
    use crate::schema::OuterEnum;
    use crate::schema::declaration::{Arm, Runtime, Tree, Wire};

    fn store_outer(kind: OuterEnum, wire: &Wire<Tree>) -> Stored {
        let bytes = walk::encode(kind, wire, |_| Ok(Vec::new())).unwrap();
        Stored::read(&bytes, &mut Charge::default()).unwrap()
    }

    fn reported<T: scale_info::TypeInfo + 'static, E: scale_info::TypeInfo + 'static>()
    -> (Program, u32, u32) {
        let mut registry = Registry::new();
        let root = registry.register_type(&scale_info::meta_type::<T>()).id;
        let element = registry.register_type(&scale_info::meta_type::<E>()).id;
        let meta = crate::schema::tests::metadata(registry.into());
        let runtime = Runtime::read(&meta.1).unwrap();
        let root_wire = runtime.tree(root).unwrap();
        let element_wire = runtime.tree(element).unwrap();
        let selection = Selection::new(Arc::new(Field::new("scan", DataType::Null, true)));
        let mut select = |site: Site<'_>| {
            let Site::Local(site) = site else { return Ok(None) };
            if site.tree == &root_wire.root {
                Ok(Some(0))
            } else if site.tree == &element_wire.root {
                Ok(Some(1))
            } else {
                Ok(None)
            }
        };
        let program = Program::reporting(
            &(&root_wire).into(),
            &selection,
            Report::Members(&mut select),
            &mut Charge::default(),
        )
        .unwrap();
        (program, 0, 1)
    }

    #[test]
    fn an_option_at_the_call_root_selects_and_checks_both_indices() {
        let deep = Arm {
            index: 0,
            name: "Deep".into(),
            fields: vec![(None, Tree::Primitive(scale_info::TypeDefPrimitive::U8))],
        };
        let outer = store_outer(
            OuterEnum::Call,
            &Wire {
                root: Tree::Option(Box::new(Tree::Enum(vec![deep.clone()]))),
                definitions: Vec::new(),
            },
        );
        let source =
            Binding { tree: &Tree::OuterCall, definitions: &[], outer: [Some(&outer), None] };
        let fields = ["pallet", "name"].map(|name| Field::new(name, DataType::Utf8, true));
        let field = Arc::new(Field::new("call", DataType::Struct(Vec::from(fields).into()), false));
        let mut charge = Charge::default();
        let program =
            Program::declared(&source, &Selection::new(Arc::clone(&field)), &mut charge).unwrap();
        let inputs: [&[u8]; 2] = [&[1, 0, 7], &[0]];
        for delimited in [false, true] {
            let mut rows = program.decoder(2, &mut charge).unwrap();
            for input in inputs {
                rows = if delimited {
                    rows.append_outer(input, &mut charge).unwrap()
                } else {
                    let (next, rest) = rows.append(input, &mut charge).unwrap();
                    assert_eq!(rest, b"", "delimited {delimited}, input {input:?}");
                    next
                };
            }
            let column = rows.finish(&mut charge).unwrap();
            let labels = column.value().as_struct();
            assert_eq!(
                labels.column(0).as_string::<i32>().iter().collect::<Vec<_>>(),
                [Some("Some"), Some("None")]
            );
            assert_eq!(
                labels.column(1).as_string::<i32>().iter().collect::<Vec<_>>(),
                [Some("Deep"), None]
            );
            for input in [&[9][..], &[1], &[1, 9]] {
                let rows = program.decoder(1, &mut charge).unwrap();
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
        assert_eq!(outer.indices("Some", "Deep"), Some([1, 0]));
        let selection = Selection::new(Arc::new(Field::new("deep", DataType::UInt8, true)));
        let payload =
            Program::declared(&(&deep.fields[0].1).into(), &selection, &mut charge).unwrap();
        let mut rows = payload.decoder(2, &mut charge).unwrap();
        for input in inputs {
            if let Some(rest) = input.strip_prefix(&[1, 0]) {
                let (next, tail) = rows.append(rest, &mut charge).unwrap();
                assert_eq!(tail, b"");
                rows = next;
            } else {
                rows.append_null(&mut charge).unwrap();
            }
        }
        let column = rows.finish(&mut charge).unwrap();
        assert_eq!(
            column.value().as_primitive::<UInt8Type>().iter().collect::<Vec<_>>(),
            [Some(7), None]
        );
    }

    #[test]
    fn delimited_headers_refuse_at_the_call_column() {
        let outer = store_outer(
            OuterEnum::Call,
            &Wire {
                root: Tree::Enum(vec![Arm {
                    index: 2,
                    name: "Second".into(),
                    fields: vec![(None, Tree::Option(Box::new(Tree::Record(Vec::new()))))],
                }]),
                definitions: Vec::new(),
            },
        );
        let source =
            Binding { tree: &Tree::OuterCall, definitions: &[], outer: [Some(&outer), None] };
        let name = Field::new("name", DataType::Utf8, true);
        let field = Arc::new(Field::new("call", DataType::Struct(vec![name].into()), false));
        let mut charge = Charge::default();
        let program =
            Program::declared(&source, &Selection::new(Arc::clone(&field)), &mut charge).unwrap();
        for input in [&[2][..], &[2, 9]] {
            let rows = program.decoder(2, &mut charge).unwrap();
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
    fn stored_sequence_of_fixed_array_uses_fixed_branch() {
        let array = Tree::List {
            length: Some(4),
            element: Box::new(Tree::Primitive(scale_info::TypeDefPrimitive::U16)),
        };
        let outer = store_outer(
            OuterEnum::Call,
            &Wire {
                root: Tree::List { length: None, element: Box::new(array) },
                definitions: Vec::new(),
            },
        );
        let source =
            Binding { tree: &Tree::OuterCall, definitions: &[], outer: [Some(&outer), None] };
        let mut charge = Charge::default();
        let program = Program::skip_declared(&source, &mut charge).unwrap();
        let Walk::Nested { inner: Skip::Walk(root), recursive: _ } = program.layout.walks[0] else {
            panic!("linked outer root is nested");
        };
        assert!(matches!(
            program.layout.walks[to_usize(root)],
            Walk::Sequence { item: Branch::Bytes { size: 8, exact: _ }, length: 0, fixed: false }
        ));
        let encoded = vec![[1_u16, 2, 3, 4], [5, 6, 7, 8]].encode();
        let (mut input, mut short) = (encoded.as_slice(), &encoded[..encoded.len() - 1]);
        program.pass(&mut input, &mut charge).unwrap();
        assert_eq!(input, b"");
        assert!(matches!(
            program.pass(&mut short, &mut charge),
            Err(DecodeError::Column { field: _, position: _, source: _ })
        ));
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
        check::<_, u16>(Vec::<u16>::new(), 0, 2);
        check::<_, u16>(vec![5_u16], 1, 2);
        check::<_, u16>(vec![5_u16; 64], 64, 2);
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
        let cause = match &error {
            DecodeError::Column { source, field: _, position: _ } => source.as_ref(),
            other => other,
        };
        assert!(
            matches!(cause, DecodeError::Decode(source) if *source == bool::decode(&mut &encoded[1..]).unwrap_err())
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
            let cause = match &error {
                DecodeError::Column { source, field: _, position: _ } => source.as_ref(),
                other => other,
            };
            assert!(matches!(cause, DecodeError::Decode(source) if *source == expected));
            assert_eq!(input, &encoded[end - end % 2..end]);
        }
    }
}
