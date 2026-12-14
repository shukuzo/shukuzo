//! Aligns logical values and derives deterministic keys from portable declarations.

use core::num::NonZeroUsize;
use core::ops::ControlFlow;
use core::{error, fmt};
use std::borrow::Cow;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray as _, StringArray, StringViewArray, StructArray};
use arrow::datatypes::{DataType, Field, FieldRef, Fields, UInt8Type};
use parity_scale_codec::{Compact, Encode as _};
use scale_info::form::PortableForm;
use scale_info::{PortableRegistry, Type, TypeDef, TypeDefPrimitive};

use crate::decode::program::{Binding, Leaf as ProgramLeaf, Program, Selection};
use crate::decode::{DecodeError, Depth};
use crate::encode::{self, EncodeError};
use crate::memory::{Charge, MemoryError};
use crate::schema::declaration::{Bits, Tree};
use crate::schema::{ACCOUNT, Mapping, OuterEnum, Place, Schema, SchemaError};

mod project;

/// A 256-bit value takes 32 encoded bytes.
const WIDE_BYTES: usize = 32;
const WIRE_TAGS: usize = 256;

/// A portable root together with its own SCALE decoder.
#[derive(Debug)]
pub struct Declaration {
    root: Node,
    program: Program,
    #[expect(dead_code, reason = "the recipe stays charged until the declaration drops")]
    allocation: Charge,
}

impl Declaration {
    /// Selects a root already present in the schema's columns.
    pub fn try_new(schema: &Schema, column: usize) -> Result<Self, AlignmentError> {
        Self::new_charged(schema, column, &mut Charge::default())
    }

    /// Admits the recipe and reuses a warm decoder. Cold decoders for charged schema selections
    /// use the schema owner's budget. A cold decoder for a legacy schema uses the supplied
    /// budget and stays with the declaration and its domains.
    pub fn new_charged(
        schema: &Schema,
        column: usize,
        charge: &mut Charge,
    ) -> Result<Self, AlignmentError> {
        let (id, field) = schema.column(column)?;
        let mut allocation = charge.split(0);
        let root = Node::read(schema, *id, field, Place::Root, Depth::ROOT, &mut allocation)?;
        let program = match schema.charged_program(column, charge) {
            Ok(program) => program,
            Err(DecodeError::Memory(error)) => return Err(AlignmentError::Memory(error)),
            Err(error) => return Err(AlignmentError::Decode(error)),
        };
        Ok(Self { root, program, allocation })
    }

    /// Admits a member of a schema's mapped field tree, keeping its nested representation.
    pub fn try_from_member_charged(
        schema: &Schema,
        id: u32,
        field: &FieldRef,
        charge: &mut Charge,
    ) -> Result<Self, AlignmentError> {
        let mut allocation = charge.split(0);
        let root = Node::read(schema, id, field, Place::Member, Depth::ROOT, &mut allocation)?;
        let mut workspace = charge.split(0);
        Program::reserve_build(schema, id, field, &mut workspace)?;
        let program = Program::build_member(schema, &(id, Arc::clone(field)))
            .map_err(crate::decode::program::CompileError::decode)?
            .own_build(workspace);
        Ok(Self { root, program, allocation })
    }

    /// Projects an arbitrary portable type and admits its operation-local declaration.
    pub fn try_from_type_charged(
        schema: &Schema,
        name: &str,
        id: u32,
        charge: &mut Charge,
    ) -> Result<Self, AlignmentError> {
        let selected = schema.select_charged(name, id, charge)?;
        Self::new_charged(&selected, 0, charge)
    }

    /// Builds a declaration and its wire decoder directly from a bound declaration tree.
    pub fn bound(
        name: &str,
        source: Binding<'_>,
        charge: &mut Charge,
    ) -> Result<Self, AlignmentError> {
        let mut allocation = charge.split(0);
        let root = Node::read_bound(name, source.tree, Place::Root, Depth::ROOT, &mut allocation)?;
        let mut owner = FieldOwner { allocation: charge.split(0), projections: Vec::new() };
        let field = Arc::new(root.field(Depth::ROOT, &mut owner)?);
        let mut selection = Selection::new(field);
        let mut path = Vec::new();
        root.mark_reserved(&mut path, false, &mut selection);
        let program = Program::declared(source, &selection, charge)?;
        Ok(Self { root, program, allocation })
    }

    /// Describes two incompatible declarations at `path` for a refusal message, naming the
    /// wrapper when only wrapper identity separates them and `absent` when a path passes a
    /// non-record or missing member.
    pub fn describe_pair(
        before: &Self,
        after: &Self,
        path: &[String],
        charge: &mut Charge,
    ) -> Result<(String, String), AlignmentError> {
        let left = before.root.at_path(path);
        let right = after.root.at_path(path);
        match (left, right) {
            (Some(left), Some(right)) if left.wrappers != right.wrappers => {
                let left_text = match left.wrappers.last() {
                    Some(wrapper) => wrapper.clone(),
                    None => left.describe_type(charge)?,
                };
                let right_text = match right.wrappers.last() {
                    Some(wrapper) => wrapper.clone(),
                    None => right.describe_type(charge)?,
                };
                Ok((left_text, right_text))
            }
            (left, right) => Ok((
                match left {
                    Some(node) => node.describe_type(charge)?,
                    None => String::from("absent"),
                },
                match right {
                    Some(node) => node.describe_type(charge)?,
                    None => String::from("absent"),
                },
            )),
        }
    }

    /// Encodes a literal as this declaration stores it, retaining local compact encodings
    /// and enum indices. A value outside this declaration has no wire encoding.
    pub fn native_literal(
        &self,
        array: &dyn Array,
        row: usize,
        charge: &mut Charge,
    ) -> Result<Option<Vec<u8>>, AlignmentError> {
        self.root.literal(array, row, Input::NativeLiteral, charge)
    }
}

/// What prevents a declaration or value from entering an aligned domain.
#[derive(Debug)]
pub enum AlignmentError {
    /// An Arrow value cannot be converted to the chosen physical type.
    Arrow(Box<arrow::error::ArrowError>),
    /// The input does not decode under its declaration.
    Decode(DecodeError),
    /// The domain has no declarations.
    Empty,
    /// An Arrow value cannot be encoded under its local declaration.
    Encode(EncodeError),
    /// Two declarations have different logical types.
    Incompatible,
    /// Declarations disagree at a known named member.
    IncompatibleMember(String),
    /// The allocated output would exceed its admission.
    Memory(MemoryError),
    /// A declaration is nested more deeply than a portable schema can hold.
    Nesting,
    /// An occurrence that decoded under its own declaration is outside the chosen domain.
    OutsideDomain,
    /// The portable schema refused a selected type.
    Schema(SchemaError),
    /// The input has bytes after one complete value.
    UnexpectedTrailingBytes,
    /// Neither a caller nor a codec named a declaration of this domain.
    UnknownDeclaration,
}

impl AlignmentError {
    /// The declarations disagree, possibly at a named member.
    pub const fn is_incompatible(&self) -> bool {
        matches!(self, Self::Incompatible | Self::IncompatibleMember(_))
    }

    fn member(self, name: &str) -> Self {
        if let Self::IncompatibleMember(path) = self {
            Self::IncompatibleMember(format!("{name}.{path}"))
        } else if matches!(self, Self::Incompatible) {
            Self::IncompatibleMember(String::from(name))
        } else {
            self
        }
    }
}

impl fmt::Display for AlignmentError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => f.write_str("alignment requires at least one declaration"),
            Self::Incompatible => f.write_str("the declarations have different logical types"),
            Self::IncompatibleMember(member) => {
                write!(f, "the declarations of {member} have different logical types")
            }
            Self::UnknownDeclaration => f.write_str("the alignment has no such declaration"),
            Self::Nesting => f.write_str("the aligned type exceeds the schema nesting limit"),
            Self::Schema(error) => error.fmt(f),
            Self::Decode(error) => error.fmt(f),
            Self::UnexpectedTrailingBytes => f.write_str("bytes follow the declared value"),
            Self::Encode(error) => error.fmt(f),
            Self::Arrow(error) => error.fmt(f),
            Self::Memory(error) => error.fmt(f),
            Self::OutsideDomain => f.write_str("the occurrence is outside its aligned domain"),
        }
    }
}

impl error::Error for AlignmentError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::Schema(error) => Some(error),
            Self::Decode(error) => Some(error),
            Self::Encode(error) => Some(error),
            Self::Arrow(error) => Some(error.as_ref()),
            Self::Memory(error) => Some(error),
            Self::Empty
            | Self::Incompatible
            | Self::IncompatibleMember(_)
            | Self::UnknownDeclaration
            | Self::Nesting
            | Self::UnexpectedTrailingBytes
            | Self::OutsideDomain => None,
        }
    }
}

impl From<SchemaError> for AlignmentError {
    fn from(error: SchemaError) -> Self {
        Self::Schema(error)
    }
}

impl From<DecodeError> for AlignmentError {
    fn from(error: DecodeError) -> Self {
        Self::Decode(error)
    }
}

impl From<EncodeError> for AlignmentError {
    fn from(error: EncodeError) -> Self {
        Self::Encode(error)
    }
}

impl From<arrow::error::ArrowError> for AlignmentError {
    fn from(error: arrow::error::ArrowError) -> Self {
        Self::Arrow(Box::new(error))
    }
}

impl From<MemoryError> for AlignmentError {
    fn from(error: MemoryError) -> Self {
        Self::Memory(error)
    }
}

/// The logical type and deterministic key representation of ordered declarations.
#[derive(Debug)]
pub struct Domain {
    root: Node,
    field: FieldRef,
    sources: Vec<Source>,
    field_owner: Arc<FieldOwner>,
    #[expect(dead_code, reason = "the aligned nodes stay charged until the domain drops")]
    allocation: Charge,
}

/// Lifetime of an exported aligned Arrow field and the shared children it references.
#[derive(Debug)]
pub struct FieldOwner {
    allocation: Charge,
    projections: Vec<Arc<Charge>>,
}

impl FieldOwner {
    fn hold(&mut self, owner: Option<&Arc<Charge>>) -> Result<(), MemoryError> {
        if let Some(owner) = owner
            && !self.projections.iter().any(|prior| Arc::ptr_eq(owner, prior))
        {
            self.allocation.reserve(&mut self.projections, 1)?;
            self.projections.push(Arc::clone(owner));
        }
        Ok(())
    }
}

#[derive(Debug)]
struct Source {
    program: Program,
    native: bool,
}

const _: () = assert!(
    size_of::<Source>() <= 32,
    "a domain's declarations keep one shared program and a mode"
);

impl Domain {
    /// Aligns the complete declarations in their supplied order.
    pub fn try_new(declarations: &[Declaration]) -> Result<Self, AlignmentError> {
        Self::new_charged(declarations, &mut Charge::default())
    }

    /// The comparison domain across a change of local key encoding.
    pub fn across(
        older: &[Declaration],
        newer: &[Declaration],
        charge: &mut Charge,
    ) -> Result<Self, AlignmentError> {
        Self::build(older.iter().chain(newer), &[], charge)
    }

    /// The selection for compiling a bound declaration directly into this domain's column.
    pub fn selection(&self) -> Selection {
        let mut selection = Selection::new(Arc::clone(&self.field));
        let mut path = Vec::new();
        self.root.mark_reserved(&mut path, false, &mut selection);
        selection
    }

    /// Admits the aligned recipe, Arrow field tree, and sources before allocating them.
    /// Callers exporting the field use [`Self::field_with_owner`] to retain its reservation.
    /// Source codecs share the declarations' layouts without reserving them again.
    pub fn new_charged(
        declarations: &[Declaration],
        charge: &mut Charge,
    ) -> Result<Self, AlignmentError> {
        match Self::build(declarations.iter(), &[], charge) {
            Err(AlignmentError::IncompatibleMember(_)) => Err(AlignmentError::Incompatible),
            result => result,
        }
    }

    /// Aligns only the named members requested relative to the root. One empty path reads the
    /// entire root. A missing member stays absent in its declaration until a run supplies it.
    pub fn new_projected_charged(
        declarations: &[Declaration],
        paths: &[Vec<String>],
        charge: &mut Charge,
    ) -> Result<Self, AlignmentError> {
        Self::projected(declarations.iter(), paths, charge)
    }

    /// Tests which local declaration causes a reported projected disagreement.
    pub fn compare_projected(
        earlier: &Declaration,
        later: &Declaration,
        paths: &[Vec<String>],
        charge: &mut Charge,
    ) -> Result<(), AlignmentError> {
        Self::projected([earlier, later].into_iter(), paths, charge).map(drop)
    }

    /// The aligned Arrow field, with enum arms named by the declarations.
    pub const fn field(&self) -> &FieldRef {
        &self.field
    }

    /// Clones the aligned field with the reservation to keep when exporting it from the domain.
    pub fn field_with_owner(&self) -> (FieldRef, Arc<FieldOwner>) {
        (Arc::clone(&self.field), Arc::clone(&self.field_owner))
    }

    /// Projects decoded values into the Arrow field shared by the declarations.
    pub fn project(&self, values: &ArrayRef) -> Result<ArrayRef, AlignmentError> {
        self.project_as(values, &self.field)
    }

    /// Projects decoded values into a field selection of the aligned declaration.
    pub fn project_as(
        &self,
        values: &ArrayRef,
        selected: &Field,
    ) -> Result<ArrayRef, AlignmentError> {
        project::array(
            &self.root,
            selected,
            values,
            Depth::ROOT,
            &mut project::Projection::new(None),
        )
    }

    /// Projects decoded values, admitting any new arrays and conversion workspace beforehand.
    /// The caller holds the charge while it uses the result.
    pub fn project_as_charged(
        &self,
        values: &ArrayRef,
        selected: &Field,
        charge: &mut Charge,
    ) -> Result<ArrayRef, AlignmentError> {
        project::array(
            &self.root,
            selected,
            values,
            Depth::ROOT,
            &mut project::Projection::new(Some(charge)),
        )
    }

    /// Whether both domains admit the same values with the same encoded keys.
    pub fn same_encoding(&self, other: &Self) -> bool {
        self.root.same(&other.root, Depth::ROOT)
    }

    /// Decodes exactly one value of a local declaration and writes its aligned key.
    pub fn occurrence<'value>(
        &self,
        declaration: usize,
        bytes: &'value [u8],
        charge: &mut Charge,
    ) -> Result<Cow<'value, [u8]>, AlignmentError> {
        let source = self.sources.get(declaration).ok_or(AlignmentError::UnknownDeclaration)?;
        let mut workspace = charge.split(0);
        if source.native {
            let mut input = bytes;
            let scanned = source
                .program
                .scan(&mut input, 1, &mut workspace, |_, _, _| ControlFlow::<()>::Continue(()))?;
            assert_eq!(scanned, ControlFlow::Continue(()));
            if !input.is_empty() {
                return Err(AlignmentError::UnexpectedTrailingBytes);
            }
            return Ok(Cow::Borrowed(bytes));
        }
        let source = source.program.decoder(1, bytes.len(), &mut workspace)?;
        let (source, rest) = source.append(bytes, &mut workspace)?;
        if !rest.is_empty() {
            return Err(AlignmentError::UnexpectedTrailingBytes);
        }
        let source = source.finish(&mut workspace)?;
        let Some(key) = self.root.literal(source.value().as_ref(), 0, Input::Occurrence, charge)?
        else {
            return Err(AlignmentError::OutsideDomain);
        };
        Ok(Cow::Owned(key))
    }

    /// Encodes a typed literal. A well-typed value outside this domain has no key.
    pub fn literal(
        &self,
        array: &dyn Array,
        row: usize,
        charge: &mut Charge,
    ) -> Result<Option<Vec<u8>>, AlignmentError> {
        self.root.literal(array, row, Input::Literal, charge)
    }

    fn projected<'input, I: ExactSizeIterator<Item = &'input Declaration> + Clone>(
        declarations: I,
        paths: &[Vec<String>],
        charge: &mut Charge,
    ) -> Result<Self, AlignmentError> {
        let mut workspace = charge.split(0);
        let mut projected = Vec::new();
        workspace.reserve(&mut projected, paths.len())?;
        projected.extend(paths.iter().map(Vec::as_slice));
        Self::build(declarations, &projected, charge)
    }

    fn build<'input, I: Iterator<Item = &'input Declaration> + Clone>(
        declarations: I,
        paths: &[&[String]],
        charge: &mut Charge,
    ) -> Result<Self, AlignmentError> {
        let mut remaining = declarations.clone();
        let Some(first) = remaining.next() else { return Err(AlignmentError::Empty) };
        let mut allocation = charge.split(0);
        allocation.grow(first.root.recipe_bytes(Depth::ROOT, RecipeSize::Clone)?)?;
        let mut root = first.root.clone();
        let projected = !paths.is_empty() && paths.iter().all(|path| !path.is_empty());
        if projected {
            root.focus(paths, &mut allocation, Depth::ROOT)?;
            allocation.resize(root.recipe_bytes(Depth::ROOT, RecipeSize::Retained)?)?;
        }
        for declaration in remaining {
            allocation.grow(declaration.root.recipe_bytes(Depth::ROOT, RecipeSize::Clone)?)?;
            let mut next = declaration.root.clone();
            if projected {
                next.focus(paths, &mut allocation, Depth::ROOT)?;
            }
            root.merge(next, Depth::ROOT, &mut allocation)?;
            allocation.resize(root.recipe_bytes(Depth::ROOT, RecipeSize::Retained)?)?;
        }
        let mut field_owner = FieldOwner { allocation: charge.split(0), projections: Vec::new() };
        field_owner.allocation.grow(ARC_HEADER + size_of::<FieldOwner>())?;
        let field = Arc::new(root.field(Depth::ROOT, &mut field_owner)?);
        let mut sources = Vec::new();
        allocation.reserve(&mut sources, declarations.clone().count())?;
        sources.extend(declarations.map(|declaration| Source {
            program: declaration.program.clone(),
            native: declaration.root.native(Depth::ROOT)
                && root.same(&declaration.root, Depth::ROOT),
        }));
        Ok(Self { root, field, sources, field_owner: Arc::new(field_owner), allocation })
    }
}

#[derive(Clone, Copy)]
enum Input {
    Occurrence,
    Literal,
    NativeLiteral,
}

#[derive(Debug, Clone, Copy)]
enum RecipeSize {
    Clone,
    Retained,
}

impl RecipeSize {
    const fn elements(self, len: usize, capacity: usize) -> usize {
        match self {
            Self::Clone => len,
            Self::Retained => capacity,
        }
    }
}

#[derive(Debug, Clone)]
struct Node {
    field: FieldRef,
    owned_field: bool,
    flat: bool,
    wrappers: Vec<String>,
    kind: Kind,
    compact: bool,
    place: Place,
    identity: Option<Identity>,
}

#[derive(Debug, Clone)]
enum Kind {
    Leaf(Leaf),
    Unit,
    Record { members: Vec<Member>, names: Names },
    Enum(Vec<Arm>),
    List { item: Box<Node>, length: Option<u32> },
    Option(Box<Node>),
    Wide { signed: bool },
}

#[derive(Debug, Clone)]
enum Leaf {
    Legacy { schema: Arc<LeafSchema>, id: u32, number: Option<Integer> },
    Bound(BoundLeaf),
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum BoundLeaf {
    Primitive(TypeDefPrimitive),
    Account,
    ModuleError,
    Bytes(Option<u32>),
    Bits(Bits),
    Outer(OuterEnum),
    Recursive,
}

#[derive(Debug)]
struct LeafSchema {
    schema: Schema,
    #[expect(dead_code, reason = "the last leaf sharing this schema releases its charge")]
    allocation: Charge,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Integer {
    pub signed: bool,
    pub bytes: u8,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Identity {
    Account,
    Fixed { number: Integer, fractional: u8 },
}

#[derive(Debug, Clone)]
struct Member {
    node: Node,
    order: Appearance,
}

#[derive(Debug, Clone)]
struct Arm {
    tag: u64,
    payload: Node,
    order: Appearance,
}

#[derive(Debug, Clone, Copy)]
struct Appearance(usize);

impl Appearance {
    // An ordinal in a member or arm vector has room below both flags.
    const LATEST: usize = usize::MAX / 2 + 1;
    const MISSING: usize = Self::LATEST >> 1;

    const fn new(first: usize) -> Self {
        Self(first | Self::LATEST)
    }

    const fn first(self) -> usize {
        self.0 & !(Self::LATEST | Self::MISSING)
    }

    const fn is_latest(self) -> bool {
        self.0 & Self::LATEST != 0
    }

    const fn was_missing(self) -> bool {
        self.0 & Self::MISSING != 0
    }

    const fn mark_latest(&mut self) {
        self.0 |= Self::LATEST;
    }

    const fn mark_earlier(&mut self) {
        self.0 &= !Self::LATEST;
    }

    const fn mark_missing(&mut self) {
        self.0 |= Self::MISSING;
    }
}

const _: () = assert!(size_of::<Member>() <= 128, "a record member keeps a node and its presence");
const _: () = assert!(size_of::<Arm>() <= 128, "an enum arm keeps its node and tag");
const _: () = assert!(size_of::<Node>() <= 112, "a node keeps shared fields and an owned recipe");

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Names {
    Named,
    Positional(NonZeroUsize),
}

fn descend(depth: Depth) -> Result<Depth, AlignmentError> {
    depth.descend().ok_or(AlignmentError::Nesting)
}

const ARC_HEADER: usize = 2 * size_of::<usize>();

fn child_paths<'paths>(
    paths: &[&'paths [String]],
    name: &str,
    charge: &mut Charge,
) -> Result<Vec<&'paths [String]>, MemoryError> {
    let mut output = Vec::new();
    charge.reserve(&mut output, paths.len())?;
    for path in paths {
        if let [member, children @ ..] = *path
            && member == name
        {
            output.push(children);
        }
    }
    Ok(output)
}

fn metadata_bytes(field: &Field) -> usize {
    let metadata = field.metadata();
    if metadata.capacity() == 0 {
        return 0;
    }
    // Hash table slots, including controls and spare buckets. A cloned string keeps its text.
    2 * metadata.capacity() * (size_of::<(String, String)>() + 1)
        + metadata.iter().map(|(name, value)| name.capacity() + value.capacity()).sum::<usize>()
        + 16
}

fn field_bytes(field: &Field) -> usize {
    // The datatypes of portable fields only share their child fields when cloned.
    ARC_HEADER + size_of::<Field>() + field.name().len() + metadata_bytes(field)
}

fn fields(fields: Vec<FieldRef>, charge: &mut Charge) -> Result<Fields, MemoryError> {
    charge.grow(ARC_HEADER + size_of_val(fields.as_slice()))?;
    Ok(Fields::from(fields))
}

fn simple_field(
    name: &str,
    datatype: DataType,
    charge: &mut Charge,
) -> Result<FieldRef, MemoryError> {
    charge.grow(ARC_HEADER + size_of::<Field>() + name.len())?;
    Ok(Arc::new(Field::new(name, datatype, true)))
}

impl Node {
    fn read(
        schema: &Schema,
        id: u32,
        field: &FieldRef,
        place: Place,
        depth: Depth,
        charge: &mut Charge,
    ) -> Result<Self, AlignmentError> {
        let below = descend(depth)?;
        let ty = schema.registry().resolve(id).ok_or(SchemaError::UnknownType { ty: id })?;
        let mut wrappers = Vec::new();
        let identity = fixed_bits(schema.registry(), ty)
            .map(|bits| Identity::Fixed { number: bits.number, fractional: bits.fractional });
        let kind = if schema.recursive(id) {
            Kind::Leaf(Leaf::try_new(schema, id, field, None, charge)?)
        } else {
            let mapping = schema.mapping(id);
            let wrapper = Self::wrapper(schema, id, ty, field, place, below, charge)?;
            if let Some(node) = wrapper {
                return Ok(node);
            }
            match mapping {
                Mapping::Compact { target: _, unit: _ } | Mapping::Newtype(_) => {
                    unreachable!("wrappers have their own traversal")
                }
                Mapping::Primitive(TypeDefPrimitive::U256) => Kind::Wide { signed: false },
                Mapping::Primitive(TypeDefPrimitive::I256) => Kind::Wide { signed: true },
                Mapping::Primitive(primitive) => {
                    Kind::Leaf(Leaf::try_new(schema, id, field, integer(primitive), charge)?)
                }
                Mapping::Unit => Kind::Unit,
                Mapping::Struct(members) => {
                    let declared = if let TypeDef::Composite(record) = &ty.type_def {
                        Some(record.fields.as_slice())
                    } else {
                        None
                    };
                    record(schema, members, field, declared, below, charge)?
                }
                Mapping::Variant { variants, option: None, positions: _ } => {
                    let TypeDef::Variant(declared) = &ty.type_def else {
                        return Err(AlignmentError::Incompatible);
                    };
                    Kind::Enum(read_arms(schema, field, declared, variants, below, charge)?)
                }
                Mapping::Bytes { element: _, length: _ } => {
                    if let Some(name) = ty.path.segments.last() {
                        charge.reserve(&mut wrappers, 1)?;
                        charge.grow(name.len())?;
                        wrappers.push(name.clone());
                    }
                    Kind::Leaf(Leaf::try_new(schema, id, field, None, charge)?)
                }
                Mapping::List { element, length } => {
                    let item = Self::read_item(schema, *element, field, below, charge)?;
                    Kind::List { item, length: *length }
                }
                Mapping::Variant { variants: _, option: Some(some), positions: _ } => {
                    Kind::Option(Self::read_option(schema, *some, field, place, below, charge)?)
                }
                Mapping::Bits(_) | Mapping::Outer { event: _, pallets: _, positions: _ } => {
                    Kind::Leaf(Leaf::try_new(schema, id, field, None, charge)?)
                }
            }
        };
        Ok(Self {
            field: Arc::clone(field),
            owned_field: false,
            flat: false,
            wrappers,
            kind,
            compact: false,
            place,
            identity,
        })
    }

    fn read_bound(
        name: &str,
        tree: &Tree,
        place: Place,
        depth: Depth,
        charge: &mut Charge,
    ) -> Result<Self, AlignmentError> {
        let below = descend(depth)?;
        let mut wrappers = Vec::new();
        let mut identity = None;
        let kind = match tree {
            Tree::Named { path: _, inner } => {
                return Self::read_bound(name, inner, place, below, charge);
            }
            Tree::Wrapper { path, inner } => {
                let mut node = Self::read_bound(name, inner, place, below, charge)?;
                if let Some(segment) = path.segments.last() {
                    let mut reallocate = charge.split(0);
                    reallocate.grow(node.wrappers.capacity() * size_of::<String>())?;
                    charge.reserve(&mut node.wrappers, 1)?;
                    charge.grow(segment.len())?;
                    node.wrappers.push(segment.clone());
                }
                return Ok(node);
            }
            Tree::Compact(inner) => {
                let mut node = Self::read_bound(name, inner, place, below, charge)?;
                if !matches!(node.kind, Kind::Unit) {
                    node.compact = true;
                }
                return Ok(node);
            }
            Tree::Primitive(TypeDefPrimitive::U256) => Kind::Wide { signed: false },
            Tree::Primitive(TypeDefPrimitive::I256) => Kind::Wide { signed: true },
            Tree::Primitive(primitive) => {
                Kind::Leaf(Leaf::Bound(BoundLeaf::Primitive(primitive.clone())))
            }
            Tree::Account => {
                identity = Some(Identity::Account);
                Kind::Leaf(Leaf::Bound(BoundLeaf::Account))
            }
            Tree::ModuleError => Kind::Leaf(Leaf::Bound(BoundLeaf::ModuleError)),
            Tree::Bytes(length) => Kind::Leaf(Leaf::Bound(BoundLeaf::Bytes(*length))),
            Tree::Bits(bits) => Kind::Leaf(Leaf::Bound(BoundLeaf::Bits(*bits))),
            Tree::OuterCall => Kind::Leaf(Leaf::Bound(BoundLeaf::Outer(OuterEnum::Call))),
            Tree::OuterEvent => Kind::Leaf(Leaf::Bound(BoundLeaf::Outer(OuterEnum::Event))),
            Tree::Recursive(_) => Kind::Leaf(Leaf::Bound(BoundLeaf::Recursive)),
            Tree::Option(inner) => {
                charge.grow(size_of::<Self>())?;
                Kind::Option(Box::new(Self::read_bound(name, inner, Place::Member, below, charge)?))
            }
            Tree::List { length, element } => {
                charge.grow(size_of::<Self>())?;
                let item = Box::new(Self::read_bound("item", element, Place::Root, below, charge)?);
                Kind::List { item, length: *length }
            }
            Tree::Record(fields) => bound_record(fields, below, charge)?,
            Tree::Enum(variants) => {
                let mut arms = Vec::new();
                charge.reserve(&mut arms, variants.len())?;
                for arm in variants {
                    if arm.name == "tag" {
                        return Err(AlignmentError::IncompatibleMember(arm.name.clone()));
                    }
                    let payload = match arm.fields.as_slice() {
                        [] => Self {
                            field: simple_field(&arm.name, DataType::Boolean, charge)?,
                            owned_field: true,
                            flat: true,
                            wrappers: Vec::new(),
                            kind: Kind::Unit,
                            compact: false,
                            place: Place::Member,
                            identity: None,
                        },
                        [(_, single)] => {
                            Self::read_bound(&arm.name, single, Place::Member, below, charge)?
                        }
                        [_, _, ..] => Self {
                            field: simple_field(&arm.name, DataType::Null, charge)?,
                            owned_field: true,
                            flat: true,
                            wrappers: Vec::new(),
                            kind: bound_record(&arm.fields, below, charge)?,
                            compact: false,
                            place: Place::Root,
                            identity: None,
                        },
                    };
                    arms.push(Arm {
                        tag: u64::from(arm.index),
                        payload,
                        order: Appearance::new(arms.len()),
                    });
                }
                Kind::Enum(arms)
            }
        };
        let field = if identity == Some(Identity::Account) {
            let mut field = Field::new(name, DataType::Null, true);
            let _ = field.metadata_mut().insert(String::from(ACCOUNT), String::from("true"));
            let field = Arc::new(field);
            charge.grow(field_bytes(&field))?;
            field
        } else {
            simple_field(name, DataType::Null, charge)?
        };
        wrappers.shrink_to_fit();
        Ok(Self {
            field,
            owned_field: true,
            flat: true,
            wrappers,
            kind,
            compact: false,
            place,
            identity,
        })
    }

    fn mark_reserved<'node>(
        &'node self,
        path: &mut Vec<&'node str>,
        reserved_by_parent: bool,
        selection: &mut Selection,
    ) {
        match &self.kind {
            Kind::Option(some) => {
                if self.place != Place::Root || reserved_by_parent {
                    if !reserved_by_parent {
                        selection.reserve(path);
                    }
                    path.push("Some");
                    some.mark_reserved(path, false, selection);
                    let _ = path.pop();
                } else {
                    some.mark_reserved(path, true, selection);
                }
            }
            Kind::Record { members, names: _ } => {
                for member in members {
                    path.push(member.node.field.name());
                    let missing = member.order.was_missing();
                    if missing {
                        selection.reserve(path);
                    }
                    member.node.mark_reserved(path, missing, selection);
                    let _ = path.pop();
                }
            }
            Kind::Enum(arms) => {
                for arm in arms {
                    if !matches!(arm.payload.kind, Kind::Unit) {
                        path.push(arm.payload.field.name());
                        arm.payload.mark_reserved(path, false, selection);
                        let _ = path.pop();
                    }
                }
            }
            Kind::List { item, length: _ } => {
                path.push("item");
                item.mark_reserved(path, false, selection);
                let _ = path.pop();
            }
            Kind::Leaf(_) | Kind::Unit | Kind::Wide { signed: _ } => {}
        }
    }

    fn read_option(
        schema: &Schema,
        some: u32,
        field: &FieldRef,
        place: Place,
        depth: Depth,
        charge: &mut Charge,
    ) -> Result<Box<Self>, AlignmentError> {
        let inner = match place {
            Place::Root => field,
            Place::Member => member_field(arm_field(field, "Some")?, "_0")?,
        };
        charge.grow(size_of::<Self>())?;
        Ok(Box::new(Self::read(schema, some, inner, Place::Member, depth, charge)?))
    }

    fn read_item(
        schema: &Schema,
        element: u32,
        field: &FieldRef,
        depth: Depth,
        charge: &mut Charge,
    ) -> Result<Box<Self>, AlignmentError> {
        let (DataType::List(item) | DataType::FixedSizeList(item, _)) = field.data_type() else {
            return Err(AlignmentError::Incompatible);
        };
        charge.grow(size_of::<Self>())?;
        Ok(Box::new(Self::read(schema, element, item, Place::Member, depth, charge)?))
    }

    fn wrapper(
        schema: &Schema,
        id: u32,
        ty: &Type<PortableForm>,
        field: &FieldRef,
        place: Place,
        below: Depth,
        charge: &mut Charge,
    ) -> Result<Option<Self>, AlignmentError> {
        #[expect(clippy::wildcard_enum_match_arm, reason = "only wrappers require this recursion")]
        let (target, compact) = match schema.mapping(id) {
            Mapping::Compact { target, unit: _ } => (*target, true),
            Mapping::Newtype(target) => (*target, false),
            _ => return Ok(None),
        };
        let mut node = Self::read(schema, target, field, place, below, charge)?;
        if compact {
            node.compact = true;
        } else if schema.account(id) {
            node.identity = Some(Identity::Account);
        } else if let Some(name) = ty.path.segments.last() {
            let mut reallocate = charge.split(0);
            reallocate.grow(node.wrappers.capacity() * size_of::<String>())?;
            charge.reserve(&mut node.wrappers, 1)?;
            charge.grow(name.len())?;
            node.wrappers.push(name.clone());
        }
        Ok(Some(node))
    }

    /// A path follows names until the member it uses. Its ancestors supply shape but do
    /// not compare wrapper identities or sibling types that the statement never reads.
    fn focus(
        &mut self,
        paths: &[&[String]],
        charge: &mut Charge,
        depth: Depth,
    ) -> Result<(), AlignmentError> {
        if paths.is_empty() || paths.iter().any(|path| path.is_empty()) {
            return Ok(());
        }
        let below = descend(depth)?;
        match &mut self.kind {
            Kind::Record { members, names: _ } => {
                let count = members.len();
                let mut selected = Vec::new();
                charge.reserve(&mut selected, count)?;
                for mut member in core::mem::take(members) {
                    let mut workspace = charge.split(0);
                    let requested = child_paths(paths, member.node.field.name(), &mut workspace)?;
                    if !requested.is_empty() {
                        member.node.focus(&requested, charge, below)?;
                        member.order = Appearance::new(selected.len());
                        selected.push(member);
                    }
                }
                *members = selected;
                self.wrappers = Vec::new();
            }
            Kind::Enum(arms) => {
                let mut workspace = charge.split(0);
                let requested = if self.flat {
                    paths.to_vec()
                } else {
                    child_paths(paths, "variants", &mut workspace)?
                };
                if requested.iter().any(|path| path.is_empty()) {
                    return Ok(());
                }
                let mut selected = Vec::new();
                charge.reserve(&mut selected, arms.len())?;
                for mut arm in core::mem::take(arms) {
                    let mut arm_paths = charge.split(0);
                    let members =
                        child_paths(&requested, arm.payload.field.name(), &mut arm_paths)?;
                    if !members.is_empty() {
                        arm.payload.focus(&members, charge, below)?;
                        arm.order = Appearance::new(selected.len());
                        selected.push(arm);
                    }
                }
                *arms = selected;
                self.wrappers = Vec::new();
            }
            Kind::Option(some) if self.place == Place::Root => some.focus(paths, charge, below)?,
            Kind::List { item, length: _ } => item.focus(paths, charge, below)?,
            Kind::Leaf(_) | Kind::Unit | Kind::Option(_) | Kind::Wide { signed: _ } => {}
        }
        Ok(())
    }

    /// A clone reserves the length of each vector and string. A retained recipe may have
    /// spare capacity after projection or merging. Schema fields and leaf codecs are shared.
    fn recipe_bytes(&self, depth: Depth, size: RecipeSize) -> Result<usize, AlignmentError> {
        let below = descend(depth)?;
        let mut bytes =
            size.elements(self.wrappers.len(), self.wrappers.capacity()) * size_of::<String>();
        for wrapper in &self.wrappers {
            bytes += size.elements(wrapper.len(), wrapper.capacity());
        }
        if self.owned_field {
            bytes += field_bytes(&self.field);
        }
        match &self.kind {
            Kind::Record { members, names: _ } => {
                bytes += size.elements(members.len(), members.capacity()) * size_of::<Member>();
                for member in members {
                    bytes += member.node.recipe_bytes(below, size)?;
                }
            }
            Kind::Enum(arms) => {
                bytes += size.elements(arms.len(), arms.capacity()) * size_of::<Arm>();
                for arm in arms {
                    bytes += arm.payload.recipe_bytes(below, size)?;
                }
            }
            Kind::List { item, length: _ } | Kind::Option(item) => {
                bytes += size_of::<Self>() + item.recipe_bytes(below, size)?;
            }
            Kind::Leaf(_) | Kind::Unit | Kind::Wide { signed: _ } => {}
        }
        Ok(bytes)
    }

    fn merge(
        &mut self,
        node: Self,
        depth: Depth,
        charge: &mut Charge,
    ) -> Result<(), AlignmentError> {
        let below = descend(depth)?;
        if self.identity != node.identity {
            return Err(AlignmentError::Incompatible);
        }
        if !self.wrappers.ends_with(&node.wrappers) && !node.wrappers.ends_with(&self.wrappers) {
            return Err(AlignmentError::Incompatible);
        }
        if self.wrappers.len() < node.wrappers.len() {
            self.wrappers = node.wrappers;
        }
        if self.field.metadata() == node.field.metadata() {
            self.field = node.field;
            self.owned_field = node.owned_field;
        } else {
            charge.grow(field_bytes(&node.field))?;
            let mut field = node.field.as_ref().clone();
            field
                .metadata_mut()
                .retain(|name, value| self.field.metadata().get(name) == Some(value));
            self.field = Arc::new(field);
            self.owned_field = true;
        }
        match (&mut self.kind, node.kind) {
            (Kind::Leaf(left), Kind::Leaf(right)) => left.merge(right),
            (Kind::Unit, Kind::Unit) => Ok(()),
            (Kind::Wide { signed: left }, Kind::Wide { signed: right }) if *left == right => Ok(()),
            (
                Kind::Record { members: left, names: left_names },
                Kind::Record { members: right, names: right_names },
            ) if left_names == &right_names => {
                merge_members(left, right, *left_names, below, charge)
            }
            (Kind::Enum(left), Kind::Enum(right)) => merge_arms(left, right, below, charge),
            (Kind::Option(left), Kind::Option(right)) => left.merge(*right, below, charge),
            (
                Kind::List { item: left, length: left_len },
                Kind::List { item: right, length: right_len },
            ) if *left_len == right_len => left.merge(*right, below, charge),
            _ => Err(AlignmentError::Incompatible),
        }
    }

    fn field(&self, depth: Depth, owner: &mut FieldOwner) -> Result<Field, AlignmentError> {
        owner.allocation.grow(field_bytes(&self.field))?;
        let datatype = self.datatype(depth, owner)?;
        Ok(self.field.as_ref().clone().with_data_type(datatype))
    }

    fn datatype(&self, depth: Depth, owner: &mut FieldOwner) -> Result<DataType, AlignmentError> {
        let below = descend(depth)?;
        Ok(match &self.kind {
            Kind::Leaf(leaf) => leaf.datatype(owner)?,
            Kind::Unit => DataType::Boolean,
            Kind::Wide { signed: _ } => DataType::FixedSizeBinary(32),
            Kind::Record { members, names: _ } => DataType::Struct(ordered_fields(
                members,
                |member| member.order,
                owner,
                |member, owner| {
                    let mut field = if member.order.was_missing()
                        && self.flat
                        && let Kind::Option(some) = &member.node.kind
                    {
                        owner.allocation.grow(field_bytes(&member.node.field))?;
                        let datatype = some.flat_option_datatype(below, owner)?;
                        member.node.field.as_ref().clone().with_data_type(datatype)
                    } else {
                        member.node.field(below, owner)?
                    };
                    if member.order.was_missing() {
                        field.set_nullable(true);
                    }
                    Ok(field)
                },
            )?),
            Kind::List { item, length } => {
                let item = Arc::new(item.field(below, owner)?);
                match length {
                    Some(length @ 1..) => DataType::FixedSizeList(
                        item,
                        i32::try_from(*length).expect("a validated array length fits i32"),
                    ),
                    Some(0) | None => DataType::List(item),
                }
            }
            Kind::Enum(arms) if self.flat => flat_enum(arms, below, owner)?,
            Kind::Enum(arms) => {
                let arms = ordered_fields(
                    arms,
                    |arm| arm.order,
                    owner,
                    |arm, owner| {
                        let mut field = arm.payload.field(below, owner)?.with_nullable(true);
                        let _ = field.metadata_mut().remove("scale_variant_index");
                        Ok(field)
                    },
                )?;
                tagged(arms, &mut owner.allocation)?
            }
            Kind::Option(some) if self.place == Place::Root => some.datatype(below, owner)?,
            Kind::Option(some) if self.flat => some.flat_option_datatype(below, owner)?,
            Kind::Option(some) => some.option_datatype(below, owner)?,
        })
    }

    fn flat_option_datatype(
        &self,
        depth: Depth,
        owner: &mut FieldOwner,
    ) -> Result<DataType, AlignmentError> {
        owner.allocation.grow(2 * ARC_HEADER + 2 * size_of::<FieldRef>())?;
        let tag = Arc::new(Field::new("tag", DataType::Utf8View, false));
        let some = Arc::new(self.field(depth, owner)?.with_name("Some").with_nullable(true));
        Ok(DataType::Struct(Fields::from([tag, some])))
    }

    fn option_datatype(
        &self,
        depth: Depth,
        owner: &mut FieldOwner,
    ) -> Result<DataType, AlignmentError> {
        owner.allocation.grow("_0".len() + 3 * ARC_HEADER + 3 * size_of::<FieldRef>())?;
        let value = Arc::new(self.field(depth, owner)?.with_name("_0"));
        let present =
            simple_field("Some", DataType::Struct(Fields::from([value])), &mut owner.allocation)?;
        let none = simple_field("None", DataType::Boolean, &mut owner.allocation)?;
        Ok(tagged(Fields::from([none, present]), &mut owner.allocation)?)
    }

    fn native(&self, depth: Depth) -> bool {
        let Some(below) = depth.descend() else { return false };
        !self.compact
            && match &self.kind {
                Kind::Leaf(_) | Kind::Unit | Kind::Wide { signed: _ } => true,
                Kind::Record { members, names: _ } => members
                    .iter()
                    .all(|member| !member.order.was_missing() && member.node.native(below)),
                Kind::Enum(arms) => arms.iter().all(|arm| arm.payload.native(below)),
                Kind::List { item, length: _ } | Kind::Option(item) => item.native(below),
            }
    }

    fn same(&self, other: &Self, depth: Depth) -> bool {
        let Some(below) = depth.descend() else { return false };
        if self.identity != other.identity {
            return false;
        }
        match (&self.kind, &other.kind) {
            (Kind::Leaf(left), Kind::Leaf(right)) => left.same(right),
            (Kind::Wide { signed: left }, Kind::Wide { signed: right }) => left == right,
            (Kind::Unit, Kind::Unit) => true,
            (
                Kind::Record { members: left, names: left_names },
                Kind::Record { members: right, names: right_names },
            ) => {
                // reason: equal lengths are checked before pairs are compared.
                left_names == right_names
                    && left.len() == right.len()
                    && left.iter().zip(right).all(|(old, new)| {
                        old.order.was_missing() == new.order.was_missing()
                            && old.node.field.name() == new.node.field.name()
                            && old.node.same(&new.node, below)
                    })
            }
            (Kind::Option(left), Kind::Option(right)) => left.same(right, below),
            (
                Kind::List { item: left, length: left_len },
                Kind::List { item: right, length: right_len },
            ) => left_len == right_len && left.same(right, below),
            (Kind::Enum(left), Kind::Enum(right)) => {
                left.len() == right.len()
                    && left.iter().all(|old| {
                        right.iter().any(|new| {
                            old.tag == new.tag
                                && old.payload.field.name() == new.payload.field.name()
                                && old.payload.same(&new.payload, below)
                        })
                    })
            }
            _ => false,
        }
    }

    fn at_path(&self, path: &[String]) -> Option<&Self> {
        let mut current = self;
        for segment in path {
            let next = match &current.kind {
                Kind::Record { members, names: _ } => members
                    .iter()
                    .find(|member| member.node.field.name() == segment)
                    .map(|member| &member.node),
                Kind::Enum(arms) => arms
                    .iter()
                    .find(|arm| arm.payload.field.name() == segment)
                    .map(|arm| &arm.payload),
                Kind::Option(some) if segment == "Some" => Some(some.as_ref()),
                Kind::Leaf(_)
                | Kind::Unit
                | Kind::Wide { signed: _ }
                | Kind::List { .. }
                | Kind::Option(_) => None,
            };
            current = next?;
        }
        Some(current)
    }

    fn describe_type(&self, charge: &mut Charge) -> Result<String, AlignmentError> {
        let mut owner = FieldOwner { allocation: charge.split(0), projections: Vec::new() };
        Ok(self.datatype(Depth::ROOT, &mut owner)?.to_string())
    }

    fn literal(
        &self,
        array: &dyn Array,
        row: usize,
        input: Input,
        charge: &mut Charge,
    ) -> Result<Option<Vec<u8>>, AlignmentError> {
        let mut output = Vec::new();
        let mut allocation = charge.split(0);
        let mut sink = LiteralOutput { input, charge: &mut allocation, output: &mut output };
        if self.write(array, row, Depth::ROOT, &mut sink)? {
            charge.absorb(allocation);
            Ok(Some(output))
        } else {
            Ok(None)
        }
    }

    fn write(
        &self,
        array: &dyn Array,
        row: usize,
        depth: Depth,
        sink: &mut LiteralOutput<'_>,
    ) -> Result<bool, AlignmentError> {
        self.write_at(array, row, self.place, depth, sink)
    }

    fn write_at(
        &self,
        array: &dyn Array,
        row: usize,
        place: Place,
        depth: Depth,
        sink: &mut LiteralOutput<'_>,
    ) -> Result<bool, AlignmentError> {
        if row >= array.len() {
            return Err(AlignmentError::OutsideDomain);
        }
        let below = descend(depth)?;
        match &self.kind {
            Kind::Leaf(leaf) if self.compact && matches!(sink.input, Input::NativeLiteral) => {
                compact_literal(leaf, array, row, sink.charge, sink.output)
            }
            Kind::Leaf(leaf) => leaf.write(array, row, sink.charge, sink.output),
            Kind::Unit => Ok(array
                .as_boolean_opt()
                .is_some_and(|array| array.is_valid(row) && array.value(row))),
            Kind::Wide { signed: _ } => write_wide(array, row, sink.charge, sink.output),
            Kind::Record { members, names: _ } => {
                let Some(array) = array.as_struct_opt() else { return Ok(false) };
                if array.is_null(row) {
                    return Ok(false);
                }
                self.write_members(members, array, row, below, sink)
            }
            Kind::Option(some) => {
                let Some(value) = option_value(array, row, place, sink.input) else {
                    return Ok(false);
                };
                append(&[u8::from(matches!(value, OptionArm::Some(_)))], sink.charge, sink.output)?;
                match value {
                    OptionArm::Some(value) => some.write(value, row, below, sink),
                    OptionArm::None => Ok(true),
                }
            }
            Kind::List { item, length } => {
                if array.is_null(row) {
                    return Ok(false);
                }
                let values = if let Some(array) = array.as_list_opt::<i32>() {
                    array.value(row)
                } else if let Some(array) = array.as_fixed_size_list_opt() {
                    array.value(row)
                } else {
                    return Ok(false);
                };
                let Ok(count) = u32::try_from(values.len()) else { return Ok(false) };
                if let Some(length) = length {
                    if *length != count {
                        return Ok(false);
                    }
                } else {
                    Compact(count)
                        .using_encoded(|encoded| append(encoded, sink.charge, sink.output))?;
                }
                for index in 0..values.len() {
                    if !item.write(values.as_ref(), index, below, sink)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            Kind::Enum(arms) => write_arm(arms, array, row, below, sink),
        }
    }

    fn write_members(
        &self,
        members: &[Member],
        array: &StructArray,
        row: usize,
        depth: Depth,
        sink: &mut LiteralOutput<'_>,
    ) -> Result<bool, AlignmentError> {
        // reason: a `StructArray` has one value column for each declared field.
        if array.fields().iter().zip(array.columns()).any(|(field, value)| {
            value.is_valid(row)
                && !members.iter().any(|member| member.node.field.name() == field.name())
        }) {
            return Ok(false);
        }
        for member in members {
            let value = array.column_by_name(member.node.field.name());
            if member.order.was_missing() {
                let present = value.is_some_and(|value| value.is_valid(row));
                append(&[u8::from(present)], sink.charge, sink.output)?;
                if !present {
                    continue;
                }
            }
            let Some(value) = value else { return Ok(false) };
            let place = if self.flat
                && member.order.was_missing()
                && !matches!(sink.input, Input::Occurrence)
            {
                Place::Member
            } else {
                member.node.place
            };
            if !member.node.write_at(value.as_ref(), row, place, depth, sink)? {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

impl Leaf {
    fn number(&self) -> Option<Integer> {
        match self {
            Self::Legacy { number, .. } => *number,
            Self::Bound(BoundLeaf::Primitive(primitive)) => integer(primitive),
            Self::Bound(_) => None,
        }
    }

    fn datatype(&self, owner: &mut FieldOwner) -> Result<DataType, AlignmentError> {
        match self {
            Self::Legacy { schema, .. } => {
                let schema = &schema.schema;
                let datatype = schema.column(0)?.1.data_type();
                if matches!(datatype, DataType::Struct(_) | DataType::List(_)) {
                    owner.hold(schema.program_fields())?;
                }
                Ok(datatype.clone())
            }
            Self::Bound(leaf) => leaf.datatype(owner),
        }
    }

    fn try_new(
        schema: &Schema,
        id: u32,
        field: &FieldRef,
        number: Option<Integer>,
        charge: &mut Charge,
    ) -> Result<Self, AlignmentError> {
        let mut allocation = charge.split(0);
        allocation.grow(ARC_HEADER + size_of::<LeafSchema>())?;
        let schema = schema.mapped_root(
            id,
            Some(field),
            &mut allocation,
            schema.program_fields().cloned(),
        )?;
        Ok(Self::Legacy { schema: Arc::new(LeafSchema { schema, allocation }), id, number })
    }

    fn merge(&mut self, other: Self) -> Result<(), AlignmentError> {
        if let (Some(left), Some(right)) = (self.number(), other.number()) {
            if left.signed != right.signed {
                return Err(AlignmentError::Incompatible);
            }
            if right.bytes > left.bytes {
                *self = other;
            }
            return Ok(());
        }
        if self.same(&other) { Ok(()) } else { Err(AlignmentError::Incompatible) }
    }

    fn same(&self, other: &Self) -> bool {
        match (self, other) {
            (
                Self::Legacy { schema: left, id: left_id, .. },
                Self::Legacy { schema: right, id: right_id, .. },
            ) => {
                let left = &left.schema;
                let right = &right.schema;
                match (left.recursive(*left_id), right.recursive(*right_id)) {
                    (true, true) => return true,
                    (false, false) => {}
                    (true, false) | (false, true) => return false,
                }
                match (left.mapping(*left_id), right.mapping(*right_id)) {
                    (Mapping::Primitive(own), Mapping::Primitive(peer)) => own == peer,
                    (
                        Mapping::Bytes { element: _, length: own },
                        Mapping::Bytes { element: _, length: peer },
                    ) => own == peer,
                    (Mapping::Bits(own), Mapping::Bits(peer)) => own == peer,
                    (
                        Mapping::Outer { event: own, pallets: _, positions: _ },
                        Mapping::Outer { event: peer, pallets: _, positions: _ },
                    ) => own == peer,
                    _ => false,
                }
            }
            (Self::Bound(left), Self::Bound(right)) => left == right,
            _ => false,
        }
    }

    fn write(
        &self,
        array: &dyn Array,
        row: usize,
        charge: &mut Charge,
        output: &mut Vec<u8>,
    ) -> Result<bool, AlignmentError> {
        match self {
            Self::Legacy { schema, number, .. } => {
                let schema = &schema.schema;
                let (_, field) = schema.column(0)?;
                let datatype = field.data_type();
                let cast = cast_number(number.is_some(), datatype, array, row)?;
                let Some(cast) = cast else { return Ok(false) };
                let (array, row) = match &cast {
                    Some(cast) => (cast.as_ref(), 0),
                    None => (array, row),
                };
                match encode::charged_row(schema, array, row, charge) {
                    Ok(bytes) => {
                        append(&bytes, charge, output)?;
                        Ok(true)
                    }
                    Err(
                        EncodeError::InvalidInteger { ty: _ }
                        | EncodeError::ShapeMismatch { ty: _ }
                        | EncodeError::UnexpectedNull { ty: _ }
                        | EncodeError::LengthMismatch { ty: _ },
                    ) => Ok(false),
                    Err(error) => Err(AlignmentError::Encode(error)),
                }
            }
            Self::Bound(leaf) => leaf.write(array, row, charge, output),
        }
    }
}

fn cast_number(
    is_number: bool,
    datatype: &DataType,
    array: &dyn Array,
    row: usize,
) -> Result<Option<Option<ArrayRef>>, AlignmentError> {
    if !is_number || array.data_type() == datatype {
        return Ok(Some(None));
    }
    if !array.data_type().is_integer() && !matches!(array.data_type(), DataType::Decimal256(_, 0)) {
        return Ok(None);
    }
    let one = array.slice(row, 1);
    let cast = arrow::compute::cast(one.as_ref(), datatype)?;
    if cast.is_null(0) {
        return Ok(None);
    }
    Ok(Some(Some(cast)))
}

fn primitive_datatype(primitive: &TypeDefPrimitive) -> DataType {
    match primitive {
        TypeDefPrimitive::Bool => DataType::Boolean,
        TypeDefPrimitive::Char | TypeDefPrimitive::Str => DataType::Utf8View,
        TypeDefPrimitive::U8 => DataType::UInt8,
        TypeDefPrimitive::U16 => DataType::UInt16,
        TypeDefPrimitive::U32 => DataType::UInt32,
        TypeDefPrimitive::U64 => DataType::UInt64,
        TypeDefPrimitive::I8 => DataType::Int8,
        TypeDefPrimitive::I16 => DataType::Int16,
        TypeDefPrimitive::I32 => DataType::Int32,
        TypeDefPrimitive::I64 => DataType::Int64,
        TypeDefPrimitive::U128 | TypeDefPrimitive::I128 => DataType::Decimal256(39, 0),
        TypeDefPrimitive::U256 | TypeDefPrimitive::I256 => DataType::FixedSizeBinary(32),
    }
}

impl BoundLeaf {
    fn datatype(&self, owner: &mut FieldOwner) -> Result<DataType, AlignmentError> {
        Ok(match self {
            Self::Primitive(primitive) => primitive_datatype(primitive),
            Self::Account => DataType::FixedSizeBinary(32),
            Self::ModuleError => DataType::FixedSizeBinary(5),
            Self::Bytes(None | Some(0)) | Self::Recursive => DataType::BinaryView,
            Self::Bytes(Some(length)) => DataType::FixedSizeBinary(
                i32::try_from(*length).map_err(|_| AlignmentError::Incompatible)?,
            ),
            Self::Bits(_) => {
                let item = Arc::new(Field::new_list_field(DataType::Boolean, false));
                owner.allocation.grow(field_bytes(&item))?;
                DataType::List(item)
            }
            Self::Outer(_) => {
                let pallet = simple_field("pallet", DataType::Utf8View, &mut owner.allocation)?;
                let name = simple_field("name", DataType::Utf8View, &mut owner.allocation)?;
                let encoded = simple_field("encoded", DataType::BinaryView, &mut owner.allocation)?;
                DataType::Struct(fields(vec![pallet, name, encoded], &mut owner.allocation)?)
            }
        })
    }

    fn write(
        &self,
        array: &dyn Array,
        row: usize,
        charge: &mut Charge,
        output: &mut Vec<u8>,
    ) -> Result<bool, AlignmentError> {
        if array.is_null(row) {
            return Ok(false);
        }
        let mut scratch = Vec::new();
        let ok = match self {
            Self::Primitive(primitive) => {
                let datatype = primitive_datatype(primitive);
                let Some(cast) = cast_number(integer(primitive).is_some(), &datatype, array, row)?
                else {
                    return Ok(false);
                };
                let (array, row) = match &cast {
                    Some(cast) => (cast.as_ref(), 0),
                    None => (array, row),
                };
                if !matches_leaf_type(primitive, array.data_type()) {
                    return Ok(false);
                }
                encode::write_leaf(ProgramLeaf::primitive(primitive), array, row, &mut scratch)
            }
            Self::Account => write_fixed_bytes(32, array, row, &mut scratch),
            Self::ModuleError => write_fixed_bytes(5, array, row, &mut scratch),
            Self::Bytes(Some(length)) => write_fixed_bytes(*length, array, row, &mut scratch),
            Self::Bytes(None) => {
                if !matches!(array.data_type(), DataType::Binary | DataType::BinaryView) {
                    return Ok(false);
                }
                encode::write_leaf(ProgramLeaf::Bytes(None), array, row, &mut scratch)
            }
            Self::Bits(bits) => {
                let Some(list) = array.as_list_opt::<i32>() else { return Ok(false) };
                if list.values().data_type() != &DataType::Boolean {
                    return Ok(false);
                }
                let range = encode::offsets(list, row);
                encode::append_bits(list, range, bits.0, &mut scratch)
            }
            Self::Outer(_) => {
                let Some(struct_array) = array.as_struct_opt() else { return Ok(false) };
                let Some(encoded) = struct_array.column_by_name("encoded") else {
                    return Ok(false);
                };
                if encoded.is_null(row) {
                    return Ok(false);
                }
                if let Some(views) = encoded.as_binary_view_opt() {
                    scratch.extend_from_slice(views.value(row));
                    true
                } else if let Some(bytes) = encoded.as_binary_opt::<i32>() {
                    scratch.extend_from_slice(bytes.value(row));
                    true
                } else {
                    false
                }
            }
            Self::Recursive => {
                if let Some(views) = array.as_binary_view_opt() {
                    scratch.extend_from_slice(views.value(row));
                    true
                } else if let Some(bytes) = array.as_binary_opt::<i32>() {
                    scratch.extend_from_slice(bytes.value(row));
                    true
                } else {
                    false
                }
            }
        };
        if !ok {
            return Ok(false);
        }
        append(&scratch, charge, output)?;
        Ok(true)
    }
}

fn write_fixed_bytes(length: u32, array: &dyn Array, row: usize, output: &mut Vec<u8>) -> bool {
    let expected = usize::try_from(length).ok();
    let slice = if let Some(fixed) = array.as_fixed_size_binary_opt() {
        fixed.value(row)
    } else if let Some(views) = array.as_binary_view_opt() {
        views.value(row)
    } else if let Some(bytes) = array.as_binary_opt::<i32>() {
        bytes.value(row)
    } else {
        return false;
    };
    if expected != Some(slice.len()) {
        return false;
    }
    output.extend_from_slice(slice);
    true
}

fn matches_leaf_type(primitive: &TypeDefPrimitive, datatype: &DataType) -> bool {
    match primitive {
        TypeDefPrimitive::Bool => datatype == &DataType::Boolean,
        TypeDefPrimitive::Char | TypeDefPrimitive::Str => {
            matches!(datatype, DataType::Utf8 | DataType::Utf8View)
        }
        TypeDefPrimitive::U8 => datatype == &DataType::UInt8,
        TypeDefPrimitive::U16 => datatype == &DataType::UInt16,
        TypeDefPrimitive::U32 => datatype == &DataType::UInt32,
        TypeDefPrimitive::U64 => datatype == &DataType::UInt64,
        TypeDefPrimitive::I8 => datatype == &DataType::Int8,
        TypeDefPrimitive::I16 => datatype == &DataType::Int16,
        TypeDefPrimitive::I32 => datatype == &DataType::Int32,
        TypeDefPrimitive::I64 => datatype == &DataType::Int64,
        TypeDefPrimitive::U128 | TypeDefPrimitive::I128 => {
            matches!(datatype, DataType::Decimal256(_, 0))
        }
        TypeDefPrimitive::U256 | TypeDefPrimitive::I256 => {
            datatype == &DataType::FixedSizeBinary(32)
        }
    }
}

fn bound_record(
    declared: &[(Option<String>, Tree)],
    depth: Depth,
    charge: &mut Charge,
) -> Result<Kind, AlignmentError> {
    let Some(arity) = NonZeroUsize::new(declared.len()) else { return Ok(Kind::Unit) };
    let names = if declared.iter().all(|(name, _)| name.is_some()) {
        Names::Named
    } else {
        Names::Positional(arity)
    };
    let mut members = Vec::new();
    charge.reserve(&mut members, declared.len())?;
    for (position, (name, tree)) in declared.iter().enumerate() {
        let owned;
        let label = match name {
            Some(name) => name.as_str(),
            None => {
                owned = format!("_{position}");
                owned.as_str()
            }
        };
        members.push(Member {
            node: Node::read_bound(label, tree, Place::Root, depth, charge)?,
            order: Appearance::new(position),
        });
    }
    Ok(Kind::Record { members, names })
}

fn flat_enum(
    arms: &[Arm],
    depth: Depth,
    owner: &mut FieldOwner,
) -> Result<DataType, AlignmentError> {
    let ordered = ordered_fields(
        arms,
        |arm| arm.order,
        owner,
        |arm, owner| {
            if matches!(arm.payload.kind, Kind::Unit) {
                Ok(Field::new(arm.payload.field.name(), DataType::Null, true))
            } else {
                Ok(arm.payload.field(depth, owner)?.with_nullable(true))
            }
        },
    )?;
    let mut members = Vec::with_capacity(ordered.len() + 1);
    owner.allocation.grow(ARC_HEADER + size_of::<Field>() + "tag".len())?;
    members.push(Arc::new(Field::new("tag", DataType::Utf8View, false)));
    for field in ordered.iter() {
        if field.data_type() != &DataType::Null {
            members.push(Arc::clone(field));
        }
    }
    Ok(DataType::Struct(fields(members, &mut owner.allocation)?))
}

fn compact_literal(
    leaf: &Leaf,
    array: &dyn Array,
    row: usize,
    charge: &mut Charge,
    output: &mut Vec<u8>,
) -> Result<bool, AlignmentError> {
    let mut workspace = charge.split(0);
    let mut value = Vec::new();
    if !leaf.write(array, row, &mut workspace, &mut value)? {
        return Ok(false);
    }
    let mut padded = [0_u8; size_of::<u128>()];
    let Some(slot) = padded.get_mut(..value.len()) else { return Ok(false) };
    // reason: the destination is cut to the encoded value length above.
    for (destination, byte) in slot.iter_mut().zip(value) {
        *destination = byte;
    }
    Compact(u128::from_le_bytes(padded))
        .using_encoded(|encoded| append(encoded, charge, output))?;
    Ok(true)
}

fn record(
    schema: &Schema,
    members: &[(String, u32)],
    declaration: &Field,
    declared: Option<&[scale_info::Field<PortableForm>]>,
    depth: Depth,
    charge: &mut Charge,
) -> Result<Kind, AlignmentError> {
    let Some(arity) = NonZeroUsize::new(members.len()) else { return Ok(Kind::Unit) };
    let names = if declared.is_some_and(|fields| fields.iter().all(|member| member.name.is_some()))
    {
        Names::Named
    } else {
        Names::Positional(arity)
    };
    let DataType::Struct(fields) = declaration.data_type() else {
        return Err(AlignmentError::Incompatible);
    };
    let mut nodes = Vec::new();
    charge.reserve(&mut nodes, members.len())?;
    for (name, id) in members {
        let field = fields
            .iter()
            .find(|member| member.name() == name)
            .ok_or(AlignmentError::Incompatible)?;
        nodes.push(Member {
            node: Node::read(schema, *id, field, Place::Member, depth, charge)?,
            order: Appearance::new(nodes.len()),
        });
    }
    Ok(Kind::Record { members: nodes, names })
}

fn member_field<'field>(
    field: &'field Field,
    name: &str,
) -> Result<&'field FieldRef, AlignmentError> {
    let DataType::Struct(fields) = field.data_type() else {
        return Err(AlignmentError::Incompatible);
    };
    fields.iter().find(|member| member.name() == name).ok_or(AlignmentError::Incompatible)
}

fn arm_field<'field>(field: &'field Field, name: &str) -> Result<&'field FieldRef, AlignmentError> {
    member_field(member_field(field, "variants")?, name)
}

fn tagged(arms: Fields, charge: &mut Charge) -> Result<DataType, MemoryError> {
    charge.grow(ARC_HEADER + 2 * size_of::<FieldRef>())?;
    let tag = simple_field("tag", DataType::Utf8, charge)?;
    let variants = simple_field("variants", DataType::Struct(arms), charge)?;
    Ok(DataType::Struct(Fields::from([tag, variants])))
}

fn read_arms(
    schema: &Schema,
    declaration: &Field,
    declared: &scale_info::TypeDefVariant<PortableForm>,
    variants: &[(u8, String, crate::schema::Members)],
    depth: Depth,
    charge: &mut Charge,
) -> Result<Vec<Arm>, AlignmentError> {
    let mut arms = Vec::new();
    charge.reserve(&mut arms, variants.len())?;
    for (tag, name, members) in variants {
        let field = arm_field(declaration, name)?;
        let declared = declared.variants.iter().find(|variant| variant.name == *name);
        let fields = declared.map(|variant| variant.fields.as_slice());
        let kind = record(schema, members, field, fields, depth, charge)?;
        let payload = Node {
            field: Arc::clone(field),
            owned_field: false,
            flat: false,
            wrappers: Vec::new(),
            kind,
            compact: false,
            place: Place::Member,
            identity: None,
        };
        arms.push(Arm { tag: u64::from(*tag), payload, order: Appearance::new(arms.len()) });
    }
    Ok(arms)
}

fn merge_members(
    left: &mut Vec<Member>,
    right: Vec<Member>,
    names: Names,
    depth: Depth,
    charge: &mut Charge,
) -> Result<(), AlignmentError> {
    if matches!(names, Names::Positional(_)) {
        if left.len() != right.len() {
            return Err(AlignmentError::Incompatible);
        }
        // reason: unnamed shapes must have the same length before matching positions.
        for (own, next) in left.iter_mut().zip(right) {
            own.node.merge(next.node, depth, charge)?;
        }
        return Ok(());
    }
    let mut merged = Vec::new();
    charge
        .reserve(&mut merged, left.len().checked_add(right.len()).ok_or(MemoryError::Overflow)?)?;
    let mut first = left.len();
    let mut workspace = charge.split(0);
    let mut earlier = Vec::new();
    workspace.reserve(&mut earlier, left.len())?;
    earlier.extend(core::mem::take(left).into_iter().map(Some));
    for mut next in right {
        let matched = earlier
            .iter_mut()
            .find(|slot| {
                slot.as_ref().is_some_and(|prior| prior.node.field.name() == next.node.field.name())
            })
            .and_then(Option::take);
        if let Some(mut prior) = matched {
            let field = Arc::clone(&prior.node.field);
            prior
                .node
                .merge(next.node, depth, charge)
                .map_err(|error| error.member(field.name()))?;
            prior.order.mark_latest();
            merged.push(prior);
        } else {
            next.order = Appearance::new(first);
            first += 1;
            next.order.mark_missing();
            merged.push(next);
        }
    }
    for mut prior in earlier.into_iter().flatten() {
        prior.order.mark_earlier();
        prior.order.mark_missing();
        merged.push(prior);
    }
    *left = merged;
    Ok(())
}

fn merge_arms(
    left: &mut Vec<Arm>,
    right: Vec<Arm>,
    depth: Depth,
    charge: &mut Charge,
) -> Result<(), AlignmentError> {
    let mut merged = Vec::new();
    charge
        .reserve(&mut merged, left.len().checked_add(right.len()).ok_or(MemoryError::Overflow)?)?;
    let mut first = left.len();
    let widened = first > WIRE_TAGS;
    let mut workspace = charge.split(0);
    let mut earlier = Vec::new();
    workspace.reserve(&mut earlier, left.len())?;
    earlier.extend(core::mem::take(left).into_iter().map(Some));
    for mut next in right {
        let matched = earlier
            .iter_mut()
            .find(|slot| {
                slot.as_ref()
                    .is_some_and(|prior| prior.payload.field.name() == next.payload.field.name())
            })
            .and_then(Option::take);
        if let Some(mut prior) = matched {
            prior.tag = next.tag;
            let field = Arc::clone(&prior.payload.field);
            prior
                .payload
                .merge(next.payload, depth, charge)
                .map_err(|error| error.member(field.name()).member("variants"))?;
            prior.order.mark_latest();
            merged.push(prior);
        } else {
            next.order = Appearance::new(first);
            first += 1;
            merged.push(next);
        }
    }
    let mut free_wire_tags = (u8::MIN..=u8::MAX).map(u64::from);
    let mut largest = u64::from(u8::MAX);
    if widened {
        for arm in earlier.iter().flatten() {
            largest = largest.max(arm.tag);
        }
    }
    for mut prior in earlier.into_iter().flatten() {
        prior.order.mark_earlier();
        if merged.iter().any(|next| next.tag == prior.tag) {
            prior.tag = if let Some(tag) =
                free_wire_tags.find(|tag| !merged.iter().any(|next| next.tag == *tag))
            {
                tag
            } else {
                largest += 1;
                largest
            };
        }
        merged.push(prior);
    }
    *left = merged;
    Ok(())
}

// Only the Arrow fields move. The recipe's fold order still determines canonical keys.
fn ordered_fields<
    Item,
    Order: Fn(&Item) -> Appearance,
    Render: Fn(&Item, &mut FieldOwner) -> Result<Field, AlignmentError>,
>(
    items: &[Item],
    appearance: Order,
    owner: &mut FieldOwner,
    render: Render,
) -> Result<Fields, AlignmentError> {
    let mut workspace = owner.allocation.split(0);
    if items.last().is_some_and(|item| !appearance(item).is_latest()) {
        let historical = items.partition_point(|item| appearance(item).is_latest());
        let earlier = items.get(historical..).expect("the partition lies within the fields");
        if !earlier.is_sorted_by_key(|item| appearance(item).first()) {
            let mut output = Vec::new();
            workspace.reserve(&mut output, items.len())?;
            for item in items {
                output.push((appearance(item).first(), Arc::new(render(item, owner)?)));
            }
            let suffix =
                output.get_mut(historical..).expect("the partition lies within the fields");
            suffix.sort_unstable_by_key(|&(first, _)| first);
            owner.allocation.grow(ARC_HEADER + output.len() * size_of::<FieldRef>())?;
            return Ok(output.into_iter().map(|(_, field)| field).collect());
        }
    }
    let mut output = Vec::new();
    workspace.reserve(&mut output, items.len())?;
    for item in items {
        output.push(Arc::new(render(item, owner)?));
    }
    Ok(fields(output, &mut owner.allocation)?)
}

struct LiteralOutput<'write> {
    input: Input,
    charge: &'write mut Charge,
    output: &'write mut Vec<u8>,
}

/// Writes the arm of `arms` that the value at `row` names, a struct by its set member and a text
/// by its content.
fn write_arm(
    arms: &[Arm],
    array: &dyn Array,
    row: usize,
    depth: Depth,
    sink: &mut LiteralOutput<'_>,
) -> Result<bool, AlignmentError> {
    let named = match array.as_struct_opt() {
        Some(array) => arm(array, row, sink.input),
        None => text(array, row).map(|name| (name, None)),
    };
    let Some((name, value)) = named else { return Ok(false) };
    let Some(arm) = arms.iter().find(|arm| arm.payload.field.name() == name) else {
        return Ok(false);
    };
    let encoded = arm.tag.to_le_bytes();
    let [byte, ..] = encoded;
    let tag: &[u8] = if arms.len() <= WIRE_TAGS { core::slice::from_ref(&byte) } else { &encoded };
    append(tag, sink.charge, sink.output)?;
    match value {
        Some(value) => arm.payload.write(value, row, depth, sink),
        // reason: a text or unit arm carries no payload column.
        None => Ok(matches!(arm.payload.kind, Kind::Unit)),
    }
}

enum OptionArm<'array> {
    None,
    Some(&'array dyn Array),
}

fn option_value(
    array: &dyn Array,
    row: usize,
    place: Place,
    input: Input,
) -> Option<OptionArm<'_>> {
    if place == Place::Root {
        return Some(if array.is_valid(row) { OptionArm::Some(array) } else { OptionArm::None });
    }
    let struct_array = array.as_struct_opt()?;
    let legacy = struct_array.column_by_name("variants").is_some();
    let (tag, payload) = arm(struct_array, row, input)?;
    match tag {
        "None" => Some(OptionArm::None),
        "Some" if legacy => {
            Some(OptionArm::Some(payload?.as_struct_opt()?.column_by_name("_0")?.as_ref()))
        }
        "Some" => Some(OptionArm::Some(payload?)),
        _ => None,
    }
}

fn arm(array: &StructArray, row: usize, input: Input) -> Option<(&str, Option<&dyn Array>)> {
    let tag = array.column_by_name("tag")?;
    if !array.is_valid(row) || !tag.is_valid(row) {
        return None;
    }
    if let Some(values) = array.column_by_name("variants") {
        let values = values.as_struct_opt()?;
        if !values.is_valid(row) {
            return None;
        }
        let name = match input {
            Input::Occurrence => {
                let tag = tag.as_primitive_opt::<UInt8Type>()?.value(row);
                values
                    .fields()
                    .iter()
                    .find(|field| {
                        field
                            .metadata()
                            .get("scale_variant_index")
                            .and_then(|value| value.parse().ok())
                            == Some(tag)
                    })?
                    .name()
            }
            Input::Literal | Input::NativeLiteral => text(tag.as_ref(), row)?,
        };
        let value = values.column_by_name(name)?;
        if value.is_null(row)
            || values.columns().iter().filter(|column| column.is_valid(row)).count() != 1
        {
            return None;
        }
        return Some((name, Some(value.as_ref())));
    }
    let name = text(tag.as_ref(), row)?;
    let valid = array
        .fields()
        .iter()
        .zip(array.columns())
        .filter(|(field, column)| field.name() != "tag" && column.is_valid(row))
        .count();
    match array.column_by_name(name) {
        Some(value) if value.is_valid(row) && valid == 1 => Some((name, Some(value.as_ref()))),
        Some(_) => None,
        None if valid == 0 => Some((name, None)),
        None => None,
    }
}

/// The text at `row` of a string array.
fn text(array: &dyn Array, row: usize) -> Option<&str> {
    if !array.is_valid(row) {
        return None;
    }
    if let Some(array) = array.as_any().downcast_ref::<StringArray>() {
        Some(array.value(row))
    } else {
        Some(array.as_any().downcast_ref::<StringViewArray>()?.value(row))
    }
}

fn append(bytes: &[u8], charge: &mut Charge, output: &mut Vec<u8>) -> Result<(), MemoryError> {
    charge.reserve(output, bytes.len())?;
    output.extend_from_slice(bytes);
    Ok(())
}

pub(crate) struct FixedBits {
    pub number: Integer,
    pub fractional: u8,
}

pub(crate) fn fixed_bits(
    registry: &PortableRegistry,
    ty: &Type<PortableForm>,
) -> Option<FixedBits> {
    if ty.path.segments.first().is_none_or(|part| part != "substrate_fixed") {
        return None;
    }
    let TypeDef::Composite(record) = &ty.type_def else { return None };
    let [field] = record.fields.as_slice() else { return None };
    if field.name.as_deref() != Some("bits") {
        return None;
    }
    let TypeDef::Primitive(primitive) = &registry.resolve(field.ty.id)?.type_def else {
        return None;
    };
    let number = integer(primitive)?;
    let frac = ty.type_params.iter().find(|param| param.name == "Frac")?.ty.as_ref()?.id;
    let fractional = fraction(registry, frac)?;
    if u16::from(fractional) <= u16::from(number.bytes) * 8 {
        Some(FixedBits { number, fractional })
    } else {
        None
    }
}

fn fraction(registry: &PortableRegistry, mut id: u32) -> Option<u8> {
    let mut result: u8 = 0;
    for shift in 0..u8::BITS {
        let ty = registry.resolve(id)?;
        match ty.path.segments.last()?.as_str() {
            "UTerm" | "U0" => return Some(result),
            "UInt" => {
                let [high, low] = ty.type_params.as_slice() else { return None };
                let bit = registry.resolve(low.ty.as_ref()?.id)?.path.segments.last()?;
                match bit.as_str() {
                    "B0" => {}
                    "B1" => result |= 1_u8.checked_shl(shift)?,
                    _ => return None,
                }
                id = high.ty.as_ref()?.id;
            }
            _ => return None,
        }
    }
    registry
        .resolve(id)?
        .path
        .segments
        .last()
        .filter(|name| name.as_str() == "UTerm" || name.as_str() == "U0")
        .map(|_| result)
}

fn write_wide(
    array: &dyn Array,
    row: usize,
    charge: &mut Charge,
    output: &mut Vec<u8>,
) -> Result<bool, AlignmentError> {
    let Some(binary) = array.as_fixed_size_binary_opt() else { return Ok(false) };
    if binary.is_null(row) {
        return Ok(false);
    }
    let Ok(mut bytes) = <[u8; WIDE_BYTES]>::try_from(binary.value(row)) else {
        return Ok(false);
    };
    bytes.reverse();
    append(&bytes, charge, output)?;
    Ok(true)
}

fn integer(primitive: &TypeDefPrimitive) -> Option<Integer> {
    let (signed, bytes) = match primitive {
        TypeDefPrimitive::U8 => (false, 1),
        TypeDefPrimitive::U16 => (false, 2),
        TypeDefPrimitive::U32 => (false, 4),
        TypeDefPrimitive::U64 => (false, 8),
        TypeDefPrimitive::U128 => (false, 16),
        TypeDefPrimitive::I8 => (true, 1),
        TypeDefPrimitive::I16 => (true, 2),
        TypeDefPrimitive::I32 => (true, 4),
        TypeDefPrimitive::I64 => (true, 8),
        TypeDefPrimitive::I128 => (true, 16),
        TypeDefPrimitive::Bool
        | TypeDefPrimitive::Char
        | TypeDefPrimitive::Str
        | TypeDefPrimitive::U256
        | TypeDefPrimitive::I256 => return None,
    };
    Some(Integer { signed, bytes })
}

#[cfg(test)]
mod tests;
