//! Aligns logical values and derives deterministic keys from portable declarations.

use core::num::NonZeroUsize;
use core::ops::ControlFlow;
use core::{error, fmt};
use std::borrow::Cow;
use std::sync::Arc;

use arrow::array::{Array, AsArray as _, StringArray, StringViewArray, StructArray};
use arrow::datatypes::{DataType, Field, FieldRef, Fields};
use parity_scale_codec::{Compact, Encode as _};
use scale_info::TypeDefPrimitive;
use shukuzo_kernel::limits::Depth;

use crate::decode::program::declared::{Binding, Selection};
use crate::decode::program::{self, Program};
use crate::decode::{self, DecodeError};
use crate::memory::{Charge, MemoryError};
use crate::schema::declaration::{Bits, Tree};
use crate::schema::{OuterEnum, Place, SchemaError};
use crate::{encode, ss58};

/// A 256-bit value takes 32 encoded bytes.
const WIDE_BYTES: usize = 32;
const WIRE_TAGS: usize = 256;

/// The logical type accumulated while aligning a sequence of bound declarations.
#[derive(Debug)]
pub struct Shape {
    root: Node,
    allocation: Charge,
}

impl Shape {
    /// Reads the logical root without compiling its wire decoder.
    pub fn bound(
        name: &str,
        source: &Binding<'_>,
        charge: &mut Charge,
    ) -> Result<Self, AlignmentError> {
        Self::read(name, source.tree, Place::Root, charge)
    }

    /// Reads a root that reserves NULL for absence, such as a storage value.
    pub fn bound_reserved(
        name: &str,
        source: &Binding<'_>,
        charge: &mut Charge,
    ) -> Result<Self, AlignmentError> {
        Self::read(name, source.tree, Place::Member, charge)
    }

    /// Describes the incompatible members of two logical shapes at `path`.
    pub fn describe_pair(
        before: &Self,
        after: &Self,
        path: &[String],
        charge: &mut Charge,
    ) -> Result<(String, String), AlignmentError> {
        Node::describe_pair(&before.root, &after.root, path, charge)
    }

    /// Whether the selected fields need the runtime's error resolver.
    pub fn uses_errors(&self) -> bool {
        self.root.uses_errors(decode::ARROW)
    }

    /// Encodes a literal as this declaration stores it, retaining local compact encodings
    /// and enum indices. A value outside this declaration has no wire encoding.
    pub fn native_literal(
        &self,
        array: &dyn Array,
        row: usize,
        format: Option<ss58::Format>,
        charge: &mut Charge,
    ) -> Result<Option<Vec<u8>>, AlignmentError> {
        self.root.literal(array, row, Input::NativeLiteral, format, charge)
    }

    /// Whether both shapes admit the same values with the same encoded keys.
    pub fn same_encoding(&self, other: &Self) -> bool {
        self.root.same(&other.root, decode::ARROW)
    }

    /// Only a root option accepts NULL as a function argument.
    pub fn argument(&mut self) -> Result<(FieldRef, Arc<FieldOwner>), AlignmentError> {
        let (mut field, owner) = self.field(FieldMode::Public)?;
        let optional = self.root.place == Place::Root && matches!(self.root.kind, Kind::Option(_));
        Arc::make_mut(&mut field).set_nullable(optional);
        Ok((field, owner))
    }

    /// Restricts one declaration before merging. An empty path selects the whole root.
    pub fn project(mut self, paths: &[Vec<String>]) -> Result<Self, AlignmentError> {
        if !paths.is_empty() && paths.iter().all(|path| !path.is_empty()) {
            self.root.focus(paths, &mut self.allocation, decode::ARROW)?;
            self.allocation.resize(self.root.recipe_bytes(decode::ARROW, RecipeSize::Retained)?)?;
        }
        Ok(self)
    }

    /// Aligns the next declaration in order.
    ///
    /// # Panics
    ///
    /// Panics if the shapes belong to different budgets.
    pub fn merge(mut self, next: Self) -> Result<Self, AlignmentError> {
        self.allocation.absorb(next.allocation);
        self.root.merge(next.root, decode::ARROW, &mut self.allocation)?;
        self.allocation.resize(self.root.recipe_bytes(decode::ARROW, RecipeSize::Retained)?)?;
        Ok(self)
    }

    /// Retains the recipe alongside its public field for later selection and encoding.
    pub fn column(mut self) -> Result<Column<()>, AlignmentError> {
        let (field, field_owner) = self.field(FieldMode::Public)?;
        Ok(Column { shape: self, field, field_owner, sources: () })
    }

    /// Exports the selection and the reservation to keep with its field.
    pub fn finish(
        mut self,
        mode: FieldMode,
    ) -> Result<(Selection, Arc<FieldOwner>), AlignmentError> {
        let (field, owner) = self.field(mode)?;
        Ok((self.root.selection(field), owner))
    }

    fn read(
        name: &str,
        tree: &Tree,
        place: Place,
        charge: &mut Charge,
    ) -> Result<Self, AlignmentError> {
        let mut allocation = charge.split(0);
        let root = Node::read_bound(name, tree, place, decode::ARROW, &mut allocation)?;
        Ok(Self { root, allocation })
    }

    fn field(&mut self, mode: FieldMode) -> Result<(FieldRef, Arc<FieldOwner>), AlignmentError> {
        let mut owner = FieldOwner { allocation: self.allocation.split(0) };
        owner.allocation.grow(ARC_HEADER + size_of::<FieldOwner>())?;
        let field = Arc::new(self.root.field(mode, decode::ARROW, &mut owner)?);
        Ok((field, Arc::new(owner)))
    }
}

/// A portable root together with its own SCALE decoder.
#[derive(Debug)]
pub struct Declaration {
    shape: Shape,
    program: Program,
}

impl Declaration {
    /// Builds a declaration and its wire decoder directly from a bound declaration tree.
    pub fn bound(
        name: &str,
        source: &Binding<'_>,
        charge: &mut Charge,
    ) -> Result<Self, AlignmentError> {
        Self::compile(Shape::bound(name, source, charge)?, source, charge)
    }

    /// Builds a declaration whose root already reserves NULL for absence (such as a storage value).
    pub fn bound_reserved(
        name: &str,
        source: &Binding<'_>,
        charge: &mut Charge,
    ) -> Result<Self, AlignmentError> {
        Self::compile(Shape::bound_reserved(name, source, charge)?, source, charge)
    }

    /// The unprojected shape that describes the local wire encoding.
    pub const fn native(&self) -> &Shape {
        &self.shape
    }

    fn compile(
        shape: Shape,
        source: &Binding<'_>,
        charge: &mut Charge,
    ) -> Result<Self, AlignmentError> {
        let root = &shape.root;
        let mut owner = FieldOwner { allocation: charge.split(0) };
        let field = Arc::new(root.field(FieldMode::Wire, decode::ARROW, &mut owner)?);
        let program = Program::declared(source, &root.selection(field), charge)?;
        Ok(Self { shape, program })
    }

    fn shape(&self, paths: &[Vec<String>], charge: &mut Charge) -> Result<Shape, AlignmentError> {
        let mut allocation = charge.split(0);
        allocation.grow(self.shape.root.recipe_bytes(decode::ARROW, RecipeSize::Clone)?)?;
        Shape { root: self.shape.root.clone(), allocation }.project(paths)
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
    /// Two declarations have different logical types.
    Incompatible,
    /// Declarations disagree at a known named member.
    IncompatibleMember(String),
    /// An SS58 account literal failed validation in the chain's format.
    InvalidAccount {
        /// The rejected address text.
        text: String,
        /// Which SS58 check rejected it.
        error: ss58::DecodeError,
        /// The chain's expected SS58 prefix.
        format: u16,
    },
    /// The allocated output would exceed its admission.
    Memory(MemoryError),
    /// An account read or write ran without `properties.ss58Format`.
    MissingSs58Format,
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
            Self::InvalidAccount { text, error, format } => match error {
                ss58::DecodeError::TextTooLong => {
                    write!(f, "SS58 account exceeds {} characters", ss58::MAX_TEXT)
                }
                ss58::DecodeError::ChecksumMismatch
                | ss58::DecodeError::InvalidDigit
                | ss58::DecodeError::InvalidLength
                | ss58::DecodeError::PrefixMismatch => {
                    write!(f, "from_ss58: '{text}': {}", error.reason(*format))
                }
            },
            Self::MissingSs58Format => {
                f.write_str("ss58 requires properties.ss58Format in the chain specification")
            }
            Self::UnknownDeclaration => f.write_str("the alignment has no such declaration"),
            Self::Nesting => f.write_str("the aligned type exceeds the schema nesting limit"),
            Self::Schema(error) => error.fmt(f),
            Self::Decode(error) => error.fmt(f),
            Self::UnexpectedTrailingBytes => f.write_str("bytes follow the declared value"),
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
            Self::Arrow(error) => Some(error.as_ref()),
            Self::Memory(error) => Some(error),
            Self::Empty
            | Self::Incompatible
            | Self::IncompatibleMember(_)
            | Self::InvalidAccount { text: _, error: _, format: _ }
            | Self::MissingSs58Format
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

/// A logical shape and its public Arrow field.
#[derive(Debug)]
pub struct Column<S> {
    shape: Shape,
    field: FieldRef,
    field_owner: Arc<FieldOwner>,
    sources: S,
}

/// The programs used to encode index occurrences.
#[derive(Debug)]
pub struct Sources(Vec<Source>);

/// The logical type and deterministic key representation of ordered declarations.
pub type Domain = Column<Sources>;

/// Lifetime of an exported aligned Arrow field and the shared children it references.
#[derive(Debug)]
pub struct FieldOwner {
    allocation: Charge,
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

impl<S> Column<S> {
    /// The recipe underlying this field.
    pub const fn shape(&self) -> &Shape {
        &self.shape
    }

    /// The reservation for the recipe and its public field.
    pub fn retained_bytes(&self) -> usize {
        self.shape.allocation.bytes() + self.field_owner.allocation.bytes()
    }

    /// The selection for compiling a bound declaration directly into this domain's column.
    pub fn selection(&self) -> Selection {
        self.shape.root.selection(Arc::clone(&self.field))
    }

    /// Whether this aligned root is an SDK account.
    pub const fn is_account(&self) -> bool {
        matches!(self.shape.root.kind, Kind::Leaf(Leaf::Account))
    }

    /// Whether this aligned domain contains any SDK `ModuleError`.
    pub fn uses_errors(&self) -> bool {
        self.shape.uses_errors()
    }

    /// The aligned Arrow field, with enum arms named by the declarations.
    pub const fn field(&self) -> &FieldRef {
        &self.field
    }

    /// Clones the aligned field with the reservation to keep when exporting it from the domain.
    pub fn field_with_owner(&self) -> (FieldRef, Arc<FieldOwner>) {
        (Arc::clone(&self.field), Arc::clone(&self.field_owner))
    }

    /// Whether both domains admit the same values with the same encoded keys.
    pub fn same_encoding(&self, other: &Self) -> bool {
        self.shape.same_encoding(&other.shape)
    }
}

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
        Self::build(older.iter().chain(newer), &[], FieldMode::Public, charge)
    }

    /// Admits the aligned recipe, Arrow field tree, and sources before allocating them.
    /// Callers exporting the field use [`Self::field_with_owner`] to retain its reservation.
    /// Source codecs share the declarations' layouts without reserving them again.
    pub fn new_charged(
        declarations: &[Declaration],
        charge: &mut Charge,
    ) -> Result<Self, AlignmentError> {
        match Self::build(declarations.iter(), &[], FieldMode::Public, charge) {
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
        Self::build(declarations.iter(), paths, FieldMode::Public, charge)
    }

    /// Tests which local declaration causes a reported projected disagreement.
    pub fn compare_projected(
        earlier: &Declaration,
        later: &Declaration,
        paths: &[Vec<String>],
        charge: &mut Charge,
    ) -> Result<(), AlignmentError> {
        Self::build([earlier, later].into_iter(), paths, FieldMode::Public, charge).map(drop)
    }

    /// Decodes exactly one value of a local declaration and writes its aligned key.
    pub fn occurrence<'value>(
        &self,
        declaration: usize,
        bytes: &'value [u8],
        charge: &mut Charge,
    ) -> Result<Cow<'value, [u8]>, AlignmentError> {
        let source = self.sources.0.get(declaration).ok_or(AlignmentError::UnknownDeclaration)?;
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
        let source = source.program.decoder(1, &mut workspace)?;
        let (source, rest) = source.append(bytes, &mut workspace)?;
        if !rest.is_empty() {
            return Err(AlignmentError::UnexpectedTrailingBytes);
        }
        let source = source.finish(&mut workspace)?;
        let Some(key) =
            self.shape.root.literal(source.value().as_ref(), 0, Input::Occurrence, None, charge)?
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
        format: Option<ss58::Format>,
        charge: &mut Charge,
    ) -> Result<Option<Vec<u8>>, AlignmentError> {
        self.shape.root.literal(array, row, Input::Literal, format, charge)
    }

    fn build<'input, I: Iterator<Item = &'input Declaration> + Clone>(
        declarations: I,
        paths: &[Vec<String>],
        mode: FieldMode,
        charge: &mut Charge,
    ) -> Result<Self, AlignmentError> {
        let mut remaining = declarations.clone();
        let Some(first) = remaining.next() else { return Err(AlignmentError::Empty) };
        let mut shape = first.shape(paths, charge)?;
        for next in remaining {
            shape = shape.merge(next.shape(paths, charge)?)?;
        }
        let (field, field_owner) = shape.field(mode)?;
        let mut sources = Vec::new();
        shape.allocation.reserve(&mut sources, declarations.clone().count())?;
        sources.extend(declarations.map(|declaration| Source {
            program: declaration.program.clone(),
            native: declaration.shape.root.native(decode::ARROW)
                && shape.same_encoding(&declaration.shape),
        }));
        Ok(Self { shape, field, field_owner, sources: Sources(sources) })
    }
}

/// How the selection represents accounts, errors and outer references.
#[derive(Debug, Clone, Copy)]
pub enum FieldMode {
    /// Nested calls refer to other rows by position.
    Call,
    /// Columns use the chain's public representation.
    Public,
    /// Public columns on a chain without an SS58 format cannot display accounts.
    WithoutSs58,
    /// Leaves keep their wire representation.
    Wire,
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

#[derive(Debug, Clone, PartialEq, Eq)]
enum Leaf {
    Primitive(TypeDefPrimitive),
    Account,
    ModuleError,
    Bytes(Option<u32>),
    Bits(Bits),
    Outer(OuterEnum),
    Recursive,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Integer {
    signed: bool,
    bytes: u8,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Identity {
    Account,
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

fn child_paths<'paths, P: AsRef<[String]>>(
    paths: &'paths [P],
    name: &str,
    charge: &mut Charge,
) -> Result<Vec<&'paths [String]>, MemoryError> {
    let mut output = Vec::new();
    charge.reserve(&mut output, paths.len())?;
    for path in paths {
        if let [member, children @ ..] = path.as_ref()
            && member == name
        {
            output.push(children);
        }
    }
    Ok(output)
}

fn field_bytes(field: &Field) -> usize {
    ARC_HEADER + size_of::<Field>() + field.name().len()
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

#[derive(Clone, Copy, PartialEq, Eq)]
enum Reservation {
    Free,
    Parent,
}

impl Node {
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
                mark_compact(&mut node);
                return Ok(node);
            }
            Tree::Primitive(TypeDefPrimitive::U256) => Kind::Wide { signed: false },
            Tree::Primitive(TypeDefPrimitive::I256) => Kind::Wide { signed: true },
            Tree::Primitive(primitive) => Kind::Leaf(Leaf::Primitive(primitive.clone())),
            Tree::Account => {
                identity = Some(Identity::Account);
                Kind::Leaf(Leaf::Account)
            }
            Tree::ModuleError => Kind::Leaf(Leaf::ModuleError),
            Tree::Bytes(length) => Kind::Leaf(Leaf::Bytes(*length)),
            Tree::Bits(bits) => Kind::Leaf(Leaf::Bits(*bits)),
            Tree::OuterCall => Kind::Leaf(Leaf::Outer(OuterEnum::Call)),
            Tree::OuterEvent => Kind::Leaf(Leaf::Outer(OuterEnum::Event)),
            Tree::Recursive(_) => Kind::Leaf(Leaf::Recursive),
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
            Tree::Enum(variants) => bound_enum(variants, below, charge)?,
        };
        let field = simple_field(name, DataType::Null, charge)?;
        wrappers.shrink_to_fit();
        Ok(Self { field, wrappers, kind, compact: false, place, identity })
    }

    fn selection(&self, field: FieldRef) -> Selection {
        let mut selection = Selection::new(field);
        self.mark_reserved(&mut Vec::new(), Reservation::Free, &mut selection);
        selection
    }

    fn mark_reserved<'node>(
        &'node self,
        path: &mut Vec<&'node str>,
        reservation: Reservation,
        selection: &mut Selection,
    ) {
        match &self.kind {
            Kind::Option(some) => {
                if self.place != Place::Root || reservation == Reservation::Parent {
                    if reservation == Reservation::Free {
                        selection.reserve(path);
                    }
                    path.push("Some");
                    some.mark_reserved(path, Reservation::Free, selection);
                    let _ = path.pop();
                } else {
                    some.mark_reserved(path, Reservation::Parent, selection);
                }
            }
            Kind::Record { members, names: _ } => {
                for member in members {
                    path.push(member.node.field.name());
                    let member_reservation = if member.order.was_missing() {
                        selection.reserve(path);
                        Reservation::Parent
                    } else {
                        Reservation::Free
                    };
                    member.node.mark_reserved(path, member_reservation, selection);
                    let _ = path.pop();
                }
            }
            Kind::Enum(arms) => {
                for arm in arms {
                    if !matches!(arm.payload.kind, Kind::Unit) {
                        path.push(arm.payload.field.name());
                        arm.payload.mark_reserved(path, Reservation::Free, selection);
                        let _ = path.pop();
                    }
                }
            }
            Kind::List { item, length: _ } => {
                path.push("item");
                item.mark_reserved(path, Reservation::Free, selection);
                let _ = path.pop();
            }
            Kind::Leaf(_) | Kind::Unit | Kind::Wide { signed: _ } => {}
        }
    }

    /// A path follows names until the member it uses. Its ancestors supply shape but do
    /// not compare wrapper identities or sibling types that the statement never reads.
    fn focus<P: AsRef<[String]>>(
        &mut self,
        paths: &[P],
        charge: &mut Charge,
        depth: Depth,
    ) -> Result<(), AlignmentError> {
        if paths.is_empty() || paths.iter().any(|path| path.as_ref().is_empty()) {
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
                let mut selected = Vec::new();
                charge.reserve(&mut selected, arms.len())?;
                for mut arm in core::mem::take(arms) {
                    let mut arm_paths = charge.split(0);
                    let members = child_paths(paths, arm.payload.field.name(), &mut arm_paths)?;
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
            Kind::Option(some) => {
                let mut workspace = charge.split(0);
                let requested = child_paths(paths, "Some", &mut workspace)?;
                if !requested.is_empty() {
                    some.focus(&requested, charge, below)?;
                }
                self.wrappers = Vec::new();
            }
            Kind::List { item, length: _ } => item.focus(paths, charge, below)?,
            Kind::Leaf(_) | Kind::Unit | Kind::Wide { signed: _ } => {}
        }
        Ok(())
    }

    /// A clone reserves the length of each vector and string. A retained recipe may have
    /// spare capacity after projection or merging.
    fn recipe_bytes(&self, depth: Depth, size: RecipeSize) -> Result<usize, AlignmentError> {
        let below = descend(depth)?;
        let mut bytes = size.elements(self.wrappers.len(), self.wrappers.capacity())
            * size_of::<String>()
            + field_bytes(&self.field);
        for wrapper in &self.wrappers {
            bytes += size.elements(wrapper.len(), wrapper.capacity());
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
        self.field = node.field;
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

    fn field(
        &self,
        mode: FieldMode,
        depth: Depth,
        owner: &mut FieldOwner,
    ) -> Result<Field, AlignmentError> {
        owner.allocation.grow(field_bytes(&self.field))?;
        let datatype = self.datatype(mode, depth, owner)?;
        Ok(self.field.as_ref().clone().with_data_type(datatype))
    }

    fn datatype(
        &self,
        mode: FieldMode,
        depth: Depth,
        owner: &mut FieldOwner,
    ) -> Result<DataType, AlignmentError> {
        let below = descend(depth)?;
        Ok(match &self.kind {
            Kind::Leaf(leaf) => leaf.datatype(mode, owner)?,
            Kind::Unit => DataType::Boolean,
            Kind::Wide { signed: _ } => DataType::FixedSizeBinary(32),
            Kind::Record { members, names: _ } => DataType::Struct(ordered_fields(
                members,
                |member| member.order,
                owner,
                |member, owner| {
                    let mut field = if member.order.was_missing()
                        && let Kind::Option(some) = &member.node.kind
                    {
                        owner.allocation.grow(field_bytes(&member.node.field))?;
                        let datatype = some.flat_option_datatype(mode, below, owner)?;
                        member.node.field.as_ref().clone().with_data_type(datatype)
                    } else {
                        member.node.field(mode, below, owner)?
                    };
                    if member.order.was_missing() {
                        field.set_nullable(true);
                    }
                    Ok(field)
                },
            )?),
            Kind::List { item, length } => {
                let item = Arc::new(item.field(mode, below, owner)?);
                match length {
                    Some(length @ 1..) => DataType::FixedSizeList(
                        item,
                        i32::try_from(*length).expect("a validated array length fits i32"),
                    ),
                    Some(0) | None => DataType::List(item),
                }
            }
            Kind::Enum(arms) => flat_enum(arms, mode, below, owner)?,
            Kind::Option(some) if self.place == Place::Root => some.datatype(mode, below, owner)?,
            Kind::Option(some) => some.flat_option_datatype(mode, below, owner)?,
        })
    }

    fn flat_option_datatype(
        &self,
        mode: FieldMode,
        depth: Depth,
        owner: &mut FieldOwner,
    ) -> Result<DataType, AlignmentError> {
        owner.allocation.grow(2 * ARC_HEADER + 2 * size_of::<FieldRef>())?;
        let tag = Arc::new(Field::new("tag", DataType::Utf8View, false));
        let some = Arc::new(self.field(mode, depth, owner)?.with_name("Some").with_nullable(true));
        Ok(DataType::Struct(Fields::from([tag, some])))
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

    fn describe_pair(
        before: &Self,
        after: &Self,
        path: &[String],
        charge: &mut Charge,
    ) -> Result<(String, String), AlignmentError> {
        let left = before.at_path(path);
        let right = after.at_path(path);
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
                | Kind::List { item: _, length: _ }
                | Kind::Option(_) => None,
            };
            current = next?;
        }
        Some(current)
    }

    fn uses_errors(&self, depth: Depth) -> bool {
        let Some(below) = depth.descend() else { return false };
        match &self.kind {
            Kind::Leaf(Leaf::ModuleError) => true,
            Kind::Leaf(_) | Kind::Unit | Kind::Wide { signed: _ } => false,
            Kind::Record { members, names: _ } => {
                members.iter().any(|member| member.node.uses_errors(below))
            }
            Kind::Option(inner) | Kind::List { item: inner, length: _ } => inner.uses_errors(below),
            Kind::Enum(arms) => arms.iter().any(|arm| arm.payload.uses_errors(below)),
        }
    }

    fn describe_type(&self, charge: &mut Charge) -> Result<String, AlignmentError> {
        let mut owner = FieldOwner { allocation: charge.split(0) };
        let datatype = self.datatype(FieldMode::Public, decode::ARROW, &mut owner)?;
        Ok(format!("{datatype}"))
    }

    fn literal(
        &self,
        array: &dyn Array,
        row: usize,
        input: Input,
        format: Option<ss58::Format>,
        charge: &mut Charge,
    ) -> Result<Option<Vec<u8>>, AlignmentError> {
        let mut output = Vec::new();
        let mut allocation = charge.split(0);
        let mut sink =
            LiteralOutput { input, format, charge: &mut allocation, output: &mut output };
        if self.write(array, row, decode::ARROW, &mut sink)? {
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
                compact_literal(leaf, array, row, sink.format, sink.charge, sink.output)
            }
            Kind::Leaf(leaf) => leaf.write(array, row, sink.format, sink.charge, sink.output),
            Kind::Unit => Ok(array
                .as_boolean_opt()
                .is_some_and(|array| array.is_valid(row) && array.value(row))),
            Kind::Wide { signed: _ } => write_wide(array, row, sink.charge, sink.output),
            Kind::Record { members, names: _ } => {
                let Some(array) = array.as_struct_opt() else { return Ok(false) };
                if array.is_null(row) {
                    return Ok(false);
                }
                write_members(members, array, row, below, sink)
            }
            Kind::Option(some) => {
                let Some(value) = option_value(array, row, place) else { return Ok(false) };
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
}

fn write_members(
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
        let place = if member.order.was_missing() && !matches!(sink.input, Input::Occurrence) {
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

impl Leaf {
    fn number(&self) -> Option<Integer> {
        match self {
            Self::Primitive(primitive) => integer(primitive),
            Self::Account
            | Self::ModuleError
            | Self::Bytes(_)
            | Self::Bits(_)
            | Self::Outer(_)
            | Self::Recursive => None,
        }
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
        if self == &other { Ok(()) } else { Err(AlignmentError::Incompatible) }
    }

    fn same(&self, other: &Self) -> bool {
        self == other
    }

    fn datatype(
        &self,
        mode: FieldMode,
        owner: &mut FieldOwner,
    ) -> Result<DataType, AlignmentError> {
        Ok(match self {
            Self::Primitive(primitive) => primitive_datatype(primitive),
            Self::Account => match mode {
                FieldMode::Public | FieldMode::Call => DataType::Utf8View,
                FieldMode::WithoutSs58 => return Err(AlignmentError::MissingSs58Format),
                FieldMode::Wire => DataType::FixedSizeBinary(32),
            },
            Self::ModuleError => match mode {
                FieldMode::Public | FieldMode::WithoutSs58 | FieldMode::Call => {
                    let pallet = simple_field("pallet", DataType::Utf8View, &mut owner.allocation)?;
                    let name = simple_field("name", DataType::Utf8View, &mut owner.allocation)?;
                    let value = simple_field("value", DataType::Utf8View, &mut owner.allocation)?;
                    DataType::Struct(fields(vec![pallet, name, value], &mut owner.allocation)?)
                }
                FieldMode::Wire => DataType::FixedSizeBinary(5),
            },
            Self::Bytes(None | Some(0)) | Self::Recursive => DataType::BinaryView,
            Self::Bytes(Some(length)) => {
                let Ok(length) = i32::try_from(*length) else {
                    return Err(AlignmentError::Incompatible);
                };
                DataType::FixedSizeBinary(length)
            }
            Self::Bits(_) => {
                let item = Arc::new(Field::new_list_field(DataType::Boolean, false));
                owner.allocation.grow(field_bytes(&item))?;
                DataType::List(item)
            }
            Self::Outer(which) => {
                let pallet = simple_field("pallet", DataType::Utf8View, &mut owner.allocation)?;
                let name = simple_field("name", DataType::Utf8View, &mut owner.allocation)?;
                let reference = if matches!((mode, which), (FieldMode::Call, OuterEnum::Call)) {
                    simple_field("call", DataType::UInt32, &mut owner.allocation)?
                } else {
                    simple_field("encoded", DataType::BinaryView, &mut owner.allocation)?
                };
                DataType::Struct(fields(vec![pallet, name, reference], &mut owner.allocation)?)
            }
        })
    }

    fn write(
        &self,
        array: &dyn Array,
        row: usize,
        format: Option<ss58::Format>,
        charge: &mut Charge,
        output: &mut Vec<u8>,
    ) -> Result<bool, AlignmentError> {
        if array.is_null(row) {
            return Ok(false);
        }
        let mut scratch = Vec::new();
        let ok = match self {
            Self::Primitive(primitive) => write_primitive(primitive, array, row, &mut scratch)?,
            Self::Account => {
                if let Some(value) = text(array, row) {
                    let Some(format) = format else {
                        return Err(AlignmentError::MissingSs58Format);
                    };
                    let bytes =
                        format.decode(value).map_err(|error| AlignmentError::InvalidAccount {
                            text: String::from(value),
                            error,
                            format: format.number(),
                        })?;
                    scratch.extend_from_slice(&bytes);
                    true
                } else {
                    write_fixed_bytes(32, array, row, &mut scratch)
                }
            }
            Self::ModuleError => write_fixed_bytes(5, array, row, &mut scratch),
            Self::Bytes(Some(length)) => write_fixed_bytes(*length, array, row, &mut scratch),
            Self::Bytes(None) => {
                if !matches!(array.data_type(), DataType::Binary | DataType::BinaryView) {
                    return Ok(false);
                }
                encode::write_leaf(program::Leaf::Bytes(None), array, row, &mut scratch)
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
                write_binary(encoded.as_ref(), row, &mut scratch)
            }
            Self::Recursive => write_binary(array, row, &mut scratch),
        };
        if !ok {
            return Ok(false);
        }
        append(&scratch, charge, output)?;
        Ok(true)
    }
}

fn write_binary(array: &dyn Array, row: usize, output: &mut Vec<u8>) -> bool {
    if let Some(views) = array.as_binary_view_opt() {
        output.extend_from_slice(views.value(row));
    } else if let Some(bytes) = array.as_binary_opt::<i32>() {
        output.extend_from_slice(bytes.value(row));
    } else {
        return false;
    }
    true
}

fn write_primitive(
    primitive: &TypeDefPrimitive,
    array: &dyn Array,
    row: usize,
    output: &mut Vec<u8>,
) -> Result<bool, AlignmentError> {
    let datatype = primitive_datatype(primitive);
    let cast;
    let (array, row) = if integer(primitive).is_some() && array.data_type() != &datatype {
        if !array.data_type().is_integer()
            && !matches!(
                array.data_type(),
                DataType::Decimal32(_, 0)
                    | DataType::Decimal64(_, 0)
                    | DataType::Decimal128(_, 0)
                    | DataType::Decimal256(_, 0)
            )
        {
            return Ok(false);
        }
        let one = array.slice(row, 1);
        cast = arrow::compute::cast(one.as_ref(), &datatype)?;
        if cast.is_null(0) {
            return Ok(false);
        }
        (cast.as_ref(), 0)
    } else {
        (array, row)
    };
    if !matches_leaf_type(primitive, array.data_type()) {
        return Ok(false);
    }
    Ok(encode::write_leaf(program::Leaf::primitive(primitive), array, row, output))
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

fn bound_enum(
    variants: &[crate::schema::declaration::Arm],
    below: Depth,
    charge: &mut Charge,
) -> Result<Kind, AlignmentError> {
    let mut arms = Vec::new();
    charge.reserve(&mut arms, variants.len())?;
    for arm in variants {
        if arm.name == "tag" {
            return Err(AlignmentError::IncompatibleMember(arm.name.clone()));
        }
        let payload = match arm.fields.as_slice() {
            [] => Node {
                field: simple_field(&arm.name, DataType::Boolean, charge)?,
                wrappers: Vec::new(),
                kind: Kind::Unit,
                compact: false,
                place: Place::Member,
                identity: None,
            },
            [(None, single)] => Node::read_bound(&arm.name, single, Place::Member, below, charge)?,
            [_, ..] => Node {
                field: simple_field(&arm.name, DataType::Null, charge)?,
                wrappers: Vec::new(),
                kind: bound_record(&arm.fields, below, charge)?,
                compact: false,
                place: Place::Root,
                identity: None,
            },
        };
        arms.push(Arm { tag: u64::from(arm.index), payload, order: Appearance::new(arms.len()) });
    }
    Ok(Kind::Enum(arms))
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
    mode: FieldMode,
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
                Ok(arm.payload.field(mode, depth, owner)?.with_nullable(true))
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
    format: Option<ss58::Format>,
    charge: &mut Charge,
    output: &mut Vec<u8>,
) -> Result<bool, AlignmentError> {
    let mut workspace = charge.split(0);
    let mut value = Vec::new();
    if !leaf.write(array, row, format, &mut workspace, &mut value)? {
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

fn mark_compact(mut node: &mut Node) {
    // Bound: each step descends one level of a finite tree into its single member until a leaf or
    // non-singleton node.
    loop {
        match &mut node.kind {
            Kind::Leaf(_) => {
                node.compact = true;
                return;
            }
            Kind::Record { members, names: _ } => {
                let [single] = members.as_mut_slice() else { return };
                node = &mut single.node;
            }
            Kind::Unit
            | Kind::Wide { signed: _ }
            | Kind::Option(_)
            | Kind::List { item: _, length: _ }
            | Kind::Enum(_) => return,
        }
    }
}

struct LiteralOutput<'write> {
    input: Input,
    format: Option<ss58::Format>,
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
        Some(array) => arm(array, row),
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

fn option_value(array: &dyn Array, row: usize, place: Place) -> Option<OptionArm<'_>> {
    if place == Place::Root {
        return Some(if array.data_type().is_null() || array.is_null(row) {
            OptionArm::None
        } else {
            OptionArm::Some(array)
        });
    }
    let struct_array = array.as_struct_opt()?;
    let (tag, payload) = arm(struct_array, row)?;
    match tag {
        "None" => Some(OptionArm::None),
        "Some" => Some(OptionArm::Some(payload?)),
        _ => None,
    }
}

fn arm(array: &StructArray, row: usize) -> Option<(&str, Option<&dyn Array>)> {
    let tag = array.column_by_name("tag")?;
    if !array.is_valid(row) || !tag.is_valid(row) {
        return None;
    }
    let name = text(tag.as_ref(), row)?;
    // reason: a StructArray has one column per field.
    let valid = array
        .fields()
        .iter()
        .zip(array.columns())
        .filter(|(field, column)| field.name() != "tag" && column.is_valid(row))
        .count();
    match array.column_by_name(name) {
        Some(value) if value.is_valid(row) && valid == 1 => Some((name, Some(value.as_ref()))),
        None if valid == 0 => Some((name, None)),
        Some(_) | None => None,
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
