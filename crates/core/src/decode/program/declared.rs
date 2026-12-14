//! Compiles a declaration in wire order against the selected result fields in column order.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow::datatypes::{DataType, FieldRef};
use scale_bits::scale::format::Format;
use scale_info::TypeDefPrimitive;

use crate::decode::program::{
    self, Compiler, Layout, Leaf, Node, Op, Program, Region, Sequence, Skip, Tag, Tags, Variant,
    Walk,
};
use crate::decode::{self, DecodeError, Depth, admission};
use crate::memory::Charge;
use crate::schema::alignment::AlignmentError;
use crate::schema::declaration::{Choice, Fields, Payload, Tree, Variants, Wire};

pub(crate) use outer::Encoded;
pub use outer::SelectedArm;

mod outer;

/// The shared output field and the positions where NULL already means absence.
/// Projection preserves member names, including the item of a list.
#[derive(Debug)]
pub struct Selection {
    field: FieldRef,
    nulls: Nulls,
}

#[derive(Debug, Default)]
struct Nulls {
    absent: bool,
    members: BTreeMap<String, Self>,
}

impl Selection {
    /// Selects the whole field.
    pub fn new(field: FieldRef) -> Self {
        Self { field, nulls: Nulls::default() }
    }

    /// Reserves NULL for absence at a member path, empty for the root.
    pub fn reserve(&mut self, path: &[&str]) {
        let mut nulls = &mut self.nulls;
        for &name in path {
            nulls = nulls.members.entry(String::from(name)).or_default();
        }
        nulls.absent = true;
    }

    /// Narrows the selection to the given Arrow field paths.
    pub fn project(mut self, paths: &[&[usize]]) -> Result<Self, DecodeError> {
        self.field = decode::select(&self.field, paths)?;
        Ok(self)
    }

    /// The field shared by every declaration in this selection.
    pub const fn field(&self) -> &FieldRef {
        &self.field
    }
}

/// The roots and definitions used to read one value in its selected runtime.
#[derive(Clone, Copy, Debug)]
pub struct Binding<'tree> {
    /// The member to read.
    pub tree: &'tree Tree,
    /// Its local recursive definitions, in first-use order.
    pub definitions: &'tree [Tree],
    /// The selected runtime's call and event declarations.
    pub outer: [Option<&'tree Arc<Wire<Tree>>>; 2],
}

impl<'tree> From<&'tree Tree> for Binding<'tree> {
    fn from(tree: &'tree Tree) -> Self {
        Self { tree, definitions: &[], outer: [None, None] }
    }
}

impl<'tree> From<&'tree Wire<Tree>> for Binding<'tree> {
    fn from(wire: &'tree Wire<Tree>) -> Self {
        Self { tree: &wire.root, definitions: &wire.definitions, outer: [None, None] }
    }
}

// One scope for the declaration, one for each symbolic outer.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Scope {
    Member,
    Call,
    Event,
}

type MemberReport<'a> = dyn FnMut(Binding<'_>) -> Result<Option<u32>, AlignmentError> + 'a;

enum Report<'a> {
    Account,
    Members(&'a mut MemberReport<'a>),
}

struct Target<'tree> {
    report: Option<Report<'tree>>,
    source: Binding<'tree>,
    scope: Scope,
    slots: BTreeMap<(Scope, Option<u32>), u32>,
    pending: Vec<(Scope, &'tree Tree)>,
    references: Vec<(u32, u32)>,
    reserved: Vec<u32>,
    allocation: Charge,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Place {
    Ordinary,
    Reserved,
    Compact,
}

#[derive(Clone, Copy)]
struct Part {
    pass: Skip,
    write: Option<u32>,
    /// Native columns in wire order, eligible for the stride writer.
    direct: bool,
}

impl Program {
    /// Compiles a wire declaration into the selected column.
    pub fn declared<'tree, Source: Into<Binding<'tree>>>(
        source: Source,
        selection: &Selection,
        charge: &mut Charge,
    ) -> Result<Self, AlignmentError> {
        let source = source.into();
        Self::from_payload(
            source,
            Payload::Single(source.tree),
            Place::Ordinary,
            selection,
            None,
            charge,
        )
    }

    /// Compiles a wire walk that reports each occurrence of the SDK account type.
    pub fn address<'tree, Source: Into<Binding<'tree>>>(
        source: Source,
        charge: &mut Charge,
    ) -> Result<Self, AlignmentError> {
        let source = source.into();
        let field = Arc::new(arrow::datatypes::Field::new("address", DataType::Null, true));
        Self::from_payload(
            source,
            Payload::Single(source.tree),
            Place::Ordinary,
            &Selection::new(field),
            Some(Report::Account),
            charge,
        )
    }

    /// Compiles a wire walk that validates one value without writing output columns.
    pub fn skip_declared<'tree, Source: Into<Binding<'tree>>>(
        source: Source,
        charge: &mut Charge,
    ) -> Result<Self, AlignmentError> {
        let source = source.into();
        let field = Arc::new(arrow::datatypes::Field::new("skip", DataType::Null, true));
        Self::from_payload(
            source,
            Payload::Single(source.tree),
            Place::Ordinary,
            &Selection::new(field),
            None,
            charge,
        )
    }

    /// Compiles the same wire walk with local member numbers for scans. A binding is chosen
    /// once for each declaration site, including sites inside a recursive body.
    pub fn reporting<
        'tree,
        Source: Into<Binding<'tree>>,
        Bind: FnMut(Binding<'_>) -> Result<Option<u32>, AlignmentError>,
    >(
        source: Source,
        selection: &Selection,
        mut report: Bind,
        charge: &mut Charge,
    ) -> Result<Self, AlignmentError> {
        let source = source.into();
        Self::from_payload(
            source,
            Payload::Single(source.tree),
            Place::Ordinary,
            selection,
            Some(Report::Members(&mut report)),
            charge,
        )
    }

    fn from_payload<'tree>(
        source: Binding<'tree>,
        payload: Payload<'_>,
        place: Place,
        selection: &Selection,
        report: Option<Report<'tree>>,
        charge: &mut Charge,
    ) -> Result<Self, AlignmentError> {
        let field = selection.field();
        let target = Target {
            report,
            source,
            scope: Scope::Member,
            slots: BTreeMap::new(),
            pending: Vec::new(),
            references: Vec::new(),
            reserved: Vec::new(),
            allocation: charge.split(0),
        };
        let reported = BTreeSet::new();
        let mut compiler = Compiler::new(target, &reported);
        admission::reserve(
            &mut compiler.schema.allocation,
            size_of::<Layout>() + 2 * size_of::<usize>(),
        )?;
        let root = compiler.output(None, field, Some(&selection.nulls), Some(1), Depth::ROOT)?;
        let part = match payload {
            Payload::Single(tree) => compiler.part(tree, Some(root), place, Depth::ROOT)?,
            Payload::Record(fields) => compiler.record(
                fields,
                Some(root),
                place,
                Depth::ROOT.descend().ok_or(AlignmentError::Nesting)?,
            )?,
            Payload::Unit => {
                compiler.part(&Tree::Record(Vec::new()), Some(root), place, Depth::ROOT)?
            }
        };
        let recursive = compiler.resolve()?;
        let op = part.write.expect("a selected root has an operation");
        let allocation = core::mem::take(&mut compiler.schema.allocation);
        Ok(compiler
            .finish(Arc::clone(field), op, part.pass, None, true, recursive)
            .own_build(allocation))
    }
}

fn member_error(error: AlignmentError, member: &str) -> AlignmentError {
    let path = match error {
        AlignmentError::UnknownDeclaration => String::from(member),
        AlignmentError::Decode(DecodeError::MissingDeclaration { path }) => {
            format!("{member}.{path}")
        }
        other => return other,
    };
    DecodeError::MissingDeclaration { path }.into()
}

impl Compiler<'_, Target<'_>> {
    fn reference(&mut self, scope: Scope, local: Option<u32>) -> Result<Skip, AlignmentError> {
        let recursive = self.slot(scope, local)?;
        // Each occurrence belongs to its own selected field. Only the body is shared.
        let walk = program::to_id(self.walks.len());
        self.schema.references.push((walk, recursive));
        Ok(self.walk(Walk::Fields(Box::default())))
    }

    fn slot(&mut self, scope: Scope, local: Option<u32>) -> Result<u32, AlignmentError> {
        if let Some(&slot) = self.schema.slots.get(&(scope, local)) {
            return Ok(slot);
        }
        let source = self.schema.source;
        let outer = match scope {
            Scope::Member => None,
            Scope::Call => source.outer[0],
            Scope::Event => source.outer[1],
        };
        let tree = match (scope, local, outer) {
            (Scope::Member, Some(index), _) => source.definitions.get(program::to_usize(index)),
            (_, Some(index), Some(wire)) => wire.definitions.get(program::to_usize(index)),
            (_, None, Some(wire)) => Some(&wire.root),
            (_, _, None) => None,
        }
        .ok_or(AlignmentError::UnknownDeclaration)?;
        admission::reserve(&mut self.schema.allocation, 4 * size_of::<(Scope, &Tree, Skip)>())?;
        let slot = program::to_id(self.schema.pending.len());
        let _ = self.schema.slots.insert((scope, local), slot);
        self.schema.pending.push((scope, tree));
        Ok(slot)
    }

    fn resolve(&mut self) -> Result<usize, AlignmentError> {
        let mut bodies = Vec::with_capacity(self.schema.pending.len());
        // A body is enqueued once per local definition, even when it refers back to itself.
        while let Some(&(scope, tree)) = self.schema.pending.get(bodies.len()) {
            self.schema.scope = scope;
            bodies.push(self.part(tree, None, Place::Ordinary, Depth::ROOT)?.pass);
        }
        for &(walk, recursive) in &self.schema.references {
            let inner = *program::entry(&bodies, recursive);
            *program::entry_mut(&mut self.walks, walk) = Walk::Nested { recursive, inner };
        }
        Ok(bodies.len())
    }

    fn output(
        &mut self,
        parent: Option<u32>,
        field: &FieldRef,
        nulls: Option<&Nulls>,
        rows: Option<usize>,
        depth: Depth,
    ) -> Result<u32, AlignmentError> {
        let below = depth.descend().ok_or(AlignmentError::Nesting)?;
        admission::vector::<Node>(&mut self.schema.allocation, 4)?;
        let node = self.node(parent, field, rows);
        let nulls = match parent {
            Some(_) => nulls.and_then(|roles| roles.members.get(field.name())),
            None => nulls,
        };
        if nulls.is_some_and(|role| role.absent) {
            self.schema.reserved.push(node);
        }
        #[expect(
            clippy::wildcard_enum_match_arm,
            reason = "only Arrow containers have child fields"
        )]
        match field.data_type() {
            DataType::Struct(fields) => {
                for child in fields {
                    let _ = self.output(Some(node), child, nulls, rows, below)?;
                }
            }
            DataType::List(item) => {
                let _ = self.output(Some(node), item, nulls, None, below)?;
            }
            DataType::FixedSizeList(item, length) => {
                let length = usize::try_from(*length).map_err(|_| AlignmentError::Incompatible)?;
                let count = rows.and_then(|rows| rows.checked_mul(length));
                let _ = self.output(Some(node), item, nulls, count, below)?;
            }
            _ => {}
        }
        Ok(node)
    }

    fn child(&self, parent: u32, name: &str) -> Option<u32> {
        let children = &program::entry(&self.nodes, parent).children;
        children
            .iter()
            .copied()
            .find(|&node| program::entry(&self.nodes, node).field.name() == name)
    }

    fn data(&self, node: u32) -> &DataType {
        program::entry(&self.nodes, node).field.data_type()
    }

    fn part(
        &mut self,
        tree: &Tree,
        output: Option<u32>,
        place: Place,
        depth: Depth,
    ) -> Result<Part, AlignmentError> {
        let first = program::to_id(self.walks.len());
        let mut part = self.lower(tree, output, place, depth)?;
        if let Some(report) = &mut self.schema.report {
            let source = self.schema.source;
            let definitions = match self.schema.scope {
                Scope::Member => source.definitions,
                Scope::Call => &source.outer[0].expect("bound call").definitions,
                Scope::Event => &source.outer[1].expect("bound event").definitions,
            };
            let selected = match report {
                Report::Account => matches!(tree, Tree::Account).then_some(0),
                Report::Members(select) => {
                    select(Binding { tree, definitions, outer: source.outer })?
                }
            };
            if let Some(ty) = selected {
                let inner = part.pass;
                let compact = if place == Place::Compact && !matches!(tree, Tree::Compact(_)) {
                    self.plain_width(inner)
                } else {
                    None
                };
                part.pass = self.walk(Walk::Report { ty, inner, compact });
            }
        }
        if let Some(node) = output {
            program::entry_mut(&mut self.nodes, node).walks =
                first..program::to_id(self.walks.len());
        }
        Ok(part)
    }

    // Compact wrappers and their single member occupy the same bytes.
    fn plain_width(&self, pass: Skip) -> Option<program::Width> {
        let Skip::Walk(walk) = pass else { return None };
        match program::entry(&self.walks, walk) {
            Walk::Compact(width) => Some(*width),
            Walk::Report { compact, ty: _, inner: _ } => *compact,
            _ => None,
        }
    }

    fn lower(
        &mut self,
        tree: &Tree,
        output: Option<u32>,
        place: Place,
        depth: Depth,
    ) -> Result<Part, AlignmentError> {
        if let Some(node) = output
            && *self.data(node) == DataType::Null
        {
            let pass = self.lower(tree, None, place, depth)?.pass;
            let write = Some(self.push(Op::Null { node, skip: pass, ty: None }));
            return Ok(Part { pass, write, direct: false });
        }
        let tree = tree.body();
        let below = depth.descend().ok_or(AlignmentError::Nesting)?;
        // A source node can contribute a write, a skip, a joined region and a list cut.
        let bytes = 4 * (size_of::<Op>() + 3 * size_of::<Walk>() + size_of::<Part>());
        admission::reserve(&mut self.schema.allocation, bytes)?;
        if place == Place::Compact && !compact_target(tree) {
            return Err(AlignmentError::Incompatible);
        }
        match tree {
            Tree::Primitive(primitive) => self.scalar(primitive, output, place),
            Tree::Named { inner: _, path: _ } => Err(AlignmentError::Incompatible),
            Tree::Wrapper { inner, path: _ } => self.part(inner, output, place, below),
            Tree::Compact(inner) => self.part(inner, output, Place::Compact, below),
            Tree::Record(fields) => self.record(fields, output, place, below),
            Tree::List { length, element } => self.list(element, *length, output, below),
            Tree::Bytes(length) => {
                let pass = match length {
                    Some(length) => self.fixed(program::to_usize(*length)),
                    None => self.walk(Walk::Prefixed { text: false }),
                };
                if let Some(node) = output
                    && !byte_field(*length, self.data(node))
                {
                    return Err(AlignmentError::Incompatible);
                }
                Ok(self.leaf_part(pass, output, Leaf::Bytes(*length)))
            }
            Tree::Bits(bits) => self.bits(bits.0, output),
            Tree::Enum(arms) => self.choices(Variants::Enum(arms).choices(), output, below),
            Tree::Option(inner) => self.optional(inner, output, place, below),
            Tree::Account | Tree::ModuleError => {
                let size = if matches!(tree, Tree::Account) { 32 } else { 5 };
                let pass = self.fixed(program::to_usize(size));
                if let Some(node) = output
                    && !byte_field(Some(size), self.data(node))
                {
                    return Err(AlignmentError::Incompatible);
                }
                Ok(self.leaf_part(pass, output, Leaf::Bytes(Some(size))))
            }
            Tree::Recursive(index) => {
                let pass = self.reference(self.schema.scope, Some(*index))?;
                if let Some(node) = output
                    && *self.data(node) != DataType::BinaryView
                {
                    return Err(AlignmentError::Incompatible);
                }
                let write =
                    output.map(|node| self.push(Op::Encoded(Encoded::recursive(node, pass))));
                Ok(Part { pass, write, direct: false })
            }
            Tree::OuterCall | Tree::OuterEvent => {
                let scope =
                    if matches!(tree, Tree::OuterCall) { Scope::Call } else { Scope::Event };
                let pass = self.reference(scope, None)?;
                let write = if let Some(node) = output {
                    let wire = match scope {
                        Scope::Call => self.schema.source.outer[0],
                        Scope::Event => self.schema.source.outer[1],
                        Scope::Member => unreachable!("outer reference"),
                    }
                    .ok_or(AlignmentError::UnknownDeclaration)?;
                    let opaque = Encoded::outer(self, node, pass, wire)?;
                    Some(self.push(Op::Encoded(opaque)))
                } else {
                    None
                };
                Ok(Part { pass, write, direct: false })
            }
        }
    }

    fn leaf_part(&mut self, pass: Skip, output: Option<u32>, leaf: Leaf) -> Part {
        let write = output.map(|node| self.push(Op::Leaf { node, leaf, ty: None }));
        let direct = match (pass, output) {
            (Skip::Bytes { size: size @ 1.., exact: _ }, Some(node)) => {
                let data = self.data(node);
                data.primitive_width() == Some(size)
                    || matches!(data, DataType::FixedSizeBinary(_))
                    || matches!(leaf, Leaf::U128 | Leaf::I128)
            }
            _ => false,
        };
        Part { pass, write, direct }
    }

    fn scalar(
        &mut self,
        primitive: &TypeDefPrimitive,
        output: Option<u32>,
        place: Place,
    ) -> Result<Part, AlignmentError> {
        if let Some(node) = output
            && !fits(primitive, self.data(node))
        {
            return Err(AlignmentError::Incompatible);
        }
        let (pass, leaf) = if place == Place::Compact {
            let width = program::width(primitive);
            (self.walk(Walk::Compact(width)), Leaf::Compact(width))
        } else {
            (self.primitive(primitive), Leaf::primitive(primitive))
        };
        Ok(self.leaf_part(pass, output, leaf))
    }

    fn record(
        &mut self,
        fields: &Fields,
        output: Option<u32>,
        place: Place,
        depth: Depth,
    ) -> Result<Part, AlignmentError> {
        if fields.is_empty() {
            if let Some(node) = output
                && *self.data(node) != DataType::Boolean
            {
                return Err(AlignmentError::Incompatible);
            }
            let write = output.map(|node| self.push(Op::Unit { node, ty: None }));
            return Ok(Part { pass: self.fixed(0), write, direct: output.is_some() });
        }
        if let Some(node) = output
            && !matches!(self.data(node), DataType::Struct(_))
        {
            return Err(AlignmentError::Incompatible);
        }
        let mut direct = output
            .is_some_and(|node| program::entry(&self.nodes, node).children.len() == fields.len());
        let mut region = Region::default();
        let mut skips = Vec::new();
        let mut ops = Vec::new();
        let member = if place == Place::Compact { place } else { Place::Ordinary };
        for (index, (name, field)) in fields.iter().enumerate() {
            let child = output.and_then(|parent| match name {
                Some(name) => self.child(parent, name),
                None => self.child(parent, &format!("_{index}")),
            });
            let part = self.part(field, child, member, depth).map_err(|error| match name {
                Some(name) => member_error(error, name),
                None => member_error(error, &format!("_{index}")),
            })?;
            self.add_field(part.pass, &mut region, &mut skips);
            if let Some(node) = output {
                direct = direct
                    && part.direct
                    && program::entry(&self.nodes, node).children.get(index).copied() == child;
                ops.push(self.operation(&part));
            }
        }
        let pass = self.end_fields(region, skips);
        let write = if let Some(node) = output {
            let members = self.folded(ops);
            Some(self.push(Op::Struct { node, ty: None, members }))
        } else {
            None
        };
        Ok(Part { pass, write, direct })
    }

    fn operation(&mut self, part: &Part) -> u32 {
        match part.write {
            Some(op) => op,
            None => self.push(Op::Skip(part.pass)),
        }
    }

    fn list(
        &mut self,
        element: &Tree,
        length: Option<u32>,
        output: Option<u32>,
        depth: Depth,
    ) -> Result<Part, AlignmentError> {
        let target = if let Some(node) = output {
            if !list_field(length, self.data(node)) {
                return Err(AlignmentError::Incompatible);
            }
            Some(program::first_child(program::entry(&self.nodes, node)))
        } else {
            None
        };
        let part = self
            .part(element, target, Place::Ordinary, depth)
            .map_err(|error| member_error(error, "item"))?;
        let pass = self.repeat(part.pass, length);
        let Some(node) = output else { return Ok(Part { pass, write: None, direct: false }) };
        let child = program::first_child(program::entry(&self.nodes, node));
        let item = self.operation(&part);
        let growth = admission::coefficient(self.data(child), Depth::ROOT);
        let fixed = if part.direct {
            decode::fixed::fixed(&self.ops, &self.nodes, item, child)
        } else {
            None
        };
        let scratch = self.scratch();
        let write = self.push(Op::List(Sequence {
            node,
            ty: None,
            item,
            length,
            cut: part.pass,
            growth,
            scratch,
            fixed,
        }));
        Ok(Part { pass, write: Some(write), direct: false })
    }

    fn optional(
        &mut self,
        inner: &Tree,
        output: Option<u32>,
        place: Place,
        depth: Depth,
    ) -> Result<Part, AlignmentError> {
        let Some(node) = output.filter(|node| {
            place != Place::Reserved && self.schema.reserved.binary_search(node).is_err()
        }) else {
            return self.choices(Variants::Option(inner).choices(), output, depth);
        };
        if !program::entry(&self.nodes, node).field.is_nullable() {
            return Err(AlignmentError::Incompatible);
        }
        let some = self.part(inner, output, Place::Reserved, depth)?;
        let empty = self.fixed(0);
        let mut positions = self.positions()?;
        let [none, present, ..] = &mut *positions;
        *none = 0;
        *present = 1;
        let arms = Box::new([self.branch(empty), self.branch(some.pass)]);
        let pass = self.walk(Walk::Variant { positions, arms });
        let some = self.operation(&some);
        let scratch = self.scratch();
        let write = Some(self.push(Op::Option { some, scratch }));
        Ok(Part { pass, write, direct: false })
    }

    fn positions(&mut self) -> Result<Box<[u16; program::INDEX_VALUES]>, AlignmentError> {
        admission::reserve(&mut self.schema.allocation, size_of::<[u16; program::INDEX_VALUES]>())?;
        Ok(Box::new([u16::MAX; program::INDEX_VALUES]))
    }

    fn choices<'tree, Choices: ExactSizeIterator<Item = Choice<'tree>> + Clone>(
        &mut self,
        choices: Choices,
        output: Option<u32>,
        depth: Depth,
    ) -> Result<Part, AlignmentError> {
        if let Some(node) = output
            && !matches!(self.data(node), DataType::Struct(_))
        {
            return Err(AlignmentError::Incompatible);
        }
        let tag = output.and_then(|node| self.child(node, "tag"));
        if let Some(tag) = tag
            && *self.data(tag) != DataType::Utf8View
        {
            return Err(AlignmentError::Incompatible);
        }
        let mut positions = self.positions()?;
        let allocation = &mut self.schema.allocation;
        admission::vector::<program::Branch>(allocation, choices.len())?;
        let mut branches = Vec::with_capacity(choices.len());
        let mut arms = if output.is_some() {
            admission::vector::<Option<u32>>(allocation, choices.len())?;
            Vec::with_capacity(choices.len())
        } else {
            Vec::new()
        };
        let mut unit = None;
        for (position, choice) in choices.clone().enumerate() {
            let slot = positions.get_mut(usize::from(choice.index)).expect("one slot per byte");
            if *slot != u16::MAX || (output.is_some() && choice.name == "tag") {
                return Err(AlignmentError::IncompatibleMember(String::from(choice.name)));
            }
            *slot = u16::from(u8::try_from(position).expect("distinct indices fit a byte"));
            let child = output.and_then(|node| self.child(node, choice.name));
            let part = match choice.payload {
                Payload::Unit => Part {
                    pass: *unit.get_or_insert_with(|| self.fixed(0)),
                    write: None,
                    direct: false,
                },
                Payload::Single(tree) => self
                    .part(tree, child, Place::Reserved, depth)
                    .map_err(|error| member_error(error, choice.name))?,
                Payload::Record(fields) => {
                    let below = depth.descend().ok_or(AlignmentError::Nesting)?;
                    self.record(fields, child, Place::Ordinary, below)
                        .map_err(|error| member_error(error, choice.name))?
                }
            };
            branches.push(self.branch(part.pass));
            if output.is_some() {
                let op = if matches!(choice.payload, Payload::Unit) {
                    None
                } else {
                    Some(self.operation(&part))
                };
                arms.push(op);
            }
        }
        let pass = self.walk(Walk::Variant { positions, arms: branches.into_boxed_slice() });
        let Some(node) = output else { return Ok(Part { pass, write: None, direct: false }) };
        let Skip::Walk(walk) = pass else { unreachable!("variant walk") };
        let tag = match tag {
            Some(target) => {
                let names =
                    Tags::new(choices.map(|choice| choice.name), &mut self.schema.allocation)?;
                Some(Tag::Name { node: target, names })
            }
            None => None,
        };
        let flat = arms.iter().flatten().all(|&op| self.flat(op));
        let scratch = self.scratch();
        let write = self.push(Op::Variant(Box::new(Variant {
            node,
            dispatch: program::Dispatch::Walk { walk, arms: arms.into_boxed_slice() },
            scratch,
            tag,
            variants: None,
            flat,
        })));
        Ok(Part { pass, write: Some(write), direct: false })
    }

    fn bits(&mut self, format: Format, output: Option<u32>) -> Result<Part, AlignmentError> {
        if let Some(node) = output
            && !matches!(self.data(node), DataType::List(child) if child.data_type() == &DataType::Boolean)
        {
            return Err(AlignmentError::Incompatible);
        }
        let pass = self.walk(Walk::Bits(format));
        let write = output.map(|node| self.push(Op::Bits { node, ty: None, format }));
        Ok(Part { pass, write, direct: false })
    }
}

fn compact_target(tree: &Tree) -> bool {
    match tree {
        Tree::Primitive(primitive) => matches!(
            primitive,
            TypeDefPrimitive::U8
                | TypeDefPrimitive::U16
                | TypeDefPrimitive::U32
                | TypeDefPrimitive::U64
                | TypeDefPrimitive::U128
        ),
        Tree::Record(fields) => fields.len() <= 1,
        Tree::Named { path: _, inner: _ }
        | Tree::Wrapper { path: _, inner: _ }
        | Tree::Compact(_) => true,
        Tree::Option(_)
        | Tree::Enum(_)
        | Tree::List { length: _, element: _ }
        | Tree::Bytes(_)
        | Tree::Bits(_)
        | Tree::Account
        | Tree::ModuleError
        | Tree::Recursive(_)
        | Tree::OuterCall
        | Tree::OuterEvent => false,
    }
}

fn byte_field(length: Option<u32>, data: &DataType) -> bool {
    match length {
        None | Some(0) => *data == DataType::BinaryView,
        Some(length) => {
            matches!(data, DataType::FixedSizeBinary(bytes) if u32::try_from(*bytes) == Ok(length))
        }
    }
}

fn list_field(length: Option<u32>, data: &DataType) -> bool {
    match length {
        None | Some(0) => matches!(data, DataType::List(_)),
        Some(length) => {
            matches!(data, DataType::FixedSizeList(_, items) if u32::try_from(*items) == Ok(length))
        }
    }
}

fn fits(primitive: &TypeDefPrimitive, data: &DataType) -> bool {
    let (same_sign, bytes) = match primitive {
        TypeDefPrimitive::Bool => return *data == DataType::Boolean,
        TypeDefPrimitive::Char | TypeDefPrimitive::Str => return *data == DataType::Utf8View,
        TypeDefPrimitive::U8 => (data.is_unsigned_integer(), size_of::<u8>()),
        TypeDefPrimitive::U16 => (data.is_unsigned_integer(), size_of::<u16>()),
        TypeDefPrimitive::U32 => (data.is_unsigned_integer(), size_of::<u32>()),
        TypeDefPrimitive::U64 => (data.is_unsigned_integer(), size_of::<u64>()),
        TypeDefPrimitive::I8 => (data.is_signed_integer(), size_of::<i8>()),
        TypeDefPrimitive::I16 => (data.is_signed_integer(), size_of::<i16>()),
        TypeDefPrimitive::I32 => (data.is_signed_integer(), size_of::<i32>()),
        TypeDefPrimitive::I64 => (data.is_signed_integer(), size_of::<i64>()),
        TypeDefPrimitive::U128 | TypeDefPrimitive::I128 => {
            return *data == DataType::Decimal256(39, 0);
        }
        TypeDefPrimitive::U256 | TypeDefPrimitive::I256 => {
            return *data == DataType::FixedSizeBinary(32);
        }
    };
    *data == DataType::Decimal256(39, 0)
        || same_sign && data.primitive_width().is_some_and(|width| width >= bytes)
}
