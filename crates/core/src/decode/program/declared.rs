//! Compiles a declaration in wire order against the selected result fields in column order.

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::sync::Arc;

use arrow::datatypes::{DataType, FieldRef};
use scale_bits::scale::format::Format;
use scale_info::TypeDefPrimitive;
use shukuzo_kernel::limits::Depth;

use crate::decode::program::{
    self, Compiler, Layout, Leaf, Node, Op, Program, Region, Sequence, Skip, Span, Tag, Tags,
    Variant, Walk,
};
use crate::decode::{self, DecodeError, admission};
use crate::memory::Charge;
use crate::schema::alignment::AlignmentError;
use crate::schema::declaration::{Bits, Choices, Fields, Payload, Tree, Variants, Wire};

pub(crate) mod outer;
use crate::decode::program::walk::{self, Class, Graph, Stored};
use crate::schema::OuterEnum;

/// The shared output field and the positions where NULL already means absence.
/// Projection preserves member names, including the item of a list.
#[derive(Debug)]
pub struct Selection {
    field: FieldRef,
    nulls: Nulls,
    ss58: Option<crate::ss58::Format>,
}

#[derive(Debug, Clone, Default)]
struct Nulls {
    absent: bool,
    members: BTreeMap<String, Self>,
}

impl Selection {
    /// Selects the whole field.
    pub fn new(field: FieldRef) -> Self {
        Self { field, nulls: Nulls::default(), ss58: None }
    }

    /// The field shared by every declaration in this selection.
    pub const fn field(&self) -> &FieldRef {
        &self.field
    }

    /// Narrows the selection to the given Arrow field paths.
    pub fn project(&self, paths: &[&[usize]]) -> Result<Self, DecodeError> {
        let field = decode::select(&self.field, paths)?;
        Ok(Self { field, nulls: self.nulls.clone(), ss58: self.ss58 })
    }

    /// Reserves NULL for absence at a member path, empty for the root.
    pub fn reserve(&mut self, path: &[&str]) {
        let mut nulls = &mut self.nulls;
        for &name in path {
            nulls = match nulls.members.entry(String::from(name)) {
                Entry::Occupied(entry) => entry.into_mut(),
                Entry::Vacant(entry) => entry.insert(Nulls::default()),
            };
        }
        nulls.absent = true;
    }

    /// Sets the chain's SS58 format for decoding `Tree::Account` leaves to text.
    pub const fn with_ss58(mut self, format: Option<crate::ss58::Format>) -> Self {
        self.ss58 = format;
        self
    }
}

/// The roots and definitions used to read one value in its selected runtime.
#[derive(Debug, Clone, Copy)]
pub struct Binding<'tree> {
    /// The member to read.
    pub tree: &'tree Tree,
    /// Its local recursive definitions, in first-use order.
    pub definitions: &'tree [Tree],
    /// The selected runtime's call and event declarations.
    pub outer: [Option<&'tree Stored>; 2],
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

/// A member of the local declaration or a report class already lowered at admission.
#[derive(Debug, Clone, Copy)]
pub enum Site<'tree> {
    /// A local member and its definitions.
    Local(Binding<'tree>),
    /// All index path and candidate slot aliases of a class in one outer.
    Stored(&'tree [(String, u32)]),
}

/// Chooses the report number for a member or stored class.
pub type Select<'report> = dyn FnMut(Site<'_>) -> Result<Option<u32>, AlignmentError> + 'report;

/// Which ranges a scan reports.
pub enum Report<'report> {
    /// All calls in wire order.
    Calls,
    /// Only the signed account.
    Account,
    /// Only this direct event member.
    Event(&'report Tree),
    /// Selected classes inside the direct event.
    Occurrences {
        /// The direct event field whose descendants are reported.
        event: &'report Tree,
        /// Selector invoked for each stored report class.
        select: &'report mut Select<'report>,
    },
    /// Selected sites throughout the value.
    Members(&'report mut Select<'report>),
}

impl core::fmt::Debug for Report<'_> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str(match self {
            Self::Calls => "Report::Calls",
            Self::Account => "Report::Account",
            Self::Event(_) => "Report::Event(..)",
            Self::Occurrences { event: _, select: _ } => "Report::Occurrences(..)",
            Self::Members(_) => "Report::Members(..)",
        })
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum OuterLink {
    Link,
    Lower,
    Delimited,
}

pub(crate) struct Target<'tree, 'report> {
    report: Option<Report<'report>>,
    source: Binding<'tree>,
    ss58: Option<crate::ss58::Format>,
    slots: BTreeMap<u32, u32>,
    pending: Vec<&'tree Tree>,
    outer_link: OuterLink,
    references: Vec<(u32, u32)>,
    outers: Vec<(u32, OuterEnum, LinkMode)>,
    reserved: Vec<u32>,
    allocation: Charge,
}

#[derive(Default)]
struct Linked {
    silent: [Option<(u32, Skip)>; 2],
    active: [Option<(u32, Skip)>; 2],
    queue: Vec<(OuterEnum, LinkMode)>,
    patches: Vec<(u32, OuterEnum, LinkMode)>,
    recursive: usize,
}

impl Linked {
    fn slot(&mut self, kind: OuterEnum, mode: LinkMode) -> &mut Option<(u32, Skip)> {
        let bucket = if mode == LinkMode::Silent { &mut self.silent } else { &mut self.active };
        kind.slot(bucket.each_mut())
    }

    fn enqueue(
        &mut self,
        kind: OuterEnum,
        mode: LinkMode,
        outer: [Option<&Stored>; 2],
    ) -> Result<(), AlignmentError> {
        if kind.slot(outer).is_none() {
            return Err(AlignmentError::UnknownDeclaration);
        }
        let next = program::to_id(self.recursive);
        if self.slot(kind, mode).is_none() {
            *self.slot(kind, mode) = Some((next, Skip::Walk(0)));
            self.recursive += 1;
            self.queue.push((kind, mode));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum LinkMode {
    Silent,
    Active,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Place {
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

impl<'tree> Target<'tree, '_> {
    fn new(source: &Binding<'tree>, allocation: Charge) -> Self {
        Self {
            report: None,
            source: *source,
            ss58: None,
            slots: BTreeMap::new(),
            pending: Vec::new(),
            outer_link: OuterLink::Link,
            references: Vec::new(),
            outers: Vec::new(),
            reserved: Vec::new(),
            allocation,
        }
    }
}

pub(crate) fn lower(wire: &Wire<Tree>, select: &mut Select<'_>) -> Result<Graph, AlignmentError> {
    let binding = Binding::from(wire);
    let mut target = Target::new(&binding, Charge::default());
    target.report = Some(Report::Members(select));
    target.outer_link = OuterLink::Lower;
    let mut compiler = Compiler::new(target);
    compiler.intern = Some(BTreeMap::new());
    let root = compiler.part(&wire.root, None, Place::Ordinary, decode::ARROW)?.pass;
    let bodies = compiler.resolve()?;
    let outers = compiler
        .schema
        .outers
        .into_iter()
        .map(|(walk, kind, _)| (walk, kind == OuterEnum::Event))
        .collect();
    Ok(Graph {
        walks: compiler.walks,
        fields: compiler.fields,
        arm_tags: compiler.arm_tags,
        arm_branches: compiler.arm_branches,
        root,
        bodies,
        outers,
        classes: Vec::new(),
    })
}

pub(crate) fn compile(
    source: &Binding<'_>,
    selection: &Selection,
    report: Option<Report<'_>>,
    outer_link: OuterLink,
    charge: &mut Charge,
) -> Result<Program, AlignmentError> {
    let field = selection.field();
    let mut target = Target::new(source, charge.split(0));
    target.report = report;
    target.ss58 = selection.ss58;
    target.outer_link = outer_link;
    let mut compiler = Compiler::new(target);
    admission::reserve(
        &mut compiler.schema.allocation,
        size_of::<Layout>() + 2 * size_of::<usize>(),
    )?;
    let root = compiler.output(None, field, Some(&selection.nulls), Some(1), decode::ARROW)?;
    let part = compiler.part(source.tree, Some(root), Place::Ordinary, decode::ARROW)?;
    let recursive = compiler.resolve()?.len();
    let recursive = compiler.link_outers(recursive)?;
    let op = part.write.expect("a selected root has an operation");
    let allocation = core::mem::take(&mut compiler.schema.allocation);
    Ok(compiler.finish(Arc::clone(field), op, part.pass, recursive).own_build(allocation))
}

fn member_error(error: AlignmentError, member: &str) -> AlignmentError {
    let path = match error {
        AlignmentError::UnknownDeclaration => String::from(member),
        AlignmentError::Decode(DecodeError::MissingDeclaration { path }) => {
            format!("{member}.{path}")
        }
        AlignmentError::Arrow(_)
        | AlignmentError::Decode(_)
        | AlignmentError::Empty
        | AlignmentError::Incompatible
        | AlignmentError::IncompatibleMember(_)
        | AlignmentError::InvalidAccount { text: _, error: _, format: _ }
        | AlignmentError::Memory(_)
        | AlignmentError::MissingSs58Format
        | AlignmentError::Nesting
        | AlignmentError::OutsideDomain
        | AlignmentError::Schema(_)
        | AlignmentError::UnexpectedTrailingBytes => return error,
    };
    AlignmentError::Decode(DecodeError::MissingDeclaration { path })
}

impl Compiler<Target<'_, '_>> {
    fn reference(&mut self, local: u32) -> Result<Skip, AlignmentError> {
        let recursive = self.slot(local)?;
        // Each occurrence belongs to its own selected field. Only the body is shared.
        let walk = program::to_id(self.walks.len());
        self.schema.references.push((walk, recursive));
        Ok(self.raw_walk(Walk::Fields(Span { start: 0, len: 0 })))
    }

    fn slot(&mut self, local: u32) -> Result<u32, AlignmentError> {
        if let Some(&slot) = self.schema.slots.get(&local) {
            return Ok(slot);
        }
        let tree = self
            .schema
            .source
            .definitions
            .get(program::to_usize(local))
            .ok_or(AlignmentError::UnknownDeclaration)?;
        admission::reserve(&mut self.schema.allocation, 4 * size_of::<(&Tree, Skip)>())?;
        let slot = program::to_id(self.schema.pending.len());
        let _ = self.schema.slots.insert(local, slot);
        self.schema.pending.push(tree);
        Ok(slot)
    }

    fn resolve(&mut self) -> Result<Vec<Skip>, AlignmentError> {
        let mut bodies = Vec::with_capacity(self.schema.pending.len());
        // Bound: each local slot enters the queue once.
        while let Some(&tree) = self.schema.pending.get(bodies.len()) {
            bodies.push(self.part(tree, None, Place::Ordinary, decode::ARROW)?.pass);
        }
        for &(walk, recursive) in &self.schema.references {
            let inner = *program::entry(&bodies, recursive);
            *program::entry_mut(&mut self.walks, walk) = Walk::Nested { recursive, inner };
        }
        Ok(bodies)
    }

    fn link_outers(&mut self, recursive: usize) -> Result<usize, AlignmentError> {
        let patches = core::mem::take(&mut self.schema.outers);
        if patches.is_empty() {
            return Ok(recursive);
        }
        let mut linked = Linked { patches, recursive, ..Linked::default() };
        for index in 0..linked.patches.len() {
            let (_, kind, mode) = *linked.patches.get(index).expect("patch index lies in patches");
            linked.enqueue(kind, mode, self.schema.source.outer)?;
        }
        let mut cursor = 0;
        // Bound: at most two outer declarations in each mode (silent and reporting) enter the queue.
        while let Some(&(kind, mode)) = linked.queue.get(cursor) {
            cursor += 1;
            self.link_one(kind, mode, &mut linked)?;
        }
        for (walk_id, target, mode) in core::mem::take(&mut linked.patches) {
            let (slot, inner) = linked.slot(target, mode).expect("enqueued outer was linked");
            *program::entry_mut(&mut self.walks, walk_id) = Walk::Nested { recursive: slot, inner };
        }
        Ok(linked.recursive)
    }

    fn link_one(
        &mut self,
        kind: OuterEnum,
        mode: LinkMode,
        linked: &mut Linked,
    ) -> Result<(), AlignmentError> {
        let stored = kind.slot(self.schema.source.outer).expect("enqueued outer exists in source");
        let mut scratch_charge = self.schema.allocation.split(0);
        let graph = stored.decode_graph(&mut scratch_charge)?;
        if graph.arm_tags.len() != graph.arm_branches.len() {
            return Err(walk::bad());
        }
        let selected = select_classes(mode, &graph.classes, &mut self.schema.report)?;
        let charge = &mut self.schema.allocation;
        let walks = graph.walks.len() + graph.outers.len() + LINK_SLACK;
        reserve_table(charge, &mut self.walks, walks)?;
        reserve_table(charge, &mut self.fields, graph.fields.len() + LINK_SLACK)?;
        reserve_table(charge, &mut self.arm_tags, graph.arm_tags.len())?;
        reserve_table(charge, &mut self.arm_branches, graph.arm_branches.len())?;
        let body_base = linked.recursive;
        linked.recursive += graph.bodies.len();
        let (mut scratch, mut mapped, mut next_outer) =
            (LinkScratch::default(), Vec::with_capacity(graph.walks.len()), 0);
        for (index, walk) in graph.walks.iter().enumerate() {
            let step = if let Some(&(walk_id, event)) = graph.outers.get(next_outer)
                && walk_id == program::to_id(index)
            {
                next_outer += 1;
                let target = if event { OuterEnum::Event } else { OuterEnum::Call };
                linked.enqueue(target, mode, self.schema.source.outer)?;
                let placeholder = self.raw_walk(Walk::Fields(Span { start: 0, len: 0 }));
                linked.patches.push((placeholder.id(), target, mode));
                placeholder
            } else {
                self.link_step(&graph, walk, &mapped, selected.as_deref(), &mut scratch)?
            };
            mapped.push(step);
        }
        if next_outer != graph.outers.len() {
            return Err(walk::bad());
        }
        let bodies: Vec<_> =
            graph.bodies.iter().map(|&body| map_skip(body, &mapped)).collect::<Result<_, _>>()?;
        for (walk_id, target) in scratch.local {
            let slot = program::to_id(body_base + program::to_usize(target));
            let inner = *program::entry(&bodies, target);
            *program::entry_mut(&mut self.walks, walk_id) = Walk::Nested { recursive: slot, inner };
        }
        let mut root = map_skip(graph.root, &mapped)?;
        if mode == LinkMode::Active
            && kind == OuterEnum::Call
            && matches!(self.schema.report, Some(Report::Calls))
        {
            reserve_table(&mut self.schema.allocation, &mut self.walks, 1)?;
            root = self.walk(Walk::Report { ty: 0, inner: root, compact: None });
        }
        linked.slot(kind, mode).as_mut().expect("enqueued outer has slot").1 = root;
        Ok(())
    }

    fn link_fields(
        &mut self,
        graph: &Graph,
        span: Span,
        mapped: &[Skip],
        scratch: &mut LinkScratch,
    ) -> Result<Skip, AlignmentError> {
        let Some(parts) = span.range().and_then(|range| graph.fields.get(range)) else {
            return Err(walk::bad());
        };
        reserve_table(&mut self.schema.allocation, &mut self.walks, parts.len() + 2)?;
        reserve_table(&mut self.schema.allocation, &mut self.fields, parts.len() * 4)?;
        scratch.region.clear();
        scratch.skips.clear();
        for &part in parts {
            self.add_field(map_skip(part, mapped)?, &mut scratch.region, &mut scratch.skips);
        }
        Ok(self.end_fields(&scratch.region, &mut scratch.skips))
    }

    fn link_step(
        &mut self,
        graph: &Graph,
        walk: &Walk,
        mapped: &[Skip],
        selected: Option<&[Option<u32>]>,
        scratch: &mut LinkScratch,
    ) -> Result<Skip, AlignmentError> {
        reserve_table(&mut self.schema.allocation, &mut self.walks, 2)?;
        Ok(match walk {
            Walk::Leaf { size, codec: _ } => {
                let Ok(_) = usize::try_from(*size) else { return Err(walk::bad()) };
                self.walk(walk.clone())
            }
            Walk::Bool
            | Walk::Char
            | Walk::Prefixed { text: _ }
            | Walk::Compact(_)
            | Walk::Bits(_) => self.walk(walk.clone()),
            Walk::Repeat { size, exact, length } => {
                let Ok(_) = usize::try_from(*size) else { return Err(walk::bad()) };
                let exact = map_skip(Skip::Walk(*exact), mapped)?.id();
                self.walk(Walk::Repeat { size: *size, exact, length: *length })
            }
            Walk::Fields(span) => self.link_fields(graph, *span, mapped, scratch)?,
            Walk::Sequence { item, length, fixed } => self.repeat(
                map_skip(item.as_skip(), mapped)?,
                if *fixed { Some(*length) } else { None },
            ),
            Walk::Variant(span) => {
                let Some(range) = span.range() else { return Err(walk::bad()) };
                let (Some(tags), Some(branches)) =
                    (graph.arm_tags.get(range.clone()), graph.arm_branches.get(range))
                else {
                    return Err(walk::bad());
                };
                if tags.array_windows::<2>().any(|&[previous, next]| next <= previous) {
                    return Err(walk::bad());
                }
                reserve_table(&mut self.schema.allocation, &mut self.arm_tags, tags.len())?;
                reserve_table(&mut self.schema.allocation, &mut self.arm_branches, tags.len())?;
                let start = program::to_id(self.arm_tags.len());
                self.arm_tags.extend_from_slice(tags);
                for &branch in branches {
                    self.arm_branches.push(self.branch(map_skip(branch.as_skip(), mapped)?));
                }
                self.walk(Walk::Variant(Span { start, len: program::to_id(tags.len()) }))
            }
            Walk::Nested { recursive, inner: _ } => {
                if program::to_usize(*recursive) >= graph.bodies.len() {
                    return Err(walk::bad());
                }
                let placeholder = self.raw_walk(Walk::Fields(Span { start: 0, len: 0 }));
                scratch.local.push((placeholder.id(), *recursive));
                placeholder
            }
            Walk::Report { ty, inner, compact } => {
                if program::to_usize(*ty) >= graph.classes.len() {
                    return Err(walk::bad());
                }
                let inner = map_skip(*inner, mapped)?;
                match selected.and_then(|list| list.get(program::to_usize(*ty))) {
                    Some(&Some(slot)) => {
                        self.walk(Walk::Report { ty: slot, inner, compact: *compact })
                    }
                    Some(&None) | None => inner,
                }
            }
        })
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
                let Ok(length) = usize::try_from(*length) else {
                    return Err(AlignmentError::Incompatible);
                };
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
        let binding = Binding {
            tree,
            definitions: self.schema.source.definitions,
            outer: self.schema.source.outer,
        };
        let selected = match &mut self.schema.report {
            Some(Report::Account) => {
                if matches!(tree, Tree::Account) {
                    Some(0)
                } else {
                    None
                }
            }
            Some(Report::Event(event) | Report::Occurrences { event, select: _ }) => {
                if core::ptr::eq(tree, *event) {
                    Some(0)
                } else {
                    None
                }
            }
            Some(Report::Members(select)) => select(Site::Local(binding))?,
            Some(Report::Calls) | None => None,
        };
        let mut part = self.lower(tree, output, place, depth)?;
        if let Some(ty) = selected {
            let inner = part.pass;
            let compact = if place == Place::Compact && !matches!(tree, Tree::Compact(_)) {
                self.plain_width(inner)
            } else {
                None
            };
            part.pass = self.walk(Walk::Report { ty, inner, compact });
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
            Walk::Leaf { size: _, codec: _ }
            | Walk::Repeat { size: _, exact: _, length: _ }
            | Walk::Bool
            | Walk::Char
            | Walk::Prefixed { text: _ }
            | Walk::Fields(_)
            | Walk::Sequence { item: _, length: _, fixed: _ }
            | Walk::Variant(_)
            | Walk::Bits(_)
            | Walk::Nested { recursive: _, inner: _ } => None,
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
            let write = Some(self.push(Op::Null { node, skip: pass }));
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
            Tree::Account => self.account(output),
            Tree::ModuleError => self.module_error(output),
            Tree::Recursive(index) => {
                let pass = self.reference(*index)?;
                if let Some(node) = output
                    && *self.data(node) != DataType::BinaryView
                {
                    return Err(AlignmentError::Incompatible);
                }
                let write = output
                    .map(|node| self.push(Op::Encoded(outer::Encoded::recursive(node, pass))));
                Ok(Part { pass, write, direct: false })
            }
            Tree::OuterCall => self.outer_part(tree, OuterEnum::Call, output),
            Tree::OuterEvent => self.outer_part(tree, OuterEnum::Event, output),
        }
    }

    fn outer_part(
        &mut self,
        tree: &Tree,
        kind: OuterEnum,
        output: Option<u32>,
    ) -> Result<Part, AlignmentError> {
        if self.schema.outer_link != OuterLink::Lower
            && kind.slot(self.schema.source.outer).is_none()
        {
            return Err(AlignmentError::UnknownDeclaration);
        }
        let pass = if self.schema.outer_link == OuterLink::Delimited && output.is_some() {
            Skip::Walk(0)
        } else {
            let mode = if let Some(Report::Occurrences { event, select: _ }) = self.schema.report
                && !core::ptr::eq(tree, event)
            {
                LinkMode::Silent
            } else {
                LinkMode::Active
            };
            let walk = program::to_id(self.walks.len());
            self.schema.outers.push((walk, kind, mode));
            self.raw_walk(Walk::Fields(Span { start: 0, len: 0 }))
        };
        let write = if let Some(node) = output {
            let outer =
                kind.slot(self.schema.source.outer).ok_or(AlignmentError::UnknownDeclaration)?;
            let opaque = outer::Encoded::outer(self, node, pass, outer.clone())?;
            Some(self.push(Op::Encoded(opaque)))
        } else {
            None
        };
        Ok(Part { pass, write, direct: false })
    }

    fn account(&mut self, output: Option<u32>) -> Result<Part, AlignmentError> {
        let pass = self.fixed(crate::ss58::ACCOUNT_BYTES);
        let leaf = match output {
            Some(node) if *self.data(node) == DataType::Utf8View => {
                let Some(format) = self.schema.ss58 else {
                    return Err(AlignmentError::MissingSs58Format);
                };
                Leaf::Account(format)
            }
            Some(node) if byte_field(Some(32), self.data(node)) => Leaf::Bytes(Some(32)),
            Some(_) => return Err(AlignmentError::Incompatible),
            None => Leaf::Bytes(Some(32)),
        };
        Ok(self.leaf_part(pass, output, leaf))
    }

    fn module_error(&mut self, output: Option<u32>) -> Result<Part, AlignmentError> {
        let pass = self.fixed(5);
        let Some(node) = output else {
            return Ok(self.leaf_part(pass, None, Leaf::Bytes(Some(5))));
        };
        if byte_field(Some(5), self.data(node)) {
            return Ok(self.leaf_part(pass, Some(node), Leaf::Bytes(Some(5))));
        }
        let DataType::Struct(fields) = self.data(node) else {
            return Err(AlignmentError::Incompatible);
        };
        for field in fields {
            match (field.name().as_str(), field.data_type()) {
                ("pallet" | "name" | "value", DataType::Utf8View) => {}
                _ => return Err(AlignmentError::IncompatibleMember(field.name().clone())),
            }
        }
        let pallet = self.child(node, "pallet");
        let name = self.child(node, "name");
        let value = self.child(node, "value");
        let write = Some(self.push(Op::ModuleError { node, pallet, name, value }));
        Ok(Part { pass, write, direct: false })
    }

    fn leaf_part(&mut self, pass: Skip, output: Option<u32>, leaf: Leaf) -> Part {
        let write = output.map(|node| self.push(Op::Leaf { node, leaf }));
        let direct = match (pass, output) {
            (Skip::Bytes { size: size @ 1.., exact: _ }, Some(node)) => {
                let data = self.data(node);
                data.primitive_width().map(program::to_u64) == Some(size)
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
            let write = output.map(|node| self.push(Op::Unit { node }));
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
        reserve_table(&mut self.schema.allocation, &mut self.fields, fields.len() * 2)?;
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
        reserve_table(
            &mut self.schema.allocation,
            &mut self.fields,
            skips.len() + region.exacts.len(),
        )?;
        let pass = self.end_fields(&region, &mut skips);
        drop(region);
        let write = if let Some(node) = output {
            let members = self.folded(ops);
            Some(self.push(Op::Struct { node, members }))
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
        let growth = admission::coefficient(self.data(child), decode::ARROW);
        let fixed = if part.direct {
            decode::fixed::fixed(&self.ops, &self.nodes, item, child)
        } else {
            None
        };
        let scratch = self.scratch();
        let write = self.push(Op::List(Sequence {
            node,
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
        let branches = [self.branch(empty), self.branch(some.pass)];
        reserve_table(&mut self.schema.allocation, &mut self.arm_tags, 2)?;
        reserve_table(&mut self.schema.allocation, &mut self.arm_branches, 2)?;
        let pass = self.push_variant(&[0, 1], &branches);
        let some = self.operation(&some);
        let scratch = self.scratch();
        let write = Some(self.push(Op::Option { some, scratch }));
        Ok(Part { pass, write, direct: false })
    }

    fn choices(
        &mut self,
        choices: Choices<'_>,
        output: Option<u32>,
        depth: Depth,
    ) -> Result<Part, AlignmentError> {
        let tag = self.variant_tag(output)?;
        let (mut tags, mut branches) =
            (Vec::with_capacity(choices.len()), Vec::with_capacity(choices.len()));
        let mut arms = if output.is_some() {
            admission::vector::<Option<u32>>(&mut self.schema.allocation, choices.len())?;
            Vec::with_capacity(choices.len())
        } else {
            Vec::new()
        };
        let mut sorted: Vec<_> = choices.collect();
        sorted.sort_unstable_by_key(crate::schema::declaration::Choice::index);
        let mut unit = None;
        for choice in &sorted {
            if tags.last().is_some_and(|&previous| previous == choice.index())
                || (output.is_some() && choice.name() == "tag")
            {
                return Err(AlignmentError::IncompatibleMember(String::from(choice.name())));
            }
            let child = output.and_then(|node| self.child(node, choice.name()));
            let part = match choice.payload() {
                Payload::Unit => Part {
                    pass: *unit.get_or_insert_with(|| self.fixed(0)),
                    write: None,
                    direct: false,
                },
                Payload::Single(tree) => self
                    .part(tree, child, Place::Reserved, depth)
                    .map_err(|error| member_error(error, choice.name()))?,
                Payload::Record(fields) => {
                    let below = depth.descend().ok_or(AlignmentError::Nesting)?;
                    self.record(fields, child, Place::Ordinary, below)
                        .map_err(|error| member_error(error, choice.name()))?
                }
            };
            tags.push(choice.index());
            branches.push(self.branch(part.pass));
            if output.is_some() {
                arms.push(match choice.payload() {
                    Payload::Unit => None,
                    Payload::Single(_) | Payload::Record(_) => Some(self.operation(&part)),
                });
            }
        }
        reserve_table(&mut self.schema.allocation, &mut self.arm_tags, tags.len())?;
        reserve_table(&mut self.schema.allocation, &mut self.arm_branches, branches.len())?;
        let pass = self.push_variant(&tags, &branches);
        let Some(node) = output else { return Ok(Part { pass, write: None, direct: false }) };
        let Skip::Walk(walk) = pass else { unreachable!("variant walk") };
        let tag = match tag {
            Some(target) => Some(Tag {
                node: target,
                names: Tags::try_new(
                    sorted.iter().map(crate::schema::declaration::Choice::name),
                    &mut self.schema.allocation,
                )?,
            }),
            None => None,
        };
        let flat = arms.iter().flatten().all(|&op| self.flat(op));
        let scratch = self.scratch();
        let write = self.push(Op::Variant(Box::new(Variant {
            node,
            walk,
            arms: arms.into_boxed_slice(),
            scratch,
            tag,
            flat,
        })));
        Ok(Part { pass, write: Some(write), direct: false })
    }

    fn variant_tag(&self, output: Option<u32>) -> Result<Option<u32>, AlignmentError> {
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
        Ok(tag)
    }

    fn bits(&mut self, format: Format, output: Option<u32>) -> Result<Part, AlignmentError> {
        if let Some(node) = output
            && !matches!(self.data(node), DataType::List(child) if child.data_type() == &DataType::Boolean)
        {
            return Err(AlignmentError::Incompatible);
        }
        let pass = self.walk(Walk::Bits(Bits(format)));
        let write = output.map(|node| self.push(Op::Bits { node, format }));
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

fn map_skip(skip: Skip, mapped: &[Skip]) -> Result<Skip, AlignmentError> {
    let Some(&target) = mapped.get(program::to_usize(skip.id())) else { return Err(walk::bad()) };
    match skip {
        Skip::Walk(_) => Ok(target),
        Skip::Bytes { size, exact: _ } => {
            let Ok(_) = usize::try_from(size) else { return Err(walk::bad()) };
            Ok(Skip::Bytes { size, exact: target.id() })
        }
    }
}

fn select_classes(
    mode: LinkMode,
    classes: &[Class],
    report: &mut Option<Report<'_>>,
) -> Result<Option<Vec<Option<u32>>>, AlignmentError> {
    if mode == LinkMode::Silent {
        return Ok(None);
    }
    match report {
        None | Some(Report::Event(_) | Report::Calls) => Ok(None),
        Some(Report::Account) => Ok(Some(
            classes.iter().map(|class| if class.account { Some(0) } else { None }).collect(),
        )),
        Some(Report::Members(select) | Report::Occurrences { event: _, select }) => classes
            .iter()
            .map(|class| select(Site::Stored(&class.aliases)))
            .collect::<Result<_, _>>()
            .map(Some),
    }
}

#[derive(Default)]
struct LinkScratch {
    region: Region,
    skips: Vec<Skip>,
    local: Vec<(u32, u32)>,
}

const MIN_TABLE_CAPACITY: usize = 8;
const LINK_SLACK: usize = 64;

#[inline]
fn reserve_table<T>(
    charge: &mut Charge,
    vec: &mut Vec<T>,
    extra: usize,
) -> Result<(), AlignmentError> {
    if extra > vec.capacity() - vec.len() {
        grow_table(charge, vec, extra)?;
    }
    Ok(())
}

// reason: reserve_table::<Branch> took 1.05% of calls LIMIT 2 when growth stayed inline.
#[cold]
fn grow_table<T>(
    charge: &mut Charge,
    vec: &mut Vec<T>,
    extra: usize,
) -> Result<(), AlignmentError> {
    let free = vec.capacity() - vec.len();
    let grow = (extra - free).max(vec.capacity()).max(MIN_TABLE_CAPACITY);
    admission::reserve(charge, grow * size_of::<T>())?;
    vec.reserve(extra);
    Ok(())
}
