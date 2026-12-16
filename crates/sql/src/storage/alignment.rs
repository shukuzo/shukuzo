use core::ops::RangeInclusive;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef, Fields, Schema, SchemaRef};
use datafusion::common::{DataFusionError, Result, TableReference};
use shukuzo_core::decode::program::declared::Binding;
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::alignment::{AlignmentError, Column, FieldMode, Shape};
use shukuzo_core::schema::declaration::Tree;
use shukuzo_store::ReadView;
use shukuzo_store::code::declared::{Definition, Held, Resolved};

use crate::tables::Statement;
use crate::{error, storage};

#[derive(Debug, Default)]
pub(crate) struct Projection {
    pub columns: Option<BTreeSet<String>>,
    pub paths: BTreeMap<String, Vec<Vec<String>>>,
}

impl Projection {
    pub(crate) fn uses(&self, column: &str) -> bool {
        self.columns.as_ref().is_none_or(|names| names.contains(column))
    }

    pub(crate) fn paths(&self, column: &str) -> Vec<Vec<String>> {
        self.paths.get(column).cloned().unwrap_or(Vec::new())
    }
}

#[derive(Debug)]
pub(crate) struct Aligned {
    fields: SchemaRef,
    domains: BTreeMap<String, Column<()>>,
    boundary: Option<Box<Boundary>>,
    uses_errors: bool,
}

impl Aligned {
    pub(crate) fn fields(&self) -> SchemaRef {
        Arc::clone(&self.fields)
    }

    pub(crate) fn domain(&self, name: &str) -> Option<&Column<()>> {
        self.domains.get(name)
    }

    /// The catalogue built this point before it knew the statement pool.
    pub(crate) fn reserve(&self, statement: &Statement) -> Result<()> {
        let mut charge = column_charge(Some(statement))?;
        for column in self.domains.values() {
            charge.grow(column.retained_bytes()).map_err(error::external("storage alignment"))?;
        }
        statement.retain_field(Arc::new(charge));
        Ok(())
    }

    pub(crate) fn require<
        'declarations,
        I: Iterator<Item = &'declarations Arc<storage::Declaration>>,
    >(
        &self,
        block: u32,
        name: &TableReference,
        blocks: &RangeInclusive<u32>,
        declarations: I,
    ) -> Result<()> {
        if let Some(boundary) = &self.boundary
            && block < boundary.first
        {
            let slice: Vec<_> = declarations.skip(boundary.index).collect();
            return Err(format_failure(name, blocks, &slice, &boundary.failure)?);
        }
        Ok(())
    }

    pub(crate) const fn uses_errors(&self) -> bool {
        self.uses_errors
    }

    fn new(
        fields: SchemaRef,
        domains: BTreeMap<String, Column<()>>,
        boundary: Option<Box<Boundary>>,
    ) -> Self {
        let uses_errors = domains.values().any(Column::uses_errors);
        Self { fields, domains, boundary, uses_errors }
    }
}

/// Folds declarations of `name` backwards from `from_block`, stopping at
/// the first incompatible declaration. If `check_blocks` is given and reaches before the maximal
/// compatible run, refuses with the exact disagreement.
pub(crate) fn columns(
    statement: Option<&Statement>,
    name: &TableReference,
    from_block: u32,
    check_blocks: Option<&RangeInclusive<u32>>,
    message_blocks: &RangeInclusive<u32>,
    chain: &[Arc<storage::Declaration>],
    projection: &Projection,
) -> Result<Aligned> {
    let end = chain.partition_point(|declared| declared.first <= from_block);
    let eligible = chain.get(..end).expect("the partition lies within the chain");
    let Some(latest) = eligible.last() else {
        return Err(DataFusionError::Plan(format!("no storage declaration for {name}")));
    };
    let mut charge = column_charge(statement)?;
    let hashers = latest.hashers();
    let mut keys = Vec::with_capacity(hashers.len());
    for position in 0..hashers.len() {
        let column = format!("key_{position}");
        let paths = if projection.uses(&column) { projection.paths(&column) } else { Vec::new() };
        keys.push(Fold::new(column, paths));
    }
    let paths = if projection.uses("value") { projection.paths("value") } else { Vec::new() };
    let mut value = Fold::value(paths);
    let mut boundary = None;
    for (index, declared) in eligible.iter().enumerate().rev() {
        let failure =
            extend(index, declared, &hashers, &mut keys, &mut value, projection, &mut charge)?;
        if let Some(failure) = failure {
            let first = eligible.get(index + 1).expect("the newest declaration aligns").first;
            boundary = Some(Box::new(Boundary { first, index, failure }));
            break;
        }
    }
    let start = boundary.as_ref().map(|change| change.index + 1).unwrap_or(0);
    let mut output = Vec::with_capacity(hashers.len() + 2);
    let mut domains = BTreeMap::new();
    // reason: each hasher has one key column.
    for (key, hasher) in keys.into_iter().zip(hashers) {
        if hasher.ends_with_key() {
            let domain = key
                .finish(start, &mut charge)
                .and_then(Shape::column)
                .map_err(error::external("storage alignment"))?;
            output.push(Arc::clone(domain.field()));
            let _ = domains.insert(domain.field().name().clone(), domain);
        } else {
            let length = i32::try_from(hasher.len_excluding_key())
                .expect("a hasher's digest length fits in i32");
            output.push(Arc::new(Field::new(key.name, DataType::FixedSizeBinary(length), false)));
        }
    }
    output.push(Arc::new(Field::new("block", DataType::UInt32, false)));
    let domain = value
        .finish(start, &mut charge)
        .and_then(Shape::column)
        .map_err(error::external("storage alignment"))?;
    output.push(Arc::new(domain.field().as_ref().clone().with_nullable(true)));
    let _ = domains.insert(String::from("value"), domain);
    let aligned = Aligned::new(Arc::new(Schema::new(output)), domains, boundary);
    if let Some(requested) = check_blocks
        && !requested.is_empty()
    {
        aligned.require(*requested.start(), name, message_blocks, eligible.iter())?;
    }
    if let Some(statement) = statement {
        for column in aligned.domains.values() {
            statement.retain_field(column.field_with_owner().1);
        }
    }
    Ok(aligned)
}

/// A scalar call supplies its block only after the result has been typed.
#[derive(Debug)]
struct Boundary {
    first: u32,
    index: usize,
    failure: WindowFailure,
}

#[derive(Debug)]
enum WindowFailure {
    KeyArity(String),
    Hasher { column: String, position: usize },
    Types { column: String, difference: Box<Disagreement> },
}

fn extend<'tree>(
    index: usize,
    declared: &'tree storage::Declaration,
    hashers: &[frame_decode::storage::StorageHasher],
    keys: &mut [Fold<'tree>],
    value: &mut Fold<'tree>,
    projection: &Projection,
    charge: &mut Charge,
) -> Result<Option<WindowFailure>> {
    let count = declared.hasher_count();
    if count != hashers.len()
        && let Some(column) = (0..count.max(hashers.len()))
            .map(|position| format!("key_{position}"))
            .find(|column| projection.uses(column))
    {
        return Ok(Some(WindowFailure::KeyArity(column)));
    }
    let mut declared_hashers = declared.storage().hashers();
    // reason: each hasher has one key column.
    for (position, (key, &hasher)) in keys.iter_mut().zip(hashers).enumerate() {
        let candidate = declared_hashers.next();
        let used = projection.uses(&key.name);
        if key.definition.is_some() && !used {
            continue;
        }
        if used && candidate != Some(hasher) {
            return Ok(Some(WindowFailure::Hasher { column: key.name.clone(), position }));
        }
        if hasher.ends_with_key() {
            let tree = declared.storage().keys.get(position).expect("each hasher has a key");
            if let Some(failure) = key.include(index, declared, tree, charge)? {
                return Ok(Some(failure));
            }
        }
    }
    if value.definition.is_some() && !projection.uses("value") {
        return Ok(None);
    }
    value.include(index, declared, &declared.storage().value, charge)
}

/// A column is checked newest first, but its field order and enum tags are chronological.
pub(crate) struct Fold<'tree> {
    name: String,
    paths: Vec<Vec<String>>,
    reserved: bool,
    definition: Option<&'tree Arc<Definition>>,
    runs: Vec<(usize, Binding<'tree>)>,
    shape: Option<Shape>,
}

impl<'tree> Fold<'tree> {
    pub(crate) fn new(name: String, paths: Vec<Vec<String>>) -> Self {
        Self { name, paths, reserved: false, definition: None, runs: Vec::new(), shape: None }
    }

    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    pub(crate) fn push(
        &mut self,
        index: usize,
        definition: &'tree Arc<Definition>,
        binding: &Binding<'tree>,
        charge: &mut Charge,
    ) -> Result<Option<Disagreement>, AlignmentError> {
        if let (Some(previous), Some((_, last))) = (self.definition, self.runs.last())
            && Arc::ptr_eq(previous, definition)
            && last.outer.map(|outer| outer.map(Arc::as_ptr))
                == binding.outer.map(|outer| outer.map(Arc::as_ptr))
        {
            return Ok(None);
        }
        self.definition = Some(definition);
        charge.reserve(&mut self.runs, 1)?;
        self.runs.push((index, *binding));
        let next = self.projected(binding, charge)?;
        self.shape = Some(match self.shape.take() {
            Some(shape) => match shape.merge(next) {
                Ok(merged) => merged,
                Err(error) if error.is_incompatible() => {
                    return self.disagreement(charge).map(Some);
                }
                Err(error) => return Err(error),
            },
            None => next,
        });
        Ok(None)
    }

    pub(crate) fn finish(
        mut self,
        start: usize,
        charge: &mut Charge,
    ) -> Result<Shape, AlignmentError> {
        if self.runs.len() == 1 {
            return Ok(self.shape.expect("one declaration aligns with itself"));
        }
        drop(self.shape.take());
        let mut runs = self.runs.iter().rev().filter(|(index, _)| *index >= start);
        let (_, first) = runs.next().expect("the newest declaration participates");
        let mut shape = self.projected(first, charge)?;
        for (_, next) in runs {
            shape = shape.merge(self.projected(next, charge)?)?;
        }
        Ok(shape)
    }

    fn value(paths: Vec<Vec<String>>) -> Self {
        let mut value = Self::new(String::from("value"), paths);
        value.reserved = true;
        value
    }

    fn include(
        &mut self,
        index: usize,
        declared: &'tree storage::Declaration,
        tree: &'tree Tree,
        charge: &mut Charge,
    ) -> Result<Option<WindowFailure>> {
        let binding = declared.binding(tree)?;
        let change = self
            .push(index, declared.resolved.definition(), &binding, charge)
            .map_err(error::external("storage declaration"))?;
        Ok(change.map(|difference| WindowFailure::Types {
            column: self.name.clone(),
            difference: Box::new(difference),
        }))
    }

    fn read(&self, binding: &Binding<'_>, charge: &mut Charge) -> Result<Shape, AlignmentError> {
        if self.reserved {
            Shape::bound_reserved(&self.name, binding, charge)
        } else {
            Shape::bound(&self.name, binding, charge)
        }
    }

    fn projected(
        &self,
        binding: &Binding<'_>,
        charge: &mut Charge,
    ) -> Result<Shape, AlignmentError> {
        self.read(binding, charge)?.project(&self.paths)
    }

    /// Only the oldest declaration can disagree with a member of the compatible suffix.
    fn disagreement(&self, charge: &mut Charge) -> Result<Disagreement, AlignmentError> {
        let mut runs = self.runs.iter().rev();
        let &(before, first) = runs.next().expect("a failed merge has two declarations");
        let mut shape = self.projected(&first, charge)?;
        let mut after = before + 1;
        for &(last, next) in runs {
            let projected = self.projected(&next, charge)?;
            match shape.merge(projected) {
                Ok(merged) => shape = merged,
                Err(error) if error.is_incompatible() => {
                    let member = member_path(error, &self.paths);
                    let (left, right) = Shape::describe_pair(
                        &self.read(&first, charge)?,
                        &self.read(&next, charge)?,
                        &member,
                        charge,
                    )?;
                    return Ok(Disagreement { before, after, member, left, right });
                }
                Err(error) => return Err(error),
            }
            after = last + 1;
        }
        unreachable!("compatibility is independent of declaration order")
    }
}

#[derive(Debug)]
pub(crate) struct Disagreement {
    pub before: usize,
    pub after: usize,
    pub member: Vec<String>,
    pub left: String,
    pub right: String,
}

const _: () = assert!(
    size_of::<Disagreement>()
        == 2 * size_of::<usize>() + size_of::<Vec<String>>() + 2 * size_of::<String>(),
    "a disagreement holds two positions, a member path and two descriptions",
);

fn format_failure(
    name: &TableReference,
    blocks: &RangeInclusive<u32>,
    window: &[&Arc<storage::Declaration>],
    failure: &WindowFailure,
) -> Result<DataFusionError> {
    match failure {
        WindowFailure::KeyArity(column) => {
            refuse(name, column, blocks, window, |declared| format!("{:?}", declared.hashers()))
        }
        WindowFailure::Hasher { column, position } => {
            refuse(name, column, blocks, window, |declared| {
                format!("{:?}", declared.hashers().get(*position))
            })
        }
        WindowFailure::Types { column, difference } => {
            let Disagreement { before, after, member, left, right } = difference.as_ref();
            let earlier = window.first().expect("the first declaration failed to align");
            let later = window.get(after - before).expect("the index names a declaration");
            Ok(changed(
                &format!("{name}.{column}"),
                member,
                Some(blocks),
                later.first,
                (earlier.spec()?, left.clone()),
                (later.spec()?, right.clone()),
            ))
        }
    }
}

fn column_charge(statement: Option<&Statement>) -> Result<Charge> {
    let Some(statement) = statement else { return Ok(Charge::default()) };
    let allocation =
        datafusion::execution::memory_pool::MemoryConsumer::new("aligned storage fields")
            .register(&statement.pool);
    crate::table::charge(Arc::new(allocation))
}

pub(crate) fn runtime(
    view: &ReadView,
    block: u32,
    charge: &mut Charge,
) -> Result<shukuzo_store::code::declared::Run> {
    let mut runs =
        view.runtime_runs(&(block..=block), charge).map_err(error::external("runtime"))?;
    Ok(runs.pop().expect("the payload has a runtime"))
}

#[derive(Clone)]
pub(crate) enum BodySource {
    One(Arc<BodyDeclaration>),
    Runs(ReadView),
}

impl BodySource {
    pub(crate) fn open(&self, block: u32, charge: &mut Charge) -> Result<Arc<BodyDeclaration>> {
        match self {
            Self::One(body) => Ok(Arc::clone(body)),
            Self::Runs(view) => {
                BodyDeclaration::read(view, block, &"extrinsics", None, charge.split(0))?.shared()
            }
        }
    }
}

pub(crate) struct BodyDeclaration {
    pub blocks: RangeInclusive<u32>,
    pub spec: u32,
    pub resolved: Resolved,
    pub charge: Charge,
}

impl BodyDeclaration {
    pub(crate) fn read(
        view: &ReadView,
        first: u32,
        name: &dyn core::fmt::Display,
        columns: Option<&str>,
        mut charge: Charge,
    ) -> Result<Self> {
        crate::probe::count(crate::probe::Site::BodyRead { store: view.store() }, 1);
        let mut rows = view
            .extensions(&(first..=first), &mut charge)
            .map_err(error::external("declarations"))?;
        let (_, held) = rows.pop().expect("one declaration outcome at a point");
        if let Some(written) = columns
            && !matches!(held, Held::Typed { declared: Some(_), retained: _ })
        {
            return Err(error::declared::envelope(view, first, written, &held, &mut charge)?);
        }
        let resolved = match held {
            Held::Typed { declared: Some((resolved, _)), retained: _ } => resolved,
            Held::Typed { declared: None, retained: _ } => {
                return Err(DataFusionError::Plan(format!(
                    "the runtime has no portable extrinsics declaration at block {first}"
                )));
            }
            Held::Unread(_) | Held::Untyped(Some(_)) => {
                return Err(error::declared::failed(
                    view,
                    first,
                    name,
                    "an envelope",
                    held.reason(),
                    &mut charge,
                )?);
            }
            Held::Untyped(None) => {
                return Err(DataFusionError::Plan(format!(
                    "extrinsic metadata is unavailable at block {first}"
                )));
            }
        };
        let run = runtime(view, first, &mut charge.split(0))?;
        Ok(Self { blocks: run.blocks, spec: run.spec, resolved, charge })
    }

    pub(crate) fn envelope(
        &self,
    ) -> &shukuzo_core::schema::declaration::Wire<shukuzo_core::extrinsic::Envelope<Tree>> {
        let Definition::Extension(envelope) = self.resolved.definition().as_ref() else {
            unreachable!("body declaration holds an extension envelope")
        };
        envelope
    }
    fn shared(mut self) -> Result<Arc<Self>> {
        self.charge
            .grow(size_of::<Self>() + 2 * size_of::<usize>())
            .map_err(error::external("declarations"))?;
        Ok(Arc::new(self))
    }
}

/// The session block gives the envelope its declared types. Positions do not need an envelope.
pub(crate) fn body_fields(view: &ReadView, head: u32, charge: &mut Charge) -> Result<SchemaRef> {
    let mut scratch = charge.split(0);
    let mut rows =
        view.extensions(&(head..=head), &mut scratch).map_err(error::external("tables"))?;
    let Some((_, Held::Typed { declared: Some((resolved, code)), retained: _ })) = rows.pop()
    else {
        let members = ["address", "extensions"].map(|name| Field::new(name, DataType::Null, true));
        let value = Field::new("value", DataType::Struct(Fields::from(Vec::from(members))), true);
        return Ok(shukuzo_store::schema::extrinsics(&value));
    };
    let spec = view.store().runtime_version(&code).map_err(error::external("tables"))?.spec_version;
    let declaration = BodyDeclaration { blocks: head..=head, spec, resolved, charge: scratch };
    let aligned = align_bodies(
        None,
        &(head..=head),
        [Ok(Arc::new(declaration))],
        &Projection::default(),
        None,
        charge,
    )?;
    Ok(aligned.fields())
}

pub(crate) fn bodies(
    statement: &Statement,
    name: &TableReference,
    blocks: &RangeInclusive<u32>,
    projection: &Projection,
    columns: Option<&str>,
    calls: Option<&crate::calls::Read>,
) -> Result<(Aligned, BodySource)> {
    let mut charge = statement.declaration_charge()?;
    // Genesis has no body.
    let mut first = Some((*blocks.start()).max(1));
    let mut source = BodySource::Runs(statement.view.clone());
    let declarations = core::iter::from_fn(|| {
        let block = first.take().filter(|block| block <= blocks.end())?;
        let result = BodyDeclaration::read(&statement.view, block, name, columns, charge.split(0))
            .and_then(BodyDeclaration::shared);
        if let Ok(run) = &result {
            if block == *blocks.start() && run.blocks.contains(blocks.end()) {
                source = BodySource::One(Arc::clone(run));
            }
            first = run.blocks.end().checked_add(1);
        }
        Some(result)
    });
    let memory =
        datafusion::execution::memory_pool::MemoryConsumer::new("aligned extrinsic fields")
            .register(&statement.pool);
    let mut fields = crate::table::charge(Arc::new(memory))?;
    let aligned = align_bodies(
        Some((statement, name)),
        blocks,
        declarations,
        projection,
        calls,
        &mut fields,
    )?;
    Ok((aligned, source))
}

fn align_bodies<I: IntoIterator<Item = Result<Arc<BodyDeclaration>>>>(
    scan: Option<(&Statement, &TableReference)>,
    blocks: &RangeInclusive<u32>,
    declarations: I,
    projection: &Projection,
    calls: Option<&crate::calls::Read>,
    charge: &mut Charge,
) -> Result<Aligned> {
    let mut shapes = BTreeMap::<BodyField, Shape>::new();
    let mut declarations = declarations.into_iter().peekable();
    if declarations.peek().is_none() {
        return Err(DataFusionError::Plan(String::from(
            "no extrinsic declaration for these blocks",
        )));
    }
    for run in declarations {
        let run = run?;
        let address = if projection.uses("address") { Some(BodyField::Address) } else { None };
        let extensions = run
            .envelope()
            .root
            .versions
            .iter()
            .filter(|_| projection.uses("extensions"))
            .map(|(version, _)| BodyField::Extension(*version));
        for field in address.into_iter().chain(extensions) {
            let (paths, selected) = field.paths(projection);
            let next = field.shape(&run, &paths, charge)?.expect("a declared body member");
            let merged = match shapes.remove(&field) {
                Some(shape) if selected => match shape.merge(next) {
                    Ok(merged) => merged,
                    Err(error) if error.is_incompatible() => {
                        let (statement, name) = scan.expect("only scans align multiple runtimes");
                        return Err(field.refusal(
                            &statement.view,
                            name,
                            blocks,
                            &run,
                            &paths,
                            charge,
                        )?);
                    }
                    Err(error) => return Err(error::external("extrinsics alignment")(error)),
                },
                Some(_) | None => next,
            };
            let _ = shapes.insert(field, merged);
        }
    }
    let statement = scan.map(|(statement, _)| statement);
    let uses_errors = shapes.values().any(Shape::uses_errors);
    let address = match shapes.remove(&BodyField::Address) {
        Some(shape) => body_field(shape, statement)?,
        None => Arc::new(Field::new("address", DataType::Null, true)),
    };
    if let Some(read) = calls {
        let fields = read.fields(address);
        return Ok(Aligned { fields, domains: BTreeMap::new(), boundary: None, uses_errors });
    }
    let other = if shapes.is_empty() {
        Field::new("extensions", DataType::Null, true)
    } else {
        let mut fields = vec![Arc::new(Field::new("tag", DataType::Utf8View, true))];
        for shape in shapes.into_values() {
            fields.push(body_field(shape, statement)?);
        }
        Field::new("extensions", DataType::Struct(Fields::from(fields)), true)
    };
    let value =
        Field::new("value", DataType::Struct(Fields::from(vec![address, Arc::new(other)])), true);
    Ok(Aligned {
        fields: shukuzo_store::schema::extrinsics(&value),
        domains: BTreeMap::new(),
        boundary: None,
        uses_errors,
    })
}

fn body_field(shape: Shape, statement: Option<&Statement>) -> Result<FieldRef> {
    let mode = if statement
        .is_some_and(|statement| statement.tables.store.chain().ss58_format().is_none())
    {
        FieldMode::WithoutSs58
    } else {
        FieldMode::Public
    };
    let (selection, owner) = shape.finish(mode).map_err(error::external("extrinsics"))?;
    if let Some(statement) = statement {
        statement.retain_field(owner)
    }
    Ok(Arc::new(selection.field().as_ref().clone().with_nullable(true)))
}

fn extension_path<'path>(path: &'path [String], version: &str) -> Option<&'path [String]> {
    match path {
        [] => Some(&[]),
        [arm, rest @ ..] if arm == version => Some(rest),
        _ => None,
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum BodyField {
    Address,
    Extension(u8),
}

impl BodyField {
    fn paths(self, projection: &Projection) -> (Vec<Vec<String>>, bool) {
        match self {
            Self::Address => (projection.paths("address"), true),
            Self::Extension(version) => {
                let paths = projection.paths("extensions");
                let label = format!("{version}");
                let selected: Vec<Vec<String>> = paths
                    .iter()
                    .filter_map(|path| extension_path(path, &label))
                    .map(Vec::from)
                    .collect();
                let align = paths.is_empty() || !selected.is_empty();
                (selected, align)
            }
        }
    }

    fn shape(
        self,
        run: &BodyDeclaration,
        paths: &[Vec<String>],
        charge: &mut Charge,
    ) -> Result<Option<Shape>> {
        let wire = run.envelope();
        let record;
        let label;
        let (name, tree) = match self {
            Self::Address => ("address", &wire.root.components[0]),
            Self::Extension(version) => {
                let Some((_, members)) = wire.root.versions.iter().find(|(tag, _)| *tag == version)
                else {
                    return Ok(None);
                };
                record = Tree::Record(
                    members.iter().map(|(name, ty)| (Some(name.clone()), ty.clone())).collect(),
                );
                label = format!("{version}");
                (label.as_str(), &record)
            }
        };
        let binding = run
            .resolved
            .bind(tree, &wire.definitions)
            .map_err(error::external("extrinsics declaration"))?;
        Shape::bound(name, &binding, charge)
            .and_then(|shape| shape.project(paths))
            .map(Some)
            .map_err(error::external("extrinsics declaration"))
    }

    fn refusal(
        self,
        view: &ReadView,
        relation: &TableReference,
        blocks: &RangeInclusive<u32>,
        later: &BodyDeclaration,
        paths: &[Vec<String>],
        charge: &mut Charge,
    ) -> Result<DataFusionError> {
        let name = match self {
            Self::Address => format!("{relation}.address"),
            Self::Extension(version) => format!("{relation}.extensions.{version}"),
        };
        let mut first = *later.blocks.start();
        // Bound: move to the previous runtime on every pass.
        loop {
            if first <= *blocks.start() {
                break;
            }
            let earlier = BodyDeclaration::read(view, first - 1, relation, None, charge.split(0))?;
            first = *earlier.blocks.start();
            let Some(source) = self.shape(&earlier, paths, charge)? else { continue };
            let destination = self
                .shape(later, paths, charge)?
                .expect("the later declaration contains the member");
            let member = match source.merge(destination) {
                Ok(_) => continue,
                Err(error) if error.is_incompatible() => member_path(error, paths),
                Err(error) => return Err(error::external("extrinsics alignment")(error)),
            };
            let before = self
                .shape(&earlier, paths, charge)?
                .expect("the earlier declaration contains the member");
            let after = self
                .shape(later, paths, charge)?
                .expect("the later declaration contains the member");
            let (left, right) = Shape::describe_pair(&before, &after, &member, charge)
                .map_err(error::external("extrinsic alignment"))?;
            return Ok(changed(
                &name,
                &member,
                Some(blocks),
                *later.blocks.start(),
                (earlier.spec, left),
                (later.spec, right),
            ));
        }
        Ok(DataFusionError::Plan(format!("the declarations of {name} do not align")))
    }
}

pub(crate) fn member_path(error: AlignmentError, paths: &[Vec<String>]) -> Vec<String> {
    if let AlignmentError::IncompatibleMember(path) = error {
        path.split('.').map(String::from).collect()
    } else if let Some(path) = paths.first() {
        path.clone()
    } else {
        Vec::new()
    }
}

/// The refusal of `name`, or of its `member`, whose declaration changes at block `at`. `earlier`
/// and `later` each pair a spec version with the declaration it describes.
pub(crate) fn changed(
    name: &str,
    member: &[String],
    blocks: Option<&RangeInclusive<u32>>,
    at: u32,
    earlier: (u32, String),
    later: (u32, String),
) -> DataFusionError {
    let ((old, before), (new, after)) = (earlier, later);
    let member: String = member.iter().flat_map(|segment| [".", segment.as_str()]).collect();
    let over = match blocks {
        Some(blocks) => format!(" over blocks {} to {}", blocks.start(), blocks.end()),
        None => String::new(),
    };
    let previous = at.saturating_sub(1);
    DataFusionError::Plan(format!(
        "cannot read {name}{member}{over}: at block {at} the declaration changes from {before} (spec {old}) to {after} (spec {new}). This change is absent from blocks up to {previous} and from blocks {at} on."
    ))
}

fn refuse<F: Fn(&storage::Declaration) -> String>(
    name: &TableReference,
    path: &str,
    blocks: &RangeInclusive<u32>,
    declarations: &[&Arc<storage::Declaration>],
    describe: F,
) -> Result<DataFusionError> {
    // reason: each run is paired with its next declaration.
    for (before, after) in declarations.iter().zip(declarations.iter().skip(1)) {
        let before_desc = describe(before);
        let after_desc = describe(after);
        if before_desc == after_desc {
            continue;
        }
        let name = format!("{name}.{path}");
        return Ok(changed(
            &name,
            &[],
            Some(blocks),
            after.first,
            (before.spec()?, before_desc),
            (after.spec()?, after_desc),
        ));
    }
    Ok(DataFusionError::Plan(format!("the declarations of {name}.{path} do not align")))
}

#[cfg(test)]
mod tests {
    use arrow::array::UInt32Array;
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
    use parity_scale_codec::{Compact, Encode as _};
    use scale_info::TypeDefPrimitive;
    use shukuzo_core::schema::declaration::Wire;
    use shukuzo_test_support::runtime;

    use super::*;
    use crate::history::tests::runtimes;

    #[test]
    fn repeated_definitions_preserve_field_order() {
        let declarations = ["amount", "flag", "index"].map(|name| {
            let field = Tree::Option(Box::new(Tree::Bytes(None)));
            let root = Tree::Record(vec![(Some(String::from(name)), field)]);
            Arc::new(Definition::Outer(Arc::new(Wire { root, definitions: Vec::new() })))
        });
        let mut charge = Charge::default();
        let mut fold = Fold::value(Vec::new());
        for (index, slot) in [0, 0, 1, 2, 2].into_iter().enumerate().rev() {
            let definition = &declarations[slot];
            let Definition::Outer(wire) = definition.as_ref() else { unreachable!() };
            let change = fold.push(index, definition, &wire.as_ref().into(), &mut charge).unwrap();
            assert!(change.is_none());
        }
        assert_eq!(fold.runs.len(), declarations.len());
        let column = fold.finish(0, &mut charge).unwrap().column().unwrap();
        let DataType::Struct(fields) = column.field().data_type() else { panic!("record") };
        assert!(fields.iter().map(|field| field.name().as_str()).eq(["index", "amount", "flag"]));
        assert!(fields.iter().all(|field| matches!(field.data_type(), DataType::Struct(_))));
    }

    #[test]
    fn point_alignment_holds_no_programs() {
        let metadata = runtime::storage_metadata(
            ("Ledger", 7),
            "Ledger",
            "Value",
            frame_metadata::v14::StorageEntryType::Plain(scale_info::meta_type::<u32>()),
        );
        let code = runtime::metadata_code(1, 1, metadata);
        let state = BTreeMap::from([(sp_storage::well_known_keys::CODE.to_vec(), code)]);
        let (_directory, store, _, _, _) =
            runtimes::setup(&[state], serde_json::json!({}), serde_json::json!({}), 0);
        let head = store.authority_set().head().unwrap().clone();
        let tables = Arc::new(crate::tables::Tables::new(&store.read_view(), head));
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 20));
        let input = shukuzo_store::import::Requested { entries: BTreeSet::new(), blocks: 0..=0 };
        let statement = Statement::capture(&tables, &pool, &[input]);
        let name = TableReference::partial("Ledger", "Value");
        let history = statement.storage_declarations(&name, 0).unwrap();
        let (_, own) = history.point(&name, 0, &mut Charge::default()).unwrap();
        let binding = own.binding(&own.storage().value).unwrap();
        let before = pool.reserved();
        let column =
            Shape::bound_reserved("value", &binding, &mut column_charge(Some(&statement)).unwrap())
                .unwrap()
                .column()
                .unwrap();
        let held = pool.reserved() - before;
        drop(column);
        let chain = vec![own; 32];
        let aligned = storage::point_shape(Some(&statement), &name, &chain, 0).unwrap();
        assert_eq!(pool.reserved() - before, held);
        drop(aligned);
    }

    #[test]
    fn shape_encodes_native_literals() {
        let tree = Tree::Compact(Box::new(Tree::Primitive(TypeDefPrimitive::U32)));
        let mut charge = Charge::default();
        let shape = Shape::bound("key", &(&tree).into(), &mut charge).unwrap();
        let values = UInt32Array::from(vec![64]);
        assert_eq!(
            shape.native_literal(&values, 0, None, &mut charge).unwrap(),
            Some(Compact(64_u32).encode())
        );
    }
}
