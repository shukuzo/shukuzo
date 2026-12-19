use core::ops::RangeInclusive;
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, btree_map};
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef, Fields, Schema, SchemaRef};
use datafusion::common::{DataFusionError, Result, TableReference};
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::alignment::{AlignmentError, Column, FieldMode, Shape};
use shukuzo_core::schema::declaration::{Tree, Wire};
use shukuzo_store::code::declared::{Definition, Held, Kind};

use crate::boundary::Client;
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

    pub(crate) fn first(&self) -> Option<u32> {
        match self.boundary.as_deref()? {
            Boundary::Change(change) => Some(change.first),
            Boundary::Unread { span, name: _ } => span.end().checked_add(1),
        }
    }

    pub(crate) fn require(
        &self,
        client: &Client,
        block: u32,
        source: Option<&BodySource>,
        charge: &mut Charge,
    ) -> Result<()> {
        let Some(boundary) = self.boundary.as_deref() else { return Ok(()) };
        let mut scratch = charge.split(0);
        let change = match boundary {
            Boundary::Unread { span, name } if block <= *span.end() => {
                let _ = storage::declared::selection(client, name, *span.start(), &mut scratch)?;
                return Ok(());
            }
            Boundary::Change(change) if block < change.first => change,
            Boundary::Change(_) | Boundary::Unread { span: _, name: _ } => return Ok(()),
        };
        if let Some(source) = source
            && let Some(span) = storage::Rows::missing(
                client,
                &(change.earlier.max(*change.blocks.start())..=change.later),
                &mut scratch,
            )?
        {
            let _ = source.open(*span.start(), &mut scratch)?;
        }
        let earlier = runtime(client, change.earlier, &mut scratch)?;
        let later = runtime(client, change.later, &mut scratch)?;
        Err(changed(
            &change.column,
            &change.member,
            Some(&change.blocks),
            change.later,
            (earlier.spec, change.left.clone()),
            (later.spec, change.right.clone()),
        ))
    }

    pub(crate) const fn uses_errors(&self) -> bool {
        self.uses_errors
    }

    pub(crate) fn unread(&mut self, name: &TableReference, span: RangeInclusive<u32>) {
        if self.first().is_none_or(|first| span.end().saturating_add(1) >= first) {
            self.boundary = Some(Box::new(Boundary::Unread { span, name: name.clone() }));
        }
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

/// Folds declarations backwards from the selected block to the first incompatible change.
pub(crate) fn columns(
    statement: Option<&Statement>,
    name: &TableReference,
    blocks: &RangeInclusive<u32>,
    chain: &[Arc<storage::Declaration>],
    projection: &Projection,
) -> Result<Aligned> {
    let end = chain.partition_point(|declared| declared.first <= *blocks.end());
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
    let mut start = 0;
    for (index, declared) in eligible.iter().enumerate().rev() {
        let failure =
            extend(index, declared, &hashers, &mut keys, &mut value, projection, &mut charge)?;
        if let Some(failure) = failure {
            start = index + 1;
            boundary = Some(Box::new(Boundary::Change(Change::storage(
                name,
                blocks,
                eligible.get(index..).expect("the older declaration is in the chain"),
                failure,
            ))));
            break;
        }
    }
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
    if let Some(statement) = statement {
        for column in aligned.domains.values() {
            statement.retain_field(column.field_with_owner().1);
        }
    }
    Ok(aligned)
}

/// Only an input on the older side of the boundary needs the runtime versions for this refusal.
#[derive(Debug)]
enum Boundary {
    Change(Change),
    Unread { span: RangeInclusive<u32>, name: TableReference },
}

#[derive(Debug)]
struct Change {
    first: u32,
    column: String,
    blocks: RangeInclusive<u32>,
    member: Vec<String>,
    earlier: u32,
    later: u32,
    left: String,
    right: String,
}

impl Change {
    fn storage(
        name: &TableReference,
        blocks: &RangeInclusive<u32>,
        window: &[Arc<storage::Declaration>],
        failure: WindowFailure,
    ) -> Self {
        let [older, newer, ..] = window else { unreachable!("a change joins two declarations") };
        let earlier = older.first;
        let first = newer.first;
        let mut member = Vec::new();
        let mut later = first;
        let (column, left, right) = match failure {
            WindowFailure::KeyArity(column) => {
                (column, format!("{:?}", older.hashers()), format!("{:?}", newer.hashers()))
            }
            WindowFailure::Hasher { column, position } => (
                column,
                format!("{:?}", older.hashers().get(position)),
                format!("{:?}", newer.hashers().get(position)),
            ),
            WindowFailure::Types { column, difference } => {
                member = difference.member;
                later = window
                    .get(difference.after - difference.before)
                    .expect("the index names a declaration")
                    .first;
                (column, difference.left, difference.right)
            }
        };
        Self {
            first,
            column: format!("{name}.{column}"),
            blocks: blocks.clone(),
            member,
            earlier,
            later,
            left,
            right,
        }
    }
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
    runs: Vec<(usize, &'tree Tree)>,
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
        tree: &'tree Tree,
        charge: &mut Charge,
    ) -> Result<Option<Disagreement>, AlignmentError> {
        if self.definition.is_some_and(|previous| Arc::ptr_eq(previous, definition)) {
            return Ok(None);
        }
        self.definition = Some(definition);
        charge.reserve(&mut self.runs, 1)?;
        self.runs.push((index, tree));
        let next = self.projected(tree, charge)?;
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
        let change = self
            .push(index, declared.definition(), tree, charge)
            .map_err(error::external("storage declaration"))?;
        Ok(change.map(|difference| WindowFailure::Types {
            column: self.name.clone(),
            difference: Box::new(difference),
        }))
    }

    fn read(&self, tree: &Tree, charge: &mut Charge) -> Result<Shape, AlignmentError> {
        if self.reserved {
            Shape::bound_reserved(&self.name, tree, charge)
        } else {
            Shape::bound(&self.name, tree, charge)
        }
    }

    fn projected(&self, tree: &Tree, charge: &mut Charge) -> Result<Shape, AlignmentError> {
        self.read(tree, charge)?.project(&self.paths)
    }

    /// Only the oldest declaration can disagree with a member of the compatible suffix.
    fn disagreement(&self, charge: &mut Charge) -> Result<Disagreement, AlignmentError> {
        let mut runs = self.runs.iter().rev();
        let &(before, first) = runs.next().expect("a failed merge has two declarations");
        let mut shape = self.projected(first, charge)?;
        for &(after, next) in runs {
            let projected = self.projected(next, charge)?;
            match shape.merge(projected) {
                Ok(merged) => shape = merged,
                Err(error) if error.is_incompatible() => {
                    let member = member_path(error, &self.paths);
                    let (left, right) = Shape::describe_pair(
                        &self.read(first, charge)?,
                        &self.read(next, charge)?,
                        &member,
                        charge,
                    )?;
                    return Ok(Disagreement { before, after, member, left, right });
                }
                Err(error) => return Err(error),
            }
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

fn column_charge(statement: Option<&Statement>) -> Result<Charge> {
    let Some(statement) = statement else { return Ok(Charge::default()) };
    let allocation =
        datafusion::execution::memory_pool::MemoryConsumer::new("aligned storage fields")
            .register(&statement.pool);
    crate::table::charge(Arc::new(allocation))
}

pub(crate) fn runtime(
    client: &Client,
    block: u32,
    charge: &mut Charge,
) -> Result<shukuzo_store::code::declared::Run> {
    let Some(run) = client.runtime_runs(block..=block).map_err(error::remote("runtime"))?.pop()
    else {
        return Err(error::external("runtime")(shukuzo_store::StoreError::RecordMismatch));
    };
    crate::table::retain(&run, charge)?;
    Ok(run)
}

#[derive(Clone)]
pub(crate) struct BodySource {
    client: Arc<Client>,
    name: Arc<TableReference>,
    columns: Option<&'static str>,
}

impl BodySource {
    pub(crate) fn new(
        client: &Arc<Client>,
        name: &TableReference,
        columns: Option<&'static str>,
    ) -> Self {
        Self { client: Arc::clone(client), name: Arc::new(name.clone()), columns }
    }

    pub(crate) fn open(&self, block: u32, charge: &mut Charge) -> Result<Arc<BodyDeclaration>> {
        let mut scratch = charge.split(0);
        let mut allocation = charge.split(0);
        let client = &self.client;
        let call = if self.columns.is_none() {
            Some(error::declared::Rule::Call.resolve(client, block, &self.name, &mut scratch)?)
        } else {
            None
        };
        let definition =
            BodyDeclaration::resolve(client, block, &self.name, self.columns, &mut allocation)?;
        let blocks = match call {
            Some(run) => run.blocks,
            None => client.selection(block).map_err(error::remote("runtime"))?.0,
        };
        let mut declared = BodyDeclaration { blocks, definition, charge: allocation };
        declared
            .charge
            .grow(size_of::<BodyDeclaration>() + 2 * size_of::<usize>())
            .map_err(error::external("declarations"))?;
        Ok(Arc::new(declared))
    }
}

pub(crate) struct BodyDeclaration {
    pub blocks: RangeInclusive<u32>,
    pub definition: Arc<Definition>,
    pub charge: Charge,
}

impl BodyDeclaration {
    pub(crate) fn envelope(&self) -> &Wire<shukuzo_core::extrinsic::Envelope<Tree>> {
        let Definition::Extension(envelope) = self.definition.as_ref() else {
            unreachable!("an extension name declares an envelope")
        };
        envelope
    }

    fn resolve(
        client: &Client,
        first: u32,
        name: &dyn core::fmt::Display,
        columns: Option<&str>,
        charge: &mut Charge,
    ) -> Result<Arc<Definition>> {
        let mut rows = client
            .declaration_runs(Kind::Extension, String::new(), String::new(), first..=first)
            .map_err(error::remote("declarations"))?;
        crate::table::retain(&rows, charge)?;
        let (_, held) = rows.pop().expect("one declaration outcome at a point");
        if let Some(written) = columns
            && !matches!(held, Held::Typed { declared: Some(_), retained: _ })
        {
            return Err(error::declared::envelope(client, first, written, &held)?);
        }
        let definition = match held {
            Held::Typed { declared: Some((definition, _)), retained: _ } => definition,
            Held::Typed { declared: None, retained: _ } => {
                return Err(DataFusionError::Plan(format!(
                    "the runtime has no portable extrinsics declaration at block {first}"
                )));
            }
            Held::Unread(_) | Held::Untyped(Some(_)) => {
                return Err(error::declared::failure(
                    client,
                    first,
                    name,
                    "an envelope",
                    held.reason(),
                    charge,
                )?);
            }
            Held::Untyped(None) => {
                return Err(DataFusionError::Plan(format!(
                    "extrinsic metadata is unavailable at block {first}"
                )));
            }
        };
        Ok(definition)
    }
}

/// The session block gives the envelope its declared types. Positions do not need an envelope.
pub(crate) fn envelope_fields(
    client: &Client,
    head: u32,
    charge: &mut Charge,
) -> Result<SchemaRef> {
    let blocks = head..=head;
    let rows = client
        .timeline(Kind::Extension, String::new(), String::new(), blocks.clone())
        .map_err(error::remote("tables"))?;
    let mut scratch = charge.split(0);
    crate::table::retain(&rows, &mut scratch)?;
    let aligned = align_bodies(None, &blocks, &rows, &Projection::default(), None, charge)?;
    Ok(aligned.fields())
}

pub(crate) fn bodies(
    statement: &Statement,
    name: &TableReference,
    blocks: &RangeInclusive<u32>,
    projection: &Projection,
    columns: Option<&'static str>,
    calls: Option<&crate::calls::Read>,
) -> Result<(Aligned, BodySource)> {
    let mut charge = statement.declaration_charge()?;
    let rows = if projection.uses("address") || projection.uses("extensions") {
        let rows = statement
            .client
            .timeline(Kind::Extension, String::new(), String::new(), blocks.clone())
            .map_err(error::remote("declarations"))?;
        crate::table::retain(&rows, &mut charge)?;
        rows
    } else {
        Vec::new()
    };
    let memory =
        datafusion::execution::memory_pool::MemoryConsumer::new("aligned extrinsic fields")
            .register(&statement.pool);
    let mut fields = crate::table::charge(Arc::new(memory))?;
    let aligned =
        align_bodies(Some((statement, name)), blocks, &rows, projection, calls, &mut fields)?;
    Ok((aligned, BodySource::new(&statement.client, name, columns)))
}

struct Envelope<'row> {
    first: u32,
    definition: &'row Arc<Definition>,
    fields: Vec<(BodyField, Cow<'row, Tree>)>,
}

fn envelopes<'row>(
    rows: &'row [shukuzo_store::code::declared::Row],
    projection: &Projection,
) -> Vec<Envelope<'row>> {
    let mut members = Vec::new();
    for row in rows {
        let Ok(Some(definition)) = row.definition() else { continue };
        let Definition::Extension(wire) = definition.as_ref() else {
            unreachable!("an extension row declares an envelope")
        };
        let mut fields = Vec::new();
        if projection.uses("address") {
            fields.push((BodyField::Address, Cow::Borrowed(&wire.root.components[0])));
        }
        if projection.uses("extensions") {
            for (version, extensions) in &wire.root.versions {
                let tree = Tree::Record(
                    extensions.iter().map(|(name, ty)| (Some(name.clone()), ty.clone())).collect(),
                );
                fields.push((BodyField::Extension(*version), Cow::Owned(tree)));
            }
        }
        members.push(Envelope {
            first: storage::Rows::first_block(row.state()),
            definition,
            fields,
        });
    }
    members
}

fn align_bodies(
    scan: Option<(&Statement, &TableReference)>,
    blocks: &RangeInclusive<u32>,
    rows: &[shukuzo_store::code::declared::Row],
    projection: &Projection,
    calls: Option<&crate::calls::Read>,
    charge: &mut Charge,
) -> Result<Aligned> {
    let members = envelopes(rows, projection);
    let mut folds = BTreeMap::new();
    let mut boundary = None;
    let mut start = 0;
    'window: for (index, envelope) in members.iter().enumerate().rev() {
        for (field, tree) in &envelope.fields {
            let (paths, selected) = field.paths(projection);
            let fold = match folds.entry(*field) {
                btree_map::Entry::Vacant(slot) => slot.insert(Fold::new(field.name(), paths)),
                btree_map::Entry::Occupied(slot) if selected => slot.into_mut(),
                btree_map::Entry::Occupied(_) => continue,
            };
            let change = fold
                .push(index, envelope.definition, tree.as_ref(), charge)
                .map_err(error::external("extrinsics alignment"))?;
            if let Some(difference) = change {
                let (_, name) = scan.expect("only scans align several declarations");
                let column = match field {
                    BodyField::Address => format!("{name}.address"),
                    BodyField::Extension(version) => format!("{name}.extensions.{version}"),
                };
                start = index + 1;
                let first = members.get(start).expect("the newest envelope aligns").first;
                let later =
                    members.get(difference.after).expect("the index names an envelope").first;
                boundary = Some(Box::new(Boundary::Change(Change {
                    first,
                    column,
                    blocks: blocks.clone(),
                    member: difference.member,
                    earlier: envelope.first,
                    later,
                    left: difference.left,
                    right: difference.right,
                })));
                break 'window;
            }
        }
    }
    let statement = scan.map(|(statement, _)| statement);
    let mut shapes = BTreeMap::new();
    for (field, fold) in folds {
        if fold.runs.first().is_some_and(|(index, _)| *index >= start) {
            let shape =
                fold.finish(start, charge).map_err(error::external("extrinsics alignment"))?;
            let _ = shapes.insert(field, shape);
        }
    }
    body_schema(shapes, statement, calls, boundary)
}

fn body_schema(
    mut shapes: BTreeMap<BodyField, Shape>,
    statement: Option<&Statement>,
    calls: Option<&crate::calls::Read>,
    boundary: Option<Box<Boundary>>,
) -> Result<Aligned> {
    let uses_errors = shapes.values().any(Shape::uses_errors);
    let address = match shapes.remove(&BodyField::Address) {
        Some(shape) => body_field(shape, statement)?,
        None => Arc::new(Field::new("address", DataType::Null, true)),
    };
    if let Some(read) = calls {
        let fields = read.fields(address);
        return Ok(Aligned { fields, domains: BTreeMap::new(), boundary, uses_errors });
    }
    let other = if shapes.is_empty() {
        Field::new("extensions", DataType::Null, true)
    } else {
        let mut fields = vec![Arc::new(Field::new("tag", DataType::Utf8, true))];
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
        boundary,
        uses_errors,
    })
}

fn body_field(shape: Shape, statement: Option<&Statement>) -> Result<FieldRef> {
    let (selection, owner) =
        shape.finish(FieldMode::Public).map_err(error::external("extrinsics"))?;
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

    fn name(self) -> String {
        match self {
            Self::Address => String::from("address"),
            Self::Extension(version) => format!("{version}"),
        }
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

#[cfg(test)]
mod tests {
    use arrow::array::UInt32Array;
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
    use parity_scale_codec::{Compact, Encode as _};
    use scale_info::TypeDefPrimitive;
    use shukuzo_test_support::runtime;

    use super::*;
    use crate::history::tests::runtimes;

    #[test]
    fn repeated_definitions_preserve_field_order() {
        let declarations = ["amount", "flag", "index"].map(|name| {
            let field = Tree::Option(Box::new(Tree::Bytes(None)));
            let root = Tree::Record(vec![(Some(String::from(name)), field)]);
            Arc::new(Definition::Constant(Wire {
                root: shukuzo_store::code::declared::Constant {
                    ty: root,
                    value: Vec::new(),
                    docs: Vec::new(),
                },
                definitions: Vec::new(),
            }))
        });
        let mut charge = Charge::default();
        let mut fold = Fold::value(Vec::new());
        for (index, slot) in [0, 0, 1, 2, 2].into_iter().enumerate().rev() {
            let definition = &declarations[slot];
            let Definition::Constant(wire) = definition.as_ref() else { unreachable!() };
            let change = fold.push(index, definition, &wire.root.ty, &mut charge).unwrap();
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
        let statement = Statement::capture(&tables, &pool);
        let name = TableReference::partial("Ledger", "Value");
        let history = statement.storage_declarations(&name, 0).unwrap();
        let (_, own) = history.point(&name, 0, &mut Charge::default()).unwrap();
        let before = pool.reserved();
        let column = Shape::bound_reserved(
            "value",
            &own.storage().value,
            &mut column_charge(Some(&statement)).unwrap(),
        )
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
        let shape = Shape::bound("key", &tree, &mut charge).unwrap();
        let values = UInt32Array::from(vec![64]);
        assert_eq!(
            shape.native_literal(&values, 0, None, &mut charge).unwrap(),
            Some(Compact(64_u32).encode())
        );
    }
}
