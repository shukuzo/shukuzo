use core::ops::RangeInclusive;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef, Fields, Schema, SchemaRef};
use datafusion::common::{DataFusionError, Result, TableReference};
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::alignment::{AlignmentError, Declaration, Domain, FieldMode, Shape};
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
    domains: BTreeMap<String, Domain>,
    boundary: Option<Box<Boundary>>,
    uses_errors: bool,
}

impl Aligned {
    pub(crate) fn fields(&self) -> SchemaRef {
        Arc::clone(&self.fields)
    }

    pub(crate) fn domain(&self, name: &str) -> Option<&Domain> {
        self.domains.get(name)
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
        charge: &mut Charge,
    ) -> Result<()> {
        if let Some(boundary) = &self.boundary
            && block < boundary.first
        {
            let slice: Vec<_> = declarations.skip(boundary.index).collect();
            return Err(format_failure(name, blocks, &slice, &boundary.failure, charge)?);
        }
        Ok(())
    }

    pub(crate) const fn uses_errors(&self) -> bool {
        self.uses_errors
    }

    fn new(
        fields: SchemaRef,
        domains: BTreeMap<String, Domain>,
        boundary: Option<Box<Boundary>>,
    ) -> Self {
        let uses_errors = domains.values().any(Domain::uses_errors);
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
    let eligible: Vec<&Arc<storage::Declaration>> =
        chain.iter().filter(|declared| declared.first <= from_block).collect();
    if eligible.is_empty() {
        return Err(DataFusionError::Plan(format!("no storage declaration for {name}")));
    }
    let mut charge = column_charge(statement)?;
    let last_index = eligible.len() - 1;
    let tail = eligible.get(last_index..).expect("eligible declarations are not empty");
    let initial = try_align_window(tail, projection, &mut charge)?;
    let mut best = match initial {
        Ok(window) => window,
        Err(failure) => {
            return Err(format_failure(name, message_blocks, tail, &failure, &mut charge)?);
        }
    };
    let mut boundary = None;
    for index in (0..last_index).rev() {
        let slice = eligible.get(index..).expect("index is within eligible declarations");
        let candidate = try_align_window(slice, projection, &mut charge)?;
        match candidate {
            Ok(window) => best = window,
            Err(failure) => {
                let first = slice.get(1).expect("the previous window aligned").first;
                boundary = Some(Box::new(Boundary { first, index, failure }));
                break;
            }
        }
    }
    let aligned = Aligned::new(best.fields, best.domains, boundary);
    if let Some(requested) = check_blocks
        && !requested.is_empty()
    {
        aligned.require(
            *requested.start(),
            name,
            message_blocks,
            eligible.into_iter(),
            &mut charge,
        )?;
    }
    if let Some(statement) = statement {
        for domain in aligned.domains.values() {
            statement.retain_field(domain.field_with_owner().1);
        }
    }
    Ok(aligned)
}

struct Window {
    fields: SchemaRef,
    domains: BTreeMap<String, Domain>,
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
    Types { column: String, types: Vec<Declaration>, used: Vec<Vec<String>> },
}

fn try_align_window(
    window: &[&Arc<storage::Declaration>],
    projection: &Projection,
    charge: &mut Charge,
) -> Result<core::result::Result<Window, WindowFailure>> {
    let latest = window.last().expect("a window has at least one declaration");
    let latest_hashers = latest.hashers();
    let latest_keys = latest_hashers.len();
    let max_keys = window.iter().map(|declared| declared.hasher_count()).max().unwrap_or(0);
    if window.iter().any(|declared| declared.hasher_count() != latest_keys)
        && let Some(column) =
            (0..max_keys).map(|index| format!("key_{index}")).find(|column| projection.uses(column))
    {
        return Ok(Err(WindowFailure::KeyArity(column)));
    }

    let mut output: Vec<FieldRef> = Vec::with_capacity(latest_keys + 2);
    let mut domains = BTreeMap::new();

    for (position, &hasher) in latest_hashers.iter().enumerate() {
        let key = align_key_column(window, latest, position, hasher, projection, charge)?;
        let KeyColumn { field, domain } = match key {
            Ok(aligned) => aligned,
            Err(failure) => return Ok(Err(failure)),
        };
        if let Some((col_name, domain)) = domain {
            let _ = domains.insert(col_name, domain);
        }
        output.push(field);
    }

    output.push(Arc::new(Field::new("block", DataType::UInt32, false)));

    let value = align_value_column(window, latest, projection, charge)?;
    let (value_field, value_domain) = match value {
        Ok(aligned) => aligned,
        Err(failure) => return Ok(Err(failure)),
    };
    output.push(value_field);
    let _ = domains.insert(String::from("value"), value_domain);

    Ok(Ok(Window { fields: Arc::new(Schema::new(output)), domains }))
}

struct KeyColumn {
    field: FieldRef,
    domain: Option<(String, Domain)>,
}

fn align_key_column(
    window: &[&Arc<storage::Declaration>],
    latest: &Arc<storage::Declaration>,
    position: usize,
    hasher: frame_decode::storage::StorageHasher,
    projection: &Projection,
    charge: &mut Charge,
) -> Result<core::result::Result<KeyColumn, WindowFailure>> {
    let col_name = format!("key_{position}");
    let used = projection.uses(&col_name);
    if used && window.iter().any(|declared| declared.hashers().get(position) != Some(&hasher)) {
        return Ok(Err(WindowFailure::Hasher { column: col_name, position }));
    }
    let participants: &[&Arc<storage::Declaration>] =
        if used { window } else { core::slice::from_ref(&latest) };
    let any_opaque = participants.iter().any(|declared| {
        declared.hashers().get(position).is_some_and(|candidate| !candidate.ends_with_key())
    });
    if any_opaque {
        let length = i32::try_from(hasher.len_excluding_key())
            .expect("a hasher's digest length fits in i32");
        let field = Field::new(&col_name, DataType::FixedSizeBinary(length), false);
        return Ok(Ok(KeyColumn { field: Arc::new(field), domain: None }));
    }
    let paths = if used { projection.paths(&col_name) } else { Vec::new() };
    let mut types = Vec::with_capacity(participants.len());
    for declared in participants {
        let Some(key_tree) = declared.storage().keys.get(position) else {
            return Ok(Err(WindowFailure::KeyArity(col_name)));
        };
        let binding = declared.binding(key_tree)?;
        types.push(
            Declaration::bound(&col_name, &binding, charge)
                .map_err(error::external("storage declaration"))?,
        );
    }
    let domain = match Domain::new_projected_charged(&types, &paths, charge) {
        Ok(domain) => domain,
        Err(error) if error.is_incompatible() => {
            return Ok(Err(WindowFailure::Types { column: col_name, types, used: paths }));
        }
        Err(error) => return Err(error::external("storage alignment")(error)),
    };
    let field = Arc::new(domain.field().as_ref().clone());
    Ok(Ok(KeyColumn { field, domain: Some((col_name, domain)) }))
}

fn align_value_column(
    window: &[&Arc<storage::Declaration>],
    latest: &Arc<storage::Declaration>,
    projection: &Projection,
    charge: &mut Charge,
) -> Result<core::result::Result<(FieldRef, Domain), WindowFailure>> {
    let value_used = projection.uses("value");
    let value_paths = if value_used { projection.paths("value") } else { Vec::new() };
    let participants: &[&Arc<storage::Declaration>] =
        if value_used { window } else { core::slice::from_ref(&latest) };
    let mut value_types = Vec::with_capacity(participants.len());
    for declared in participants {
        let binding = declared.binding(&declared.storage().value)?;
        value_types.push(
            Declaration::bound_reserved("value", &binding, charge)
                .map_err(error::external("storage declaration"))?,
        );
    }
    let value_domain = match Domain::new_projected_charged(&value_types, &value_paths, charge) {
        Ok(domain) => domain,
        Err(error) if error.is_incompatible() => {
            return Ok(Err(WindowFailure::Types {
                column: String::from("value"),
                types: value_types,
                used: value_paths,
            }));
        }
        Err(error) => return Err(error::external("storage alignment")(error)),
    };
    let value_field = Arc::new(value_domain.field().as_ref().clone().with_nullable(true));
    Ok(Ok((value_field, value_domain)))
}

fn format_failure(
    name: &TableReference,
    blocks: &RangeInclusive<u32>,
    window: &[&Arc<storage::Declaration>],
    failure: &WindowFailure,
    charge: &mut Charge,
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
        WindowFailure::Types { column, types, used } => {
            let Some(Disagreement { before, after, member: path }) =
                disagreement(types, used, charge)?
            else {
                return Ok(DataFusionError::Plan(format!(
                    "the declarations of {name}.{column} do not align"
                )));
            };
            let earlier = window.get(before).expect("the index names a declaration");
            let later = window.get(after).expect("the index names a declaration");
            let (before_name, after_name) = Declaration::describe_pair(
                types.get(before).expect("the index names a declaration"),
                types.get(after).expect("the index names a declaration"),
                &path,
                charge,
            )
            .map_err(error::external("storage alignment"))?;
            Ok(changed(
                &format!("{name}.{column}"),
                &path,
                Some(blocks),
                later.first,
                (earlier.spec()?, before_name),
                (later.spec()?, after_name),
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

pub(crate) struct Disagreement {
    pub before: usize,
    pub after: usize,
    pub member: Vec<String>,
}

/// The first new declaration that fails with the other declarations used by the statement.
pub(crate) fn disagreement(
    types: &[Declaration],
    paths: &[Vec<String>],
    charge: &mut Charge,
) -> Result<Option<Disagreement>> {
    for after in 1..types.len() {
        let Some(prefix) = types.get(..=after) else { break };
        let Some((later, previous)) = prefix.split_last() else { break };
        let member = match Domain::new_projected_charged(prefix, paths, charge) {
            Ok(_) => continue,
            Err(error) if error.is_incompatible() => error,
            Err(error) => return Err(error::external("declarations")(error)),
        };
        for (before, earlier) in previous.iter().enumerate().rev() {
            match Domain::compare_projected(earlier, later, paths, charge) {
                Ok(()) => {}
                Err(error) if error.is_incompatible() => {
                    return Ok(Some(Disagreement {
                        before,
                        after,
                        member: member_path(error, paths),
                    }));
                }
                Err(error) => return Err(error::external("declarations")(error)),
            }
        }
        return Ok(Some(Disagreement {
            before: after - 1,
            after,
            member: member_path(member, paths),
        }));
    }
    Ok(None)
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
