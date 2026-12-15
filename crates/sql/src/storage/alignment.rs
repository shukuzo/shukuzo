use core::ops::RangeInclusive;
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef, Fields, Schema, SchemaRef};
use datafusion::common::{DataFusionError, Result, TableReference};
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::alignment::{AlignmentError, Declaration, Domain};
use shukuzo_core::schema::declaration::Tree;
use shukuzo_store::ReadView;
use shukuzo_store::code::declared::{Definition, Held, Kind, Resolved};

use crate::arguments::Columns;
use crate::tables::Statement;
use crate::{error, storage};

#[derive(Debug)]
pub(crate) struct Aligned {
    fields: SchemaRef,
    domains: BTreeMap<String, Domain>,
    uses_errors: bool,
    compatible_from: u32,
    incompatibility: Option<Arc<DataFusionError>>,
}

impl Aligned {
    pub(crate) fn fields(&self) -> SchemaRef {
        Arc::clone(&self.fields)
    }

    pub(crate) fn domain(&self, name: &str) -> Option<&Domain> {
        self.domains.get(name)
    }

    pub(crate) const fn uses_errors(&self) -> bool {
        self.uses_errors
    }

    pub(crate) const fn compatible_from(&self) -> u32 {
        self.compatible_from
    }

    pub(crate) fn incompatibility(&self) -> Option<DataFusionError> {
        self.incompatibility.as_ref().map(|error| DataFusionError::Shared(Arc::clone(error)))
    }

    /// These columns for a read at one block, as [`crate::table::unwritten`] has them.
    pub(crate) fn at_one_block(mut self) -> Self {
        self.fields = crate::table::unwritten(&self.fields);
        self
    }

    fn new(
        fields: SchemaRef,
        domains: BTreeMap<String, Domain>,
        compatible_from: u32,
        incompatibility: Option<Arc<DataFusionError>>,
    ) -> Self {
        let uses_errors = domains.values().any(Domain::uses_errors);
        Self { fields, domains, uses_errors, compatible_from, incompatibility }
    }
}

/// Folds declarations of `name` backwards from `from_block` over the used columns, stopping at
/// the first incompatible declaration. If `check_blocks` is given and reaches before the maximal
/// compatible run, refuses with the exact disagreement.
pub(crate) fn columns(
    statement: Option<&Statement>,
    name: &TableReference,
    from_block: u32,
    check_blocks: Option<&RangeInclusive<u32>>,
    message_blocks: &RangeInclusive<u32>,
    chain: &[Arc<storage::Declaration>],
    columns: &Columns,
) -> Result<Aligned> {
    let eligible: Vec<&Arc<storage::Declaration>> =
        chain.iter().filter(|declared| declared.first <= from_block).collect();
    if eligible.is_empty() {
        return Err(DataFusionError::Plan(format!("no storage declaration for {name}")));
    }
    let mut charge = column_charge(statement)?;
    let last_index = eligible.len() - 1;
    let tail = eligible.get(last_index..).expect("eligible declarations are not empty");
    let aligned = try_align_window(tail, columns, &mut charge)?;
    let mut best = match aligned {
        Ok(window) => window,
        Err(failure) => {
            return Err(format_failure(name, message_blocks, tail, failure, &mut charge)?);
        }
    };
    let mut start = last_index;
    let mut first_failure: Option<(usize, WindowFailure)> = None;
    for index in (0..last_index).rev() {
        let slice = eligible.get(index..).expect("index is within eligible declarations");
        let candidate = try_align_window(slice, columns, &mut charge)?;
        match candidate {
            Ok(window) => {
                best = window;
                start = index;
            }
            Err(failure) => {
                first_failure = Some((index, failure));
                break;
            }
        }
    }
    for (col_name, domain) in &best.domains {
        if columns.uses(col_name) {
            let paths = columns.paths(col_name);
            check_members(name, col_name, &paths, domain.field())?;
        }
    }
    let compatible_from = if start == 0 {
        0
    } else {
        eligible.get(start).expect("start indexes an eligible declaration").first
    };
    let need_error = match check_blocks {
        Some(requested) => !requested.is_empty() && *requested.start() < compatible_from,
        None => true,
    };
    let incompatibility = match first_failure {
        Some((bad_index, failure)) if need_error => {
            let slice = eligible.get(bad_index..).expect("bad_index indexes eligible declarations");
            Some(format_failure(name, message_blocks, slice, failure, &mut charge)?)
        }
        _ => None,
    };
    if check_blocks.is_some()
        && let Some(error) = incompatibility
    {
        return Err(error);
    }
    if let Some(statement) = statement {
        for domain in best.domains.values() {
            statement.retain_field(domain.field_with_owner().1);
        }
    }
    Ok(Aligned::new(best.fields, best.domains, compatible_from, incompatibility.map(Arc::new)))
}

struct Window {
    fields: SchemaRef,
    domains: BTreeMap<String, Domain>,
}

enum WindowFailure {
    KeyArity(String),
    Hasher { column: String, position: usize },
    Types { column: String, types: Vec<Declaration>, used: Vec<Vec<String>> },
}

fn try_align_window(
    window: &[&Arc<storage::Declaration>],
    columns: &Columns,
    charge: &mut Charge,
) -> Result<core::result::Result<Window, WindowFailure>> {
    let latest = window.last().expect("a window has at least one declaration");
    let latest_hashers = latest.hashers();
    let latest_keys = latest_hashers.len();
    let max_keys = window.iter().map(|declared| declared.hasher_count()).max().unwrap_or(0);
    if window.iter().any(|declared| declared.hasher_count() != latest_keys)
        && let Some(column) =
            (0..max_keys).map(|index| format!("key_{index}")).find(|column| columns.uses(column))
    {
        return Ok(Err(WindowFailure::KeyArity(column)));
    }

    let mut output: Vec<FieldRef> = Vec::with_capacity(latest_keys + 3);
    let mut domains = BTreeMap::new();

    for (position, &hasher) in latest_hashers.iter().enumerate() {
        let key = align_key_column(window, latest, position, hasher, columns, charge)?;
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
    output.push(Arc::new(Field::new("hashed", DataType::Boolean, true)));

    let value = align_value_column(window, latest, columns, charge)?;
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
    columns: &Columns,
    charge: &mut Charge,
) -> Result<core::result::Result<KeyColumn, WindowFailure>> {
    let col_name = format!("key_{position}");
    let used = columns.uses(&col_name);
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
    let paths = if used { columns.paths(&col_name) } else { Vec::new() };
    let mut types = Vec::with_capacity(participants.len());
    for declared in participants {
        let Some(key_tree) = declared.storage().keys.get(position) else {
            return Ok(Err(WindowFailure::KeyArity(col_name)));
        };
        let binding = declared.binding(key_tree)?;
        types.push(
            Declaration::bound(&col_name, binding, charge)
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
    columns: &Columns,
    charge: &mut Charge,
) -> Result<core::result::Result<(FieldRef, Domain), WindowFailure>> {
    let value_used = columns.uses("value");
    let value_paths = if value_used { columns.paths("value") } else { Vec::new() };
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
    failure: WindowFailure,
    charge: &mut Charge,
) -> Result<DataFusionError> {
    match failure {
        WindowFailure::KeyArity(column) => {
            refuse(name, &column, blocks, window, |declared| format!("{:?}", declared.hashers()))
        }
        WindowFailure::Hasher { column, position } => {
            refuse(name, &column, blocks, window, |declared| {
                format!("{:?}", declared.hashers().get(position))
            })
        }
        WindowFailure::Types { column, types, used } => {
            let Some(Disagreement { before, after, member: path }) =
                disagreement(&types, &used, charge)?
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

/// Refuses a path the statement reads below `column` that names a member no declaration has.
fn check_members(
    name: &TableReference,
    column: &str,
    used: &[Vec<String>],
    field: &Field,
) -> Result<()> {
    for path in used {
        let mut declared = field.data_type();
        let mut member = String::from(column);
        for part in path {
            let DataType::Struct(fields) = declared else { break };
            member.push('.');
            member.push_str(part);
            let Some((_, found)) = fields.find(part) else {
                return Err(DataFusionError::Plan(format!(
                    "{name} declares no member {member} in any runtime"
                )));
            };
            declared = found.data_type();
        }
    }
    Ok(())
}

fn column_charge(statement: Option<&Statement>) -> Result<Charge> {
    let Some(statement) = statement else { return Ok(Charge::default()) };
    let allocation =
        datafusion::execution::memory_pool::MemoryConsumer::new("aligned storage fields")
            .register(&statement.pool);
    crate::table::charge(Arc::new(allocation))
}

pub(crate) struct BodyDeclaration {
    pub first: u32,
    pub spec: u32,
    pub resolved: Arc<Resolved>,
}

impl BodyDeclaration {
    pub(crate) fn envelope(
        &self,
    ) -> &shukuzo_core::schema::declaration::Wire<shukuzo_core::extrinsic::Envelope> {
        let Definition::Extension(envelope) = self.resolved.definition.as_ref() else {
            unreachable!("body declaration holds an extension envelope")
        };
        envelope
    }
}

/// The catalogue `extrinsics` fields at `head`, built lazily from `declarations/1` with fallback
/// to fixed `Binary` only when `head` has no readable `Kind::Extension` declaration.
pub(crate) fn body_fields(view: &ReadView, head: u32, charge: &mut Charge) -> Result<SchemaRef> {
    let fallback =
        || shukuzo_store::schema::extrinsics(&Field::new("value", DataType::Binary, true));
    let (state, _) = shukuzo_store::code::state(head.max(1));
    let mut rows = view
        .declarations(Kind::Extension, "", "", state, charge)
        .map_err(error::external("tables"))?;
    let Some((_, Held::Typed { declared: Some((resolved, code)), retained: _ })) = rows.pop()
    else {
        return Ok(fallback());
    };
    let spec = view.store().runtime_version(&code).map_err(error::external("tables"))?.spec_version;
    let declaration = BodyDeclaration { first: head, spec, resolved: Arc::new(resolved) };
    let aligned = bodies(None, &(head..=head), &[declaration], &Columns::default())?;
    Ok(aligned.fields())
}

pub(crate) fn bodies(
    statement: Option<&Statement>,
    blocks: &RangeInclusive<u32>,
    declarations: &[BodyDeclaration],
    columns: &Columns,
) -> Result<Aligned> {
    if declarations.is_empty() {
        return Err(DataFusionError::Plan(String::from(
            "no extrinsic declaration for these blocks",
        )));
    }
    let mut charge = match statement {
        Some(statement) => {
            let memory =
                datafusion::execution::memory_pool::MemoryConsumer::new("aligned extrinsic fields")
                    .register(&statement.pool);
            crate::table::charge(Arc::new(memory))?
        }
        None => Charge::default(),
    };
    let mut output: Vec<FieldRef> = Vec::with_capacity(6);
    let mut domains = BTreeMap::new();

    output.push(Arc::new(Field::new("preamble", DataType::UInt8, true)));

    for (index, name) in [(0, "address"), (1, "signature")] {
        if !columns.uses(name) {
            output.push(Arc::new(Field::new(name, DataType::Null, true)));
            continue;
        }
        let mut types = BodyTypes::default();
        for declaration in declarations {
            types.push(
                declaration,
                name,
                &declaration.envelope().root.components[index],
                &mut charge,
            )?;
        }
        let paths = columns.paths(name);
        let domain = types.align(name, blocks, &paths, &mut charge)?;
        let (aligned, owner) = domain.field_with_owner();
        if let Some(statement) = statement {
            statement.retain_field(owner);
        }
        output.push(Arc::new(aligned.as_ref().clone().with_nullable(true)));
        let _ = domains.insert(String::from(name), domain);
    }

    if !columns.uses("call") {
        output.push(Arc::new(Field::new("call", DataType::Null, true)));
    } else {
        let mut call_charge = charge.split(0);
        call_charge.grow(3 * size_of::<FieldRef>() + 48).map_err(error::external("extrinsics"))?;
        if let Some(statement) = statement {
            statement.retain_field(Arc::new(call_charge));
        }
        let call_members = vec![
            Arc::new(Field::new("pallet", DataType::Utf8View, true)),
            Arc::new(Field::new("name", DataType::Utf8View, true)),
            Arc::new(Field::new("encoded", DataType::BinaryView, true)),
        ];
        output.push(Arc::new(Field::new(
            "call",
            DataType::Struct(Fields::from(call_members)),
            true,
        )));
    }

    if !columns.uses("extensions") {
        output.push(Arc::new(Field::new("extensions", DataType::Null, true)));
    } else {
        let paths = columns.paths("extensions");
        let (ext_field, ext_domains) =
            align_extensions(statement, blocks, declarations, &paths, &mut charge)?;
        output.push(ext_field);
        domains.extend(ext_domains);
    }

    let value_field = Field::new("value", DataType::Struct(Fields::from(output)), true);
    Ok(Aligned::new(shukuzo_store::schema::extrinsics(&value_field), domains, 0, None))
}

fn align_extensions(
    statement: Option<&Statement>,
    blocks: &RangeInclusive<u32>,
    declarations: &[BodyDeclaration],
    paths: &[Vec<String>],
    charge: &mut Charge,
) -> Result<(FieldRef, Vec<(String, Domain)>)> {
    let mut by_version: BTreeMap<u8, Vec<(&BodyDeclaration, Tree)>> = BTreeMap::new();
    for declaration in declarations {
        for (version, declared) in &declaration.envelope().root.versions {
            let record = Tree::Record(
                declared.iter().map(|(name, ty)| (Some(name.clone()), ty.clone())).collect(),
            );
            by_version.entry(*version).or_default().push((declaration, record));
        }
    }
    if by_version.is_empty() {
        return Ok((Arc::new(Field::new("extensions", DataType::Null, true)), Vec::new()));
    }
    let mut fields: Vec<FieldRef> = Vec::with_capacity(by_version.len() + 1);
    let mut domains: Vec<(String, Domain)> = Vec::with_capacity(by_version.len());
    fields.push(Arc::new(Field::new("tag", DataType::Utf8View, true)));
    for (version, entries) in by_version {
        let label = version.to_string();
        let selected: Vec<Vec<String>> =
            paths.iter().filter_map(|path| extension_path(path, &label)).map(Vec::from).collect();
        let align_this = paths.is_empty() || !selected.is_empty();
        if !align_this {
            let (declaration, last_tree) =
                entries.last().expect("version has at least one declaration");
            let binding = declaration
                .resolved
                .bind(last_tree, &declaration.envelope().definitions)
                .map_err(error::external("extrinsics declaration"))?;
            let decl = Declaration::bound(&label, binding, charge)
                .map_err(error::external("extrinsics declaration"))?;
            let domain =
                Domain::new_charged(&[decl], charge).map_err(error::external("extrinsics"))?;
            fields.push(Arc::new(domain.field().as_ref().clone().with_nullable(true)));
            domains.push((format!("extensions.{label}"), domain));
            continue;
        }
        let mut types = BodyTypes::default();
        for (declaration, tree) in &entries {
            types.push(declaration, &label, tree, charge)?;
        }
        let domain = types.align(&format!("extensions.{label}"), blocks, &selected, charge)?;
        let (aligned, owner) = domain.field_with_owner();
        if let Some(statement) = statement {
            statement.retain_field(owner);
        }
        fields.push(Arc::new(aligned.as_ref().clone().with_nullable(true)));
        domains.push((format!("extensions.{label}"), domain));
    }
    Ok((Arc::new(Field::new("extensions", DataType::Struct(Fields::from(fields)), true)), domains))
}

fn extension_path<'path>(path: &'path [String], version: &str) -> Option<&'path [String]> {
    match path {
        [] => Some(&[]),
        [arm, rest @ ..] if arm == version => Some(rest),
        _ => None,
    }
}

#[derive(Default)]
struct BodyTypes {
    types: Vec<Declaration>,
    locations: Vec<(u32, u32)>,
}

impl BodyTypes {
    fn push(
        &mut self,
        run: &BodyDeclaration,
        name: &str,
        tree: &Tree,
        charge: &mut Charge,
    ) -> Result<()> {
        let binding = run
            .resolved
            .bind(tree, &run.envelope().definitions)
            .map_err(error::external("extrinsics declaration"))?;
        let domain = Declaration::bound(name, binding, charge)
            .map_err(error::external("extrinsics declaration"))?;
        self.types.push(domain);
        self.locations.push((run.first, run.spec));
        Ok(())
    }

    fn align(
        &self,
        name: &str,
        blocks: &RangeInclusive<u32>,
        paths: &[Vec<String>],
        charge: &mut Charge,
    ) -> Result<Domain> {
        match Domain::new_projected_charged(&self.types, paths, charge) {
            Ok(domain) => Ok(domain),
            Err(error) if error.is_incompatible() => {
                Err(self.refusal(name, blocks, paths, charge)?)
            }
            Err(error) => Err(error::external("extrinsics alignment")(error)),
        }
    }

    fn refusal(
        &self,
        name: &str,
        blocks: &RangeInclusive<u32>,
        paths: &[Vec<String>],
        charge: &mut Charge,
    ) -> Result<DataFusionError> {
        let Some(Disagreement { before, after, member }) =
            disagreement(&self.types, paths, charge)?
        else {
            return Ok(DataFusionError::Plan(format!(
                "the declarations of extrinsics.{name} do not align"
            )));
        };
        let (_, old) = self.locations.get(before).expect("the earlier declaration has a location");
        let (at, new) = self.locations.get(after).expect("the later declaration has a location");
        let (earlier, later) = Declaration::describe_pair(
            self.types.get(before).expect("the index names a declaration"),
            self.types.get(after).expect("the index names a declaration"),
            &member,
            charge,
        )
        .map_err(error::external("extrinsic alignment"))?;
        Ok(changed(
            &format!("extrinsics.{name}"),
            &member,
            Some(blocks),
            *at,
            (*old, earlier),
            (*new, later),
        ))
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

fn member_path(error: AlignmentError, paths: &[Vec<String>]) -> Vec<String> {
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
