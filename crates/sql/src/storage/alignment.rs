use crate::arguments::Columns;
use crate::error::external;
use crate::tables::Statement;
use arrow::array::{
    Array as _, ArrayRef, AsArray as _, RecordBatch, RecordBatchOptions, StructArray,
};
use arrow::datatypes::{DataType, FieldRef, Fields, Schema, SchemaRef};
use core::ops::RangeInclusive;
use datafusion::common::{DataFusionError, Result, TableReference};
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::alignment::{AlignmentError, Declaration, Domain};
use shukuzo_store::{StoreError, schema::Storage};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

type ExtensionDomains = BTreeMap<String, BTreeMap<String, Domain>>;

#[derive(Debug)]
pub(crate) struct Aligned {
    fields: SchemaRef,
    domains: BTreeMap<String, Domain>,
    body: bool,
    extensions: ExtensionDomains,
}

impl Aligned {
    pub(crate) fn fields(&self) -> SchemaRef {
        Arc::clone(&self.fields)
    }

    /// These columns for a read at one block, as [`crate::table::unwritten`] has them.
    pub(crate) fn at_one_block(mut self) -> Self {
        self.fields = crate::table::unwritten(&self.fields);
        self
    }

    pub(crate) fn project(
        &self,
        batch: RecordBatch,
        output: &SchemaRef,
        charge: &mut Charge,
    ) -> Result<RecordBatch> {
        let (original, mut arrays, count) = batch.into_parts();
        // reason: scan projection selects native columns in the result's order.
        for ((native, array), field) in
            original.fields().iter().zip(&mut arrays).zip(output.fields())
        {
            if native.name() != field.name() {
                return Err(DataFusionError::Internal(format!(
                    "decoded column {} occurs in place of {}",
                    native.name(),
                    field.name()
                )));
            }
            if self.body && native.name() == "value" {
                *array = body_value(array, field, &self.domains, &self.extensions, charge)?;
            } else if let Some(domain) = self.domains.get(native.name()) {
                *array = domain.project_as(array, field).map_err(external("storage value"))?;
            }
            if array.data_type() != field.data_type() {
                let views = shukuzo_store::schema::view_bytes(array.as_ref())
                    .map_err(external("storage value"))?;
                charge.grow(views).map_err(StoreError::from).map_err(external("storage value"))?;
                *array = arrow::compute::cast(array, field.data_type())?;
            }
        }
        let setup = RecordBatchOptions::new().with_row_count(Some(count));
        Ok(RecordBatch::try_new_with_options(Arc::clone(output), arrays, &setup)?)
    }
}

/// The shape of the chain's last declaration, each used column typed by every declaration of
/// `chain` with the key parts of the range, or by the range's own, for its `keys` and for its
/// `values`, where those disagree.
pub(crate) fn columns(
    statement: Option<&Statement>,
    name: &TableReference,
    blocks: &RangeInclusive<u32>,
    chain: &[(u32, u32, Arc<Storage>)],
    keys: &[(u32, u32, Arc<Storage>)],
    values: &[(u32, u32, Arc<Storage>)],
    columns: &Columns,
) -> Result<Aligned> {
    let parts = keys.last().or_else(|| chain.last()).map(|(_, _, storage)| storage.hashers().len());
    let chain: Vec<_> = chain
        .iter()
        .filter(|(_, _, storage)| Some(storage.hashers().len()) == parts)
        .cloned()
        .collect();
    let Some((_, _, latest)) = chain.last() else {
        return Err(DataFusionError::Plan(format!("no storage declaration for {name}")));
    };
    check_key_arity(name, blocks, keys, latest, columns)?;
    let mut charge = column_charge(statement)?;
    let whole = Participants::new(&chain, &chain);
    let range = if keys.is_empty() { None } else { Some(Participants::new(keys, values)) };
    let rows = range.as_ref().unwrap_or(&whole);
    let schema = latest.fields();
    let mut output = Vec::with_capacity(schema.fields().len());
    let mut domains = BTreeMap::new();
    for (position, last) in schema.fields().iter().enumerate() {
        let path = last.name();
        if !columns.uses(path) {
            output.push(Arc::clone(last));
            continue;
        }
        let used = columns.paths(path);
        let column = Column { name, blocks, latest, path, position, used: &used };
        let unioned = whole.domain(&column, &mut charge)?;
        let (aligned, participants) = match (unioned, &range) {
            (Err(_), Some(own)) => (own.domain(&column, &mut charge)?, own),
            (aligned, _) => (aligned, &whole),
        };
        let domain = match aligned {
            Ok(domain) => domain,
            Err(unaligned) => return Err(participants.refusal(&column, unaligned, &mut charge)?),
        };
        let Some(domain) = domain else {
            output.push(Arc::clone(last));
            continue;
        };
        check_members(&column, domain.field())?;
        if let Some(statement) = statement {
            let (_, owner) = domain.field_with_owner();
            statement.retain_field(owner);
        }
        let mut field = last.as_ref().clone().with_data_type(domain.field().data_type().clone());
        field.metadata_mut().retain(|key, value| participants.shared(path, key, value));
        // reason: the modifier and the default are those of the rows' own declarations, where
        // every other annotation describes the type.
        for annotation in ["modifier", "default"] {
            let _ = match rows.annotation(path, annotation) {
                Some(stated) => field.metadata_mut().insert(String::from(annotation), stated),
                None => field.metadata_mut().remove(annotation),
            };
        }
        output.push(Arc::new(field));
        let _ = domains.insert(path.clone(), domain);
    }
    Ok(Aligned {
        fields: Arc::new(Schema::new(output)),
        domains,
        body: false,
        extensions: BTreeMap::new(),
    })
}

/// One column of a relation and the member paths the statement reads below it.
struct Column<'statement> {
    name: &'statement TableReference,
    blocks: &'statement RangeInclusive<u32>,
    latest: &'statement Storage,
    path: &'statement str,
    position: usize,
    used: &'statement [Vec<String>],
}

/// Why declarations give a column no one domain.
enum Unaligned {
    /// The column has no root in them, with the refusal that says so.
    Root(DataFusionError),
    /// Their types of the column disagree.
    Types(Vec<Declaration>),
}

/// The declarations a column is typed by: `keys` type its key parts and `values` its value.
struct Participants<'declarations> {
    keys: &'declarations [(u32, u32, Arc<Storage>)],
    values: &'declarations [(u32, u32, Arc<Storage>)],
    key_metadata: FieldMetadata,
    value_metadata: Option<FieldMetadata>,
}

impl<'declarations> Participants<'declarations> {
    fn new(
        keys: &'declarations [(u32, u32, Arc<Storage>)],
        values: &'declarations [(u32, u32, Arc<Storage>)],
    ) -> Self {
        let value_metadata =
            if core::ptr::eq(keys, values) { None } else { Some(FieldMetadata::new(values)) };
        Self { keys, values, key_metadata: FieldMetadata::new(keys), value_metadata }
    }

    /// The domain of `column` over these declarations, none for a column that stays native; the
    /// inner error is why they give it none.
    fn domain(
        &self,
        column: &Column<'_>,
        charge: &mut Charge,
    ) -> Result<core::result::Result<Option<Domain>, Unaligned>> {
        let Column { name, blocks, latest, path, position, used } = *column;
        let root = match column_root(name, blocks, self.keys, latest, path, position) {
            Ok(Some(root)) => root,
            Ok(None) => return Ok(Ok(None)),
            Err(refusal) => return Ok(Err(Unaligned::Root(refusal))),
        };
        let types = self
            .typing(path)
            .iter()
            .map(|(_, _, storage)| {
                Declaration::new_charged(
                    storage.types(),
                    if path == "value" { storage.hashers().len() } else { root },
                    charge,
                )
            })
            .collect::<core::result::Result<Vec<_>, _>>()
            .map_err(external("storage declaration"))?;
        match Domain::new_projected_charged(&types, used, charge) {
            Ok(domain) => Ok(Ok(Some(domain))),
            Err(error) if error.is_incompatible() => Ok(Err(Unaligned::Types(types))),
            Err(error) => Err(external("storage alignment")(error)),
        }
    }

    /// The refusal of `column`, which these declarations leave `unaligned`.
    fn refusal(
        &self,
        column: &Column<'_>,
        unaligned: Unaligned,
        charge: &mut Charge,
    ) -> Result<DataFusionError> {
        let Column { name, blocks, latest: _, path, position: _, used } = *column;
        match unaligned {
            Unaligned::Root(refusal) => Ok(refusal),
            Unaligned::Types(types) => {
                storage_disagreement(name, path, used, &types, blocks, self.typing(path), charge)
            }
        }
    }

    /// The declarations that type the column `path`.
    fn typing(&self, path: &str) -> &'declarations [(u32, u32, Arc<Storage>)] {
        if path == "value" { self.values } else { self.keys }
    }

    fn shared(&self, path: &str, key: &str, value: &str) -> bool {
        self.metadata(path).shared(path, key, value)
    }

    /// What every declaration states under `key` of the column `path`, none where they differ.
    fn annotation(&self, path: &str, key: &str) -> Option<String> {
        let metadata = self.metadata(path);
        let stated = metadata.schemas.first()?.field_with_name(path).ok()?.metadata().get(key)?;
        if metadata.shared(path, key, stated) { Some(stated.clone()) } else { None }
    }

    fn metadata(&self, path: &str) -> &FieldMetadata {
        match &self.value_metadata {
            Some(metadata) if path == "value" => metadata,
            Some(_) | None => &self.key_metadata,
        }
    }
}

/// Refuses a path the statement reads below `column` that names a member no declaration has.
fn check_members(column: &Column<'_>, field: &arrow::datatypes::Field) -> Result<()> {
    for path in column.used {
        let mut declared = field.data_type();
        let mut member = String::from(column.path);
        for part in path {
            let DataType::Struct(fields) = declared else { break };
            member.push('.');
            member.push_str(part);
            let Some((_, found)) = fields.find(part) else {
                return Err(DataFusionError::Plan(format!(
                    "{} declares no member {member} in any runtime",
                    column.name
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

struct FieldMetadata {
    shared_registry: bool,
    schemas: Vec<SchemaRef>,
}

impl FieldMetadata {
    fn new(declarations: &[(u32, u32, Arc<Storage>)]) -> Self {
        let shared_registry = match declarations.first() {
            Some((_, _, first)) => {
                let identity = first.types().identity();
                declarations.iter().all(|(_, _, storage)| storage.types().identity() == identity)
            }
            None => true,
        };
        Self {
            shared_registry,
            schemas: declarations.iter().map(|(_, _, storage)| storage.fields()).collect(),
        }
    }

    fn shared(&self, path: &str, key: &str, value: &str) -> bool {
        if key == "scale_type" && !self.shared_registry {
            return false;
        }
        self.schemas.iter().all(|native| {
            native.field_with_name(path).is_ok_and(|declared| {
                declared.metadata().get(key).is_some_and(|found| found == value)
            })
        })
    }
}

fn check_key_arity(
    name: &TableReference,
    blocks: &RangeInclusive<u32>,
    declarations: &[(u32, u32, Arc<Storage>)],
    latest: &Storage,
    columns: &Columns,
) -> Result<()> {
    let keys = latest.hashers().len();
    let Some(longest) = declarations.iter().map(|(_, _, storage)| storage.hashers().len()).max()
    else {
        return Ok(());
    };
    if declarations.iter().all(|(_, _, storage)| storage.hashers().len() == keys) {
        return Ok(());
    }
    if let Some(column) =
        (0..longest).map(|index| format!("key_{index}")).find(|column| columns.uses(column))
    {
        return Err(refuse(name, &column, blocks, declarations, |storage| {
            format!("{:?}", storage.hashers())
        }));
    }
    Ok(())
}

fn column_root(
    name: &TableReference,
    blocks: &RangeInclusive<u32>,
    declarations: &[(u32, u32, Arc<Storage>)],
    latest: &Storage,
    column: &str,
    position: usize,
) -> Result<Option<usize>> {
    let keys = latest.hashers().len();
    match column {
        "block" | "hashed" => return Ok(None),
        "value" => return Ok(Some(keys)),
        _ => {}
    }
    let hasher = latest.hashers().get(position);
    let opaque = declarations.iter().any(|(_, _, storage)| digest_at(storage, position));
    if opaque
        && declarations.iter().any(|(_, _, storage)| storage.hashers().get(position) != hasher)
    {
        return Err(refuse(name, column, blocks, declarations, |storage| {
            format!("{:?}", storage.hashers().get(position))
        }));
    }
    Ok(if opaque { None } else { Some(position) })
}

fn digest_at(storage: &Storage, position: usize) -> bool {
    storage.hashers().get(position).is_some_and(|hasher| !hasher.ends_with_key())
}

pub(crate) struct BodyDeclaration {
    pub first: u32,
    pub spec: u32,
    pub table: Arc<shukuzo_core::extrinsic::table::Table>,
}

pub(crate) fn bodies(
    statement: &Statement,
    blocks: &RangeInclusive<u32>,
    declarations: &[BodyDeclaration],
    columns: &Columns,
) -> Result<Aligned> {
    let Some(last) = declarations.last() else {
        return Err(DataFusionError::Plan(String::from(
            "no extrinsic declaration for these blocks",
        )));
    };
    let DataType::Struct(components) = last.table.field().data_type() else {
        unreachable!("extrinsics have an envelope struct")
    };
    let memory =
        datafusion::execution::memory_pool::MemoryConsumer::new("aligned extrinsic fields")
            .register(&statement.pool);
    let mut charge = crate::table::charge(Arc::new(memory))?;
    let mut output = Vec::new();
    let mut domains = BTreeMap::new();
    let mut extensions = BTreeMap::new();
    for component in components {
        if !columns.uses(component.name()) {
            // reason: a component the statement cannot read has no type its runtimes share.
            output.push(arrow::datatypes::Field::new(component.name(), DataType::Null, true));
            continue;
        }
        let mut field = component.as_ref().clone();
        if component.name() == "extensions" {
            let paths = columns.paths("extensions");
            let aligned = extension_domains(statement, blocks, declarations, &paths, &mut charge)?;
            field = field.with_data_type(extension_shape(declarations, &aligned));
            extensions = aligned;
        } else if let Some(root) = last
            .table
            .types()
            .columns()
            .iter()
            .position(|(_, candidate)| candidate.name() == component.name())
        {
            let mut types = BodyTypes::default();
            for declaration in declarations {
                types.push(declaration, root, &mut charge)?;
            }
            let paths = columns.paths(component.name());
            let domain = types.align(component.name(), blocks, &paths, &mut charge)?;
            let (aligned, owner) = domain.field_with_owner();
            statement.retain_field(owner);
            field = field.with_data_type(aligned.data_type().clone());
            let _ = domains.insert(component.name().clone(), domain);
        }
        output.push(field);
    }
    let field =
        last.table.field().as_ref().clone().with_data_type(DataType::Struct(Fields::from(output)));
    Ok(Aligned {
        fields: shukuzo_store::schema::extrinsics(&field),
        domains,
        body: true,
        extensions,
    })
}

fn extension_domains(
    statement: &Statement,
    blocks: &RangeInclusive<u32>,
    declarations: &[BodyDeclaration],
    paths: &[Vec<String>],
    charge: &mut Charge,
) -> Result<ExtensionDomains> {
    let mut members = BTreeMap::<(&str, &str), BodyTypes>::new();
    for declaration in declarations {
        for (position, (_, field)) in declaration.table.types().columns().iter().enumerate() {
            let Some((version, name)) = field.name().split_once("::") else { continue };
            if paths.is_empty()
                || paths.iter().any(|path| extension_path(path, version, name).is_some())
            {
                members.entry((version, name)).or_insert(BodyTypes::default()).push(
                    declaration,
                    position,
                    charge,
                )?;
            }
        }
    }
    let mut output = BTreeMap::<String, BTreeMap<String, Domain>>::new();
    for ((version, name), selected_types) in members {
        let selected: Vec<_> = paths
            .iter()
            .filter_map(|path| extension_path(path, version, name))
            .map(Vec::from)
            .collect();
        let field = format!("extensions.variants.{version}.{name}");
        let domain = selected_types.align(&field, blocks, &selected, charge)?;
        statement.retain_field(domain.field_with_owner().1);
        let _ = output
            .entry(String::from(version))
            .or_insert(BTreeMap::new())
            .insert(String::from(name), domain);
    }
    Ok(output)
}

fn extension_path<'path>(
    path: &'path [String],
    version: &str,
    name: &str,
) -> Option<&'path [String]> {
    match path {
        [] => Some(&[]),
        [root] if root == "variants" => Some(&[]),
        [root, arm] if root == "variants" && arm == version => Some(&[]),
        [root, arm, member, rest @ ..]
            if root == "variants" && arm == version && member == name =>
        {
            Some(rest)
        }
        _ => None,
    }
}

fn extension_shape(declarations: &[BodyDeclaration], domains: &ExtensionDomains) -> DataType {
    let mut versions: BTreeMap<&str, Vec<FieldRef>> = BTreeMap::new();
    let mut seen = BTreeSet::new();
    for declaration in declarations.last().into_iter().chain(declarations) {
        for (_, field) in declaration.table.types().columns() {
            let Some((version, name)) = field.name().split_once("::") else { continue };
            if seen.insert((version, name)) {
                let datatype = match domains.get(version).and_then(|fields| fields.get(name)) {
                    Some(domain) => domain.field().data_type().clone(),
                    None => field.data_type().clone(),
                };
                let field = field.as_ref().clone().with_name(name).with_nullable(true);
                versions
                    .entry(version)
                    .or_insert(Vec::new())
                    .push(Arc::new(field.with_data_type(datatype)));
            }
        }
    }
    if versions.is_empty() {
        let latest =
            declarations.last().and_then(|declaration| body_component(declaration, "extensions"));
        return match latest {
            Some(field) => field.data_type().clone(),
            None => DataType::Null,
        };
    }
    let variants: Fields = versions.into_iter().map(extension_version).collect();
    DataType::Struct(Fields::from(vec![
        arrow::datatypes::Field::new("tag", DataType::Utf8, true),
        arrow::datatypes::Field::new("variants", DataType::Struct(variants), true),
    ]))
}

fn extension_version(version: (&str, Vec<FieldRef>)) -> arrow::datatypes::Field {
    let (version, fields) = version;
    let mut field =
        arrow::datatypes::Field::new(version, DataType::Struct(Fields::from(fields)), true);
    let _ = field.metadata_mut().insert(String::from("scale_variant_index"), String::from(version));
    field
}

fn extension_values(
    native: &ArrayRef,
    target: &FieldRef,
    domains: &ExtensionDomains,
    charge: &mut Charge,
) -> Result<ArrayRef> {
    if native.data_type() == target.data_type() {
        return Ok(Arc::clone(native));
    }
    let (Some(input), DataType::Struct(fields)) = (native.as_struct_opt(), target.data_type())
    else {
        return nulls(target, native.len(), charge);
    };
    aligned_struct(input, fields, charge, |field, charge| {
        let Some(value) = input.column_by_name(field.name()) else {
            return nulls(field, input.len(), charge);
        };
        if field.name() == "tag" {
            // The native u8 version needs at most three decimal digits in the view.
            const TAG_ROW_BYTES: usize = size_of::<u128>() + 3 + 1;
            charge
                .grow(512 + 3 * TAG_ROW_BYTES * input.len())
                .map_err(StoreError::from)
                .map_err(external("extrinsics alignment"))?;
            Ok(arrow::compute::cast(value, field.data_type())?)
        } else {
            extension_arms(value.as_struct(), field, domains, charge)
        }
    })
}

fn extension_arms(
    source: &StructArray,
    variants: &FieldRef,
    domains: &ExtensionDomains,
    charge: &mut Charge,
) -> Result<ArrayRef> {
    let DataType::Struct(arms) = variants.data_type() else {
        unreachable!("an extension envelope has named version arms");
    };
    aligned_struct(source, arms, charge, |arm, charge| {
        let Some(native) = source.column_by_name(arm.name()) else {
            return nulls(arm, source.len(), charge);
        };
        extension_arm(native, arm, domains.get(arm.name()), charge)
    })
}

fn extension_arm(
    native: &ArrayRef,
    arm: &FieldRef,
    domains: Option<&BTreeMap<String, Domain>>,
    charge: &mut Charge,
) -> Result<ArrayRef> {
    let DataType::Struct(fields) = arm.data_type() else { return Ok(Arc::clone(native)) };
    aligned_struct(native.as_ref(), fields, charge, |field, charge| {
        let column = native.as_struct_opt().and_then(|source| source.column_by_name(field.name()));
        match (column, domains.and_then(|members| members.get(field.name()))) {
            (Some(column), Some(domain)) => domain
                .project_as_charged(column, field, charge)
                .map_err(external("extrinsic extension")),
            (Some(column), None) if column.data_type() == field.data_type() => {
                Ok(Arc::clone(column))
            }
            _ => nulls(field, native.len(), charge),
        }
    })
}

fn body_value(
    array: &ArrayRef,
    field: &FieldRef,
    domains: &BTreeMap<String, Domain>,
    extensions: &ExtensionDomains,
    charge: &mut Charge,
) -> Result<ArrayRef> {
    if array.data_type() == field.data_type() {
        return Ok(Arc::clone(array));
    }
    let DataType::Struct(target) = field.data_type() else {
        unreachable!("an extrinsic is a struct")
    };
    let source = array.as_struct();
    aligned_struct(source, target, charge, |member, charge| {
        if member.data_type() == &DataType::Null {
            return nulls(member, source.len(), charge);
        }
        match (source.column_by_name(member.name()), domains.get(member.name())) {
            (Some(value), _) if member.name() == "extensions" => {
                extension_values(value, member, extensions, charge)
            }
            (Some(value), Some(domain)) => domain
                .project_as_charged(value, member, charge)
                .map_err(external("extrinsics value")),
            (Some(value), None) => {
                if value.data_type() == member.data_type() {
                    Ok(Arc::clone(value))
                } else {
                    let views = shukuzo_store::schema::view_bytes(value.as_ref())
                        .map_err(external("extrinsics value"))?;
                    charge
                        .grow(views + value.get_array_memory_size())
                        .map_err(StoreError::from)
                        .map_err(external("extrinsics value"))?;
                    Ok(arrow::compute::cast(value, member.data_type())?)
                }
            }
            (None, _) => nulls(member, source.len(), charge),
        }
    })
}

fn aligned_struct(
    source: &dyn arrow::array::Array,
    fields: &Fields,
    charge: &mut Charge,
    mut member: impl FnMut(&FieldRef, &mut Charge) -> Result<ArrayRef>,
) -> Result<ArrayRef> {
    charge
        .grow(
            size_of::<StructArray>()
                + 2 * size_of::<usize>()
                + fields.len() * size_of::<ArrayRef>(),
        )
        .map_err(StoreError::from)
        .map_err(external("extrinsics alignment"))?;
    let mut columns = Vec::with_capacity(fields.len());
    for field in fields {
        columns.push(member(field, charge)?);
    }
    Ok(Arc::new(StructArray::try_new_with_length(
        fields.clone(),
        columns,
        source.logical_nulls(),
        source.len(),
    )?))
}

fn nulls(field: &FieldRef, rows: usize, charge: &mut Charge) -> Result<ArrayRef> {
    shukuzo_core::decode::null_column(field.data_type(), rows, charge)
        .map_err(StoreError::from)
        .map_err(external("extrinsics alignment"))
}

#[derive(Default)]
struct BodyTypes {
    types: Vec<Declaration>,
    locations: Vec<(u32, u32)>,
}

impl BodyTypes {
    fn push(&mut self, run: &BodyDeclaration, root: usize, charge: &mut Charge) -> Result<()> {
        let domain = Declaration::new_charged(run.table.types(), root, charge)
            .map_err(external("extrinsics declaration"))?;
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
            Err(error) => Err(external("extrinsics alignment")(error)),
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
        let earlier = describe(&self.types, before, &member, charge)?;
        let later = describe(&self.types, after, &member, charge)?;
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

fn body_component<'owner>(
    declaration: &'owner BodyDeclaration,
    name: &str,
) -> Option<&'owner FieldRef> {
    let DataType::Struct(fields) = declaration.table.field().data_type() else {
        unreachable!("an extrinsic is a struct")
    };
    fields.find(name).map(|(_, field)| field)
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
            Err(error) => return Err(external("declarations")(error)),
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
                Err(error) => return Err(external("declarations")(error)),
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

fn storage_disagreement(
    name: &TableReference,
    root: &str,
    paths: &[Vec<String>],
    types: &[Declaration],
    blocks: &RangeInclusive<u32>,
    declarations: &[(u32, u32, Arc<Storage>)],
    charge: &mut Charge,
) -> Result<DataFusionError> {
    let Some(Disagreement { before, after, member: path }) = disagreement(types, paths, charge)?
    else {
        return Ok(DataFusionError::Plan(format!(
            "the declarations of {name}.{root} do not align"
        )));
    };
    let (_, old, before) = declarations.get(before).expect("the index names a declaration");
    let (at, new, after) = declarations.get(after).expect("the index names a declaration");
    let before = describe_storage(before, root, &path);
    let after = describe_storage(after, root, &path);
    Ok(changed(&format!("{name}.{root}"), &path, Some(blocks), *at, (*old, before), (*new, after)))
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

/// The declaration at `index` of `types`, as its `member` reads.
pub(crate) fn describe(
    types: &[Declaration],
    index: usize,
    member: &[String],
    charge: &mut Charge,
) -> Result<String> {
    let declaration = types.get(index).expect("the index names a declaration");
    let domain = Domain::new_charged(core::slice::from_ref(declaration), charge)
        .map_err(external("declarations"))?;
    Ok(describe_field(domain.field(), member))
}

fn describe_storage(storage: &Storage, name: &str, path: &[String]) -> String {
    let fields = storage.fields();
    let Some((_, field)) = fields.fields().find(name) else { return String::from("absent") };
    describe_field(field, path)
}

pub(crate) fn describe_field(mut field: &FieldRef, path: &[String]) -> String {
    for segment in path {
        let DataType::Struct(children) = field.data_type() else { break };
        let Some((_, member)) = children.find(segment) else { return String::from("absent") };
        field = member;
    }
    match field.metadata().get("scale_path") {
        Some(declaration) if !declaration.is_empty() => {
            format!("{declaration} {}", field.data_type())
        }
        _ => format!("{}", field.data_type()),
    }
}

fn refuse(
    name: &TableReference,
    path: &str,
    blocks: &RangeInclusive<u32>,
    declarations: &[(u32, u32, Arc<Storage>)],
    describe: impl Fn(&Storage) -> String,
) -> DataFusionError {
    // reason: each run is paired with its next declaration.
    for ((_, old, before), (block, new, after)) in
        declarations.iter().zip(declarations.iter().skip(1))
    {
        let before = describe(before);
        let after = describe(after);
        if before == after {
            continue;
        }
        let name = format!("{name}.{path}");
        return changed(&name, &[], Some(blocks), *block, (*old, before), (*new, after));
    }
    DataFusionError::Plan(format!("the declarations of {name}.{path} do not align"))
}
