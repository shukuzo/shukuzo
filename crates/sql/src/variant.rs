//! `variant(value, 'Pallet', 'name')`: one variant of an opaque call or event value, typed on
//! demand. Each row decodes under the metadata its value names, once per metadata identity in a
//! batch. Its result aligns the declarations the statement reads.

use crate::error::external;
use crate::tables::IDENTITY_LEN;
use arrow::array::{Array, ArrayRef, AsArray as _, new_null_array};
use arrow::compute::{cast, interleave};
use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool};
use datafusion::logical_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use shukuzo_core::decode::program::Program;
use shukuzo_core::schema::{OuterEnum, Schema};
use shukuzo_store::SeedableRandomState;
use std::collections::HashMap;
use std::sync::Arc;

mod aligned;
mod binding;

pub(crate) use binding::bind;

/// One execution declaration participating in a statement's opaque argument.
pub(crate) struct Run {
    pub start: u32,
    pub spec: u32,
    pub schema: Schema,
}

const _: () = assert!(size_of::<Run>() == 136);

pub(crate) type Runs = Result<Vec<Run>, Arc<DataFusionError>>;

/// Declarations and projected payload members of one bound argument.
pub(crate) struct Input {
    /// The declarations of the named variant as a call's, then as an event's.
    runs: [Runs; 2],
    path: Option<Vec<String>>,
}

const _: () = assert!(size_of::<Input>() == 72);

#[derive(PartialEq, Eq, Hash)]
struct OutputKey {
    input: usize,
    event: bool,
    pallet: String,
    name: String,
}

struct Scope {
    inputs: Vec<Input>,
    owners: crate::tables::FieldOwners,
    outputs: parking_lot::Mutex<HashMap<OutputKey, Arc<aligned::Payload>, SeedableRandomState>>,
}

/// The `variant` function and the declarations participating in its statement.
pub(crate) struct Variant {
    signature: Signature,
    scope: Scope,
    /// The schema of the metadata a metadata identity names.
    lookup: Arc<dyn Fn([u8; IDENTITY_LEN]) -> Result<Schema> + Send + Sync>,
    pool: Arc<dyn MemoryPool>,
    /// Each identity's selection of one variant, `None` where its metadata declares no such pair.
    selections: parking_lot::Mutex<HashMap<Key, Option<Arc<Selection>>, SeedableRandomState>>,
    /// The count of decodes that `invoke_with_args` runs.
    #[expect(
        clippy::disallowed_types,
        reason = "the decoding thread adds to the count while the test reads it"
    )]
    decodes: core::sync::atomic::AtomicUsize,
}

/// A metadata identity, the event enum (or the call enum) and the pallet and variant names.
#[derive(PartialEq, Eq, Hash)]
struct Key {
    identity: [u8; IDENTITY_LEN],
    event: bool,
    pallet: String,
    name: String,
}

/// The call or event variant a call's arguments name.
#[derive(Clone, Copy)]
struct Named<'name> {
    /// Whether the variant is an event's rather than a call's.
    event: bool,
    /// The pallet that declares the variant.
    pallet: &'name str,
    /// The variant's name.
    name: &'name str,
}

/// The selection of the call or event variant the arguments of a call name.
struct Planned {
    aligned: Arc<aligned::Payload>,
    event: bool,
    pallet: String,
    name: String,
}

/// One variant of one metadata's pallet enum, selected for decoding.
struct Selection {
    /// The decode of the pallet enum narrowed to the variant, compiled once.
    program: Program,
    field: FieldRef,
    native: FieldRef,
    /// The pallet enum as the metadata's root `value`, whose types the variant's members name.
    schema: Schema,
    /// The variant's members and their portable types in `schema`.
    members: Vec<(String, u32)>,
    names: bool,
}

impl core::fmt::Debug for Variant {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Variant").finish_non_exhaustive()
    }
}

impl PartialEq for Variant {
    fn eq(&self, other: &Self) -> bool {
        core::ptr::eq(self, other)
    }
}

impl Eq for Variant {}

impl core::hash::Hash for Variant {
    fn hash<H: core::hash::Hasher>(&self, state: &mut H) {
        self.name().hash(state);
    }
}

impl Variant {
    /// Reads each row's metadata through `lookup` and charges decoding to `pool`.
    pub(crate) fn new(
        lookup: Arc<dyn Fn([u8; IDENTITY_LEN]) -> Result<Schema> + Send + Sync>,
        pool: Arc<dyn MemoryPool>,
        hasher: SeedableRandomState,
    ) -> Self {
        #[expect(
            clippy::disallowed_types,
            reason = "the counter that the `decodes` field declares"
        )]
        let decodes = core::sync::atomic::AtomicUsize::default();
        Self {
            // reason: coercion would wrap the literal names in casts and hide them from planning.
            signature: Signature::any(3, Volatility::Immutable),
            scope: Scope {
                inputs: Vec::new(),
                owners: crate::tables::FieldOwners::default(),
                outputs: parking_lot::Mutex::new(HashMap::with_hasher(hasher)),
            },
            lookup,
            pool,
            selections: parking_lot::Mutex::new(HashMap::with_hasher(hasher)),
            decodes,
        }
    }

    pub(crate) fn scope(&mut self, inputs: Vec<Input>, owners: crate::tables::FieldOwners) {
        self.signature = Signature::any(4, Volatility::Immutable);
        let hasher = *self.scope.outputs.get_mut().hasher();
        self.scope = Scope {
            inputs,
            owners,
            outputs: parking_lot::Mutex::new(HashMap::with_hasher(hasher)),
        };
    }

    fn aligned(&self, input: usize, named: &Named<'_>) -> Result<Arc<aligned::Payload>> {
        let scope = &self.scope;
        let key = OutputKey {
            input,
            event: named.event,
            pallet: String::from(named.pallet),
            name: String::from(named.name),
        };
        let cached = scope.outputs.lock().get(&key).cloned();
        if let Some(payload) = cached {
            return Ok(payload);
        }
        let mut declarations = Vec::new();
        let source = scope.inputs.get(input);
        let declared = source
            .and_then(|source| source.runs.get(usize::from(named.event)))
            .map(|runs| runs.as_ref().map_err(|error| DataFusionError::Shared(Arc::clone(error))))
            .transpose()?;
        for run in declared.into_iter().flat_map(|runs| runs.iter()) {
            let selected =
                self.selection(&run.schema.identity(), || Ok(run.schema.clone()), named)?;
            if let Some(selection) = selected {
                declarations.push((run, selection));
            }
        }
        let path = source.and_then(|source| source.path.as_deref());
        let output =
            Arc::new(aligned::Payload::new(&self.pool, &declarations, named, &scope.owners, path)?);
        let _ = scope.outputs.lock().insert(key, Arc::clone(&output));
        Ok(output)
    }

    /// Counts one decode.
    fn count_decode(&self) {
        // reason: the count is a statistic; no other memory is published through it.
        let _ = self.decodes.fetch_add(1, core::sync::atomic::Ordering::Relaxed);
    }

    /// The selection of `pallet`.`name` under the metadata `identity` names, prepared once.
    fn selection(
        &self,
        identity: &[u8; IDENTITY_LEN],
        schema: impl FnOnce() -> Result<Schema>,
        named: &Named<'_>,
    ) -> Result<Option<Arc<Selection>>> {
        let &Named { event, pallet, name } = named;
        let key = Key {
            identity: *identity,
            event,
            pallet: String::from(pallet),
            name: String::from(name),
        };
        if let Some(selection) = self.selections.lock().get(&key) {
            return Ok(selection.clone());
        }
        let schema = schema()?;
        let outer = if event { OuterEnum::Event } else { OuterEnum::Call };
        let selection = match schema.outer_variant(outer, pallet, name) {
            Some((_, wrapped)) => {
                let schema = schema.select(&[("value", wrapped)]).map_err(external("variant"))?;
                let selected = schema.columns().first().expect("a selection of one column has one");
                let field = Arc::clone(&selected.1);
                let DataType::Struct(members) = field.data_type() else {
                    return Err(DataFusionError::Internal(String::from("pallet enum field")));
                };
                let Some((member, variants)) = members.find("variants") else {
                    return Err(DataFusionError::Plan(format!(
                        "variant: {pallet} does not map its variants as an enum"
                    )));
                };
                let DataType::Struct(variants) = variants.data_type() else {
                    return Err(DataFusionError::Internal(String::from("pallet enum variants")));
                };
                let Some((position, payload)) = variants.find(name) else {
                    return Err(DataFusionError::Internal(String::from("pallet enum variant")));
                };
                let program = Program::selected(&schema, 0, &[vec![member, position]])
                    .map_err(external("variant"))?;
                let Some(declared) = schema.variant_members(0, name) else {
                    return Err(DataFusionError::Internal(String::from("pallet enum variant")));
                };
                let listed = Vec::from(declared);
                let names = schema.variant_is_named(0, name).unwrap_or(false);
                Some(Arc::new(Selection {
                    program,
                    field: Arc::new(supplied(&shukuzo_core::schema::view(payload))),
                    native: Arc::clone(payload),
                    schema,
                    members: listed,
                    names,
                }))
            }
            None => None,
        };
        if let Some(selection) = &selection {
            let _ = self.selections.lock().insert(key, Some(Arc::clone(selection)));
        }
        Ok(selection)
    }

    /// The named call or event payload under the statement's runtime declarations.
    fn planned(&self, fields: &[FieldRef], names: &[Option<&ScalarValue>]) -> Result<Planned> {
        let [first, ..] = fields else { unreachable!("the signature admits three arguments") };
        let [_, pallet_argument, name_argument, ..] = names else {
            unreachable!("the signature admits three arguments")
        };
        let Some(event) = opaque(first) else {
            return Err(refuse("the first argument is not a call or event value"));
        };
        let (Some(pallet), Some(name)) = (literal(*pallet_argument), literal(*name_argument))
        else {
            return Err(refuse("the pallet and the variant name are string literals"));
        };
        let input = match names.get(3) {
            Some(Some(ScalarValue::Int64(Some(input)))) => {
                usize::try_from(*input).map_err(external("variant input position"))?
            }
            None => 0,
            Some(_) => {
                return Err(DataFusionError::Internal(String::from("variant input position")));
            }
        };
        let aligned = self.aligned(input, &Named { event, pallet: &pallet, name: &name })?;
        Ok(Planned { aligned, event, pallet, name })
    }
}

/// The scalar each argument is, `None` where the argument is an array.
fn scalars(arguments: &[ColumnarValue]) -> Vec<Option<&ScalarValue>> {
    arguments
        .iter()
        .map(|argument| match argument {
            ColumnarValue::Scalar(value) => Some(value),
            ColumnarValue::Array(_) => None,
        })
        .collect()
}

/// A planning refusal of `variant`, stating `message`.
fn refuse(message: &str) -> DataFusionError {
    DataFusionError::Plan(format!("variant: {message}"))
}

/// The text of a string literal argument, `None` where the argument is anything else.
fn literal(value: Option<&ScalarValue>) -> Option<String> {
    match value {
        Some(
            ScalarValue::Utf8(Some(text))
            | ScalarValue::Utf8View(Some(text))
            | ScalarValue::LargeUtf8(Some(text)),
        ) => Some(text.clone()),
        _ => None,
    }
}

/// Whether `field` is an opaque event value (`true`) or call value (`false`), as its `encoded`
/// member states; `None` where it is neither.
fn opaque(field: &Field) -> Option<bool> {
    let DataType::Struct(members) = field.data_type() else { return None };
    let names: Vec<_> = members.iter().map(|member| member.name().as_str()).collect();
    if names != ["pallet", "name", "encoded", "metadata_identity"] {
        return None;
    }
    match members.get(2)?.metadata().get("scale_outer").map(String::as_str) {
        Some("event") => Some(true),
        Some("call") => Some(false),
        _ => None,
    }
}

/// `field` made nullable with its members: a row whose metadata declares a member otherwise
/// leaves it NULL.
fn supplied(field: &Field) -> Field {
    let field = field.clone().with_nullable(true);
    let DataType::Struct(members) = field.data_type() else { return field };
    let members: arrow::datatypes::Fields =
        members.iter().map(|member| member.as_ref().clone().with_nullable(true)).collect();
    field.with_data_type(DataType::Struct(members))
}

impl ScalarUDFImpl for Variant {
    fn name(&self) -> &str {
        "variant"
    }

    fn schema_name(&self, args: &[Expr]) -> Result<String> {
        let [input, pallet, name, ..] = args else {
            return Err(refuse("requires three positional arguments"));
        };
        Ok(format!(
            "variant({},{},{})",
            input.schema_name(),
            pallet.schema_name(),
            name.schema_name()
        ))
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Err(DataFusionError::Internal(String::from("variant types its result from its arguments")))
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs<'_>) -> Result<FieldRef> {
        let planned = self.planned(args.arg_fields, args.scalar_arguments)?;
        Ok(Arc::clone(planned.aligned.field()))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let names = scalars(&args.args);
        let planned = self.planned(&args.arg_fields, &names)?;
        let (event, pallet, name) = (planned.event, planned.pallet.as_str(), planned.name.as_str());
        let first = args.args.first().expect("the signature admits three arguments");
        let values = first.to_array(args.number_rows)?;
        let values = values.as_struct();
        let encoded = cast(values.column(2), &DataType::BinaryView)?;
        let encoded = encoded.as_binary_view();
        let identities = values.column(3).as_fixed_size_binary();
        let groups = grouped(values, encoded, identities)?;
        let mut indices = vec![(0, 0); values.len()];
        let reservation = Arc::new(MemoryConsumer::new("variant").register(&self.pool));
        let mut charge = crate::table::charge(reservation)?;
        let mut arrays: Vec<ArrayRef> =
            vec![new_null_array(planned.aligned.field().data_type(), 1)];
        for (identity, rows) in groups {
            // The index bytes first: a metadata whose rows are all other variants maps nothing.
            let schema = (self.lookup)(identity)?;
            let outer = if event { OuterEnum::Event } else { OuterEnum::Call };
            let Some((index, _)) = schema.outer_variant(outer, pallet, name) else { continue };
            let rows: Vec<_> =
                rows.into_iter().filter(|&row| encoded.value(row).starts_with(&index)).collect();
            if rows.is_empty() {
                continue;
            }
            let Some(selection) =
                self.selection(&identity, || Ok(schema), &Named { event, pallet, name })?
            else {
                continue;
            };
            self.count_decode();
            let bytes = rows.iter().map(|&row| encoded.value(row).len()).sum();
            charge
                .grow(rows.len() * size_of::<&[u8]>())
                .map_err(shukuzo_store::StoreError::from)
                .map_err(external("variant"))?;
            let mut inputs: Vec<&[u8]> = rows
                .iter()
                .map(|&row| {
                    encoded.value(row).get(1..).expect("a matched row holds its index byte")
                })
                .collect();
            let decoder = selection
                .program
                .decoder(rows.len(), bytes, &mut charge)
                .and_then(|decoder| decoder.extend(&mut inputs, &mut charge))
                .map_err(decode_error)?;
            if let Some(rest) = inputs.iter().find(|rest| !rest.is_empty()) {
                return Err(DataFusionError::Execution(format!(
                    "variant: a {pallet}.{name} value under metadata 0x{} has {} bytes after its fields",
                    hex(&identity),
                    rest.len()
                )));
            }
            let column = decoder.finish(&mut charge).map_err(decode_error)?;
            let payload = column.value().as_struct().column(0).as_struct().column(0);
            for (position, &row) in rows.iter().enumerate() {
                let slot = indices.get_mut(row).expect("a grouped row is a row of the values");
                *slot = (arrays.len(), position);
            }
            arrays.push(planned.aligned.project(payload)?);
        }
        let sources: Vec<&dyn Array> = arrays.iter().map(AsRef::as_ref).collect();
        let output = interleave(&sources, &indices)?;
        drop(sources);
        drop((arrays, indices));
        shukuzo_store::schema::output::array(&output, charge)
            .map(ColumnarValue::Array)
            .map_err(external("variant"))
    }
}

fn decode_error(error: shukuzo_core::decode::DecodeError) -> DataFusionError {
    if let shukuzo_core::decode::DecodeError::Memory(
        shukuzo_core::memory::MemoryError::Reservation(cause),
    ) = error
    {
        return external("variant")(shukuzo_store::StoreError::MemoryAdmission(cause));
    }
    external("variant")(error)
}

fn hex(identity: &[u8; IDENTITY_LEN]) -> String {
    format!("{:x}", sp_core::H256(*identity))
}

/// The rows of `values` grouped by the metadata identity their value names, in order of first
/// appearance; a row with a null value, identity or encoding belongs to no group.
fn grouped(
    values: &arrow::array::StructArray,
    encoded: &arrow::array::BinaryViewArray,
    identities: &arrow::array::FixedSizeBinaryArray,
) -> Result<Vec<([u8; IDENTITY_LEN], Vec<usize>)>> {
    let mut groups: Vec<([u8; IDENTITY_LEN], Vec<usize>)> = Vec::new();
    for row in 0..values.len() {
        if values.is_null(row) || identities.is_null(row) || encoded.is_null(row) {
            continue;
        }
        let Ok(identity) = <[u8; IDENTITY_LEN]>::try_from(identities.value(row)) else {
            return Err(DataFusionError::Internal(String::from("metadata identity width")));
        };
        match groups.iter_mut().find(|(group, _)| *group == identity) {
            Some((_, rows)) => rows.push(row),
            None => groups.push((identity, vec![row])),
        }
    }
    Ok(groups)
}

#[cfg(test)]
mod tests;
