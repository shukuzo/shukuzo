use super::{Function, Request};
use crate::error::{SqlError, external};
use crate::{arguments, tables};
use arrow::array::ArrayRef;
use arrow::datatypes::{DataType, Field};
use core::ops::RangeInclusive;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use frame_decode::runtime_apis::RuntimeApiTypeInfo as _;
use frame_decode::view_functions::ViewFunctionTypeInfo as _;
use frame_metadata::RuntimeMetadata;
use parity_scale_codec::{Compact, Encode as _};
use shukuzo_core::decode::program::Program;
use shukuzo_core::memory::{Charge, MemoryError};
use shukuzo_core::schema::Schema;
use shukuzo_core::schema::alignment::{AlignmentError, Declaration, Domain};
use shukuzo_store::code::Run;
use shukuzo_store::{Store, StoreError};
use sp_core::crypto::{AccountId32, Ss58Codec as _};

/// Width in bytes of a view function identifier.
const VIEW_ID_BYTES: usize = 32;

pub(crate) struct Call {
    pub blocks: RangeInclusive<u32>,
    pub input: Vec<u8>,
    pub program: Program,
}

struct Signature {
    blocks: RangeInclusive<u32>,
    spec: u32,
    inputs: Vec<Parameter>,
    result: Schema,
    view: Option<[u8; VIEW_ID_BYTES]>,
}

struct Parameter {
    name: String,
    ty: Schema,
}

const _: () =
    assert!(size_of::<Parameter>() <= 192, "an input retains its selected schema by value");

impl Signature {
    fn read(store: &Store, run: Run, request: &Request, charge: &mut Charge) -> Result<Self> {
        let block = *run.states.start();
        let Some(selection) = run.selection else {
            return Err(DataFusionError::Plan(format!(
                "{request} has no runtime metadata at block {block}"
            )));
        };
        let code = selection.code();
        let spec = code.version().spec_version;
        let metadata = code.metadata().map_err(|error| {
            external("call metadata")(error)
                .context(format!("{request} at block {block} (spec {spec})"))
        })?;
        let facts = tables::facts(store, &metadata)
            .map_err(|error| error.context(format!("{request} at block {block} (spec {spec})")))?;
        let result =
            Self::from_metadata(&metadata, request, run.states, spec, facts.types(), charge);
        result.map_err(|error| error.context(format!("{request} at block {block} (spec {spec})")))
    }

    fn from_metadata(
        metadata: &shukuzo_store::runtime::Metadata,
        request: &Request,
        blocks: RangeInclusive<u32>,
        spec: u32,
        types: &Schema,
        charge: &mut Charge,
    ) -> Result<Self> {
        let info = Method::read(&metadata.original().1, request, *blocks.start())?;
        let mut inputs = Vec::new();
        charge.reserve(&mut inputs, info.inputs.len()).map_err(memory_error)?;
        for (name, id) in info.inputs {
            charge.grow(name.len()).map_err(memory_error)?;
            let ty = types.select_charged(&name, id, charge).map_err(declaration_error)?;
            inputs.push(Parameter { name, ty });
        }
        let result =
            types.select_charged("value", info.output, charge).map_err(declaration_error)?;
        Ok(Self { blocks, spec, inputs, result, view: info.view })
    }

    fn parameter(&self, name: &str) -> Result<&Parameter> {
        let Some(input) = self.inputs.iter().find(|input| input.name == name) else {
            return Err(DataFusionError::Internal(format!(
                "call parameter {name} was not matched"
            )));
        };
        Ok(input)
    }
}

struct Method {
    inputs: Vec<(String, u32)>,
    output: u32,
    view: Option<[u8; VIEW_ID_BYTES]>,
}

impl Method {
    fn read(metadata: &RuntimeMetadata, request: &Request, block: u32) -> Result<Self> {
        let Request { function, owner, name, blocks: _, inputs: _ } = request;
        match (function, metadata) {
            (Function::Api, RuntimeMetadata::V15(declared)) => {
                let info = declared.runtime_api_info(owner, name).map_err(method_error)?;
                Ok(Self::api(&info))
            }
            (Function::Api, RuntimeMetadata::V16(declared)) => {
                let info = declared.runtime_api_info(owner, name).map_err(method_error)?;
                Ok(Self::api(&info))
            }
            (Function::View, RuntimeMetadata::V16(declared)) => {
                let info = declared.view_function_info(owner, name).map_err(method_error)?;
                Ok(Self {
                    inputs: info
                        .inputs
                        .iter()
                        .map(|input| (String::from(input.name.as_ref()), input.id))
                        .collect(),
                    output: info.output_id,
                    view: Some(info.query_id),
                })
            }
            (_, declared) => Err(DataFusionError::Plan(format!(
                "metadata V{} at block {block} declares no {}",
                declared.version(),
                function.kind()
            ))),
        }
    }

    fn api(info: &frame_decode::runtime_apis::RuntimeApiInfo<'_, u32>) -> Self {
        Self {
            inputs: info
                .inputs
                .iter()
                .map(|input| (String::from(input.name.as_ref()), input.id))
                .collect(),
            output: info.output_id,
            view: None,
        }
    }
}

fn method_error(error: impl core::fmt::Display) -> DataFusionError {
    DataFusionError::Plan(format!("{error}"))
}

pub(crate) fn compile(
    store: &Store,
    request: &Request,
    runs: Vec<Run>,
    columns: &arguments::Columns,
    charge: &mut Charge,
) -> Result<(Vec<Call>, Option<Domain>)> {
    let mut declarations = Vec::new();
    let mut workspace = charge.split(0);
    workspace.reserve(&mut declarations, runs.len()).map_err(memory_error)?;
    for run in runs {
        declarations.push(Signature::read(store, run, request, &mut workspace)?);
    }
    let Some(first) = declarations.first() else {
        return Err(DataFusionError::Plan(format!(
            "{request} has no runtime metadata at block {}",
            request.blocks.start()
        )));
    };
    let Some(last) = declarations.last() else {
        return Err(DataFusionError::Internal(String::from("call declarations have no last run")));
    };
    names(request, first, &declarations)?;
    if request.inputs.len() != last.inputs.len() {
        return Err(DataFusionError::Plan(format!(
            "{request} at block {} declares {} inputs, got {}",
            last.blocks.start(),
            last.inputs.len(),
            request.inputs.len()
        )));
    }
    let mut schemas = Vec::new();
    workspace.reserve(&mut schemas, declarations.len()).map_err(memory_error)?;
    for input in &last.inputs {
        schemas.clear();
        for declaration in &declarations {
            schemas.push(&declaration.parameter(&input.name)?.ty);
        }
        let _ = align(request, &input.name, &declarations, &schemas, &[], charge)?;
    }
    let paths = columns.paths("value");
    let result = if columns.uses("value") {
        schemas.clear();
        schemas.extend(declarations.iter().map(|run| &run.result));
        Some(align(request, "value", &declarations, &schemas, &paths, charge)?)
    } else {
        None
    };
    let mut calls = Vec::new();
    charge.reserve(&mut calls, declarations.len()).map_err(memory_error)?;
    for run in &declarations {
        let block = run.blocks.start();
        let input = encode(run, last, &request.inputs, charge).map_err(|error| {
            error.context(format!("{request} at block {block} (spec {})", run.spec))
        })?;
        let program = result_program(&run.result, &paths, charge)?;
        calls.push(Call { blocks: run.blocks.clone(), input, program });
    }
    Ok((calls, result))
}

/// Projects complete record members by their name in this runtime, retaining the native layout
/// of nested values for alignment. A tagged enum's tag requires its native arms.
fn result_program(schema: &Schema, paths: &[Vec<String>], charge: &mut Charge) -> Result<Program> {
    if paths.is_empty() || paths.iter().any(Vec::is_empty) {
        return whole_result_program(schema);
    }
    let [(_, native)] = schema.columns() else {
        return Err(DataFusionError::Internal(String::from("runtime call has one result")));
    };
    let DataType::Struct(fields) = native.data_type() else { return whole_result_program(schema) };
    if fields.find("tag").is_some() && fields.find("variants").is_some() {
        return whole_result_program(schema);
    }
    let count = fields.iter().filter(|field| requested_member(field, paths)).count();
    if count == 0 || count == fields.len() {
        return whole_result_program(schema);
    }
    let mut indices = Vec::new();
    let mut scratch = charge.split(0);
    scratch.reserve(&mut indices, count).map_err(memory_error)?;
    let bytes = count.checked_mul(size_of::<usize>()).ok_or(MemoryError::Overflow);
    scratch.grow(bytes.map_err(memory_error)?).map_err(memory_error)?;
    for (index, field) in fields.iter().enumerate() {
        if requested_member(field, paths) {
            indices.push(vec![index]);
        }
    }
    Program::selected_charged(schema, 0, &indices, charge).map_err(external("runtime call result"))
}

fn whole_result_program(schema: &Schema) -> Result<Program> {
    Program::new(schema, 0).map_err(external("runtime call result"))
}

fn requested_member(field: &Field, paths: &[Vec<String>]) -> bool {
    paths.iter().any(|path| path.first().is_some_and(|name| name == field.name()))
}

fn names(request: &Request, first: &Signature, declarations: &[Signature]) -> Result<()> {
    for run in declarations {
        let repeated = run.inputs.iter().enumerate().any(|(position, input)| {
            run.inputs.iter().take(position).any(|prior| prior.name == input.name)
        });
        let same = run.inputs.len() == first.inputs.len()
            && run
                .inputs
                .iter()
                .all(|input| first.inputs.iter().any(|prior| prior.name == input.name));
        if repeated || !same {
            let before: Vec<_> = first.inputs.iter().map(|input| &input.name).collect();
            let after: Vec<_> = run.inputs.iter().map(|input| &input.name).collect();
            return Err(DataFusionError::Plan(format!(
                "cannot read {request} over blocks {} to {}: at block {} the parameter names \
                 change from {before:?} (spec {}) to {after:?} (spec {}), or are repeated",
                request.blocks.start(),
                request.blocks.end(),
                run.blocks.start(),
                first.spec,
                run.spec
            )));
        }
    }
    Ok(())
}

fn align(
    request: &Request,
    member: &str,
    signatures: &[Signature],
    schemas: &[&Schema],
    paths: &[Vec<String>],
    charge: &mut Charge,
) -> Result<Domain> {
    let mut types = Vec::new();
    let mut workspace = charge.split(0);
    workspace.reserve(&mut types, schemas.len()).map_err(memory_error)?;
    for &schema in schemas {
        types.push(
            Declaration::new_charged(schema, 0, &mut workspace)
                .map_err(external("call declaration"))?,
        );
    }
    match Domain::new_projected_charged(&types, paths, charge) {
        Ok(domain) => Ok(domain),
        Err(error) if error.is_incompatible() => {
            Err(disagreement(request, member, signatures, schemas, &types, paths, &mut workspace)?)
        }
        Err(error) => Err(declaration_error(error)),
    }
}

fn disagreement(
    request: &Request,
    member: &str,
    signatures: &[Signature],
    schemas: &[&Schema],
    types: &[Declaration],
    paths: &[Vec<String>],
    charge: &mut Charge,
) -> Result<DataFusionError> {
    for (after, later) in types.iter().enumerate().skip(1) {
        for (before, earlier) in types.iter().take(after).enumerate().rev() {
            let Err(error) = Domain::compare_projected(earlier, later, paths, charge) else {
                continue;
            };
            if !error.is_incompatible() {
                return Err(declaration_error(error));
            }
            // reason: each signature contributes one schema at the same position.
            let prior = signatures.get(before).zip(schemas.get(before));
            // reason: each signature contributes one schema at the same position.
            let current = signatures.get(after).zip(schemas.get(after));
            let (Some((old, old_schema)), Some((new, new_schema))) = (prior, current) else {
                return Err(DataFusionError::Internal(String::from(
                    "call alignment lacks a declaration described by its codecs",
                )));
            };
            let old = (old.spec, old_schema.columns().first());
            let new_field = new_schema.columns().first();
            return Ok(DataFusionError::Plan(format!(
                "cannot read {request}.{member} over blocks {} to {}: at block {} {error}; \
                 declaration {:?} (spec {}) changes to {new_field:?} (spec {}). \
                 This change is absent on each side of block {}.",
                request.blocks.start(),
                request.blocks.end(),
                new.blocks.start(),
                old.1,
                old.0,
                new.spec,
                new.blocks.start()
            )));
        }
    }
    Ok(DataFusionError::Plan(format!(
        "cannot align {request}.{member} over blocks {} to {}",
        request.blocks.start(),
        request.blocks.end()
    )))
}

fn encode(
    run: &Signature,
    last: &Signature,
    values: &[ScalarValue],
    charge: &mut Charge,
) -> Result<Vec<u8>> {
    let mut input = Vec::new();
    let mut allocation = charge.split(0);
    for parameter in &run.inputs {
        let Some(position) = last.inputs.iter().position(|prior| prior.name == parameter.name)
        else {
            return Err(DataFusionError::Internal(format!(
                "unmatched call parameter {}",
                parameter.name
            )));
        };
        let Some(value) = values.get(position) else {
            return Err(DataFusionError::Internal(format!(
                "no call argument at position {position}"
            )));
        };
        let Some((_, field)) = parameter.ty.columns().first() else {
            return Err(DataFusionError::Internal(String::from(
                "call parameter type has no field",
            )));
        };
        let mut workspace = charge.split(0);
        let declaration = Declaration::new_charged(&parameter.ty, 0, &mut workspace)
            .map_err(declaration_error)?;
        let value = array(value, field)?;
        let Some(bytes) = declaration
            .native_literal(value.as_ref(), 0, &mut workspace)
            .map_err(declaration_error)?
        else {
            return Err(DataFusionError::Plan(format!(
                "argument {} cannot be encoded as {}",
                parameter.name,
                field.data_type()
            )));
        };
        allocation.reserve(&mut input, bytes.len()).map_err(memory_error)?;
        input.extend_from_slice(&bytes);
    }
    if let Some(id) = run.view {
        let Ok(length) = u32::try_from(input.len()) else {
            return Err(DataFusionError::ResourcesExhausted(String::from(
                "view function input exceeds u32 bytes",
            )));
        };
        let length = Compact(length);
        let mut wrapped = Vec::new();
        charge
            .reserve(&mut wrapped, id.len() + length.encoded_size() + input.len())
            .map_err(memory_error)?;
        wrapped.extend_from_slice(&id);
        length.encode_to(&mut wrapped);
        wrapped.extend_from_slice(&input);
        Ok(wrapped)
    } else {
        charge.absorb(allocation);
        Ok(input)
    }
}

fn array(value: &ScalarValue, field: &Field) -> Result<ArrayRef> {
    if field.metadata().get("scale_path").is_some_and(|path| path == "sp_core::crypto::AccountId32")
        && let Some(Some(text)) = value.try_as_str()
    {
        const SS58_TEXT: usize = 50;
        if text.len() > SS58_TEXT {
            return Err(DataFusionError::Plan(format!(
                "SS58 account exceeds {SS58_TEXT} characters"
            )));
        }
        let (account, _) =
            AccountId32::from_ss58check_with_version(text).map_err(external("SS58 account"))?;
        let bytes = Vec::from(AsRef::<[u8]>::as_ref(&account));
        return arguments::array(&ScalarValue::FixedSizeBinary(32, Some(bytes)), field);
    }
    arguments::call_array(value, field)
}

fn memory_error(error: MemoryError) -> DataFusionError {
    external("runtime call declarations")(StoreError::from(error))
}

fn declaration_error(error: AlignmentError) -> DataFusionError {
    match error {
        AlignmentError::Memory(error) => memory_error(error),
        AlignmentError::Schema(error) => {
            external("runtime call input")(SqlError::InvalidSchema(error))
        }
        AlignmentError::Encode(error) => {
            external("runtime call input")(SqlError::InvalidArrays(error))
        }
        AlignmentError::Empty
        | AlignmentError::Incompatible
        | AlignmentError::IncompatibleMember(_)
        | AlignmentError::UnknownDeclaration
        | AlignmentError::Nesting
        | AlignmentError::Decode(_)
        | AlignmentError::TrailingBytes
        | AlignmentError::Arrow(_)
        | AlignmentError::OutsideDomain => external("runtime call declarations")(error),
    }
}
