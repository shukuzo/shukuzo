use super::{Function, Request};
use crate::arguments;
use crate::error::{SqlError, external};
use crate::storage::{self, Disagreement};
use arrow::array::ArrayRef;
use arrow::datatypes::Field;
use core::ops::RangeInclusive;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use parity_scale_codec::{Compact, Encode as _};
use shukuzo_core::decode::program::{Binding, Program};
use shukuzo_core::memory::{Charge, MemoryError};
use shukuzo_core::schema::alignment::{AlignmentError, Declaration, Domain};
use shukuzo_core::schema::declaration::Tree;
use shukuzo_store::code::declared::{Definition, Held, Kind, Method, Resolved};
use shukuzo_store::{ReadView, StoreError};
use std::sync::Arc;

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
    resolved: Arc<Resolved>,
    view: Option<[u8; VIEW_ID_BYTES]>,
}

impl Signature {
    fn method(&self) -> &Method {
        match self.resolved.definition.as_ref() {
            Definition::Api(wire) => &wire.root,
            Definition::View(wire) => &wire.root.0,
            _ => unreachable!("call declaration holds an api or view method"),
        }
    }

    fn definitions(&self) -> &[Tree] {
        match self.resolved.definition.as_ref() {
            Definition::Api(wire) => &wire.definitions,
            Definition::View(wire) => &wire.definitions,
            _ => unreachable!("call declaration holds an api or view method"),
        }
    }

    fn parameter(&self, name: &str) -> Result<&Tree> {
        let Some((_, tree)) = self.method().inputs.iter().find(|(found, _)| found == name) else {
            return Err(DataFusionError::Internal(format!(
                "call parameter {name} was not matched"
            )));
        };
        Ok(tree)
    }

    fn binding<'tree>(&'tree self, tree: &'tree Tree) -> Result<Binding<'tree>> {
        self.resolved.bind(tree, self.definitions()).map_err(external("call declarations"))
    }

    fn output_binding(&self) -> Result<Binding<'_>> {
        self.binding(&self.method().output)
    }
}

pub(crate) fn compile(
    view: &ReadView,
    request: &Request,
    blocks: RangeInclusive<u32>,
    columns: &arguments::Columns,
    charge: &mut Charge,
) -> Result<(Vec<Call>, Option<Domain>)> {
    let kind = match request.function {
        Function::Api => Kind::Api,
        Function::View => Kind::View,
    };
    let mut workspace = charge.split(0);
    let raw = view
        .declarations(kind, &request.owner, &request.name, *blocks.end(), &mut workspace)
        .map_err(external("call declarations"))?;
    let store = view.store();
    let ends = raw
        .iter()
        .skip(1)
        .map(|(next, _)| next.saturating_sub(1))
        .chain(core::iter::once(u32::MAX));
    let mut declarations = Vec::new();
    // reason: every row has its end, the state before the next row or the last state.
    for ((start, held), end) in raw.iter().zip(ends) {
        let span = (*start).max(*blocks.start())..=end.min(*blocks.end());
        if span.is_empty() {
            continue;
        }
        let block = *span.start();
        let (resolved, code) = match held {
            Held::Typed { declared: Some((resolved, code)), retained: _ } => (resolved, code),
            Held::Typed { declared: None, retained: _ } => {
                return Err(DataFusionError::Plan(format!(
                    "{request} is not declared at block {block}"
                )));
            }
            Held::Unread(_) | Held::Untyped(Some(_)) => {
                return Err(crate::error::declared::failed_post_state(
                    view,
                    block,
                    &request.to_string(),
                    request.function.kind(),
                    held.reason(),
                    &mut workspace,
                )?);
            }
            Held::Untyped(None) => {
                return Err(DataFusionError::Plan(format!(
                    "{request} has no runtime metadata at block {block}"
                )));
            }
        };
        let spec = store.runtime_version(code).map_err(external("call declarations"))?.spec_version;
        let view_id = match resolved.definition.as_ref() {
            Definition::Api(_) => None,
            Definition::View(wire) => Some(wire.root.1),
            _ => unreachable!("call declaration holds an api or view method"),
        };
        declarations.push(Signature {
            blocks: span,
            spec,
            resolved: Arc::new(resolved.clone()),
            view: view_id,
        });
    }
    let Some(first) = declarations.first() else {
        return Err(DataFusionError::Plan(format!(
            "{request} has no runtime metadata at block {}",
            blocks.start()
        )));
    };
    let Some(last) = declarations.last() else {
        return Err(DataFusionError::Internal(String::from("call declarations have no last run")));
    };
    names(request, first, &declarations)?;
    if request.inputs.len() != last.method().inputs.len() {
        return Err(DataFusionError::Plan(format!(
            "{request} at block {} declares {} inputs, got {}",
            last.blocks.start(),
            last.method().inputs.len(),
            request.inputs.len()
        )));
    }
    for (name, _) in &last.method().inputs {
        let mut types = Vec::with_capacity(declarations.len());
        for declaration in &declarations {
            let binding = declaration.binding(declaration.parameter(name)?)?;
            types.push(
                Declaration::bound(name, binding, &mut workspace).map_err(declaration_error)?,
            );
        }
        let _ = align(request, name, &declarations, &types, &[], charge)?;
    }
    let paths = columns.paths("value");
    let result = if columns.uses("value") {
        let mut types = Vec::with_capacity(declarations.len());
        for declaration in &declarations {
            let binding = declaration.output_binding()?;
            types.push(
                Declaration::bound("value", binding, &mut workspace).map_err(declaration_error)?,
            );
        }
        Some(align(request, "value", &declarations, &types, &paths, charge)?)
    } else {
        None
    };
    let format = crate::ss58::format(store.chain().ss58_format());
    let mut calls = Vec::new();
    charge.reserve(&mut calls, declarations.len()).map_err(memory_error)?;
    for run in &declarations {
        let block = run.blocks.start();
        let input = encode(run, last, &request.inputs, format, charge).map_err(|error| {
            error.context(format!("{request} at block {block} (spec {})", run.spec))
        })?;
        let binding = run.output_binding()?;
        let program = match &result {
            Some(domain) => {
                Program::declared(&binding, &domain.selection().with_ss58(format), charge)
                    .map_err(declaration_error)?
            }
            None => Program::skip_declared(&binding, charge).map_err(declaration_error)?,
        };
        calls.push(Call { blocks: run.blocks.clone(), input, program });
    }
    Ok((calls, result))
}

fn names(request: &Request, first: &Signature, declarations: &[Signature]) -> Result<()> {
    let first_inputs = &first.method().inputs;
    for run in declarations {
        let run_inputs = &run.method().inputs;
        let repeated = run_inputs.iter().enumerate().any(|(position, (name, _))| {
            run_inputs.iter().take(position).any(|(prior, _)| prior == name)
        });
        let same = run_inputs.len() == first_inputs.len()
            && run_inputs
                .iter()
                .all(|(name, _)| first_inputs.iter().any(|(prior, _)| prior == name));
        if repeated || !same {
            let before: Vec<_> = first_inputs.iter().map(|(name, _)| name).collect();
            let after: Vec<_> = run_inputs.iter().map(|(name, _)| name).collect();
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
    types: &[Declaration],
    paths: &[Vec<String>],
    charge: &mut Charge,
) -> Result<Domain> {
    match Domain::new_projected_charged(types, paths, charge) {
        Ok(domain) => Ok(domain),
        Err(error) if error.is_incompatible() => {
            Err(disagreement(request, member, signatures, types, paths, charge)?)
        }
        Err(error) => Err(declaration_error(error)),
    }
}

fn disagreement(
    request: &Request,
    member: &str,
    signatures: &[Signature],
    types: &[Declaration],
    paths: &[Vec<String>],
    charge: &mut Charge,
) -> Result<DataFusionError> {
    let Some(Disagreement { before, after, member: path }) =
        storage::disagreement(types, paths, charge)?
    else {
        return Ok(DataFusionError::Plan(format!(
            "cannot align {request}.{member} over blocks {} to {}",
            request.blocks.start(),
            request.blocks.end()
        )));
    };
    // reason: each signature contributes one declaration at the same position.
    let old = signatures.get(before).expect("the index names a signature");
    let new = signatures.get(after).expect("the index names a signature");
    let (earlier, later) = Declaration::describe_pair(
        types.get(before).expect("the index names a declaration"),
        types.get(after).expect("the index names a declaration"),
        &path,
        charge,
    )
    .map_err(external("call alignment"))?;
    Ok(storage::changed(
        &format!("{request}.{member}"),
        &path,
        Some(&request.blocks),
        *new.blocks.start(),
        (old.spec, earlier),
        (new.spec, later),
    ))
}

fn encode(
    run: &Signature,
    last: &Signature,
    values: &[ScalarValue],
    format: Option<shukuzo_core::ss58::Format>,
    charge: &mut Charge,
) -> Result<Vec<u8>> {
    let mut input = Vec::new();
    let mut allocation = charge.split(0);
    let last_inputs = &last.method().inputs;
    for (name, tree) in &run.method().inputs {
        let Some(position) = last_inputs.iter().position(|(prior, _)| prior == name) else {
            return Err(DataFusionError::Internal(format!("unmatched call parameter {name}")));
        };
        let Some(value) = values.get(position) else {
            return Err(DataFusionError::Internal(format!(
                "no call argument at position {position}"
            )));
        };
        let mut workspace = charge.split(0);
        let binding = run.binding(tree)?;
        let declaration =
            Declaration::bound(name, binding, &mut workspace).map_err(declaration_error)?;
        let domain = Domain::new_charged(core::slice::from_ref(&declaration), &mut workspace)
            .map_err(declaration_error)?;
        let bytes = encode_argument(&declaration, &domain, value, format, &mut workspace)?;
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

fn encode_argument(
    declaration: &Declaration,
    domain: &Domain,
    value: &ScalarValue,
    format: Option<shukuzo_core::ss58::Format>,
    charge: &mut Charge,
) -> Result<Vec<u8>> {
    let field = domain.field();
    let name = field.name();
    let value = array(
        value,
        field,
        if domain.is_account() { InputShape::Account } else { InputShape::Ordinary },
    )?;
    let Some(bytes) = declaration
        .native_literal(value.as_ref(), 0, format, charge)
        .map_err(|error| declaration_error(error).context(format!("argument {name}")))?
    else {
        return Err(DataFusionError::Plan(format!(
            "argument {name} cannot be encoded as {}",
            field.data_type()
        )));
    };
    Ok(bytes)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum InputShape {
    Ordinary,
    Account,
}

fn array(value: &ScalarValue, field: &Field, shape: InputShape) -> Result<ArrayRef> {
    if shape == InputShape::Account && arguments::is_binary(&value.data_type()) {
        let fixed =
            Field::new(field.name(), arrow::datatypes::DataType::FixedSizeBinary(32), false);
        return arguments::array(value, &fixed);
    }
    if let Some(Some(text)) = value.try_as_str()
        && let arrow::datatypes::DataType::FixedSizeBinary(width) = field.data_type()
    {
        let bytes = crate::ss58::fixed_hex(
            text,
            usize::try_from(*width).expect("fixed binary width is non-negative"),
        )?;
        return ScalarValue::FixedSizeBinary(*width, Some(bytes)).to_array();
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
        AlignmentError::InvalidAccount { text: _, error: _, format: _ }
        | AlignmentError::MissingSs58Format => DataFusionError::Plan(format!("{error}")),
        AlignmentError::Empty
        | AlignmentError::Incompatible
        | AlignmentError::IncompatibleMember(_)
        | AlignmentError::UnknownDeclaration
        | AlignmentError::Nesting
        | AlignmentError::Decode(_)
        | AlignmentError::UnexpectedTrailingBytes
        | AlignmentError::Arrow(_)
        | AlignmentError::OutsideDomain => external("runtime call declarations")(error),
    }
}

#[cfg(test)]
mod tests;
