use core::ops::RangeInclusive;
use std::sync::Arc;

use arrow::array::ArrayRef;
use arrow::datatypes::{Field, FieldRef};
use datafusion::common::{DataFusionError, Result, ScalarValue, TableReference};
use datafusion::logical_expr::ColumnarValue;
use parity_scale_codec::{Compact, Encode as _};
use shukuzo_core::decode::program::Program;
use shukuzo_core::decode::program::declared::Binding;
use shukuzo_core::memory::{Charge, MemoryError};
use shukuzo_core::schema::alignment::{AlignmentError, Column, Shape};
use shukuzo_core::schema::declaration::Tree;
use shukuzo_store::code::declared::{Definition, Held, Kind, Method};
use shukuzo_store::{ReadView, StoreError};

use crate::call::{Descriptor, Function, Scope, output};
use crate::error::{self, SqlError};
use crate::relation;
use crate::storage::{self, Disagreement, Fold};

/// Width in bytes of a view function identifier.
const VIEW_ID_BYTES: usize = 32;

struct Signature {
    blocks: RangeInclusive<u32>,
    definition: Arc<Definition>,
    view: Option<[u8; VIEW_ID_BYTES]>,
}

impl Signature {
    fn new(blocks: RangeInclusive<u32>, definition: Arc<Definition>) -> Self {
        let view = match definition.as_ref() {
            Definition::Api(_) => None,
            Definition::View(wire) => Some(wire.root.1),
            Definition::Storage { prefix: _, entry: _ }
            | Definition::Call(_)
            | Definition::Event(_)
            | Definition::Error(_)
            | Definition::Outer(_)
            | Definition::Constant(_)
            | Definition::Index(_)
            | Definition::Sources { event: _, signer: _ }
            | Definition::Extension(_) => unreachable!("only a view or API declares a method"),
        };
        Self { blocks, definition, view }
    }

    fn parts(&self) -> (&Method, &[Tree]) {
        match self.definition.as_ref() {
            Definition::Api(wire) => (&wire.root, &wire.definitions),
            Definition::View(wire) => (&wire.root.0, &wire.definitions),
            Definition::Storage { prefix: _, entry: _ }
            | Definition::Call(_)
            | Definition::Event(_)
            | Definition::Error(_)
            | Definition::Outer(_)
            | Definition::Constant(_)
            | Definition::Index(_)
            | Definition::Sources { event: _, signer: _ }
            | Definition::Extension(_) => {
                unreachable!("call declaration holds an api or view method")
            }
        }
    }

    fn method(&self) -> &Method {
        self.parts().0
    }

    fn definitions(&self) -> &[Tree] {
        self.parts().1
    }

    fn parameter(&self, name: &str) -> Result<&Tree> {
        let Some((_, tree)) = self.method().inputs.iter().find(|(found, _)| found == name) else {
            return Err(DataFusionError::Internal(format!(
                "call parameter {name} was not matched"
            )));
        };
        Ok(tree)
    }
}

const _: () =
    assert!(size_of::<Signature>() <= 256, "the method holds one signature per declaration");

pub(crate) struct Methods {
    signatures: Vec<Signature>,
    inputs: Vec<FieldRef>,
    domain: Column<()>,
    name: (Function, Arc<str>),
    unread: Option<(u32, Arc<DataFusionError>)>,
    incompatible: Option<(u32, Arc<DataFusionError>)>,
    allocation: Charge,
}

fn method_kind(function: Function) -> Kind {
    match function {
        Function::Api => Kind::Api,
        Function::View => Kind::View,
        Function::Entry => unreachable!("only methods have runtime signatures"),
    }
}

impl Methods {
    pub(crate) fn read(scope: &Scope, request: &Descriptor) -> Result<Self> {
        let kind = method_kind(request.function);
        let mut allocation = scope.charge()?;
        let mut workspace = allocation.split(0);
        let head = scope.head.header().number;
        let raw = storage::Rows::read(
            &scope.view,
            kind,
            request.entry.schema().expect("a method has an owner"),
            request.entry.table(),
            head,
            &mut allocation,
        )?;
        let mut signatures = Vec::new();
        let mut unread = None;
        for (_, blocks, held) in raw.typed(&(0..=head)).rev() {
            let Held::Typed { declared: Some((definition, _)), retained: _ } = held else {
                if matches!(held, Held::Typed { declared: None, retained: _ }) {
                    continue;
                }
                let error = absent(&scope.view, request, *blocks.end(), held, &mut workspace)?;
                if signatures.is_empty() {
                    return Err(error);
                }
                unread = Some((*blocks.end(), Arc::new(error)));
                break;
            };
            allocation.reserve(&mut signatures, 1).map_err(memory_error)?;
            signatures.push(Signature::new(blocks, Arc::clone(definition)));
        }
        signatures.reverse();
        let last = signatures.last().expect("the method is declared at the session block");
        let mut inputs = Vec::new();
        for (name, _) in &last.method().inputs {
            inputs.push(Fold::new(name.clone(), Vec::new()));
        }
        let mut output = Fold::new(String::from("value"), Vec::new());
        let mut incompatible = None;
        let mut start = 0;
        for index in (0..signatures.len()).rev() {
            let suffix = signatures.get(index..).expect("the index names a signature");
            let target = (&scope.view, request);
            match align_method(target, suffix, index, &mut workspace, &mut inputs, &mut output) {
                Ok(()) => {}
                Err(error @ DataFusionError::Plan(_)) if suffix.len() > 1 => {
                    let failed = suffix.first().expect("two or more signatures");
                    incompatible = Some((*failed.blocks.end(), Arc::new(error)));
                    start = index + 1;
                    break;
                }
                Err(error) => return Err(error),
            }
        }
        let mut fields = Vec::with_capacity(inputs.len());
        for input in inputs {
            let mut shape = input.finish(start, &mut workspace).map_err(declaration_error)?;
            fields.push(shape.argument().map_err(declaration_error)?.0);
        }
        let domain = output
            .finish(start, &mut workspace)
            .and_then(Shape::column)
            .map_err(declaration_error)?;
        let name = (request.function, Arc::clone(&request.name));
        Ok(Self { signatures, inputs: fields, domain, name, unread, incompatible, allocation })
    }

    pub(crate) fn charge(&self) -> Result<Charge> {
        self.allocation
            .budget()
            .expect("method signatures have a statement budget")
            .charge(0)
            .map_err(memory_error)
    }

    pub(crate) fn programs(
        &self,
        scope: &Scope,
        outputs: &[Option<(u32, usize, output::Output)>],
        charge: &mut Charge,
    ) -> Result<Vec<(RangeInclusive<u32>, usize, Program)>> {
        let format = crate::ss58::format(scope.view.store().chain().ss58_format());
        let selection = self.domain.selection().with_ss58(format);
        let mut programs: Vec<(RangeInclusive<u32>, usize, Program)> = Vec::new();
        for (block, index, _) in outputs.iter().flatten() {
            if programs.iter().any(|(span, sig, _)| *sig == *index && span.contains(block)) {
                continue;
            }
            let run = self.signatures.get(*index).expect("the input named its signature");
            let tree = &run.method().output;
            let definitions = run.definitions();
            let mut scratch = charge.split(0);
            let (outer_span, loaded) = storage::outers(
                &scope.view,
                *block,
                &[tree],
                definitions,
                "call declarations",
                &mut scratch,
            )?;
            let binding =
                Binding { tree, definitions, outer: loaded.each_ref().map(Option::as_ref) };
            let program =
                Program::declared(&binding, &selection, charge).map_err(declaration_error)?;
            let span = (*run.blocks.start()).max(*outer_span.start())
                ..=(*run.blocks.end()).min(*outer_span.end());
            charge.reserve(&mut programs, 1).map_err(memory_error)?;
            programs.push((span, *index, program));
        }
        Ok(programs)
    }

    pub(crate) fn uses_errors(&self) -> bool {
        self.domain.uses_errors()
    }

    pub(crate) fn docs(&self) -> &[String] {
        &self.last().method().docs
    }
    pub(crate) fn inputs(&self) -> &[FieldRef] {
        &self.inputs
    }

    pub(crate) fn field(&self) -> FieldRef {
        self.domain.field_with_owner().0
    }

    pub(crate) fn input(
        &self,
        scope: &Scope,
        values: &[ColumnarValue],
        row: usize,
        block: u32,
        charge: &mut Charge,
    ) -> Result<Option<(usize, Vec<u8>)>> {
        let index = self.index(&scope.view, block)?;
        // reason: the signature splits off the coordinates after exactly one value per input.
        if values.iter().zip(&self.inputs).any(|(input, field)| {
            !field.is_nullable()
                && match input {
                    ColumnarValue::Scalar(value) => value.is_null(),
                    ColumnarValue::Array(array) => {
                        array.data_type().is_null() || array.is_null(row)
                    }
                }
        }) {
            return Ok(None);
        }
        let signature = self.signatures.get(index).expect("the block has a signature");
        let format = crate::ss58::format(scope.view.store().chain().ss58_format());
        match encode(signature, self.last(), values, row, format, charge) {
            Ok(input) => Ok(Some((index, input))),
            Err(failure) => {
                let spec = spec_at(&scope.view, block, charge)?;
                Err(failure.context(format!("block {block} (spec {spec})")))
            }
        }
    }
    fn last(&self) -> &Signature {
        self.signatures.last().expect("the method is declared at the session block")
    }
    fn index(&self, view: &ReadView, block: u32) -> Result<usize> {
        let index = self.signatures.partition_point(|run| *run.blocks.end() < block);
        if self.signatures.get(index).is_some_and(|run| run.blocks.contains(&block)) {
            if let Some((through, error)) = &self.incompatible
                && block <= *through
            {
                return Err(DataFusionError::Shared(Arc::clone(error)));
            }
            return Ok(index);
        }
        if let Some((through, error)) = &self.unread
            && block <= *through
        {
            return Err(DataFusionError::Shared(Arc::clone(error)));
        }
        let (function, name) = &self.name;
        let kind = method_kind(*function);
        let at = storage::Rows::through(kind, block);
        let names = view.declared_names(kind, at..=at).map_err(error::external("calls"))?;
        let empty = if names.is_empty() { Some(function.kind()) } else { None };
        let name = TableReference::bare(format!("{} {name}", function.kind()));
        let spans = self.signatures.iter().map(|run| run.blocks.clone());
        Err(error::declared::absent(&name, block, empty, spans))
    }
}

fn absent(
    view: &ReadView,
    request: &Descriptor,
    block: u32,
    held: &Held,
    charge: &mut Charge,
) -> Result<DataFusionError> {
    match held {
        Held::Unread(_) | Held::Untyped(Some(_)) => error::declared::failed_post_state(
            view,
            block,
            request,
            request.function.kind(),
            held.reason(),
            charge,
        ),
        Held::Untyped(None) => {
            Ok(DataFusionError::Plan(format!("{request} has no runtime metadata at block {block}")))
        }
        Held::Typed { declared: _, retained: _ } => {
            unreachable!("the method has a declaration history")
        }
    }
}

fn spec_at(view: &ReadView, block: u32, charge: &mut Charge) -> Result<u32> {
    let mut scratch = charge.split(0);
    let Some(run) = view
        .post_state_runtime(block, &mut scratch)
        .map_err(error::external("call declarations"))?
    else {
        return Err(DataFusionError::Internal(format!("no runtime selected at block {block}")));
    };
    Ok(run.spec)
}

fn align_method<'tree>(
    target: (&ReadView, &Descriptor),
    declarations: &'tree [Signature],
    index: usize,
    charge: &mut Charge,
    inputs: &mut [Fold<'tree>],
    output: &mut Fold<'tree>,
) -> Result<()> {
    let first = declarations.first().expect("the method is declared at the session block");
    names(target, first, declarations, charge)?;
    for input in inputs {
        align(target, declarations, index, input, first.parameter(input.name())?, charge)?;
    }
    align(target, declarations, index, output, &first.method().output, charge)
}

fn names(
    target: (&ReadView, &Descriptor),
    first: &Signature,
    declarations: &[Signature],
    charge: &mut Charge,
) -> Result<()> {
    let (view, request) = target;
    let first_inputs = &first.method().inputs;
    for run in declarations.iter().take(2) {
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
            let old_spec = spec_at(view, *first.blocks.start(), charge)?;
            let new_spec = spec_at(view, *run.blocks.start(), charge)?;
            return Err(DataFusionError::Plan(format!(
                "cannot read {request} over blocks {} to {}: at block {} the parameter names \
                 change from {before:?} (spec {old_spec}) to {after:?} (spec {new_spec}), or are repeated",
                first.blocks.start(),
                declarations.last().expect("a call has a declaration").blocks.end(),
                run.blocks.start(),
            )));
        }
    }
    Ok(())
}

fn align<'tree>(
    target: (&ReadView, &Descriptor),
    signatures: &'tree [Signature],
    index: usize,
    column: &mut Fold<'tree>,
    tree: &'tree Tree,
    charge: &mut Charge,
) -> Result<()> {
    let (view, request) = target;
    let old = signatures.first().expect("the method has a declaration");
    let Some(Disagreement { before, after, member, left, right }) =
        column.push(index, &old.definition, tree, charge).map_err(declaration_error)?
    else {
        return Ok(());
    };
    let new = signatures.get(after - before).expect("the index names a signature");
    let last = signatures.last().expect("a call has a declaration");
    let old_spec = spec_at(view, *old.blocks.start(), charge)?;
    let new_spec = spec_at(view, *new.blocks.start(), charge)?;
    Err(storage::changed(
        &format!("{request}.{}", column.name()),
        &member,
        Some(&(*old.blocks.start()..=*last.blocks.end())),
        *new.blocks.start(),
        (old_spec, left),
        (new_spec, right),
    ))
}

fn encode(
    run: &Signature,
    last: &Signature,
    values: &[ColumnarValue],
    row: usize,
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
        let Some(input_value) = values.get(position) else {
            return Err(DataFusionError::Internal(format!(
                "no call argument at position {position}"
            )));
        };
        let mut workspace = charge.split(0);
        let domain = Shape::bound(name, tree, &mut workspace)
            .and_then(Shape::column)
            .map_err(declaration_error)?;
        let scalar;
        let value = match input_value {
            ColumnarValue::Scalar(value) => value,
            ColumnarValue::Array(column) => {
                scalar = ScalarValue::try_from_array(column, row)?;
                &scalar
            }
        };
        let bytes = encode_argument(&domain, value, format, &mut workspace)?;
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
    domain: &Column<()>,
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
    let Some(bytes) = domain
        .shape()
        .native_literal(value.as_ref(), 0, format, charge)
        .map_err(|error| declaration_error(error).context(format!("argument {name}")))?
    else {
        return Err(error::declared::argument(field));
    };
    Ok(bytes)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum InputShape {
    Ordinary,
    Account,
}

fn array(value: &ScalarValue, field: &Field, shape: InputShape) -> Result<ArrayRef> {
    if shape == InputShape::Account && relation::is_binary(&value.data_type()) {
        let fixed =
            Field::new(field.name(), arrow::datatypes::DataType::FixedSizeBinary(32), false);
        return relation::array(value, &fixed);
    }
    if let Some(text) = value.try_as_str()
        && let arrow::datatypes::DataType::FixedSizeBinary(width) = field.data_type()
    {
        let length = usize::try_from(*width).expect("fixed binary width is non-negative");
        let bytes = text.map(|hex| crate::ss58::fixed_hex(hex, length)).transpose()?;
        return ScalarValue::FixedSizeBinary(*width, bytes).to_array();
    }
    relation::call_array(value, field)
}

fn memory_error(error: MemoryError) -> DataFusionError {
    error::external("runtime call declarations")(StoreError::from(error))
}

fn declaration_error(error: AlignmentError) -> DataFusionError {
    match error {
        AlignmentError::Memory(error) => memory_error(error),
        AlignmentError::Schema(error) => {
            error::external("runtime call input")(SqlError::InvalidSchema(error))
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
        | AlignmentError::OutsideDomain => error::external("runtime call declarations")(error),
    }
}

#[cfg(test)]
mod tests;
