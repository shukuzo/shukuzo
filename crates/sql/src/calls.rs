//! Call and event payloads are records of the fields of one declared arm.
use core::ops::{ControlFlow, RangeInclusive};
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{
    ArrayRef, AsArray as _, BinaryViewArray, ListArray, StringViewBuilder, StructArray, UInt32Array,
};
use arrow::buffer::OffsetBuffer;
use arrow::datatypes::{DataType, Field, FieldRef, Fields, Schema, SchemaRef, UInt32Type};
use datafusion::common::{Column, DataFusionError, Result, TableReference};
use datafusion::functions::core::expr_fn;
use datafusion::logical_expr::{
    self, ColumnarValue, Expr, LogicalPlan, LogicalPlanBuilder, Volatility,
};
use shukuzo_core::decode::program::{Program, ScannedMember, Selection};
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::OuterEnum;
use shukuzo_core::schema::alignment::{AlignmentError, Declaration, Domain, FieldOwner};
use shukuzo_core::schema::declaration::Tree;
use shukuzo_core::ss58::Format;
use shukuzo_store::code::declared::{Definition, Held, Kind, Resolved};
use shukuzo_store::{ReadView, schema};

use crate::errors::{Errors, ResolutionPoint};
use crate::tables::Statement;
use crate::{error, export, storage};

/// The outer call type reports itself at the root and wherever the runtime nests it.
pub(crate) struct Walk(Program);

impl Walk {
    pub(crate) fn try_new(resolved: &Resolved, charge: &mut Charge) -> Result<Self> {
        let source = resolved.bind(&Tree::OuterCall, &[]).map_err(error::external("calls"))?;
        let field = Arc::new(Field::new("call", DataType::Null, true));
        Program::reporting(
            &source,
            &Selection::new(field),
            |site| Ok(if matches!(site.tree, Tree::OuterCall) { Some(0) } else { None }),
            charge,
        )
        .map(Self)
        .map_err(error::external("calls"))
    }

    /// Each position is the report's index before any filtering by pallet or name.
    pub(crate) fn rows<T, F: FnMut(&[ScannedMember]) -> Result<T>>(
        &self,
        block: u32,
        bytes: &[u8],
        charge: &mut Charge,
        mut read: F,
    ) -> Result<T> {
        let mut input = bytes;
        let result = self
            .0
            .scan_members(&mut input, 1, charge, |_, value, members| {
                if value.len() != bytes.len() {
                    return ControlFlow::Break(Err(DataFusionError::Execution(format!(
                        "call at block {block} leaves {} undecoded bytes",
                        bytes.len() - value.len()
                    ))));
                }
                ControlFlow::Break(read(members))
            })
            .map_err(|failure| {
                error::external("calls")(failure).context(format!("block {block}"))
            })?;
        let ControlFlow::Break(rows) = result else { unreachable!("one call was scanned") };
        rows
    }
}

/// One run of an arm. Its indices can change at the next declaration of the same name.
pub(crate) struct Payload {
    indices: [u8; 2],
    program: Program,
    owner: Arc<FieldOwner>,
}

impl Payload {
    pub(crate) fn try_new(
        resolved: &Resolved,
        format: Option<Format>,
        charge: &mut Charge,
    ) -> Result<Self> {
        let kind = if matches!(resolved.definition.as_ref(), Definition::Call(_)) {
            Kind::Call
        } else {
            Kind::Event
        };
        let declaration = payload_type(resolved, charge)?;
        let domain = domain(kind, &[declaration], charge).map_err(error::external("payload"))?;
        Self::compile(resolved, &domain, format, charge)
    }

    pub(crate) fn field(&self) -> (FieldRef, Arc<FieldOwner>) {
        (Arc::clone(self.program.field()), Arc::clone(&self.owner))
    }

    pub(crate) fn select(
        &self,
        block: u32,
        bytes: &[u8],
        members: &[ScannedMember],
        errors: &mut Errors,
        charge: &mut Charge,
    ) -> Result<(UInt32Array, ArrayRef)> {
        let mut positions = Vec::new();
        charge.reserve(&mut positions, members.len()).map_err(error::external("calls"))?;
        let selected = members.iter().enumerate().filter_map(|(index, member)| {
            self.selected(bytes, member, index, &mut positions).map(|value| (block, value))
        });
        let values = self.values(selected, Some(&(bytes, members)), errors, charge)?;
        Ok((UInt32Array::from(positions), values))
    }

    /// Each slice contains one whole occurrence including the pallet and arm discriminants.
    pub(crate) fn values<'input, I: IntoIterator<Item = (u32, &'input [u8])>>(
        &self,
        rows: I,
        calls: Option<&(&[u8], &[ScannedMember])>,
        errors: &mut Errors,
        charge: &mut Charge,
    ) -> Result<ArrayRef> {
        let rows = rows.into_iter();
        let mut decoder =
            self.program.decoder(rows.size_hint().0, charge).map_err(error::external("payload"))?;
        for (block, input) in rows {
            let Some(payload) = input.strip_prefix(&self.indices) else {
                return Err(DataFusionError::Execution(format!(
                    "payload at block {block} does not start with the declared indices {:?}",
                    self.indices
                )));
            };
            let resolver = Some((block, errors.as_resolver()));
            let (next, rest) = match calls {
                Some((origin, reports)) => {
                    decoder.append_call(payload, origin, reports, resolver, charge)
                }
                None => decoder.append_with(payload, resolver, charge),
            }
            .map_err(|failure| {
                error::external("payload")(failure).context(format!("block {block}"))
            })?;
            if !rest.is_empty() {
                return Err(DataFusionError::Execution(format!(
                    "payload at block {block} leaves {} undecoded bytes",
                    rest.len()
                )));
            }
            decoder = next;
        }
        let column = decoder.finish(charge).map_err(error::external("payload"))?;
        Ok(Arc::clone(column.value()))
    }

    fn compile(
        resolved: &Resolved,
        domain: &Domain,
        format: Option<Format>,
        charge: &mut Charge,
    ) -> Result<Self> {
        let (Definition::Call(arm) | Definition::Event(arm)) = resolved.definition.as_ref() else {
            return Err(DataFusionError::Internal(String::from("expected a call or event")));
        };
        let tree = Tree::Record(arm.root.fields.clone());
        let binding = resolved.bind(&tree, &arm.definitions).map_err(error::external("payload"))?;
        let selection = domain.selection().with_ss58(format);
        let program =
            Program::declared(&binding, &selection, charge).map_err(error::external("payload"))?;
        let (_, owner) = domain.field_with_owner();
        Ok(Self { indices: arm.root.indices, program, owner })
    }

    fn selected<'input>(
        &self,
        bytes: &'input [u8],
        member: &ScannedMember,
        index: usize,
        positions: &mut Vec<u32>,
    ) -> Option<&'input [u8]> {
        let value = bytes.get(member.range().clone()).expect("a report is part of its call");
        if !value.starts_with(&self.indices) {
            return None;
        }
        positions.push(u32::try_from(index).expect("a call has at least two bytes"));
        Some(value)
    }
}

/// The selected arm of a relation, in the runtime of its FROM item.
#[derive(Debug, Clone)]
pub(crate) struct Arm {
    pub name: TableReference,
    pub at: u32,
}

impl Arm {
    pub(crate) fn field(
        &self,
        view: &ReadView,
        kind: Kind,
        charge: &mut Charge,
    ) -> Result<FieldRef> {
        let rows = self.rows(view, kind, charge)?;
        let selected = self.at..=self.at;
        match rows.typed(&selected).next_back() {
            Some((_, _, Held::Typed { declared: Some((resolved, _)), retained: _ })) => {
                let declaration = payload_type(resolved, charge)?;
                Ok(Arc::clone(
                    domain(kind, &[declaration], charge)
                        .map_err(error::external("payload"))?
                        .field(),
                ))
            }
            Some((_, _, held @ (Held::Unread(_) | Held::Untyped(_)))) => {
                Err(error::declared::failed(
                    view,
                    self.at,
                    &format!("{}", self.name),
                    "a variant",
                    held.reason(),
                    charge,
                )?)
            }
            _ => Err(error::declared::absent(
                &self.name,
                self.at,
                rows.typed(&(0..=self.at))
                    .filter(|(_, _, held)| {
                        matches!(held, Held::Typed { declared: Some(_), retained: _ })
                    })
                    .map(|(_, span, _)| span),
            )),
        }
    }

    fn rows(
        &self,
        view: &ReadView,
        kind: Kind,
        charge: &mut Charge,
    ) -> Result<storage::Rows<Held>> {
        storage::Rows::read(
            view,
            kind,
            self.name.schema().expect("an arm has a pallet"),
            self.name.table(),
            self.at,
            charge,
        )
    }
}

fn payload_type(resolved: &Resolved, charge: &mut Charge) -> Result<Declaration> {
    let (Definition::Call(arm) | Definition::Event(arm)) = resolved.definition.as_ref() else {
        unreachable!("only calls and events have a payload")
    };
    let tree = Tree::Record(arm.root.fields.clone());
    let binding = resolved.bind(&tree, &arm.definitions).map_err(error::external("payload"))?;
    Declaration::bound("value", binding, charge).map_err(error::external("payload"))
}

fn domain(
    kind: Kind,
    types: &[Declaration],
    charge: &mut Charge,
) -> Result<Domain, AlignmentError> {
    if kind == Kind::Call {
        Domain::call(types, charge)
    } else {
        Domain::new_charged(types, charge)
    }
}

/// Only the runs the item reads, aligned to the declaration at its selected block.
pub(crate) struct Runs {
    field: FieldRef,
    programs: Vec<(RangeInclusive<u32>, Payload)>,
}

impl Runs {
    pub(crate) fn try_new(
        view: &ReadView,
        kind: Kind,
        arm: &Arm,
        blocks: &RangeInclusive<u32>,
        charge: &mut Charge,
    ) -> Result<Self> {
        let rows = arm.rows(view, kind, charge)?;
        let mut runs = Vec::new();
        for (index, span, held) in rows.typed(&(*blocks.start()..=arm.at)) {
            if span.start() > blocks.end() && !span.contains(&arm.at) {
                continue;
            }
            match held {
                Held::Typed { declared: Some((resolved, code)), retained: _ } => {
                    runs.push((rows.interval(index), resolved, code));
                }
                Held::Typed { declared: None, retained: _ } => {}
                Held::Unread(_) | Held::Untyped(_) => {
                    return Err(error::declared::failed(
                        view,
                        *span.start(),
                        &format!("{}", arm.name),
                        "a variant",
                        held.reason(),
                        charge,
                    )?);
                }
            }
        }
        let (target, earlier) = runs.split_last().expect("a declared arm at the selected block");
        let mut selected = payload_type(target.1, charge)?;
        let aligned = domain(kind, core::slice::from_ref(&selected), charge)
            .map_err(error::external("payload"))?;
        for (span, resolved, code) in earlier.iter().rev() {
            let pair = [payload_type(resolved, charge)?, selected];
            let member = match domain(kind, &pair, charge) {
                Ok(merged) if merged.field() == aligned.field() => {
                    [_, selected] = pair;
                    continue;
                }
                Ok(_) => Vec::new(),
                Err(failure) if failure.is_incompatible() => {
                    let Some(change) = storage::disagreement(&pair, &[], charge)? else {
                        return Err(error::external("payload")(failure));
                    };
                    change.member
                }
                Err(failure) => return Err(error::external("payload")(failure)),
            };
            let [first_spec, last_spec] = [*code, target.2].map(|code| {
                view.store()
                    .runtime_version(code)
                    .map_err(error::external("payload"))
                    .map(|runtime| runtime.spec_version)
            });
            let [before, after] = &pair;
            let (left, right) = Declaration::describe_pair(before, after, &member, charge)
                .map_err(error::external("payload"))?;
            return Err(error::declared::payload(
                &arm.name,
                &member,
                *target.0.start()..=arm.at,
                *span.end(),
                (first_spec?, left),
                (last_spec?, right),
            ));
        }
        let format = crate::ss58::format(view.store().chain().ss58_format());
        let mut programs = Vec::new();
        for (span, resolved, _) in runs {
            let payload = Payload::compile(resolved, &aligned, format, charge)?;
            programs.push((span, payload));
        }
        let field = programs.last().expect("a declared arm at the selected block").1.field().0;
        Ok(Self { field, programs })
    }

    pub(crate) fn indices(&self, block: u32) -> Option<[u8; 2]> {
        self.at(block).map(|program| program.indices)
    }

    fn events(
        &self,
        numbers: &UInt32Array,
        encoded: &BinaryViewArray,
        errors: &mut Errors,
        window: &mut Charge,
    ) -> Result<ArrayRef> {
        let mut parts = Vec::new();
        let mut start = 0;
        // Bound: consume one nonempty run of the input batch per pass.
        while start < numbers.len() {
            let block = numbers.value(start);
            let payload = self.at(block).expect("the event was selected by its declared name");
            let mut end = start + 1;
            // Bound: stop at the next program change or the batch end.
            while end < numbers.len()
                && self.at(numbers.value(end)).is_some_and(|next| core::ptr::eq(next, payload))
            {
                end += 1;
            }
            let rows = (start..end).map(|row| (numbers.value(row), encoded.value(row)));
            window.reserve(&mut parts, 1).map_err(error::external("events"))?;
            parts.push(payload.values(rows, None, errors, window)?);
            start = end;
        }
        concatenate(&self.field, &parts, window)
    }

    fn at(&self, block: u32) -> Option<&Payload> {
        let index = self.programs.partition_point(|(span, _)| *span.end() < block);
        self.programs
            .get(index)
            .filter(|(span, _)| span.contains(&block))
            .map(|(_, payload)| payload)
    }
}

/// Programs for the payloads actually printed in one batch.
struct Text<'view> {
    view: &'view ReadView,
    kind: Kind,
    format: Option<Format>,
    programs: BTreeMap<String, BTreeMap<String, (RangeInclusive<u32>, Payload)>>,
}

impl<'view> Text<'view> {
    fn new(view: &'view ReadView, kind: Kind) -> Self {
        Self {
            view,
            kind,
            format: crate::ss58::format(view.store().chain().ss58_format()),
            programs: BTreeMap::new(),
        }
    }

    fn program(
        &mut self,
        block: u32,
        pallet: &str,
        name: &str,
        charge: &mut Charge,
    ) -> Result<&Payload> {
        if !self.programs.contains_key(pallet) {
            let _ = self.programs.insert(String::from(pallet), BTreeMap::new());
        }
        let members = self.programs.get_mut(pallet).expect("the pallet has a program directory");
        if !members.get(name).is_some_and(|(blocks, _)| blocks.contains(&block)) {
            let rows = storage::Rows::read(self.view, self.kind, pallet, name, block, charge)?;
            let selected = block..=block;
            let Some((_, span, Held::Typed { declared: Some((resolved, _)), retained: _ })) =
                rows.typed(&selected).next_back()
            else {
                return Err(DataFusionError::Execution(format!(
                    "no declaration of {pallet}.{name} at block {block}"
                )));
            };
            let payload = Payload::try_new(resolved, self.format, charge)?;
            let _ = members.insert(String::from(name), (span, payload));
        }
        Ok(&members.get(name).expect("a program was bound at this block").1)
    }
}

fn concatenate(field: &FieldRef, parts: &[ArrayRef], charge: &mut Charge) -> Result<ArrayRef> {
    match parts {
        [] => Ok(arrow::array::new_empty_array(field.data_type())),
        [only] => Ok(Arc::clone(only)),
        _ => {
            let arrays: Vec<_> = parts.iter().map(AsRef::as_ref).collect();
            charge
                .grow(arrays.iter().map(|array| array.get_buffer_memory_size()).sum())
                .map_err(error::external("payload"))?;
            Ok(arrow::compute::concat(&arrays)?)
        }
    }
}

pub(crate) fn event_values(
    statement: &Statement,
    typed: Option<Runs>,
    event: &FieldRef,
) -> Result<Expr> {
    let charge = statement.declaration_charge()?;
    let output_type = match &typed {
        Some(runs) => runs.field.data_type().clone(),
        None => DataType::Utf8View,
    };
    let view = statement.view.clone();
    let decode = logical_expr::create_udf(
        "event_value",
        vec![DataType::UInt32, event.data_type().clone()],
        output_type,
        Volatility::Immutable,
        Arc::new(move |args| {
            let arrays = ColumnarValue::values_to_arrays(args)?;
            let [numbers, values] = arrays.as_slice() else { unreachable!("a block and an event") };
            let numbers = numbers.as_primitive::<UInt32Type>();
            let values = values.as_struct();
            let encoded = values
                .column_by_name("encoded")
                .expect("the event contains its outer labels and bytes")
                .as_binary_view();
            let mut window = charge
                .budget()
                .expect("the statement provides a budget")
                .charge(0)
                .map_err(error::external("events"))?;
            let mut text = Text::new(&view, Kind::Event);
            let mut errors =
                Errors::new(view.clone(), text.format, ResolutionPoint::Execution, window.split(0));
            let result = match &typed {
                Some(runs) => runs.events(numbers, encoded, &mut errors, &mut window)?,
                None => {
                    let pallets = values
                        .column_by_name("pallet")
                        .expect("the event contains its outer labels and bytes")
                        .as_string_view();
                    let names = values
                        .column_by_name("name")
                        .expect("the event contains its outer labels and bytes")
                        .as_string_view();
                    let mut output = StringViewBuilder::with_capacity(numbers.len());
                    for row in 0..numbers.len() {
                        let block = numbers.value(row);
                        let payload =
                            text.program(block, pallets.value(row), names.value(row), &mut window)?;
                        let value = payload.values(
                            [(block, encoded.value(row))],
                            None,
                            &mut errors,
                            &mut window.split(0),
                        )?;
                        let printed = export::value_text(value.as_ref(), 0)?;
                        window
                            .grow(size_of::<u128>() + printed.len())
                            .map_err(error::external("events"))?;
                        output.append_value(printed);
                    }
                    Arc::new(output.finish())
                }
            };
            Ok(ColumnarValue::Array(
                schema::output::array(&result, window).map_err(error::external("events"))?,
            ))
        }),
    );
    Ok(decode
        .call(vec![logical_expr::col("block"), Expr::Column(Column::new_unqualified(event.name()))])
        .alias("value"))
}

/// The envelope supplies the signer; only the call tree multiplies rows.
pub(crate) fn fields(
    view: &ReadView,
    at: u32,
    arm: Option<&Arm>,
    charge: &mut Charge,
) -> Result<SchemaRef> {
    let body = storage::body_fields(view, at, charge)?;
    let DataType::Struct(members) = body.field_with_name("value")?.data_type() else {
        unreachable!("the envelope is a struct")
    };
    let (_, address) = members.find("address").expect("the envelope has an address");
    let mut fields = Vec::from(
        ["block", "extrinsic", "call"]
            .map(|label| Arc::new(Field::new(label, DataType::UInt32, label != "block"))),
    );
    fields.push(Arc::clone(address));
    if let Some(arm) = arm {
        fields.push(arm.field(view, Kind::Call, charge)?);
    } else {
        fields.extend(
            ["pallet", "name", "value"]
                .map(|label| Arc::new(Field::new(label, DataType::Utf8View, true))),
        );
    }
    Ok(crate::block::time::fields(&crate::table::views(&Arc::new(Schema::new(fields)))))
}

struct Source {
    first: u32,
    walk: Walk,
    resolved: Arc<Resolved>,
}

const _: () = assert!(size_of::<Source>() <= 1024, "one scan program per runtime declaration");

pub(crate) struct Read {
    sources: Vec<Source>,
    typed: Option<Runs>,
    view: ReadView,
    fields: Fields,
    charge: Charge,
}

impl Read {
    pub(crate) fn try_new(
        statement: &Statement,
        declarations: &[storage::BodyDeclaration],
        arm: Option<&Arm>,
        blocks: &RangeInclusive<u32>,
        projection: &storage::Projection,
    ) -> Result<Self> {
        let mut charge = statement.declaration_charge()?;
        let mut sources = Vec::new();
        charge.reserve(&mut sources, declarations.len()).map_err(error::external("calls"))?;
        for declaration in declarations {
            sources.push(Source {
                first: declaration.first,
                walk: Walk::try_new(&declaration.resolved, &mut charge)?,
                resolved: Arc::clone(&declaration.resolved),
            });
        }
        let typed = arm
            .map(|name| Runs::try_new(&statement.view, Kind::Call, name, blocks, &mut charge))
            .transpose()?;
        let mut fields = vec![Arc::new(Field::new("call", DataType::UInt32, false))];
        if typed.is_none() {
            fields.extend(
                ["pallet", "name"]
                    .map(|label| Arc::new(Field::new(label, DataType::Utf8View, false))),
            );
        }
        if projection.uses("value") {
            fields.push(match &typed {
                Some(runs) => Arc::clone(&runs.field),
                None => Arc::new(Field::new("value", DataType::Utf8View, false)),
            });
        }
        Ok(Self {
            sources,
            typed,
            view: statement.view.clone(),
            fields: Fields::from(fields),
            charge,
        })
    }

    pub(crate) fn plan(self, plan: LogicalPlan) -> Result<LogicalPlan> {
        let element = Arc::new(Field::new("item", DataType::Struct(self.fields.clone()), false));
        let mut columns = vec![
            logical_expr::col("block"),
            logical_expr::col("timestamp"),
            logical_expr::col("extrinsic"),
            logical_expr::col("address"),
        ];
        for field in &self.fields {
            columns.push(
                expr_fn::get_field(logical_expr::col("members"), field.name()).alias(field.name()),
            );
        }
        let call =
            expr_fn::get_field(expr_fn::get_field(logical_expr::col("value"), "call"), "encoded");
        let expand = logical_expr::create_udf(
            "call_tree",
            vec![DataType::UInt32, DataType::BinaryView],
            DataType::List(Arc::clone(&element)),
            Volatility::Immutable,
            Arc::new(move |args| {
                let arrays = ColumnarValue::values_to_arrays(args)?;
                let [numbers, encoded] = arrays.as_slice() else {
                    unreachable!("a block and a call")
                };
                self.expand(
                    numbers.as_primitive::<UInt32Type>(),
                    encoded.as_binary_view(),
                    &element,
                )
            }),
        );
        LogicalPlanBuilder::from(plan)
            .filter(logical_expr::col("index").is_not_null())?
            .project([
                logical_expr::col("block"),
                logical_expr::col("timestamp"),
                logical_expr::col("index").alias("extrinsic"),
                expr_fn::get_field(logical_expr::col("value"), "address").alias("address"),
                expand.call(vec![logical_expr::col("block"), call]).alias("members"),
            ])?
            .unnest_column("members")?
            .project(columns)?
            .build()
    }

    fn expand(
        &self,
        blocks: &UInt32Array,
        encoded: &BinaryViewArray,
        element: &FieldRef,
    ) -> Result<ColumnarValue> {
        let mut charge = self
            .charge
            .budget()
            .expect("the statement provides a budget")
            .charge(0)
            .map_err(error::external("calls"))?;
        let mut text = Text::new(&self.view, Kind::Call);
        let mut errors = Errors::new(
            self.view.clone(),
            text.format,
            ResolutionPoint::Execution,
            charge.split(0),
        );
        let mut offsets = Vec::with_capacity(blocks.len());
        let mut result = Expanded::new(&self.fields);
        for row in 0..blocks.len() {
            let block = blocks.value(row);
            let encoded = encoded.value(row);
            let run = self.sources.partition_point(|source| source.first <= block);
            let source = self
                .sources
                .get(..run)
                .and_then(|prior| prior.last())
                .expect("the body belongs to a selected declaration");
            let start = result.positions.len();
            let payload = self.typed.as_ref().and_then(|runs| runs.at(block));
            if self.typed.is_some() && payload.is_none() {
                offsets.push(0);
                continue;
            }
            source.walk.rows(block, encoded, &mut charge.split(0), |members| match payload {
                Some(payload) => {
                    result.typed(payload, block, encoded, members, &mut errors, &mut charge)
                }
                None => result.text(
                    source,
                    block,
                    &(encoded, members),
                    &mut text,
                    &mut errors,
                    &mut charge,
                ),
            })?;
            offsets.push(result.positions.len() - start);
        }
        let columns = result.finish(self.typed.as_ref(), &mut charge)?;
        let members = StructArray::try_new(self.fields.clone(), columns, None)?;
        let list: ArrayRef = Arc::new(ListArray::try_new(
            Arc::clone(element),
            OffsetBuffer::from_lengths(offsets),
            Arc::new(members),
            None,
        )?);
        Ok(ColumnarValue::Array(
            schema::output::array(&list, charge).map_err(error::external("calls"))?,
        ))
    }
}

struct Expanded {
    values: bool,
    positions: Vec<u32>,
    pallets: StringViewBuilder,
    names: StringViewBuilder,
    output: StringViewBuilder,
    parts: Vec<ArrayRef>,
}

impl Expanded {
    fn new(fields: &Fields) -> Self {
        Self {
            values: fields.find("value").is_some(),
            positions: Vec::new(),
            pallets: StringViewBuilder::new(),
            names: StringViewBuilder::new(),
            output: StringViewBuilder::new(),
            parts: Vec::new(),
        }
    }

    fn typed(
        &mut self,
        payload: &Payload,
        block: u32,
        encoded: &[u8],
        members: &[ScannedMember],
        errors: &mut Errors,
        charge: &mut Charge,
    ) -> Result<()> {
        charge.reserve(&mut self.positions, members.len()).map_err(error::external("calls"))?;
        if self.values {
            let (indices, part) = payload.select(block, encoded, members, errors, charge)?;
            self.positions.extend_from_slice(indices.values());
            charge.reserve(&mut self.parts, 1).map_err(error::external("calls"))?;
            self.parts.push(part);
        } else {
            for (position, member) in members.iter().enumerate() {
                let _ = payload.selected(encoded, member, position, &mut self.positions);
            }
        }
        Ok(())
    }

    fn text(
        &mut self,
        source: &Source,
        block: u32,
        row: &(&[u8], &[ScannedMember]),
        text: &mut Text<'_>,
        errors: &mut Errors,
        charge: &mut Charge,
    ) -> Result<()> {
        let (encoded, members) = *row;
        let wire = source.resolved.outer(OuterEnum::Call).map_err(error::external("calls"))?;
        charge
            .grow(members.len() * (2 * size_of::<u128>() + size_of::<u32>()))
            .map_err(error::external("calls"))?;
        for (position, member) in members.iter().enumerate() {
            let bytes =
                encoded.get(member.range().clone()).expect("the call report is in this extrinsic");
            let [pallet_index, arm_index, ..] = bytes else {
                unreachable!("a call has two discriminants")
            };
            let pallet = wire
                .pallets()
                .and_then(|arms| arms.choices().find(|arm| arm.index == *pallet_index))
                .expect("a scanned call has a pallet");
            let name = wire
                .wrapped(pallet)
                .and_then(|arms| arms.choices().find(|arm| arm.index == *arm_index))
                .expect("a scanned call has a name");
            self.positions.push(u32::try_from(position).expect("one position per encoded call"));
            self.pallets.append_value(pallet.name);
            self.names.append_value(name.name);
            if self.values {
                let payload = text.program(block, pallet.name, name.name, charge)?;
                let column = payload.values(
                    [(block, bytes)],
                    Some(&(encoded, members)),
                    errors,
                    &mut charge.split(0),
                )?;
                let printed = export::value_text(column.as_ref(), 0)?;
                charge.grow(size_of::<u128>() + printed.len()).map_err(error::external("calls"))?;
                self.output.append_value(printed);
            }
        }

        Ok(())
    }

    fn finish(mut self, typed: Option<&Runs>, charge: &mut Charge) -> Result<Vec<ArrayRef>> {
        let mut columns: Vec<ArrayRef> = vec![Arc::new(UInt32Array::from(self.positions))];
        match typed {
            Some(runs) if self.values => {
                columns.push(concatenate(&runs.field, &self.parts, charge)?)
            }
            Some(_) => {}
            None => {
                columns.push(Arc::new(self.pallets.finish()));
                columns.push(Arc::new(self.names.finish()));
                if self.values {
                    columns.push(Arc::new(self.output.finish()));
                }
            }
        }
        Ok(columns)
    }
}
