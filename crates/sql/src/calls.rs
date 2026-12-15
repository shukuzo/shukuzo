//! Call and event payloads are records of the fields of one declared arm.
use core::ops::{ControlFlow, RangeInclusive};
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{
    Array as _, ArrayRef, AsArray as _, BinaryViewArray, ListArray, StringViewBuilder, StructArray,
    UInt32Array,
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
use shukuzo_core::schema::alignment::{FieldMode, FieldOwner, Shape};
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
    program: (Program, Arc<FieldOwner>),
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
        let (selection, owner) = payload_type(resolved, charge)?
            .finish(mode(kind))
            .map_err(error::external("payload"))?;
        Self::compile(resolved, &selection.with_ss58(format), owner, charge)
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
        let (program, _owner) = &self.program;
        let mut decoder =
            program.decoder(rows.size_hint().0, charge).map_err(error::external("payload"))?;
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
        selection: &Selection,
        owner: Arc<FieldOwner>,
        charge: &mut Charge,
    ) -> Result<Self> {
        let (Definition::Call(arm) | Definition::Event(arm)) = resolved.definition.as_ref() else {
            return Err(DataFusionError::Internal(String::from("expected a call or event")));
        };
        let tree = Tree::Record(arm.root.fields.clone());
        let binding = resolved.bind(&tree, &arm.definitions).map_err(error::external("payload"))?;
        let program =
            Program::declared(&binding, selection, charge).map_err(error::external("payload"))?;
        Ok(Self { indices: arm.root.indices, program: (program, owner) })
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
        let mut scratch = charge.split(0);
        match self.read(view, kind, self.at, &mut scratch)? {
            Held::Typed { declared: Some((resolved, _)), retained: _ } => {
                let (selection, _) = payload_type(&resolved, &mut scratch)?
                    .finish(mode(kind))
                    .map_err(error::external("payload"))?;
                Ok(Arc::clone(selection.field()))
            }
            held @ (Held::Unread(_) | Held::Untyped(_)) => {
                Err(self.failure(view, self.at, &held, charge)?)
            }
            Held::Typed { declared: None, retained: _ } => Err(error::declared::absent(
                &self.name,
                self.at,
                self.rows(view, kind, charge)?
                    .typed(&(0..=self.at))
                    .filter(|(_, _, held)| {
                        matches!(held, Held::Typed { declared: Some(_), retained: _ })
                    })
                    .map(|(_, span, _)| span),
            )),
        }
    }

    fn failure(
        &self,
        view: &ReadView,
        block: u32,
        held: &Held,
        charge: &mut Charge,
    ) -> Result<DataFusionError> {
        error::declared::failed(
            view,
            block,
            &format!("{}", self.name),
            "a variant",
            held.reason(),
            charge,
        )
    }

    fn read(&self, view: &ReadView, kind: Kind, block: u32, charge: &mut Charge) -> Result<Held> {
        let mut rows = view
            .declaration_runs(
                kind,
                self.name.schema().expect("an arm has a pallet"),
                self.name.table(),
                &(block..=block),
                charge,
            )
            .map_err(error::external("declarations"))?;
        Ok(rows.pop().expect("a point has a declaration outcome").1)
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

fn payload_type(resolved: &Resolved, charge: &mut Charge) -> Result<Shape> {
    let (Definition::Call(arm) | Definition::Event(arm)) = resolved.definition.as_ref() else {
        unreachable!("only calls and events have a payload")
    };
    let tree = Tree::Record(arm.root.fields.clone());
    let binding = resolved.bind(&tree, &arm.definitions).map_err(error::external("payload"))?;
    Shape::bound("value", &binding, charge).map_err(error::external("payload"))
}

fn mode(kind: Kind) -> FieldMode {
    if kind == Kind::Call { FieldMode::Call } else { FieldMode::Public }
}

/// All runs decode into the declared type of the FROM item.
pub(crate) struct Runs {
    view: ReadView,
    arm: Arm,
    kind: Kind,
    aligned: Selection,
    owner: Arc<FieldOwner>,
    charge: Charge,
}

struct Active {
    blocks: RangeInclusive<u32>,
    payload: Payload,
}

impl Runs {
    pub(crate) fn try_new(
        view: &ReadView,
        kind: Kind,
        arm: &Arm,
        blocks: &RangeInclusive<u32>,
        charge: &mut Charge,
    ) -> Result<Self> {
        let mut scratch = charge.split(0);
        let Held::Typed { declared: Some((target, _)), retained: _ } =
            arm.read(view, kind, arm.at, &mut scratch)?
        else {
            unreachable!("the selected arm supplied the field")
        };
        let format = crate::ss58::format(view.store().chain().ss58_format());
        let mode = mode(kind);
        let selected_mode =
            if kind == Kind::Event && format.is_none() { FieldMode::WithoutSs58 } else { mode };
        let (aligned, owner) = payload_type(&target, &mut scratch)?
            .finish(selected_mode)
            .map_err(error::external("payload"))?;
        let selected = storage::runtime(view, arm.at, &mut scratch)?;
        let mut next = *blocks.start();
        let mut incompatible = None;
        // Bound: each earlier runtime ends before the selected runtime starts.
        loop {
            if next > *blocks.end() || next >= *selected.blocks.start() {
                break;
            }
            let mut working = charge.split(0);
            let earlier = storage::runtime(view, next, &mut working)?;
            let first = next;
            next = *earlier.blocks.end() + 1;
            let held = arm.read(view, kind, first, &mut working)?;
            let resolved = match held {
                Held::Typed { declared: Some((resolved, _)), retained: _ } => resolved,
                Held::Typed { declared: None, retained: _ } => continue,
                Held::Unread(_) | Held::Untyped(_) => {
                    return Err(arm.failure(view, first, &held, &mut working)?);
                }
            };
            let source = payload_type(&resolved, &mut working)?;
            let destination = payload_type(&target, &mut working)?;
            let member = match source.merge(destination).and_then(|shape| shape.finish(mode)) {
                Ok((merged, _)) if merged.field() == aligned.field() => continue,
                Ok(_) => Vec::new(),
                Err(failure) if failure.is_incompatible() => storage::member_path(failure, &[]),
                Err(failure) => return Err(error::external("payload")(failure)),
            };
            let before = payload_type(&resolved, &mut working)?;
            let after = payload_type(&target, &mut working)?;
            let (left, right) = Shape::describe_pair(&before, &after, &member, &mut working)
                .map_err(error::external("payload"))?;
            incompatible = Some(error::declared::payload(
                &arm.name,
                &member,
                *selected.blocks.start()..=arm.at,
                *earlier.blocks.end(),
                (earlier.spec, left),
                (selected.spec, right),
            ));
        }
        if let Some(failure) = incompatible {
            return Err(failure);
        }
        Ok(Self {
            view: view.clone(),
            arm: arm.clone(),
            kind,
            aligned: aligned.with_ss58(format),
            owner,
            charge: charge.split(0),
        })
    }

    pub(crate) fn indices(&self, block: u32) -> Result<Option<[u8; 2]>> {
        let mut scratch = self
            .charge
            .budget()
            .expect("the statement provides a budget")
            .charge(0)
            .map_err(error::external("events"))?;
        let held = self.arm.read(&self.view, self.kind, block, &mut scratch)?;
        let Held::Typed { declared: Some((resolved, _)), retained: _ } = held else {
            return Ok(None);
        };
        let Definition::Event(arm) = resolved.definition.as_ref() else {
            unreachable!("an event arm")
        };
        Ok(Some(arm.root.indices))
    }

    fn payload(&self, block: u32, charge: &mut Charge) -> Result<Option<Payload>> {
        let mut scratch = charge.split(0);
        let held = self.arm.read(&self.view, self.kind, block, &mut scratch)?;
        match held {
            Held::Typed { declared: Some((resolved, _)), retained: _ } => {
                Payload::compile(&resolved, &self.aligned, Arc::clone(&self.owner), &mut scratch)
                    .map(Some)
            }
            Held::Typed { declared: None, retained: _ } => Ok(None),
            Held::Unread(_) | Held::Untyped(_) => unreachable!("planning checked the arm"),
        }
    }

    fn events(
        &self,
        active: &mut Option<Active>,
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
            if !active.as_ref().is_some_and(|run| run.blocks.contains(&block)) {
                *active = None;
                let blocks = storage::runtime(&self.view, block, &mut window.split(0))?.blocks;
                let payload = self.payload(block, window)?.expect("an event selected by name");
                *active = Some(Active { blocks, payload });
            }
            let run = active.as_ref().expect("the run was opened");
            let mut end = start + 1;
            // Bound: stop at the next program change or the batch end.
            while end < numbers.len() && run.blocks.contains(&numbers.value(end)) {
                end += 1;
            }
            let rows = (start..end).map(|row| (numbers.value(row), encoded.value(row)));
            window.reserve(&mut parts, 1).map_err(error::external("events"))?;
            parts.push(run.payload.values(rows, None, errors, window)?);
            start = end;
        }
        concatenate(self.aligned.field(), &parts, window)
    }
}

/// Programs for the payloads printed under the current runtime.
struct Text {
    view: ReadView,
    kind: Kind,
    format: Option<Format>,
    blocks: Option<RangeInclusive<u32>>,
    programs: BTreeMap<String, BTreeMap<String, Payload>>,
}

impl Text {
    fn new(view: &ReadView, kind: Kind) -> Self {
        Self {
            view: view.clone(),
            kind,
            format: crate::ss58::format(view.store().chain().ss58_format()),
            blocks: None,
            programs: BTreeMap::new(),
        }
    }

    fn errors(&self, charge: &mut Charge) -> Errors {
        Errors::new(self.view.clone(), self.format, ResolutionPoint::Execution, charge.split(0))
    }

    fn events(
        &mut self,
        numbers: &UInt32Array,
        labels: &[ArrayRef],
        encoded: &BinaryViewArray,
        errors: &mut Errors,
        window: &mut Charge,
    ) -> Result<ArrayRef> {
        let [pallets, names] = labels else { unreachable!("both event labels") };
        let pallets = pallets.as_string_view();
        let names = names.as_string_view();
        let mut output = StringViewBuilder::with_capacity(numbers.len());
        for row in 0..numbers.len() {
            let block = numbers.value(row);
            let payload = self.program(block, pallets.value(row), names.value(row), window)?;
            let value = payload.values(
                [(block, encoded.value(row))],
                None,
                errors,
                &mut window.split(0),
            )?;
            let printed = export::value_text(value.as_ref(), 0)?;
            window.grow(size_of::<u128>() + printed.len()).map_err(error::external("events"))?;
            output.append_value(printed);
        }
        Ok(Arc::new(output.finish()))
    }

    fn program(
        &mut self,
        block: u32,
        pallet: &str,
        name: &str,
        charge: &mut Charge,
    ) -> Result<&Payload> {
        if !self.blocks.as_ref().is_some_and(|blocks| blocks.contains(&block)) {
            self.programs.clear();
            self.blocks = Some(storage::runtime(&self.view, block, &mut charge.split(0))?.blocks);
        }
        if !self.programs.contains_key(pallet) {
            let _ = self.programs.insert(String::from(pallet), BTreeMap::new());
        }
        let members = self.programs.get_mut(pallet).expect("the pallet has a program directory");
        if !members.contains_key(name) {
            let mut scratch = charge.split(0);
            let mut rows = self
                .view
                .declaration_runs(self.kind, pallet, name, &(block..=block), &mut scratch)
                .map_err(error::external("declarations"))?;
            let Some((_, Held::Typed { declared: Some((resolved, _)), retained: _ })) = rows.pop()
            else {
                return Err(DataFusionError::Execution(format!(
                    "no declaration of {pallet}.{name} at block {block}"
                )));
            };
            let payload = Payload::try_new(&resolved, self.format, &mut scratch)?;
            let _ = members.insert(String::from(name), payload);
        }
        Ok(members.get(name).expect("a program was bound at this block"))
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
    let mut charge = statement.declaration_charge()?;
    let mut inputs = vec![DataType::UInt32, DataType::BinaryView];
    let mut columns =
        vec![logical_expr::col("block"), Expr::Column(Column::new_unqualified(event.name()))];
    let output_type = match &typed {
        Some(runs) => runs.aligned.field().data_type().clone(),
        None => {
            inputs.extend([DataType::Utf8View, DataType::Utf8View]);
            columns.extend([logical_expr::col("pallet"), logical_expr::col("name")]);
            DataType::Utf8View
        }
    };
    let printer = Text::new(&statement.view, Kind::Event);
    let resolver = printer.errors(&mut charge);
    let state = parking_lot::Mutex::new((printer, None, resolver));
    let decode = logical_expr::create_udf(
        "event_value",
        inputs,
        output_type,
        Volatility::Immutable,
        Arc::new(move |args| {
            let arrays = ColumnarValue::values_to_arrays(args)?;
            let [numbers, values, labels @ ..] = arrays.as_slice() else {
                unreachable!("a block and an event")
            };
            let numbers = numbers.as_primitive::<UInt32Type>();
            let encoded = values.as_binary_view();
            let mut window = charge
                .budget()
                .expect("the statement provides a budget")
                .charge(0)
                .map_err(error::external("events"))?;
            let mut state = state.lock();
            let (text, active, errors) = &mut *state;
            let result = match &typed {
                Some(runs) => runs.events(active, numbers, encoded, errors, &mut window)?,
                None => text.events(numbers, labels, encoded, errors, &mut window)?,
            };
            Ok(ColumnarValue::Array(
                schema::output::array(&result, window).map_err(error::external("events"))?,
            ))
        }),
    );
    Ok(decode.call(columns).alias("value"))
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

pub(crate) struct Read {
    view: ReadView,
    typed: Option<Runs>,
    fields: Fields,
}

impl Read {
    pub(crate) fn try_new(
        statement: &Statement,
        arm: Option<&Arm>,
        blocks: &RangeInclusive<u32>,
        projection: &storage::Projection,
    ) -> Result<Self> {
        let mut charge = statement.declaration_charge()?;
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
                Some(runs) => Arc::clone(runs.aligned.field()),
                None => Arc::new(Field::new("value", DataType::Utf8View, false)),
            });
        }
        Ok(Self { view: statement.view.clone(), typed, fields: Fields::from(fields) })
    }

    pub(crate) fn field(&self) -> Field {
        Field::new("call", DataType::List(self.element()), true)
    }

    pub(crate) fn plan(&self, plan: LogicalPlan) -> Result<LogicalPlan> {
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
        LogicalPlanBuilder::from(plan)
            .filter(logical_expr::col("index").is_not_null())?
            .project([
                logical_expr::col("block"),
                logical_expr::col("timestamp"),
                logical_expr::col("index").alias("extrinsic"),
                expr_fn::get_field(logical_expr::col("value"), "address").alias("address"),
                expr_fn::get_field(logical_expr::col("value"), "call").alias("members"),
            ])?
            .unnest_column("members")?
            .project(columns)?
            .build()
    }

    fn element(&self) -> FieldRef {
        Arc::new(Field::new("item", DataType::Struct(self.fields.clone()), false))
    }
}

pub(crate) struct Source {
    read: Arc<Read>,
    walk: Walk,
    fields: Fields,
    body: Arc<storage::BodyDeclaration>,
    payload: Option<Payload>,
    text: Text,
    errors: Errors,
}

impl Source {
    pub(crate) fn open(
        read: &Arc<Read>,
        body: Arc<storage::BodyDeclaration>,
        fields: Fields,
        block: u32,
        charge: &mut Charge,
    ) -> Result<Self> {
        let walk = Walk::try_new(&body.resolved, charge)?;
        let payload = match &read.typed {
            Some(runs) => runs.payload(block, charge)?,
            None => None,
        };
        let mut text = Text::new(&read.view, Kind::Call);
        text.blocks = Some(body.blocks.clone());
        let errors = text.errors(charge);
        Ok(Self { read: Arc::clone(read), walk, fields, body, payload, text, errors })
    }

    pub(crate) fn wire(&self) -> Fields {
        let mut wire = Vec::with_capacity(self.fields.len());
        for field in &self.fields {
            if field.name() == "call" {
                let encoded = Field::new("encoded", DataType::BinaryView, true);
                let call = Field::new("call", DataType::Struct(Fields::from(vec![encoded])), true);
                wire.push(Arc::new(call));
            } else {
                wire.push(Arc::clone(field));
            }
        }
        Fields::from(wire)
    }

    pub(crate) fn expand(
        &mut self,
        blocks: &[u32],
        array: &ArrayRef,
        charge: &mut Charge,
    ) -> Result<ArrayRef> {
        let body = array.as_struct();
        let (index, _) = body.fields().find("call").expect("the envelope projects calls");
        let encoded = body
            .column(index)
            .as_struct()
            .column_by_name("encoded")
            .expect("a wire call has encoded bytes")
            .as_binary_view();
        let calls = self.members(blocks, encoded, charge)?;
        let mut columns = Vec::from(body.columns());
        *columns.get_mut(index).expect("every struct field has a column") = calls;
        Ok(Arc::new(StructArray::try_new(self.fields.clone(), columns, body.nulls().cloned())?))
    }

    fn members(
        &mut self,
        blocks: &[u32],
        calls: &BinaryViewArray,
        charge: &mut Charge,
    ) -> Result<ArrayRef> {
        let mut offsets = Vec::with_capacity(blocks.len());
        let mut result = Expanded::new(&self.read.fields);
        // reason: the decoder emits one call slot for each body row.
        for (&block, value) in blocks.iter().zip(calls.iter()) {
            let Some(encoded) = value else {
                offsets.push(0);
                continue;
            };
            let start = result.positions.len();
            if self.read.typed.is_some() && self.payload.is_none() {
                offsets.push(0);
                continue;
            }
            self.walk.rows(block, encoded, &mut charge.split(0), |members| {
                match &self.payload {
                    Some(payload) => {
                        result.typed(payload, block, encoded, members, &mut self.errors, charge)
                    }
                    None => result.text(
                        &self.body.resolved,
                        block,
                        &(encoded, members),
                        &mut self.text,
                        &mut self.errors,
                        charge,
                    ),
                }
            })?;
            offsets.push(result.positions.len() - start);
        }
        let columns = result.finish(self.read.typed.as_ref(), charge)?;
        let members = StructArray::try_new(self.read.fields.clone(), columns, None)?;
        Ok(Arc::new(ListArray::try_new(
            self.read.element(),
            OffsetBuffer::from_lengths(offsets),
            Arc::new(members),
            None,
        )?))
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
        source: &Resolved,
        block: u32,
        row: &(&[u8], &[ScannedMember]),
        text: &mut Text,
        errors: &mut Errors,
        charge: &mut Charge,
    ) -> Result<()> {
        let (encoded, members) = *row;
        let wire = source.outer(OuterEnum::Call).map_err(error::external("calls"))?;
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
                columns.push(concatenate(runs.aligned.field(), &self.parts, charge)?)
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
