//! Call and event payloads are records of the fields of one declared arm.
use core::ops::RangeInclusive;
use std::sync::Arc;

use arrow::array::{
    Array as _, ArrayRef, AsArray as _, BinaryViewArray, BinaryViewBuilder, ByteView,
    StringViewBuilder, UInt32Array,
};
use arrow::datatypes::{DataType, Field, FieldRef, Fields, Schema, SchemaRef};
use datafusion::common::{DataFusionError, Result, TableReference};
use datafusion::logical_expr::{Expr, Operator};
use either::Either;
use shukuzo_core::decode::program::declared::{Binding, Selection};
use shukuzo_core::decode::program::{Program, ScannedMember};
use shukuzo_core::extrinsic::table::CallWalk;
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::alignment::{FieldMode, FieldOwner, Shape};
use shukuzo_core::schema::declaration::{Tree, Wire};
use shukuzo_store::code::declared::{Definition, Held, Kind, Unread};
use shukuzo_store::import::Direction;
use shukuzo_store::{ReadView, code};

use crate::errors::{Errors, ResolutionPoint};
use crate::predicate::Predicate;
use crate::tables::Statement;
use crate::{error, storage};

/// One run of an arm. Its indices can change at the next declaration of the same name.
pub(crate) struct Payload {
    indices: [u8; 2],
    program: (Program, Arc<FieldOwner>),
}

impl Payload {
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
        view: &ReadView,
        block: u32,
        definition: &Definition,
        selection: &Selection,
        owner: Arc<FieldOwner>,
        charge: &mut Charge,
    ) -> Result<Self> {
        let (Definition::Call(arm) | Definition::Event(arm)) = definition else {
            return Err(DataFusionError::Internal(String::from("expected a call or event")));
        };
        let tree = Tree::Record(arm.root.fields.clone());
        let mut scratch = charge.split(0);
        let (_, loaded) = storage::outers(
            view,
            code::state(block).0,
            &[&tree],
            &arm.definitions,
            "payload",
            &mut scratch,
        )?;
        let binding = Binding {
            tree: &tree,
            definitions: &arm.definitions,
            outer: loaded.each_ref().map(Option::as_ref),
        };
        let program =
            Program::declared(&binding, selection, charge).map_err(error::external("payload"))?;
        Ok(Self { indices: arm.root.indices, program: (program, owner) })
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Selected {
    All,
    Arm([u8; 2]),
    Absent,
}

impl Selected {
    pub(crate) fn matches(self, value: &[u8]) -> bool {
        match self {
            Self::All => true,
            Self::Arm(tags) => value.starts_with(&tags),
            Self::Absent => false,
        }
    }
}

/// Two text equalities on a general calls or events scan.
#[derive(Debug, Clone)]
pub(crate) struct Name {
    pallet: Arc<str>,
    variant: Arc<str>,
}

impl Name {
    pub(crate) fn parse<'filter, I: Iterator<Item = &'filter Expr> + Clone>(
        filters: I,
    ) -> Option<Self> {
        let pallet = filters.clone().filter_map(|filter| equality(filter, "pallet")).next()?;
        let variant = filters.filter_map(|filter| equality(filter, "name")).next()?;
        Some(Self { pallet: Arc::from(pallet), variant: Arc::from(variant) })
    }

    pub(crate) fn answers(&self, filter: &Expr) -> bool {
        equality(filter, "pallet") == Some(&self.pallet)
            || equality(filter, "name") == Some(&self.variant)
    }

    pub(crate) fn select(&self, wire: &Wire<Tree>) -> Selected {
        match self.indices(wire) {
            Some(tags) => Selected::Arm(tags),
            None => Selected::Absent,
        }
    }

    fn indices(&self, wire: &Wire<Tree>) -> Option<[u8; 2]> {
        let pallet = wire.pallets()?.choices().find(|arm| arm.name() == self.pallet.as_ref())?;
        let variant =
            wire.wrapped(&pallet)?.choices().find(|arm| arm.name() == self.variant.as_ref())?;
        Some([pallet.index(), variant.index()])
    }
}

fn equality<'filter>(filter: &'filter Expr, column: &str) -> Option<&'filter str> {
    let Expr::BinaryExpr(binary) = filter else { return None };
    let (Operator::Eq, Expr::Literal(value, _)) = crate::relation::comparison(binary, column)?
    else {
        return None;
    };
    value.try_as_str()?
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
            Held::Typed { declared: Some((definition, _)), retained: _ } => {
                let (selection, _) = payload_type(&definition, &mut scratch)?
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
                None,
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
        error::declared::failed(view, block, &self.name, "a variant", held.reason(), charge)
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

fn payload_arm(definition: &Definition) -> &Wire<code::declared::Arm> {
    let (Definition::Call(arm) | Definition::Event(arm)) = definition else {
        unreachable!("only calls and events have a payload")
    };
    arm
}

fn payload_type(definition: &Definition, charge: &mut Charge) -> Result<Shape> {
    let tree = Tree::Record(payload_arm(definition).root.fields.clone());
    Shape::bound("value", &tree, charge).map_err(error::external("payload"))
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
    spans: Vec<Span>,
    boundary: Option<Box<Boundary>>,
    charge: Charge,
}

const _: () =
    assert!(size_of::<Span>() <= 32, "an arm span holds its blocks and tags or one shared refusal");

struct Span {
    blocks: RangeInclusive<u32>,
    indices: Result<[u8; 2], Arc<Unread>>,
}

struct Boundary {
    earlier: u32,
    last: u32,
    blocks: RangeInclusive<u32>,
    member: Vec<String>,
    before: String,
    after: String,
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
        let range = *blocks.start()..=arm.at;
        let changes = storage::Rows::timeline(
            view,
            kind,
            arm.name.schema().expect("an arm has a pallet"),
            arm.name.table(),
            &range,
            &mut scratch,
        )?;
        let Some((_, later, latest)) = changes.typed(&range).next_back() else {
            unreachable!("the selected arm supplied the field")
        };
        let Ok(Some(target)) = latest.definition() else {
            unreachable!("the selected arm supplied the field")
        };
        let format = crate::ss58::format(view.store().chain().ss58_format());
        let (aligned, owner) = payload_type(target, &mut scratch)?
            .finish(mode(kind))
            .map_err(error::external("payload"))?;
        let mut runs = Self {
            view: view.clone(),
            arm: arm.clone(),
            kind,
            aligned: aligned.with_ss58(format),
            owner,
            spans: Vec::new(),
            boundary: None,
            charge: charge.split(0),
        };
        for (_, span, row) in changes.typed(blocks).rev() {
            match row.definition() {
                Ok(Some(definition)) => {
                    runs.include(
                        span,
                        storage::Rows::first_block(row.state()),
                        *later.start().min(blocks.end()),
                        definition,
                        target,
                    )?;
                    if runs.boundary.is_some() {
                        break;
                    }
                }
                Ok(None) => {}
                Err(reason) => runs.push(span, Err(Arc::clone(reason)))?,
            }
        }
        runs.spans.reverse();
        Ok(runs)
    }

    /// Each declaration and each gap in the arm's history is entered separately.
    pub(crate) fn parts<Emit: FnMut(RangeInclusive<u32>)>(
        &self,
        range: &RangeInclusive<u32>,
        mut emit: Emit,
    ) {
        let mut next = Some(*range.start());
        let first = self.spans.partition_point(|span| span.blocks.end() < range.start());
        for span in
            self.spans.iter().skip(first).take_while(|span| span.blocks.start() <= range.end())
        {
            let part = crate::preparation::overlap(span.blocks.clone(), range)
                .expect("the arm meets this input");
            if let Some(from) = next
                && from < *part.start()
            {
                emit(from..=*part.start() - 1);
            }
            next = part.end().checked_add(1);
            emit(part);
        }
        if let Some(from) = next
            && from <= *range.end()
        {
            emit(from..=*range.end());
        }
    }

    pub(crate) fn skip(
        &self,
        block: u32,
        charge: &mut Charge,
    ) -> Result<Option<RangeInclusive<u32>>> {
        self.check(block, charge)?;
        if self.indices(block).is_some() {
            return Ok(None);
        }
        let run = error::declared::Rule::Call.enter(
            &self.view,
            block,
            &self.arm.name,
            &mut charge.split(0),
        )?;
        Ok(Some(run.blocks))
    }

    pub(crate) fn check(&self, block: u32, charge: &mut Charge) -> Result<()> {
        if let Some(Span { blocks: _, indices: Err(reason) }) = self.span(block) {
            return Err(self.arm.failure(
                &self.view,
                block,
                &Held::Unread(Arc::clone(reason)),
                charge,
            )?);
        }
        if let Some(change) = &self.boundary
            && block <= change.last
        {
            let mut scratch = charge.split(0);
            if let Some(gap) = storage::Rows::gap(&self.view, &change.blocks, &mut scratch)? {
                let rule = if self.kind == Kind::Call {
                    error::declared::Rule::Call
                } else {
                    error::declared::Rule::Events
                };
                let _ = rule.enter(&self.view, *gap.start(), &self.arm.name, &mut scratch)?;
            }
            let earlier = storage::runtime(&self.view, change.earlier, &mut scratch)?;
            let selected = storage::runtime(&self.view, self.arm.at, &mut scratch)?;
            return Err(error::declared::payload(
                &self.arm.name,
                &change.member,
                *selected.blocks.start()..=self.arm.at,
                change.last,
                (earlier.spec, change.before.clone()),
                (selected.spec, change.after.clone()),
            ));
        }
        Ok(())
    }

    pub(crate) const fn aligned(&self) -> &Selection {
        &self.aligned
    }

    pub(crate) fn indices(&self, block: u32) -> Option<[u8; 2]> {
        self.span(block)?.indices.as_ref().ok().copied()
    }

    pub(crate) fn payload(
        &self,
        block: u32,
        selection: &Selection,
        charge: &mut Charge,
    ) -> Result<Option<Payload>> {
        let mut scratch = charge.split(0);
        let held = self.arm.read(&self.view, self.kind, block, &mut scratch)?;
        match held {
            Held::Typed { declared: Some((definition, _)), retained: _ } => Payload::compile(
                &self.view,
                block,
                &definition,
                selection,
                Arc::clone(&self.owner),
                &mut scratch,
            )
            .map(Some),
            Held::Typed { declared: None, retained: _ } => Ok(None),
            Held::Unread(_) | Held::Untyped(_) => unreachable!("the scan entered a readable arm"),
        }
    }

    fn span(&self, block: u32) -> Option<&Span> {
        let index = self.spans.partition_point(|span| *span.blocks.end() < block);
        self.spans.get(index).filter(|span| span.blocks.contains(&block))
    }

    fn include(
        &mut self,
        blocks: RangeInclusive<u32>,
        earlier: u32,
        later: u32,
        definition: &Arc<Definition>,
        target: &Arc<Definition>,
    ) -> Result<()> {
        if !Arc::ptr_eq(definition, target) {
            let mut working = self.charge.split(0);
            let source = payload_type(definition, &mut working)?;
            let destination = payload_type(target, &mut working)?;
            let difference =
                match source.merge(destination).and_then(|shape| shape.finish(mode(self.kind))) {
                    Ok((merged, _)) if merged.field() == self.aligned.field() => None,
                    Ok(_) => Some(Vec::new()),
                    Err(failure) if failure.is_incompatible() => {
                        Some(storage::member_path(failure, &[]))
                    }
                    Err(failure) => return Err(error::external("payload")(failure)),
                };
            if let Some(member) = difference {
                let from = payload_type(definition, &mut working)?;
                let to = payload_type(target, &mut working)?;
                let (before, after) = Shape::describe_pair(&from, &to, &member, &mut working)
                    .map_err(error::external("payload"))?;
                self.boundary = Some(Box::new(Boundary {
                    earlier,
                    last: *blocks.end(),
                    blocks: *blocks.start()..=later,
                    member,
                    before,
                    after,
                }));
                return Ok(());
            }
        }
        self.push(blocks, Ok(payload_arm(definition).root.indices))
    }

    fn push(
        &mut self,
        blocks: RangeInclusive<u32>,
        indices: Result<[u8; 2], Arc<Unread>>,
    ) -> Result<()> {
        if self.spans.len() == self.spans.capacity() {
            let extra = self.spans.capacity().max(1);
            self.charge.reserve(&mut self.spans, extra).map_err(error::external("payload"))?;
        }
        self.spans.push(Span { blocks, indices });
        Ok(())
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
    let payload = arm.map(|arm| arm.field(view, Kind::Call, charge)).transpose()?;
    Ok(crate::block::time::fields(&crate::table::views(&schema(Arc::clone(address), payload))))
}

fn schema(address: FieldRef, payload: Option<FieldRef>) -> SchemaRef {
    let mut fields = Vec::from(
        ["block", "extrinsic", "call"]
            .map(|label| Arc::new(Field::new(label, DataType::UInt32, label != "block"))),
    );
    fields.push(address);
    if let Some(value) = payload {
        fields.push(value);
    } else {
        fields.extend(
            ["pallet", "name"].map(|label| Arc::new(Field::new(label, DataType::Utf8View, true))),
        );
        fields.push(Arc::new(Field::new("encoded", DataType::BinaryView, true)));
    }
    Arc::new(Schema::new(fields))
}

#[derive(Default)]
pub(crate) struct Read {
    typed: Option<Runs>,
}

impl Read {
    pub(crate) fn try_new(
        statement: &Statement,
        arm: Option<&Arm>,
        blocks: &RangeInclusive<u32>,
    ) -> Result<Self> {
        let mut charge = statement.declaration_charge()?;
        let typed = arm
            .map(|name| Runs::try_new(&statement.view, Kind::Call, name, blocks, &mut charge))
            .transpose()?;
        Ok(Self { typed })
    }

    pub(crate) fn runs(&self) -> Option<&Runs> {
        self.typed.as_ref()
    }

    pub(crate) fn fields(&self, address: FieldRef) -> SchemaRef {
        schema(address, self.typed.as_ref().map(|runs| Arc::clone(runs.aligned.field())))
    }
}

pub(crate) struct Source {
    call: Arc<Wire<Tree>>,
    walk: CallWalk,
    programs: Programs,
}

struct Programs {
    selected: Selected,
    payload: Option<(Payload, Errors)>,
    predicate: Option<Arc<Predicate>>,
    condition: Option<(Payload, Errors)>,
}

impl Source {
    pub(crate) fn open(
        read: &Read,
        name: Option<&Name>,
        outer: (&Arc<Wire<Tree>>, Option<&Arc<Wire<Tree>>>),
        block: u32,
        output: &(&Fields, Option<&[Vec<usize>]>),
        predicate: Option<&Arc<Predicate>>,
        charge: &mut Charge,
    ) -> Result<Self> {
        let (call, event) = outer;
        let mut condition = None;
        let mut selected = Selected::All;
        let mut payload = None;
        if let Some(runs) = &read.typed {
            selected =
                Selected::Arm(runs.indices(block).expect("each input selects a declared call"));
            if let Some(predicate) = predicate
                && predicate.schema.fields().find("value").is_some()
            {
                condition = Some(Self::compile(runs, block, predicate.paths.as_deref(), charge)?);
            }
            if output.0.find("value").is_some() {
                payload = Some(Self::compile(runs, block, output.1, charge)?);
            }
        } else if let Some(name) = name {
            selected = name.select(call);
        }
        let source =
            Binding { tree: &Tree::OuterCall, definitions: &[], outer: [Some(call), event] };
        let walk = CallWalk::try_new(&source, charge).map_err(error::external("calls"))?;
        let programs = Programs { selected, payload, predicate: predicate.cloned(), condition };
        Ok(Self { call: Arc::clone(call), walk, programs })
    }

    pub(crate) fn wire(fields: &Fields) -> Fields {
        let encoded = Field::new("encoded", DataType::BinaryView, true);
        let call = Field::new("call", DataType::Struct(Fields::from(vec![encoded])), true);
        let mut wire = vec![Arc::new(call)];
        if let Some((_, address)) = fields.find("address") {
            wire.push(Arc::clone(address));
        }
        Fields::from(wire)
    }

    pub(crate) const fn selection(&self) -> &Selected {
        &self.programs.selected
    }

    pub(crate) fn expand<
        F: FnMut(&Predicate, Expanded, &mut Charge) -> Result<arrow::array::RecordBatch>,
    >(
        &mut self,
        blocks: &[u32],
        array: &ArrayRef,
        fields: &Fields,
        fetch: (usize, Direction),
        charge: &mut Charge,
        mut columns: F,
    ) -> Result<Expanded> {
        let (limit, direction) = fetch;
        let call = array.as_struct().column_by_name("call").expect("the envelope projects calls");
        let calls = call
            .as_struct()
            .column_by_name("encoded")
            .expect("a wire call has encoded bytes")
            .as_binary_view();
        let mut result = Expanded::new(fields, calls);
        for indices in [&mut result.parents, &mut result.positions].into_iter().flatten() {
            charge.reserve(indices, calls.len()).map_err(error::external("calls"))?;
        }
        let named = self.programs.predicate.as_ref().is_some_and(|predicate| {
            predicate.schema.fields().find("pallet").is_some()
                || predicate.schema.fields().find("name").is_some()
        });
        let wire = if result.pallets.is_some() || result.names.is_some() || named {
            Some(self.call.as_ref())
        } else {
            None
        };
        // reason: the decoder emits one call slot for each body row.
        for (row, (&block, bytes)) in blocks.iter().zip(calls.iter()).enumerate() {
            if result.count == limit {
                break;
            }
            let Some(bytes) = bytes else { continue };
            let start = result.count;
            self.walk
                .rows(bytes, &mut charge.split(0), |trailing, members| {
                    if trailing != 0 {
                        return Err(DataFusionError::Execution(format!(
                            "call at block {block} leaves {trailing} undecoded bytes"
                        )));
                    }
                    let input =
                        Members { calls, row, block, wire, direction, reports: (bytes, members) };
                    self.programs.emit(&input, &mut result, limit - start, charge, &mut columns)
                })
                .map_err(|failure| {
                    error::external("calls")(failure).context(format!("block {block}"))
                })??;
            if let Some(parents) = &mut result.parents {
                charge.reserve(parents, result.count - start).map_err(error::external("calls"))?;
                parents.resize(result.count, u32::try_from(row).expect("a batch fits in u32"));
            }
        }
        Ok(result)
    }

    fn compile(
        runs: &Runs,
        block: u32,
        paths: Option<&[Vec<usize>]>,
        charge: &mut Charge,
    ) -> Result<(Payload, Errors)> {
        let projected;
        let selection = if let Some(paths) = paths {
            let paths: Vec<_> = paths.iter().map(Vec::as_slice).collect();
            projected = runs.aligned.project(&paths).map_err(error::external("calls"))?;
            &projected
        } else {
            &runs.aligned
        };
        let value =
            runs.payload(block, selection, charge)?.expect("each input selects a declared call");
        let errors = Errors::new(
            runs.view.clone(),
            crate::ss58::format(runs.view.store().chain().ss58_format()),
            ResolutionPoint::Execution,
            charge.split(0),
        );
        Ok((value, errors))
    }
}

struct Members<'input> {
    calls: &'input BinaryViewArray,
    row: usize,
    block: u32,
    wire: Option<&'input Wire<Tree>>,
    direction: Direction,
    reports: (&'input [u8], &'input [ScannedMember]),
}

impl Members<'_> {
    fn value(&self, position: usize) -> (usize, &[u8]) {
        let range = self.reports.1.get(position).expect("a position in this call").range();
        let value = self.reports.0.get(range.clone()).expect("a report lies inside its call");
        (range.start, value)
    }
}

impl Programs {
    fn emit<F: FnMut(&Predicate, Expanded, &mut Charge) -> Result<arrow::array::RecordBatch>>(
        &mut self,
        input: &Members<'_>,
        result: &mut Expanded,
        remaining: usize,
        charge: &mut Charge,
        columns: &mut F,
    ) -> Result<()> {
        let order = 0..input.reports.1.len();
        let order = match input.direction {
            Direction::Forward => Either::Left(order),
            Direction::Reverse => Either::Right(order.rev()),
        };
        let all = self.predicate.is_none() && matches!(self.selected, Selected::All);
        if all && result.encoded.is_none() && input.wire.is_none() {
            let taken = remaining.min(input.reports.1.len());
            result.count += taken;
            if let Some(positions) = &mut result.positions {
                charge.reserve(positions, taken).map_err(error::external("calls"))?;
                positions.extend(
                    order.take(taken).map(|index| {
                        u32::try_from(index).expect("each call has two discriminants")
                    }),
                );
            }
            return Ok(());
        }
        let matching = order.filter(|&position| self.selected.matches(input.value(position).1));
        let mut scratch = charge.split(0);
        let mut positions = Vec::new();
        let selected = if let Some(predicate) = &self.predicate {
            scratch
                .reserve(&mut positions, input.reports.1.len())
                .map_err(error::external("calls"))?;
            positions.extend(matching);
            if positions.is_empty() {
                return Ok(());
            }
            let mut projected = Expanded::new(predicate.schema.fields(), input.calls);
            projected.fill(input, positions.iter().copied(), &mut self.condition, &mut scratch)?;
            if let Some(parents) = &mut projected.parents {
                scratch.reserve(parents, positions.len()).map_err(error::external("calls"))?;
                parents.resize(
                    positions.len(),
                    u32::try_from(input.row).expect("a batch fits in u32"),
                );
            }
            let batch = columns(predicate, projected, &mut scratch)?;
            predicate.retain(&batch, &mut positions, &mut scratch)?;
            Either::Left(positions.into_iter())
        } else {
            Either::Right(matching)
        };
        result.fill(input, selected.take(remaining), &mut self.payload, charge)
    }
}

pub(crate) struct Expanded {
    count: usize,
    parents: Option<Vec<u32>>,
    positions: Option<Vec<u32>>,
    pallets: Option<StringViewBuilder>,
    names: Option<StringViewBuilder>,
    encoded: Option<BinaryViewBuilder>,
    parts: Vec<ArrayRef>,
}

impl Expanded {
    pub(crate) const fn is_empty(&self) -> bool {
        self.count == 0
    }

    pub(crate) fn parents(&self) -> &[u32] {
        self.parents.as_deref().expect("a projected address has parents")
    }

    pub(crate) fn rows(&mut self) -> (usize, Option<UInt32Array>) {
        (self.count, self.parents.take().map(UInt32Array::from))
    }

    pub(crate) fn column(&mut self, field: &FieldRef, charge: &mut Charge) -> Result<ArrayRef> {
        Ok(match field.name().as_str() {
            "call" => Arc::new(UInt32Array::from(
                self.positions.take().expect("the scan projects call positions"),
            )),
            "pallet" => {
                Arc::new(self.pallets.as_mut().expect("the scan projects pallets").finish())
            }
            "name" => Arc::new(self.names.as_mut().expect("the scan projects names").finish()),
            "encoded" => Arc::new(self.encoded.as_mut().expect("the scan projects bytes").finish()),
            "value" => concatenate(field, &self.parts, charge)?,
            _ => unreachable!("a call member column"),
        })
    }

    fn new(fields: &Fields, calls: &BinaryViewArray) -> Self {
        let parents = fields.iter().any(|field| {
            matches!(field.name().as_str(), "block" | "timestamp" | "extrinsic" | "address")
        });
        let encoded = if fields.find("encoded").is_some() {
            let mut builder = BinaryViewBuilder::with_capacity(calls.len());
            for buffer in calls.data_buffers() {
                let _ = builder.append_block(buffer.clone());
            }
            Some(builder)
        } else {
            None
        };
        Self {
            count: 0,
            parents: if parents { Some(Vec::new()) } else { None },
            positions: fields.find("call").map(|_| Vec::new()),
            pallets: fields.find("pallet").map(|_| StringViewBuilder::new()),
            names: fields.find("name").map(|_| StringViewBuilder::new()),
            encoded,
            parts: Vec::new(),
        }
    }

    fn fill<I: Iterator<Item = usize>>(
        &mut self,
        input: &Members<'_>,
        positions: I,
        payload: &mut Option<(Payload, Errors)>,
        charge: &mut Charge,
    ) -> Result<()> {
        let mut positions = positions.peekable();
        if positions.peek().is_none() {
            return Ok(());
        }
        let count = positions.size_hint().1.expect("positions are bounded by the call walk");
        if let Some(output) = &mut self.positions {
            charge.reserve(output, count).map_err(error::external("calls"))?;
        }
        if let Some((payload, errors)) = payload {
            let selected = positions.map(|position| self.member(input, position));
            let part = payload.values(selected, Some(&input.reports), errors, charge)?;
            if self.parts.len() == self.parts.capacity() {
                let additional = self.parts.len().max(1);
                charge.reserve(&mut self.parts, additional).map_err(error::external("calls"))?;
            }
            self.parts.push(part);
        } else {
            if self.encoded.is_some() {
                charge.grow(count * size_of::<u128>()).map_err(error::external("calls"))?;
            }
            let view =
                ByteView::from(*input.calls.views().get(input.row).expect("one view per call"));
            for position in positions {
                let (offset, value) = input.value(position);
                self.position(position);
                self.append(input.wire, view, offset, value, charge)?;
            }
        }
        Ok(())
    }

    fn member<'input>(
        &mut self,
        input: &'input Members<'_>,
        position: usize,
    ) -> (u32, &'input [u8]) {
        self.position(position);
        (input.block, input.value(position).1)
    }

    fn position(&mut self, position: usize) {
        self.count += 1;
        if let Some(positions) = &mut self.positions {
            positions.push(u32::try_from(position).expect("a call has at least two bytes"));
        }
    }

    fn append(
        &mut self,
        wire: Option<&Wire<Tree>>,
        view: ByteView,
        offset: usize,
        bytes: &[u8],
        charge: &mut Charge,
    ) -> Result<()> {
        if let Some(encoded) = &mut self.encoded {
            let length = u32::try_from(bytes.len()).expect("a call fits its parent view");
            if length <= arrow::array::MAX_INLINE_VIEW_LEN {
                encoded.append_value(bytes);
            } else {
                let start = u32::try_from(offset).expect("a call starts inside its parent view");
                encoded.try_append_view(view.buffer_index, view.offset + start, length)?;
            }
        }
        let Some(wire) = wire else { return Ok(()) };
        let [pallet_index, arm_index, ..] = bytes else {
            unreachable!("a call has two discriminants")
        };
        let pallet = wire
            .pallets()
            .and_then(|arms| arms.choices().find(|arm| arm.index() == *pallet_index))
            .expect("a scanned call has a pallet");
        if let Some(pallets) = &mut self.pallets {
            charge
                .grow(size_of::<u128>() + pallet.name().len())
                .map_err(error::external("calls"))?;
            pallets.append_value(pallet.name());
        }
        if let Some(names) = &mut self.names {
            let name = wire
                .wrapped(&pallet)
                .and_then(|arms| arms.choices().find(|arm| arm.index() == *arm_index))
                .expect("a scanned call has a name");
            charge.grow(size_of::<u128>() + name.name().len()).map_err(error::external("calls"))?;
            names.append_value(name.name());
        }
        Ok(())
    }
}
