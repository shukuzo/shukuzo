//! Call and event payloads are records of the fields of one declared arm.
use core::ops::RangeInclusive;
use std::collections::BTreeSet;
use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray as _, BinaryBuilder, UInt32Array};
use arrow::datatypes::{DataType, Field, FieldRef, Fields, Schema, SchemaRef};
use datafusion::common::{DataFusionError, Result, TableReference};
use datafusion::logical_expr::{Expr, Operator};
use either::Either;
use shukuzo_core::decode::program::declared::{Binding, Selection};
use shukuzo_core::decode::program::walk::Stored;
use shukuzo_core::decode::program::{Program, ScannedMember, bytes};
use shukuzo_core::extrinsic::table::CallWalk;
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::alignment::{FieldMode, Shape};
use shukuzo_core::schema::declaration::{Tree, Wire};
use shukuzo_core::ss58;
use shukuzo_store::code;
use shukuzo_store::code::declared::{Definition, Held, Kind, Unread};
use shukuzo_store::import::Direction;

use crate::boundary::Client;
use crate::error::{self, Place as _};
use crate::errors::{Errors, ResolutionPoint};
use crate::predicate::{self, Predicate};
use crate::relation::{self, Admitted, Exact};
use crate::storage;

/// One run of an arm. Its indices can change at the next declaration of the same name.
pub(crate) struct Payload {
    indices: [u8; 2],
    program: Program,
}

impl Payload {
    /// Each slice contains one whole occurrence including the pallet and arm discriminants.
    pub(crate) fn values<'input, I: IntoIterator<Item = (u32, &'input [u8])>>(
        &self,
        rows: I,
        calls: Option<&(&[u8], &[ScannedMember])>,
        errors: &mut Errors,
    ) -> Result<ArrayRef> {
        let rows = rows.into_iter();
        let mut decoder = self.program.decoder(rows.size_hint().0);
        for (block, input) in rows {
            let Some(payload) = input.strip_prefix(&self.indices) else {
                return Err(DataFusionError::Execution(format!(
                    "payload at block {block} does not start with the declared indices {:?}",
                    self.indices
                )));
            };
            let resolver = Some((block, errors.as_resolver()));
            let (next, rest) = match calls {
                Some((origin, reports)) => decoder.append_call(payload, origin, reports, resolver),
                None => decoder.append_with(payload, resolver),
            }
            .map_err(|failure| error::external("payload")(failure).at(format!("block {block}")))?;
            if !rest.is_empty() {
                return Err(DataFusionError::Execution(format!(
                    "payload at block {block} leaves {} undecoded bytes",
                    rest.len()
                )));
            }
            decoder = next;
        }
        decoder.finish().map_err(error::external("payload"))
    }

    fn compile(
        client: &Client,
        block: u32,
        definition: &Definition,
        selection: &Selection,
    ) -> Result<Self> {
        let arm = payload_arm(definition);
        let tree = Tree::Record(arm.root.fields.clone());
        let (_, loaded) = storage::load_outers(
            client,
            code::state(block),
            &[&tree],
            &arm.definitions,
            "payload",
        )?;
        let binding = Binding {
            tree: &tree,
            definitions: &arm.definitions,
            outer: loaded.each_ref().map(Option::as_ref),
        };
        let program = Program::declared(&binding, selection, &mut Charge::default())
            .map_err(error::external("payload"))?;
        Ok(Self { indices: arm.root.indices, program })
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

    pub(crate) fn select(&self, outer: &Stored) -> Selected {
        match outer.indices(&self.pallet, &self.variant) {
            Some(tags) => Selected::Arm(tags),
            None => Selected::Absent,
        }
    }
}

fn equality<'filter>(filter: &'filter Expr, column: &str) -> Option<&'filter str> {
    let Expr::BinaryExpr(binary) = filter else { return None };
    let (Operator::Eq, Expr::Literal(value, _)) =
        relation::comparison(binary, |expr| relation::column(expr, column))?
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
    pub(crate) fn payload_field(&self, client: &Client, kind: Kind) -> Result<FieldRef> {
        match self.read(client, kind, self.at)? {
            Held::Typed { declared: Some((definition, _)), retained: _ } => {
                let selection = payload_type(&definition)?
                    .finish(mode(kind))
                    .map_err(error::external("payload"))?;
                Ok(Arc::clone(selection.field()))
            }
            held @ (Held::Unread(_) | Held::Untyped(_)) => {
                Err(self.failure(client, self.at, &held)?)
            }
            Held::Typed { declared: None, retained: _ } => Err(error::declared::absent(
                &self.name,
                self.at,
                None,
                self.rows(client, kind)?
                    .typed(&(0..=self.at))
                    .filter(|(_, _, held)| {
                        matches!(held, Held::Typed { declared: Some(_), retained: _ })
                    })
                    .map(|(_, span, _)| span),
            )),
        }
    }

    fn failure(&self, client: &Client, block: u32, held: &Held) -> Result<DataFusionError> {
        error::declared::failure(client, block, &self.name, "a variant", held.reason())
    }

    fn read(&self, client: &Client, kind: Kind, block: u32) -> Result<Held> {
        let mut rows = client
            .declaration_runs(
                kind,
                String::from(self.name.schema().expect("an arm has a pallet")),
                String::from(self.name.table()),
                block..=block,
            )
            .map_err(|failure| failure.into_error().at("declarations"))?;
        Ok(rows.pop().expect("a point has a declaration outcome").1)
    }

    fn rows(&self, client: &Client, kind: Kind) -> Result<storage::Rows<Held>> {
        storage::Rows::declarations(
            client,
            kind,
            self.name.schema().expect("an arm has a pallet"),
            self.name.table(),
            self.at,
        )
    }
}

fn payload_arm(definition: &Definition) -> &Wire<code::declared::Arm> {
    let (Definition::Call(arm) | Definition::Event(arm)) = definition else {
        unreachable!("only calls and events have a payload")
    };
    arm
}

fn payload_type(definition: &Definition) -> Result<Shape> {
    let tree = Tree::Record(payload_arm(definition).root.fields.clone());
    Shape::bound("value", &tree, &mut Charge::default()).map_err(error::external("payload"))
}

/// The accounts that `filter` compares an account column of the payload `shape` with.
fn compared(filter: &Expr, shape: &Shape, format: ss58::Format) -> Option<(Accounts, Exact)> {
    let (column, literals) = if let Expr::BinaryExpr(binary) = filter
        && binary.op == Operator::Eq
    {
        let (left, right) = (binary.left.as_ref(), binary.right.as_ref());
        if matches!(left, Expr::Literal(..)) {
            (right, core::slice::from_ref(left))
        } else {
            (left, core::slice::from_ref(right))
        }
    } else if let Expr::InList(list) = filter
        && !list.negated
    {
        (list.expr.as_ref(), list.list.as_slice())
    } else {
        return None;
    };
    let (root, names) = relation::member(column)?;
    let names: Vec<_> = names.into_iter().map(String::from).collect();
    if root.name != "value" || !shape.is_account(&names) {
        return None;
    }
    let mut accounts = BTreeSet::new();
    for literal in literals {
        let Expr::Literal(value, _) = literal else { return None };
        let _ = accounts.insert(format.decode(value.try_as_str()??).ok()?);
    }
    Some((Accounts(accounts), Exact::Hull))
}

fn mode(kind: Kind) -> FieldMode {
    if kind == Kind::Call { FieldMode::Call } else { FieldMode::Public }
}

/// All runs decode into the declared type of the FROM item.
pub(crate) struct Runs {
    client: Arc<Client>,
    arm: Arm,
    kind: Kind,
    target: Arc<Definition>,
    aligned: Selection,
    spans: Vec<Span>,
    boundary: Option<Box<Boundary>>,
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

/// Accounts of which every row that passes a filter names one.
struct Accounts(BTreeSet<[u8; ss58::ACCOUNT_BYTES]>);

impl Admitted for Accounts {
    fn both(self, other: Self) -> Self {
        if other.0.len() < self.0.len() { other } else { self }
    }

    fn either(mut self, mut other: Self) -> (Self, Exact) {
        self.0.append(&mut other.0);
        (self, Exact::Hull)
    }
}

impl Runs {
    pub(crate) fn open(
        client: &Arc<Client>,
        kind: Kind,
        arm: &Arm,
        blocks: &RangeInclusive<u32>,
    ) -> Result<Self> {
        let range = *blocks.start()..=arm.at;
        let changes = storage::Rows::changes(
            client,
            kind,
            arm.name.schema().expect("an arm has a pallet"),
            arm.name.table(),
            &range,
        )?;
        let Some((_, later, latest)) = changes.typed(&range).next_back() else {
            unreachable!("the selected arm supplied the field")
        };
        let Ok(Some(target)) = latest.definition() else {
            unreachable!("the selected arm supplied the field")
        };
        let format = client.format();
        let aligned =
            payload_type(target)?.finish(mode(kind)).map_err(error::external("payload"))?;
        let mut runs = Self {
            client: Arc::clone(client),
            arm: arm.clone(),
            kind,
            target: Arc::clone(target),
            aligned: aligned.with_ss58(format),
            spans: Vec::new(),
            boundary: None,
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
                Err(reason) => {
                    runs.spans.push(Span { blocks: span, indices: Err(Arc::clone(reason)) });
                }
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

    pub(crate) fn skip(&self, block: u32) -> Result<Option<RangeInclusive<u32>>> {
        self.check(block)?;
        if self.indices(block).is_some() {
            return Ok(None);
        }
        let run = error::declared::Rule::Call.resolve(&self.client, block, &self.arm.name)?;
        Ok(Some(run.blocks))
    }

    pub(crate) fn check(&self, block: u32) -> Result<()> {
        if let Some(Span { blocks: _, indices: Err(reason) }) = self.span(block) {
            return Err(self.arm.failure(
                &self.client,
                block,
                &Held::Unread(Arc::clone(reason)),
            )?);
        }
        if let Some(change) = &self.boundary
            && block <= change.last
        {
            if let Some(gap) = storage::Rows::missing(&self.client, &change.blocks)? {
                let rule = if self.kind == Kind::Call {
                    error::declared::Rule::Call
                } else {
                    error::declared::Rule::Events
                };
                let _ = rule.resolve(&self.client, *gap.start(), &self.arm.name)?;
            }
            let earlier = error::declared::run_at(&self.client, change.earlier, "runtime")?;
            let selected = error::declared::run_at(&self.client, self.arm.at, "runtime")?;
            return Err(storage::changed(
                &format!("{}", self.arm.name),
                &change.member,
                Some(&change.blocks),
                change.last + 1,
                (earlier.spec, change.before.clone()),
                (selected.spec, change.after.clone()),
            ));
        }
        Ok(())
    }

    /// The one account that every row passing `filters` names. A column that is an account in the
    /// arm's own declaration is one in every run that aligns with it.
    pub(crate) fn account(&self, filters: &[Expr]) -> Result<Option<[u8; ss58::ACCOUNT_BYTES]>> {
        let Some(format) = self.client.format() else { return Ok(None) };
        let shape = payload_type(&self.target)?;
        // reason: a filter that names one account decides, whatever the others name.
        for filter in filters {
            let admitted = relation::admitted(filter, |part| compared(part, &shape, format));
            if let Some((Accounts(accounts), _)) = admitted
                && accounts.len() == 1
            {
                return Ok(accounts.into_iter().next());
            }
        }
        Ok(None)
    }

    pub(crate) const fn aligned(&self) -> &Selection {
        &self.aligned
    }

    pub(crate) fn indices(&self, block: u32) -> Option<[u8; 2]> {
        self.span(block)?.indices.as_ref().ok().copied()
    }

    pub(crate) fn payload(&self, block: u32, selection: &Selection) -> Result<Option<Payload>> {
        let held = self.arm.read(&self.client, self.kind, block)?;
        match held {
            Held::Typed { declared: Some((definition, _)), retained: _ } => {
                Payload::compile(&self.client, block, &definition, selection).map(Some)
            }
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
            let source = payload_type(definition)?;
            let destination = payload_type(target)?;
            let difference =
                match source.merge(destination).and_then(|shape| shape.finish(mode(self.kind))) {
                    Ok(merged) if merged.field() == self.aligned.field() => None,
                    Ok(_) => Some(Vec::new()),
                    Err(failure) if failure.is_incompatible() => {
                        Some(storage::member_path(failure, &[]))
                    }
                    Err(failure) => return Err(error::external("payload")(failure)),
                };
            if let Some(member) = difference {
                let from = payload_type(definition)?;
                let to = payload_type(target)?;
                let (before, after) = Shape::describe_pair(&from, &to, &member)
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
        self.spans.push(Span { blocks, indices: Ok(payload_arm(definition).root.indices) });
        Ok(())
    }
}

fn concatenate(field: &FieldRef, parts: &[ArrayRef]) -> Result<ArrayRef> {
    match parts {
        [] => Ok(arrow::array::new_empty_array(field.data_type())),
        [only] => Ok(Arc::clone(only)),
        _ => {
            let arrays: Vec<_> = parts.iter().map(AsRef::as_ref).collect();
            Ok(arrow::compute::concat(&arrays)?)
        }
    }
}

pub(crate) fn fields(client: &Client, at: u32, arm: Option<&Arm>) -> Result<SchemaRef> {
    let body = storage::envelope_fields(client, at)?;
    let DataType::Struct(members) = body.field_with_name("value")?.data_type() else {
        unreachable!("the envelope is a struct")
    };
    let (_, address) = members.find("address").expect("the envelope has an address");
    let payload = arm.map(|arm| arm.payload_field(client, Kind::Call)).transpose()?;
    Ok(crate::block::time::fields(&schema(Arc::clone(address), payload)))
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
            ["pallet", "name"].map(|label| Arc::new(Field::new(label, DataType::Utf8, true))),
        );
        fields.push(Arc::new(Field::new("encoded", DataType::Binary, true)));
    }
    Arc::new(Schema::new(fields))
}

#[derive(Clone)]
pub(crate) enum Read {
    All,
    Arm(Arc<Runs>),
}

impl Read {
    pub(crate) fn fields(&self, address: FieldRef) -> SchemaRef {
        let payload = match self {
            Self::All => None,
            Self::Arm(runs) => Some(Arc::clone(runs.aligned.field())),
        };
        schema(address, payload)
    }
}

pub(crate) struct Source {
    call: Stored,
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
        outer: (&Stored, Option<&Stored>),
        block: u32,
        output: &(&Fields, Option<&[Vec<usize>]>),
        predicate: Option<&Arc<Predicate>>,
    ) -> Result<Self> {
        let (call, event) = outer;
        let mut condition = None;
        let mut selected = Selected::All;
        let mut payload = None;
        if let Read::Arm(runs) = read {
            selected =
                Selected::Arm(runs.indices(block).expect("each input selects a declared call"));
            if let Some(predicate) = predicate
                && predicate.schema.fields().find("value").is_some()
            {
                condition = Some(Self::compile(runs, block, predicate.paths.as_deref())?);
            }
            if output.0.find("value").is_some() {
                payload = Some(Self::compile(runs, block, output.1)?);
            }
        } else if let Some(name) = name {
            selected = name.select(call);
        }
        let source =
            Binding { tree: &Tree::OuterCall, definitions: &[], outer: [Some(call), event] };
        let walk = CallWalk::try_new(&source).map_err(error::external("calls"))?;
        let programs = Programs { selected, payload, predicate: predicate.cloned(), condition };
        Ok(Self { call: call.clone(), walk, programs })
    }

    pub(crate) fn wire(fields: &Fields) -> Fields {
        let encoded = Field::new("encoded", DataType::Binary, true);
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

    pub(crate) fn expand<F: FnMut(&Predicate, Expanded) -> Result<arrow::array::RecordBatch>>(
        &mut self,
        blocks: &[u32],
        array: &ArrayRef,
        fields: &Fields,
        fetch: (usize, Direction),
        mut columns: F,
    ) -> Result<Expanded> {
        let (limit, direction) = fetch;
        let call = array.as_struct().column_by_name("call").expect("the envelope projects calls");
        let calls = call
            .as_struct()
            .column_by_name("encoded")
            .expect("a wire call has encoded bytes")
            .as_binary::<i32>();
        let mut result = Expanded::new(fields, Some(self.call.clone()));
        let named = self.programs.predicate.as_ref().is_some_and(|predicate| {
            predicate.schema.fields().find("pallet").is_some()
                || predicate.schema.fields().find("name").is_some()
        });
        let outer = if result.pallets.is_some() || result.names.is_some() || named {
            Some(&self.call)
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
                .rows(bytes, |trailing, members| {
                    if trailing != 0 {
                        return Err(DataFusionError::Execution(format!(
                            "call at block {block} leaves {trailing} undecoded bytes"
                        )));
                    }
                    let input = Members { row, block, outer, direction, reports: (bytes, members) };
                    self.programs.emit(&input, &mut result, limit - start, &mut columns)
                })
                .map_err(|failure| {
                    error::external("calls")(failure).at(format!("block {block}"))
                })??;
            if let Some(parents) = &mut result.parents {
                parents.resize(result.count, u32::try_from(row).expect("a batch fits in u32"));
            }
        }
        Ok(result)
    }

    fn compile(runs: &Runs, block: u32, paths: Option<&[Vec<usize>]>) -> Result<(Payload, Errors)> {
        let projected;
        let selection = if let Some(paths) = paths {
            let paths: Vec<_> = paths.iter().map(Vec::as_slice).collect();
            projected = runs.aligned.project(&paths).map_err(error::external("calls"))?;
            &projected
        } else {
            &runs.aligned
        };
        let value = runs.payload(block, selection)?.expect("each input selects a declared call");
        let errors = Errors::new(&runs.client, ResolutionPoint::Execution);
        Ok((value, errors))
    }
}

struct Members<'input> {
    row: usize,
    block: u32,
    outer: Option<&'input Stored>,
    direction: Direction,
    reports: (&'input [u8], &'input [ScannedMember]),
}

impl Members<'_> {
    fn value(&self, position: usize) -> &[u8] {
        let range = self.reports.1.get(position).expect("a position in this call").range();
        self.reports.0.get(range.clone()).expect("a report lies inside its call")
    }
}

impl Programs {
    fn emit<F: FnMut(&Predicate, Expanded) -> Result<arrow::array::RecordBatch>>(
        &mut self,
        input: &Members<'_>,
        result: &mut Expanded,
        remaining: usize,
        columns: &mut F,
    ) -> Result<()> {
        let order = 0..input.reports.1.len();
        let order = match input.direction {
            Direction::Forward => Either::Left(order),
            Direction::Reverse => Either::Right(order.rev()),
        };
        let all = self.predicate.is_none() && matches!(self.selected, Selected::All);
        if all && result.encoded.is_none() && input.outer.is_none() {
            let taken = remaining.min(input.reports.1.len());
            result.count += taken;
            if let Some(positions) = &mut result.positions {
                positions.extend(
                    order.take(taken).map(|index| {
                        u32::try_from(index).expect("each call has two discriminants")
                    }),
                );
            }
            return Ok(());
        }
        let matching = order.filter(|&position| self.selected.matches(input.value(position)));
        let mut positions: Vec<_>;
        let selected = if let Some(predicate) = &self.predicate {
            positions = matching.collect();
            if positions.is_empty() {
                return Ok(());
            }
            let mut projected = Expanded::new(predicate.schema.fields(), input.outer.cloned());
            projected.fill(input, positions.iter().copied(), &mut self.condition)?;
            if let Some(parents) = &mut projected.parents {
                parents.resize(
                    positions.len(),
                    u32::try_from(input.row).expect("a batch fits in u32"),
                );
            }
            let batch = columns(predicate, projected)?;
            predicate::retain(&predicate.expression, &batch, &mut positions)?;
            Either::Left(positions.into_iter())
        } else {
            Either::Right(matching)
        };
        result.fill(input, selected.take(remaining), &mut self.payload)
    }
}

pub(crate) struct Expanded {
    count: usize,
    parents: Option<Vec<u32>>,
    positions: Option<Vec<u32>>,
    outer: Option<Stored>,
    pallets: Option<Vec<u32>>,
    names: Option<Vec<u32>>,
    encoded: Option<BinaryBuilder>,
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

    pub(crate) fn column(&mut self, field: &FieldRef) -> Result<ArrayRef> {
        Ok(match field.name().as_str() {
            "call" => Arc::new(UInt32Array::from(
                self.positions.take().expect("the scan projects call positions"),
            )),
            "pallet" => {
                let outer = self.outer.as_ref().expect("the scan holds outer call labels");
                let ids = self.pallets.take().expect("the scan projects pallets");
                bytes::outer(outer, ids.iter().copied()).map_err(error::external("calls"))?
            }
            "name" => {
                let outer = self.outer.as_ref().expect("the scan holds outer call labels");
                let ids = self.names.take().expect("the scan projects names");
                bytes::outer(outer, ids.iter().copied()).map_err(error::external("calls"))?
            }
            "encoded" => Arc::new(self.encoded.as_mut().expect("the scan projects bytes").finish()),
            "value" => concatenate(field, &self.parts)?,
            _ => unreachable!("a call member column"),
        })
    }

    fn new(fields: &Fields, outer: Option<Stored>) -> Self {
        let parents = fields.iter().any(|field| {
            matches!(field.name().as_str(), "block" | "timestamp" | "extrinsic" | "address")
        });
        Self {
            count: 0,
            parents: if parents { Some(Vec::new()) } else { None },
            positions: fields.find("call").map(|_| Vec::new()),
            outer,
            pallets: fields.find("pallet").map(|_| Vec::new()),
            names: fields.find("name").map(|_| Vec::new()),
            encoded: fields.find("encoded").map(|_| BinaryBuilder::with_capacity(0, 0)),
            parts: Vec::new(),
        }
    }

    fn fill<I: Iterator<Item = usize>>(
        &mut self,
        input: &Members<'_>,
        positions: I,
        payload: &mut Option<(Payload, Errors)>,
    ) -> Result<()> {
        let mut positions = positions.peekable();
        if positions.peek().is_none() {
            return Ok(());
        }
        if let Some((payload, errors)) = payload {
            let selected = positions.map(|position| self.member(input, position));
            let part = payload.values(selected, Some(&input.reports), errors)?;
            self.parts.push(part);
        } else {
            for position in positions {
                self.position(position);
                self.append(input.outer, input.value(position))?;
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
        (input.block, input.value(position))
    }

    fn position(&mut self, position: usize) {
        self.count += 1;
        if let Some(positions) = &mut self.positions {
            positions.push(u32::try_from(position).expect("a call has at least two bytes"));
        }
    }

    fn append(&mut self, outer: Option<&Stored>, bytes: &[u8]) -> Result<()> {
        if let Some(encoded) = &mut self.encoded {
            bytes::append(encoded, bytes).map_err(error::external("calls"))?;
        }
        let Some(outer) = outer else { return Ok(()) };
        if self.pallets.is_none() && self.names.is_none() {
            return Ok(());
        }
        let [pallet, name] = outer.header(bytes).map_err(error::external("calls"))?;
        for (column, label) in [(&mut self.pallets, pallet), (&mut self.names, name)] {
            let Some(column) = column else { continue };
            column.push(label.expect("a scanned call has its label"));
        }
        Ok(())
    }
}
