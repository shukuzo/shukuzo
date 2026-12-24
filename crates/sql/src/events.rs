use core::num::NonZeroUsize;
use core::ops::{ControlFlow, Range, RangeInclusive};
use std::collections::{BTreeSet, VecDeque};
use std::fmt;
use std::sync::Arc;

use arrow::array::{ArrayRef, RecordBatch, RecordBatchOptions, UInt32Array};
use arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef};
use datafusion::catalog::view::ViewTable;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result, ScalarValue, TableReference};
use datafusion::datasource;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Expr, LogicalPlanBuilder, TableProviderFilterPushDown, TableType};
use datafusion::physical_expr::{PhysicalExpr, PhysicalSortExpr};
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
    SortOrderPushdownResult,
};
use parity_scale_codec::{Compact, Decode as _};
use shukuzo_core::decode::program::declared::{Binding, Report, Selection};
use shukuzo_core::decode::program::walk::Stored;
use shukuzo_core::decode::program::{Program, ScannedMember, bytes};
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::{Entry, Key};
use shukuzo_core::schema::alignment::{AlignmentError, FieldMode, Shape};
use shukuzo_core::schema::declaration::Tree;
use shukuzo_core::schema::{OuterEnum, SchemaError};
use shukuzo_store::availability::Provenance;
use shukuzo_store::code::declared::{EventRecord, Kind, Outcomes, Resolved, StorageName};
use shukuzo_store::import::{Direction, Occurrence, Posting};
use shukuzo_store::{StoreError, schema};

use crate::boundary::{Client, ReplyBuffer};
use crate::calls::{self, Selected};
use crate::lookup::{self, Request};
use crate::predicate::{self, Predicate};
use crate::session::control::StatementControl;
use crate::tables::Statement;
use crate::{block, error, history, session, status, storage, table};

/// Maximum same-run block groups resolved in one batched `AsOf` pair lookup.
const INDEXED_PAIR_BATCH_LEN: usize = 64;
/// Maximum stored event-entry writes pulled per `KeyWrites` cursor delivery.
const KEY_WRITE_BATCH_LEN: usize = 64;
/// One validated event record, before Arrow projection. The bytes borrow the captured row.
#[derive(Clone, Copy)]
pub(crate) struct Record<'record> {
    pub bytes: &'record [u8],
    pub index: u32,
    pub event_start: u32,
    pub event_len: u32,
    pub pallet: u32,
    pub name: u32,
}

#[derive(Clone, Copy)]
enum Side {
    Before,
    After,
}

impl<'record> Record<'record> {
    pub(crate) fn event(&self) -> &'record [u8] {
        self.bytes.get(self.range()).expect("event slice lies inside its record")
    }

    fn side(&self, side: Side) -> &'record [u8] {
        let range = self.range();
        match side {
            Side::Before => self.bytes.get(..range.start).expect("event start lies in record"),
            Side::After => self.bytes.get(range.end..).expect("event end lies in record"),
        }
    }

    fn range(&self) -> Range<usize> {
        let start = usize::try_from(self.event_start).expect("record offset fits usize");
        start..start + usize::try_from(self.event_len).expect("record length fits usize")
    }
}

/// Event source changes in the statement's pinned publication.
pub(crate) struct Reader {
    client: Arc<Client>,
    blocks: RangeInclusive<u32>,
    written: String,
    sources: storage::Rows<shukuzo_store::code::declared::Row>,
}

pub(crate) struct Run {
    blocks: RangeInclusive<u32>,
    name: StorageName,
    selected: Selected,
}

pub(crate) struct RecordScan {
    scan: Program,
    outer: Stored,
    selected: Selected,
    storage: Resolved,
    allocation: Charge,
}

impl Reader {
    pub(crate) fn open(
        statement: &Statement,
        blocks: RangeInclusive<u32>,
        written: &dyn fmt::Display,
    ) -> Result<Self> {
        let mut allocation = Charge::default();
        let sources = storage::Rows::changes(
            &statement.client,
            Kind::Sources,
            "",
            "",
            &blocks,
            &mut allocation,
        )?;
        let written = format!("{written}");
        Ok(Self { client: Arc::clone(&statement.client), blocks, written, sources })
    }

    pub(crate) const fn client(&self) -> &Arc<Client> {
        &self.client
    }

    pub(crate) fn enter(&self, block: u32, first: error::declared::Rule) -> Result<Run> {
        let selected = first.resolve(&self.client, block, &self.written)?;
        if matches!(first, error::declared::Rule::Account) {
            error::declared::Rule::Events.check(&self.client, &selected, &self.written)?;
        }
        let blocks = crate::preparation::overlap(selected.blocks, &self.blocks)
            .expect("the runtime covers the next block");
        Ok(Run::new(
            blocks,
            selected.resolution.expect("the read requires a declared event source"),
        ))
    }

    fn sources(&self) -> impl Iterator<Item = (RangeInclusive<u32>, &StorageName)> {
        self.sources
            .typed(&self.blocks)
            .filter_map(|(_, blocks, row)| row.sources().0.map(|name| (blocks, name)))
    }

    fn entries(&self) -> BTreeSet<Entry> {
        self.sources().map(|(_, name)| Entry::Main(Key::Prefix(name.prefix))).collect()
    }
}

pub(crate) fn records_from_row<'input, R, F: FnOnce(Records<'input>, &mut Charge) -> Result<R>>(
    run: &'input RecordScan,
    block: u32,
    payload: Option<&'input [u8]>,
    witnesses: Option<&'input [Posting]>,
    charge: &mut Charge,
    body: F,
) -> Result<R> {
    let stored = match payload {
        Some(payload) => shukuzo_store::file::storage(payload).map_err(at_block(block))?,
        None => None,
    };
    let bytes = stored.map(|value| value.bytes);
    open_records(run, block, bytes, witnesses, charge, body)
}

fn open_records<'input, R, F: FnOnce(Records<'input>, &mut Charge) -> Result<R>>(
    run: &'input RecordScan,
    block: u32,
    bytes: Option<&'input [u8]>,
    witnesses: Option<&'input [Posting]>,
    charge: &mut Charge,
    body: F,
) -> Result<R> {
    let source = charge.split(0);
    let posted = witnesses.and_then(|list| list.first().map(|posting| posting.index));
    let mut input = match (bytes, posted) {
        (Some(value), _) => value,
        (None, Some(index)) => return Err(mismatch(block, index)),
        (None, None) => {
            return body(
                Records { run, block, count: 0, input: &[], witnesses: None, source },
                charge,
            );
        }
    };
    crate::probe::count(crate::probe::Site::EventsPassed { value: &input }, 1);
    let count =
        Compact::<u32>::decode(&mut input).map_err(StoreError::from).map_err(at_block(block))?.0;
    body(Records { run, block, count, input, witnesses, source }, charge)
}

/// One block's validated event records borrowing the captured storage row.
pub(crate) struct Records<'input> {
    run: &'input RecordScan,
    block: u32,
    count: u32,
    input: &'input [u8],
    witnesses: Option<&'input [Posting]>,
    source: Charge,
}

impl<'input> Records<'input> {
    pub(crate) fn walk<F: FnMut(Record<'input>) -> Result<()>>(
        mut self,
        mut each: F,
    ) -> Result<()> {
        let mut next: u32 = 0;
        let walked = self.run.scan.scan_members(
            &mut self.input,
            self.count,
            &mut self.source,
            |index, bytes, found| {
                next = index + 1;
                let posted = self.witnesses.and_then(|list| list.first());
                if posted.is_some_and(|posting| posting.index != index) {
                    return ControlFlow::Continue(());
                }
                match visit_record(
                    self.run,
                    self.block,
                    &mut self.witnesses,
                    index,
                    bytes,
                    found,
                    &mut each,
                ) {
                    Ok(false) if next < self.count => ControlFlow::Break(Ok(())),
                    Ok(_) => ControlFlow::Continue(()),
                    Err(failure) => ControlFlow::Break(Err(failure)),
                }
            },
        );
        if let ControlFlow::Break(read) =
            walked.map_err(StoreError::from).map_err(at_record(self.block, next))?
        {
            return read;
        }
        if !self.input.is_empty() {
            let failure =
                shukuzo_core::scale::ScaleError::UnexpectedBytes { count: self.input.len() };
            return Err(at_block(self.block)(StoreError::from(failure)));
        }
        if let Some(witness) = self.witnesses.and_then(|list| list.first()) {
            return Err(mismatch(self.block, witness.index));
        }
        Ok(())
    }
}

fn run_error(first: u32, last: u32, failure: StoreError) -> DataFusionError {
    if first == last {
        at_block(first)(failure)
    } else {
        error::contextual(failure, format!("events over blocks {first} to {last}"))
    }
}

fn visit_record<'input, F: FnMut(Record<'input>) -> Result<()>>(
    run: &RecordScan,
    block: u32,
    witnesses: &mut Option<&'input [Posting]>,
    index: u32,
    bytes: &'input [u8],
    found: &[ScannedMember],
    each: &mut F,
) -> Result<bool> {
    let (event_range, [pallet, name]) =
        event_bytes(&run.outer, bytes, found).map_err(at_record(block, index))?;
    let event = bytes.get(event_range.clone()).expect("event slice lies inside its record");
    if !run.selected.matches(event) {
        return Ok(true);
    }
    let record = Record {
        bytes,
        index,
        event_start: u32::try_from(event_range.start).expect("record offset fits u32"),
        event_len: u32::try_from(event_range.len()).expect("record length fits u32"),
        pallet,
        name,
    };
    let Some(remaining) = witnesses else {
        each(record)?;
        return Ok(true);
    };
    // Bound: advances `remaining` across matching witnesses at this ordinal.
    while let Some((witness, rest)) = remaining.split_first()
        && witness.index == index
    {
        if !record.event().starts_with(&witness.tags) {
            return Err(mismatch(block, index));
        }
        each(record)?;
        *remaining = rest;
    }
    Ok(!remaining.is_empty())
}

impl Run {
    pub(crate) const fn source(&self) -> Entry {
        Entry::Main(Key::Prefix(self.name.prefix))
    }

    pub(crate) fn scan(&self, reader: &Reader, charge: &mut Charge) -> Result<RecordScan> {
        let allocation = charge.split(0);
        let storage = self.storage(reader.client())?;
        RecordScan::try_new(storage, self.selected, allocation)
            .map_err(|failure| run_error(*self.blocks.start(), *self.blocks.end(), failure))
    }

    fn cursor(
        &self,
        prepared: &mut lookup::Prepared,
        control: Option<Arc<StatementControl>>,
    ) -> Result<Option<lookup::GroupedCursor>> {
        let blocks = self.blocks.clone();
        let member = match &self.selected {
            Selected::Absent => {
                prepared.skip(blocks, self.source())?;
                return Ok(None);
            }
            Selected::Arm(tags) => Some(tags.as_slice()),
            Selected::All => None,
        };
        let cursor = prepared.enter(blocks, Some(self.source()), member, control)?;
        Ok(Some(cursor.grouped()))
    }

    fn new(blocks: RangeInclusive<u32>, outcomes: Outcomes) -> Self {
        let name = outcomes
            .events
            .expect("the event source is declared")
            .pop()
            .expect("the read requires one event entry");
        Self { blocks, name, selected: Selected::All }
    }

    fn storage(&self, client: &Client) -> Result<Resolved> {
        let first = *self.blocks.start();
        client
            .storage_at(self.name.clone(), first)
            .map_err(|failure| error::at(failure, &format!("events at block {first}")))
    }
}

impl RecordScan {
    fn try_new(
        storage: Resolved,
        selected: Selected,
        mut allocation: Charge,
    ) -> Result<Self, StoreError> {
        allocation.grow(size_of::<Self>())?;
        let EventRecord { record, event, position: _ } = storage.event_record()?;
        let outer = storage.outer(OuterEnum::Event)?.clone();
        if !outer.has_pallets() {
            return Err(StoreError::UnsupportedMetadata);
        }
        let field = Arc::new(Field::new("record", DataType::Null, true));
        let scan = Program::reporting(
            &record,
            &Selection::new(field),
            Report::Event(event),
            &mut allocation,
        )
        .map_err(alignment_error)?;
        Ok(Self { scan, outer, selected, storage, allocation })
    }
}

fn base_schema() -> SchemaRef {
    Arc::new(Schema::new([
        Arc::new(Field::new("block", DataType::UInt32, false)),
        Arc::new(Field::new("event", DataType::UInt32, true)),
    ]))
}

fn members(record: &FieldRef) -> Result<&[FieldRef]> {
    let DataType::Struct(fields) = record.data_type() else {
        return Err(error::defect("event record is not a struct"));
    };
    Ok(fields)
}

fn schema_of(selection: &Selection, direct: usize, payload: Option<FieldRef>) -> Result<SchemaRef> {
    let mut fields = Vec::from(base_schema().fields().as_ref());
    for (index, field) in members(selection.field())?.iter().enumerate() {
        if index != direct {
            fields.push(Arc::new(field.as_ref().clone().with_nullable(true)));
        } else if payload.is_none() {
            fields
                .extend(members(field)?.iter().filter(|child| child.name() != "encoded").cloned());
        }
    }
    fields.push(match payload {
        Some(field) => field,
        None => Arc::new(Field::new("encoded", DataType::Binary, true)),
    });
    Ok(Arc::new(Schema::new(fields)))
}

pub(crate) fn fields(
    client: &Client,
    head: u32,
    arm: Option<&calls::Arm>,
    charge: &mut Charge,
) -> Result<SchemaRef> {
    let mut scratch = charge.split(0);
    let blocks = head..=head;
    let sources = client
        .timeline(Kind::Sources, String::new(), String::new(), blocks.clone())
        .map_err(|failure| failure.into_error().context("events"))?;
    let Some(source) = sources.last().and_then(|row| row.sources().0) else {
        return Ok(base_schema());
    };
    let rows = client
        .timeline(Kind::Storage, source.pallet.clone(), source.name.clone(), blocks)
        .map_err(|failure| failure.into_error().context("events"))?;
    let Some(Ok(Some(definition))) =
        rows.last().map(shukuzo_store::code::declared::Row::definition)
    else {
        return Ok(base_schema());
    };
    let Ok(EventRecord { record, event: _, position: direct }) = EventRecord::of(definition) else {
        return Ok(base_schema());
    };
    let (selection, _owner) = Shape::bound("record", record.tree, &mut scratch)
        .and_then(|shape| shape.finish(FieldMode::Public))
        .map_err(error::external("events"))?;
    let payload = arm.map(|arm| arm.payload_field(client, Kind::Event, charge)).transpose()?;
    schema_of(&selection, direct, payload)
}

fn view(statement: &Statement, table: EventsTable, entries: BTreeSet<Entry>) -> Result<ViewTable> {
    let blocks = table.blocks.clone();
    let plan =
        LogicalPlanBuilder::scan("events", datasource::provider_as_source(Arc::new(table)), None)?;
    status::table(statement, plan.build()?, Some(entries), blocks)
}

#[derive(Clone, Copy)]
pub(crate) enum RecordFields {
    Fixed,
    Aligned,
}

pub(crate) fn fixed(projection: &storage::Projection) -> bool {
    projection.columns.as_ref().is_some_and(|columns| {
        columns.iter().all(|name| {
            matches!(name.as_str(), "block" | "timestamp" | "event" | "pallet" | "name" | "encoded")
        })
    })
}

pub(crate) fn ordinary(
    statement: &Statement,
    written: &TableReference,
    blocks: RangeInclusive<u32>,
    arm: Option<&calls::Arm>,
    fields: RecordFields,
    catalogue: SchemaRef,
) -> Result<ViewTable> {
    let reader = Reader::open(statement, blocks.clone(), written)?;
    let typed = match arm {
        Some(arm) => Some(calls::Runs::open(
            &statement.client,
            Kind::Event,
            arm,
            &blocks,
            &mut Charge::default(),
        )?),
        None => None,
    };
    let input = Input::try_new(statement, reader, typed, fields)?;
    let schema = match &input.record {
        Some((selection, direct)) => {
            let payload = input.typed.as_ref().map(|runs| Arc::clone(runs.aligned().field()));
            block::time::fields(&schema_of(selection, *direct, payload)?)
        }
        None => catalogue,
    };
    let entries = input.reader.entries();
    let table = EventsTable {
        input: Arc::new(input),
        output: None,
        mode: ScanMode::Ordinary,
        schema,
        blocks,
    };
    view(statement, table, entries)
}

pub(crate) fn indexed(
    statement: &Statement,
    entry: Entry,
    value: &ScalarValue,
    blocks: RangeInclusive<u32>,
    written: &str,
) -> Result<ViewTable> {
    if blocks.is_empty() {
        let mut charge = Charge::default();
        let empty =
            fields(&statement.client, statement.client.open().head.number, None, &mut charge)?;
        return Ok(ViewTable::new(table::empty(empty)?, None));
    }
    let reader = Reader::open(statement, blocks.clone(), &written)?;
    let request = Request::new(statement, &entry, Occurrence::Events, value);
    let input = Input::try_new(statement, reader, None, RecordFields::Aligned)?;
    let schema = match &input.record {
        Some((selection, direct)) => schema_of(selection, *direct, None)?,
        None => base_schema(),
    };
    let mut entries = input.reader.entries();
    let _ = entries.insert(entry);
    let table = EventsTable {
        input: Arc::new(input),
        output: None,
        mode: ScanMode::Indexed(Arc::new(request)),
        schema,
        blocks: blocks.clone(),
    };
    view(statement, table, entries)
}

struct Input {
    reader: Reader,
    typed: Option<calls::Runs>,
    record: Option<(Selection, usize)>,
    first: Option<u32>,
}

struct Compiled {
    run: Run,
    records: RecordScan,
    decoding: Decoding,
}

struct Decoding {
    outer: Stored,
    output: Programs,
    predicate: Option<(Arc<Predicate>, Programs)>,
    errors: crate::errors::Errors,
}

struct Programs {
    sources: Vec<Source>,
    sides: [Option<Program>; 2],
    value: Option<calls::Payload>,
}

impl Input {
    fn try_new(
        statement: &Statement,
        reader: Reader,
        typed: Option<calls::Runs>,
        fields: RecordFields,
    ) -> Result<Self> {
        let mut input = Self { reader, typed, record: None, first: None };
        if matches!(fields, RecordFields::Fixed) {
            return Ok(input);
        }
        let mut scratch = Charge::default();
        let mut records = Vec::new();
        for (blocks, name) in input.reader.sources() {
            let rows = storage::Rows::changes(
                &input.reader.client,
                Kind::Storage,
                &name.pallet,
                &name.name,
                &blocks,
                &mut scratch,
            )?;
            for (_, span, row) in rows.typed(&blocks) {
                if let Ok(Some(definition)) = row.definition() {
                    table::push(
                        &mut records,
                        (*span.start(), Arc::clone(definition)),
                        &mut scratch,
                    )
                    .map_err(StoreError::from)
                    .map_err(at_block(*span.start()))?;
                }
            }
        }
        let mut fold = storage::Fold::new(String::from("record"), Vec::new());
        let mut direct = None;
        let mut start = 0;
        for (index, (_, definition)) in records.iter().enumerate().rev() {
            let Ok(record) = EventRecord::of(definition) else { continue };
            let _ = direct.get_or_insert(record.position);
            if fold
                .push(index, record.record.tree, &mut scratch)
                .map_err(error::external("events"))?
                .is_some()
            {
                start = index + 1;
                input.first = Some(records.get(start).expect("the newest record aligns").0);
                break;
            }
        }
        if let Some(direct) = direct {
            let shape = fold.finish(start, &mut scratch).map_err(error::external("events"))?;
            let ss58 = statement.client.format();
            let (selection, _owner) =
                shape.finish(FieldMode::Public).map_err(error::external("events"))?;
            input.record = Some((selection.with_ss58(ss58), direct));
        }
        Ok(input)
    }

    fn enter(&self, block: u32, first: error::declared::Rule, charge: &mut Charge) -> Result<Run> {
        let mut run = self.reader.enter(block, first)?;
        if self.first.is_some_and(|boundary| block < boundary) {
            return Err(error::external("events")(AlignmentError::Incompatible));
        }
        if let Some(typed) = &self.typed {
            typed.check(block, charge)?;
            run.selected = match typed.indices(block) {
                Some(tags) => Selected::Arm(tags),
                None => Selected::Absent,
            };
        }
        Ok(run)
    }
}

impl Projection {
    fn layout(&self, input: &Input) -> Result<(Vec<Source>, [Option<Selection>; 2])> {
        let schema = &self.schema;
        let mut columns = Vec::new();
        let selections = match &input.record {
            Some((selection, direct)) => self.columns(selection, *direct, &mut columns)?,
            None => [None, None],
        };
        let sources = schema
            .fields()
            .iter()
            .map(|field| match field.name().as_str() {
                "block" => Source::Block,
                "timestamp" => Source::Timestamp,
                "event" => Source::Index,
                "value" => Source::Value,
                "encoded" => Source::Encoded,
                "pallet" => Source::Pallet,
                "name" => Source::Name,
                _ => {
                    columns
                        .iter()
                        .find(|(name, _)| *name == field.name())
                        .expect("a selected record field")
                        .1
                }
            })
            .collect();
        Ok((sources, selections))
    }

    fn columns<'field>(
        &self,
        selection: &'field Selection,
        direct: usize,
        columns: &mut Vec<(&'field str, Source)>,
    ) -> Result<[Option<Selection>; 2]> {
        let (mut before, mut after) = (Vec::new(), Vec::new());
        for (index, field) in members(selection.field())?.iter().enumerate() {
            if index == direct || self.schema.fields().find(field.name()).is_none() {
                continue;
            }
            let (side, paths) = if index < direct {
                (Side::Before, &mut before)
            } else {
                (Side::After, &mut after)
            };
            columns.push((field.name().as_str(), Source::Record { side, slot: paths.len() }));
            paths.push([index]);
        }
        Ok([project_side(selection, &before)?, project_side(selection, &after)?])
    }

    fn compile(&self, input: &Input, run: &Run, records: &mut RecordScan) -> Result<Programs> {
        let (sources, [before_sel, after_sel]) = self.layout(input)?;
        let sides = match (before_sel, after_sel) {
            (None, None) => [None, None],
            (before, after) => {
                let EventRecord { record, event: _, position } =
                    records.storage.event_record().map_err(error::external("events"))?;
                let Tree::Record(fields) = record.tree.body() else {
                    return Err(error::external("events")(StoreError::UnsupportedEventShape));
                };
                let alloc = &mut records.allocation;
                [
                    compile_side(fields, 0..position, before.as_ref(), &record, alloc)?,
                    compile_side(
                        fields,
                        position + 1..fields.len(),
                        after.as_ref(),
                        &record,
                        alloc,
                    )?,
                ]
            }
        };
        let value = if let Some(runs) = &input.typed
            && self.schema.fields().find("value").is_some()
        {
            let selection = match &self.value {
                Some(selection) => selection.as_ref(),
                None => runs.aligned(),
            };
            runs.payload(*run.blocks.start(), selection, &mut records.allocation)?
        } else {
            None
        };
        Ok(Programs { sources, sides, value })
    }
}

fn project_side(selection: &Selection, paths: &[[usize; 1]]) -> Result<Option<Selection>> {
    if paths.is_empty() {
        return Ok(None);
    }
    let refs: Vec<_> = paths.iter().map(<[usize; 1]>::as_slice).collect();
    Ok(Some(selection.project(&refs).map_err(error::external("events"))?))
}

fn compile_side(
    fields: &[(Option<String>, Tree)],
    range: Range<usize>,
    selection: Option<&Selection>,
    record: &Binding<'_>,
    allocation: &mut Charge,
) -> Result<Option<Program>> {
    let Some(selection) = selection else { return Ok(None) };
    let slice = fields.get(range.clone()).expect("event field position lies in record");
    let mut members = Vec::with_capacity(slice.len());
    for (offset, (name, tree)) in slice.iter().enumerate() {
        let label = match name {
            Some(name) => name.clone(),
            None => format!("_{}", range.start + offset),
        };
        members.push((Some(label), tree.clone()));
    }
    let tree = Tree::Record(members);
    let binding = Binding { tree: &tree, definitions: record.definitions, outer: record.outer };
    Ok(Some(Program::declared(&binding, selection, allocation).map_err(error::external("events"))?))
}

struct Projection {
    schema: SchemaRef,
    value: Option<Arc<Selection>>,
}

#[derive(Clone, Copy)]
enum Source {
    Block,
    Timestamp,
    Index,
    Value,
    Encoded,
    Pallet,
    Name,
    Record { side: Side, slot: usize },
}

const _: () = assert!(
    size_of::<Source>() <= 3 * size_of::<usize>(),
    "each projected column stores at most its source and two positions",
);

#[derive(Clone)]
enum ScanMode {
    Ordinary,
    Indexed(Arc<Request>),
}

#[derive(Clone)]
pub(crate) struct EventsTable {
    input: Arc<Input>,
    output: Option<Arc<Selection>>,
    mode: ScanMode,
    schema: SchemaRef,
    blocks: RangeInclusive<u32>,
}

impl fmt::Debug for EventsTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EventsTable").field("blocks", &self.blocks).finish()
    }
}

impl EventsTable {
    pub(crate) fn narrow(&self, expressions: &[Expr]) -> Result<Option<Self>> {
        if self.output.is_some() {
            return Ok(None);
        }
        let Some(selection) = self.value_selection(expressions)? else { return Ok(None) };
        let mut narrowed = self.clone();
        narrowed.output = Some(selection);
        Ok(Some(narrowed))
    }

    fn value_selection(&self, expressions: &[Expr]) -> Result<Option<Arc<Selection>>> {
        let Some(runs) = &self.input.typed else { return Ok(None) };
        let field = runs.aligned().field();
        let Some(paths) =
            history::ValuePaths::member_paths(expressions, field.data_type(), |column| {
                column.name == "value"
            })?
        else {
            return Ok(None);
        };
        if paths.is_empty() {
            return Ok(None);
        }
        let paths: Vec<_> = paths.iter().map(Vec::as_slice).collect();
        let selected = runs.aligned().project(&paths).map_err(error::external("events"))?;
        if selected.field() == field {
            return Ok(None);
        }
        Ok(Some(Arc::new(selected)))
    }
}

#[tonic::async_trait]
impl TableProvider for EventsTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Exact; filters.len()])
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let mut projected_schema = match projection {
            Some(columns) => Arc::new(self.schema.project(columns)?),
            None => self.schema(),
        };
        if let Some(selection) = &self.output
            && let Some((position, _)) = projected_schema.fields().find("value")
        {
            let mut fields = Vec::from(projected_schema.fields().as_ref());
            *fields.get_mut(position).expect("the projected value column") =
                Arc::clone(selection.field());
            projected_schema = Arc::new(Schema::new(fields));
        }
        let selected = block::narrow(&self.input.reader.client, self.blocks.clone(), filters)?;
        if selected.is_empty() {
            return Ok(Arc::new(EmptyExec::new(projected_schema)));
        }
        let order = crate::order::properties(&projected_schema, &["block", "event"]);
        let properties = Arc::new(block::time::order(order, &self.input.reader.client, &selected)?);
        let name = match self.mode {
            ScanMode::Ordinary => calls::Name::parse(filters.iter()),
            ScanMode::Indexed(_) => None,
        };
        let mode = if self.input.typed.is_some() || name.is_some() {
            let reader = &self.input.reader;
            ScanMode::Indexed(Request::member(&reader.client, Occurrence::EventNames))
        } else {
            self.mode.clone()
        };
        Ok(Arc::new(EventsScan {
            input: Arc::clone(&self.input),
            mode,
            output: Arc::new(Projection { schema: projected_schema, value: self.output.clone() }),
            predicate: Predicate::compile(
                state,
                &self.schema,
                filters.iter().filter(|filter| {
                    !predicate::ranged(filter)
                        && !name.as_ref().is_some_and(|arm| arm.answers(filter))
                }),
            )?,
            name,
            blocks: selected,
            direction: Direction::Forward,
            limit,
            properties,
        }))
    }
}

#[derive(Clone)]
pub(crate) struct EventsScan {
    input: Arc<Input>,
    mode: ScanMode,
    output: Arc<Projection>,
    predicate: Option<Arc<Predicate>>,
    name: Option<calls::Name>,
    blocks: RangeInclusive<u32>,
    direction: Direction,
    limit: Option<usize>,
    properties: Arc<PlanProperties>,
}

impl fmt::Debug for EventsScan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Events").field("blocks", &self.blocks).finish()
    }
}

impl DisplayAs for EventsScan {
    fn fmt_as(&self, _display: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let kind = match self.mode {
            ScanMode::Ordinary => "Events",
            ScanMode::Indexed(_) => "IndexedEvents",
        };
        write!(f, "{kind}: blocks={}..={}", self.blocks.start(), self.blocks.end())
    }
}

impl ExecutionPlan for EventsScan {
    fn name(&self) -> &str {
        "Events"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        match &self.predicate {
            Some(predicate) => f(&predicate.expression),
            None => Ok(TreeNodeRecursion::Continue),
        }
    }

    fn with_new_children(
        // plainstyle-allow(receiver-type): DataFusion's `ExecutionPlan` declares this method with an `Arc<Self>` receiver.
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(error::defect("Events has no inputs"));
        }
        Ok(self)
    }

    fn try_pushdown_sort(
        &self,
        order: &[PhysicalSortExpr],
    ) -> Result<SortOrderPushdownResult<Arc<dyn ExecutionPlan>>> {
        crate::order::pushdown(self, order, |direction, properties| {
            let mut scan = self.clone();
            scan.direction = direction;
            scan.properties = properties;
            Arc::new(scan)
        })
    }

    fn fetch(&self) -> Option<usize> {
        self.limit
    }

    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        let mut scan = self.clone();
        scan.limit = crate::order::fetch(self.limit, limit);
        Some(Arc::new(scan))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(error::defect("Events reads one partition"));
        }
        let control = context.session_config().get_extension::<StatementControl>();
        match &self.mode {
            ScanMode::Ordinary => Ok(self.execute_ordinary(context, control)),
            ScanMode::Indexed(indexed) => {
                Ok(self.execute_indexed(Arc::clone(indexed), context, control))
            }
        }
    }
}

/// Whether an event's posting holds every column of `schema`.
fn posted(schema: &SchemaRef) -> bool {
    schema.fields().iter().all(|field| {
        matches!(field.name().as_str(), "block" | "timestamp" | "event" | "pallet" | "name")
    })
}

impl EventsScan {
    pub(crate) fn unfiltered_blocks(&self) -> Option<RangeInclusive<u32>> {
        if self.predicate.is_some() || matches!(self.mode, ScanMode::Indexed(_)) {
            return None;
        }
        Some(self.blocks.clone())
    }

    pub(crate) fn describe(&self) -> Result<String> {
        let mut detail = format!("events {}", session::execution::blocks(&self.blocks));
        if matches!(self.mode, ScanMode::Indexed(_)) {
            detail.push_str(", index key given");
        }
        predicate::describe(&mut detail, self.direction, self.limit, self.predicate.as_deref())?;
        if self.index_only() {
            detail.push_str(", index only");
        } else if self.predicate.is_none() && self.output.schema.fields().is_empty() {
            detail.push_str(", no column decoded");
        }
        Ok(detail)
    }

    /// Whether every column read is one the index postings hold.
    fn index_only(&self) -> bool {
        matches!(self.mode, ScanMode::Indexed(_))
            && posted(&self.output.schema)
            && self.predicate.as_ref().is_none_or(|predicate| posted(&predicate.schema))
    }

    fn execute_ordinary(
        &self,
        context: Arc<TaskContext>,
        control: Option<Arc<StatementControl>>,
    ) -> SendableRecordBatchStream {
        let scan = self.clone();
        let batch_size = table::batch_size(&context);
        table::stream(Arc::clone(&self.output.schema), context, move || {
            let mut stream = EventsStream::open(scan, control, batch_size);
            Ok(core::iter::from_fn(move || stream.next_result()))
        })
    }

    fn execute_indexed(
        &self,
        indexed: Arc<Request>,
        context: Arc<TaskContext>,
        control: Option<Arc<StatementControl>>,
    ) -> SendableRecordBatchStream {
        let mut scan = self.clone();
        let batch_rows =
            schema::batch_rows(&self.output.schema).min(table::batch_size(&context).get());
        table::stream(Arc::clone(&self.output.schema), context, move || {
            let mut admit = Charge::default();
            let first = match scan.direction {
                Direction::Forward => *scan.blocks.start(),
                Direction::Reverse => *scan.blocks.end(),
            };
            let mut prepared = indexed.prepare(scan.blocks.clone(), scan.direction);
            let active = scan.indexed_run(first, &prepared, &mut admit)?;
            let cursor = active.cursor(&mut prepared, control.clone())?;
            let mut state = IndexedCursor {
                prepared,
                cursor,
                batch_rows,
                reply: ReplyBuffer::new(admit.split(0)),
                admit,
                active,
                compiled: None,
            };
            Ok(core::iter::from_fn(move || {
                poll_indexed_batch(&mut state, &mut scan, control.as_ref())
            }))
        })
    }

    fn indexed_rule(&self) -> error::declared::Rule {
        if self.name.is_some() || self.input.typed.is_some() {
            error::declared::Rule::Events
        } else {
            error::declared::Rule::Account
        }
    }

    fn indexed_run(
        &self,
        block: u32,
        prepared: &lookup::Prepared,
        admit: &mut Charge,
    ) -> Result<Run> {
        let mut scratch = admit.split(0);
        let mut run = self.input.enter(block, self.indexed_rule(), &mut scratch)?;
        if let Some(name) = &self.name {
            let storage = run.storage(&self.input.reader.client)?;
            let outer = storage.outer(OuterEnum::Event).map_err(at_block(block))?;
            if !outer.has_pallets() {
                return Err(run_error(
                    *run.blocks.start(),
                    *run.blocks.end(),
                    StoreError::UnsupportedMetadata,
                ));
            }
            run.selected = name.select(outer);
        } else if self.input.typed.is_none()
            && let Some((span, _)) =
                self.input.reader.sources().find(|(range, _)| range.contains(&block))
        {
            let start = match self.input.first {
                Some(boundary) => (*span.start()).max(boundary),
                None => *span.start(),
            };
            let step = prepared.step_span(block)?;
            if let Some(limit) = crate::preparation::overlap(start..=*span.end(), &step) {
                run.blocks = self.extend_account_run(run.blocks, &limit);
            }
        }
        Ok(run)
    }

    fn extend_account_run(
        &self,
        mut blocks: RangeInclusive<u32>,
        limit: &RangeInclusive<u32>,
    ) -> RangeInclusive<u32> {
        let mut cursor = match self.direction {
            Direction::Forward => blocks.end().checked_add(1),
            Direction::Reverse => blocks.start().checked_sub(1),
        };
        // Bound: each step advances by at least one block toward the end of `limit`.
        while let Some(next) = cursor.filter(|next| limit.contains(next)) {
            let Ok(more) = self.input.reader.enter(next, error::declared::Rule::Account) else {
                break;
            };
            blocks = match self.direction {
                Direction::Forward => {
                    cursor = more.blocks.end().checked_add(1);
                    *blocks.start()..=(*more.blocks.end()).min(*limit.end())
                }
                Direction::Reverse => {
                    cursor = more.blocks.start().checked_sub(1);
                    (*more.blocks.start()).max(*limit.start())..=*blocks.end()
                }
            };
        }
        blocks
    }

    fn repeat(&self, block: u32, batch: &RecordBatch, admit: &mut Charge) -> Result<RecordBatch> {
        let mut columns = Vec::from(batch.columns());
        for (position, field) in self.output.schema.fields().iter().enumerate() {
            let mut window = admit.split(0);
            let column: ArrayRef = match field.name().as_str() {
                "block" => {
                    window.grow(batch.num_rows() * size_of::<u32>()).map_err(memory)?;
                    Arc::new(UInt32Array::from(vec![block; batch.num_rows()]))
                }
                "timestamp" => timestamps(
                    &self.input.reader.client,
                    core::iter::repeat_n(Some(block), batch.num_rows()),
                    &mut window,
                )?,
                _ => continue,
            };
            *columns.get_mut(position).expect("one output per projected source") =
                schema::output::array(&column, window).map_err(error::external("events"))?;
        }
        Ok(RecordBatch::try_new_with_options(
            batch.schema(),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
        )?)
    }

    fn compile(&self, run: Run, charge: &mut Charge) -> Result<Compiled> {
        let mut records = run.scan(&self.input.reader, charge)?;
        if let Some(name) = &self.name {
            records.selected = name.select(&records.outer);
        }
        let output = self.output.compile(&self.input, &run, &mut records)?;
        let predicate = if let Some(predicate) = &self.predicate {
            let value = if let (Some(paths), Some(runs)) = (&predicate.paths, &self.input.typed) {
                let borrowed: Vec<_> = paths.iter().map(Vec::as_slice).collect();
                Some(Arc::new(
                    runs.aligned().project(&borrowed).map_err(error::external("events"))?,
                ))
            } else {
                None
            };
            let columns = Projection { schema: Arc::clone(&predicate.schema), value };
            let programs = columns.compile(&self.input, &run, &mut records)?;
            Some((Arc::clone(predicate), programs))
        } else {
            None
        };
        let reader = &self.input.reader;
        let errors = crate::errors::Errors::new(
            &reader.client,
            crate::errors::ResolutionPoint::Execution,
            charge.split(0),
        );
        let decoding = Decoding { outer: records.outer.clone(), output, predicate, errors };
        Ok(Compiled { run, records, decoding })
    }
}

fn poll_indexed_batch(
    state: &mut IndexedCursor,
    scan: &mut EventsScan,
    control: Option<&Arc<StatementControl>>,
) -> Option<Result<RecordBatch>> {
    if scan.limit == Some(0) {
        return None;
    }
    let batch = next_indexed_batch(state, scan, control);
    table::delivered(&mut scan.limit, batch)
}

/// One run of consecutive blocks sharing the same stored `System.Events` value.
struct ValueSpan {
    span: RangeInclusive<u32>,
    value: Option<Vec<u8>>,
    hold: Charge,
}

/// One stored value covers the remaining blocks of the span.
struct PendingRepeat {
    bytes: Vec<u8>,
    hold: Charge,
    decoded: Option<RecordBatch>,
    blocks: RangeInclusive<u32>,
}

/// Active state for walking one runtime identity `Run` over `span`.
struct ActiveRun {
    span: RangeInclusive<u32>,
    writes: history::KeyWrites,
    write_buffer: VecDeque<history::KeyWrite>,
    buffer_charge: Charge,
    /// For `Forward`: `(start_block, stored_bytes, charge)` currently in force.
    forward_active: Option<(u32, Option<Vec<u8>>, Charge)>,
    /// For `Reverse`: last block not yet covered by a write.
    reverse_end: Option<u32>,
    finished: bool,
}

struct EventsStream {
    scan: EventsScan,
    control: Option<Arc<StatementControl>>,
    batch_rows: NonZeroUsize,
    admit: Charge,
    remaining: Option<RangeInclusive<u32>>,
    compiled: Option<Compiled>,
    active_run: Option<ActiveRun>,
    singles: Vec<(u32, Vec<u8>)>,
    singles_charge: Charge,
    singles_bytes: usize,
    singles_events: usize,
    repeat: Option<PendingRepeat>,
}

impl EventsStream {
    fn open(
        scan: EventsScan,
        control: Option<Arc<StatementControl>>,
        batch_size: NonZeroUsize,
    ) -> Self {
        let mut admit = Charge::default();
        let remaining = Some(scan.blocks.clone());
        let row_limit = schema::batch_rows(&scan.output.schema).min(batch_size.get());
        let rows = row_limit.min(scan.limit.unwrap_or(row_limit));
        let batch_rows = NonZeroUsize::new(rows).unwrap_or(NonZeroUsize::MIN);
        let singles_charge = admit.split(0);
        Self {
            scan,
            control,
            batch_rows,
            admit,
            remaining,
            compiled: None,
            active_run: None,
            singles: Vec::new(),
            singles_charge,
            singles_bytes: 0,
            singles_events: 0,
            repeat: None,
        }
    }

    fn next_result(&mut self) -> Option<Result<RecordBatch>> {
        if self.scan.limit == Some(0) {
            return None;
        }
        let batch = self.next_batch();
        table::delivered(&mut self.scan.limit, batch)
    }

    fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        // Bound: each pass emits one pending batch/repeat or advances across finite runs and writes.
        loop {
            if self.repeat.as_ref().is_some_and(|repeat| !repeat.blocks.is_empty()) {
                if let Some(batch) = self.emit_repeat()? {
                    return Ok(Some(batch));
                }
                continue;
            }
            if self.singles_ready()
                && let Some(batch) = self.flush_singles()?
            {
                return Ok(Some(batch));
            }
            if self.active_run.is_none() {
                if self.remaining.is_none() {
                    return Ok(None);
                }
                self.active_run = Some(self.open_run()?);
                continue;
            }
            let next = self.next_value_span()?;
            if let Some(span) = next {
                if let Some(batch) = self.consume_value_span(span)? {
                    return Ok(Some(batch));
                }
                continue;
            }
            let batch = self.flush_singles()?;
            self.active_run = None;
            if !self.continues_run() {
                self.compiled = None;
                self.repeat = None;
            }
            if batch.is_some() {
                return Ok(batch);
            }
        }
    }

    fn continues_run(&self) -> bool {
        let current = self.compiled.as_ref().expect("the run is bound");
        self.remaining.as_ref().is_some_and(|range| {
            current.run.blocks.contains(&history::first(range, self.scan.direction))
        })
    }

    fn singles_ready(&self) -> bool {
        let full = self.singles_bytes >= table::BATCH_BYTES
            || self.singles_events >= self.batch_rows.get();
        !self.singles.is_empty() && (self.scan.limit.is_some() || full)
    }

    fn emit_repeat(&mut self) -> Result<Option<RecordBatch>> {
        let repeat = self.repeat.as_mut().expect("a repeated span is pending");
        let block = match self.scan.direction {
            Direction::Forward => repeat.blocks.next(),
            Direction::Reverse => repeat.blocks.next_back(),
        };
        let block = block.expect("the span has a block to emit");
        if let Some(batch) = &mut repeat.decoded {
            if let Some(left) = self.scan.limit
                && left < batch.num_rows()
            {
                *batch = batch.slice(0, left);
            }
            return self.scan.repeat(block, batch, &mut self.admit).map(Some);
        }
        let compiled = self.compiled.as_mut().expect("the pending span has an active run");
        let batch = compiled.single(&self.scan, block, &repeat.bytes, &mut repeat.hold)?;
        // Only a predicate can distinguish blocks covered by the same value.
        if self.scan.predicate.is_none() {
            if let Some(decoded) = &batch {
                repeat.decoded = Some(decoded.clone());
            } else {
                self.repeat = None;
            }
        }
        Ok(batch)
    }

    fn consume_value_span(&mut self, value_span: ValueSpan) -> Result<Option<RecordBatch>> {
        let ValueSpan { span, value, hold } = value_span;
        let previous = self.repeat.take();
        let Some(bytes) = value else {
            drop(hold);
            return Ok(None);
        };
        let first = *span.start();
        let last = *span.end();
        // The same write can still be in force when the next file starts.
        if let Some(mut repeat) = previous
            && repeat.bytes == bytes
        {
            repeat.blocks = span;
            self.repeat = Some(repeat);
            return Ok(None);
        }
        let file = self.active_run.as_ref().expect("the span belongs to the current file");
        if first == last && !(file.finished && self.continues_run()) {
            let count = peek_event_count(first, &bytes)?;
            drop(hold);
            self.singles_charge.grow(size_of::<(u32, Vec<u8>)>() + bytes.len()).map_err(memory)?;
            self.singles_bytes = self.singles_bytes.saturating_add(bytes.len());
            self.singles_events = self.singles_events.saturating_add(
                usize::try_from(count).expect("a u32 event count fits the address space"),
            );
            self.singles.push((first, bytes));
            return Ok(None);
        }
        let flushed = self.flush_singles()?;
        self.repeat = Some(PendingRepeat { bytes, hold, decoded: None, blocks: span });
        Ok(flushed)
    }

    fn flush_singles(&mut self) -> Result<Option<RecordBatch>> {
        if self.singles.is_empty() {
            return Ok(None);
        }
        let compiled = self.compiled.as_mut().expect("pending singles belong to the active run");
        let items = core::mem::take(&mut self.singles);
        let held = core::mem::replace(&mut self.singles_charge, self.admit.split(0));
        self.singles_bytes = 0;
        self.singles_events = 0;
        let mut rows = Candidates::new(&mut self.admit);
        for (block, bytes) in &items {
            open_records(
                &compiled.records,
                *block,
                Some(bytes),
                None,
                &mut self.admit,
                |records, _| rows.append(records, self.scan.direction),
            )?;
        }
        let batch = compiled.decoding.batch(&self.scan, rows, &mut self.admit)?;
        drop(items);
        drop(held);
        Ok(batch)
    }

    fn next_value_span(&mut self) -> Result<Option<ValueSpan>> {
        let writes = if self.scan.limit.is_some() { 1 } else { KEY_WRITE_BATCH_LEN };
        let write_bound = NonZeroUsize::new(writes).expect("the scan still needs rows");
        // Bound: each pass consumes one write or reaches the end of this run.
        loop {
            let active = self.active_run.as_mut().expect("the next run is open");
            if active.finished {
                return Ok(None);
            }
            let next_write = pop_next_write(active, write_bound, &mut self.admit)?;
            let finished = active.finished;
            let first = *active.span.start();
            let last = *active.span.end();
            let emitted = match self.scan.direction {
                Direction::Forward => self.step_forward_span(last, next_write)?,
                Direction::Reverse => self.step_reverse_span(first, next_write)?,
            };
            if finished || emitted.is_some() {
                return Ok(emitted);
            }
        }
    }

    fn step_forward_span(
        &mut self,
        last: u32,
        next_write: Option<history::KeyWrite>,
    ) -> Result<Option<ValueSpan>> {
        let active = self.active_run.as_mut().expect("the next run is open");
        match next_write {
            Some(history::KeyWrite { block: write_block, bytes: new_bytes }) => {
                let new_hold = charge_optional_bytes(&mut self.admit, new_bytes.as_deref())?;
                let Some((start, prev_bytes, prev_hold)) = active.forward_active.take() else {
                    active.forward_active = Some((write_block, new_bytes, new_hold));
                    return Ok(None);
                };
                if prev_bytes.as_deref() == new_bytes.as_deref() {
                    drop(new_hold);
                    active.forward_active = Some((start, prev_bytes, prev_hold));
                    return Ok(None);
                }
                active.forward_active = Some((write_block, new_bytes, new_hold));
                if write_block > start {
                    return Ok(Some(ValueSpan {
                        span: start..=(write_block - 1),
                        value: prev_bytes,
                        hold: prev_hold,
                    }));
                }
                Ok(None)
            }
            None => {
                let final_span = active.forward_active.take();
                Ok(final_span.filter(|(start, _, _)| *start <= last).map(|(start, bytes, hold)| {
                    ValueSpan { span: start..=last, value: bytes, hold }
                }))
            }
        }
    }

    fn step_reverse_span(
        &mut self,
        first: u32,
        next_write: Option<history::KeyWrite>,
    ) -> Result<Option<ValueSpan>> {
        let active = self.active_run.as_mut().expect("the next run is open");
        match next_write {
            Some(history::KeyWrite { block: write_block, bytes }) => {
                let Some(end) = active.reverse_end else { return Ok(None) };
                active.reverse_end =
                    write_block.checked_sub(1).filter(|&previous| previous >= first);
                if write_block <= end {
                    let hold = charge_optional_bytes(&mut self.admit, bytes.as_deref())?;
                    return Ok(Some(ValueSpan { span: write_block..=end, value: bytes, hold }));
                }
            }
            None => {
                let remaining_end = active.reverse_end.take();
                if let Some(end) = remaining_end
                    && first <= end
                {
                    let (seed, hold) = self.seed_at(first)?;
                    return Ok(Some(ValueSpan { span: first..=end, value: seed, hold }));
                }
            }
        }
        Ok(None)
    }

    fn open_run(&mut self) -> Result<ActiveRun> {
        let range = self.remaining.take().expect("the scan has another block");
        let block = history::first(&range, self.scan.direction);
        if self.compiled.is_none() {
            let mut scratch = self.admit.split(0);
            let run = self.scan.input.enter(block, error::declared::Rule::Events, &mut scratch)?;
            self.compiled = Some(self.scan.compile(run, &mut self.admit)?);
        }
        let reader = &self.scan.input.reader;
        let current = self.compiled.as_ref().expect("the run is bound");
        let entry = current.run.source();
        let blocks = crate::preparation::overlap(current.run.blocks.clone(), &range)
            .expect("the run meets this scan");
        let (captured, span) = history::Capture::entered(
            &reader.client,
            &entry,
            &blocks,
            self.scan.direction,
            "events",
        )?;
        reader
            .client
            .require_state_range(span.clone())
            .map_err(|failure| failure.into_error().context("events"))?;
        reader
            .client
            .require(captured.id, BTreeSet::from([entry.clone()]), span.clone())
            .map_err(error::remote("events"))?;
        self.remaining = history::after(&range, &span, self.scan.direction);
        let first = *span.start();
        let last = *span.end();
        let after_first = if first < last { (first + 1)..=last } else { RangeInclusive::new(1, 0) };
        let writes = history::key_writes(
            captured,
            history::KeyWriteSpec {
                entry,
                key: &current.run.name.prefix,
                blocks: &after_first,
                direction: self.scan.direction,
            },
            self.control.clone(),
        )?;
        let (forward_active, reverse_end) = match self.scan.direction {
            Direction::Forward => {
                let (seed, hold) = self.seed_at(first)?;
                (Some((first, seed, hold)), None)
            }
            Direction::Reverse => (None, Some(last)),
        };
        Ok(ActiveRun {
            span,
            writes,
            write_buffer: VecDeque::new(),
            buffer_charge: self.admit.split(0),
            forward_active,
            reverse_end,
            finished: false,
        })
    }

    fn seed_at(&mut self, block: u32) -> Result<(Option<Vec<u8>>, Charge)> {
        let current = self.compiled.as_ref().expect("a seed belongs to the current run");
        let mut reply = ReplyBuffer::new(self.admit.split(0));
        let mut rows = history::as_of_blocks(
            &self.scan.input.reader.client,
            &current.run.source(),
            &current.run.name.prefix,
            core::iter::once(block),
            Provenance::Applied,
            &mut reply,
            self.control.as_deref(),
        )
        .map_err(|failure| failure.context(format!("events at block {block}")))?;
        let Some(Some(row)) = rows.pop() else { return Ok((None, self.admit.split(0))) };
        let Some(value) = shukuzo_store::file::storage(row.payload).map_err(at_block(block))?
        else {
            return Ok((None, self.admit.split(0)));
        };
        let hold = charge_optional_bytes(&mut self.admit, Some(value.bytes))?;
        Ok((Some(Vec::from(value.bytes)), hold))
    }
}

fn charge_optional_bytes(admit: &mut Charge, bytes: Option<&[u8]>) -> Result<Charge> {
    let mut hold = admit.split(0);
    if let Some(value) = bytes {
        hold.grow(value.len()).map_err(memory)?;
    }
    Ok(hold)
}

fn pop_next_write(
    active: &mut ActiveRun,
    bound: NonZeroUsize,
    admit: &mut Charge,
) -> Result<Option<history::KeyWrite>> {
    if let Some(next) = active.write_buffer.pop_front() {
        return Ok(Some(next));
    }
    active.buffer_charge = admit.split(0);
    match active.writes.next_batch(bound, &mut active.buffer_charge)? {
        Some(batch) => {
            active.write_buffer.extend(batch);
            Ok(active.write_buffer.pop_front())
        }
        None => {
            active.finished = true;
            Ok(None)
        }
    }
}

fn peek_event_count(block: u32, mut bytes: &[u8]) -> Result<u32> {
    Ok(Compact::<u32>::decode(&mut bytes).map_err(StoreError::from).map_err(at_block(block))?.0)
}

struct Candidates<'input> {
    rows: Vec<(u32, Record<'input>)>,
    charge: Charge,
}

const _: () = assert!(
    size_of::<(u32, Record<'_>)>() <= 48,
    "a candidate borrows its record and event from the stored bytes",
);

impl<'input> Candidates<'input> {
    fn new(admit: &mut Charge) -> Self {
        Self { rows: Vec::new(), charge: admit.split(0) }
    }

    fn append(&mut self, records: Records<'input>, direction: Direction) -> Result<()> {
        let start = self.rows.len();
        let block = records.block;
        records.walk(|record| {
            table::push(&mut self.rows, (block, record), &mut self.charge)
                .map_err(StoreError::from)
                .map_err(at_block(block))
        })?;
        if direction == Direction::Reverse {
            self.rows.get_mut(start..).expect("the appended block is the suffix").reverse();
        }
        Ok(())
    }

    /// Appends the events of one block as its postings alone name them.
    fn append_posted(
        &mut self,
        outer: &Stored,
        block: u32,
        postings: &'input [Posting],
        direction: Direction,
    ) -> Result<()> {
        for posting in lookup::ordered(postings, direction) {
            let Ok([Some(pallet), Some(name)]) = outer.header(&posting.tags) else {
                return Err(at_record(block, posting.index)(StoreError::UnsupportedEventShape));
            };
            let record = Record {
                bytes: &posting.tags,
                index: posting.index,
                event_start: 0,
                event_len: 2,
                pallet,
                name,
            };
            table::push(&mut self.rows, (block, record), &mut self.charge)
                .map_err(StoreError::from)
                .map_err(at_block(block))?;
        }
        Ok(())
    }
}

fn timestamps<I: ExactSizeIterator<Item = Option<u32>>>(
    client: &Client,
    blocks: I,
    charge: &mut Charge,
) -> Result<ArrayRef> {
    block::time::gather(client, blocks.len(), blocks, charge)
}

impl Decoding {
    fn block(
        &mut self,
        scan: &EventsScan,
        records: Records<'_>,
        window: &mut Charge,
    ) -> Result<Option<RecordBatch>> {
        let mut rows = Candidates::new(window);
        rows.append(records, scan.direction)?;
        self.batch(scan, rows, window)
    }

    fn batch(
        &mut self,
        scan: &EventsScan,
        mut candidates: Candidates<'_>,
        admit: &mut Charge,
    ) -> Result<Option<RecordBatch>> {
        if candidates.rows.is_empty() {
            return Ok(None);
        }
        if let Some((predicate, programs)) = &self.predicate {
            let mut scratch = admit.split(0);
            let batch = programs.decode(
                &scan.input.reader.client,
                &self.outer,
                &predicate.schema,
                &candidates.rows,
                &mut self.errors,
                &mut scratch,
            )?;
            predicate.retain(&batch, &mut candidates.rows, &mut scratch)?;
            if candidates.rows.is_empty() {
                return Ok(None);
            }
        }
        let mut window = admit.split(0);
        if let Some(limit) = scan.limit {
            candidates.rows.truncate(limit);
        }
        let batch = self.output.decode(
            &scan.input.reader.client,
            &self.outer,
            &scan.output.schema,
            &candidates.rows,
            &mut self.errors,
            &mut window,
        )?;
        schema::output::owned(batch, window).map_err(error::external("events")).map(Some)
    }
}

impl Programs {
    fn decode_side(
        program: Option<&Program>,
        rows: &[(u32, Record<'_>)],
        side: Side,
        errors: &mut crate::errors::Errors,
        window: &mut Charge,
    ) -> Result<Option<ArrayRef>> {
        let Some(program) = program else { return Ok(None) };
        let mut decoder = program.decoder(rows.len(), window).map_err(error::external("events"))?;
        for &(block, row) in rows {
            let resolver = Some((block, errors.as_resolver()));
            let (next, remaining) = decoder
                .append_with(row.side(side), resolver, window)
                .map_err(error::external("events"))?;
            if !remaining.is_empty() {
                return Err(error::defect("validated event record left input"));
            }
            decoder = next;
        }
        let column = decoder.finish(window).map_err(error::external("events"))?;
        Ok(Some(Arc::clone(column.value())))
    }

    fn decode(
        &self,
        client: &Client,
        outer: &Stored,
        schema: &SchemaRef,
        rows: &[(u32, Record<'_>)],
        errors: &mut crate::errors::Errors,
        window: &mut Charge,
    ) -> Result<RecordBatch> {
        let [before, after] = &self.sides;
        let before = Self::decode_side(before.as_ref(), rows, Side::Before, errors, window)?;
        let after = Self::decode_side(after.as_ref(), rows, Side::After, errors, window)?;
        let before = before.as_ref().map(arrow::array::AsArray::as_struct);
        let after = after.as_ref().map(arrow::array::AsArray::as_struct);
        let mut columns = Vec::with_capacity(self.sources.len());
        for source in &self.sources {
            let column: ArrayRef = match *source {
                Source::Block => {
                    window.grow(rows.len() * size_of::<u32>()).map_err(memory)?;
                    Arc::new(UInt32Array::from_iter_values(rows.iter().map(|row| row.0)))
                }
                Source::Timestamp => {
                    timestamps(client, rows.iter().map(|row| Some(row.0)), window)?
                }
                Source::Index => {
                    window.grow(rows.len() * size_of::<u32>()).map_err(memory)?;
                    Arc::new(UInt32Array::from_iter_values(rows.iter().map(|row| row.1.index)))
                }
                Source::Value => {
                    self.value.as_ref().expect("a typed event selects its payload").values(
                        rows.iter().map(|(block, row)| (*block, row.event())),
                        None,
                        errors,
                        window,
                    )?
                }
                Source::Encoded => {
                    bytes::binary(rows.iter().map(|(_, row)| Some(row.event())), window)
                        .map_err(error::external("events"))?
                }
                Source::Pallet => {
                    bytes::outer(outer, rows.iter().map(|(_, row)| row.pallet), window)
                        .map_err(error::external("events"))?
                }
                Source::Name => bytes::outer(outer, rows.iter().map(|(_, row)| row.name), window)
                    .map_err(error::external("events"))?,
                Source::Record { side, slot } => {
                    let record = match side {
                        Side::Before => before,
                        Side::After => after,
                    };
                    Arc::clone(record.expect("the scan selected record fields").column(slot))
                }
            };
            columns.push(column);
        }
        Ok(RecordBatch::try_new_with_options(
            Arc::clone(schema),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(rows.len())),
        )?)
    }
}

struct IndexedCursor {
    prepared: lookup::Prepared,
    cursor: Option<lookup::GroupedCursor>,
    batch_rows: usize,
    reply: ReplyBuffer,
    admit: Charge,
    active: Run,
    compiled: Option<Compiled>,
}

impl Compiled {
    fn single(
        &mut self,
        scan: &EventsScan,
        block: u32,
        bytes: &[u8],
        admit: &mut Charge,
    ) -> Result<Option<RecordBatch>> {
        open_records(&self.records, block, Some(bytes), None, admit, |records, window| {
            self.decoding.block(scan, records, window)
        })
    }
}

fn next_indexed_batch(
    state: &mut IndexedCursor,
    scan: &EventsScan,
    control: Option<&Arc<StatementControl>>,
) -> Result<Option<RecordBatch>> {
    let index_only = scan.index_only();
    let (groups, most) = match scan.limit {
        limit if index_only => (usize::MAX, limit.unwrap_or(usize::MAX).min(state.batch_rows)),
        Some(_) => (1, state.batch_rows),
        None => (INDEXED_PAIR_BATCH_LEN, state.batch_rows),
    };
    // Bound: each pass opens the next run or consumes groups of its finite cursor.
    loop {
        let Some(cursor) = &mut state.cursor else {
            let Some(block) = state.prepared.block()? else { return Ok(None) };
            state.active = scan.indexed_run(block, &state.prepared, &mut state.admit)?;
            state.cursor = state.active.cursor(&mut state.prepared, control.cloned())?;
            continue;
        };
        let Some(first) = cursor.next_block()? else {
            state.cursor = None;
            continue;
        };
        if state.compiled.as_ref().is_none_or(|compiled| !compiled.run.blocks.contains(&first)) {
            state.compiled = None;
            let run = scan.input.enter(first, scan.indexed_rule(), &mut state.admit.split(0))?;
            state.compiled = Some(scan.compile(run, &mut state.admit)?);
        }
        let compiled = state.compiled.as_mut().expect("compiled for matched block");
        let mut items: Vec<(u32, Vec<Posting>)> = Vec::new();
        let mut posted: usize = 0;
        // Bound: takes at most `groups` groups or `most` rows of one run from the finite cursor.
        while items.len() < groups
            && posted < most
            && cursor.next_block()?.is_some_and(|block| compiled.run.blocks.contains(&block))
            && let Some(group) = cursor.next_group()?
        {
            posted += group.rows.len();
            items.push((group.block, Vec::from(group.rows)));
        }
        let stored;
        let mut rows = Candidates::new(&mut state.admit);
        if index_only {
            for (block, postings) in &items {
                rows.append_posted(&compiled.records.outer, *block, postings, scan.direction)?;
            }
        } else {
            stored = history::as_of_blocks(
                &scan.input.reader.client,
                &state.active.source(),
                &state.active.name.prefix,
                items.iter().map(|(block, _)| *block),
                Provenance::Reported,
                &mut state.reply,
                control.map(AsRef::as_ref),
            )
            .map_err(|failure| failure.context(format!("events at block {first}")))?;
            // reason: `as_of_blocks` returns one slot per submitted block in order.
            for ((block, postings), row) in items.iter().zip(&stored) {
                records_from_row(
                    &compiled.records,
                    *block,
                    row.map(|found| found.payload),
                    Some(postings),
                    &mut state.admit,
                    |records, _| rows.append(records, scan.direction),
                )?;
            }
        }
        if let Some(batch) = compiled.decoding.batch(scan, rows, &mut state.admit)? {
            return Ok(Some(batch));
        }
    }
}

pub(crate) fn event_bytes(
    outer: &Stored,
    bytes: &[u8],
    found: &[ScannedMember],
) -> Result<(Range<usize>, [u32; 2]), StoreError> {
    let event =
        found.iter().find(|member| member.ty() == 0).ok_or(StoreError::UnsupportedEventShape)?;
    let range = event.range().clone();
    let encoded = bytes.get(range.clone()).ok_or(StoreError::UnsupportedEventShape)?;
    let Ok([Some(pallet), Some(name)]) = outer.header(encoded) else {
        return Err(StoreError::UnsupportedEventShape);
    };
    Ok((range, [pallet, name]))
}

fn alignment_error(error: AlignmentError) -> StoreError {
    match error {
        AlignmentError::Memory(error) => StoreError::from(error),
        AlignmentError::Decode(error) => StoreError::from(error).reservation(),
        AlignmentError::Arrow(error) => StoreError::from(*error),
        AlignmentError::Nesting => StoreError::from(SchemaError::NestingTooDeep { ty: 0 }),
        AlignmentError::Empty
        | AlignmentError::Incompatible
        | AlignmentError::IncompatibleMember(_)
        | AlignmentError::InvalidAccount { text: _, error: _, format: _ }
        | AlignmentError::MissingSs58Format
        | AlignmentError::OutsideDomain
        | AlignmentError::UnexpectedTrailingBytes
        | AlignmentError::UnknownDeclaration => StoreError::UnsupportedEventShape,
    }
}

/// The refusal of an index posting for event `index` of `block` that the block's events do not
/// hold: the index disagrees with the history it derives from.
fn mismatch(block: u32, index: u32) -> DataFusionError {
    at_record(block, index)(StoreError::RecordMismatch)
}

pub(crate) fn at_block(block: u32) -> impl FnOnce(StoreError) -> DataFusionError {
    move |error| error::contextual(error, format!("events at block {block}"))
}

pub(crate) fn at_record(block: u32, index: u32) -> impl FnOnce(StoreError) -> DataFusionError {
    move |error| error::contextual(error, format!("event {index} at block {block}"))
}

fn memory(error: shukuzo_core::memory::MemoryError) -> DataFusionError {
    error::external("event rows")(StoreError::from(error))
}
