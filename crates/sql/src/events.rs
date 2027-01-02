use core::num::NonZeroUsize;
use core::ops::{ControlFlow, Range, RangeInclusive};
use std::collections::{BTreeSet, VecDeque};
use std::fmt;
use std::sync::Arc;

use arrow::array::{ArrayRef, RecordBatch, RecordBatchOptions, UInt32Array};
use arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef};
use datafusion::catalog::view::ViewTable;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result, ScalarValue, Statistics, TableReference};
use datafusion::datasource;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Expr, LogicalPlanBuilder, TableProviderFilterPushDown, TableType};
use datafusion::physical_expr::{PhysicalExpr, PhysicalSortExpr};
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation,
};
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
    SortOrderPushdownResult,
};
use parity_scale_codec::{Compact, Decode as _, Encode as _};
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

use crate::block::set::BlockSet;
use crate::boundary::{Client, EventFilter};
use crate::calls::{self, Selected};
use crate::error::{self, Place as _};
use crate::lookup::{self, Request};
use crate::predicate::{self, Predicate};
use crate::pruning::Pruning;
use crate::session::control::StatementControl;
use crate::tables::Statement;
use crate::{block, history, status, storage, table};

/// Maximum same-run blocks resolved in one batched `AsOf` pair lookup.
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
    topic_tag: Option<[u8; 2]>,
}

pub(crate) struct RecordScan {
    scan: Program,
    outer: Stored,
    selected: Selected,
    storage: Resolved,
}

impl Reader {
    pub(crate) fn open(
        statement: &Statement,
        blocks: RangeInclusive<u32>,
        written: &dyn fmt::Display,
    ) -> Result<Self> {
        let sources = storage::Rows::changes(&statement.client, Kind::Sources, "", "", &blocks)?;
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

pub(crate) fn records_from_row<'input>(
    run: &'input RecordScan,
    block: u32,
    payload: Option<&'input [u8]>,
    witnesses: Option<&'input [Posting]>,
) -> Result<Records<'input>> {
    let stored = match payload {
        Some(payload) => shukuzo_store::file::storage(payload).map_err(at_block(block))?,
        None => None,
    };
    Records::open(run, block, stored.map(|value| value.bytes), witnesses)
}

/// One block's validated event records borrowing the captured storage row.
pub(crate) struct Records<'input> {
    run: &'input RecordScan,
    block: u32,
    count: u32,
    input: &'input [u8],
    witnesses: Option<&'input [Posting]>,
}

impl<'input> Records<'input> {
    pub(crate) fn walk<F: FnMut(Record<'input>) -> Result<()>>(
        mut self,
        mut each: F,
    ) -> Result<()> {
        let mut next: u32 = 0;
        let walked =
            self.run.scan.scan_members(&mut self.input, self.count, |index, bytes, found| {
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
            });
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

    fn open(
        run: &'input RecordScan,
        block: u32,
        bytes: Option<&'input [u8]>,
        witnesses: Option<&'input [Posting]>,
    ) -> Result<Self> {
        let posted = witnesses.and_then(|list| list.first().map(|posting| posting.index));
        let mut input = match (bytes, posted) {
            (Some(value), _) => value,
            (None, Some(index)) => return Err(mismatch(block, index)),
            (None, None) => return Ok(Self { run, block, count: 0, input: &[], witnesses: None }),
        };
        crate::probe::count(crate::probe::Site::EventsPassed { value: &input }, 1);
        let count = event_count(block, &mut input)?;
        Ok(Self { run, block, count, input, witnesses })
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

    pub(crate) fn scan(&self, reader: &Reader) -> Result<RecordScan> {
        let storage = self.storage(reader.client())?;
        RecordScan::try_new(storage, self.selected.clone())
            .map_err(|failure| run_error(*self.blocks.start(), *self.blocks.end(), failure))
    }

    fn cursor(
        &self,
        prepared: &mut lookup::Prepared,
        account: Option<&Arc<Request>>,
        control: Option<Arc<StatementControl>>,
    ) -> Result<Option<lookup::PostingCursor>> {
        let blocks = self.blocks.clone();
        if matches!(&self.selected, Selected::Absent) {
            prepared.skip(blocks, self.source())?;
            return Ok(None);
        }
        if prepared.occurrence() == Occurrence::Events {
            let filter = match &self.selected {
                Selected::All => None,
                Selected::Arms(tags) => {
                    Some(EventFilter::Intersect { event_entry: self.source(), tags: tags.clone() })
                }
                Selected::Broad { pallets, arms } => {
                    Some(EventFilter::Broad { pallets: pallets.clone(), arms: arms.clone() })
                }
                Selected::Absent => unreachable!("absent run returned above"),
            };
            return prepared
                .enter_events(blocks, self.source(), filter, self.topic_tag, control)
                .map(Some);
        }
        let Selected::Arms(tags) = &self.selected else {
            unreachable!("EventNames lookup always selects concrete arms");
        };
        if let Some(member) = account {
            return prepared
                .enter_intersected(blocks, self.source(), tags, member, control)
                .map(Some);
        }
        let members: Vec<Vec<u8>> = tags.iter().map(|tag| tag.as_slice().encode()).collect();
        prepared.enter(blocks, Some(self.source()), &members, control).map(Some)
    }

    fn new(blocks: RangeInclusive<u32>, outcomes: Outcomes) -> Self {
        let name = outcomes
            .events
            .expect("the event source is declared")
            .pop()
            .expect("the read requires one event entry");
        Self { blocks, name, selected: Selected::All, topic_tag: None }
    }

    fn storage(&self, client: &Client) -> Result<Resolved> {
        let first = *self.blocks.start();
        client
            .storage_at(self.name.clone(), first)
            .map_err(|failure| error::at(failure, &format!("events at block {first}")))
    }
}

impl RecordScan {
    fn try_new(storage: Resolved, selected: Selected) -> Result<Self, StoreError> {
        let EventRecord { record, event, position: _ } = storage.event_record()?;
        let outer = storage.outer(OuterEnum::Event)?.clone();
        if !outer.has_pallets() {
            return Err(StoreError::UnsupportedMetadata);
        }
        let field = Arc::new(Field::new("record", DataType::Null, true));
        let scan = Program::reporting(&record, &Selection::new(field), Report::Event(event))
            .map_err(alignment_error)?;
        Ok(Self { scan, outer, selected, storage })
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

pub(crate) fn fields(client: &Client, head: u32, arm: Option<&calls::Arm>) -> Result<SchemaRef> {
    let blocks = head..=head;
    let sources = client
        .timeline(Kind::Sources, String::new(), String::new(), blocks.clone())
        .map_err(|failure| failure.into_error().at("events"))?;
    let Some(source) = sources.last().and_then(|row| row.sources().0) else {
        return Ok(base_schema());
    };
    let rows = client
        .timeline(Kind::Storage, source.pallet.clone(), source.name.clone(), blocks)
        .map_err(|failure| failure.into_error().at("events"))?;
    let Some(Ok(Some(definition))) =
        rows.last().map(shukuzo_store::code::declared::Row::definition)
    else {
        return Ok(base_schema());
    };
    let Ok(EventRecord { record, event: _, position: direct }) = EventRecord::of(definition) else {
        return Ok(base_schema());
    };
    let selection = Shape::bound("record", record.tree, &mut Charge::default())
        .and_then(|shape| shape.finish(FieldMode::Public))
        .map_err(error::external("events"))?;
    let payload = arm.map(|arm| arm.payload_field(client, Kind::Event)).transpose()?;
    schema_of(&selection, direct, payload)
}

fn view(statement: &Statement, table: EventsTable, entries: BTreeSet<Entry>) -> Result<ViewTable> {
    let blocks = table.blocks.hull();
    let plan =
        LogicalPlanBuilder::scan("events", datasource::provider_as_source(Arc::new(table)), None)?;
    status::table(statement, plan.build()?, entries, blocks)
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
        Some(arm) => Some(calls::Runs::open(&statement.client, Kind::Event, arm, &blocks)?),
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
        blocks: BlockSet::from(blocks),
    };
    view(statement, table, entries)
}

pub(crate) fn indexed(
    statement: &Statement,
    entry: Entry,
    value: &ScalarValue,
    blocks: BlockSet,
    written: &str,
) -> Result<ViewTable> {
    if blocks.is_empty() {
        let fields = fields(&statement.client, statement.client.open().head.number, None)?;
        return Ok(ViewTable::new(table::empty(block::time::fields(&fields))?, None));
    }
    let reader = Reader::open(statement, blocks.hull(), &written)?;
    let request = Request::new(statement, &entry, Occurrence::Events, value);
    let input = Input::try_new(statement, reader, None, RecordFields::Aligned)?;
    let schema = match &input.record {
        Some((selection, direct)) => schema_of(selection, *direct, None)?,
        None => base_schema(),
    };
    let schema = block::time::fields(&schema);
    let mut entries = input.reader.entries();
    let _ = entries.insert(entry);
    let table = EventsTable {
        input: Arc::new(input),
        output: None,
        mode: ScanMode::Indexed(Arc::new(request)),
        schema,
        blocks,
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
    posted: Option<(Arc<Predicate>, Programs)>,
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
        let mut records = Vec::new();
        for (blocks, name) in input.reader.sources() {
            let rows = storage::Rows::changes(
                &input.reader.client,
                Kind::Storage,
                &name.pallet,
                &name.name,
                &blocks,
            )?;
            for (_, span, row) in rows.typed(&blocks) {
                if let Ok(Some(definition)) = row.definition() {
                    records.push((*span.start(), Arc::clone(definition)));
                }
            }
        }
        let mut fold = storage::Fold::new(String::from("record"), Vec::new());
        let mut direct = None;
        let mut start = 0;
        for (index, (_, definition)) in records.iter().enumerate().rev() {
            let Ok(record) = EventRecord::of(definition) else { continue };
            let _ = direct.get_or_insert(record.position);
            if fold.push(index, record.record.tree).map_err(error::external("events"))?.is_some() {
                start = index + 1;
                input.first = Some(records.get(start).expect("the newest record aligns").0);
                break;
            }
        }
        if let Some(direct) = direct {
            let shape = fold.finish(start).map_err(error::external("events"))?;
            let ss58 = statement.client.format();
            let selection = shape.finish(FieldMode::Public).map_err(error::external("events"))?;
            input.record = Some((selection.with_ss58(ss58), direct));
        }
        Ok(input)
    }

    fn enter(&self, block: u32, first: error::declared::Rule) -> Result<Run> {
        let mut run = self.reader.enter(block, first)?;
        if self.first.is_some_and(|boundary| block < boundary) {
            return Err(error::external("events")(AlignmentError::Incompatible));
        }
        if let Some(typed) = &self.typed {
            typed.check(block)?;
            run.selected = match typed.indices(block) {
                Some(tags) => Selected::Arms(vec![tags]),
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

    fn compile(&self, input: &Input, run: &Run, records: &RecordScan) -> Result<Programs> {
        let (sources, [before_sel, after_sel]) = self.layout(input)?;
        let sides = match (before_sel, after_sel) {
            (None, None) => [None, None],
            (before, after) => {
                let EventRecord { record, event: _, position } =
                    records.storage.event_record().map_err(error::external("events"))?;
                let Tree::Record(fields) = record.tree.body() else {
                    return Err(error::external("events")(StoreError::UnsupportedEventShape));
                };
                [
                    compile_side(fields, 0..position, before.as_ref(), &record)?,
                    compile_side(fields, position + 1..fields.len(), after.as_ref(), &record)?,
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
            runs.payload(*run.blocks.start(), selection)?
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
    Ok(Some(
        Program::declared(&binding, selection, &mut Charge::default())
            .map_err(error::external("events"))?,
    ))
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
    blocks: BlockSet,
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
        let properties =
            Arc::new(block::time::order(order, &self.input.reader.client, &selected.hull())?);
        let name =
            if self.input.typed.is_none() { calls::Names::parse(filters.iter()) } else { None };
        let residual = filters
            .iter()
            .flat_map(|filter| datafusion::logical_expr::utils::split_conjunction(filter))
            .filter(|filter| {
                !predicate::ranged(filter) && !name.as_ref().is_some_and(|arm| arm.answers(filter))
            });
        let mode = match &self.mode {
            ScanMode::Indexed(request) => ScanMode::Indexed(Arc::clone(request)),
            ScanMode::Ordinary
                if self.input.typed.is_some()
                    || name.as_ref().is_some_and(calls::Names::all_arms) =>
            {
                let reader = &self.input.reader;
                ScanMode::Indexed(Request::member(&reader.client, Occurrence::EventNames))
            }
            ScanMode::Ordinary => ScanMode::Ordinary,
        };
        let (mut of_postings, mut of_events) = (Vec::new(), Vec::new());
        for filter in residual {
            let answered = matches!(mode, ScanMode::Indexed(_))
                && filter.column_refs().iter().all(|column| posted(&column.name));
            if answered { of_postings.push(filter) } else { of_events.push(filter) }
        }
        let account = self.input.typed.as_ref().and_then(|runs| runs.indexed(filters));
        let client = &self.input.reader.client;
        let account = account.map(|(entry, value)| {
            Arc::new(Request::typed(client, entry, Occurrence::Events, value))
        });
        Ok(Arc::new(EventsScan {
            input: Arc::clone(&self.input),
            mode,
            account,
            output: Arc::new(Projection { schema: projected_schema, value: self.output.clone() }),
            posted: Predicate::compile(state, &self.schema, of_postings.into_iter())?,
            predicate: Predicate::compile(state, &self.schema, of_events.into_iter())?,
            name,
            blocks: selected,
            pruning: Pruning::default(),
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
    /// The account that every row passing the filters names, in a scan of one arm.
    account: Option<Arc<Request>>,
    output: Arc<Projection>,
    /// The filters that an event's posting answers, for a scan that reads postings.
    posted: Option<Arc<Predicate>>,
    predicate: Option<Arc<Predicate>>,
    name: Option<calls::Names>,
    blocks: BlockSet,
    pruning: Pruning,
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
        let blocks = self.blocks.hull();
        write!(f, "{kind}: blocks={}..={}", blocks.start(), blocks.end())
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
        self.pruning.visit(self.filters(), f)
    }

    fn handle_child_pushdown_result(
        &self,
        _phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        _config: &ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        Ok(Pruning::pushdown(
            self.clone(),
            &child_pushdown_result,
            |name| matches!(name, "block" | "timestamp"),
            |scan| &mut scan.pruning,
        ))
    }

    // plainstyle-allow(receiver-type): DataFusion's `ExecutionPlan` declares this method with an `Arc<Self>` receiver.
    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        let mut scan = self.as_ref().clone();
        scan.pruning = Pruning::default();
        Ok(Arc::new(scan))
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
        if limit.is_some() {
            scan.pruning = Pruning::default();
        }
        Some(Arc::new(scan))
    }

    fn statistics_from_inputs(
        &self,
        _inputs: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        let mut statistics = Statistics::new_unknown(&self.output.schema);
        statistics.num_rows =
            crate::relation::expected(&self.blocks, self.unfiltered_blocks(), self.limit);
        Ok(Arc::new(statistics))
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

/// Whether an event's posting holds the column `name`.
fn posted(name: &str) -> bool {
    matches!(name, "block" | "timestamp" | "event" | "pallet" | "name")
}

impl EventsScan {
    pub(crate) fn unfiltered_blocks(&self) -> Option<&BlockSet> {
        let filtered = self.predicate.is_some() || self.name.is_some();
        if filtered || !self.pruning.is_empty() || matches!(self.mode, ScanMode::Indexed(_)) {
            return None;
        }
        Some(&self.blocks)
    }

    pub(crate) fn describe(&self) -> Result<Option<String>> {
        let client = &self.input.reader.client;
        let Some(blocks) =
            self.pruning.describe(client, self.blocks.clone(), &self.output.schema)?
        else {
            return Ok(None);
        };
        let mut detail = format!("events {blocks}");
        if matches!(self.mode, ScanMode::Indexed(_)) {
            detail.push_str(", index key given");
        }
        let written = self
            .filters()
            .map(|predicate| predicate.written.clone())
            .chain(self.name.as_ref().map(calls::Names::written));
        predicate::describe_exprs(&mut detail, self.direction, self.limit, written)?;
        if self.index_only() {
            detail.push_str(", index only");
        } else if self.name.is_none()
            && self.filters().next().is_none()
            && self.output.schema.fields().is_empty()
        {
            detail.push_str(", no column decoded");
        }
        Ok(Some(detail))
    }

    fn filters(&self) -> impl Iterator<Item = &Predicate> {
        self.posted.iter().chain(&self.predicate).map(Arc::as_ref)
    }

    /// The scan of the blocks that the filters of its parents leave.
    fn pruned(mut self) -> Result<Self> {
        self.blocks =
            self.pruning.blocks(&self.input.reader.client, self.blocks, &self.output.schema)?;
        Ok(self)
    }

    /// Whether every column read is one the index postings hold.
    fn index_only(&self) -> bool {
        matches!(self.mode, ScanMode::Indexed(_))
            && self.output.schema.fields().iter().all(|field| posted(field.name()))
            && self.predicate.is_none()
    }

    /// Whether the scan answers the number of its postings and nothing else.
    fn counts(&self) -> bool {
        let every_posting = self.posted.is_none() && self.limit.is_none();
        self.index_only() && every_posting && self.output.schema.fields().is_empty()
    }

    fn execute_ordinary(
        &self,
        context: Arc<TaskContext>,
        control: Option<Arc<StatementControl>>,
    ) -> SendableRecordBatchStream {
        let scan = self.clone();
        let batch_size = table::batch_size(&context);
        table::stream(Arc::clone(&self.output.schema), context, move || {
            let mut stream = EventsStream::open(scan.pruned()?, control, batch_size);
            Ok(core::iter::from_fn(move || stream.next_result()))
        })
    }

    fn execute_indexed(
        &self,
        indexed: Arc<Request>,
        context: Arc<TaskContext>,
        control: Option<Arc<StatementControl>>,
    ) -> SendableRecordBatchStream {
        let scan = self.clone();
        let batch_rows =
            schema::batch_rows(&self.output.schema).min(table::batch_size(&context).get());
        let batch_rows = NonZeroUsize::new(batch_rows).unwrap_or(NonZeroUsize::MIN);
        table::stream(Arc::clone(&self.output.schema), context, move || {
            let mut scan = scan.pruned()?;
            let mut state = IndexedCursor {
                prepared: indexed.prepare(scan.blocks.clone(), scan.direction),
                cursor: None,
                postings: Vec::new().into_iter(),
                batch_rows,
                reply: Vec::new(),
                compiled: None,
            };
            Ok(core::iter::from_fn(move || {
                poll_indexed_batch(&mut state, &mut scan, control.as_ref())
            }))
        })
    }

    fn indexed_rule(&self) -> error::declared::Rule {
        if matches!(&self.mode, ScanMode::Indexed(request) if request.is_account()) {
            error::declared::Rule::Account
        } else {
            error::declared::Rule::Events
        }
    }

    fn tracks_topics(&self) -> bool {
        matches!(&self.mode, ScanMode::Indexed(request) if request.h160_bytes().is_some())
    }

    fn indexed_run(&self, block: u32, prepared: &lookup::Prepared) -> Result<Run> {
        let mut run = self.input.enter(block, self.indexed_rule())?;
        if self.name.is_some() || self.tracks_topics() {
            let (selected, topic_tag) = self.run_selection(&run, block)?;
            run.selected = selected;
            run.topic_tag = topic_tag;
        }
        if let Some(limit) = self.coalesce_limit(block, run.source(), prepared)? {
            run.blocks = self.extend_run(run.blocks, &limit, &run.selected, run.topic_tag);
        }
        Ok(run)
    }

    fn run_selection(&self, run: &Run, block: u32) -> Result<(Selected, Option<[u8; 2]>)> {
        let storage = run.storage(&self.input.reader.client)?;
        let outer = storage.outer(OuterEnum::Event).map_err(at_block(block))?;
        if !outer.has_pallets() {
            return Err(run_error(
                *run.blocks.start(),
                *run.blocks.end(),
                StoreError::UnsupportedMetadata,
            ));
        }
        let selected = match &self.name {
            Some(name) => name.select(outer),
            None => run.selected.clone(),
        };
        let topic_tag = if self.tracks_topics() {
            outer.indices("EVM", "Log").filter(|tag| selected.matches(tag))
        } else {
            None
        };
        Ok((selected, topic_tag))
    }

    fn coalesce_limit(
        &self,
        block: u32,
        source: Entry,
        prepared: &lookup::Prepared,
    ) -> Result<Option<RangeInclusive<u32>>> {
        let Some((span, _)) = self.input.reader.sources().find(|(range, _)| range.contains(&block))
        else {
            return Ok(None);
        };
        let start = match self.input.first {
            Some(boundary) => (*span.start()).max(boundary),
            None => *span.start(),
        };
        let step = prepared.step_span(block, source)?;
        let Some(mut limit) = crate::preparation::overlap(start..=*span.end(), &step) else {
            return Ok(None);
        };
        if let Some(account) = &self.account {
            let Some(account_span) = account.index_span(block)? else { return Ok(None) };
            let Some(bounded) = crate::preparation::overlap(limit, &account_span) else {
                return Ok(None);
            };
            limit = bounded;
        }
        Ok(Some(limit))
    }

    fn extend_run(
        &self,
        mut blocks: RangeInclusive<u32>,
        limit: &RangeInclusive<u32>,
        selected: &Selected,
        topic_tag: Option<[u8; 2]>,
    ) -> RangeInclusive<u32> {
        let mut cursor = match self.direction {
            Direction::Forward => blocks.end().checked_add(1),
            Direction::Reverse => blocks.start().checked_sub(1),
        };
        // Bound: each step advances by at least one block toward the end of `limit`.
        while let Some(next) = cursor.filter(|next| limit.contains(next)) {
            let Ok(mut more) = self.input.enter(next, self.indexed_rule()) else { break };
            if self.name.is_some() || self.tracks_topics() {
                let Ok((more_selected, more_topic_tag)) = self.run_selection(&more, next) else {
                    break;
                };
                more.selected = more_selected;
                more.topic_tag = more_topic_tag;
            }
            if more.selected != *selected || more.topic_tag != topic_tag {
                break;
            }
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

    fn repeat(&self, block: u32, batch: &RecordBatch) -> Result<RecordBatch> {
        let rows = batch.num_rows();
        let mut columns = Vec::from(batch.columns());
        // reason: the batch holds one column per output field.
        for (column, field) in columns.iter_mut().zip(self.output.schema.fields()) {
            *column = match field.name().as_str() {
                "block" => Arc::new(UInt32Array::from_value(block, rows)),
                "timestamp" => block::time::gather(
                    &self.input.reader.client,
                    rows,
                    core::iter::repeat_n(Some(block), rows),
                )?,
                _ => continue,
            };
        }
        Ok(RecordBatch::try_new_with_options(
            batch.schema(),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )?)
    }

    fn compile(&self, run: Run) -> Result<Compiled> {
        let mut records = run.scan(&self.input.reader)?;
        if let Some(name) = &self.name {
            records.selected = name.select(&records.outer);
        }
        let output = self.output.compile(&self.input, &run, &records)?;
        let posted = self.filter(self.posted.as_ref(), &run, &records)?;
        let predicate = self.filter(self.predicate.as_ref(), &run, &records)?;
        let reader = &self.input.reader;
        let errors =
            crate::errors::Errors::new(&reader.client, crate::errors::ResolutionPoint::Execution);
        let decoding = Decoding { outer: records.outer.clone(), output, posted, predicate, errors };
        Ok(Compiled { run, records, decoding })
    }

    /// The events that `postings` name in the values of `entry`.
    fn stored<'input>(
        &self,
        entry: &Entry,
        postings: &'input [Posting],
        records: &'input RecordScan,
        reply: &'input mut Vec<u8>,
        control: Option<&StatementControl>,
    ) -> Result<Candidates<'input>> {
        let first = postings.first().expect("a posting is left").block;
        let stored = history::as_of_blocks(
            &self.input.reader.client,
            entry,
            lookup::groups(postings).map(|group| group.block),
            Provenance::Reported,
            reply,
            control,
        )
        .map_err(|failure| failure.at(format!("events at block {first}")))?;
        let mut rows = Candidates::default();
        // reason: `as_of_blocks` returns one slot per submitted block in order.
        for (group, row) in lookup::groups(postings).zip(&stored) {
            let payload = row.map(|found| found.payload);
            let events = records_from_row(records, group.block, payload, Some(group.rows))?;
            rows.append(events, self.direction)?;
        }
        Ok(rows)
    }

    fn filter(
        &self,
        predicate: Option<&Arc<Predicate>>,
        run: &Run,
        records: &RecordScan,
    ) -> Result<Option<(Arc<Predicate>, Programs)>> {
        let Some(predicate) = predicate else { return Ok(None) };
        let value = if let (Some(paths), Some(runs)) = (&predicate.paths, &self.input.typed) {
            let borrowed: Vec<_> = paths.iter().map(Vec::as_slice).collect();
            Some(Arc::new(runs.aligned().project(&borrowed).map_err(error::external("events"))?))
        } else {
            None
        };
        let columns = Projection { schema: Arc::clone(&predicate.schema), value };
        Ok(Some((Arc::clone(predicate), columns.compile(&self.input, run, records)?)))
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
}

const _: () = assert!(size_of::<ValueSpan>() <= 64, "a value read ahead fits a cache line");

/// One stored value covers the remaining blocks of the span.
struct PendingRepeat {
    bytes: Vec<u8>,
    decoded: Option<RecordBatch>,
    blocks: RangeInclusive<u32>,
}

/// Active state for walking one runtime identity `Run` over `span`.
struct ActiveRun {
    /// Values read ahead for single blocks, in reading order.
    values: VecDeque<ValueSpan>,
    span: RangeInclusive<u32>,
    writes: history::KeyWrites,
    write_buffer: VecDeque<history::KeyWrite>,
    /// For `Forward`: `(start_block, stored_bytes)` currently in force.
    forward_active: Option<(u32, Option<Vec<u8>>)>,
    /// For `Reverse`: last block not yet covered by a write.
    reverse_end: Option<u32>,
    finished: bool,
}

struct EventsStream {
    scan: EventsScan,
    control: Option<Arc<StatementControl>>,
    batch_rows: NonZeroUsize,
    remaining: BlockSet,
    compiled: Option<Compiled>,
    active_run: Option<ActiveRun>,
    singles: Vec<(u32, Vec<u8>)>,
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
        let remaining = scan.blocks.clone();
        let row_limit = schema::batch_rows(&scan.output.schema).min(batch_size.get());
        let rows = row_limit.min(scan.limit.unwrap_or(row_limit));
        let batch_rows = NonZeroUsize::new(rows).unwrap_or(NonZeroUsize::MIN);
        Self {
            scan,
            control,
            batch_rows,
            remaining,
            compiled: None,
            active_run: None,
            singles: Vec::new(),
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
                self.active_run = self.open_run()?;
                if self.active_run.is_none() {
                    return Ok(None);
                }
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
        let next = self.remaining.first(self.scan.direction);
        next.is_some_and(|block| current.run.blocks.contains(&block))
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
            return self.scan.repeat(block, batch).map(Some);
        }
        let compiled = self.compiled.as_mut().expect("the pending span has an active run");
        let mut rows = Candidates::default();
        let records = Records::open(&compiled.records, block, Some(&repeat.bytes), None)?;
        rows.append(records, self.scan.direction)?;
        let batch = compiled.decoding.batch(&self.scan, rows)?;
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
        let ValueSpan { span, value } = value_span;
        let previous = self.repeat.take();
        let Some(bytes) = value else { return Ok(None) };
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
            let count = event_count(first, &mut bytes.as_slice())?;
            self.singles_bytes = self.singles_bytes.saturating_add(bytes.len());
            self.singles_events = self.singles_events.saturating_add(
                usize::try_from(count).expect("a u32 event count fits the address space"),
            );
            self.singles.push((first, bytes));
            return Ok(None);
        }
        let flushed = self.flush_singles()?;
        self.repeat = Some(PendingRepeat { bytes, decoded: None, blocks: span });
        Ok(flushed)
    }

    fn flush_singles(&mut self) -> Result<Option<RecordBatch>> {
        if self.singles.is_empty() {
            return Ok(None);
        }
        let compiled = self.compiled.as_mut().expect("pending singles belong to the active run");
        let items = core::mem::take(&mut self.singles);
        self.singles_bytes = 0;
        self.singles_events = 0;
        let mut rows = Candidates::default();
        for (block, bytes) in &items {
            let records = Records::open(&compiled.records, *block, Some(bytes), None)?;
            rows.append(records, self.scan.direction)?;
        }
        compiled.decoding.batch(&self.scan, rows)
    }

    fn next_value_span(&mut self) -> Result<Option<ValueSpan>> {
        let writes = if self.scan.limit.is_some() { 1 } else { KEY_WRITE_BATCH_LEN };
        let write_bound = NonZeroUsize::new(writes).expect("the scan still needs rows");
        // Bound: each pass consumes one write or reaches the end of this run.
        loop {
            let active = self.active_run.as_mut().expect("the next run is open");
            if let Some(value) = active.values.pop_front() {
                return Ok(Some(value));
            }
            if active.finished {
                return Ok(None);
            }
            let next_write = pop_next_write(active, write_bound)?;
            let finished = active.finished;
            let first = *active.span.start();
            let last = *active.span.end();
            let emitted = match self.scan.direction {
                Direction::Forward => self.step_forward_span(last, next_write),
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
    ) -> Option<ValueSpan> {
        let active = self.active_run.as_mut().expect("the next run is open");
        let (start, value) = active.forward_active.take()?;
        let Some(history::KeyWrite { block, bytes }) = next_write else {
            return Some(ValueSpan { span: start..=last, value });
        };
        if value == bytes {
            active.forward_active = Some((start, value));
            return None;
        }
        active.forward_active = Some((block, bytes));
        Some(ValueSpan { span: start..=(block - 1), value })
    }

    fn step_reverse_span(
        &mut self,
        first: u32,
        next_write: Option<history::KeyWrite>,
    ) -> Result<Option<ValueSpan>> {
        let active = self.active_run.as_mut().expect("the next run is open");
        let Some(end) = active.reverse_end.take() else { return Ok(None) };
        let Some(history::KeyWrite { block, bytes }) = next_write else {
            return Ok(Some(ValueSpan { span: first..=end, value: self.value_at(first)? }));
        };
        active.reverse_end = Some(block - 1);
        Ok(Some(ValueSpan { span: block..=end, value: bytes }))
    }

    /// Opens the next range of the remaining blocks, or the next single blocks together.
    fn open_run(&mut self) -> Result<Option<ActiveRun>> {
        let direction = self.scan.direction;
        let ahead = if self.scan.limit.is_some() { 1 } else { INDEXED_PAIR_BATCH_LEN };
        let Some(range) = self.remaining.first_range(direction) else { return Ok(None) };
        let singles = single(&range);
        let block = history::first(&range, direction);
        if self.compiled.is_none() {
            let run = self.scan.input.enter(block, error::declared::Rule::Events)?;
            self.compiled = Some(self.scan.compile(run)?);
        }
        let reader = &self.scan.input.reader;
        let current = self.compiled.as_ref().expect("the run is bound");
        let entry = current.run.source();
        let blocks = if singles {
            self.remaining.read(direction).take(ahead).take_while(single).collect()
        } else {
            BlockSet::from(range)
        };
        let blocks = blocks.within(&current.run.blocks);
        // reason: the read of the next extent meets the refusal.
        let (covered, _) = reader
            .client
            .kept_extent(entry.clone(), blocks.hull(), direction)
            .map_err(error::remote("events"))?;
        let blocks = blocks.within(&covered);
        let span = blocks.hull();
        let _ = self.remaining.take(usize::MAX, &span, direction);
        let (first, last) = (*span.start(), *span.end());
        let mut values = VecDeque::new();
        let mut written = RangeInclusive::new(1, 0);
        let mut forward_active = None;
        let mut reverse_end = None;
        if singles {
            values = self.values(&blocks)?;
        } else {
            if first < last {
                written = first + 1..=last;
            }
            match direction {
                Direction::Forward => forward_active = Some((first, self.value_at(first)?)),
                Direction::Reverse => reverse_end = Some(last),
            }
        }
        let client = Arc::clone(&reader.client);
        let writes =
            history::KeyWrites::new(client, entry, written, direction, self.control.clone());
        Ok(Some(ActiveRun {
            values,
            span,
            writes,
            write_buffer: VecDeque::new(),
            forward_active,
            reverse_end,
            finished: false,
        }))
    }

    fn value_at(&self, block: u32) -> Result<Option<Vec<u8>>> {
        let value = self.values(&BlockSet::from(block..=block))?.pop_front();
        Ok(value.and_then(|value| value.value))
    }

    /// The value in force at each of `blocks`, in reading order.
    fn values(&self, blocks: &BlockSet) -> Result<VecDeque<ValueSpan>> {
        let current = self.compiled.as_ref().expect("a value belongs to the current run");
        let blocks = blocks.numbers(self.scan.direction);
        let mut reply = Vec::new();
        let rows = history::as_of_blocks(
            &self.scan.input.reader.client,
            &current.run.source(),
            blocks.clone(),
            Provenance::Applied,
            &mut reply,
            self.control.as_deref(),
        )
        .map_err(|failure| match blocks.clone().next() {
            Some(first) => failure.at(format!("events at block {first}")),
            None => failure,
        })?;
        let mut values = VecDeque::with_capacity(rows.len());
        // reason: `as_of_blocks` returns one slot per submitted block in order.
        for (block, row) in blocks.zip(rows) {
            let value = match row {
                Some(row) => shukuzo_store::file::storage(row.payload).map_err(at_block(block))?,
                None => None,
            };
            let value = value.map(|value| Vec::from(value.bytes));
            values.push_back(ValueSpan { span: block..=block, value });
        }
        Ok(values)
    }
}

fn single(range: &RangeInclusive<u32>) -> bool {
    range.start() == range.end()
}

fn pop_next_write(
    active: &mut ActiveRun,
    bound: NonZeroUsize,
) -> Result<Option<history::KeyWrite>> {
    if let Some(next) = active.write_buffer.pop_front() {
        return Ok(Some(next));
    }
    match active.writes.next_batch(bound)? {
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

/// Reads the event count at the head of a stored value.
fn event_count(block: u32, bytes: &mut &[u8]) -> Result<u32> {
    Ok(Compact::<u32>::decode(bytes).map_err(StoreError::from).map_err(at_block(block))?.0)
}

#[derive(Default)]
struct Candidates<'input> {
    rows: Vec<(u32, Record<'input>)>,
}

const _: () = assert!(
    size_of::<(u32, Record<'_>)>() <= 48,
    "a candidate borrows its record and event from the stored bytes",
);

impl<'input> Candidates<'input> {
    fn append(&mut self, records: Records<'input>, direction: Direction) -> Result<()> {
        let start = self.rows.len();
        let block = records.block;
        records.walk(|record| {
            self.rows.push((block, record));
            Ok(())
        })?;
        if direction == Direction::Reverse {
            self.rows.get_mut(start..).expect("the appended block is the suffix").reverse();
        }
        Ok(())
    }

    /// Appends the events that `postings` alone name.
    fn append_posted<I: Iterator<Item = &'input Posting>>(
        &mut self,
        outer: &Stored,
        postings: I,
    ) -> Result<()> {
        for posting in postings {
            let block = posting.block;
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
            self.rows.push((block, record));
        }
        Ok(())
    }
}

impl Decoding {
    /// Keeps the postings that the filter over their own columns holds on.
    fn retain(&mut self, client: &Client, postings: &mut Vec<Posting>) -> Result<()> {
        let Some((predicate, programs)) = &self.posted else { return Ok(()) };
        let mut events = Candidates::default();
        events.append_posted(&self.outer, postings.iter())?;
        let batch = programs.decode(
            client,
            &self.outer,
            &predicate.schema,
            &events.rows,
            &mut self.errors,
        )?;
        predicate::retain(&predicate.expression, &batch, postings)
    }

    fn batch(
        &mut self,
        scan: &EventsScan,
        mut candidates: Candidates<'_>,
    ) -> Result<Option<RecordBatch>> {
        if candidates.rows.is_empty() {
            return Ok(None);
        }
        if let Some((predicate, programs)) = &self.predicate {
            let batch = programs.decode(
                &scan.input.reader.client,
                &self.outer,
                &predicate.schema,
                &candidates.rows,
                &mut self.errors,
            )?;
            predicate::retain(&predicate.expression, &batch, &mut candidates.rows)?;
            if candidates.rows.is_empty() {
                return Ok(None);
            }
        }
        if let Some(limit) = scan.limit {
            candidates.rows.truncate(limit);
        }
        let batch = self.output.decode(
            &scan.input.reader.client,
            &self.outer,
            &scan.output.schema,
            &candidates.rows,
            &mut self.errors,
        )?;
        Ok(Some(batch))
    }
}

impl Programs {
    fn decode_side(
        program: Option<&Program>,
        rows: &[(u32, Record<'_>)],
        side: Side,
        errors: &mut crate::errors::Errors,
    ) -> Result<Option<ArrayRef>> {
        let Some(program) = program else { return Ok(None) };
        let mut decoder = program.decoder(rows.len());
        for &(block, row) in rows {
            let resolver = Some((block, errors.as_resolver()));
            let (next, remaining) =
                decoder.append_with(row.side(side), resolver).map_err(error::external("events"))?;
            if !remaining.is_empty() {
                return Err(error::defect("validated event record left input"));
            }
            decoder = next;
        }
        decoder.finish().map(Some).map_err(error::external("events"))
    }

    fn decode(
        &self,
        client: &Client,
        outer: &Stored,
        schema: &SchemaRef,
        rows: &[(u32, Record<'_>)],
        errors: &mut crate::errors::Errors,
    ) -> Result<RecordBatch> {
        let [before, after] = &self.sides;
        let before = Self::decode_side(before.as_ref(), rows, Side::Before, errors)?;
        let after = Self::decode_side(after.as_ref(), rows, Side::After, errors)?;
        let before = before.as_ref().map(arrow::array::AsArray::as_struct);
        let after = after.as_ref().map(arrow::array::AsArray::as_struct);
        let mut columns = Vec::with_capacity(self.sources.len());
        for source in &self.sources {
            let column: ArrayRef = match *source {
                Source::Block => {
                    Arc::new(UInt32Array::from_iter_values(rows.iter().map(|row| row.0)))
                }
                Source::Timestamp => {
                    let blocks = rows.iter().map(|row| Some(row.0));
                    block::time::gather(client, rows.len(), blocks)?
                }
                Source::Index => {
                    Arc::new(UInt32Array::from_iter_values(rows.iter().map(|row| row.1.index)))
                }
                Source::Value => self
                    .value
                    .as_ref()
                    .expect("a typed event selects its payload")
                    .values(rows.iter().map(|(block, row)| (*block, row.event())), None, errors)?,
                Source::Encoded => bytes::binary(rows.iter().map(|(_, row)| Some(row.event())))
                    .map_err(error::external("events"))?,
                Source::Pallet => bytes::outer(outer, rows.iter().map(|(_, row)| row.pallet))
                    .map_err(error::external("events"))?,
                Source::Name => bytes::outer(outer, rows.iter().map(|(_, row)| row.name))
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
    /// The open run's postings and the entry they name events of.
    cursor: Option<(Entry, lookup::GroupedCursor)>,
    /// The postings read of the compiled run whose events are still to read.
    postings: std::vec::IntoIter<Posting>,
    batch_rows: NonZeroUsize,
    reply: Vec<u8>,
    compiled: Option<Compiled>,
}

fn next_indexed_batch(
    state: &mut IndexedCursor,
    scan: &EventsScan,
    control: Option<&Arc<StatementControl>>,
) -> Result<Option<RecordBatch>> {
    // Bound: each pass opens the next run or consumes postings of its finite cursor.
    loop {
        let Some((entry, cursor)) = &mut state.cursor else {
            let Some(block) = state.prepared.block()? else { return Ok(None) };
            let run = scan.indexed_run(block, &state.prepared)?;
            let cursor =
                run.cursor(&mut state.prepared, scan.account.as_ref(), control.cloned())?;
            state.cursor =
                cursor.map(|cursor| (run.source(), cursor.grouped(scan.limit, state.batch_rows)));
            continue;
        };
        if scan.counts() {
            let count = usize::try_from(cursor.count()?)
                .expect("a page of postings fits the address space");
            if count == 0 {
                state.cursor = None;
                continue;
            }
            return history::counted_batch(count, &scan.output.schema).map(Some);
        }
        if state.postings.as_slice().is_empty() {
            let Some(first) = cursor.next_block()? else {
                state.cursor = None;
                continue;
            };
            if state.compiled.as_ref().is_none_or(|compiled| !compiled.run.blocks.contains(&first))
            {
                state.compiled = None;
                let run = scan.input.enter(first, scan.indexed_rule())?;
                state.compiled = Some(scan.compile(run)?);
            }
            let compiled = state.compiled.as_mut().expect("compiled for matched block");
            let mut postings = cursor.page(&compiled.run.blocks)?;
            postings.retain(|posting| compiled.records.selected.matches(&posting.tags));
            compiled.decoding.retain(&scan.input.reader.client, &mut postings)?;
            state.postings = postings.into_iter();
            continue;
        }
        let compiled = state.compiled.as_mut().expect("compiled for the postings read");
        let blocks = match scan.limit {
            _ if scan.index_only() => usize::MAX,
            Some(_) => 1,
            None => INDEXED_PAIR_BATCH_LEN,
        };
        let held = lookup::groups(state.postings.as_slice()).take(blocks);
        let count = held.map(|group| group.rows.len()).sum();
        let postings: Vec<_> = state.postings.by_ref().take(count).collect();
        let rows = if scan.index_only() {
            let mut rows = Candidates::default();
            rows.append_posted(
                &compiled.records.outer,
                lookup::ordered(&postings, scan.direction),
            )?;
            rows
        } else {
            let control = control.map(AsRef::as_ref);
            scan.stored(entry, &postings, &compiled.records, &mut state.reply, control)?
        };
        if let Some(batch) = compiled.decoding.batch(scan, rows)? {
            return Ok(Some(batch));
        }
    }
}

fn event_bytes(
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

fn at_block(block: u32) -> impl FnOnce(StoreError) -> DataFusionError {
    move |error| error::contextual(error, format!("events at block {block}"))
}

fn at_record(block: u32, index: u32) -> impl FnOnce(StoreError) -> DataFusionError {
    move |error| error::contextual(error, format!("event {index} at block {block}"))
}
