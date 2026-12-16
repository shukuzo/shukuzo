use core::fmt::Write as _;
use core::num::NonZeroUsize;
use core::ops::{ControlFlow, RangeInclusive};
use std::collections::{BTreeSet, VecDeque};
use std::fmt;
use std::sync::Arc;

use arrow::array::{
    Array as _, ArrayRef, AsArray as _, RecordBatch, RecordBatchOptions, UInt32Array,
};
use arrow::compute::SortOptions;
use arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef};
use datafusion::catalog::view::ViewTable;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DFSchema, DataFusionError, Result, ScalarValue};
use datafusion::datasource;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{
    self, Expr, LogicalPlanBuilder, TableProviderFilterPushDown, TableType,
};
use datafusion::physical_expr::{
    EquivalenceProperties, Partitioning, PhysicalExpr, PhysicalSortExpr, expressions,
};
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
    SortOrderPushdownResult,
};
use parity_scale_codec::{Compact, Decode as _};
use shukuzo_core::decode::program::declared::Selection;
use shukuzo_core::decode::program::{Program, ScannedMember};
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::{Entry, Key};
use shukuzo_core::schema::SchemaError;
use shukuzo_core::schema::alignment::{AlignmentError, FieldMode, Shape};
use shukuzo_store::availability::Provenance;
use shukuzo_store::code::declared::{EventRecord, Kind, Resolved, StorageName};
use shukuzo_store::finality::Finalized;
use shukuzo_store::import::{Direction, History, Occurrence};
use shukuzo_store::{ErrorKind, ReadView, StoreError, schema};

use crate::lookup::{self, Prepared};
use crate::relation::{self, Exact};
use crate::session::control::StatementControl;
use crate::tables::Statement;
use crate::{block, calls, error, history, session, status, table};

/// Maximum pallet tag values tracked in an event runtime's direct-event table.
const PALLET_TAGS_LEN: usize = 256;
/// Scratch budget slots per run during event reader preparation.
const REQUIRE_SCRATCH_LEN: usize = 12;
/// Maximum same-run block groups resolved in one batched `AsOf` pair lookup.
const INDEXED_PAIR_BATCH_LEN: usize = 64;
/// Maximum stored event-entry writes pulled per `KeyWrites` cursor delivery.
const KEY_WRITE_BATCH_LEN: usize = 64;
/// One validated event record, before Arrow projection. The bytes borrow the captured row.
#[derive(Clone, Copy)]
pub(crate) struct Record<'record> {
    pub index: u32,
    pub bytes: &'record [u8],
    pub event: &'record [u8],
}

/// One event an index posting names in its block: its position and its pallet and variant
/// indices, which the event there must carry.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Witness {
    pub index: u32,
    pub tags: [u8; 2],
}

/// Validated event runs in the statement's pinned publication.
pub(crate) struct Reader {
    view: ReadView,
    head: Finalized,
    runs: Vec<Run>,
    single: Option<Resolved>,
    allocation: Charge,
}

pub(crate) struct Run {
    blocks: RangeInclusive<u32>,
    name: StorageName,
    selected: Selected,
}

pub(crate) struct RecordScan {
    scan: Program,
    keyed: [bool; PALLET_TAGS_LEN],
    selected: Selected,
    storage: Resolved,
    allocation: Charge,
}

const _: () = assert!(
    size_of::<Run>() <= 1024,
    "event runs are stored in a Vec per reader; bound their inline footprint",
);

#[derive(Clone, Copy)]
enum Selected {
    All,
    Arm([u8; 2]),
    Absent,
}

impl Reader {
    pub(crate) fn open(
        statement: &Statement,
        blocks: RangeInclusive<u32>,
        written: &dyn fmt::Display,
    ) -> Result<Self> {
        let history = statement.captured();
        let mut allocation =
            history::charge(&history, size_of::<Self>()).map_err(error::external("events"))?;
        let mut runs: Vec<Run> = Vec::new();
        if !blocks.is_empty() {
            let mut declarations = allocation.split(0);
            let declared = error::declared::Rule::Events.read(
                &statement.view,
                &blocks,
                written,
                &mut declarations,
            )?;
            let mut previous = None;
            for selected in declared {
                let first = (*selected.blocks.start()).max(*blocks.start());
                let span = first..=(*selected.blocks.end()).min(*blocks.end());
                let outcomes =
                    selected.resolution.expect("the read requires a declared event source");
                if previous == Some(outcomes.identity)
                    && let Some(run) = runs.last_mut()
                    && run.blocks.end().checked_add(1) == Some(first)
                {
                    run.blocks = *run.blocks.start()..=*span.end();
                    continue;
                }
                previous = Some(outcomes.identity);
                let name = outcomes
                    .events
                    .expect("the event source is declared")
                    .pop()
                    .expect("the read requires one event entry");
                allocation.absorb(declarations.split(name.pallet.len() + name.name.len()));
                let run = Run { blocks: span, name, selected: Selected::All };
                keep(&mut runs, run, &mut allocation).map_err(at_block(first))?;
            }
            drop(declarations);
            for run in &runs {
                let first = *run.blocks.start();
                let mut scratch = allocation.split(0);
                scratch
                    .grow(REQUIRE_SCRATCH_LEN * (size_of::<Entry>() + 2 * size_of::<usize>()))
                    .map_err(StoreError::from)
                    .map_err(at_block(first))?;
                history
                    .require(&BTreeSet::from([run.source()]), run.blocks.clone(), None)
                    .map_err(error::external("events"))?;
            }
        }
        Ok(Self {
            view: statement.view.clone(),
            head: statement.tables.head.clone(),
            runs,
            single: None,
            allocation,
        })
    }

    pub(crate) fn runs(&self) -> &[Run] {
        &self.runs
    }

    pub(crate) const fn view(&self) -> &ReadView {
        &self.view
    }

    pub(crate) const fn head(&self) -> &Finalized {
        &self.head
    }

    pub(crate) fn run(&self, block: u32) -> Option<&Run> {
        self.runs
            .get(self.runs.partition_point(|run| *run.blocks.end() < block))
            .filter(|run| run.blocks.contains(&block))
    }

    fn admit(&self) -> Result<Charge> {
        self.allocation
            .budget()
            .ok_or(StoreError::MissingAdmission)
            .and_then(|budget| budget.charge(0).map_err(StoreError::from))
            .map_err(error::external("events"))
    }
}

pub(crate) fn records_from_row<R, F: FnOnce(Records<'_>, &mut Charge) -> Result<R>>(
    run: &RecordScan,
    block: u32,
    row: Option<&shukuzo_store::file::Row>,
    witnesses: Option<&[(u32, Witness)]>,
    charge: &mut Charge,
    body: F,
) -> Result<R> {
    let stored = match row
        .map(|row| shukuzo_store::file::storage(row.payload()))
        .transpose()
        .map_err(at_block(block))?
    {
        Some(value) => value,
        None => None,
    };
    let bytes = stored.map(|value| value.bytes);
    open_records(run, block, bytes, witnesses, charge, body)
}

fn open_records<'input, R, F: FnOnce(Records<'input>, &mut Charge) -> Result<R>>(
    run: &'input RecordScan,
    block: u32,
    bytes: Option<&'input [u8]>,
    witnesses: Option<&'input [(u32, Witness)]>,
    charge: &mut Charge,
    body: F,
) -> Result<R> {
    let source = charge.split(0);
    let posted = witnesses.and_then(|list| list.first().map(|(_, witness)| witness.index));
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
    witnesses: Option<&'input [(u32, Witness)]>,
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
        if let Some((_, witness)) = self.witnesses.and_then(|list| list.first()) {
            return Err(mismatch(self.block, witness.index));
        }
        Ok(())
    }
}

fn run_error(first: u32, last: u32, failure: StoreError) -> DataFusionError {
    if first == last {
        at_block(first)(failure)
    } else {
        contextual(failure, format!("events over blocks {first} to {last}"))
    }
}

fn visit_record<'input, F: FnMut(Record<'input>) -> Result<()>>(
    run: &RecordScan,
    block: u32,
    witnesses: &mut Option<&'input [(u32, Witness)]>,
    index: u32,
    bytes: &'input [u8],
    found: &[ScannedMember],
    each: &mut F,
) -> Result<bool> {
    let event = event_bytes(&run.keyed, bytes, found).map_err(at_record(block, index))?;
    match run.selected {
        Selected::All => {}
        Selected::Arm(tags) if event.starts_with(&tags) => {}
        Selected::Arm(_) | Selected::Absent => return Ok(true),
    }
    let record = Record { index, bytes, event };
    let Some(remaining) = witnesses else {
        each(record)?;
        return Ok(true);
    };
    // Bound: advances `remaining` across matching witnesses at this ordinal.
    while let Some(((_, witness), rest)) = remaining.split_first()
        && witness.index == index
    {
        if !record.event.starts_with(&witness.tags) {
            return Err(mismatch(block, index));
        }
        each(record)?;
        *remaining = rest;
    }
    Ok(!remaining.is_empty())
}

impl Run {
    pub(crate) const fn blocks(&self) -> &RangeInclusive<u32> {
        &self.blocks
    }

    pub(crate) const fn source(&self) -> Entry {
        Entry::Main(Key::Prefix(self.name.prefix))
    }

    pub(crate) fn scan(&self, reader: &Reader, charge: &mut Charge) -> Result<RecordScan> {
        let mut allocation = charge.split(0);
        let storage = match &reader.single {
            Some(storage) => storage.clone(),
            None => self.storage(&reader.view, &mut allocation)?,
        };
        RecordScan::try_new(storage, self.selected, allocation)
            .map_err(|failure| run_error(*self.blocks.start(), *self.blocks.end(), failure))
    }

    fn storage(&self, view: &ReadView, charge: &mut Charge) -> Result<Resolved> {
        let first = *self.blocks.start();
        view.storage_at(&self.name, first, charge).map_err(at_block(first))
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
        let keyed = storage.event_keyed()?;
        let field = Arc::new(Field::new("record", DataType::Null, true));
        let scan = Program::reporting(
            &record,
            &Selection::new(field),
            |site| Ok(if core::ptr::eq(site.tree, event) { Some(0) } else { None }),
            &mut allocation,
        )
        .map_err(alignment_error)?;
        Ok(Self { scan, keyed, selected, storage, allocation })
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
        return Err(DataFusionError::Internal(String::from("event record is not a struct")));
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
        None => Arc::new(Field::new("value", DataType::Utf8View, true)),
    });
    Ok(table::views(&Arc::new(Schema::new(fields))))
}

pub(crate) fn fields(
    view: &ReadView,
    head: u32,
    arm: Option<&calls::Arm>,
    charge: &mut Charge,
) -> Result<SchemaRef> {
    let mut scratch = charge.split(0);
    let mut runs =
        view.runtime_runs(&(head..=head), &mut scratch).map_err(error::external("events"))?;
    let Some(run) = runs.pop() else { return Ok(base_schema()) };
    let Ok(outcomes) = run.resolution else { return Ok(base_schema()) };
    let Some(source) = outcomes.event_source() else { return Ok(base_schema()) };
    let storage = match view.storage_at(source, head, &mut scratch) {
        Ok(storage) => storage,
        Err(StoreError::RecordMismatch | StoreError::UnreadDeclaration(_)) => {
            return Ok(base_schema());
        }
        Err(error) => return Err(error::external("events")(error)),
    };
    let EventRecord { record, event: _, position: direct } = match storage.event_record() {
        Ok(record) => record,
        Err(StoreError::UnsupportedEventShape) => return Ok(base_schema()),
        Err(error) => return Err(error::external("events")(error)),
    };
    let (selection, _owner) = Shape::bound("record", &record, &mut scratch)
        .and_then(|shape| shape.finish(FieldMode::Public))
        .map_err(error::external("events"))?;
    let payload = arm.map(|arm| arm.field(view, Kind::Event, charge)).transpose()?;
    schema_of(&selection, direct, payload)
}

fn view(statement: &Statement, table: EventsTable, entries: BTreeSet<Entry>) -> Result<ViewTable> {
    let blocks = table.blocks.clone();
    let plan =
        LogicalPlanBuilder::scan("events", datasource::provider_as_source(Arc::new(table)), None)?;
    status::table(statement, plan.build()?, Some(entries), blocks)
}

/// Ordinary `events`: reads `System.Events` as `Versions(AsOf)` per runtime identity via one seed
/// lookup and one D1 write walk. A span reuses its decoded value when no predicate remains.
pub(crate) fn ordinary(
    statement: &Statement,
    written: &dyn fmt::Display,
    blocks: RangeInclusive<u32>,
    arm: Option<&calls::Arm>,
) -> Result<ViewTable> {
    let mut reader = Reader::open(statement, blocks.clone(), written)?;
    let typed = match arm {
        Some(arm) => {
            let runs = calls::Runs::try_new(
                &statement.view,
                Kind::Event,
                arm,
                &blocks,
                &mut statement.declaration_charge()?,
            )?;
            for run in &mut reader.runs {
                run.selected = match runs.indices(*run.blocks.start())? {
                    Some(tags) => Selected::Arm(tags),
                    None => Selected::Absent,
                };
            }
            Some(runs)
        }
        None => None,
    };
    let input = Input::try_new(statement, reader, typed)?;
    let payload = input.typed.as_ref().map(|runs| Arc::clone(runs.aligned().field()));
    let schema = block::time::fields(&schema_of(&input.selection, input.direct, payload)?);
    let entries: BTreeSet<_> = input.reader.runs().iter().map(Run::source).collect();
    let table = EventsTable {
        input: Arc::new(input),
        output: None,
        mode: ScanMode::Ordinary(statement.captured()),
        schema,
        blocks: blocks.clone(),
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
        let mut charge = statement.declaration_charge()?;
        let empty =
            fields(&statement.view, statement.tables.head.header().number, None, &mut charge)?;
        return Ok(ViewTable::new(table::empty(empty)?, None));
    }
    {
        let mut charge =
            history::charge(&statement.captured(), 0).map_err(error::external("events"))?;
        let _ =
            error::declared::Rule::Account.read(&statement.view, &blocks, &written, &mut charge)?;
    }
    let reader = Reader::open(statement, blocks.clone(), &written)?;
    let prepared = Prepared::try_new(statement, entry, Occurrence::Events, value, blocks.clone())?;
    let input = Input::try_new(statement, reader, None)?;
    let schema = schema_of(&input.selection, input.direct, None)?;
    let mut entries: BTreeSet<_> = input.reader.runs().iter().map(Run::source).collect();
    let _ = entries.insert(prepared.entry().clone());
    let table = EventsTable {
        input: Arc::new(input),
        output: None,
        mode: ScanMode::Indexed(Arc::new(prepared)),
        schema,
        blocks: blocks.clone(),
    };
    view(statement, table, entries)
}

struct Input {
    reader: Reader,
    typed: Option<calls::Runs>,
    selection: Selection,
    direct: usize,
}

struct Compiled {
    records: RecordScan,
    decoding: Decoding,
}

struct Decoding {
    output: Programs,
    predicate: Option<(Arc<Predicate>, Programs)>,
    values: Values,
}

struct Values {
    errors: crate::errors::Errors,
    text: calls::Text,
}

struct Programs {
    record: Option<Program>,
    value: Option<calls::Payload>,
}

impl Input {
    fn try_new(
        statement: &Statement,
        mut reader: Reader,
        typed: Option<calls::Runs>,
    ) -> Result<Self> {
        let mut aligned: Option<(Shape, usize)> = None;
        for run in &reader.runs {
            let mut scratch = reader.allocation.split(0);
            let storage = run.storage(&reader.view, &mut scratch)?;
            let EventRecord { record, event: _, position: direct } = storage
                .event_record()
                .map_err(|failure| run_error(*run.blocks.start(), *run.blocks.end(), failure))?;
            let _ = storage
                .event_keyed()
                .map_err(|failure| run_error(*run.blocks.start(), *run.blocks.end(), failure))?;
            let next =
                Shape::bound("record", &record, &mut scratch).map_err(error::external("events"))?;
            let shape = match aligned {
                Some((shape, _)) => match shape.merge(next) {
                    Err(AlignmentError::IncompatibleMember(_)) => {
                        return Err(error::external("events")(AlignmentError::Incompatible));
                    }
                    Err(failure) => return Err(error::external("events")(failure)),
                    Ok(merged) => merged,
                },
                None => next,
            };
            aligned = Some((shape, direct));
            if reader.runs.len() == 1 {
                reader.single = Some(storage);
                reader.allocation.absorb(scratch);
            }
        }
        let Some((shape, direct)) = aligned else {
            return Err(error::external("events")(AlignmentError::Empty));
        };
        let ss58 = crate::ss58::format(statement.tables.store.chain().ss58_format());
        let mode = if ss58.is_some() { FieldMode::Public } else { FieldMode::WithoutSs58 };
        let (selection, owner) = shape.finish(mode).map_err(error::external("events"))?;
        statement.retain_field(owner);
        Ok(Self { reader, typed, selection: selection.with_ss58(ss58), direct })
    }

    fn projection(&self, schema: SchemaRef, value: Option<Arc<Selection>>) -> Result<Projection> {
        let mut paths = Vec::new();
        let mut columns = Vec::new();
        let mut slot = 0;
        let text = self.typed.is_none() && schema.fields().find("value").is_some();
        for (index, field) in members(self.selection.field())?.iter().enumerate() {
            if index == self.direct {
                let selected = members(field)?.iter().enumerate().filter(|(_, member)| {
                    member.name() != "encoded"
                        && (text || schema.fields().find(member.name()).is_some())
                });
                if text {
                    columns.push(("value", Source::Text(slot)));
                }
                let start = paths.len();
                for (child, (position, member)) in selected.enumerate() {
                    paths.push(vec![index, position]);
                    columns.push((member.name().as_str(), Source::Event { slot, child }));
                }
                if paths.len() > start {
                    slot += 1;
                }
            } else if schema.fields().find(field.name()).is_some() {
                paths.push(vec![index]);
                columns.push((field.name().as_str(), Source::Record(slot)));
                slot += 1;
            }
        }
        let sources = schema
            .fields()
            .iter()
            .map(|field| match field.name().as_str() {
                "block" => Source::Block,
                "timestamp" => Source::Timestamp,
                "event" => Source::Index,
                "value" if !text => Source::Value,
                _ => {
                    columns
                        .iter()
                        .find(|(name, _)| *name == field.name())
                        .expect("a selected record field")
                        .1
                }
            })
            .collect();
        let selection = if paths.is_empty() {
            None
        } else {
            let paths: Vec<_> = paths.iter().map(Vec::as_slice).collect();
            Some(self.selection.project(&paths).map_err(error::external("events"))?)
        };
        Ok(Projection { schema, sources, selection, value })
    }
}

impl Projection {
    fn compile(&self, input: &Input, run: &Run, records: &mut RecordScan) -> Result<Programs> {
        let record = if let Some(selection) = &self.selection {
            let EventRecord { record, event: _, position: _ } =
                records.storage.event_record().map_err(error::external("events"))?;
            Some(
                Program::declared(&record, selection, &mut records.allocation)
                    .map_err(error::external("events"))?,
            )
        } else {
            None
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
        Ok(Programs { record, value })
    }
}

struct Projection {
    schema: SchemaRef,
    sources: Vec<Source>,
    selection: Option<Selection>,
    value: Option<Arc<Selection>>,
}

#[derive(Clone, Copy)]
enum Source {
    Block,
    Timestamp,
    Index,
    Value,
    Text(usize),
    Record(usize),
    Event { slot: usize, child: usize },
}

const _: () = assert!(
    size_of::<Source>() <= 3 * size_of::<usize>(),
    "each projected column stores at most its source and two positions",
);

#[derive(Clone)]
enum ScanMode {
    Ordinary(Arc<History>),
    Indexed(Arc<Prepared>),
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

struct Predicate {
    columns: Projection,
    expression: Arc<dyn PhysicalExpr>,
    written: Expr,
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

    fn predicate(&self, state: &dyn Session, filters: &[Expr]) -> Result<Option<Arc<Predicate>>> {
        let residual = filters.iter().filter(|filter| {
            !matches!(
                relation::block_span(filter, "block", session::STATEMENT),
                Some((_, Exact::Yes))
            ) && !matches!(
                relation::span(filter, "timestamp", block::time::literal, session::STATEMENT),
                Some((_, Exact::Yes))
            )
        });
        let Some(written) = logical_expr::utils::conjunction(residual.cloned()) else {
            return Ok(None);
        };
        let value = self.value_selection(core::slice::from_ref(&written))?;
        let mut fields = Vec::new();
        let names = written.column_refs();
        for field in self.schema.fields() {
            if !names.iter().any(|column| &column.name == field.name()) {
                continue;
            }
            let field = if field.name() == "value"
                && let Some(runs) = &self.input.typed
            {
                match &value {
                    Some(selection) => selection.field(),
                    None => runs.aligned().field(),
                }
            } else {
                field
            };
            fields.push(Arc::clone(field));
        }
        let schema = Arc::new(Schema::new(fields));
        let expression = state
            .create_physical_expr(written.clone(), &DFSchema::try_from(Arc::clone(&schema))?)?;
        let columns = self.input.projection(schema, value)?;
        Ok(Some(Arc::new(Predicate { columns, expression, written })))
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
        projection: Option<&Vec<usize>>,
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
        let selected = narrow_event_blocks(
            &self.input.reader.view,
            self.blocks.clone(),
            &projected_schema,
            filters,
        )?;
        if selected.is_empty() {
            return Ok(Arc::new(EmptyExec::new(projected_schema)));
        }
        let properties = match &self.mode {
            ScanMode::Ordinary(_) => properties(&projected_schema, Direction::Forward),
            ScanMode::Indexed(_) => Arc::new(PlanProperties::new(
                EquivalenceProperties::new(Arc::clone(&projected_schema)),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
        };
        Ok(Arc::new(EventsScan {
            input: Arc::clone(&self.input),
            mode: self.mode.clone(),
            output: Arc::new(self.input.projection(projected_schema, self.output.clone())?),
            predicate: self.predicate(state, filters)?,
            blocks: selected,
            direction: Direction::Forward,
            limit,
            properties,
        }))
    }
}

fn narrow_event_blocks(
    view: &ReadView,
    mut selected: RangeInclusive<u32>,
    projection: &SchemaRef,
    filters: &[Expr],
) -> Result<RangeInclusive<u32>> {
    for filter in filters {
        if let Some(bounded) = block::narrowed_bounds(filter, "block", selected.clone()) {
            selected = bounded;
        }
    }
    let has_time_filter = filters
        .iter()
        .any(|filter| filter.column_refs().iter().any(|column| column.name == "timestamp"));
    if projection.fields().find("timestamp").is_some() || has_time_filter {
        let clock = view.clock().map_err(error::external("timestamp"))?;
        for filter in filters {
            if let Some((times, _)) =
                relation::span(filter, "timestamp", block::time::literal, session::STATEMENT)
                && !selected.is_empty()
            {
                selected =
                    block::time::narrowed(clock.as_ref(), selected, &times, filter, "block")?;
            }
        }
        block::time::require(clock.as_ref(), &selected, "block")?;
    }
    Ok(selected)
}

fn properties(projected_schema: &SchemaRef, direction: Direction) -> Arc<PlanProperties> {
    let mut equivalence = EquivalenceProperties::new(Arc::clone(projected_schema));
    if let Some((block_pos, _)) = projected_schema.fields().find("block") {
        let descending = direction == Direction::Reverse;
        let block_sort = PhysicalSortExpr::new(
            Arc::new(expressions::Column::new("block", block_pos)),
            SortOptions::new(descending, false),
        );
        let mut ordering = vec![block_sort];
        if let Some((index_pos, _)) = projected_schema.fields().find("event") {
            ordering.push(PhysicalSortExpr::new(
                Arc::new(expressions::Column::new("event", index_pos)),
                SortOptions::new(false, false),
            ));
        }
        equivalence.add_ordering(ordering);
    }
    Arc::new(PlanProperties::new(
        equivalence,
        Partitioning::UnknownPartitioning(1),
        EmissionType::Incremental,
        Boundedness::Bounded,
    ))
}

#[derive(Clone)]
pub(crate) struct EventsScan {
    input: Arc<Input>,
    mode: ScanMode,
    output: Arc<Projection>,
    predicate: Option<Arc<Predicate>>,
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
            ScanMode::Ordinary(_) => "Events",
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
            return Err(DataFusionError::Internal(String::from("Events has no inputs")));
        }
        Ok(self)
    }

    fn try_pushdown_sort(
        &self,
        order: &[PhysicalSortExpr],
    ) -> Result<SortOrderPushdownResult<Arc<dyn ExecutionPlan>>> {
        if matches!(self.mode, ScanMode::Indexed(_)) {
            return Ok(SortOrderPushdownResult::Unsupported);
        }
        let Some(first) = order.first() else { return Ok(SortOrderPushdownResult::Unsupported) };
        let Some(column) = first.expr.downcast_ref::<expressions::Column>() else {
            return Ok(SortOrderPushdownResult::Unsupported);
        };
        if column.name() != "block" {
            return Ok(SortOrderPushdownResult::Unsupported);
        }
        let direction =
            if first.options.descending { Direction::Reverse } else { Direction::Forward };
        let exact = order.len() == 1
            || (order.len() == 2
                && order.get(1).is_some_and(|second| {
                    second
                        .expr
                        .downcast_ref::<expressions::Column>()
                        .is_some_and(|col| col.name() == "event")
                        && !second.options.descending
                }));
        let mut updated = self.clone();
        updated.direction = direction;
        updated.properties = properties(&updated.output.schema, direction);
        let plan: Arc<dyn ExecutionPlan> = Arc::new(updated);
        Ok(if exact {
            SortOrderPushdownResult::Exact { inner: plan }
        } else {
            SortOrderPushdownResult::Inexact { inner: plan }
        })
    }

    fn fetch(&self) -> Option<usize> {
        self.limit
    }

    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        let mut updated = self.clone();
        updated.limit = match (self.limit, limit) {
            (Some(left), Some(right)) => Some(left.min(right)),
            (Some(bound), None) | (None, Some(bound)) => Some(bound),
            (None, None) => None,
        };
        Some(Arc::new(updated))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(String::from("Events reads one partition")));
        }
        let control = context.session_config().get_extension::<StatementControl>();
        match &self.mode {
            ScanMode::Ordinary(_) => Ok(self.execute_ordinary(context, control)),
            ScanMode::Indexed(indexed) => {
                Ok(self.execute_indexed(Arc::clone(indexed), context, control))
            }
        }
    }
}

impl EventsScan {
    pub(crate) fn describe(&self) -> Result<String> {
        let runtimes = self
            .input
            .reader
            .runs()
            .iter()
            .filter(|run| {
                run.blocks.start() <= self.blocks.end() && self.blocks.start() <= run.blocks.end()
            })
            .count();
        let mut detail =
            format!("events {}", session::execution::blocks(&self.blocks, Some(runtimes)));
        if matches!(self.mode, ScanMode::Indexed(_)) {
            detail.push_str(", index key given");
        }
        if let Some(predicate) = &self.predicate {
            let written = history::ValuePaths::describe(predicate.written.clone())?;
            write!(detail, ", WHERE {written}").expect("writing to a string succeeds");
        } else if self.output.sources.is_empty() {
            detail.push_str(", no column decoded");
        }
        Ok(detail)
    }

    fn execute_ordinary(
        &self,
        context: Arc<TaskContext>,
        control: Option<Arc<StatementControl>>,
    ) -> SendableRecordBatchStream {
        let scan = self.clone();
        let batch_size =
            NonZeroUsize::new(context.session_config().batch_size()).unwrap_or(NonZeroUsize::MIN);
        let pool = Arc::clone(context.memory_pool());
        table::published_stream("event rows", Arc::clone(&self.output.schema), context, move |_| {
            let mut stream = EventsStream::open(scan, pool, control, batch_size)?;
            Ok(core::iter::from_fn(move || stream.next_result()))
        })
    }

    fn execute_indexed(
        &self,
        indexed: Arc<Prepared>,
        context: Arc<TaskContext>,
        control: Option<Arc<StatementControl>>,
    ) -> SendableRecordBatchStream {
        let mut scan = self.clone();
        let cursor_control = control.clone();
        table::published_stream(
            "indexed event rows",
            Arc::clone(&self.output.schema),
            context,
            move |_| {
                let cursor = indexed.grouped::<Witness>(
                    Some(scan.blocks.clone()),
                    Direction::Forward,
                    cursor_control,
                )?;
                let admit = scan.input.reader.admit()?;
                let mut state = IndexedCursor {
                    cursor,
                    queue: VecDeque::new(),
                    peeked: None,
                    admit,
                    active: None,
                    done: false,
                };
                Ok(core::iter::from_fn(move || {
                    poll_indexed_batch(&mut state, &mut scan, control.as_deref())
                }))
            },
        )
    }

    fn repeat(&self, block: u32, batch: &RecordBatch, admit: &mut Charge) -> Result<RecordBatch> {
        let mut columns = Vec::from(batch.columns());
        for (position, source) in self.output.sources.iter().enumerate() {
            let mut window = admit.split(0);
            let column: ArrayRef = match source {
                Source::Block => {
                    window.grow(batch.num_rows() * size_of::<u32>()).map_err(memory)?;
                    Arc::new(UInt32Array::from(vec![block; batch.num_rows()]))
                }
                Source::Timestamp => {
                    let mut scratch = window.split(0);
                    scratch.grow(batch.num_rows() * size_of::<u32>()).map_err(memory)?;
                    history::timestamp_column(
                        Some(&self.input.reader.view),
                        &vec![block; batch.num_rows()],
                        &mut window,
                    )?
                }
                Source::Index
                | Source::Value
                | Source::Text(_)
                | Source::Event { slot: _, child: _ }
                | Source::Record(_) => {
                    continue;
                }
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

    fn compile(&self, run: &Run, charge: &mut Charge) -> Result<Compiled> {
        let mut records = run.scan(&self.input.reader, charge)?;
        let output = self.output.compile(&self.input, run, &mut records)?;
        let predicate = if let Some(predicate) = &self.predicate {
            let programs = predicate.columns.compile(&self.input, run, &mut records)?;
            Some((Arc::clone(predicate), programs))
        } else {
            None
        };
        let view = &self.input.reader.view;
        let text = calls::Text::new(view, Kind::Event);
        let errors = text.errors(charge);
        let decoding = Decoding { output, predicate, values: Values { errors, text } };
        Ok(Compiled { records, decoding })
    }
}

fn poll_indexed_batch(
    state: &mut IndexedCursor,
    scan: &mut EventsScan,
    control: Option<&StatementControl>,
) -> Option<Result<RecordBatch>> {
    if state.done || scan.limit == Some(0) {
        return None;
    }
    let batch = match next_indexed_batch(state, scan, control) {
        Ok(Some(batch)) => batch,
        Ok(None) => {
            state.done = true;
            return None;
        }
        Err(failure) => {
            state.done = true;
            return Some(Err(failure));
        }
    };
    if let Some(left) = &mut scan.limit {
        *left -= batch.num_rows();
    }
    Some(Ok(batch))
}

enum Repeated {
    Decoded(RecordBatch),
    Stored { bytes: Vec<u8>, hold: Charge },
}

/// One run of consecutive blocks sharing the same stored `System.Events` value.
struct ValueSpan {
    span: RangeInclusive<u32>,
    value: Option<Vec<u8>>,
    hold: Charge,
}

/// One stored value covers the remaining blocks of the span.
struct PendingRepeat {
    value: Repeated,
    blocks: RangeInclusive<u32>,
}

/// Active state for walking one runtime identity `Run` over `span`.
struct ActiveRun {
    compiled: Compiled,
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
    pool: Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
    control: Option<Arc<StatementControl>>,
    batch_rows: NonZeroUsize,
    admit: Charge,
    remaining_runs: core::ops::Range<usize>,
    active_run: Option<ActiveRun>,
    singles: Vec<(u32, Vec<u8>)>,
    singles_charge: Charge,
    singles_bytes: usize,
    singles_events: usize,
    repeat: Option<PendingRepeat>,
    done: bool,
}

impl EventsStream {
    fn open(
        scan: EventsScan,
        pool: Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
        control: Option<Arc<StatementControl>>,
        batch_size: NonZeroUsize,
    ) -> Result<Self> {
        let mut admit = scan.input.reader.admit()?;
        let runs = scan.input.reader.runs();
        let first = runs.partition_point(|run| run.blocks.end() < scan.blocks.start());
        let end = runs.partition_point(|run| run.blocks.start() <= scan.blocks.end());
        let row_limit = schema::batch_rows(&scan.output.schema).min(batch_size.get());
        let batch_rows = NonZeroUsize::new(row_limit).unwrap_or(NonZeroUsize::MIN);
        let singles_charge = admit.split(0);
        Ok(Self {
            scan,
            pool,
            control,
            batch_rows,
            admit,
            remaining_runs: first..end,
            active_run: None,
            singles: Vec::new(),
            singles_charge,
            singles_bytes: 0,
            singles_events: 0,
            repeat: None,
            done: false,
        })
    }

    fn next_result(&mut self) -> Option<Result<RecordBatch>> {
        if self.done || self.scan.limit == Some(0) {
            self.done = true;
            return None;
        }
        match self.next_batch() {
            Ok(Some(batch)) => {
                if let Some(left) = &mut self.scan.limit {
                    *left -= batch.num_rows();
                }
                Some(Ok(batch))
            }
            Ok(None) => {
                self.done = true;
                None
            }
            Err(failure) => {
                self.done = true;
                Some(Err(failure))
            }
        }
    }

    fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        // Bound: each pass emits one pending batch/repeat or advances across finite runs and writes.
        loop {
            if self.repeat.is_some() {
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
                let next = match self.scan.direction {
                    Direction::Forward => self.remaining_runs.next(),
                    Direction::Reverse => self.remaining_runs.next_back(),
                };
                let Some(run_index) = next else { return Ok(None) };
                self.active_run = Some(self.open_run(run_index)?);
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
            if batch.is_some() {
                return Ok(batch);
            }
        }
    }

    fn singles_ready(&self) -> bool {
        !self.singles.is_empty()
            && (self.singles_bytes >= table::BATCH_BYTES
                || self.singles_events >= self.batch_rows.get())
    }

    fn emit_repeat(&mut self) -> Result<Option<RecordBatch>> {
        let repeat = self.repeat.as_mut().expect("a repeated span is pending");
        let block = match self.scan.direction {
            Direction::Forward => repeat.blocks.next(),
            Direction::Reverse => repeat.blocks.next_back(),
        };
        let Some(block) = block else {
            self.repeat = None;
            return Ok(None);
        };
        match &mut repeat.value {
            Repeated::Decoded(batch) => {
                if let Some(left) = self.scan.limit
                    && left < batch.num_rows()
                {
                    *batch = batch.slice(0, left);
                }
                self.scan.repeat(block, batch, &mut self.admit).map(Some)
            }
            Repeated::Stored { bytes, hold } => {
                let active = self.active_run.as_mut().expect("the pending span has an active run");
                let batch = active.compiled.single(&self.scan, block, bytes, hold)?;
                // Only a predicate can distinguish blocks covered by the same value.
                if self.scan.predicate.is_none() {
                    if let Some(decoded) = &batch {
                        repeat.value = Repeated::Decoded(decoded.clone());
                    } else {
                        self.repeat = None;
                    }
                }
                Ok(batch)
            }
        }
    }

    fn consume_value_span(&mut self, value_span: ValueSpan) -> Result<Option<RecordBatch>> {
        let ValueSpan { span, value, hold } = value_span;
        let Some(bytes) = value else {
            drop(hold);
            return Ok(None);
        };
        let first = *span.start();
        let last = *span.end();
        if first == last {
            let count = peek_event_count(first, &bytes)?;
            drop(hold);
            self.singles_charge.grow(size_of::<(u32, Vec<u8>)>() + bytes.len()).map_err(memory)?;
            self.singles_bytes = self.singles_bytes.saturating_add(bytes.len());
            self.singles_events =
                self.singles_events.saturating_add(usize::try_from(count).unwrap_or(0));
            self.singles.push((first, bytes));
            return Ok(None);
        }
        let flushed = self.flush_singles()?;
        self.repeat = Some(PendingRepeat { value: Repeated::Stored { bytes, hold }, blocks: span });
        Ok(flushed)
    }

    fn flush_singles(&mut self) -> Result<Option<RecordBatch>> {
        if self.singles.is_empty() {
            return Ok(None);
        }
        let active = self.active_run.as_mut().expect("pending singles belong to the active run");
        let items = core::mem::take(&mut self.singles);
        let held = core::mem::replace(&mut self.singles_charge, self.admit.split(0));
        self.singles_bytes = 0;
        self.singles_events = 0;
        let mut rows = Candidates::new(&mut self.admit);
        for (block, bytes) in &items {
            open_records(
                &active.compiled.records,
                *block,
                Some(bytes),
                None,
                &mut self.admit,
                |records, _| rows.append(records),
            )?;
        }
        let batch = active.compiled.decoding.batch(&self.scan, rows, &mut self.admit)?;
        drop(items);
        drop(held);
        Ok(batch)
    }

    fn next_value_span(&mut self) -> Result<Option<ValueSpan>> {
        let write_bound = NonZeroUsize::new(KEY_WRITE_BATCH_LEN)
            .expect("KEY_WRITE_BATCH_LEN is a positive constant");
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

    fn open_run(&mut self, run_index: usize) -> Result<ActiveRun> {
        let run = self
            .scan
            .input
            .reader
            .runs()
            .get(run_index)
            .expect("queued run index names a prepared event run");
        let span = crate::preparation::overlap(run.blocks().clone(), &self.scan.blocks)
            .expect("queued run overlaps the scan blocks");
        let first = *span.start();
        let last = *span.end();
        let after_first = if first < last { (first + 1)..=last } else { RangeInclusive::new(1, 0) };
        let ScanMode::Ordinary(captured) = &self.scan.mode else {
            return Err(DataFusionError::Internal(String::from(
                "ordinary events stream requires captured history",
            )));
        };
        let writes = history::key_writes(
            &self.scan.input.reader.view,
            &self.scan.input.reader.head,
            Arc::clone(captured),
            history::KeyWriteSpec {
                entry: run.source(),
                key: &run.name.prefix,
                blocks: &after_first,
                direction: self.scan.direction,
            },
            &self.pool,
            self.control.clone(),
        )?;
        let compiled = self.scan.compile(run, &mut self.admit)?;
        let (forward_active, reverse_end) = match self.scan.direction {
            Direction::Forward => {
                let (seed, hold) = self.seed_at(first)?;
                (Some((first, seed, hold)), None)
            }
            Direction::Reverse => (None, Some(last)),
        };
        Ok(ActiveRun {
            compiled,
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
        let run = self.scan.input.reader.run(block).expect("a seed belongs to a prepared run");
        let mut scratch = self.admit.split(0);
        let mut rows = history::as_of_pairs(
            self.scan.input.reader.view(),
            self.scan.input.reader.head(),
            &run.source(),
            &[(Some(&run.name.prefix), block)],
            Provenance::Applied,
            &mut scratch,
            self.control.as_deref(),
        )
        .map_err(|failure| failure.context(format!("events at block {block}")))?;
        let Some(Some(row)) = rows.pop() else { return Ok((None, self.admit.split(0))) };
        let Some(value) = shukuzo_store::file::storage(row.payload()).map_err(at_block(block))?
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

    fn append(&mut self, records: Records<'input>) -> Result<()> {
        let block = records.block;
        records.walk(|record| {
            keep(&mut self.rows, (block, record), &mut self.charge).map_err(at_block(block))
        })
    }
}

impl Decoding {
    fn block(
        &mut self,
        scan: &EventsScan,
        records: Records<'_>,
        window: &mut Charge,
    ) -> Result<Option<RecordBatch>> {
        let mut rows = Candidates::new(window);
        rows.append(records)?;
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
                &scan.input.reader.view,
                &predicate.columns,
                &candidates.rows,
                &mut self.values,
                &mut scratch,
            )?;
            let mask = predicate.expression.evaluate(&batch)?.into_array(batch.num_rows())?;
            scratch.grow(mask.get_buffer_memory_size()).map_err(memory)?;
            let mut keep = mask.as_boolean().iter();
            candidates.rows.retain(|_| keep.next() == Some(Some(true)));
            if candidates.rows.is_empty() {
                return Ok(None);
            }
        }
        let mut window = admit.split(0);
        if let Some(limit) = scan.limit {
            candidates.rows.truncate(limit);
        }
        let batch = self.output.decode(
            &scan.input.reader.view,
            &scan.output,
            &candidates.rows,
            &mut self.values,
            &mut window,
        )?;
        schema::output::owned(batch, window).map_err(error::external("events")).map(Some)
    }
}

impl Programs {
    fn records(
        &self,
        rows: &[(u32, Record<'_>)],
        errors: &mut crate::errors::Errors,
        window: &mut Charge,
    ) -> Result<Option<ArrayRef>> {
        let Some(program) = &self.record else { return Ok(None) };
        let mut decoder = program.decoder(rows.len(), window).map_err(error::external("events"))?;
        for &(block, row) in rows {
            let resolver = Some((block, errors.as_resolver()));
            let (next, remaining) = decoder
                .append_with(row.bytes, resolver, window)
                .map_err(error::external("events"))?;
            if !remaining.is_empty() {
                return Err(DataFusionError::Internal(String::from(
                    "validated event record left input",
                )));
            }
            decoder = next;
        }
        let column = decoder.finish(window).map_err(error::external("events"))?;
        Ok(Some(Arc::clone(column.value())))
    }

    fn decode(
        &self,
        view: &ReadView,
        projection: &Projection,
        rows: &[(u32, Record<'_>)],
        context: &mut Values,
        window: &mut Charge,
    ) -> Result<RecordBatch> {
        let record = self.records(rows, &mut context.errors, window)?;
        let record = record.as_ref().map(arrow::array::AsArray::as_struct);
        let mut columns = Vec::with_capacity(projection.sources.len());
        for source in &projection.sources {
            let column: ArrayRef = match *source {
                Source::Block => {
                    window.grow(rows.len() * size_of::<u32>()).map_err(memory)?;
                    Arc::new(UInt32Array::from_iter_values(rows.iter().map(|row| row.0)))
                }
                Source::Timestamp => {
                    let mut scratch = window.split(0);
                    let mut blocks = Vec::new();
                    scratch.reserve(&mut blocks, rows.len()).map_err(memory)?;
                    blocks.extend(rows.iter().map(|row| row.0));
                    history::timestamp_column(Some(view), &blocks, window)?
                }
                Source::Index => {
                    window.grow(rows.len() * size_of::<u32>()).map_err(memory)?;
                    Arc::new(UInt32Array::from_iter_values(rows.iter().map(|row| row.1.index)))
                }
                Source::Value => {
                    self.value.as_ref().expect("a typed event selects its payload").values(
                        rows.iter().map(|(block, row)| (*block, row.event)),
                        None,
                        &mut context.errors,
                        window,
                    )?
                }
                Source::Text(slot) => {
                    let event = record.expect("text events include their labels").column(slot);
                    context.text.events(rows, event.as_struct(), &mut context.errors, window)?
                }
                Source::Record(slot) => {
                    Arc::clone(record.expect("the scan selected record fields").column(slot))
                }
                Source::Event { slot, child } => Arc::clone(
                    record
                        .expect("the scan selected event fields")
                        .column(slot)
                        .as_struct()
                        .column(child),
                ),
            };
            columns.push(column);
        }
        Ok(RecordBatch::try_new_with_options(
            Arc::clone(&projection.schema),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(rows.len())),
        )?)
    }
}

struct IndexedItem {
    block: u32,
    witnesses: Vec<(u32, Witness)>,
    row: Option<shukuzo_store::file::Row>,
}

const _: () = assert!(
    size_of::<IndexedItem>() <= 128,
    "queued indexed event items stay small inside their batch deque",
);

struct PendingGroup {
    run_at: usize,
    block: u32,
    witnesses: Vec<(u32, Witness)>,
}

struct IndexedCursor {
    cursor: lookup::GroupedCursor<Witness>,
    queue: VecDeque<IndexedItem>,
    peeked: Option<PendingGroup>,
    admit: Charge,
    active: Option<(usize, Compiled)>,
    done: bool,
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

    fn batch_from_row(
        &mut self,
        item: &IndexedItem,
        scan: &EventsScan,
        admit: &mut Charge,
    ) -> Result<Option<RecordBatch>> {
        records_from_row(
            &self.records,
            item.block,
            item.row.as_ref(),
            Some(&item.witnesses),
            admit,
            |records, window| self.decoding.block(scan, records, window),
        )
    }
}

fn refill_indexed_queue(
    state: &mut IndexedCursor,
    scan: &EventsScan,
    control: Option<&StatementControl>,
) -> Result<()> {
    let input = &scan.input;
    let mut pending: Vec<PendingGroup> = Vec::new();
    let mut target_run: Option<usize> = None;
    if let Some(group) = state.peeked.take() {
        target_run = Some(group.run_at);
        pending.push(group);
    }
    // Bound: collects at most `INDEXED_PAIR_BATCH_LEN` groups of one run from the finite cursor.
    while pending.len() < INDEXED_PAIR_BATCH_LEN {
        let Some(lookup::Group { block, rows }) =
            state.cursor.next_group(|row, prefix| witness(&input.reader, row, prefix))?
        else {
            break;
        };
        let run_at = input.reader.runs().partition_point(|run| *run.blocks().end() < block);
        if input.reader.run(block).is_none() {
            return Err(DataFusionError::Internal(format!(
                "missing prepared event run for block {block}"
            )));
        }
        let group = PendingGroup { run_at, block, witnesses: Vec::from(rows) };
        if let Some(expected_run) = target_run
            && run_at != expected_run
        {
            state.peeked = Some(group);
            break;
        }
        target_run = Some(run_at);
        pending.push(group);
    }
    let Some(run_at) = target_run else { return Ok(()) };
    let run = input.reader.runs().get(run_at).expect("run index names a prepared event run");
    if state.active.as_ref().is_none_or(|(index, _)| *index != run_at) {
        state.active = None;
        state.active = Some((run_at, scan.compile(run, &mut state.admit)?));
    }
    let first_block = pending.first().expect("a target run has a group").block;
    let pairs: Vec<_> =
        pending.iter().map(|group| (Some(run.name.prefix.as_slice()), group.block)).collect();
    let mut scratch = state.admit.split(0);
    let rows = history::as_of_pairs(
        &input.reader.view,
        &input.reader.head,
        &run.source(),
        &pairs,
        Provenance::Reported,
        &mut scratch,
        control,
    )
    .map_err(|failure| failure.context(format!("events at block {first_block}")))?;
    // reason: `as_of_pairs` returns one slot per submitted `(key, block)` pair in order.
    for (group, row) in pending.into_iter().zip(rows) {
        state.queue.push_back(IndexedItem { block: group.block, witnesses: group.witnesses, row });
    }
    Ok(())
}

fn next_indexed_batch(
    state: &mut IndexedCursor,
    scan: &EventsScan,
    control: Option<&StatementControl>,
) -> Result<Option<RecordBatch>> {
    // Bound: each pass consumes one queued group or refills from the finite cursor until a batch emits.
    loop {
        if state.queue.is_empty() {
            refill_indexed_queue(state, scan, control)?;
        }
        let Some(item) = state.queue.pop_front() else { return Ok(None) };
        let (_, run) = state.active.as_mut().expect("queued groups belong to the active run");
        if let Some(batch) = run.batch_from_row(&item, scan, &mut state.admit)? {
            return Ok(Some(batch));
        }
    }
}

fn witness(
    reader: &Reader,
    row: &shukuzo_store::file::Row,
    prefix: &[u8],
) -> Result<(u32, Witness)> {
    let (entry, suffix) = lookup::source(row, prefix)?;
    let Some((tags, mut rest)) = suffix.split_first_chunk::<2>() else {
        return Err(mismatch(row.block, 0));
    };
    let index = Compact::<u32>::decode(&mut rest).map_err(error::external("event ordinal"))?.0;
    let source = reader.run(row.block).map(Run::source);
    let present = shukuzo_store::file::storage(row.payload())
        .map_err(error::external("event posting"))?
        .is_some();
    if !rest.is_empty() || source != Some(entry) || !present {
        return Err(mismatch(row.block, index));
    }
    Ok((row.block, Witness { index, tags: *tags }))
}

pub(crate) fn event_bytes<'record>(
    keyed: &[bool; PALLET_TAGS_LEN],
    bytes: &'record [u8],
    found: &[ScannedMember],
) -> Result<&'record [u8], StoreError> {
    let event =
        found.iter().find(|member| member.ty() == 0).ok_or(StoreError::UnsupportedEventShape)?;
    let encoded = bytes.get(event.range().clone()).ok_or(StoreError::UnsupportedEventShape)?;
    let [pallet, _arm] = encoded.first_chunk::<2>().ok_or(StoreError::UnsupportedEventShape)?;
    if !keyed.get(usize::from(*pallet)).copied().unwrap_or(false) {
        return Err(StoreError::UnsupportedEventShape);
    }
    Ok(encoded)
}

fn alignment_error(error: AlignmentError) -> StoreError {
    match error {
        AlignmentError::Memory(error) => StoreError::from(error),
        AlignmentError::Decode(error) => StoreError::from(error).reservation(),
        AlignmentError::Schema(error) => StoreError::from(error),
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

fn keep<T>(items: &mut Vec<T>, item: T, charge: &mut Charge) -> Result<(), StoreError> {
    if items.len() == items.capacity() {
        charge.reserve(items, items.capacity().max(1))?;
    }
    items.push(item);
    Ok(())
}

/// The refusal of an index posting for event `index` of `block` that the block's events do not
/// hold: the index disagrees with the history it derives from.
fn mismatch(block: u32, index: u32) -> DataFusionError {
    at_record(block, index)(StoreError::RecordMismatch)
}

pub(crate) fn at_block(block: u32) -> impl FnOnce(StoreError) -> DataFusionError {
    move |error| contextual(error, format!("events at block {block}"))
}

pub(crate) fn at_record(block: u32, index: u32) -> impl FnOnce(StoreError) -> DataFusionError {
    move |error| contextual(error, format!("event {index} at block {block}"))
}

fn contextual(error: StoreError, context: String) -> DataFusionError {
    match error.kind() {
        ErrorKind::Ended | ErrorKind::Exhausted => error::external("events")(error),
        ErrorKind::Backend
        | ErrorKind::Damaged
        | ErrorKind::Newer
        | ErrorKind::Source
        | ErrorKind::Request
        | ErrorKind::Unavailable => error::converted(error).context(context),
    }
}

fn memory(error: shukuzo_core::memory::MemoryError) -> DataFusionError {
    error::external("event rows")(StoreError::from(error))
}
