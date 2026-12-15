use core::num::NonZeroUsize;
use core::ops::{ControlFlow, RangeInclusive};
use std::collections::{BTreeSet, VecDeque};
use std::fmt;
use std::sync::Arc;

use arrow::array::{
    Array as _, ArrayRef, AsArray as _, RecordBatch, RecordBatchOptions, UInt32Array, UInt32Builder,
};
use arrow::compute::SortOptions;
use arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef};
use datafusion::catalog::view::ViewTable;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Column, DataFusionError, Result, ScalarValue};
use datafusion::datasource::provider_as_source;
use datafusion::execution::TaskContext;
use datafusion::functions::core::expr_fn;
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
use shukuzo_core::decode::program::{Program, ScannedMember, Selection};
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::{Entry, Key};
use shukuzo_core::schema::SchemaError;
use shukuzo_core::schema::alignment::{AlignmentError, Declaration, Domain};
use shukuzo_store::availability::Provenance;
use shukuzo_store::code::declared::{Definition, Held, Kind, Resolved, StorageName};
use shukuzo_store::finality::Finalized;
use shukuzo_store::import::{Direction, History, Occurrence};
use shukuzo_store::{ErrorKind, ReadView, StoreError, schema};

use crate::lookup::{self, Prepared};
use crate::relation::{self, Exact};
use crate::session::control::StatementControl;
use crate::tables::{self, Statement};
use crate::{block, calls, error, history, session, status, table};

/// The width of a runtime metadata identity in bytes.
const IDENTITY_BYTES: usize = tables::IDENTITY_LEN;
/// Maximum pallet tag values tracked in an event runtime's direct-event table.
const PALLET_TAGS_LEN: usize = 256;
/// Scratch budget slots per run during event reader preparation.
const REQUIRE_SCRATCH_LEN: usize = 12;
/// Maximum same-run block groups resolved in one batched `AsOf` pair lookup.
const INDEXED_PAIR_BATCH_LEN: usize = 64;
/// Maximum stored event-entry writes pulled per `KeyWrites` cursor delivery.
const KEY_WRITE_BATCH_LEN: usize = 64;
/// Number of leading fixed columns on `events` (`block`, `timestamp`, `index`).
const LEADING_COLUMNS_LEN: usize = 3;
/// Position of the `block` column in `events`.
const BLOCK_COLUMN: usize = 0;
/// Position of the `timestamp` column in `events`.
const TIMESTAMP_COLUMN: usize = 1;
/// Position of the `index` column in `events`.
const INDEX_COLUMN: usize = 2;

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
    allocation: Charge,
}

pub(crate) struct Run {
    blocks: RangeInclusive<u32>,
    identity: [u8; IDENTITY_BYTES],
    storage: Resolved,
    source: Entry,
    scan: Program,
    keyed: [bool; PALLET_TAGS_LEN],
    selected: Selected,
}

const _: () = assert!(
    size_of::<Run>() <= 1024,
    "event runs are stored in a Vec per reader; bound their inline footprint",
);

enum Selected {
    All,
    Arm([u8; 2]),
    Absent,
}

impl Reader {
    pub(crate) fn open(
        statement: &Statement,
        blocks: RangeInclusive<u32>,
        written: &str,
    ) -> Result<Self> {
        let history = statement.captured();
        let mut allocation =
            history::charge(&history, size_of::<Self>()).map_err(error::external("events"))?;
        let mut runs: Vec<Run> = Vec::new();
        if !blocks.is_empty() {
            let declared = error::declared::Rule::Events.read(
                &statement.view,
                &blocks,
                written,
                &mut allocation,
            )?;
            for selected in declared {
                let first = (*selected.blocks.start()).max(*blocks.start());
                let span = first..=(*selected.blocks.end()).min(*blocks.end());
                let outcomes =
                    selected.resolution.expect("the read requires a declared event source");
                let identity = outcomes.identity;
                if let Some(run) = runs.last_mut().filter(|run| {
                    run.identity == identity && run.blocks.end().checked_add(1) == Some(first)
                }) {
                    run.blocks = *run.blocks.start()..=*span.end();
                    continue;
                }
                let source_name =
                    outcomes.event_source().expect("the read requires one event entry");
                let source = Entry::Main(Key::Prefix(source_name.prefix));
                let storage = event_storage(&statement.view, source_name, first, &mut allocation)
                    .map_err(at_block(first))?;
                let last = *span.end();
                let run = Run::compile(span, &identity, source, storage, &mut allocation)
                    .map_err(|failure| run_error(first, last, failure))?;
                keep(&mut runs, run, &mut allocation).map_err(at_block(first))?;
            }
            for run in &runs {
                let first = *run.blocks.start();
                let mut scratch = allocation.split(0);
                scratch
                    .grow(REQUIRE_SCRATCH_LEN * (size_of::<Entry>() + 2 * size_of::<usize>()))
                    .map_err(StoreError::from)
                    .map_err(at_block(first))?;
                history
                    .require(&BTreeSet::from([run.source.clone()]), run.blocks.clone(), None)
                    .map_err(error::external("events"))?;
            }
        }
        Ok(Self {
            view: statement.view.clone(),
            head: statement.tables.head.clone(),
            runs,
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
}

pub(crate) fn records_from_row<R, F: FnOnce(Records<'_>, &mut Charge) -> Result<R>>(
    run: &Run,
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
    run: &'input Run,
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
    run: &'input Run,
    block: u32,
    count: u32,
    input: &'input [u8],
    witnesses: Option<&'input [(u32, Witness)]>,
    source: Charge,
}

impl<'input> Records<'input> {
    pub(crate) fn expected(&self) -> usize {
        match self.witnesses {
            Some(list) => list.len(),
            None => usize::try_from(self.count).unwrap_or(0),
        }
    }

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
    run: &Run,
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

    pub(crate) const fn storage(&self) -> &Resolved {
        &self.storage
    }

    pub(crate) const fn source(&self) -> &Entry {
        &self.source
    }

    fn compile(
        blocks: RangeInclusive<u32>,
        identity: &[u8; IDENTITY_BYTES],
        source: Entry,
        storage: Resolved,
        charge: &mut Charge,
    ) -> Result<Self, StoreError> {
        let (record, direct, _) = storage.event_record()?;
        let keyed = storage.event_keyed()?;
        let field = Arc::new(Field::new("record", DataType::Null, true));
        let scan = Program::reporting(
            &record,
            &Selection::new(field),
            |site| Ok(if core::ptr::eq(site.tree, direct) { Some(0) } else { None }),
            charge,
        )
        .map_err(alignment_error)?;
        Ok(Self {
            blocks,
            identity: *identity,
            storage,
            source,
            scan,
            keyed,
            selected: Selected::All,
        })
    }
}

fn base_schema() -> SchemaRef {
    Arc::new(Schema::new([
        Arc::new(Field::new("block", DataType::UInt32, false)),
        Arc::new(Field::new("event", DataType::UInt32, true)),
    ]))
}

fn schema_of(record: &FieldRef) -> Result<SchemaRef> {
    let DataType::Struct(record_fields) = record.data_type() else {
        return Err(DataFusionError::Internal(String::from("event record is not a struct")));
    };
    let mut fields: Vec<FieldRef> = Vec::with_capacity(2 + record_fields.len());
    fields.push(Arc::new(Field::new("block", DataType::UInt32, false)));
    fields.push(Arc::new(Field::new("index", DataType::UInt32, true)));
    fields.extend(
        record_fields.iter().map(|field| Arc::new(field.as_ref().clone().with_nullable(true))),
    );
    Ok(Arc::new(Schema::new(fields)))
}

pub(crate) fn fields(
    view: &ReadView,
    head: u32,
    arm: Option<&calls::Arm>,
    charge: &mut Charge,
) -> Result<SchemaRef> {
    let mut runs = view.runtime_runs(&(head..=head), charge).map_err(error::external("events"))?;
    let Some(run) = runs.pop() else { return Ok(base_schema()) };
    let Ok(outcomes) = run.resolution else { return Ok(base_schema()) };
    let Some(source) = outcomes.event_source() else { return Ok(base_schema()) };
    let storage = match event_storage(view, source, head, charge) {
        Ok(storage) => storage,
        Err(StoreError::RecordMismatch | StoreError::UnreadDeclaration(_)) => {
            return Ok(base_schema());
        }
        Err(error) => return Err(error::external("events")(error)),
    };
    let (record, _, direct) = match storage.event_record() {
        Ok(record) => record,
        Err(StoreError::UnsupportedEventShape) => return Ok(base_schema()),
        Err(error) => return Err(error::external("events")(error)),
    };
    let declaration =
        Declaration::bound("record", record, charge).map_err(error::external("events"))?;
    let domain = Domain::new_charged(&[declaration], charge).map_err(error::external("events"))?;
    let schema = schema_of(domain.field())?;
    let mut fields = Vec::from(base_schema().fields().as_ref());
    let payload = match arm {
        Some(arm) => arm.field(view, Kind::Event, charge)?,
        None => Arc::new(Field::new("value", DataType::Utf8View, true)),
    };
    for (index, field) in schema.fields().iter().skip(2).enumerate() {
        if index != direct {
            fields.push(Arc::clone(field));
        } else if arm.is_none() {
            fields.extend(
                ["pallet", "name"]
                    .map(|label| Arc::new(Field::new(label, DataType::Utf8View, true))),
            );
        }
    }
    fields.push(payload);
    Ok(table::views(&Arc::new(Schema::new(fields))))
}

fn project(
    statement: &Statement,
    table: EventsTable,
    typed: Option<calls::Runs>,
    entries: BTreeSet<Entry>,
) -> Result<ViewTable> {
    let blocks = table.blocks.clone();
    let run = table.input.reader.runs().last().expect("a non-empty scan has an event run");
    let (_, _, direct) = run.storage().event_record().map_err(error::external("events"))?;
    let offset = match table.mode {
        ScanMode::Ordinary(_) => LEADING_COLUMNS_LEN,
        ScanMode::Indexed(_) => 2,
    };
    let event = table.schema.fields().get(offset + direct).expect("the record includes its event");
    let outer = Expr::Column(Column::new_unqualified(event.name()));
    let pallet = expr_fn::get_field(outer.clone(), "pallet");
    let name = expr_fn::get_field(outer, "name");
    let mut columns = Vec::new();
    for (index, field) in table.schema.fields().iter().enumerate() {
        if index == offset + direct {
            if typed.is_none() {
                columns.extend([pallet.clone().alias("pallet"), name.clone().alias("name")]);
            }
        } else if index == offset - 1 {
            columns.push(logical_expr::col("index").alias("event"));
        } else {
            columns.push(Expr::Column(Column::new_unqualified(field.name())));
        }
    }
    columns.push(calls::event_values(statement, typed, event)?);
    let plan = LogicalPlanBuilder::scan("events", provider_as_source(Arc::new(table)), None)?;
    status::table(statement, plan.project(columns)?.build()?, Some(entries), blocks)
}

/// Ordinary `events`: reads `System.Events` as `Versions(AsOf)` per runtime identity via one seed
/// lookup and one D1 write walk, decoding each stored value once for every block it stays in force.
pub(crate) fn ordinary(
    statement: &Statement,
    blocks: RangeInclusive<u32>,
    arm: Option<&calls::Arm>,
) -> Result<ViewTable> {
    let mut reader = Reader::open(statement, blocks.clone(), "events")?;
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
                run.selected = match runs.indices(*run.blocks.start()) {
                    Some(tags) => Selected::Arm(tags),
                    None => Selected::Absent,
                };
            }
            Some(runs)
        }
        None => None,
    };
    let (record_field, programs, charge) = compile_programs(statement, &mut reader)?;
    let ss58 = crate::ss58::format(statement.tables.store.chain().ss58_format());
    let schema = block::time::fields(&table::views(&schema_of(&record_field)?));
    let entries: BTreeSet<_> = reader.runs().iter().map(|run| run.source().clone()).collect();
    let table = EventsTable {
        input: Arc::new(Input { reader, programs, ss58, charge }),
        mode: ScanMode::Ordinary(statement.captured()),
        schema,
        blocks: blocks.clone(),
    };
    project(statement, table, typed, entries)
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
            error::declared::Rule::Account.read(&statement.view, &blocks, written, &mut charge)?;
    }
    let mut reader = Reader::open(statement, blocks.clone(), written)?;
    let prepared = Prepared::new(statement, entry, Occurrence::Events, value, blocks.clone())?;
    let (record_field, programs, charge) = compile_programs(statement, &mut reader)?;
    let ss58 = crate::ss58::format(statement.tables.store.chain().ss58_format());
    let schema = table::views(&schema_of(&record_field)?);
    let mut entries: BTreeSet<_> = reader.runs().iter().map(|run| run.source().clone()).collect();
    let _ = entries.insert(prepared.entry().clone());
    let table = EventsTable {
        input: Arc::new(Input { reader, programs, ss58, charge }),
        mode: ScanMode::Indexed(Arc::new(prepared)),
        schema,
        blocks: blocks.clone(),
    };
    project(statement, table, None, entries)
}

fn compile_programs(
    statement: &Statement,
    reader: &mut Reader,
) -> Result<(FieldRef, Vec<Program>, Charge)> {
    let mut charge = reader.allocation.split(0);
    let mut declarations = Vec::new();
    charge.reserve(&mut declarations, reader.runs().len()).map_err(memory)?;
    for run in reader.runs() {
        let (record, _, _) = run.storage().event_record().map_err(error::external("events"))?;
        let declaration =
            Declaration::bound("record", record, &mut charge).map_err(error::external("events"))?;
        declarations.push(declaration);
    }
    let domain =
        Domain::new_charged(&declarations, &mut charge).map_err(error::external("events"))?;
    let ss58 = crate::ss58::format(statement.tables.store.chain().ss58_format());
    let selection = domain.selection().with_ss58(ss58);
    let mut programs = Vec::new();
    charge.reserve(&mut programs, reader.runs().len()).map_err(memory)?;
    for run in reader.runs() {
        let (record, _, _) = run.storage().event_record().map_err(error::external("events"))?;
        let program = Program::declared(&record, &selection, &mut charge)
            .map_err(error::external("events"))?;
        programs.push(program);
    }
    let (record_field, owner) = domain.field_with_owner();
    statement.retain_field(owner);
    Ok((record_field, programs, charge))
}

struct Input {
    reader: Reader,
    programs: Vec<Program>,
    ss58: Option<shukuzo_core::ss58::Format>,
    charge: Charge,
}

#[derive(Clone)]
enum ScanMode {
    Ordinary(Arc<History>),
    Indexed(Arc<Prepared>),
}

struct EventsTable {
    input: Arc<Input>,
    mode: ScanMode,
    schema: SchemaRef,
    blocks: RangeInclusive<u32>,
}

impl fmt::Debug for EventsTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EventsTable").field("blocks", &self.blocks).finish()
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
        if matches!(self.mode, ScanMode::Indexed(_)) {
            return Ok(vec![TableProviderFilterPushDown::Unsupported; filters.len()]);
        }
        let mut pushdown = Vec::with_capacity(filters.len());
        for filter in filters {
            let exact = match relation::block_span(filter, "block", session::STATEMENT) {
                Some((_, exact)) => Some(exact),
                None => {
                    relation::span(filter, "timestamp", block::time::literal, session::STATEMENT)
                        .map(|(_, exact)| exact)
                }
            };
            pushdown.push(match exact {
                Some(Exact::Yes) => TableProviderFilterPushDown::Exact,
                Some(Exact::Hull) => TableProviderFilterPushDown::Inexact,
                None => TableProviderFilterPushDown::Unsupported,
            });
        }
        Ok(pushdown)
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let columns: Vec<usize> = match projection {
            Some(columns) => columns.clone(),
            None => (0..self.schema.fields().len()).collect(),
        };
        let projected_schema = Arc::new(self.schema.project(&columns)?);
        let selected = match &self.mode {
            ScanMode::Ordinary(_) => narrow_event_blocks(
                &self.input.reader.view,
                self.blocks.clone(),
                &columns,
                filters,
            )?,
            ScanMode::Indexed(_) => self.blocks.clone(),
        };
        if selected.is_empty() {
            return Ok(Arc::new(EmptyExec::new(projected_schema)));
        }
        let properties = match &self.mode {
            ScanMode::Ordinary(_) => properties(&projected_schema, &columns, Direction::Forward),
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
            full_schema: Arc::clone(&self.schema),
            projected_schema,
            projection: columns,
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
    projection: &[usize],
    filters: &[Expr],
) -> Result<RangeInclusive<u32>> {
    for filter in filters {
        if let Some(bounded) = block::narrowed_bounds(filter, "block", selected.clone()) {
            selected = bounded;
        }
    }
    let has_time_filter = filters.iter().any(|filter| {
        relation::span(filter, "timestamp", block::time::literal, session::STATEMENT).is_some()
    });
    if projection.contains(&TIMESTAMP_COLUMN) || has_time_filter {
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

fn properties(
    projected_schema: &SchemaRef,
    projection: &[usize],
    direction: Direction,
) -> Arc<PlanProperties> {
    let mut equivalence = EquivalenceProperties::new(Arc::clone(projected_schema));
    if let Some(block_pos) = projection.iter().position(|&col| col == BLOCK_COLUMN) {
        let descending = direction == Direction::Reverse;
        let block_sort = PhysicalSortExpr::new(
            Arc::new(expressions::Column::new("block", block_pos)),
            SortOptions::new(descending, false),
        );
        let mut ordering = vec![block_sort];
        if let Some(index_pos) = projection.iter().position(|&col| col == INDEX_COLUMN) {
            ordering.push(PhysicalSortExpr::new(
                Arc::new(expressions::Column::new("index", index_pos)),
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
    full_schema: SchemaRef,
    projected_schema: SchemaRef,
    projection: Vec<usize>,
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
        _function: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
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
                        .is_some_and(|col| col.name() == "index")
                        && !second.options.descending
                }));
        let mut updated = self.clone();
        updated.direction = direction;
        updated.properties = properties(&updated.projected_schema, &updated.projection, direction);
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
    pub(crate) fn describe(&self) -> String {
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
        if self.projection.is_empty() {
            detail.push_str(", no column decoded");
        }
        detail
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
        table::stream("event rows", Arc::clone(&self.projected_schema), context, move |_| {
            let mut admit = scan
                .input
                .charge
                .budget()
                .ok_or(StoreError::MissingAdmission)
                .and_then(|budget| budget.charge(0).map_err(StoreError::from))
                .map_err(error::external("events"))?;
            let errors = if scan.input.programs.iter().any(Program::uses_errors) {
                Some(crate::errors::Errors::new(
                    scan.input.reader.view.clone(),
                    scan.input.ss58,
                    crate::errors::ResolutionPoint::Execution,
                    admit.split(0),
                ))
            } else {
                None
            };
            let mut stream = EventsStream::open(scan, pool, control, batch_size, admit, errors);
            Ok(core::iter::from_fn(move || stream.next_result()))
        })
    }

    fn execute_indexed(
        &self,
        indexed: Arc<Prepared>,
        context: Arc<TaskContext>,
        control: Option<Arc<StatementControl>>,
    ) -> SendableRecordBatchStream {
        let input = Arc::clone(&self.input);
        let full_schema = Arc::clone(&self.full_schema);
        let projected_schema = Arc::clone(&self.projected_schema);
        let projection = self.projection.clone();
        let mut remaining = self.limit;
        let cursor_control = control.clone();
        table::stream("indexed event rows", Arc::clone(&projected_schema), context, move |_| {
            let cursor = indexed.grouped::<Witness>(None, Direction::Forward, cursor_control)?;
            let mut admit = input
                .charge
                .budget()
                .ok_or(StoreError::MissingAdmission)
                .and_then(|budget| budget.charge(0).map_err(StoreError::from))
                .map_err(error::external("events"))?;
            let errors = if input.programs.iter().any(Program::uses_errors) {
                Some(crate::errors::Errors::new(
                    input.reader.view.clone(),
                    input.ss58,
                    crate::errors::ResolutionPoint::Execution,
                    admit.split(0),
                ))
            } else {
                None
            };
            let mut state = IndexedCursor {
                cursor,
                queue: VecDeque::new(),
                peeked: None,
                admit,
                errors,
                done: false,
            };
            Ok(core::iter::from_fn(move || {
                poll_indexed_batch(
                    &mut state,
                    &mut remaining,
                    &input,
                    &full_schema,
                    &projection,
                    control.as_deref(),
                )
            }))
        })
    }
}

fn poll_indexed_batch(
    state: &mut IndexedCursor,
    remaining: &mut Option<usize>,
    input: &Arc<Input>,
    full_schema: &SchemaRef,
    projection: &[usize],
    control: Option<&StatementControl>,
) -> Option<Result<RecordBatch>> {
    if state.done || *remaining == Some(0) {
        return None;
    }
    let batch = match next_indexed_batch(state, input, full_schema, control) {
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
    let projected = match batch.project(projection) {
        Ok(projected) => projected,
        Err(error) => {
            state.done = true;
            return Some(Err(DataFusionError::from(error)));
        }
    };
    let rows = projected.num_rows();
    let sliced = match remaining {
        Some(left) => {
            let take = (*left).min(rows);
            *left -= take;
            if take == rows { projected } else { projected.slice(0, take) }
        }
        None => projected,
    };
    Some(Ok(sliced))
}

/// Whether record payload fields are decoded or only validated for ordinals/counts.
#[derive(Clone, Copy, PartialEq, Eq)]
enum FieldsMode {
    Decode,
    Skip,
}

/// One decoded block's event columns reused without re-decoding across consecutive equal blocks.
struct DecodedBlock {
    count: usize,
    indices: ArrayRef,
    record_columns: Vec<ArrayRef>,
    charge: Charge,
}

/// One run of consecutive blocks sharing the same stored `System.Events` value.
struct ValueSpan {
    run_index: usize,
    span: RangeInclusive<u32>,
    value: Option<Vec<u8>>,
    hold: Charge,
}

/// Emits one decoded block's events for every consecutive block in `next_block..=last_block`.
struct PendingRepeat {
    decoded: DecodedBlock,
    next_block: u32,
    remaining_blocks: u32,
    direction: Direction,
}

/// Active state for walking one runtime identity `Run` over `span`.
struct ActiveRun {
    run_index: usize,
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
    errors: Option<crate::errors::Errors>,
    fields_mode: FieldsMode,
    run_queue: VecDeque<usize>,
    active_run: Option<ActiveRun>,
    singles: Vec<(u32, Vec<u8>)>,
    singles_charge: Charge,
    singles_bytes: usize,
    singles_events: usize,
    singles_run: Option<usize>,
    repeat: Option<PendingRepeat>,
    remaining_limit: Option<usize>,
    done: bool,
}

impl EventsStream {
    fn open(
        scan: EventsScan,
        pool: Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
        control: Option<Arc<StatementControl>>,
        batch_size: NonZeroUsize,
        mut admit: Charge,
        errors: Option<crate::errors::Errors>,
    ) -> Self {
        let mut run_queue = VecDeque::new();
        for (index, run) in scan.input.reader.runs().iter().enumerate() {
            if crate::preparation::overlap(run.blocks().clone(), &scan.blocks).is_some() {
                run_queue.push_back(index);
            }
        }
        if scan.direction == Direction::Reverse {
            run_queue.make_contiguous().reverse();
        }
        let fields_mode = if scan.projection.iter().any(|&col| col >= LEADING_COLUMNS_LEN) {
            FieldsMode::Decode
        } else {
            FieldsMode::Skip
        };
        let row_limit = schema::batch_rows(&scan.projected_schema).min(batch_size.get());
        let batch_rows = NonZeroUsize::new(row_limit).unwrap_or(NonZeroUsize::MIN);
        let remaining_limit = scan.limit;
        let singles_charge = admit.split(0);
        Self {
            scan,
            pool,
            control,
            batch_rows,
            admit,
            errors,
            fields_mode,
            run_queue,
            active_run: None,
            singles: Vec::new(),
            singles_charge,
            singles_bytes: 0,
            singles_events: 0,
            singles_run: None,
            repeat: None,
            remaining_limit,
            done: false,
        }
    }

    fn next_result(&mut self) -> Option<Result<RecordBatch>> {
        if self.done || self.remaining_limit == Some(0) {
            self.done = true;
            return None;
        }
        match self.next_batch() {
            Ok(Some(batch)) => Some(Ok(self.apply_limit(batch))),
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

    fn apply_limit(&mut self, batch: RecordBatch) -> RecordBatch {
        let Some(remaining) = &mut self.remaining_limit else { return batch };
        let take = (*remaining).min(batch.num_rows());
        *remaining -= take;
        if take == batch.num_rows() { batch } else { batch.slice(0, take) }
    }

    fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        // Bound: each pass emits one pending batch/repeat or advances across finite runs and writes.
        loop {
            if let Some(batch) = self.emit_repeat()? {
                return Ok(Some(batch));
            }
            if self.singles_ready()
                && let Some(batch) = self.flush_singles()?
            {
                return Ok(Some(batch));
            }
            let next_span = self.next_value_span()?;
            if let Some(span) = next_span {
                if let Some(batch) = self.consume_value_span(span)? {
                    return Ok(Some(batch));
                }
                continue;
            }
            if let Some(batch) = self.flush_singles()? {
                return Ok(Some(batch));
            }
            return Ok(None);
        }
    }

    fn singles_ready(&self) -> bool {
        !self.singles.is_empty()
            && (self.singles_bytes >= table::BATCH_BYTES
                || self.singles_events >= self.batch_rows.get())
    }

    fn emit_repeat(&mut self) -> Result<Option<RecordBatch>> {
        let Some(repeat) = self.repeat.as_mut() else { return Ok(None) };
        let block = repeat.next_block;
        repeat.remaining_blocks -= 1;
        let finished = repeat.remaining_blocks == 0;
        if !finished {
            repeat.next_block = match repeat.direction {
                Direction::Forward => block + 1,
                Direction::Reverse => block - 1,
            };
        }
        let batch = assemble_repeated_batch(block, &repeat.decoded, &self.scan, &mut self.admit)?;
        if finished && let Some(done) = self.repeat.take() {
            drop(done.decoded.charge);
        }
        Ok(Some(batch))
    }

    fn consume_value_span(&mut self, value_span: ValueSpan) -> Result<Option<RecordBatch>> {
        let ValueSpan { run_index, span, value, hold } = value_span;
        let Some(bytes) = value else {
            drop(hold);
            return Ok(None);
        };
        let first = *span.start();
        let last = *span.end();
        if first == last {
            let flushed = if self.singles_run.is_some_and(|open| open != run_index) {
                self.flush_singles()?
            } else {
                None
            };
            let count = peek_event_count(first, &bytes)?;
            drop(hold);
            self.singles_charge.grow(size_of::<(u32, Vec<u8>)>() + bytes.len()).map_err(memory)?;
            self.singles_run = Some(run_index);
            self.singles_bytes = self.singles_bytes.saturating_add(bytes.len());
            self.singles_events =
                self.singles_events.saturating_add(usize::try_from(count).unwrap_or(0));
            self.singles.push((first, bytes));
            return Ok(flushed);
        }
        let flushed = self.flush_singles()?;
        let decoded = self.decode_single_value(run_index, first, &bytes)?;
        drop(hold);
        if decoded.count > 0 {
            let block_count = last - first + 1;
            let next_block = match self.scan.direction {
                Direction::Forward => first,
                Direction::Reverse => last,
            };
            self.repeat = Some(PendingRepeat {
                decoded,
                next_block,
                remaining_blocks: block_count,
                direction: self.scan.direction,
            });
        }
        Ok(flushed)
    }

    fn flush_singles(&mut self) -> Result<Option<RecordBatch>> {
        if self.singles.is_empty() {
            return Ok(None);
        }
        let run_index = self.singles_run.take().expect("pending singles record their run");
        let items = core::mem::take(&mut self.singles);
        let held = core::mem::replace(&mut self.singles_charge, self.admit.split(0));
        self.singles_bytes = 0;
        self.singles_events = 0;
        let batch = decode_singles_batch(
            &self.scan,
            run_index,
            &items,
            self.fields_mode,
            self.errors.as_mut(),
            &mut self.admit,
        )?;
        drop(items);
        drop(held);
        Ok(batch)
    }

    fn decode_single_value(
        &mut self,
        run_index: usize,
        block: u32,
        bytes: &[u8],
    ) -> Result<DecodedBlock> {
        let run = self
            .scan
            .input
            .reader
            .runs()
            .get(run_index)
            .expect("active run index names a prepared event run");
        let program = self
            .scan
            .input
            .programs
            .get(run_index)
            .expect("active run index names a compiled event program");
        let mut charge = self.admit.split(0);
        let (indices, record_array) =
            open_records(run, block, Some(bytes), None, &mut charge, |records, inner| {
                decode_records(
                    program,
                    block,
                    records,
                    self.fields_mode,
                    self.errors.as_mut(),
                    inner,
                )
            })?;
        let count = indices.len();
        let record_columns = match record_array {
            Some(array) => cast_record_columns(
                array.as_struct(),
                &self.scan.full_schema,
                LEADING_COLUMNS_LEN,
                &mut charge,
            )?,
            None => Vec::new(),
        };
        Ok(DecodedBlock { count, indices: Arc::new(indices), record_columns, charge })
    }

    fn next_value_span(&mut self) -> Result<Option<ValueSpan>> {
        let write_bound = NonZeroUsize::new(KEY_WRITE_BATCH_LEN)
            .expect("KEY_WRITE_BATCH_LEN is a positive constant");
        // Bound: each pass opens or advances one finite run until a value span is emitted or all runs end.
        loop {
            if self.active_run.is_none() {
                let Some(run_index) = self.run_queue.pop_front() else { return Ok(None) };
                self.active_run = Some(self.open_run(run_index)?);
            }
            let Some(active) = self.active_run.as_mut() else { return Ok(None) };
            let next_write = pop_next_write(active, write_bound, &mut self.admit)?;
            let run_index = active.run_index;
            let first = *active.span.start();
            let last = *active.span.end();
            let emitted = match self.scan.direction {
                Direction::Forward => self.step_forward_span(run_index, last, next_write)?,
                Direction::Reverse => self.step_reverse_span(run_index, first, next_write)?,
            };
            if let Some(span) = emitted {
                return Ok(Some(span));
            }
        }
    }

    fn step_forward_span(
        &mut self,
        run_index: usize,
        last: u32,
        next_write: Option<history::KeyWrite>,
    ) -> Result<Option<ValueSpan>> {
        let Some(active) = self.active_run.as_mut() else { return Ok(None) };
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
                        run_index,
                        span: start..=(write_block - 1),
                        value: prev_bytes,
                        hold: prev_hold,
                    }));
                }
                Ok(None)
            }
            None => {
                let final_span = active.forward_active.take();
                self.active_run = None;
                Ok(final_span.filter(|(start, _, _)| *start <= last).map(|(start, bytes, hold)| {
                    ValueSpan { run_index, span: start..=last, value: bytes, hold }
                }))
            }
        }
    }

    fn step_reverse_span(
        &mut self,
        run_index: usize,
        first: u32,
        next_write: Option<history::KeyWrite>,
    ) -> Result<Option<ValueSpan>> {
        let Some(active) = self.active_run.as_mut() else { return Ok(None) };
        match next_write {
            Some(history::KeyWrite { block: write_block, bytes }) => {
                let Some(end) = active.reverse_end else { return Ok(None) };
                active.reverse_end =
                    write_block.checked_sub(1).filter(|&previous| previous >= first);
                if write_block <= end {
                    let hold = charge_optional_bytes(&mut self.admit, bytes.as_deref())?;
                    return Ok(Some(ValueSpan {
                        run_index,
                        span: write_block..=end,
                        value: bytes,
                        hold,
                    }));
                }
            }
            None => {
                let remaining_end = active.reverse_end.take();
                self.active_run = None;
                if let Some(end) = remaining_end
                    && first <= end
                {
                    let (seed, hold) = self.seed_at(run_index, first)?;
                    return Ok(Some(ValueSpan { run_index, span: first..=end, value: seed, hold }));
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
        let Entry::Main(prefix) = run.source() else { return Err(missing(*span.start())) };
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
                entry: run.source().clone(),
                key: prefix.bytes(),
                blocks: &after_first,
                direction: self.scan.direction,
            },
            &self.pool,
            self.control.clone(),
        )?;
        let (forward_active, reverse_end) = match self.scan.direction {
            Direction::Forward => {
                let (seed, hold) = self.seed_at(run_index, first)?;
                (Some((first, seed, hold)), None)
            }
            Direction::Reverse => (None, Some(last)),
        };
        Ok(ActiveRun {
            run_index,
            span,
            writes,
            write_buffer: VecDeque::new(),
            buffer_charge: self.admit.split(0),
            forward_active,
            reverse_end,
            finished: false,
        })
    }

    fn seed_at(&mut self, run_index: usize, block: u32) -> Result<(Option<Vec<u8>>, Charge)> {
        let run = self
            .scan
            .input
            .reader
            .runs()
            .get(run_index)
            .expect("run index names a prepared event run");
        let Entry::Main(prefix) = run.source() else { return Err(missing(block)) };
        let mut scratch = self.admit.split(0);
        let mut rows = history::as_of_pairs(
            self.scan.input.reader.view(),
            self.scan.input.reader.head(),
            run.source(),
            &[(prefix.bytes(), block)],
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
    if active.finished {
        return Ok(None);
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

fn decode_singles_batch(
    scan: &EventsScan,
    run_index: usize,
    items: &[(u32, Vec<u8>)],
    fields_mode: FieldsMode,
    errors: Option<&mut crate::errors::Errors>,
    admit: &mut Charge,
) -> Result<Option<RecordBatch>> {
    let run =
        scan.input.reader.runs().get(run_index).expect("run index names a prepared event run");
    let program =
        scan.input.programs.get(run_index).expect("run index names a compiled event program");
    let mut window = admit.split(0);
    let total_events = singles_count(items)?;
    let decoder = if fields_mode == FieldsMode::Decode {
        Some(program.decoder(total_events, &mut window).map_err(error::external("events"))?)
    } else {
        None
    };
    let mut builders = SinglesBuilders {
        decoder,
        errors,
        blocks: Vec::with_capacity(total_events),
        indices: UInt32Builder::with_capacity(total_events),
    };
    for (block, bytes) in items {
        append_single_block(run, *block, bytes, &mut builders, &mut window)?;
    }
    let row_count = builders.blocks.len();
    if row_count == 0 {
        return Ok(None);
    }
    let record_columns = match builders.decoder {
        Some(open) => {
            let decoded = open.finish(&mut window).map_err(error::external("events"))?;
            cast_record_columns(
                decoded.value().as_struct(),
                &scan.full_schema,
                LEADING_COLUMNS_LEN,
                &mut window,
            )?
        }
        None => Vec::new(),
    };
    let index_array: ArrayRef = Arc::new(builders.indices.finish());
    let batch = assemble_projected_batch(
        row_count,
        &builders.blocks,
        &index_array,
        &record_columns,
        scan,
        &mut window,
    )?;
    schema::output::owned(batch, window).map_err(error::external("events")).map(Some)
}

fn singles_count(items: &[(u32, Vec<u8>)]) -> Result<usize> {
    let mut total_events: usize = 0;
    for (block, bytes) in items {
        let count = peek_event_count(*block, bytes)?;
        total_events = total_events.saturating_add(usize::try_from(count).unwrap_or(0));
    }
    Ok(total_events)
}

struct SinglesBuilders<'program, 'input, 'errors> {
    decoder: Option<shukuzo_core::decode::program::Decoder<'program, 'input>>,
    errors: Option<&'errors mut crate::errors::Errors>,
    blocks: Vec<u32>,
    indices: UInt32Builder,
}

fn append_decoded_record<'input>(
    builders: &mut SinglesBuilders<'_, 'input, '_>,
    block: u32,
    bytes: &'input [u8],
    charge: &mut Charge,
) -> Result<()> {
    let Some(current) = builders.decoder.take() else { return Ok(()) };
    let resolver = builders.errors.as_deref_mut().map(|errors| (block, errors.as_resolver()));
    let (next, remaining) =
        current.append_with(bytes, resolver, charge).map_err(error::external("events"))?;
    if !remaining.is_empty() {
        return Err(DataFusionError::Internal(String::from("validated event record left input")));
    }
    builders.decoder = Some(next);
    Ok(())
}

fn append_single_block<'input>(
    run: &'input Run,
    block: u32,
    bytes: &'input [u8],
    builders: &mut SinglesBuilders<'_, 'input, '_>,
    window: &mut Charge,
) -> Result<()> {
    open_records(run, block, Some(bytes), None, window, |records, charge| {
        records.walk(|record: Record<'input>| {
            append_decoded_record(builders, block, record.bytes, charge)?;
            charge.grow(2 * size_of::<u32>()).map_err(memory)?;
            builders.blocks.push(block);
            builders.indices.append_value(record.index);
            Ok(())
        })
    })
}

fn assemble_repeated_batch(
    block: u32,
    decoded: &DecodedBlock,
    scan: &EventsScan,
    admit: &mut Charge,
) -> Result<RecordBatch> {
    let mut window = admit.split(0);
    let blocks = vec![block; decoded.count];
    window.grow(decoded.count.saturating_mul(size_of::<u32>())).map_err(memory)?;
    let batch = assemble_projected_batch(
        decoded.count,
        &blocks,
        &decoded.indices,
        &decoded.record_columns,
        scan,
        &mut window,
    )?;
    schema::output::owned(batch, window).map_err(error::external("events"))
}

fn assemble_projected_batch(
    row_count: usize,
    blocks: &[u32],
    indices: &ArrayRef,
    record_columns: &[ArrayRef],
    scan: &EventsScan,
    window: &mut Charge,
) -> Result<RecordBatch> {
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(scan.projection.len());
    for &slot in &scan.projection {
        let column: ArrayRef = match slot {
            BLOCK_COLUMN => Arc::new(UInt32Array::from(Vec::from(blocks))),
            TIMESTAMP_COLUMN => {
                history::timestamp_column(Some(&scan.input.reader.view), blocks, window)?
            }
            INDEX_COLUMN => Arc::clone(indices),
            field_index => {
                let offset = field_index - LEADING_COLUMNS_LEN;
                Arc::clone(
                    record_columns
                        .get(offset)
                        .expect("decoded record holds every projected event field"),
                )
            }
        };
        columns.push(column);
    }
    Ok(RecordBatch::try_new_with_options(
        Arc::clone(&scan.projected_schema),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(row_count)),
    )?)
}

fn cast_record_columns(
    record_array: &arrow::array::StructArray,
    schema: &SchemaRef,
    column_offset: usize,
    charge: &mut Charge,
) -> Result<Vec<ArrayRef>> {
    let mut columns = Vec::with_capacity(record_array.num_columns());
    for (position, column) in record_array.columns().iter().enumerate() {
        let target = schema.field(column_offset + position);
        let column = if column.data_type() == target.data_type() {
            Arc::clone(column)
        } else {
            let bytes = schema::view_bytes(column.as_ref()).map_err(error::external("events"))?;
            charge.grow(bytes).map_err(memory)?;
            arrow::compute::cast(column, target.data_type())?
        };
        columns.push(column);
    }
    Ok(columns)
}

struct IndexedItem {
    run_at: usize,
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
    errors: Option<crate::errors::Errors>,
    done: bool,
}

impl Input {
    fn batch_from_row(
        &self,
        item: &IndexedItem,
        schema: &SchemaRef,
        admit: &mut Charge,
        errors: Option<&mut crate::errors::Errors>,
    ) -> Result<Option<RecordBatch>> {
        let block = item.block;
        let Some(run) = self.reader.runs().get(item.run_at) else {
            return Err(DataFusionError::Internal(format!(
                "missing prepared event run for block {block}"
            )));
        };
        let Some(program) = self.programs.get(item.run_at) else {
            return Err(DataFusionError::Internal(String::from("missing event record program")));
        };
        let mut scratch = admit.split(0);
        let (indices, decoded) = records_from_row(
            run,
            block,
            item.row.as_ref(),
            Some(&item.witnesses),
            &mut scratch,
            |records, charge| {
                decode_records(program, block, records, FieldsMode::Decode, errors, charge)
            },
        )?;
        let Some(decoded) = decoded else { return Ok(None) };
        if indices.is_empty() {
            return Ok(None);
        }
        assemble_indexed_batch(block, schema, indices, decoded.as_struct(), &mut scratch).map(Some)
    }
}

fn decode_records(
    program: &Program,
    block: u32,
    records: Records<'_>,
    fields_mode: FieldsMode,
    mut errors: Option<&mut crate::errors::Errors>,
    charge: &mut Charge,
) -> Result<(UInt32Array, Option<ArrayRef>)> {
    let expected = records.expected();
    let mut decoder = if fields_mode == FieldsMode::Decode {
        Some(program.decoder(expected, charge).map_err(error::external("events"))?)
    } else {
        None
    };
    let mut indices = UInt32Builder::with_capacity(expected);
    records.walk(|record: Record<'_>| {
        if let Some(current) = decoder.take() {
            let resolver = errors.as_deref_mut().map(|errors| (block, errors.as_resolver()));
            let (next, remaining) = current
                .append_with(record.bytes, resolver, charge)
                .map_err(error::external("events"))?;
            if !remaining.is_empty() {
                return Err(DataFusionError::Internal(String::from(
                    "validated event record left input",
                )));
            }
            decoder = Some(next);
        }
        charge.grow(size_of::<u32>()).map_err(memory)?;
        indices.append_value(record.index);
        Ok(())
    })?;
    let indices = indices.finish();
    let decoded = match decoder {
        Some(open) if !indices.is_empty() => {
            Some(Arc::clone(open.finish(charge).map_err(error::external("events"))?.value()))
        }
        Some(_) | None => None,
    };
    Ok((indices, decoded))
}

fn assemble_indexed_batch(
    block: u32,
    schema: &SchemaRef,
    indices: UInt32Array,
    record_array: &arrow::array::StructArray,
    scratch: &mut Charge,
) -> Result<RecordBatch> {
    let len = indices.len();
    scratch.grow(len * size_of::<u32>()).map_err(memory)?;
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(2 + record_array.num_columns());
    columns.push(Arc::new(UInt32Array::from(vec![block; len])));
    columns.push(Arc::new(indices));
    columns.extend(cast_record_columns(record_array, schema, 2, scratch)?);
    Ok(RecordBatch::try_new(Arc::clone(schema), columns)?)
}

fn refill_indexed_queue(
    state: &mut IndexedCursor,
    input: &Input,
    control: Option<&StatementControl>,
) -> Result<()> {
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
    let first_block = match pending.first() {
        Some(group) => group.block,
        None => 0,
    };
    let Entry::Main(prefix) = run.source() else { return Err(missing(first_block)) };
    let pairs: Vec<(&[u8], u32)> =
        pending.iter().map(|group| (prefix.bytes(), group.block)).collect();
    let mut scratch = state.admit.split(0);
    let rows = history::as_of_pairs(
        &input.reader.view,
        &input.reader.head,
        run.source(),
        &pairs,
        Provenance::Reported,
        &mut scratch,
        control,
    )
    .map_err(|failure| failure.context(format!("events at block {first_block}")))?;
    // reason: `as_of_pairs` returns one slot per submitted `(key, block)` pair in order.
    for (group, row) in pending.into_iter().zip(rows) {
        state.queue.push_back(IndexedItem {
            run_at: group.run_at,
            block: group.block,
            witnesses: group.witnesses,
            row,
        });
    }
    Ok(())
}

fn next_indexed_batch(
    state: &mut IndexedCursor,
    input: &Input,
    schema: &SchemaRef,
    control: Option<&StatementControl>,
) -> Result<Option<RecordBatch>> {
    // Bound: each pass consumes one queued group or refills from the finite cursor until a batch emits.
    loop {
        if state.queue.is_empty() {
            refill_indexed_queue(state, input, control)?;
        }
        let Some(item) = state.queue.pop_front() else { return Ok(None) };
        if let Some(batch) =
            input.batch_from_row(&item, schema, &mut state.admit, state.errors.as_mut())?
        {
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
    if !rest.is_empty() || source != Some(&entry) || !present {
        return Err(mismatch(row.block, index));
    }
    Ok((row.block, Witness { index, tags: *tags }))
}

fn event_storage(
    view: &ReadView,
    source: &StorageName,
    block: u32,
    charge: &mut Charge,
) -> Result<Resolved, StoreError> {
    let (state, _) = shukuzo_store::code::state(block);
    let mut rows = view.declarations(Kind::Storage, &source.pallet, &source.name, state, charge)?;
    match rows.pop() {
        Some((_, Held::Typed { declared: Some((storage, _)), retained: _ }))
            if matches!(
                storage.definition.as_ref(),
                Definition::Storage { prefix, entry: _ } if *prefix == source.prefix
            ) =>
        {
            Ok(storage)
        }
        Some((_, Held::Unread(reason))) => {
            Err(StoreError::UnreadDeclaration(Box::new((*reason).clone())))
        }
        _ => Err(StoreError::RecordMismatch),
    }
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

fn missing(block: u32) -> DataFusionError {
    error::external("events")(StoreError::MissingHistory { block })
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
