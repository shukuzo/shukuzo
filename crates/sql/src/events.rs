use core::ops::RangeInclusive;
use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;

use arrow::array::{Array as _, ArrayRef, AsArray as _, RecordBatch, UInt32Array, UInt32Builder};
use arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef};
use datafusion::catalog::streaming::StreamingTable;
use datafusion::catalog::view::ViewTable;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::datasource::provider_as_source;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::LogicalPlanBuilder;
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::physical_plan::streaming::PartitionStream;
use datafusion::prelude::col;
use parity_scale_codec::{Compact, Decode as _};
use shukuzo_core::decode::program::Program;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;
use shukuzo_core::schema::alignment::{Declaration, Domain};
use shukuzo_store::import::Occurrence;
use shukuzo_store::{ReadView, StoreError};

use crate::error::external;
use crate::lookup::{self, Prepared};
use crate::tables::Statement;
use crate::{history, status, table};

mod reader;

pub(crate) use reader::{Reader, Record, Witness};

fn base_schema() -> SchemaRef {
    Arc::new(Schema::new([
        Arc::new(Field::new("block", DataType::UInt32, false)),
        Arc::new(Field::new("index", DataType::UInt32, false)),
    ]))
}

fn schema_of(record: &FieldRef) -> Result<SchemaRef> {
    let DataType::Struct(record_fields) = record.data_type() else {
        return Err(DataFusionError::Internal(String::from("event record is not a struct")));
    };
    let mut fields: Vec<FieldRef> = Vec::with_capacity(2 + record_fields.len());
    fields.push(Arc::new(Field::new("block", DataType::UInt32, false)));
    fields.push(Arc::new(Field::new("index", DataType::UInt32, false)));
    fields.extend(record_fields.iter().cloned());
    Ok(Arc::new(Schema::new(fields)))
}

pub(crate) fn fields(view: &ReadView, head: u32, charge: &mut Charge) -> Result<SchemaRef> {
    let mut runs = view.runtime_runs(&(head..=head), charge).map_err(external("events"))?;
    let Some(run) = runs.pop() else { return Ok(base_schema()) };
    let Ok(outcomes) = run.resolution else { return Ok(base_schema()) };
    let Some(source) = outcomes.event_source() else { return Ok(base_schema()) };
    let storage = match reader::event_storage(view, source, head, charge) {
        Ok(storage) => storage,
        Err(StoreError::RecordMismatch | StoreError::UnreadDeclaration(_)) => {
            return Ok(base_schema());
        }
        Err(error) => return Err(external("events")(error)),
    };
    let (record, _, _) = match storage.event_record() {
        Ok(record) => record,
        Err(StoreError::UnsupportedEventShape) => return Ok(base_schema()),
        Err(error) => return Err(external("events")(error)),
    };
    let declaration = Declaration::bound("record", record, charge).map_err(external("events"))?;
    let domain = Domain::new_charged(&[declaration], charge).map_err(external("events"))?;
    let schema = schema_of(domain.field())?;
    Ok(table::views(&schema))
}

pub(crate) fn event_column(
    view: &ReadView,
    block: u32,
    charge: &mut Charge,
) -> Result<Option<String>> {
    let mut runs = view.runtime_runs(&(block..=block), charge).map_err(external("events"))?;
    let Some(run) = runs.pop() else { return Ok(None) };
    let Ok(outcomes) = run.resolution else { return Ok(None) };
    let Some(source) = outcomes.event_source() else { return Ok(None) };
    let storage = match reader::event_storage(view, source, block, charge) {
        Ok(storage) => storage,
        Err(StoreError::RecordMismatch | StoreError::UnreadDeclaration(_)) => return Ok(None),
        Err(error) => return Err(external("events")(error)),
    };
    let (_, _, event_member) = match storage.event_record() {
        Ok(record) => record,
        Err(StoreError::UnsupportedEventShape) => return Ok(None),
        Err(error) => return Err(external("events")(error)),
    };
    Ok(Some(reader::event_column_name(&storage, event_member)))
}

pub(crate) fn ordinary(statement: &Statement, blocks: RangeInclusive<u32>) -> Result<ViewTable> {
    if blocks.is_empty() {
        let mut charge = statement.declaration_charge()?;
        let empty = fields(&statement.view, statement.tables.head.header().number, &mut charge)?;
        return Ok(ViewTable::new(table::empty(empty)?, None));
    }
    let reader = Reader::new(statement, blocks.clone(), "events")?;
    relation(statement, reader, blocks, None)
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
        let empty = fields(&statement.view, statement.tables.head.header().number, &mut charge)?;
        return Ok(ViewTable::new(table::empty(empty)?, None));
    }
    if matches!(&entry, Entry::Index(path) if *path == shukuzo_core::schema::declaration::account_path())
    {
        let mut charge = history::charge(&statement.captured(), 0).map_err(external("events"))?;
        let _ = crate::error::declared::Rule::Account.read(
            &statement.view,
            &blocks,
            written,
            &mut charge,
        )?;
    }
    let reader = Reader::new(statement, blocks.clone(), written)?;
    let prepared = Prepared::new(statement, entry, Occurrence::Events, value, blocks.clone())?;
    relation(statement, reader, blocks, Some(prepared))
}

fn relation(
    statement: &Statement,
    reader: Reader,
    blocks: RangeInclusive<u32>,
    indexed: Option<Prepared>,
) -> Result<ViewTable> {
    let captured = statement.captured();
    let mut charge = history::charge(&captured, 0).map_err(external("events"))?;
    let mut declarations = Vec::new();
    charge.reserve(&mut declarations, reader.runs().len()).map_err(memory)?;
    for run in reader.runs() {
        let (record, _, _) = run.storage().event_record().map_err(external("events"))?;
        let declaration =
            Declaration::bound("record", record, &mut charge).map_err(external("events"))?;
        declarations.push(declaration);
    }
    let domain = Domain::new_charged(&declarations, &mut charge).map_err(external("events"))?;
    let ss58 = crate::ss58::format(statement.tables.store.chain().ss58_format());
    let selection = domain.selection().with_ss58(ss58);
    let mut programs = Vec::new();
    charge.reserve(&mut programs, reader.runs().len()).map_err(memory)?;
    for run in reader.runs() {
        let (record, _, _) = run.storage().event_record().map_err(external("events"))?;
        let program =
            Program::declared(&record, &selection, &mut charge).map_err(external("events"))?;
        programs.push(program);
    }
    let (record_field, owner) = domain.field_with_owner();
    statement.retain_field(owner);
    let schema = schema_of(&record_field)?;
    let schema = table::views(&schema);
    let mut entries: BTreeSet<_> = reader.runs().iter().map(|run| run.source().clone()).collect();
    if let Some(indexed) = &indexed {
        let _ = entries.insert(indexed.entry().clone());
    }
    let ordered = indexed.is_none();
    let relation = Relation {
        input: Arc::new(Input { reader, programs, view: statement.view.clone(), ss58, charge }),
        schema: Arc::clone(&schema),
        blocks: blocks.clone(),
        indexed: indexed.map(Arc::new),
    };
    let mut table = StreamingTable::try_new(schema, vec![Arc::new(relation)])?;
    if ordered {
        table = table
            .with_sort_order(vec![col("block").sort(true, false), col("index").sort(true, false)]);
    }
    let plan =
        LogicalPlanBuilder::scan("events", provider_as_source(Arc::new(table)), None)?.build()?;
    status::table(statement, plan, Some(entries), blocks)
}

struct Input {
    reader: Reader,
    programs: Vec<Program>,
    view: ReadView,
    ss58: Option<shukuzo_core::ss58::Format>,
    charge: Charge,
}

struct Relation {
    input: Arc<Input>,
    schema: SchemaRef,
    blocks: RangeInclusive<u32>,
    indexed: Option<Arc<Prepared>>,
}

impl fmt::Debug for Relation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Events").field("blocks", &self.blocks).finish()
    }
}

impl PartitionStream for Relation {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let input = Arc::clone(&self.input);
        let fields = Arc::clone(&self.schema);
        if let Some(indexed) = &self.indexed {
            return indexed_stream(&ctx, input, fields, Arc::clone(indexed));
        }
        let mut blocks = self.blocks.clone();
        table::stream("event rows", Arc::clone(&fields), ctx, move |_output, active| {
            let mut admit = input
                .charge
                .budget()
                .ok_or(StoreError::MissingAdmission)
                .and_then(|budget| budget.charge(0).map_err(StoreError::from))
                .map_err(external("events"))?;
            let mut errors = if input.programs.iter().any(Program::uses_errors) {
                Some(crate::errors::Errors::new(
                    input.view.clone(),
                    input.ss58,
                    crate::errors::ResolutionPoint::Execution,
                    admit.split(0),
                ))
            } else {
                None
            };
            Ok(core::iter::from_fn(move || {
                next_batch(
                    &input,
                    &fields,
                    &mut blocks,
                    &mut admit,
                    errors.as_mut(),
                    active.as_ref(),
                )
            }))
        })
    }
}

fn next_batch(
    input: &Input,
    fields: &SchemaRef,
    blocks: &mut RangeInclusive<u32>,
    charge: &mut Charge,
    mut errors: Option<&mut crate::errors::Errors>,
    active: &dyn Fn() -> bool,
) -> Option<Result<RecordBatch>> {
    while active() {
        let block = blocks.next()?;
        match input.batch(block, fields, charge, None, errors.as_deref_mut()) {
            Ok(None) => {}
            Ok(Some(batch)) => return Some(Ok(batch)),
            Err(error) => return Some(Err(error)),
        }
    }
    None
}

impl Input {
    fn batch(
        &self,
        block: u32,
        schema: &SchemaRef,
        admit: &mut Charge,
        selected: Option<&[(u32, Witness)]>,
        mut errors: Option<&mut crate::errors::Errors>,
    ) -> Result<Option<RecordBatch>> {
        let run_at = self.reader.runs().partition_point(|run| *run.blocks().end() < block);
        if self.reader.run(block).is_none() {
            return Err(DataFusionError::Internal(format!(
                "missing prepared event run for block {block}"
            )));
        }
        let Some(program) = self.programs.get(run_at) else {
            return Err(DataFusionError::Internal(String::from("missing event record program")));
        };
        let mut scratch = admit.split(0);
        let Some((indices, decoded)) =
            self.reader.records(block, selected, &mut scratch, |records, charge| {
                let expected = records.expected();
                let mut decoder =
                    Some(program.decoder(expected, charge).map_err(external("events"))?);
                let mut indices = UInt32Builder::with_capacity(expected);
                records.walk(|record: Record<'_>| {
                    let current = decoder.take().expect("event decoder is open");
                    let resolver =
                        errors.as_deref_mut().map(|errors| (block, errors.as_resolver()));
                    let (next, remaining) = current
                        .append_with(record.bytes, resolver, charge)
                        .map_err(external("events"))?;
                    if !remaining.is_empty() {
                        return Err(DataFusionError::Internal(String::from(
                            "validated event record left input",
                        )));
                    }
                    decoder = Some(next);
                    charge.grow(size_of::<u32>()).map_err(memory)?;
                    indices.append_value(record.index);
                    Ok(())
                })?;
                let indices = indices.finish();
                if indices.is_empty() {
                    return Ok(None);
                }
                let decoded = decoder
                    .expect("event decoder is open")
                    .finish(charge)
                    .map_err(external("events"))?;
                Ok(Some((indices, decoded)))
            })?
        else {
            return Ok(None);
        };
        let len = indices.len();
        let record_array = decoded.value().as_struct();
        scratch.grow(len * size_of::<u32>()).map_err(memory)?;
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(2 + record_array.num_columns());
        columns.push(Arc::new(UInt32Array::from(vec![block; len])));
        columns.push(Arc::new(indices));
        for (position, column) in record_array.columns().iter().enumerate() {
            let target = schema.field(2 + position);
            let column = if column.data_type() == target.data_type() {
                Arc::clone(column)
            } else {
                arrow::compute::cast(column, target.data_type())?
            };
            columns.push(column);
        }
        Ok(Some(RecordBatch::try_new(Arc::clone(schema), columns)?))
    }
}

fn indexed_stream(
    context: &TaskContext,
    input: Arc<Input>,
    schema: SchemaRef,
    indexed: Arc<Prepared>,
) -> SendableRecordBatchStream {
    lookup::stream("indexed event rows", Arc::clone(&schema), context, move |active, emit| {
        let mut errors: Option<crate::errors::Errors> = None;
        indexed.grouped(
            active,
            |row, prefix| witness(&input.reader, row, prefix),
            |block, witnesses, charge| {
                if errors.is_none() && input.programs.iter().any(Program::uses_errors) {
                    errors = Some(crate::errors::Errors::new(
                        input.view.clone(),
                        input.ss58,
                        crate::errors::ResolutionPoint::Execution,
                        charge.split(0),
                    ));
                }
                let Some(batch) =
                    input.batch(block, &schema, charge, Some(witnesses), errors.as_mut())?
                else {
                    return Ok(true);
                };
                emit(batch)
            },
        )
    })
}

fn witness(
    reader: &Reader,
    row: &shukuzo_store::file::Row,
    prefix: &[u8],
) -> Result<(u32, Witness)> {
    let (entry, suffix) = lookup::source(row, prefix)?;
    let Some((tags, mut rest)) = suffix.split_first_chunk::<2>() else {
        return Err(reader::mismatch(row.block, 0));
    };
    let index = Compact::<u32>::decode(&mut rest).map_err(external("event ordinal"))?.0;
    let source = reader.run(row.block).map(reader::Run::source);
    let present =
        shukuzo_store::file::storage(row.payload()).map_err(external("event posting"))?.is_some();
    if !rest.is_empty() || source != Some(&entry) || !present {
        return Err(reader::mismatch(row.block, index));
    }
    Ok((row.block, Witness { index, tags: *tags }))
}

fn memory(error: shukuzo_core::memory::MemoryError) -> DataFusionError {
    external("event rows")(StoreError::from(error))
}
