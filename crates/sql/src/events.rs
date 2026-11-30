use crate::error::external;
use crate::lookup::{self, Prepared};
use crate::tables::Statement;
use crate::{history, status, table};
use arrow::array::{
    ArrayRef, BinaryViewBuilder, FixedSizeBinaryArray, RecordBatch, StringViewBuilder, StructArray,
    UInt32Builder,
};
use arrow::datatypes::{DataType, Field, FieldRef, Fields, Schema, SchemaRef};
use core::ops::RangeInclusive;
use datafusion::catalog::streaming::StreamingTable;
use datafusion::catalog::view::ViewTable;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::datasource::provider_as_source;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Expr, LogicalPlanBuilder, TableType};
use datafusion::physical_plan::streaming::PartitionStream;
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream};
use datafusion::prelude::col;
use parity_scale_codec::{Compact, Decode as _};
use shukuzo_core::decode::program::Program;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;
use shukuzo_core::schema::alignment::{Declaration, Domain};
use shukuzo_store::StoreError;
use shukuzo_store::import::Occurrence;
use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;

mod reader;

pub(crate) use reader::{Encoded, Reader, Record};

const IDENTITY: i32 = 32;

fn event() -> Field {
    let mut encoded = Field::new("encoded", DataType::BinaryView, true);
    let _ = encoded.metadata_mut().insert(String::from("scale_outer"), String::from("event"));
    let members = [
        Field::new("pallet", DataType::Utf8View, true),
        Field::new("name", DataType::Utf8View, true),
        encoded,
        Field::new("metadata_identity", DataType::FixedSizeBinary(IDENTITY), true),
    ];
    Field::new("event", DataType::Struct(Fields::from(Vec::from(members))), false)
}

fn schema(topics: FieldRef) -> SchemaRef {
    Arc::new(Schema::new([
        Arc::new(Field::new("block", DataType::UInt32, false)),
        Arc::new(Field::new("index", DataType::UInt32, false)),
        Arc::new(Field::new("extrinsic_index", DataType::UInt32, true)),
        Arc::new(Field::new("phase", DataType::Utf8View, false)),
        Arc::new(event()),
        topics,
    ]))
}

pub(crate) fn fields() -> SchemaRef {
    let item = Arc::new(Field::new_list_field(DataType::FixedSizeBinary(IDENTITY), false));
    schema(Arc::new(Field::new("topics", DataType::List(item), false)))
}

pub(crate) fn ordinary(statement: &Statement, blocks: RangeInclusive<u32>) -> Result<ViewTable> {
    if blocks.is_empty() {
        return Ok(ViewTable::new(table::empty(fields())?, None));
    }
    let reader = Reader::new(statement, blocks.clone())?;
    relation(statement, reader, blocks, None)
}

pub(crate) fn indexed(
    statement: &Statement,
    entry: Entry,
    value: &ScalarValue,
    blocks: RangeInclusive<u32>,
) -> Result<ViewTable> {
    if blocks.is_empty() {
        return Ok(ViewTable::new(table::empty(fields())?, None));
    }
    let reader = Reader::new(statement, blocks.clone())?;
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
    let mut programs = Vec::new();
    let mut declarations = Vec::new();
    charge.reserve(&mut programs, reader.runs().len()).map_err(memory)?;
    charge.reserve(&mut declarations, reader.runs().len()).map_err(memory)?;
    for run in reader.runs() {
        let (storage, id) = run.topics();
        let local = storage
            .types()
            .select_charged("topics", id, &mut charge)
            .map_err(external("event topics"))?;
        let declaration =
            Declaration::new_charged(&local, 0, &mut charge).map_err(external("event topics"))?;
        let topics = Program::new(&local, 0).map_err(external("event topics"))?;
        programs.push(topics);
        declarations.push(declaration);
    }
    let domain =
        Domain::new_charged(&declarations, &mut charge).map_err(external("event topics"))?;
    let (topics, owner) = domain.field_with_owner();
    statement.retain_field(owner);
    let schema = table::views(&schema(topics));
    let mut entries: BTreeSet<_> =
        reader.declarations().filter_map(|(_, metadata, _)| metadata.events().cloned()).collect();
    if let Some(indexed) = &indexed {
        let _ = entries.insert(indexed.entry().clone());
    }
    let table = Relation {
        input: Arc::new(Input { reader, domain, programs, charge }),
        schema,
        blocks: blocks.clone(),
        indexed: indexed.map(Arc::new),
        _partitions: None,
    };
    let plan =
        LogicalPlanBuilder::scan("events", provider_as_source(Arc::new(table)), None)?.build()?;
    status::table(statement, plan, Some(entries), blocks)
}

struct Input {
    reader: Reader,
    domain: Domain,
    programs: Vec<Program>,
    charge: Charge,
}

#[derive(Clone)]
struct Relation {
    input: Arc<Input>,
    schema: SchemaRef,
    blocks: RangeInclusive<u32>,
    indexed: Option<Arc<Prepared>>,
    _partitions: Option<Arc<Charge>>,
}

impl fmt::Debug for Relation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Events").field("blocks", &self.blocks).finish()
    }
}

#[tonic::async_trait]
impl TableProvider for Relation {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let target = state.config_options().execution.target_partitions;
        let count = if limit.is_none() && self.indexed.is_none() {
            table::partitions(table::block_count(&self.blocks), target)
        } else {
            1
        };
        let mut charge = self
            .input
            .charge
            .budget()
            .ok_or(StoreError::MissingAdmission)
            .and_then(|budget| budget.charge(0).map_err(StoreError::from))
            .map_err(external("event partitions"))?;
        let bytes = count
            .checked_mul(size_of::<Self>() + 4 * size_of::<Arc<dyn PartitionStream>>())
            .ok_or(StoreError::SizeOverflow)
            .map_err(external("event partitions"))?;
        charge.grow(bytes).map_err(memory)?;
        let charge = Arc::new(charge);
        let mut partitions: Vec<Arc<dyn PartitionStream>> = Vec::with_capacity(count);
        for part in 0..count {
            let mut relation = self.clone();
            relation.blocks = table::block_partition(&self.blocks, part, count);
            relation._partitions = Some(Arc::clone(&charge));
            partitions.push(Arc::new(relation));
        }
        let mut table = StreamingTable::try_new(Arc::clone(&self.schema), partitions)?;
        if self.indexed.is_none() {
            table = table.with_sort_order(vec![
                col("block").sort(true, false),
                col("index").sort(true, false),
            ]);
        }
        TableProvider::scan(&table, state, projection, filters, limit).await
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
            Ok(core::iter::from_fn(move || {
                next_batch(&input, &fields, &mut blocks, &mut admit, active.as_ref())
            }))
        })
    }
}

fn next_batch(
    input: &Input,
    fields: &SchemaRef,
    blocks: &mut RangeInclusive<u32>,
    charge: &mut Charge,
    active: &dyn Fn() -> bool,
) -> Option<Result<RecordBatch>> {
    while active() {
        let block = blocks.next()?;
        match input.batch(block, fields, charge, None) {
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
        mut selected: Option<&[(u32, Witness)]>,
    ) -> Result<Option<RecordBatch>> {
        let run_at = self.reader.runs().partition_point(|run| *run.blocks().end() < block);
        let Some(run) = self.reader.run(block) else {
            return Err(DataFusionError::Internal(format!(
                "missing prepared event run for block {block}"
            )));
        };
        let Some(program) = self.programs.get(run_at) else {
            return Err(DataFusionError::Internal(String::from("missing event topics program")));
        };
        let mut scratch = admit.split(0);
        let mut rows = Builders::default();
        self.reader.visit(block, &mut scratch, |record, charge| {
            if let Some(witnesses) = &mut selected {
                let Some(((_, witness), remaining)) = witnesses.split_first() else {
                    return Ok(());
                };
                if witness.index > record.index {
                    return Ok(());
                }
                if witness.index != record.index || !record.encoded.starts_with(&witness.tags) {
                    return Err(stale(block, witness.index));
                }
                *witnesses = remaining;
            }
            let phase = run.phase_name(record.phase).map_err(external("event phase"))?;
            rows.push(&record, phase, program, charge)
        })?;
        if let Some((_, witness)) = selected.and_then(|selected| selected.first()) {
            return Err(stale(block, witness.index));
        }
        rows.batch(block, schema, &self.domain, &mut scratch)
    }
}

/// A posting identifies one event in its block and serves as an integrity check on the raw row.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Witness {
    index: u32,
    tags: [u8; 2],
}

fn stale(block: u32, index: u32) -> DataFusionError {
    DataFusionError::Execution(format!(
        "indexed event {index} does not identify a source event at block {block}"
    ))
}

fn indexed_stream(
    context: &TaskContext,
    input: Arc<Input>,
    schema: SchemaRef,
    indexed: Arc<Prepared>,
) -> SendableRecordBatchStream {
    let limit = context.session_config().batch_size().max(1);
    lookup::stream("indexed event rows", Arc::clone(&schema), context, move |active, emit| {
        indexed.grouped(
            limit,
            active,
            |row, prefix| witness(&input.reader, row, prefix),
            |block, witnesses, charge| {
                let Some(batch) = input.batch(block, &schema, charge, Some(witnesses))? else {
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
        return Err(stale(row.block, 0));
    };
    let index = Compact::<u32>::decode(&mut rest).map_err(external("event ordinal"))?.0;
    let source = reader.run(row.block).map(reader::Run::source);
    let present =
        shukuzo_store::file::storage(row.payload()).map_err(external("event posting"))?.is_some();
    if !rest.is_empty() || source != Some(&entry) || !present {
        return Err(stale(row.block, index));
    }
    Ok((row.block, Witness { index, tags: *tags }))
}

#[derive(Default)]
struct Builders {
    indices: UInt32Builder,
    extrinsics: UInt32Builder,
    phase: StringViewBuilder,
    pallet: StringViewBuilder,
    name: StringViewBuilder,
    encoded: BinaryViewBuilder,
    metadata: Vec<[u8; crate::tables::IDENTITY_LEN]>,
    topics: Vec<ArrayRef>,
}

impl Builders {
    fn push(
        &mut self,
        record: &Record<'_>,
        phase: &str,
        program: &Program,
        charge: &mut Charge,
    ) -> Result<()> {
        if record.fields.is_empty() && !record.payload.is_empty() {
            return Err(DataFusionError::Internal(String::from(
                "a fieldless event has payload bytes",
            )));
        }
        let bytes = 2 * size_of::<u32>()
            + 4 * size_of::<u128>()
            + record.metadata.identity().len()
            + record.encoded.len()
            + record.pallet.len()
            + record.name.len()
            + phase.len();
        charge.grow(4 * bytes).map_err(memory)?;
        if self.topics.len() == self.topics.capacity() {
            let additional = self.topics.capacity().max(1);
            charge.reserve(&mut self.topics, additional).map_err(memory)?;
        }
        let decoded =
            program.decoder(1, record.topics.len(), charge).map_err(external("event topics"))?;
        let (decoded, remaining) =
            decoded.append(record.topics, charge).map_err(external("event topics"))?;
        if !remaining.is_empty() {
            return Err(DataFusionError::Internal(String::from(
                "validated event topics left input",
            )));
        }
        let topics = decoded.finish(charge).map_err(external("event topics"))?;
        self.topics.push(Arc::clone(topics.value()));
        self.indices.append_value(record.index);
        self.extrinsics.append_option(record.extrinsic_index);
        self.phase.append_value(phase);
        self.pallet.append_value(record.pallet);
        self.name.append_value(record.name);
        self.encoded.append_value(record.encoded);
        self.metadata.push(record.metadata.identity());
        Ok(())
    }

    fn batch(
        mut self,
        block: u32,
        schema: &SchemaRef,
        domain: &Domain,
        charge: &mut Charge,
    ) -> Result<Option<RecordBatch>> {
        let len = self.topics.len();
        if len == 0 {
            return Ok(None);
        }
        let mut scratch = charge.split(0);
        scratch.grow(len * size_of::<u32>()).map_err(memory)?;
        let DataType::Struct(fields) = schema.field(4).data_type() else {
            return Err(DataFusionError::Internal(String::from("event column shape")));
        };
        let event = StructArray::try_new(
            fields.clone(),
            vec![
                Arc::new(self.pallet.finish()),
                Arc::new(self.name.finish()),
                Arc::new(self.encoded.finish()),
                Arc::new(FixedSizeBinaryArray::try_from_iter(self.metadata.iter())?),
            ],
            None,
        )?;
        let mut topics = Vec::new();
        scratch.reserve(&mut topics, len).map_err(memory)?;
        let mut bytes = 0;
        for array in &self.topics {
            bytes += array.get_array_memory_size();
            topics.push(array.as_ref());
        }
        scratch.grow(2 * bytes).map_err(memory)?;
        let topics = arrow::compute::concat(&topics)?;
        let topics = domain.project(&topics).map_err(external("event topics"))?;
        let topics = arrow::compute::cast(&topics, schema.field(5).data_type())?;
        Ok(Some(RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(arrow::array::UInt32Array::from(vec![block; len])),
                Arc::new(self.indices.finish()),
                Arc::new(self.extrinsics.finish()),
                Arc::new(self.phase.finish()),
                Arc::new(event),
                topics,
            ],
        )?))
    }
}

fn memory(error: shukuzo_core::memory::MemoryError) -> DataFusionError {
    external("event rows")(StoreError::from(error))
}
