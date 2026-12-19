use core::ops::RangeInclusive;
use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;

use arrow::array::{
    BinaryBuilder, BooleanBuilder, RecordBatch, RecordBatchOptions, StringBuilder, UInt32Builder,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::view::ViewTable;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::LogicalPlanBuilder;
use datafusion::physical_plan::SendableRecordBatchStream;
use shukuzo_core::decode::program::bytes;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;
use shukuzo_store::StoreError;
use shukuzo_store::import::{Direction, Occurrence};

use crate::lookup::{self, Request};
use crate::predicate::Predicate;
use crate::session::control::StatementControl;
use crate::session::execution::reader::Reader;
use crate::status;
use crate::tables::Statement;

pub(crate) const NAME: &str = "keys";

pub(crate) fn fields() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("block", DataType::UInt32, false),
        Field::new("pallet", DataType::Utf8, false),
        Field::new("name", DataType::Utf8, false),
        Field::new("key", DataType::Binary, false),
        Field::new("present", DataType::Boolean, false),
    ]))
}

pub(crate) fn table(
    statement: &Statement,
    entry: Entry,
    value: &ScalarValue,
    blocks: RangeInclusive<u32>,
) -> Result<ViewTable> {
    let schema = fields();
    if blocks.is_empty() {
        return Ok(ViewTable::new(crate::table::empty(schema)?, None));
    }
    let request = Arc::new(Request::new(statement, &entry, Occurrence::Keys, value));
    let operator = Relation { schema, request, predicate: None };
    let table = Reader::keys(operator, blocks.clone());
    let plan = LogicalPlanBuilder::scan(
        NAME,
        datafusion::datasource::provider_as_source(Arc::new(table)),
        None,
    )?
    .build()?;
    status::table(statement, plan, Some(BTreeSet::from([entry])), blocks)
}

#[derive(Clone)]
pub(crate) struct Relation {
    schema: SchemaRef,
    request: Arc<Request>,
    predicate: Option<Arc<Predicate>>,
}

impl fmt::Debug for Relation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StorageIndex").finish_non_exhaustive()
    }
}

impl Relation {
    pub(crate) fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    pub(crate) fn predicate(&self) -> Option<&Predicate> {
        self.predicate.as_deref()
    }

    pub(crate) fn project(
        &self,
        state: &dyn datafusion::catalog::Session,
        projection: Option<&Vec<usize>>,
        filters: &[datafusion::logical_expr::Expr],
    ) -> Result<Self> {
        let schema = match projection {
            Some(columns) => Arc::new(self.schema.project(columns)?),
            None => Arc::clone(&self.schema),
        };
        let predicate = Predicate::compile(
            state,
            &self.schema,
            filters.iter().filter(|filter| !crate::block::exact_number_filter(filter, "block")),
        )?;
        Ok(Self { schema, request: Arc::clone(&self.request), predicate })
    }

    pub(crate) fn execute(
        &self,
        context: Arc<TaskContext>,
        blocks: RangeInclusive<u32>,
        direction: Direction,
        fetch: Option<usize>,
    ) -> SendableRecordBatchStream {
        let schema = Arc::clone(&self.schema);
        let request = Arc::clone(&self.request);
        let predicate = self.predicate.clone();
        let pool = Arc::clone(context.memory_pool());
        let batch_rows = context.session_config().batch_size().max(1);
        let control = context.session_config().get_extension::<StatementControl>();
        crate::table::stream("indexed storage keys", Arc::clone(&schema), context, move |_output| {
            let prepared = request.prepare(blocks, direction, &pool)?;
            let admit = prepared.charge()?;
            Ok(KeyBatches {
                prepared,
                cursor: None,
                control,
                schema,
                predicate,
                admit,
                batch_rows,
                remaining: fetch.unwrap_or(usize::MAX),
            })
        })
    }
}

struct KeyBatches {
    prepared: lookup::Prepared,
    cursor: Option<lookup::PostingCursor>,
    control: Option<Arc<StatementControl>>,
    schema: SchemaRef,
    predicate: Option<Arc<Predicate>>,
    admit: Charge,
    batch_rows: usize,
    remaining: usize,
}

impl KeyBatches {
    fn advance(&mut self) -> Result<Option<RecordBatch>> {
        // Bound: each pass consumes a run or at least one posting.
        loop {
            if self.remaining == 0 {
                return Ok(None);
            }
            if self.cursor.is_none() {
                self.cursor = self.prepared.keys(self.control.clone())?;
            }
            let Some(cursor) = self.cursor.as_mut() else { return Ok(None) };
            let mut rows = Vec::new();
            let mut scratch = self.admit.split(0);
            let mut bytes = 0;
            let limit = self.batch_rows.min(self.remaining);
            // Bound: each pass consumes a posting up to the byte or row limit.
            while rows.len() < limit && bytes < crate::table::BATCH_BYTES {
                let Some(matched) = cursor.next_row() else { break };
                let matched = matched?;
                bytes += matched.charge.bytes();
                if rows.len() == rows.capacity() {
                    let extra = rows.len().max(1);
                    scratch.reserve(&mut rows, extra).map_err(lookup::memory)?;
                }
                rows.push(matched);
            }
            if rows.is_empty() {
                self.cursor = None;
                continue;
            }
            if let Some(predicate) = &self.predicate {
                let mut window = scratch.split(0);
                let batch = batch(cursor, &rows, &predicate.schema, &mut window)?;
                predicate.retain(&batch, &mut rows, &mut window)?;
            }
            self.remaining -= rows.len();
            return batch(cursor, &rows, &self.schema, &mut scratch).map(Some);
        }
    }
}

impl Iterator for KeyBatches {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        match self.advance() {
            Ok(batch) => batch.map(Ok),
            Err(error) => {
                self.remaining = 0;
                Some(Err(error))
            }
        }
    }
}

fn batch(
    cursor: &mut lookup::PostingCursor,
    rows: &[lookup::MatchedRow],
    schema: &SchemaRef,
    admit: &mut Charge,
) -> Result<RecordBatch> {
    let mut blocks = UInt32Builder::new();
    let mut pallets = StringBuilder::with_capacity(0, 0);
    let mut names = StringBuilder::with_capacity(0, 0);
    let mut keys = BinaryBuilder::with_capacity(0, 0);
    let mut presence = BooleanBuilder::new();
    let mut joined = Vec::new();
    let key_column = schema.index_of("key").is_ok();
    let pallet_column = schema.index_of("pallet").is_ok();
    let name_column = schema.index_of("name").is_ok();
    let named = pallet_column || name_column;
    let present_column = schema.index_of("present").is_ok();
    let block_column = schema.index_of("block").is_ok();
    admit
        .grow(4 * (rows.len() + 1) * schema.fields().len() * size_of::<i32>())
        .map_err(lookup::memory)?;
    for matched in rows {
        let row = &matched.row;
        if block_column {
            blocks.append_value(row.block);
        }
        let present = if named || present_column {
            shukuzo_store::file::storage(row.payload())
                .map_err(crate::error::external("index posting"))?
                .is_some()
        } else {
            false
        };
        if present_column {
            presence.append_value(present);
        }
        if !named && !key_column {
            continue;
        }
        let (source, suffix) = lookup::source(row, cursor.prefix())?;
        let Entry::Main(key) = &source else {
            return Err(crate::error::external("index key")(StoreError::UnexpectedKey));
        };
        if key_column {
            joined.clear();
            admit.reserve(&mut joined, key.bytes().len() + suffix.len()).map_err(lookup::memory)?;
            joined.extend_from_slice(key.bytes());
            joined.extend_from_slice(suffix);
            bytes::append(&mut keys, &joined, admit)
                .map_err(crate::error::external("index key"))?;
        }
        if named {
            let state = row.block.saturating_sub(u32::from(!present));
            let Some((pallet, name)) = cursor
                .source_name(state, key.bytes())
                .map_err(crate::error::external("index key name"))?
            else {
                return Err(DataFusionError::Execution(format!(
                    "index source {source:?} has no storage name at block {}",
                    row.block
                )));
            };
            if pallet_column {
                bytes::append(&mut pallets, pallet, admit)
                    .map_err(crate::error::external("index key name"))?;
            }
            if name_column {
                bytes::append(&mut names, name, admit)
                    .map_err(crate::error::external("index key name"))?;
            }
        }
    }
    finish(schema, rows.len(), blocks, pallets, names, keys, presence)
}

fn finish(
    schema: &SchemaRef,
    count: usize,
    mut blocks: UInt32Builder,
    mut pallets: StringBuilder,
    mut names: StringBuilder,
    mut keys: BinaryBuilder,
    mut presence: BooleanBuilder,
) -> Result<RecordBatch> {
    let mut columns: Vec<arrow::array::ArrayRef> = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        columns.push(match field.name().as_str() {
            "block" => Arc::new(blocks.finish()),
            "pallet" => Arc::new(pallets.finish()),
            "name" => Arc::new(names.finish()),
            "key" => Arc::new(keys.finish()),
            "present" => Arc::new(presence.finish()),
            _ => unreachable!("a keys column"),
        });
    }
    Ok(RecordBatch::try_new_with_options(
        Arc::clone(schema),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(count)),
    )?)
}
