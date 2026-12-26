use core::num::NonZeroUsize;
use core::ops::RangeInclusive;
use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;

use arrow::array::{
    ArrayRef, BinaryBuilder, BooleanBuilder, RecordBatch, RecordBatchOptions, StringBuilder,
    UInt32Builder,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::view::ViewTable;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::LogicalPlanBuilder;
use datafusion::physical_plan::SendableRecordBatchStream;
use shukuzo_core::decode::program::bytes;
use shukuzo_core::merkle::Entry;
use shukuzo_store::StoreError;
use shukuzo_store::import::{Direction, Occurrence};

use crate::block::set::BlockSet;
use crate::boundary::Client;
use crate::lookup::{self, Request};
use crate::predicate::{self, Predicate};
use crate::pruning::Pruning;
use crate::session::control::StatementControl;
use crate::session::execution::reader::Reader;
use crate::tables::Statement;
use crate::{block, status};

pub(crate) const NAME: &str = "keys";

pub(crate) fn fields() -> SchemaRef {
    block::time::fields(&Arc::new(Schema::new(vec![
        Field::new("block", DataType::UInt32, false),
        Field::new("pallet", DataType::Utf8, false),
        Field::new("name", DataType::Utf8, false),
        Field::new("key", DataType::Binary, false),
        Field::new("present", DataType::Boolean, false),
    ])))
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
    let table = Reader::keys(operator, BlockSet::from(blocks.clone()));
    let plan = LogicalPlanBuilder::scan(
        NAME,
        datafusion::datasource::provider_as_source(Arc::new(table)),
        None,
    )?
    .build()?;
    status::table(statement, plan, BTreeSet::from([entry]), blocks)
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

    pub(crate) fn client(&self) -> &Client {
        self.request.client()
    }

    pub(crate) fn predicate(&self) -> Option<&Predicate> {
        self.predicate.as_deref()
    }

    pub(crate) fn project(
        &self,
        state: &dyn datafusion::catalog::Session,
        projection: Option<&[usize]>,
        filters: &[datafusion::logical_expr::Expr],
    ) -> Result<Self> {
        let schema = match projection {
            Some(columns) => Arc::new(self.schema.project(columns)?),
            None => Arc::clone(&self.schema),
        };
        let predicate = Predicate::compile(
            state,
            &self.schema,
            filters.iter().filter(|filter| !predicate::ranged(filter)),
        )?;
        Ok(Self { schema, request: Arc::clone(&self.request), predicate })
    }

    pub(crate) fn execute(
        &self,
        context: Arc<TaskContext>,
        blocks: BlockSet,
        pruning: Pruning,
        direction: Direction,
        fetch: Option<usize>,
    ) -> SendableRecordBatchStream {
        let schema = Arc::clone(&self.schema);
        let request = Arc::clone(&self.request);
        let predicate = self.predicate.clone();
        let batch_rows = crate::table::batch_size(&context);
        let control = context.session_config().get_extension::<StatementControl>();
        crate::table::stream(Arc::clone(&schema), context, move || {
            let blocks = pruning.blocks(request.client(), blocks, &schema)?;
            let prepared = request.prepare(blocks, direction);
            Ok(KeyBatches {
                prepared,
                cursor: None,
                control,
                schema,
                predicate,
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
    batch_rows: NonZeroUsize,
    remaining: usize,
}

impl KeyBatches {
    fn advance(&mut self) -> Result<Option<RecordBatch>> {
        // Bound: each pass consumes a run or at least one posting.
        loop {
            let Some(remaining) = NonZeroUsize::new(self.remaining) else { return Ok(None) };
            if self.cursor.is_none() {
                self.cursor = self.prepared.keys(self.control.clone())?;
            }
            let Some(cursor) = self.cursor.as_mut() else { return Ok(None) };
            let limit = crate::history::row_limit(self.batch_rows.min(remaining));
            let mut rows = cursor.rows(limit)?;
            if rows.is_empty() {
                self.cursor = None;
                continue;
            }
            if let Some(predicate) = &self.predicate {
                let batch = batch(cursor, &rows, &predicate.schema)?;
                predicate::retain(&predicate.expression, &batch, &mut rows)?;
            }
            self.remaining -= rows.len();
            return batch(cursor, &rows, &self.schema).map(Some);
        }
    }
}

impl Iterator for KeyBatches {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        self.advance().transpose()
    }
}

fn batch(
    cursor: &mut lookup::PostingCursor,
    rows: &[(shukuzo_store::file::Row, bool)],
    schema: &SchemaRef,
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
    for (row, _) in rows {
        blocks.append_value(row.block);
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
            joined.extend_from_slice(key.bytes());
            joined.extend_from_slice(suffix);
            bytes::append(&mut keys, &joined).map_err(crate::error::external("index key"))?;
        }
        if named {
            let state = row.block.saturating_sub(u32::from(!present));
            let Some((pallet, name)) = cursor.source_name(state, key.bytes())? else {
                return Err(DataFusionError::Execution(format!(
                    "index source {source:?} has no storage name at block {}",
                    row.block
                )));
            };
            if pallet_column {
                bytes::append(&mut pallets, pallet)
                    .map_err(crate::error::external("index key name"))?;
            }
            if name_column {
                bytes::append(&mut names, name)
                    .map_err(crate::error::external("index key name"))?;
            }
        }
    }
    let (client, _) = cursor.source();
    finish(&client, schema, blocks, pallets, names, keys, presence)
}

fn finish(
    client: &Client,
    schema: &SchemaRef,
    mut blocks: UInt32Builder,
    mut pallets: StringBuilder,
    mut names: StringBuilder,
    mut keys: BinaryBuilder,
    mut presence: BooleanBuilder,
) -> Result<RecordBatch> {
    let blocks = blocks.finish();
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        columns.push(match field.name().as_str() {
            "block" => Arc::new(blocks.clone()),
            "timestamp" => block::time::gather(client, blocks.len(), blocks.iter())?,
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
        &RecordBatchOptions::new().with_row_count(Some(blocks.len())),
    )?)
}
