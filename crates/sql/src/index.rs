use core::ops::RangeInclusive;
use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;

use arrow::array::{
    ArrayBuilder as _, BinaryViewBuilder, BooleanBuilder, RecordBatch, StringViewBuilder,
    UInt32Builder,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::view::ViewTable;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::LogicalPlanBuilder;
use datafusion::physical_plan::SendableRecordBatchStream;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;
use shukuzo_store::StoreError;
use shukuzo_store::import::{Direction, Occurrence};

use crate::lookup::{self, Request};
use crate::session::control::StatementControl;
use crate::session::execution::reader::Reader;
use crate::status;
use crate::tables::Statement;

pub(crate) const NAME: &str = "keys";

pub(crate) fn fields() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("block", DataType::UInt32, false),
        Field::new("pallet", DataType::Utf8View, false),
        Field::new("name", DataType::Utf8View, false),
        Field::new("key", DataType::BinaryView, false),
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
    let operator = Relation { schema, request };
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

    pub(crate) fn execute(
        &self,
        context: Arc<TaskContext>,
        blocks: RangeInclusive<u32>,
        direction: Direction,
        fetch: Option<usize>,
    ) -> SendableRecordBatchStream {
        let schema = Arc::clone(&self.schema);
        let request = Arc::clone(&self.request);
        let pool = Arc::clone(context.memory_pool());
        let batch_rows = context.session_config().batch_size().max(1);
        let control = context.session_config().get_extension::<StatementControl>();
        crate::table::stream("indexed storage keys", Arc::clone(&schema), context, move |_output| {
            let prepared = request.prepare(blocks, direction, fetch, &pool, None)?;
            let admit = prepared.charge()?;
            Ok(KeyBatches {
                prepared,
                cursor: None,
                control,
                schema,
                rows: Rows::default(),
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
    rows: Rows,
    admit: Charge,
    batch_rows: usize,
    remaining: usize,
}

impl KeyBatches {
    fn push_matched(&mut self, matched: &lookup::MatchedRow) -> Result<usize> {
        let cursor = self.cursor.as_mut().expect("a matching key belongs to the open run");
        let prefix = cursor.prefix();
        let (source, suffix) = lookup::source(&matched.row, prefix)?;
        let Entry::Main(key) = &source else {
            return Err(crate::error::external("index key")(StoreError::UnexpectedKey));
        };
        let present = shukuzo_store::file::storage(matched.row.payload())
            .map_err(crate::error::external("index posting"))?
            .is_some();
        let state = matched.row.block.saturating_sub(u32::from(!present));
        let Some((pallet, name)) = cursor
            .source_name(state, key.bytes())
            .map_err(crate::error::external("index key name"))?
        else {
            return Err(DataFusionError::Execution(format!(
                "index source {source:?} has no storage name at block {}",
                matched.row.block
            )));
        };
        let key_row =
            KeyRow { block: matched.row.block, pallet, name, prefix: key.bytes(), suffix, present };
        self.rows.push(&key_row, &mut self.admit)
    }

    fn advance(&mut self) -> Result<Option<RecordBatch>> {
        if self.remaining == 0 {
            return Ok(None);
        }
        let mut batch_bytes: usize = 0;
        // Bound: each pass consumes a posting or ends a run.
        while self.rows.block.len() < self.batch_rows.min(self.remaining)
            && batch_bytes < crate::table::BATCH_BYTES
        {
            if self.cursor.is_none() {
                if !self.rows.block.is_empty() {
                    break;
                }
                self.cursor = self.prepared.keys(self.control.clone())?;
            }
            let Some(cursor) = &mut self.cursor else { return Ok(None) };
            if let Some(next) = cursor.next_row() {
                let matched = next?;
                let bytes = self.push_matched(&matched)?;
                drop(matched.charge);
                batch_bytes = batch_bytes.saturating_add(bytes);
            } else {
                self.cursor = None;
            }
        }
        if self.rows.block.is_empty() {
            return Ok(None);
        }
        let batch = self.rows.finish(&self.schema)?;
        self.remaining -= batch.num_rows();
        self.admit.resize(self.rows.joined.capacity()).map_err(lookup::memory)?;
        Ok(Some(batch))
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

#[derive(Default)]
struct Rows {
    block: UInt32Builder,
    pallet: StringViewBuilder,
    name: StringViewBuilder,
    key: BinaryViewBuilder,
    present: BooleanBuilder,
    /// The key of the row being pushed, kept across rows and charged to its caller.
    joined: Vec<u8>,
}

struct KeyRow<'key> {
    block: u32,
    pallet: &'key str,
    name: &'key str,
    prefix: &'key [u8],
    suffix: &'key [u8],
    present: bool,
}

impl Rows {
    fn push(&mut self, row: &KeyRow<'_>, admit: &mut Charge) -> Result<usize> {
        let KeyRow { block, pallet, name, prefix, suffix, present } = *row;
        self.joined.clear();
        admit.reserve(&mut self.joined, prefix.len() + suffix.len()).map_err(lookup::memory)?;
        self.joined.extend_from_slice(prefix);
        self.joined.extend_from_slice(suffix);
        let bytes = size_of::<u32>()
            + 1
            + 3 * size_of::<u128>()
            + pallet.len()
            + name.len()
            + self.joined.len();
        admit.grow(4 * bytes).map_err(lookup::memory)?;
        self.block.append_value(block);
        self.pallet.append_value(pallet);
        self.name.append_value(name);
        self.key.append_value(&self.joined);
        self.present.append_value(present);
        Ok(bytes)
    }

    fn finish(&mut self, schema: &SchemaRef) -> Result<RecordBatch> {
        Ok(RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(self.block.finish()),
                Arc::new(self.pallet.finish()),
                Arc::new(self.name.finish()),
                Arc::new(self.key.finish()),
                Arc::new(self.present.finish()),
            ],
        )?)
    }
}
