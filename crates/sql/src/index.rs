use crate::error::external;
use crate::lookup::{self, Prepared};
use crate::status;
use crate::tables::{self, Statement};
use arrow::array::{
    ArrayBuilder as _, BinaryViewBuilder, BooleanBuilder, RecordBatch, StringViewBuilder,
    UInt32Builder,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use core::ops::RangeInclusive;
use datafusion::catalog::streaming::StreamingTable;
use datafusion::catalog::view::ViewTable;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::datasource::provider_as_source;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::LogicalPlanBuilder;
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::physical_plan::streaming::PartitionStream;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;
use shukuzo_store::import::{LookupMetadata, Occurrence};
use shukuzo_store::runtime::Metadata;
use shukuzo_store::{Store, StoreError};
use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;

pub(crate) fn table(
    statement: &Statement,
    entry: Entry,
    value: &ScalarValue,
    blocks: RangeInclusive<u32>,
) -> Result<ViewTable> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("block", DataType::UInt32, false),
        Field::new("pallet", DataType::Utf8View, false),
        Field::new("entry", DataType::Utf8View, false),
        Field::new("key", DataType::BinaryView, false),
        Field::new("present", DataType::Boolean, false),
    ]));
    let operator = if blocks.is_empty() {
        return Ok(ViewTable::new(crate::table::empty(schema)?, None));
    } else {
        let prepared =
            Prepared::new(statement, entry.clone(), Occurrence::Keys, value, blocks.clone())?;
        Relation {
            schema: Arc::clone(&schema),
            prepared: Arc::new(prepared),
            store: Arc::clone(&statement.tables.store),
            names: Arc::new(Names::new(statement, &blocks)?),
        }
    };
    let table = StreamingTable::try_new(schema, vec![Arc::new(operator)])?;
    let plan =
        LogicalPlanBuilder::scan("index", provider_as_source(Arc::new(table)), None)?.build()?;
    status::table(statement, plan, Some(BTreeSet::from([entry])), blocks)
}

struct Relation {
    schema: SchemaRef,
    prepared: Arc<Prepared>,
    store: Arc<Store>,
    names: Arc<Names>,
}

impl fmt::Debug for Relation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StorageIndex").finish_non_exhaustive()
    }
}

impl PartitionStream for Relation {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let schema = Arc::clone(&self.schema);
        let prepared = Arc::clone(&self.prepared);
        let store = Arc::clone(&self.store);
        let names = Arc::clone(&self.names);
        let batch_rows = ctx.session_config().batch_size().max(1);
        lookup::stream("indexed storage keys", Arc::clone(&schema), &ctx, move |active, emit| {
            let mut rows = Rows::default();
            let mut retained = None;
            let complete = prepared.visit(active, |row, prefix, admit| {
                let (source, suffix) = lookup::source(&row, prefix)?;
                let Entry::Main(key) = &source else {
                    return Err(external("index key")(StoreError::UnexpectedKey));
                };
                let present = shukuzo_store::file::storage(row.payload())
                    .map_err(external("index posting"))?
                    .is_some();
                let state = row.block.saturating_sub(u32::from(!present));
                let Some(metadata) = names.at(state).or_else(|| names.at(row.block)) else {
                    return Err(external("index key name")(StoreError::MissingMetadata {
                        block: row.block,
                    }));
                };
                let changed =
                    retained.as_ref().is_none_or(|(identity, _)| *identity != metadata.identity());
                if changed {
                    retained = Some((metadata.identity(), tables::facts(&store, metadata)?));
                }
                let (_, facts) = retained.as_ref().expect("the candidate has a declaration");
                let pallets = facts.pallets().map_err(external("index key name"))?;
                let Some((pallet, name)) = pallets.iter().find_map(|pallet| {
                    pallet
                        .entries()
                        .find(|(_, entry, _)| **entry == source)
                        .map(|(name, _, _)| (pallet.name(), name))
                }) else {
                    return Err(DataFusionError::Execution(format!(
                        "index source {source:?} has no storage name at block {}",
                        row.block
                    )));
                };
                rows.push(
                    &KeyRow {
                        block: row.block,
                        pallet,
                        name,
                        prefix: key.bytes(),
                        suffix,
                        present,
                    },
                    admit,
                )?;
                if rows.block.len() >= batch_rows {
                    let more = emit(rows.finish(&schema)?)?;
                    admit.resize(0).map_err(lookup::memory)?;
                    Ok(more)
                } else {
                    Ok(true)
                }
            })?;
            if complete && !rows.block.is_empty() {
                let _ = emit(rows.finish(&schema)?)?;
            }
            Ok(())
        })
    }
}

struct Names {
    runs: Vec<LookupMetadata>,
    _charge: Charge,
}

impl Names {
    fn new(statement: &Statement, blocks: &RangeInclusive<u32>) -> Result<Self> {
        let history = statement.captured();
        let from = blocks.start().saturating_sub(1);
        let (runs, charge) = history
            .lookup_metadata(&statement.tables.store, from..=*blocks.end())
            .map_err(external("index key names"))?;
        Ok(Self { runs, _charge: charge })
    }

    fn at(&self, block: u32) -> Option<&Metadata> {
        let at = self.runs.partition_point(|run| *run.blocks.end() < block);
        let run = self.runs.get(at).filter(|run| run.blocks.contains(&block))?;
        run.metadata.as_ref()
    }
}

#[derive(Default)]
struct Rows {
    block: UInt32Builder,
    pallet: StringViewBuilder,
    entry: StringViewBuilder,
    key: BinaryViewBuilder,
    present: BooleanBuilder,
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
    fn push(&mut self, row: &KeyRow<'_>, admit: &mut Charge) -> Result<()> {
        let KeyRow { block, pallet, name, prefix, suffix, present } = *row;
        let mut key = Vec::new();
        let mut scratch = admit.split(0);
        scratch.reserve(&mut key, prefix.len() + suffix.len()).map_err(lookup::memory)?;
        key.extend_from_slice(prefix);
        key.extend_from_slice(suffix);
        let bytes =
            size_of::<u32>() + 1 + 3 * size_of::<u128>() + pallet.len() + name.len() + key.len();
        admit.grow(4 * bytes).map_err(lookup::memory)?;
        self.block.append_value(block);
        self.pallet.append_value(pallet);
        self.entry.append_value(name);
        self.key.append_value(key);
        self.present.append_value(present);
        Ok(())
    }

    fn finish(&mut self, schema: &SchemaRef) -> Result<RecordBatch> {
        Ok(RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(self.block.finish()),
                Arc::new(self.pallet.finish()),
                Arc::new(self.entry.finish()),
                Arc::new(self.key.finish()),
                Arc::new(self.present.finish()),
            ],
        )?)
    }
}
