//! The code that executed each uninterrupted run of blocks.

use core::ops::RangeInclusive;
use std::sync::Arc;

use arrow::array::{
    self, ArrayBuilder, BinaryBuilder, FixedSizeBinaryBuilder, ListBuilder, RecordBatch,
    StringBuilder, StructBuilder, UInt8Builder, UInt32Builder,
};
use arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::Result;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream};
use shukuzo_core::decode::program::bytes;
use shukuzo_core::memory::Charge;
use shukuzo_store::code::declared::Execution;

use crate::boundary::Client;
use crate::relation::{self, UpperBound};
use crate::session::execution::reader::Reader;
use crate::{block, error, table};

const HASH_WIDTH: i32 = 32;
const API_WIDTH: i32 = 8;
const API_BYTES: usize = 8;

pub(crate) fn fields() -> SchemaRef {
    let api = DataType::Struct(Fields::from(vec![
        Field::new("id", DataType::FixedSizeBinary(API_WIDTH), false),
        Field::new("version", DataType::UInt32, false),
    ]));
    Arc::new(Schema::new(vec![
        Field::new("first_block", DataType::UInt32, false),
        Field::new("last_block", DataType::UInt32, false),
        Field::new("spec_name", DataType::Utf8, false),
        Field::new("spec_version", DataType::UInt32, false),
        Field::new("code_hash", DataType::FixedSizeBinary(HASH_WIDTH), false),
        Field::new("impl_name", DataType::Utf8, false),
        Field::new("authoring_version", DataType::UInt32, false),
        Field::new("impl_version", DataType::UInt32, false),
        Field::new("apis", DataType::new_list(api, false), false),
        Field::new("transaction_version", DataType::UInt32, false),
        Field::new("system_version", DataType::UInt8, false),
        Field::new("metadata", DataType::Binary, false),
    ]))
}

#[derive(Debug)]
pub(crate) struct Runtimes {
    client: Arc<Client>,
    blocks: RangeInclusive<u32>,
}

pub(crate) fn table(client: Arc<Client>) -> Result<Runtimes> {
    let state = client.open().starting_state.clone().map_err(error::remote("runtimes"))?;
    let start = if state == 0 { 0 } else { state.saturating_add(1) };
    let blocks = start..=client.open().head.number;
    Ok(Runtimes { client, blocks })
}

#[tonic::async_trait]
impl TableProvider for Runtimes {
    fn schema(&self) -> SchemaRef {
        fields()
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        let mut support = Vec::with_capacity(filters.len());
        for filter in filters {
            support.push(
                if block::exact_number_filter(filter, "first_block")
                    || block::exact_number_filter(filter, "last_block")
                {
                    TableProviderFilterPushDown::Exact
                } else {
                    TableProviderFilterPushDown::Unsupported
                },
            );
        }
        Ok(support)
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = match projection {
            Some(indices) => Arc::new(fields().project(indices)?),
            None => fields(),
        };
        let scan = Scan {
            client: Arc::clone(&self.client),
            blocks: self.blocks.clone(),
            first: relation::block_bounds(
                filters,
                "first_block",
                self.blocks.clone(),
                UpperBound::Clamp,
            ),
            last: relation::block_bounds(
                filters,
                "last_block",
                self.blocks.clone(),
                UpperBound::Clamp,
            ),
            schema,
        };
        if scan.first.is_empty() || scan.last.is_empty() {
            return Ok(Arc::new(EmptyExec::new(scan.schema)));
        }
        Ok(Arc::new(Reader::runtimes(scan, self.blocks.clone(), limit)))
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Scan {
    client: Arc<Client>,
    blocks: RangeInclusive<u32>,
    first: RangeInclusive<u32>,
    last: RangeInclusive<u32>,
    schema: SchemaRef,
}

impl Scan {
    pub(crate) fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    pub(crate) fn execute(
        &self,
        context: Arc<TaskContext>,
        fetch: Option<usize>,
    ) -> SendableRecordBatchStream {
        let scan = self.clone();
        let batch_size = context.session_config().batch_size();
        table::stream("runtimes", Arc::clone(&self.schema), context, move |output| {
            let mut charge = table::charge(Arc::new(output.new_empty()))?;
            let mut runs = scan
                .client
                .executed_codes(0..=*scan.blocks.end(), scan.blocks.clone())
                .map_err(error::remote("runtimes"))?;
            charge
                .grow(runs.capacity() * size_of::<Execution>())
                .map_err(shukuzo_store::StoreError::from)
                .map_err(error::external("runtimes"))?;
            runs.retain(|run| {
                scan.first.contains(run.blocks.start()) && scan.last.contains(run.blocks.end())
            });
            if let Some(fetch) = fetch {
                runs.truncate(fetch);
            }
            let mut runs = runs.into_iter();
            Ok(core::iter::from_fn(move || {
                let rows = runs.len().min(batch_size);
                if rows == 0 {
                    return None;
                }
                let mut workspace = charge.split(0);
                Some(scan.batch(&mut runs, rows, &mut workspace))
            }))
        })
    }

    fn metadata(
        &self,
        run: &Execution,
        column: &mut BinaryBuilder,
        charge: &mut Charge,
    ) -> Result<shukuzo_store::runtime::RecordedVersion> {
        let (version, bytes) = self
            .client
            .records(vec![run.hash], true)
            .map_err(error::remote("runtime"))?
            .pop()
            .expect("one record per hash");
        bytes::append(column, &bytes.expect("the request included metadata"), charge)
            .map_err(error::external("runtime"))?;
        Ok(version)
    }

    fn batch(
        &self,
        runs: &mut std::vec::IntoIter<Execution>,
        limit: usize,
        charge: &mut Charge,
    ) -> Result<RecordBatch> {
        let fields = self.schema.fields();
        let metadata = self.schema.column_with_name("metadata");
        let details = fields.iter().any(|field| {
            !matches!(field.name().as_str(), "first_block" | "last_block" | "code_hash")
        });
        let mut batch = builder(fields, limit, charge)?;
        let mut versions = if details && metadata.is_none() {
            let hashes: Vec<_> = runs.as_slice().iter().take(limit).map(|run| run.hash).collect();
            self.client.records(hashes, false).map_err(error::remote("runtime"))?.into_iter()
        } else {
            Vec::new().into_iter()
        };
        for run in runs.take(limit) {
            let version = if let Some((index, _)) = metadata {
                Some(self.metadata(&run, column(&mut batch, index), charge)?.0)
            } else {
                versions.next().map(|(version, _)| version.0)
            };
            let mut full = false;
            for (index, field) in fields.iter().enumerate() {
                match (field.name().as_str(), &version) {
                    ("first_block", _) => {
                        column::<UInt32Builder>(&mut batch, index).append_value(*run.blocks.start())
                    }
                    ("last_block", _) => {
                        column::<UInt32Builder>(&mut batch, index).append_value(*run.blocks.end())
                    }
                    ("code_hash", _) => column::<FixedSizeBinaryBuilder>(&mut batch, index)
                        .append_value(run.hash)?,
                    ("spec_name", Some(version)) => bytes::append(
                        column::<StringBuilder>(&mut batch, index),
                        &version.spec_name,
                        charge,
                    )
                    .map_err(error::external("runtime"))?,
                    ("spec_version", Some(version)) => column::<UInt32Builder>(&mut batch, index)
                        .append_value(version.spec_version),
                    ("impl_name", Some(version)) => bytes::append(
                        column::<StringBuilder>(&mut batch, index),
                        &version.impl_name,
                        charge,
                    )
                    .map_err(error::external("runtime"))?,
                    ("authoring_version", Some(version)) => {
                        column::<UInt32Builder>(&mut batch, index)
                            .append_value(version.authoring_version)
                    }
                    ("impl_version", Some(version)) => column::<UInt32Builder>(&mut batch, index)
                        .append_value(version.impl_version),
                    ("apis", Some(version)) => apis(column(&mut batch, index), &version.apis)?,
                    ("transaction_version", Some(version)) => {
                        column::<UInt32Builder>(&mut batch, index)
                            .append_value(version.transaction_version)
                    }
                    ("system_version", Some(version)) => column::<UInt8Builder>(&mut batch, index)
                        .append_value(version.system_version),
                    ("metadata", _) => {
                        let values = column::<BinaryBuilder>(&mut batch, index);
                        full = values.values_slice().len() >= table::BATCH_BYTES;
                    }
                    _ => unreachable!("a runtime field"),
                }
            }
            batch.append(true);
            if full {
                break;
            }
        }
        Ok(RecordBatch::from(batch.finish()))
    }
}

fn builder(fields: &Fields, limit: usize, charge: &mut Charge) -> Result<StructBuilder> {
    let mut builders: Vec<Box<dyn ArrayBuilder>> = Vec::with_capacity(fields.len());
    for field in fields {
        let kind = field.data_type();
        if matches!(kind, DataType::Utf8 | DataType::Binary) {
            bytes::offsets(limit, charge).map_err(error::external("runtime"))?;
        }
        builders.push(if *kind == DataType::Utf8 {
            Box::new(StringBuilder::with_capacity(limit, 0))
        } else if *kind == DataType::Binary {
            Box::new(BinaryBuilder::with_capacity(limit, 0))
        } else {
            array::make_builder(kind, limit)
        });
    }
    Ok(StructBuilder::new(fields.clone(), builders))
}

fn column<T: ArrayBuilder>(batch: &mut StructBuilder, index: usize) -> &mut T {
    batch.field_builder(index).expect("the builder has the projected field's type")
}

fn apis(
    builder: &mut ListBuilder<Box<dyn ArrayBuilder>>,
    values: &[([u8; API_BYTES], u32)],
) -> Result<()> {
    let items = builder
        .values()
        .as_any_mut()
        .downcast_mut::<StructBuilder>()
        .expect("an API has an id and a version");
    for (id, version) in values {
        column::<FixedSizeBinaryBuilder>(items, 0).append_value(id)?;
        column::<UInt32Builder>(items, 1).append_value(*version);
        items.append(true);
    }
    builder.append(true);
    Ok(())
}
