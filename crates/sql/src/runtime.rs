use core::ops::RangeInclusive;
use std::fmt;
use std::sync::Arc;

use arrow::array::builder::NullBufferBuilder;
use arrow::array::{
    Array as _, AsArray as _, FixedSizeBinaryBuilder, RecordBatch, StringBuilder, StructArray,
    UInt32Builder,
};
use arrow::datatypes::{DataType, Field, FieldRef, Fields, Schema, SchemaRef};
use datafusion::catalog::view::ViewTable;
use datafusion::common::{Column, DataFusionError, Result, ScalarValue};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::ptr_eq::PtrEq;
use datafusion::logical_expr::{
    ColumnarValue, LogicalPlan, LogicalPlanBuilder, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, Volatility,
};
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::physical_plan::streaming::PartitionStream;
use datafusion::prelude;
use shukuzo_store::{Store, code};

use crate::relation::Fixed;
use crate::session::execution::reader::{Reader, Source};
use crate::{preparation, table};

/// The length of a code hash, in bytes.
const HASH_BYTES: usize = 32;

/// The length of a code hash as the width of an Arrow column.
const HASH_WIDTH: i32 = 32;

fn version() -> Vec<Field> {
    vec![
        Field::new("spec_name", DataType::Utf8, false),
        Field::new("spec_version", DataType::UInt32, false),
    ]
}

pub(crate) fn fields() -> SchemaRef {
    let mut fields = vec![
        Field::new("first_block", DataType::UInt32, false),
        Field::new("last_block", DataType::UInt32, false),
    ];
    fields.extend(version());
    fields.push(Field::new("code_hash", DataType::FixedSizeBinary(HASH_WIDTH), false));
    Arc::new(Schema::new(fields))
}

pub(crate) fn table(prepared: &preparation::Preparation) -> Result<ViewTable> {
    let view = prepared.view();
    let start = view.starting_state().map_err(crate::error::external("runtimes"))?;
    let schema = Arc::new(fields().project(&[0, 1, 4])?);
    let runs = Runs {
        source: Arc::clone(prepared.source()),
        states: start..=prepared.head().header().number,
        schema,
    };
    let source = Source::Fixed(Fixed::Runtimes);
    let table = Reader::new(source, runs.states.clone(), Arc::new(runs), None);
    let plan = LogicalPlanBuilder::scan(
        source.name(),
        datafusion::datasource::provider_as_source(Arc::new(table)),
        None,
    )?
    .build()?;
    columns(view.store(), plan)
}

#[derive(Debug)]
struct Runs {
    source: Arc<code::Capture>,
    states: RangeInclusive<u32>,
    schema: SchemaRef,
}

pub(crate) struct Run {
    first: u32,
    last: u32,
    hash: [u8; HASH_BYTES],
}

pub(crate) fn runs(
    source: &code::Capture,
    states: &RangeInclusive<u32>,
    charge: &mut shukuzo_core::memory::Charge,
) -> Result<Vec<Run>> {
    let mut runs = Vec::<Run>::new();
    let sources = source.sources();
    charge
        .reserve(&mut runs, sources.len())
        .map_err(shukuzo_store::StoreError::from)
        .map_err(crate::error::external("runtimes"))?;
    let captured = sources
        .filter_map(|(span, value)| preparation::overlap(span, states).map(|range| (range, value)));
    for typed in code::typing(captured, states) {
        let block = *typed.blocks.start();
        let identity = typed
            .value
            .map(code::Source::identity)
            .transpose()
            .map_err(crate::error::external("runtimes"));
        let Some(Some(code)) = identity.map_err(|error| error.context(format!("block {block}")))?
        else {
            return Err(crate::error::external("runtimes")(
                shukuzo_store::StoreError::MissingCode { block },
            ));
        };
        if let Some(previous) = runs.last_mut()
            && previous.hash == code.hash
        {
            previous.last = *typed.blocks.end();
        } else {
            runs.push(Run { first: block, last: *typed.blocks.end(), hash: code.hash });
        }
    }
    Ok(runs)
}

impl PartitionStream for Runs {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let source = Arc::clone(&self.source);
        let schema = Arc::clone(&self.schema);
        let batch_size = ctx.session_config().batch_size();
        let states = self.states.clone();
        table::stream("runtimes", Arc::clone(&schema), ctx, move |output| {
            let mut charge = table::charge(Arc::new(output.new_empty()))?;
            Ok(Batches {
                runs: runs(&source, &states, &mut charge)?.into_iter(),
                batch_size,
                schema,
                output: Arc::clone(output),
                charge,
            })
        })
    }
}

struct Batches {
    runs: std::vec::IntoIter<Run>,
    batch_size: usize,
    schema: SchemaRef,
    output: Arc<datafusion::execution::memory_pool::MemoryReservation>,
    #[expect(dead_code, reason = "keeps the runs charged until the iterator drops")]
    charge: shukuzo_core::memory::Charge,
}

impl Iterator for Batches {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        let rows = self.runs.len().min(self.batch_size);
        if rows == 0 {
            return None;
        }
        if let Err(error) = self.output.try_resize(rows * (HASH_BYTES + 2 * size_of::<u32>())) {
            return Some(Err(error));
        }
        let mut first = UInt32Builder::with_capacity(rows);
        let mut last = UInt32Builder::with_capacity(rows);
        let mut hashes = FixedSizeBinaryBuilder::with_capacity(rows, HASH_WIDTH);
        for run in self.runs.by_ref().take(rows) {
            first.append_value(run.first);
            last.append_value(run.last);
            hashes.append_value(run.hash).expect("each hash has the column's width");
        }
        Some(
            RecordBatch::try_new(
                Arc::clone(&self.schema),
                vec![Arc::new(first.finish()), Arc::new(last.finish()), Arc::new(hashes.finish())],
            )
            .map_err(DataFusionError::from),
        )
    }
}

#[derive(PartialEq, Eq, Hash)]
struct Version {
    store: PtrEq<Arc<Store>>,
    signature: Signature,
    fields: Fields,
}

impl fmt::Debug for Version {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Version").field("signature", &self.signature).finish_non_exhaustive()
    }
}

impl ScalarUDFImpl for Version {
    fn name(&self) -> &str {
        "Core_version"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arguments: &[DataType]) -> Result<DataType> {
        Ok(DataType::Struct(self.fields.clone()))
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs<'_>) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Struct(self.fields.clone()),
            args.arg_fields.iter().any(|field| field.is_nullable()),
        )))
    }

    fn is_strict(&self) -> bool {
        true
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = args.args.iter().all(|input| matches!(input, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };

        let [input] = args.args.as_slice() else {
            return Err(DataFusionError::Internal(String::from("Core_version takes one argument")));
        };
        let hashes = input.to_array(rows)?;
        // reason: the exact signature fixes the coerced input array.
        let hashes = hashes.as_fixed_size_binary();
        let mut versions = UInt32Builder::with_capacity(rows);
        let mut names = StringBuilder::with_capacity(rows, 0);
        let mut nulls = NullBufferBuilder::new(rows);
        for index in 0..rows {
            if hashes.is_null(index) {
                versions.append_null();
                names.append_null();
                nulls.append_null();
                continue;
            }
            // reason: the exact FixedSizeBinary(32) signature fixes the hash length.
            let hash = <[u8; HASH_BYTES]>::try_from(hashes.value(index))
                .expect("the signature fixes a 32-byte hash");
            let version =
                self.store.runtime_version(&hash).map_err(crate::error::external("runtime"))?;
            if i32::try_from(names.values_slice().len() + version.spec_name.len()).is_err() {
                return Err(DataFusionError::from(arrow::error::ArrowError::MemoryError(
                    String::from("runtime field exceeds Arrow offset capacity"),
                ))
                .context("runtime"));
            }

            versions.append_value(version.spec_version);
            names.append_value(version.spec_name.as_ref());
            nulls.append_non_null();
        }
        let array = Arc::new(StructArray::try_new(
            self.fields.clone(),
            vec![Arc::new(names.finish()), Arc::new(versions.finish())],
            nulls.finish(),
        )?);
        let output = if scalar {
            ColumnarValue::Scalar(ScalarValue::try_from_array(array.as_ref(), 0)?)
        } else {
            ColumnarValue::Array(array)
        };

        Ok(output)
    }
}

pub(crate) fn columns(store: &Arc<Store>, plan: LogicalPlan) -> Result<ViewTable> {
    let inputs = vec![DataType::FixedSizeBinary(HASH_WIDTH)];
    let version = ScalarUDF::from(Version {
        store: PtrEq::from(Arc::clone(store)),
        signature: Signature::exact(inputs, Volatility::Immutable),
        fields: Fields::from(version()),
    });
    let plan = LogicalPlanBuilder::from(plan)
        .project([
            prelude::col("first_block"),
            prelude::col("last_block"),
            prelude::col("code_hash"),
            version.call(vec![prelude::col("code_hash")]).alias("Core_version"),
        ])?
        .project([
            prelude::col("first_block"),
            prelude::col("last_block"),
            datafusion::functions::core::expr_fn::get_field(
                prelude::col(Column::from_name("Core_version")),
                "spec_name",
            )
            .alias("spec_name"),
            datafusion::functions::core::expr_fn::get_field(
                prelude::col(Column::from_name("Core_version")),
                "spec_version",
            )
            .alias("spec_version"),
            prelude::col("code_hash"),
        ])?
        .build()?;
    Ok(ViewTable::new(plan, None))
}
