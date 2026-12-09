use crate::error::external;
use crate::preparation::overlap;
use crate::table;
use arrow::array::builder::NullBufferBuilder;
use arrow::array::{
    Array as _, AsArray as _, BinaryBuilder, BooleanBuilder, FixedSizeBinaryBuilder, RecordBatch,
    StringBuilder, StructArray, UInt8Builder, UInt32Builder, UInt64Builder,
};
use arrow::datatypes::{DataType, Field, FieldRef, Fields, Schema, SchemaRef};
use datafusion::catalog::streaming::StreamingTable;
use datafusion::catalog::view::ViewTable;
use datafusion::common::{Column, DataFusionError, Result, ScalarValue};
use datafusion::datasource::provider_as_source;
use datafusion::execution::TaskContext;

use datafusion::functions::core::expr_fn::get_field;
use datafusion::logical_expr::ptr_eq::PtrEq;
use datafusion::logical_expr::{
    ColumnarValue, LogicalPlan, LogicalPlanBuilder, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, Volatility, create_udf,
};
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::physical_plan::streaming::PartitionStream;
use datafusion::prelude::col;

use core::ops::RangeInclusive;
use shukuzo_store::{Store, code};
use sp_core::H256;
use sp_core::traits::CallContext;
use std::fmt;
use std::sync::Arc;

/// The length of a code hash or a metadata identity, in bytes.
const HASH_LEN: usize = 32;

/// The length of a code hash or a metadata identity as the width of an Arrow column.
const HASH_WIDTH: i32 = 32;

pub(crate) fn history_fields() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("context", DataType::Utf8, false),
        Field::new("from_block", DataType::UInt64, false),
        Field::new("to_block", DataType::UInt64, false),
        Field::new("code_hash", DataType::FixedSizeBinary(HASH_WIDTH), false),
        Field::new("source", DataType::Utf8, false),
        Field::new("new_runtime", DataType::Boolean, true),
        Field::new("substitute_specification", DataType::FixedSizeBinary(HASH_WIDTH), true),
        Field::new("substitute_from_block", DataType::UInt64, true),
    ]))
}

pub(crate) fn history(
    preparation: &Arc<crate::preparation::Preparation>,
    blocks: RangeInclusive<u32>,
) -> Result<ViewTable> {
    let schema = history_fields();
    let source =
        StreamingTable::try_new(Arc::clone(&schema), history_sources(preparation, &blocks)?)?;
    let plan =
        LogicalPlanBuilder::scan("runtime_history", provider_as_source(Arc::new(source)), None)?;
    Ok(ViewTable::new(plan.build()?, None))
}

fn history_sources(
    preparation: &Arc<crate::preparation::Preparation>,
    blocks: &RangeInclusive<u32>,
) -> Result<Vec<Arc<dyn PartitionStream>>> {
    let first = blocks.start().saturating_sub(1);
    let mut sources =
        vec![versions(preparation, blocks, first..=*blocks.end(), first, CallContext::Offchain)?];
    let executed = first.max(1)..=*blocks.end();
    if !executed.is_empty() {
        let states = code::parents(&executed);
        sources.push(versions(
            preparation,
            blocks,
            states,
            *executed.start(),
            CallContext::Onchain,
        )?);
    }
    Ok(sources)
}

/// The partition of the runtime history that reads `states` under `context`.
fn versions(
    preparation: &Arc<crate::preparation::Preparation>,
    blocks: &RangeInclusive<u32>,
    states: RangeInclusive<u32>,
    first: u32,
    context: CallContext,
) -> Result<Arc<dyn PartitionStream>> {
    let version = Versions {
        first,
        source: Arc::clone(preparation.source()),
        states,
        context,
        blocks: blocks.clone(),
        schema: history_fields(),
        specification: preparation.source().chain().identity(preparation.head().header().number).1,
    };
    let mut charge = preparation.source().charge().map_err(external("runtime_history"))?;
    let rows = version.runs(&mut charge)?;
    Ok(Arc::new(VersionRows { version, rows: Arc::new(HistoryRows { rows, _charge: charge }) }))
}

#[derive(Debug, Clone)]
struct Versions {
    first: u32,
    source: Arc<code::Capture>,
    states: RangeInclusive<u32>,
    context: CallContext,
    blocks: RangeInclusive<u32>,
    schema: SchemaRef,
    specification: H256,
}

/// The code that ran and the source that supplied it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Identity {
    hash: [u8; HASH_LEN],
    origin: Origin,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Origin {
    Genesis,
    Stored,
    Substitute(u32),
    Override,
}

#[derive(Debug)]
struct RuntimeRow {
    states: RangeInclusive<u32>,
    code: Identity,
}

const _: () = assert!(size_of::<RuntimeRow>() <= 64, "runtime intervals are retained by value");

fn identity(
    source: &code::Source,
    context: CallContext,
    block: u32,
) -> Result<Identity, shukuzo_store::StoreError> {
    if !source.replacement_possible() {
        return Ok(Identity { hash: source.stored_hash().0, origin: Origin::Stored });
    }
    let selected =
        source.prepare(context)?.ok_or(shukuzo_store::StoreError::MissingCode { block })?;
    let origin = if let Some(from) = selected.substitute() {
        Origin::Substitute(from)
    } else if selected.is_override() {
        Origin::Override
    } else {
        Origin::Stored
    };
    Ok(Identity { hash: selected.code().hash(), origin })
}

#[derive(Debug)]
struct VersionRows {
    version: Versions,
    rows: Arc<HistoryRows>,
}

#[derive(Debug)]
struct HistoryRows {
    rows: Vec<RuntimeRow>,
    _charge: shukuzo_core::memory::Charge,
}

impl PartitionStream for VersionRows {
    fn schema(&self) -> &SchemaRef {
        &self.version.schema
    }

    fn execute(&self, ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let version = self.version.clone();
        let source = Arc::clone(&self.rows);
        let batch_size = ctx.session_config().batch_size();
        table::stream("runtime", Arc::clone(&self.version.schema), ctx, move |output, _active| {
            let runs = Arc::clone(&source);
            let mut previous = None;
            let mut at = 0;
            let output = Arc::clone(output);
            Ok(core::iter::from_fn(move || {
                let runs = &runs.rows;
                if at == runs.len() {
                    return None;
                }
                let end = (runs.len() - at).min(batch_size) + at;
                // reason: `at` is below the run count and `end` is at most the run count.
                let rows = runs.get(at..end).expect("the batch lies within the runs");
                at = end;
                let bytes = rows.len().max(1).saturating_mul(144).saturating_add(8 * 256);
                if let Err(error) = output.try_resize(bytes) {
                    return Some(Err(error.context("runtime")));
                }
                Some(version.batch(rows, &mut previous).map_err(|error| error.context("runtime")))
            }))
        })
    }
}

impl Versions {
    fn runs(&self, charge: &mut shukuzo_core::memory::Charge) -> Result<Vec<RuntimeRow>> {
        let offset = u32::from(self.context == CallContext::Onchain);
        let mut next = u64::from(*self.states.start());
        let mut rows = Vec::<RuntimeRow>::new();
        for (range, source) in self.source.sources() {
            let Some(states) = overlap(range, &self.states) else { continue };
            let block = *states.start() + offset;
            if next != u64::from(*states.start()) {
                return Err(unknown(next + u64::from(offset)));
            }
            let Some(source) = source else { return Err(unknown(u64::from(block))) };
            let code =
                identity(source, self.context, block).map_err(external("runtime_history"))?;
            let last = *states.end();
            let first = if self.context == CallContext::Offchain && block == 0 {
                let genesis = Identity { hash: code.hash, origin: Origin::Genesis };
                charge
                    .reserve(&mut rows, 1)
                    .map_err(shukuzo_store::StoreError::from)
                    .map_err(external("runtime_history"))?;
                rows.push(RuntimeRow { states: 0..=0, code: genesis });
                1
            } else {
                *states.start()
            };
            if first <= last {
                if let Some(previous) = rows.last_mut()
                    && previous.code == code
                {
                    previous.states = *previous.states.start()..=last;
                } else {
                    charge
                        .reserve(&mut rows, 1)
                        .map_err(shukuzo_store::StoreError::from)
                        .map_err(external("runtime_history"))?;
                    rows.push(RuntimeRow { states: first..=last, code });
                }
            }
            next = u64::from(last) + 1;
        }
        if next <= u64::from(*self.states.end()) {
            return Err(unknown(next + u64::from(offset)));
        }
        Ok(rows)
    }

    /// The batch of the runtime history of `rows`; `previous` is the code hash of the run before
    /// them, and holds the last of theirs afterwards. An empty slice emits only genesis.
    fn batch(
        &self,
        rows: &[RuntimeRow],
        previous: &mut Option<[u8; HASH_LEN]>,
    ) -> Result<RecordBatch> {
        let state = *self.states.start();
        let lower = u64::from(*self.blocks.start());
        let upper = u64::from(*self.blocks.end()) + 1;
        let count = rows.len().max(1);
        let mut contexts = StringBuilder::with_capacity(count, count * 9);
        let mut from = UInt64Builder::with_capacity(count);
        let mut to = UInt64Builder::with_capacity(count);
        let mut hashes = FixedSizeBinaryBuilder::with_capacity(count, HASH_WIDTH);
        let mut sources = StringBuilder::with_capacity(count, count * 10);
        let mut new_runtimes = BooleanBuilder::with_capacity(count);
        let mut specifications = FixedSizeBinaryBuilder::with_capacity(count, HASH_WIDTH);
        let mut substitutes = UInt64Builder::with_capacity(count);
        for RuntimeRow { states: range, code } in rows {
            let start = u64::from(self.first) + u64::from(*range.start() - state);
            let stop = u64::from(self.first) + u64::from(*range.end() - state) + 1;
            let new_runtime = is_new(range, previous.as_ref(), &code.hash);
            *previous = Some(code.hash);
            if stop <= lower || start >= upper {
                continue;
            }
            contexts.append_value(match self.context {
                CallContext::Offchain => "state",
                CallContext::Onchain => "execution",
            });
            from.append_value(start.max(lower));
            to.append_value(stop.min(upper));
            hashes.append_value(code.hash)?;
            new_runtimes.append_option(if start < lower { Some(false) } else { new_runtime });
            let source = match code.origin {
                Origin::Genesis => "genesis",
                Origin::Stored => "stored",
                Origin::Substitute(_) => "substitute",
                Origin::Override => "override",
            };
            sources.append_value(source);
            if let Origin::Substitute(substituted) = code.origin {
                specifications.append_value(self.specification.as_bytes())?;
                substitutes.append_value(u64::from(substituted));
            } else {
                specifications.append_null();
                substitutes.append_null();
            }
        }
        Ok(RecordBatch::try_new(
            Arc::clone(&self.schema),
            vec![
                Arc::new(contexts.finish()),
                Arc::new(from.finish()),
                Arc::new(to.finish()),
                Arc::new(hashes.finish()),
                Arc::new(sources.finish()),
                Arc::new(new_runtimes.finish()),
                Arc::new(specifications.finish()),
                Arc::new(substitutes.finish()),
            ],
        )?)
    }
}

fn unknown(block: u64) -> DataFusionError {
    DataFusionError::Execution(format!(
        "runtime_history cannot establish the runtime at block {block}"
    ))
}

/// Whether the runtime `selected` over `range` is new, given the `previous` run's code hash, or
/// `None` when that is not known.
fn is_new(
    range: &RangeInclusive<u32>,
    previous: Option<&[u8; HASH_LEN]>,
    selected: &[u8; HASH_LEN],
) -> Option<bool> {
    if *range.start() == 0 { Some(true) } else { previous.map(|hash| hash != selected) }
}

fn version() -> Vec<Field> {
    vec![
        Field::new("spec_version", DataType::UInt32, false),
        Field::new("spec_name", DataType::Utf8, false),
        Field::new("system_version", DataType::UInt8, false),
    ]
}

pub(crate) fn fields() -> SchemaRef {
    let mut fields = vec![
        Field::new("code_hash", DataType::FixedSizeBinary(HASH_WIDTH), false),
        Field::new("code", DataType::Binary, false),
    ];
    fields.extend(version());
    fields.push(Field::new("metadata_identity", DataType::FixedSizeBinary(HASH_WIDTH), true));
    Arc::new(Schema::new(fields))
}

pub(crate) fn table(store: &Arc<Store>, source: &Arc<code::Capture>) -> Result<ViewTable> {
    let schema = Arc::new(fields().project(&[0, 1])?);
    let table = StreamingTable::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Code { source: Arc::clone(source), schema })],
    )?;
    let plan =
        LogicalPlanBuilder::scan("runtimes", provider_as_source(Arc::new(table)), None)?.build()?;
    columns(store, plan)
}

#[derive(Debug)]
struct Code {
    source: Arc<code::Capture>,
    schema: SchemaRef,
}

impl PartitionStream for Code {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let source = Arc::clone(&self.source);
        let schema = Arc::clone(&self.schema);
        let batch_size = ctx.session_config().batch_size();
        table::stream("runtime", Arc::clone(&schema), ctx, move |output, _active| {
            let budget =
                table::budget(Arc::new(output.new_empty())).map_err(external("runtime"))?;
            let mut blobs = source.blobs(&budget).map_err(external("runtime"))?.peekable();
            let mut staging = budget
                .charge(0)
                .map_err(shukuzo_store::StoreError::from)
                .map_err(external("runtime"))?;
            let output = Arc::clone(output);
            Ok(core::iter::from_fn(move || {
                blob_batch(&mut blobs, batch_size, &schema, &output, &mut staging.split(0))
                    .map_err(|error| error.context("runtime"))
                    .transpose()
            }))
        })
    }
}

/// The next batch of the code blobs, reserving exactly its three Arrow buffers before copying.
fn blob_batch(
    blobs: &mut core::iter::Peekable<code::BlobRows>,
    batch_size: usize,
    schema: &SchemaRef,
    output: &datafusion::execution::memory_pool::MemoryReservation,
    stage: &mut shukuzo_core::memory::Charge,
) -> Result<Option<RecordBatch>> {
    let mut group = Vec::new();
    let mut bytes = 0;
    while group.len() < batch_size && bytes < table::BATCH_BYTES {
        let Some(next) = blobs.peek() else { break };
        if let Ok(next) = next
            && !group.is_empty()
            && bytes + next.bytes().len() > table::BATCH_BYTES
        {
            break;
        }
        let blob = blobs.next().expect("peeked a runtime blob").map_err(external("runtime"))?;
        bytes += blob.bytes().len();
        if i32::try_from(bytes).is_err() {
            return Err(DataFusionError::from(arrow::error::ArrowError::MemoryError(
                String::from("runtime field exceeds Arrow offset capacity"),
            )));
        }
        if group.len() == group.capacity() {
            let additional = group.capacity().max(1).min(batch_size - group.len());
            stage
                .reserve(&mut group, additional)
                .map_err(shukuzo_store::StoreError::from)
                .map_err(external("runtime"))?;
        }
        group.push(blob);
    }
    let rows = group.len();
    if rows == 0 {
        return Ok(None);
    }
    let capacity = [rows * HASH_LEN, (rows + 1) * size_of::<i32>(), bytes]
        .map(|length| length.next_multiple_of(arrow::alloc::ALIGNMENT));
    output.try_resize(capacity.into_iter().sum())?;
    let mut hashes = FixedSizeBinaryBuilder::with_capacity(rows, HASH_WIDTH);
    let mut codes = BinaryBuilder::with_capacity(rows, bytes);
    for blob in group {
        hashes.append_value(blob.hash())?;
        codes.append_value(blob.bytes());
    }
    Ok(Some(RecordBatch::try_new(
        Arc::clone(schema),
        vec![Arc::new(hashes.finish()), Arc::new(codes.finish())],
    )?))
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
        let mut systems = UInt8Builder::with_capacity(rows);
        let mut nulls = NullBufferBuilder::new(rows);
        for index in 0..rows {
            if hashes.is_null(index) {
                versions.append_null();
                names.append_null();
                systems.append_null();
                nulls.append_null();
                continue;
            }
            // reason: the exact FixedSizeBinary(32) signature fixes the hash length.
            let hash = <[u8; HASH_LEN]>::try_from(hashes.value(index))
                .expect("the signature fixes a 32-byte hash");
            let version = self.store.runtime_version(&hash).map_err(external("runtime"))?;
            if i32::try_from(names.values_slice().len() + version.spec_name.len()).is_err() {
                return Err(DataFusionError::from(arrow::error::ArrowError::MemoryError(
                    String::from("runtime field exceeds Arrow offset capacity"),
                ))
                .context("runtime"));
            }

            versions.append_value(version.spec_version);
            names.append_value(version.spec_name.as_ref());
            systems.append_value(version.system_version);
            nulls.append_non_null();
        }
        let array = Arc::new(StructArray::try_new(
            self.fields.clone(),
            vec![Arc::new(versions.finish()), Arc::new(names.finish()), Arc::new(systems.finish())],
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
        signature: Signature::exact(inputs.clone(), Volatility::Immutable),
        fields: Fields::from(version()),
    });
    let store = Arc::clone(store);
    let identity = create_udf(
        "metadata_identity",
        inputs,
        DataType::FixedSizeBinary(HASH_WIDTH),
        Volatility::Immutable,
        Arc::new(move |arguments| {
            let arrays = ColumnarValue::values_to_arrays(arguments)?;
            // reason: the exact signature fixes the coerced input arrays.
            let [input] = arrays.as_slice() else {
                return Err(DataFusionError::Internal(String::from(
                    "metadata_identity takes one argument",
                )));
            };
            let hashes = input.as_fixed_size_binary();
            let mut identities = FixedSizeBinaryBuilder::with_capacity(hashes.len(), HASH_WIDTH);
            for value in hashes.iter() {
                match value {
                    Some(value) => {
                        // reason: the exact FixedSizeBinary(32) signature fixes the hash length.
                        let hash = <[u8; HASH_LEN]>::try_from(value)
                            .expect("the signature fixes a 32-byte hash");
                        let identity =
                            store.metadata_identity(&hash).map_err(external("runtime"))?;
                        identities.append_value(identity)?;
                    }
                    None => identities.append_null(),
                }
            }
            Ok(ColumnarValue::Array(Arc::new(identities.finish())))
        }),
    );
    let plan = LogicalPlanBuilder::from(plan)
        .project([
            col("code_hash"),
            col("code"),
            version.call(vec![col("code_hash")]).alias("Core_version"),
        ])?
        .project([
            col("code_hash"),
            col("code"),
            get_field(col(Column::from_name("Core_version")), "spec_version").alias("spec_version"),
            get_field(col(Column::from_name("Core_version")), "spec_name").alias("spec_name"),
            get_field(col(Column::from_name("Core_version")), "system_version")
                .alias("system_version"),
            identity.call(vec![col("code_hash")]).alias("metadata_identity"),
        ])?
        .build()?;

    Ok(ViewTable::new(plan, None))
}
