use crate::error::{SqlError, external};
use crate::tables::Statement;
use crate::{status, table};
use arrow::array::{ArrayRef, NullArray, RecordBatch, UInt32Array};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use core::ops::RangeInclusive;
use datafusion::catalog::streaming::StreamingTable;
use datafusion::catalog::view::ViewTable;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::datasource::provider_as_source;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryLimit};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::LogicalPlanBuilder;
use datafusion::physical_plan::streaming::PartitionStream;
use parity_scale_codec::{Compact, Decode, DecodeAll as _};
use sc_client_api::CallExecutor;
use sc_client_api::backend::Backend as _;
use shukuzo_core::block::Block;
use shukuzo_core::decode::DecodeError;
use shukuzo_core::decode::program::Program;
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::alignment::Domain;
use shukuzo_store::finality::Finalized;
use shukuzo_store::{ErrorKind, Store, StoreError, schema};
use sp_core::H256;
use sp_runtime::generic::BlockId;
use std::fmt;
use std::sync::Arc;

mod declared;
mod output;
#[cfg(test)]
mod tests;

/// The length of a `twox_128` hash, in bytes.
const TWOX128_LEN: usize = 16;

/// `frame_support::view_functions::ViewFunctionId`, which the runtime returns inside its dispatch error.
#[derive(Debug, Decode)]
#[expect(dead_code, reason = "read only by the error's Debug form")]
struct ViewFunctionId {
    prefix: [u8; TWOX128_LEN],
    suffix: [u8; TWOX128_LEN],
}

/// `frame_support::view_functions::ViewFunctionDispatchError`, the error a `RuntimeViewFunction`
/// call returns.
#[derive(Debug)]
enum ViewFunctionDispatchError {
    NotImplemented,
    NotFound(#[expect(dead_code, reason = "read only by the error's Debug form")] ViewFunctionId),
    Codec,
}

impl Decode for ViewFunctionDispatchError {
    fn decode<I: parity_scale_codec::Input>(
        input: &mut I,
    ) -> Result<Self, parity_scale_codec::Error> {
        match input.read_byte()? {
            0 => Ok(Self::NotImplemented),
            1 => Ok(Self::NotFound(ViewFunctionId::decode(input)?)),
            2 => Ok(Self::Codec),
            _ => Err(parity_scale_codec::Error::from("unknown view function dispatch error")),
        }
    }
}

/// The executing node's call executor, also used by `state_call`.
pub(crate) type Executor =
    dyn CallExecutor<Block, Error = sc_executor::error::Error, Backend = Store> + Send + Sync;

#[derive(Clone, Copy)]
pub(crate) enum Function {
    Api,
    View,
}

impl Function {
    const fn kind(self) -> &'static str {
        match self {
            Self::Api => "runtime API",
            Self::View => "view function",
        }
    }
}

pub(crate) struct Request {
    pub function: Function,
    pub owner: String,
    pub name: String,
    pub blocks: RangeInclusive<u32>,
    pub inputs: Vec<ScalarValue>,
}

impl fmt::Display for Request {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}.{}", self.function.kind(), self.owner, self.name)
    }
}

/// Decodes the three block arguments normalized by the binder.
pub(crate) fn blocks(
    name: &str,
    point: &ScalarValue,
    first: &ScalarValue,
    last: &ScalarValue,
    head: u32,
) -> Result<RangeInclusive<u32>> {
    let (ScalarValue::UInt32(point), ScalarValue::UInt32(first), ScalarValue::UInt32(last)) =
        (point, first, last)
    else {
        return Err(DataFusionError::Internal(String::from(
            "unbound runtime call block arguments",
        )));
    };
    let range = match (point, first, last) {
        (Some(block), None, None) => *block..=*block,
        (None, Some(first), Some(last)) => *first..=*last,
        (None, Some(first), None) => *first..=head,
        (None, None, None) => head..=head,
        (Some(_), _, _) => {
            return Err(DataFusionError::Plan(format!(
                "{name} cannot combine block with block_start or block_end"
            )));
        }
        (None, None, Some(_)) => {
            return Err(DataFusionError::Plan(format!(
                "{name} needs block_start before block_end"
            )));
        }
    };
    if range.is_empty() || *range.end() > head {
        return Err(DataFusionError::Plan(format!(
            "invalid {name} range {}..={} at session block {head}",
            range.start(),
            range.end()
        )));
    }
    Ok(range)
}

/// Holds the range's lowest finalized state. Pruning preserves states above the lowest pin.
#[clippy::has_significant_drop]
struct Pin {
    store: Arc<Store>,
    hash: H256,
}

fn require_state(
    statement: &Statement,
    request: &Request,
    blocks: &RangeInclusive<u32>,
) -> Result<()> {
    statement
        .view
        .require_state_range(&statement.tables.head, blocks)
        .map_err(external("runtime call state coverage"))
        .map_err(|error| error.context(format!("{request} over blocks {blocks:?}")))
}

impl Pin {
    fn new(statement: &Statement, request: &Request) -> Result<Self> {
        let tables = &statement.tables;
        require_state(statement, request, &request.blocks)?;
        let first = *request.blocks.start();
        let finalized = statement
            .view
            .finalized(Some(&BlockId::Number(first)))
            .map_err(external("runtime call"))?;
        let hash = finalized_hash(finalized.as_ref(), first)?;
        tables
            .store
            .pin_block(hash)
            .map_err(pinned)
            .map_err(|error| error.context(format!("{request} at block {first}")))?;
        let pin = Self { store: Arc::clone(&tables.store), hash };
        Ok(pin)
    }
}

impl Drop for Pin {
    fn drop(&mut self) {
        self.store.unpin_block(self.hash);
    }
}

fn finalized_hash(kept: Option<&Finalized>, block: u32) -> Result<H256> {
    let Some(kept) = kept else {
        return Err(DataFusionError::Execution(format!("block {block} is not kept")));
    };
    Ok(kept.hash())
}

/// A refused pin: `sc-client-db` refuses a block whose state it does not hold with
/// `UnknownBlock`, which SHUKUZO section 11 reports as unavailable history, and any other refusal
/// is the store failing (see [`SqlError::kind`]).
fn pinned(error: sc_client_api::blockchain::Error) -> DataFusionError {
    DataFusionError::External(Box::new(SqlError::PinBlock(Box::new(error))))
}

struct Series {
    pin: Pin,
    executor: Arc<Executor>,
    export: String,
    name: String,
    view: Option<String>,
    runs: Vec<declared::Call>,
    domain: Option<Domain>,
    views: SchemaRef,
    _allocation: Charge,
}

impl Series {
    fn row(
        &self,
        block: u32,
        run: &declared::Call,
        charge: &mut Charge,
        limit: usize,
    ) -> Result<RecordBatch> {
        let hash =
            if block == *self.runs.first().expect("the series has a declaration").blocks.start() {
                self.pin.hash
            } else {
                let finalized = self
                    .pin
                    .store
                    .finalized(Some(&BlockId::Number(block)))
                    .map_err(external("runtime call"))?;
                finalized_hash(finalized.as_ref(), block)?
            };
        let output = output::call(
            self.executor.as_ref(),
            &(hash, block),
            &(&self.export, &run.input),
            charge.split(0),
            limit,
        )?;
        let encoded = output.bytes().len();
        let raw = match &self.view {
            Some(view) => unwrap_view(view, output.bytes())?,
            None => output.bytes(),
        };
        let value = match &self.domain {
            Some(_) => {
                let mut errors = if run.program.uses_errors() {
                    Some(crate::errors::Errors::new(
                        self.pin.store.read_view(),
                        crate::ss58::format(self.pin.store.chain().ss58_format()),
                        crate::errors::ResolutionPoint::Post,
                        charge.split(0),
                    ))
                } else {
                    None
                };
                decode(&run.program, raw, block, errors.as_mut(), charge)
                    .map_err(|error| result_size(error, encoded, limit))?
            }
            None => {
                let mut rest = raw;
                run.program
                    .pass(&mut rest, charge)
                    .map_err(external("runtime call decode"))
                    .map_err(|error| result_size(error, encoded, limit))?;
                if !rest.is_empty() {
                    return Err(result_size(
                        external("runtime call decode")(DecodeError::UnexpectedTrailingBytes),
                        encoded,
                        limit,
                    ));
                }
                Arc::new(NullArray::new(1))
            }
        };
        drop(output);
        self.batch(block, &value, charge).map_err(|error| result_size(error, encoded, limit))
    }

    fn batch(&self, block: u32, value: &ArrayRef, charge: &mut Charge) -> Result<RecordBatch> {
        let Some(target) = self.views.fields().get(1) else {
            return Err(DataFusionError::Internal(String::from("call result has no value field")));
        };
        let value = if value.data_type() == target.data_type() {
            Arc::clone(value)
        } else {
            let converted =
                schema::view_bytes(value.as_ref()).map_err(external("runtime call result"))?;
            charge
                .grow(converted)
                .map_err(StoreError::from)
                .map_err(external("runtime call decode"))?;
            arrow::compute::cast(value, target.data_type())?
        };
        let block = Arc::new(UInt32Array::from(vec![block]));
        Ok(RecordBatch::try_new(Arc::clone(&self.views), vec![block, value])?)
    }
}

fn unwrap_view<'output>(name: &str, mut output: &'output [u8]) -> Result<&'output [u8]> {
    let invalid = external("view function");
    match u8::decode(&mut output).map_err(invalid)? {
        0 => {
            let len = Compact::<u32>::decode(&mut output).map_err(invalid)?.0;
            if usize::try_from(len) != Ok(output.len()) {
                return Err(DataFusionError::Execution(format!(
                    "view function {name}: result length {len} differs from {} remaining bytes",
                    output.len()
                )));
            }
            Ok(output)
        }
        1 => {
            let error = ViewFunctionDispatchError::decode_all(&mut output).map_err(invalid)?;
            Err(DataFusionError::Execution(format!("view function {name}: {error:?}")))
        }
        _ => Err(DataFusionError::Execution(format!("view function {name}: unknown result tag"))),
    }
}

fn decode(
    program: &Program,
    output: &[u8],
    block: u32,
    errors: Option<&mut crate::errors::Errors>,
    charge: &mut Charge,
) -> Result<ArrayRef> {
    let resolver = errors.map(|errors| (block, errors.as_resolver()));
    let (builder, rest) = program
        .decoder(1, charge)
        .and_then(|builder| builder.append_with(output, resolver, charge))
        .map_err(invalid_result)?;
    if !rest.is_empty() {
        return Err(DataFusionError::Execution(format!(
            "runtime call result leaves {} undecoded bytes",
            rest.len()
        )));
    }
    let column = builder.finish(charge).map_err(invalid_result)?;
    Ok(Arc::clone(column.value()))
}

fn result_size(error: DataFusionError, encoded: usize, limit: usize) -> DataFusionError {
    let root = error.find_root();
    let exhausted = matches!(root, DataFusionError::ResourcesExhausted(_))
        || matches!(root, DataFusionError::External(cause) if cause
            .downcast_ref::<SqlError>()
            .is_some_and(|failure| failure.kind() == ErrorKind::Exhausted));
    if exhausted {
        error.context(format!(
            "runtime call result has {encoded} bytes, query memory limit is {limit} bytes"
        ))
    } else {
        error
    }
}

fn invalid_result(error: DecodeError) -> DataFusionError {
    external("runtime call result")(StoreError::from(error))
}

struct Relation(Arc<Series>);

impl fmt::Debug for Relation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Call").field("name", &self.0.name).finish_non_exhaustive()
    }
}

impl PartitionStream for Relation {
    fn schema(&self) -> &SchemaRef {
        &self.0.views
    }

    fn execute(&self, ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let source = Arc::clone(&self.0);
        let limit = ctx.memory_pool().memory_limit();
        table::published_stream(
            "runtime call decode",
            Arc::clone(&source.views),
            ctx,
            move |output| {
                let MemoryLimit::Finite(limit) = limit else {
                    return Err(DataFusionError::ResourcesExhausted(String::from(
                        "runtime calls require a finite query memory limit",
                    )));
                };
                let mut charge = table::charge(Arc::clone(output))?;
                let mut position = source.runs.first().map(|run| (0, *run.blocks.start()));
                Ok(core::iter::from_fn(move || {
                    let (index, block) = position?;
                    let run = source.runs.get(index).expect("the cursor refers to its source run");
                    position = if block < *run.blocks.end() {
                        Some((index, block + 1))
                    } else {
                        source.runs.get(index + 1).map(|next| (index + 1, *next.blocks.start()))
                    };
                    let result =
                        publish(&source, block, run, &mut charge, limit).map_err(|error| {
                            error.context(format!("{} at block {block}", source.name))
                        });
                    Some(result)
                }))
            },
        )
    }
}

fn publish(
    series: &Series,
    block: u32,
    run: &declared::Call,
    charge: &mut Charge,
    limit: usize,
) -> Result<RecordBatch> {
    let mut allocation = charge.split(0);
    let batch = series.row(block, run, &mut allocation, limit)?;
    let bytes = batch.get_array_memory_size();
    allocation.resize(bytes).map_err(StoreError::from).map_err(external("runtime call decode"))?;
    schema::output::owned(batch, allocation).map_err(external("runtime call result"))
}

pub(crate) fn fields(
    statement: &Statement,
    request: &Request,
    layout_block: u32,
) -> Result<SchemaRef> {
    let range = layout_block..=layout_block;
    require_state(statement, request, &range)?;
    let allocation = MemoryConsumer::new("runtime call declarations").register(&statement.pool);
    let mut charge = table::charge(Arc::new(allocation))?;
    let (_, domain) = declared::compile(&statement.view, request, range, &mut charge)?;
    let value = if let Some(domain) = &domain {
        let (field, owner) = domain.field_with_owner();
        statement.retain_field(owner);
        field
    } else {
        Arc::new(Field::new("value", DataType::Null, true))
    };
    let schema =
        Arc::new(Schema::new(vec![Arc::new(Field::new("block", DataType::UInt32, false)), value]));
    Ok(table::views(&schema))
}

pub(crate) fn table(
    statement: &Statement,
    executor: Arc<Executor>,
    request: &Request,
    layout_block: u32,
) -> Result<ViewTable> {
    let (pin, declarations) = if request.blocks.is_empty() {
        // The authored end supplies fields for an empty intersection.
        (None, layout_block..=layout_block)
    } else {
        (Some(Pin::new(statement, request)?), request.blocks.clone())
    };
    let allocation = MemoryConsumer::new("runtime call declarations").register(&statement.pool);
    let mut charge = table::charge(Arc::new(allocation))?;
    let (runs, domain) = declared::compile(&statement.view, request, declarations, &mut charge)?;
    let value = if let Some(domain) = &domain {
        let (field, owner) = domain.field_with_owner();
        statement.retain_field(owner);
        field
    } else {
        Arc::new(Field::new("value", DataType::Null, true))
    };
    let fields =
        Arc::new(Schema::new(vec![Arc::new(Field::new("block", DataType::UInt32, false)), value]));
    let views = table::views(&fields);
    let Some(pin) = pin else { return Ok(ViewTable::new(table::empty(views)?, None)) };
    let export = match request.function {
        Function::Api => {
            frame_decode::runtime_apis::encode_runtime_api_name(&request.owner, &request.name)
        }
        Function::View => String::from(frame_decode::view_functions::RUNTIME_API_NAME),
    };
    let view = match request.function {
        Function::Api => None,
        Function::View => Some(format!("{}.{}", request.owner, request.name)),
    };
    let series = Series {
        pin,
        executor,
        export,
        name: format!("{request}"),
        view,
        runs,
        domain,
        views: Arc::clone(&views),
        _allocation: charge,
    };
    let relation = StreamingTable::try_new(views, vec![Arc::new(Relation(Arc::new(series)))])?;
    let plan =
        LogicalPlanBuilder::scan("call", provider_as_source(Arc::new(relation)), None)?.build()?;
    status::table(statement, plan, None, request.blocks.clone())
}
