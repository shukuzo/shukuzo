use crate::error::{SqlError, external};
use crate::tables::Statement;
use crate::{arguments, status, table};
use arrow::array::{ArrayRef, RecordBatch};
use arrow::datatypes::SchemaRef;
use datafusion::catalog::streaming::StreamingTable;
use datafusion::catalog::view::ViewTable;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::datasource::provider_as_source;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::LogicalPlanBuilder;
use datafusion::physical_plan::streaming::PartitionStream;
use frame_decode::runtime_apis::RuntimeApiTypeInfo as _;
use frame_decode::view_functions::ViewFunctionTypeInfo as _;
use frame_metadata::RuntimeMetadata;
use parity_scale_codec::{Decode, DecodeAll as _, Encode as _};
use sc_client_api::CallExecutor;
use sc_client_api::backend::Backend as _;
use shukuzo_core::block::Block;
use shukuzo_core::decode::program::Program;
use shukuzo_core::encode;
use shukuzo_core::memory::Charge;
use shukuzo_store::Store;
use shukuzo_store::runtime::Metadata;
use sp_core::H256;
use sp_core::traits::CallContext;
use sp_runtime::generic::BlockId;
use std::fmt;
use std::sync::Arc;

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

/// The executing node's call executor, its client's `ExecutorProvider::Executor`, which answers
/// `state_call` at a block's own state.
pub(crate) type Executor =
    dyn CallExecutor<Block, Error = sc_executor::error::Error, Backend = Store> + Send + Sync;

/// The runtime API method `api`, `method` of the code at `block`, its inputs encoded from `values`
/// and its result decoded, both by the runtime API declaration of that code's metadata. The call
/// executes when the relation is read, never when it is planned.
pub(crate) fn runtime_call(
    statement: &Statement,
    executor: Arc<Executor>,
    block: u32,
    api: &str,
    method: &str,
    values: &[ScalarValue],
) -> Result<ViewTable> {
    let (hash, metadata) = at(statement, block)?;
    let store = Arc::clone(&statement.tables.store);
    #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
    let info = match &metadata.original().1 {
        RuntimeMetadata::V15(declared) => declared.runtime_api_info(api, method),
        RuntimeMetadata::V16(declared) => declared.runtime_api_info(api, method),
        declared => {
            return Err(DataFusionError::Plan(format!(
                "metadata V{} at block {block} declares no runtime API",
                declared.version()
            )));
        }
    }
    .map_err(|error| DataFusionError::Plan(format!("{error}")))?;
    let roots: Vec<_> = info.inputs.iter().map(|input| (&*input.name, input.id)).collect();
    let input = encode(&store, &metadata, &roots, values)?;
    table(
        statement,
        Call::new(
            store,
            executor,
            &hash,
            frame_decode::runtime_apis::encode_runtime_api_name(api, method),
            input,
            None,
            Output { metadata: &metadata, id: info.output_id },
        )?,
        block,
    )
}

/// `pallet.name`, a view function of the metadata at `block`, through the `RuntimeViewFunction`
/// runtime API of the code at that block; a code without that API refuses with the executor's
/// error when the relation is read.
pub(crate) fn view_function(
    statement: &Statement,
    executor: Arc<Executor>,
    block: u32,
    pallet: &str,
    name: &str,
    values: &[ScalarValue],
) -> Result<ViewTable> {
    let (hash, metadata) = at(statement, block)?;
    let store = Arc::clone(&statement.tables.store);
    let RuntimeMetadata::V16(declared) = &metadata.original().1 else {
        return Err(DataFusionError::Plan(format!(
            "metadata V{} at block {block} declares no view function",
            metadata.original().1.version()
        )));
    };
    let info = declared
        .view_function_info(pallet, name)
        .map_err(|error| DataFusionError::Plan(format!("{error}")))?;
    let roots: Vec<_> = info.inputs.iter().map(|input| (&*input.name, input.id)).collect();
    let input = encode(&store, &metadata, &roots, values)?;
    table(
        statement,
        Call::new(
            store,
            executor,
            &hash,
            String::from(frame_decode::view_functions::RUNTIME_API_NAME),
            (info.query_id, input).encode(),
            Some(format!("{pallet}.{name}")),
            Output { metadata: &metadata, id: info.output_id },
        )?,
        block,
    )
}

/// The hash of kept block `block` and the metadata of the code at its state.
fn at(statement: &Statement, block: u32) -> Result<(H256, Metadata)> {
    let head = statement.tables.head.header().number;
    if block > head {
        return Err(DataFusionError::Plan(format!(
            "requested block {block} exceeds captured head {head}"
        )));
    }
    let kept = statement
        .tables
        .store
        .finalized(Some(&BlockId::Number(block)))
        .map_err(external("runtime call"))?;
    let Some(finalized) = kept else {
        return Err(DataFusionError::Plan(format!("block {block} is not kept")));
    };
    let metadata = statement.metadata(block, CallContext::Offchain)?;
    Ok((finalized.hash(), metadata))
}

/// The SCALE encoding of `values` as the declared inputs `roots`, in order.
fn encode(
    store: &Store,
    metadata: &Metadata,
    roots: &[(&str, u32)],
    values: &[ScalarValue],
) -> Result<Vec<u8>> {
    if values.len() != roots.len() {
        return Err(DataFusionError::Plan(format!(
            "the call declares {} inputs, got {}",
            roots.len(),
            values.len()
        )));
    }
    let invalid = external::<SqlError>("runtime call input");
    let Some(facts) = store.facts(metadata).map_err(external("runtime call input"))? else {
        return Err(DataFusionError::Plan(String::from(
            "runtime call metadata has no portable registry",
        )));
    };
    let schema =
        facts.types().select(roots).map_err(|error| invalid(SqlError::InvalidSchema(error)))?;
    let mut bytes = Vec::new();
    for (column, value) in values.iter().enumerate() {
        let field = schema
            .columns()
            .get(column)
            .expect("the schema has one column for each declared input");
        let array = arguments::array(value, &field.1)?;
        let rows = encode::rows(&schema, column, array.as_ref())
            .map_err(|error| invalid(SqlError::InvalidArrays(error)))?;
        bytes.extend(rows.row(0).map_err(|error| invalid(SqlError::InvalidArrays(error)))?);
    }
    Ok(bytes)
}

/// One call at a block's state, as `state_call` executes it, and the portable type whose
/// one-row relation its result decodes into: `value`.
/// The block is pinned in the store from planning until the call is dropped, as `chainHead_v1`
/// pins a block, so pruning keeps its state for the scan.
#[clippy::has_significant_drop]
struct Call {
    store: Arc<Store>,
    executor: Arc<Executor>,
    hash: H256,
    method: String,
    input: Vec<u8>,
    /// The view function whose `RuntimeViewFunction` result wraps the output.
    view: Option<String>,
    program: Arc<Program>,
    fields: SchemaRef,
}

/// The portable type a call's result decodes as.
#[derive(Clone, Copy)]
struct Output<'metadata> {
    /// The metadata whose registry declares the type.
    metadata: &'metadata Metadata,
    /// The type's id in that registry.
    id: u32,
}

impl fmt::Debug for Call {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Call")
            .field("hash", &self.hash)
            .field("method", &self.method)
            .finish_non_exhaustive()
    }
}

impl Call {
    /// The call's relation fields come from the metadata alone, so planning executes nothing; a
    /// block whose state the store does not keep refuses with `sc-client-db`'s words.
    fn new(
        store: Arc<Store>,
        executor: Arc<Executor>,
        hash: &H256,
        method: String,
        input: Vec<u8>,
        view: Option<String>,
        result: Output<'_>,
    ) -> Result<Self> {
        let Output { metadata, id: output } = result;
        let Some(facts) = store.facts(metadata).map_err(external("runtime call result"))? else {
            return Err(DataFusionError::Plan(String::from(
                "runtime call metadata has no portable registry",
            )));
        };
        let types =
            facts.types().select(&[("value", output)]).map_err(external("runtime call result"))?;
        let program = Arc::new(Program::new(&types, 0).map_err(external("runtime call result"))?);
        let value = types.columns().first().expect("a one-root schema has one column");
        let fields = Arc::new(arrow::datatypes::Schema::new(vec![Arc::clone(&value.1)]));
        // reason: the pin is the last fallible step, so the value whose drop unpins exists as
        // soon as the block is pinned and a refused plan holds no pin.
        store.pin_block(*hash).map_err(pinned)?;
        Ok(Self { store, executor, hash: *hash, method, input, view, program, fields })
    }

    /// Executes the call and decodes its result into the relation's one row.
    fn row(&self, charge: &mut Charge) -> Result<RecordBatch> {
        let output = self
            .executor
            .call(self.hash, &self.method, &self.input, CallContext::Offchain)
            .map_err(external("runtime call"))?;
        let output = match &self.view {
            None => output,
            Some(view) => {
                Result::<Vec<u8>, ViewFunctionDispatchError>::decode_all(&mut output.as_slice())
                    .map_err(external("view function"))?
                    .map_err(|error| {
                        DataFusionError::Execution(format!("view function {view}: {error:?}"))
                    })?
            }
        };
        let column = self.decode(&output, charge)?;
        Ok(RecordBatch::try_new(Arc::clone(&self.fields), vec![column])?)
    }

    /// The column that `output` decodes to, each allocation first admitted by `admit`.
    fn decode(&self, output: &[u8], charge: &mut Charge) -> Result<ArrayRef> {
        let (builder, rest) = self
            .program
            .decoder(1, output.len(), charge)
            .and_then(|builder| builder.append(output, charge))
            .map_err(shukuzo_store::StoreError::from)
            .map_err(external("runtime call result"))?;
        if !rest.is_empty() {
            return Err(DataFusionError::Execution(format!(
                "runtime call result leaves {} undecoded bytes",
                rest.len()
            )));
        }
        let column = builder
            .finish(charge)
            .map_err(shukuzo_store::StoreError::from)
            .map_err(external("runtime call result"))?;
        Ok(Arc::clone(column.value()))
    }
}

impl Drop for Call {
    fn drop(&mut self) {
        self.store.unpin_block(self.hash);
    }
}

/// A refused pin: `sc-client-db` refuses a block whose state it does not hold with
/// `UnknownBlock`, which SHUKUZO section 11 reports as unavailable history, and any other refusal
/// is the store failing (see [`SqlError::kind`]).
fn pinned(error: sc_client_api::blockchain::Error) -> DataFusionError {
    DataFusionError::External(Box::new(SqlError::PinBlock(Box::new(error))))
}

/// The call's relation in view types, which executes the call when it is read.
struct Relation {
    call: Arc<Call>,
    views: SchemaRef,
}

impl fmt::Debug for Relation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.call.fmt(f)
    }
}

impl PartitionStream for Relation {
    fn schema(&self) -> &SchemaRef {
        &self.views
    }

    fn execute(&self, ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let source = Arc::clone(&self.call);
        let views = Arc::clone(&self.views);
        table::stream("runtime call decode", Arc::clone(&views), ctx, move |output, _active| {
            let mut charge = table::charge(Arc::clone(output))?;
            let mut pending = Some(source);
            Ok(core::iter::from_fn(move || {
                let call = pending.take()?;
                Some(call.row(&mut charge).and_then(|batch| table::view(&batch, &views)))
            }))
        })
    }
}

/// The relation of `call` at `block`, with its status.
fn table(statement: &Statement, call: Call, block: u32) -> Result<ViewTable> {
    let views = table::views(&call.fields);
    let relation = StreamingTable::try_new(
        Arc::clone(&views),
        vec![Arc::new(Relation { call: Arc::new(call), views })],
    )?;
    let plan =
        LogicalPlanBuilder::scan("call", provider_as_source(Arc::new(relation)), None)?.build()?;
    status::table(statement, plan, None, block..=block)
}
