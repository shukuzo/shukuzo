use core::fmt;
use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};

use arrow::array::{Array as _, ArrayRef, AsArray as _, UInt32Array};
use arrow::datatypes::{DataType, FieldRef, TimeUnit, UInt32Type};
use datafusion::common::{DataFusionError, Result, ScalarValue, TableReference};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryLimit};
use datafusion::execution::{FunctionRegistry as _, SessionState};
use datafusion::logical_expr::ptr_eq::PtrEq;
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::{
    ColumnarValue, Documentation, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, TypeSignature, Volatility,
};
use parity_scale_codec::{Compact, Decode, DecodeAll as _};
use sc_client_api::CallExecutor;
use sc_client_api::backend::Backend as _;
use shukuzo_core::block::Block;
use shukuzo_core::decode::DecodeError;
use shukuzo_core::memory::Charge;
use shukuzo_store::code::declared::Kind;
use shukuzo_store::finality::Finalized;
use shukuzo_store::{ErrorKind, ReadView, Store, StoreError, schema};
use sp_core::H256;
use sp_runtime::generic::BlockId;

use crate::boundary::{Client, Failure, Method};
use crate::error::{self, SqlError};
use crate::session::control::StatementControl;
use crate::{block, storage, table};

mod declared;
pub(crate) mod output;
#[cfg(test)]
mod tests;

#[derive(Clone, Copy)]
pub(crate) enum Function {
    Entry,
    Api,
    View,
}

impl Function {
    pub(crate) const fn kind(self) -> &'static str {
        match self {
            Self::Entry => "entry",
            Self::Api => "runtime API",
            Self::View => "view function",
        }
    }
}

struct Descriptor {
    name: Arc<str>,
    entry: TableReference,
    function: Function,
    conflict: Option<Function>,
}

/// Names are shared by sessions of one declaration key. Types and reads belong to a statement.
#[derive(Default)]
pub(crate) struct Functions(BTreeMap<Arc<str>, Arc<Descriptor>>);

/// The names used by a statement share its client and charge owner.
pub(crate) struct Bindings<'plan> {
    functions: &'plan Arc<Functions>,
    state: &'plan mut SessionState,
    statement: &'plan crate::tables::Statement,
    control: &'plan Arc<StatementControl>,
    names: Option<&'plan mut Vec<Arc<str>>>,
    scope: Option<Arc<Scope>>,
}

impl<'plan> Bindings<'plan> {
    pub(crate) fn new(
        functions: &'plan Arc<Functions>,
        state: &'plan mut SessionState,
        statement: &'plan crate::tables::Statement,
        control: &'plan Arc<StatementControl>,
        names: Option<&'plan mut Vec<Arc<str>>>,
    ) -> Self {
        Self { functions, state, statement, control, names, scope: None }
    }

    pub(crate) fn listing(&mut self) -> Arc<Listing> {
        Arc::new(Listing { functions: Arc::clone(self.functions), scope: self.scope() })
    }

    pub(crate) fn get(&mut self, name: &str) -> Result<Option<Arc<ScalarUDF>>> {
        if let Some(udf) = self.state.scalar_functions().get(name) {
            return Ok(Some(Arc::clone(udf)));
        }
        let Some(descriptor) = self.functions.0.get(name) else { return Ok(None) };
        self.register(descriptor).map(Some)
    }

    fn scope(&mut self) -> Arc<Scope> {
        Arc::clone(self.scope.get_or_insert_with(|| {
            Arc::new(Scope {
                view: self.statement.view.clone(),
                head: self.statement.tables.head.clone(),
                client: Arc::clone(&self.statement.client),
                control: Arc::clone(self.control),
            })
        }))
    }

    fn register(&mut self, descriptor: &Arc<Descriptor>) -> Result<Arc<ScalarUDF>> {
        let scope = self.scope();
        #[expect(
            clippy::disallowed_types,
            reason = "each binding resolves its declaration once for that statement"
        )]
        let binding =
            Binding { descriptor: Arc::clone(descriptor), scope, declaration: OnceLock::new() };
        let function = Callable(PtrEq::from(Arc::new(binding)));
        let udf = Arc::new(ScalarUDF::from(function));
        let _ = self.state.register_udf(Arc::clone(&udf))?;
        if let Some(names) = &mut self.names {
            names.push(Arc::clone(&descriptor.name));
        }
        Ok(udf)
    }
}

/// The statement's declared functions for `information_schema.routines` and `parameters`.
pub(crate) struct Listing {
    functions: Arc<Functions>,
    scope: Arc<Scope>,
}

impl fmt::Debug for Listing {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Listing").field(&self.functions.0.len()).finish()
    }
}

impl Listing {
    pub(crate) fn names(&self) -> Vec<Arc<str>> {
        self.functions.0.keys().cloned().collect()
    }

    pub(crate) fn describe(&self, name: &str) -> Result<Arc<ScalarUDF>> {
        let descriptor = self.functions.0.get(name).expect("listed name came from this listing");
        let target = resolve_target(&self.scope, descriptor)
            .map_err(|failure| name_error(descriptor.name.as_ref(), failure))?;
        let (signature, documentation, return_field) = describe_target(&descriptor.name, &target);
        drop(target);
        let body = ListedBody {
            name: Arc::clone(&descriptor.name),
            signature,
            documentation,
            return_field,
        };
        Ok(Arc::new(ScalarUDF::from(Listed(PtrEq::from(Arc::new(body))))))
    }
}

fn name_error(name: &str, failure: DataFusionError) -> DataFusionError {
    // A Context names the place that raised it, never the declaration; Plan and Undeclared carry it.
    if matches!(failure, DataFusionError::ResourcesExhausted(_) | DataFusionError::Context(_, _)) {
        failure.context(name)
    } else {
        failure
    }
}

#[derive(Debug)]
struct ListedBody {
    name: Arc<str>,
    signature: Signature,
    documentation: Documentation,
    return_field: FieldRef,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Listed(PtrEq<Arc<ListedBody>>);

impl ScalarUDFImpl for Listed {
    fn name(&self) -> &str {
        &self.0.name
    }

    fn documentation(&self) -> Option<&Documentation> {
        Some(&self.0.documentation)
    }

    fn signature(&self) -> &Signature {
        &self.0.signature
    }

    fn return_type(&self, _arguments: &[DataType]) -> Result<DataType> {
        Ok(self.0.return_field.data_type().clone())
    }

    fn return_field_from_args(&self, _args: ReturnFieldArgs<'_>) -> Result<FieldRef> {
        Ok(Arc::clone(&self.0.return_field))
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        unreachable!("listed functions are never invoked")
    }
}

impl Functions {
    pub(crate) fn declare(
        &mut self,
        function: Function,
        owner: &str,
        members: &std::collections::BTreeSet<String>,
    ) {
        let owner: Arc<str> = Arc::from(owner);
        for member in members {
            let name: Arc<str> = Arc::from(format!("{owner}.{member}"));
            if let Some(first) = self.0.get_mut(&name) {
                let first = Arc::get_mut(first).expect("a declaration is bound only after listing");
                first.conflict = Some(function);
                continue;
            }
            let descriptor = Descriptor {
                name: Arc::clone(&name),
                entry: TableReference::partial(Arc::clone(&owner), member.as_str()),
                function,
                conflict: None,
            };
            let _ = self.0.insert(name, Arc::new(descriptor));
        }
    }

    pub(crate) fn methods(&mut self, view: &ReadView, head: u32) -> Result<()> {
        for (kind, function) in [(Kind::Api, Function::Api), (Kind::View, Function::View)] {
            let at = storage::Rows::through(kind, head);
            let names = view.declared_names(kind, at..=at).map_err(error::external("calls"))?;
            for (owner, members) in names {
                self.declare(function, &owner, &members);
            }
        }
        Ok(())
    }
}

struct Scope {
    view: ReadView,
    head: Finalized,
    client: Arc<Client>,
    control: Arc<StatementControl>,
}

struct Binding {
    descriptor: Arc<Descriptor>,
    scope: Arc<Scope>,
    #[expect(
        clippy::disallowed_types,
        reason = "the engine requests the same signature and result field throughout planning"
    )]
    declaration: OnceLock<Box<Declaration>>,
}

struct Declaration {
    signature: Signature,
    documentation: Option<Documentation>,
    target: Result<Target, Arc<DataFusionError>>,
}

enum Target {
    Entry {
        history: storage::Declared,
        columns: Arc<storage::Aligned>,
        current: Arc<storage::Declaration>,
    },
    Method(Box<declared::Methods>),
}

#[derive(PartialEq, Eq, Hash)]
struct Callable(PtrEq<Arc<Binding>>);

impl fmt::Debug for Callable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Callable").field(&self.name()).finish()
    }
}

pub(crate) fn arity(function: &ScalarUDF) -> Result<usize> {
    let callable = function
        .inner()
        .downcast_ref::<Callable>()
        .expect("only declared functions have two-part names");
    callable.target().map(Target::arity)
}

fn describe_target(name: &str, target: &Target) -> (Signature, Documentation, FieldRef) {
    let inputs = target.inputs();
    let mut documentation = Documentation::builder(
        datafusion::logical_expr::DocSection::default(),
        target.docs().join("\n"),
        format!(
            "{name}({})",
            inputs.iter().map(|field| field.name().as_str()).collect::<Vec<_>>().join(", ")
        ),
    );
    for field in &inputs {
        documentation = documentation.with_argument(field.name(), format!("{}", field.data_type()));
    }
    // The exact signature describes the chain. Optional coordinates follow the inputs.
    let mut signature = Signature::user_defined(Volatility::Volatile);
    signature.type_signature = TypeSignature::OneOf(vec![
        TypeSignature::UserDefined,
        TypeSignature::Exact(inputs.iter().map(|field| field.data_type().clone()).collect()),
    ]);
    signature.parameter_names = Some(
        (0..inputs.len())
            .map(|index| format!("arg_{index}"))
            .chain(["block", "timestamp"].map(String::from))
            .collect(),
    );
    (signature, documentation.build(), target.field())
}

fn resolve_target(scope: &Scope, descriptor: &Descriptor) -> Result<Target> {
    crate::probe::count(crate::probe::Site::Resolve { store: scope.view.store() }, 1);
    let head = scope.client.open().head.number;
    if let Some(other) = descriptor.conflict {
        return Err(DataFusionError::Plan(format!(
            "{} names both a {} and a {} at block {head}",
            descriptor.name,
            descriptor.function.kind(),
            other.kind()
        )));
    }
    match descriptor.function {
        Function::Entry => {
            let name = &descriptor.entry;
            let history = storage::Declared::read(&scope.view, name, head, scope.charge()?)?;
            let (chain, current) = history.point(name, head, &mut scope.charge()?)?;
            let columns = storage::chain_shape(None, name, head, &chain)?;
            Ok(Target::Entry { history, columns, current })
        }
        Function::Api | Function::View => {
            declared::Methods::read(scope, descriptor).map(Box::new).map(Target::Method)
        }
    }
}

impl Callable {
    fn declaration(&self) -> &Declaration {
        self.0.declaration.get_or_init(|| {
            let target = resolve_target(&self.0.scope, &self.0.descriptor).map_err(Arc::new);
            let (signature, documentation) = match &target {
                Ok(target) => {
                    let (signature, documentation, _) = describe_target(self.name(), target);
                    (signature, Some(documentation))
                }
                Err(_) => (Signature::user_defined(Volatility::Volatile), None),
            };
            Box::new(Declaration { signature, documentation, target })
        })
    }

    fn target(&self) -> Result<&Target> {
        self.declaration()
            .target
            .as_ref()
            .map_err(|error| DataFusionError::Shared(Arc::clone(error)))
    }
}

impl Scope {
    fn charge(&self) -> Result<Charge> {
        let memory = MemoryConsumer::new("declared call").register(self.control.pool());
        table::charge(Arc::new(memory))
    }

    fn clock(&self) -> Result<()> {
        if let Err(error) = &self.client.open().clock {
            return Err(timestamp_error(error.clone()));
        }
        Ok(())
    }

    fn at(&self, time: &ScalarValue) -> Result<Option<u32>> {
        self.clock()?;
        if time.is_null() {
            return Ok(None);
        }
        let blocks = self.client.resolve(vec![instant(time)]).map_err(Failure::into_error)?;
        let [block] = blocks.as_slice() else { return Err(Failure::Malformed.into_error()) };
        Ok(Some(*block))
    }

    fn points(&self, point: &[ColumnarValue], rows: usize) -> Result<UInt32Array> {
        match point {
            [] => Ok(UInt32Array::from_value(self.client.open().head.number, rows)),
            [block] => Ok(block
                .cast_to(&DataType::UInt32, None)?
                .into_array(rows)?
                .as_primitive::<UInt32Type>()
                .clone()),
            [_, ColumnarValue::Scalar(time)] => match self.at(time)? {
                Some(block) => Ok(UInt32Array::from_value(block, rows)),
                None => Ok(UInt32Array::new_null(rows)),
            },
            [_, ColumnarValue::Array(times)] => self.timestamps(times),
            _ => unreachable!("the signature admits one block or timestamp"),
        }
    }

    fn timestamps(&self, times: &ArrayRef) -> Result<UInt32Array> {
        self.clock()?;
        let mut blocks = UInt32Array::builder(times.len());
        for start in (0..times.len()).step_by(TIMES) {
            let end = (start + TIMES).min(times.len());
            let mut instants = Vec::with_capacity(end - start);
            for row in start..end {
                if times.is_valid(row) {
                    instants.push(instant(&ScalarValue::try_from_array(times, row)?));
                }
            }
            let count = instants.len();
            if count == 0 {
                blocks.append_nulls(end - start);
                continue;
            }
            let resolved = self.client.resolve(instants).map_err(Failure::into_error)?;
            if resolved.len() != count {
                return Err(Failure::Malformed.into_error());
            }
            if count == end - start {
                blocks.append_slice(&resolved);
                continue;
            }
            let mut values = resolved.into_iter();
            for row in start..end {
                if times.is_valid(row) {
                    blocks.append_option(values.next());
                } else {
                    blocks.append_null();
                }
            }
        }
        Ok(blocks.finish())
    }
}

/// Each instant carries an i128 and a length-prefixed decimal i64. Leave room for the envelope.
const TIMES: usize = crate::boundary::MAX_REQUEST_BYTES / 64;

fn timestamp_error(error: Failure) -> DataFusionError {
    error.into_error().context("timestamp")
}

fn instant(time: &ScalarValue) -> (i128, String) {
    let at = block::time::instant(time).expect("the signature requires a timestamp");
    (at, format!("{time}"))
}

impl ScalarUDFImpl for Callable {
    fn name(&self) -> &str {
        &self.0.descriptor.name
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.declaration().documentation.as_ref()
    }

    fn signature(&self) -> &Signature {
        &self.declaration().signature
    }

    fn coerce_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
        let arity = self.target()?.arity();
        let mut types = Vec::from(args);
        let name = self.name();
        match types.get_mut(arity..) {
            Some([]) => {}
            Some([point]) if point.is_integer() || point.is_null() => {}
            Some([point, time]) if point == &DataType::UInt32 => {
                if !matches!(time, DataType::Timestamp(_, _)) {
                    if matches!(
                        time,
                        DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 | DataType::Null
                    ) {
                        *time = DataType::Timestamp(TimeUnit::Nanosecond, None);
                    } else {
                        return Err(DataFusionError::Plan(format!(
                            "{name} needs a timestamp, got {time}"
                        )));
                    }
                }
            }
            Some([point]) => {
                return Err(DataFusionError::Plan(format!(
                    "{name} needs a block number, got {point}"
                )));
            }
            _ => return Err(error::declared::arity(name, arity)),
        }
        Ok(types)
    }

    fn return_type(&self, _arguments: &[DataType]) -> Result<DataType> {
        Ok(self.target()?.field().data_type().clone())
    }

    fn return_field_from_args(&self, _args: ReturnFieldArgs<'_>) -> Result<FieldRef> {
        Ok(self.target()?.field())
    }

    fn simplify(&self, args: Vec<Expr>, _info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        // A prepared reader can outlive pruning before its first poll.
        if let Target::Method(methods) = self.target()? {
            let scope = &self.0.scope;
            let block = match args.get(methods.inputs().len()..) {
                Some([]) => Some(scope.client.open().head.number),
                Some([Expr::Literal(block, _)]) => {
                    let ScalarValue::UInt32(point) = block.cast_to(&DataType::UInt32)? else {
                        unreachable!("a block is an unsigned 32-bit integer")
                    };
                    point
                }
                Some([_, Expr::Literal(time, _)]) if !time.is_null() => scope.at(time)?,
                _ => None,
            };
            if let Some(block) = block {
                let _ = scope.client.pin(vec![block]).map_err(Failure::into_error)?;
            }
        }
        Ok(ExprSimplifyResult::Original(args))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = args.args.iter().all(|input| matches!(input, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let (inputs, point) = args
            .args
            .split_at_checked(self.target()?.arity())
            .expect("the signature checks every argument");
        let points = self.0.scope.points(point, rows)?;
        let result = match self.target()? {
            Target::Entry { history, columns, current: _ } => {
                let scope = &self.0.scope;
                storage::Reader {
                    name: &self.0.descriptor.entry,
                    view: &scope.view,
                    head: &scope.head,
                    control: &scope.control,
                    history,
                    columns,
                }
                .values(inputs, &points)?
            }
            Target::Method(methods) => {
                values(methods, &self.0.descriptor, &self.0.scope, inputs, &points)?
            }
        };
        if scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&result, 0)?))
        } else {
            Ok(ColumnarValue::Array(result))
        }
    }
}

impl Target {
    fn arity(&self) -> usize {
        match self {
            Self::Entry { current, history: _, columns: _ } => current.hasher_count(),
            Self::Method(methods) => methods.inputs().len(),
        }
    }
    fn docs(&self) -> &[String] {
        match self {
            Self::Entry { current, history: _, columns: _ } => &current.storage().docs,
            Self::Method(methods) => methods.docs(),
        }
    }
    fn inputs(&self) -> Vec<FieldRef> {
        match self {
            Self::Entry { columns, current, history: _ } => {
                let fields = columns.fields();
                fields.fields().iter().take(current.hasher_count()).cloned().collect()
            }
            Self::Method(methods) => Vec::from(methods.inputs()),
        }
    }
    fn field(&self) -> FieldRef {
        let field = match self {
            Self::Entry { columns, current: _, history: _ } => {
                columns.domain("value").expect("an entry returns its value").field_with_owner().0
            }
            Self::Method(methods) => methods.field(),
        };
        Arc::new(field.as_ref().clone().with_nullable(true))
    }
}

/// The length of a `twox_128` hash, in bytes.
const TWOX128_BYTES: usize = 16;

/// `frame_support::view_functions::ViewFunctionId`, which the runtime returns inside its dispatch error.
#[derive(Debug, Decode)]
#[expect(dead_code, reason = "read only by the error's Debug form")]
struct ViewFunctionId {
    prefix: [u8; TWOX128_BYTES],
    suffix: [u8; TWOX128_BYTES],
}

/// `frame_support::view_functions::ViewFunctionDispatchError`, the error a `RuntimeViewFunction`
/// call returns.
#[derive(Debug)]
enum ViewFunctionDispatchError {
    Codec,
    NotFound(#[expect(dead_code, reason = "read only by the error's Debug form")] ViewFunctionId),
    NotImplemented,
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

/// Holds the range's lowest finalized state. Pruning preserves states above the lowest pin.
#[clippy::has_significant_drop]
pub(crate) struct Pin {
    store: Arc<Store>,
    hash: H256,
    block: u32,
}

impl Pin {
    pub(crate) fn at(
        slot: &parking_lot::Mutex<Option<Self>>,
        view: &ReadView,
        head: &Finalized,
        block: u32,
    ) -> Result<H256> {
        let mut held = slot.lock();
        if let Some(pin) = held.as_ref() {
            if block == pin.block {
                return Ok(pin.hash);
            }
            if block > pin.block && block <= head.header().number {
                drop(held);
                return hash_at(view, block);
            }
        }
        let pin = Self::try_new(view, head, block)?;
        let hash = pin.hash;
        *held = Some(pin);
        Ok(hash)
    }

    fn try_new(view: &ReadView, head: &Finalized, first: u32) -> Result<Self> {
        view.require_state_range(head, &(first..=first))
            .map_err(error::external("runtime call state coverage"))?;
        let hash = hash_at(view, first)?;
        let store = Arc::clone(view.store());
        store.pin_block(hash).map_err(pinned)?;
        Ok(Self { store, hash, block: first })
    }
}

fn hash_at(view: &ReadView, block: u32) -> Result<H256> {
    let finalized =
        view.finalized(Some(&BlockId::Number(block))).map_err(error::external("runtime call"))?;
    finalized_hash(finalized.as_ref(), block)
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

fn unwrap_view<'output>(name: &str, mut output: &'output [u8]) -> Result<&'output [u8]> {
    let invalid = error::external("view function");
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
    error::external("runtime call result")(StoreError::from(error))
}

impl fmt::Display for Descriptor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}", self.function.kind(), self.name)
    }
}

impl Descriptor {
    fn method(&self) -> Method {
        let name = String::from(self.name.as_ref());
        match self.function {
            Function::Api => Method::Api {
                name,
                export: frame_decode::runtime_apis::encode_runtime_api_name(
                    self.entry.schema().expect("a method has an owner"),
                    self.entry.table(),
                ),
            },
            Function::View => Method::View(name),
            Function::Entry => unreachable!("storage does not call the executor"),
        }
    }
}

pub(crate) fn require_view(
    executor: &Executor,
    view: &ReadView,
    at: &(H256, u32),
    name: &str,
    charge: &mut Charge,
) -> Result<()> {
    let (hash, block) = *at;
    if CallExecutor::runtime_version(executor, hash)
        .map_err(error::external("view function"))?
        .api_version(&sp_core::hashing::blake2_64(b"RuntimeViewFunction"))
        .is_some()
    {
        return Ok(());
    }
    let Some(run) =
        view.post_state_runtime(block, charge).map_err(error::external("view function"))?
    else {
        return Err(error::external("view function")(StoreError::RecordMismatch));
    };
    Err(DataFusionError::Plan(format!(
        "The runtime at block {block} (spec {}, blocks {} to {}) declares no view function {name}.",
        run.spec,
        run.blocks.start(),
        run.blocks.end(),
    )))
}

fn values(
    methods: &declared::Methods,
    request: &Descriptor,
    scope: &Scope,
    inputs: &[ColumnarValue],
    points: &UInt32Array,
) -> Result<ArrayRef> {
    if !scope.client.open().executor {
        return Err(DataFusionError::Plan(format!("{request} needs the node's runtime executor")));
    }
    let MemoryLimit::Finite(limit) = scope.control.pool().memory_limit() else {
        return Err(DataFusionError::Internal(String::from(
            "runtime calls require a finite query memory limit",
        )));
    };
    let mut charge = methods.charge()?;
    let mut workspace = charge.split(0);
    let mut outputs = Vec::new();
    workspace
        .reserve(&mut outputs, points.len())
        .map_err(error::external("runtime call results"))?;
    let mut bytes = 0;
    for (row, point) in points.iter().enumerate() {
        let Some(block) = point else {
            outputs.push(None);
            continue;
        };
        let mut input_charge = workspace.split(0);
        let encoded = methods.input(scope, inputs, row, block, &mut input_charge);
        // The node pins each invocation. Even a skipped input must report unavailable state first.
        if !matches!(encoded, Ok(Some(_))) {
            let _ = scope
                .client
                .pin(vec![block])
                .map_err(Failure::into_error)
                .map_err(|error| error.context(format!("{request} at block {block}")))?;
        }
        let Some((index, input)) = encoded? else {
            outputs.push(None);
            continue;
        };
        let returns = scope
            .client
            .runtime_calls(request.method(), vec![(block, input)])
            .map_err(Failure::into_error)?;
        let Ok([output]) = <[_; 1]>::try_from(returns) else {
            return Err(Failure::Malformed.into_error());
        };
        drop(input_charge);
        if let Err(error) = workspace.grow(output.capacity()) {
            let failure = error::external("runtime call decode")(StoreError::from(error));
            return Err(result_size(failure, output.len(), limit)
                .context(format!("{request} at block {block}")));
        }
        bytes += output.len();
        outputs.push(Some((block, index, output)));
    }
    decode(methods, request, scope, outputs, workspace, charge)
        .map_err(|error| result_size(error, bytes, limit))
}

fn decode(
    methods: &declared::Methods,
    request: &Descriptor,
    scope: &Scope,
    outputs: Vec<Option<(u32, usize, output::Output)>>,
    held: Charge,
    mut charge: Charge,
) -> Result<ArrayRef> {
    let mut workspace = charge.split(0);
    let mut errors = if methods.uses_errors() {
        Some(crate::errors::Errors::new(
            scope.view.clone(),
            crate::ss58::format(
                scope.client.open().ss58_format.map(sp_core::crypto::Ss58AddressFormat::from),
            ),
            crate::errors::ResolutionPoint::Post,
            workspace.split(0),
        ))
    } else {
        None
    };
    let programs = methods.programs(scope, &outputs, &mut workspace)?;
    let Some((first_span, first_index, first)) = programs.first() else {
        let rows = outputs.len();
        drop((outputs, held));
        let empty = arrow::array::new_null_array(methods.field().data_type(), rows);
        return schema::output::array(&empty, charge)
            .map_err(error::external("runtime call result"));
    };
    let mut active = (first_span.clone(), *first_index);
    let mut builder = first.decoder(outputs.len(), &mut charge).map_err(invalid_result)?;
    for output in &outputs {
        let Some((block, index, output)) = output else {
            builder.append_null(&mut charge).map_err(invalid_result)?;
            continue;
        };
        let value = if matches!(request.function, Function::View) {
            unwrap_view(&request.name, output)?
        } else {
            output.as_slice()
        };
        let resolver = errors.as_mut().map(|errors| (*block, errors.as_resolver()));
        if *index != active.1 || !active.0.contains(block) {
            let (span, sig, program) = programs
                .iter()
                .find(|(span, sig, _)| *sig == *index && span.contains(block))
                .expect("each call output has a decoder");
            builder =
                builder.bind(program, &mut charge).map_err(error::external("runtime call"))?;
            active = (span.clone(), *sig);
        }
        let (next, rest) = builder.append_with(value, resolver, &mut charge).map_err(|error| {
            invalid_result(error).context(format!("{request} at block {block}"))
        })?;
        if !rest.is_empty() {
            return Err(DataFusionError::Execution(format!(
                "{request} at block {block}: runtime call result leaves {} undecoded bytes",
                rest.len()
            )));
        }
        builder = next;
    }
    let column = builder.finish(&mut charge).map_err(invalid_result)?;
    drop((outputs, held));
    schema::output::array(column.value(), charge).map_err(error::external("runtime call result"))
}
