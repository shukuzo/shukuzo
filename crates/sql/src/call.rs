use core::fmt;
use core::hash::{Hash, Hasher};
use core::ops::RangeInclusive;
use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};

use arrow::array::{Array as _, ArrayRef, AsArray as _, UInt32Array};
use arrow::datatypes::{DataType, FieldRef, TimeUnit, UInt32Type};
use datafusion::common::tree_node::TreeNode as _;
use datafusion::common::{
    DFSchema, DataFusionError, ParamValues, Result, ScalarValue, TableReference,
};
use datafusion::execution::{FunctionRegistry as _, SessionState};
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawScalarExpr};
use datafusion::logical_expr::ptr_eq::PtrEq;
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::{
    ColumnarValue, Documentation, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, TypeSignature, Volatility,
};
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use parity_scale_codec::{Compact, Decode as _, DecodeAll as _};
use shukuzo_core::decode::DecodeError;
use shukuzo_executor::Worker;
use shukuzo_store::StoreError;
use shukuzo_store::code::declared::{Held, Kind};
use shukuzo_store::runtime::Call;
use shukuzo_wasm_form::FormFile;

use crate::boundary::{Calls, Client, Failure, Remote};
use crate::error::{self, Place as _};
use crate::session::control::StatementControl;
use crate::{block, relation, storage};

mod declared;
#[expect(
    clippy::as_conversions,
    clippy::disallowed_methods,
    trivial_numeric_casts,
    reason = "the SCALE derive casts variant indices and converts error messages"
)]
mod dispatch;

#[cfg(test)]
mod tests;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Function {
    Entry,
    Method(MethodKind),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum MethodKind {
    Api,
    View,
}

impl MethodKind {
    const fn declaration(self) -> Kind {
        match self {
            Self::Api => Kind::Api,
            Self::View => Kind::View,
        }
    }

    fn method(self, entry: &TableReference) -> String {
        match self {
            Self::Api => frame_decode::runtime_apis::encode_runtime_api_name(
                entry.schema().expect("a method has an owner"),
                entry.table(),
            ),
            Self::View => String::from("RuntimeViewFunction_execute_view_function"),
        }
    }
}

impl Function {
    pub(crate) const fn kind(self) -> &'static str {
        match self {
            Self::Entry => "entry",
            Self::Method(MethodKind::Api) => "runtime API",
            Self::Method(MethodKind::View) => "view function",
        }
    }
}

struct Descriptor {
    name: Arc<str>,
    entry: TableReference,
    function: Function,
    conflict: Option<Function>,
}

/// What each kind of function declares through the head under a name the head itself lacks.
struct Removed {
    head: u32,
    rows: Vec<(Function, storage::Rows<Held>)>,
}

impl Removed {
    fn read(client: &Client, entry: &TableReference, head: u32) -> Result<Self> {
        let owner = entry.schema().expect("a function has an owner");
        let mut rows = Vec::new();
        for (function, kind) in [
            (Function::Entry, Kind::Storage),
            (Function::Method(MethodKind::Api), Kind::Api),
            (Function::Method(MethodKind::View), Kind::View),
        ] {
            let held = storage::Rows::declarations(client, kind, owner, entry.table(), head)?;
            rows.push((function, held));
        }
        Ok(Self { head, rows })
    }

    /// The blocks whose runtimes declare the name, in order.
    fn spans(&self) -> Vec<RangeInclusive<u32>> {
        let through = 0..=self.head;
        let rows = self.rows.iter().flat_map(|(_, rows)| rows.typed(&through));
        let mut spans: Vec<_> =
            rows.filter(|(_, _, held)| declares(held)).map(|(_, span, _)| span).collect();
        spans.sort_unstable_by_key(|span| *span.start());
        spans
    }

    /// The function `entry` names at `block`.
    fn at(&self, entry: &TableReference, block: u32) -> Result<Arc<Descriptor>> {
        let mut declared = self
            .rows
            .iter()
            .filter(|(_, rows)| typing(rows, block).is_some_and(declares))
            .map(|(function, _)| *function);
        if let Some(function) = declared.next() {
            let (name, entry) = (Arc::from(format!("{entry}")), entry.clone());
            return match declared.next() {
                Some(other) => Err(ambiguous(&name, function, other, block)),
                None => Ok(Arc::new(Descriptor { name, entry, function, conflict: None })),
            };
        }
        let stored = self.rows.first().and_then(|(_, rows)| typing(rows, block));
        if matches!(stored, None | Some(Held::Untyped(None))) {
            return Err(storage::unknown(entry, block));
        }
        Err(error::declared::absent(entry, block, None, self.spans().into_iter()))
    }
}

fn ambiguous(name: &str, one: Function, other: Function, at: u32) -> DataFusionError {
    let (one, other) = (one.kind(), other.kind());
    DataFusionError::Plan(format!("{name} names both a {one} and a {other} at block {at}"))
}

fn typing(rows: &storage::Rows<Held>, block: u32) -> Option<&Held> {
    rows.typed(&(block..=block)).next().map(|(_, _, held)| held)
}

const fn declares(held: &Held) -> bool {
    matches!(held, Held::Typed { declared: Some(_), retained: _ })
}

/// Names are shared by sessions of one declaration key. Types and reads belong to a statement.
#[derive(Default)]
pub(crate) struct Functions(BTreeMap<Arc<str>, Arc<Descriptor>>);

/// The names used by a statement share its client.
pub(crate) struct Bindings<'plan> {
    functions: &'plan Arc<Functions>,
    state: &'plan mut SessionState,
    statement: &'plan crate::tables::Statement,
    control: &'plan Arc<StatementControl>,
    executor: &'plan Arc<parking_lot::Mutex<Worker>>,
    parameters: Option<&'plan ParamValues>,
    scope: Option<Arc<Scope>>,
}

impl<'plan> Bindings<'plan> {
    pub(crate) fn new(
        functions: &'plan Arc<Functions>,
        state: &'plan mut SessionState,
        statement: &'plan crate::tables::Statement,
        control: &'plan Arc<StatementControl>,
        executor: &'plan Arc<parking_lot::Mutex<Worker>>,
        parameters: Option<&'plan ParamValues>,
    ) -> Self {
        Self { functions, state, statement, control, executor, parameters, scope: None }
    }

    pub(crate) fn listing(&mut self) -> Arc<Listing> {
        Arc::new(Listing { functions: Arc::clone(self.functions), scope: self.scope() })
    }

    /// The function `name`. A two-part name the head does not declare is typed at the last block
    /// that declares it.
    pub(crate) fn get(
        &mut self,
        name: &str,
        entry: Option<&TableReference>,
    ) -> Result<Option<Arc<ScalarUDF>>> {
        if let Some(udf) = self.state.scalar_functions().get(name) {
            return Ok(Some(Arc::clone(udf)));
        }
        let client = &self.statement.client;
        let head = client.open().head.number;
        if let Some(descriptor) = self.functions.0.get(name) {
            return self.register(descriptor, head, None).map(Some);
        }
        let Some(entry) = entry else { return Ok(None) };
        let removed = Removed::read(client, entry, head)?;
        let last = removed.spans().iter().map(|span| *span.end()).max().unwrap_or(head);
        let descriptor = removed.at(entry, last)?;
        self.register(&descriptor, last, Some(removed)).map(Some)
    }

    fn scope(&mut self) -> Arc<Scope> {
        Arc::clone(self.scope.get_or_insert_with(|| {
            Arc::new(Scope {
                runtime: parking_lot::Mutex::new(Runtime::new(
                    &self.statement.client,
                    Arc::clone(self.executor),
                )),
                client: Arc::clone(&self.statement.client),
                control: Arc::clone(self.control),
                parameters: self.parameters.cloned(),
                simplify: ExprSimplifier::new(
                    SimplifyContext::builder()
                        .with_config_options(Arc::clone(self.state.config_options()))
                        .with_query_execution_start_time(
                            self.state.execution_props().query_execution_start_time,
                        )
                        .build(),
                ),
            })
        }))
    }

    fn register(
        &mut self,
        descriptor: &Arc<Descriptor>,
        at: u32,
        removed: Option<Removed>,
    ) -> Result<Arc<ScalarUDF>> {
        let scope = self.scope();
        let udf = Arc::new(ScalarUDF::from(Callable::new(descriptor, &scope, at, removed)));
        let _ = self.state.register_udf(Arc::clone(&udf))?;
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
        let head = self.scope.client.open().head.number;
        let target = resolve_target(&self.scope, descriptor, head)
            .map_err(|failure| error::named(descriptor.name.as_ref(), failure))?;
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

    pub(crate) fn methods(&mut self, client: &Client) -> Result<()> {
        let head = client.open().head.number;
        for method in [MethodKind::Api, MethodKind::View] {
            let kind = method.declaration();
            let at = storage::Rows::through(kind, head);
            let names = client.declared_names(kind, at..=at).map_err(error::remote("calls"))?;
            for (owner, members) in names {
                self.declare(Function::Method(method), &owner, &members);
            }
        }
        Ok(())
    }
}

/// The type of a call waits for a parameter the statement has no value for yet.
#[derive(Debug)]
pub(crate) struct Unbound;

impl Unbound {
    pub(crate) fn caused(error: &DataFusionError) -> bool {
        matches!(error.find_root(), DataFusionError::External(source) if source.is::<Self>())
    }
}

impl fmt::Display for Unbound {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a call's block has no value yet")
    }
}

impl core::error::Error for Unbound {}

/// Types each call whose constant block the function's type does not read.
#[derive(Debug)]
pub(crate) struct Planner;

impl ExprPlanner for Planner {
    fn plan_scalar(
        &self,
        mut expr: RawScalarExpr,
        _: &DFSchema,
    ) -> Result<PlannerResult<RawScalarExpr>> {
        if let Some(call) = expr.func.inner().downcast_ref::<Callable>()
            && let Some(own) = call.at_constant(&expr.args)?
        {
            expr.func = Arc::new(ScalarUDF::from(own));
        }
        Ok(PlannerResult::Original(expr))
    }
}

struct Scope {
    runtime: parking_lot::Mutex<Runtime>,
    client: Arc<Client>,
    control: Arc<StatementControl>,
    /// The statement's values, absent while only its schema is prepared.
    parameters: Option<ParamValues>,
    simplify: ExprSimplifier,
}

struct Binding {
    descriptor: Arc<Descriptor>,
    scope: Arc<Scope>,
    /// The block whose declaration types the call.
    at: u32,
    removed: Option<Removed>,
    #[expect(
        clippy::disallowed_types,
        reason = "the engine requests the same signature and result field throughout planning"
    )]
    declaration: OnceLock<Box<Declaration>>,
}

impl PartialEq for Binding {
    fn eq(&self, other: &Self) -> bool {
        self.descriptor.name == other.descriptor.name && self.at == other.at
    }
}

impl Eq for Binding {}

impl Hash for Binding {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.descriptor.name.hash(state);
        self.at.hash(state);
    }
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
struct Callable(Arc<Binding>);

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

fn resolve_target(scope: &Scope, descriptor: &Descriptor, at: u32) -> Result<Target> {
    crate::probe::count(crate::probe::Site::Resolve { control: &scope.control }, 1);
    if let Some(other) = descriptor.conflict {
        return Err(ambiguous(&descriptor.name, descriptor.function, other, at));
    }
    match descriptor.function {
        Function::Entry => {
            let name = &descriptor.entry;
            let head = scope.client.open().head.number;
            let history = storage::Declared::load(Arc::clone(&scope.client), name, head)?;
            let (chain, current) = history.point(name, at)?;
            let columns = storage::shape(name, 0..=at, &chain)?;
            Ok(Target::Entry { history, columns, current })
        }
        Function::Method(kind) => {
            declared::Methods::read(Arc::clone(&scope.client), descriptor, kind, at)
                .map(Box::new)
                .map(Target::Method)
        }
    }
}

impl Callable {
    fn new(
        descriptor: &Arc<Descriptor>,
        scope: &Arc<Scope>,
        at: u32,
        removed: Option<Removed>,
    ) -> Self {
        #[expect(
            clippy::disallowed_types,
            reason = "each binding resolves its declaration once for that statement"
        )]
        let declaration = OnceLock::new();
        let (descriptor, scope) = (Arc::clone(descriptor), Arc::clone(scope));
        Self(Arc::new(Binding { descriptor, scope, at, removed, declaration }))
    }

    /// This call typed at its constant block, where that block has a declaration this type does
    /// not read. Every other call keeps its type, and its refusal. A name the head does not
    /// declare is refused here at a block without a declaration, the head included.
    fn at_constant(&self, args: &[Expr]) -> Result<Option<Self>> {
        let Binding { descriptor, scope, at: _, removed, declaration: _ } = self.0.as_ref();
        let Ok(target) = self.target() else { return Ok(None) };
        let (arity, first) = (target.arity(), target.first());
        if first.is_none() && removed.is_none() {
            return Ok(None);
        }
        let Some(point @ ([] | [_] | [_, _])) = args.get(arity..) else { return Ok(None) };
        let Some(block) = scope.constant(point)? else { return Ok(None) };
        let own = match removed {
            // reason: the read itself refuses a block past the head.
            Some(removed) if block <= removed.head => removed.at(&descriptor.entry, block)?,
            Some(_) | None => Arc::clone(descriptor),
        };
        if own.function == descriptor.function && first.is_none_or(|first| block >= first) {
            return Ok(None);
        }
        let own = Self::new(&own, scope, block, None);
        let fits = own.target().is_ok_and(|earlier| earlier.arity() == arity);
        Ok(if fits { Some(own) } else { None })
    }

    fn declaration(&self) -> &Declaration {
        self.0.declaration.get_or_init(|| {
            let target =
                resolve_target(&self.0.scope, &self.0.descriptor, self.0.at).map_err(Arc::new);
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
    /// The block a constant coordinate names, or the head without one.
    fn constant(&self, point: &[Expr]) -> Result<Option<u32>> {
        let Some(written) = point.last() else { return Ok(Some(self.client.open().head.number)) };
        if written.any_column_refs()
            || written.contains_outer()
            || written.contains_scalar_subquery()
        {
            return Ok(None);
        }
        let written = match &self.parameters {
            Some(parameters) => relation::resolve_placeholders(written.clone(), parameters)?,
            None if written.exists(|expr| Ok(matches!(expr, Expr::Placeholder(_))))? => {
                return Err(DataFusionError::External(Box::new(Unbound)));
            }
            None => written.clone(),
        };
        let Ok(Expr::Literal(value, _)) = relation::fold_constant(&self.simplify, written) else {
            return Ok(None);
        };
        let block = if let [_] = point {
            relation::block_number(&value).map(Some)
        } else {
            value
                .cast_to(&DataType::Timestamp(TimeUnit::Nanosecond, None))
                .and_then(|time| self.at(&time))
        };
        Ok(block.unwrap_or(None))
    }

    fn at(&self, time: &ScalarValue) -> Result<Option<u32>> {
        if time.is_null() {
            return Ok(None);
        }
        let blocks =
            self.client.resolve(vec![instant(time)]).map_err(error::remote("timestamp"))?;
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
        let instants: Result<Vec<_>> = (0..times.len())
            .filter(|&row| times.is_valid(row))
            .map(|row| ScalarValue::try_from_array(times, row).map(|time| instant(&time)))
            .collect();
        let resolved = self.client.blocks_at(instants?).map_err(error::remote("timestamp"))?;
        if resolved.len() != times.len() - times.null_count() {
            return Err(Failure::Malformed.into_error());
        }
        if times.null_count() == 0 {
            return Ok(UInt32Array::from(resolved));
        }
        let mut values = resolved.into_iter();
        Ok(UInt32Array::from_iter(
            (0..times.len()).map(|row| if times.is_valid(row) { values.next() } else { None }),
        ))
    }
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
                        DataType::Utf8
                            | DataType::Utf8View
                            | DataType::LargeUtf8
                            | DataType::Date32
                            | DataType::Date64
                            | DataType::Null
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
                scope.client.require_state_range(block..=block).map_err(Failure::into_error)?;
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
                    control: &scope.control,
                    history,
                    columns,
                    removed: self.0.removed.is_some(),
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
    /// The first block the function's type reads, above an earlier declaration it does not.
    fn first(&self) -> Option<u32> {
        match self {
            Self::Entry { columns, history: _, current: _ } => columns.first(),
            Self::Method(methods) => methods.first(),
        }
    }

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
                columns.domain("value").expect("an entry returns its value").field()
            }
            Self::Method(methods) => methods.field(),
        };
        Arc::new(field.as_ref().clone().with_nullable(true))
    }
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
            let error =
                dispatch::ViewFunctionDispatchError::decode_all(&mut output).map_err(invalid)?;
            Err(DataFusionError::Execution(format!("view function {name}: {error:?}")))
        }
        _ => Err(DataFusionError::Execution(format!("view function {name}: unknown result tag"))),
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

/// Calls the runtime of the head once, so that the zygote's workers inherit it linked, with what
/// the first call makes once in a process.
pub(crate) fn call_head(client: &Arc<Client>, worker: &mut Worker) -> Result<()> {
    let mut calls = Calls::new(Arc::clone(client));
    let mut remote = calls.begin(client.open().head.number, None).map_err(Failure::into_error)?;
    let _ = run(worker, &mut remote, "Core_version", &[])?;
    Ok(())
}

/// Calls the runtime that `remote` opened, and links it before if the node sent its form.
fn run(
    worker: &mut Worker,
    remote: &mut Remote<'_>,
    method: &str,
    input: &[u8],
) -> Result<Vec<u8>> {
    if let Some(file) = remote.take_form() {
        // SAFETY: this private socket receives only immutable forms from Store::worker_form.
        let form = unsafe { FormFile::received(file) };
        worker.replace(&remote.opened().hash, form).map_err(error::external("runtime call"))?;
    }
    let (_, linked) = worker.head().expect("the node supplies every missing form");
    let mut overlay = sp_state_machine::OverlayedChanges::default();
    let mut extensions = sp_externalities::Extensions::default();
    extensions.register(Worker::version_reader());
    let mut ext = sp_state_machine::Ext::new(&mut overlay, &*remote, Some(&mut extensions));
    worker.call(linked, &mut ext, method, input).map_err(error::external("runtime call"))
}

struct Runtime {
    calls: Calls,
    worker: Arc<parking_lot::Mutex<Worker>>,
}

impl Runtime {
    fn new(client: &Arc<Client>, worker: Arc<parking_lot::Mutex<Worker>>) -> Self {
        Self { calls: Calls::new(Arc::clone(client)), worker }
    }

    fn invoke(
        &mut self,
        client: &Client,
        request: &Descriptor,
        block: u32,
        method: &str,
        input: &[u8],
    ) -> Result<Vec<u8>> {
        if let Some(call) = Call::metadata_of(method, input)
            && let Some(response) = client.response(block, call).map_err(Failure::into_error)?
        {
            return Ok(response);
        }
        let mut worker = self.worker.lock();
        let have = worker.head().map(|(hash, _)| *hash);
        let mut remote = self.calls.begin(block, have.as_ref()).map_err(Failure::into_error)?;
        if matches!(request.function, Function::Method(MethodKind::View))
            && remote
                .opened()
                .version
                .0
                .api_version(&sp_core::hashing::blake2_64(b"RuntimeViewFunction"))
                .is_none()
        {
            let Some(run) =
                client.post_state_runtime(block).map_err(error::remote("view function"))?
            else {
                return Err(error::external("view function")(StoreError::RecordMismatch));
            };
            return Err(DataFusionError::Plan(format!(
                "The runtime at block {block} (spec {}, blocks {} to {}) declares no view function {}.",
                run.spec,
                run.blocks.start(),
                run.blocks.end(),
                request.name,
            )));
        }
        run(&mut worker, &mut remote, method, input)
    }
}

fn values(
    methods: &declared::Methods,
    request: &Descriptor,
    scope: &Scope,
    inputs: &[ColumnarValue],
    points: &UInt32Array,
) -> Result<ArrayRef> {
    let mut outputs = Vec::with_capacity(points.len());
    for (row, point) in points.iter().enumerate() {
        let Some(block) = point else {
            outputs.push(None);
            continue;
        };
        let encoded = methods.input(inputs, row, block);
        // Even a skipped input must report unavailable state first.
        if !matches!(encoded, Ok(Some(_))) {
            scope
                .client
                .require_state_range(block..=block)
                .map_err(Failure::into_error)
                .map_err(|error| error.at(format!("{request} at block {block}")))?;
        }
        let Some((index, input)) = encoded? else {
            outputs.push(None);
            continue;
        };
        let output = scope
            .runtime
            .lock()
            .invoke(&scope.client, request, block, methods.method(), &input)
            .map_err(|error| error.at(format!("{request} at block {block}")))?;
        outputs.push(Some((block, index, output)));
    }
    decode(methods, request, scope, &outputs)
}

fn decode(
    methods: &declared::Methods,
    request: &Descriptor,
    scope: &Scope,
    outputs: &[Option<(u32, usize, Vec<u8>)>],
) -> Result<ArrayRef> {
    let mut errors = if methods.uses_errors() {
        Some(crate::errors::Errors::new(&scope.client, crate::errors::ResolutionPoint::Post))
    } else {
        None
    };
    let programs = methods.programs(outputs)?;
    let Some((first_span, first_index, first)) = programs.first() else {
        return Ok(arrow::array::new_null_array(methods.field().data_type(), outputs.len()));
    };
    let mut active = (first_span.clone(), *first_index);
    let mut builder = first.decoder(outputs.len());
    for output in outputs {
        let Some((block, index, output)) = output else {
            builder.append_null();
            continue;
        };
        let value = if matches!(request.function, Function::Method(MethodKind::View)) {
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
            builder = builder.bind(program).map_err(error::external("runtime call"))?;
            active = (span.clone(), *sig);
        }
        let (next, rest) = builder
            .append_with(value, resolver)
            .map_err(|error| invalid_result(error).at(format!("{request} at block {block}")))?;
        if !rest.is_empty() {
            return Err(DataFusionError::Execution(format!(
                "{request} at block {block}: runtime call result leaves {} undecoded bytes",
                rest.len()
            )));
        }
        builder = next;
    }
    builder.finish().map_err(invalid_result)
}
