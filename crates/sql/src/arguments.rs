use crate::call::Executor;
use crate::session::Depth;
use arrow::array::ArrayRef;
use arrow::datatypes::{DataType, Field, Fields};
use datafusion::common::{DFSchema, DataFusionError, Result, ScalarValue, TableReference};
use datafusion::execution::SessionState;
use datafusion::logical_expr::Expr;
use datafusion::logical_expr::simplify::SimplifyContext;
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use datafusion::sql::planner::object_name_to_table_reference;
use datafusion::sql::sqlparser::ast::{ExprWithAlias, FunctionArg, FunctionArgExpr, TableFactor};

use core::ops::ControlFlow;
use std::sync::Arc;

/// The length of a hash, in bytes.
const HASH_LEN: usize = 32;

/// A table function's name, its required argument count and the defaults of its trailing ones.
pub(crate) struct Function {
    name: &'static str,
    required: usize,
    defaults: &'static [ScalarValue],
}

impl Function {
    pub(crate) const fn name(&self) -> &'static str {
        self.name
    }

    pub(crate) const fn required(&self) -> usize {
        self.required
    }

    pub(crate) const fn defaults(&self) -> &'static [ScalarValue] {
        self.defaults
    }
}

/// The table functions of every session.
const FUNCTIONS: [Function; 4] = [
    Function {
        name: "entry_at",
        required: 2,
        defaults: &[ScalarValue::Null, ScalarValue::Boolean(Some(false))],
    },
    Function { name: "storage_diff", required: 2, defaults: &[] },
    Function { name: "storage", required: 5, defaults: &[] },
    Function { name: "index", required: 4, defaults: &[] },
];

/// The table functions that execute through the client's executor.
const CALLS: [Function; 2] = [
    Function { name: "runtime_call", required: 3, defaults: &[] },
    Function { name: "view_function", required: 3, defaults: &[] },
];

/// The table functions of a session with `executor`: `runtime_call` and `view_function` only
/// when it has one, so without it they keep `DataFusion`'s lookup error.
pub(crate) fn functions(
    executor: Option<&Arc<Executor>>,
) -> impl Iterator<Item = &'static Function> {
    FUNCTIONS.iter().chain(executor.into_iter().flat_map(|_| CALLS.iter()))
}

/// Collects the constant inputs of a statement's table functions before its history capture.
pub(crate) struct Arguments<'call> {
    state: &'call SessionState,
    executor: Option<&'call Arc<Executor>>,
    calls: Calls,
}

pub(crate) type Calls = Vec<(String, Vec<ScalarValue>)>;

impl<'call> Arguments<'call> {
    pub(crate) fn new(state: &'call SessionState, executor: Option<&'call Arc<Executor>>) -> Self {
        Self { state, executor, calls: Vec::new() }
    }

    pub(crate) fn into_calls(self) -> Calls {
        self.calls
    }

    pub(crate) fn table(&mut self, relation: &TableFactor) -> ControlFlow<DataFusionError> {
        let (name, arguments) = {
            #[expect(
                clippy::wildcard_enum_match_arm,
                reason = "this match consumes an upstream enum"
            )]
            match relation {
                TableFactor::Table {
                    name,
                    args: Some(args),
                    alias: _,
                    with_hints: _,
                    version: _,
                    with_ordinality: _,
                    partitions: _,
                    json_path: _,
                    sample: _,
                    index_hints: _,
                } => (name, &args.args),
                TableFactor::Function { name, args, lateral: _, with_ordinality: _, alias: _ } => {
                    (name, args)
                }
                _ => return ControlFlow::Continue(()),
            }
        };
        let normalize = self.state.config_options().sql_parser.enable_ident_normalization;
        let name = match object_name_to_table_reference(name.clone(), normalize) {
            Ok(name) => name,
            Err(error) => return ControlFlow::Break(error),
        };
        if !matches!(name, TableReference::Bare { table: _ }) {
            return ControlFlow::Break(DataFusionError::Plan(format!(
                "table function {name} must use a bare name; pass a storage entry as source text"
            )));
        }
        if !functions(self.executor).any(|function| function.name == name.table()) {
            return ControlFlow::Continue(());
        };

        self.record(String::from(name.table()), arguments)
    }

    fn record(&mut self, name: String, arguments: &[FunctionArg]) -> ControlFlow<DataFusionError> {
        let mut expressions = Vec::new();
        for argument in arguments {
            match plan(self.state, argument) {
                Ok(expression) => expressions.push(expression),
                Err(error) => return ControlFlow::Break(error),
            }
        }
        match simplified(self.state, expressions) {
            Ok(values) => {
                if !self.calls.iter().any(|(called, args)| called == &name && args == &values) {
                    self.calls.push((name, values));
                }
                ControlFlow::Continue(())
            }
            Err(error) => ControlFlow::Break(error),
        }
    }
}

/// The planned expression of one table-function argument.
fn plan(state: &SessionState, argument: &FunctionArg) -> Result<Expr> {
    #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
    match argument {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(expression)) => state
            .create_logical_expr_from_sql_expr(
                ExprWithAlias { expr: expression.clone(), alias: None },
                &DFSchema::empty(),
            )
            .map_err(|error| error.context("planning table-function bound constants")),
        other => Err(DataFusionError::Plan(format!("Unsupported function argument: {other}"))),
    }
}

/// Constant folding before capture cannot depend on the execution clock.
fn simplified(state: &SessionState, expressions: Vec<Expr>) -> Result<Vec<ScalarValue>> {
    let context =
        SimplifyContext::builder().with_config_options(Arc::clone(state.config_options())).build();
    let simplify = ExprSimplifier::new(context);
    let schema = DFSchema::empty();
    let mut values = Vec::with_capacity(expressions.len());
    for expr in expressions {
        let expr = simplify.simplify(simplify.coerce(expr, &schema)?)?;
        values.push(constant(&expr)?);
    }
    Ok(values)
}

fn constant(expression: &Expr) -> Result<ScalarValue> {
    if let Expr::Literal(value, _) = expression {
        Ok(value.clone())
    } else {
        Err(DataFusionError::Plan(String::from("table-function arguments must be bound constants")))
    }
}

pub(crate) fn number(value: &ScalarValue) -> Result<u64> {
    {
        #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
        match *value {
            ScalarValue::UInt8(Some(value)) => Ok(u64::from(value)),
            ScalarValue::UInt16(Some(value)) => Ok(u64::from(value)),
            ScalarValue::UInt32(Some(value)) => Ok(u64::from(value)),
            ScalarValue::UInt64(Some(value)) => Ok(value),
            ScalarValue::Int8(Some(value)) if value >= 0 => Ok(u64::from(value.cast_unsigned())),
            ScalarValue::Int16(Some(value)) if value >= 0 => Ok(u64::from(value.cast_unsigned())),
            ScalarValue::Int32(Some(value)) if value >= 0 => Ok(u64::from(value.cast_unsigned())),
            ScalarValue::Int64(Some(value)) if value >= 0 => Ok(value.cast_unsigned()),
            _ => {
                Err(DataFusionError::Plan(String::from("expected a nonnegative integer constant")))
            }
        }
    }
}

pub(crate) fn hash(value: &ScalarValue) -> Result<[u8; HASH_LEN]> {
    {
        #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
        match value {
            ScalarValue::Binary(Some(bytes))
            | ScalarValue::BinaryView(Some(bytes))
            | ScalarValue::LargeBinary(Some(bytes))
            | ScalarValue::FixedSizeBinary(32, Some(bytes)) => {
                let Ok(hash) = <[u8; HASH_LEN]>::try_from(bytes.as_slice()) else {
                    return Err(DataFusionError::Plan(String::from(
                        "metadata identity must contain exactly 32 bytes",
                    )));
                };
                Ok(hash)
            }
            _ => Err(DataFusionError::Plan(String::from(
                "metadata identity must be a non-null 32-byte binary constant",
            ))),
        }
    }
}

pub(crate) fn array(value: &ScalarValue, field: &Field) -> Result<ArrayRef> {
    coercion(&value.data_type(), field.data_type(), Depth::ROOT)?;

    if let ScalarValue::FixedSizeBinary(length, Some(bytes)) = value
        && usize::try_from(*length) != Ok(bytes.len())
    {
        return Err(DataFusionError::Plan(String::from(
            "argument has an invalid fixed binary length",
        )));
    }
    Ok(arrow::compute::cast_with_options(
        value.to_array()?.as_ref(),
        field.data_type(),
        &arrow::compute::CastOptions { safe: false, ..Default::default() },
    )?)
}

fn coercion(source: &DataType, target: &DataType, depth: Depth) -> Result<()> {
    let Some(below) = depth.descend() else {
        return Err(DataFusionError::Plan(String::from("argument type is nested too deeply")));
    };
    match (source, target) {
        (DataType::Null, _) | (DataType::Boolean, DataType::Boolean) => Ok(()),
        (source, target) if is_integer(source) && is_integer(target) => Ok(()),
        (source, target) if is_binary(source) && is_binary(target) => Ok(()),
        (source, target) if source.is_string() && target.is_string() => Ok(()),
        (DataType::Struct(sources), DataType::Struct(targets)) if same_names(sources, targets) => {
            // reason: the arm's guard requires both structs to have one length.
            for (from, to) in sources.iter().zip(targets) {
                coercion(from.data_type(), to.data_type(), below)?;
            }
            Ok(())
        }
        (
            DataType::List(source)
            | DataType::LargeList(source)
            | DataType::FixedSizeList(source, _),
            DataType::List(target)
            | DataType::LargeList(target)
            | DataType::FixedSizeList(target, _),
        ) => coercion(source.data_type(), target.data_type(), below),
        _ => Err(DataFusionError::Plan(format!("argument cannot convert {source} to {target}"))),
    }
}

fn is_integer(ty: &DataType) -> bool {
    ty.is_integer()
        || matches!(
            ty,
            DataType::Decimal32(_, 0)
                | DataType::Decimal64(_, 0)
                | DataType::Decimal128(_, 0)
                | DataType::Decimal256(_, 0)
        )
}

fn is_binary(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::Binary
            | DataType::BinaryView
            | DataType::LargeBinary
            | DataType::FixedSizeBinary(_)
    )
}

/// Whether two structs have as many fields, with the same names in the same order.
fn same_names(sources: &Fields, targets: &Fields) -> bool {
    // reason: the lengths are compared first, so `zip` visits every field.
    sources.len() == targets.len()
        && sources.iter().zip(targets).all(|(source, target)| source.name() == target.name())
}

#[cfg(test)]
mod tests;
