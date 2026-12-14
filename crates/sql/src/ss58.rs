use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray as _, FixedSizeBinaryBuilder, StringBuilder};
use arrow::compute::cast;
use arrow::datatypes::{DataType, FieldRef};
use datafusion::common::config::ConfigOptions;
use datafusion::common::metadata::{FieldMetadata, ScalarAndMetadata};
use datafusion::common::tree_node::Transformed;
use datafusion::common::{DFSchema, DataFusionError, Result, ScalarValue};
use datafusion::functions::core::with_metadata::WithMetadataFunc;
use datafusion::logical_expr::expr::{BinaryExpr, InList, ScalarFunction};
use datafusion::logical_expr::expr_fn::SimpleScalarUDF;
use datafusion::logical_expr::expr_rewriter::FunctionRewrite;
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::{
    ColumnarValue, Documentation, Expr, ExprSchemable as _, Operator, ReturnFieldArgs,
    ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature, Volatility,
};
use datafusion::sql::sqlparser::ast::{self, BinaryOperator};
use shukuzo_core::schema;
use shukuzo_core::ss58::{self, DecodeError, Format};
use sp_core::crypto::Ss58AddressFormat;

/// The length of an account, in bytes.
const ACCOUNT_LEN: i32 = 32;

/// What an argument was given as.
#[derive(Clone, Copy)]
enum Shape {
    /// One value.
    Scalar,
    /// A column of values.
    Array,
}

/// The single argument as an array of `kind`, and what it was given as.
fn argument(arguments: &[ColumnarValue], kind: &DataType) -> Result<(ArrayRef, Shape)> {
    let [argument] = arguments else {
        return Err(DataFusionError::Internal(String::from("ss58 takes one argument")));
    };
    let shape = match argument {
        ColumnarValue::Scalar(_) => Shape::Scalar,
        ColumnarValue::Array(_) => Shape::Array,
    };
    Ok((cast(&argument.to_array(1)?, kind)?, shape))
}

/// `output` in the shape of the argument it was computed from.
fn shaped(output: ArrayRef, shape: Shape) -> Result<ColumnarValue> {
    Ok(match shape {
        Shape::Scalar => ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?),
        Shape::Array => ColumnarValue::Array(output),
    })
}

fn required(format: Option<Ss58AddressFormat>) -> Result<Format> {
    let Some(format) = format else {
        return Err(DataFusionError::Plan(String::from(
            "ss58 requires properties.ss58Format in the chain specification",
        )));
    };
    Ok(Format::bind(format.prefix()).expect("the chain validates its SS58 format"))
}

pub(crate) fn encode(format: Option<Ss58AddressFormat>) -> ScalarUDF {
    ScalarUDF::from(SimpleScalarUDF::new_with_signature(
        "ss58",
        Signature::one_of(
            [
                DataType::Binary,
                DataType::BinaryView,
                DataType::LargeBinary,
                DataType::FixedSizeBinary(ACCOUNT_LEN),
                DataType::Null,
            ]
            .into_iter()
            .map(|kind| TypeSignature::Exact(vec![kind]))
            .collect(),
            Volatility::Immutable,
        ),
        DataType::Utf8,
        Arc::new(move |arguments| {
            let format = required(format)?;
            let (input, shape) = argument(arguments, &DataType::BinaryView)?;
            let input = input.as_binary_view();
            let mut output =
                StringBuilder::with_capacity(input.len(), input.len() * ss58::MAX_TEXT);
            for (row, bytes) in input.iter().enumerate() {
                let Some(bytes) = bytes else {
                    output.append_null();
                    continue;
                };
                let Ok(account) = <&[u8; ss58::ACCOUNT_BYTES]>::try_from(bytes) else {
                    return Err(DataFusionError::Execution(format!(
                        "ss58 requires a 32-byte account value at batch row {row}"
                    )));
                };
                output.append_value(format.encode(account, &mut [0; ss58::MAX_TEXT]));
            }
            shaped(Arc::new(output.finish()), shape)
        }),
    ))
}

pub(crate) fn decode(format: Option<Ss58AddressFormat>) -> ScalarUDF {
    ScalarUDF::from(SimpleScalarUDF::new_with_signature(
        "from_ss58",
        Signature::one_of(
            [DataType::Utf8, DataType::Utf8View, DataType::LargeUtf8, DataType::Null]
                .into_iter()
                .map(|kind| TypeSignature::Exact(vec![kind]))
                .collect(),
            Volatility::Immutable,
        ),
        DataType::FixedSizeBinary(ACCOUNT_LEN),
        Arc::new(move |arguments| {
            let (input, shape) = argument(arguments, &DataType::Utf8View)?;
            shaped(decode_text(input.as_ref(), format)?, shape)
        }),
    ))
}

fn decode_text(input: &dyn Array, format: Option<Ss58AddressFormat>) -> Result<ArrayRef> {
    let format = required(format)?;
    let input = input.as_string_view();
    let mut output = FixedSizeBinaryBuilder::with_capacity(input.len(), ACCOUNT_LEN);
    for (row, text) in input.iter().enumerate() {
        let Some(text) = text else {
            output.append_null();
            continue;
        };
        output.append_value(account(text, Some(row), format)?)?;
    }
    Ok(Arc::new(output.finish()))
}

pub(crate) fn literal(text: &str, format: Option<Ss58AddressFormat>) -> Result<ScalarValue> {
    let bytes = account(text, None, required(format)?)?;
    Ok(ScalarValue::FixedSizeBinary(ACCOUNT_LEN, Some(Vec::from(bytes))))
}

fn account(text: &str, row: Option<usize>, format: Format) -> Result<[u8; ss58::ACCOUNT_BYTES]> {
    let reason = match format.decode(text) {
        Ok(bytes) => return Ok(bytes),
        Err(DecodeError::ChecksumMismatch) => String::from("invalid checksum"),
        Err(DecodeError::InvalidDigit) => String::from("invalid base58 character"),
        Err(DecodeError::InvalidLength) => String::from("invalid length or leading zeroes"),
        Err(DecodeError::PrefixMismatch) => format!("expected SS58 prefix {}", format.number()),
        Err(DecodeError::TextTooLong) => {
            return Err(match row {
                Some(row) => DataFusionError::Execution(format!(
                    "from_ss58 AccountId32 exceeds {} characters at batch row {row}",
                    ss58::MAX_TEXT
                )),
                None => DataFusionError::Plan(format!(
                    "SS58 account exceeds {} characters",
                    ss58::MAX_TEXT
                )),
            });
        }
    };
    Err(DataFusionError::Plan(match row {
        Some(row) => format!("from_ss58 at batch row {row}: '{text}': {reason}"),
        None => format!("from_ss58: '{text}': {reason}"),
    }))
}

#[derive(Debug)]
pub(crate) struct Comparisons {
    decode: Arc<ScalarUDF>,
    bound: Arc<ScalarUDF>,
}

const DISTINCT: &str = "IS DISTINCT FROM";
const NOT_DISTINCT: &str = "IS NOT DISTINCT FROM";

/// Native SQL converts these two spellings without calling its binary expression planners.
pub(crate) fn comparisons(statement: &mut ast::Statement) {
    let _: core::ops::ControlFlow<core::convert::Infallible> =
        ast::visit_expressions_mut(statement, plannable);
}

fn plannable(expr: &mut ast::Expr) -> core::ops::ControlFlow<core::convert::Infallible> {
    if matches!(expr, ast::Expr::IsDistinctFrom(..) | ast::Expr::IsNotDistinctFrom(..)) {
        let written =
            core::mem::replace(expr, ast::Expr::Value(ast::Value::Null.with_empty_span()));
        #[expect(
            clippy::wildcard_enum_match_arm,
            reason = "only the two guarded forms reach this match"
        )]
        let (left, op, right) = match written {
            ast::Expr::IsDistinctFrom(left, right) => (left, DISTINCT, right),
            ast::Expr::IsNotDistinctFrom(left, right) => (left, NOT_DISTINCT, right),
            _ => unreachable!("only a distinct comparison is converted"),
        };
        *expr = ast::Expr::BinaryOp { left, op: BinaryOperator::Custom(String::from(op)), right };
    }
    core::ops::ControlFlow::Continue(())
}

impl ExprPlanner for Comparisons {
    fn plan_binary_op(
        &self,
        mut expr: RawBinaryExpr,
        schema: &DFSchema,
    ) -> Result<PlannerResult<RawBinaryExpr>> {
        #[expect(
            clippy::wildcard_enum_match_arm,
            reason = "only equality and inequality use SS58 spellings"
        )]
        let op = match &expr.op {
            BinaryOperator::Eq => Operator::Eq,
            BinaryOperator::NotEq => Operator::NotEq,
            BinaryOperator::Spaceship => Operator::IsNotDistinctFrom,
            BinaryOperator::Custom(name) if name == DISTINCT => Operator::IsDistinctFrom,
            BinaryOperator::Custom(name) if name == NOT_DISTINCT => Operator::IsNotDistinctFrom,
            _ => return Ok(PlannerResult::Original(expr)),
        };
        let left = conversion(&expr.left, &expr.right, schema)?;
        let right = conversion(&expr.right, &expr.left, schema)?;
        if left == Conversion::Keep
            && right == Conversion::Keep
            && !matches!(expr.op, BinaryOperator::Custom(_))
        {
            return Ok(PlannerResult::Original(expr));
        }
        expr.left = self.convert(expr.left, left);
        expr.right = self.convert(expr.right, right);
        Ok(PlannerResult::Planned(Expr::BinaryExpr(BinaryExpr::new(
            Box::new(expr.left),
            op,
            Box::new(expr.right),
        ))))
    }
}

impl FunctionRewrite for Comparisons {
    fn name(&self) -> &str {
        "account_comparisons"
    }

    fn rewrite(
        &self,
        expr: Expr,
        schema: &DFSchema,
        _: &ConfigOptions,
    ) -> Result<Transformed<Expr>> {
        #[expect(
            clippy::wildcard_enum_match_arm,
            reason = "the other upstream expressions are unchanged"
        )]
        match expr {
            Expr::InList(list) => self.list(list, schema),
            other => Ok(Transformed::no(other)),
        }
    }
}

impl Comparisons {
    pub(crate) fn needed(expression: &Expr) -> bool {
        matches!(expression, Expr::InList(_))
    }

    pub(crate) fn new(decode: Arc<ScalarUDF>, format: Option<Ss58AddressFormat>) -> Self {
        let bound = Arc::new(ScalarUDF::from(SimpleScalarUDF::new_with_signature(
            "account_comparison_operand",
            Signature::any(1, Volatility::Immutable),
            DataType::BinaryView,
            Arc::new(move |arguments| bound_operand(arguments, format)),
        )));
        Self { decode, bound }
    }

    fn convert(&self, expr: Expr, turn: Conversion) -> Expr {
        let function = match turn {
            Conversion::Keep => return expr,
            Conversion::Address => &self.decode,
            Conversion::Parameter => &self.bound,
        };
        Expr::ScalarFunction(ScalarFunction::new_udf(Arc::clone(function), vec![expr]))
    }

    fn list(&self, mut input: InList, schema: &DFSchema) -> Result<Transformed<Expr>> {
        let mut changed = false;
        if input.expr.get_type(schema)?.is_string() {
            for value in &input.list {
                let turn = conversion(&input.expr, value, schema)?;
                if turn != Conversion::Keep {
                    input.expr = Box::new(self.convert(*input.expr, turn));
                    changed = true;
                    break;
                }
            }
        } else {
            for value in &mut input.list {
                let turn = conversion(value, &input.expr, schema)?;
                if turn != Conversion::Keep {
                    let text = core::mem::replace(value, Expr::Literal(ScalarValue::Null, None));
                    *value = self.convert(text, turn);
                    changed = true;
                }
            }
        }
        Ok(Transformed::new(
            Expr::InList(input),
            changed,
            datafusion::common::tree_node::TreeNodeRecursion::Continue,
        ))
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Conversion {
    Keep,
    Address,
    Parameter,
}

fn conversion(text: &Expr, other: &Expr, schema: &DFSchema) -> Result<Conversion> {
    let parameter = matches!(text, Expr::Placeholder(_));
    if !parameter && !text.get_type(schema).is_ok_and(|kind| kind.is_string()) {
        return Ok(Conversion::Keep);
    }
    if matches!(other, Expr::Placeholder(_)) {
        return Ok(Conversion::Keep);
    }
    let Ok(data) = other.get_type(schema) else { return Ok(Conversion::Keep) };
    if !crate::arguments::is_binary(&data) {
        return Ok(Conversion::Keep);
    }
    let metadata = other.metadata(schema)?;
    if let Some(hasher) = metadata.inner().get("hasher")
        && !parameter
    {
        return Err(DataFusionError::Plan(format!("cannot compare {hasher} digest with text")));
    }
    if data != DataType::FixedSizeBinary(ACCOUNT_LEN)
        || !metadata.inner().contains_key(schema::ACCOUNT)
    {
        return Ok(Conversion::Keep);
    }
    Ok(if parameter { Conversion::Parameter } else { Conversion::Address })
}

fn bound_operand(
    arguments: &[ColumnarValue],
    format: Option<Ss58AddressFormat>,
) -> Result<ColumnarValue> {
    let [value] = arguments else {
        return Err(DataFusionError::Internal(String::from("account comparison has one operand")));
    };
    if value.data_type().is_string() {
        let (input, shape) = argument(arguments, &DataType::Utf8View)?;
        let output = decode_text(input.as_ref(), format)?;
        return shaped(cast(&output, &DataType::BinaryView)?, shape);
    }
    if !crate::arguments::is_binary(&value.data_type()) && value.data_type() != DataType::Null {
        return Err(DataFusionError::Execution(format!(
            "account comparison requires text or bytes, got {}",
            value.data_type()
        )));
    }
    let (output, shape) = argument(arguments, &DataType::BinaryView)?;
    shaped(output, shape)
}

pub(crate) fn parameter(value: ScalarAndMetadata) -> ScalarAndMetadata {
    let (value, metadata) = value.into_inner();
    let Some(metadata) = metadata else { return ScalarAndMetadata::new(value, None) };
    if !metadata.inner().contains_key(schema::ACCOUNT) {
        return ScalarAndMetadata::new(value, Some(metadata));
    }
    let mut fields = metadata.inner().clone();
    let _ = fields.remove(schema::ACCOUNT);
    ScalarAndMetadata::new(value, Some(FieldMetadata::new(fields)))
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct Metadata(pub WithMetadataFunc);

impl ScalarUDFImpl for Metadata {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn signature(&self) -> &Signature {
        self.0.signature()
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.0.documentation()
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.0.return_type(arg_types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs<'_>) -> Result<FieldRef> {
        for key in args.scalar_arguments.iter().skip(1).step_by(2) {
            if matches!(key.and_then(ScalarValue::try_as_str), Some(Some(schema::ACCOUNT))) {
                return Err(DataFusionError::Plan(format!(
                    "with_metadata cannot set {}",
                    schema::ACCOUNT
                )));
            }
        }
        self.0.return_field_from_args(args)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        self.0.invoke_with_args(args)
    }
}
