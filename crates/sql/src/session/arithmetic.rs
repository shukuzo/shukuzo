use std::collections::BTreeSet;
use std::sync::Arc;

use arrow::array::{ArrayRef, Datum, Scalar};
use arrow::datatypes::{DataType, Field};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNodeRecursion};
use datafusion::common::types::NativeType;
use datafusion::common::{DFSchema, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::binary::BinaryTypeCoercer;
use datafusion::logical_expr::expr::{BinaryExpr, ScalarFunction};
use datafusion::logical_expr::expr_rewriter::FunctionRewrite;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::utils::AggregateOrderSensitivity;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, Coercion, ColumnarValue, Documentation, Expr,
    ExprSchemable as _, GroupsAccumulator, Operator, ReversedUDAF, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, StatisticsArgs, TypeSignature, TypeSignatureClass, Volatility,
};
use datafusion::sql::sqlparser::ast::{self, BinaryOperator};

#[derive(Debug)]
pub(crate) struct Checked;

impl Checked {
    pub(crate) fn needed(expression: &Expr) -> bool {
        matches!(expression, Expr::BinaryExpr(binary)
            if matches!(binary.op, Operator::Plus | Operator::Minus | Operator::Multiply))
            || matches!(expression, Expr::ScalarFunction(function)
                if function.func.name() == "named_struct")
    }
}

impl FunctionRewrite for Checked {
    fn name(&self) -> &str {
        "checked_integer_arithmetic"
    }

    fn rewrite(
        &self,
        expr: Expr,
        schema: &DFSchema,
        _: &ConfigOptions,
    ) -> Result<Transformed<Expr>> {
        if let Expr::ScalarFunction(function) = &expr
            && function.func.name() == "named_struct"
        {
            let mut names = BTreeSet::new();
            for value in function.args.iter().step_by(2) {
                if let Expr::Literal(value, _) = value
                    && let Some(Some(name)) = value.try_as_str()
                    && !names.insert(name)
                {
                    return Err(DataFusionError::Plan(format!("duplicate struct member {name:?}")));
                }
            }
        }
        checked(expr, schema)
    }
}

/// Parameter substitution comes after planning fixes the result type of a difference.
pub(crate) fn type_parameter(expr: &mut ast::Expr, parameters: &datafusion::common::ParamValues) {
    if let ast::Expr::BinaryOp { left, op: BinaryOperator::Minus, right } = expr {
        type_operand(left, parameters);
        type_operand(right, parameters);
    }
}

fn type_operand(mut expr: &mut ast::Expr, parameters: &datafusion::common::ParamValues) {
    // Bound: each step removes one pair of parentheses.
    while let ast::Expr::Nested(inner) = expr {
        expr = inner;
    }
    let ast::Expr::Value(value) = expr else { return };
    let ast::Value::Placeholder(id) = &value.value else { return };
    let Ok(bound) = parameters.get_placeholders_with_values(id) else { return };
    #[expect(clippy::wildcard_enum_match_arm, reason = "only unsigned operands widen a difference")]
    let data_type = match bound.value {
        ScalarValue::UInt8(_) => ast::DataType::TinyIntUnsigned(None),
        ScalarValue::UInt16(_) => ast::DataType::SmallIntUnsigned(None),
        ScalarValue::UInt32(_) => ast::DataType::IntUnsigned(None),
        ScalarValue::UInt64(_) => ast::DataType::BigIntUnsigned(None),
        _ => return,
    };
    *expr = ast::Expr::Cast {
        kind: ast::CastKind::Cast,
        expr: Box::new(ast::Expr::Value(value.clone())),
        data_type,
        array: false,
        format: None,
    };
}

const UNSIGNED_DIGITS: u8 = 20;

pub(crate) fn checked(expr: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let Expr::BinaryExpr(BinaryExpr { left: left_operand, op, right: right_operand }) = &expr
    else {
        return Ok(Transformed::no(expr));
    };
    if !matches!(op, Operator::Plus | Operator::Minus | Operator::Multiply) {
        return Ok(Transformed::no(expr));
    }
    let left_type = operand_type(left_operand, schema)?;
    let right_type = operand_type(right_operand, schema)?;
    let coercion = BinaryTypeCoercer::new(&left_type, op, &right_type);
    let result = coercion.get_result_type()?;
    if !result.is_integer() {
        return Ok(Transformed::no(expr));
    }
    let (left_input, right_input) = coercion.get_input_types()?;
    if left_type == left_input
        && right_type == right_input
        && let (Expr::Literal(left, _), Expr::Literal(right, _)) =
            (left_operand.as_ref(), right_operand.as_ref())
        && let Ok(value) = constant(*op, left, right)
    {
        return Ok(Transformed::yes(Expr::Literal(value, None)));
    }
    let function = Kernel::function(*op, [left_input.clone(), right_input.clone()], result);
    let Expr::BinaryExpr(BinaryExpr { left, op: _, right }) = expr else {
        unreachable!("a checked operator has two operands");
    };
    let left = if left_type == left_input {
        *left
    } else {
        datafusion::logical_expr::expr_fn::cast(*left, left_input)
    };
    let right = if right_type == right_input {
        *right
    } else {
        datafusion::logical_expr::expr_fn::cast(*right, right_input)
    };
    Ok(Transformed::yes(Expr::ScalarFunction(ScalarFunction::new_udf(function, vec![left, right]))))
}

fn operand_type(expression: &Expr, schema: &DFSchema) -> Result<DataType> {
    if let Expr::ScalarFunction(function) = expression
        && let Some(kernel) = function.func.inner().downcast_ref::<Kernel>()
    {
        return Ok(kernel.result.clone());
    }
    expression.get_type(schema)
}

/// Widens unsigned differences before the projection gets its schema.
/// Plans a decimal division as a kernel over a widened dividend, giving the quotient
/// `max(16, s1 + 4, s2)` fraction digits: the static form of Postgres's numeric division scale
/// (`select_div_scale`: 16 significant digits for a quotient of weight zero, never fewer than either
/// operand's scale). Arrow types `l / r` with scale `s1 + 4` (`arrow-arith` `numeric.rs:924-931`),
/// which keeps 4 of the 9 decimals of `free / 1e9`.
#[derive(Debug)]
pub(crate) struct Quotient;

impl ExprPlanner for Quotient {
    fn plan_binary_op(
        &self,
        expr: RawBinaryExpr,
        schema: &DFSchema,
    ) -> Result<PlannerResult<RawBinaryExpr>> {
        if !matches!(expr.op, BinaryOperator::Minus | BinaryOperator::Divide) {
            return Ok(PlannerResult::Original(expr));
        }
        // An operand whose type does not resolve fails in coercion, and an unbound parameter is
        // typed `Null` until its value replaces it.
        let (Ok(left), Ok(right)) = (expr.left.get_type(schema), expr.right.get_type(schema))
        else {
            return Ok(PlannerResult::Original(expr));
        };
        if expr.op == BinaryOperator::Minus {
            if !left.is_unsigned_integer() || !right.is_unsigned_integer() {
                return Ok(PlannerResult::Original(expr));
            }
            let wide = if left == DataType::UInt64 || right == DataType::UInt64 {
                DataType::Decimal128(UNSIGNED_DIGITS, 0)
            } else {
                DataType::Int64
            };
            // Decimal subtraction adds a carry digit. The difference fits the operands' precision.
            let difference = datafusion::logical_expr::expr_fn::cast(expr.left, wide.clone())
                - datafusion::logical_expr::expr_fn::cast(expr.right, wide.clone());
            return Ok(PlannerResult::Planned(datafusion::logical_expr::expr_fn::cast(
                difference, wide,
            )));
        }
        if left.is_null() || right.is_null() {
            return Ok(PlannerResult::Original(expr));
        }
        let Ok((dividend, divisor)) =
            BinaryTypeCoercer::new(&left, &Operator::Divide, &right).get_input_types()
        else {
            return Ok(PlannerResult::Original(expr));
        };
        let Some([dividend, divisor]) = widened(&dividend, &divisor) else {
            return Ok(PlannerResult::Original(expr));
        };
        let result =
            BinaryTypeCoercer::new(&dividend, &Operator::Divide, &divisor).get_result_type()?;
        let function = Kernel::function(Operator::Divide, [dividend, divisor], result);
        Ok(PlannerResult::Planned(Expr::ScalarFunction(ScalarFunction::new_udf(
            function,
            vec![expr.left, expr.right],
        ))))
    }
}

/// The operand types for `max(16, s1 + 4, s2)` quotient digits: the dividend widened in the
/// narrowest decimal that holds the kernel's `l * 10^(4 + s2)`, and in 76 digits by as many as
/// those hold; `None` keeps the operands.
fn widened(dividend: &DataType, divisor: &DataType) -> Option<[DataType; 2]> {
    let (DataType::Decimal128(precision, scale) | DataType::Decimal256(precision, scale)) =
        *dividend
    else {
        return None;
    };
    let (DataType::Decimal128(divisor_precision, divisor_scale)
    | DataType::Decimal256(divisor_precision, divisor_scale)) = *divisor
    else {
        return None;
    };
    let wanted = i16::from(divisor_scale.max(16)) - i16::from(scale) - 4;
    let needed = i16::from(precision) + (i16::from(divisor_scale) + 4).max(0);
    if matches!((dividend, divisor), (DataType::Decimal128(..), DataType::Decimal128(..)))
        && wanted <= i16::from(arrow::datatypes::DECIMAL128_MAX_PRECISION) - needed
    {
        let shift = u8::try_from(wanted).ok().filter(|shift| *shift > 0)?;
        return Some([
            DataType::Decimal128(precision.checked_add(shift)?, scale.checked_add_unsigned(shift)?),
            divisor.clone(),
        ]);
    }
    let shift =
        u8::try_from(wanted.min(i16::from(arrow::datatypes::DECIMAL256_MAX_PRECISION) - needed))
            .ok()
            .filter(|shift| *shift > 0)?;
    Some([
        DataType::Decimal256(precision.checked_add(shift)?, scale.checked_add_unsigned(shift)?),
        DataType::Decimal256(divisor_precision, divisor_scale),
    ])
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Kernel {
    op: Operator,
    inputs: [DataType; 2],
    result: DataType,
    signature: Signature,
}

impl Kernel {
    /// Coercion casts the operands to `inputs`.
    fn function(op: Operator, inputs: [DataType; 2], result: DataType) -> Arc<ScalarUDF> {
        Arc::new(ScalarUDF::new_from_impl(Self {
            op,
            inputs,
            result,
            signature: Signature::user_defined(Volatility::Immutable),
        }))
    }
}

impl ScalarUDFImpl for Kernel {
    fn name(&self) -> &str {
        #[expect(
            clippy::wildcard_enum_match_arm,
            reason = "only the four kernel operators are constructed"
        )]
        match self.op {
            Operator::Plus => "checked_add",
            Operator::Minus => "checked_sub",
            Operator::Multiply => "checked_mul",
            Operator::Divide => "checked_div",
            _ => unreachable!("only the four arithmetic operators need these kernels"),
        }
    }

    // A kernel names its column as the operator it replaces does.
    fn schema_name(&self, args: &[Expr]) -> Result<String> {
        let [left, right] = args else {
            return Err(DataFusionError::Internal(String::from("an operator has two operands")));
        };
        Ok(format!("{} {} {}", left.schema_name(), self.op, right.schema_name()))
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, _: &[DataType]) -> Result<Vec<DataType>> {
        Ok(Vec::from(self.inputs.clone()))
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(self.result.clone())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        calculate(self.op, &args.args)
    }
}

enum Operand {
    One(Scalar<ArrayRef>),
    Many(ArrayRef),
}

impl Operand {
    fn read(value: &ColumnarValue) -> Result<Self> {
        match value {
            ColumnarValue::Scalar(value) => Ok(Self::One(value.to_scalar()?)),
            ColumnarValue::Array(values) => Ok(Self::Many(Arc::clone(values))),
        }
    }

    fn datum(&self) -> &dyn Datum {
        match self {
            Self::One(value) => value,
            Self::Many(values) => values,
        }
    }
}

fn calculate(op: Operator, arguments: &[ColumnarValue]) -> Result<ColumnarValue> {
    let [left, right] = arguments else {
        return Err(DataFusionError::Internal(String::from("integer arithmetic has two operands")));
    };
    let left = Operand::read(left)?;
    let right = Operand::read(right)?;
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only the four kernel operators reach this function"
    )]
    let values = match op {
        Operator::Plus => arrow::compute::kernels::numeric::add(left.datum(), right.datum()),
        Operator::Minus => arrow::compute::kernels::numeric::sub(left.datum(), right.datum()),
        Operator::Multiply => arrow::compute::kernels::numeric::mul(left.datum(), right.datum()),
        Operator::Divide => arrow::compute::kernels::numeric::div(left.datum(), right.datum()),
        _ => unreachable!("only the four arithmetic operators need these kernels"),
    }?;
    if matches!((&left, &right), (Operand::One(_), Operand::One(_))) {
        return Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&values, 0)?));
    }
    Ok(ColumnarValue::Array(values))
}

fn constant(op: Operator, left: &ScalarValue, right: &ScalarValue) -> Result<ScalarValue> {
    let value = calculate(
        op,
        &[ColumnarValue::Scalar(left.clone()), ColumnarValue::Scalar(right.clone())],
    )?;
    let ColumnarValue::Scalar(value) = value else {
        unreachable!("two scalar operands produce a scalar")
    };
    Ok(value)
}

// Constant simplification leaves failing scalars in place for normal short-circuit evaluation.
pub(crate) fn check_constant(expr: &Expr) -> Result<TreeNodeRecursion> {
    if let Expr::ScalarFunction(ScalarFunction { func, args }) = expr
        && let Some(kernel) = func.inner().downcast_ref::<Kernel>()
        && let [Expr::Literal(left, _), Expr::Literal(right, _)] = args.as_slice()
    {
        let _ = constant(kernel.op, left, right)?;
    }
    Ok(TreeNodeRecursion::Continue)
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct IntegerSum {
    engine: Arc<AggregateUDF>,
    signature: Signature,
}

const SUM_INTEGER_PRECISION: u8 = 28;
const SUM_RESULT_PRECISION: u8 = 38;

impl IntegerSum {
    pub(crate) fn new(engine: Arc<AggregateUDF>) -> Self {
        let mut signature = engine.signature().clone();
        let TypeSignature::OneOf(types) = &mut signature.type_signature else {
            unreachable!("the native sum signature has alternatives for its numeric types");
        };
        types.retain(noninteger_sum);
        let decimal = NativeType::Decimal(SUM_INTEGER_PRECISION, 0);
        types.push(TypeSignature::Coercible(vec![Coercion::new_implicit(
            TypeSignatureClass::Native(Arc::new(decimal.clone())),
            vec![
                TypeSignatureClass::Integer,
                TypeSignatureClass::Native(datafusion::common::types::logical_uint64()),
            ],
            decimal,
        )]));
        Self { engine, signature }
    }
}

fn noninteger_sum(signature: &TypeSignature) -> bool {
    let TypeSignature::Coercible(coercions) = signature else { return true };
    let [coercion] = coercions.as_slice() else { return true };
    let target = coercion.desired_type();
    !target.matches_native_type(&NativeType::Int64)
        && !target.matches_native_type(&NativeType::UInt64)
}

impl AggregateUDFImpl for IntegerSum {
    fn name(&self) -> &str {
        self.engine.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        if let [kind] = arg_types
            && kind.is_integer()
        {
            return Ok(DataType::Decimal128(SUM_RESULT_PRECISION, 0));
        }
        self.engine.return_type(arg_types)
    }

    fn accumulator(&self, acc_args: AccumulatorArgs<'_>) -> Result<Box<dyn Accumulator>> {
        self.engine.accumulator(acc_args)
    }

    fn state_fields(&self, args: StateFieldsArgs<'_>) -> Result<Vec<Arc<Field>>> {
        self.engine.state_fields(args)
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs<'_>) -> bool {
        self.engine.groups_accumulator_supported(args)
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs<'_>,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        self.engine.create_groups_accumulator(args)
    }

    fn create_sliding_accumulator(
        &self,
        args: AccumulatorArgs<'_>,
    ) -> Result<Box<dyn Accumulator>> {
        self.engine.create_sliding_accumulator(args)
    }

    fn reverse_expr(&self) -> ReversedUDAF {
        self.engine.inner().reverse_expr()
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        self.engine.order_sensitivity()
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.engine.documentation()
    }

    fn value_from_stats(&self, args: &StatisticsArgs<'_>) -> Option<ScalarValue> {
        self.engine.value_from_stats(args)
    }
}
