use arrow::array::{ArrayRef, Datum, Scalar};
use arrow::compute::kernels::numeric::{add, mul, sub};
use arrow::datatypes::{DataType, Field};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNodeRecursion};
use datafusion::common::types::{NativeType, logical_uint64};
use datafusion::common::{DFSchema, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::binary::BinaryTypeCoercer;
use datafusion::logical_expr::expr::{BinaryExpr, ScalarFunction};
use datafusion::logical_expr::expr_fn::cast;
use datafusion::logical_expr::expr_rewriter::FunctionRewrite;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::AggregateOrderSensitivity;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, Coercion, ColumnarValue, Documentation, Expr,
    ExprSchemable as _, GroupsAccumulator, Operator, ReversedUDAF, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, StatisticsArgs, TypeSignature, TypeSignatureClass, Volatility,
};
use std::collections::BTreeSet;
use std::sync::Arc;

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
    let function = Arc::new(ScalarUDF::new_from_impl(Kernel {
        op: *op,
        result,
        signature: Signature::exact(
            vec![left_input.clone(), right_input.clone()],
            Volatility::Immutable,
        ),
    }));
    let Expr::BinaryExpr(BinaryExpr { left, op: _, right }) = expr else {
        unreachable!("a checked operator has two operands");
    };
    let left = if left_type == left_input { *left } else { cast(*left, left_input) };
    let right = if right_type == right_input { *right } else { cast(*right, right_input) };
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

#[derive(Debug, PartialEq, Eq, Hash)]
struct Kernel {
    op: Operator,
    result: DataType,
    signature: Signature,
}

impl ScalarUDFImpl for Kernel {
    fn name(&self) -> &str {
        #[expect(
            clippy::wildcard_enum_match_arm,
            reason = "only the three checked operators are constructed"
        )]
        match self.op {
            Operator::Plus => "checked_add",
            Operator::Minus => "checked_sub",
            Operator::Multiply => "checked_mul",
            _ => unreachable!("only addition, subtraction and multiplication need these kernels"),
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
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
        reason = "only the three checked operators reach this function"
    )]
    let values = match op {
        Operator::Plus => add(left.datum(), right.datum()),
        Operator::Minus => sub(left.datum(), right.datum()),
        Operator::Multiply => mul(left.datum(), right.datum()),
        _ => unreachable!("only addition, subtraction and multiplication need these kernels"),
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
            vec![TypeSignatureClass::Integer, TypeSignatureClass::Native(logical_uint64())],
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
