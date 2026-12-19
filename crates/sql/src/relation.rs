use core::cmp;
use core::ops::{Bound, RangeInclusive};
use std::sync::Arc;

use arrow::array::ArrayRef;
use arrow::datatypes::{DataType, Field, Fields, SchemaRef};
use datafusion::common::tree_node::{Transformed, TreeNode as _};
use datafusion::common::{DFSchema, DataFusionError, ParamValues, Result, ScalarValue};
use datafusion::logical_expr::expr::BinaryExpr;
use datafusion::logical_expr::simplify::SimplifyContext;
use datafusion::logical_expr::{Expr, Operator};
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use sp_core::H256;

use crate::{runtime, session};

/// The lower and upper bound of a column span.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Span<T> {
    pub low: Bound<T>,
    pub high: Bound<T>,
}

/// Whether a span matches every value of its filter or only a covering hull.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Exact {
    Yes,
    Hull,
}

impl<T: Ord> Span<T> {
    pub(crate) fn intersect(self, other: Self) -> Self {
        Self {
            low: cmp::max_by(self.low, other.low, |left, right| low_key(left).cmp(&low_key(right))),
            high: cmp::min_by(self.high, other.high, |left, right| {
                high_key(left).cmp(&high_key(right))
            }),
        }
    }

    fn point(value: T) -> Self
    where
        T: Clone,
    {
        Self { low: Bound::Included(value.clone()), high: Bound::Included(value) }
    }

    fn hull(self, other: Self) -> Self {
        Self {
            low: cmp::min_by(self.low, other.low, |left, right| low_key(left).cmp(&low_key(right))),
            high: cmp::max_by(self.high, other.high, |left, right| {
                high_key(left).cmp(&high_key(right))
            }),
        }
    }
}

/// The comparison in column-first order, including the precision rewrite for time.
pub(crate) fn comparison<'filter>(
    expr: &'filter BinaryExpr,
    name: &str,
) -> Option<(Operator, &'filter Expr)> {
    if column(&expr.left, name) {
        Some((expr.op, &expr.right))
    } else if column(&expr.right, name) {
        Some((expr.op.swap()?, &expr.left))
    } else {
        None
    }
}

fn column(expr: &Expr, name: &str) -> bool {
    if name == "timestamp"
        && let Expr::ScalarFunction(function) = expr
        && function.name() == "to_timestamp_nanos"
    {
        return matches!(function.args.as_slice(), [Expr::Column(column)] if column.name == name);
    }
    matches!(expr, Expr::Column(column) if column.name == name)
}

/// The integer type a block/number column expression is compared in: `UInt32` for a bare column,
/// or the widening target of a lossless `CAST(column AS Int64 | UInt64 | UInt32)`.
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "other expressions stay with DataFusion evaluation"
)]
fn integer_column(expr: &Expr, name: &str) -> Option<DataType> {
    match expr {
        Expr::Column(column) if column.name == name => Some(DataType::UInt32),
        Expr::Cast(cast)
            if matches!(
                cast.field.data_type(),
                DataType::UInt32 | DataType::UInt64 | DataType::Int64
            ) && matches!(cast.expr.as_ref(), Expr::Column(column) if column.name == name) =>
        {
            Some(cast.field.data_type().clone())
        }
        _ => None,
    }
}

/// Extracts an exact integer literal as `i128`, with whether its type already matches `target`.
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "other expressions stay with DataFusion evaluation"
)]
fn integer_literal<'expr>(
    mut expr: &'expr Expr,
    mut target: &'expr DataType,
) -> Option<(i128, Exact)> {
    let mut unwrapped = false;
    let mut negate = false;
    // Bound: each step peels one outer `Negative` or integer `Cast` wrapper.
    loop {
        match expr {
            Expr::Negative(inner) => {
                unwrapped = true;
                negate = !negate;
                expr = inner;
            }
            Expr::Cast(cast) if cast.field.data_type().is_integer() => {
                unwrapped = true;
                target = cast.field.data_type();
                expr = &cast.expr;
            }
            Expr::Literal(value, _) => {
                let (number, exact) = match (target, value) {
                    (DataType::UInt32, ScalarValue::UInt32(Some(number))) => {
                        (i128::from(*number), Exact::Yes)
                    }
                    (DataType::UInt64, ScalarValue::UInt64(Some(number))) => {
                        (i128::from(*number), Exact::Yes)
                    }
                    (DataType::Int64, ScalarValue::Int64(Some(number))) => {
                        (i128::from(*number), Exact::Yes)
                    }
                    (_, ScalarValue::Int8(Some(number))) => (i128::from(*number), Exact::Hull),
                    (_, ScalarValue::Int16(Some(number))) => (i128::from(*number), Exact::Hull),
                    (_, ScalarValue::Int32(Some(number))) => (i128::from(*number), Exact::Hull),
                    (_, ScalarValue::Int64(Some(number))) => (i128::from(*number), Exact::Hull),
                    (_, ScalarValue::UInt8(Some(number))) => (i128::from(*number), Exact::Hull),
                    (_, ScalarValue::UInt16(Some(number))) => (i128::from(*number), Exact::Hull),
                    (_, ScalarValue::UInt32(Some(number))) => (i128::from(*number), Exact::Hull),
                    (_, ScalarValue::UInt64(Some(number))) => (i128::from(*number), Exact::Hull),
                    _ => return None,
                };
                let signed = if negate { number.checked_neg()? } else { number };
                let precision = if unwrapped { Exact::Hull } else { exact };
                return Some((signed, precision));
            }
            _ => return None,
        }
    }
}

enum SpanStep<'expr> {
    Visit(&'expr Expr),
    And,
    Or,
}

fn combine_span_and<T: Ord + Clone>(values: &mut Vec<Option<(Span<T>, Exact)>>) {
    let right = values.pop().expect("right operand pushed before And");
    let left = values.pop().expect("left operand pushed before And");
    let combined = match (left, right) {
        (Some((left, left_exact)), Some((right, right_exact))) => {
            Some((left.intersect(right), left_exact.max(right_exact)))
        }
        (Some((side, _)), None) | (None, Some((side, _))) => Some((side, Exact::Hull)),
        (None, None) => None,
    };
    values.push(combined);
}

fn combine_span_or<T: Ord + Clone>(values: &mut Vec<Option<(Span<T>, Exact)>>) {
    let right = values.pop().expect("right operand pushed before Or");
    let left = values.pop().expect("left operand pushed before Or");
    let combined = match (left, right) {
        (Some((left, _)), Some((right, _))) => Some((left.hull(right), Exact::Hull)),
        _ => None,
    };
    values.push(combined);
}

fn block_between(
    expr: &datafusion::logical_expr::Between,
    name: &str,
) -> Option<(Span<i128>, Exact)> {
    let target = integer_column(&expr.expr, name)?;
    let (low, low_exact) = integer_literal(&expr.low, &target)?;
    let (high, high_exact) = integer_literal(&expr.high, &target)?;
    Some((
        Span { low: Bound::Included(low), high: Bound::Included(high) },
        low_exact.max(high_exact),
    ))
}

fn block_in_list(
    expr: &datafusion::logical_expr::expr::InList,
    name: &str,
) -> Option<(Span<i128>, Exact)> {
    let target = integer_column(&expr.expr, name)?;
    let (first, rest) = expr.list.split_first()?;
    let mut covered = Span::point(integer_literal(first, &target)?.0);
    for item in rest {
        covered = covered.hull(Span::point(integer_literal(item, &target)?.0));
    }
    Some((covered, Exact::Hull))
}

/// The span of an integer block column `name` admitted by `filter`, handling bare `UInt32` and
/// lossless widening casts (`Int64`, `UInt64`, `UInt32`).
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "other expressions stay with DataFusion evaluation"
)]
pub(crate) fn block_span(filter: &Expr, name: &str) -> Option<(Span<i128>, Exact)> {
    let mut stack = vec![SpanStep::Visit(filter)];
    let mut values: Vec<Option<(Span<i128>, Exact)>> = Vec::new();
    // Bound: each pop evaluates one expression node or combines two child spans.
    while let Some(step) = stack.pop() {
        match step {
            SpanStep::Visit(current) => match current {
                Expr::BinaryExpr(expr) if expr.op == Operator::And => {
                    stack.push(SpanStep::And);
                    stack.push(SpanStep::Visit(&expr.right));
                    stack.push(SpanStep::Visit(&expr.left));
                }
                Expr::BinaryExpr(expr) if expr.op == Operator::Or => {
                    stack.push(SpanStep::Or);
                    stack.push(SpanStep::Visit(&expr.right));
                    stack.push(SpanStep::Visit(&expr.left));
                }
                Expr::BinaryExpr(expr) => values.push(block_comparison(expr, name)),
                Expr::Between(expr) if !expr.negated => values.push(block_between(expr, name)),
                Expr::InList(expr) if !expr.negated => values.push(block_in_list(expr, name)),
                _ => values.push(None),
            },
            SpanStep::And => combine_span_and(&mut values),
            SpanStep::Or => combine_span_or(&mut values),
        }
    }
    values.pop().expect("root filter produces one span result")
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "other comparison operators stay with DataFusion evaluation"
)]
fn block_comparison(expr: &BinaryExpr, name: &str) -> Option<(Span<i128>, Exact)> {
    let (op, target, other) = if let Some(target) = integer_column(&expr.left, name) {
        (expr.op, target, &expr.right)
    } else {
        let target = integer_column(&expr.right, name)?;
        (expr.op.swap()?, target, &expr.left)
    };
    let (value, exact) = integer_literal(other, &target)?;
    let (low, high) = match op {
        Operator::Eq => (Bound::Included(value), Bound::Included(value)),
        Operator::Lt => (Bound::Unbounded, Bound::Excluded(value)),
        Operator::LtEq => (Bound::Unbounded, Bound::Included(value)),
        Operator::Gt => (Bound::Excluded(value), Bound::Unbounded),
        Operator::GtEq => (Bound::Included(value), Bound::Unbounded),
        _ => return None,
    };
    Some((Span { low, high }, exact))
}

/// Clamps an `i128` block span into `blocks`, returning an empty range when disjoint.
pub(crate) fn clamp_blocks(span: &Span<i128>, blocks: RangeInclusive<u32>) -> RangeInclusive<u32> {
    let first = match span.low {
        Bound::Unbounded => 0_i128,
        Bound::Included(value) => value,
        Bound::Excluded(value) => value.saturating_add(1),
    };
    let last = match span.high {
        Bound::Unbounded => i128::from(u32::MAX),
        Bound::Included(value) => value,
        Bound::Excluded(value) => value.saturating_sub(1),
    };
    let first = first.max(i128::from(*blocks.start()));
    let last = last.min(i128::from(*blocks.end()));
    if first > last {
        return RangeInclusive::new(1, 0);
    }
    let first = u32::try_from(first).expect("the first bound is clamped to the block range");
    let last = u32::try_from(last).expect("the last bound is clamped to the block range");
    first..=last
}

/// Whether explicit upper block bounds above `base.end()` are clamped or preserved for coverage
/// refusals.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum UpperBound {
    Clamp,
    Preserve,
}

/// Computes the requested block range from pushed-down `filters` over `column`.
pub(crate) fn block_bounds(
    filters: &[Expr],
    column: &str,
    base: RangeInclusive<u32>,
    upper: UpperBound,
) -> RangeInclusive<u32> {
    let mut combined: Option<Span<i128>> = None;
    for filter in filters {
        if matches!(filter, Expr::Literal(ScalarValue::Boolean(Some(false)), _)) {
            return RangeInclusive::new(1, 0);
        }
        if let Some((span, _)) = block_span(filter, column) {
            combined = Some(match combined {
                Some(current) => current.intersect(span),
                None => span,
            });
        }
    }
    let Some(span) = combined else { return base };
    if upper == UpperBound::Clamp {
        return clamp_blocks(&span, base);
    }
    let first = match span.low {
        Bound::Unbounded => i128::from(*base.start()),
        Bound::Included(value) => value.max(i128::from(*base.start())),
        Bound::Excluded(value) => value.saturating_add(1).max(i128::from(*base.start())),
    };
    let last = match span.high {
        Bound::Unbounded => i128::from(*base.end()).max(first),
        Bound::Included(value) => value,
        Bound::Excluded(value) => value.saturating_sub(1),
    };
    if first > last || first > i128::from(u32::MAX) {
        return RangeInclusive::new(1, 0);
    }
    let first = u32::try_from(first).expect("first bound fits in u32");
    let last = u32::try_from(last.min(i128::from(u32::MAX))).expect("last bound fits in u32");
    first..=last
}

/// The width of a block hash in bytes.
const HASH_BYTES: usize = 32;

/// Extracts a 32-byte block hash equality `name = <literal>` from `filter`, with exactness.
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "other scalar variants stay with DataFusion evaluation"
)]
pub(crate) fn hash_equality(filter: &Expr, name: &str) -> Option<(H256, Exact)> {
    let mut stack = vec![(filter, Exact::Yes)];
    // Bound: each pop inspects one conjunct node in the finite expression tree.
    while let Some((current, exact)) = stack.pop() {
        let Expr::BinaryExpr(expr) = current else { continue };
        if expr.op == Operator::And {
            stack.push((&expr.right, Exact::Hull));
            stack.push((&expr.left, Exact::Hull));
            continue;
        }
        if expr.op != Operator::Eq {
            continue;
        }
        let other = if column(&expr.left, name) {
            &expr.right
        } else if column(&expr.right, name) {
            &expr.left
        } else {
            continue;
        };
        let Expr::Literal(value, _) = other.as_ref() else { continue };
        let bytes: &[u8] = match value {
            ScalarValue::FixedSizeBinary(_, Some(bytes))
            | ScalarValue::Binary(Some(bytes))
            | ScalarValue::BinaryView(Some(bytes))
            | ScalarValue::LargeBinary(Some(bytes)) => bytes.as_slice(),
            _ => continue,
        };
        if let Ok(fixed) = <[u8; HASH_BYTES]>::try_from(bytes) {
            return Some((H256(fixed), exact));
        }
    }
    None
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "other comparison operators stay with DataFusion evaluation"
)]
fn span_comparison<'filter, T: Ord + Clone, F: Fn(&'filter Expr) -> Option<T> + Copy>(
    expr: &'filter BinaryExpr,
    name: &str,
    literal: F,
) -> Option<(Span<T>, Exact)> {
    let (op, value) = comparison(expr, name)?;
    let value = literal(value)?;
    let (low, high) = match op {
        Operator::Eq => (Bound::Included(value.clone()), Bound::Included(value)),
        Operator::Lt => (Bound::Unbounded, Bound::Excluded(value)),
        Operator::LtEq => (Bound::Unbounded, Bound::Included(value)),
        Operator::Gt => (Bound::Excluded(value), Bound::Unbounded),
        Operator::GtEq => (Bound::Included(value), Bound::Unbounded),
        _ => return None,
    };
    Some((Span { low, high }, Exact::Yes))
}

fn span_in_list<'filter, T: Ord + Clone, F: Fn(&'filter Expr) -> Option<T> + Copy>(
    expr: &'filter datafusion::logical_expr::expr::InList,
    literal: F,
) -> Option<(Span<T>, Exact)> {
    let (first, rest) = expr.list.split_first()?;
    let mut covered = Span::point(literal(first)?);
    for item in rest {
        covered = covered.hull(Span::point(literal(item)?));
    }
    Some((covered, Exact::Hull))
}

/// The span of `name` admitted by `filter`, with whether it is exact or a covering hull.
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "other expressions stay with DataFusion evaluation"
)]
pub(crate) fn span<'filter, T: Ord + Clone, F: Fn(&'filter Expr) -> Option<T> + Copy>(
    filter: &'filter Expr,
    name: &str,
    literal: F,
) -> Option<(Span<T>, Exact)> {
    let mut stack = vec![SpanStep::Visit(filter)];
    let mut values: Vec<Option<(Span<T>, Exact)>> = Vec::new();
    // Bound: each pop evaluates one expression node or combines two child spans.
    while let Some(step) = stack.pop() {
        match step {
            SpanStep::Visit(current) => match current {
                Expr::BinaryExpr(expr) if expr.op == Operator::And => {
                    stack.push(SpanStep::And);
                    stack.push(SpanStep::Visit(&expr.right));
                    stack.push(SpanStep::Visit(&expr.left));
                }
                Expr::BinaryExpr(expr) if expr.op == Operator::Or => {
                    stack.push(SpanStep::Or);
                    stack.push(SpanStep::Visit(&expr.right));
                    stack.push(SpanStep::Visit(&expr.left));
                }
                Expr::BinaryExpr(expr) => values.push(span_comparison(expr, name, literal)),
                Expr::Between(expr) if !expr.negated && column(&expr.expr, name) => {
                    let bounds = match (literal(&expr.low), literal(&expr.high)) {
                        (Some(low), Some(high)) => Some((
                            Span { low: Bound::Included(low), high: Bound::Included(high) },
                            Exact::Yes,
                        )),
                        _ => None,
                    };
                    values.push(bounds);
                }
                Expr::InList(expr) if !expr.negated && column(&expr.expr, name) => {
                    values.push(span_in_list(expr, literal));
                }
                _ => values.push(None),
            },
            SpanStep::And => combine_span_and(&mut values),
            SpanStep::Or => combine_span_or(&mut values),
        }
    }
    values.pop().expect("root filter produces one span result")
}

fn low_key<T>(bound: &Bound<T>) -> Option<(&T, bool)> {
    match bound {
        Bound::Unbounded => None,
        Bound::Included(value) => Some((value, false)),
        Bound::Excluded(value) => Some((value, true)),
    }
}

fn high_key<T>(bound: &Bound<T>) -> (bool, Option<(&T, bool)>) {
    match bound {
        Bound::Excluded(value) => (false, Some((value, false))),
        Bound::Included(value) => (false, Some((value, true))),
        Bound::Unbounded => (true, None),
    }
}

/// The fixed relations of the default schema whose fields no metadata types, each read whole
/// per statement; `blocks`, `events`, `chains` and `extrinsics` are declared beside them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Fixed {
    Runtimes,
    Metadata,
}

impl Fixed {
    pub(crate) const ALL: [Self; 2] = [Self::Runtimes, Self::Metadata];

    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Runtimes => "runtimes",
            Self::Metadata => "metadata",
        }
    }

    pub(crate) fn fields(self) -> SchemaRef {
        match self {
            Self::Runtimes => runtime::fields(),
            Self::Metadata => crate::metadata::fields(),
        }
    }
}

/// Replaces `$1` placeholders inside `expression` from `parameters`.
pub(crate) fn resolve_placeholders(expression: Expr, parameters: &ParamValues) -> Result<Expr> {
    Ok(expression
        .transform_up(|expr| {
            if let Expr::Placeholder(placeholder) = expr {
                let value = parameters.get_placeholders_with_values(&placeholder.id)?;
                let (scalar, metadata) = value.into_inner();
                Ok(Transformed::yes(Expr::Literal(scalar, metadata)))
            } else {
                Ok(Transformed::no(expr))
            }
        })?
        .data)
}

/// Evaluates constant expressions under checked arithmetic into scalar values.
pub(crate) fn simplified(
    options: &Arc<datafusion::common::config::ConfigOptions>,
    expressions: Vec<Expr>,
) -> Result<Vec<ScalarValue>> {
    let mut simplify = None;
    let mut values = Vec::with_capacity(expressions.len());
    for expression in expressions {
        values.push(constant(fold_constant(options, expression, &mut simplify)?)?);
    }
    Ok(values)
}

fn fold_constant(
    options: &Arc<datafusion::common::config::ConfigOptions>,
    expression: Expr,
    simplify: &mut Option<ExprSimplifier>,
) -> Result<Expr> {
    if matches!(expression, Expr::Literal(_, _)) {
        return Ok(expression);
    }
    let schema = DFSchema::empty();
    let expression =
        expression.transform_up(|expr| session::arithmetic::checked(expr, &schema))?.data;
    let simplify = simplify.get_or_insert_with(|| {
        ExprSimplifier::new(
            SimplifyContext::builder().with_config_options(Arc::clone(options)).build(),
        )
    });
    let expression = simplify.simplify(simplify.coerce(expression, &schema)?)?;
    let _ = expression.apply(session::arithmetic::check_constant)?;
    Ok(expression)
}

fn constant(expression: Expr) -> Result<ScalarValue> {
    if let Expr::Literal(value, _) = expression {
        Ok(value)
    } else {
        Err(DataFusionError::Plan(String::from("table-function arguments must be bound constants")))
    }
}

pub(crate) fn number(value: &ScalarValue) -> Result<u64> {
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
        _ => Err(DataFusionError::Plan(String::from("expected a nonnegative integer constant"))),
    }
}

pub(crate) fn block_number(value: &ScalarValue) -> Result<u32> {
    let Ok(block) = u32::try_from(number(value)?) else {
        return Err(DataFusionError::Plan(String::from("block number exceeds u32")));
    };
    Ok(block)
}

pub(crate) fn array(value: &ScalarValue, field: &Field) -> Result<ArrayRef> {
    cast(value, field, &arrow::compute::CastOptions { safe: false, ..Default::default() })
}

/// Exact Arrow layouts take the ordinary argument casts. Named layouts retain the supplied
/// fields for the local SCALE declaration to match, including string-valued enum names, and so
/// does a text given for an enum, which names its variant.
pub(crate) fn call_array(value: &ScalarValue, field: &Field) -> Result<ArrayRef> {
    let source = value.data_type();
    let named = source.is_nested()
        || (source.is_string() && matches!(field.data_type(), DataType::Struct(_)));
    if named && coercion(&source, field.data_type()).is_err() {
        return value.to_array();
    }
    array(value, field)
}

fn cast(
    value: &ScalarValue,
    field: &Field,
    options: &arrow::compute::CastOptions<'_>,
) -> Result<ArrayRef> {
    coercion(&value.data_type(), field.data_type())?;
    if let ScalarValue::FixedSizeBinary(length, Some(bytes)) = value
        && usize::try_from(*length) != Ok(bytes.len())
    {
        return Err(DataFusionError::Plan(String::from(
            "argument has an invalid fixed binary length",
        )));
    }
    Ok(arrow::compute::cast_with_options(value.to_array()?.as_ref(), field.data_type(), options)?)
}

fn coercion(source: &DataType, target: &DataType) -> Result<()> {
    let mut stack = vec![(source, target)];
    // Bound: each pop compares one pair of Arrow types from the finite type trees.
    while let Some((from_type, to_type)) = stack.pop() {
        match (from_type, to_type) {
            (DataType::Null, _) | (DataType::Boolean, DataType::Boolean) => {}
            (from_type, to_type) if is_integer(from_type) && is_integer(to_type) => {}
            (from_type, to_type) if is_binary(from_type) && is_binary(to_type) => {}
            (from_type, to_type) if from_type.is_string() && to_type.is_string() => {}
            (DataType::Struct(sources), DataType::Struct(targets))
                if same_names(sources, targets) =>
            {
                // reason: the arm's guard requires both structs to have one length.
                for (from, to) in sources.iter().zip(targets).rev() {
                    stack.push((from.data_type(), to.data_type()));
                }
            }
            (
                DataType::List(from_item)
                | DataType::LargeList(from_item)
                | DataType::FixedSizeList(from_item, _),
                DataType::List(to_item)
                | DataType::LargeList(to_item)
                | DataType::FixedSizeList(to_item, _),
            ) => stack.push((from_item.data_type(), to_item.data_type())),
            _ => {
                return Err(DataFusionError::Plan(format!(
                    "argument cannot convert {from_type} to {to_type}"
                )));
            }
        }
    }
    Ok(())
}

pub(crate) fn is_integer(ty: &DataType) -> bool {
    ty.is_integer()
        || matches!(
            ty,
            DataType::Decimal32(_, 0)
                | DataType::Decimal64(_, 0)
                | DataType::Decimal128(_, 0)
                | DataType::Decimal256(_, 0)
        )
}

pub(crate) fn is_binary(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::Binary
            | DataType::BinaryView
            | DataType::LargeBinary
            | DataType::FixedSizeBinary(_)
    )
}

fn same_names(sources: &Fields, targets: &Fields) -> bool {
    // reason: the lengths are compared first, so `zip` visits every field.
    sources.len() == targets.len()
        && sources.iter().zip(targets).all(|(source, target)| source.name() == target.name())
}

/// Extracts `key_<n> = <constant>` equalities from pushed-down `filters`.
pub(crate) fn key_equalities(filters: &[Expr]) -> Vec<(usize, ScalarValue)> {
    let mut keys = Vec::new();
    for filter in filters {
        collect_key_equalities(filter, &mut keys);
    }
    keys
}

fn collect_key_equalities(filter: &Expr, output: &mut Vec<(usize, ScalarValue)>) {
    let mut stack = vec![filter];
    // Bound: each pop inspects one conjunct node in the finite expression tree.
    while let Some(current) = stack.pop() {
        let Expr::BinaryExpr(expr) = current else { continue };
        if expr.op == Operator::And {
            stack.push(&expr.right);
            stack.push(&expr.left);
            continue;
        }
        if expr.op != Operator::Eq {
            continue;
        }
        let found = match key_column_literal(&expr.left, &expr.right) {
            Some(pair) => Some(pair),
            None => key_column_literal(&expr.right, &expr.left),
        };
        let Some((index, value)) = found else { continue };
        if !output.iter().any(|(existing, _)| *existing == index) {
            output.push((index, value));
        }
    }
}

fn key_column_literal(column: &Expr, other: &Expr) -> Option<(usize, ScalarValue)> {
    let Expr::Column(column) = unwrap_cast(column) else { return None };
    let index = column.name.strip_prefix("key_")?.parse::<usize>().ok()?;
    let value = literal_constant(other)?;
    Some((index, value))
}

fn literal_constant(expr: &Expr) -> Option<ScalarValue> {
    if let Expr::Literal(value, _) = unwrap_cast(expr) { Some(value.clone()) } else { None }
}

fn unwrap_cast(mut expr: &Expr) -> &Expr {
    // Bound: unwraps one cast or fixed-binary operand wrapper per pass until reaching an inner expression.
    loop {
        #[expect(
            clippy::wildcard_enum_match_arm,
            reason = "only cast and fixed-binary operand wrappers unwrap to their inner expression"
        )]
        match expr {
            Expr::Cast(cast) => expr = &cast.expr,
            Expr::ScalarFunction(function) if function.name() == "fixed_binary_hex_operand" => {
                if let [inner] = function.args.as_slice() {
                    expr = inner;
                } else {
                    return expr;
                }
            }
            _ => return expr,
        }
    }
}

/// Extracts an `address = <text>` or `address.<member> = <text>` equality from pushed-down
/// `filters` for indexed signer lookup.
pub(crate) fn address_equality(filters: &[Expr]) -> Option<(String, ScalarValue)> {
    for filter in filters {
        if let Some(found) = find_address_equality(filter) {
            return Some(found);
        }
    }
    None
}

fn find_address_equality(filter: &Expr) -> Option<(String, ScalarValue)> {
    let mut stack = vec![filter];
    // Bound: each pop inspects one conjunct node in the finite expression tree.
    while let Some(current) = stack.pop() {
        let Expr::BinaryExpr(expr) = current else { continue };
        if expr.op == Operator::And {
            stack.push(&expr.right);
            stack.push(&expr.left);
            continue;
        }
        if expr.op != Operator::Eq {
            continue;
        }
        if let Some(found) = address_side(&expr.left, &expr.right) {
            return Some(found);
        }
        if let Some(found) = address_side(&expr.right, &expr.left) {
            return Some(found);
        }
    }
    None
}

fn address_side(target: &Expr, other: &Expr) -> Option<(String, ScalarValue)> {
    let path = field_path(target)?;
    if path.first().map(String::as_str) != Some("address") {
        return None;
    }
    let value = literal_constant(other)?;
    Some((path.join("."), value))
}

fn field_path(mut expr: &Expr) -> Option<Vec<String>> {
    let mut segments = Vec::new();
    // Bound: each iteration peels one outer `Cast` or `get_field` call toward the root column.
    loop {
        #[expect(
            clippy::wildcard_enum_match_arm,
            reason = "only column, get_field and cast expressions name a field path"
        )]
        match expr {
            Expr::Column(column) => {
                segments.push(column.name.clone());
                segments.reverse();
                return Some(segments);
            }
            Expr::ScalarFunction(function) if function.name() == "get_field" => {
                let [base, Expr::Literal(name, _)] = function.args.as_slice() else { return None };
                let name = name.try_as_str()??;
                segments.push(String::from(name));
                expr = base;
            }
            Expr::Cast(cast) => expr = &cast.expr,
            _ => return None,
        }
    }
}
