use core::cmp;
use core::ops::{Bound, RangeInclusive};
use std::sync::Arc;

use arrow::array::ArrayRef;
use arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef};
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::{Transformed, TreeNode as _};
use datafusion::common::{Column, DFSchema, DataFusionError, ParamValues, Result, ScalarValue};
use datafusion::logical_expr::expr::BinaryExpr;
use datafusion::logical_expr::simplify::SimplifyContext;
use datafusion::logical_expr::{Expr, Operator, utils};
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use sp_core::H256;

use crate::block::set::BlockSet;
use crate::{history, runtime, session};

/// The lower and upper bound of a column span.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Span<T> {
    pub low: Bound<T>,
    pub high: Bound<T>,
}

/// Whether the values read from a filter are those it admits or only cover them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Exact {
    Yes,
    Hull,
}

impl<T: Ord> Span<T> {
    /// The values that compare with `value` as `op` says.
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "other comparison operators stay with DataFusion evaluation"
    )]
    pub(crate) fn compared(op: Operator, value: T) -> Option<Self>
    where
        T: Clone,
    {
        let (low, high) = match op {
            Operator::Eq => return Some(Self::point(value)),
            Operator::Lt => (Bound::Unbounded, Bound::Excluded(value)),
            Operator::LtEq => (Bound::Unbounded, Bound::Included(value)),
            Operator::Gt => (Bound::Excluded(value), Bound::Unbounded),
            Operator::GtEq => (Bound::Included(value), Bound::Unbounded),
            _ => return None,
        };
        Some(Self { low, high })
    }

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
pub(crate) fn comparison<Column: Fn(&Expr) -> bool>(
    expr: &BinaryExpr,
    column: Column,
) -> Option<(Operator, &Expr)> {
    if column(&expr.left) {
        Some((expr.op, &expr.right))
    } else if column(&expr.right) {
        Some((expr.op.swap()?, &expr.left))
    } else {
        None
    }
}

pub(crate) fn column(expr: &Expr, name: &str) -> bool {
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

/// The number an integer literal states.
#[expect(clippy::wildcard_enum_match_arm, reason = "only integers state a number")]
pub(crate) fn integer(value: &ScalarValue) -> Option<i128> {
    match *value {
        ScalarValue::Int8(number) => number.map(i128::from),
        ScalarValue::Int16(number) => number.map(i128::from),
        ScalarValue::Int32(number) => number.map(i128::from),
        ScalarValue::Int64(number) => number.map(i128::from),
        ScalarValue::UInt8(number) => number.map(i128::from),
        ScalarValue::UInt16(number) => number.map(i128::from),
        ScalarValue::UInt32(number) => number.map(i128::from),
        ScalarValue::UInt64(number) => number.map(i128::from),
        _ => None,
    }
}

/// Extracts an exact integer literal as `i128`, with whether its type already matches `target`.
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "other expressions stay with DataFusion evaluation"
)]
fn integer_literal(expr: &Expr, target: &DataType) -> Option<(i128, Exact)> {
    let (mut expr, mut target) = (expr, target);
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
                let number = integer(value)?;
                let exact = if value.data_type() == *target { Exact::Yes } else { Exact::Hull };
                let signed = if negate { number.checked_neg()? } else { number };
                let precision = if unwrapped { Exact::Hull } else { exact };
                return Some((signed, precision));
            }
            _ => return None,
        }
    }
}

enum Step<'expr> {
    Visit(&'expr Expr),
    And,
    Or,
}

/// The values of a column that a filter admits: what both or either of two filters admit.
pub(crate) trait Admitted: Sized {
    fn both(self, other: Self) -> Self;
    fn either(self, other: Self) -> (Self, Exact);
}

impl<T: Ord> Admitted for Span<T> {
    fn both(self, other: Self) -> Self {
        self.intersect(other)
    }

    fn either(self, other: Self) -> (Self, Exact) {
        (self.hull(other), Exact::Hull)
    }
}

impl Admitted for BlockSet {
    fn both(self, other: Self) -> Self {
        self.intersect(&other)
    }

    fn either(self, other: Self) -> (Self, Exact) {
        (self.union(&other), Exact::Yes)
    }
}

fn combine_and<V: Admitted>(values: &mut Vec<Option<(V, Exact)>>) {
    let right = values.pop().expect("right operand pushed before And");
    let left = values.pop().expect("left operand pushed before And");
    let combined = match (left, right) {
        (Some((left, left_exact)), Some((right, right_exact))) => {
            Some((left.both(right), left_exact.max(right_exact)))
        }
        (Some((side, _)), None) | (None, Some((side, _))) => Some((side, Exact::Hull)),
        (None, None) => None,
    };
    values.push(combined);
}

fn combine_or<V: Admitted>(values: &mut Vec<Option<(V, Exact)>>) {
    let right = values.pop().expect("right operand pushed before Or");
    let left = values.pop().expect("left operand pushed before Or");
    let combined = match (left, right) {
        (Some((left, left_exact)), Some((right, right_exact))) => {
            let (admitted, exact) = left.either(right);
            Some((admitted, exact.max(left_exact).max(right_exact)))
        }
        _ => None,
    };
    values.push(combined);
}

/// The span of what `column` recognises that one comparison with a `literal` admits.
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "other expressions and comparison operators stay with DataFusion evaluation"
)]
pub(crate) fn compared<
    'filter,
    T: Ord + Clone,
    Column: Fn(&Expr) -> bool,
    Literal: Fn(&'filter Expr) -> Option<T>,
>(
    filter: &'filter Expr,
    column: Column,
    literal: Literal,
) -> Option<(Span<T>, Exact)> {
    match filter {
        Expr::BinaryExpr(expr) => {
            let (op, other) = comparison(expr, column)?;
            Some((Span::compared(op, literal(other)?)?, Exact::Yes))
        }
        Expr::Between(expr) if !expr.negated && column(&expr.expr) => {
            let (low, high) = (literal(&expr.low)?, literal(&expr.high)?);
            Some((Span { low: Bound::Included(low), high: Bound::Included(high) }, Exact::Yes))
        }
        Expr::InList(expr) if !expr.negated && column(&expr.expr) => {
            let (first, rest) = expr.list.split_first()?;
            let mut covered = Span::point(literal(first)?);
            for item in rest {
                covered = covered.hull(Span::point(literal(item)?));
            }
            Some((covered, Exact::Hull))
        }
        _ => None,
    }
}

/// What `filter` admits of a column, each of its comparisons read by `compared`.
pub(crate) fn admitted<'filter, V: Admitted, F: Fn(&'filter Expr) -> Option<(V, Exact)>>(
    filter: &'filter Expr,
    compared: F,
) -> Option<(V, Exact)> {
    let mut stack = vec![Step::Visit(filter)];
    let mut values = Vec::new();
    // Bound: each pop evaluates one expression node or combines what two children admit.
    while let Some(step) = stack.pop() {
        match step {
            Step::Visit(Expr::BinaryExpr(expr)) if expr.op == Operator::And => {
                stack.push(Step::And);
                stack.push(Step::Visit(&expr.right));
                stack.push(Step::Visit(&expr.left));
            }
            Step::Visit(Expr::BinaryExpr(expr)) if expr.op == Operator::Or => {
                stack.push(Step::Or);
                stack.push(Step::Visit(&expr.right));
                stack.push(Step::Visit(&expr.left));
            }
            Step::Visit(current) => values.push(compared(current)),
            Step::And => combine_and(&mut values),
            Step::Or => combine_or(&mut values),
        }
    }
    values.pop().expect("root filter produces one result")
}

/// The blocks whose number compares with `value` as `op` says.
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "other comparison operators stay with DataFusion evaluation"
)]
pub(crate) fn compared_blocks(op: Operator, value: i128) -> Option<BlockSet> {
    let last = i128::from(u32::MAX);
    let (low, high) = match op {
        Operator::Eq | Operator::NotEq => (value, value),
        Operator::Lt => (0, value.saturating_sub(1)),
        Operator::LtEq => (0, value),
        Operator::Gt => (value.saturating_add(1), last),
        Operator::GtEq => (value, last),
        _ => return None,
    };
    // reason: a bound that fits no block number after the clamp lies beyond every block.
    let blocks = match (u32::try_from(low.max(0)), u32::try_from(high.min(last))) {
        (Ok(low), Ok(high)) => BlockSet::from(low..=high),
        _ => BlockSet::default(),
    };
    Some(if op == Operator::NotEq { blocks.complement() } else { blocks })
}

/// The blocks that one filter over the integer block column `name` admits, for the bare `UInt32`
/// column and its lossless widening casts. Only what exact literals name is complemented.
#[expect(clippy::wildcard_enum_match_arm, reason = "other expressions stay with DataFusion")]
fn block_filter(filter: &Expr, name: &str) -> Option<(BlockSet, Exact)> {
    let (blocks, exact, negated) = match filter {
        Expr::Literal(ScalarValue::Boolean(Some(false) | None), _) => {
            (BlockSet::default(), Exact::Yes, false)
        }
        Expr::BinaryExpr(expr) => {
            let (op, key, other) = match integer_column(&expr.left, name) {
                Some(key) => (expr.op, key, &expr.right),
                None => (expr.op.swap()?, integer_column(&expr.right, name)?, &expr.left),
            };
            let (value, exact) = integer_literal(other, &key)?;
            let negated = op == Operator::NotEq;
            let blocks = compared_blocks(if negated { Operator::Eq } else { op }, value)?;
            (blocks, exact, negated)
        }
        Expr::Between(expr) => {
            let key = integer_column(&expr.expr, name)?;
            let (low, low_exact) = integer_literal(&expr.low, &key)?;
            let (high, high_exact) = integer_literal(&expr.high, &key)?;
            let blocks = compared_blocks(Operator::GtEq, low)?
                .intersect(&compared_blocks(Operator::LtEq, high)?);
            (blocks, low_exact.max(high_exact), expr.negated)
        }
        Expr::InList(expr) => {
            let key = integer_column(&expr.expr, name)?;
            let mut blocks = Vec::with_capacity(expr.list.len());
            let mut exact = Exact::Yes;
            for item in &expr.list {
                let (value, item_exact) = integer_literal(item, &key)?;
                exact = exact.max(item_exact);
                if let Ok(block) = u32::try_from(value) {
                    blocks.push(block..=block);
                }
            }
            (blocks.into_iter().collect(), exact, expr.negated)
        }
        _ => return None,
    };
    match (negated, exact) {
        (false, _) => Some((blocks, exact)),
        (true, Exact::Yes) => Some((blocks.complement(), exact)),
        (true, Exact::Hull) => None,
    }
}

/// The blocks that `filter` admits by the integer block column `name`.
pub(crate) fn blocks(filter: &Expr, name: &str) -> Option<(BlockSet, Exact)> {
    admitted(filter, |filter| block_filter(filter, name))
}

/// The blocks of `wanted` that all `filters` admit by the integer block column `name`.
pub(crate) fn narrowed(wanted: BlockSet, filters: &[Expr], name: &str) -> BlockSet {
    filters
        .iter()
        .filter_map(|filter| blocks(filter, name))
        .fold(wanted, |wanted, (admitted, _)| wanted.intersect(&admitted))
}

/// The rows of a scan of `blocks` as a join compares them to choose the side it holds: some in each
/// block, and more of them in the `whole` ones, where no filter leaves any out.
pub(crate) fn expected(
    blocks: &BlockSet,
    whole: Option<&BlockSet>,
    fetch: Option<usize>,
) -> Precision<usize> {
    let rows = blocks.count() + whole.map(BlockSet::count).unwrap_or(0);
    Precision::Inexact(rows.min(fetch.unwrap_or(usize::MAX)))
}

/// Whether explicit upper block bounds above `base.end()` are clamped or preserved for coverage
/// refusals.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum UpperBound {
    Clamp,
    Preserve,
}

/// The range that holds every block of `base` that `filters` admit by `column`.
pub(crate) fn block_bounds(
    filters: &[Expr],
    column: &str,
    base: RangeInclusive<u32>,
    upper: UpperBound,
) -> RangeInclusive<u32> {
    if upper == UpperBound::Clamp {
        return narrowed(BlockSet::from(base), filters, column).hull();
    }
    let hull = narrowed(BlockSet::from(*base.start()..=u32::MAX), filters, column).hull();
    if *hull.end() < u32::MAX {
        return hull;
    }
    // reason: no filter bounds what reaches the last block number, so the base does, and only a
    // lower bound above it asks for a block past it.
    if hull.start() == base.start() { base } else { *hull.start()..=*base.end().max(hull.start()) }
}

fn equalities(filter: &Expr) -> impl Iterator<Item = &BinaryExpr> {
    utils::split_conjunction(filter).into_iter().filter_map(equality)
}

fn equality(part: &Expr) -> Option<&BinaryExpr> {
    if let Expr::BinaryExpr(binary) = part
        && binary.op == Operator::Eq
    {
        Some(binary)
    } else {
        None
    }
}

/// Extracts a 32-byte block hash equality `name = <literal>` from `filter`, with exactness.
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "other scalar variants stay with DataFusion evaluation"
)]
pub(crate) fn hash_equality(filter: &Expr, name: &str) -> Option<(H256, Exact)> {
    let exact = if matches!(filter, Expr::BinaryExpr(binary) if binary.op == Operator::Eq) {
        Exact::Yes
    } else {
        Exact::Hull
    };
    for expr in equalities(filter) {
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
        if let Ok(fixed) = <[u8; crate::boundary::HASH_BYTES]>::try_from(bytes) {
            return Some((H256(fixed), exact));
        }
    }
    None
}

/// The span of `name` admitted by `filter`, with whether it is exact or a covering hull.
pub(crate) fn span<'filter, T: Ord + Clone, F: Fn(&'filter Expr) -> Option<T>>(
    filter: &'filter Expr,
    name: &str,
    literal: F,
) -> Option<(Span<T>, Exact)> {
    admitted(filter, |filter| compared(filter, |expr| column(expr, name), &literal))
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

/// The value of a constant expression under checked arithmetic, with the statement's start as
/// `now()`.
pub(crate) fn simplified(
    options: &Arc<datafusion::common::config::ConfigOptions>,
    started: Option<chrono::DateTime<chrono::Utc>>,
    expression: Expr,
) -> Result<Option<ScalarValue>> {
    let simplify = ExprSimplifier::new(
        SimplifyContext::builder()
            .with_config_options(Arc::clone(options))
            .with_query_execution_start_time(started)
            .build(),
    );
    let folded = fold_constant(&simplify, expression)?;
    Ok(if let Expr::Literal(value, _) = folded { Some(value) } else { None })
}

pub(crate) fn fold_constant(simplify: &ExprSimplifier, expression: Expr) -> Result<Expr> {
    if matches!(expression, Expr::Literal(_, _)) {
        return Ok(expression);
    }
    let schema = DFSchema::empty();
    let expression =
        expression.transform_up(|expr| session::arithmetic::checked(expr, &schema))?.data;
    let expression = simplify.simplify(simplify.coerce(expression, &schema)?)?;
    let _ = expression.apply(session::arithmetic::check_constant)?;
    Ok(expression)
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
    coercion(&value.data_type(), field.data_type())?;
    if let ScalarValue::FixedSizeBinary(length, Some(bytes)) = value
        && usize::try_from(*length) != Ok(bytes.len())
    {
        return Err(DataFusionError::Plan(String::from(
            "argument has an invalid fixed binary length",
        )));
    }
    let options = arrow::compute::CastOptions { safe: false, ..Default::default() };
    Ok(arrow::compute::cast_with_options(&value.to_array()?, field.data_type(), &options)?)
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

/// Extracts `key_<n> = <constant>` equalities from pushed-down `filters` on a table of `schema`.
pub(crate) fn key_equalities(filters: &[Expr], schema: &Schema) -> Vec<(usize, ScalarValue)> {
    let mut keys = Vec::new();
    for expr in filters.iter().flat_map(equalities) {
        let found = match key_literal(&expr.left, &expr.right, schema) {
            Some(pair) => Some(pair),
            None => key_literal(&expr.right, &expr.left, schema),
        };
        let Some((index, value)) = found else { continue };
        if !keys.iter().any(|(existing, _)| *existing == index) {
            keys.push((index, value));
        }
    }
    keys
}

/// The key a literal of the key's own family names. A cast within the family keeps distinct keys
/// distinct; a cast to another family is left to `DataFusion` to compare.
fn key_literal(column: &Expr, value: &Expr, schema: &Schema) -> Option<(usize, ScalarValue)> {
    let column = if let Expr::Cast(cast) = column { cast.expr.as_ref() } else { column };
    let Expr::Column(column) = column else { return None };
    let value = operand(value)?;
    let index = column.name.strip_prefix("key_")?.parse::<usize>().ok()?;
    let key = schema.field_with_name(&column.name).ok()?.data_type();
    // reason: raw bytes and digest keys are the lookup's to refuse by name.
    let named = is_binary(&value.data_type())
        || matches!(key, DataType::FixedSizeBinary(_))
        || coercion(&value.data_type(), key).is_ok();
    if named { Some((index, value.clone())) } else { None }
}

/// The literal a column is compared with. One that has no form in the column's fixed width stays
/// under its conversion, for the lookup to refuse.
fn operand(expr: &Expr) -> Option<&ScalarValue> {
    let expr = if let Expr::ScalarFunction(function) = expr
        && function.name() == "fixed_binary_hex_operand"
    {
        function.args.first()?
    } else {
        expr
    };
    if let Expr::Literal(value, _) = expr { Some(value) } else { None }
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

/// Whether `filter` is solely the exact address text equality `path = text`.
pub(crate) fn exact_address_equality(filter: &Expr, path: &str, text: &str) -> bool {
    let Some(expr) = equality(filter) else { return false };
    matches_address_side(&expr.left, &expr.right, path, text)
        || matches_address_side(&expr.right, &expr.left, path, text)
}

fn matches_address_side(target: &Expr, other: &Expr, path: &str, text: &str) -> bool {
    address_side(target, other)
        .is_some_and(|(found, value)| found == path && value.try_as_str() == Some(Some(text)))
}

fn find_address_equality(filter: &Expr) -> Option<(String, ScalarValue)> {
    for expr in equalities(filter) {
        if let Some(found) = address_side(&expr.left, &expr.right) {
            return Some(found);
        }
        if let Some(found) = address_side(&expr.right, &expr.left) {
            return Some(found);
        }
    }
    None
}

/// The column and field names that `target` reads, under any casts.
pub(crate) fn member(mut target: &Expr) -> Option<(&Column, Vec<&str>)> {
    // Bound: each pass peels one outer cast.
    while let Expr::Cast(cast) = target {
        target = &cast.expr;
    }
    history::projection::path(target)
}

fn address_side(target: &Expr, other: &Expr) -> Option<(String, ScalarValue)> {
    let (column, names) = member(target)?;
    if column.name != "address" {
        return None;
    }
    let names: Vec<_> = core::iter::once(column.name.as_str()).chain(names).collect();
    Some((names.join("."), operand(other)?.clone()))
}
