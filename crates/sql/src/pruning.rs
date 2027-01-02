//! The filters of a scan's parents, which let the scan leave out what they reject.
use core::ops::RangeInclusive;
use std::sync::Arc;

use arrow::datatypes::{DataType, Schema, SchemaRef, TimeUnit};
use datafusion::common::tree_node::{Transformed, TreeNode as _, TreeNodeRecursion};
use datafusion::common::{Result, ScalarValue};
use datafusion::functions::core::getfield::GetFieldFunc;
use datafusion::functions::datetime::to_timestamp::ToTimestampNanosFunc;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{
    BinaryExpr, CastExpr, Column, DynamicFilterPhysicalExpr, InListExpr, IsNullExpr, Literal,
};
use datafusion::physical_expr::scalar_subquery::ScalarSubqueryExpr;
use datafusion::physical_expr::simplifier::PhysicalExprSimplifier;
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr, utils};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterPushdownPropagation, PushedDown,
};

use crate::block;
use crate::block::set::BlockSet;
use crate::boundary::Client;
use crate::predicate::Predicate;
use crate::relation::{self, Span};
use crate::session::execution;

/// Filters that the parents of a scan apply to its rows.
#[derive(Debug, Clone, Default)]
pub(crate) struct Pruning(Vec<Arc<dyn PhysicalExpr>>);

impl Pruning {
    /// Answers `pushed` with `scan` holding the filters on its `named` columns in its `pruning`.
    pub(crate) fn pushdown<
        Scan: ExecutionPlan + 'static,
        Named: Fn(&str) -> bool,
        Held: FnOnce(&mut Scan) -> &mut Self,
    >(
        mut scan: Scan,
        pushed: &ChildPushdownResult,
        named: Named,
        pruning: Held,
    ) -> FilterPushdownPropagation<Arc<dyn ExecutionPlan>> {
        let limited = scan.fetch().is_some();
        let kept = pruning(&mut scan);
        for filter in &pushed.parent_filters {
            // reason: a limit counts the rows its parents then reject, so the scan keeps those; a
            // join's dynamic filter is one expression over every key until it resolves, so its
            // conjuncts are split when the scan reads them, not here.
            let columns = utils::collect_columns(&filter.filter);
            if !limited && columns.iter().any(|column| named(column.name())) {
                kept.0.push(Arc::clone(&filter.filter));
            }
        }
        // reason: the scan only skips blocks and keys the filters reject; answering `No` leaves
        // every filter with the parent, which applies it to the rows the scan keeps.
        FilterPushdownPropagation {
            filters: vec![PushedDown::No; pushed.parent_filters.len()],
            updated_node: Some(Arc::new(scan)),
        }
    }

    /// Shows `each` the filters, and then the scan's `own`.
    pub(crate) fn visit<'scan, I: IntoIterator<Item = &'scan Predicate>>(
        &'scan self,
        own: I,
        each: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        for filter in self.0.iter().chain(own.into_iter().map(|own| &own.expression)) {
            match each(filter)? {
                TreeNodeRecursion::Continue => {}
                recursion @ (TreeNodeRecursion::Jump | TreeNodeRecursion::Stop) => {
                    return Ok(recursion);
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    }

    pub(crate) const fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The filters over `schema`, with what the statement has computed of them in its place.
    pub(crate) fn resolved(&self, schema: &Schema) -> Result<Vec<Arc<dyn PhysicalExpr>>> {
        let simplifier = PhysicalExprSimplifier::new(schema);
        let mut filters = Vec::with_capacity(self.0.len());
        for filter in &self.0 {
            let computed = Arc::clone(filter).transform_up(computed)?;
            filters.push(simplifier.simplify(computed.data)?);
        }
        Ok(filters)
    }

    /// The filters computed during execution that read `column` of `schema`, as they stand whenever
    /// they are evaluated, over the columns they read; none when none reads it.
    pub(crate) fn reading(
        &self,
        column: &str,
        schema: &Schema,
    ) -> Result<Option<(SchemaRef, Arc<dyn PhysicalExpr>)>> {
        // reason: the scan evaluates them on rows that another filter may reject, so they must fail
        // on none; a comparison of a column or a field never does.
        let filters = self.0.iter().filter(|filter| {
            filter.is::<DynamicFilterPhysicalExpr>()
                && filter.children().into_iter().all(is_field)
                && utils::collect_columns(filter).iter().any(|read| read.name() == column)
        });
        let Some(filter) = utils::conjunction_opt(filters.cloned()) else { return Ok(None) };
        let mut columns: Vec<_> =
            utils::collect_columns(&filter).iter().map(Column::index).collect();
        columns.sort_unstable();
        let fields = Arc::new(schema.project(&columns)?);
        let filter = utils::reassign_expr_columns(filter, &fields)?;
        Ok(Some((fields, filter)))
    }

    /// The blocks of `wanted` that the filters over `schema` admit, as far as they are computed.
    pub(crate) fn blocks(
        &self,
        client: &Client,
        mut wanted: BlockSet,
        schema: &Schema,
    ) -> Result<BlockSet> {
        let filters = self.resolved(schema)?;
        // reason: a time is sought among the blocks that every filter on the number leaves, for the
        // node may not state the time of the others.
        for timed in [false, true] {
            for filter in &filters {
                let span = if timed { Some(wanted.hull()) } else { None };
                let admitted = folded(
                    filter,
                    |expr| admitted(client, span.as_ref(), expr),
                    |op, left, right| combined(op, &left, &right),
                )?;
                if let Some(admitted) = admitted {
                    wanted = wanted.intersect(&admitted);
                }
            }
        }
        Ok(wanted)
    }

    /// How a report names the blocks of `wanted` to read; none when there are none.
    pub(crate) fn describe(
        &self,
        client: &Client,
        wanted: BlockSet,
        schema: &Schema,
    ) -> Result<Option<String>> {
        let keys = self.computed_keys(|name| matches!(name, "block" | "timestamp"))?;
        if keys == Some(1) {
            return Ok(Some(String::from("blocks depend on a filter computed during execution")));
        }
        let wanted = self.blocks(client, wanted, schema)?;
        if wanted.is_empty() {
            return Ok(None);
        }
        let mut detail = execution::blocks(&wanted);
        if keys.is_some() {
            detail.push_str(", filter on several keys computed during execution");
        }
        Ok(Some(detail))
    }

    /// The number of columns in a filter computed during execution that reads a `named` one.
    /// Only a filter on one column is certain to supply a predicate on it.
    pub(crate) fn computed_keys<Named: Fn(&str) -> bool>(
        &self,
        named: Named,
    ) -> Result<Option<usize>> {
        let mut count = None;
        for filter in &self.0 {
            let recursion = filter.apply(|expr| {
                let keys = if expr.is::<DynamicFilterPhysicalExpr>() {
                    utils::collect_columns(expr)
                } else if expr.is::<ScalarSubqueryExpr>() {
                    utils::collect_columns(filter)
                } else {
                    return Ok(TreeNodeRecursion::Continue);
                };
                if keys.iter().any(|key| named(key.name())) {
                    count = Some(keys.len());
                }
                Ok(if count == Some(1) {
                    TreeNodeRecursion::Stop
                } else {
                    TreeNodeRecursion::Continue
                })
            })?;
            if recursion == TreeNodeRecursion::Stop {
                break;
            }
        }
        Ok(count)
    }
}

/// A dynamic filter as it now stands, or the row of a subquery that has run.
fn computed(expr: Arc<dyn PhysicalExpr>) -> Result<Transformed<Arc<dyn PhysicalExpr>>> {
    if let Some(query) = expr.downcast_ref::<ScalarSubqueryExpr>()
        && let Some(value) = query.results().get(query.index())
    {
        return Ok(Transformed::yes(Arc::new(Literal::new(value))));
    }
    Ok(match expr.snapshot()? {
        Some(snapshot) => Transformed::yes(snapshot),
        None => Transformed::no(expr),
    })
}

enum Step<'expr> {
    Visit(&'expr Arc<dyn PhysicalExpr>),
    Combine(Operator),
}

/// What `leaf` makes of the operands of `expr`, joined by `both` across conjunctions and
/// disjunctions; none when `expr` keeps rows that `leaf` says nothing about.
pub(crate) fn folded<
    T,
    Leaf: Fn(&Arc<dyn PhysicalExpr>) -> Result<Option<T>>,
    Both: Fn(Operator, T, T) -> T,
>(
    expr: &Arc<dyn PhysicalExpr>,
    leaf: Leaf,
    both: Both,
) -> Result<Option<T>> {
    let mut stack = vec![Step::Visit(expr)];
    let mut values = Vec::new();
    // Bound: each pop visits one expression node or combines two child results.
    while let Some(step) = stack.pop() {
        match step {
            Step::Visit(current) => {
                let value = leaf(current)?;
                if value.is_none()
                    && let Some(binary) = current.downcast_ref::<BinaryExpr>()
                    && matches!(binary.op(), Operator::And | Operator::Or)
                {
                    stack.push(Step::Combine(*binary.op()));
                    stack.push(Step::Visit(binary.right()));
                    stack.push(Step::Visit(binary.left()));
                    continue;
                }
                values.push(value);
            }
            Step::Combine(op) => {
                let right = values.pop().expect("right operand pushed before Combine");
                let left = values.pop().expect("left operand pushed before Combine");
                values.push(match (left, right) {
                    (Some(left), Some(right)) => Some(both(op, left, right)),
                    (Some(side), None) | (None, Some(side)) if op == Operator::And => Some(side),
                    _ => None,
                });
            }
        }
    }
    Ok(values.pop().expect("root expression produces one result"))
}

/// The blocks on which a constant, a comparison or a list can hold; none when it reads others.
fn admitted_by_number(expr: &Arc<dyn PhysicalExpr>) -> Result<Option<BlockSet>> {
    if let Some(list) = expr.downcast_ref::<InListExpr>() {
        return listed(list);
    }
    let never = match literal(expr) {
        Some(value) => matches!(value, ScalarValue::Boolean(Some(false) | None)),
        None => expr.downcast_ref::<IsNullExpr>().is_some_and(|test| is_block(test.arg())),
    };
    if never {
        return Ok(Some(BlockSet::default()));
    }
    Ok(expr.downcast_ref().and_then(compared))
}

fn combined(op: Operator, left: &BlockSet, right: &BlockSet) -> BlockSet {
    if op == Operator::Or { left.union(right) } else { left.intersect(right) }
}

/// What `expr` admits by the number of a block or, among the blocks of `span`, by its time.
fn admitted(
    client: &Client,
    span: Option<&RangeInclusive<u32>>,
    expr: &Arc<dyn PhysicalExpr>,
) -> Result<Option<BlockSet>> {
    match (admitted_by_number(expr)?, span) {
        (None, Some(span)) => admitted_by_time(client, span, expr),
        (admitted, _) => Ok(admitted),
    }
}

/// The blocks of `span` on whose time a comparison can hold; none when `expr` compares no time.
fn admitted_by_time(
    client: &Client,
    span: &RangeInclusive<u32>,
    expr: &Arc<dyn PhysicalExpr>,
) -> Result<Option<BlockSet>> {
    if expr.downcast_ref::<IsNullExpr>().is_some_and(|test| is_time(test.arg())) {
        // Only genesis has no time.
        return Ok(Some(BlockSet::from(0..=0)));
    }
    let Some(binary) = expr.downcast_ref::<BinaryExpr>() else { return Ok(None) };
    let (op, other) = if is_time(binary.left()) {
        (Some(*binary.op()), binary.right())
    } else if is_time(binary.right()) {
        (binary.op().swap(), binary.left())
    } else {
        return Ok(None);
    };
    let (Some(op), Some(value)) = (op, literal(other)) else { return Ok(None) };
    if value.is_null() {
        return Ok(Span::compared(op, 0).map(|_| BlockSet::default()));
    }
    match block::time::instant(value).and_then(|time| Span::compared(op, time)) {
        Some(times) => block::time::admitted(client, span.clone(), &times).map(Some),
        None => Ok(None),
    }
}

fn compared(binary: &BinaryExpr) -> Option<BlockSet> {
    let (op, value) = if is_block(binary.left()) {
        (*binary.op(), literal(binary.right())?)
    } else if is_block(binary.right()) {
        (binary.op().swap()?, literal(binary.left())?)
    } else {
        return None;
    };
    if value.is_null() {
        // reason: the empty row of a subquery compares as NULL, which no block satisfies.
        return relation::compared_blocks(op, 0).map(|_| BlockSet::default());
    }
    relation::compared_blocks(op, relation::integer(value)?)
}

fn listed(list: &InListExpr) -> Result<Option<BlockSet>> {
    // reason: a join on several keys keeps the rows whose keys, as one struct, are among its
    // build rows', so a kept row's block is one of those rows' blocks.
    let member = match list.expr().downcast_ref::<ScalarFunctionExpr>() {
        Some(keys) if keys.name() == "struct" && !list.negated() => {
            keys.args().iter().position(is_block)
        }
        _ => None,
    };
    if member.is_none() && !is_block(list.expr()) {
        return Ok(None);
    }
    let mut blocks = Vec::with_capacity(list.list().len());
    for item in list.list() {
        let value = match (literal(item), member) {
            (Some(ScalarValue::Struct(row)), Some(member)) => {
                ScalarValue::try_from_array(row.column(member), 0)?
            }
            (Some(value), None) => value.clone(),
            _ => return Ok(None),
        };
        if value.is_null() && !list.negated() {
            continue;
        }
        let Some(number) = relation::integer(&value) else { return Ok(None) };
        if let Ok(block) = u32::try_from(number) {
            blocks.push(block..=block);
        }
    }
    let blocks: BlockSet = blocks.into_iter().collect();
    Ok(Some(if list.negated() { blocks.complement() } else { blocks }))
}

fn literal(expr: &Arc<dyn PhysicalExpr>) -> Option<&ScalarValue> {
    expr.downcast_ref().map(Literal::value)
}

/// Whether `expr` is a column or a field of one.
fn is_field(mut expr: &Arc<dyn PhysicalExpr>) -> bool {
    // Bound: each pass unwraps one call.
    while let Some(function) = expr.downcast_ref::<ScalarFunctionExpr>() {
        let (true, Some(source)) =
            (function.fun().inner().is::<GetFieldFunc>(), function.args().first())
        else {
            return false;
        };
        expr = source;
    }
    expr.is::<Column>()
}

/// Whether `expr` is the time column or a cast of it that keeps every instant.
fn is_time(expr: &Arc<dyn PhysicalExpr>) -> bool {
    let mut column = expr;
    if let Some(cast) = expr.downcast_ref::<CastExpr>()
        && matches!(cast.cast_type(), DataType::Timestamp(unit, _) if *unit != TimeUnit::Second)
    {
        column = cast.expr();
    } else if let Some(function) = expr.downcast_ref::<ScalarFunctionExpr>()
        && function.fun().inner().is::<ToTimestampNanosFunc>()
        && let [argument] = function.args()
    {
        column = argument;
    }
    column.downcast_ref::<Column>().is_some_and(|column| column.name() == "timestamp")
}

/// Whether `expr` is the block column or a cast of it that keeps every number.
fn is_block(expr: &Arc<dyn PhysicalExpr>) -> bool {
    let column = match expr.downcast_ref::<CastExpr>() {
        Some(cast) if matches!(cast.cast_type(), DataType::UInt64 | DataType::Int64) => cast.expr(),
        _ => expr,
    };
    column.downcast_ref::<Column>().is_some_and(|column| column.name() == "block")
}
