//! The filters of a scan's parents, which let the scan leave out what they reject.
use std::sync::Arc;

use arrow::datatypes::{DataType, Schema};
use datafusion::common::tree_node::{Transformed, TreeNode as _, TreeNodeRecursion};
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{
    BinaryExpr, CastExpr, Column, DynamicFilterPhysicalExpr, InListExpr, IsNullExpr, Literal,
};
use datafusion::physical_expr::scalar_subquery::ScalarSubqueryExpr;
use datafusion::physical_expr::simplifier::PhysicalExprSimplifier;
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr, utils};
use datafusion::physical_plan::filter_pushdown::ChildPushdownResult;

use crate::block::set::BlockSet;
use crate::relation;

/// Filters that the parents of a scan apply to its rows.
#[derive(Debug, Clone, Default)]
pub(crate) struct Pruning(Vec<Arc<dyn PhysicalExpr>>);

impl Pruning {
    pub(crate) const fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(crate) fn filters(&self) -> impl Iterator<Item = &Arc<dyn PhysicalExpr>> {
        self.0.iter()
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

    /// The blocks of `wanted` that the filters over `schema` admit, as far as they are computed.
    pub(crate) fn blocks(&self, mut wanted: BlockSet, schema: &Schema) -> Result<BlockSet> {
        for filter in self.resolved(schema)? {
            if let Some(admitted) = folded(&filter, admitted, |op, left, right| {
                if op == Operator::Or { left.union(&right) } else { left.intersect(&right) }
            })? {
                wanted = wanted.intersect(&admitted);
            }
        }
        Ok(wanted)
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

    /// Keeps the filters among `pushed` that read a column `named`.
    pub(crate) fn keep<Named: Fn(&str) -> bool>(
        &mut self,
        pushed: &ChildPushdownResult,
        named: Named,
    ) {
        for filter in &pushed.parent_filters {
            // reason: a join's dynamic filter is one expression over every key until it resolves,
            // so its conjuncts are split when the scan reads them, not here.
            if utils::collect_columns(&filter.filter).iter().any(|column| named(column.name())) {
                self.0.push(Arc::clone(&filter.filter));
            }
        }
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
fn admitted(expr: &Arc<dyn PhysicalExpr>) -> Result<Option<BlockSet>> {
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
    let mut blocks = BlockSet::default();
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
            blocks.insert_range(block..=block);
        }
    }
    Ok(Some(if list.negated() { blocks.complement() } else { blocks }))
}

fn literal(expr: &Arc<dyn PhysicalExpr>) -> Option<&ScalarValue> {
    expr.downcast_ref().map(Literal::value)
}

/// Whether `expr` is the block column or a cast of it that keeps every number.
fn is_block(expr: &Arc<dyn PhysicalExpr>) -> bool {
    let column = match expr.downcast_ref::<CastExpr>() {
        Some(cast) if matches!(cast.cast_type(), DataType::UInt64 | DataType::Int64) => cast.expr(),
        _ => expr,
    };
    column.downcast_ref::<Column>().is_some_and(|column| column.name() == "block")
}
