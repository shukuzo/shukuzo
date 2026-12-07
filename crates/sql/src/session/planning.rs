use crate::arguments::{Arguments, Bindings};
use crate::session::Depth;
use crate::session::control::StatementControl;
use core::ops::ControlFlow;
use datafusion::common::tree_node::{TreeNode as _, TreeNodeRecursion, TreeNodeVisitor};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::LogicalPlan;
use datafusion::sql::parser::{CopyToSource, Statement};
use datafusion::sql::planner::IdentNormalizer;
use datafusion::sql::sqlparser::ast::{
    self, ArrayElemTypeDef, Expr, Query, Select, SetExpr, TableFactor, TypedString, Visit as _,
    Visitor,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

pub(crate) const MAX_WORK: usize = 8192;

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Shape {
    nodes: usize,
    depth: usize,
}

#[derive(Debug, Clone, Copy)]
enum Nesting {
    Sibling,
    Subquery,
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum Normalization {
    Preserved,
    Applied,
}

impl Shape {
    pub(crate) fn work(self) -> usize {
        let depth = u32::try_from(self.depth).ok();
        self.nodes.saturating_mul(match depth.and_then(|depth| 1_usize.checked_shl(depth)) {
            Some(multiplier) => multiplier,
            None => usize::MAX,
        })
    }

    fn check(self) -> Result<Self> {
        if self.work() > MAX_WORK {
            return Err(exhausted());
        }
        Ok(self)
    }

    fn add(&mut self, shape: Self, nesting: Nesting) -> Result<()> {
        self.nodes = self.nodes.saturating_add(shape.nodes);
        self.depth = self.depth.max(match nesting {
            Nesting::Sibling => shape.depth,
            Nesting::Subquery => shape.depth + 1,
        });
        let _ = self.check()?;
        Ok(())
    }

    pub(crate) fn plan(plan: &LogicalPlan) -> Result<Self> {
        let mut visitor = PlanShape::default();
        let _ = plan.visit_with_subqueries(&mut visitor)?;
        Ok(visitor.shape)
    }
}

fn exhausted() -> DataFusionError {
    DataFusionError::ResourcesExhausted(format!(
        "SQL planning exceeds {MAX_WORK} weighted node occurrences"
    ))
}

#[derive(Debug)]
pub(crate) struct Planning {
    admitted: Shape,
    statement: Arc<StatementControl>,
}

impl Planning {
    pub(crate) const fn authority(&self) -> &Arc<StatementControl> {
        &self.statement
    }

    pub(crate) fn controlled_statement(
        mut statement: &Statement,
        normalize: Normalization,
        control: Arc<StatementControl>,
        arguments: Option<Arguments<'_>>,
    ) -> Result<(Arc<Self>, Bindings)> {
        control.check()?;
        let mut visitor = StatementShape {
            frames: vec![Frame::default()],
            normalizer: IdentNormalizer::new(matches!(normalize, Normalization::Applied)),
            arguments,
        };
        let outcome = loop {
            match statement {
                Statement::Statement(statement) => break statement.visit(&mut visitor),
                Statement::Explain(explain) => statement = &explain.statement,
                Statement::CopyTo(copy) => match &copy.source {
                    CopyToSource::Query(query) => {
                        visitor.arguments = None;
                        break query.visit(&mut visitor);
                    }
                    CopyToSource::Relation(_) => break ControlFlow::Continue(()),
                },
                Statement::CreateExternalTable(_) | Statement::Reset(_) => {
                    break ControlFlow::Continue(());
                }
            }
        };
        if let ControlFlow::Break(error) = outcome {
            return Err(error);
        }
        let admitted = visitor
            .frames
            .into_iter()
            .next()
            .expect("the root frame is never popped")
            .shape
            .check()?;
        let control = Arc::new(Self { admitted, statement: control });
        let bindings = match visitor.arguments {
            Some(ready) => ready.finish(),
            None => Bindings::default(),
        };
        Ok((control, bindings))
    }

    pub(crate) fn check(&self, plan: &LogicalPlan) -> Result<()> {
        self.statement.check()?;
        match Shape::plan(plan) {
            Err(DataFusionError::ResourcesExhausted(_)) => {
                Err(DataFusionError::ResourcesExhausted(format!(
                    "SQL planning exceeds {MAX_WORK} weighted node occurrences; statement admitted {}",
                    self.admitted.work()
                )))
            }
            result => result.and_then(|_| self.statement.check()),
        }
    }
}

#[derive(Default)]
struct PlanShape {
    shape: Shape,
    depth: usize,
}

impl<'plan> TreeNodeVisitor<'plan> for PlanShape {
    type Node = LogicalPlan;

    fn f_down(&mut self, plan: &'plan LogicalPlan) -> Result<TreeNodeRecursion> {
        if matches!(plan, LogicalPlan::Subquery(_)) {
            self.depth += 1;
            self.shape.depth = self.shape.depth.max(self.depth);
        }
        self.shape.nodes += 1;
        let _ = self.shape.check()?;
        let _ = plan.apply_expressions(|expression| {
            expression.apply(|_| {
                self.shape.nodes += 1;
                let _ = self.shape.check()?;
                Ok(TreeNodeRecursion::Continue)
            })
        })?;
        Ok(TreeNodeRecursion::Continue)
    }

    fn f_up(&mut self, plan: &'plan LogicalPlan) -> Result<TreeNodeRecursion> {
        if matches!(plan, LogicalPlan::Subquery(_)) {
            self.depth -= 1;
        }
        Ok(TreeNodeRecursion::Continue)
    }
}

#[derive(Default)]
struct Frame {
    shape: Shape,
    definitions: BTreeMap<usize, Definition>,
    ctes: BTreeMap<String, Cte>,
    subqueries: BTreeSet<usize>,
    derived: BTreeSet<usize>,
}

struct Definition {
    name: String,
    columns: Vec<String>,
}

#[derive(Clone, Copy)]
struct Cte {
    shape: Shape,
    identity: usize,
}

struct StatementShape<'call> {
    // plainstyle-allow(bulk-size): visitor depth is bounded by the statement limit, independently of the compiler's layout of the standard-library maps.
    frames: Vec<Frame>,
    normalizer: IdentNormalizer,
    arguments: Option<Arguments<'call>>,
}

impl StatementShape<'_> {
    fn frame(&mut self) -> &mut Frame {
        // reason: the enclosing statement installs a frame before visiting any query.
        self.frames.last_mut().expect("the statement installs a frame before any query")
    }

    fn add(&mut self, shape: Shape) -> ControlFlow<DataFusionError> {
        match self.frame().shape.add(shape, Nesting::Sibling) {
            Ok(()) => ControlFlow::Continue(()),
            Err(error) => ControlFlow::Break(error),
        }
    }
}

impl Visitor for StatementShape<'_> {
    type Break = DataFusionError;

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<Self::Break> {
        let definitions = match &query.with {
            Some(with) => with
                .cte_tables
                .iter()
                .map(|cte| {
                    (
                        core::ptr::from_ref::<Query>(cte.query.as_ref()).addr(),
                        Definition {
                            name: self.normalizer.normalize(cte.alias.name.clone()),
                            columns: cte
                                .alias
                                .columns
                                .iter()
                                .map(|column| column.name.value.clone())
                                .collect(),
                        },
                    )
                })
                .collect(),
            None => BTreeMap::new(),
        };
        self.frames.push(Frame { definitions, ..Frame::default() });
        let mut sets = vec![query.body.as_ref()];
        let mut nodes = 2;
        while let Some(set) = sets.pop() {
            if let SetExpr::SetOperation { left, right, op: _, set_quantifier: _ } = set {
                nodes += 1;
                sets.extend([left.as_ref(), right.as_ref()]);
            }
        }
        self.add(Shape { nodes, depth: 0 })
    }

    fn post_visit_query(&mut self, query: &Query) -> ControlFlow<Self::Break> {
        let identity = core::ptr::from_ref::<Query>(query).addr();
        // reason: pre_visit_query pushes one frame for every post_visit_query.
        let child = self.frames.pop().expect("every post visit has a frame its pre visit pushed");
        let definition = self.frame().definitions.remove(&identity);
        let derived = self.frame().derived.remove(&identity);
        if let Some(arguments) = &mut self.arguments {
            arguments.ordering(query);
            if derived || definition.is_some() {
                let aliases = definition.as_ref().map(|cte| cte.columns.as_slice()).unwrap_or(&[]);
                arguments.coordinate_output(query, identity, aliases);
            }
        }
        let parent = self.frame();
        let nesting =
            if parent.subqueries.remove(&identity) { Nesting::Subquery } else { Nesting::Sibling };
        if let Some(definition) = definition {
            let _ = parent.ctes.insert(definition.name, Cte { shape: child.shape, identity });
        }
        match parent.shape.add(child.shape, nesting) {
            Ok(()) => ControlFlow::Continue(()),
            Err(error) => ControlFlow::Break(error),
        }
    }

    fn pre_visit_select(&mut self, _select: &Select) -> ControlFlow<Self::Break> {
        self.add(Shape { nodes: 2, depth: 0 })
    }

    fn post_visit_select(&mut self, select: &Select) -> ControlFlow<Self::Break> {
        if let Some(arguments) = &mut self.arguments
            && let Err(error) = arguments.select(select)
        {
            return ControlFlow::Break(error);
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expression: &Expr) -> ControlFlow<Self::Break> {
        if let Some(arguments) = &mut self.arguments
            && let Err(error) = arguments.expression(expression)
        {
            return ControlFlow::Break(error);
        }
        if let Expr::Cast { data_type, kind: _, expr: _, array: _, format: _ }
        | Expr::TypedString(TypedString { data_type, value: _, uses_odbc_syntax: _ }) =
            expression
        {
            check_type_widths([data_type])?;
        }
        if let Expr::Subquery(query)
        | Expr::Exists { subquery: query, negated: _ }
        | Expr::InSubquery { subquery: query, expr: _, negated: _ } = expression
        {
            let identity = core::ptr::from_ref::<Query>(query.as_ref()).addr();
            let _ = self.frame().subqueries.insert(identity);
        }
        self.add(Shape { nodes: 1, depth: 0 })
    }

    fn pre_visit_table_factor(&mut self, table: &TableFactor) -> ControlFlow<Self::Break> {
        if let TableFactor::Derived { subquery, alias: _, lateral: false, sample: None } = table {
            let identity = core::ptr::from_ref::<Query>(subquery.as_ref()).addr();
            let _ = self.frame().derived.insert(identity);
        }
        if let TableFactor::Table {
            name,
            args: None,
            alias: _,
            with_hints: _,
            version: _,
            with_ordinality: _,
            partitions: _,
            json_path: _,
            sample: _,
            index_hints: _,
        } = table
            && let [part] = name.0.as_slice()
            && let Some(ident) = part.as_ident()
        {
            let normalized = self.normalizer.normalize(ident.clone());
            if let Some(cte) =
                self.frames.iter().rev().find_map(|frame| frame.ctes.get(&normalized).copied())
            {
                if let Some(arguments) = &mut self.arguments {
                    arguments.cte(name, cte.identity);
                }
                return self.add(cte.shape);
            }
        }
        self.add(Shape { nodes: 1, depth: 0 })
    }

    // reason: DataFusion may materialize a typed VALUES row before SQLOptions rejects the command.
    fn pre_visit_statement(&mut self, statement: &ast::Statement) -> ControlFlow<Self::Break> {
        if let ast::Statement::Prepare { data_types, name: _, statement: _ } = statement {
            return check_type_widths(data_types);
        }
        if let ast::Statement::CreateTable(create) = statement {
            return check_type_widths(create.columns.iter().map(|column| &column.data_type));
        }
        ControlFlow::Continue(())
    }

    fn post_visit_table_factor(&mut self, table: &TableFactor) -> ControlFlow<Self::Break> {
        match &mut self.arguments {
            // reason: the input expressions have passed the fixed-width check before folding.
            Some(arguments) => match arguments.table(table) {
                Ok(()) => ControlFlow::Continue(()),
                Err(error) => ControlFlow::Break(error),
            },
            None => ControlFlow::Continue(()),
        }
    }
}

/// Fixed widths in written types can allocate before any reservation is available.
fn check_type_widths<'types>(
    types: impl IntoIterator<Item = &'types ast::DataType>,
) -> ControlFlow<DataFusionError> {
    if let Some(written) = types.into_iter().find(|written| sized(written, Depth::ROOT)) {
        return ControlFlow::Break(DataFusionError::Plan(format!(
            "the type {written} has a width the statement fixes, which is not served"
        )));
    }
    ControlFlow::Continue(())
}

/// Whether `written` or a type within it has a width the statement writes.
fn sized(written: &ast::DataType, depth: Depth) -> bool {
    // A type nested deeper than the budget is refused with the sized ones.
    let Some(below) = depth.descend() else { return true };
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "this match reads one upstream enum's nesting forms"
    )]
    match written {
        ast::DataType::Array(ArrayElemTypeDef::SquareBracket(_, Some(_))) => true,
        ast::DataType::Array(
            ArrayElemTypeDef::SquareBracket(item, None)
            | ArrayElemTypeDef::AngleBracket(item)
            | ArrayElemTypeDef::Parenthesis(item),
        )
        | ast::DataType::Nullable(item)
        | ast::DataType::LowCardinality(item) => sized(item, below),
        ast::DataType::Map(key, value) => sized(key, below) || sized(value, below),
        ast::DataType::Struct(fields, _) => {
            fields.iter().any(|field| sized(&field.field_type, below))
        }
        ast::DataType::Union(fields) => fields.iter().any(|field| sized(&field.field_type, below)),
        _ => false,
    }
}

#[cfg(test)]
mod tests;
