//! Connects each written variant argument to the ranges of the sources supplying it.

use crate::arguments::{self, Variants};
use crate::session::Depth;
use crate::tables::{PreparedStatement, Statement};
use core::ops::{ControlFlow, RangeInclusive};
use datafusion::common::{DataFusionError, Result, TableReference};
use datafusion::sql::parser;
use datafusion::sql::planner::object_name_to_table_reference;
use datafusion::sql::sqlparser::ast::{
    Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Query, Select, SelectItem,
    SelectItemQualifiedWildcardKind, SetExpr, SetOperator, SetQuantifier, Spanned as _, TableAlias,
    TableFactor, Value, Visit as _, VisitMut as _, Visitor, VisitorMut,
};
use shukuzo_store::code::declared::Kind;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

type Ranges = BTreeSet<(u32, u32)>;
type Columns = Vec<(String, Arc<Ranges>)>;
type Ctes = BTreeMap<usize, Columns>;

struct Relation {
    name: Option<TableReference>,
    columns: Columns,
}

pub(crate) fn bind(
    mut sql: &mut parser::Statement,
    statement: &Statement,
    prepared: &PreparedStatement,
    variants: Variants,
) -> Result<Vec<super::Input>> {
    let mut binding = Binding {
        statement,
        prepared,
        ctes: Ctes::new(),
        scopes: Vec::new(),
        variants,
        inputs: Vec::new(),
    };
    while let parser::Statement::Explain(explain) = sql {
        sql = &mut explain.statement;
    }
    if let parser::Statement::Statement(sql) = sql
        && let ControlFlow::Break(error) = sql.visit(&mut binding)
    {
        return Err(error);
    }
    Ok(binding.inputs)
}

struct Binding<'query> {
    statement: &'query Statement,
    prepared: &'query PreparedStatement,
    /// The columns of every CTE definition bound so far.
    ctes: Ctes,
    scopes: Vec<Vec<Relation>>,
    variants: Variants,
    inputs: Vec<super::Input>,
}

impl Binding<'_> {
    /// Binds the columns of each CTE `query` defines that `ctes` does not hold yet.
    fn define(&self, query: &Query, ctes: &mut Ctes, depth: Depth) -> Result<()> {
        let Some(below) = depth.descend() else { return Ok(()) };
        if let Some(with) = &query.with {
            for cte in &with.cte_tables {
                let definition = core::ptr::from_ref::<Query>(cte.query.as_ref()).addr();
                if ctes.contains_key(&definition) {
                    continue;
                }
                let mut columns = self.query(&cte.query, ctes, below)?;
                rename(&mut columns, &cte.alias);
                let _ = ctes.insert(definition, columns);
            }
        }
        Ok(())
    }

    fn query(&self, query: &Query, ctes: &mut Ctes, depth: Depth) -> Result<Columns> {
        self.query_with_outer(query, ctes, depth, &[])
    }

    fn query_with_outer(
        &self,
        query: &Query,
        ctes: &mut Ctes,
        depth: Depth,
        outer: &[Relation],
    ) -> Result<Columns> {
        self.define(query, ctes, depth)?;
        self.output(&query.body, ctes, depth, outer)
    }

    fn output(
        &self,
        body: &SetExpr,
        ctes: &mut Ctes,
        depth: Depth,
        outer: &[Relation],
    ) -> Result<Columns> {
        let Some(below) = depth.descend() else { return Ok(Vec::new()) };
        #[expect(
            clippy::wildcard_enum_match_arm,
            reason = "only query forms with authored sources carry origins"
        )]
        match body {
            SetExpr::Select(select) => {
                let sources = self.sources(select, ctes, below)?;
                project(self, select, &sources, outer, ctes, below)
            }
            SetExpr::Query(query) => self.query_with_outer(query, ctes, below, outer),
            SetExpr::SetOperation { left, right, op, set_quantifier } => {
                let mut left = self.output(left, ctes, below, outer)?;
                if matches!(op, SetOperator::Union) {
                    let right = self.output(right, ctes, below, outer)?;
                    union(&mut left, right, *set_quantifier);
                }
                Ok(left)
            }
            _ => Ok(Vec::new()),
        }
    }

    fn sources(&self, select: &Select, ctes: &mut Ctes, depth: Depth) -> Result<Vec<Relation>> {
        let mut sources = Vec::new();
        for factor in arguments::select_sources(select) {
            self.push_relation(factor, ctes, depth, &mut sources)?;
        }
        Ok(sources)
    }

    fn push_relation(
        &self,
        factor: &TableFactor,
        ctes: &mut Ctes,
        depth: Depth,
        sources: &mut Vec<Relation>,
    ) -> Result<()> {
        let Some(below) = depth.descend() else { return Ok(()) };
        let TableFactor::NestedJoin { table_with_joins, alias } = factor else {
            sources.extend(self.relation(factor, ctes, depth)?);
            return Ok(());
        };
        let mut grouped = Vec::new();
        let inputs = if alias.is_some() { &mut grouped } else { &mut *sources };
        self.push_relation(&table_with_joins.relation, ctes, below, inputs)?;
        for join in &table_with_joins.joins {
            self.push_relation(&join.relation, ctes, below, inputs)?;
        }
        if let Some(alias) = alias {
            let mut columns: Columns =
                grouped.into_iter().flat_map(|source| source.columns).collect();
            rename(&mut columns, alias);
            sources.push(Relation {
                name: Some(TableReference::bare(alias.name.value.clone())),
                columns,
            });
        }
        Ok(())
    }

    fn relation(
        &self,
        factor: &TableFactor,
        ctes: &mut Ctes,
        depth: Depth,
    ) -> Result<Option<Relation>> {
        let Some(below) = depth.descend() else { return Ok(None) };
        let (name, alias, mut columns) =
            if let TableFactor::Derived { subquery, alias, lateral: _, sample: _ } = factor {
                (None, alias.as_ref(), self.query(subquery, ctes, below)?)
            } else {
                let (name, alias, function) =
                    if let Some((name, _, alias)) = arguments::table_function(factor) {
                        (name, alias, true)
                    } else if let Some(table) = arguments::named_table(factor) {
                        (table.name, table.alias, false)
                    } else {
                        return Ok(None);
                    };
                let reference = object_name_to_table_reference(name.clone(), false)?;
                let columns = if !function
                    && let Some(columns) = self
                        .variants
                        .cte(name.span().start)
                        .and_then(|definition| ctes.get(&definition))
                {
                    columns.clone()
                } else if let Some(call) = self
                    .prepared
                    .calls
                    .iter()
                    .find(|call| call.locations.contains(&name.span().start))
                {
                    columns(call.table.as_deref(), call.variant_range.as_ref())
                } else if let Some((resolved, table)) =
                    self.prepared.relations.iter().find(|(candidate, _)| {
                        TableReference::from(candidate.clone()).resolved_eq(&reference)
                    })
                {
                    columns(Some(table.as_ref()), self.prepared.variant_ranges.get(resolved))
                } else {
                    Vec::new()
                };
                (Some(reference), alias, columns)
            };
        let name = if let Some(alias) = alias {
            rename(&mut columns, alias);
            Some(TableReference::bare(alias.name.value.clone()))
        } else {
            name
        };
        Ok(Some(Relation { name, columns }))
    }

    fn variant(&mut self, expr: &mut Expr) -> Result<()> {
        let Some(written) = arguments::variant_function(expr) else { return Ok(()) };
        let Some(usage) = self.variants.take(written.name.span().start) else { return Ok(()) };
        let FunctionArguments::List(arguments) = &written.args else { return Ok(()) };
        let [FunctionArg::Unnamed(FunctionArgExpr::Expr(input)), pallet, name] =
            arguments.args.as_slice()
        else {
            return Err(DataFusionError::Plan(String::from(
                "variant requires three positional arguments",
            )));
        };
        let mut ctes = core::mem::take(&mut self.ctes);
        let mut blocks = Ranges::new();
        for sources in self.scopes.iter().rev() {
            blocks = ranges(self, input, sources, &[], &mut ctes, Depth::ROOT)?;
            if !blocks.is_empty() {
                break;
            }
        }
        self.ctes = ctes;
        // reason: the function refuses names that are no literals when it types its result, and
        // reads no declaration before.
        let runs = if let Some(pallet) = arguments::literal_argument(pallet)
            && let Some(name) = arguments::literal_argument(name)
        {
            [
                self.statement.variant_runs(Kind::Call, pallet, name, &blocks, written)?,
                self.statement.variant_runs(Kind::Event, pallet, name, &blocks, written)?,
            ]
        } else {
            [Ok(Vec::new()), Ok(Vec::new())]
        };
        let position = self.inputs.len();
        self.inputs.push(super::Input { runs, path: usage.path });
        let position = Expr::Value(Value::Number(format!("{position}"), false).with_empty_span());
        let Expr::Function(function) = expr else { unreachable!("a variant is a scalar call") };
        let FunctionArguments::List(arguments) = &mut function.args else {
            unreachable!("the arguments were a list")
        };
        arguments.args.push(FunctionArg::Unnamed(FunctionArgExpr::Expr(position)));
        Ok(())
    }
}

impl VisitorMut for Binding<'_> {
    type Break = DataFusionError;

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        let mut ctes = core::mem::take(&mut self.ctes);
        if let Err(error) = self.define(query, &mut ctes, Depth::ROOT) {
            return ControlFlow::Break(error);
        }
        let ordering = if query.order_by.is_some()
            && let SetExpr::Select(select) = query.body.as_ref()
        {
            match self.sources(select, &mut ctes, Depth::ROOT) {
                Ok(sources) => sources,
                Err(error) => return ControlFlow::Break(error),
            }
        } else {
            Vec::new()
        };
        self.ctes = ctes;
        self.scopes.push(ordering);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &mut Query) -> ControlFlow<Self::Break> {
        let _ = self.scopes.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<Self::Break> {
        let mut ctes = core::mem::take(&mut self.ctes);
        let sources = self.sources(select, &mut ctes, Depth::ROOT);
        self.ctes = ctes;
        match sources {
            Ok(sources) => {
                self.scopes.push(sources);
                ControlFlow::Continue(())
            }
            Err(error) => ControlFlow::Break(error),
        }
    }

    fn post_visit_select(&mut self, _: &mut Select) -> ControlFlow<Self::Break> {
        let _ = self.scopes.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        match self.variant(expr) {
            Ok(()) => ControlFlow::Continue(()),
            Err(error) => ControlFlow::Break(error),
        }
    }
}

fn project(
    binding: &Binding<'_>,
    select: &Select,
    sources: &[Relation],
    outer: &[Relation],
    ctes: &mut Ctes,
    depth: Depth,
) -> Result<Columns> {
    let mut columns = Vec::new();
    for item in &select.projection {
        match item {
            SelectItem::ExprWithAlias { expr, alias } => {
                columns.push((
                    alias.value.clone(),
                    Arc::new(ranges(binding, expr, sources, outer, ctes, depth)?),
                ));
            }
            SelectItem::UnnamedExpr(expr) => {
                let name = match arguments::column_path(expr, Depth::ROOT)
                    .and_then(|mut path| path.pop())
                {
                    Some(name) => name,
                    None => format!("{expr}"),
                };
                columns.push((name, Arc::new(ranges(binding, expr, sources, outer, ctes, depth)?)));
            }
            SelectItem::Wildcard(_) => {
                columns.extend(sources.iter().flat_map(|source| source.columns.iter().cloned()));
            }
            SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(name), _) => {
                let name = object_name_to_table_reference(name.clone(), false)?;
                columns.extend(
                    sources
                        .iter()
                        .filter(|source| {
                            source.name.as_ref().is_some_and(|source| source.resolved_eq(&name))
                        })
                        .flat_map(|source| source.columns.iter().cloned()),
                );
            }
            SelectItem::ExprWithAliases { expr, aliases } => {
                let needed = Arc::new(ranges(binding, expr, sources, outer, ctes, depth)?);
                columns
                    .extend(aliases.iter().map(|alias| (alias.value.clone(), Arc::clone(&needed))));
            }
            SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::Expr(_), _) => {}
        }
    }
    Ok(columns)
}

fn columns(
    table: Option<&dyn datafusion::catalog::TableProvider>,
    bounds: Option<&RangeInclusive<u32>>,
) -> Columns {
    let Some(table) = table else { return Vec::new() };
    let ranges = Arc::new(bounds.into_iter().map(|span| (*span.start(), *span.end())).collect());
    table
        .schema()
        .fields()
        .iter()
        .map(|field| (field.name().clone(), Arc::clone(&ranges)))
        .collect()
}

fn rename(columns: &mut Columns, alias: &TableAlias) {
    // reason: the engine checks the alias count, and each supplied name replaces one column name.
    for ((name, _), column) in columns.iter_mut().zip(&alias.columns) {
        name.clone_from(&column.name.value);
    }
}

fn union(left: &mut Columns, right: Columns, quantifier: SetQuantifier) {
    if matches!(
        quantifier,
        SetQuantifier::ByName | SetQuantifier::AllByName | SetQuantifier::DistinctByName
    ) {
        for (name, ranges) in right {
            if let Some((_, existing)) = left.iter_mut().find(|(found, _)| *found == name) {
                Arc::make_mut(existing).extend(ranges.iter());
            } else {
                left.push((name, ranges));
            }
        }
    } else {
        // reason: the engine checks the column counts of the two inputs.
        for ((_, first), (_, second)) in left.iter_mut().zip(right) {
            Arc::make_mut(first).extend(second.iter());
        }
    }
}

fn ranges(
    binding: &Binding<'_>,
    expr: &Expr,
    sources: &[Relation],
    outer: &[Relation],
    ctes: &mut Ctes,
    depth: Depth,
) -> Result<Ranges> {
    let mut used = Used { binding, sources, outer, ctes, ranges: Ranges::new(), depth, skip: 0 };
    match expr.visit(&mut used) {
        ControlFlow::Continue(()) => Ok(used.ranges),
        ControlFlow::Break(error) => Err(error),
    }
}

struct Used<'query, 'prepared> {
    binding: &'query Binding<'prepared>,
    sources: &'query [Relation],
    outer: &'query [Relation],
    ctes: &'query mut Ctes,
    ranges: Ranges,
    depth: Depth,
    skip: usize,
}

impl Visitor for Used<'_, '_> {
    type Break = DataFusionError;

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<Self::Break> {
        if self.skip != 0 {
            self.skip += 1;
            return ControlFlow::Continue(());
        }
        if let Err(error) = self.record(expr) {
            return ControlFlow::Break(error);
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, _: &Expr) -> ControlFlow<Self::Break> {
        self.skip = self.skip.saturating_sub(1);
        ControlFlow::Continue(())
    }
}

impl Used<'_, '_> {
    fn record(&mut self, expr: &Expr) -> Result<()> {
        let Some(below) = self.depth.descend() else { return Ok(()) };
        if let Some(path) = arguments::column_path(expr, Depth::ROOT) {
            if let Some(found) = resolve(&path, self.sources).or_else(|| resolve(&path, self.outer))
            {
                self.ranges.extend(found);
            }
            self.skip = 1;
        } else if let Expr::Subquery(query) = expr {
            let outer = if self.sources.is_empty() { self.outer } else { self.sources };
            let columns = self.binding.query_with_outer(query, self.ctes, below, outer)?;
            if let Some((_, source)) = columns.first() {
                self.ranges.extend(source.iter());
            }
            self.skip = 1;
        } else if let Expr::Case {
            operand: _,
            conditions,
            else_result,
            case_token: _,
            end_token: _,
        } = expr
        {
            let values =
                conditions.iter().map(|branch| &branch.result).chain(else_result.as_deref());
            for value in values {
                self.ranges.extend(ranges(
                    self.binding,
                    value,
                    self.sources,
                    self.outer,
                    self.ctes,
                    below,
                )?);
            }
            self.skip = 1;
        }
        Ok(())
    }
}

fn resolve(path: &[String], sources: &[Relation]) -> Option<Ranges> {
    for split in (0..path.len().min(4)).rev() {
        let Some((qualifier, column)) = path.split_at_checked(split) else { break };
        let reference = match qualifier {
            [] => None,
            [table] => Some(TableReference::bare(table.as_str())),
            [schema, table] => Some(TableReference::partial(schema.as_str(), table.as_str())),
            [catalog, schema, table] => {
                Some(TableReference::full(catalog.as_str(), schema.as_str(), table.as_str()))
            }
            _ => unreachable!("the prefix has at most three identifiers"),
        };
        let [column, ..] = column else { unreachable!("the split leaves the column") };
        if let Some(found) = column_ranges(reference.as_ref(), column, sources) {
            return Some(found);
        }
    }
    None
}

fn column_ranges(
    reference: Option<&TableReference>,
    column: &str,
    sources: &[Relation],
) -> Option<Ranges> {
    let mut result = None;
    for source in sources {
        if reference.is_some_and(|reference| {
            source.name.as_ref().is_none_or(|name| !name.resolved_eq(reference))
        }) {
            continue;
        }
        for (name, found) in &source.columns {
            if name == column {
                result.get_or_insert_with(Ranges::new).extend(found.iter());
            }
        }
    }
    result
}
