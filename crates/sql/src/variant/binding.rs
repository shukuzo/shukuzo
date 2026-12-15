//! Connects each written variant argument to the ranges and outer kind of the sources supplying it.

use crate::arguments::{self, Variants};
use crate::session;
use crate::tables::{PreparedStatement, Statement};
use core::ops::{ControlFlow, RangeInclusive};
use datafusion::common::{DataFusionError, Result, TableReference};
use datafusion::sql::parser;
use datafusion::sql::planner::object_name_to_table_reference;
use datafusion::sql::sqlparser::ast::{
    AccessExpr, CaseWhen, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Ident, Query,
    Select, SelectItem, SelectItemQualifiedWildcardKind, SetExpr, SetOperator, SetQuantifier,
    Spanned as _, Subscript, TableAlias, TableFactor, Value, Visit as _, VisitMut as _, Visitor,
    VisitorMut,
};
use shukuzo_core::schema::OuterEnum;
use shukuzo_core::schema::declaration::Tree;
use shukuzo_kernel::limits::Depth;
use shukuzo_store::code::declared::Kind;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

type Ranges = BTreeSet<(u32, u32)>;

/// Where outer calls or events live inside a column or expression.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) enum OuterShape {
    #[default]
    None,
    Outer(OuterEnum),
    List(Box<Self>),
    Struct(BTreeMap<String, Self>),
    Conflict,
}

impl OuterShape {
    pub(crate) fn from_tree(tree: &Tree) -> Self {
        Self::walk(tree, session::STATEMENT)
    }

    fn walk(tree: &Tree, depth: Depth) -> Self {
        let Some(below) = depth.descend() else { return Self::None };
        match tree {
            Tree::OuterCall => Self::Outer(OuterEnum::Call),
            Tree::OuterEvent => Self::Outer(OuterEnum::Event),
            Tree::Named { path: _, inner }
            | Tree::Wrapper { path: _, inner }
            | Tree::Option(inner)
            | Tree::Compact(inner) => Self::walk(inner, below),
            Tree::List { length: _, element } => match Self::walk(element, below) {
                Self::None => Self::None,
                inner => Self::List(Box::new(inner)),
            },
            Tree::Record(fields) => {
                let mut map = BTreeMap::new();
                for (position, (name, ty)) in fields.iter().enumerate() {
                    let shape = Self::walk(ty, below);
                    if shape != Self::None {
                        let key = match name {
                            Some(name) if !name.is_empty() => name.clone(),
                            _ => format!("_{position}"),
                        };
                        let _ = map.insert(key, shape);
                    }
                }
                if map.is_empty() { Self::None } else { Self::Struct(map) }
            }
            Tree::Enum(arms) => {
                let mut map = BTreeMap::new();
                for arm in arms {
                    let shape = match arm.fields.as_slice() {
                        [] => Self::None,
                        [(None, single)] => Self::walk(single, below),
                        fields => {
                            let mut inner = BTreeMap::new();
                            for (position, (name, ty)) in fields.iter().enumerate() {
                                let part = Self::walk(ty, below);
                                if part != Self::None {
                                    let key = match name {
                                        Some(name) if !name.is_empty() => name.clone(),
                                        _ => format!("_{position}"),
                                    };
                                    let _ = inner.insert(key, part);
                                }
                            }
                            if inner.is_empty() { Self::None } else { Self::Struct(inner) }
                        }
                    };
                    if shape != Self::None {
                        let _ = map.insert(arm.name.clone(), shape);
                    }
                }
                if map.is_empty() { Self::None } else { Self::Struct(map) }
            }
            Tree::Primitive(_)
            | Tree::Account
            | Tree::ModuleError
            | Tree::Bytes(_)
            | Tree::Bits(_)
            | Tree::Recursive(_) => Self::None,
        }
    }

    pub(crate) fn merge(&mut self, other: Self) {
        if other == Self::None || *self == Self::Conflict {
            return;
        }
        if *self == Self::None {
            *self = other;
            return;
        }
        match (self, other) {
            (Self::Outer(left), Self::Outer(right)) if *left == right => {}
            (Self::List(left), Self::List(right)) => left.merge(*right),
            (Self::Struct(left), Self::Struct(right)) => {
                for (name, shape) in right {
                    left.entry(name).or_default().merge(shape);
                }
            }
            (slot, _) => *slot = Self::Conflict,
        }
    }

    fn field(&self, name: &str) -> Self {
        match self {
            Self::Struct(fields) => fields.get(name).cloned().unwrap_or(Self::None),
            Self::Conflict => Self::Conflict,
            Self::None | Self::Outer(_) | Self::List(_) => Self::None,
        }
    }

    fn element(&self) -> Self {
        match self {
            Self::List(inner) => (**inner).clone(),
            Self::Conflict => Self::Conflict,
            Self::None | Self::Outer(_) | Self::Struct(_) => Self::None,
        }
    }
}

/// Where the row's executing block comes from for an expression.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
enum BlockOrigin {
    #[default]
    None,
    Fixed(u32),
    Column {
        relation: Option<TableReference>,
        column: String,
    },
    Expr(Box<Expr>),
}

impl BlockOrigin {
    fn to_expr(&self) -> Option<Expr> {
        match self {
            Self::Fixed(block) => Some(u32_expr(*block)),
            Self::Column { relation, column } => Some(column_expr(relation.as_ref(), column)),
            Self::Expr(expr) => Some((**expr).clone()),
            Self::None => None,
        }
    }
}

fn u32_expr(block: u32) -> Expr {
    Expr::Value(Value::Number(block.to_string(), false).with_empty_span())
}

fn column_expr(relation: Option<&TableReference>, column: &str) -> Expr {
    let column = Ident::with_quote('"', column);
    match relation {
        None => Expr::Identifier(column),
        Some(TableReference::Bare { table }) => {
            Expr::CompoundIdentifier(vec![Ident::with_quote('"', table.as_ref()), column])
        }
        Some(TableReference::Partial { schema, table }) => Expr::CompoundIdentifier(vec![
            Ident::with_quote('"', schema.as_ref()),
            Ident::with_quote('"', table.as_ref()),
            column,
        ]),
        Some(TableReference::Full { catalog, schema, table }) => Expr::CompoundIdentifier(vec![
            Ident::with_quote('"', catalog.as_ref()),
            Ident::with_quote('"', schema.as_ref()),
            Ident::with_quote('"', table.as_ref()),
            column,
        ]),
    }
}

#[derive(Clone, Default)]
struct Origin {
    ranges: Ranges,
    shape: OuterShape,
    block: BlockOrigin,
    is_block: bool,
}

impl Origin {
    fn is_empty(&self) -> bool {
        self.ranges.is_empty() && self.shape == OuterShape::None && self.block == BlockOrigin::None
    }

    fn merge(&mut self, other: Self) {
        let self_empty = self.is_empty();
        let other_empty = other.is_empty();
        self.ranges.extend(other.ranges);
        self.shape.merge(other.shape);
        if other_empty {
            self.is_block = false;
            return;
        }
        if self_empty {
            self.block = other.block;
            self.is_block = other.is_block;
        } else {
            self.is_block = self.is_block && other.is_block;
            if self.block != other.block {
                self.block = BlockOrigin::None;
            }
        }
    }
}

type Columns = Vec<(String, Arc<Origin>)>;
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
            rebind_blocks(&mut columns, None);
            rename(&mut columns, alias);
            let name = TableReference::bare(alias.name.value.clone());
            qualify(&mut columns, &name);
            sources.push(Relation { name: Some(name), columns });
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
        let (name, alias, function, mut columns) =
            if let TableFactor::Derived { subquery, alias, lateral: _, sample: _ } = factor {
                (None, alias.as_ref(), false, self.query(subquery, ctes, below)?)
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
                    columns(
                        call.table.as_deref(),
                        call.variant_range.as_ref(),
                        call.variant_point,
                        Some(&call.variant_shapes),
                    )
                } else if let Some((resolved, table)) =
                    self.prepared.relations.iter().find(|(candidate, _)| {
                        TableReference::from(candidate.clone()).resolved_eq(&reference)
                    })
                {
                    columns(
                        Some(table.as_ref()),
                        self.prepared.variant_ranges.get(resolved),
                        self.prepared.variant_points.get(resolved).copied(),
                        self.prepared.variant_shapes.get(resolved),
                    )
                } else {
                    Vec::new()
                };
                (Some(reference), alias, function, columns)
            };
        let name = if let Some(alias) = alias {
            rename(&mut columns, alias);
            Some(TableReference::bare(alias.name.value.clone()))
        } else if function {
            name.map(|reference| TableReference::bare(format!("{}()", reference.table())))
        } else {
            name
        };
        if let Some(qualifier) = &name {
            qualify(&mut columns, qualifier);
        }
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
        let mut found = Origin::default();
        for sources in self.scopes.iter().rev() {
            found = origin(self, input, sources, &[], &mut ctes, session::STATEMENT)?;
            if !found.ranges.is_empty() || found.shape != OuterShape::None {
                break;
            }
        }
        self.ctes = ctes;
        let runs = match found.shape {
            OuterShape::Outer(which) => {
                if let Some(pallet) = arguments::literal_argument(pallet)
                    && let Some(name) = arguments::literal_argument(name)
                {
                    let kind = match which {
                        OuterEnum::Call => Kind::Call,
                        OuterEnum::Event => Kind::Event,
                    };
                    self.statement.variant_runs(kind, pallet, name, &found.ranges, written)?
                } else {
                    Err(Arc::new(super::refuse(
                        "the pallet and the variant name are string literals",
                    )))
                }
            }
            OuterShape::Conflict => {
                Err(Arc::new(super::refuse("the first argument mixes call and event values")))
            }
            OuterShape::None | OuterShape::List(_) | OuterShape::Struct(_) => {
                Err(Arc::new(super::refuse("the first argument is not a call or event value")))
            }
        };
        let block_expr = match found.block.to_expr() {
            Some(expr) => Some(expr),
            None => match &runs {
                Ok(runs) if runs.len() == 1 => Some(u32_expr(*runs[0].blocks.start())),
                Ok(_) => None,
                Err(_) => Some(Expr::Value(Value::Null.with_empty_span())),
            },
        };
        let (runs, block_expr) = match block_expr {
            Some(block_expr) => (runs, block_expr),
            None => (
                Err(Arc::new(super::refuse(
                    "cannot determine the row's block across multiple runtimes; include the source block column",
                ))),
                Expr::Value(Value::Null.with_empty_span()),
            ),
        };
        let position = self.inputs.len();
        self.inputs.push(super::Input { runs, path: usage.path });
        let position = Expr::Value(Value::Number(format!("{position}"), false).with_empty_span());
        let Expr::Function(function) = expr else { unreachable!("a variant is a scalar call") };
        let FunctionArguments::List(arguments) = &mut function.args else {
            unreachable!("the arguments were a list")
        };
        arguments.args.push(FunctionArg::Unnamed(FunctionArgExpr::Expr(position)));
        arguments.args.push(FunctionArg::Unnamed(FunctionArgExpr::Expr(block_expr)));
        Ok(())
    }
}

impl VisitorMut for Binding<'_> {
    type Break = DataFusionError;

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        let mut ctes = core::mem::take(&mut self.ctes);
        if let Err(error) = self.define(query, &mut ctes, session::STATEMENT) {
            return ControlFlow::Break(error);
        }
        let ordering = if query.order_by.is_some()
            && let SetExpr::Select(select) = query.body.as_ref()
        {
            match self.sources(select, &mut ctes, session::STATEMENT) {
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
        let sources = self.sources(select, &mut ctes, session::STATEMENT);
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

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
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
                    Arc::new(origin(binding, expr, sources, outer, ctes, depth)?),
                ));
            }
            SelectItem::UnnamedExpr(expr) => {
                let name = match arguments::column_path(expr, session::STATEMENT)
                    .and_then(|mut path| path.pop())
                {
                    Some(name) => name,
                    None => format!("{expr}"),
                };
                columns.push((name, Arc::new(origin(binding, expr, sources, outer, ctes, depth)?)));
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
                let needed = Arc::new(origin(binding, expr, sources, outer, ctes, depth)?);
                columns
                    .extend(aliases.iter().map(|alias| (alias.value.clone(), Arc::clone(&needed))));
            }
            SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::Expr(_), _) => {}
        }
    }
    rebind_blocks(&mut columns, Some(sources));
    Ok(columns)
}

fn rebind_blocks(columns: &mut Columns, inner: Option<&[Relation]>) {
    let projected: Vec<(BlockOrigin, String)> = columns
        .iter()
        .filter(|(_, origin)| origin.is_block && !matches!(origin.block, BlockOrigin::None))
        .map(|(name, origin)| (origin.block.clone(), name.clone()))
        .collect();
    for (_, entry) in columns.iter_mut() {
        let origin = Arc::make_mut(entry);
        match &origin.block {
            BlockOrigin::None | BlockOrigin::Fixed(_) => {}
            BlockOrigin::Column { relation, column: _ } => {
                if let Some((_, out_name)) =
                    projected.iter().find(|(block, _)| *block == origin.block)
                {
                    origin.block = BlockOrigin::Column { relation: None, column: out_name.clone() };
                } else if inner.is_none_or(|sources| is_inner_relation(relation.as_ref(), sources))
                {
                    origin.block = BlockOrigin::None;
                }
            }
            BlockOrigin::Expr(_) => {
                origin.block = BlockOrigin::None;
            }
        }
    }
}

fn is_inner_relation(relation: Option<&TableReference>, sources: &[Relation]) -> bool {
    match relation {
        None => true,
        Some(target) => sources
            .iter()
            .any(|source| source.name.as_ref().is_some_and(|name| name.resolved_eq(target))),
    }
}

fn columns(
    table: Option<&dyn datafusion::catalog::TableProvider>,
    bounds: Option<&RangeInclusive<u32>>,
    point: Option<u32>,
    shapes: Option<&BTreeMap<String, OuterShape>>,
) -> Columns {
    let Some(table) = table else { return Vec::new() };
    let schema = table.schema();
    let has_block = point.is_none() && schema.index_of("block").is_ok();
    let ranges: Ranges = bounds.into_iter().map(|span| (*span.start(), *span.end())).collect();
    schema
        .fields()
        .iter()
        .map(|field| {
            let shape =
                shapes.and_then(|map| map.get(field.name())).cloned().unwrap_or(OuterShape::None);
            let block = if let Some(fixed) = point {
                BlockOrigin::Fixed(fixed)
            } else if has_block {
                BlockOrigin::Column { relation: None, column: String::from("block") }
            } else {
                BlockOrigin::None
            };
            let is_block = has_block && field.name() == "block";
            (
                field.name().clone(),
                Arc::new(Origin { ranges: ranges.clone(), shape, block, is_block }),
            )
        })
        .collect()
}

fn rename(columns: &mut Columns, alias: &TableAlias) {
    let mut renamed = Vec::new();
    // reason: the engine checks the alias count, and each supplied name replaces one column name.
    for ((name, _), column) in columns.iter_mut().zip(&alias.columns) {
        let old = name.clone();
        name.clone_from(&column.name.value);
        if old != *name {
            renamed.push((old, name.clone()));
        }
    }
    if renamed.is_empty() {
        return;
    }
    for (_, entry) in columns.iter_mut() {
        if let BlockOrigin::Column { relation: None, column } = &entry.block
            && let Some((_, new_name)) = renamed.iter().find(|(old, _)| old == column)
        {
            Arc::make_mut(entry).block =
                BlockOrigin::Column { relation: None, column: new_name.clone() };
        }
    }
}

fn qualify(columns: &mut Columns, qualifier: &TableReference) {
    for (_, entry) in columns.iter_mut() {
        if let BlockOrigin::Column { relation: None, column } = &entry.block {
            let column = column.clone();
            Arc::make_mut(entry).block =
                BlockOrigin::Column { relation: Some(qualifier.clone()), column };
        }
    }
}

fn union(left: &mut Columns, right: Columns, quantifier: SetQuantifier) {
    if matches!(
        quantifier,
        SetQuantifier::ByName | SetQuantifier::AllByName | SetQuantifier::DistinctByName
    ) {
        for (name, origin) in right {
            if let Some((_, existing)) = left.iter_mut().find(|(found, _)| *found == name) {
                Arc::make_mut(existing).merge((*origin).clone());
            } else {
                left.push((name, origin));
            }
        }
    } else {
        // reason: the engine checks the column counts of the two inputs.
        for ((_, first), (_, second)) in left.iter_mut().zip(right) {
            Arc::make_mut(first).merge((*second).clone());
        }
    }
}

fn origin(
    binding: &Binding<'_>,
    expr: &Expr,
    sources: &[Relation],
    outer: &[Relation],
    ctes: &mut Ctes,
    depth: Depth,
) -> Result<Origin> {
    let Some(below) = depth.descend() else { return Ok(Origin::default()) };
    if let Expr::Nested(inner) = expr {
        return origin(binding, inner, sources, outer, ctes, below);
    }
    if let Some(path) = arguments::column_path(expr, session::STATEMENT) {
        return Ok(resolve(&path, sources).or_else(|| resolve(&path, outer)).unwrap_or_default());
    }
    if let Expr::CompoundFieldAccess { root, access_chain } = expr {
        let mut found = origin(binding, root, sources, outer, ctes, below)?;
        for access in access_chain {
            found.shape = apply_access(&found.shape, access);
        }
        found.is_block = false;
        return Ok(found);
    }
    if let Expr::Subquery(query) = expr {
        let outer = if sources.is_empty() { outer } else { sources };
        let columns = binding.query_with_outer(query, ctes, below, outer)?;
        return Ok(columns.first().map(|(_, found)| (**found).clone()).unwrap_or_default());
    }
    if let Expr::Case { operand, conditions, else_result, case_token, end_token } = expr {
        let mut combined = Origin::default();
        let mut branch_origins = Vec::with_capacity(conditions.len());
        for branch in conditions {
            let found = origin(binding, &branch.result, sources, outer, ctes, below)?;
            combined.merge(found.clone());
            branch_origins.push(found);
        }
        let else_origin = match else_result.as_deref() {
            Some(else_expr) => {
                let found = origin(binding, else_expr, sources, outer, ctes, below)?;
                combined.merge(found.clone());
                Some(found)
            }
            None => None,
        };
        if combined.block == BlockOrigin::None {
            combined.block = case_block(
                operand,
                conditions,
                &branch_origins,
                else_origin.as_ref(),
                case_token,
                end_token,
            );
        }
        combined.is_block = false;
        return Ok(combined);
    }
    if let Expr::Function(function) = expr
        && let FunctionArguments::List(list) = &function.args
    {
        let name = function
            .name
            .0
            .last()
            .and_then(|part| part.as_ident())
            .map(|ident| ident.value.to_ascii_lowercase());
        match name.as_deref() {
            Some("unnest") => {
                if let [FunctionArg::Unnamed(FunctionArgExpr::Expr(inner))] = list.args.as_slice() {
                    let mut found = origin(binding, inner, sources, outer, ctes, below)?;
                    found.shape = found.shape.element();
                    found.is_block = false;
                    return Ok(found);
                }
            }
            Some("get_field") => {
                if let [FunctionArg::Unnamed(FunctionArgExpr::Expr(inner)), field] =
                    list.args.as_slice()
                    && let Some(member) = arguments::literal_argument(field)
                {
                    let mut found = origin(binding, inner, sources, outer, ctes, below)?;
                    found.shape = found.shape.field(member);
                    found.is_block = false;
                    return Ok(found);
                }
            }
            Some("coalesce") => {
                let mut combined = Origin::default();
                let mut args_origins = Vec::new();
                for arg in &list.args {
                    if let FunctionArg::Unnamed(FunctionArgExpr::Expr(inner)) = arg {
                        let found = origin(binding, inner, sources, outer, ctes, below)?;
                        combined.merge(found.clone());
                        args_origins.push((inner, found));
                    }
                }
                if combined.block == BlockOrigin::None {
                    combined.block = coalesce_block(&args_origins);
                }
                combined.is_block = false;
                return Ok(combined);
            }
            Some("variant") => {
                if let [FunctionArg::Unnamed(FunctionArgExpr::Expr(inner)), pallet, arm, ..] =
                    list.args.as_slice()
                    && let Some(pallet) = arguments::literal_argument(pallet)
                    && let Some(arm) = arguments::literal_argument(arm)
                {
                    let found = origin(binding, inner, sources, outer, ctes, below)?;
                    let OuterShape::Outer(which) = found.shape else {
                        return Ok(Origin {
                            ranges: found.ranges,
                            shape: OuterShape::None,
                            block: found.block,
                            is_block: false,
                        });
                    };
                    let kind = match which {
                        OuterEnum::Call => Kind::Call,
                        OuterEnum::Event => Kind::Event,
                    };
                    let mut shape = OuterShape::None;
                    if let Ok(runs) = binding.statement.variant_runs(
                        kind,
                        pallet,
                        arm,
                        &found.ranges,
                        function,
                    )? {
                        for run in &runs {
                            if let Some(arm) = &run.arm {
                                shape.merge(OuterShape::from_tree(&Tree::Record(
                                    arm.fields.clone(),
                                )));
                            }
                        }
                    }
                    return Ok(Origin {
                        ranges: found.ranges,
                        shape,
                        block: found.block,
                        is_block: false,
                    });
                }
            }
            _ => {}
        }
    }
    let mut ranges = CollectRanges {
        binding,
        sources,
        outer,
        ctes,
        ranges: Ranges::new(),
        depth: below,
        skip: 0,
    };
    match expr.visit(&mut ranges) {
        ControlFlow::Continue(()) => Ok(Origin {
            ranges: ranges.ranges,
            shape: OuterShape::None,
            block: BlockOrigin::None,
            is_block: false,
        }),
        ControlFlow::Break(error) => Err(error),
    }
}

fn case_block(
    operand: &Option<Box<Expr>>,
    conditions: &[CaseWhen],
    branch_origins: &[Origin],
    else_origin: Option<&Origin>,
    case_token: &datafusion::sql::sqlparser::ast::helpers::attached_token::AttachedToken,
    end_token: &datafusion::sql::sqlparser::ast::helpers::attached_token::AttachedToken,
) -> BlockOrigin {
    if !branch_origins
        .iter()
        .chain(else_origin)
        .all(|found| found.is_empty() || found.block.to_expr().is_some())
    {
        return BlockOrigin::None;
    }
    let mapped_conditions: Vec<CaseWhen> = conditions
        .iter()
        .zip(branch_origins)
        .map(|(branch, found)| CaseWhen {
            condition: branch.condition.clone(),
            result: match found.block.to_expr() {
                Some(expr) => expr,
                None => Expr::Value(Value::Null.with_empty_span()),
            },
        })
        .collect();
    let mapped_else = else_origin.map(|found| {
        Box::new(match found.block.to_expr() {
            Some(expr) => expr,
            None => Expr::Value(Value::Null.with_empty_span()),
        })
    });
    BlockOrigin::Expr(Box::new(Expr::Case {
        case_token: case_token.clone(),
        end_token: end_token.clone(),
        operand: operand.clone(),
        conditions: mapped_conditions,
        else_result: mapped_else,
    }))
}

fn coalesce_block(args_origins: &[(&Expr, Origin)]) -> BlockOrigin {
    if args_origins.is_empty()
        || !args_origins
            .iter()
            .all(|(_, found)| found.is_empty() || found.block.to_expr().is_some())
    {
        return BlockOrigin::None;
    }
    let mapped_conditions: Vec<CaseWhen> = args_origins
        .iter()
        .filter_map(|(arg_expr, found)| {
            found.block.to_expr().map(|block| CaseWhen {
                condition: Expr::IsNotNull(Box::new((*arg_expr).clone())),
                result: block,
            })
        })
        .collect();
    if mapped_conditions.is_empty() {
        return BlockOrigin::None;
    }
    BlockOrigin::Expr(Box::new(Expr::Case {
        case_token: datafusion::sql::sqlparser::ast::helpers::attached_token::AttachedToken::empty(
        ),
        end_token: datafusion::sql::sqlparser::ast::helpers::attached_token::AttachedToken::empty(),
        operand: None,
        conditions: mapped_conditions,
        else_result: None,
    }))
}

fn apply_access(shape: &OuterShape, access: &AccessExpr) -> OuterShape {
    match access {
        AccessExpr::Dot(Expr::Identifier(ident)) => shape.field(&ident.value),
        AccessExpr::Subscript(Subscript::Index { index }) => match index {
            Expr::Value(value) => match &value.value {
                Value::SingleQuotedString(name) | Value::DoubleQuotedString(name) => {
                    shape.field(name)
                }
                _ => shape.element(),
            },
            _ => shape.element(),
        },
        AccessExpr::Dot(_) | AccessExpr::Subscript(_) => OuterShape::None,
    }
}

struct CollectRanges<'query, 'prepared> {
    binding: &'query Binding<'prepared>,
    sources: &'query [Relation],
    outer: &'query [Relation],
    ctes: &'query mut Ctes,
    ranges: Ranges,
    depth: Depth,
    skip: usize,
}

impl Visitor for CollectRanges<'_, '_> {
    type Break = DataFusionError;

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<Self::Break> {
        if self.skip != 0 {
            self.skip += 1;
            return ControlFlow::Continue(());
        }
        let Some(below) = self.depth.descend() else { return ControlFlow::Continue(()) };
        if let Some(path) = arguments::column_path(expr, session::STATEMENT) {
            if let Some(found) = resolve(&path, self.sources).or_else(|| resolve(&path, self.outer))
            {
                self.ranges.extend(found.ranges);
            }
            self.skip = 1;
        } else if let Expr::Subquery(query) = expr {
            let outer = if self.sources.is_empty() { self.outer } else { self.sources };
            match self.binding.query_with_outer(query, self.ctes, below, outer) {
                Ok(columns) => {
                    if let Some((_, source)) = columns.first() {
                        self.ranges.extend(source.ranges.iter());
                    }
                    self.skip = 1;
                }
                Err(error) => return ControlFlow::Break(error),
            }
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, _: &Expr) -> ControlFlow<Self::Break> {
        self.skip = self.skip.saturating_sub(1);
        ControlFlow::Continue(())
    }
}

fn resolve(path: &[String], sources: &[Relation]) -> Option<Origin> {
    for split in (0..path.len().min(4)).rev() {
        let Some((qualifier, rest)) = path.split_at_checked(split) else { break };
        let reference = match qualifier {
            [] => None,
            [table] => Some(TableReference::bare(table.as_str())),
            [schema, table] => Some(TableReference::partial(schema.as_str(), table.as_str())),
            [catalog, schema, table] => {
                Some(TableReference::full(catalog.as_str(), schema.as_str(), table.as_str()))
            }
            _ => unreachable!("the prefix has at most three identifiers"),
        };
        let [column, tail @ ..] = rest else { unreachable!("the split leaves the column") };
        if let Some(mut found) = column_origin(reference.as_ref(), column, sources) {
            for segment in tail {
                found.shape = found.shape.field(segment);
                found.is_block = false;
            }
            return Some(found);
        }
    }
    None
}

fn column_origin(
    reference: Option<&TableReference>,
    column: &str,
    sources: &[Relation],
) -> Option<Origin> {
    let mut result: Option<Origin> = None;
    for source in sources {
        if reference.is_some_and(|reference| {
            source.name.as_ref().is_none_or(|name| !name.resolved_eq(reference))
        }) {
            continue;
        }
        for (name, found) in &source.columns {
            if name == column {
                result.get_or_insert_with(Origin::default).merge((**found).clone());
            }
        }
    }
    result
}
