//! Bounds on the block coordinate of individual relation occurrences.
//!
//! A predicate can restrict an input before it is read only when the SQL scope resolves the
//! coordinate and the intervening operators allow the restriction.

use core::ops::{self, RangeInclusive};
use std::borrow::Cow;
use std::collections::BTreeMap;

use datafusion::common::Result;
use datafusion::sql::sqlparser::ast::{
    BinaryOperator, Expr, GroupByExpr, Ident, JoinConstraint, JoinOperator, ObjectName, Query,
    Select, SelectItem, SetExpr, Spanned as _, TableAlias, TableFactor, TableWithJoins,
    WildcardAdditionalOptions,
};
use datafusion::sql::sqlparser::tokenizer::Location;
use shukuzo_kernel::limits::Depth;

use crate::arguments::{
    Arguments, BoundEnd, Call, Source, intersect_block, relation_name, reverse_comparison,
};
use crate::relation::Span;
use crate::session;

#[derive(Default)]
pub(crate) struct Coordinates {
    uses: BTreeMap<Location, usize>,
    counts: BTreeMap<usize, usize>,
    queries: BTreeMap<usize, Output>,
    bounds: Vec<Bound>,
}

struct Origin {
    location: Location,
    definitions: Vec<usize>,
}

pub(crate) struct Bound {
    origin: Origin,
    extent: Extent,
    end: BoundEnd,
}

enum Extent {
    Blocks(RangeInclusive<u32>),
    Times(Box<crate::block::time::Filter>),
}

pub(crate) type Output = Vec<Coordinate>;

struct Input<'sql> {
    owner: Qualifier<'sql>,
    columns: Output,
}

enum Qualifier<'sql> {
    Unnamed,
    Alias(&'sql str),
    Name(&'sql ObjectName),
}

#[derive(Clone)]
pub(crate) struct Coordinate {
    name: Cow<'static, str>,
    position: usize,
    time: bool,
    location: Location,
    definitions: Vec<usize>,
}

const _: () = assert!(size_of::<Bound>() == 64, "a coordinate bound occupies 64 bytes");
const _: () = assert!(size_of::<Input<'_>>() == 48, "a coordinate input occupies 48 bytes");
const _: () = assert!(size_of::<Coordinate>() == 80, "a coordinate occupies 80 bytes");

impl Coordinates {
    pub(crate) fn projection(&self, query: &Query, calls: &[Call]) -> Option<Output> {
        if query.limit_clause.is_some() || query.fetch.is_some() || !query.pipe_operators.is_empty()
        {
            return None;
        }
        let SetExpr::Select(select) = query.body.as_ref() else { return None };
        let [from] = select.from.as_slice() else { return None };
        if !from.joins.is_empty() || !transparent(select) {
            return None;
        }
        let source = self.factor(&from.relation, calls);
        if source.columns.is_empty() {
            return None;
        }
        project(select, source)
    }

    pub(crate) fn is_cte(&self, location: Location) -> bool {
        self.uses.contains_key(&location)
    }

    pub(crate) fn cte(&mut self, location: Location, definition: usize) {
        let _ = self.uses.insert(location, definition);
        *self.counts.entry(definition).or_insert(0) += 1;
    }

    pub(crate) fn define(&mut self, identity: usize, output: Option<Output>, aliases: &[String]) {
        if let Some(mut output) = output {
            if !aliases.is_empty() {
                output.retain_mut(|column| {
                    column.rename(aliases.get(column.position).map(String::as_str))
                });
            }
            if !output.is_empty() {
                let _ = self.queries.insert(identity, output);
            }
        }
    }

    pub(crate) fn include(&mut self, bounds: Vec<Bound>) {
        if self.bounds.is_empty() {
            self.bounds = bounds;
        } else {
            self.bounds.extend(bounds);
        }
    }

    pub(crate) fn apply(&mut self, calls: &mut [Call]) {
        for Bound { origin, extent, end } in core::mem::take(&mut self.bounds) {
            if origin.definitions.iter().any(|id| self.counts.get(id) != Some(&1)) {
                continue;
            }
            let Some(call) =
                calls.iter_mut().find(|call| call.locations.contains(&origin.location))
            else {
                continue;
            };
            match extent {
                Extent::Blocks(blocks) => {
                    call.block_bounds = Some(match &call.block_bounds {
                        Some(previous) => intersect(previous, &blocks),
                        None => blocks,
                    });
                }
                Extent::Times(times) => {
                    call.times = Some(match call.times.take() {
                        Some(mut previous) => {
                            previous.span = previous.span.intersect(times.span);
                            previous.written.push_str(" AND ");
                            previous.written.push_str(&times.written);
                            previous
                        }
                        None => times,
                    });
                    continue;
                }
            }
            if end == BoundEnd::Explicit
                && let Source::Bodies { name: _, end: call_end }
                | Source::Blocks { name: _, end: call_end } = &mut call.source
            {
                *call_end = end;
            }
        }
    }

    /// The CTE definition each authored relation name resolves to.
    pub(crate) fn into_ctes(self) -> BTreeMap<Location, usize> {
        self.uses
    }

    fn factor<'sql>(&self, factor: &'sql TableFactor, calls: &[Call]) -> Input<'sql> {
        let empty = Vec::new();
        if let TableFactor::Derived { lateral: false, subquery, alias, sample: None } = factor {
            let identity = core::ptr::from_ref::<Query>(subquery.as_ref()).addr();
            let columns = self.queries.get(&identity).cloned().unwrap_or(empty);
            return Input { owner: Qualifier::Unnamed, columns }.alias(alias.as_ref());
        }
        let Some((name, alias)) = relation_name(factor) else {
            return Input { owner: Qualifier::Unnamed, columns: empty };
        };
        let location = name.span().start;
        let columns = if let Some(definition) = self.uses.get(&location) {
            let mut columns = self.queries.get(definition).cloned().unwrap_or(empty);
            for column in &mut columns {
                column.definitions.push(*definition);
            }
            columns
        } else {
            direct(location, calls)
        };
        Input { owner: Qualifier::Name(name), columns }.alias(alias)
    }
}

impl<'sql> Input<'sql> {
    fn alias(mut self, alias: Option<&'sql TableAlias>) -> Self {
        let Some(alias) = alias else { return self };
        self.owner = Qualifier::Alias(alias.name.value.as_str());
        if !alias.columns.is_empty() {
            self.columns.retain_mut(|column| {
                column.rename(
                    alias
                        .columns
                        .get(column.position)
                        .map(|definition| definition.name.value.as_str()),
                )
            });
        }
        self
    }
}

fn direct(location: Location, calls: &[Call]) -> Output {
    let Some(call) = calls.iter().find(|call| call.locations.contains(&location)) else {
        return Vec::new();
    };
    let Some(key) = coordinate_name(call) else { return Vec::new() };
    // Storage keys precede the write block. Their arity is known only at declaration.
    let (number, time) = match &call.source {
        Source::Point { name: _, block: _ } => (usize::MAX, usize::MAX),
        Source::Function { name, values: _ }
            if name == "table_changes" || name == "table_versions" =>
        {
            (usize::MAX, usize::MAX)
        }
        Source::Blocks { name: _, end: _ } => (0, 7),
        Source::Bodies { name: _, end: _ } | Source::Function { name: _, values: _ } => (0, 1),
    };
    [(key, number), ("timestamp", time)]
        .into_iter()
        .map(|(name, position)| Coordinate {
            name: Cow::Borrowed(name),
            position,
            time: name == "timestamp",
            location,
            definitions: Vec::new(),
        })
        .collect()
}

fn coordinate_name(call: &Call) -> Option<&'static str> {
    match &call.source {
        Source::Bodies { name: _, end: _ } | Source::Point { name: _, block: _ } => Some("block"),
        Source::Blocks { name: _, end: _ } => Some("number"),
        Source::Function { name, values: _ }
            if matches!(
                name.as_str(),
                "runtime_call"
                    | "view_function"
                    | "table_changes"
                    | "index"
                    | "events"
                    | "table_versions"
            ) =>
        {
            Some("block")
        }
        Source::Function { name: _, values: _ } => None,
    }
}

pub(crate) fn coordinate_bounds(arguments: &Arguments<'_>, select: &Select) -> Result<Vec<Bound>> {
    if !arguments.calls.iter().any(|call| coordinate_name(call).is_some()) {
        return Ok(Vec::new());
    }
    let mut bounds = Vec::new();
    let mut inputs = Vec::new();
    for from in &select.from {
        joined(arguments, from, session::STATEMENT, &mut inputs, &mut bounds)?;
    }
    if let Some(where_clause) = &select.selection {
        coordinate_filter(arguments, where_clause, &inputs, 0..=usize::MAX, &mut bounds)?;
    }
    Ok(bounds)
}

fn joined<'sql>(
    arguments: &Arguments<'_>,
    from: &'sql TableWithJoins,
    depth: Depth,
    inputs: &mut Vec<Input<'sql>>,
    bounds: &mut Vec<Bound>,
) -> Result<()> {
    let first = inputs.len();
    coordinate_sources(arguments, &from.relation, depth, inputs, bounds)?;
    for join in &from.joins {
        let right = inputs.len() - first;
        coordinate_sources(arguments, &join.relation, depth, inputs, bounds)?;
        if let Some((filter, sides)) = join_filter(&join.join_operator, right) {
            // reason: each join sees only the sources of its own FROM group.
            let group = inputs.get(first..).expect("FROM sources are appended during the walk");
            coordinate_filter(arguments, filter, group, sides, bounds)?;
        }
    }
    Ok(())
}

fn coordinate_sources<'sql>(
    arguments: &Arguments<'_>,
    factor: &'sql TableFactor,
    depth: Depth,
    inputs: &mut Vec<Input<'sql>>,
    bounds: &mut Vec<Bound>,
) -> Result<()> {
    let Some(below) = depth.descend() else {
        inputs.push(Input { owner: Qualifier::Unnamed, columns: Vec::new() });
        return Ok(());
    };
    let TableFactor::NestedJoin { table_with_joins, alias } = factor else {
        inputs.push(arguments.coordinates.factor(factor, &arguments.calls));
        return Ok(());
    };
    let first = inputs.len();
    joined(arguments, table_with_joins, below, inputs, bounds)?;
    if let Some(alias) = alias {
        let mut columns = Vec::new();
        if alias.columns.is_empty() {
            for input in inputs.iter_mut().skip(first) {
                columns.append(&mut input.columns);
            }
        }
        inputs.truncate(first);
        inputs.push(Input { owner: Qualifier::Alias(alias.name.value.as_str()), columns });
    }
    Ok(())
}

fn coordinate_filter(
    arguments: &Arguments<'_>,
    filter: &Expr,
    inputs: &[Input<'_>],
    sides: RangeInclusive<usize>,
    bounds: &mut Vec<Bound>,
) -> Result<()> {
    let mut clauses = vec![filter];
    while let Some(clause) = clauses.pop() {
        #[expect(
            clippy::wildcard_enum_match_arm,
            reason = "only conjunctive coordinate comparisons constrain input coverage"
        )]
        match clause {
            Expr::Nested(inner) => clauses.push(inner),
            Expr::BinaryOp { left, op: BinaryOperator::And, right } => {
                clauses.extend([left.as_ref(), right.as_ref()]);
            }
            _ => bounds.extend(constraint(arguments, clause, inputs, &sides)?),
        }
    }
    Ok(())
}

fn constraint(
    arguments: &Arguments<'_>,
    clause: &Expr,
    inputs: &[Input<'_>],
    sides: &RangeInclusive<usize>,
) -> Result<Option<Bound>> {
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only exact coordinate comparisons constrain the input"
    )]
    match clause {
        Expr::Between { expr, negated: false, low, high } => {
            let Some(column) = locate(expr, inputs, sides) else { return Ok(None) };
            if column.time {
                let (Some(first), Some(last)) =
                    (instant(arguments, low)?, instant(arguments, high)?)
                else {
                    return Ok(None);
                };
                return Ok(Some(column.timed(
                    clause,
                    Span { low: ops::Bound::Included(first), high: ops::Bound::Included(last) },
                    BoundEnd::Explicit,
                )));
            }
            let first = arguments.bound(low)?;
            let last = arguments.bound(high)?;
            if first.is_some() || last.is_some() {
                return Ok(Some(column.bound(
                    first.unwrap_or(0)..=last.unwrap_or(u32::MAX),
                    if last.is_some() { BoundEnd::Explicit } else { BoundEnd::Implicit },
                )));
            }
        }
        Expr::BinaryOp { left, op, right } if ordered(op) => {
            let (column, constant, operator) = if let Some(column) = locate(left, inputs, sides) {
                (column, right, op.clone())
            } else if let Some(column) = locate(right, inputs, sides) {
                (column, left, reverse_comparison(op))
            } else {
                return Ok(None);
            };
            if column.time {
                let Some(time) = instant(arguments, constant)? else { return Ok(None) };
                let (low, high) = match operator {
                    BinaryOperator::Eq => (ops::Bound::Included(time), ops::Bound::Included(time)),
                    BinaryOperator::Gt => (ops::Bound::Excluded(time), ops::Bound::Unbounded),
                    BinaryOperator::GtEq => (ops::Bound::Included(time), ops::Bound::Unbounded),
                    BinaryOperator::Lt => (ops::Bound::Unbounded, ops::Bound::Excluded(time)),
                    BinaryOperator::LtEq => (ops::Bound::Unbounded, ops::Bound::Included(time)),
                    _ => unreachable!("ordered comparisons only"),
                };
                return Ok(Some(column.timed(clause, Span { low, high }, upper(&operator))));
            }
            if let Some(value) = arguments.bound(constant)? {
                return Ok(Some(
                    column.bound(intersect_block(0..=u32::MAX, &operator, value), upper(&operator)),
                ));
            }
        }
        _ => {}
    }
    Ok(None)
}

fn literal(value: &Expr) -> bool {
    matches!(value, Expr::Value(_) | Expr::TypedString(_))
}

fn instant(arguments: &Arguments<'_>, expression: &Expr) -> Result<Option<i128>> {
    let conversion = matches!(expression, Expr::Function(function)
        if crate::arguments::scalar_args(function).is_some_and(|args| matches!(args.as_slice(), [Expr::Value(_)])));
    let cast = matches!(expression, Expr::Cast { kind: _, expr, data_type: _, array: _, format: _ } if literal(expr));
    if !conversion && !literal(expression) && !cast {
        return Ok(None);
    }
    Ok(crate::arguments::time_value(&arguments.scalar(expression)?))
}

impl Coordinate {
    fn rename(&mut self, name: Option<&str>) -> bool {
        let Some(name) = name else { return false };
        if self.name != name {
            let owned = self.name.to_mut();
            owned.clear();
            owned.push_str(name);
        }
        true
    }

    fn bound(&self, blocks: RangeInclusive<u32>, end: BoundEnd) -> Bound {
        Bound {
            origin: Origin { location: self.location, definitions: self.definitions.clone() },
            extent: Extent::Blocks(blocks),
            end,
        }
    }

    fn timed(&self, clause: &Expr, span: Span<i128>, end: BoundEnd) -> Bound {
        Bound {
            origin: Origin { location: self.location, definitions: self.definitions.clone() },
            extent: Extent::Times(Box::new(crate::block::time::Filter {
                span,
                written: format!("{clause}"),
            })),
            end,
        }
    }
}

fn locate<'input>(
    expression: &Expr,
    inputs: &'input [Input<'_>],
    sides: &RangeInclusive<usize>,
) -> Option<&'input Coordinate> {
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only direct field references bind a coordinate"
    )]
    let parts = match expression {
        Expr::Identifier(ident) => core::slice::from_ref(ident),
        Expr::CompoundIdentifier(parts) => parts.as_slice(),
        _ => return None,
    };
    let (column, qualifier) = parts.split_last()?;
    if qualifier.is_empty() && inputs.len() != 1 {
        return None;
    }
    let mut matching = inputs
        .iter()
        .enumerate()
        .filter(|(_, source)| source.owner.matches(qualifier))
        .flat_map(|(position, source)| {
            source.columns.iter().map(move |coordinate| (position, coordinate))
        })
        .filter(|(_, coordinate)| coordinate.name == column.value);
    let (position, coordinate) = matching.next()?;
    if sides.contains(&position) && matching.next().is_none() { Some(coordinate) } else { None }
}

impl Qualifier<'_> {
    fn matches(&self, written: &[Ident]) -> bool {
        if written.is_empty() {
            return true;
        }
        match self {
            Self::Unnamed => false,
            Self::Alias(alias) => matches!(written, [ident] if ident.value == *alias),
            Self::Name(name) => {
                let Some(offset) = name.0.len().checked_sub(written.len()) else { return false };
                let Some(suffix) = name.0.get(offset..) else { return false };
                // reason: the suffix has the exact length of the authored qualifier.
                suffix.iter().zip(written).all(|(part, ident)| {
                    part.as_ident().is_some_and(|part| part.value == ident.value)
                })
            }
        }
    }
}

fn ordered(operator: &BinaryOperator) -> bool {
    matches!(
        operator,
        BinaryOperator::Eq
            | BinaryOperator::Gt
            | BinaryOperator::GtEq
            | BinaryOperator::Lt
            | BinaryOperator::LtEq
    )
}

fn upper(operator: &BinaryOperator) -> BoundEnd {
    if matches!(operator, BinaryOperator::Eq | BinaryOperator::Lt | BinaryOperator::LtEq) {
        BoundEnd::Explicit
    } else {
        BoundEnd::Implicit
    }
}

fn intersect(left: &RangeInclusive<u32>, right: &RangeInclusive<u32>) -> RangeInclusive<u32> {
    *left.start().max(right.start())..=*left.end().min(right.end())
}

pub(crate) fn transparent(select: &Select) -> bool {
    if select.top.is_some() || select.qualify.is_some() || !select.lateral_views.is_empty() {
        return false;
    }
    if select.having.is_some() || select.distinct.is_some() || !select.connect_by.is_empty() {
        return false;
    }
    matches!(&select.group_by, GroupByExpr::Expressions(groups, modifiers) if groups.is_empty() && modifiers.is_empty())
}

fn plain_wildcard(options: &WildcardAdditionalOptions) -> bool {
    let WildcardAdditionalOptions {
        wildcard_token: _,
        opt_ilike,
        opt_exclude,
        opt_except,
        opt_replace,
        opt_rename,
        opt_alias,
    } = options;
    let included = opt_ilike.is_none() && opt_exclude.is_none() && opt_except.is_none();
    let renamed = opt_replace.is_some() || opt_rename.is_some() || opt_alias.is_some();
    included && !renamed
}

fn project(select: &Select, source: Input<'_>) -> Option<Output> {
    if let [SelectItem::Wildcard(options)] = select.projection.as_slice()
        && plain_wildcard(options)
    {
        return Some(source.columns);
    }
    let mut coordinates = Vec::new();
    for (position, item) in select.projection.iter().enumerate() {
        let (expression, alias) = match item {
            SelectItem::UnnamedExpr(expression) => (expression, None),
            SelectItem::ExprWithAlias { expr, alias } => (expr, Some(alias)),
            SelectItem::ExprWithAliases { expr: _, aliases: _ }
            | SelectItem::Wildcard(_)
            | SelectItem::QualifiedWildcard(_, _) => return None,
        };
        if !matches!(expression, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
            return None;
        }
        let Some(column) = locate(expression, core::slice::from_ref(&source), &(0..=0)) else {
            continue;
        };
        let mut column = column.clone();
        if let Some(alias) = alias {
            let _ = column.rename(Some(&alias.value));
        }
        column.position = position;
        coordinates.push(column);
    }
    Some(coordinates)
}

fn join_filter(operator: &JoinOperator, right: usize) -> Option<(&Expr, RangeInclusive<usize>)> {
    #[expect(clippy::wildcard_enum_match_arm, reason = "only these join forms propagate ON bounds")]
    match operator {
        JoinOperator::Join(JoinConstraint::On(expr))
        | JoinOperator::Inner(JoinConstraint::On(expr)) => Some((expr, 0..=usize::MAX)),
        JoinOperator::Left(JoinConstraint::On(expr))
        | JoinOperator::LeftOuter(JoinConstraint::On(expr)) => Some((expr, right..=usize::MAX)),
        JoinOperator::Right(JoinConstraint::On(expr))
        | JoinOperator::RightOuter(JoinConstraint::On(expr)) => {
            Some((expr, 0..=right.checked_sub(1)?))
        }
        _ => None,
    }
}
