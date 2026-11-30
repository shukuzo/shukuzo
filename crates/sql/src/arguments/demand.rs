//! Projected fields of a single table function can inherit the members their consumer reads.

use crate::arguments::{
    Arguments, ColumnNames, Columns, column_path, qualifier, select_sources, table_function,
};
use crate::session::Depth;
use datafusion::sql::sqlparser::ast::{
    Query, Select, SelectItem, SetExpr, Spanned as _, TableAlias, TableFactor, Visit as _,
};
use std::collections::BTreeSet;

pub(crate) fn projected_demand(arguments: &mut Arguments<'_>, query: &Query) {
    let SetExpr::Select(select) = query.body.as_ref() else { return };
    if !select_sources(select).any(|source| {
        matches!(
            source,
            TableFactor::Derived { alias: Some(_), lateral: _, subquery: _, sample: _ }
        )
    }) {
        return;
    }
    let sources: Vec<_> = select_sources(select).filter_map(qualifier).collect();
    let written = Columns::read(select);
    let mut ordered = ColumnNames::default();
    let _ = query.order_by.visit(&mut ordered);
    for factor in select_sources(select) {
        let TableFactor::Derived { lateral: false, subquery, alias: Some(alias), sample: None } =
            factor
        else {
            continue;
        };
        let owner = Some(alias.name.value.as_str());
        let Columns { paths: Some(mut outer), aliases: _ } =
            written.source(select, owner, &sources, core::convert::identity)
        else {
            continue;
        };
        outer.extend(ordered.paths.iter().cloned());
        apply_projected(arguments, subquery, alias, &outer);
    }
}

fn apply_projected(
    arguments: &mut Arguments<'_>,
    query: &Query,
    alias: &TableAlias,
    outer: &BTreeSet<Vec<String>>,
) {
    let Some(inner) = projected(query, alias) else { return };
    let [from] = inner.from.as_slice() else { return };
    let Some((source_name, _, provider_alias)) = table_function(&from.relation) else { return };
    if provider_alias.is_some_and(|provider| !provider.columns.is_empty()) {
        return;
    }
    let Some(call) =
        arguments.calls.iter_mut().find(|call| call.locations.contains(&source_name.span().start))
    else {
        return;
    };
    let Some(used) = &mut call.columns.paths else { return };
    let projections: Vec<_> = inner.projection.iter().filter_map(projected_alias).collect();
    for (name, source) in &projections {
        let copies = projections.iter().filter(|(_, found)| found == source).count();
        if copies != 1 || exposed_without_alias(inner, source) {
            continue;
        }
        let Some(paths) = member_demand(outer, name, alias.name.value.as_str()) else { continue };
        if used.remove(source) {
            used.extend(paths.into_iter().map(|path| source.iter().chain(path).cloned().collect()));
        }
    }
}

fn projected<'query>(query: &'query Query, alias: &TableAlias) -> Option<&'query Select> {
    if !alias.columns.is_empty() || query.with.is_some() || query.order_by.is_some() {
        return None;
    }
    let SetExpr::Select(select) = query.body.as_ref() else { return None };
    let [from] = select.from.as_slice() else { return None };
    if !from.joins.is_empty()
        || select.selection.is_some()
        || !super::coordinates::transparent(select)
    {
        return None;
    }
    if select.projection.iter().all(|item| match item {
        SelectItem::ExprWithAlias { expr, alias: _ } | SelectItem::UnnamedExpr(expr) => {
            column_path(expr, Depth::ROOT).is_some()
        }
        SelectItem::ExprWithAliases { expr: _, aliases: _ }
        | SelectItem::Wildcard(_)
        | SelectItem::QualifiedWildcard(_, _) => false,
    }) {
        Some(select)
    } else {
        None
    }
}

fn projected_alias(item: &SelectItem) -> Option<(&str, Vec<String>)> {
    let SelectItem::ExprWithAlias { expr, alias } = item else { return None };
    Some((alias.value.as_str(), column_path(expr, Depth::ROOT)?))
}

fn exposed_without_alias(select: &Select, source: &[String]) -> bool {
    for item in &select.projection {
        if let SelectItem::UnnamedExpr(expr) = item
            && column_path(expr, Depth::ROOT).as_deref() == Some(source)
        {
            return true;
        }
    }
    false
}

fn member_demand<'query>(
    outer: &'query BTreeSet<Vec<String>>,
    column: &str,
    relation: &str,
) -> Option<Vec<&'query [String]>> {
    let mut members = Vec::new();
    for path in outer {
        let Some((first, rest)) = path.split_first() else { continue };
        let selected = if first == relation { rest } else { path.as_slice() };
        let Some((name, member)) = selected.split_first() else { continue };
        if name == column {
            if member.is_empty() {
                return None;
            }
            members.push(member);
        }
    }
    if members.is_empty() { None } else { Some(members) }
}
