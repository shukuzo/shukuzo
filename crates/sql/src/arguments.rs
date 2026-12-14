use crate::call::Executor;
use crate::session::Depth;
use arrow::array::ArrayRef;
use arrow::datatypes::{DataType, Field, Fields};
use datafusion::common::metadata::ScalarAndMetadata;
use datafusion::common::tree_node::{Transformed, TreeNode as _};
use datafusion::common::{
    DFSchema, DataFusionError, ParamValues, Result, ScalarValue, TableReference,
};
use datafusion::execution::SessionState;
use datafusion::logical_expr::Expr;
use datafusion::logical_expr::simplify::SimplifyContext;
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use datafusion::sql::planner::object_name_to_table_reference;
use datafusion::sql::sqlparser::ast::{
    self, BinaryOperator, ExprWithAlias, FunctionArg, FunctionArgExpr, FunctionArgOperator,
    ObjectName, Select, Spanned as _, TableAlias, TableFactor, TableVersion, Value, ValueWithSpan,
    Visit as _,
};
use datafusion::sql::sqlparser::tokenizer::Location;

use core::ops::{ControlFlow, RangeInclusive};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

mod coordinates;
mod demand;

/// A parameter of a function and the type the catalogue prints for it.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Parameter {
    pub name: &'static str,
    pub kind: &'static str,
    /// Whether it takes any number of values.
    pub variadic: bool,
}

const fn parameter(name: &'static str, kind: &'static str) -> Parameter {
    Parameter { name, kind, variadic: false }
}

/// A function of the node: what a statement may write and what the catalogue says of it.
#[derive(Debug)]
pub(crate) struct Function {
    pub name: &'static str,
    /// The parameters that only a position gives.
    pub positional: &'static [Parameter],
    /// The parameters a call may also give by name.
    pub named: &'static [Parameter],
    pub text: &'static str,
    pub example: &'static str,
}

const TEXT: &str = "Utf8";
const BLOCK: &str = "UInt32";
const ANY: &str = "Any";

/// The table functions of every session.
const FUNCTIONS: [Function; 4] = [
    Function {
        name: "table_changes",
        positional: &[],
        named: &[
            parameter("source", TEXT),
            parameter("block_start", BLOCK),
            parameter("block_end", BLOCK),
        ],
        text: "One row per block that changed a key of one storage entry, with the key parts and the typed value; a delete has a NULL value. Both bounds are inclusive, and without block_end the range ends at the session block.",
        example: "table_changes('SubtensorModule.SubnetTAO', 8870576, 8870703)",
    },
    Function {
        name: "table_versions",
        positional: &[],
        named: &[parameter("source", TEXT)],
        text: "One key of one storage entry at each block that a join on its version column names: the entry's columns and version, the block read.",
        example: "table_versions('SubtensorModule.SubnetTAO')",
    },
    Function {
        name: "events",
        positional: &[],
        named: &INDEXED,
        text: "The events that name a value of an indexed key type, an account above all. Both bounds are inclusive, and without them the read runs from genesis through the session block.",
        example: "events('sp_core::crypto::AccountId32', from_ss58('5Fqix3QXjRowD7zJnJTWHpTkkDqvvQZAy6tS4gbmPxzGczaV'), 8870576, 8870703)",
    },
    Function {
        name: "index",
        positional: &[],
        named: &INDEXED,
        text: "Each creation and removal of a storage key that holds a value of an indexed key type, an account above all. Both bounds are inclusive, and without them the read runs from genesis through the session block.",
        example: "index('sp_core::crypto::AccountId32', from_ss58('5Fqix3QXjRowD7zJnJTWHpTkkDqvvQZAy6tS4gbmPxzGczaV'), 8870576, 8870703)",
    },
];

const INDEXED: [Parameter; 4] = [
    parameter("type_path", TEXT),
    parameter("value", ANY),
    parameter("block_start", BLOCK),
    parameter("block_end", BLOCK),
];

/// The table functions that execute through the client's executor.
const CALLS: [Function; 2] = [
    Function {
        name: "runtime_call",
        positional: &[parameter("api", TEXT), parameter("method", TEXT), CALL_ARGUMENTS],
        named: &CALL_BLOCKS,
        text: "Calls a method of a runtime API and returns block, timestamp and its typed value: at the session block, at block => n or timestamp => t, or at every block from block_start through block_end, both inclusive.",
        example: "runtime_call('SubnetInfoRuntimeApi', 'get_dynamic_info', 13, block => 8870600)",
    },
    Function {
        name: "view_function",
        positional: &[parameter("pallet", TEXT), parameter("name", TEXT), CALL_ARGUMENTS],
        named: &CALL_BLOCKS,
        text: "Calls a view function of a pallet and returns block, timestamp and its typed value: at the session block, at block => n or timestamp => t, or at every block from block_start through block_end, both inclusive.",
        example: "view_function('Proxy', 'is_superset', 'NonTransfer', 'Staking')",
    },
];

const CALL_ARGUMENTS: Parameter = Parameter { name: "arguments", kind: ANY, variadic: true };

const CALL_BLOCKS: [Parameter; 4] = [
    parameter("block", BLOCK),
    parameter("block_start", BLOCK),
    parameter("block_end", BLOCK),
    parameter("timestamp", "Timestamp"),
];

/// The node's scalar functions, which the engine binds and the catalogue describes.
const SCALARS: [Function; 3] = [
    Function {
        name: "ss58",
        positional: &[parameter("account", "FixedSizeBinary(32)")],
        named: &[],
        text: "The SS58 address of a 32-byte account id, in the chain's address format.",
        example: "ss58(signed_account)",
    },
    Function {
        name: "from_ss58",
        positional: &[parameter("address", TEXT)],
        named: &[],
        text: "The 32-byte account id of an SS58 address.",
        example: "from_ss58('5FHxxe8ZKYaNmGcSLdG5ekxXeZDhQnk9cbpHdsJW8RunGpSs')",
    },
    Function {
        name: "variant",
        positional: &[parameter("value", ANY), parameter("pallet", TEXT), parameter("name", TEXT)],
        named: &[],
        text: "One variant of a call or event value as a struct of its members, NULL for a row of another variant.",
        example: "variant(event, 'TransactionPayment', 'TransactionFeePaid')",
    },
];

/// The functions a session with `executor` executes in the runtime: `runtime_call` and
/// `view_function` only when it has one, so without it they keep `DataFusion`'s lookup error.
pub(crate) fn executed(executor: Option<&Arc<Executor>>) -> &'static [Function] {
    if executor.is_some() { &CALLS } else { &[] }
}

/// The table functions of a session with `executor`.
pub(crate) fn functions(
    executor: Option<&Arc<Executor>>,
) -> impl Iterator<Item = &'static Function> {
    FUNCTIONS.iter().chain(executed(executor))
}

/// Every function the catalogue describes for a session, `executed` being those it executes
/// in the runtime.
pub(crate) fn described(executed: &'static [Function]) -> impl Iterator<Item = &'static Function> {
    FUNCTIONS.iter().chain(executed).chain(SCALARS.iter())
}

type Clock<'call> = dyn Fn() -> Result<Arc<shukuzo_store::Clock>> + Sync + 'call;

/// Binds authored table-function calls before any source is chosen.
pub(crate) struct Arguments<'call> {
    clock: &'call Clock<'call>,
    state: &'call SessionState,
    executor: Option<&'call Arc<Executor>>,
    values: &'call ParamValues,
    parameters: HashMap<String, ScalarAndMetadata>,
    calls: Calls,
    head: u32,
    coordinates: coordinates::Coordinates,
    variants: Variants,
    projected_variants: BTreeMap<Location, Vec<String>>,
}

pub(crate) type Calls = Vec<Call>;

#[derive(Default)]
pub(crate) struct Bindings {
    pub calls: Calls,
    pub parameters: HashMap<String, ScalarAndMetadata>,
    pub points_by_location: BTreeSet<TableReference>,
    pub variants: Variants,
}

/// The member paths requested from each named variant in the authored statement, with the CTE
/// definition each relation name resolves to.
#[derive(Default)]
pub(crate) struct Variants {
    members: BTreeMap<Location, VariantUse>,
    ctes: BTreeMap<Location, usize>,
}

pub(crate) struct VariantUse {
    pub path: Option<Vec<String>>,
}

impl Variants {
    pub(crate) fn used(&self) -> bool {
        !self.members.is_empty()
    }

    pub(crate) fn take(&mut self, location: Location) -> Option<VariantUse> {
        self.members.remove(&location)
    }

    pub(crate) fn cte(&self, location: Location) -> Option<usize> {
        self.ctes.get(&location).copied()
    }
}

pub(crate) struct Call {
    pub locations: Vec<Location>,
    pub source: Source,
    pub events: Option<Box<str>>,
    pub keys: Vec<(usize, ScalarValue)>,
    pub signer: Option<ScalarValue>,
    pub columns: Columns,
    pub block_bounds: Option<RangeInclusive<u32>>,
    pub times: Option<Box<crate::block::time::Filter>>,
}

impl Call {
    fn same_binding(&self, other: &Self) -> bool {
        let hints = self.keys == other.keys && self.signer == other.signer;
        let range = self.block_bounds == other.block_bounds && self.times == other.times;
        let source = self.source == other.source && self.columns.aliases == other.columns.aliases;
        source && hints && range
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum BoundEnd {
    Implicit,
    Explicit,
}

#[derive(PartialEq)]
pub(crate) enum Source {
    Function { name: String, values: Vec<ScalarValue> },
    Point { name: TableReference, block: Option<u32> },
    Bodies { name: TableReference, end: BoundEnd },
    Blocks { name: TableReference, end: BoundEnd },
}

/// Column names used in the source's written SELECT and its ordering.
#[derive(Clone, Default, PartialEq, Eq)]
pub(crate) struct Columns {
    paths: Option<BTreeSet<Vec<String>>>,
    aliases: Vec<String>,
}

impl Columns {
    /// Whether the statement can read this column.
    pub(crate) fn uses(&self, column: &str) -> bool {
        self.paths
            .as_ref()
            .is_none_or(|named| named.iter().any(|path| path.iter().any(|part| part == column)))
    }

    pub(crate) fn paths(&self, column: &str) -> Vec<Vec<String>> {
        let Some(named) = &self.paths else { return Vec::new() };
        let mut paths = Vec::new();
        for path in named {
            if let Some(position) = path.iter().position(|part| part == column)
                && let Some(members) = path.get(position + 1..)
            {
                paths.push(Vec::from(members));
            }
        }
        paths
    }

    /// Whether the source reads this top-level column.
    pub(crate) fn uses_root(&self, column: &str) -> bool {
        self.paths.as_ref().is_none_or(|paths| {
            paths.iter().any(|path| path.first().is_some_and(|name| name == column))
        })
    }

    pub(crate) fn root_paths(&self, column: &str) -> Vec<Vec<String>> {
        let Some(paths) = &self.paths else { return Vec::new() };
        let mut selected = Vec::new();
        for path in paths {
            if let Some((name, members)) = path.split_first()
                && name == column
            {
                selected.push(Vec::from(members));
            }
        }
        selected
    }

    pub(crate) const fn alias_count(&self) -> usize {
        self.aliases.len()
    }

    pub(crate) fn uses_time(&self, position: usize) -> bool {
        let root = self.aliases.get(position).map(String::as_str).unwrap_or("timestamp");
        self.uses_root(root)
    }

    fn include(&mut self, other: Self) {
        let Some(other) = other.paths else {
            self.paths = None;
            return;
        };
        if let Some(used) = &mut self.paths {
            used.extend(other);
        }
    }

    fn read(select: &Select) -> Self {
        if select.projection.iter().any(|item| matches!(item, ast::SelectItem::Wildcard(_))) {
            return Self::default();
        }
        let mut named = ColumnNames::default();
        let _ = select.visit(&mut named);
        Self { paths: Some(named.paths), aliases: Vec::new() }
    }

    fn source(
        &self,
        select: &Select,
        owner: Option<&str>,
        sources: &[&str],
        canonical: impl FnMut(Vec<String>) -> Vec<String>,
    ) -> Self {
        let Some(paths) = &self.paths else { return Self::default() };
        for item in &select.projection {
            let ast::SelectItem::QualifiedWildcard(kind, _) = item else { continue };
            match kind {
                ast::SelectItemQualifiedWildcardKind::ObjectName(name) => {
                    let last = name.0.last().and_then(ast::ObjectNamePart::as_ident);
                    if last.is_none_or(|last| {
                        owner == Some(last.value.as_str())
                            || !sources.contains(&last.value.as_str())
                    }) {
                        return Self::default();
                    }
                }
                ast::SelectItemQualifiedWildcardKind::Expr(_) => return Self::default(),
            }
        }
        let named = paths
            .iter()
            .filter(|path| belongs(path, owner, sources))
            .cloned()
            .map(canonical)
            .collect();
        Self { paths: Some(named), aliases: Vec::new() }
    }
}

pub(crate) const EXTRINSIC_COLUMNS: [&str; 13] = [
    "block",
    "timestamp",
    "index",
    "preamble",
    "address",
    "signature",
    "call",
    "extensions",
    "signed_account",
    "success",
    "error",
    "fee",
    "tip",
];

fn source_path(
    path: Vec<String>,
    source: &Source,
    alias: Option<&TableAlias>,
    catalog: &datafusion::common::config::CatalogOptions,
) -> Vec<String> {
    let (db, namespace, relation) = match source {
        Source::Blocks { name, end: _ }
        | Source::Point { name, block: _ }
        | Source::Bodies { name, end: _ } => (name.catalog(), name.schema(), name.table()),
        Source::Function { name, values: _ } => (None, None, name.as_str()),
    };
    let prefix = match (alias, path.as_slice()) {
        (Some(alias), [first, _, ..]) if *first == alias.name.value => 1,
        (None, [first, schema, name, _, ..])
            if first == db.unwrap_or(&catalog.default_catalog)
                && schema == namespace.unwrap_or(&catalog.default_schema)
                && name == relation =>
        {
            3
        }
        (None, [schema, name, _, ..])
            if schema == namespace.unwrap_or(&catalog.default_schema) && name == relation =>
        {
            2
        }
        (None, [name, _, ..]) if name == relation => 1,
        _ => 0,
    };
    let mut path = if prefix == 0 { path } else { path.into_iter().skip(prefix).collect() };
    if let Some(alias) = alias
        && let Some(first) = path.first_mut()
        && let Some(at) = alias.columns.iter().position(|column| column.name.value == *first)
    {
        match source {
            Source::Blocks { name: _, end: _ } => {
                if let Some(field) = crate::block::fields().fields().get(at) {
                    first.clone_from(field.name());
                }
            }
            Source::Bodies { name, end: _ } if name.table() == "extrinsics" => {
                if let Some(native) = EXTRINSIC_COLUMNS.get(at) {
                    first.clear();
                    first.push_str(native);
                }
            }
            Source::Bodies { name: _, end: _ }
            | Source::Function { name: _, values: _ }
            | Source::Point { name: _, block: _ } => {}
        }
    }
    path
}

fn belongs(path: &[String], owner: Option<&str>, sources: &[&str]) -> bool {
    let [first, _, ..] = path else { return true };
    owner == Some(first.as_str()) || !sources.contains(&first.as_str())
}

#[derive(Default)]
struct ColumnNames {
    paths: BTreeSet<Vec<String>>,
    nested: usize,
}

impl ast::Visitor for ColumnNames {
    type Break = core::convert::Infallible;

    fn pre_visit_expr(&mut self, expression: &ast::Expr) -> ControlFlow<Self::Break> {
        if self.nested != 0 {
            self.nested += 1;
        } else if let Some(path) = column_path(expression, Depth::ROOT) {
            let _ = self.paths.insert(path);
            self.nested = 1;
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, _: &ast::Expr) -> ControlFlow<Self::Break> {
        self.nested = self.nested.saturating_sub(1);
        ControlFlow::Continue(())
    }
}

pub(crate) fn time_value(value: &ScalarValue) -> Option<i128> {
    if let ScalarValue::Utf8(Some(text))
    | ScalarValue::LargeUtf8(Some(text))
    | ScalarValue::Utf8View(Some(text)) = value
    {
        let time = match text.parse::<chrono::NaiveDate>() {
            Ok(date) => date.and_time(chrono::NaiveTime::MIN).and_utc(),
            Err(_) => chrono::DateTime::parse_from_rfc3339(text).ok()?.to_utc(),
        };
        return Some(
            i128::from(time.timestamp()) * 1_000_000_000
                + i128::from(time.timestamp_subsec_nanos()),
        );
    }
    crate::block::time::instant(value)
}

fn invalid_time_version(expression: &ast::Expr) -> DataFusionError {
    DataFusionError::External(Box::new(crate::error::SqlError::MalformedTime {
        written: format!("{expression}"),
    }))
}

pub(crate) fn column_path(expression: &ast::Expr, depth: Depth) -> Option<Vec<String>> {
    let below = depth.descend()?;
    #[expect(clippy::wildcard_enum_match_arm, reason = "only authored field paths are recognised")]
    match expression {
        ast::Expr::Identifier(name) => Some(vec![name.value.clone()]),
        ast::Expr::CompoundIdentifier(names) => {
            Some(names.iter().map(|name| name.value.clone()).collect())
        }
        ast::Expr::Nested(inner) => column_path(inner, below),
        ast::Expr::CompoundFieldAccess { root, access_chain } => {
            let mut path = column_path(root, below)?;
            for access in access_chain {
                path.push(String::from(field_name(access)?));
            }
            Some(path)
        }
        _ => {
            let function = scalar(expression, "get_field")?;
            let args = scalar_args(function)?;
            let [column, names @ ..] = args.as_slice() else { return None };
            let mut path = column_path(column, below)?;
            for name in names {
                path.push(String::from(literal_name(name)?));
            }
            Some(path)
        }
    }
}

impl<'call> Arguments<'call> {
    pub(crate) fn new(
        state: &'call SessionState,
        executor: Option<&'call Arc<Executor>>,
        parameters: &'call ParamValues,
        head: u32,
        clock: &'call Clock<'call>,
    ) -> Self {
        Self {
            clock,
            state,
            executor,
            values: parameters,
            parameters: HashMap::default(),
            calls: Vec::new(),
            head,
            coordinates: coordinates::Coordinates::default(),
            variants: Variants::default(),
            projected_variants: BTreeMap::new(),
        }
    }

    pub(crate) fn finish(mut self) -> Bindings {
        self.coordinates.apply(&mut self.calls);
        let points_by_location = self
            .calls
            .iter()
            .filter_map(|call| match &call.source {
                Source::Point { name, block: _ } => Some(name.clone()),
                Source::Function { name: _, values: _ }
                | Source::Bodies { name: _, end: _ }
                | Source::Blocks { name: _, end: _ } => None,
            })
            .collect();
        let mut calls: Calls = Vec::with_capacity(self.calls.len());
        for mut call in self.calls {
            if let Some(same) = calls.iter_mut().find(|same| same.same_binding(&call)) {
                same.locations.append(&mut call.locations);
                same.columns.include(call.columns);
            } else {
                calls.push(call);
            }
        }
        let variants =
            Variants { members: self.variants.members, ctes: self.coordinates.into_ctes() };
        Bindings { calls, parameters: self.parameters, points_by_location, variants }
    }

    pub(crate) fn expression(&mut self, expression: &ast::Expr) -> Result<()> {
        self.variant(expression);
        if let ast::Expr::Value(ValueWithSpan { value: Value::Placeholder(id), span: _ }) =
            expression
        {
            let name = parameter_name(id)?;
            if !self.parameters.contains_key(name) {
                let value = crate::ss58::parameter(self.values.get_placeholders_with_values(id)?);
                let _ = self.parameters.insert(String::from(name), value);
            }
        }
        Ok(())
    }

    fn variant(&mut self, expression: &ast::Expr) {
        let mut path = Vec::new();
        if let Some(function) = projected_variant(expression, &mut path, Depth::ROOT)
            && !path.is_empty()
        {
            let location = function.name.span().start;
            let _ = self.projected_variants.entry(location).or_insert(path);
        }
        let Some(function) = variant_function(expression) else { return };
        let location = function.name.span().start;
        let members = self.projected_variants.remove(&location);
        let _ = self.variants.members.insert(location, VariantUse { path: members });
    }

    fn point(&self, reference: &TableReference) -> bool {
        let catalog = &self.state.config_options().catalog;
        reference.catalog().is_none_or(|name| name == catalog.default_catalog)
            && reference
                .schema()
                .is_some_and(|name| name != catalog.default_schema && name != "information_schema")
    }

    fn version(&mut self, table: &TableName<'_>, version: &TableVersion) -> Result<()> {
        let relation = table.name;
        let location = relation.span().start;
        let reference = object_name_to_table_reference(relation.clone(), false)?;
        let fixed = self.fixed_coordinate(&reference);
        if table.arguments || (fixed.is_none() && !self.point(&reference)) {
            return Err(DataFusionError::Plan(format!(
                "unsupported table version on {relation}: this relation has no block coordinate"
            )));
        }
        #[expect(
            clippy::wildcard_enum_match_arm,
            reason = "only two parser versions are SQL storage versions"
        )]
        let block = match version {
            TableVersion::VersionAsOf(expression) => self.block_version(relation, expression)?,
            TableVersion::TimestampAsOf(expression) => self.time_version(expression)?,
            _ => {
                return Err(DataFusionError::Plan(format!(
                    "unsupported table version on {relation}: {version}"
                )));
            }
        };
        let (source, bounds) = if let Some(fixed) = fixed {
            let head = self.head;
            if block > head {
                return Err(DataFusionError::External(Box::new(
                    crate::error::SqlError::VersionTooLarge {
                        relation: format!("{reference}"),
                        block,
                        head,
                    },
                )));
            }
            let history = match fixed {
                Source::Blocks { name, end: _ } => Source::Blocks { name, end: BoundEnd::Explicit },
                Source::Bodies { name, end: _ } => Source::Bodies { name, end: BoundEnd::Explicit },
                Source::Function { name: _, values: _ } | Source::Point { name: _, block: _ } => {
                    unreachable!("only fixed relations have fixed coordinates")
                }
            };
            (history, Some(0..=block))
        } else {
            (Source::Point { name: reference, block: Some(block) }, None)
        };
        self.calls.push(Call {
            locations: vec![location],
            source,
            events: None,
            keys: Vec::new(),
            signer: None,
            columns: Columns::default(),
            block_bounds: bounds,
            times: None,
        });
        Ok(())
    }

    fn block_version(&self, name: &ObjectName, expression: &ast::Expr) -> Result<u32> {
        if !matches!(
            expression,
            ast::Expr::Value(ValueWithSpan {
                value: Value::Number(_, _) | Value::Placeholder(_),
                span: _,
            })
        ) {
            return Err(DataFusionError::Plan(format!(
                "VERSION AS OF on {name} requires an unsigned integer literal or parameter"
            )));
        }
        let value = constant(self.plan(expression)?)?;
        block_number(&value)
    }

    fn time_version(&self, expression: &ast::Expr) -> Result<u32> {
        let allowed = matches!(
            expression,
            ast::Expr::Value(ValueWithSpan {
                value: Value::SingleQuotedString(_) | Value::Placeholder(_),
                span: _,
            })
        ) || matches!(
            expression,
            ast::Expr::TypedString(typed) if matches!(typed.data_type, ast::DataType::Timestamp(_, _))
        );
        if !allowed {
            return Err(invalid_time_version(expression));
        }
        self.at_time(expression, "TIMESTAMP AS OF")
    }

    fn at_time(&self, expression: &ast::Expr, written: &str) -> Result<u32> {
        let Some(instant) = time_value(&self.scalar(expression)?) else {
            return Err(invalid_time_version(expression));
        };
        let clock = (self.clock)()?;
        crate::block::time::resolve(&clock, self.head, instant, &format!("{written} {expression}"))
    }

    pub(crate) fn table(&mut self, relation: &TableFactor) -> Result<()> {
        let ordinary = named_table(relation);
        if let Some(source) = ordinary
            && let Some(version) = source.version
        {
            return self.version(&source, version);
        }
        let Some((name, arguments, _)) = table_function(relation) else {
            if let Some(TableName { name, alias: _, arguments: _, version: _ }) = ordinary {
                let location = name.span().start;
                if self.coordinates.is_cte(location) {
                    return Ok(());
                }
                let reference = object_name_to_table_reference(name.clone(), false)?;
                let source = if self.point(&reference) {
                    Some(Source::Point { name: reference, block: None })
                } else {
                    self.fixed_coordinate(&reference)
                };
                if let Some(source) = source {
                    self.calls.push(Call {
                        locations: vec![location],
                        source,
                        events: None,
                        keys: Vec::new(),
                        signer: None,
                        columns: Columns::default(),
                        block_bounds: None,
                        times: None,
                    });
                }
            }
            return Ok(());
        };
        let location = name.span().start;
        let [part] = name.0.as_slice() else {
            return Err(DataFusionError::Plan(format!(
                "table function {name} must use a bare name; pass a storage entry as source text"
            )));
        };
        let Some(ident) = part.as_ident() else {
            return Err(DataFusionError::Plan(format!("invalid table function {name}")));
        };
        let bound = match ident.quote_style {
            Some(_) => ident.value.clone(),
            None => ident.value.to_ascii_lowercase(),
        };
        let function = functions(self.executor)
            .find(|function| function.name == bound)
            .or_else(|| CALLS.iter().find(|function| function.name == bound));
        if function.is_none() && !self.state.table_functions().contains_key(&bound) {
            return Ok(());
        }
        let values = self.values(&bound, function, arguments)?;
        let events =
            if bound == "events" { Some(format!("{relation}").into_boxed_str()) } else { None };
        self.calls.push(Call {
            locations: vec![location],
            source: Source::Function { name: bound, values },
            events,
            keys: Vec::new(),
            signer: None,
            columns: Columns::default(),
            block_bounds: None,
            times: None,
        });
        Ok(())
    }

    pub(crate) fn cte(&mut self, name: &ObjectName, definition: usize) {
        self.coordinates.cte(name.span().start, definition);
    }

    pub(crate) fn coordinate_output(
        &mut self,
        query: &ast::Query,
        identity: usize,
        aliases: &[String],
    ) {
        let output = self.coordinates.projection(query, &self.calls);
        self.coordinates.define(identity, output, aliases);
    }

    fn fixed_coordinate(&self, name: &TableReference) -> Option<Source> {
        let catalog = &self.state.config_options().catalog;
        if name.catalog().is_some_and(|name| name != catalog.default_catalog)
            || name.schema().is_some_and(|name| name != catalog.default_schema)
        {
            return None;
        }
        match name.table() {
            "events" | "extrinsics" => {
                Some(Source::Bodies { name: name.clone(), end: BoundEnd::Implicit })
            }
            "blocks" => Some(Source::Blocks { name: name.clone(), end: BoundEnd::Implicit }),
            _ => None,
        }
    }

    fn bound(&self, expression: &ast::Expr) -> Result<Option<u32>> {
        if !matches!(expression, ast::Expr::Value(_)) {
            return Ok(None);
        }
        let value = self.plan(expression)?;
        Ok(block_number(&constant(value)?).ok())
    }

    pub(crate) fn select(&mut self, select: &Select) -> Result<()> {
        let bounds = coordinates::coordinate_bounds(self, select)?;
        self.coordinates.include(bounds);
        self.source_columns(select);
        let Some(filter) = select.selection.as_ref() else { return Ok(()) };
        if !select_sources(select).any(|table| self.seekable(table)) {
            return Ok(());
        }
        let mut pending = vec![filter];
        let mut equality = Vec::new();
        while let Some(expr) = pending.pop() {
            #[expect(
                clippy::wildcard_enum_match_arm,
                reason = "other predicates stay ordinary SQL"
            )]
            match expr {
                ast::Expr::Nested(expr) => pending.push(expr),
                ast::Expr::BinaryOp { left, op: BinaryOperator::And, right } => {
                    pending.extend([right.as_ref(), left.as_ref()]);
                }
                ast::Expr::BinaryOp { left, op: BinaryOperator::Eq, right } => {
                    if let Some((column, value)) =
                        key_operand(left, right).or_else(|| key_operand(right, left))
                        && let Expr::Literal(value, _) = self.fold(value)?
                    {
                        equality.push((column, value));
                    }
                }
                _ => {}
            }
        }
        if equality.is_empty() {
            return Ok(());
        }
        for table in select_sources(select) {
            self.seek(table, &equality);
        }
        Ok(())
    }

    fn source_columns(&mut self, select: &Select) {
        let mut written = None;
        let mut sources = None;
        for table in column_sources(select) {
            let Some((name, alias)) = relation_name(table) else { continue };
            let location = name.span().start;
            let Some(call) = self.calls.iter_mut().find(|call| call.locations.contains(&location))
            else {
                continue;
            };
            let written = written.get_or_insert_with(|| Columns::read(select));
            let sources = sources.get_or_insert_with(|| {
                column_sources(select).filter_map(qualifier).collect::<Vec<_>>()
            });
            let catalog = &self.state.config_options().catalog;
            call.columns = written.source(select, qualifier(table), sources, |path| {
                source_path(path, &call.source, alias, catalog)
            });
            if let Some(alias) = alias {
                call.columns.aliases =
                    alias.columns.iter().map(|column| column.name.value.clone()).collect();
            }
        }
    }

    fn seekable(&self, table: &TableFactor) -> bool {
        let Some((name, alias)) = relation_name(table) else { return false };
        if alias.is_some_and(|alias| !alias.columns.is_empty()) {
            return false;
        }
        let location = name.span().start;
        if let Some(call) = self.calls.iter().find(|call| call.locations.contains(&location)) {
            return match &call.source {
                Source::Bodies { name: original, end: _ } => original.table() == "extrinsics",
                Source::Blocks { name: _, end: _ } => false,
                Source::Function { name: _, values: _ } | Source::Point { name: _, block: _ } => {
                    true
                }
            };
        }
        named_table(table).is_some_and(|table| !table.arguments && table.version.is_none())
            && name.0.len() > 1
    }

    pub(crate) fn ordering(&mut self, query: &ast::Query) {
        demand::propagate(self, query);
        if query.order_by.is_none() {
            return;
        }
        let ast::SetExpr::Select(select) = query.body.as_ref() else { return };
        let sources: Vec<_> = column_sources(select).filter_map(qualifier).collect();
        let mut names = ColumnNames::default();
        let _ = query.order_by.visit(&mut names);
        for item in column_sources(select) {
            let Some((name, alias)) = relation_name(item) else { continue };
            if let Some(call) =
                self.calls.iter_mut().find(|call| call.locations.contains(&name.span().start))
                && let Some(previous) = &mut call.columns.paths
            {
                let owner = qualifier(item);
                let paths =
                    names.paths.iter().filter(|path| belongs(path, owner, &sources)).cloned();
                let catalog = &self.state.config_options().catalog;
                previous.extend(paths.map(|path| source_path(path, &call.source, alias, catalog)));
            }
        }
    }

    fn seek(&mut self, table: &TableFactor, equality: &[(&[ast::Ident], ScalarValue)]) {
        let (name, alias) =
            if let Some(TableName { name, alias, arguments: _, version: _ }) = named_table(table) {
                (name, alias)
            } else if let Some((name, _, alias)) = table_function(table) {
                (name, alias)
            } else {
                return;
            };
        if alias.is_some_and(|alias| !alias.columns.is_empty()) {
            return;
        }
        let location = name.span().start;
        if let Some(call) = self.calls.iter_mut().find(|call| call.locations.contains(&location))
            && let Source::Bodies { name: source, end: _ } = &call.source
            && source.table() == "extrinsics"
        {
            call.signer = equality
                .iter()
                .find(|(column, _)| signer_name(name, alias, column))
                .map(|(_, value)| value.clone());
            return;
        }
        let keys: Vec<_> = equality
            .iter()
            .filter_map(|(column, value)| {
                key_position(name, alias, column).map(|part| (part, value.clone()))
            })
            .collect();
        if keys.is_empty() {
            return;
        }
        if let Some(call) = self.calls.iter_mut().find(|call| call.locations.contains(&location))
            && !matches!(
                call.source,
                Source::Bodies { name: _, end: _ } | Source::Blocks { name: _, end: _ }
            )
        {
            call.keys = keys;
        }
    }

    /// `value` folded as far as it folds before capture.
    fn fold(&self, value: &ast::Expr) -> Result<Expr> {
        let mut simplify = None;
        fold_constant(self.state, self.plan(value)?, &mut simplify)
    }

    fn scalar(&self, value: &ast::Expr) -> Result<ScalarValue> {
        constant(self.fold(value)?)
    }

    fn values(
        &self,
        name: &str,
        function: Option<&Function>,
        arguments: &[FunctionArg],
    ) -> Result<Vec<ScalarValue>> {
        let names: &[Parameter] = function.map(|function| function.named).unwrap_or(&[]);
        let call = names == CALL_BLOCKS;
        let mut positional = Vec::with_capacity(arguments.len());
        let mut named = BTreeMap::new();
        for argument in arguments {
            #[expect(
                clippy::wildcard_enum_match_arm,
                reason = "the binder accepts expression arguments with the named argument arrow"
            )]
            match argument {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) if named.is_empty() => {
                    positional.push(self.plan(expr)?);
                }
                FunctionArg::Named {
                    name: arg,
                    arg: FunctionArgExpr::Expr(expr),
                    operator: FunctionArgOperator::RightArrow,
                } if !names.is_empty() => {
                    let time = call && arg.value == "timestamp";
                    let parameter = if time { "block" } else { &arg.value };
                    let position = names.iter().position(|candidate| candidate.name == parameter);
                    let Some(position) = position else {
                        return Err(DataFusionError::Plan(format!(
                            "unknown argument {arg} for {name}"
                        )));
                    };
                    if (!call && position < positional.len()) || named.contains_key(&position) {
                        return Err(DataFusionError::Plan(format!(
                            "repeated argument {arg} for {name}"
                        )));
                    }
                    let value = if time {
                        datafusion::logical_expr::lit(self.at_time(expr, "timestamp =>")?)
                    } else {
                        self.plan(expr)?
                    };
                    let _ = named.insert(position, value);
                }
                _ => {
                    return Err(DataFusionError::Plan(format!(
                        "Unsupported function argument: {argument}"
                    )));
                }
            }
        }
        if call {
            return self.call_values(name, positional, named);
        }
        for (position, value) in named {
            if position != positional.len() {
                let missing = names
                    .get(positional.len())
                    .expect("an omitted argument precedes a named one")
                    .name;
                return Err(DataFusionError::Plan(format!(
                    "missing argument {missing} for {name}"
                )));
            }
            positional.push(value);
        }
        simplified(self.state, positional)
    }

    fn call_values(
        &self,
        name: &str,
        positional: Vec<Expr>,
        mut named: BTreeMap<usize, Expr>,
    ) -> Result<Vec<ScalarValue>> {
        let mut values = simplified(self.state, positional)?;
        for (position, Parameter { name: argument, kind: _, variadic: _ }) in
            CALL_BLOCKS.iter().take_while(|argument| argument.name != "timestamp").enumerate()
        {
            let block =
                match named.remove(&position) {
                    Some(expression) => {
                        let converted = simplified(self.state, vec![expression])?;
                        let [value] = converted.as_slice() else {
                            return Err(DataFusionError::Internal(String::from(
                                "argument simplification lost its value",
                            )));
                        };
                        Some(block_number(value).map_err(|error| {
                            error.context(format!("invalid {argument} for {name}"))
                        })?)
                    }
                    None => None,
                };
            values.push(ScalarValue::UInt32(block));
        }
        Ok(values)
    }

    fn plan(&self, expression: &ast::Expr) -> Result<Expr> {
        let planned = self.state.create_logical_expr_from_sql_expr(
            ExprWithAlias { expr: expression.clone(), alias: None },
            &DFSchema::empty(),
        )?;
        Ok(planned
            .transform_up(|expr| {
                if let Expr::Placeholder(placeholder) = expr {
                    let id = &placeholder.id;
                    let Some(value) = self.parameters.get(parameter_name(id)?) else {
                        return Err(DataFusionError::Plan(format!(
                            "No value found for placeholder {id}"
                        )));
                    };
                    let (value, metadata) = value.clone().into_inner();
                    Ok(Transformed::yes(Expr::Literal(value, metadata)))
                } else {
                    Ok(Transformed::no(expr))
                }
            })?
            .data)
    }
}

fn relation_name(table: &TableFactor) -> Option<(&ObjectName, Option<&TableAlias>)> {
    if let Some((name, _, alias)) = table_function(table) {
        return Some((name, alias));
    }
    let table = named_table(table)?;
    Some((table.name, table.alias))
}

pub(crate) fn select_sources(select: &Select) -> impl Iterator<Item = &TableFactor> {
    select.from.iter().flat_map(|from| {
        core::iter::once(&from.relation).chain(from.joins.iter().map(|join| &join.relation))
    })
}

fn column_sources(select: &Select) -> impl Iterator<Item = &TableFactor> {
    select_sources(select).flat_map(group_columns)
}

fn group_columns(source: &TableFactor) -> impl Iterator<Item = &TableFactor> {
    let mut nested = Vec::new();
    let group = matches!(source, TableFactor::NestedJoin { table_with_joins: _, alias: None });
    if group {
        joined_columns(source, Depth::ROOT, &mut nested);
    }
    let outer = if group { None } else { Some(source) };
    outer.into_iter().chain(nested)
}

fn joined_columns<'sql>(
    table: &'sql TableFactor,
    depth: Depth,
    output: &mut Vec<&'sql TableFactor>,
) {
    let TableFactor::NestedJoin { table_with_joins, alias: None } = table else {
        output.push(table);
        return;
    };
    let Some(below) = depth.descend() else { return };
    joined_columns(&table_with_joins.relation, below, output);
    for joined in &table_with_joins.joins {
        joined_columns(&joined.relation, below, output);
    }
}

fn qualifier(table: &TableFactor) -> Option<&str> {
    if let TableFactor::Derived { alias, lateral: _, subquery: _, sample: _ } = table {
        return alias.as_ref().map(|alias| alias.name.value.as_str());
    }
    let (name, alias) = relation_name(table)?;
    match alias {
        Some(alias) => Some(alias.name.value.as_str()),
        None => name.0.last()?.as_ident().map(|ident| ident.value.as_str()),
    }
}

fn scalar<'expr>(expression: &'expr ast::Expr, name: &str) -> Option<&'expr ast::Function> {
    let ast::Expr::Function(function) = expression else { return None };
    let [declared] = function.name.0.as_slice() else { return None };
    let ident = declared.as_ident()?;
    if ident.value == name
        || (ident.quote_style.is_none() && ident.value.eq_ignore_ascii_case(name))
    {
        Some(function)
    } else {
        None
    }
}

pub(crate) fn variant_function(expression: &ast::Expr) -> Option<&ast::Function> {
    scalar(expression, "variant")
}

fn scalar_args(function: &ast::Function) -> Option<Vec<&ast::Expr>> {
    let ast::FunctionArguments::List(arguments) = &function.args else { return None };
    arguments.args.iter().map(function_arg).collect()
}

/// The text of a positional argument that is a string literal.
pub(crate) fn literal_argument(argument: &FunctionArg) -> Option<&str> {
    function_arg(argument).and_then(literal_name)
}

fn function_arg(arg: &FunctionArg) -> Option<&ast::Expr> {
    let FunctionArg::Unnamed(FunctionArgExpr::Expr(expression)) = arg else { return None };
    Some(expression)
}

fn literal_name(expression: &ast::Expr) -> Option<&str> {
    let ast::Expr::Value(ValueWithSpan { value: Value::SingleQuotedString(name), span: _ }) =
        expression
    else {
        return None;
    };
    Some(name)
}

fn projected_variant<'expr>(
    expression: &'expr ast::Expr,
    path: &mut Vec<String>,
    depth: Depth,
) -> Option<&'expr ast::Function> {
    let below = depth.descend()?;
    if let ast::Expr::Nested(inner) = expression {
        return projected_variant(inner, path, below);
    }
    if let Some(function) = variant_function(expression) {
        return Some(function);
    }
    if let Some(function) = scalar(expression, "get_field")
        && let Some(args) = scalar_args(function)
        && let [inner, name] = args.as_slice()
        && let Some(name) = literal_name(name)
        && let Some(variant) = projected_variant(inner, path, below)
    {
        path.push(String::from(name));
        return Some(variant);
    }
    if let ast::Expr::CompoundFieldAccess { root, access_chain } = expression
        && let Some(variant) = projected_variant(root, path, below)
    {
        for access in access_chain {
            path.push(String::from(field_name(access)?));
        }
        return Some(variant);
    }
    None
}

fn field_name(access: &ast::AccessExpr) -> Option<&str> {
    match access {
        ast::AccessExpr::Dot(ast::Expr::Identifier(ident)) => Some(ident.value.as_str()),
        ast::AccessExpr::Subscript(ast::Subscript::Index { index }) => literal_name(index),
        ast::AccessExpr::Dot(_) | ast::AccessExpr::Subscript(_) => None,
    }
}

fn key_position(
    relation: &ObjectName,
    alias: Option<&TableAlias>,
    column: &[ast::Ident],
) -> Option<usize> {
    let (field, qualifier) = column.split_last()?;
    let part = field.value.strip_prefix("key_")?.parse::<usize>().ok()?;
    if field.value != format!("key_{part}") {
        return None;
    }
    if qualified(relation, alias, qualifier) { Some(part) } else { None }
}

fn signer_name(relation: &ObjectName, alias: Option<&TableAlias>, column: &[ast::Ident]) -> bool {
    column.split_last().is_some_and(|(field, qualifier)| {
        field.value == "signed_account" && qualified(relation, alias, qualifier)
    })
}

fn qualified(relation: &ObjectName, alias: Option<&TableAlias>, qualifier: &[ast::Ident]) -> bool {
    match (qualifier, alias) {
        ([], _) => true,
        ([written], Some(alias)) => written.value == alias.name.value,
        (_, Some(_)) => false,
        (written, None) => relation
            .0
            .len()
            .checked_sub(written.len())
            .and_then(|offset| relation.0.get(offset..))
            .is_some_and(|names| same_qualifier(names, written)),
    }
}

fn same_qualifier(names: &[ast::ObjectNamePart], written: &[ast::Ident]) -> bool {
    // reason: the caller takes the written-length suffix of names.
    names.iter().zip(written).all(|(segment, written)| {
        segment.as_ident().is_some_and(|ident| ident.value == written.value)
    })
}

fn reverse_comparison(operator: &BinaryOperator) -> BinaryOperator {
    #[expect(clippy::wildcard_enum_match_arm, reason = "only block comparisons are inverted")]
    match operator {
        BinaryOperator::Lt => BinaryOperator::Gt,
        BinaryOperator::LtEq => BinaryOperator::GtEq,
        BinaryOperator::Gt => BinaryOperator::Lt,
        BinaryOperator::GtEq => BinaryOperator::LtEq,
        _ => operator.clone(),
    }
}

fn intersect_block(
    blocks: RangeInclusive<u32>,
    operator: &BinaryOperator,
    block: u32,
) -> RangeInclusive<u32> {
    let (start, end) = blocks.into_inner();
    #[expect(clippy::wildcard_enum_match_arm, reason = "other operators cannot bound the blocks")]
    match operator {
        BinaryOperator::Eq => start.max(block)..=end.min(block),
        BinaryOperator::Gt => match block.checked_add(1) {
            Some(next) => start.max(next)..=end,
            None => RangeInclusive::new(1, 0),
        },
        BinaryOperator::GtEq => start.max(block)..=end,
        BinaryOperator::Lt => match block.checked_sub(1) {
            Some(previous) => start..=end.min(previous),
            None => RangeInclusive::new(1, 0),
        },
        BinaryOperator::LtEq => start..=end.min(block),
        _ => start..=end,
    }
}

/// Stops at the first column or subquery an operand names.
struct Bound;

impl ast::Visitor for Bound {
    type Break = ();

    fn pre_visit_query(&mut self, _: &ast::Query) -> ControlFlow<()> {
        ControlFlow::Break(())
    }

    fn pre_visit_expr(&mut self, expression: &ast::Expr) -> ControlFlow<()> {
        if matches!(expression, ast::Expr::Identifier(_) | ast::Expr::CompoundIdentifier(_)) {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }
}

/// A key column and the operand it equals, where that operand names no column and no subquery.
fn key_operand<'sql>(
    column: &'sql ast::Expr,
    value: &'sql ast::Expr,
) -> Option<(&'sql [ast::Ident], &'sql ast::Expr)> {
    #[expect(clippy::wildcard_enum_match_arm, reason = "only identifiers can name a complete key")]
    let parts = match column {
        ast::Expr::Identifier(column) => core::slice::from_ref(column),
        ast::Expr::CompoundIdentifier(parts) => parts.as_slice(),
        _ => return None,
    };
    let field = parts.last()?;
    if field.value != "signed_account" && !field.value.starts_with("key_") {
        return None;
    }
    let mut bound = Bound;
    let free = value.visit(&mut bound).is_continue();
    if free { Some((parts, value)) } else { None }
}

fn parameter_name(id: &str) -> Result<&str> {
    let Some(name) = id.get(1..) else {
        return Err(DataFusionError::Plan(format!("invalid parameter {id}")));
    };
    Ok(name)
}

/// The name, alias, argument presence and version of a named relation.
#[derive(Clone, Copy)]
pub(crate) struct TableName<'source> {
    pub name: &'source ObjectName,
    pub alias: Option<&'source TableAlias>,
    pub arguments: bool,
    pub version: Option<&'source TableVersion>,
}

pub(crate) fn named_table(relation: &TableFactor) -> Option<TableName<'_>> {
    let TableFactor::Table {
        name,
        alias,
        args,
        with_hints: _,
        version,
        with_ordinality: _,
        partitions: _,
        json_path: _,
        sample: _,
        index_hints: _,
    } = relation
    else {
        return None;
    };
    Some(TableName {
        name,
        alias: alias.as_ref(),
        arguments: args.is_some(),
        version: version.as_ref(),
    })
}

pub(crate) fn table_function(
    relation: &TableFactor,
) -> Option<(&ObjectName, &[FunctionArg], Option<&TableAlias>)> {
    #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
    match relation {
        TableFactor::Table {
            name,
            args: Some(args),
            alias,
            with_hints: _,
            version: _,
            with_ordinality: _,
            partitions: _,
            json_path: _,
            sample: _,
            index_hints: _,
        } => Some((name, &args.args, alias.as_ref())),
        TableFactor::Function { name, args, alias, lateral: _, with_ordinality: _ } => {
            Some((name, args, alias.as_ref()))
        }
        _ => None,
    }
}

/// Constant folding before capture cannot depend on the execution clock.
fn simplified(state: &SessionState, expressions: Vec<Expr>) -> Result<Vec<ScalarValue>> {
    let mut simplify = None;
    let mut values = Vec::with_capacity(expressions.len());
    for expression in expressions {
        values.push(constant(fold_constant(state, expression, &mut simplify)?)?);
    }
    Ok(values)
}

fn fold_constant(
    state: &SessionState,
    expression: Expr,
    simplify: &mut Option<ExprSimplifier>,
) -> Result<Expr> {
    if matches!(expression, Expr::Literal(_, _)) {
        return Ok(expression);
    }
    let schema = DFSchema::empty();
    let expression =
        expression.transform_up(|expr| crate::session::arithmetic::checked(expr, &schema))?.data;
    let simplify = simplify.get_or_insert_with(|| {
        ExprSimplifier::new(
            SimplifyContext::builder()
                .with_config_options(Arc::clone(state.config_options()))
                .build(),
        )
    });
    let expression = simplify.simplify(simplify.coerce(expression, &schema)?)?;
    let _ = expression.apply(crate::session::arithmetic::check_constant)?;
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
    {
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
            _ => {
                Err(DataFusionError::Plan(String::from("expected a nonnegative integer constant")))
            }
        }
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
    if named && coercion(&source, field.data_type(), Depth::ROOT).is_err() {
        return value.to_array();
    }
    array(value, field)
}

pub(crate) fn key_array(value: &ScalarValue, field: &Field) -> Result<ArrayRef> {
    cast(value, field, &arrow::compute::CastOptions::default())
}

fn cast(
    value: &ScalarValue,
    field: &Field,
    options: &arrow::compute::CastOptions<'_>,
) -> Result<ArrayRef> {
    coercion(&value.data_type(), field.data_type(), Depth::ROOT)?;

    if let ScalarValue::FixedSizeBinary(length, Some(bytes)) = value
        && usize::try_from(*length) != Ok(bytes.len())
    {
        return Err(DataFusionError::Plan(String::from(
            "argument has an invalid fixed binary length",
        )));
    }
    Ok(arrow::compute::cast_with_options(value.to_array()?.as_ref(), field.data_type(), options)?)
}

fn coercion(source: &DataType, target: &DataType, depth: Depth) -> Result<()> {
    let Some(below) = depth.descend() else {
        return Err(DataFusionError::Plan(String::from("argument type is nested too deeply")));
    };
    match (source, target) {
        (DataType::Null, _) | (DataType::Boolean, DataType::Boolean) => Ok(()),
        (source, target) if is_integer(source) && is_integer(target) => Ok(()),
        (source, target) if is_binary(source) && is_binary(target) => Ok(()),
        (source, target) if source.is_string() && target.is_string() => Ok(()),
        (DataType::Struct(sources), DataType::Struct(targets)) if same_names(sources, targets) => {
            // reason: the arm's guard requires both structs to have one length.
            for (from, to) in sources.iter().zip(targets) {
                coercion(from.data_type(), to.data_type(), below)?;
            }
            Ok(())
        }
        (
            DataType::List(source)
            | DataType::LargeList(source)
            | DataType::FixedSizeList(source, _),
            DataType::List(target)
            | DataType::LargeList(target)
            | DataType::FixedSizeList(target, _),
        ) => coercion(source.data_type(), target.data_type(), below),
        _ => Err(DataFusionError::Plan(format!("argument cannot convert {source} to {target}"))),
    }
}

fn is_integer(ty: &DataType) -> bool {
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

/// Whether two structs have as many fields, with the same names in the same order.
fn same_names(sources: &Fields, targets: &Fields) -> bool {
    // reason: the lengths are compared first, so `zip` visits every field.
    sources.len() == targets.len()
        && sources.iter().zip(targets).all(|(source, target)| source.name() == target.name())
}

#[cfg(test)]
mod tests;
