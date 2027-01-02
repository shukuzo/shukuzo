use core::ops::RangeInclusive;
use core::pin::Pin;
use std::collections::{BTreeMap, BTreeSet, btree_map};
use std::fmt;
use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use datafusion::catalog::view::ViewTable;
use datafusion::catalog::{
    CatalogProvider as _, CatalogProviderList as _, MemoryCatalogProvider,
    MemoryCatalogProviderList, MemorySchemaProvider, SchemaProvider, TableFunctionArgs,
    TableFunctionImpl, TableProvider,
};
use datafusion::common::tree_node::{
    Transformed, TreeNode as _, TreeNodeRecursion, TreeNodeRewriter,
};
use datafusion::common::{
    Column, Constraint, Constraints, DFSchema, DataFusionError, ParamValues, Result, ScalarValue,
    TableReference,
};
use datafusion::datasource;
use datafusion::execution::SessionState;
use datafusion::logical_expr::simplify::SimplifyContext;
use datafusion::logical_expr::{
    BinaryExpr, Expr, Filter, LogicalPlan, LogicalPlanBuilder, Operator,
    TableProviderFilterPushDown, TableScan, TableType, utils,
};
use datafusion::optimizer::decorrelate_lateral_join::DecorrelateLateralJoin;
use datafusion::optimizer::decorrelate_predicate_subquery::DecorrelatePredicateSubquery;
use datafusion::optimizer::eliminate_outer_join::EliminateOuterJoin;
use datafusion::optimizer::optimize_projections::OptimizeProjections;
use datafusion::optimizer::push_down_filter::PushDownFilter;
use datafusion::optimizer::scalar_subquery_to_join::ScalarSubqueryToJoin;
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use datafusion::optimizer::{ApplyOrder, Optimizer, OptimizerConfig, OptimizerRule};
use datafusion::physical_plan::ExecutionPlan;
use shukuzo_core::merkle::Entry;
use shukuzo_store::availability;
use shukuzo_store::code::declared::Kind;
use shukuzo_store::import::Occurrence;
use sp_core::storage::well_known_keys;

use crate::boundary::Client;
use crate::relation::{self, Fixed, UpperBound};
use crate::session::Relations;
use crate::{block, call, calls, error, events, history, lookup, status, storage, table};

/// Genesis supplies initial storage. The first block to execute is its successor.
const FIRST_EXECUTED_BLOCK: u32 = 1;

/// Table functions registered on every session.
pub(crate) const FUNCTIONS: [&str; 2] = ["events", crate::index::NAME];

/// A statement and the publication that supplies its relations.
pub(crate) struct Statement {
    pub parameters: ParamValues,
    /// The instant that `now()` names.
    pub started: Option<chrono::DateTime<chrono::Utc>>,
    pub inputs: parking_lot::Mutex<Vec<status::Input>>,
    /// Statement boundary client serving node-owned reads for this statement.
    pub client: Arc<Client>,
    pub declarations_only: bool,
}

impl fmt::Debug for Statement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Statement")
            .field("head", &self.client.open().head.hash())
            .finish_non_exhaustive()
    }
}

/// A pallet's declared relations: their fields, for declarations and planning alike.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Catalog {
    Chain,
    Changes,
    Arm(ArmCatalog),
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum ArmCatalog {
    Calls,
    Events,
}

impl Catalog {
    pub(crate) fn arm(reference: &TableReference) -> Option<ArmCatalog> {
        let name = reference.catalog()?;
        [ArmCatalog::Calls, ArmCatalog::Events]
            .into_iter()
            .find(|&catalog| Self::Arm(catalog).name() == name)
    }

    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Chain => "chain",
            Self::Changes => "changes",
            Self::Arm(ArmCatalog::Calls) => "calls",
            Self::Arm(ArmCatalog::Events) => "events",
        }
    }
}

/// When the tables of a declaration snapshot are read.
#[derive(Clone, Copy)]
pub(crate) enum Reading {
    /// Before the workers fork, so that no statement reads them.
    Ahead,
    /// Each time a statement names one.
    Named,
}

#[derive(Debug)]
struct PalletSchema {
    versions: Arc<crate::session::planner::VersionPlanner>,
    pallet: Arc<str>,
    catalog: Catalog,
    /// Each declared name, with its table where it was read ahead.
    members: BTreeMap<String, Option<Arc<dyn TableProvider>>>,
}

/// The lightweight logical scan placed in the shared catalogue or returned by a table function.
/// `materialize` resolves each occurrence after `DataFusion` pushes filters and projections into
/// it.
#[derive(Debug)]
pub(crate) struct CatalogScan {
    kind: ScanKind,
    schema: SchemaRef,
}

#[derive(Clone)]
struct Point {
    block: Option<u32>,
    own: Arc<storage::Declaration>,
    aligned: Arc<storage::Aligned>,
}

enum ScanKind {
    Fixed(Fixed),
    Blocks { upper: Option<u32> },
    Events { upper: Option<u32> },
    Calls { upper: Option<u32> },
    Extrinsics { upper: Option<u32> },
    Point { source: Point, constraints: Option<Constraints> },
    Changes { upper: Option<u32> },
    Lookup { function: &'static str, value: ScalarValue, blocks: RangeInclusive<u32> },
}

impl fmt::Debug for ScanKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Fixed(fixed) => f.debug_tuple("Fixed").field(fixed).finish(),
            Self::Blocks { upper } => f.debug_struct("Blocks").field("upper", upper).finish(),
            Self::Events { upper } => f.debug_struct("Events").field("upper", upper).finish(),
            Self::Calls { upper } => f.debug_struct("Calls").field("upper", upper).finish(),
            Self::Extrinsics { upper } => {
                f.debug_struct("Extrinsics").field("upper", upper).finish()
            }
            Self::Point { source, constraints: _ } => {
                f.debug_struct("Point").field("block", &source.block).finish()
            }
            Self::Changes { upper } => f.debug_struct("Changes").field("upper", upper).finish(),
            Self::Lookup { function, value: _, blocks } => f
                .debug_struct("Lookup")
                .field("function", function)
                .field("blocks", blocks)
                .finish_non_exhaustive(),
        }
    }
}

impl CatalogScan {
    fn empty_body(
        &self,
        statement: &Statement,
        at: u32,
        projection: &storage::Projection,
    ) -> Result<SchemaRef> {
        if matches!(self.kind, ScanKind::Extrinsics { upper: _ }) && envelope(projection).is_some()
        {
            return extrinsics_schema(&statement.client, at);
        }
        Ok(Arc::clone(&self.schema))
    }

    fn new(kind: ScanKind, schema: SchemaRef) -> Self {
        Self { kind, schema }
    }
}

impl TableProvider for CatalogScan {
    fn constraints(&self) -> Option<&Constraints> {
        let ScanKind::Point { constraints, source: _ } = &self.kind else { return None };
        constraints.as_ref()
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }

    fn scan<
        'scan: 'async_trait,
        'state: 'async_trait,
        'proj: 'async_trait,
        'filt: 'async_trait,
        'async_trait,
    >(
        &'scan self,
        _state: &'state dyn datafusion::catalog::Session,
        _projection: Option<&'proj [usize]>,
        _filters: &'filt [Expr],
        _limit: Option<usize>,
    ) -> Pin<Box<dyn Future<Output = Result<Arc<dyn ExecutionPlan>>> + Send + 'async_trait>>
    where
        Self: 'async_trait,
    {
        Box::pin(core::future::ready(Err(error::defect(
            "catalog scan reached physical planning without materialization",
        ))))
    }
}

/// A table function over the account bound by the relation planner.
#[derive(Debug)]
pub(crate) struct TableFunction {
    pub name: &'static str,
    pub versions: Arc<crate::session::planner::VersionPlanner>,
}

impl TableFunctionImpl for TableFunction {
    fn call_with_args(&self, args: TableFunctionArgs<'_, '_>) -> Result<Arc<dyn TableProvider>> {
        let Some(statement) = self.versions.statement() else {
            return Err(error::defect(&format!("{} called outside statement planning", self.name)));
        };
        let last = statement.client.open().head.number;
        let [Expr::Literal(value, _)] = args.exprs() else {
            return Err(DataFusionError::Plan(format!("{} takes one account", self.name)));
        };
        let (first, fields) = if self.name == "events" {
            (
                FIRST_EXECUTED_BLOCK,
                block::time::fields(&events::fields(&statement.client, last, None)?),
            )
        } else {
            (0, crate::index::fields())
        };
        Ok(Arc::new(CatalogScan::new(
            ScanKind::Lookup { function: self.name, value: value.clone(), blocks: first..=last },
            fields,
        )))
    }
}

fn extrinsics_schema(client: &Client, block: u32) -> Result<SchemaRef> {
    let fields = storage::envelope_fields(client, block)?;
    Ok(block::time::fields(&table::body_fields(&fields)))
}

fn fixed_schema(client: &Client) -> Result<MemorySchemaProvider> {
    let fixed = MemorySchemaProvider::new();
    for relation in Fixed::ALL {
        let _ = fixed.register_table(
            String::from(relation.name()),
            Arc::new(CatalogScan::new(ScanKind::Fixed(relation), relation.fields())),
        )?;
    }
    let events_fields = events::fields(client, client.open().head.number, None)?;
    let _ = fixed.register_table(
        String::from("blocks"),
        Arc::new(CatalogScan::new(ScanKind::Blocks { upper: None }, block::fields())),
    )?;
    let _ = fixed.register_table(
        String::from("events"),
        Arc::new(CatalogScan::new(
            ScanKind::Events { upper: None },
            block::time::fields(&events_fields),
        )),
    )?;
    let extrinsics_fields = extrinsics_schema(client, client.open().head.number)?;
    let _ = fixed.register_table(
        String::from("extrinsics"),
        Arc::new(CatalogScan::new(ScanKind::Extrinsics { upper: None }, extrinsics_fields)),
    )?;
    let _ = fixed.register_table(
        String::from("calls"),
        Arc::new(CatalogScan::new(
            ScanKind::Calls { upper: None },
            calls::fields(client, client.open().head.number, None)?,
        )),
    )?;
    let _ =
        fixed.register_table(String::from("chains"), Arc::new(table::chains(client.open())?))?;
    Ok(fixed)
}

/// Declared catalogues and runtime call bindings.
pub(crate) struct Declarations {
    pub catalogs: MemoryCatalogProviderList,
    pub functions: call::Functions,
}

/// The declarations through the head: fixed relations and each pallet's entries as live
/// `TableProvider`s registered in one catalog list.
pub(crate) fn declare(
    default_catalog: &str,
    default_schema: &str,
    client: &Arc<Client>,
    versions: &Arc<crate::session::planner::VersionPlanner>,
    reading: Reading,
) -> Result<Declarations> {
    let state = storage::Rows::through(Kind::Storage, client.open().head.number);
    let ahead = match reading {
        Reading::Ahead => Some(client),
        Reading::Named => None,
    };
    let chain = MemoryCatalogProvider::new();
    let _ = chain.register_schema(default_schema, Arc::new(fixed_schema(client)?))?;
    let changes = MemoryCatalogProvider::new();
    let mut functions = call::Functions::default();
    let declared =
        client.declared_names(Kind::Storage, state..=state).map_err(error::remote("tables"))?;
    for (pallet, members) in declared {
        if pallet == "information_schema" || pallet == default_schema {
            return Err(DataFusionError::Plan(format!(
                "SQL object {pallet} is declared more than once"
            )));
        }
        functions.declare(call::Function::Entry, &pallet, &members);
        for (catalog, family) in [(&chain, Catalog::Chain), (&changes, Catalog::Changes)] {
            let schema = PalletSchema::new(versions, family, &pallet, &members, ahead);
            let _ = catalog.register_schema(&pallet, Arc::new(schema))?;
        }
    }
    let catalogs = MemoryCatalogProviderList::new();
    let _ = catalogs.register_catalog(String::from(default_catalog), Arc::new(chain));
    let _ = catalogs.register_catalog(String::from(Catalog::Changes.name()), Arc::new(changes));
    for (kind, family) in [
        (Kind::Call, Catalog::Arm(ArmCatalog::Calls)),
        (Kind::Event, Catalog::Arm(ArmCatalog::Events)),
    ] {
        let catalog = MemoryCatalogProvider::new();
        for (pallet, members) in
            client.declared_names(kind, state..=state).map_err(error::remote("tables"))?
        {
            if members.is_empty() {
                continue;
            }
            let schema = PalletSchema::new(versions, family, &pallet, &members, ahead);
            let _ = catalog.register_schema(&pallet, Arc::new(schema))?;
        }
        let _ = catalogs.register_catalog(String::from(family.name()), Arc::new(catalog));
    }
    // reason: read last, so that a node lost while the tables are read fails the whole load.
    functions.methods(client)?;
    Ok(Declarations { catalogs, functions })
}

impl PalletSchema {
    fn new(
        versions: &Arc<crate::session::planner::VersionPlanner>,
        catalog: Catalog,
        pallet: &str,
        names: &BTreeSet<String>,
        ahead: Option<&Arc<Client>>,
    ) -> Self {
        let mut schema = Self {
            versions: Arc::clone(versions),
            pallet: Arc::from(pallet),
            catalog,
            members: BTreeMap::new(),
        };
        for name in names {
            // reason: a table that cannot be read refuses the statements that name it, no other.
            let table = ahead.and_then(|client| schema.read(client, name).ok());
            let _ = schema.members.insert(name.clone(), table);
        }
        schema
    }

    fn read(&self, client: &Arc<Client>, name: &str) -> Result<Arc<dyn TableProvider>> {
        let pallet = Arc::clone(&self.pallet);
        let entry = match self.catalog {
            Catalog::Chain => TableReference::partial(pallet, name),
            Catalog::Changes | Catalog::Arm(_) => {
                TableReference::full(self.catalog.name(), pallet, name)
            }
        };
        let (_, [execution, _]) = client.open().declaration_key;
        let head = storage::Rows::first_block(execution.expect("a listed name has a runtime"));
        if let Catalog::Arm(family) = self.catalog {
            return arm_table(client, family, &calls::Arm { name: entry, at: head }, None);
        }
        let history = storage::Declared::load(Arc::clone(client), &entry, head)?;
        storage_table(&history, &entry, head, None)
    }
}

/// The table of a storage entry or of its changes, typed at `block`.
fn storage_table(
    history: &storage::Declared,
    name: &TableReference,
    block: u32,
    upper: Option<u32>,
) -> Result<Arc<dyn TableProvider>> {
    let (chain, own) = history.point(name, block)?;
    let changes = name.catalog() == Some(Catalog::Changes.name());
    let blocks = if changes { 0..=block } else { block..=block };
    let aligned = storage::shape(name, blocks, &chain)?;
    let fields = block::time::fields(&aligned.fields());
    let kind = if changes {
        ScanKind::Changes { upper }
    } else {
        let constraints = point_constraints(&own);
        ScanKind::Point { source: Point { block: upper, own, aligned }, constraints }
    };
    Ok(Arc::new(CatalogScan::new(kind, fields)))
}

fn arm_table(
    client: &Client,
    catalog: ArmCatalog,
    arm: &calls::Arm,
    upper: Option<u32>,
) -> Result<Arc<dyn TableProvider>> {
    let (kind, fields) = match catalog {
        ArmCatalog::Events => {
            let fields = events::fields(client, arm.at, Some(arm))?;
            (ScanKind::Events { upper }, block::time::fields(&fields))
        }
        ArmCatalog::Calls => {
            let fields = calls::fields(client, arm.at, Some(arm))?;
            (ScanKind::Calls { upper }, fields)
        }
    };
    Ok(Arc::new(CatalogScan::new(kind, fields)))
}

impl SchemaProvider for PalletSchema {
    fn table_names(&self) -> Vec<String> {
        self.members.keys().cloned().collect()
    }

    fn table<'schema: 'async_trait, 'name: 'async_trait, 'async_trait>(
        &'schema self,
        name: &'name str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<Arc<dyn TableProvider>>>> + Send + 'async_trait>>
    where
        Self: 'async_trait,
    {
        Box::pin(async move {
            let Some(table) = self.members.get(name) else { return Ok(None) };
            if let Some(table) = table {
                return Ok(Some(Arc::clone(table)));
            }
            let Some(statement) = self.versions.statement() else {
                return Err(error::defect("catalogue has no bound statement"));
            };
            self.read(&statement.client, name).map(Some)
        })
    }

    fn table_type<'schema: 'async_trait, 'name: 'async_trait, 'async_trait>(
        &'schema self,
        name: &'name str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<TableType>>> + Send + 'async_trait>>
    where
        Self: 'async_trait,
    {
        Box::pin(
            async move { Ok(if self.table_exist(name) { Some(TableType::View) } else { None }) },
        )
    }

    fn table_exist(&self, name: &str) -> bool {
        self.members.contains_key(name)
    }
}

impl Statement {
    pub(crate) fn new(
        client: Arc<Client>,
        parameters: ParamValues,
        started: Option<chrono::DateTime<chrono::Utc>>,
        relations: Relations,
    ) -> Self {
        Self {
            parameters,
            started,
            inputs: parking_lot::Mutex::new(Vec::new()),
            client,
            declarations_only: relations == Relations::Declared,
        }
    }

    pub(crate) fn storage_declarations(
        &self,
        name: &TableReference,
        head: u32,
    ) -> Result<storage::Declared> {
        let declared = storage::Declared::load(Arc::clone(&self.client), name, head)?;
        Ok(declared.with_session_head(self.client.open().head.number))
    }

    /// Builds a lightweight versioned storage point provider for `VERSION AS OF` / `TIMESTAMP AS OF`.
    pub(crate) fn point_provider(
        &self,
        name: &TableReference,
        block: u32,
    ) -> Result<Arc<dyn TableProvider>> {
        storage_table(&self.storage_declarations(name, block)?, name, block, Some(block))
    }

    pub(crate) fn arm_provider(
        &self,
        catalog: ArmCatalog,
        name: TableReference,
        at: u32,
    ) -> Result<Arc<dyn TableProvider>> {
        arm_table(&self.client, catalog, &calls::Arm { name, at }, Some(at))
    }

    /// Builds a lightweight versioned fixed-relation provider for `blocks`/`events`/`extrinsics`
    /// with `VERSION AS OF` / `TIMESTAMP AS OF`.
    pub(crate) fn fixed_version_provider(
        &self,
        name: &str,
        block: u32,
    ) -> Result<Arc<dyn TableProvider>> {
        let (kind, schema) = match name {
            "blocks" => (ScanKind::Blocks { upper: Some(block) }, block::fields()),
            "events" => {
                let fields = events::fields(&self.client, block, None)?;
                (ScanKind::Events { upper: Some(block) }, block::time::fields(&fields))
            }
            "calls" => {
                (ScanKind::Calls { upper: Some(block) }, calls::fields(&self.client, block, None)?)
            }
            "extrinsics" => (
                ScanKind::Extrinsics { upper: Some(block) },
                extrinsics_schema(&self.client, block)?,
            ),
            _ => {
                return Err(DataFusionError::Plan(format!(
                    "unsupported table version on {name}: this relation has no block coordinate"
                )));
            }
        };
        Ok(Arc::new(CatalogScan::new(kind, schema)))
    }
}

/// Pushes filters and projections into joins and scans and resolves catalog declarations.
pub(crate) fn materialize(
    state: &SessionState,
    statement: &Statement,
    plan: LogicalPlan,
) -> Result<LogicalPlan> {
    let pushed = balance_boolean_chains(push_filters_and_projections(state, plan)?)?;
    let mut collected = Vec::new();
    collect_scans(state, statement, &pushed, ScanUses::default(), &[], &mut collected)?;
    replace_scans(statement, pushed, collected.into_iter())
}

/// Rebuilds every AND and OR chain as a balanced tree preserving written term order.
/// Deep chains from SQL or filter pushdown (`utils::disjunction`) make the analyzer's
/// type check walk each child's full subtree quadratically unless balanced to logarithmic depth.
fn balance_boolean_chains(plan: LogicalPlan) -> Result<LogicalPlan> {
    let mut balancer = ChainBalancer;
    Ok(plan
        .transform_up_with_subqueries(|node| {
            node.map_expressions(|expr| expr.rewrite(&mut balancer))
        })?
        .data)
}

struct ChainBalancer;

impl TreeNodeRewriter for ChainBalancer {
    type Node = Expr;

    fn f_down(&mut self, node: Expr) -> Result<Transformed<Expr>> {
        let Expr::BinaryExpr(binary) = &node else { return Ok(Transformed::no(node)) };
        if !matches!(binary.op, Operator::And | Operator::Or) {
            return Ok(Transformed::no(node));
        }
        let op = binary.op;
        let chained = matches!(binary.left.as_ref(), Expr::BinaryExpr(inner) if inner.op == op)
            || matches!(binary.right.as_ref(), Expr::BinaryExpr(inner) if inner.op == op);
        if !chained {
            return Ok(Transformed::no(node));
        }
        let raw = utils::split_binary_owned(node, op);
        let mut terms = Vec::with_capacity(raw.len());
        for term in raw {
            terms.push(term.rewrite(self)?.data);
        }
        Ok(Transformed::new(balanced_binary(terms, op), true, TreeNodeRecursion::Jump))
    }
}

fn balanced_binary(mut terms: Vec<Expr>, op: Operator) -> Expr {
    // Bound: each pass pairs adjacent terms, halving the list until one expression remains.
    while terms.len() > 1 {
        let mut next = Vec::with_capacity(terms.len().div_ceil(2));
        let mut iter = terms.into_iter();
        // Bound: advances the iterator by one or two terms per step until exhausted.
        while let Some(left) = iter.next() {
            match iter.next() {
                Some(right) => {
                    next.push(Expr::BinaryExpr(BinaryExpr::new(
                        Box::new(left),
                        op,
                        Box::new(right),
                    )));
                }
                None => next.push(left),
            }
        }
        terms = next;
    }
    terms.pop().expect("split_binary_owned returns at least one term")
}

/// Makes a plain join of each lateral one. A join above it takes the columns this adds into its own
/// schema, by whose positions the projections are cut afterwards.
#[derive(Debug)]
struct JoinLaterals;

impl OptimizerRule for JoinLaterals {
    fn name(&self) -> &str {
        "join_laterals"
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let rule = DecorrelateLateralJoin::new();
        let joined = plan.transform_down_with_subqueries(|node| rule.rewrite(node, config))?;
        if !joined.transformed {
            return Ok(joined);
        }
        joined
            .data
            .transform_up_with_subqueries(|node| node.recompute_schema().map(Transformed::yes))
    }
}

/// Keep a contradiction and its block bounds until the scans have recorded their inputs.
#[derive(Debug)]
struct PushDownScanFilters;

impl OptimizerRule for PushDownScanFilters {
    fn name(&self) -> &str {
        "push_down_scan_filters"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let rule = PushDownFilter::new();
        let LogicalPlan::Filter(filter) = plan else { return rule.rewrite(plan, config) };
        let pushed = rule.rewrite(LogicalPlan::Filter(filter.clone()), config)?;
        if !matches!(&pushed.data, LogicalPlan::EmptyRelation(empty) if !empty.produce_one_row) {
            return Ok(pushed);
        }
        let mut child = Arc::unwrap_or_clone(filter.input);
        let mut predicates = utils::split_conjunction_owned(filter.predicate);
        // Bound: each step removes one stacked Filter node from the plan tree.
        while let LogicalPlan::Filter(inner) = child {
            predicates.extend(utils::split_conjunction_owned(inner.predicate));
            child = Arc::unwrap_or_clone(inner.input);
        }
        let mut kept = Vec::new();
        let mut changed = false;
        for expr in predicates {
            let single =
                LogicalPlan::Filter(Filter::try_new(expr.clone(), Arc::new(child.clone()))?);
            let step = rule.rewrite(single, config)?;
            if step.transformed
                && !matches!(&step.data, LogicalPlan::EmptyRelation(empty) if !empty.produce_one_row)
            {
                child = step.data;
                changed = true;
            } else {
                kept.push(expr);
            }
        }
        let Some(predicate) = utils::conjunction(kept) else { return Ok(Transformed::yes(child)) };
        let rebuilt = LogicalPlan::Filter(Filter::try_new(predicate, Arc::new(child))?);
        Ok(Transformed::new(rebuilt, changed, TreeNodeRecursion::Continue))
    }
}

fn push_filters_and_projections(state: &SessionState, plan: LogicalPlan) -> Result<LogicalPlan> {
    let optimizer = Optimizer::with_rules(vec![
        Arc::new(DecorrelatePredicateSubquery::new()),
        Arc::new(ScalarSubqueryToJoin::new()),
        Arc::new(JoinLaterals),
        // reason: a filter makes an outer join an inner one once it stands right above the join, and
        // only then reaches the side that join fills.
        Arc::new(PushDownScanFilters),
        Arc::new(EliminateOuterJoin::new()),
        Arc::new(PushDownScanFilters),
        Arc::new(OptimizeProjections::new()),
    ]);
    let placeholder =
        Arc::new(LogicalPlan::EmptyRelation(datafusion::logical_expr::EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(DFSchema::empty()),
        }));
    let mut explains = Vec::new();
    let mut current = plan;
    // Bound: unwraps one outer EXPLAIN node per iteration until reaching the inner plan.
    while let LogicalPlan::Explain(mut explain) = current {
        let inner = core::mem::replace(&mut explain.plan, Arc::clone(&placeholder));
        current = Arc::unwrap_or_clone(inner);
        explains.push(explain);
    }
    current = optimizer.optimize(current, state, |_, _| {})?;
    for mut explain in explains.into_iter().rev() {
        explain.plan = Arc::new(current);
        current = LogicalPlan::Explain(explain);
    }
    Ok(current)
}

#[derive(Debug, Clone)]
enum ColumnUse {
    Whole,
    Paths(BTreeSet<Vec<String>>),
}

impl ColumnUse {
    /// The use of a column of which this is the use of the member at `names`.
    fn under(self, names: &[&str]) -> Self {
        let paths = match self {
            Self::Whole if names.is_empty() => return Self::Whole,
            Self::Whole => BTreeSet::from([Vec::new()]),
            Self::Paths(paths) => paths,
        };
        let prefix = names.iter().copied().map(String::from);
        Self::Paths(paths.into_iter().map(|path| prefix.clone().chain(path).collect()).collect())
    }

    fn merge(&mut self, other: Self) {
        match (self, other) {
            (Self::Whole, _) => {}
            (slot @ Self::Paths(_), Self::Whole) => *slot = Self::Whole,
            (Self::Paths(left), Self::Paths(right)) => left.extend(right),
        }
    }
}

type ColumnUses = BTreeMap<String, ColumnUse>;

fn record_use(uses: &mut ColumnUses, column: &str, usage: ColumnUse) {
    match uses.entry(String::from(column)) {
        btree_map::Entry::Occupied(mut existing) => existing.get_mut().merge(usage),
        btree_map::Entry::Vacant(slot) => {
            let _ = slot.insert(usage);
        }
    }
}

fn collect_expr_uses(expr: &Expr, uses: &mut ColumnUses) {
    let Ok(_) = expr.apply(|sub| {
        let Some((column, names)) = history::projection::path(sub) else {
            return Ok(TreeNodeRecursion::Continue);
        };
        record_use(uses, &column.name, ColumnUse::Whole.under(&names));
        Ok(TreeNodeRecursion::Jump)
    }) else {
        return;
    };
}

fn propagate_projection(
    projection: &datafusion::logical_expr::Projection,
    parent: Option<&ColumnUses>,
) -> ColumnUses {
    let mut child = ColumnUses::new();
    for (index, expr) in projection.expr.iter().enumerate() {
        let out_name = projection.schema.field(index).name();
        let out_use = match parent {
            Some(map) => match map.get(out_name) {
                Some(usage) => usage.clone(),
                None => continue,
            },
            None => ColumnUse::Whole,
        };
        #[expect(
            clippy::wildcard_enum_match_arm,
            reason = "only alias wrappers unwrap to their inner projected expression"
        )]
        let stripped = match expr {
            Expr::Alias(alias) => alias.expr.as_ref(),
            other => other,
        };
        if let Some((column, names)) = history::projection::path(stripped) {
            record_use(&mut child, &column.name, out_use.under(&names));
        } else {
            collect_expr_uses(stripped, &mut child);
        }
    }
    child
}

fn collect_scan_columns(scan: &TableScan) -> Option<BTreeSet<String>> {
    let schema = scan.source.schema();
    let indices = scan.projection.as_ref()?;
    if indices.len() == schema.fields().len() {
        return None;
    }
    let mut names: BTreeSet<String> = indices
        .iter()
        .filter_map(|&index| schema.fields().get(index))
        .map(|field| field.name().clone())
        .collect();
    for filter in &scan.filters {
        let Ok(_) = filter.apply(|node| {
            if let Expr::Column(column) = node {
                let _ = names.insert(column.name.clone());
            }
            Ok(TreeNodeRecursion::Continue)
        }) else {
            break;
        };
    }
    Some(names)
}

fn scan_projection(scan: &TableScan, parent: Option<&ColumnUses>) -> storage::Projection {
    let columns = collect_scan_columns(scan);
    let mut uses = match parent {
        Some(parent) => parent.clone(),
        None => scan
            .projected_schema
            .fields()
            .iter()
            .map(|field| (field.name().clone(), ColumnUse::Whole))
            .collect(),
    };
    for filter in &scan.filters {
        collect_expr_uses(filter, &mut uses);
    }
    let mut paths = BTreeMap::new();
    for (name, usage) in uses {
        if let ColumnUse::Paths(member_paths) = usage
            && !member_paths.is_empty()
        {
            let _ = paths.insert(name, member_paths.into_iter().collect());
        }
    }
    storage::Projection { columns, paths }
}

struct PlannedChanges {
    name: TableReference,
    chain: Vec<Arc<storage::Declaration>>,
    runs: Vec<storage::Run>,
    kept: Vec<RangeInclusive<u32>>,
    from_range: RangeInclusive<u32>,
    blocks: RangeInclusive<u32>,
    keys: Vec<(usize, ScalarValue)>,
    projection: storage::Projection,
}

struct PlannedExtrinsics {
    blocks: RangeInclusive<u32>,
    relation: history::Relation,
    postings: Vec<(RangeInclusive<u32>, Option<lookup::Request>)>,
    signer: Option<(String, Arc<str>)>,
}

struct PlannedPoint {
    block: u32,
    aligned: Arc<storage::Aligned>,
    own: Arc<storage::Declaration>,
}

struct PlannedLookup {
    events: bool,
    entry: Entry,
    value: ScalarValue,
    blocks: block::set::BlockSet,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TimeProjection {
    Included,
    Omitted,
}

enum PlannedScan {
    Empty {
        schema: SchemaRef,
    },
    Fixed(Fixed),
    Blocks {
        blocks: RangeInclusive<u32>,
    },
    Events {
        blocks: RangeInclusive<u32>,
        arm: Option<Box<calls::Arm>>,
        fields: events::RecordFields,
    },
    Extrinsics(Box<PlannedExtrinsics>),
    Point(Box<PlannedPoint>),
    Changes(Box<PlannedChanges>),
    Lookup(Box<PlannedLookup>),
}

const _: () = assert!(
    size_of::<PlannedScan>() <= 24,
    "planned scans stay compact while collected across a query plan"
);
const _: () = assert!(
    size_of::<PlannedChanges>() <= 256,
    "planned changes payload stays bounded behind its box"
);
const _: () = assert!(
    size_of::<PlannedExtrinsics>() <= 256,
    "planned extrinsics payload stays bounded behind its box"
);
const _: () =
    assert!(size_of::<PlannedPoint>() <= 256, "planned point payload stays bounded behind its box");
const _: () = assert!(
    size_of::<PlannedLookup>() <= 256,
    "planned lookup payload stays bounded behind its box"
);
#[derive(Clone, Copy, Default)]
struct ScanUses<'uses> {
    parent: Option<&'uses ColumnUses>,
    output: Option<&'uses ColumnUses>,
}

fn collect_scans(
    state: &SessionState,
    statement: &Statement,
    plan: &LogicalPlan,
    uses: ScanUses<'_>,
    parent_filters: &[Expr],
    collected: &mut Vec<PlannedScan>,
) -> Result<()> {
    if let LogicalPlan::TableScan(scan) = plan {
        if let Ok(provider) = datasource::source_as_provider(&scan.source)
            && let Some(catalog_scan) = provider.downcast_ref::<CatalogScan>()
        {
            let projection = scan_projection(scan, uses.parent);
            let prepared = plan_scan(
                state,
                statement,
                catalog_scan,
                scan,
                uses.output,
                parent_filters,
                projection,
            )?;
            collected.push(prepared);
        }
        return Ok(());
    }
    let _ = plan.apply_subqueries(|sub| {
        collect_scans(state, statement, sub, ScanUses::default(), &[], collected)?;
        Ok(TreeNodeRecursion::Continue)
    })?;
    collect_child_scans(state, statement, plan, uses, parent_filters, collected)
}

fn collect_child_scans(
    state: &SessionState,
    statement: &Statement,
    plan: &LogicalPlan,
    uses: ScanUses<'_>,
    parent_filters: &[Expr],
    collected: &mut Vec<PlannedScan>,
) -> Result<()> {
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only scan-transparent operators propagate uses or filters to their child"
    )]
    match plan {
        LogicalPlan::Explain(explain) => {
            collect_scans(state, statement, &explain.plan, ScanUses::default(), &[], collected)
        }
        LogicalPlan::Projection(projection) => {
            let child = propagate_projection(projection, uses.parent);
            let next = ScanUses { parent: Some(&child), output: Some(&child) };
            collect_scans(state, statement, &projection.input, next, &[], collected)
        }
        LogicalPlan::Aggregate(aggregate) => {
            let output = aggregate_uses(aggregate);
            let next = ScanUses { parent: None, output: Some(&output) };
            collect_scans(state, statement, &aggregate.input, next, &[], collected)
        }
        LogicalPlan::SubqueryAlias(alias) => {
            collect_scans(state, statement, &alias.input, uses, parent_filters, collected)
        }
        LogicalPlan::Filter(filter) => {
            let merged = uses_with_exprs(uses.parent, core::slice::from_ref(&filter.predicate));
            let mut filters = Vec::from(parent_filters);
            filters.push(filter.predicate.clone());
            let next = ScanUses { parent: merged.as_ref(), output: uses.output };
            collect_scans(state, statement, &filter.input, next, &filters, collected)
        }
        LogicalPlan::Sort(sort) => {
            let exprs: Vec<&Expr> = sort.expr.iter().map(|item| &item.expr).collect();
            let parent = uses_with_exprs(uses.parent, exprs.iter().copied());
            let output = uses_with_exprs(uses.output, exprs);
            let next = ScanUses { parent: parent.as_ref(), output: output.as_ref() };
            collect_scans(state, statement, &sort.input, next, parent_filters, collected)
        }
        LogicalPlan::Limit(limit) => {
            let next = ScanUses { parent: uses.parent, output: uses.parent };
            collect_scans(state, statement, &limit.input, next, &[], collected)
        }
        other => {
            for child in other.inputs() {
                collect_scans(state, statement, child, ScanUses::default(), &[], collected)?;
            }
            Ok(())
        }
    }
}

fn aggregate_uses(aggregate: &datafusion::logical_expr::Aggregate) -> ColumnUses {
    let mut uses = ColumnUses::new();
    for expr in aggregate.group_expr.iter().chain(&aggregate.aggr_expr) {
        collect_expr_uses(expr, &mut uses);
    }
    uses
}

fn uses_with_exprs<'expr, Expressions: IntoIterator<Item = &'expr Expr>>(
    parent: Option<&ColumnUses>,
    exprs: Expressions,
) -> Option<ColumnUses> {
    let mut merged = parent.cloned()?;
    for expr in exprs {
        collect_expr_uses(expr, &mut merged);
    }
    Some(merged)
}

struct ScanReplacer<'state> {
    statement: &'state Statement,
    cursor: std::vec::IntoIter<PlannedScan>,
    depths: Vec<usize>,
}

impl TreeNodeRewriter for ScanReplacer<'_> {
    type Node = LogicalPlan;

    fn f_down(&mut self, node: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
        if let LogicalPlan::TableScan(scan) = &node
            && datasource::source_as_provider(&scan.source)
                .ok()
                .is_some_and(|provider| provider.downcast_ref::<CatalogScan>().is_some())
        {
            let prepared = self.cursor.next().expect("every catalog scan was collected in pass 1");
            let id = self.cursor.len();
            let built = build_scan_plan(self.statement, scan, prepared, id)?;
            self.depths.push(self.cursor.len());
            return Ok(Transformed::new(built, true, TreeNodeRecursion::Jump));
        }
        self.depths.push(self.cursor.len());
        Ok(Transformed::no(node))
    }

    fn f_up(&mut self, node: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
        let before = self.depths.pop().expect("every visited node pushed its cursor length");
        if matches!(node, LogicalPlan::Explain(_)) || self.cursor.len() == before {
            Ok(Transformed::no(node))
        } else {
            Ok(Transformed::yes(node.recompute_schema()?))
        }
    }
}

fn replace_scans(
    statement: &Statement,
    plan: LogicalPlan,
    cursor: std::vec::IntoIter<PlannedScan>,
) -> Result<LogicalPlan> {
    let mut replacer = ScanReplacer { statement, cursor, depths: Vec::new() };
    Ok(plan.rewrite_with_subqueries(&mut replacer)?.data)
}

fn scan_uses_column(scan: &TableScan, name: &str) -> bool {
    let schema = scan.source.schema();
    let Ok(index) = schema.index_of(name) else { return false };
    match &scan.projection {
        Some(indices) => indices.contains(&index),
        None => true,
    }
}

fn select_blocks(
    statement: &Statement,
    mut blocks: RangeInclusive<u32>,
    times: Option<&block::time::Filter>,
) -> Result<RangeInclusive<u32>> {
    if let Some(times) = times {
        blocks = block::time::select(&statement.client, blocks, &times.span, &times.written)?;
    }
    Ok(blocks)
}

struct ScanFilters<'plan> {
    filters: &'plan [Expr],
    times: Option<&'plan block::time::Filter>,
    projected_time: TimeProjection,
}

fn simplify_constant(simplifier: &ExprSimplifier, empty: &DFSchema, expr: Expr) -> Result<Expr> {
    let coerced = simplifier.coerce(expr, empty)?;
    simplifier.simplify(coerced)
}

struct FilterFrame {
    child_base: usize,
    has_column: bool,
}

const _: () = assert!(
    size_of::<FilterFrame>() <= 16,
    "filter folding frames stay compact while walking expression trees"
);

struct FilterFolder<'filter> {
    simplifier: &'filter ExprSimplifier,
    empty: &'filter DFSchema,
    frames: Vec<FilterFrame>,
    child_foldable: Vec<bool>,
}

impl TreeNodeRewriter for FilterFolder<'_> {
    type Node = Expr;

    fn f_down(&mut self, node: Expr) -> Result<Transformed<Expr>> {
        self.frames.push(FilterFrame {
            child_base: self.child_foldable.len(),
            has_column: matches!(node, Expr::Column(_)),
        });
        Ok(Transformed::no(node))
    }

    fn f_up(&mut self, node: Expr) -> Result<Transformed<Expr>> {
        let frame = self.frames.pop().expect("every visited expression pushed a frame");
        let child_flags = self
            .child_foldable
            .get(frame.child_base..)
            .expect("frame child_base stays within child_foldable");
        let (node, transformed) = if frame.has_column && child_flags.iter().any(|flag| *flag) {
            let mut flags = child_flags.iter().copied();
            let mapped = node
                .map_children(|child| {
                    if flags.next() == Some(true) {
                        Ok(Transformed::yes(simplify_constant(self.simplifier, self.empty, child)?))
                    } else {
                        Ok(Transformed::no(child))
                    }
                })?
                .data;
            (mapped, true)
        } else if self.frames.is_empty()
            && !frame.has_column
            && !matches!(node, Expr::Literal(_, _))
        {
            (simplify_constant(self.simplifier, self.empty, node)?, true)
        } else {
            (node, false)
        };
        self.child_foldable.truncate(frame.child_base);
        if let Some(parent) = self.frames.last_mut() {
            if frame.has_column {
                parent.has_column = true;
                self.child_foldable.push(false);
            } else {
                self.child_foldable.push(!matches!(node, Expr::Literal(_, _)));
            }
        }
        Ok(if transformed { Transformed::yes(node) } else { Transformed::no(node) })
    }
}

fn fold_scan_filter(simplifier: &ExprSimplifier, empty: &DFSchema, filter: Expr) -> Result<Expr> {
    let mut folder =
        FilterFolder { simplifier, empty, frames: Vec::new(), child_foldable: Vec::new() };
    Ok(filter.rewrite(&mut folder)?.data)
}

fn fold_scan_filters(
    state: &SessionState,
    scan: &TableScan,
    parent_filters: &[Expr],
) -> Result<Vec<Expr>> {
    let empty = Arc::new(DFSchema::empty());
    let context = SimplifyContext::builder()
        .with_schema(Arc::clone(&empty))
        .with_config_options(Arc::clone(state.config_options()))
        .with_query_execution_start_time(state.execution_props().query_execution_start_time)
        .build();
    let simplifier = ExprSimplifier::new(context);
    let mut combined = Vec::with_capacity(scan.filters.len() + parent_filters.len());
    for filter in &scan.filters {
        combined.push(fold_scan_filter(&simplifier, &empty, filter.clone())?);
    }
    for parent in parent_filters {
        for part in utils::split_conjunction(parent) {
            if !scan.filters.contains(part) {
                combined.push(fold_scan_filter(&simplifier, &empty, part.clone())?);
            }
        }
    }
    Ok(combined)
}

fn plan_scan(
    state: &SessionState,
    statement: &Statement,
    catalog_scan: &CatalogScan,
    scan: &TableScan,
    output_uses: Option<&ColumnUses>,
    parent_filters: &[Expr],
    projection: storage::Projection,
) -> Result<PlannedScan> {
    let name = &scan.table_name;
    let combined = fold_scan_filters(state, scan, parent_filters)?;
    let times = block::time::filter(&combined);
    let projected_time = if scan_uses_column(scan, "timestamp") {
        TimeProjection::Included
    } else {
        TimeProjection::Omitted
    };
    let filters = ScanFilters { filters: &combined, times: times.as_ref(), projected_time };
    if statement.declarations_only
        && !(matches!(catalog_scan.kind, ScanKind::Extrinsics { upper: _ })
            && envelope(&projection).is_some())
    {
        return Ok(PlannedScan::Empty { schema: Arc::clone(&catalog_scan.schema) });
    }
    match &catalog_scan.kind {
        ScanKind::Fixed(fixed) => Ok(PlannedScan::Fixed(*fixed)),
        ScanKind::Blocks { upper } => plan_blocks_scan(statement, *upper, &filters),
        ScanKind::Events { upper } => {
            plan_events_scan(statement, &catalog_scan.schema, name, *upper, &filters, &projection)
        }
        ScanKind::Calls { upper } | ScanKind::Extrinsics { upper } => plan_extrinsics_scan(
            statement,
            catalog_scan,
            scan,
            output_uses,
            name,
            *upper,
            &filters,
            projection,
        ),
        ScanKind::Point { source, constraints: _ } => {
            plan_point_scan(statement, &catalog_scan.schema, source, &filters)
        }
        ScanKind::Changes { upper } => {
            plan_changes_scan(statement, &catalog_scan.schema, name, *upper, &filters, projection)
        }
        ScanKind::Lookup { function, value, blocks } => {
            plan_lookup_scan(statement, &catalog_scan.schema, function, value, blocks, &filters)
        }
    }
}

fn plan_lookup_scan(
    statement: &Statement,
    schema: &SchemaRef,
    function: &str,
    value: &ScalarValue,
    blocks: &RangeInclusive<u32>,
    filters: &ScanFilters<'_>,
) -> Result<PlannedScan> {
    let events = function == "events";
    let h160 = crate::ss58::h160_bytes(value)?;
    let is_h160 = h160.is_some();
    let (entry, value) = match h160 {
        Some(bytes) => (
            Entry::Index(shukuzo_core::schema::declaration::h160_path()),
            ScalarValue::FixedSizeBinary(crate::ss58::h160_len(), Some(Vec::from(bytes))),
        ),
        None => (Entry::Index(shukuzo_core::schema::declaration::account_path()), value.clone()),
    };
    let blocks =
        relation::block_bounds(filters.filters, "block", blocks.clone(), UpperBound::Clamp);
    let blocks = select_blocks(statement, blocks, filters.times)?;
    let blocks = if is_h160 && !blocks.is_empty() {
        let Some(narrowed) = narrow_h160_blocks(statement, &entry, &blocks)? else {
            return Ok(PlannedScan::Empty { schema: Arc::clone(schema) });
        };
        narrowed
    } else {
        block::set::BlockSet::from(blocks)
    };
    Ok(PlannedScan::Lookup(Box::new(PlannedLookup { events, entry, value, blocks })))
}

/// Narrows `blocks` to runs declaring `H160` when the chain declares it anywhere; returns
/// `Ok(None)` when the queried range lies completely outside those runs, and preserves `blocks`
/// untouched on chains that never declare `H160`.
fn narrow_h160_blocks(
    statement: &Statement,
    entry: &Entry,
    blocks: &RangeInclusive<u32>,
) -> Result<Option<block::set::BlockSet>> {
    let Entry::Index(path) = entry else {
        return Ok(Some(block::set::BlockSet::from(blocks.clone())));
    };
    let head = statement.client.open().head.number;
    let all = 0..=head;
    let rows =
        storage::Rows::changes(&statement.client, Kind::Index, "", &format!("{path}"), &all)?;
    if !rows.typed(&all).any(|(_, _, row)| matches!(row.definition(), Ok(Some(_)))) {
        return Ok(Some(block::set::BlockSet::from(blocks.clone())));
    }
    let mut kept = Vec::new();
    for (_, span, row) in rows.typed(blocks) {
        match row.definition() {
            Ok(Some(_)) => kept.push(span),
            Ok(None) => {}
            Err(reason) => {
                return Err(error::external("lookup")(
                    shukuzo_store::StoreError::UnreadDeclaration(Box::new((**reason).clone()))
                        .index_sources(&span),
                ));
            }
        }
    }
    if kept.is_empty() { Ok(None) } else { Ok(Some(kept.into_iter().collect())) }
}

fn plan_events_scan(
    statement: &Statement,
    schema: &SchemaRef,
    name: &TableReference,
    upper: Option<u32>,
    filters: &ScanFilters<'_>,
    projection: &storage::Projection,
) -> Result<PlannedScan> {
    let (cap, blocks) = history_bounds(
        filters.filters,
        FIRST_EXECUTED_BLOCK,
        statement.client.open().head.number,
        upper,
    );
    let blocks = select_blocks(statement, blocks, filters.times)?;
    if !blocks.is_empty() {
        availability::through(&blocks, statement.client.open().head.number)
            .map_err(error::external("events"))?;
    }
    let arm = Catalog::arm(name).map(|_| Box::new(calls::Arm { name: name.clone(), at: cap }));
    if arm.is_none() && events::fixed(projection) {
        return Ok(if blocks.is_empty() {
            PlannedScan::Empty { schema: Arc::clone(schema) }
        } else {
            PlannedScan::Events { blocks, arm: None, fields: events::RecordFields::Fixed }
        });
    }
    if blocks.is_empty() {
        let fields = events::fields(&statement.client, cap, arm.as_deref())?;
        return Ok(PlannedScan::Empty { schema: block::time::fields(&fields) });
    }
    Ok(PlannedScan::Events { blocks, arm, fields: events::RecordFields::Aligned })
}

fn plan_blocks_scan(
    statement: &Statement,
    upper: Option<u32>,
    filters: &ScanFilters<'_>,
) -> Result<PlannedScan> {
    let cap = match upper {
        Some(block) => block,
        None => statement.client.open().head.number,
    };
    let blocks = relation::block_bounds(filters.filters, "block", 0..=cap, UpperBound::Clamp);
    let blocks = select_blocks(statement, blocks, filters.times)?;
    Ok(PlannedScan::Blocks { blocks })
}

fn envelope(projection: &storage::Projection) -> Option<&'static str> {
    match (projection.uses("address"), projection.uses("extensions")) {
        (true, true) => Some("address and extensions"),
        (true, false) => Some("address"),
        (false, true) => Some("extensions"),
        (false, false) => None,
    }
}

/// A version constrains the relation. Unversioned reads beyond the head require a coverage error.
fn history_bounds(
    filters: &[Expr],
    first: u32,
    head: u32,
    version: Option<u32>,
) -> (u32, RangeInclusive<u32>) {
    let (last, bound) = match version {
        Some(block) => (block, UpperBound::Clamp),
        None => (head, UpperBound::Preserve),
    };
    (last, relation::block_bounds(filters, "block", first..=last, bound))
}

#[expect(
    clippy::too_many_arguments,
    reason = "extrinsics planning needs scan projection, output uses, filters and version cap together"
)]
fn plan_extrinsics_scan(
    statement: &Statement,
    catalog_scan: &CatalogScan,
    scan: &TableScan,
    output_uses: Option<&ColumnUses>,
    name: &TableReference,
    upper: Option<u32>,
    filters: &ScanFilters<'_>,
    mut projection: storage::Projection,
) -> Result<PlannedScan> {
    let last = statement.client.open().head.number;
    let (cap, blocks) = history_bounds(filters.filters, FIRST_EXECUTED_BLOCK, last, upper);
    let blocks = select_blocks(statement, blocks, filters.times)?;
    if blocks.is_empty() {
        let schema = catalog_scan.empty_body(statement, cap, &projection)?;
        return Ok(PlannedScan::Empty { schema });
    }
    if !statement.declarations_only {
        availability::through(&blocks, last).map_err(error::external("extrinsics"))?;
    }
    let is_call = matches!(catalog_scan.kind, ScanKind::Calls { upper: _ });
    let signer = extrinsics_signer(filters.filters, &catalog_scan.kind);
    let postings = match &signer {
        Some(signer) if !statement.declarations_only => {
            signer_postings(statement, &blocks, signer)?
        }
        Some(_) | None => Vec::new(),
    };
    let satisfied = satisfied_signer(signer.as_ref(), &postings, &blocks);
    adjust_signer_projection(
        scan,
        output_uses,
        filters.filters,
        signer.as_ref(),
        satisfied.as_ref(),
        &mut projection,
    );
    let written = envelope(&projection);
    if written.is_none() && Catalog::arm(name).is_none() {
        let relation = if is_call {
            history::Relation::Calls {
                schema: Arc::clone(&catalog_scan.schema),
                name: name.clone(),
            }
        } else {
            history::Relation::BodyPositions(
                satisfied.as_ref().map(|_| Arc::clone(&catalog_scan.schema)),
            )
        };
        return Ok(PlannedScan::Extrinsics(Box::new(PlannedExtrinsics {
            blocks,
            relation,
            postings,
            signer: satisfied,
        })));
    }
    let calls = extrinsics_calls(statement, name, cap, &blocks, &catalog_scan.kind)?;
    let (aligned, source) = storage::bodies(
        statement,
        name,
        &blocks,
        &projection,
        if is_call { None } else { written },
        calls.as_ref(),
    )?;
    let relation = history::Relation::AlignedBodies { aligned: Arc::new(aligned), source, calls };
    if statement.declarations_only {
        return Ok(PlannedScan::Empty { schema: Arc::clone(&catalog_scan.schema) });
    }
    Ok(PlannedScan::Extrinsics(Box::new(PlannedExtrinsics {
        blocks,
        relation,
        postings,
        signer: satisfied,
    })))
}

fn extrinsics_signer(filters: &[Expr], kind: &ScanKind) -> Option<(String, ScalarValue)> {
    let address = relation::address_equality(filters)?;
    let is_call = matches!(kind, ScanKind::Calls { upper: _ });
    if is_call || !filters.iter().any(|filter| relation::hash_equality(filter, "hash").is_some()) {
        Some(address)
    } else {
        None
    }
}

fn satisfied_signer(
    signer: Option<&(String, ScalarValue)>,
    postings: &[(RangeInclusive<u32>, Option<lookup::Request>)],
    blocks: &RangeInclusive<u32>,
) -> Option<(String, Arc<str>)> {
    match (signer, postings) {
        (Some((path, value)), [(span, Some(_))]) if span == blocks => match value.try_as_str() {
            Some(Some(text)) => Some((path.clone(), Arc::<str>::from(text))),
            Some(None) | None => None,
        },
        _ => None,
    }
}

fn extrinsics_calls(
    statement: &Statement,
    name: &TableReference,
    cap: u32,
    blocks: &RangeInclusive<u32>,
    kind: &ScanKind,
) -> Result<Option<calls::Read>> {
    if !matches!(kind, ScanKind::Calls { upper: _ }) {
        return Ok(None);
    }
    if Catalog::arm(name).is_some() {
        let arm = calls::Arm { name: name.clone(), at: cap };
        let runs = calls::Runs::open(&statement.client, Kind::Call, &arm, blocks)?;
        Ok(Some(calls::Read::Arm(Arc::new(runs))))
    } else {
        Ok(Some(calls::Read::All))
    }
}

fn adjust_signer_projection(
    scan: &TableScan,
    output_uses: Option<&ColumnUses>,
    filters: &[Expr],
    signer: Option<&(String, ScalarValue)>,
    satisfied: Option<&(String, Arc<str>)>,
    projection: &mut storage::Projection,
) {
    let Some(columns) = &mut projection.columns else { return };
    let Some((path, text)) = satisfied else {
        if signer.is_some() {
            let _ = columns.insert(String::from("address"));
        }
        return;
    };
    let in_output = match output_uses {
        Some(uses) => uses.contains_key("address"),
        None => scan_uses_column(scan, "address"),
    };
    let in_residual =
        filters.iter().flat_map(|filter| utils::split_conjunction(filter)).any(|part| {
            !relation::exact_address_equality(part, path, text)
                && part.column_refs().iter().any(|column| column.name == "address")
        });
    if !in_output && !in_residual {
        let _ = columns.remove("address");
    } else {
        let _ = columns.insert(String::from("address"));
    }
}

fn plan_point_scan(
    statement: &Statement,
    schema: &SchemaRef,
    source: &Point,
    filters: &ScanFilters<'_>,
) -> Result<PlannedScan> {
    let last = statement.client.open().head.number;
    let Point { block, own, aligned } = source.clone();
    let at = block.unwrap_or(last);
    let keys = relation::key_equalities(filters.filters, schema);
    // reason: a key the map cannot hold is refused before the statement runs.
    let _ = storage::lookup(statement, &own, &keys, storage::KeyScope::Exact)?;
    if filters.projected_time == TimeProjection::Included || filters.times.is_some() {
        let state_start =
            statement.client.open().starting_state.clone().map_err(error::remote("timestamp"))?;
        let blocks =
            relation::block_bounds(filters.filters, "block", state_start..=at, UpperBound::Clamp);
        let blocks = select_blocks(statement, blocks, filters.times)?;
        block::time::require_span(&statement.client, &blocks)?;
    }
    Ok(PlannedScan::Point(Box::new(PlannedPoint { block: at, aligned, own })))
}

fn plan_changes_scan(
    statement: &Statement,
    schema: &SchemaRef,
    name: &TableReference,
    upper: Option<u32>,
    filters: &ScanFilters<'_>,
    projection: storage::Projection,
) -> Result<PlannedScan> {
    let (last, blocks) =
        history_bounds(filters.filters, 0, statement.client.open().head.number, upper);
    let declared = statement.storage_declarations(name, last)?;
    let (chain, _) = declared.point(name, last)?;
    let blocks = select_blocks(statement, blocks, filters.times)?;
    let kept: Vec<_> = statement
        .client
        .open()
        .writes
        .iter()
        .filter_map(|held| crate::preparation::overlap(held.clone(), &blocks))
        .collect();
    let mut runs = Vec::new();
    for part in &kept {
        runs.extend(declared.runs(name, part)?);
    }
    let keys = relation::key_equalities(filters.filters, schema);
    Ok(PlannedScan::Changes(Box::new(PlannedChanges {
        name: name.clone(),
        chain,
        runs,
        kept,
        from_range: *blocks.start()..=last,
        blocks,
        keys,
        projection,
    })))
}

fn build_provider(
    statement: &Statement,
    scan: &TableScan,
    prepared: PlannedScan,
) -> Result<Arc<dyn TableProvider>> {
    let name = &scan.table_name;
    Ok(match prepared {
        PlannedScan::Empty { schema } => Arc::new(table::Empty::new(schema)),
        PlannedScan::Fixed(fixed) => build_fixed(statement, name, fixed)?,
        PlannedScan::Blocks { blocks } => build_blocks(statement, name, blocks)?,
        PlannedScan::Events { blocks, arm, fields } => Arc::new(events::ordinary(
            statement,
            name,
            blocks,
            arm.as_deref(),
            fields,
            scan.source.schema(),
        )?),
        PlannedScan::Extrinsics(extrinsics) => Arc::new(build_extrinsics(
            statement,
            extrinsics.blocks,
            &extrinsics.relation,
            extrinsics.postings,
            extrinsics.signer,
        )?),
        PlannedScan::Point(point) => {
            Arc::new(storage::table(statement, point.block, point.aligned, &point.own)?)
        }
        PlannedScan::Changes(changes) => Arc::new(build_changes(statement, *changes)?),
        PlannedScan::Lookup(lookup) if lookup.events => Arc::new(events::indexed(
            statement,
            lookup.entry,
            &lookup.value,
            lookup.blocks,
            name.table(),
        )?),
        PlannedScan::Lookup(lookup) => {
            Arc::new(crate::index::table(statement, lookup.entry, &lookup.value, lookup.blocks)?)
        }
    })
}

fn build_scan_plan(
    statement: &Statement,
    scan: &TableScan,
    prepared: PlannedScan,
    id: usize,
) -> Result<LogicalPlan> {
    let provider = build_provider(statement, scan, prepared)?;
    // DataFusion's TableScan equality ignores `source`, so distinct materialized scans need
    // distinct internal names under the outer alias or CSE merges scalar subqueries across them.
    let source = match provider.downcast_ref::<ViewTable>().map(ViewTable::logical_plan) {
        Some(LogicalPlan::TableScan(inner))
            if inner.projection.is_none() && inner.filters.is_empty() && inner.fetch.is_none() =>
        {
            Arc::clone(&inner.source)
        }
        Some(_) => {
            return Err(DataFusionError::Internal(String::from(
                "materialized view must be a bare TableScan",
            )));
        }
        None => datasource::provider_as_source(provider),
    };
    let inner_plan = LogicalPlanBuilder::scan(format!("scan_{id}"), source, None)?.build()?;
    let mut builder = LogicalPlanBuilder::from(inner_plan).alias(scan.table_name.clone())?;
    if let Some(indices) = &scan.projection
        && !indices.is_empty()
    {
        let full = scan.source.schema();
        let mut columns = Vec::with_capacity(indices.len());
        for &index in indices {
            let name = full.field(index).name();
            columns.push(Expr::Column(Column::new(Some(scan.table_name.clone()), name)));
        }
        builder = builder.project(columns)?;
    }
    builder.build()
}

fn build_fixed(
    statement: &Statement,
    name: &TableReference,
    fixed: Fixed,
) -> Result<Arc<dyn TableProvider>> {
    let head = statement.client.open().head.number;
    let blocks = 0..=head;
    let client = Arc::clone(&statement.client);
    let table = Arc::new(match fixed {
        Fixed::Metadata => crate::metadata::Table::Metadata { client, name: name.clone() },
        Fixed::Runtimes => crate::metadata::Table::Runtimes(client),
    });
    let plan =
        LogicalPlanBuilder::scan("input", datasource::provider_as_source(table), None)?.build()?;
    Ok(Arc::new(status::table(statement, plan, code_entries(), blocks)?))
}

fn build_blocks(
    statement: &Statement,
    name: &TableReference,
    blocks: RangeInclusive<u32>,
) -> Result<Arc<dyn TableProvider>> {
    if blocks.is_empty() {
        return Ok(Arc::new(table::Empty::new(block::fields())));
    }
    let table = block::provider(Arc::clone(&statement.client), name.clone(), blocks.clone())?;
    Ok(Arc::new(status::table(statement, table.logical_plan().clone(), BTreeSet::new(), blocks)?))
}

fn build_changes(statement: &Statement, changes: PlannedChanges) -> Result<ViewTable> {
    if changes.blocks.is_empty() {
        let fields =
            storage::shape(&changes.name, 0..=*changes.from_range.end(), &changes.chain)?.fields();
        return Ok(ViewTable::new(table::empty(block::time::fields(&fields))?, None));
    }
    let aligned = storage::align(
        statement,
        &changes.name,
        &changes.from_range,
        &changes.blocks,
        &changes.chain,
        &changes.projection,
    )?;
    history::changes(
        statement,
        changes.runs,
        changes.kept,
        changes.blocks,
        &changes.keys,
        &aligned,
        changes.chain.last().expect("the selected block declares the entry"),
    )
}

fn build_extrinsics(
    statement: &Statement,
    blocks: RangeInclusive<u32>,
    relation: &history::Relation,
    postings: Vec<(RangeInclusive<u32>, Option<lookup::Request>)>,
    signer: Option<(String, Arc<str>)>,
) -> Result<ViewTable> {
    let entry = Entry::Extrinsics;
    let plan = history::read(statement, blocks.clone(), relation, postings, signer)?;
    status::table(statement, plan, BTreeSet::from([entry]), blocks)
}

/// The postings of a signer over `blocks` where the runtime's
/// unique declared address path matches `signer.0`, `signer.1` is a valid SS58 address in the
/// chain's format, and the index covers the run.
fn signer_postings(
    statement: &Statement,
    blocks: &RangeInclusive<u32>,
    signer: &(String, ScalarValue),
) -> Result<Vec<(RangeInclusive<u32>, Option<lookup::Request>)>> {
    let Some(format) = statement.client.format() else { return Ok(Vec::new()) };
    let Some(Some(text)) = signer.1.try_as_str() else { return Ok(Vec::new()) };
    let Ok(bytes) = format.decode(text) else { return Ok(Vec::new()) };
    let path = shukuzo_core::schema::declaration::account_path();
    let sources = storage::Rows::changes(&statement.client, Kind::Sources, "", "", blocks)?;
    let indices =
        storage::Rows::changes(&statement.client, Kind::Index, "", &format!("{path}"), blocks)?;
    let mut signed = Vec::new();
    let mut next = Some(*blocks.start());
    for (_, span, row) in sources.typed(blocks) {
        if row.sources().1 != Some(signer.0.as_str()) {
            continue;
        }
        for (_, part, index) in indices.typed(&span) {
            if !matches!(index.definition(), Ok(Some(_))) {
                continue;
            }
            if let Some(first) = next
                && first < *part.start()
            {
                signed.push((first..=*part.start() - 1, None));
            }
            next = part.end().checked_add(1);
            if let Some((last, Some(_))) = signed.last_mut()
                && last.end().checked_add(1) == Some(*part.start())
            {
                *last = *last.start()..=*part.end();
            } else {
                let lookup =
                    lookup::Request::account(&statement.client, Occurrence::Signers, &bytes);
                signed.push((part, Some(lookup)));
            }
        }
    }
    if !signed.is_empty()
        && let Some(first) = next
        && first <= *blocks.end()
    {
        signed.push((first..=*blocks.end(), None));
    }
    Ok(signed)
}

// The key fields lead the schema in the declared hashers' order.
fn point_constraints(declaration: &storage::Declaration) -> Option<Constraints> {
    let keys = declaration.hasher_count();
    if keys == 0 {
        return None;
    }
    Some(Constraints::new_unverified(vec![Constraint::PrimaryKey((0..keys).collect())]))
}

/// The entries a relation over the runtime code reads.
fn code_entries() -> BTreeSet<Entry> {
    BTreeSet::from([Entry::Main(Entry::of(well_known_keys::CODE).into_owned())])
}

#[cfg(test)]
pub(crate) mod tests {
    use core::assert_matches;

    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::logical_expr;

    use super::*;

    type Backfill = Box<dyn FnOnce() + Send>;

    pub(crate) struct BeforeHistory(pub parking_lot::Mutex<Option<Backfill>>);

    pub(crate) fn before_history(config: &datafusion::execution::config::SessionConfig) {
        if let Some(hook) = config.get_extension::<BeforeHistory>()
            && let Some(backfill) = hook.0.lock().take()
        {
            backfill();
        }
    }

    #[test]
    fn body_coverage_refuses_the_first_block_inside_a_held_gap() {
        let held = [1..=10, 11..=14, 17..=19];
        assert_matches!(
            availability::require_kept(&held, &(7..=19)),
            Err(shukuzo_store::StoreError::MissingHistory { block: 15 })
        );
        assert_matches!(availability::require_kept(&held, &(11..=14)), Ok(()));
        assert_matches!(availability::require_kept(&held, &(17..=19)), Ok(()));
    }

    #[test]
    fn fold_scan_filter_folds_only_maximal_constant_subtrees() {
        let empty = Arc::new(DFSchema::empty());
        let context = SimplifyContext::builder().with_schema(Arc::clone(&empty)).build();
        let simplifier = ExprSimplifier::new(context);

        let mixed =
            logical_expr::col("block").eq(logical_expr::lit(1_i64) + logical_expr::lit(2_i64));
        assert_eq!(
            fold_scan_filter(&simplifier, &empty, mixed).unwrap(),
            logical_expr::col("block").eq(logical_expr::lit(3_i64))
        );

        let constant =
            (logical_expr::lit(1_i64) + logical_expr::lit(2_i64)) + logical_expr::lit(3_i64);
        assert_eq!(
            fold_scan_filter(&simplifier, &empty, constant).unwrap(),
            logical_expr::lit(6_i64)
        );

        let dead_division =
            logical_expr::col("block").eq(logical_expr::case(logical_expr::lit(true))
                .when(logical_expr::lit(false), logical_expr::lit(1_i64) / logical_expr::lit(0_i64))
                .otherwise(logical_expr::lit(42_i64))
                .unwrap());
        assert_eq!(
            fold_scan_filter(&simplifier, &empty, dead_division).unwrap(),
            logical_expr::col("block").eq(logical_expr::lit(42_i64))
        );

        let mut chain = logical_expr::col("block");
        for _ in 0..1024 {
            chain = chain + logical_expr::lit(1_i64);
        }
        let expr = chain.clone().eq(logical_expr::lit(10_i64) + logical_expr::lit(20_i64));
        assert_eq!(
            fold_scan_filter(&simplifier, &empty, expr).unwrap(),
            chain.eq(logical_expr::lit(30_i64))
        );
    }

    fn op_depth(expr: &Expr, target: Operator) -> usize {
        let mut stack = vec![(expr, 0_usize)];
        let mut max_depth = 0_usize;
        // Bound: visits each node of the finite expression tree once.
        while let Some((node, depth)) = stack.pop() {
            if let Expr::BinaryExpr(binary) = node
                && binary.op == target
            {
                let next = depth + 1;
                max_depth = max_depth.max(next);
                stack.push((&binary.left, next));
                stack.push((&binary.right, next));
            }
        }
        max_depth
    }

    #[test]
    fn balance_boolean_chains_preserves_order_and_logarithmic_depth() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key_0", DataType::UInt32, false),
            Field::new("key_1", DataType::UInt32, false),
            Field::new("text", DataType::Utf8, false),
        ]));
        let base = table::empty(schema).unwrap();

        let expected: Vec<Expr> = (0..4096_u32)
            .map(|index| {
                logical_expr::col("empty.key_0")
                    .eq(logical_expr::lit(index))
                    .and(logical_expr::col("empty.key_1").eq(logical_expr::lit(index + 1)))
            })
            .collect();
        let left_deep = utils::disjunction(expected.clone()).unwrap();
        assert_eq!(op_depth(&left_deep, Operator::Or), 4095);

        let plan =
            LogicalPlanBuilder::from(base.clone()).filter(left_deep).unwrap().build().unwrap();
        let LogicalPlan::Filter(filter) = balance_boolean_chains(plan).unwrap() else {
            panic!("expected filter plan");
        };
        assert_eq!(op_depth(&filter.predicate, Operator::Or), 12);
        assert_eq!(utils::split_binary_owned(filter.predicate, Operator::Or), expected);

        let nested_and = utils::conjunction(
            (0..8_u32).map(|index| logical_expr::col("empty.key_0").gt(logical_expr::lit(index))),
        )
        .unwrap();
        let mixed = nested_and
            .or(logical_expr::col("empty.key_1").eq(logical_expr::lit(1_u32)))
            .or(logical_expr::col("empty.key_1").eq(logical_expr::lit(2_u32)));
        let plan = LogicalPlanBuilder::from(base.clone()).filter(mixed).unwrap().build().unwrap();
        let LogicalPlan::Filter(filter) = balance_boolean_chains(plan).unwrap() else {
            panic!("expected filter plan");
        };
        let terms = utils::split_binary_owned(filter.predicate, Operator::Or);
        assert_eq!(op_depth(terms.first().unwrap(), Operator::And), 3);

        let mut add = logical_expr::col("empty.key_0");
        let mut concat = logical_expr::col("empty.text");
        for _ in 0..15 {
            add = add + logical_expr::lit(1_u32);
            concat = Expr::BinaryExpr(BinaryExpr::new(
                Box::new(concat),
                Operator::StringConcat,
                Box::new(logical_expr::lit("a")),
            ));
        }
        let untouched = add.eq(logical_expr::lit(0_u32)).and(concat.eq(logical_expr::lit("x")));
        let plan =
            LogicalPlanBuilder::from(base).filter(untouched.clone()).unwrap().build().unwrap();
        let LogicalPlan::Filter(filter) = balance_boolean_chains(plan).unwrap() else {
            panic!("expected filter plan");
        };
        assert_eq!(filter.predicate, untouched);
    }

    impl Statement {
        /// A statement pinned directly for unit tests.
        pub(crate) fn capture(client: Arc<Client>) -> Self {
            Self {
                parameters: ParamValues::List(Vec::new()),
                started: None,
                inputs: parking_lot::Mutex::new(Vec::new()),
                client,
                declarations_only: false,
            }
        }
    }
}
