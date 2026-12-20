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
use datafusion::optimizer::decorrelate_predicate_subquery::DecorrelatePredicateSubquery;
use datafusion::optimizer::optimize_projections::OptimizeProjections;
use datafusion::optimizer::push_down_filter::PushDownFilter;
use datafusion::optimizer::scalar_subquery_to_join::ScalarSubqueryToJoin;
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use datafusion::optimizer::{ApplyOrder, Optimizer, OptimizerConfig, OptimizerRule};
use datafusion::physical_plan::ExecutionPlan;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;
use shukuzo_store::availability;
use shukuzo_store::code::declared::Kind;
use shukuzo_store::import::Occurrence;
use sp_core::storage::well_known_keys;

use crate::boundary::{self, Client};
use crate::relation::{self, Fixed, UpperBound};
use crate::session::Relations;
use crate::{block, call, calls, error, events, history, lookup, runtime, status, storage, table};

/// The length of a runtime code hash, in bytes.
const CODE_HASH_BYTES: usize = 32;

/// Genesis supplies initial storage. The first block to execute is its successor.
const FIRST_EXECUTED_BLOCK: u32 = 1;

/// Table functions registered on every session.
pub(crate) const FUNCTIONS: [&str; 2] = ["events", crate::index::NAME];

/// The head's execution code: its hash and declared pallet/storage entry names.
#[derive(Debug, parity_scale_codec::Decode, parity_scale_codec::Encode)]
pub struct HeadCode {
    /// Hash of the code that executed this head.
    pub hash: [u8; CODE_HASH_BYTES],
    /// Pallets and their declared storage entries.
    pub pallets: Vec<(String, Vec<String>)>,
}

pub(crate) fn format(client: &Client) -> Option<shukuzo_core::ss58::Format> {
    crate::ss58::format(client.open().ss58_format.map(sp_core::crypto::Ss58AddressFormat::from))
}

/// A statement and the publication that supplies its relations.
pub(crate) struct Statement {
    pub parameters: ParamValues,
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

/// The declaration client bound for one statement over a catalogue's pallet schemas.
pub(crate) struct CatalogSource {
    client: parking_lot::Mutex<Option<Arc<Client>>>,
}

impl fmt::Debug for CatalogSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CatalogSource").finish_non_exhaustive()
    }
}

impl CatalogSource {
    pub(crate) fn bind(&self, client: Arc<Client>) {
        *self.client.lock() = Some(client);
    }
}

/// A pallet's declared relations: their fields, for declarations and planning alike.
#[derive(Clone, Copy)]
pub(crate) enum Catalog {
    Chain,
    Changes,
    Calls,
    Events,
}

impl Catalog {
    pub(crate) fn arm(reference: &TableReference) -> Option<Self> {
        let name = reference.catalog()?;
        [Self::Calls, Self::Events].into_iter().find(|catalog| catalog.name() == name)
    }

    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Chain => "chain",
            Self::Changes => "changes",
            Self::Calls => "calls",
            Self::Events => "events",
        }
    }
}

struct PalletSchema {
    source: Arc<CatalogSource>,
    pallet: Arc<str>,
    members: Arc<BTreeSet<String>>,
    catalog: Catalog,
    fields: parking_lot::Mutex<BTreeMap<String, Arc<dyn TableProvider>>>,
}

impl fmt::Debug for PalletSchema {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PalletSchema").field("pallet", &self.pallet).finish_non_exhaustive()
    }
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
    Point { source: Option<Point>, constraints: Option<Constraints> },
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
                let block = source.as_ref().and_then(|source| source.block);
                let cached = source.is_none();
                f.debug_struct("Point").field("block", &block).field("cached", &cached).finish()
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
            return extrinsics_schema(&statement.client, at, &mut Charge::default());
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
        Box::pin(core::future::ready(Err(DataFusionError::Internal(String::from(
            "catalog scan reached physical planning without materialization",
        )))))
    }
}

/// A table function over the account bound by the relation planner.
#[derive(Debug)]
pub(crate) struct TableFunction {
    pub name: &'static str,
}

impl TableFunctionImpl for TableFunction {
    fn call_with_args(&self, args: TableFunctionArgs<'_, '_>) -> Result<Arc<dyn TableProvider>> {
        let Some(state) = args.session().as_any().downcast_ref::<SessionState>() else {
            return Err(DataFusionError::Internal(String::from(
                "table function requires a session state",
            )));
        };
        let Some(statement) = state.config().get_extension::<Statement>() else {
            return Err(DataFusionError::Internal(format!(
                "{} called outside statement planning",
                self.name
            )));
        };
        let last = statement.client.open().head.number;
        let [Expr::Literal(value, _)] = args.exprs() else {
            return Err(DataFusionError::Plan(format!("{} takes one account", self.name)));
        };
        let (first, fields) = if self.name == "events" {
            let mut charge = Charge::default();
            (FIRST_EXECUTED_BLOCK, events::fields(&statement.client, last, None, &mut charge)?)
        } else {
            (0, crate::index::fields())
        };
        Ok(Arc::new(CatalogScan::new(
            ScanKind::Lookup { function: self.name, value: value.clone(), blocks: first..=last },
            block::time::fields(&fields),
        )))
    }
}

/// Records `name`, refused when another object of the catalog already has it.
fn reserve(names: &mut BTreeSet<TableReference>, name: &TableReference) -> Result<()> {
    if !names.insert(name.clone()) {
        return Err(DataFusionError::Plan(format!("SQL object {name} is declared more than once")));
    }
    Ok(())
}

/// Validates that the head's execution code declares no duplicate or reserved pallet/entry names.
pub(crate) fn check_head_code(open: &boundary::Open, default_schema: &str) -> Result<()> {
    let reserved =
        [TableReference::bare(default_schema), TableReference::bare("information_schema")];
    let mut head = BTreeSet::from(reserved);
    let pallets = match &open.code {
        Ok(Some(code)) => code.pallets.as_slice(),
        Ok(None) | Err(_) => &[],
    };
    for (pallet, entries) in pallets {
        reserve(&mut head, &TableReference::bare(pallet.as_str()))?;
        for entry in entries {
            reserve(&mut head, &TableReference::partial(pallet.as_str(), entry.as_str()))?;
        }
    }
    Ok(())
}

fn extrinsics_schema(client: &Client, block: u32, charge: &mut Charge) -> Result<SchemaRef> {
    let fields = storage::envelope_fields(client, block, charge)?;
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
    let mut catalogue_charge = Charge::default();
    let events_fields =
        events::fields(client, client.open().head.number, None, &mut catalogue_charge)?;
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
    let extrinsics_fields =
        extrinsics_schema(client, client.open().head.number, &mut catalogue_charge)?;
    let _ = fixed.register_table(
        String::from("extrinsics"),
        Arc::new(CatalogScan::new(ScanKind::Extrinsics { upper: None }, extrinsics_fields)),
    )?;
    let _ = fixed.register_table(
        String::from("calls"),
        Arc::new(CatalogScan::new(
            ScanKind::Calls { upper: None },
            calls::fields(client, client.open().head.number, None, &mut catalogue_charge)?,
        )),
    )?;
    let _ =
        fixed.register_table(String::from("chains"), Arc::new(table::chains(client.open())?))?;
    Ok(fixed)
}

/// The declarations through the head: fixed relations and each pallet's entries as live
/// `TableProvider`s registered in one catalog list.
pub(crate) fn declare(
    default_catalog: &str,
    default_schema: &str,
    client: &Client,
) -> Result<(MemoryCatalogProviderList, call::Functions, Arc<CatalogSource>)> {
    let source = Arc::new(CatalogSource { client: parking_lot::Mutex::new(None) });
    let fixed = fixed_schema(client)?;
    let schemas = MemoryCatalogProvider::new();
    let _ = schemas.register_schema(default_schema, Arc::new(fixed))?;
    check_head_code(client.open(), default_schema)?;
    let reserved =
        [TableReference::bare(default_schema), TableReference::bare("information_schema")];
    let mut names = BTreeSet::from(reserved);
    let changes = MemoryCatalogProvider::new();
    let mut functions = call::Functions::default();
    let last = client.open().head.number;
    let state = storage::Rows::through(Kind::Storage, last);
    let declared =
        client.declared_names(Kind::Storage, state..=state).map_err(error::remote("tables"))?;
    for (pallet, members) in declared {
        let pallet: Arc<str> = Arc::from(pallet);
        reserve(&mut names, &TableReference::bare(Arc::clone(&pallet)))?;
        functions.declare(call::Function::Entry, &pallet, &members);
        let members = Arc::new(members);
        for (catalog, family) in [(&schemas, Catalog::Chain), (&changes, Catalog::Changes)] {
            let schema = PalletSchema {
                source: Arc::clone(&source),
                pallet: Arc::clone(&pallet),
                members: Arc::clone(&members),
                catalog: family,
                fields: parking_lot::Mutex::default(),
            };
            let _ = catalog.register_schema(&pallet, Arc::new(schema))?;
        }
    }
    functions.methods(client)?;
    let catalogs = MemoryCatalogProviderList::new();
    let _ = catalogs.register_catalog(String::from(default_catalog), Arc::new(schemas));
    let _ = catalogs.register_catalog(String::from(Catalog::Changes.name()), Arc::new(changes));
    for (kind, family) in [(Kind::Call, Catalog::Calls), (Kind::Event, Catalog::Events)] {
        let catalog = MemoryCatalogProvider::new();
        for (pallet, members) in
            client.declared_names(kind, state..=state).map_err(error::remote("tables"))?
        {
            if members.is_empty() {
                continue;
            }
            let schema = PalletSchema {
                source: Arc::clone(&source),
                pallet: Arc::from(pallet.as_str()),
                members: Arc::new(members),
                catalog: family,
                fields: parking_lot::Mutex::default(),
            };
            let _ = catalog.register_schema(&pallet, Arc::new(schema))?;
        }
        let _ = catalogs.register_catalog(String::from(family.name()), Arc::new(catalog));
    }
    Ok((catalogs, functions, source))
}

impl PalletSchema {
    fn columns(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        if !self.members.contains(name) {
            return Ok(None);
        }
        if let Some(table) = self.fields.lock().get(name) {
            return Ok(Some(Arc::clone(table)));
        }
        let pallet = Arc::clone(&self.pallet);
        let entry = match self.catalog {
            Catalog::Chain => TableReference::partial(pallet, name),
            Catalog::Changes | Catalog::Calls | Catalog::Events => {
                TableReference::full(self.catalog.name(), pallet, name)
            }
        };
        let Some(client) = self.source.client.lock().clone() else {
            return Err(DataFusionError::Internal(String::from(
                "catalog schema read without a bound statement client",
            )));
        };
        let (_, [execution, _]) = client.open().declaration_key;
        let head = storage::Rows::first_block(execution.expect("a listed name has a runtime"));
        let mut charge = Charge::default();
        if let Catalog::Calls | Catalog::Events = self.catalog {
            let arm = calls::Arm { name: entry, at: head };
            let table = arm_table(&client, self.catalog, &arm, None, &mut charge)?;
            let table = Arc::clone(self.fields.lock().entry(String::from(name)).or_insert(table));
            return Ok(Some(table));
        }
        let history = storage::Declared::load(client, &entry, head)?;
        let (chain, own) = history.point(&entry, head, &mut charge)?;
        if matches!(self.catalog, Catalog::Changes) {
            let fields = storage::chain_shape(&entry, head, &chain)?.fields();
            let table: Arc<dyn TableProvider> = Arc::new(CatalogScan::new(
                ScanKind::Changes { upper: None },
                block::time::fields(&fields),
            ));
            let table = Arc::clone(self.fields.lock().entry(String::from(name)).or_insert(table));
            return Ok(Some(table));
        }
        let aligned = storage::point_shape(&entry, &chain, head)?;
        let fields = block::time::fields(&aligned.fields());
        let constraints = point_constraints(&own);
        let uncached: Arc<dyn TableProvider> = Arc::new(CatalogScan::new(
            ScanKind::Point {
                source: Some(Point { block: None, own, aligned }),
                constraints: constraints.clone(),
            },
            Arc::clone(&fields),
        ));
        let cached: Arc<dyn TableProvider> =
            Arc::new(CatalogScan::new(ScanKind::Point { source: None, constraints }, fields));
        let _ = self.fields.lock().entry(String::from(name)).or_insert(cached);
        Ok(Some(uncached))
    }
}

fn arm_table(
    client: &Client,
    catalog: Catalog,
    arm: &calls::Arm,
    upper: Option<u32>,
    charge: &mut Charge,
) -> Result<Arc<dyn TableProvider>> {
    let (kind, fields) = match catalog {
        Catalog::Events => {
            let fields = events::fields(client, arm.at, Some(arm), charge)?;
            (ScanKind::Events { upper }, block::time::fields(&fields))
        }
        Catalog::Calls => {
            let fields = calls::fields(client, arm.at, Some(arm), charge)?;
            (ScanKind::Calls { upper }, fields)
        }
        Catalog::Changes | Catalog::Chain => unreachable!("a storage name does not name an arm"),
    };
    Ok(Arc::new(CatalogScan::new(kind, fields)))
}

impl SchemaProvider for PalletSchema {
    fn table_names(&self) -> Vec<String> {
        self.members.iter().cloned().collect()
    }

    fn table<'schema: 'async_trait, 'name: 'async_trait, 'async_trait>(
        &'schema self,
        name: &'name str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<Arc<dyn TableProvider>>>> + Send + 'async_trait>>
    where
        Self: 'async_trait,
    {
        Box::pin(async move { self.columns(name) })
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
        self.members.contains(name)
    }
}

impl Statement {
    pub(crate) fn new(client: Arc<Client>, parameters: ParamValues, relations: Relations) -> Self {
        Self {
            parameters,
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
        let mut charge = Charge::default();
        let (chain, own) =
            self.storage_declarations(name, block)?.point(name, block, &mut charge)?;
        if name.catalog() == Some(Catalog::Changes.name()) {
            let fields = storage::chain_shape(name, block, &chain)?.fields();
            return Ok(Arc::new(CatalogScan::new(
                ScanKind::Changes { upper: Some(block) },
                block::time::fields(&fields),
            )));
        }
        let aligned = storage::point_shape(name, &chain, block)?;
        let fields = block::time::fields(&aligned.fields());
        let constraints = point_constraints(&own);
        Ok(Arc::new(CatalogScan::new(
            ScanKind::Point {
                source: Some(Point { block: Some(block), own, aligned }),
                constraints,
            },
            fields,
        )))
    }

    pub(crate) fn arm_provider(
        &self,
        catalog: Catalog,
        name: TableReference,
        at: u32,
    ) -> Result<Arc<dyn TableProvider>> {
        arm_table(&self.client, catalog, &calls::Arm { name, at }, Some(at), &mut Charge::default())
    }

    /// Builds a lightweight versioned fixed-relation provider for `blocks`/`events`/`extrinsics`
    /// with `VERSION AS OF` / `TIMESTAMP AS OF`.
    pub(crate) fn fixed_version_provider(
        &self,
        name: &str,
        block: u32,
    ) -> Result<Arc<dyn TableProvider>> {
        let mut charge = Charge::default();
        let (kind, schema) = match name {
            "blocks" => (ScanKind::Blocks { upper: Some(block) }, block::fields()),
            "events" => {
                let fields = events::fields(&self.client, block, None, &mut charge)?;
                (ScanKind::Events { upper: Some(block) }, block::time::fields(&fields))
            }
            "calls" => (
                ScanKind::Calls { upper: Some(block) },
                calls::fields(&self.client, block, None, &mut charge)?,
            ),
            "extrinsics" => (
                ScanKind::Extrinsics { upper: Some(block) },
                extrinsics_schema(&self.client, block, &mut charge)?,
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
    collect_scans(state, statement, &pushed, None, &[], &mut collected)?;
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

fn unwrap_get_field(expr: &Expr) -> Option<(&Column, Vec<String>)> {
    let mut fields = Vec::new();
    let mut current = expr;
    // Bound: unwraps one get_field call per pass until reaching its base expression.
    while let Expr::ScalarFunction(func) = current {
        if !func.name().eq_ignore_ascii_case("get_field") {
            break;
        }
        let [base, field_expr] = func.args.as_slice() else { break };
        let Expr::Literal(
            ScalarValue::Utf8(Some(name))
            | ScalarValue::Utf8View(Some(name))
            | ScalarValue::LargeUtf8(Some(name)),
            _,
        ) = field_expr
        else {
            break;
        };
        fields.push(name.clone());
        current = base;
    }
    if fields.is_empty() {
        return None;
    }
    if let Expr::Column(column) = current {
        fields.reverse();
        Some((column, fields))
    } else {
        None
    }
}

fn collect_expr_uses(mut expr: &Expr, uses: &mut ColumnUses) {
    // Bound: unwraps one Alias layer per pass until reaching its inner expression.
    while let Expr::Alias(alias) = expr {
        expr = &alias.expr;
    }
    if let Some((column, path)) = unwrap_get_field(expr) {
        record_use(uses, &column.name, ColumnUse::Paths(BTreeSet::from([path])));
        return;
    }
    if let Expr::Column(column) = expr {
        record_use(uses, &column.name, ColumnUse::Whole);
        return;
    }
    let Ok(_) = expr.apply(|sub| {
        if core::ptr::eq(sub, expr) {
            return Ok(TreeNodeRecursion::Continue);
        }
        if let Some((column, path)) = unwrap_get_field(sub) {
            record_use(uses, &column.name, ColumnUse::Paths(BTreeSet::from([path])));
            return Ok(TreeNodeRecursion::Jump);
        }
        if let Expr::Column(column) = sub {
            record_use(uses, &column.name, ColumnUse::Whole);
            return Ok(TreeNodeRecursion::Jump);
        }
        Ok(TreeNodeRecursion::Continue)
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
        if let Expr::Column(column) = stripped {
            record_use(&mut child, &column.name, out_use);
        } else if let Some((column, prefix)) = unwrap_get_field(stripped) {
            let paths = append_member_paths(prefix, out_use);
            record_use(&mut child, &column.name, ColumnUse::Paths(paths));
        } else {
            collect_expr_uses(stripped, &mut child);
        }
    }
    child
}

fn append_member_paths(prefix: Vec<String>, out_use: ColumnUse) -> BTreeSet<Vec<String>> {
    match out_use {
        ColumnUse::Whole => BTreeSet::from([prefix]),
        ColumnUse::Paths(suffixes) => {
            let mut combined = BTreeSet::new();
            for mut suffix in suffixes {
                let mut full = prefix.clone();
                full.append(&mut suffix);
                let _ = combined.insert(full);
            }
            combined
        }
    }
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
        None => ColumnUses::new(),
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
    signer: Option<(String, ScalarValue)>,
}

struct PlannedPoint {
    block: u32,
    aligned: Arc<storage::Aligned>,
    own: Arc<storage::Declaration>,
    lookup: storage::Lookup,
    writes: Option<RangeInclusive<u32>>,
}

struct PlannedLookup {
    events: bool,
    entry: Entry,
    value: ScalarValue,
    blocks: RangeInclusive<u32>,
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
fn collect_scans(
    state: &SessionState,
    statement: &Statement,
    plan: &LogicalPlan,
    parent_uses: Option<&ColumnUses>,
    parent_filters: &[Expr],
    collected: &mut Vec<PlannedScan>,
) -> Result<()> {
    if let LogicalPlan::TableScan(scan) = plan {
        if let Ok(provider) = datasource::source_as_provider(&scan.source)
            && let Some(catalog_scan) = provider.downcast_ref::<CatalogScan>()
        {
            let projection = scan_projection(scan, parent_uses);
            let prepared =
                plan_scan(state, statement, catalog_scan, scan, parent_filters, projection)?;
            collected.push(prepared);
        }
        return Ok(());
    }
    let _ = plan.apply_subqueries(|sub| {
        collect_scans(state, statement, sub, None, &[], collected)?;
        Ok(TreeNodeRecursion::Continue)
    })?;
    collect_child_scans(state, statement, plan, parent_uses, parent_filters, collected)
}

fn collect_child_scans(
    state: &SessionState,
    statement: &Statement,
    plan: &LogicalPlan,
    parent_uses: Option<&ColumnUses>,
    parent_filters: &[Expr],
    collected: &mut Vec<PlannedScan>,
) -> Result<()> {
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only scan-transparent operators propagate uses or filters to their child"
    )]
    match plan {
        LogicalPlan::Explain(explain) => {
            collect_scans(state, statement, &explain.plan, None, &[], collected)
        }
        LogicalPlan::Projection(projection) => {
            let child_uses = propagate_projection(projection, parent_uses);
            collect_scans(state, statement, &projection.input, Some(&child_uses), &[], collected)
        }
        LogicalPlan::SubqueryAlias(alias) => {
            collect_scans(state, statement, &alias.input, parent_uses, parent_filters, collected)
        }
        LogicalPlan::Filter(filter) => {
            let merged = uses_with_exprs(parent_uses, core::slice::from_ref(&filter.predicate));
            let mut filters = Vec::from(parent_filters);
            filters.push(filter.predicate.clone());
            collect_scans(state, statement, &filter.input, merged.as_ref(), &filters, collected)
        }
        LogicalPlan::Sort(sort) => {
            let exprs: Vec<&Expr> = sort.expr.iter().map(|item| &item.expr).collect();
            let merged = uses_with_expr_refs(parent_uses, &exprs);
            collect_scans(state, statement, &sort.input, merged.as_ref(), parent_filters, collected)
        }
        LogicalPlan::Limit(limit) => {
            collect_scans(state, statement, &limit.input, parent_uses, &[], collected)
        }
        other => {
            for child in other.inputs() {
                collect_scans(state, statement, child, None, &[], collected)?;
            }
            Ok(())
        }
    }
}

fn uses_with_exprs(parent: Option<&ColumnUses>, exprs: &[Expr]) -> Option<ColumnUses> {
    let mut merged = parent.cloned()?;
    for expr in exprs {
        collect_expr_uses(expr, &mut merged);
    }
    Some(merged)
}

fn uses_with_expr_refs(parent: Option<&ColumnUses>, exprs: &[&Expr]) -> Option<ColumnUses> {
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
            let built = build_scan_plan(self.statement, scan, prepared)?;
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
    parent_filters: &[Expr],
    projection: storage::Projection,
) -> Result<PlannedScan> {
    let name = &scan.table_name;
    let last = statement.client.open().head.number;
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
        if let ScanKind::Changes { upper } = &catalog_scan.kind {
            let at = upper.unwrap_or(last);
            let mut charge = Charge::default();
            let (chain, _) =
                statement.storage_declarations(name, at)?.point(name, at, &mut charge)?;
            let fields = storage::chain_shape(name, at, &chain)?.fields();
            return Ok(PlannedScan::Empty { schema: block::time::fields(&fields) });
        }
        return Ok(PlannedScan::Empty { schema: Arc::clone(&catalog_scan.schema) });
    }
    match &catalog_scan.kind {
        ScanKind::Fixed(fixed) => Ok(PlannedScan::Fixed(*fixed)),
        ScanKind::Blocks { upper } => plan_blocks_scan(statement, *upper, &filters),
        ScanKind::Events { upper } => {
            plan_events_scan(statement, &catalog_scan.schema, name, *upper, &filters, &projection)
        }
        ScanKind::Calls { upper } | ScanKind::Extrinsics { upper } => {
            plan_extrinsics_scan(statement, catalog_scan, name, *upper, &filters, projection)
        }
        ScanKind::Point { source, constraints: _ } => {
            plan_point_scan(statement, name, source.as_ref(), &filters)
        }
        ScanKind::Changes { upper } => {
            plan_changes_scan(statement, name, *upper, &filters, projection)
        }
        ScanKind::Lookup { function: _, value: _, blocks: _ } => {
            plan_lookup_scan(statement, &catalog_scan.kind, &filters)
        }
    }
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
        let fields =
            events::fields(&statement.client, cap, arm.as_deref(), &mut Charge::default())?;
        return Ok(PlannedScan::Empty { schema: block::time::fields(&fields) });
    }
    Ok(PlannedScan::Events { blocks, arm, fields: events::RecordFields::Aligned })
}

fn plan_lookup_scan(
    statement: &Statement,
    kind: &ScanKind,
    filters: &ScanFilters<'_>,
) -> Result<PlannedScan> {
    let ScanKind::Lookup { function, value, blocks } = kind else {
        unreachable!("plan_lookup_scan only handles Lookup scans");
    };
    let events = *function == "events";
    let entry = Entry::Index(shukuzo_core::schema::declaration::account_path());
    let blocks =
        relation::block_bounds(filters.filters, "block", blocks.clone(), UpperBound::Clamp);
    let blocks = select_blocks(statement, blocks, filters.times)?;
    Ok(PlannedScan::Lookup(Box::new(PlannedLookup { events, entry, value: value.clone(), blocks })))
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

fn plan_extrinsics_scan(
    statement: &Statement,
    catalog_scan: &CatalogScan,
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
    let address = relation::address_equality(filters.filters);
    if address.is_some()
        && let Some(columns) = &mut projection.columns
    {
        let _ = columns.insert(String::from("address"));
    }
    let written = envelope(&projection);
    let is_call = matches!(catalog_scan.kind, ScanKind::Calls { upper: _ });
    if written.is_none() && Catalog::arm(name).is_none() {
        let relation = if is_call {
            history::Relation::Calls {
                schema: Arc::clone(&catalog_scan.schema),
                name: name.clone(),
            }
        } else {
            history::Relation::BodyPositions
        };
        return Ok(PlannedScan::Extrinsics(Box::new(PlannedExtrinsics {
            blocks,
            relation,
            signer: None,
        })));
    }
    let calls = if is_call {
        let arm = Catalog::arm(name).map(|_| calls::Arm { name: name.clone(), at: cap });
        let read = calls::Read::try_new(statement, arm.as_ref(), &blocks)?;
        Some(Arc::new(read))
    } else {
        None
    };
    let (aligned, source) = storage::bodies(
        statement,
        name,
        &blocks,
        &projection,
        if is_call { None } else { written },
        calls.as_deref(),
    )?;
    let relation = history::Relation::AlignedBodies { aligned: Arc::new(aligned), source, calls };
    let signer = address.filter(|_| {
        is_call
            || !filters
                .filters
                .iter()
                .any(|filter| relation::hash_equality(filter, "hash").is_some())
    });
    if statement.declarations_only {
        return Ok(PlannedScan::Empty { schema: Arc::clone(&catalog_scan.schema) });
    }
    Ok(PlannedScan::Extrinsics(Box::new(PlannedExtrinsics { blocks, relation, signer })))
}

fn plan_point_scan(
    statement: &Statement,
    name: &TableReference,
    source: Option<&Point>,
    filters: &ScanFilters<'_>,
) -> Result<PlannedScan> {
    let last = statement.client.open().head.number;
    let Point { block, own, aligned } = match source {
        Some(point) => point.clone(),
        None => {
            let mut charge = Charge::default();
            let (chain, own) =
                statement.storage_declarations(name, last)?.point(name, last, &mut charge)?;
            let aligned = storage::point_shape(name, &chain, last)?;
            Point { block: None, own, aligned }
        }
    };
    let at = block.unwrap_or(last);
    let keys = relation::key_equalities(filters.filters);
    let lookup = storage::lookup(statement, &own, &keys, storage::KeyScope::Exact)?;
    let writes = if filters.projected_time == TimeProjection::Included || filters.times.is_some() {
        let clock = statement.client.open().clock.clone().map_err(error::remote("timestamp"))?;
        let state_start = *clock.start() - 1;
        let narrowed_blocks =
            relation::block_bounds(filters.filters, "block", state_start..=at, UpperBound::Clamp);
        let narrowed_blocks = select_blocks(statement, narrowed_blocks, filters.times)?;
        block::time::require_span(&statement.client, &narrowed_blocks, &narrowed_blocks)?;
        if filters.times.is_some() || narrowed_blocks != (state_start..=at) {
            Some(narrowed_blocks)
        } else {
            None
        }
    } else {
        None
    };
    Ok(PlannedScan::Point(Box::new(PlannedPoint { block: at, aligned, own, lookup, writes })))
}

fn plan_changes_scan(
    statement: &Statement,
    name: &TableReference,
    upper: Option<u32>,
    filters: &ScanFilters<'_>,
    projection: storage::Projection,
) -> Result<PlannedScan> {
    let (last, blocks) =
        history_bounds(filters.filters, 0, statement.client.open().head.number, upper);
    let declared = statement.storage_declarations(name, last)?;
    let mut charge = Charge::default();
    let (chain, _) = declared.point(name, last, &mut charge)?;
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
        runs.extend(declared.runs(name, part, &mut charge)?);
    }
    let keys = relation::key_equalities(filters.filters);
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
    let mut writes = None;
    let provider: Arc<dyn TableProvider> = match prepared {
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
            extrinsics.signer.as_ref(),
        )?),
        PlannedScan::Point(point) => {
            writes = point.writes;
            Arc::new(storage::table(
                statement,
                point.block,
                point.aligned,
                &point.own,
                point.lookup,
            )?)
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
    };
    if provider.schema().index_of("block").is_ok()
        && provider.schema().index_of("timestamp").is_err()
    {
        Ok(Arc::new(block::time::projected(provider, Arc::clone(&statement.client), writes)?))
    } else {
        Ok(provider)
    }
}

fn build_scan_plan(
    statement: &Statement,
    scan: &TableScan,
    prepared: PlannedScan,
) -> Result<LogicalPlan> {
    let provider = build_provider(statement, scan, prepared)?;
    let inner_plan = if let Some(view) = provider.downcast_ref::<ViewTable>() {
        view.logical_plan().clone()
    } else {
        LogicalPlanBuilder::scan(
            scan.table_name.clone(),
            datasource::provider_as_source(provider),
            None,
        )?
        .build()?
    };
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
    let table: Arc<dyn TableProvider> = match fixed {
        Fixed::Runtimes => Arc::new(runtime::table(Arc::clone(&statement.client))?),
        Fixed::Metadata => Arc::new(crate::metadata::Metadata {
            name: name.clone(),
            client: Arc::clone(&statement.client),
        }),
    };
    let plan =
        LogicalPlanBuilder::scan("input", datasource::provider_as_source(table), None)?.build()?;
    Ok(Arc::new(status::table(statement, plan, Some(code_entries()), blocks)?))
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
    Ok(Arc::new(status::table(
        statement,
        table.logical_plan().clone(),
        Some(BTreeSet::new()),
        blocks,
    )?))
}

fn build_changes(statement: &Statement, changes: PlannedChanges) -> Result<ViewTable> {
    if changes.blocks.is_empty() {
        let fields =
            storage::chain_shape(&changes.name, *changes.from_range.end(), &changes.chain)?
                .fields();
        return Ok(ViewTable::new(table::empty(fields)?, None));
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
    signer: Option<&(String, ScalarValue)>,
) -> Result<ViewTable> {
    let entry = Entry::Extrinsics;
    let postings = match signer {
        Some(signer) => signer_postings(statement, &blocks, signer)?,
        None => Vec::new(),
    };
    let plan = history::read(statement, blocks.clone(), relation, postings)?;
    status::table(statement, plan, Some(BTreeSet::from([entry])), blocks)
}

/// The postings of a signer over `blocks` where the runtime's
/// unique declared address path matches `signer.0`, `signer.1` is a valid SS58 address in the
/// chain's format, and the index covers the run.
fn signer_postings(
    statement: &Statement,
    blocks: &RangeInclusive<u32>,
    signer: &(String, ScalarValue),
) -> Result<Vec<(RangeInclusive<u32>, Option<lookup::Request>)>> {
    let Some(format) = format(&statement.client) else { return Ok(Vec::new()) };
    let Some(Some(text)) = signer.1.try_as_str() else { return Ok(Vec::new()) };
    let Ok(bytes) = format.decode(text) else { return Ok(Vec::new()) };
    let literal = ScalarValue::FixedSizeBinary(32, Some(Vec::from(bytes.as_slice())));
    let path = shukuzo_core::schema::declaration::account_path();
    let mut charge = Charge::default();
    let sources =
        storage::Rows::changes(&statement.client, Kind::Sources, "", "", blocks, &mut charge)?;
    let indices = storage::Rows::changes(
        &statement.client,
        Kind::Index,
        "",
        &format!("{path}"),
        blocks,
        &mut charge,
    )?;
    let entry = Entry::Index(path);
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
            charge.reserve(&mut signed, 2).map_err(lookup::memory)?;
            if let Some(first) = next
                && first < *part.start()
            {
                signed.push((first..=*part.start() - 1, None));
            }
            next = part.end().checked_add(1);
            let lookup = lookup::Request::new(statement, &entry, Occurrence::Signers, &literal);
            signed.push((part, Some(lookup)));
        }
    }
    if !signed.is_empty()
        && let Some(first) = next
        && first <= *blocks.end()
    {
        charge.reserve(&mut signed, 1).map_err(lookup::memory)?;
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
                inputs: parking_lot::Mutex::new(Vec::new()),
                client,
                declarations_only: false,
            }
        }
    }
}
