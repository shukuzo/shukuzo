use core::ops::RangeInclusive;
use core::pin::Pin;
use std::collections::{BTreeMap, BTreeSet, btree_map};
use std::fmt;
use std::sync::{Arc, OnceLock};

use arrow::datatypes::SchemaRef;
use datafusion::catalog::view::ViewTable;
use datafusion::catalog::{
    CatalogProvider as _, CatalogProviderList as _, MemoryCatalogProvider,
    MemoryCatalogProviderList, MemorySchemaProvider, SchemaProvider, TableFunctionArgs,
    TableFunctionImpl, TableProvider,
};
use datafusion::common::tree_node::{Transformed, TreeNode as _, TreeNodeRecursion};
use datafusion::common::{
    Column, Constraint, Constraints, DFSchema, DataFusionError, ParamValues, Result, ScalarValue,
    TableReference,
};
use datafusion::datasource;
use datafusion::datasource::empty::EmptyTable;
use datafusion::execution::SessionState;
use datafusion::logical_expr::simplify::SimplifyContext;
use datafusion::logical_expr::{
    Expr, LogicalPlan, LogicalPlanBuilder, TableProviderFilterPushDown, TableScan, TableType, utils,
};
use datafusion::optimizer::Optimizer;
use datafusion::optimizer::decorrelate_predicate_subquery::DecorrelatePredicateSubquery;
use datafusion::optimizer::optimize_projections::OptimizeProjections;
use datafusion::optimizer::push_down_filter::PushDownFilter;
use datafusion::optimizer::scalar_subquery_to_join::ScalarSubqueryToJoin;
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use datafusion::physical_plan::ExecutionPlan;
use frame_metadata::RuntimeMetadata;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;
use shukuzo_core::schema::declaration::Address;
use shukuzo_kernel::limits::Depth;
use shukuzo_store::code::declared::{Held, Kind};
use shukuzo_store::finality::Finalized;
use shukuzo_store::import::{History, LookupSource, Occurrence, Requested};
use shukuzo_store::{ReadView, Store, availability, code};
use sp_core::storage::well_known_keys;

use crate::preparation::Preparation;
use crate::relation::{self, Fixed, UpperBound};
use crate::session::Relations;
use crate::{
    block, call, calls, error, events, history, lookup, runtime, session, ss58, status, storage,
    table,
};

/// The width of a metadata identity in bytes.
pub(crate) const IDENTITY_LEN: usize = 32;

/// The length of a runtime code hash, in bytes.
const CODE_HASH_BYTES: usize = 32;

/// Table functions registered on every session.
pub(crate) const FUNCTIONS: [&str; 2] = ["events", crate::index::NAME];

pub(crate) struct Tables {
    pub store: Arc<Store>,
    pub head: Finalized,
    /// The code that executed the head, which types its relations; a bootstrap block keeps none.
    pub code: Option<HeadCode>,
    pub code_error: Option<Arc<DataFusionError>>,
}

/// The head's execution code: its hash and declared pallet/storage entry names.
pub(crate) struct HeadCode {
    pub hash: [u8; CODE_HASH_BYTES],
    pub pallets: Vec<(String, Vec<String>)>,
}

/// One statement's captures: the code history its typed providers share and the imported history
/// its relations read. Its providers hold what they read, so dropping it after status is read
/// releases what remains.
pub(crate) struct Statement {
    pub tables: Arc<Tables>,
    pub pool: Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
    pub parameters: ParamValues,
    pub inputs: parking_lot::Mutex<Vec<status::Input>>,
    pub fields: FieldOwners,
    #[expect(
        clippy::disallowed_types,
        reason = "the first provider that needs the preparation builds it, and later providers of the statement read it"
    )]
    pub preparation: OnceLock<Arc<Preparation>>,
    #[expect(
        clippy::disallowed_types,
        reason = "the statement captures its imported history once during materialization"
    )]
    pub captured: OnceLock<Arc<History>>,
    /// The publication that owns the inputs while planning and result status choose them.
    pub view: ReadView,
    pub declarations_only: bool,
}

impl fmt::Debug for Statement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Statement").field("head", &self.tables.head.hash()).finish_non_exhaustive()
    }
}

/// Keeps the reservations shared by the fields exported from a statement.
pub(crate) type FieldOwner = Arc<dyn Send + Sync>;
pub(crate) type FieldOwners = Arc<parking_lot::Mutex<Vec<FieldOwner>>>;

/// The declaration history shared by a catalogue's pallet schemas.
#[derive(Debug)]
struct CatalogSource {
    store: Arc<Store>,
    key: (u64, [Option<u32>; 2]),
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
    pallet: String,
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

enum ScanKind {
    Fixed(Fixed),
    Blocks {
        upper: Option<u32>,
    },
    Events {
        arm: Option<TableReference>,
        upper: Option<u32>,
    },
    Calls {
        upper: Option<u32>,
        arm: Option<TableReference>,
    },
    Extrinsics {
        upper: Option<u32>,
    },
    Point {
        name: TableReference,
        block: Option<u32>,
        constraints: Option<Constraints>,
        cached: bool,
    },
    Changes {
        name: TableReference,
        upper: Option<u32>,
    },
    Lookup {
        function: &'static str,
        entry: Entry,
        value: ScalarValue,
        blocks: RangeInclusive<u32>,
    },
}

impl fmt::Debug for ScanKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Fixed(fixed) => f.debug_tuple("Fixed").field(fixed).finish(),
            Self::Blocks { upper } => f.debug_struct("Blocks").field("upper", upper).finish(),
            Self::Events { upper, arm } => {
                f.debug_struct("Events").field("upper", upper).field("arm", arm).finish()
            }
            Self::Calls { upper, arm } => {
                f.debug_struct("Calls").field("upper", upper).field("arm", arm).finish()
            }
            Self::Extrinsics { upper } => {
                f.debug_struct("Extrinsics").field("upper", upper).finish()
            }
            Self::Point { name, block, cached, constraints: _ } => f
                .debug_struct("Point")
                .field("name", name)
                .field("block", block)
                .field("cached", cached)
                .finish(),
            Self::Changes { name, upper } => {
                f.debug_struct("Changes").field("name", name).field("upper", upper).finish()
            }
            Self::Lookup { function, entry, value: _, blocks } => f
                .debug_struct("Lookup")
                .field("function", function)
                .field("entry", entry)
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
            return extrinsics_schema(&statement.view, at, &mut statement.declaration_charge()?);
        }
        Ok(Arc::clone(&self.schema))
    }

    fn new(kind: ScanKind, schema: SchemaRef) -> Self {
        Self { kind, schema }
    }
}

impl TableProvider for CatalogScan {
    fn constraints(&self) -> Option<&Constraints> {
        let ScanKind::Point { constraints, name: _, block: _, cached: _ } = &self.kind else {
            return None;
        };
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
        _projection: Option<&'proj Vec<usize>>,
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

/// Stock `DataFusion` table function resolving its arguments against the active statement.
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
        let resolved: Vec<Expr> = args
            .exprs()
            .iter()
            .cloned()
            .map(|expr| relation::resolve_placeholders(expr, &statement.parameters))
            .collect::<Result<_>>()?;
        let values = relation::simplified(state.config_options(), resolved)?;
        let last = statement.tables.head.header().number;
        let [value] = values.as_slice() else {
            return Err(DataFusionError::Plan(format!("{} takes one account", self.name)));
        };
        let schema = if self.name == "events" {
            let mut charge = statement.declaration_charge()?;
            let fields = events::fields(&statement.view, last, None, &mut charge)?;
            block::time::fields(&fields)
        } else {
            block::time::fields(&crate::index::fields())
        };
        Ok(Arc::new(CatalogScan::new(
            ScanKind::Lookup {
                function: self.name,
                entry: Entry::Index(shukuzo_core::schema::declaration::account_path()),
                value: value.clone(),
                blocks: 0..=last,
            },
            schema,
        )))
    }
}

impl Tables {
    pub(crate) fn new(view: &ReadView, head: Finalized) -> Result<Self> {
        let store = Arc::clone(view.store());
        let (code, code_error) = match Self::execution_code(view, &head) {
            Ok(code) => (code, None),
            Err(failure) => {
                let block = head.header().number;
                (
                    None,
                    Some(Arc::new(failure.context(format!("runtime metadata at block {block}")))),
                )
            }
        };
        Ok(Self { store, head, code, code_error })
    }

    /// The head's execution code, which typed relations require.
    pub(crate) fn code(&self) -> Result<&HeadCode> {
        if let Some(failure) = &self.code_error {
            return Err(DataFusionError::from(failure));
        }
        let Some(code) = self.code.as_ref() else {
            return Err(DataFusionError::Plan(format!(
                "no code that executed head {} is kept, so it has no typed relations",
                self.head.header().number
            )));
        };
        Ok(code)
    }

    fn execution_code(view: &ReadView, head: &Finalized) -> Result<Option<HeadCode>> {
        // reason: the imported state has no retained parent.
        // Untyped relations still exist; typed relations need that parent's captured code.
        let history =
            view.first_history_point().map_err(error::external("tables"))?..=head.header().number;
        let selection = if history.is_empty() {
            None
        } else {
            let (parent, call_state) = code::state(head.header().number);
            let captured = view
                .code_history(head, parent..=parent, call_state, None)
                .map_err(error::external("tables"))?;
            let source = captured.sources().next().and_then(|(_, source)| source);
            source
                .map(|source| source.prepare(call_state))
                .transpose()
                .map_err(error::external("tables"))?
                .flatten()
        };
        match selection {
            Some(selection) => {
                let hash = selection.code().hash();
                let metadata = selection.code().metadata().map_err(error::external("tables"))?;
                let pallets = declared_pallets(&metadata.original().1)?;
                Ok(Some(HeadCode { hash, pallets }))
            }
            None => Ok(None),
        }
    }
}

macro_rules! collect_pallets {
    ($native:ident) => {
        $native
            .pallets
            .iter()
            .map(|pallet| {
                let entries = match pallet.storage.as_ref() {
                    Some(storage) => {
                        storage.entries.iter().map(|entry| entry.name.clone()).collect()
                    }
                    None => Vec::new(),
                };
                (pallet.name.clone(), entries)
            })
            .collect()
    };
}

/// The pallet and storage entry names `metadata` declares, requiring portable metadata.
fn declared_pallets(metadata: &RuntimeMetadata) -> Result<Vec<(String, Vec<String>)>> {
    #[expect(clippy::wildcard_enum_match_arm, reason = "only V14 to V16 carry portable metadata")]
    match metadata {
        RuntimeMetadata::V14(native) => Ok(collect_pallets!(native)),
        RuntimeMetadata::V15(native) => Ok(collect_pallets!(native)),
        RuntimeMetadata::V16(native) => Ok(collect_pallets!(native)),
        _ => Err(DataFusionError::Plan(String::from("typed relations require portable metadata"))),
    }
}

/// Records `name`, refused when another object of the catalog already has it.
fn reserve(names: &mut BTreeSet<TableReference>, name: &TableReference) -> Result<()> {
    if !names.insert(name.clone()) {
        return Err(DataFusionError::Plan(format!("SQL object {name} is declared more than once")));
    }
    Ok(())
}

fn extrinsics_schema(view: &ReadView, block: u32, charge: &mut Charge) -> Result<SchemaRef> {
    let fields = storage::body_fields(view, block, charge)?;
    let body = table::extrinsics(table::empty(table::views(&fields))?)?;
    Ok(block::time::fields(&body.schema()))
}

fn fixed_schema(tables: &Tables, view: &ReadView) -> Result<MemorySchemaProvider> {
    let fixed = MemorySchemaProvider::new();
    for relation in Fixed::ALL {
        let _ = fixed.register_table(
            String::from(relation.name()),
            Arc::new(CatalogScan::new(ScanKind::Fixed(relation), relation.fields())),
        )?;
    }
    let mut catalogue_charge = Charge::default();
    let events_fields =
        events::fields(view, tables.head.header().number, None, &mut catalogue_charge)?;
    let _ = fixed.register_table(
        String::from("blocks"),
        Arc::new(CatalogScan::new(ScanKind::Blocks { upper: None }, block::fields())),
    )?;
    let _ = fixed.register_table(
        String::from("events"),
        Arc::new(CatalogScan::new(
            ScanKind::Events { arm: None, upper: None },
            block::time::fields(&events_fields),
        )),
    )?;
    let extrinsics_fields =
        extrinsics_schema(view, tables.head.header().number, &mut catalogue_charge)?;
    let _ = fixed.register_table(
        String::from("extrinsics"),
        Arc::new(CatalogScan::new(ScanKind::Extrinsics { upper: None }, extrinsics_fields)),
    )?;
    let _ = fixed.register_table(
        String::from("calls"),
        Arc::new(CatalogScan::new(
            ScanKind::Calls { arm: None, upper: None },
            calls::fields(view, tables.head.header().number, None, &mut catalogue_charge)?,
        )),
    )?;
    let _ = fixed.register_table(String::from("chains"), Arc::new(table::chains(tables)?))?;
    Ok(fixed)
}

/// The declarations through the head: fixed relations and each pallet's entries as live
/// `TableProvider`s registered in one catalog list.
pub(crate) fn declare(
    default_catalog: &str,
    default_schema: &str,
    tables: &Arc<Tables>,
    view: &ReadView,
    key: &(u64, [Option<u32>; 2]),
) -> Result<(MemoryCatalogProviderList, call::Functions)> {
    let fixed = fixed_schema(tables, view)?;
    let code = if tables.code.is_some() { Some(tables.code()?) } else { None };
    let source = Arc::new(CatalogSource { store: Arc::clone(&tables.store), key: *key });
    let schemas = MemoryCatalogProvider::new();
    let _ = schemas.register_schema(default_schema, Arc::new(fixed))?;
    let reserved =
        [TableReference::bare(default_schema), TableReference::bare("information_schema")];
    // reason: the declared names are a map, so only the head's own metadata shows a pallet or
    // an entry it declares twice.
    let mut head = BTreeSet::from(reserved.clone());
    let pallets = match code {
        Some(code) => code.pallets.as_slice(),
        None => &[],
    };
    for (pallet, entries) in pallets {
        reserve(&mut head, &TableReference::bare(pallet.as_str()))?;
        for entry in entries {
            reserve(&mut head, &TableReference::partial(pallet.as_str(), entry.as_str()))?;
        }
    }
    let mut names = BTreeSet::from(reserved);
    let changes = MemoryCatalogProvider::new();
    let mut functions = call::Functions::default();
    let last = tables.head.header().number;
    let state = storage::Rows::through(Kind::Storage, last);
    let declared =
        view.declared_names(Kind::Storage, state..=state).map_err(error::external("tables"))?;
    for (pallet, members) in declared {
        reserve(&mut names, &TableReference::bare(pallet.as_str()))?;
        functions.declare(call::Function::Entry, &pallet, &members);
        let members = Arc::new(members);
        for (catalog, family) in [(&schemas, Catalog::Chain), (&changes, Catalog::Changes)] {
            let schema = PalletSchema {
                source: Arc::clone(&source),
                pallet: pallet.clone(),
                members: Arc::clone(&members),
                catalog: family,
                fields: parking_lot::Mutex::default(),
            };
            let _ = catalog.register_schema(&pallet, Arc::new(schema))?;
        }
    }
    functions.methods(view, last)?;
    let catalogs = MemoryCatalogProviderList::new();
    let _ = catalogs.register_catalog(String::from(default_catalog), Arc::new(schemas));
    let _ = catalogs.register_catalog(String::from(Catalog::Changes.name()), Arc::new(changes));
    for (kind, family) in [(Kind::Call, Catalog::Calls), (Kind::Event, Catalog::Events)] {
        let catalog = MemoryCatalogProvider::new();
        for (pallet, members) in
            view.declared_names(kind, state..=state).map_err(error::external("tables"))?
        {
            if members.is_empty() {
                continue;
            }
            let schema = PalletSchema {
                source: Arc::clone(&source),
                pallet: pallet.clone(),
                members: Arc::new(members),
                catalog: family,
                fields: parking_lot::Mutex::default(),
            };
            let _ = catalog.register_schema(&pallet, Arc::new(schema))?;
        }
        let _ = catalogs.register_catalog(String::from(family.name()), Arc::new(catalog));
    }
    Ok((catalogs, functions))
}

impl PalletSchema {
    fn columns(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        if !self.members.contains(name) {
            return Ok(None);
        }
        if let Some(table) = self.fields.lock().get(name) {
            return Ok(Some(Arc::clone(table)));
        }
        let entry = TableReference::partial(self.pallet.as_str(), name);
        let (revision, [execution, _]) = self.source.key;
        let head = storage::Rows::first_block(execution.expect("a listed name has a runtime"));
        let view = self.source.store.read_view();
        let (current, [selected, _]) =
            view.declaration_key(head).map_err(error::external("declarations"))?;
        if (current, selected) != (revision, execution) {
            return Err(DataFusionError::Plan(format!(
                "the declaration history for {entry} at block {head} changed after the catalogue was opened"
            )));
        }
        // The shared catalogue has no statement pool.
        let mut charge = Charge::default();
        if let Catalog::Calls | Catalog::Events = self.catalog {
            let arm = calls::Arm { name: entry, at: head };
            let table = arm_table(&view, self.catalog, arm, None, &mut charge)?;
            let table = Arc::clone(self.fields.lock().entry(String::from(name)).or_insert(table));
            return Ok(Some(table));
        }
        let history = storage::Declared::read(&view, &entry, head, Charge::default())?;
        let (chain, own) = history.point(&entry, head, &mut charge)?;
        if matches!(self.catalog, Catalog::Changes) {
            let fields = storage::chain_shape(None, &entry, head, &chain)?.fields();
            let table: Arc<dyn TableProvider> = Arc::new(CatalogScan::new(
                ScanKind::Changes { name: entry, upper: None },
                block::time::fields(&table::views(&fields)),
            ));
            let table = Arc::clone(self.fields.lock().entry(String::from(name)).or_insert(table));
            return Ok(Some(table));
        }
        let fields = point_fields(None, &entry, &chain, head)?;
        let constraints = point_constraints(&own);
        let uncached: Arc<dyn TableProvider> = Arc::new(CatalogScan::new(
            ScanKind::Point {
                name: entry.clone(),
                block: None,
                constraints: constraints.clone(),
                cached: false,
            },
            Arc::clone(&fields),
        ));
        let cached: Arc<dyn TableProvider> = Arc::new(CatalogScan::new(
            ScanKind::Point { name: entry, block: None, constraints, cached: true },
            fields,
        ));
        let _ = self.fields.lock().entry(String::from(name)).or_insert(cached);
        Ok(Some(uncached))
    }
}

fn arm_table(
    view: &ReadView,
    catalog: Catalog,
    arm: calls::Arm,
    upper: Option<u32>,
    charge: &mut Charge,
) -> Result<Arc<dyn TableProvider>> {
    let (kind, fields) = match catalog {
        Catalog::Events => {
            let fields = events::fields(view, arm.at, Some(&arm), charge)?;
            (ScanKind::Events { arm: Some(arm.name), upper }, block::time::fields(&fields))
        }
        Catalog::Calls => {
            let fields = calls::fields(view, arm.at, Some(&arm), charge)?;
            (ScanKind::Calls { arm: Some(arm.name), upper }, fields)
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
    #[expect(
        clippy::disallowed_types,
        reason = "the statement starts with empty once cells populated during materialization"
    )]
    pub(crate) fn new(
        tables: Arc<Tables>,
        view: ReadView,
        parameters: ParamValues,
        state: &SessionState,
        relations: Relations,
    ) -> Self {
        Self {
            tables,
            pool: Arc::clone(&state.runtime_env().memory_pool),
            parameters,
            inputs: parking_lot::Mutex::new(Vec::new()),
            fields: FieldOwners::default(),
            preparation: OnceLock::new(),
            captured: OnceLock::new(),
            view,
            declarations_only: relations == Relations::Declared,
        }
    }

    pub(crate) fn storage_declarations(
        &self,
        name: &TableReference,
        head: u32,
    ) -> Result<storage::Declared> {
        let declared = storage::Declared::read(&self.view, name, head, self.declaration_charge()?)?;
        Ok(declared.with_session_head(self.tables.head.header().number))
    }

    pub(crate) fn declaration_charge(&self) -> Result<Charge> {
        let memory =
            datafusion::execution::memory_pool::MemoryConsumer::new("runtime declarations")
                .register(&self.pool);
        table::charge(Arc::new(memory))
    }

    /// Builds a lightweight versioned storage point provider for `VERSION AS OF` / `TIMESTAMP AS OF`.
    pub(crate) fn point_provider(
        &self,
        name: TableReference,
        block: u32,
    ) -> Result<Arc<dyn TableProvider>> {
        let mut charge = self.declaration_charge()?;
        let (chain, own) =
            self.storage_declarations(&name, block)?.point(&name, block, &mut charge)?;
        if name.catalog() == Some(Catalog::Changes.name()) {
            let entry = TableReference::partial(
                name.schema().expect("a storage entry names a pallet"),
                name.table(),
            );
            let fields = storage::chain_shape(Some(self), &entry, block, &chain)?.fields();
            return Ok(Arc::new(CatalogScan::new(
                ScanKind::Changes { name: entry, upper: Some(block) },
                block::time::fields(&table::views(&fields)),
            )));
        }
        let fields = point_fields(Some(self), &name, &chain, block)?;
        let constraints = point_constraints(&own);
        Ok(Arc::new(CatalogScan::new(
            ScanKind::Point { name, block: Some(block), constraints, cached: false },
            fields,
        )))
    }

    pub(crate) fn arm_provider(
        &self,
        catalog: Catalog,
        name: TableReference,
        at: u32,
    ) -> Result<Arc<dyn TableProvider>> {
        arm_table(
            &self.view,
            catalog,
            calls::Arm { name, at },
            Some(at),
            &mut self.declaration_charge()?,
        )
    }

    /// Builds a lightweight versioned fixed-relation provider for `blocks`/`events`/`extrinsics`
    /// with `VERSION AS OF` / `TIMESTAMP AS OF`.
    pub(crate) fn fixed_version_provider(
        &self,
        name: &str,
        block: u32,
    ) -> Result<Arc<dyn TableProvider>> {
        let mut charge = self.declaration_charge()?;
        let (kind, schema) = match name {
            "blocks" => (ScanKind::Blocks { upper: Some(block) }, block::fields()),
            "events" => {
                let fields = events::fields(&self.view, block, None, &mut charge)?;
                (ScanKind::Events { arm: None, upper: Some(block) }, block::time::fields(&fields))
            }
            "calls" => (
                ScanKind::Calls { arm: None, upper: Some(block) },
                calls::fields(&self.view, block, None, &mut charge)?,
            ),
            "extrinsics" => (
                ScanKind::Extrinsics { upper: Some(block) },
                extrinsics_schema(&self.view, block, &mut charge)?,
            ),
            _ => {
                return Err(DataFusionError::Plan(format!(
                    "unsupported table version on {name}: this relation has no block coordinate"
                )));
            }
        };
        Ok(Arc::new(CatalogScan::new(kind, schema)))
    }

    pub(crate) fn retain_field(&self, owner: FieldOwner) {
        self.fields.lock().push(owner);
    }

    pub(crate) fn field_owners(&self) -> Vec<FieldOwner> {
        self.fields.lock().clone()
    }

    pub(crate) fn body_declarations(
        &self,
        blocks: &RangeInclusive<u32>,
        columns: Option<&str>,
    ) -> Result<Vec<storage::BodyDeclaration>> {
        let mut charge = self.declaration_charge()?;
        let rows =
            storage::Rows::read(&self.view, Kind::Extension, "", "", *blocks.end(), &mut charge)?;
        // reason: genesis has no body.
        let bodies = (*blocks.start()).max(1)..=*blocks.end();
        let mut selected = Vec::new();
        for (_, span, held) in rows.typed(&bodies) {
            let first = *span.start();
            if let Some(written) = columns
                && !matches!(held, Held::Typed { declared: Some(_), retained: _ })
            {
                return Err(error::declared::envelope(
                    &self.view,
                    first,
                    written,
                    held,
                    &mut charge,
                )?);
            }
            let (resolved, code) = match held {
                Held::Typed { declared: Some((resolved, code)), retained: _ } => (resolved, code),
                Held::Typed { declared: None, retained: _ } => {
                    return Err(DataFusionError::Plan(format!(
                        "the runtime has no portable extrinsics declaration at block {first}"
                    )));
                }
                Held::Unread(_) | Held::Untyped(Some(_)) => {
                    return Err(error::declared::failed(
                        &self.view,
                        first,
                        "extrinsics",
                        "an envelope",
                        held.reason(),
                        &mut charge,
                    )?);
                }
                Held::Untyped(None) => {
                    return Err(DataFusionError::Plan(format!(
                        "extrinsic metadata is unavailable at block {first}"
                    )));
                }
            };
            let store = &self.tables.store;
            let spec =
                store.runtime_version(code).map_err(error::external("extrinsics"))?.spec_version;
            selected.push(storage::BodyDeclaration {
                first,
                spec,
                resolved: Arc::new(resolved.clone()),
            });
        }
        Ok(selected)
    }

    /// The statement's code capture, made by its first typed provider.
    pub(crate) fn preparation(&self) -> Result<Arc<Preparation>> {
        if let Some(preparation) = self.preparation.get() {
            return Ok(Arc::clone(preparation));
        }
        let (query, blocks) = match self.captured.get() {
            Some(history) => {
                let blocks = history.blocks();
                (blocks.budget().cloned(), Some(blocks))
            }
            None => (Some(history::query(&self.pool)?), None),
        };
        let prepared = Arc::new(
            Preparation::within(
                self.view.clone(),
                &self.tables.head,
                0..=self.tables.head.header().number,
                query,
                blocks,
            )
            .map_err(error::external("tables"))?,
        );
        Ok(Arc::clone(self.preparation.get_or_init(|| prepared)))
    }

    /// The imported history the statement captured for its inputs.
    pub(crate) fn captured(&self) -> Arc<History> {
        Arc::clone(
            self.captured
                .get()
                .expect("the statement captured its history before any provider reads it"),
        )
    }

    fn capture_history(
        &self,
        state: &SessionState,
        inputs: &[Requested],
        lookups: &[LookupSource],
    ) -> Result<()> {
        if inputs.is_empty() || self.captured.get().is_some() {
            return Ok(());
        }
        crate::probe::reach(crate::probe::Site::BeforeHistory { state });
        let budget = history::query(&self.pool)?;
        let capture = self
            .view
            .history_with_lookups(&self.tables.head, inputs, lookups, Some(&budget))
            .map_err(error::external("tables"))?;
        if let Some(preparation) = self.preparation.get() {
            preparation.use_history_blocks(capture.blocks());
        }
        let _ = self.captured.get_or_init(|| Arc::new(capture));
        Ok(())
    }
}

/// Pushes `DataFusion`'s standard filters and projections into `CatalogScan` nodes (without
/// eliminating `LIMIT 0`), validates coverage, captures imported history once, and materializes
/// each scan into its executable logical plan.
pub(crate) fn materialize(
    state: &SessionState,
    statement: &Statement,
    plan: LogicalPlan,
) -> Result<LogicalPlan> {
    if !has_catalog_scan(&plan)? {
        return Ok(plan);
    }
    let pushed = push_filters_and_projections(state, plan, session::STATEMENT)?;
    let mut collected = Collected::default();
    collect_scans(state, statement, &pushed, None, &[], &mut collected, session::STATEMENT)?;
    if !statement.declarations_only {
        statement.capture_history(state, &collected.inputs, &collected.lookups)?;
    }
    let mut cursor = collected.planned.into_iter();
    let materialized = replace_scans(statement, pushed, &mut cursor, session::STATEMENT)?;
    Ok(materialized)
}

#[derive(Default)]
struct Collected {
    planned: Vec<PlannedScan>,
    inputs: Vec<Requested>,
    lookups: Vec<LookupSource>,
}

fn has_catalog_scan(mut plan: &LogicalPlan) -> Result<bool> {
    // Bound: unwraps one Explain wrapper per pass until reaching its inner plan.
    while let LogicalPlan::Explain(explain) = plan {
        plan = &explain.plan;
    }
    let mut found = false;
    let _ = plan.apply_with_subqueries(|node| {
        if let LogicalPlan::TableScan(scan) = node
            && let Ok(provider) = datasource::source_as_provider(&scan.source)
            && provider.downcast_ref::<CatalogScan>().is_some()
        {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(found)
}

fn push_filters_and_projections(
    state: &SessionState,
    plan: LogicalPlan,
    depth: Depth,
) -> Result<LogicalPlan> {
    let Some(below) = depth.descend() else {
        return Err(DataFusionError::Plan(String::from("EXPLAIN plan is nested too deeply")));
    };
    let optimizer = Optimizer::with_rules(vec![
        Arc::new(DecorrelatePredicateSubquery::new()),
        Arc::new(ScalarSubqueryToJoin::new()),
        Arc::new(PushDownFilter::new()),
        Arc::new(OptimizeProjections::new()),
    ]);
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only EXPLAIN unwraps before running filter and projection pushdown"
    )]
    match plan {
        LogicalPlan::Explain(mut explain) => {
            let inner = Arc::unwrap_or_clone(explain.plan);
            let pushed = push_filters_and_projections(state, inner, below)?;
            explain.plan = Arc::new(pushed);
            Ok(LogicalPlan::Explain(explain))
        }
        other => optimizer.optimize(other, state, |_, _| {}),
    }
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
    from_range: RangeInclusive<u32>,
    blocks: RangeInclusive<u32>,
    keys: Vec<(usize, ScalarValue)>,
    projection: storage::Projection,
}

struct Signer {
    address: (String, ScalarValue),
    runs: Vec<code::declared::Run>,
}

struct PlannedExtrinsics {
    blocks: RangeInclusive<u32>,
    relation: history::Relation,
    signer: Option<Signer>,
    calls: Option<Box<calls::Read>>,
}

struct PlannedPoint {
    name: TableReference,
    block: u32,
    chain: Vec<Arc<storage::Declaration>>,
    own: Arc<storage::Declaration>,
    lookup: storage::Lookup,
    writes: Option<RangeInclusive<u32>>,
}

struct PlannedLookup {
    written: Option<Box<str>>,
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
    Empty { schema: SchemaRef },
    Fixed(Fixed),
    Blocks { blocks: RangeInclusive<u32> },
    Events { blocks: RangeInclusive<u32>, arm: Option<Box<calls::Arm>> },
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
    collected: &mut Collected,
    depth: Depth,
) -> Result<()> {
    let Some(below) = depth.descend() else {
        return Err(DataFusionError::Plan(String::from("query plan is nested too deeply")));
    };
    if let LogicalPlan::TableScan(scan) = plan {
        if let Ok(provider) = datasource::source_as_provider(&scan.source)
            && let Some(catalog_scan) = provider.downcast_ref::<CatalogScan>()
        {
            let projection = scan_projection(scan, parent_uses);
            let prepared = plan_scan(
                state,
                statement,
                catalog_scan,
                scan,
                parent_filters,
                projection,
                collected,
            )?;
            collected.planned.push(prepared);
        }
        return Ok(());
    }
    let _ = plan.apply_subqueries(|sub| {
        collect_scans(state, statement, sub, None, &[], collected, below)?;
        Ok(TreeNodeRecursion::Continue)
    })?;
    collect_child_scans(state, statement, plan, parent_uses, parent_filters, collected, below)
}

fn collect_child_scans(
    state: &SessionState,
    statement: &Statement,
    plan: &LogicalPlan,
    parent_uses: Option<&ColumnUses>,
    parent_filters: &[Expr],
    collected: &mut Collected,
    below: Depth,
) -> Result<()> {
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only scan-transparent operators propagate uses or filters to their child"
    )]
    match plan {
        LogicalPlan::Explain(explain) => {
            collect_scans(state, statement, &explain.plan, None, &[], collected, below)
        }
        LogicalPlan::Projection(projection) => {
            let child_uses = propagate_projection(projection, parent_uses);
            collect_scans(
                state,
                statement,
                &projection.input,
                Some(&child_uses),
                &[],
                collected,
                below,
            )
        }
        LogicalPlan::SubqueryAlias(alias) => collect_scans(
            state,
            statement,
            &alias.input,
            parent_uses,
            parent_filters,
            collected,
            below,
        ),
        LogicalPlan::Filter(filter) => {
            let merged = uses_with_exprs(parent_uses, core::slice::from_ref(&filter.predicate));
            let mut filters = Vec::from(parent_filters);
            filters.push(filter.predicate.clone());
            collect_scans(
                state,
                statement,
                &filter.input,
                merged.as_ref(),
                &filters,
                collected,
                below,
            )
        }
        LogicalPlan::Sort(sort) => {
            let exprs: Vec<&Expr> = sort.expr.iter().map(|item| &item.expr).collect();
            let merged = uses_with_expr_refs(parent_uses, &exprs);
            collect_scans(
                state,
                statement,
                &sort.input,
                merged.as_ref(),
                parent_filters,
                collected,
                below,
            )
        }
        LogicalPlan::Limit(limit) => {
            collect_scans(state, statement, &limit.input, parent_uses, &[], collected, below)
        }
        other => {
            for child in other.inputs() {
                collect_scans(state, statement, child, None, &[], collected, below)?;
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

fn replace_scans(
    statement: &Statement,
    plan: LogicalPlan,
    cursor: &mut std::vec::IntoIter<PlannedScan>,
    depth: Depth,
) -> Result<LogicalPlan> {
    let Some(below) = depth.descend() else {
        return Err(DataFusionError::Plan(String::from("query plan is nested too deeply")));
    };
    if let LogicalPlan::Explain(mut explain) = plan {
        let inner = Arc::unwrap_or_clone(explain.plan);
        let replaced = replace_scans(statement, inner, cursor, below)?;
        explain.plan = Arc::new(replaced);
        return Ok(LogicalPlan::Explain(explain));
    }
    if let LogicalPlan::TableScan(scan) = &plan
        && datasource::source_as_provider(&scan.source)
            .ok()
            .is_some_and(|provider| provider.downcast_ref::<CatalogScan>().is_some())
    {
        let prepared = cursor.next().expect("every catalog scan was collected in pass 1");
        return build_scan_plan(statement, scan, prepared);
    }
    let with_subqueries = plan
        .map_subqueries(|sub| {
            let before = cursor.len();
            let replaced = replace_scans(statement, sub, cursor, below)?;
            Ok(Transformed::new(replaced, cursor.len() != before, TreeNodeRecursion::Continue))
        })?
        .data;
    let transformed = with_subqueries.map_children(|child| {
        let before = cursor.len();
        let replaced = replace_scans(statement, child, cursor, below)?;
        Ok(Transformed::new(replaced, cursor.len() != before, TreeNodeRecursion::Continue))
    })?;
    if transformed.transformed { transformed.data.recompute_schema() } else { Ok(transformed.data) }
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
    projected_time: TimeProjection,
    column: &'static str,
) -> Result<RangeInclusive<u32>> {
    if projected_time == TimeProjection::Included || times.is_some() {
        let clock = statement.view.clock().map_err(error::external("timestamp"))?;
        if let Some(times) = times {
            blocks = block::time::narrowed(&clock, blocks, &times.span, &times.written, column)?;
        }
        block::time::require(&clock, &blocks, column)?;
    }
    Ok(blocks)
}

struct ScanFilters<'plan> {
    filters: &'plan [Expr],
    times: Option<&'plan block::time::Filter>,
    projected_time: TimeProjection,
}

fn fold_scan_filter(simplifier: &ExprSimplifier, empty: &DFSchema, filter: Expr) -> Result<Expr> {
    Ok(filter
        .transform_down(|node| {
            if node.column_refs().is_empty() && !matches!(node, Expr::Literal(_, _)) {
                let coerced = simplifier.coerce(node, empty)?;
                let folded = simplifier.simplify(coerced)?;
                return Ok(Transformed::new(folded, true, TreeNodeRecursion::Jump));
            }
            Ok(Transformed::no(node))
        })?
        .data)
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
    collected: &mut Collected,
) -> Result<PlannedScan> {
    let last = statement.tables.head.header().number;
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
        if let ScanKind::Changes { name, upper } = &catalog_scan.kind {
            let at = upper.unwrap_or(last);
            let mut charge = statement.declaration_charge()?;
            let (chain, _) =
                statement.storage_declarations(name, at)?.point(name, at, &mut charge)?;
            let fields = storage::chain_shape(Some(statement), name, at, &chain)?.fields();
            return Ok(PlannedScan::Empty { schema: block::time::fields(&table::views(&fields)) });
        }
        if let ScanKind::Point { name, block, cached: false, constraints: _ } = &catalog_scan.kind {
            let at = block.unwrap_or(last);
            let mut charge = statement.declaration_charge()?;
            let _ = statement.storage_declarations(name, at)?.point(name, at, &mut charge)?;
        }
        return Ok(PlannedScan::Empty { schema: Arc::clone(&catalog_scan.schema) });
    }
    match &catalog_scan.kind {
        ScanKind::Fixed(fixed) => Ok(PlannedScan::Fixed(*fixed)),
        ScanKind::Blocks { upper } => plan_blocks_scan(statement, *upper, &filters, collected),
        ScanKind::Events { upper, arm } => {
            let (cap, blocks) = history_bounds(filters.filters, 0, last, *upper);
            let blocks =
                select_blocks(statement, blocks, filters.times, filters.projected_time, "block")?;
            let arm = arm.clone().map(|name| Box::new(calls::Arm { name, at: cap }));
            if blocks.is_empty() {
                let fields = events::fields(
                    &statement.view,
                    cap,
                    arm.as_deref(),
                    &mut statement.declaration_charge()?,
                )?;
                return Ok(PlannedScan::Empty { schema: block::time::fields(&fields) });
            }
            collected.inputs.push(Requested { entries: BTreeSet::new(), blocks: blocks.clone() });
            collected.lookups.push(LookupSource::Events(blocks.clone()));
            Ok(PlannedScan::Events { blocks, arm })
        }
        ScanKind::Calls { upper, arm: _ } | ScanKind::Extrinsics { upper } => {
            plan_extrinsics_scan(statement, catalog_scan, *upper, &filters, projection, collected)
        }
        ScanKind::Point { name, block, cached: _, constraints: _ } => {
            plan_point_scan(statement, name, *block, &filters)
        }
        ScanKind::Changes { name, upper } => {
            plan_changes_scan(statement, name, *upper, &filters, projection, collected)
        }
        ScanKind::Lookup { function: _, entry: _, value: _, blocks: _ } => {
            plan_lookup_scan(statement, &catalog_scan.kind, &scan.table_name, &filters, collected)
        }
    }
}

fn plan_lookup_scan(
    statement: &Statement,
    kind: &ScanKind,
    name: &TableReference,
    filters: &ScanFilters<'_>,
    collected: &mut Collected,
) -> Result<PlannedScan> {
    let ScanKind::Lookup { function, entry, value, blocks } = kind else {
        unreachable!("plan_lookup_scan only handles Lookup scans");
    };
    let written = if *function == "events" { Some(Box::from(name.table())) } else { None };
    let blocks =
        relation::block_bounds(filters.filters, "block", blocks.clone(), UpperBound::Clamp);
    let blocks = select_blocks(statement, blocks, filters.times, filters.projected_time, "block")?;
    if !blocks.is_empty() {
        collected
            .inputs
            .push(Requested { entries: BTreeSet::from([entry.clone()]), blocks: blocks.clone() });
        if written.is_some() {
            collected.lookups.push(LookupSource::Events(blocks.clone()));
        }
    }
    Ok(PlannedScan::Lookup(Box::new(PlannedLookup {
        written: written.clone(),
        entry: entry.clone(),
        value: value.clone(),
        blocks,
    })))
}

fn plan_blocks_scan(
    statement: &Statement,
    upper: Option<u32>,
    filters: &ScanFilters<'_>,
    collected: &mut Collected,
) -> Result<PlannedScan> {
    let cap = match upper {
        Some(block) => block,
        None => statement.tables.head.header().number,
    };
    let blocks = relation::block_bounds(filters.filters, "block", 0..=cap, UpperBound::Clamp);
    let blocks = select_blocks(statement, blocks, filters.times, filters.projected_time, "block")?;
    if !blocks.is_empty() {
        availability::requested(&blocks, &statement.tables.head)
            .map_err(error::external("blocks"))?;
        collected.inputs.push(Requested { entries: BTreeSet::new(), blocks: blocks.clone() });
    }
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
    upper: Option<u32>,
    filters: &ScanFilters<'_>,
    mut projection: storage::Projection,
    collected: &mut Collected,
) -> Result<PlannedScan> {
    let last = statement.tables.head.header().number;
    let (cap, blocks) = history_bounds(filters.filters, 1, last, upper);
    let blocks = select_blocks(statement, blocks, filters.times, filters.projected_time, "block")?;
    if blocks.is_empty() {
        let schema = catalog_scan.empty_body(statement, cap, &projection)?;
        return Ok(PlannedScan::Empty { schema });
    }
    if !statement.declarations_only {
        availability::requested(&blocks, &statement.tables.head)
            .map_err(error::external("extrinsics"))?;
    }
    let address = relation::address_equality(filters.filters);
    if address.is_some()
        && let Some(columns) = &mut projection.columns
    {
        let _ = columns.insert(String::from("address"));
    }
    let mut calls = None;
    let mut charge = statement.declaration_charge()?;
    let written = envelope(&projection);
    let is_call = matches!(catalog_scan.kind, ScanKind::Calls { arm: _, upper: _ });
    let (relation, signer) = if is_call || written.is_some() {
        let runs = if is_call {
            error::declared::Rule::Call.read(&statement.view, &blocks, "calls", &mut charge)?
        } else if address.is_some() {
            statement
                .view
                .runtime_runs(&blocks, &mut charge)
                .map_err(error::external("extrinsics"))?
        } else {
            Vec::new()
        };
        let selected =
            statement.body_declarations(&blocks, if is_call { None } else { written })?;
        if let ScanKind::Calls { arm, upper: _ } = &catalog_scan.kind {
            let arm = arm.clone().map(|name| calls::Arm { name, at: cap });
            calls = Some(Box::new(calls::Read::try_new(
                statement,
                &selected,
                arm.as_ref(),
                &blocks,
                &projection,
            )?));
            let mut columns = BTreeSet::from([String::from("call")]);
            if projection.uses("address") {
                let _ = columns.insert(String::from("address"));
            }
            projection.columns = Some(columns);
        }
        let aligned = storage::bodies(Some(statement), &blocks, &selected, &projection)?;
        let declarations = selected.into_iter().map(Arc::new).collect();
        let body = history::Relation::AlignedBodies { aligned: Arc::new(aligned), declarations };
        (body, address.map(|address| Signer { address, runs }))
    } else {
        (history::Relation::BodyPositions, None)
    };
    if statement.declarations_only {
        return Ok(PlannedScan::Empty { schema: Arc::clone(&catalog_scan.schema) });
    }
    collected
        .inputs
        .push(Requested { entries: BTreeSet::from([Entry::Extrinsics]), blocks: blocks.clone() });
    if signer.is_some() {
        collected.lookups.push(LookupSource::Signers(blocks.clone()));
    }
    Ok(PlannedScan::Extrinsics(Box::new(PlannedExtrinsics { blocks, relation, signer, calls })))
}

fn plan_point_scan(
    statement: &Statement,
    name: &TableReference,
    block: Option<u32>,
    filters: &ScanFilters<'_>,
) -> Result<PlannedScan> {
    let last = statement.tables.head.header().number;
    let at = block.unwrap_or(last);
    let mut charge = statement.declaration_charge()?;
    let (chain, own) = statement.storage_declarations(name, at)?.point(name, at, &mut charge)?;
    let keys = relation::key_equalities(filters.filters);
    let lookup = storage::lookup(statement, name, &own, &keys, storage::KeyScope::Exact)?;
    let writes = if filters.projected_time == TimeProjection::Included || filters.times.is_some() {
        let clock = statement.view.clock().map_err(error::external("timestamp"))?;
        let state_start = *clock.blocks().start() - 1;
        let narrowed_blocks =
            relation::block_bounds(filters.filters, "block", state_start..=at, UpperBound::Clamp);
        let narrowed_blocks = select_blocks(
            statement,
            narrowed_blocks,
            filters.times,
            filters.projected_time,
            "block",
        )?;
        if filters.times.is_some() || narrowed_blocks != (state_start..=at) {
            Some(narrowed_blocks)
        } else {
            None
        }
    } else {
        None
    };
    Ok(PlannedScan::Point(Box::new(PlannedPoint {
        name: name.clone(),
        block: at,
        chain,
        own,
        lookup,
        writes,
    })))
}

fn plan_changes_scan(
    statement: &Statement,
    name: &TableReference,
    upper: Option<u32>,
    filters: &ScanFilters<'_>,
    projection: storage::Projection,
    collected: &mut Collected,
) -> Result<PlannedScan> {
    let (last, blocks) =
        history_bounds(filters.filters, 0, statement.tables.head.header().number, upper);
    let declared = statement.storage_declarations(name, last)?;
    let mut charge = statement.declaration_charge()?;
    let (chain, _) = declared.point(name, last, &mut charge)?;
    let blocks = select_blocks(statement, blocks, filters.times, filters.projected_time, "block")?;
    let held = statement.view.write_ranges(&statement.tables.head);
    availability::require_kept(&held, &blocks).map_err(error::external("changes"))?;
    let runs = declared.runs(name, &blocks, &mut charge)?;
    if !blocks.is_empty() {
        collected.inputs.push(Requested {
            entries: runs.iter().map(|run| run.declared.entry.clone()).collect(),
            blocks: blocks.clone(),
        });
    }
    let keys = relation::key_equalities(filters.filters);
    Ok(PlannedScan::Changes(Box::new(PlannedChanges {
        name: name.clone(),
        chain,
        runs,
        from_range: *blocks.start()..=last,
        blocks,
        keys,
        projection,
    })))
}

fn build_provider(statement: &Statement, prepared: PlannedScan) -> Result<Arc<dyn TableProvider>> {
    let mut writes = None;
    let provider: Arc<dyn TableProvider> = match prepared {
        PlannedScan::Empty { schema } => Arc::new(EmptyTable::new(schema)),
        PlannedScan::Fixed(fixed) => build_fixed(statement, fixed)?,
        PlannedScan::Blocks { blocks } => build_blocks(statement, blocks)?,
        PlannedScan::Events { blocks, arm } => {
            Arc::new(events::ordinary(statement, blocks, arm.as_deref())?)
        }
        PlannedScan::Extrinsics(extrinsics) => Arc::new(build_extrinsics(
            statement,
            extrinsics.blocks,
            &extrinsics.relation,
            extrinsics.signer.as_ref(),
            extrinsics.calls,
        )?),
        PlannedScan::Point(point) => {
            writes = point.writes;
            Arc::new(storage::table(
                statement,
                &point.name,
                point.block,
                &point.chain,
                &point.own,
                point.lookup,
            )?)
        }
        PlannedScan::Changes(changes) => Arc::new(build_changes(statement, *changes)?),
        PlannedScan::Lookup(lookup) => match lookup.written {
            Some(written) => Arc::new(events::indexed(
                statement,
                lookup.entry,
                &lookup.value,
                lookup.blocks,
                &written,
            )?),
            None => Arc::new(crate::index::table(
                statement,
                lookup.entry,
                &lookup.value,
                lookup.blocks,
            )?),
        },
    };
    if provider.schema().index_of("block").is_ok()
        && provider.schema().index_of("timestamp").is_err()
    {
        Ok(Arc::new(block::time::column(provider, statement.view.clone(), writes)?))
    } else {
        Ok(provider)
    }
}

fn build_scan_plan(
    statement: &Statement,
    scan: &TableScan,
    prepared: PlannedScan,
) -> Result<LogicalPlan> {
    let provider = build_provider(statement, prepared)?;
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

fn build_fixed(statement: &Statement, fixed: Fixed) -> Result<Arc<dyn TableProvider>> {
    let head = &statement.tables.head;
    let blocks = 0..=head.header().number;
    let table: Arc<dyn TableProvider> = match fixed {
        Fixed::Runtimes => Arc::new(runtime::table(statement.preparation()?.as_ref())?),
        Fixed::Metadata => Arc::new(crate::metadata::Metadata {
            view: statement.view.clone(),
            head: head.header().number,
        }),
    };
    let plan =
        LogicalPlanBuilder::scan("input", datasource::provider_as_source(table), None)?.build()?;
    Ok(Arc::new(status::table(statement, plan, Some(code_entries()), blocks)?))
}

fn build_blocks(
    statement: &Statement,
    blocks: RangeInclusive<u32>,
) -> Result<Arc<dyn TableProvider>> {
    if blocks.is_empty() {
        return Ok(Arc::new(EmptyTable::new(block::fields())));
    }
    let prepared = statement.preparation()?;
    let table = block::table(&prepared, blocks.clone())
        .map_err(|failure| blocks_not_kept(statement, failure))?;
    Ok(Arc::new(status::table(
        statement,
        table.logical_plan().clone(),
        Some(BTreeSet::new()),
        blocks,
    )?))
}

fn blocks_not_kept(statement: &Statement, failure: DataFusionError) -> DataFusionError {
    let head = statement.tables.head.header().number;
    if let DataFusionError::External(source) = failure.find_root()
        && let Some(shukuzo_store::StoreError::MissingHeader { block: missing }) =
            source.downcast_ref::<shukuzo_store::StoreError>()
        && let Some(from) =
            shukuzo_store::metrics::Status::capture(&statement.tables.store).lowest_block
        && *missing < from
        && from <= head
    {
        return DataFusionError::External(Box::new(error::SqlError::BlockNotKept { from, head }));
    }
    failure
}

fn build_changes(statement: &Statement, changes: PlannedChanges) -> Result<ViewTable> {
    if changes.blocks.is_empty() {
        let fields = storage::chain_shape(
            Some(statement),
            &changes.name,
            *changes.from_range.end(),
            &changes.chain,
        )?
        .fields();
        return Ok(ViewTable::new(table::empty(table::views(&fields))?, None));
    }
    availability::require_kept(statement.captured().writes(), &changes.blocks)
        .map_err(error::external("changes"))?;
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
        &changes.name,
        changes.runs,
        changes.blocks,
        &changes.keys,
        &aligned,
    )
}

fn build_extrinsics(
    statement: &Statement,
    blocks: RangeInclusive<u32>,
    relation: &history::Relation,
    signer: Option<&Signer>,
    calls: Option<Box<calls::Read>>,
) -> Result<ViewTable> {
    let entry = Entry::Extrinsics;
    let captured = statement.captured();
    captured.kept_from(*blocks.start()).map_err(error::external("extrinsics"))?;
    let held = captured.kept(&entry, blocks.clone()).map_err(error::external("extrinsics"))?;
    availability::require_kept(&held, &blocks).map_err(error::external("extrinsics"))?;
    let postings = match signer {
        Some(signer) => signer_postings(statement, &blocks, &signer.address, &signer.runs)?,
        None => Vec::new(),
    };
    let first = *blocks.start();
    let plan = history::read(statement, &entry, blocks.clone(), first, relation, None, postings)?.1;
    let plan = match calls {
        Some(read) => read.plan(plan)?,
        None => table::extrinsics(plan)?.logical_plan().clone(),
    };
    status::table(statement, plan, Some(BTreeSet::from([entry])), blocks)
}

/// A signer's runs over `blocks`, one per runtime: the postings of its index where the runtime's
/// unique declared address path matches `signer.0`, `signer.1` is a valid SS58 address in the
/// chain's format, and the index covers the run.
fn signer_postings(
    statement: &Statement,
    blocks: &RangeInclusive<u32>,
    signer: &(String, ScalarValue),
    runs: &[code::declared::Run],
) -> Result<Vec<(RangeInclusive<u32>, Option<lookup::Prepared>)>> {
    let Some(format) = ss58::format(statement.tables.store.chain().ss58_format()) else {
        return Ok(Vec::new());
    };
    let Some(Some(text)) = signer.1.try_as_str() else { return Ok(Vec::new()) };
    let Ok(bytes) = format.decode(text) else { return Ok(Vec::new()) };
    let literal = ScalarValue::FixedSizeBinary(32, Some(Vec::from(bytes.as_slice())));
    let history = statement.captured();
    let entry = Entry::Index(shukuzo_core::schema::declaration::account_path());
    let mut signed = Vec::new();
    let mut charge = history::charge(&history, 0).map_err(error::external("signers"))?;
    charge.reserve(&mut signed, runs.len()).map_err(lookup::memory)?;
    for run in runs {
        let span =
            (*blocks.start()).max(*run.blocks.start())..=(*blocks.end()).min(*run.blocks.end());
        let matches_path = run.resolution.as_ref().is_ok_and(|outcomes| {
            matches!(&outcomes.address, Ok(Address::One { path, id: _ }) if *path == signer.0)
        });
        let indexed = matches_path
            && history
                .lookup_runs(&entry, span.clone())
                .next()
                .is_some_and(|(range, indexed)| indexed && range == span);
        let postings = if indexed {
            Some(lookup::Prepared::new(
                statement,
                entry.clone(),
                Occurrence::Signers,
                &literal,
                span.clone(),
            )?)
        } else {
            None
        };
        signed.push((span, postings));
    }
    if signed.iter().all(|(_, postings)| postings.is_none()) {
        return Ok(Vec::new());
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

fn point_fields(
    statement: Option<&Statement>,
    name: &TableReference,
    chain: &[Arc<storage::Declaration>],
    block: u32,
) -> Result<SchemaRef> {
    let aligned = storage::point_shape(statement, name, chain, block)?;
    Ok(block::time::fields(&table::views(&aligned.fields())))
}

/// The entries a relation over the runtime code reads.
fn code_entries() -> BTreeSet<Entry> {
    BTreeSet::from([Entry::Main(Entry::of(well_known_keys::CODE).into_owned())])
}

impl fmt::Debug for Tables {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Tables").field("head", &self.head.hash()).finish_non_exhaustive()
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use core::assert_matches;

    type Backfill = Box<dyn FnOnce() + Send>;

    pub(crate) struct BeforeHistory(pub parking_lot::Mutex<Option<Backfill>>);

    pub(crate) fn before_history(state: &SessionState) {
        if let Some(hook) = state.config().get_extension::<BeforeHistory>()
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

    impl Statement {
        /// A statement capturing `inputs` directly, for unit tests.
        #[expect(
            clippy::disallowed_types,
            reason = "the statement holds empty once cells populated by the fixture"
        )]
        pub(crate) fn capture(
            tables: &Arc<Tables>,
            pool: &Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
            inputs: &[Requested],
        ) -> Self {
            let view = tables.store.read_view();
            let captured = OnceLock::new();
            let _ = captured.set(Arc::new(
                view.history(&tables.head, inputs, Some(&history::query(pool).unwrap())).unwrap(),
            ));
            Self {
                tables: Arc::clone(tables),
                pool: Arc::clone(pool),
                parameters: ParamValues::List(Vec::new()),
                inputs: parking_lot::Mutex::new(Vec::new()),
                fields: FieldOwners::default(),
                preparation: OnceLock::new(),
                captured,
                view,
                declarations_only: false,
            }
        }
    }
}
