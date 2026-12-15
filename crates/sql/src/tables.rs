use core::ops::RangeInclusive;
use core::pin::Pin;
use std::collections::{BTreeMap, BTreeSet, btree_map};
use std::fmt;
use std::sync::{Arc, OnceLock};

use arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef};
use datafusion::catalog::view::ViewTable;
use datafusion::catalog::{
    CatalogProvider as _, CatalogProviderList as _, MemoryCatalogProvider,
    MemoryCatalogProviderList, MemorySchemaProvider, SchemaProvider, TableFunctionArgs,
    TableFunctionImpl, TableProvider,
};
use datafusion::common::tree_node::{Transformed, TreeNode as _, TreeNodeRecursion};
use datafusion::common::{
    Column, DFSchema, DataFusionError, ParamValues, Result, ScalarValue, TableReference,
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

use crate::call::Executor;
use crate::preparation::Preparation;
use crate::relation::{self, Fixed, UpperBound};
use crate::session::Relations;
use crate::{
    block, call, error, events, history, index, lookup, runtime, session, ss58, status, storage,
    table,
};

/// The width of a metadata identity in bytes.
pub(crate) const IDENTITY_LEN: usize = 32;

/// The length of a runtime code hash, in bytes.
const CODE_HASH_BYTES: usize = 32;

/// Table functions registered on every session.
pub(crate) const FUNCTIONS: [&str; 3] = ["table_changes", "events", "index"];

/// Table functions registered when a session carries a client executor.
pub(crate) const CALL_FUNCTIONS: [&str; 2] = ["runtime_call", "view_function"];

/// Body columns that require decoding the extrinsic envelope.
const BODY_COMPONENTS: [&str; 5] = ["preamble", "address", "signature", "call", "extensions"];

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
    pub executor: Option<Arc<Executor>>,
    pub declarations_only: bool,
    pub event_written: parking_lot::Mutex<Option<Box<str>>>,
}

impl fmt::Debug for Statement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Statement").field("head", &self.tables.head.hash()).finish_non_exhaustive()
    }
}

/// Keeps the reservations shared by the fields exported from a statement.
pub(crate) type FieldOwner = Arc<dyn Send + Sync>;
pub(crate) type FieldOwners = Arc<parking_lot::Mutex<Vec<FieldOwner>>>;

pub(crate) type CatalogKey = (u64, Option<u32>);

/// The store and head shared by a catalogue's pallet schemas.
#[derive(Debug)]
struct CatalogSource {
    store: Arc<Store>,
    declared_at: u32,
    key: CatalogKey,
}

/// A pallet's declared relations: their fields, for declarations and planning alike.
struct PalletSchema {
    source: Arc<CatalogSource>,
    pallet: String,
    /// The entries a runtime through the head declares.
    members: BTreeSet<String>,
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
        upper: Option<u32>,
    },
    Extrinsics {
        upper: Option<u32>,
    },
    Point {
        name: TableReference,
        block: Option<u32>,
        cached: bool,
    },
    Changes {
        name: TableReference,
        from_range: RangeInclusive<u32>,
        chain: Vec<Arc<storage::Declaration>>,
        declared: storage::Declared,
    },
    Lookup {
        events: Option<Box<str>>,
        entry: Entry,
        value: ScalarValue,
        blocks: RangeInclusive<u32>,
    },
    Runtime {
        executor: Arc<Executor>,
        function: call::Function,
        owner: String,
        name: String,
        blocks: RangeInclusive<u32>,
        inputs: Vec<ScalarValue>,
        layout_block: u32,
    },
}

impl fmt::Debug for ScanKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Fixed(fixed) => f.debug_tuple("Fixed").field(fixed).finish(),
            Self::Blocks { upper } => f.debug_struct("Blocks").field("upper", upper).finish(),
            Self::Events { upper } => f.debug_struct("Events").field("upper", upper).finish(),
            Self::Extrinsics { upper } => {
                f.debug_struct("Extrinsics").field("upper", upper).finish()
            }
            Self::Point { name, block, cached } => f
                .debug_struct("Point")
                .field("name", name)
                .field("block", block)
                .field("cached", cached)
                .finish(),
            Self::Changes { name, from_range, chain: _, declared: _ } => f
                .debug_struct("Changes")
                .field("name", name)
                .field("from_range", from_range)
                .finish_non_exhaustive(),
            Self::Lookup { events: written, entry, value: _, blocks } => f
                .debug_struct("Lookup")
                .field("events", written)
                .field("entry", entry)
                .field("blocks", blocks)
                .finish_non_exhaustive(),
            Self::Runtime {
                executor: _,
                function: _,
                owner,
                name,
                blocks,
                inputs: _,
                layout_block: _,
            } => f
                .debug_struct("Runtime")
                .field("owner", owner)
                .field("name", name)
                .field("blocks", blocks)
                .finish_non_exhaustive(),
        }
    }
}

impl CatalogScan {
    fn new(kind: ScanKind, schema: SchemaRef) -> Self {
        Self { kind, schema }
    }
}

impl TableProvider for CatalogScan {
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
        match self.name {
            "table_changes" => call_table_changes(state, &statement, self.name, &values, last),
            "events" | "index" => call_lookup(&statement, self.name, &values, last),
            "runtime_call" | "view_function" => call_runtime(&statement, self.name, &values, last),
            _ => Err(DataFusionError::Plan(format!("invalid arguments for {}", self.name))),
        }
    }
}

fn call_table_changes(
    state: &SessionState,
    statement: &Statement,
    name: &str,
    values: &[ScalarValue],
    last: u32,
) -> Result<Arc<dyn TableProvider>> {
    let [reference, from, rest @ ..] = values else {
        return Err(DataFusionError::Plan(format!("invalid arguments for {name}")));
    };
    if rest.len() > 1 {
        return Err(DataFusionError::Plan(format!("invalid arguments for {name}")));
    }
    let entry_name = source(state, reference)?;
    let from = relation::block_number(from)
        .map_err(|failure| failure.context("invalid table_changes range"))?;
    let to = rest
        .first()
        .map(relation::block_number)
        .transpose()
        .map_err(|failure| failure.context("invalid table_changes range"))?
        .unwrap_or(last);
    if from > to || to > last {
        return Err(DataFusionError::Plan(format!(
            "invalid table_changes range {from}..={to} at session block {last}"
        )));
    }
    let from_range = from..=to;
    let declared = statement.storage_declarations(&entry_name, to)?;
    let (chain, schema) = if declared.has_unread(&from_range) {
        let placeholder = Arc::new(Schema::new(vec![
            Field::new("block", DataType::UInt32, false),
            Field::new("hashed", DataType::Boolean, true),
            Field::new("value", DataType::Null, true),
        ]));
        (Vec::new(), block::time::fields(&placeholder))
    } else {
        let mut charge = statement.declaration_charge()?;
        let (chain, _) = declared.chain(&entry_name, &from_range, &mut charge)?;
        let fields = storage::chain_shape(statement, &entry_name, to, &chain)?.fields();
        (chain, block::time::fields(&table::views(&fields)))
    };
    Ok(Arc::new(CatalogScan::new(
        ScanKind::Changes { name: entry_name, from_range, chain, declared },
        schema,
    )))
}

fn call_lookup(
    statement: &Statement,
    name: &str,
    values: &[ScalarValue],
    last: u32,
) -> Result<Arc<dyn TableProvider>> {
    let [path, value, range @ ..] = values else {
        return Err(DataFusionError::Plan(format!("invalid arguments for {name}")));
    };
    if range.len() > 2 {
        return Err(DataFusionError::Plan(format!("invalid arguments for {name}")));
    }
    let path_text = text(path)?;
    let Some(parsed_path) = shukuzo_core::identifier::type_path(&path_text) else {
        return Err(DataFusionError::Plan(format!("{name} requires a complete type path")));
    };
    let start = range.first().map(relation::block_number).transpose()?.unwrap_or(0);
    let end = range.get(1).map(relation::block_number).transpose()?.unwrap_or(last);
    if start > end || end > last {
        return Err(DataFusionError::Plan(format!(
            "invalid {name} range {start}..={end} at block {last}"
        )));
    }
    let (events_written, schema) = if name == "events" {
        let mut charge = statement.declaration_charge()?;
        let fields = events::fields(&statement.view, last, &mut charge)?;
        let taken = statement.event_written.lock().take();
        let written = match taken {
            Some(written) => written,
            None => format!("events('{path_text}')").into_boxed_str(),
        };
        (Some(written), block::time::fields(&fields))
    } else {
        (None, block::time::fields(&index::fields()))
    };
    Ok(Arc::new(CatalogScan::new(
        ScanKind::Lookup {
            events: events_written,
            entry: Entry::Index(parsed_path),
            value: value.clone(),
            blocks: start..=end,
        },
        schema,
    )))
}

fn call_runtime(
    statement: &Statement,
    name: &str,
    values: &[ScalarValue],
    last: u32,
) -> Result<Arc<dyn TableProvider>> {
    let Some(executor) = statement.executor.as_ref() else {
        return Err(DataFusionError::Plan(format!("{name} requires an executor")));
    };
    let [owner, method, inputs @ .., point, first, last_arg] = values else {
        return Err(DataFusionError::Plan(format!(
            "{name} requires a name and method followed by positional inputs"
        )));
    };
    let blocks = call::blocks(name, point, first, last_arg, last)?;
    let layout_block = *blocks.end();
    let function = if name == "runtime_call" { call::Function::Api } else { call::Function::View };
    let request = call::Request {
        function,
        owner: text(owner)?,
        name: text(method)?,
        blocks: blocks.clone(),
        inputs: Vec::from(inputs),
    };
    let schema = block::time::fields(&call::fields(statement, &request, layout_block)?);
    Ok(Arc::new(CatalogScan::new(
        ScanKind::Runtime {
            executor: Arc::clone(executor),
            function,
            owner: request.owner,
            name: request.name,
            blocks,
            inputs: request.inputs,
            layout_block,
        },
        schema,
    )))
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

/// The declarations through the head: fixed relations and each pallet's entries as live
/// `TableProvider`s registered in one catalog list.
pub(crate) fn declare(
    default_catalog: &str,
    default_schema: &str,
    tables: &Arc<Tables>,
    view: &ReadView,
    key: CatalogKey,
) -> Result<MemoryCatalogProviderList> {
    let fixed = MemorySchemaProvider::new();
    for relation in Fixed::ALL {
        let _ = fixed.register_table(
            String::from(relation.name()),
            Arc::new(CatalogScan::new(ScanKind::Fixed(relation), relation.fields())),
        )?;
    }
    let mut catalogue_charge = Charge::default();
    let events_fields = events::fields(view, tables.head.header().number, &mut catalogue_charge)?;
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
    let extrinsic_fields =
        extrinsics_catalog_fields(view, tables.head.header().number, &mut catalogue_charge)?;
    let body = table::extrinsics(table::empty(table::views(&extrinsic_fields))?)?;
    let extrinsics_fields = block::time::fields(&body.schema());
    let _ = fixed.register_table(
        String::from("extrinsics"),
        Arc::new(CatalogScan::new(ScanKind::Extrinsics { upper: None }, extrinsics_fields)),
    )?;
    let _ = fixed.register_table(String::from("chains"), Arc::new(table::chains(tables)?))?;
    let code = if tables.code.is_some() { Some(tables.code()?) } else { None };
    let source = Arc::new(CatalogSource {
        store: Arc::clone(&tables.store),
        declared_at: tables.head.header().number,
        key,
    });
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
    let (through, _) = code::state(tables.head.header().number);
    let declared =
        view.declared_names(Kind::Storage, through).map_err(error::external("tables"))?;
    for (pallet, members) in declared {
        reserve(&mut names, &TableReference::bare(pallet.as_str()))?;
        let schema = PalletSchema {
            source: Arc::clone(&source),
            pallet: pallet.clone(),
            members,
            fields: parking_lot::Mutex::default(),
        };
        let _ = schemas.register_schema(&pallet, Arc::new(schema))?;
    }
    let catalogs = MemoryCatalogProviderList::new();
    let _ = catalogs.register_catalog(String::from(default_catalog), Arc::new(schemas));
    Ok(catalogs)
}

/// The text of a non-null string constant.
fn text(value: &ScalarValue) -> Result<String> {
    #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
    match value {
        ScalarValue::Utf8(Some(value))
        | ScalarValue::Utf8View(Some(value))
        | ScalarValue::LargeUtf8(Some(value)) => Ok(value.clone()),
        _ => Err(DataFusionError::Plan(String::from("expected a non-null text constant"))),
    }
}

/// The relation a text constant names, resolved as `state`'s configuration resolves a name.
fn source(state: &SessionState, value: &ScalarValue) -> Result<TableReference> {
    let options = state.config_options();
    Ok(TableReference::parse_str_normalized(
        &text(value)?,
        !options.sql_parser.enable_ident_normalization,
    ))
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
        let head = self.source.declared_at;
        let view = self.source.store.read_view();
        if view.declaration_key(head).map_err(error::external("declarations"))? != self.source.key {
            return Err(DataFusionError::Plan(format!(
                "the declaration history for {entry} at block {head} changed after the catalogue was opened"
            )));
        }
        // The shared catalogue has no statement pool.
        let mut charge = Charge::default();
        let history = storage::Declared::read(&view, &entry, head, Charge::default())?;
        let present = history.at(&entry, head, &mut charge)?.is_some();
        let (chain, own) = history.chain(&entry, &(0..=head), &mut charge)?;
        let block = if present { head } else { own.first };
        let fields = point_fields(None, &entry, &chain, block)?;
        let uncached: Arc<dyn TableProvider> = Arc::new(CatalogScan::new(
            ScanKind::Point { name: entry.clone(), block: None, cached: false },
            Arc::clone(&fields),
        ));
        if !present {
            return Ok(Some(uncached));
        }
        let cached: Arc<dyn TableProvider> = Arc::new(CatalogScan::new(
            ScanKind::Point { name: entry, block: None, cached: true },
            fields,
        ));
        let _ = self.fields.lock().entry(String::from(name)).or_insert(cached);
        Ok(Some(uncached))
    }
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
        executor: Option<Arc<Executor>>,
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
            executor,
            declarations_only: relations == Relations::Declared,
            event_written: parking_lot::Mutex::new(None),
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
        let last = self.tables.head.header().number;
        if block > last {
            return Err(DataFusionError::External(Box::new(error::SqlError::VersionTooLarge {
                relation: format!("{name}"),
                block,
                head: last,
            })));
        }
        let mut charge = self.declaration_charge()?;
        let (chain, _) =
            self.storage_declarations(&name, block)?.point(&name, block, &mut charge)?;
        let fields = point_fields(Some(self), &name, &chain, block)?;
        Ok(Arc::new(CatalogScan::new(
            ScanKind::Point { name, block: Some(block), cached: false },
            fields,
        )))
    }

    /// Builds a lightweight versioned fixed-relation provider for `blocks`/`events`/`extrinsics`
    /// with `VERSION AS OF` / `TIMESTAMP AS OF`.
    pub(crate) fn fixed_version_provider(
        &self,
        name: &str,
        block: u32,
    ) -> Result<Arc<dyn TableProvider>> {
        let last = self.tables.head.header().number;
        if block > last {
            return Err(DataFusionError::External(Box::new(error::SqlError::VersionTooLarge {
                relation: String::from(name),
                block,
                head: last,
            })));
        }
        let mut charge = self.declaration_charge()?;
        let (kind, schema) = match name {
            "blocks" => (ScanKind::Blocks { upper: Some(block) }, block::fields()),
            "events" => {
                let fields = events::fields(&self.view, last, &mut charge)?;
                (ScanKind::Events { upper: Some(block) }, block::time::fields(&fields))
            }
            "extrinsics" => {
                let extrinsic_fields = extrinsics_catalog_fields(&self.view, last, &mut charge)?;
                let body = table::extrinsics(table::empty(table::views(&extrinsic_fields))?)?;
                (ScanKind::Extrinsics { upper: Some(block) }, block::time::fields(&body.schema()))
            }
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

    /// The declarations of the `kind` variant `pallet`.`name` that type the authored ranges,
    /// each from the first of their blocks it types.
    pub(crate) fn variant_runs(
        &self,
        kind: Kind,
        pallet: &str,
        name: &str,
        requested: &BTreeSet<(u32, u32)>,
        written: &impl fmt::Display,
    ) -> Result<crate::variant::Runs> {
        let Some(&last) = requested.iter().map(|(_, end)| end).max() else {
            return Ok(Ok(Vec::new()));
        };
        let mut charge = self.declaration_charge()?;
        let rows = storage::Rows::read(&self.view, kind, pallet, name, last, &mut charge)?;
        let mut declared = BTreeMap::new();
        for &(first, last) in requested {
            for (index, span, held) in rows.typed(&(first..=last)) {
                match held {
                    Held::Typed { declared: Some((resolved, code)), retained: _ } => {
                        self.record_variant_run(
                            &mut declared,
                            index,
                            rows.interval(index),
                            Some((resolved, code)),
                        )?;
                    }
                    Held::Typed { declared: None, retained: _ } => {
                        self.record_variant_run(&mut declared, index, rows.interval(index), None)?;
                    }
                    Held::Unread(_) | Held::Untyped(Some(_)) => {
                        let failure = error::declared::failed(
                            &self.view,
                            *span.start(),
                            &format!("{written}"),
                            "a variant",
                            held.reason(),
                            &mut charge,
                        )?;
                        return Ok(Err(Arc::new(failure)));
                    }
                    Held::Untyped(None) => {
                        return Err(error::external("variant")(
                            shukuzo_store::StoreError::MissingMetadata { block: *span.start() },
                        ));
                    }
                }
            }
        }
        Ok(Ok(declared.into_values().collect()))
    }

    pub(crate) fn field_owners(&self) -> Vec<FieldOwner> {
        self.fields.lock().clone()
    }

    pub(crate) fn body_declarations(
        &self,
        blocks: &RangeInclusive<u32>,
    ) -> Result<Vec<storage::BodyDeclaration>> {
        let mut charge = self.declaration_charge()?;
        let rows =
            storage::Rows::read(&self.view, Kind::Extension, "", "", *blocks.end(), &mut charge)?;
        // reason: genesis has no body.
        let bodies = (*blocks.start()).max(1)..=*blocks.end();
        let mut selected = Vec::new();
        for (_, span, held) in rows.typed(&bodies) {
            let first = *span.start();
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

    fn record_variant_run(
        &self,
        declared: &mut BTreeMap<usize, crate::variant::Run>,
        index: usize,
        blocks: RangeInclusive<u32>,
        entry: Option<(&code::declared::Resolved, &[u8; CODE_HASH_BYTES])>,
    ) -> Result<()> {
        let btree_map::Entry::Vacant(slot) = declared.entry(index) else { return Ok(()) };
        let run = match entry {
            Some((resolved, code)) => self.variant_run(blocks, resolved, code)?,
            None => crate::variant::Run { blocks, arm: None },
        };
        let _ = slot.insert(run);
        Ok(())
    }

    fn variant_run(
        &self,
        blocks: RangeInclusive<u32>,
        resolved: &code::declared::Resolved,
        code: &[u8; CODE_HASH_BYTES],
    ) -> Result<crate::variant::Run> {
        let spec = self
            .tables
            .store
            .runtime_version(code)
            .map_err(error::external("variant"))?
            .spec_version;
        let wire = match resolved.definition.as_ref() {
            code::declared::Definition::Call(wire) | code::declared::Definition::Event(wire) => {
                wire
            }
            code::declared::Definition::Storage { prefix: _, entry: _ }
            | code::declared::Definition::Extension(_)
            | code::declared::Definition::Error(_)
            | code::declared::Definition::Constant(_)
            | code::declared::Definition::Api(_)
            | code::declared::Definition::View(_)
            | code::declared::Definition::Outer(_)
            | code::declared::Definition::Index(_) => {
                return Err(DataFusionError::Internal(String::from(
                    "variant declaration is not an arm",
                )));
            }
        };
        let tree = shukuzo_core::schema::declaration::Tree::Record(wire.root.fields.clone());
        let binding =
            resolved.bind(&tree, &wire.definitions).map_err(error::external("variant"))?;
        let outer = binding.outer.map(|slot| slot.map(Arc::clone));
        Ok(crate::variant::Run {
            blocks,
            arm: Some(crate::variant::Arm {
                spec,
                indices: wire.root.indices,
                fields: wire.root.fields.clone(),
                definitions: wire.definitions.clone(),
                outer,
            }),
        })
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

struct PlannedExtrinsics {
    blocks: RangeInclusive<u32>,
    selected_components: Option<BTreeSet<String>>,
    reads_body: BodyRead,
    signer: Option<(String, ScalarValue)>,
    projection: storage::Projection,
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

struct PlannedRuntime {
    executor: Arc<Executor>,
    request: call::Request,
    layout_block: u32,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BodyRead {
    Needed,
    Omitted,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TimeProjection {
    Included,
    Omitted,
}

enum PlannedScan {
    Empty { schema: SchemaRef },
    Fixed(Fixed),
    Blocks { blocks: RangeInclusive<u32>, reads_body: BodyRead },
    Events { blocks: RangeInclusive<u32> },
    Extrinsics(Box<PlannedExtrinsics>),
    Point(Box<PlannedPoint>),
    Changes(Box<PlannedChanges>),
    Lookup(Box<PlannedLookup>),
    Runtime(Box<PlannedRuntime>),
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
const _: () = assert!(
    size_of::<PlannedRuntime>() <= 256,
    "planned runtime payload stays bounded behind its box"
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

fn selected_body_components(scan: &TableScan) -> Option<BTreeSet<String>> {
    let indices = scan.projection.as_ref()?;
    let schema = scan.source.schema();
    let mut selected = BTreeSet::new();
    for &index in indices {
        if let Some(field) = schema.fields().get(index)
            && BODY_COMPONENTS.contains(&field.name().as_str())
        {
            let _ = selected.insert(field.name().clone());
        }
    }
    Some(selected)
}

fn body_component_refs<'selected>(
    selected: Option<&'selected BTreeSet<String>>,
    signer: Option<&(String, ScalarValue)>,
) -> Option<BTreeSet<&'selected str>> {
    let set = selected?;
    let mut refs: BTreeSet<&str> = set.iter().map(String::as_str).collect();
    if signer.is_some() {
        let _ = refs.insert("address");
    }
    Some(refs)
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

fn plan_declared_scan(
    statement: &Statement,
    catalog_scan: &CatalogScan,
    scan: &TableScan,
    filters: &ScanFilters<'_>,
    projection: &storage::Projection,
) -> Result<PlannedScan> {
    let last = statement.tables.head.header().number;
    match &catalog_scan.kind {
        ScanKind::Point { name, block, cached } => {
            if !*cached {
                let at = block.unwrap_or(last);
                let mut charge = statement.declaration_charge()?;
                let _ = statement.storage_declarations(name, at)?.point(name, at, &mut charge)?;
            }
        }
        ScanKind::Extrinsics { upper } => {
            let cap = upper.unwrap_or(last);
            let blocks =
                relation::block_bounds(filters.filters, "block", 1..=cap, UpperBound::Preserve);
            let blocks =
                select_blocks(statement, blocks, filters.times, filters.projected_time, "block")?;
            let signer = relation::address_equality(filters.filters);
            let selected_components = selected_body_components(scan);
            let reads_body =
                signer.is_some() || selected_components.as_ref().is_none_or(|set| !set.is_empty());
            if reads_body && !blocks.is_empty() {
                let selected = statement.body_declarations(&blocks)?;
                let component_refs =
                    body_component_refs(selected_components.as_ref(), signer.as_ref());
                let _ = storage::bodies(
                    Some(statement),
                    &blocks,
                    &selected,
                    component_refs.as_ref(),
                    projection,
                )?;
            }
        }
        ScanKind::Changes { name, from_range, chain, declared } => {
            if chain.is_empty() {
                let blocks = relation::block_bounds(
                    filters.filters,
                    "block",
                    from_range.clone(),
                    UpperBound::Clamp,
                );
                let blocks = select_blocks(
                    statement,
                    blocks,
                    filters.times,
                    filters.projected_time,
                    "block",
                )?;
                let mut charge = statement.declaration_charge()?;
                let _ = declared.runs(name, &blocks, &mut charge)?;
                let _ = declared.chain(name, from_range, &mut charge)?;
            }
        }
        ScanKind::Fixed(_)
        | ScanKind::Blocks { upper: _ }
        | ScanKind::Events { upper: _ }
        | ScanKind::Lookup { events: _, entry: _, value: _, blocks: _ }
        | ScanKind::Runtime {
            executor: _,
            function: _,
            owner: _,
            name: _,
            blocks: _,
            inputs: _,
            layout_block: _,
        } => {}
    }
    Ok(PlannedScan::Empty { schema: Arc::clone(&catalog_scan.schema) })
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
    if statement.declarations_only {
        return plan_declared_scan(statement, catalog_scan, scan, &filters, &projection);
    }
    match &catalog_scan.kind {
        ScanKind::Fixed(fixed) => Ok(PlannedScan::Fixed(*fixed)),
        ScanKind::Blocks { upper } => {
            plan_blocks_scan(statement, scan, *upper, &filters, collected)
        }
        ScanKind::Events { upper } => {
            let cap = upper.unwrap_or(last);
            let blocks =
                relation::block_bounds(filters.filters, "block", 0..=cap, UpperBound::Preserve);
            let blocks =
                select_blocks(statement, blocks, filters.times, filters.projected_time, "block")?;
            if !blocks.is_empty() {
                collected
                    .inputs
                    .push(Requested { entries: BTreeSet::new(), blocks: blocks.clone() });
                collected.lookups.push(LookupSource::Events(blocks.clone()));
            }
            Ok(PlannedScan::Events { blocks })
        }
        ScanKind::Extrinsics { upper } => {
            plan_extrinsics_scan(statement, scan, *upper, &filters, projection, collected)
        }
        ScanKind::Point { name, block, cached: _ } => {
            plan_point_scan(statement, name, *block, &filters)
        }
        ScanKind::Changes { name: _, from_range: _, chain: _, declared: _ } => {
            plan_changes_scan(statement, &catalog_scan.kind, &filters, projection, collected)
        }
        ScanKind::Lookup { events: _, entry: _, value: _, blocks: _ } => {
            plan_lookup_scan(statement, &catalog_scan.kind, &filters, collected)
        }
        ScanKind::Runtime {
            executor: _,
            function: _,
            owner: _,
            name: _,
            blocks: _,
            inputs: _,
            layout_block: _,
        } => plan_runtime_scan(statement, &catalog_scan.kind, &filters),
    }
}

fn plan_lookup_scan(
    statement: &Statement,
    kind: &ScanKind,
    filters: &ScanFilters<'_>,
    collected: &mut Collected,
) -> Result<PlannedScan> {
    let ScanKind::Lookup { events: written, entry, value, blocks } = kind else {
        unreachable!("plan_lookup_scan only handles Lookup scans");
    };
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

fn plan_runtime_scan(
    statement: &Statement,
    kind: &ScanKind,
    filters: &ScanFilters<'_>,
) -> Result<PlannedScan> {
    let ScanKind::Runtime {
        executor,
        function,
        owner,
        name,
        blocks,
        inputs: call_inputs,
        layout_block,
    } = kind
    else {
        unreachable!("plan_runtime_scan only handles Runtime scans");
    };
    let blocks =
        relation::block_bounds(filters.filters, "block", blocks.clone(), UpperBound::Clamp);
    let blocks = select_blocks(statement, blocks, filters.times, filters.projected_time, "block")?;
    Ok(PlannedScan::Runtime(Box::new(PlannedRuntime {
        executor: Arc::clone(executor),
        request: call::Request {
            function: *function,
            owner: owner.clone(),
            name: name.clone(),
            blocks,
            inputs: call_inputs.clone(),
        },
        layout_block: *layout_block,
    })))
}

fn plan_blocks_scan(
    statement: &Statement,
    scan: &TableScan,
    upper: Option<u32>,
    filters: &ScanFilters<'_>,
    collected: &mut Collected,
) -> Result<PlannedScan> {
    let head = statement.tables.head.header().number;
    let cap = upper.unwrap_or(head);
    let blocks = relation::block_bounds(filters.filters, "number", 0..=cap, UpperBound::Clamp);
    let blocks = select_blocks(statement, blocks, filters.times, filters.projected_time, "number")?;
    let reads_body =
        if scan_uses_column(scan, "body") { BodyRead::Needed } else { BodyRead::Omitted };
    if !blocks.is_empty() {
        availability::requested(&blocks, &statement.tables.head)
            .map_err(error::external("blocks"))?;
        let entries = if reads_body == BodyRead::Needed {
            BTreeSet::from([Entry::Extrinsics])
        } else {
            BTreeSet::new()
        };
        collected.inputs.push(Requested { entries, blocks: blocks.clone() });
    }
    Ok(PlannedScan::Blocks { blocks, reads_body })
}

fn plan_extrinsics_scan(
    statement: &Statement,
    scan: &TableScan,
    upper: Option<u32>,
    filters: &ScanFilters<'_>,
    projection: storage::Projection,
    collected: &mut Collected,
) -> Result<PlannedScan> {
    let last = statement.tables.head.header().number;
    let cap = upper.unwrap_or(last);
    let blocks = relation::block_bounds(filters.filters, "block", 1..=cap, UpperBound::Preserve);
    let blocks = select_blocks(statement, blocks, filters.times, filters.projected_time, "block")?;
    let signer = relation::address_equality(filters.filters);
    let selected_components = selected_body_components(scan);
    let reads_body =
        if signer.is_some() || selected_components.as_ref().is_none_or(|set| !set.is_empty()) {
            BodyRead::Needed
        } else {
            BodyRead::Omitted
        };
    let visible = *blocks.start()..=(*blocks.end()).min(last);
    if !visible.is_empty() {
        collected.inputs.push(Requested {
            entries: BTreeSet::from([Entry::Extrinsics]),
            blocks: visible.clone(),
        });
        if signer.is_some() {
            collected.lookups.push(LookupSource::Signers(visible));
        }
    }
    Ok(PlannedScan::Extrinsics(Box::new(PlannedExtrinsics {
        blocks,
        selected_components,
        reads_body,
        signer,
        projection,
    })))
}

fn plan_point_scan(
    statement: &Statement,
    name: &TableReference,
    block: Option<u32>,
    filters: &ScanFilters<'_>,
) -> Result<PlannedScan> {
    let last = statement.tables.head.header().number;
    let at = block.unwrap_or(last);
    if at > last {
        return Err(DataFusionError::External(Box::new(error::SqlError::VersionTooLarge {
            relation: format!("{name}"),
            block: at,
            head: last,
        })));
    }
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
    kind: &ScanKind,
    filters: &ScanFilters<'_>,
    projection: storage::Projection,
    collected: &mut Collected,
) -> Result<PlannedScan> {
    let ScanKind::Changes { name, from_range, chain, declared } = kind else {
        unreachable!("plan_changes_scan only handles Changes scans");
    };
    let blocks =
        relation::block_bounds(filters.filters, "block", from_range.clone(), UpperBound::Clamp);
    let blocks = select_blocks(statement, blocks, filters.times, filters.projected_time, "block")?;
    let mut charge = statement.declaration_charge()?;
    if chain.is_empty() {
        let _ = declared.runs(name, &blocks, &mut charge)?;
        let _ = declared.chain(name, from_range, &mut charge)?;
    }
    let held = statement.view.write_ranges(&statement.tables.head);
    availability::require_kept(&held, &blocks).map_err(error::external("table_changes"))?;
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
        chain: Vec::from(chain.as_slice()),
        runs,
        from_range: from_range.clone(),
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
        PlannedScan::Blocks { blocks, reads_body } => build_blocks(statement, blocks, reads_body)?,
        PlannedScan::Events { blocks } => Arc::new(events::ordinary(statement, blocks)?),
        PlannedScan::Extrinsics(extrinsics) => Arc::new(build_extrinsics(
            statement,
            extrinsics.blocks,
            extrinsics.selected_components.as_ref(),
            extrinsics.reads_body,
            extrinsics.signer.as_ref(),
            &extrinsics.projection,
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
            None => Arc::new(index::table(statement, lookup.entry, &lookup.value, lookup.blocks)?),
        },
        PlannedScan::Runtime(runtime) => Arc::new(call::table(
            statement,
            runtime.executor,
            &runtime.request,
            runtime.layout_block,
        )?),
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
    let (table, entries): (Arc<dyn TableProvider>, _) = match fixed {
        Fixed::Runtimes => (
            Arc::new(runtime::table(&statement.tables.store, statement.preparation()?.source())?),
            code_entries(),
        ),
        Fixed::RuntimeHistory => {
            (Arc::new(runtime::history(&statement.preparation()?, blocks.clone())?), code_entries())
        }
    };
    let plan =
        LogicalPlanBuilder::scan("input", datasource::provider_as_source(table), None)?.build()?;
    Ok(Arc::new(status::table(statement, plan, Some(entries), blocks)?))
}

fn build_blocks(
    statement: &Statement,
    blocks: RangeInclusive<u32>,
    reads_body: BodyRead,
) -> Result<Arc<dyn TableProvider>> {
    if blocks.is_empty() {
        return Ok(Arc::new(EmptyTable::new(block::fields())));
    }
    let body = BTreeSet::from([Entry::Extrinsics]);
    if reads_body == BodyRead::Needed {
        let required = (*blocks.start()).max(1)..=*blocks.end();
        if !required.is_empty() {
            statement
                .captured()
                .require(&body, required, None)
                .map_err(error::external("blocks body"))?;
        }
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
            statement,
            &changes.name,
            *changes.from_range.end(),
            &changes.chain,
        )?
        .fields();
        return Ok(ViewTable::new(table::empty(table::views(&fields))?, None));
    }
    availability::require_kept(statement.captured().writes(), &changes.blocks)
        .map_err(error::external("table_changes"))?;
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
    selected_components: Option<&BTreeSet<String>>,
    reads_body: BodyRead,
    signer: Option<&(String, ScalarValue)>,
    projection: &storage::Projection,
) -> Result<ViewTable> {
    let entry = Entry::Extrinsics;
    if blocks.is_empty() {
        let mut charge = statement.declaration_charge()?;
        let fields = table::views(&storage::body_fields(
            &statement.view,
            statement.tables.head.header().number,
            &mut charge,
        )?);
        return table::extrinsics(table::empty(fields)?);
    }
    let visible = *blocks.start()..=(*blocks.end()).min(statement.tables.head.header().number);
    let held = if visible.is_empty() {
        Vec::new()
    } else {
        let captured = statement.captured();
        captured.kept_from(*visible.start()).map_err(error::external("extrinsics"))?;
        captured.kept(&entry, visible).map_err(error::external("extrinsics"))?
    };
    availability::require_kept(&held, &blocks).map_err(error::external("extrinsics"))?;
    let (relation, postings) = if reads_body == BodyRead::Needed {
        let mut charge = statement.declaration_charge()?;
        let signed = error::declared::read_extrinsics(&statement.view, &blocks, &mut charge)?;
        let selected = statement.body_declarations(&blocks)?;
        let component_refs = body_component_refs(selected_components, signer);
        let aligned = storage::bodies(
            Some(statement),
            &blocks,
            &selected,
            component_refs.as_ref(),
            projection,
        )?;
        let postings = match signer {
            Some(signer) => signer_postings(statement, &blocks, signer, &signed)?,
            None => Vec::new(),
        };
        let declarations = selected.into_iter().map(Arc::new).collect();
        (history::Relation::AlignedBodies { aligned: Arc::new(aligned), declarations }, postings)
    } else {
        (history::Relation::BodyPositions, Vec::new())
    };
    let first = *blocks.start();
    let plan =
        history::read(statement, &entry, blocks.clone(), first, &relation, None, postings)?.1;
    let table = table::extrinsics(plan)?;
    status::table(statement, table.logical_plan().clone(), Some(BTreeSet::from([entry])), blocks)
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

fn extrinsics_catalog_fields(view: &ReadView, head: u32, charge: &mut Charge) -> Result<SchemaRef> {
    let fields = storage::body_fields(view, head, charge)?;
    let is_raw =
        fields.field_with_name("value").is_ok_and(|field| *field.data_type() == DataType::Binary);
    if !is_raw {
        return Ok(fields);
    }
    let call_members = vec![
        Arc::new(Field::new("pallet", DataType::Utf8View, true)),
        Arc::new(Field::new("name", DataType::Utf8View, true)),
        Arc::new(Field::new("encoded", DataType::BinaryView, true)),
    ];
    let components = vec![
        Arc::new(Field::new("preamble", DataType::UInt8, true)),
        Arc::new(Field::new("address", DataType::Null, true)),
        Arc::new(Field::new("signature", DataType::Null, true)),
        Arc::new(Field::new("call", DataType::Struct(Fields::from(call_members)), true)),
        Arc::new(Field::new("extensions", DataType::Null, true)),
    ];
    Ok(shukuzo_store::schema::extrinsics(&Field::new(
        "value",
        DataType::Struct(Fields::from(components)),
        true,
    )))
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
                executor: None,
                declarations_only: false,
                event_written: parking_lot::Mutex::new(None),
            }
        }
    }
}
