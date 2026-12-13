use crate::arguments::{BoundEnd, block_number};
use crate::call::Executor;
use crate::preparation::Preparation;
use crate::relation::Fixed;
use crate::{
    arguments, block, call, error::external, events, history, index, runtime, status, storage,
    table,
};
use arrow::datatypes::{DataType, SchemaRef};
use datafusion::catalog::view::ViewTable;
use datafusion::catalog::{
    CatalogProvider, MemoryCatalogProvider, MemorySchemaProvider, SchemaProvider,
    TableFunctionArgs, TableFunctionImpl, TableProvider,
};
use datafusion::common::{
    DataFusionError, ResolvedTableReference, Result, ScalarValue, TableReference,
};
use datafusion::datasource::empty::EmptyTable;
use datafusion::datasource::provider_as_source;
use datafusion::execution::SessionState;
use shukuzo_core::merkle::Entry;

use datafusion::logical_expr::{LogicalPlanBuilder, TableType};
use datafusion::sql::sqlparser::tokenizer::Location;
use shukuzo_store::runtime::{Facts, Metadata};

use core::ops::RangeInclusive;
use core::pin::Pin;
use shukuzo_core::extrinsic::table::Table;
use shukuzo_store::code::declared::{Held, Kind};
use shukuzo_store::finality::Finalized;
use shukuzo_store::import::{History, LookupSource, Requested};
use shukuzo_store::{ReadView, Store, StoreError, code, schema};
use sp_core::storage::well_known_keys::CODE;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::{Arc, OnceLock};

/// The width of a metadata identity in bytes.
pub(crate) const IDENTITY_LEN: usize = 32;

const FIXED_COLUMNS: usize = 3;

pub(crate) struct Tables {
    pub store: Arc<Store>,
    pub head: Finalized,
    /// The code that executed the head, which types its relations; a bootstrap block keeps none.
    pub code: Option<HeadCode>,
    pub code_error: Option<Arc<DataFusionError>>,
    /// The typed post-states through the head, from the store's first history point.
    pub extrinsic: (Option<Arc<Table>>, SchemaRef),
}

/// The head's execution code: its metadata, code hash and declarations.
pub(crate) struct HeadCode {
    pub metadata: Metadata,
    pub hash: [u8; IDENTITY_LEN],
    pub facts: Arc<Facts>,
}

/// Providers keyed by relation name or by table function and evaluated arguments.
pub(crate) struct PreparedStatement {
    pub relations: Vec<(ResolvedTableReference, Arc<dyn TableProvider>)>,
    pub catalogs: BTreeMap<Arc<str>, Arc<dyn CatalogProvider>>,
    pub variant_ranges: BTreeMap<ResolvedTableReference, RangeInclusive<u32>>,
    pub calls: Arc<[PreparedCall]>,
}

/// Whether a named point supplies rows or only the shape of its declaration.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Points {
    Fields,
    Rows,
}

impl Points {
    fn fields_only(self, call: &Call) -> bool {
        self == Self::Fields
            && matches!(call, Call::Point { name: _, block: _, chain: _, own: _, lookup: _ })
    }
}

/// One statement's captures: the code history its typed providers share and the imported history
/// its relations read. Its providers hold what they read, so dropping it after status is read
/// releases what remains.
pub(crate) struct Statement {
    pub control: Arc<crate::session::planning::Planning>,
    pub tables: Arc<Tables>,
    pub pool: Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
    pub inputs: parking_lot::Mutex<Vec<status::Input>>,
    pub fields: FieldOwners,
    #[expect(
        clippy::disallowed_types,
        reason = "the first provider that needs the preparation builds it, and later providers of the statement read it"
    )]
    pub preparation: OnceLock<Arc<Preparation>>,
    pub captured: Option<Arc<History>>,
    /// The publication that owns the inputs while planning and result status choose them.
    pub view: ReadView,
}

/// Keeps the reservations shared by the fields exported from a statement.
pub(crate) type FieldOwner = Arc<dyn Send + Sync>;
pub(crate) type FieldOwners = Arc<parking_lot::Mutex<Vec<FieldOwner>>>;

enum Call {
    Fixed(Fixed),
    Events(RangeInclusive<u32>),
    Blocks {
        blocks: RangeInclusive<u32>,
        columns: arguments::Columns,
    },
    Extrinsics {
        blocks: RangeInclusive<u32>,
        columns: arguments::Columns,
        signer: Option<ScalarValue>,
    },
    Changes {
        name: TableReference,
        /// Every declaration of the name, which types the columns.
        chain: Vec<Arc<storage::Declaration>>,
        runs: Vec<storage::Run>,
        blocks: RangeInclusive<u32>,
        keys: Vec<(usize, ScalarValue)>,
        columns: arguments::Columns,
    },
    Point {
        name: TableReference,
        block: u32,
        chain: Vec<Arc<storage::Declaration>>,
        /// The declaration decoding the block's rows.
        own: Arc<storage::Declaration>,
        lookup: storage::Lookup,
    },
    /// One key of `name` at each block a join names.
    Versions {
        name: TableReference,
        declared: storage::Declared,
        chain: Vec<Arc<storage::Declaration>>,
        keys: Vec<(usize, ScalarValue)>,
        columns: arguments::Columns,
    },
    Lookup {
        occurrence: shukuzo_store::import::Occurrence,
        entry: Entry,
        value: ScalarValue,
        blocks: RangeInclusive<u32>,
    },
    Runtime {
        executor: Arc<Executor>,
        call: call::Request,
        columns: arguments::Columns,
        layout_block: u32,
    },
}

#[derive(Debug)]
pub(crate) struct PreparedCall {
    pub locations: Vec<Location>,
    pub name: TableReference,
    pub args: Vec<ScalarValue>,
    pub variant_range: Option<RangeInclusive<u32>>,
    pub body: bool,
    pub table: Option<Arc<dyn TableProvider>>,
}

struct RequestedRelation {
    locations: Vec<Location>,
    name: TableReference,
    args: Vec<ScalarValue>,
    call: Option<Call>,
    writes: Option<RangeInclusive<u32>>,
}

/// The table function resolves constant arguments in its statement's prepared inputs.
#[derive(Debug)]
pub(crate) struct Function {
    pub name: &'static str,
    pub calls: Arc<[PreparedCall]>,
}

/// The metadata source retained once by all the providers in a catalogue.
#[derive(Debug)]
struct CatalogSource {
    store: Arc<Store>,
    metadata: Option<Metadata>,
    /// The block that supplied this metadata when the catalogue was created.
    declared_at: u32,
}

/// The fixed relations and the extrinsic declaration built when its schema is requested.
#[derive(Debug)]
struct FixedSchema {
    fixed: MemorySchemaProvider,
    source: Arc<CatalogSource>,
    body: SchemaRef,
    extrinsics: parking_lot::Mutex<Option<Arc<dyn TableProvider>>>,
}

impl FixedSchema {
    fn extrinsics(&self) -> Result<Arc<dyn TableProvider>> {
        let mut cached = self.extrinsics.lock();
        if let Some(table) = &*cached {
            return Ok(Arc::clone(table));
        }
        let body = table::views(&self.body);
        let fields =
            crate::outcome::declared(&self.source.store, self.source.metadata.as_ref(), &body)?;
        let fields = table::extrinsics(table::empty(fields)?)?.schema();
        let table: Arc<dyn TableProvider> = Arc::new(EmptyTable::new(block::time::fields(&fields)));
        *cached = Some(Arc::clone(&table));
        Ok(table)
    }
}

#[tonic::async_trait]
impl SchemaProvider for FixedSchema {
    fn table_names(&self) -> Vec<String> {
        let mut names = self.fixed.table_names();
        names.push(String::from("extrinsics"));
        names
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        if name == "extrinsics" {
            return self.extrinsics().map(Some);
        }
        self.fixed.table(name).await
    }

    async fn table_type(&self, name: &str) -> Result<Option<TableType>> {
        if name == "extrinsics" {
            return Ok(Some(TableType::View));
        }
        self.fixed.table_type(name).await
    }

    fn table_exist(&self, name: &str) -> bool {
        name == "extrinsics" || self.fixed.table_exist(name)
    }

    fn register_table(
        &self,
        name: String,
        table: Arc<dyn TableProvider>,
    ) -> Result<Option<Arc<dyn TableProvider>>> {
        if name == "extrinsics" {
            return Err(DataFusionError::Execution(format!("The table {name} already exists")));
        }
        self.fixed.register_table(name, table)
    }

    fn deregister_table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        self.fixed.deregister_table(name)
    }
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

impl Tables {
    fn execution_code(view: &ReadView, head: &Finalized) -> Result<Option<HeadCode>> {
        // reason: bootstrap or an unjoined execution may leave the head's parent unavailable.
        // Untyped relations still exist; typed relations need that parent's captured code.
        let history =
            view.first_history_point().map_err(external("tables"))?..=head.header().number;
        let selection = if history.is_empty() {
            None
        } else {
            let (parent, call) = code::state(head.header().number);
            let captured =
                view.code_history(head, parent..=parent, call, None).map_err(external("tables"))?;
            let source = captured.sources().next().and_then(|(_, source)| source);
            source
                .map(|source| source.prepare(call))
                .transpose()
                .map_err(external("tables"))?
                .flatten()
        };
        match selection {
            Some(selection) => {
                let hash = selection.code().hash();
                let metadata = selection.code().metadata().map_err(external("tables"))?;
                let facts = facts(view.store(), &metadata)?;
                Ok(Some(HeadCode { metadata, hash, facts }))
            }
            None => Ok(None),
        }
    }

    pub(crate) fn new(view: &ReadView, head: Finalized) -> Result<Self> {
        let store = Arc::clone(view.store());
        let (code, code_error) = match Self::execution_code(view, &head) {
            Ok(code) => (code, None),
            Err(error) => {
                let block = head.header().number;
                (None, Some(Arc::new(error.context(format!("runtime metadata at block {block}")))))
            }
        };
        let selected = code
            .as_ref()
            .map(|code| store.extrinsic_table(&code.metadata))
            .transpose()
            .map_err(external("tables"))?
            .flatten();
        let fields = match &selected {
            Some(selected) => schema::extrinsics(selected.field()),
            None => {
                schema::extrinsics(&arrow::datatypes::Field::new("value", DataType::Binary, true))
            }
        };
        Ok(Self { store, head, code, code_error, extrinsic: (selected, fields) })
    }

    /// The head's execution code, which typed relations require.
    pub(crate) fn code(&self) -> Result<&HeadCode> {
        if let Some(error) = &self.code_error {
            return Err(DataFusionError::from(error));
        }
        let Some(code) = self.code.as_ref() else {
            return Err(DataFusionError::Plan(format!(
                "no code that executed head {} is kept, so it has no typed relations",
                self.head.header().number
            )));
        };
        Ok(code)
    }

    /// The history `call` reads from the statement's capture, none where it reads no history or
    /// reads one key.
    fn input(&self, view: &ReadView, call: &Call) -> Result<Option<Requested>> {
        let last = self.head.header().number;
        let (entries, blocks) = match call {
            Call::Fixed(Fixed::Runtimes | Fixed::RuntimeHistory)
            | Call::Runtime { executor: _, call: _, columns: _, layout_block: _ }
            | Call::Versions { name: _, declared: _, chain: _, keys: _, columns: _ } => {
                return Ok(None);
            }
            Call::Blocks { blocks, columns } => {
                if blocks.is_empty() {
                    return Ok(None);
                }
                shukuzo_store::availability::requested(blocks, &self.head)
                    .map_err(external("blocks"))?;
                let entries = if columns.uses("body") {
                    BTreeSet::from([Entry::Extrinsics])
                } else {
                    BTreeSet::new()
                };
                (entries, blocks.clone())
            }
            Call::Events(blocks) => {
                if blocks.is_empty() {
                    return Ok(None);
                }
                (BTreeSet::new(), blocks.clone())
            }
            Call::Extrinsics { blocks, columns: _, signer: _ } => {
                let visible = *blocks.start()..=(*blocks.end()).min(last);
                if visible.is_empty() {
                    return Ok(None);
                }
                (BTreeSet::from([Entry::Extrinsics]), visible)
            }
            Call::Point { name: _, own, lookup, block: _, chain: _ }
                if own.storage.hashers().is_empty() || lookup.is_key() =>
            {
                return Ok(None);
            }
            Call::Point { name: _, own, block, chain: _, lookup: _ } => {
                let point = view
                    .require_point(&self.head, &own.entry, *block)
                    .map_err(external("storage"))?;
                (BTreeSet::from([own.entry.clone()]), point.capture_start()..=*block)
            }
            Call::Changes { runs, blocks, name: _, chain: _, keys: _, columns: _ } => {
                if blocks.is_empty() {
                    return Ok(None);
                }
                (runs.iter().map(|run| run.declared.entry.clone()).collect(), blocks.clone())
            }
            Call::Lookup { entry, blocks, occurrence: _, value: _ } => {
                if blocks.is_empty() {
                    return Ok(None);
                }
                (BTreeSet::from([entry.clone()]), blocks.clone())
            }
        };
        Ok(Some(Requested { entries, blocks }))
    }
}

/// The facts of `metadata`, which typed relations require to be portable.
pub(crate) fn facts(store: &Store, metadata: &Metadata) -> Result<Arc<Facts>> {
    let Some(facts) = store.facts(metadata).map_err(external("facts"))? else {
        return Err(DataFusionError::Plan(String::from(
            "typed relations require portable metadata",
        )));
    };
    Ok(facts)
}

/// Records `name`, refused when another object of the catalog already has it.
fn reserve(names: &mut BTreeSet<TableReference>, name: &TableReference) -> Result<()> {
    if !names.insert(name.clone()) {
        return Err(DataFusionError::Plan(format!("SQL object {name} is declared more than once")));
    }
    Ok(())
}

/// The declarations through the head: fixed relations and each pallet's entries, with fields and
/// no rows. Statements plan over them with their own prepared relations and table functions.
pub(crate) fn declare(
    default_schema: &str,
    tables: &Arc<Tables>,
    view: &ReadView,
) -> Result<MemoryCatalogProvider> {
    let fixed = MemorySchemaProvider::new();
    for relation in Fixed::ALL {
        let _ = fixed.register_table(
            String::from(relation.name()),
            Arc::new(EmptyTable::new(relation.fields())),
        )?;
    }
    for (name, fields) in
        [("blocks", block::fields()), ("events", block::time::fields(&events::fields()))]
    {
        let _ = fixed.register_table(String::from(name), Arc::new(EmptyTable::new(fields)))?;
    }
    let _ = fixed.register_table(String::from("chains"), Arc::new(table::chains(tables)?))?;
    let code = if tables.code.is_some() { Some(tables.code()?) } else { None };
    let source = Arc::new(CatalogSource {
        store: Arc::clone(&tables.store),
        metadata: code.map(|code| code.metadata.clone()),
        declared_at: tables.head.header().number,
    });
    let fixed = FixedSchema {
        fixed,
        source: Arc::clone(&source),
        body: Arc::clone(&tables.extrinsic.1),
        extrinsics: parking_lot::Mutex::default(),
    };
    let schemas = MemoryCatalogProvider::new();
    let _ = schemas.register_schema(default_schema, Arc::new(fixed))?;
    let reserved =
        [TableReference::bare(default_schema), TableReference::bare("information_schema")];
    // reason: the declared names are a map, so only the head's own metadata shows a pallet or
    // an entry it declares twice.
    let mut head = BTreeSet::from(reserved.clone());
    let pallets = match code {
        Some(code) => code.facts.pallets().map_err(external("tables"))?,
        None => &[],
    };
    for pallet in pallets {
        reserve(&mut head, &TableReference::bare(pallet.name()))?;
        for (entry, _, _) in pallet.entries() {
            reserve(&mut head, &TableReference::partial(pallet.name(), entry))?;
        }
    }
    let mut names = BTreeSet::from(reserved);
    let (through, _) = code::state(tables.head.header().number);
    let declared = view.declared_names(Kind::Storage, through).map_err(external("tables"))?;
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
    Ok(schemas)
}

impl TableFunctionImpl for Function {
    fn call_with_args(&self, args: TableFunctionArgs<'_, '_>) -> Result<Arc<dyn TableProvider>> {
        let expressions = args.exprs();
        let Some(call) = self.calls.iter().find(|call| call.matches(self.name, expressions)) else {
            return Err(DataFusionError::Plan(format!(
                "{} has no prepared inputs for its arguments",
                self.name
            )));
        };
        let Some(table) = call.table.as_ref() else {
            return Err(DataFusionError::Plan(format!("{} has no prepared provider", self.name)));
        };
        Ok(Arc::clone(table))
    }
}

impl PreparedCall {
    fn matches(&self, name: &str, expressions: &[datafusion::logical_expr::Expr]) -> bool {
        if self.name.table() != name || self.args.len() != expressions.len() {
            return false;
        }
        // reason: the guard returned unless the constant and expression counts agree.
        self.args.iter().zip(expressions).all(|(value, expression)| {
            matches!(expression, datafusion::logical_expr::Expr::Literal(found, _) if found == value)
        })
    }
}

/// The numeric and temporal bounds on one occurrence, before it chooses a file.
struct Bounds {
    blocks: Option<RangeInclusive<u32>>,
    times: Option<Box<block::time::Filter>>,
    projected: bool,
}

impl Bounds {
    fn storage(
        &mut self,
        columns: &arguments::Columns,
        declaration: &storage::Declaration,
    ) -> Result<()> {
        if columns.alias_count() != 0 {
            let block = declaration.storage.fields().index_of("block")?;
            self.projected = columns.uses_time(block + 1);
        }
        Ok(())
    }

    fn point(
        &mut self,
        statement: &Statement,
        points: Points,
        call: &Call,
        columns: &arguments::Columns,
    ) -> Result<Option<RangeInclusive<u32>>> {
        if points.fields_only(call) {
            return Ok(None);
        }
        let Call::Point { name: _, block, chain: _, own, lookup: _ } = call else {
            unreachable!("point requests prepare a point call")
        };
        self.storage(columns, own)?;
        self.writes(statement, *block)
    }

    /// A point can return any last write from the imported state through the point.
    fn writes(&self, statement: &Statement, last: u32) -> Result<Option<RangeInclusive<u32>>> {
        if !self.projected && self.times.is_none() {
            return Ok(None);
        }
        let clock = statement.view.clock().map_err(external("timestamp"))?;
        let state = *clock.blocks().start() - 1;
        let blocks = self.select(statement, state..=last, "block")?;
        Ok(if self.times.is_some() || self.blocks.is_some() { Some(blocks) } else { None })
    }

    fn select(
        &self,
        statement: &Statement,
        mut blocks: RangeInclusive<u32>,
        name: &'static str,
    ) -> Result<RangeInclusive<u32>> {
        if let Some(bounds) = &self.blocks {
            blocks = *blocks.start().max(bounds.start())..=*blocks.end().min(bounds.end());
        }
        if self.projected || self.times.is_some() {
            let clock = statement.view.clock().map_err(external("timestamp"))?;
            if let Some(times) = &self.times {
                blocks = block::time::narrowed(&clock, blocks, &times.span, &times.written, name)?;
            }
            block::time::require(&clock, &blocks, name)?;
        }
        Ok(blocks)
    }
}

fn request(
    statement: &Statement,
    state: &SessionState,
    name: &str,
    values: &[ScalarValue],
    keys: &[(usize, ScalarValue)],
    columns: arguments::Columns,
    bounds: &mut Bounds,
) -> Result<Call> {
    let last = statement.tables.head.header().number;
    let store = &statement.tables.store;
    Ok(match (name, values) {
        ("table_changes", [reference, from, rest @ ..]) if rest.len() <= 1 => {
            let entry_name = source(state, reference)?;
            let from =
                block_number(from).map_err(|error| error.context("invalid table_changes range"))?;
            let to = rest
                .first()
                .map(block_number)
                .transpose()
                .map_err(|error| error.context("invalid table_changes range"))?
                .unwrap_or(last);
            if from > to || to > last {
                return Err(DataFusionError::Plan(format!(
                    "invalid table_changes range {from}..={to} at session block {last}"
                )));
            }
            let declared = storage::Declared::read(&statement.view, store, &entry_name, last)?;
            let (chain, latest) = declared.chain(&entry_name)?;
            bounds.storage(&columns, &latest)?;
            let blocks = bounds.select(statement, from..=to, "block")?;
            let held = statement.view.write_ranges(&statement.tables.head);
            require_held(&blocks, &held).map_err(external("table_changes"))?;
            let runs = declared.runs(&entry_name, &blocks)?;
            Call::Changes { name: entry_name, chain, runs, blocks, keys: Vec::from(keys), columns }
        }
        ("table_versions", [reference]) => {
            let entry_name = source(state, reference)?;
            let declared = storage::Declared::read(&statement.view, store, &entry_name, last)?;
            let (chain, latest) = declared.chain(&entry_name)?;
            bounds.storage(&columns, &latest)?;
            Call::Versions { name: entry_name, declared, chain, keys: Vec::from(keys), columns }
        }
        ("events" | "index", [path, value, range @ ..]) if range.len() <= 2 => {
            let Some(path) = shukuzo_core::identifier::type_path(&text(path)?) else {
                return Err(DataFusionError::Plan(format!("{name} requires a complete type path")));
            };
            let start = range.first().map(block_number).transpose()?.unwrap_or(0);
            let end = range.get(1).map(block_number).transpose()?.unwrap_or(last);
            if start > end || end > last {
                return Err(DataFusionError::Plan(format!(
                    "invalid {name} range {start}..={end} at block {last}"
                )));
            }
            let occurrence = if name == "events" {
                shukuzo_store::import::Occurrence::Events
            } else {
                shukuzo_store::import::Occurrence::Keys
            };
            Call::Lookup {
                occurrence,
                entry: Entry::Index(path),
                value: value.clone(),
                blocks: bounds.select(statement, start..=end, "block")?,
            }
        }
        _ => {
            return Err(DataFusionError::Plan(format!("invalid arguments for {name}")));
        }
    })
}

fn runtime_request(
    statement: &Statement,
    executor: &Arc<Executor>,
    name: &str,
    values: &[ScalarValue],
    columns: arguments::Columns,
    bounds: &Bounds,
) -> Result<Call> {
    let [owner, method, inputs @ .., point, first, last] = values else {
        return Err(DataFusionError::Plan(format!(
            "{name} requires a name and method followed by positional inputs"
        )));
    };
    let head = statement.tables.head.header().number;
    let blocks = call::blocks(name, point, first, last, head)?;
    let layout_block = *blocks.end();
    let blocks = bounds.select(statement, blocks, "block")?;
    Ok(Call::Runtime {
        executor: Arc::clone(executor),
        call: call::Request {
            function: if name == "runtime_call" {
                call::Function::Api
            } else {
                call::Function::View
            },
            owner: text(owner)?,
            name: text(method)?,
            blocks,
            inputs: Vec::from(inputs),
        },
        columns,
        layout_block,
    })
}

/// Refuses `blocks` unless the ascending intervals of `held` cover each of them, naming the first
/// block none holds.
fn require_held(
    blocks: &RangeInclusive<u32>,
    held: &[RangeInclusive<u32>],
) -> Result<(), StoreError> {
    if blocks.is_empty() {
        return Ok(());
    }
    let mut missing = *blocks.start();
    for available in held {
        if available.contains(&missing) {
            if available.end() >= blocks.end() {
                return Ok(());
            }
            missing = available.end() + 1;
        }
    }
    Err(StoreError::MissingHistory { block: missing })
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
        Box::pin(async move {
            if !self.members.contains(name) {
                return Ok(None);
            }
            if let Some(table) = self.fields.lock().get(name) {
                return Ok(Some(Arc::clone(table)));
            }
            let entry = TableReference::partial(self.pallet.as_str(), name);
            let (store, head) = (&self.source.store, self.source.declared_at);
            let declared = storage::Declared::read(&store.read_view(), store, &entry, head)?;
            let (chain, last) = declared.chain(&entry)?;
            let fields = point_fields(None, &entry, &chain, &last, head)?;
            let table: Arc<dyn TableProvider> = Arc::new(EmptyTable::new(fields));
            let table = Arc::clone(self.fields.lock().entry(String::from(name)).or_insert(table));
            Ok(Some(table))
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
        self.members.contains(name)
    }
}

impl Statement {
    /// The metadata identity of the code typing `state`, refused when none is kept.
    pub(crate) fn identity(&self, state: u32) -> Result<[u8; IDENTITY_LEN]> {
        let Some(identity) = self.preparation()?.identity(state).map_err(external("metadata"))?
        else {
            return Err(DataFusionError::Plan(format!(
                "runtime metadata is unavailable at block {state}"
            )));
        };
        Ok(identity)
    }

    fn point(
        &self,
        name: &TableReference,
        block: Option<u32>,
        keys: &[(usize, ScalarValue)],
    ) -> Result<Call> {
        let last = self.tables.head.header().number;
        let block = block.unwrap_or(last);
        if block > last {
            return Err(DataFusionError::External(Box::new(
                crate::error::SqlError::VersionTooLarge {
                    relation: format!("{name}"),
                    block,
                    head: last,
                },
            )));
        }
        let declared = storage::Declared::read(&self.view, &self.tables.store, name, last)?;
        let own = match declared.at(name, block) {
            Ok(own) => own,
            // reason: the head's code says itself why it has no metadata.
            Err(refusal) => {
                return Err(match &self.tables.code_error {
                    Some(error) if block == last => DataFusionError::from(error),
                    Some(_) | None => refusal,
                });
            }
        };
        let (chain, latest) = declared.chain(name)?;
        // reason: a block whose runtime declares no such name has no rows of it; the name's last
        // declaration gives the relation its keys.
        let lookup = match &own {
            Some(own) => storage::lookup(self, name, &own.storage, keys, storage::KeyScope::Exact)?,
            None => storage::Lookup::Missing,
        };
        Ok(Call::Point { name: name.clone(), block, chain, own: own.unwrap_or(latest), lookup })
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
    ) -> Result<Vec<crate::variant::Run>> {
        if requested.is_empty() {
            return Ok(Vec::new());
        }
        let head = self.tables.head.header().number;
        let rows = storage::Rows::read(&self.view, kind, pallet, name, head)?;
        let mut declared = BTreeMap::new();
        for &(first, last) in requested {
            for (index, span, held) in rows.typed(&(first..=last)) {
                let Held::Typed { declared: Some((_, code)), retained: _ } = held else {
                    continue;
                };
                if declared.contains_key(&index) {
                    continue;
                }
                let store = &self.tables.store;
                let (identity, spec) = store.declaring(code).map_err(external("variant"))?;
                let facts = store.recorded_facts(&identity).map_err(external("variant"))?;
                let run = crate::variant::Run {
                    start: *span.start(),
                    spec,
                    schema: facts.types().clone(),
                };
                let _ = declared.insert(index, run);
            }
        }
        Ok(declared.into_values().collect())
    }

    pub(crate) fn field_owners(&self) -> Vec<FieldOwner> {
        self.fields.lock().clone()
    }

    fn changes(
        &self,
        name: &TableReference,
        chain: &[Arc<storage::Declaration>],
        runs: Vec<storage::Run>,
        blocks: RangeInclusive<u32>,
        keys: &[(usize, ScalarValue)],
        columns: &arguments::Columns,
    ) -> Result<ViewTable> {
        if blocks.is_empty() {
            let fields =
                storage::chain_shape(self, name, self.tables.head.header().number, chain, columns)?
                    .fields();
            return Ok(ViewTable::new(table::empty(table::views(&fields))?, None));
        }
        let captured = self.captured();
        let intervals: Vec<_> =
            captured.writes().iter().filter(|range| !range.is_empty()).cloned().collect();
        require_held(&blocks, &intervals).map_err(external("table_changes"))?;
        let aligned = storage::align(self, name, &blocks, chain, &runs, columns)?;
        history::changes(self, name, runs, blocks, keys, &aligned)
    }

    fn extrinsics(
        &self,
        blocks: RangeInclusive<u32>,
        columns: &arguments::Columns,
        signer: Option<&ScalarValue>,
    ) -> Result<ViewTable> {
        let entry = Entry::Extrinsics;
        let outcomes = crate::outcome::Requested::read(columns);
        if blocks.is_empty() {
            let fields = table::views(&self.tables.extrinsic.1);
            let fields = match outcomes {
                Some(outcomes) => outcomes.empty(&fields),
                None => fields,
            };
            return table::extrinsics(table::empty(fields)?);
        }
        let visible = *blocks.start()..=(*blocks.end()).min(self.tables.head.header().number);
        let held = if visible.is_empty() {
            Vec::new()
        } else {
            let captured = self.captured();
            captured.kept_from(*visible.start()).map_err(external("extrinsics"))?;
            captured.kept(&entry, visible).map_err(external("extrinsics"))?
        };
        require_held(&blocks, &held).map_err(external("extrinsics"))?;
        let aligned = if reads_body_layout(columns) || columns.alias_count() > FIXED_COLUMNS {
            Some(self.extrinsic_shape(&blocks, columns)?)
        } else {
            None
        };
        let relation = match (aligned, outcomes) {
            (aligned, Some(outcomes)) => history::Relation::Outcomes {
                aligned,
                plan: Arc::new(crate::outcome::Plan::new(self, blocks.clone(), &outcomes)?),
            },
            (Some(aligned), None) => history::Relation::AlignedBodies(aligned),
            (None, None) => history::Relation::BodyPositions,
        };
        let first = *blocks.start();
        let postings = match (signer, &relation) {
            (
                Some(signer),
                history::Relation::AlignedBodies(_)
                | history::Relation::Outcomes { aligned: Some(_), plan: _ },
            ) => crate::signers::postings(self, &blocks, signer)?,
            _ => Vec::new(),
        };
        let plan =
            history::read(self, entry.clone(), blocks.clone(), first, &relation, None, postings)?.1;
        let table = table::extrinsics(plan)?;
        status::table(self, table.logical_plan().clone(), Some(BTreeSet::from([entry])), blocks)
    }

    fn extrinsic_shape(
        &self,
        blocks: &RangeInclusive<u32>,
        columns: &arguments::Columns,
    ) -> Result<Arc<storage::Aligned>> {
        let head = self.tables.head.header().number;
        let rows = storage::Rows::read(&self.view, Kind::Extension, "", "", head)?;
        // reason: genesis has no body.
        let bodies = (*blocks.start()).max(1)..=*blocks.end();
        let mut selected = Vec::new();
        for (_, span, held) in rows.typed(&bodies) {
            let first = *span.start();
            let code = match held {
                Held::Typed { declared: Some((_, code)), retained: _ } => code,
                Held::Typed { declared: None, retained: _ } => {
                    return Err(DataFusionError::Plan(format!(
                        "the runtime has no portable extrinsics declaration at block {first}"
                    )));
                }
                Held::Untyped(_) => {
                    return Err(DataFusionError::Plan(format!(
                        "extrinsic metadata is unavailable at block {first}"
                    )));
                }
            };
            let store = &self.tables.store;
            let (identity, spec) = store.declaring(code).map_err(external("extrinsics"))?;
            let Some(table) = store.recorded_table(&identity).map_err(external("extrinsics"))?
            else {
                return Err(DataFusionError::Plan(format!(
                    "spec {spec} has no portable extrinsics declaration at block {first}"
                )));
            };
            selected.push(storage::BodyDeclaration { first, spec, table });
        }
        let aligned = storage::bodies(self, blocks, &selected, columns)?;
        Ok(Arc::new(aligned))
    }

    fn prepare(
        &self,
        call: Call,
        points: Points,
        writes: Option<RangeInclusive<u32>>,
    ) -> Result<Arc<dyn TableProvider>> {
        if points == Points::Fields
            && let Call::Point { name, block, chain, own, lookup: _ } = &call
        {
            let fields = point_fields(Some(self), name, chain, own, *block)?;
            return Ok(Arc::new(EmptyTable::new(fields)));
        }
        let table: Arc<dyn TableProvider> = match call {
            Call::Fixed(fixed) => self.fixed(fixed)?,
            Call::Events(blocks) => Arc::new(events::ordinary(self, blocks)?),
            Call::Blocks { blocks, columns } => self.held_blocks(blocks, &columns)?,
            Call::Extrinsics { blocks, columns, signer } => {
                Arc::new(self.extrinsics(blocks, &columns, signer.as_ref())?)
            }
            Call::Point { name, block, chain, own, lookup } => {
                Arc::new(storage::table(self, &name, block, &chain, &own, lookup)?)
            }
            Call::Changes { name, chain, runs, blocks, keys, columns } => {
                Arc::new(self.changes(&name, &chain, runs, blocks, &keys, &columns)?)
            }
            Call::Versions { name, declared, chain, keys, columns } => {
                Arc::new(crate::versions::table(self, &name, declared, &chain, &keys, &columns)?)
            }
            Call::Lookup { occurrence, entry, value, blocks } => Arc::new(match occurrence {
                shukuzo_store::import::Occurrence::Events => {
                    events::indexed(self, entry, &value, blocks)?
                }
                shukuzo_store::import::Occurrence::Keys => {
                    index::table(self, entry, &value, blocks)?
                }
                shukuzo_store::import::Occurrence::Signers => {
                    return Err(DataFusionError::Internal(String::from("signer table function")));
                }
            }),
            Call::Runtime { executor, call: requested, columns, layout_block } => {
                Arc::new(call::table(self, executor, &requested, &columns, layout_block)?)
            }
        };
        if table.schema().index_of("block").is_ok() {
            return Ok(Arc::new(block::time::column(table, self.view.clone(), writes)?));
        }
        Ok(table)
    }

    /// The fixed relation over every block through the head, with its status.
    fn held_blocks(
        &self,
        blocks: RangeInclusive<u32>,
        columns: &arguments::Columns,
    ) -> Result<Arc<dyn TableProvider>> {
        if blocks.is_empty() {
            return Ok(Arc::new(EmptyTable::new(block::fields())));
        }
        let body = BTreeSet::from([Entry::Extrinsics]);
        if columns.uses("body") {
            let required = (*blocks.start()).max(1)..=*blocks.end();
            if !required.is_empty() {
                self.captured().require(&body, required, None).map_err(external("blocks body"))?;
            }
        }
        let prepared = self.preparation()?;
        let table = block::table(&prepared, blocks.clone())?;
        Ok(Arc::new(status::table(
            self,
            table.logical_plan().clone(),
            Some(BTreeSet::new()),
            blocks,
        )?))
    }

    fn fixed(&self, fixed: Fixed) -> Result<Arc<dyn TableProvider>> {
        let head = &self.tables.head;
        let blocks = 0..=head.header().number;
        let (table, entries): (Arc<dyn TableProvider>, _) = match fixed {
            Fixed::Runtimes => (
                Arc::new(runtime::table(&self.tables.store, self.preparation()?.source())?),
                code_entries(),
            ),
            Fixed::RuntimeHistory => {
                (Arc::new(runtime::history(&self.preparation()?, blocks.clone())?), code_entries())
            }
        };
        let plan = LogicalPlanBuilder::scan("input", provider_as_source(table), None)?.build()?;
        Ok(Arc::new(status::table(self, plan, Some(entries), blocks)?))
    }

    /// Classifies and prepares every relation and table function the statement names, capturing
    /// their imported history once; the providers are the statement's planning relations.
    /// `runtime_call` and `view_function` exist only with the client's `executor`.
    #[expect(
        clippy::disallowed_types,
        reason = "the statement holds its request's weak handle and an empty preparation cell, as its fields declare"
    )]
    pub(crate) fn new(
        tables: Arc<Tables>,
        view: ReadView,
        executor: Option<&Arc<Executor>>,
        state: &SessionState,
        named: (Vec<TableReference>, Points),
        calls: arguments::Calls,
        control: Arc<crate::session::planning::Planning>,
    ) -> Result<(Self, PreparedStatement)> {
        let (references, points) = named;
        let mut statement = Self {
            control,
            tables,
            pool: Arc::clone(&state.runtime_env().memory_pool),
            inputs: parking_lot::Mutex::new(Vec::new()),
            fields: FieldOwners::default(),
            preparation: OnceLock::new(),
            captured: None,
            view,
        };
        let catalogs = resolved_catalogs(state, &references);
        let located_bodies: Vec<_> = calls
            .iter()
            .filter_map(|call| match &call.source {
                arguments::Source::Bodies { name, end: _ } => Some(name),
                arguments::Source::Blocks { name: _, end: _ }
                | arguments::Source::Function { name: _, values: _ }
                | arguments::Source::Point { name: _, block: _ } => None,
            })
            .collect();
        let mut relations = named_relations(&statement, state, references, &located_bodies)?;
        if points == Points::Fields {
            relations.retain(|(_, call)| {
                !matches!(call, Call::Extrinsics { blocks: _, columns: _, signer: _ })
            });
        }
        let requested = requested_relations(&statement, executor, state, calls, points)?;
        statement.capture_relations(
            state,
            relations
                .iter()
                .map(|(_, call)| call)
                .chain(requested.iter().filter_map(|request| request.call.as_ref()))
                .filter(|call| !points.fields_only(call)),
        )?;
        let mut providers = Vec::with_capacity(relations.len());
        let mut variant_ranges = BTreeMap::new();
        for (name, call) in relations {
            if let Some(blocks) = variant_range(&call) {
                let _ = variant_ranges.insert(name.clone(), blocks);
            }
            providers.push((name, statement.prepare(call, points, None)?));
        }
        let functions = statement.prepare_calls(requested, points)?;
        let prepared =
            PreparedStatement { relations: providers, catalogs, variant_ranges, calls: functions };
        Ok((statement, prepared))
    }

    fn capture_relations<'plan>(
        &mut self,
        state: &SessionState,
        calls: impl Iterator<Item = &'plan Call>,
    ) -> Result<()> {
        let mut inputs = Vec::new();
        let mut lookups = Vec::new();
        for call in calls {
            if let Some(input) = self.tables.input(&self.view, call)? {
                collect_lookups(call, &input.blocks, &mut lookups);
                inputs.push(input);
            }
        }
        if inputs.is_empty() {
            return Ok(());
        }
        crate::probe::reach(crate::probe::Site::BeforeHistory { state });
        let budget = history::query(&self.pool)?;
        let capture = self
            .view
            .history_with_lookups(&self.tables.head, &inputs, &lookups, Some(&budget))
            .map_err(external("tables"))?;
        self.retain_history(capture);
        Ok(())
    }

    fn prepare_calls(
        &self,
        requested: Vec<RequestedRelation>,
        points: Points,
    ) -> Result<Arc<[PreparedCall]>> {
        let mut functions = Vec::with_capacity(requested.len());
        for RequestedRelation { locations, name, args, call, writes } in requested {
            let variant_range = call.as_ref().and_then(variant_range);
            let body = matches!(&call, Some(Call::Extrinsics { blocks: _, columns: _, signer: _ }));
            let table = call.map(|call| self.prepare(call, points, writes)).transpose()?;
            functions.push(PreparedCall { locations, name, args, variant_range, body, table });
        }
        Ok(Arc::from(functions))
    }

    fn retain_history(&mut self, capture: History) {
        if let Some(preparation) = self.preparation.get() {
            preparation.use_history_blocks(capture.blocks());
        }
        self.captured = Some(Arc::new(capture));
    }

    /// The statement's code capture, made by its first typed provider.
    pub(crate) fn preparation(&self) -> Result<Arc<Preparation>> {
        self.control.authority().check()?;
        if let Some(preparation) = self.preparation.get() {
            return Ok(Arc::clone(preparation));
        }
        let (query, blocks) = match &self.captured {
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
            .map_err(external("tables"))?,
        );
        Ok(Arc::clone(self.preparation.get_or_init(|| prepared)))
    }

    /// The imported history the statement captured for its inputs.
    pub(crate) fn captured(&self) -> Arc<History> {
        // reason: `new` captures history before preparing any provider whose call names an input,
        // and only those providers read it.
        Arc::clone(
            self.captured
                .as_ref()
                .expect("the statement captured its history before any provider reads it"),
        )
    }
}

fn collect_lookups(call: &Call, blocks: &RangeInclusive<u32>, lookups: &mut Vec<LookupSource>) {
    let outcome = matches!(
        call,
        Call::Extrinsics { blocks: _, columns, signer: _ } if crate::outcome::used(columns)
    );
    if outcome
        || matches!(
            call,
            Call::Events(_)
                | Call::Lookup {
                    occurrence: shukuzo_store::import::Occurrence::Events,
                    entry: _,
                    value: _,
                    blocks: _,
                }
        )
    {
        lookups.push(LookupSource::Events(blocks.clone()));
    }
    if let Call::Extrinsics { blocks: _, columns: _, signer: Some(_) } = call {
        lookups.push(LookupSource::Signers(blocks.clone()));
    }
}

fn requested_relations(
    statement: &Statement,
    executor: Option<&Arc<Executor>>,
    state: &SessionState,
    calls: arguments::Calls,
    points: Points,
) -> Result<Vec<RequestedRelation>> {
    let mut requested = Vec::new();
    let head = statement.tables.head.header().number;
    for arguments::Call { locations, source, keys, signer, columns, block_bounds, times } in calls {
        let mut bounds =
            Bounds { blocks: block_bounds, times, projected: columns.uses_root("timestamp") };
        let relation = match source {
            arguments::Source::Function { name, values } => {
                bounds.projected = columns.uses_time(1);
                let prepared = if let Some(executor) = executor
                    && matches!(name.as_str(), "runtime_call" | "view_function")
                {
                    Some(runtime_request(statement, executor, &name, &values, columns, &bounds)?)
                } else if arguments::functions(None).any(|function| function.name == name) {
                    Some(request(statement, state, &name, &values, &keys, columns, &mut bounds)?)
                } else {
                    None
                };
                let writes =
                    if name == "table_versions" { bounds.writes(statement, head)? } else { None };
                RequestedRelation {
                    locations,
                    name: TableReference::bare(name),
                    args: values,
                    call: prepared,
                    writes,
                }
            }
            arguments::Source::Bodies { name, end } => {
                let events = name.table() == "events";
                if events {
                    bounds.projected = columns.uses_time(1);
                }
                let blocks =
                    coordinate_blocks(bounds.blocks.clone(), end, u32::from(!events), head);
                let blocks = bounds.select(statement, blocks, "block")?;
                let call = if events {
                    Call::Events(blocks)
                } else {
                    Call::Extrinsics { blocks, columns, signer }
                };
                RequestedRelation {
                    locations,
                    name,
                    args: Vec::new(),
                    call: Some(call),
                    writes: None,
                }
            }
            arguments::Source::Blocks { name, end: _ } => {
                let blocks = bounds.select(statement, 0..=head, "number")?;
                RequestedRelation {
                    locations,
                    name,
                    args: Vec::new(),
                    call: Some(Call::Blocks { blocks, columns }),
                    writes: None,
                }
            }
            arguments::Source::Point { name, block } => {
                let call = statement.point(&name, block, &keys)?;
                let writes = bounds.point(statement, points, &call, &columns)?;
                RequestedRelation { locations, name, args: Vec::new(), call: Some(call), writes }
            }
        };
        requested.push(relation);
    }
    Ok(requested)
}

fn point_fields(
    statement: Option<&Statement>,
    name: &TableReference,
    chain: &[Arc<storage::Declaration>],
    own: &storage::Declaration,
    block: u32,
) -> Result<SchemaRef> {
    let native = own.storage.fields();
    if chain.len() > 1
        || native
            .fields()
            .iter()
            .any(|field| wire_enum(field.data_type(), crate::session::Depth::ROOT))
    {
        let aligned = storage::point_shape(statement, name, chain, own, block)?;
        // The view owns its field tree. The catalogue can release the alignment here.
        return Ok(block::time::fields(&table::views(&aligned.fields())));
    }
    Ok(block::time::fields(&table::views(&table::unwritten(&native))))
}

fn wire_enum(ty: &DataType, depth: crate::session::Depth) -> bool {
    let Some(below) = depth.descend() else { return true };
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only SQL containers can include a SCALE enum"
    )]
    match ty {
        DataType::Struct(fields) => {
            let tag =
                fields.find("tag").is_some_and(|(_, tag)| tag.data_type() == &DataType::UInt8);
            (tag && fields.find("variants").is_some())
                || fields.iter().any(|field| wire_enum(field.data_type(), below))
        }
        DataType::List(field) | DataType::LargeList(field) | DataType::FixedSizeList(field, _) => {
            wire_enum(field.data_type(), below)
        }
        _ => false,
    }
}

fn coordinate_blocks(
    bounds: Option<RangeInclusive<u32>>,
    end: BoundEnd,
    floor: u32,
    head: u32,
) -> RangeInclusive<u32> {
    let Some(bounds) = bounds else { return floor..=head };
    if bounds.is_empty() {
        return bounds;
    }
    let first = (*bounds.start()).max(floor);
    let last = if end == BoundEnd::Explicit {
        *bounds.end()
    } else {
        // The implicit end is the head, but an explicit lower bound can itself be unavailable.
        head.max(first)
    };
    first..=last
}

fn resolved_catalogs(
    state: &SessionState,
    references: &[TableReference],
) -> BTreeMap<Arc<str>, Arc<dyn CatalogProvider>> {
    let default = state.config_options().catalog.default_catalog.as_str();
    let names: BTreeSet<_> =
        references.iter().map(|name| name.catalog().unwrap_or(default)).collect();
    names
        .into_iter()
        .filter_map(|name| {
            state.catalog_list().catalog(name).map(|catalog| (Arc::from(name), catalog))
        })
        .collect()
}

/// The calls that the relations `references` name, each with its resolved name: a fixed relation
/// of the default schema, or the entry a pallet and member name, read at the head. Any other
/// name is skipped.
fn named_relations(
    statement: &Statement,
    state: &SessionState,
    references: Vec<TableReference>,
    located_bodies: &[&TableReference],
) -> Result<Vec<(ResolvedTableReference, Call)>> {
    let options = state.config_options();
    let head = statement.tables.head.header().number;
    let mut relations = Vec::new();
    for name in references {
        let resolved =
            name.resolve(&options.catalog.default_catalog, &options.catalog.default_schema);
        if *resolved.catalog != *options.catalog.default_catalog
            || relations.iter().any(|(existing, _)| existing == &resolved)
        {
            continue;
        }
        let call = if *resolved.schema == *options.catalog.default_schema {
            match resolved.table.as_ref() {
                "extrinsics"
                    if !located_bodies.iter().any(|written| {
                        (*written).clone().resolve(
                            &options.catalog.default_catalog,
                            &options.catalog.default_schema,
                        ) == resolved
                    }) =>
                {
                    Some(Call::Extrinsics {
                        blocks: 1..=head,
                        columns: arguments::Columns::default(),
                        signer: None,
                    })
                }
                table => Fixed::parse(table).map(Call::Fixed),
            }
        } else if resolved.schema.as_ref() == "information_schema" {
            None
        } else {
            let entry =
                TableReference::partial(Arc::clone(&resolved.schema), Arc::clone(&resolved.table));
            Some(statement.point(&entry, None, &[])?)
        };
        if let Some(call) = call {
            relations.push((resolved, call));
        }
    }
    Ok(relations)
}

fn variant_range(call: &Call) -> Option<RangeInclusive<u32>> {
    match call {
        Call::Point { block, name: _, chain: _, own: _, lookup: _ } => Some(*block..=*block),
        Call::Extrinsics { blocks, columns, signer: _ } if reads_body_layout(columns) => {
            Some(blocks.clone())
        }
        Call::Changes { blocks, name: _, chain: _, runs: _, keys: _, columns: _ }
        | Call::Events(blocks)
        | Call::Lookup {
            occurrence: shukuzo_store::import::Occurrence::Events,
            blocks,
            entry: _,
            value: _,
        } => Some(blocks.clone()),
        Call::Extrinsics { blocks: _, columns: _, signer: _ }
        | Call::Blocks { blocks: _, columns: _ }
        | Call::Fixed(_)
        | Call::Versions { name: _, declared: _, chain: _, keys: _, columns: _ }
        | Call::Lookup { occurrence: _, entry: _, value: _, blocks: _ }
        | Call::Runtime { executor: _, call: _, columns: _, layout_block: _ } => None,
    }
    .filter(|range| !range.is_empty())
}

fn reads_body_layout(columns: &arguments::Columns) -> bool {
    ["preamble", "address", "signature", "call", "extensions", "signed_account"]
        .iter()
        .any(|name| columns.uses(name))
}

/// The entries a relation over the runtime code reads.
fn code_entries() -> BTreeSet<Entry> {
    BTreeSet::from([Entry::Main(Entry::of(CODE).into_owned())])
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
            require_held(&(7..=19), &held),
            Err(StoreError::MissingHistory { block: 15 })
        );
        assert_matches!(require_held(&(11..=14), &held), Ok(()));
        assert_matches!(require_held(&(17..=19), &held), Ok(()));
    }

    impl Statement {
        /// A statement capturing `inputs` as `new` captures the relations a statement names.
        #[expect(
            clippy::disallowed_types,
            reason = "the statement holds an empty preparation cell, as its field declares"
        )]
        pub(crate) fn capture(
            tables: &Arc<Tables>,
            pool: &Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
            inputs: &[Requested],
        ) -> Self {
            let view = tables.store.read_view();
            Self {
                control: crate::session::planning::Planning::plan(
                    &LogicalPlanBuilder::empty(false).build().unwrap(),
                )
                .unwrap(),
                tables: Arc::clone(tables),
                pool: Arc::clone(pool),
                inputs: parking_lot::Mutex::new(Vec::new()),
                fields: FieldOwners::default(),
                preparation: OnceLock::new(),
                captured: Some(Arc::new(
                    view.history(&tables.head, inputs, Some(&history::query(pool).unwrap()))
                        .unwrap(),
                )),
                view,
            }
        }
    }
}
