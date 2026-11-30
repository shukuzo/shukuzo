use crate::arguments::{BoundEnd, block_number};
use crate::call::Executor;
use crate::preparation::Preparation;
use crate::relation::Fixed;
use crate::{
    arguments, block, call, error::external, events, history, index, runtime, state, status,
    storage, table,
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
use shukuzo_store::finality::Finalized;
use shukuzo_store::import::{History, LookupSource, Requested};
use shukuzo_store::{BlockTimes, ReadView, Store, code, schema};
use sp_core::storage::well_known_keys::CODE;
use sp_core::traits::CallContext;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::{Arc, OnceLock};

/// The width of a metadata identity in bytes.
pub(crate) const IDENTITY_LEN: usize = 32;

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
            && matches!(call, Call::Point { name: _, entry: _, block: _, selected: _, lookup: _ })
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

#[derive(Clone)]
struct DeclaredStorage {
    entry: Entry,
    metadata: Metadata,
    spec: u32,
    first: u32,
    uncertain: Option<u32>,
}

impl DeclaredStorage {
    fn run(
        &self,
        store: &Store,
        name: &TableReference,
        span: RangeInclusive<u32>,
        removed: Option<Arc<str>>,
    ) -> Result<storage::Run> {
        let Some((_, storage)) = exact_storage(store, &self.metadata, name)? else {
            return Err(DataFusionError::Plan(format!(
                "storage declaration {name} is unavailable"
            )));
        };
        Ok(storage::Run {
            first: self.first,
            span,
            spec: self.spec,
            entry: self.entry.clone(),
            storage,
            removed,
        })
    }
}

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
        runs: Vec<storage::Run>,
        blocks: RangeInclusive<u32>,
        keys: Vec<(usize, ScalarValue)>,
        columns: arguments::Columns,
    },
    Point {
        name: TableReference,
        entry: Entry,
        block: u32,
        selected: Arc<schema::Storage>,
        lookup: storage::Lookup,
    },
    Diff(RangeInclusive<u32>),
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
        let table: Arc<dyn TableProvider> = Arc::new(table::extrinsics(table::empty(fields)?)?);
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
    pallet: Arc<schema::Pallet>,
    fields: parking_lot::Mutex<BTreeMap<Entry, Arc<dyn TableProvider>>>,
}

impl fmt::Debug for PalletSchema {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PalletSchema").field("pallet", &self.pallet.name()).finish_non_exhaustive()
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

    /// The entry and storage declaration a qualified name identifies in the runtime.
    fn named_storage(
        &self,
        metadata: &Metadata,
        name: &TableReference,
    ) -> Result<Option<(Entry, Arc<schema::Storage>)>> {
        exact_storage(&self.store, metadata, name)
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
            | Call::Runtime { executor: _, call: _, columns: _, layout_block: _ } => {
                return Ok(None);
            }
            Call::Fixed(Fixed::Blocks) => (Some(BTreeSet::from([Entry::Extrinsics])), 0..=last),
            Call::Blocks { blocks, columns } => {
                if blocks.is_empty() {
                    return Ok(None);
                }
                shukuzo_store::availability::requested(blocks, last).map_err(external("blocks"))?;
                let entries = if columns.uses("body") {
                    BTreeSet::from([Entry::Extrinsics])
                } else {
                    BTreeSet::new()
                };
                (Some(entries), blocks.clone())
            }
            Call::Fixed(Fixed::State) => (None, 0..=last),
            Call::Diff(blocks) => (None, blocks.clone()),
            Call::Events(blocks) => {
                if blocks.is_empty() {
                    return Ok(None);
                }
                (Some(BTreeSet::new()), blocks.clone())
            }
            Call::Extrinsics { blocks, columns: _, signer: _ } => {
                let visible = *blocks.start()..=(*blocks.end()).min(last);
                if visible.is_empty() {
                    return Ok(None);
                }
                (Some(BTreeSet::from([Entry::Extrinsics])), visible)
            }
            Call::Point { name: _, selected, lookup, entry: _, block: _ }
                if selected.hashers().is_empty() || lookup.is_key() =>
            {
                return Ok(None);
            }
            Call::Point { name: _, entry, block, selected: _, lookup: _ } => {
                let point =
                    view.require_point(&self.head, entry, *block).map_err(external("storage"))?;
                (Some(BTreeSet::from([entry.clone()])), point.capture_start()..=*block)
            }
            Call::Changes { runs, blocks, name: _, keys: _, columns: _ } => {
                let entries = runs.iter().map(|run| run.entry.clone()).collect();
                (Some(entries), blocks.clone())
            }
            Call::Lookup { entry, blocks, occurrence: _, value: _ } => {
                if blocks.is_empty() {
                    return Ok(None);
                }
                (Some(BTreeSet::from([entry.clone()])), blocks.clone())
            }
        };
        Ok(Some(Requested { entries, blocks }))
    }
}

/// The storage declaration under the exact SQL name and a unique physical prefix.
fn exact_storage(
    store: &Store,
    metadata: &Metadata,
    name: &TableReference,
) -> Result<Option<(Entry, Arc<schema::Storage>)>> {
    let Some(owner) = name.schema() else { return Ok(None) };
    let metadata_facts = facts(store, metadata)?;
    let pallets = metadata_facts.pallets().map_err(external("tables"))?;
    let Some(pallet) = pallets.iter().find(|declared| declared.name() == owner) else {
        return Ok(None);
    };
    let Some((_, entry, _)) = pallet.entries().find(|(declared, _, _)| *declared == name.table())
    else {
        return Ok(None);
    };
    for candidate in pallets {
        for (declared, prefix, _) in candidate.entries() {
            let other = candidate.name() != owner || declared != name.table();
            if prefix == entry && other {
                let conflict = TableReference::partial(candidate.name(), declared);
                return Err(DataFusionError::Plan(format!(
                    "cannot read {name}: both {name} and {conflict} declare the same storage prefix"
                )));
            }
        }
    }
    let storage = store.storage(metadata, entry).map_err(external("tables"))?;
    Ok(storage.map(|storage| (entry.clone(), storage)))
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

/// The head's declarations: fixed relations and each pallet's entries, with fields and no
/// rows. Statements plan over them with their own prepared relations and table functions.
pub(crate) fn declare(default_schema: &str, tables: &Arc<Tables>) -> Result<MemoryCatalogProvider> {
    let fixed = MemorySchemaProvider::new();
    for relation in Fixed::ALL {
        let _ = fixed.register_table(
            String::from(relation.name()),
            Arc::new(EmptyTable::new(relation.fields())),
        )?;
    }
    let _ = fixed
        .register_table(String::from("events"), Arc::new(EmptyTable::new(events::fields())))?;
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
    let mut names = BTreeSet::from([
        TableReference::bare(default_schema),
        TableReference::bare("information_schema"),
    ]);
    let pallets = match code {
        Some(code) => code.facts.pallets().map_err(external("tables"))?,
        None => &[],
    };
    for pallet in pallets {
        reserve(&mut names, &TableReference::bare(pallet.name()))?;
        for (entry, _, _) in pallet.entries() {
            reserve(&mut names, &TableReference::partial(pallet.name(), entry))?;
        }
        let _ = schemas.register_schema(
            pallet.name(),
            Arc::new(PalletSchema {
                source: Arc::clone(&source),
                pallet: Arc::clone(pallet),
                fields: parking_lot::Mutex::default(),
            }),
        )?;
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

/// The call `name` makes with constant `values`, the declared defaults completing them.
fn request(
    statement: &Statement,
    state: &SessionState,
    name: &str,
    values: &[ScalarValue],
    keys: &[(usize, ScalarValue)],
    columns: arguments::Columns,
) -> Result<Call> {
    Ok(match (name, values) {
        ("table_changes", [reference, from, rest @ ..]) if rest.len() <= 1 => {
            let entry_name = source(state, reference)?;
            let last = statement.tables.head.header().number;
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
            let blocks = from..=to;
            let held = statement.view.write_ranges(&statement.tables.head);
            require_writes(&entry_name, &blocks, &held)?;
            let runs = statement.change_runs(&entry_name, &blocks)?;
            Call::Changes { name: entry_name, runs, blocks, keys: Vec::from(keys), columns }
        }
        ("storage_diff", [from, to]) => Call::Diff(block_number(from)?..=block_number(to)?),
        ("events" | "index", [path, value, range @ ..]) if range.len() <= 2 => {
            let Some(path) = crate::identifier::type_path(&text(path)?) else {
                return Err(DataFusionError::Plan(format!("{name} requires a complete type path")));
            };
            let path = statement.tables.store.chain().extension().index_path(&path).clone();
            let start = range.first().map(block_number).transpose()?.unwrap_or(0);
            let head = statement.tables.head.header().number;
            let end = range.get(1).map(block_number).transpose()?.unwrap_or(head);
            if start > end || end > head {
                return Err(DataFusionError::Plan(format!(
                    "invalid {name} range {start}..={end} at block {head}"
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
                blocks: start..=end,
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
    block_bounds: Option<RangeInclusive<u32>>,
) -> Result<Call> {
    let [owner, method, inputs @ .., point, first, last] = values else {
        return Err(DataFusionError::Plan(format!(
            "{name} requires a name and method followed by positional inputs"
        )));
    };
    let head = statement.tables.head.header().number;
    let blocks = call::blocks(name, point, first, last, head)?;
    let layout_block = *blocks.end();
    let blocks = match block_bounds {
        Some(bounds) => (*blocks.start()).max(*bounds.start())..=(*blocks.end()).min(*bounds.end()),
        None => blocks,
    };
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

fn require_writes(
    name: &TableReference,
    blocks: &RangeInclusive<u32>,
    intervals: &[RangeInclusive<u32>],
) -> Result<()> {
    if let Some(first) = first_unheld(blocks, intervals) {
        return Err(DataFusionError::Plan(format!(
            "table_changes({name}) cannot read writes at block {first}; held intervals {intervals:?}"
        )));
    }
    Ok(())
}

pub(crate) fn first_unheld(
    blocks: &RangeInclusive<u32>,
    intervals: &[RangeInclusive<u32>],
) -> Option<u32> {
    if blocks.is_empty() {
        return None;
    }
    let mut missing = *blocks.start();
    for available in intervals {
        if available.contains(&missing) {
            if available.end() >= blocks.end() {
                return None;
            }
            missing = available.end() + 1;
        }
    }
    Some(missing)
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
    fn entry(&self, name: &str) -> Option<&Entry> {
        self.pallet.entries().find(|(declared, _, _)| *declared == name).map(|(_, entry, _)| entry)
    }

    fn storage(&self, name: &TableReference) -> Result<Option<(Entry, Arc<schema::Storage>)>> {
        let metadata = self.source.metadata.as_ref().expect("a catalogue pallet has metadata");
        exact_storage(&self.source.store, metadata, name)
    }

    fn call(&self, name: &str, tables: &Tables) -> Result<Option<Call>> {
        let name = TableReference::partial(self.pallet.name(), name);
        let Some((entry, selected)) = self.storage(&name)? else { return Ok(None) };
        Ok(Some(Call::Point {
            name,
            entry,
            block: tables.head.header().number,
            selected,
            lookup: storage::Lookup::Scan,
        }))
    }
}

impl SchemaProvider for PalletSchema {
    fn table_names(&self) -> Vec<String> {
        self.pallet.entries().map(|(name, _, _)| String::from(name)).collect()
    }

    fn table<'schema: 'async_trait, 'name: 'async_trait, 'async_trait>(
        &'schema self,
        name: &'name str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<Arc<dyn TableProvider>>>> + Send + 'async_trait>>
    where
        Self: 'async_trait,
    {
        Box::pin(async move {
            let Some(entry) = self.entry(name) else { return Ok(None) };
            if let Some(table) = self.fields.lock().get(entry) {
                return Ok(Some(Arc::clone(table)));
            }
            let name = TableReference::partial(self.pallet.name(), name);
            let Some((_, storage)) = self.storage(&name)? else { return Ok(None) };
            let fields = point_fields(None, &name, &storage, self.source.declared_at)?;
            let table: Arc<dyn TableProvider> = Arc::new(EmptyTable::new(fields));
            let table = Arc::clone(self.fields.lock().entry(entry.clone()).or_insert(table));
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
        self.entry(name).is_some()
    }
}

impl Statement {
    /// The metadata of the code typing `state` under `context`, refused when none is kept.
    pub(crate) fn metadata(&self, state: u32, context: CallContext) -> Result<Metadata> {
        let Some(metadata) =
            self.preparation()?.metadata(state, context).map_err(external("metadata"))?
        else {
            return Err(DataFusionError::Plan(format!(
                "runtime metadata is unavailable at block {state}"
            )));
        };
        Ok(metadata)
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
            return Err(DataFusionError::Plan(format!(
                "{name} requested block {block} above session block {last}"
            )));
        }
        let (entry, selected) = self.storage_at(name, block)?;
        let lookup = storage::lookup(self, name, &selected, keys, storage::KeyScope::Exact)?;
        Ok(Call::Point { name: name.clone(), entry, block, selected, lookup })
    }

    fn storage_at(
        &self,
        name: &TableReference,
        block: u32,
    ) -> Result<(Entry, Arc<schema::Storage>)> {
        let (state, context) = code::state(block);
        let metadata = self.metadata(state, context)?;
        let Some(found) = self.tables.named_storage(&metadata, name)? else {
            return Err(DataFusionError::Plan(format!(
                "storage entry {name} not found at block {block}"
            )));
        };
        Ok(found)
    }

    fn change_runs(
        &self,
        name: &TableReference,
        blocks: &RangeInclusive<u32>,
    ) -> Result<Vec<storage::Run>> {
        let preparation = self.preparation()?;
        let first = *blocks.start();
        let (mut prefixes, mut latest) = self.earlier_storage(name, first)?;
        let spans = preparation.typed(blocks.clone()).map_err(external("table_changes"))?;
        let mut runs = Vec::new();
        let mut specs = BTreeSet::new();
        for (span, state, context) in spans {
            let Some((metadata, spec)) =
                preparation.metadata_spec(state, context).map_err(external("table_changes"))?
            else {
                return Err(DataFusionError::Plan(format!(
                    "cannot read {name} at block {}: runtime metadata for state {state} is unavailable",
                    span.start()
                )));
            };
            let written = self.note_storage(&metadata, name, spec, *span.start(), &mut prefixes)?;
            if written.is_none() && runs.is_empty() && latest.is_none() {
                let _ = specs.insert(spec);
            }
            if let Some(current) = &written {
                runs.push(current.run(&self.tables.store, name, span.clone(), None)?);
                latest = Some(current.clone());
            }
            for earlier in prefixes.values() {
                if written.as_ref().is_some_and(|current| current.entry == earlier.entry) {
                    continue;
                }
                if let Some(missing) = earlier.uncertain {
                    return Err(DataFusionError::Plan(format!(
                        "cannot read {name}: runtime metadata at block {missing} is unavailable, so the last owner of a retained storage prefix cannot be established"
                    )));
                }
                let removed = Some(Arc::from(format!("{name}")));
                runs.push(earlier.run(&self.tables.store, name, span.clone(), removed)?);
            }
        }
        if runs.is_empty()
            && let Some(latest) = latest
        {
            // reason: this declaration provides fields but contributes no rows to the range.
            runs.push(latest.run(&self.tables.store, name, RangeInclusive::new(1, 0), None)?);
        }
        if runs.is_empty() {
            return Err(DataFusionError::Plan(format!(
                "table {name} not found over blocks {} to {}; spec versions {specs:?}",
                blocks.start(),
                blocks.end()
            )));
        }
        Ok(runs)
    }

    fn earlier_storage(
        &self,
        name: &TableReference,
        before: u32,
    ) -> Result<(BTreeMap<Entry, DeclaredStorage>, Option<DeclaredStorage>)> {
        let mut prefixes = BTreeMap::<Entry, DeclaredStorage>::new();
        let mut latest = None;
        let Some(last) = before.checked_sub(1) else { return Ok((prefixes, latest)) };
        let preparation = self.preparation()?;
        let runs = preparation.typed(0..=last).map_err(external("table_changes"))?;
        let mut next = 0;
        for (span, state, context) in runs {
            if *span.start() > next {
                uncertain_prefixes(&mut prefixes, next);
            }
            next = span.end().saturating_add(1);
            let Some((metadata, spec)) =
                preparation.metadata_spec(state, context).map_err(external("table_changes"))?
            else {
                uncertain_prefixes(&mut prefixes, *span.start());
                continue;
            };
            if let Some(current) =
                self.note_storage(&metadata, name, spec, *span.start(), &mut prefixes)?
            {
                latest = Some(current);
            }
        }
        if next <= last {
            uncertain_prefixes(&mut prefixes, next);
        }
        Ok((prefixes, latest))
    }

    /// Retains each known prefix whose last declaration names this entry.
    fn note_storage(
        &self,
        metadata: &Metadata,
        name: &TableReference,
        spec: u32,
        first: u32,
        prefixes: &mut BTreeMap<Entry, DeclaredStorage>,
    ) -> Result<Option<DeclaredStorage>> {
        let runtime = facts(&self.tables.store, metadata)?;
        let pallets = runtime.pallets().map_err(external("table_changes"))?;
        let named = pallets
            .iter()
            .find(|pallet| Some(pallet.name()) == name.schema())
            .and_then(|pallet| pallet.entries().find(|(declared, _, _)| *declared == name.table()))
            .map(|(_, prefix, _)| prefix);
        prefixes.retain(|prefix, _| {
            Some(prefix) == named
                || !pallets
                    .iter()
                    .any(|pallet| pallet.entries().any(|(_, declared, _)| declared == prefix))
        });
        let Some(entry) = named else { return Ok(None) };
        let known = DeclaredStorage {
            entry: entry.clone(),
            metadata: metadata.clone(),
            spec,
            first,
            uncertain: None,
        };
        let _ = prefixes.insert(entry.clone(), known.clone());
        Ok(Some(known))
    }

    pub(crate) fn retain_field(&self, owner: FieldOwner) {
        self.fields.lock().push(owner);
    }

    /// Runtime declarations of the authored ranges that can supply an opaque argument.
    pub(crate) fn variant_runs(
        &self,
        requested: &BTreeSet<(u32, u32)>,
    ) -> Result<Vec<crate::variant::Run>> {
        if requested.is_empty() {
            return Ok(Vec::new());
        }
        let preparation = self.preparation()?;
        let mut declared = BTreeMap::new();
        for &(first, last) in requested {
            let runs = preparation.typed(first..=last).map_err(external("variant"))?;
            for (span, state, context) in runs {
                let Some((metadata, spec)) =
                    preparation.metadata_spec(state, context).map_err(external("variant"))?
                else {
                    continue;
                };
                let Some(facts) =
                    self.tables.store.facts(&metadata).map_err(external("variant"))?
                else {
                    continue;
                };
                let _ = declared.entry(*span.start()).or_insert(crate::variant::Run {
                    start: *span.start(),
                    spec,
                    schema: facts.types().clone(),
                });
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
        runs: Vec<storage::Run>,
        blocks: RangeInclusive<u32>,
        keys: &[(usize, ScalarValue)],
        columns: &arguments::Columns,
    ) -> Result<ViewTable> {
        let captured = self.captured();
        let intervals: Vec<_> =
            captured.writes().iter().filter(|range| !range.is_empty()).cloned().collect();
        require_writes(name, &blocks, &intervals)?;
        let aligned = storage::align(self, name, &blocks, &runs, columns)?;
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
            self.captured().kept(&entry, visible).map_err(external("extrinsics"))?
        };
        if let Some(first) = first_unheld(&blocks, &held) {
            return Err(DataFusionError::Plan(format!(
                "extrinsics cannot read a body at block {first}; held intervals {held:?}"
            )));
        }
        let aligned = if reads_body_layout(columns) || columns.body_aliases() > 2 {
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
        let plan = match (signer, &relation) {
            (Some(signer), history::Relation::AlignedBodies(shape)) => {
                crate::signers::plan(self, &blocks, shape, signer, None)?
            }
            (Some(signer), history::Relation::Outcomes { aligned: Some(shape), plan }) => {
                crate::signers::plan(self, &blocks, shape, signer, Some(plan))?
            }
            _ => history::read(self, entry.clone(), blocks.clone(), first, &relation, None)?.1,
        };
        let table = table::extrinsics(plan)?;
        status::table(self, table.logical_plan().clone(), Some(BTreeSet::from([entry])), blocks)
    }

    fn extrinsic_shape(
        &self,
        blocks: &RangeInclusive<u32>,
        columns: &arguments::Columns,
    ) -> Result<Arc<storage::Aligned>> {
        let preparation = self.preparation()?;
        let runs = preparation
            .entry(&Entry::Extrinsics, blocks.clone())
            .map_err(external("extrinsics"))?;
        let mut selected = Vec::new();
        for (span, state, context) in runs {
            let Some((metadata, spec)) =
                preparation.metadata_spec(state, context).map_err(external("extrinsics"))?
            else {
                return Err(DataFusionError::Plan(format!(
                    "extrinsic metadata is unavailable at block {}",
                    span.start()
                )));
            };
            let Some(table) =
                self.tables.store.extrinsic_table(&metadata).map_err(external("extrinsics"))?
            else {
                return Err(DataFusionError::Plan(format!(
                    "spec {spec} has no portable extrinsics declaration at block {}",
                    span.start()
                )));
            };
            selected.push(storage::BodyDeclaration { first: *span.start(), spec, table });
        }
        let aligned = storage::bodies(self, blocks, &selected, columns)?;
        Ok(Arc::new(aligned))
    }

    fn prepare_named(&self, call: Call, points: Points) -> Result<Arc<dyn TableProvider>> {
        if points == Points::Fields
            && let Call::Point { name, block, selected, entry: _, lookup: _ } = &call
        {
            let fields = point_fields(Some(self), name, selected, *block)?;
            return Ok(Arc::new(EmptyTable::new(fields)));
        }
        self.prepare(call)
    }

    fn prepare(&self, call: Call) -> Result<Arc<dyn TableProvider>> {
        Ok(match call {
            Call::Fixed(fixed) => self.fixed(fixed)?,
            Call::Events(blocks) => Arc::new(events::ordinary(self, blocks)?),
            Call::Blocks { blocks, columns } => self.held_blocks(blocks, &columns)?,
            Call::Extrinsics { blocks, columns, signer } => {
                Arc::new(self.extrinsics(blocks, &columns, signer.as_ref())?)
            }
            Call::Point { name, entry, block, selected, lookup } => {
                Arc::new(storage::table(self, &name, entry, block, &selected, lookup)?)
            }
            Call::Changes { name, runs, blocks, keys, columns } => {
                Arc::new(self.changes(&name, runs, blocks, &keys, &columns)?)
            }
            Call::Diff(blocks) => Arc::new(state::diff(self, blocks)?.1),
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
        })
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
        let source = prepared.blocks().map_err(external("blocks"))?;
        source.require_headers(&blocks).map_err(external("blocks"))?;
        if columns.uses("timestamp") {
            block::require_timestamps(&source, prepared.source(), blocks.clone())
                .map_err(external("blocks timestamp"))?;
        }
        let table = block::table(&prepared, blocks.clone())?;
        Ok(Arc::new(status::raw_table(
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
            Fixed::State => return Ok(Arc::new(state::table(self, blocks)?.1)),
            Fixed::Blocks => {
                (Arc::new(block::table(&self.preparation()?, blocks.clone())?), BTreeSet::new())
            }
            Fixed::Runtimes => (
                Arc::new(runtime::table(&self.tables.store, self.preparation()?.source())?),
                code_entries(),
            ),
            Fixed::RuntimeHistory => {
                (Arc::new(runtime::history(&self.preparation()?, blocks.clone())?), code_entries())
            }
        };
        let plan = LogicalPlanBuilder::scan("input", provider_as_source(table), None)?.build()?;
        Ok(Arc::new(status::raw_table(self, plan, Some(entries), blocks)?))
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
        let located_fixed: Vec<_> = calls
            .iter()
            .filter_map(|call| match &call.source {
                arguments::Source::Bodies { name, end: _ }
                | arguments::Source::Blocks { name, end: _ } => Some(name),
                arguments::Source::Function { name: _, values: _ }
                | arguments::Source::Point { name: _, block: _ } => None,
            })
            .collect();
        let mut relations =
            named_relations(&statement.tables, state, references, &catalogs, &located_fixed)?;
        if points == Points::Fields {
            relations.retain(|(_, call)| {
                !matches!(call, Call::Extrinsics { blocks: _, columns: _, signer: _ })
            });
        }
        let requested = requested_relations(&statement, executor, state, calls)?;
        statement.capture_relations(
            state,
            relations
                .iter()
                .map(|(_, call)| call)
                .filter(|call| !points.fields_only(call))
                .chain(requested.iter().filter_map(|request| request.call.as_ref())),
        )?;
        let mut providers = Vec::with_capacity(relations.len());
        let mut variant_ranges = BTreeMap::new();
        for (name, call) in relations {
            if let Some(blocks) = variant_range(&call) {
                let _ = variant_ranges.insert(name.clone(), blocks);
            }
            providers.push((name, statement.prepare_named(call, points)?));
        }
        let functions = statement.prepare_calls(requested)?;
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
        let mut block_times = BlockTimes::Omitted;
        for call in calls {
            if let Some(input) = self.tables.input(&self.view, call)? {
                if uses_block_times(call) {
                    block_times = BlockTimes::Included;
                }
                collect_lookups(call, &input.blocks, &mut lookups);
                inputs.push(input);
            }
        }
        if inputs.is_empty() {
            return Ok(());
        }
        before_history(state, self);
        let budget = history::query(&self.pool)?;
        let capture = self
            .view
            .history_with_lookups(&self.tables.head, &inputs, &lookups, Some(&budget), block_times)
            .map_err(external("tables"))?;
        self.retain_history(capture);
        Ok(())
    }

    fn prepare_calls(&self, requested: Vec<RequestedRelation>) -> Result<Arc<[PreparedCall]>> {
        let mut functions = Vec::with_capacity(requested.len());
        for RequestedRelation { locations, name, args, call } in requested {
            let variant_range = call.as_ref().and_then(variant_range);
            let body = matches!(&call, Some(Call::Extrinsics { blocks: _, columns: _, signer: _ }));
            let table = call.map(|call| self.prepare(call)).transpose()?;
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

    /// The statement's code capture, made by its first typed provider or its status.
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

fn uses_block_times(call: &Call) -> bool {
    matches!(call, Call::Fixed(Fixed::Blocks))
        || matches!(call, Call::Blocks { blocks: _, columns } if columns.uses("timestamp"))
}

/// Exposes the boundary between the code and history capture to the backfill witness.
fn before_history(state: &SessionState, statement: &Statement) {
    cfg_select! {
        test => tests::before_history(state, statement),
        _ => { let _ = (state, statement); }
    }
}

fn requested_relations(
    statement: &Statement,
    executor: Option<&Arc<Executor>>,
    state: &SessionState,
    calls: arguments::Calls,
) -> Result<Vec<RequestedRelation>> {
    let mut requested = Vec::new();
    for arguments::Call { locations, source, keys, signer, columns, block_bounds } in calls {
        let relation = match source {
            arguments::Source::Function { name, values } => {
                let prepared = if let Some(executor) = executor
                    && matches!(name.as_str(), "runtime_call" | "view_function")
                {
                    Some(runtime_request(
                        statement,
                        executor,
                        &name,
                        &values,
                        columns,
                        block_bounds,
                    )?)
                } else if arguments::functions(None).any(|function| function.name() == name) {
                    Some(request(statement, state, &name, &values, &keys, columns)?)
                } else {
                    None
                };
                RequestedRelation {
                    locations,
                    name: TableReference::bare(name),
                    args: values,
                    call: prepared,
                }
            }
            arguments::Source::Bodies { name, end } => {
                let events = name.table() == "events";
                let blocks = coordinate_blocks(
                    block_bounds,
                    end,
                    u32::from(!events),
                    statement.tables.head.header().number,
                );
                let call = if events {
                    Call::Events(blocks)
                } else {
                    Call::Extrinsics { blocks, columns, signer }
                };
                RequestedRelation { locations, name, args: Vec::new(), call: Some(call) }
            }
            arguments::Source::Blocks { name, end: _ } => {
                let last = statement.tables.head.header().number;
                let blocks = match block_bounds {
                    Some(bounds) => *bounds.start()..=(*bounds.end()).min(last),
                    None => 0..=last,
                };
                RequestedRelation {
                    locations,
                    name,
                    args: Vec::new(),
                    call: Some(Call::Blocks { blocks, columns }),
                }
            }
            arguments::Source::Point { name, block } => {
                let block = point_version(statement, block)?;
                let call = statement.point(&name, block, &keys)?;
                RequestedRelation { locations, name, args: Vec::new(), call: Some(call) }
            }
        };
        requested.push(relation);
    }
    Ok(requested)
}

fn uncertain_prefixes(prefixes: &mut BTreeMap<Entry, DeclaredStorage>, first: u32) {
    for prefix in prefixes.values_mut() {
        let _ = prefix.uncertain.get_or_insert(first);
    }
}

fn point_fields(
    statement: Option<&Statement>,
    name: &TableReference,
    storage: &Arc<schema::Storage>,
    block: u32,
) -> Result<SchemaRef> {
    let native = storage.fields();
    if native.fields().iter().any(|field| wire_enum(field.data_type(), crate::session::Depth::ROOT))
    {
        let aligned = storage::point_shape(statement, name, storage, block)?;
        // The view owns its field tree. The catalogue can release the alignment here.
        return Ok(table::views(&aligned.fields()));
    }
    Ok(table::views(&native))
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

fn point_version(
    statement: &Statement,
    version: Option<arguments::Version>,
) -> Result<Option<u32>> {
    match version {
        None => Ok(None),
        Some(arguments::Version::Number(block)) => Ok(Some(block)),
        Some(arguments::Version::Milliseconds(value)) => {
            let prepared = statement.preparation()?;
            let blocks = prepared.blocks().map_err(external("TIMESTAMP AS OF"))?;
            block::time::resolve(
                &statement.tables.store,
                &blocks,
                prepared.source(),
                value,
                statement.control.authority(),
            )
            .map(Some)
        }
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

/// The calls that the relations `references` name, each with its resolved name; a name that no
/// catalog or fixed relation declares is skipped.
fn named_relations(
    tables: &Tables,
    state: &SessionState,
    references: Vec<TableReference>,
    catalogs: &BTreeMap<Arc<str>, Arc<dyn CatalogProvider>>,
    located_fixed: &[&TableReference],
) -> Result<Vec<(ResolvedTableReference, Call)>> {
    let options = state.config_options();
    let mut relations = Vec::new();
    for name in references {
        let resolved =
            name.resolve(&options.catalog.default_catalog, &options.catalog.default_schema);
        if relations.iter().any(|(existing, _)| existing == &resolved) {
            continue;
        }
        let Some(provider) =
            catalogs.get(&resolved.catalog).and_then(|catalog| catalog.schema(&resolved.schema))
        else {
            if resolved.catalog.as_ref() == options.catalog.default_catalog
                && resolved.schema.as_ref() != options.catalog.default_schema
                && resolved.schema.as_ref() != "information_schema"
                && let Some(error) = &tables.code_error
            {
                return Err(DataFusionError::from(error));
            }
            continue;
        };
        let call = match provider.downcast_ref::<PalletSchema>() {
            Some(schema) => schema.call(&resolved.table, tables)?,
            None if *resolved.schema == *options.catalog.default_schema => {
                match resolved.table.as_ref() {
                    "events" | "extrinsics" | "blocks"
                        if located_fixed.iter().any(|written| {
                            (*written).clone().resolve(
                                &options.catalog.default_catalog,
                                &options.catalog.default_schema,
                            ) == resolved
                        }) =>
                    {
                        None
                    }
                    "events" => None,
                    "extrinsics" => Some(Call::Extrinsics {
                        blocks: 1..=tables.head.header().number,
                        columns: arguments::Columns::default(),
                        signer: None,
                    }),
                    table => Fixed::parse(table).map(Call::Fixed),
                }
            }
            None => None,
        };
        if let Some(call) = call {
            relations.push((resolved, call));
        }
    }
    Ok(relations)
}

fn variant_range(call: &Call) -> Option<RangeInclusive<u32>> {
    match call {
        Call::Point { block, name: _, entry: _, selected: _, lookup: _ } => Some(*block..=*block),
        Call::Extrinsics { blocks, columns, signer: _ } if reads_body_layout(columns) => {
            Some(blocks.clone())
        }
        Call::Changes { blocks, name: _, runs: _, keys: _, columns: _ }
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
        | Call::Diff(_)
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

    type Backfill = Box<dyn FnOnce(bool) + Send>;

    pub(crate) struct BeforeHistory(pub parking_lot::Mutex<Option<Backfill>>);

    pub(crate) fn before_history(state: &SessionState, statement: &Statement) {
        if let Some(hook) = state.config().get_extension::<BeforeHistory>()
            && let Some(backfill) = hook.0.lock().take()
        {
            backfill(statement.preparation.get().is_some());
        }
    }

    #[test]
    fn body_coverage_refuses_the_first_block_inside_a_held_gap() {
        let held = [1..=10, 11..=14, 17..=19];
        assert_eq!(first_unheld(&(7..=19), &held), Some(15));
        assert_eq!(first_unheld(&(11..=14), &held), None);
        assert_eq!(first_unheld(&(17..=19), &held), None);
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
                    view.history(
                        &tables.head,
                        inputs,
                        Some(&history::query(pool).unwrap()),
                        BlockTimes::Omitted,
                    )
                    .unwrap(),
                )),
                view,
            }
        }
    }
}
