use crate::call::Executor;
use crate::preparation::Preparation;
use crate::relation::Fixed;
use crate::{
    arguments, block, call, error::external, history, index, runtime, state, status, storage, table,
};
use arrow::datatypes::SchemaRef;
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
use shukuzo_core::merkle::{Entry, Key};

use datafusion::logical_expr::{LogicalPlanBuilder, TableType};
use shukuzo_store::runtime::{Facts, Metadata};

use core::ops::RangeInclusive;
use core::pin::Pin;
use shukuzo_core::extrinsic::table::Table;
use shukuzo_store::finality::Finalized;
use shukuzo_store::import::{History, Requested};
use shukuzo_store::{Store, code, schema};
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
    /// The typed post-states through the head, from the store's first history point.
    pub history: RangeInclusive<u32>,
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
    pub calls: Arc<[PreparedCall]>,
}

/// One statement's captures: the code history its typed providers share and the imported history
/// its relations read. Its providers hold what they read, so dropping it after status is read
/// releases what remains.
pub(crate) struct Statement {
    pub control: Arc<crate::session::planning::Planning>,
    pub tables: Arc<Tables>,
    pub pool: Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
    pub inputs: parking_lot::Mutex<Vec<status::Input>>,
    #[expect(
        clippy::disallowed_types,
        reason = "the first provider that needs the preparation builds it, and later providers of the statement read it"
    )]
    pub preparation: OnceLock<Arc<Preparation>>,
    pub captured: Option<Arc<History>>,
}

/// Whether a point read of an absent key answers with the entry's default.
#[derive(Clone, Copy)]
enum Defaults {
    Omitted,
    Included,
}

enum Call {
    Fixed(Fixed),
    Extrinsics,
    Point {
        entry: Entry,
        block: u32,
        key: ScalarValue,
        defaults: Defaults,
    },
    History {
        entry: Entry,
    },
    Diff(RangeInclusive<u32>),
    Storage {
        entry: Entry,
        selected: Arc<schema::Storage>,
        blocks: RangeInclusive<u32>,
    },
    Index {
        path: scale_info::Path<scale_info::form::PortableForm>,
        index: scale_info::Path<scale_info::form::PortableForm>,
        value: ScalarValue,
        blocks: RangeInclusive<u32>,
    },
    Api {
        executor: Arc<Executor>,
        block: u32,
        api: String,
        method: String,
        inputs: Vec<ScalarValue>,
    },
    ViewFunction {
        executor: Arc<Executor>,
        block: u32,
        pallet: String,
        name: String,
        inputs: Vec<ScalarValue>,
    },
}

#[derive(Debug)]
pub(crate) struct PreparedCall {
    name: String,
    args: Vec<ScalarValue>,
    table: Arc<dyn TableProvider>,
}

/// The table function resolves constant arguments in its statement's prepared inputs.
#[derive(Debug)]
pub(crate) struct Function {
    pub name: &'static str,
    pub calls: Arc<[PreparedCall]>,
}

/// A pallet's declared relations: their fields, for declarations and planning alike.
struct PalletSchema {
    metadata: Metadata,
    pallet: Arc<schema::Pallet>,
    store: Arc<Store>,
    fields: parking_lot::Mutex<BTreeMap<Entry, Arc<dyn TableProvider>>>,
}

impl fmt::Debug for PalletSchema {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PalletSchema").field("pallet", &self.pallet.name()).finish_non_exhaustive()
    }
}

impl Tables {
    pub(crate) fn new(store: Arc<Store>, head: Finalized) -> Result<Self> {
        // reason: bootstrap or an unjoined execution may leave the head's parent unavailable.
        // Untyped relations still exist; typed relations need that parent's captured code.
        let history =
            store.first_history_point().map_err(external("tables"))?..=head.header().number;
        let selection = if history.is_empty() {
            None
        } else {
            let (parent, call) = code::state(head.header().number);
            let captured = store
                .code_history(&head, parent..=parent, call, None)
                .map_err(external("tables"))?;
            let source = captured.sources().next().and_then(|(_, source)| source);
            source
                .map(|source| source.prepare(call))
                .transpose()
                .map_err(external("tables"))?
                .flatten()
        };
        let code = match selection {
            Some(selection) => {
                let hash = selection.code().hash();
                let metadata = selection.code().metadata().map_err(external("tables"))?;
                let facts = facts(&store, &metadata)?;
                Some(HeadCode { metadata, hash, facts })
            }
            None => None,
        };
        let selected = code
            .as_ref()
            .map(|code| store.extrinsic_table(&code.metadata))
            .transpose()
            .map_err(external("tables"))?
            .flatten();
        let fields = match &selected {
            Some(selected) => schema::extrinsics(selected.field()),
            None => schema::extrinsics(&arrow::datatypes::Field::new(
                "value",
                arrow::datatypes::DataType::Binary,
                true,
            )),
        };
        Ok(Self { store, head, code, history, extrinsic: (selected, fields) })
    }

    /// The entry `pallet.name` names in `metadata` and its declared storage.
    pub(crate) fn declared(
        &self,
        metadata: &Metadata,
        pallet: &str,
        name: &str,
    ) -> Result<(Entry, Arc<schema::Storage>)> {
        let facts = facts(&self.store, metadata)?;
        let Some(current) = facts
            .pallets()
            .map_err(external("tables"))?
            .iter()
            .find(|current| current.name() == pallet)
        else {
            return Err(DataFusionError::Plan(format!(
                "{}",
                frame_decode::storage::StorageInfoError::PalletNotFound {
                    pallet_name: String::from(pallet),
                }
            )));
        };
        let Some((_, entry, _)) = current.entries().find(|(declared, _, _)| *declared == name)
        else {
            return Err(DataFusionError::Plan(format!(
                "{}",
                frame_decode::storage::StorageInfoError::StorageNotFound {
                    name: String::from(name),
                    pallet_name: std::borrow::Cow::Borrowed(pallet),
                }
            )));
        };
        let Some(selected) = self.store.storage(metadata, entry).map_err(external("tables"))?
        else {
            return Err(DataFusionError::Plan(String::from("storage entry is not declared")));
        };
        Ok((entry.clone(), selected))
    }

    /// The head's execution code, which typed relations require.
    pub(crate) fn code(&self) -> Result<&HeadCode> {
        let Some(code) = self.code.as_ref() else {
            return Err(DataFusionError::Plan(format!(
                "no code that executed head {} is kept, so it has no typed relations",
                self.head.header().number
            )));
        };
        Ok(code)
    }

    fn storage(&self, entry: &Entry) -> Result<Arc<schema::Storage>> {
        let metadata = &self.code()?.metadata;
        let Some(storage) = self.store.storage(metadata, entry).map_err(external("tables"))? else {
            return Err(DataFusionError::Plan(String::from(
                "storage entry is not declared in the head metadata",
            )));
        };
        Ok(storage)
    }

    /// Whether a point read of `entry` names one key: a complete key, or a value without key
    /// parts. The store reads it at its block as a client reads one value, with no capture.
    fn one_key(&self, entry: &Entry, key: &ScalarValue) -> Result<bool> {
        Ok(!key.is_null() || self.storage(entry)?.hashers().is_empty())
    }

    /// The history `call` reads from the statement's capture, none where it reads no history or
    /// reads one key.
    fn input(&self, call: &Call) -> Result<Option<Requested>> {
        let last = self.head.header().number;
        let (entries, blocks) = match call {
            Call::Fixed(Fixed::Runtimes | Fixed::RuntimeHistory)
            | Call::Api { executor: _, block: _, api: _, method: _, inputs: _ }
            | Call::ViewFunction { executor: _, block: _, pallet: _, name: _, inputs: _ } => {
                return Ok(None);
            }
            Call::Fixed(Fixed::Blocks) => (Some(BTreeSet::from([Entry::Extrinsics])), 0..=last),
            Call::Fixed(Fixed::State) => (None, 0..=last),
            Call::Diff(blocks) => (None, blocks.clone()),
            Call::Extrinsics if last == 0 => return Ok(None),
            Call::Extrinsics => (Some(BTreeSet::from([Entry::Extrinsics])), 1..=last),
            Call::Point { entry, key, block: _, defaults: _ } if self.one_key(entry, key)? => {
                return Ok(None);
            }
            Call::Point { entry, block, key: _, defaults: _ } => {
                (Some(BTreeSet::from([entry.clone()])), *block..=*block)
            }
            Call::History { entry } => (Some(BTreeSet::from([entry.clone()])), 0..=last),
            Call::Storage { entry, blocks, selected: _ } => {
                (Some(BTreeSet::from([entry.clone()])), blocks.clone())
            }
            Call::Index { index, blocks, path: _, value: _ } => {
                (Some(BTreeSet::from([Entry::Index(index.clone())])), blocks.clone())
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
    let _ = fixed.register_table(String::from("chains"), Arc::new(table::chains(tables)?))?;
    let (_, fields) = tables.extrinsic.clone();
    let _ = fixed.register_table(
        String::from("extrinsics"),
        Arc::new(table::extrinsics(table::empty(table::views(&fields))?)?),
    )?;
    let schemas = MemoryCatalogProvider::new();
    let _ = schemas.register_schema(default_schema, Arc::new(fixed))?;
    let mut names = BTreeSet::from([
        TableReference::bare(default_schema),
        TableReference::bare("information_schema"),
    ]);
    let pallets = match tables.code.as_ref() {
        Some(code) => code.facts.pallets().map_err(external("tables"))?,
        None => &[],
    };
    for pallet in pallets {
        reserve(&mut names, &TableReference::bare(pallet.name()))?;
        for (entry, _, _) in pallet.entries() {
            for name in [String::from(entry), format!("{entry}_history")] {
                reserve(&mut names, &TableReference::partial(pallet.name(), name))?;
            }
        }
        let _ = schemas.register_schema(
            pallet.name(),
            Arc::new(PalletSchema {
                metadata: tables.code()?.metadata.clone(),
                pallet: Arc::clone(pallet),
                store: Arc::clone(&tables.store),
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
        Ok(Arc::clone(&call.table))
    }
}

impl PreparedCall {
    fn matches(&self, name: &str, expressions: &[datafusion::logical_expr::Expr]) -> bool {
        if self.name != name || self.args.len() != expressions.len() {
            return false;
        }
        // reason: the guard returned unless the constant and expression counts agree.
        self.args.iter().zip(expressions).all(|(value, expression)| {
            matches!(expression, datafusion::logical_expr::Expr::Literal(found, _) if found == value)
        })
    }
}

/// The storage entry that `reference` names in the default catalog.
fn entry_at(state: &SessionState, reference: &TableReference) -> Result<Entry> {
    let options = &state.config_options().catalog;
    let resolved = reference.clone().resolve(&options.default_catalog, &options.default_schema);
    if resolved.catalog.as_ref() != options.default_catalog {
        return Err(DataFusionError::Plan(format!("storage entry {reference} not found")));
    }
    if resolved.schema.as_ref() == options.default_schema {
        return Err(DataFusionError::Plan(format!(
            "entry_at source {} is not a pallet's storage entry, pallet.entry",
            resolved.table
        )));
    }
    let found = state
        .catalog_list()
        .catalog(&resolved.catalog)
        .and_then(|catalog| catalog.schema(&resolved.schema))
        .and_then(|provider| point_entry(&provider, &resolved.table));
    let Some(entry) = found else {
        return Err(DataFusionError::Plan(format!(
            "storage entry {}.{} not found",
            resolved.schema, resolved.table
        )));
    };
    Ok(entry)
}

/// The call `name` makes with constant `values`, the declared defaults completing them.
fn request(
    statement: &Statement,
    executor: Option<&Arc<Executor>>,
    state: &SessionState,
    name: &str,
    mut values: Vec<ScalarValue>,
) -> Result<Call> {
    if let Some(function) = arguments::functions(executor).find(|function| function.name() == name)
        && values.len() >= function.required()
        && let Some(rest) = function.defaults().get(values.len() - function.required()..)
    {
        values.extend(rest.iter().cloned());
    }
    Ok(match (name, values.as_slice(), executor) {
        ("entry_at", [reference, at, key, ScalarValue::Boolean(Some(defaults))], _) => {
            Call::Point {
                entry: entry_at(state, &source(state, reference)?)?,
                block: block_number(at)?,
                key: key.clone(),
                defaults: if *defaults { Defaults::Included } else { Defaults::Omitted },
            }
        }
        ("storage_diff", [from, to], _) => Call::Diff(block_number(from)?..=block_number(to)?),
        ("storage", [pallet, entry, metadata, from, to], _) => {
            let blocks = block_number(from)?..=block_number(to)?;
            let (entry, selected) = statement.selection(
                &text(pallet)?,
                &text(entry)?,
                &arguments::hash(metadata)?,
                blocks.clone(),
            )?;
            Call::Storage { entry, selected, blocks }
        }
        ("index", [path, value, from, to], _) => {
            let Some(path) = crate::identifier::type_path(&text(path)?) else {
                return Err(DataFusionError::Plan(format!(
                    "index needs a complete type path, not {path}"
                )));
            };
            let index = statement.tables.store.chain().extension().index_path(&path).clone();
            Call::Index {
                path,
                index,
                value: value.clone(),
                blocks: block_number(from)?..=block_number(to)?,
            }
        }
        ("runtime_call", [at, api, method, inputs @ ..], Some(executor)) => Call::Api {
            executor: Arc::clone(executor),
            block: block_number(at)?,
            api: text(api)?,
            method: text(method)?,
            inputs: Vec::from(inputs),
        },
        ("view_function", [at, pallet, name, inputs @ ..], Some(executor)) => Call::ViewFunction {
            executor: Arc::clone(executor),
            block: block_number(at)?,
            pallet: text(pallet)?,
            name: text(name)?,
            inputs: Vec::from(inputs),
        },
        _ => {
            return Err(DataFusionError::Plan(format!("invalid arguments for {name}")));
        }
    })
}

/// The block number a constant names.
fn block_number(value: &ScalarValue) -> Result<u32> {
    let Ok(block) = u32::try_from(arguments::number(value)?) else {
        return Err(DataFusionError::Plan(String::from("block number exceeds u32")));
    };
    Ok(block)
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

/// The entry of the table `table` of `provider`, none where `table` is a history table or
/// `provider` is not a pallet's.
fn point_entry(provider: &Arc<dyn SchemaProvider>, table: &str) -> Option<Entry> {
    let (entry, history) = provider.downcast_ref::<PalletSchema>()?.entry(table)?;
    if history { None } else { Some(entry) }
}

impl PalletSchema {
    /// The entry the table `name` reads, and whether `name` is its history table.
    fn entry(&self, name: &str) -> Option<(Entry, bool)> {
        for (declared, entry, _) in self.pallet.entries() {
            if name == declared {
                return Some((entry.clone(), false));
            }
            if name.strip_suffix("_history") == Some(declared) {
                return Some((entry.clone(), true));
            }
        }
        None
    }

    fn call(&self, name: &str, tables: &Tables) -> Option<Call> {
        let (entry, history) = self.entry(name)?;
        Some(if history {
            Call::History { entry }
        } else {
            Call::Point {
                entry,
                block: tables.head.header().number,
                key: ScalarValue::Null,
                defaults: Defaults::Omitted,
            }
        })
    }
}

impl SchemaProvider for PalletSchema {
    fn table_names(&self) -> Vec<String> {
        self.pallet
            .entries()
            .flat_map(|(name, _, _)| [String::from(name), format!("{name}_history")])
            .collect()
    }

    fn table<'schema: 'async_trait, 'name: 'async_trait, 'async_trait>(
        &'schema self,
        name: &'name str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<Arc<dyn TableProvider>>>> + Send + 'async_trait>>
    where
        Self: 'async_trait,
    {
        Box::pin(async move {
            let Some((entry, _)) = self.entry(name) else { return Ok(None) };
            if let Some(table) = self.fields.lock().get(&entry) {
                return Ok(Some(Arc::clone(table)));
            }
            let found = self.store.storage(&self.metadata, &entry).map_err(external("tables"))?;
            let Some(storage) = found else {
                return Err(DataFusionError::Plan(String::from(
                    "storage entry is not declared in the metadata",
                )));
            };
            let table: Arc<dyn TableProvider> =
                Arc::new(EmptyTable::new(table::views(&storage.fields())));
            let table = Arc::clone(self.fields.lock().entry(entry).or_insert(table));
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
    fn selection(
        &self,
        pallet: &str,
        name: &str,
        identity: &[u8; IDENTITY_LEN],
        blocks: RangeInclusive<u32>,
    ) -> Result<(Entry, Arc<schema::Storage>)> {
        let block = *blocks.start();
        let (state, context) = code::state(block);
        let Some(metadata) = self
            .preparation()?
            .metadata(state, context)
            .map_err(external("tables"))?
            .filter(|metadata| metadata.identity() == *identity)
        else {
            return Err(DataFusionError::Plan(format!(
                "metadata identity is not selected for {pallet}.{name} at block {block}"
            )));
        };
        self.tables.declared(&metadata, pallet, name)
    }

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

    fn historical(
        &self,
        entry: Entry,
        selected: Arc<schema::Storage>,
        blocks: RangeInclusive<u32>,
    ) -> Result<ViewTable> {
        let preparation = self.preparation()?;
        let (selected, _) = preparation
            .entry(&entry, blocks.clone())
            .and_then(|runs| {
                preparation
                    .compatible(&entry, selected, runs, schema::Ranges::Explicit)
                    .map_err(crate::error::SqlError::from)
            })
            .map_err(external("tables"))?;
        Ok(history::table(self, entry, blocks, selected.fields())?.1)
    }

    fn point(
        &self,
        entry: Entry,
        block: u32,
        key: &ScalarValue,
        defaults: Defaults,
    ) -> Result<ViewTable> {
        let defaults = matches!(defaults, Defaults::Included);
        let selected = self.tables.storage(&entry)?;
        // reason: the store proves it keeps one key at the block before any of its runtime runs
        // are selected, so a refusal names the block.
        let sources = if self.tables.one_key(&entry, key)? {
            let point = self.tables.store.require_point(&self.tables.head, &entry, block);
            Some(point.map_err(external("storage"))?)
        } else {
            None
        };
        let preparation = self.preparation()?;
        let mut runs = preparation
            .entry(&entry, block..=self.tables.head.header().number)
            .map_err(external("tables"))?
            .peekable();
        let default = if defaults {
            let Some((_, state, context)) = runs.peek() else {
                return Err(DataFusionError::Plan(format!(
                    "runtime metadata is unavailable at block {block}"
                )));
            };
            let metadata = self.metadata(*state, *context)?;
            let facts = facts(&self.tables.store, &metadata)?;
            let pallets = facts.pallets().map_err(external("tables"))?;
            let Some(default) = pallets.iter().find_map(|pallet| pallet.default(&entry)) else {
                return Err(DataFusionError::Plan(String::from("storage entry is not declared")));
            };
            Some(default)
        } else {
            None
        };
        let (selected, _) = preparation
            .compatible(&entry, selected, runs, schema::Ranges::Point(block))
            .map_err(external("tables"))?;
        let selection = if !matches!(key, ScalarValue::Null) || defaults {
            let suffix = storage::key(&selected, key)?;
            // reason: the tables accept only declared storage prefixes for generated point functions.
            let Entry::Main(Key::Prefix(prefix)) = &entry else {
                unreachable!("declared storage prefix")
            };
            let mut bytes = Vec::from(prefix.as_slice());
            bytes.extend_from_slice(&suffix);
            Some((bytes, default))
        } else {
            None
        };
        Ok(storage::table(self, entry, block, &selected, selection, sources)?.1)
    }

    fn history(&self, entry: Entry) -> Result<ViewTable> {
        let selected = self.tables.storage(&entry)?;
        let fields = selected.fields();
        let preparation = self.preparation()?;
        let runs =
            preparation.entry(&entry, self.tables.history.clone()).map_err(external("tables"))?;
        let (_, schema_ranges) = preparation
            .compatible(&entry, selected, runs.into_iter().rev(), schema::Ranges::Contiguous)
            .map_err(external("tables"))?;
        let Some(from) = schema_ranges.first().map(|range| *range.start()) else {
            return Ok(ViewTable::new(table::empty(table::views(&fields))?, None));
        };
        let head = self.tables.head.header().number;
        let ranges = self.captured().kept(&entry, from..=head).map_err(external("tables"))?;
        let Some(plan) = history::union(self, &entry, ranges, &fields)? else {
            return Err(DataFusionError::Plan(String::from(
                "storage entry has no kept history in its head schema range",
            )));
        };
        status::table(self, plan, Some(BTreeSet::from([entry])), from..=head)
    }

    fn extrinsics(&self) -> Result<ViewTable> {
        let (selected, fields) = self.tables.extrinsic.clone();
        if self.tables.history.is_empty() {
            return empty_extrinsics(&fields);
        }
        let preparation = self.preparation()?;
        let runs = preparation
            .entry(&Entry::Extrinsics, self.tables.history.clone())
            .map_err(external("tables"))?;
        let mut from = None;
        for (range, state, context) in runs.into_iter().rev() {
            let Some(metadata) =
                preparation.metadata(state, context).map_err(external("tables"))?
            else {
                if from.is_none() {
                    return Err(DataFusionError::Plan(format!(
                        "extrinsic metadata is unavailable at block {block}",
                        block = range.end()
                    )));
                }
                break;
            };
            let current =
                self.tables.store.extrinsic_table(&metadata).map_err(external("tables"))?;
            let compatible = match (&selected, current) {
                (Some(selected), Some(current)) => selected.compatible(&current),
                (None, None) => true,
                (Some(_), None) | (None, Some(_)) => false,
            };
            if !compatible {
                break;
            }
            from = Some(*range.start());
        }
        let Some(from) = from else { return empty_extrinsics(&fields) };
        let head = self.tables.head.header().number;
        let ranges =
            self.captured().kept(&Entry::Extrinsics, from..=head).map_err(external("tables"))?;
        let Some(plan) = history::union(self, &Entry::Extrinsics, ranges, &fields)? else {
            return Err(DataFusionError::Plan(String::from(
                "extrinsics have no kept history in their head schema range",
            )));
        };
        let table = table::extrinsics(plan)?;
        status::table(
            self,
            table.logical_plan().clone(),
            Some(BTreeSet::from([Entry::Extrinsics])),
            from..=head,
        )
    }

    fn prepare(&self, call: Call) -> Result<Arc<dyn TableProvider>> {
        Ok(match call {
            Call::Fixed(fixed) => self.fixed(fixed)?,
            Call::Extrinsics => Arc::new(self.extrinsics()?),
            Call::Point { entry, block, key, defaults } => {
                Arc::new(self.point(entry, block, &key, defaults)?)
            }
            Call::History { entry } => Arc::new(self.history(entry)?),
            Call::Diff(blocks) => Arc::new(state::diff(self, blocks)?.1),
            Call::Storage { entry, selected, blocks } => {
                Arc::new(self.historical(entry, selected, blocks)?)
            }
            Call::Index { path, index, value, blocks } => {
                let bytes = index::argument(self, &path, &index, &value, blocks.clone())?;
                Arc::new(index::table(self, index, &bytes, blocks)?.1)
            }
            Call::Api { executor, block, api, method, inputs } => {
                Arc::new(call::runtime_call(self, executor, block, &api, &method, &inputs)?)
            }
            Call::ViewFunction { executor, block, pallet, name, inputs } => {
                Arc::new(call::view_function(self, executor, block, &pallet, &name, &inputs)?)
            }
        })
    }

    /// The fixed relation over every block through the head, with its status.
    fn fixed(&self, fixed: Fixed) -> Result<Arc<dyn TableProvider>> {
        let head = &self.tables.head;
        let blocks = 0..=head.header().number;
        let (table, entries): (Arc<dyn TableProvider>, _) = match fixed {
            Fixed::State => return Ok(Arc::new(state::table(self)?.1)),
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
        executor: Option<&Arc<Executor>>,
        state: &SessionState,
        references: Vec<TableReference>,
        calls: arguments::Calls,
        control: Arc<crate::session::planning::Planning>,
    ) -> Result<(Self, PreparedStatement)> {
        let mut statement = Self {
            control,
            tables,
            pool: Arc::clone(&state.runtime_env().memory_pool),
            inputs: parking_lot::Mutex::new(Vec::new()),
            preparation: OnceLock::new(),
            captured: None,
        };
        let catalogs = resolved_catalogs(state, &references);
        let relations = named_relations(&statement.tables, state, references, &catalogs);
        let mut requested = Vec::new();
        for (name, values) in calls {
            let call = request(&statement, executor, state, &name, values.clone())?;
            requested.push((name, values, call));
        }
        let mut inputs = Vec::new();
        for call in
            relations.iter().map(|(_, call)| call).chain(requested.iter().map(|(_, _, call)| call))
        {
            inputs.extend(statement.tables.input(call)?);
        }
        statement.captured = if inputs.is_empty() {
            None
        } else {
            Some(Arc::new(
                statement
                    .tables
                    .store
                    .history(
                        &statement.tables.head,
                        &inputs,
                        Some(&history::query(&statement.pool)?),
                    )
                    .map_err(external("tables"))?,
            ))
        };
        let mut providers = Vec::with_capacity(relations.len());
        for (name, call) in relations {
            providers.push((name, statement.prepare(call)?));
        }
        let mut functions = Vec::with_capacity(requested.len());
        for (name, args, call) in requested {
            functions.push(PreparedCall { name, args, table: statement.prepare(call)? });
        }
        let prepared =
            PreparedStatement { relations: providers, catalogs, calls: Arc::from(functions) };
        Ok((statement, prepared))
    }

    /// The statement's code capture, made by its first typed provider or its status.
    pub(crate) fn preparation(&self) -> Result<Arc<Preparation>> {
        self.control.authority().check()?;
        if let Some(preparation) = self.preparation.get() {
            return Ok(Arc::clone(preparation));
        }
        let prepared = Arc::new(
            match &self.captured {
                Some(history) => Preparation::captured(
                    &self.tables.store,
                    &self.tables.head,
                    0..=self.tables.head.header().number,
                    history.blocks(),
                ),
                None => Preparation::new(
                    &self.tables.store,
                    &self.tables.head,
                    0..=self.tables.head.header().number,
                    Some(history::query(&self.pool)?),
                ),
            }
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
) -> Vec<(ResolvedTableReference, Call)> {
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
            continue;
        };
        let call = match provider.downcast_ref::<PalletSchema>() {
            Some(schema) => schema.call(&resolved.table, tables),
            None if *resolved.schema == *options.catalog.default_schema => {
                match resolved.table.as_ref() {
                    "extrinsics" => Some(Call::Extrinsics),
                    table => Fixed::parse(table).map(Call::Fixed),
                }
            }
            None => None,
        };
        if let Some(call) = call {
            relations.push((resolved, call));
        }
    }
    relations
}

/// The relation of the empty extrinsics over `fields`.
fn empty_extrinsics(fields: &SchemaRef) -> Result<ViewTable> {
    table::extrinsics(table::empty(table::views(fields))?)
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
mod tests {
    use super::*;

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
            Self {
                control: crate::session::planning::Planning::plan(
                    &LogicalPlanBuilder::empty(false).build().unwrap(),
                )
                .unwrap(),
                tables: Arc::clone(tables),
                pool: Arc::clone(pool),
                inputs: parking_lot::Mutex::new(Vec::new()),
                preparation: OnceLock::new(),
                captured: Some(Arc::new(
                    tables
                        .store
                        .history(&tables.head, inputs, Some(&history::query(pool).unwrap()))
                        .unwrap(),
                )),
            }
        }
    }
}
