//! A query session at one finalized block.

use core::hash::BuildHasherDefault;
use core::ops::ControlFlow;
use std::collections::HashMap;
use std::hash::DefaultHasher;
use std::sync::{Arc, OnceLock, Weak};

use arrow::array::{RecordBatch, RecordBatchIterator, RecordBatchReader};
use arrow::datatypes::SchemaRef;
use arrow::error::ArrowError;
use datafusion::catalog::{CatalogProviderList, MemoryCatalogProviderList};
use datafusion::common::metadata::ScalarAndMetadata;
use datafusion::common::tree_node::TreeNode as _;
use datafusion::common::{DataFusionError, ParamValues, TableReference};
use datafusion::execution::context::SessionConfig;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::{
    GreedyMemoryPool, MemoryConsumer, MemoryPool, MemoryReservation,
};
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::execution::{
    FunctionRegistry as _, SessionState, SessionStateDefaults, TaskContext,
};
use datafusion::functions::{datetime, encoding, math, regex, string, unicode};
use datafusion::functions_nested::{
    array_add, array_avg, array_compact, array_has, array_normalize, array_product, array_scale,
    array_subtract, array_sum, arrays_zip, cardinality, concat, cosine_distance, dimension,
    distance, empty, except, extract, flatten, inner_product, length, make_array, map, map_entries,
    map_extract, map_keys, map_values, min_max, position, remove, reverse, set_ops, sort,
};
use datafusion::logical_expr::planner::ExprPlanner;
use datafusion::logical_expr::{AggregateUDF, LogicalPlan, ScalarUDF};
use datafusion::physical_optimizer::PhysicalOptimizerRule as _;
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::sql::parser::{CopyToSource, CreateExternalTable, DFParserBuilder, Statement};
use datafusion::sql::planner::IdentNormalizer;
use datafusion::sql::sqlparser::ast::{
    self, ArrayElemTypeDef, DescribeAlias, TypedString, Visit as _, Visitor,
};
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::parser::ParserError;
use datafusion::sql::sqlparser::tokenizer::{Token, TokenWithSpan, Tokenizer};
use futures::future::Either;
use futures::{Stream, StreamExt as _, TryFutureExt as _};
use shukuzo_core::block::Block;
use shukuzo_kernel::limits::Depth;
use shukuzo_store::code::declared::{Held, Kind};
use shukuzo_store::finality::Finalized;
use shukuzo_store::{ReadView, Store};
use sp_runtime::generic::BlockId;

use crate::call::Functions;
use crate::error::SqlError;
use crate::session::control::StatementControl;
use crate::session::dialect::SqlDialect;
use crate::session::planner::ParameterFields;
use crate::session::pool::{Cost, Pool};
use crate::session::requirements::EnsureRequirements;
use crate::tables::{self, Tables};
use crate::{history, ss58, status, table};

pub(crate) mod arithmetic;
pub mod control;
mod dialect;
pub(crate) mod discovery;
pub(crate) mod execution;
mod exported;
pub(crate) mod planner;
pub(crate) mod pool;
mod requirements;
mod series;
mod state;
#[cfg(test)]
pub(crate) mod tests;

/// Maximum distinct build keys pushed as an IN-list dynamic filter into probe scans.
const JOIN_INLIST_MAX_VALUES: usize = 8192;
/// Maximum byte budget for build-side IN-list dynamic filters pushed into probe scans.
const JOIN_INLIST_MAX_BYTES: usize = 512 * 1024;

/// Tasks spawned by a statement run only while its driver advances it.
#[clippy::has_significant_drop]
pub(crate) struct Driver<S> {
    stream: S,
    runtime: Option<tokio::runtime::Runtime>,
}

pub(crate) fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        // Check for a dropped answer between turns of spawned inputs.
        .event_interval(1)
        .build()
        .expect("a driverless runtime starts no threads or IO")
}

impl<S: Stream + Unpin> Driver<S> {
    pub(crate) fn plan<E, F: Future<Output = Result<S, E>>>(work: F) -> Result<Self, E> {
        let runtime = runtime();
        let stream = runtime.block_on(work)?;
        Ok(Self { stream, runtime: Some(runtime) })
    }

    pub(crate) fn next<Closed: Future<Output = ()>>(&mut self, closed: Closed) -> Option<S::Item> {
        let runtime = self.runtime.as_ref().expect("only drop takes the runtime");
        let closed = core::pin::pin!(closed);
        match runtime.block_on(futures::future::select(closed, self.stream.next())) {
            Either::Left(_) => None,
            Either::Right((item, _)) => item,
        }
    }
}

impl<S> Drop for Driver<S> {
    fn drop(&mut self) {
        // A parked answer can be dropped from the transport's async task.
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

/// One authenticated declaration head and the `DataFusion` runtime whose pool bounds its query.
///
pub struct Session {
    state: SessionState,
    control: Arc<StatementControl>,
    information_schema: bool,
    declared: Arc<Declaration>,
    reuse: Option<state::Reuse>,
    follow_head: bool,
    runtimes: Arc<Runtimes>,
}

/// The latest finalized head that sessions plan over.
///
/// It holds what is derived once for a head and once for a runtime metadata identity. Every
/// session starts from a `Head`; Flight, the command line and RPC each hold one, so nothing it
/// holds is derived again per statement.
pub struct Head {
    store: Arc<Store>,
    template: SessionStateBuilder,
    idle_state: Arc<state::Idle>,
    #[expect(
        clippy::disallowed_types,
        reason = "all sessions over a head share its runtime services and use their own pools"
    )]
    runtime: OnceLock<Result<Arc<RuntimeEnv>, Arc<DataFusionError>>>,
    /// The default catalog the template names, which discovery reports.
    catalog: String,
    /// The default schema the template names, which declarations register.
    naming: String,
    /// The latest finalized head served. It only moves forward, so it holds no older head's.
    latest: parking_lot::Mutex<Option<Arc<Declaration>>>,
    /// Heads in one execution interval share its catalogue while a session holds it.
    runtimes: Arc<Runtimes>,
}

impl core::fmt::Debug for Head {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Head").field("naming", &self.naming).finish_non_exhaustive()
    }
}

/// The catalogues held under each revision of the declaration history.
#[expect(
    clippy::disallowed_types,
    reason = "declarations are dropped with their last holder, which a head or session holds at its own time"
)]
type Catalogs = parking_lot::Mutex<
    HashMap<
        (u64, [Option<u32>; 2]),
        (Weak<MemoryCatalogProviderList>, Weak<Functions>),
        BuildHasherDefault<DefaultHasher>,
    >,
>;

struct Runtimes {
    catalogs: Catalogs,
    reads: crate::boundary::ReadGate,
}

/// A finalized head's tables and the declarations of its metadata.
pub(crate) struct Declaration {
    pub tables: Arc<Tables>,
    pub catalogs: Arc<dyn CatalogProviderList>,
    pub functions: Arc<Functions>,
    /// The store's catalogue revision before the tables were read: the history and code they
    /// select change only with it.
    pub revision: u64,
}

impl Head {
    /// The owner of what sessions over `store` derive per head and per metadata identity.
    #[expect(
        clippy::disallowed_types,
        reason = "all sessions over a head share its runtime services and use their own pools"
    )]
    pub fn new(store: Arc<Store>) -> Self {
        let mut template = template(&store);
        // reason: an unconfigured DataFusion builder uses SessionConfig::default.
        let options = template.config().get_or_insert_default().options();
        let catalog = options.catalog.default_catalog.clone();
        let naming = options.catalog.default_schema.clone();
        Self {
            store,
            template,
            idle_state: Arc::default(),
            runtime: OnceLock::default(),
            catalog,
            naming,
            latest: parking_lot::Mutex::default(),
            runtimes: Arc::new(Runtimes {
                catalogs: Catalogs::default(),
                reads: crate::boundary::ReadGate::new(core::num::NonZeroUsize::MIN),
            }),
        }
    }

    /// A session at the finalized block `at`, the latest when `None`, whose query alone holds a
    /// pool of `bytes`; `None` when the store has no committed finalized head.
    pub fn session(
        &self,
        at: Option<&BlockId<Block>>,
        bytes: usize,
    ) -> Result<Option<Session>, DataFusionError> {
        let Some(declared) = self.declared(at)? else { return Ok(None) };
        let mut session = self.served(&declared, Arc::new(Pool::new(bytes)))?;
        session.follow_head = at.is_none();
        Ok(Some(session))
    }

    /// A session over `declared` using `pool`.
    pub(crate) fn served(
        &self,
        declared: &Arc<Declaration>,
        pool: Arc<dyn MemoryPool>,
    ) -> Result<Session, DataFusionError> {
        let idle =
            Arc::strong_count(&pool) == 1 && Arc::weak_count(&pool) == 0 && pool.is::<Pool>();
        let ready = if idle { self.idle_state.take(&pool.memory_limit()) } else { None };
        let mut state = match ready {
            Some(ready) => {
                ready
                    .runtime_env()
                    .memory_pool
                    .downcast_ref::<Pool>()
                    .expect("only statement pools enter the idle slot")
                    .reset();
                ready
            }
            None => self.build_state(pool)?,
        };
        let original = state.config().clone();
        let control = Arc::new(StatementControl::new(Arc::clone(&state.runtime_env().memory_pool)));
        state.config_mut().set_extension(Arc::clone(&control));
        state.register_catalog_list(Arc::clone(&declared.catalogs));
        Ok(Session {
            state,
            control,
            information_schema: false,
            declared: Arc::clone(declared),
            reuse: if idle { Some(state::Reuse::new(&self.idle_state, original)) } else { None },
            follow_head: false,
            runtimes: Arc::clone(&self.runtimes),
        })
    }

    /// The tables and declarations at the finalized block `at`, the latest when `None`. A call
    /// naming the held head, the latest by a non-blocking load of the store's published head,
    /// shares the ones held for it; another head reads them. `None` when the store has no
    /// committed finalized head.
    pub(crate) fn declared(
        &self,
        at: Option<&BlockId<Block>>,
    ) -> Result<Option<Arc<Declaration>>, DataFusionError> {
        let held = match at {
            None => {
                let published = self.store.finalized_head();
                match published {
                    Some((_, hash)) => self.held(|head| head.hash() == hash),
                    None => None,
                }
            }
            Some(&BlockId::Hash(hash)) => self.held(|head| head.hash() == hash),
            Some(&BlockId::Number(number)) => self.held(|head| head.header().number == number),
        };
        if let Some(held) = held {
            return Ok(Some(held));
        }
        let view = self.store.read_view();
        let Some(head) = view.finalized(at).map_err(crate::error::external("finalized head"))?
        else {
            return Ok(None);
        };
        self.read(&view, head).map(Some)
    }

    fn build_state(&self, pool: Arc<dyn MemoryPool>) -> Result<SessionState, DataFusionError> {
        let services = self.runtime.get_or_init(|| {
            let builder = RuntimeEnvBuilder::new()
                .with_memory_pool(Arc::new(GreedyMemoryPool::new(0)))
                .with_disk_manager_builder(
                    DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
                )
                .with_metadata_cache_limit(0);
            builder
                .with_object_list_cache_limit(0)
                .with_file_statistics_cache_limit(0)
                .build_arc()
                .map_err(Arc::new)
        });
        let services = services.as_ref().map_err(DataFusionError::from)?;
        let runtime = Arc::new(RuntimeEnv {
            memory_pool: pool,
            disk_manager: Arc::clone(&services.disk_manager),
            cache_manager: Arc::clone(&services.cache_manager),
            object_store_registry: Arc::clone(&services.object_store_registry),
        });
        let versions = Arc::new(planner::VersionPlanner::default());
        let mut state = self
            .template
            .clone()
            .with_runtime_env(runtime)
            .with_type_planner(Arc::<planner::VersionPlanner>::clone(&versions))
            .build();
        state.config_mut().set_extension(Arc::clone(&versions));
        state.register_relation_planner(versions)?;
        for function in series::functions(&state.runtime_env().memory_pool) {
            let _ = state.register_udf(function)?;
        }
        Ok(state)
    }

    /// The tables and declarations at `head`: the ones held when `head` is the held head, else
    /// read.
    fn declared_at(&self, head: Finalized) -> Result<Arc<Declaration>, DataFusionError> {
        if let Some(held) = self.held(|held| held.hash() == head.hash()) {
            return Ok(held);
        }
        self.read(&self.store.read_view(), head)
    }

    /// Reads the declarations at `head` from `view` and holds them when they are the latest.
    fn read(&self, view: &ReadView, head: Finalized) -> Result<Arc<Declaration>, DataFusionError> {
        let declared = control::contained(|| {
            declare(view, &self.runtimes, &self.catalog, &self.naming, head)
        })??;
        self.hold(&declared);
        Ok(declared)
    }

    /// The held head's tables and declarations when `names` selects its head and the store's
    /// catalogue has not changed since they were read.
    fn held<F: FnOnce(&Finalized) -> bool>(&self, names: F) -> Option<Arc<Declaration>> {
        let revision = self.store.revision();
        self.latest
            .lock()
            .as_ref()
            .filter(|declared| declared.revision == revision && names(&declared.tables.head))
            .map(Arc::clone)
    }

    /// Holds `declared` when it reads the store's published head, however the caller named that
    /// head, in place of one read at an older catalogue revision or head.
    fn hold(&self, declared: &Arc<Declaration>) {
        let published = self.store.finalized_head();
        if published.is_none_or(|(_, hash)| hash != declared.tables.head.hash()) {
            return;
        }
        let mut held = self.latest.lock();
        if held.as_ref().is_none_or(|current| position(current) < position(declared)) {
            *held = Some(Arc::clone(declared));
        }
    }
}

/// How far a head has advanced: its catalogue revision, then its block number.
fn position(declared: &Declaration) -> (u64, u32) {
    (declared.revision, declared.tables.head.header().number)
}

/// The tables at `head` and the catalogue of the declaration history through it.
fn declare(
    view: &ReadView,
    runtimes: &Runtimes,
    default_catalog: &str,
    naming: &str,
    head: Finalized,
) -> Result<Arc<Declaration>, DataFusionError> {
    let revision = view.revision();
    let tables = Arc::new(Tables::new(view, head));
    let declared = view
        .declaration_key(tables.head.header().number)
        .map_err(crate::error::external("declarations"))?;
    let held = runtimes
        .catalogs
        .lock()
        .get(&declared)
        .map(|(list, calls)| (list.upgrade(), calls.upgrade()));
    let (catalogs, functions) = match held {
        Some((Some(list), Some(calls))) => (list, calls),
        Some((None, _) | (_, None)) | None => {
            let client = crate::boundary::loopback(
                view.clone(),
                Some(&BlockId::Hash(tables.head.hash())),
                runtimes.reads.clone(),
            )?;
            let (catalogs, functions) = tables::declare(
                default_catalog,
                naming,
                &tables.store,
                &client,
                runtimes.reads.clone(),
                &declared,
            )?;
            let catalogs = Arc::new(catalogs);
            let functions = Arc::new(functions);
            let mut runtimes = runtimes.catalogs.lock();
            let mut expired: Vec<_> = runtimes
                .iter()
                .filter(|(_, (list, _))| list.strong_count() == 0)
                .map(|(key, _)| *key)
                .collect();
            expired.sort_unstable();
            for key in expired {
                let _ = runtimes.remove(&key);
            }
            let _ =
                runtimes.insert(declared, (Arc::downgrade(&catalogs), Arc::downgrade(&functions)));
            (catalogs, functions)
        }
    };
    Ok(Arc::new(Declaration { tables, catalogs, functions, revision }))
}

impl core::fmt::Debug for Session {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Session").field("head", &self.declared.tables.head).finish_non_exhaustive()
    }
}

/// The configuration and built-in and `ss58` functions every session over `store` starts from.
pub(crate) fn template(store: &Store) -> SessionStateBuilder {
    let mut config = SessionConfig::new()
        // reason: a statement reads its sources once, in order; a wider plan buys wall time
        // with the same or more CPU and holds a batch per partition.
        .with_target_partitions(1)
        .with_default_catalog_and_schema(tables::Catalog::Chain.name(), "public")
        .with_information_schema(false)
        .with_create_default_catalog_and_schema(false);
    config.options_mut().optimizer.prefer_existing_sort = true;
    // reason: one pass suffices because materialize has already pushed filters into joins and
    // scans for every statement before the main pass runs.
    config.options_mut().optimizer.max_passes = 1;
    // reason: in-place sorting keeps the complete sort kernel within the statement's execution slot.
    config.options_mut().execution.sort_in_place_threshold_bytes = usize::MAX;
    // reason: a sort above a union sorts once after the gather, not once per input.
    config.options_mut().optimizer.repartition_sorts = false;
    config.options_mut().optimizer.hash_join_inlist_pushdown_max_distinct_values =
        JOIN_INLIST_MAX_VALUES;
    config.options_mut().optimizer.hash_join_inlist_pushdown_max_size = JOIN_INLIST_MAX_BYTES;
    config.options_mut().sql_parser.map_string_types_to_utf8view = false;
    config.options_mut().sql_parser.parse_float_as_decimal = true;
    config.options_mut().sql_parser.enable_ident_normalization = false;
    let mut aggregates = SessionStateDefaults::default_aggregate_functions();
    if let Some(sum) = aggregates.iter_mut().find(|function| function.name() == "sum") {
        *sum = Arc::new(AggregateUDF::new_from_impl(arithmetic::IntegerSum::new(Arc::clone(sum))));
    }
    let format = store.chain().ss58_format();
    let encode = Arc::new(ss58::encode(format));
    let decode = Arc::new(ss58::decode(format));
    let comparisons = Arc::new(ss58::Comparisons);
    let first: Arc<dyn ExprPlanner> = Arc::<ss58::Comparisons>::clone(&comparisons);
    let mut existing_planners = SessionStateDefaults::default_expr_planners();
    let mut planners = Vec::with_capacity(existing_planners.len() + 2);
    planners.push(first);
    planners.push(Arc::new(arithmetic::Quotient));
    planners.append(&mut existing_planners);
    let state = SessionStateBuilder::new()
        .with_config(config)
        .with_file_formats(SessionStateDefaults::default_file_formats())
        .with_expr_planners(planners)
        .with_scalar_functions(bounded_scalars(encode, decode));
    let mut table_functions = SessionStateDefaults::default_table_functions();
    table_functions.extend(tables::FUNCTIONS.into_iter().map(|name| {
        Arc::new(datafusion::catalog::TableFunction::new(
            String::from(name),
            Arc::new(tables::TableFunction { name }),
        ))
    }));
    let mut state = state
        .with_aggregate_functions(aggregates)
        .with_window_functions(SessionStateDefaults::default_window_functions())
        .with_table_function_list(table_functions)
        .with_optimizer_rule(Arc::new(history::ValuePaths));
    install_physical_rules(&mut state);
    install_analyzer_rules(&mut state, comparisons);
    state
}

fn install_physical_rules(state: &mut SessionStateBuilder) {
    let physical = &mut state.physical_optimizers().get_or_insert_default().rules;
    for rule in physical.iter_mut() {
        if rule.name() == EnsureRequirements.name() {
            *rule = Arc::new(EnsureRequirements);
        }
    }
}

fn install_analyzer_rules(state: &mut SessionStateBuilder, comparisons: Arc<ss58::Comparisons>) {
    let analyzer = state.analyzer().get_or_insert_default();
    let mut rules: Vec<Arc<dyn datafusion::optimizer::analyzer::AnalyzerRule + Send + Sync>> =
        Vec::with_capacity(analyzer.rules.len() + 5);
    // Account IN operands must be comparable before native coercion. Checked operators use its
    // resulting types and must reach the optimizer before it simplifies their expressions.
    rules.push(Arc::new(planner::Rewrite::new(comparisons, ss58::Comparisons::needed)));
    rules.push(Arc::new(planner::Rewrite::new(
        Arc::new(crate::block::time::Precision),
        crate::block::time::Precision::needed,
    )));
    rules.push(Arc::new(planner::Rewrite::new(
        Arc::new(arithmetic::FloatCoercion),
        arithmetic::FloatCoercion::needed,
    )));
    rules.append(&mut analyzer.rules);
    rules.push(Arc::new(planner::Rewrite::new(
        Arc::new(arithmetic::Checked),
        arithmetic::Checked::needed,
    )));
    rules.push(Arc::new(planner::Offsets));
    analyzer.rules = rules;
}

/// `DataFusion`'s scalar functions whose results their arguments bound, plus `ss58` and
/// `from_ss58`. Excludes functions whose result a numeric or repeated argument sizes (`repeat`,
/// `lpad`, `rpad`, `replace`, `regexp_replace`, `concat_ws`, `array_repeat`, `array_resize`,
/// `array_replace*`, `array_to_string`) or a written type (`arrow_cast`, `arrow_try_cast`), and
/// leaves scalar `range` / `generate_series` to [`series::functions`].
fn bounded_scalars(encode: Arc<ScalarUDF>, decode: Arc<ScalarUDF>) -> Vec<Arc<ScalarUDF>> {
    let mut scalars = math::functions();
    scalars.extend(datetime::functions());
    scalars.extend(encoding::functions());
    for function in datafusion::functions::core::functions() {
        match function.name() {
            "arrow_cast" | "arrow_try_cast" => {}
            _ => scalars.push(function),
        }
    }
    scalars.extend([
        regex::regexp_count(),
        regex::regexp_match(),
        regex::regexp_instr(),
        regex::regexp_like(),
        string::ascii(),
        string::bit_length(),
        string::btrim(),
        string::chr(),
        string::concat(),
        string::ends_with(),
        string::levenshtein(),
        string::lower(),
        string::ltrim(),
        string::octet_length(),
        string::rtrim(),
        string::split_part(),
        string::starts_with(),
        string::to_hex(),
        string::upper(),
        string::uuid(),
        string::contains(),
        unicode::character_length(),
        unicode::find_in_set(),
        unicode::initcap(),
        unicode::left(),
        unicode::reverse(),
        unicode::right(),
        unicode::strpos(),
        unicode::substr(),
        unicode::substr_index(),
        unicode::translate(),
        encode,
        decode,
    ]);
    scalars.extend(bounded_nested_scalars());
    scalars
}

fn bounded_nested_scalars() -> Vec<Arc<ScalarUDF>> {
    vec![
        array_compact::array_compact_udf(),
        datafusion::functions_nested::string::string_to_array_udf(),
        dimension::array_dims_udf(),
        cardinality::cardinality_udf(),
        dimension::array_ndims_udf(),
        concat::array_append_udf(),
        concat::array_prepend_udf(),
        concat::array_concat_udf(),
        except::array_except_udf(),
        extract::array_element_udf(),
        extract::array_pop_back_udf(),
        extract::array_pop_front_udf(),
        extract::array_slice_udf(),
        extract::array_any_value_udf(),
        make_array::make_array_udf(),
        array_has::array_has_udf(),
        array_has::array_has_all_udf(),
        array_has::array_has_any_udf(),
        empty::array_empty_udf(),
        length::array_length_udf(),
        array_normalize::array_normalize_udf(),
        array_add::array_add_udf(),
        array_avg::array_avg_udf(),
        array_product::array_product_udf(),
        array_scale::array_scale_udf(),
        array_subtract::array_subtract_udf(),
        array_sum::array_sum_udf(),
        cosine_distance::cosine_distance_udf(),
        inner_product::inner_product_udf(),
        distance::array_distance_udf(),
        flatten::flatten_udf(),
        min_max::array_max_udf(),
        min_max::array_min_udf(),
        sort::array_sort_udf(),
        reverse::array_reverse_udf(),
        set_ops::array_distinct_udf(),
        set_ops::array_intersect_udf(),
        set_ops::array_union_udf(),
        arrays_zip::arrays_zip_udf(),
        position::array_position_udf(),
        position::array_positions_udf(),
        remove::array_remove_udf(),
        remove::array_remove_all_udf(),
        remove::array_remove_n_udf(),
        map::map_udf(),
        map_entries::map_entries_udf(),
        map_extract::map_extract_udf(),
        map_keys::map_keys_udf(),
        map_values::map_values_udf(),
    ]
}

/// Flight holds the completed cost, so it can send it after the session returns to idle.
#[derive(Default)]
pub(crate) struct Flight {
    #[expect(
        clippy::disallowed_types,
        reason = "one completed value passes from the statement to Flight after the session returns to idle"
    )]
    pub cost: OnceLock<Cost>,
}

enum Parameters<'fields> {
    Bound(Vec<ScalarAndMetadata>),
    Unbound(&'fields mut ParameterFields),
}

/// The relations a statement is prepared over.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Relations {
    /// The relations the statement names.
    Named,
    /// None: the statement is planned over the metadata's declarations alone.
    Declared,
}

impl Session {
    /// A session at the finalized block `at` whose query alone holds a pool of `bytes`, without
    /// spilling. It shares `head`'s tables when `at` is the head `head` holds, and the
    /// declarations of its metadata identity with every head and session that holds them.
    pub fn try_new(head: &Head, at: Finalized, bytes: usize) -> Result<Self, DataFusionError> {
        let declared = head.declared_at(at)?;
        head.served(&declared, Arc::new(Pool::new(bytes)))
    }

    /// The per-statement scope holding actual read totals and the selected pool.
    pub const fn control(&self) -> &Arc<StatementControl> {
        &self.control
    }

    pub(crate) fn flight(&self) -> Option<Arc<Flight>> {
        self.state.config().get_extension::<Flight>()
    }

    pub(crate) fn task_context(&self) -> Arc<TaskContext> {
        if self.information_schema {
            return self.state.task_ctx();
        }
        // reason: planned expressions hold their UDFs. Only information_schema reads registry maps.
        Arc::new(TaskContext::new(
            None,
            String::from(self.state.session_id()),
            self.state.config().clone(),
            HashMap::default(),
            HashMap::default(),
            HashMap::default(),
            HashMap::default(),
            Arc::clone(self.state.runtime_env()),
        ))
    }

    /// Parameters bind by position, starting at `$1`.
    ///
    /// The reader's schema states `shukuzo.status` once as JSON metadata, and its batches share
    /// it. Execute and consume the reader on a blocking thread. Results
    /// are complete only at successful end, and a failure is carried in its
    /// [`wording`](crate::error::wording). The reader and its batches share a caller-owned
    /// copy of the result schema, including nested fields. Array buffers stay shared and retain
    /// their allocation owners after the reader is dropped.
    pub fn execute(
        self,
        sql: &str,
        parameters: Vec<ScalarAndMetadata>,
    ) -> Result<Box<dyn RecordBatchReader + Send>, DataFusionError> {
        let pool = Arc::clone(&self.state.runtime_env().memory_pool);
        let mut reader = Driver::plan(self.stream(sql, parameters))?;
        let admission = MemoryConsumer::new("caller-owned result schema").register(&pool);
        let schema = exported::detach(&reader.stream.schema(), &admission)?;
        drop(admission);
        let fields = Arc::clone(&schema);
        let batches =
            core::iter::from_fn(move || reader.next(core::future::pending())).map(move |batch| {
                batch.and_then(|batch| exported::batch(batch, &fields)).map_err(|error| {
                    ArrowError::ExternalError(Box::from(crate::error::wording(&error)))
                })
            });
        Ok(Box::new(RecordBatchIterator::new(batches, schema)))
    }

    /// Tracks the statement cost for Flight and follows the head unless pinned.
    pub(crate) fn with_flight_options(mut self, at: Option<&BlockId<Block>>) -> Self {
        self.follow_head = at.is_none();
        self.state.config_mut().set_extension(Arc::new(Flight::default()));
        self
    }

    pub(crate) async fn stream(
        self,
        sql: &str,
        parameters: Vec<ScalarAndMetadata>,
    ) -> Result<SendableRecordBatchStream, DataFusionError> {
        let (control, started) = self.start();
        control::contained_future(self.stream_inner(sql, parameters, started))
            .await
            .map_err(|error| pool::refusal(error, &control, started))
    }

    pub(crate) fn schema(
        self,
        sql: &str,
        parameters: Vec<ScalarAndMetadata>,
    ) -> impl Future<Output = Result<exported::SchemaResult, DataFusionError>> {
        self.schemas(sql, Some(parameters))
            .map_ok(|result| result.expect("only an unbound statement can defer its schema").0)
    }

    pub(crate) async fn schemas(
        self,
        sql: &str,
        parameters: Option<Vec<ScalarAndMetadata>>,
    ) -> Result<Option<(exported::SchemaResult, ParameterFields)>, DataFusionError> {
        let (control, started) = self.start();
        control::contained_future(self.schema_inner(sql, parameters))
            .await
            .map_err(move |error| pool::refusal(error, &control, started))
            .map(Result::ok)
    }

    fn start(&self) -> (Arc<StatementControl>, std::time::Instant) {
        #[expect(
            clippy::disallowed_methods,
            reason = "a refusal reports the statement's elapsed time"
        )]
        let started = std::time::Instant::now();
        (Arc::clone(self.control()), started)
    }

    async fn stream_inner(
        mut self,
        sql: &str,
        parameters: Vec<ScalarAndMetadata>,
        started: std::time::Instant,
    ) -> Result<SendableRecordBatchStream, DataFusionError> {
        let (plan, statement) = self
            .prepare_inner(sql, Parameters::Bound(parameters), Relations::Named)
            .await?
            .expect("only an unbound statement can defer planning");
        let inputs = status::read(&statement, &plan)?;
        let field_owners = statement.field_owners();
        // reason: providers hold what they read; status was the statement's last reader.
        drop(statement);
        let context = self.task_context();
        let physical = execution::physical_plan(&self.state, &plan).await?;
        // reason: native information-schema sources do not reserve their output batches.
        let output = MemoryConsumer::new("SQL output").register(context.memory_pool());
        let status = status::value(&self.declared.tables, &inputs);
        let schema = physical.schema();
        let schema = status::attach(&schema, &status);
        let (stream, analyze) = physical.stream(context);
        let fields = if analyze.is_some() { stream.schema() } else { Arc::clone(&schema) };
        let rows = stream.map(move |batch| attach(batch, &output, &fields));
        let flight = self.flight();
        let rows = if let Some(slot) = &flight {
            let mut batches = rows;
            let scope = Arc::clone(self.control());
            let mut pending = Some(Arc::clone(slot));
            // The adapter drops its input before returning None. Measure inside the holder.
            Either::Left(futures::stream::poll_fn(move |cx| {
                let item = core::task::ready!(batches.poll_next_unpin(cx));
                if matches!(item, Some(Err(_))) {
                    pending = None;
                } else if item.is_none()
                    && let Some(completed) = pending.take()
                {
                    let _ = completed.cost.get_or_init(|| Cost::measured(&scope));
                }
                core::task::Poll::Ready(item)
            }))
        } else {
            Either::Right(rows)
        };
        let control = Arc::clone(self.control());
        let rows = match analyze {
            Some(report) => {
                let scope = Arc::clone(&control);
                Either::Left(Box::pin(futures::stream::once(report.analyze(
                    rows,
                    Arc::clone(&schema),
                    move || match flight {
                        Some(slot) => {
                            *slot.cost.get().expect("the child finished before its report")
                        }
                        None => Cost::measured(&scope),
                    },
                ))))
            }
            None => Either::Right(rows),
        };
        let rows =
            rows.map(move |batch| batch.map_err(|error| pool::refusal(error, &control, started)));
        // reason: every output reservation ends before the session can be returned.
        let rows = table::holding(rows, (plan, field_owners, state::Return(Some(self))));
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, control::contained_stream(rows))))
    }

    async fn schema_inner(
        mut self,
        sql: &str,
        parameters: Option<Vec<ScalarAndMetadata>>,
    ) -> Result<Result<(exported::SchemaResult, ParameterFields), state::Return>, DataFusionError>
    {
        let mut fields = ParameterFields::default();
        let mode = match parameters {
            Some(values) => Parameters::Bound(values),
            None => Parameters::Unbound(&mut fields),
        };
        let Some((plan, statement)) = self.prepare_inner(sql, mode, Relations::Declared).await?
        else {
            return Ok(Err(state::Return(Some(self))));
        };
        let schema = if fields.count == 0 {
            execution::physical_plan(&self.state, &plan).await?.schema()
        } else {
            exported::offsets(plan.schema().as_arrow())?
        };
        let result = exported::SchemaResult::new(
            schema,
            statement.field_owners(),
            state::Return(Some(self)),
        );
        Ok(Ok((result, fields)))
    }

    /// Binds the declaration to this statement's publication and follows finality when unpinned.
    fn refresh_head(&mut self, view: &ReadView) -> Result<(), DataFusionError> {
        let current = !self.follow_head
            || view.head().is_some_and(|(_, hash)| hash == self.declared.tables.head.hash());
        if current && self.declared.revision == view.revision() {
            return Ok(());
        }
        let head = if current {
            self.declared.tables.head.clone()
        } else {
            let Some(head) =
                view.finalized(None).map_err(crate::error::external("finalized head"))?
            else {
                return Err(DataFusionError::Plan(String::from(
                    "store has no committed finalized head",
                )));
            };
            head
        };
        let options = &self.state.config_options().catalog;
        let declared =
            declare(view, &self.runtimes, &options.default_catalog, &options.default_schema, head)?;
        self.state.register_catalog_list(Arc::clone(&declared.catalogs));
        self.declared = declared;
        Ok(())
    }

    fn bind_calls(
        &mut self,
        statement: &mut Statement,
        prepared: &tables::Statement,
    ) -> Result<Option<Arc<crate::call::Listing>>, DataFusionError> {
        let mut query = statement;
        // Bound: unwraps one Explain wrapper per pass until reaching the inner statement.
        while let Statement::Explain(explain) = query {
            query = &mut explain.statement;
        }
        let Statement::Statement(ast) = query else { return Ok(None) };
        let mut bindings = crate::call::Bindings::new(
            &self.declared.functions,
            &mut self.state,
            prepared,
            &self.control,
            self.reuse.as_mut().map(state::Reuse::names),
        );
        let listing = if self.information_schema
            && !prepared.declarations_only
            && matches!(
                ast.as_ref(),
                ast::Statement::Query(_) | ast::Statement::ShowFunctions { filter: _ }
            ) {
            Some(bindings.listing())
        } else {
            None
        };
        let missing = ss58::expressions(ast, &mut bindings)?;
        if let Some((owner, member)) = missing {
            return Err(missing_call(prepared, &owner, &member)?);
        }
        Ok(listing)
    }

    async fn prepare_inner(
        &mut self,
        sql: &str,
        input: Parameters<'_>,
        relations: Relations,
    ) -> Result<Option<(LogicalPlan, Arc<tables::Statement>)>, DataFusionError> {
        let view = self.declared.tables.store.read_view();
        self.refresh_head(&view)?;
        self.state.mark_start_execution();
        let mut statement = statement(&self.state, sql, self.declared.tables.head.header().number)?;
        let (values, fields) = match input {
            Parameters::Bound(values) => (values, None),
            Parameters::Unbound(fields) => (Vec::new(), Some(fields)),
        };
        let count = values.len();
        let parameters = ParamValues::List(values);
        let bindings = if fields.is_some() { None } else { Some(&parameters) };
        if !can_plan(&statement, bindings)? {
            return Ok(None);
        }
        let mode = if relations == Relations::Declared || describes(&statement) {
            Relations::Declared
        } else {
            Relations::Named
        };
        let references = self.state.resolve_table_references(&statement)?;
        let catalog = &self.state.config_options().catalog;
        self.information_schema = discovery::requested(&references, &catalog.default_catalog);
        let prepared = Arc::new(tables::Statement::new(
            Arc::clone(&self.declared.tables),
            crate::boundary::loopback(
                view,
                Some(&BlockId::Hash(self.declared.tables.head.hash())),
                self.runtimes.reads.clone(),
            )?,
            parameters,
            &self.state,
            mode,
        ));
        let listing = self.bind_calls(&mut statement, &prepared)?;
        let original_config = self.state.config().clone();
        let mut planning_config = original_config.clone().with_extension(Arc::clone(&prepared));
        if planning_config.information_schema() != self.information_schema {
            planning_config.options_mut().catalog.information_schema = self.information_schema;
        }
        *self.state.config_mut() = planning_config;
        let versions = self
            .state
            .config()
            .get_extension::<planner::VersionPlanner>()
            .expect("each session registers a version planner");
        let bound = versions.bind(Arc::clone(&prepared));
        let planned = planner::plan(&self.state, statement, count).await;
        drop(bound);
        *self.state.config_mut() = original_config;
        let discover =
            if self.information_schema { Some((&self.state, listing.as_ref())) } else { None };
        let (plan, read) = planned?;
        if let Some(fields) = fields {
            let _ = plan.visit(fields)?;
            if fields.count != 0 {
                return Ok(Some((read.bind(plan, None, discover)?, prepared)));
            }
        }
        let plan = read.bind(plan, Some(&prepared.parameters), discover)?;
        let plan = tables::materialize(&self.state, &prepared, plan)?;
        Ok(Some((plan, prepared)))
    }
}

fn missing_call(
    prepared: &tables::Statement,
    owner: &str,
    member: &str,
) -> Result<DataFusionError, DataFusionError> {
    let head = prepared.tables.head.header().number;
    let mut charge = prepared.declaration_charge()?;
    let name = TableReference::partial(owner, member);
    let mut spans = Vec::new();
    for kind in [Kind::Storage, Kind::Api, Kind::View] {
        let rows = crate::storage::Rows::declarations(
            &prepared.client,
            kind,
            owner,
            member,
            head,
            &mut charge,
        )?;
        if kind == Kind::Storage
            && matches!(rows.typed(&(head..=head)).next(), None | Some((_, _, Held::Untyped(None))))
        {
            return Ok(crate::storage::unknown(&name, head));
        }
        for (_, span, held) in rows.typed(&(0..=head)) {
            if matches!(held, Held::Typed { declared: Some(_), retained: _ }) {
                charge.reserve(&mut spans, 1).map_err(crate::error::external("declarations"))?;
                spans.push(span);
            }
        }
    }
    spans.sort_unstable_by_key(|span| *span.start());
    Ok(crate::error::declared::absent(&name, head, None, spans.into_iter()))
}

/// Whether `statement` is `DESCRIBE` or `DESC` of a table or of a statement.
fn describes(statement: &Statement) -> bool {
    matches!(
        statement,
        Statement::Statement(statement) if matches!(statement.as_ref(),
            ast::Statement::ExplainTable { describe_alias: DescribeAlias::Describe | DescribeAlias::Desc, hive_format: _, has_table_keyword: _, table_name: _ }
            | ast::Statement::Explain { describe_alias: DescribeAlias::Describe | DescribeAlias::Desc, analyze: _, verbose: _, query_plan: _, estimate: _, statement: _, format: _, options: _ }
        )
    )
}

/// `batch` with its result schema, charged to `output`.
fn attach(
    batch: Result<RecordBatch, DataFusionError>,
    output: &MemoryReservation,
    fields: &SchemaRef,
) -> Result<RecordBatch, DataFusionError> {
    let batch = batch?;
    output.try_resize(batch.get_array_memory_size())?;
    batch.with_schema(Arc::clone(fields)).map_err(DataFusionError::from)
}

/// The tokens a statement holds, whitespace and comments aside. The parser's recursion limit
/// bounds what it nests, but a chain of binary operators builds a left-associated tree as deep as
/// the chain is long without one recursive call, and planning, optimizing and dropping that tree
/// recurse once per level; this bound keeps every such tree within a planning thread's stack.
pub(crate) const MAX_STATEMENT_TOKENS: u16 = 1024;

/// Bytes a statement may hold. The tokenizer stores every token before any count, so input is
/// bounded first; large values belong in parameters.
pub(crate) fn max_statement_bytes() -> usize {
    64 * usize::from(MAX_STATEMENT_TOKENS)
}

/// Deepest nesting a recursive walk over a statement's tree follows: twice the tokens a statement
/// may hold.
pub(crate) const STATEMENT: Depth = Depth(2 * MAX_STATEMENT_TOKENS);

/// Parses `sql` in the node's dialect, [`SqlDialect`], refusing input over
/// [`max_statement_bytes`] bytes before tokenizing and counting tokens first so a statement with
/// more than [`MAX_STATEMENT_TOKENS`] is refused before any of its tree exists.
pub(crate) fn statement(
    state: &SessionState,
    sql: &str,
    head: u32,
) -> Result<Statement, DataFusionError> {
    if sql.len() > max_statement_bytes() {
        return Err(DataFusionError::External(Box::new(SqlError::StatementTooLong {
            bytes: sql.len(),
        })));
    }
    let dialect = &SqlDialect;
    let mut tokens =
        Tokenizer::new(dialect, sql).tokenize_with_location().map_err(ParserError::from)?;
    let counted =
        tokens.iter().filter(|token| !matches!(token.token, Token::Whitespace(_))).count();
    if counted > usize::from(MAX_STATEMENT_TOKENS) {
        return Err(DataFusionError::External(Box::new(SqlError::TooManyTokens {
            tokens: counted,
        })));
    }
    for token in &mut tokens {
        if let Token::Number(text, _) = &mut token.token {
            positional(text)?;
        }
    }
    let recursion = state.config_options().sql_parser.recursion_limit.get();
    let mut parser = DFParserBuilder::new(tokens)
        .with_dialect(dialect)
        .with_recursion_limit(recursion)
        .build()?;
    let mut statements = match parser.parse_statements() {
        Ok(statements) => statements,
        Err(error) => {
            let index = parser.parser.index();
            let parsed_tokens = parser.parser.into_tokens();
            if let Some(malformed) = malformed_version(&parsed_tokens, index, head) {
                return Err(DataFusionError::External(Box::new(malformed)));
            }
            return Err(parser_error(error, recursion));
        }
    };
    if statements.len() > 1 {
        return Err(DataFusionError::NotImplemented(String::from(
            "The context currently only supports a single SQL statement",
        )));
    }
    let Some(statement) = statements.pop_front() else {
        return Err(DataFusionError::Plan(String::from(
            "No SQL statements were provided in the query string",
        )));
    };
    check_statement_bounds(state, &statement)?;
    Ok(statement)
}

/// Recognizes a parse error immediately after `VERSION AS OF`, using the same parse's tokens.
fn malformed_version(tokens: &[TokenWithSpan], index: usize, head: u32) -> Option<SqlError> {
    let significant: Vec<&Token> = tokens
        .iter()
        .filter(|token| !matches!(token.token, Token::Whitespace(_)))
        .map(|token| &token.token)
        .collect();
    let position = tokens
        .iter()
        .take(index)
        .filter(|token| !matches!(token.token, Token::Whitespace(_)))
        .count();
    let start = if is_version_as_of(significant.get(..position)?) {
        position
    } else if let Some(previous) = position.checked_sub(1)
        && is_version_as_of(significant.get(..previous)?)
        && !matches!(significant.get(previous), Some(Token::Number(_, _) | Token::Placeholder(_)))
    {
        previous
    } else {
        return None;
    };
    let first = significant.get(start)?;
    let written = if matches!(first, Token::Minus | Token::Plus)
        && let Some(Token::Number(digits, _)) = significant.get(start + 1)
    {
        format!("{first}{digits}")
    } else {
        format!("{first}")
    };
    Some(SqlError::MalformedVersion { written, head })
}

fn is_version_as_of(tokens: &[&Token]) -> bool {
    matches!(
        tokens,
        [.., Token::Word(version), Token::Word(as_kw), Token::Word(of_kw)]
            if version.keyword == Keyword::VERSION
                && as_kw.keyword == Keyword::AS
                && of_kw.keyword == Keyword::OF
    )
}

/// A source that needs a parameter's value can only be planned after binding.
fn can_plan(
    statement: &Statement,
    parameters: Option<&ParamValues>,
) -> Result<bool, DataFusionError> {
    let mut current = statement;
    // Bound: unwraps one Explain wrapper per pass until reaching the inner statement.
    while let Statement::Explain(explain) = current {
        current = &explain.statement;
    }
    if let Statement::Statement(ast) = current
        && let ControlFlow::Break(result) =
            ast.visit(&mut FunctionPlaceholders { parameters, inside: 0 })
    {
        return result;
    }
    Ok(true)
}

struct FunctionPlaceholders<'params> {
    parameters: Option<&'params ParamValues>,
    inside: usize,
}

impl FunctionPlaceholders<'_> {
    fn needs_value(&self, table: &ast::TableFactor) -> bool {
        #[expect(
            clippy::wildcard_enum_match_arm,
            reason = "only table arguments and versions need bound values"
        )]
        match table {
            ast::TableFactor::Table {
                name: _,
                alias: _,
                args,
                with_hints: _,
                version,
                with_ordinality: _,
                partitions: _,
                json_path: _,
                sample: _,
                index_hints: _,
            } => args.is_some() || (self.parameters.is_none() && version.is_some()),
            ast::TableFactor::Function {
                lateral: _,
                name: _,
                args: _,
                with_ordinality: _,
                alias: _,
            } => true,
            _ => false,
        }
    }
}

impl Visitor for FunctionPlaceholders<'_> {
    type Break = Result<bool, DataFusionError>;

    fn pre_visit_table_factor(&mut self, table: &ast::TableFactor) -> ControlFlow<Self::Break> {
        if self.needs_value(table) {
            self.inside += 1;
        }
        ControlFlow::Continue(())
    }

    fn post_visit_table_factor(&mut self, table: &ast::TableFactor) -> ControlFlow<Self::Break> {
        if self.needs_value(table) {
            self.inside = self.inside.saturating_sub(1);
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_value(&mut self, value: &ast::ValueWithSpan) -> ControlFlow<Self::Break> {
        if self.inside > 0
            && let ast::Value::Placeholder(id) = &value.value
        {
            let Some(parameters) = self.parameters else { return ControlFlow::Break(Ok(false)) };
            if let Err(error) = parameters.get_placeholders_with_values(id) {
                return ControlFlow::Break(Err(error));
            }
        }
        ControlFlow::Continue(())
    }
}

/// Deepest expression-subquery nesting after expanding each `WITH` name to its body.
/// `DataFusion`'s invariant check validates each expression subquery once from every enclosing
/// level's walk, doubling work per level (`datafusion-expr` 56.0.0
/// `logical_plan/invariants.rs:120-165`, three times per statement in release).
pub(crate) const MAX_SUBQUERY_DEPTH: usize = 8;

fn check_statement_bounds(
    state: &SessionState,
    statement: &Statement,
) -> Result<(), DataFusionError> {
    let mut bounds = StatementBounds {
        normalize: state.config_options().sql_parser.enable_ident_normalization,
        subquery_depth: 0,
        ctes: Vec::new(),
        bodies: vec![BodyBounds { size: 0, max_depth: 0, base_depth: 0 }],
        scopes: Vec::new(),
    };
    let mut current = statement;
    // Bound: unwraps one Explain wrapper per pass until reaching the inner statement.
    let flow = loop {
        match current {
            Statement::Explain(explain) => current = &explain.statement,
            Statement::Statement(ast) => break ast.visit(&mut bounds),
            Statement::CopyTo(copy) => match &copy.source {
                CopyToSource::Query(query) => break query.visit(&mut bounds),
                CopyToSource::Relation(_) => break ControlFlow::Continue(()),
            },
            Statement::CreateExternalTable(create) => {
                break visit_external_table(create, &mut bounds);
            }
            Statement::CreateExternalCatalog(_) | Statement::Reset(_) => {
                break ControlFlow::Continue(());
            }
        }
    };
    if let ControlFlow::Break(error) = flow {
        return Err(error);
    }
    Ok(())
}

fn visit_external_table(
    create: &CreateExternalTable,
    bounds: &mut StatementBounds,
) -> ControlFlow<DataFusionError> {
    check_type_widths(create.columns.iter().map(|column| &column.data_type))?;
    for column in &create.columns {
        column.visit(bounds)?;
    }
    for ordering in &create.order_exprs {
        for item in ordering {
            item.expr.visit(bounds)?;
        }
    }
    ControlFlow::Continue(())
}

struct BodyBounds {
    size: usize,
    max_depth: usize,
    base_depth: usize,
}
const _: () = assert!(size_of::<BodyBounds>() <= 24, "a body bound entry holds three words");

struct QueryScope {
    saved_ctes: usize,
    pending_ctes: Vec<String>,
    cte_name: Option<String>,
}
const _: () = assert!(size_of::<QueryScope>() <= 64, "a query scope stays compact on the stack");

struct StatementBounds {
    normalize: bool,
    subquery_depth: usize,
    ctes: Vec<(String, usize, usize)>,
    bodies: Vec<BodyBounds>,
    scopes: Vec<QueryScope>,
}

impl StatementBounds {
    fn add_size(&mut self, amount: usize) -> ControlFlow<DataFusionError> {
        let body = self.bodies.last_mut().expect("root body stays on stack");
        body.size = body.size.saturating_add(amount);
        if body.size > usize::from(MAX_STATEMENT_TOKENS) {
            return ControlFlow::Break(DataFusionError::External(Box::new(
                SqlError::ExpandedTooLarge,
            )));
        }
        ControlFlow::Continue(())
    }

    fn record_depth(&mut self, extra: usize) -> ControlFlow<DataFusionError> {
        let total = self.subquery_depth.saturating_add(extra);
        if total > MAX_SUBQUERY_DEPTH {
            return ControlFlow::Break(DataFusionError::External(Box::new(
                SqlError::SubqueriesTooDeep,
            )));
        }
        let body = self.bodies.last_mut().expect("root body stays on stack");
        body.max_depth = body.max_depth.max(total - body.base_depth);
        ControlFlow::Continue(())
    }
}

impl Visitor for StatementBounds {
    type Break = DataFusionError;

    fn pre_visit_statement(&mut self, statement: &ast::Statement) -> ControlFlow<Self::Break> {
        if let ast::Statement::Prepare { name: _, data_types, statement: _ } = statement {
            return check_type_widths(data_types);
        }
        if let ast::Statement::CreateTable(create) = statement {
            return check_type_widths(create.columns.iter().map(|column| &column.data_type));
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_query(&mut self, query: &ast::Query) -> ControlFlow<Self::Break> {
        let cte_name = self.scopes.last_mut().and_then(|scope| scope.pending_ctes.pop());
        if cte_name.is_some() {
            self.bodies.push(BodyBounds { size: 0, max_depth: 0, base_depth: self.subquery_depth });
        }
        let normalizer = IdentNormalizer::new(self.normalize);
        let pending_ctes = match &query.with {
            Some(with) => with
                .cte_tables
                .iter()
                .rev()
                .map(|cte| normalizer.normalize(cte.alias.name.clone()))
                .collect(),
            None => Vec::new(),
        };
        self.scopes.push(QueryScope { saved_ctes: self.ctes.len(), pending_ctes, cte_name });
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &ast::Query) -> ControlFlow<Self::Break> {
        let scope = self.scopes.pop().expect("every query scope closes once");
        self.ctes.truncate(scope.saved_ctes);
        if let Some(name) = scope.cte_name {
            let body = self.bodies.pop().expect("every CTE body matches its scope");
            self.ctes.push((name, body.size.max(1), body.max_depth));
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, table: &ast::TableFactor) -> ControlFlow<Self::Break> {
        if let ast::TableFactor::Table {
            name,
            alias: _,
            args: None,
            with_hints: _,
            version: _,
            with_ordinality: _,
            partitions: _,
            json_path: _,
            sample: _,
            index_hints: _,
        } = table
            && let Ok(reference) = datafusion::sql::planner::object_name_to_table_reference(
                name.clone(),
                self.normalize,
            )
        {
            let target = format!("{reference}");
            if let Some(&(_, size, depth)) =
                self.ctes.iter().rev().find(|(cte, _, _)| *cte == target)
            {
                self.record_depth(depth)?;
                return self.add_size(size);
            }
        }
        self.add_size(1)
    }

    fn pre_visit_expr(&mut self, expression: &ast::Expr) -> ControlFlow<Self::Break> {
        if is_expression_subquery(expression) {
            self.subquery_depth += 1;
            self.record_depth(0)?;
        }
        self.add_size(1)?;
        if let ast::Expr::Cast { kind: _, expr: _, data_type, format: _ }
        | ast::Expr::TypedString(TypedString { data_type, value: _, uses_odbc_syntax: _ }) =
            expression
        {
            return check_type_widths([data_type]);
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expression: &ast::Expr) -> ControlFlow<Self::Break> {
        if is_expression_subquery(expression) {
            self.subquery_depth -= 1;
        }
        ControlFlow::Continue(())
    }
}

const fn is_expression_subquery(expression: &ast::Expr) -> bool {
    matches!(
        expression,
        ast::Expr::Subquery(_)
            | ast::Expr::InSubquery { expr: _, subquery: _, negated: _ }
            | ast::Expr::Exists { subquery: _, negated: _ }
    )
}

/// Fixed widths in written types can allocate before any reservation is available.
fn check_type_widths<'types, I: IntoIterator<Item = &'types ast::DataType>>(
    types: I,
) -> ControlFlow<DataFusionError> {
    if let Some(written) = types.into_iter().find(|written| sized(written, STATEMENT)) {
        return ControlFlow::Break(DataFusionError::Plan(format!(
            "the type {written} has a width the statement fixes, which is not served"
        )));
    }
    ControlFlow::Continue(())
}

/// Whether `written` or a type within it has a width the statement writes.
fn sized(written: &ast::DataType, depth: Depth) -> bool {
    let Some(below) = depth.descend() else { return true };
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "this match reads one upstream enum's nesting forms"
    )]
    match written {
        ast::DataType::Array(ArrayElemTypeDef::SquareBracket(_, Some(_))) => true,
        ast::DataType::Array(
            ArrayElemTypeDef::SquareBracket(item, None)
            | ArrayElemTypeDef::AngleBracket(item)
            | ArrayElemTypeDef::Parenthesis(item),
        )
        | ast::DataType::Nullable(item)
        | ast::DataType::LowCardinality(item) => sized(item, below),
        ast::DataType::Map(key, value, _) => sized(key, below) || sized(value, below),
        ast::DataType::Struct(fields, _) => {
            fields.iter().any(|field| sized(&field.field_type, below))
        }
        ast::DataType::Union(fields) => fields.iter().any(|field| sized(&field.field_type, below)),
        _ => false,
    }
}

/// Writes a number literal whose exponent exceeds its fraction digits as the digits it denotes:
/// `1e9` as `1000000000.`, which reads as `Decimal128(10, 0)`. `DataFusion` 56 still parses
/// `1e9` as `Decimal128(1, -9)`, which would give `block / 1e9` a narrower decimal type than
/// `block / 1000000000.` or a bound `Decimal128(10, 0)` parameter.
fn positional(text: &mut String) -> Result<(), DataFusionError> {
    let Some((mantissa, exponent)) = text.split_once(['e', 'E']) else { return Ok(()) };
    if exponent.starts_with('-') {
        return Ok(());
    }
    // The tokenizer leaves only digits after the sign, so an exponent that does not parse is past
    // every precision, as `usize::MAX` is.
    let exponent = exponent.parse::<usize>().unwrap_or(usize::MAX);
    let fraction = mantissa
        .split_once('.')
        .map(|(_, fraction)| fraction.chars().filter(char::is_ascii_digit).count())
        .unwrap_or(0);
    let Some(shift) = exponent.checked_sub(fraction).filter(|shift| *shift > 0) else {
        return Ok(());
    };
    let digits: String =
        mantissa.trim_start_matches(['0', '.', '_']).chars().filter(char::is_ascii_digit).collect();
    let widest = usize::from(arrow::datatypes::DECIMAL256_MAX_PRECISION);
    *text = if digits.is_empty() {
        String::from("0.")
    } else if digits.len().checked_add(shift).is_some_and(|precision| precision <= widest) {
        format!("{digits}{:0<shift$}.", "")
    } else {
        return Err(DataFusionError::NotImplemented(format!(
            "Decimal precision of {text} exceeds the maximum supported precision: {widest}"
        )));
    };
    Ok(())
}

/// Adds the active depth limit to a parser recursion refusal.
fn parser_error(error: DataFusionError, recursion: usize) -> DataFusionError {
    if matches!(error.find_root(), DataFusionError::SQL(source, _)
        if matches!(source.as_ref(), ParserError::RecursionLimitExceeded))
    {
        error.context(format!("SQL parser recursion depth limit {recursion}"))
    } else {
        error
    }
}
