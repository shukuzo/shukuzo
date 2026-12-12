use crate::call::Executor;
use crate::session::control::{PlanningWorker, StatementControl};
use crate::session::dialect::SqlDialect;
use crate::session::pool::Pool;
use crate::session::requirements::EnsureRequirements;
use crate::tables::Tables;
use crate::{arguments, history, ss58, status, table, tables, versions};
use arrow::array::{RecordBatch, RecordBatchIterator, RecordBatchReader};
use arrow::datatypes::{DECIMAL256_MAX_PRECISION, SchemaRef};
use arrow::error::ArrowError;
use datafusion::catalog::MemoryCatalogProvider;
use datafusion::common::config::Dialect;
use datafusion::common::runtime::SpawnedTask;
use datafusion::common::{DataFusionError, ParamValues};
use datafusion::execution::context::{SQLOptions, SessionConfig};
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::{
    GreedyMemoryPool, MemoryConsumer, MemoryPool, MemoryReservation,
};
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::execution::{
    FunctionRegistry as _, SessionState, SessionStateDefaults, TaskContext,
};
use datafusion::logical_expr::planner::ExprPlanner;
use datafusion::logical_expr::{AggregateUDF, LogicalPlan, ScalarUDF};
use datafusion::physical_optimizer::PhysicalOptimizerRule as _;
use datafusion::physical_optimizer::join_selection::JoinSelection;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream};
use datafusion::sql::parser::{DFParserBuilder, Statement};
use datafusion::sql::sqlparser::ast::{self, DescribeAlias};
use datafusion::sql::sqlparser::dialect::dialect_from_str;
use datafusion::sql::sqlparser::parser::ParserError;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};
use futures::StreamExt as _;
use futures::future::Either;

use core::hash::BuildHasherDefault;
use shukuzo_core::block::Block;
use shukuzo_store::finality::Finalized;
use shukuzo_store::{ReadView, Store};
use sp_runtime::generic::BlockId;
use std::collections::HashMap;
use std::hash::DefaultHasher;
use std::sync::{Arc, OnceLock, Weak};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

pub(crate) mod arithmetic;
pub mod control;
mod dialect;
pub(crate) mod discovery;
mod execution;
mod exported;
pub(crate) mod planner;
pub(crate) mod planning;
pub(crate) mod pool;
mod requirements;
mod series;
mod state;
#[cfg(test)]
pub(crate) mod tests;

/// One authenticated declaration head and the `DataFusion` runtime whose pool bounds its query.
///
pub struct Session {
    state: SessionState,
    information_schema: bool,
    tables: Arc<Tables>,
    executor: Option<Arc<Executor>>,
    work: Vec<Arc<OwnedSemaphorePermit>>,
    reuse: Option<state::Reuse>,
    follow_head: bool,
    runtimes: Arc<Runtimes>,
    revision: u64,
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
    executor: Option<Arc<Executor>>,
    planning: Option<Arc<PlanningWorker>>,
    /// The latest finalized head served. It only moves forward, so it holds no older head's.
    latest: parking_lot::Mutex<Option<Arc<Declaration>>>,
    /// The declarations of each metadata identity a head or session holds, shared by every head
    /// under it; an identity none holds is declared again when next used.
    runtimes: Arc<Runtimes>,
}

impl core::fmt::Debug for Head {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Head").field("naming", &self.naming).finish_non_exhaustive()
    }
}

/// Each metadata identity's declarations under one revision of the declaration history, held
/// while a head or session holds them.
#[expect(
    clippy::disallowed_types,
    reason = "declarations are dropped with their last holder, which a head or session holds at its own time"
)]
type Runtimes = parking_lot::Mutex<
    HashMap<
        (Option<[u8; METADATA_HASH_LEN]>, u64),
        Weak<MemoryCatalogProvider>,
        BuildHasherDefault<DefaultHasher>,
    >,
>;

/// The length of a runtime metadata identity, in bytes.
pub(crate) const METADATA_HASH_LEN: usize = 32;

/// A finalized head's tables and the declarations of its metadata.
pub(crate) struct Declaration {
    pub tables: Arc<Tables>,
    pub catalog: Arc<MemoryCatalogProvider>,
    /// The store's catalogue revision before the tables were read: the history and code they
    /// select change only with it.
    pub revision: u64,
}

impl Head {
    pub(crate) const fn catalog(&self) -> &str {
        self.catalog.as_str()
    }

    /// The owner of what sessions over `store` derive per head and per metadata identity.
    #[expect(
        clippy::disallowed_types,
        reason = "all sessions over a head share its runtime services and use their own pools"
    )]
    pub fn new(store: Arc<Store>) -> Self {
        let mut template = template(&store);
        // reason: DataFusion supplies SessionConfig::default for an absent builder configuration.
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
            executor: None,
            planning: None,
            latest: parking_lot::Mutex::default(),
            runtimes: Arc::default(),
        }
    }

    /// Every session declares `runtime_call` and `view_function`, executing through `executor`,
    /// as [`Session::with_executor`] does.
    pub fn with_executor(mut self, executor: Arc<Executor>) -> Self {
        self.executor = Some(executor);
        self
    }

    /// Dispatches planning to the process's bounded pool and configured planning stack.
    pub fn with_planning_worker(mut self, worker: PlanningWorker) -> Self {
        self.planning = Some(Arc::new(worker));
        self
    }

    /// A session at the finalized block `at`, the latest when `None`, whose query alone holds a
    /// pool of `bytes`; `None` when the store has no committed finalized head.
    pub async fn session(
        &self,
        at: Option<&BlockId<Block>>,
        bytes: usize,
    ) -> Result<Option<Session>, DataFusionError> {
        let Some(declared) = self.declared(at, Vec::new()).await? else { return Ok(None) };
        let mut session = self.served(&declared, Arc::new(Pool::new(bytes)), Vec::new())?;
        session.follow_head = at.is_none();
        Ok(Some(session))
    }

    /// A session over `declared` using `pool`, holding `work` until it drops.
    pub(crate) fn served(
        &self,
        declared: &Declaration,
        pool: Arc<dyn MemoryPool>,
        work: Vec<Arc<OwnedSemaphorePermit>>,
    ) -> Result<Session, DataFusionError> {
        let id = format!("{:x}", declared.tables.head.hash());
        let idle =
            Arc::strong_count(&pool) == 1 && Arc::weak_count(&pool) == 0 && pool.is::<Pool>();
        let ready = if idle { self.idle_state.take(&id, &pool.memory_limit()) } else { None };
        let mut state = match ready {
            Some(ready) => ready,
            None => self.build_state(id, pool)?,
        };
        let original = state.config().clone();
        let mut config = original
            .clone()
            .with_extension(StatementControl::new(None))
            .with_extension(Arc::new(Semaphore::new(1)));
        if let Some(worker) = &self.planning {
            config = config.with_extension(Arc::clone(worker));
        }
        *state.config_mut() = config;
        let catalog = Arc::clone(&declared.catalog);
        let _ = state
            .catalog_list()
            .register_catalog(state.config_options().catalog.default_catalog.clone(), catalog);
        let _ = state.register_udf(variant(&declared.tables, &state.runtime_env().memory_pool))?;
        for function in series::functions(&state.runtime_env().memory_pool) {
            let _ = state.register_udf(function)?;
        }
        let session = Session {
            state,
            information_schema: false,
            tables: Arc::clone(&declared.tables),
            executor: None,
            work,
            reuse: if idle { Some(state::Reuse::new(&self.idle_state, original)) } else { None },
            follow_head: false,
            runtimes: Arc::clone(&self.runtimes),
            revision: declared.revision,
        };
        Ok(match &self.executor {
            Some(executor) => session.with_executor(Arc::clone(executor)),
            None => session,
        })
    }

    fn build_state(
        &self,
        id: String,
        pool: Arc<dyn MemoryPool>,
    ) -> Result<SessionState, DataFusionError> {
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
        let mut state = self.template.clone().with_session_id(id).with_runtime_env(runtime).build();
        let calls = Arc::new(planner::Calls::default());
        *state.config_mut() = state.config().clone().with_extension(Arc::clone(&calls));
        state.register_relation_planner(calls)?;
        Ok(state)
    }

    /// The tables and declarations at the finalized block `at`, the latest when `None`. A call
    /// naming the held head, the latest by a non-blocking load of the store's published head,
    /// shares the ones held for it; another head reads them on a blocking thread holding `work`.
    /// `None` when the store has no committed finalized head.
    pub(crate) async fn declared(
        &self,
        at: Option<&BlockId<Block>>,
        work: Vec<Arc<OwnedSemaphorePermit>>,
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
        let at = at.copied();
        if let Some(held) = held {
            return Ok(Some(held));
        }
        let store = Arc::clone(&self.store);
        let runtimes = Arc::clone(&self.runtimes);
        let naming = self.naming.clone();
        let declared = SpawnedTask::spawn_blocking(move || {
            let _work_guard = work;
            let view = store.read_view();
            let Some(head) =
                view.finalized(at.as_ref()).map_err(crate::error::external("finalized head"))?
            else {
                return Ok(None);
            };
            declare(&view, &runtimes, &naming, head).map(Some)
        })
        .join_unwind()
        .await
        .map_err(|error| DataFusionError::ExecutionJoin(Box::new(error)))??;
        if let Some(declared) = &declared {
            self.hold(declared);
        }
        Ok(declared)
    }

    /// The tables and declarations at `head`: the ones held when `head` is the held head, else
    /// read on a blocking thread.
    async fn declared_at(&self, head: Finalized) -> Result<Arc<Declaration>, DataFusionError> {
        if let Some(held) = self.held(|held| held.hash() == head.hash()) {
            return Ok(held);
        }
        let store = Arc::clone(&self.store);
        let runtimes = Arc::clone(&self.runtimes);
        let naming = self.naming.clone();
        let declared = SpawnedTask::spawn_blocking(move || {
            declare(&store.read_view(), &runtimes, &naming, head)
        })
        .join_unwind()
        .await
        .map_err(|error| DataFusionError::ExecutionJoin(Box::new(error)))??;
        self.hold(&declared);
        Ok(declared)
    }

    /// The held head's tables and declarations when `names` selects its head and the store's
    /// catalogue has not changed since they were read.
    fn held(&self, names: impl FnOnce(&Finalized) -> bool) -> Option<Arc<Declaration>> {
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

/// The tables at `head` and the declarations of its metadata identity under the view's
/// declaration history: the ones a head or session holds, else declared once and shared from
/// here.
fn declare(
    view: &ReadView,
    runtimes: &Runtimes,
    naming: &str,
    head: Finalized,
) -> Result<Arc<Declaration>, DataFusionError> {
    let revision = view.revision();
    let tables = Arc::new(Tables::new(view, head)?);
    let declared = (
        tables.code.as_ref().map(|code| code.metadata.identity()),
        view.declarations_revision().map_err(crate::error::external("declarations"))?,
    );
    #[expect(
        clippy::disallowed_types,
        reason = "the entry for a metadata identity expires with the last head or session holding it"
    )]
    let held = runtimes.lock().get(&declared).and_then(Weak::upgrade);
    let catalog = match held {
        Some(catalog) => catalog,
        None => {
            let catalog = Arc::new(tables::declare(naming, &tables, view)?);
            let mut runtimes = runtimes.lock();
            let mut expired: Vec<_> = runtimes
                .iter()
                .filter(|(_, weak)| weak.strong_count() == 0)
                .map(|(key, _)| *key)
                .collect();
            expired.sort_unstable();
            for key in expired {
                let _ = runtimes.remove(&key);
            }
            let _ = runtimes.insert(declared, Arc::downgrade(&catalog));
            catalog
        }
    };
    Ok(Arc::new(Declaration { tables, catalog, revision }))
}

impl core::fmt::Debug for Session {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Session").field("head", &self.tables.head).finish_non_exhaustive()
    }
}

/// The configuration and built-in and `ss58` functions every session over `store` starts from.
pub(crate) fn template(store: &Store) -> SessionStateBuilder {
    let mut config = SessionConfig::new()
        // reason: a statement reads its sources once, in order; a wider plan buys wall time
        // with the same or more CPU and holds a batch per partition.
        .with_target_partitions(1)
        .with_information_schema(false)
        .with_create_default_catalog_and_schema(false);
    config.options_mut().optimizer.prefer_existing_sort = true;
    // reason: in-place sorting keeps the complete sort kernel within the statement's execution slot.
    config.options_mut().execution.sort_in_place_threshold_bytes = usize::MAX;
    // reason: a sort above a union sorts once after the gather, not once per input.
    config.options_mut().optimizer.repartition_sorts = false;
    config.options_mut().sql_parser.parse_float_as_decimal = true;
    config.options_mut().sql_parser.enable_ident_normalization = false;
    let mut aggregates = SessionStateDefaults::default_aggregate_functions();
    if let Some(sum) = aggregates.iter_mut().find(|function| function.name() == "sum") {
        *sum = Arc::new(AggregateUDF::new_from_impl(arithmetic::IntegerSum::new(Arc::clone(sum))));
    }
    let encode = Arc::new(ss58::encode(store.chain().ss58_format()));
    let decode = Arc::new(ss58::decode());
    let comparisons = Arc::new(ss58::Comparisons::new(Arc::clone(&decode)));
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
    let mut state = state
        .with_higher_order_functions(SessionStateDefaults::default_higher_order_functions())
        .with_aggregate_functions(aggregates)
        .with_window_functions(SessionStateDefaults::default_window_functions())
        .with_table_function_list(SessionStateDefaults::default_table_functions())
        .with_optimizer_rule(Arc::new(history::ValuePaths));
    let physical = &mut state.physical_optimizers().get_or_insert_default().rules;
    for rule in physical.iter_mut() {
        if rule.name() == EnsureRequirements.name() {
            *rule = Arc::new(EnsureRequirements);
        }
    }
    // A join's sides are chosen before `table_versions` takes the side the join probes, and
    // before any rule depends on which side that is.
    for rule in core::mem::take(physical) {
        let chooses = rule.name() == JoinSelection::new().name();
        physical.push(rule);
        if chooses {
            physical.push(Arc::new(versions::Bind));
        }
    }
    let analyzer = state.analyzer().get_or_insert_default();
    let mut rules: Vec<Arc<dyn datafusion::optimizer::analyzer::AnalyzerRule + Send + Sync>> =
        Vec::with_capacity(analyzer.rules.len() + 2);
    // Account IN operands must be comparable before native coercion. Checked operators use its
    // resulting types and must reach the optimizer before it simplifies their expressions.
    rules.push(Arc::new(planner::Rewrite::new(comparisons, ss58::Comparisons::needed)));
    rules.append(&mut analyzer.rules);
    rules.push(Arc::new(planner::Rewrite::new(
        Arc::new(arithmetic::Checked),
        arithmetic::Checked::needed,
    )));
    analyzer.rules = rules;
    state
}

/// `DataFusion`'s scalar functions whose results their arguments bound, plus `ss58` and
/// `from_ss58`. Excludes functions whose result a numeric or repeated argument sizes (`repeat`,
/// `lpad`, `rpad`, `replace`, `regexp_replace`, `concat_ws`, `array_repeat`, `array_resize`,
/// `array_replace*`, `array_to_string`) or a written type (`arrow_cast`, `arrow_try_cast`), and
/// leaves scalar `range` / `generate_series` to [`series::functions`].
fn bounded_scalars(encode: Arc<ScalarUDF>, decode: Arc<ScalarUDF>) -> Vec<Arc<ScalarUDF>> {
    use datafusion::functions::{core, datetime, encoding, math, regex, string, unicode};

    let mut scalars = math::functions();
    scalars.extend(datetime::functions());
    scalars.extend(encoding::functions());
    for function in core::functions() {
        match function.name() {
            "arrow_cast" | "arrow_try_cast" => {}
            "with_metadata" => scalars.push(Arc::new(ScalarUDF::new_from_impl(ss58::Metadata(
                core::with_metadata::WithMetadataFunc::new(),
            )))),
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
    use datafusion::functions_nested::{
        array_add, array_avg, array_compact, array_has, array_normalize, array_product,
        array_scale, array_subtract, array_sum, arrays_zip, cardinality, concat, cosine_distance,
        dimension, distance, empty, except, extract, flatten, inner_product, length, make_array,
        map, map_entries, map_extract, map_keys, map_values, min_max, position, remove, reverse,
        set_ops, sort, string,
    };

    vec![
        array_compact::array_compact_udf(),
        string::string_to_array_udf(),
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

/// The relations a statement is prepared over.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Relations {
    /// The relations the statement names.
    Named,
    /// None: the statement is planned over the metadata's declarations alone.
    Declared,
}

impl Session {
    /// Uses the caller's cancellation and serving limits for this statement.
    pub fn with_control(mut self, control: Arc<StatementControl>) -> Self {
        *self.state.config_mut() = self.state.config().clone().with_extension(control);
        self
    }

    /// Uses Flight's SQL string format and retains its memory capacity in execution tasks.
    pub(crate) fn with_flight_options(
        mut self,
        capacity: [Arc<OwnedSemaphorePermit>; 2],
        at: Option<&BlockId<Block>>,
    ) -> Self {
        self.follow_head = at.is_none();
        let mut config = self.state.config().clone().with_extension(Arc::new(capacity));
        config.options_mut().sql_parser.map_string_types_to_utf8view = false;
        *self.state.config_mut() = config;
        self
    }

    fn control(&self) -> Arc<StatementControl> {
        self.state
            .config()
            .get_extension::<StatementControl>()
            .expect("every session carries a statement control")
    }

    async fn planning<
        T: Send + 'static,
        F: FnOnce(Self, String, ParamValues) -> R + Send + 'static,
        R: Future<Output = Result<T, DataFusionError>> + Send + 'static,
    >(
        self,
        sql: &str,
        parameters: ParamValues,
        operation: F,
    ) -> Result<T, DataFusionError> {
        let control = self.control();
        control.check()?;
        let memory =
            MemoryConsumer::new("SQL planning").register(&self.state.runtime_env().memory_pool);
        let sql = String::from(sql);
        if control::on_worker() {
            return operation(self, sql, parameters).await;
        }
        let worker = self.state.config().get_extension::<PlanningWorker>();
        let work = self.work.clone();
        let runtime = tokio::runtime::Handle::current();
        control::run(worker, control, work, memory, move || {
            runtime.block_on(operation(self, sql, parameters))
        })
        .await
    }

    /// A session at the finalized block `at` whose query alone holds a pool of `bytes`, without
    /// spilling. It shares `head`'s tables when `at` is the head `head` holds, and the
    /// declarations of its metadata identity with every head and session that holds them.
    pub async fn new(head: &Head, at: Finalized, bytes: usize) -> Result<Self, DataFusionError> {
        let declared = head.declared_at(at).await?;
        head.served(&declared, Arc::new(Pool::new(bytes)), Vec::new())
    }

    /// Declares `runtime_call` and `view_function`, which execute through `executor`, the executing
    /// node's client executor, at every block whose state that client holds in full.
    pub fn with_executor(mut self, executor: Arc<Executor>) -> Self {
        self.executor = Some(executor);
        self
    }

    pub(crate) fn head(&self) -> &Finalized {
        &self.tables.head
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

    /// The reader's schema states `shukuzo.status` once as JSON metadata, and its batches share
    /// it. Consume this blocking reader on a blocking thread while its Tokio runtime runs. Results
    /// are complete only at successful end, and a failure is carried in its
    /// [`wording`](crate::error::wording). The reader and its batches share a caller-owned
    /// copy of the result schema, including nested fields. Array buffers stay shared and retain
    /// their allocation owners after the reader is dropped.
    pub async fn execute(
        self,
        sql: &str,
        parameters: ParamValues,
    ) -> Result<Box<dyn RecordBatchReader + Send>, DataFusionError> {
        let pool = Arc::clone(&self.state.runtime_env().memory_pool);
        let mut stream = self.stream(sql, parameters).await?;
        let admission = MemoryConsumer::new("caller-owned result schema").register(&pool);
        let schema = exported::detach(&stream.schema(), &admission)?;
        drop(admission);
        let fields = Arc::clone(&schema);
        let runtime = tokio::runtime::Handle::current();
        // reason: Tokio's cooperative budget resets only when a task yields to the runtime, which
        // a blocking read inside an entered runtime never does; spent, it would make every later
        // poll return at once with a wake, and the read would spin without end.
        let batches = core::iter::from_fn(move || {
            let _entered_guard = runtime.enter();
            futures::executor::block_on(tokio::task::unconstrained(stream.next()))
        })
        .map(move |batch| {
            batch.and_then(|batch| exported::batch(batch, &fields)).map_err(|error| {
                ArrowError::ExternalError(Box::from(crate::error::wording(&error)))
            })
        });
        Ok(Box::new(RecordBatchIterator::new(batches, schema)))
    }

    #[expect(
        closure_returning_async_block,
        reason = "`planning` runs the future on a worker and needs it `Send`, which an `AsyncFnOnce` bound cannot state"
    )]
    pub(crate) async fn stream(
        self,
        sql: &str,
        parameters: ParamValues,
    ) -> Result<SendableRecordBatchStream, DataFusionError> {
        self.planning(sql, parameters, |session, sql, parameters| async move {
            session.stream_inner(&sql, parameters).await
        })
        .await
    }

    async fn stream_inner(
        mut self,
        sql: &str,
        parameters: ParamValues,
    ) -> Result<SendableRecordBatchStream, DataFusionError> {
        let (plan, statement) = self.prepare_inner(sql, parameters, Relations::Named).await?;
        let planning = Arc::clone(&statement.control);
        let inputs = status::read(&statement, &plan).await?;
        let field_owners = statement.field_owners();
        // reason: providers hold what they read; status was the statement's last reader.
        drop(statement);
        let context = self.task_context();
        let physical = physical_plan(&mut self.state, &plan, &planning).await?;
        self.work.clear();
        // reason: native information-schema sources do not reserve their output batches.
        let output = MemoryConsumer::new("SQL output").register(context.memory_pool());
        let status = status::value(&self.tables, self.head(), &inputs);
        let schema = physical.schema();
        let schema = status::attach(&schema, &status, self.tables.store.chain().ss58_format());
        // reason: CoalescePartitionsExec starts its partition tasks when execute creates the stream.
        let control = self.control();
        let cancellation = control::Cancellation::new(Arc::clone(&control));
        let stream = execution::stream(physical, context, control);
        let fields = Arc::clone(&schema);
        let rows = stream.map(move |batch| attach(batch, &output, &fields));
        let rows =
            if self.state.config().get_extension::<[Arc<OwnedSemaphorePermit>; 2]>().is_some() {
                let views = MemoryConsumer::new("Flight views")
                    .register(&self.state.runtime_env().memory_pool);
                Either::Left(crate::flight::compact(rows, views))
            } else {
                Either::Right(rows)
            };
        // reason: every output reservation ends before the session can be returned.
        let rows =
            table::holding(rows, (plan, field_owners, (cancellation, state::Return(Some(self)))));
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, control::contained_stream(rows))))
    }

    #[expect(
        closure_returning_async_block,
        reason = "`planning` runs the future on a worker and needs it `Send`, which an `AsyncFnOnce` bound cannot state"
    )]
    pub(crate) async fn schema(
        self,
        sql: &str,
        parameters: ParamValues,
    ) -> Result<exported::SchemaResult, DataFusionError> {
        self.planning(sql, parameters, |mut session, sql, parameters| async move {
            let (plan, statement) =
                session.prepare_inner(&sql, parameters, Relations::Declared).await?;
            let schema =
                physical_plan(&mut session.state, &plan, &statement.control).await?.schema();
            Ok(exported::SchemaResult::new(
                schema,
                statement.field_owners(),
                state::Return(Some(session)),
            ))
        })
        .await
    }

    /// Binds the declaration to this statement's publication and follows finality when unpinned.
    fn refresh_head(&mut self, view: &ReadView) -> Result<(), DataFusionError> {
        let current = !self.follow_head
            || view.head().is_some_and(|(_, hash)| hash == self.tables.head.hash());
        if current && self.revision == view.revision() {
            return Ok(());
        }
        let head = if current {
            self.tables.head.clone()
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
        let declared = declare(view, &self.runtimes, &options.default_schema, head)?;
        let catalog = Arc::clone(&declared.catalog);
        let _ =
            self.state.catalog_list().register_catalog(options.default_catalog.clone(), catalog);
        let _ = self
            .state
            .register_udf(variant(&declared.tables, &self.state.runtime_env().memory_pool))?;
        self.tables = Arc::clone(&declared.tables);
        self.reuse = None;
        self.revision = declared.revision;
        Ok(())
    }

    async fn prepare_inner(
        &mut self,
        sql: &str,
        parameters: ParamValues,
        relations: Relations,
    ) -> Result<(LogicalPlan, Arc<tables::Statement>), DataFusionError> {
        self.control().check()?;
        let view = self.tables.store.read_view();
        self.refresh_head(&view)?;
        let mut statement = statement(&self.state, sql)?;
        let declarations = relations == Relations::Declared || describes(&statement);
        let executor = self.executor.as_ref();
        let (control, mut bindings) = planning::Planning::controlled_statement(
            &statement,
            self.control(),
            Some(arguments::Arguments::new(&self.state, executor, &parameters)),
        )?;
        let mut references = self.state.resolve_table_references(&statement)?;
        let catalog = &self.state.config_options().catalog;
        self.information_schema = discovery::requested(&references, &catalog.default_catalog);
        references.retain(|name| !bindings.versions_only.contains(name));
        if declarations {
            references.retain(|name| needs_declared_relation(name, catalog));
            bindings.calls.retain(|call| {
                !matches!(call.source, arguments::Source::Blocks { name: _, end: _ })
            });
        }
        let tables = Arc::clone(&self.tables);
        let points = if declarations && !bindings.variants.used() {
            tables::Points::Fields
        } else {
            tables::Points::Rows
        };
        // reason: a statement naming no relation or call prepares nothing and reads no store.
        let (prepared, providers) = tables::Statement::new(
            tables,
            view,
            executor,
            &self.state,
            (references, points),
            bindings.calls,
            Arc::clone(&control),
        )?;
        let prepared = Arc::new(prepared);
        if bindings.variants.used() {
            let inputs =
                crate::variant::bind(&mut statement, &prepared, &providers, bindings.variants)?;
            let _ = self.state.register_udf(scoped_variant(&prepared, inputs))?;
        }
        let configured = self.state.config().information_schema();
        if configured != self.information_schema {
            self.state.config_mut().options_mut().catalog.information_schema =
                self.information_schema;
        }
        if let Statement::Statement(statement) = &mut statement {
            ss58::comparisons(statement);
        }
        let plan = planner::statement(
            &mut self.state,
            statement,
            providers,
            bindings.versions_only,
            executor,
        )
        .await;
        if configured != self.information_schema {
            self.state.config_mut().options_mut().catalog.information_schema = configured;
        }
        let discover = if self.information_schema { Some(&self.state) } else { None };
        let plan = discovery::prune(plan?, discover)?;
        let plan = checked_read(plan, &control, &ParamValues::Map(bindings.parameters))?;
        Ok((plan, prepared))
    }
}

fn checked_read(
    plan: LogicalPlan,
    control: &planning::Planning,
    parameters: &ParamValues,
) -> Result<LogicalPlan, DataFusionError> {
    control.check(&plan)?;
    SQLOptions::new()
        .with_allow_ddl(false)
        .with_allow_dml(false)
        .with_allow_statements(false)
        .verify_plan(&plan)?;
    // reason: substitution swaps each placeholder for a literal and may alias the expression
    // holding it, which at most doubles the checked weight; physical_plan checks the optimized
    // plan again.
    plan.replace_params_with_values(parameters)
}

fn needs_declared_relation(
    name: &datafusion::common::TableReference,
    catalog: &datafusion::common::config::CatalogOptions,
) -> bool {
    let local = name.catalog().is_none_or(|name| name == catalog.default_catalog);
    let body = name.table() == "extrinsics"
        && name.schema().is_none_or(|name| name == catalog.default_schema);
    let typed = name
        .schema()
        .is_some_and(|name| name != catalog.default_schema && name != "information_schema");
    local && (body || typed)
}

/// Checks the optimized logical shape before physical planning; `checked_read` has checked `plan`.
async fn physical_plan(
    state: &mut SessionState,
    plan: &LogicalPlan,
    control: &planning::Planning,
) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
    // reason: without the statement's options DataFusion gives each function expression default
    // options of its own, and every comparison of two such expressions renders both in full.
    let options = Arc::clone(state.config_options());
    state.execution_props_mut().config_options = Some(options);
    let optimized = state.optimize(plan)?;
    control.check(&optimized)?;
    let physical = state.query_planner().create_physical_plan(&optimized, state).await?;
    let physical = requirements::preserve_join_lists(physical, state.config_options())?;
    control.authority().check()?;
    Ok(physical)
}

fn scoped_variant(
    statement: &tables::Statement,
    inputs: Vec<crate::variant::Input>,
) -> Arc<ScalarUDF> {
    let mut implementation = variant_impl(&statement.tables, &statement.pool);
    implementation.scope(inputs, Arc::clone(&statement.fields));
    Arc::new(ScalarUDF::new_from_impl(implementation))
}

fn variant(tables: &Tables, pool: &Arc<dyn MemoryPool>) -> Arc<ScalarUDF> {
    Arc::new(ScalarUDF::new_from_impl(variant_impl(tables, pool)))
}

fn variant_impl(tables: &Tables, pool: &Arc<dyn MemoryPool>) -> crate::variant::Variant {
    // reason: a running stream holds the session state, and must not keep the store open.
    let store = Arc::downgrade(&tables.store);
    crate::variant::Variant::new(
        Arc::new(move |identity| {
            let Some(store) = store.upgrade() else {
                return Err(DataFusionError::Execution(String::from(
                    "variant: the store is closed",
                )));
            };
            Ok(store
                .recorded_facts(&identity)
                .map_err(crate::error::external("variant"))?
                .types()
                .clone())
        }),
        Arc::clone(pool),
        *tables.store.hasher(),
    )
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
/// recurse once per level; this bound keeps every such tree within a serving thread's stack.
pub(crate) const MAX_STATEMENT_TOKENS: usize = 1024;

/// Bytes a statement may hold. The tokenizer stores every token before any count, so input is
/// bounded first; large values belong in parameters.
pub(crate) const MAX_STATEMENT_BYTES: usize = 64 * MAX_STATEMENT_TOKENS;

/// Deepest nesting a recursive walk over a statement's tree follows: twice the tokens a statement
/// may hold.
const MAX_NESTING: usize = 2 * MAX_STATEMENT_TOKENS;

/// Remaining nesting budget of a recursive walk over a statement's tree.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Depth {
    remaining: usize,
}

impl Depth {
    /// The budget of a walk that has not descended yet.
    pub(crate) const ROOT: Self = Self::new(MAX_NESTING);

    pub(crate) const fn new(remaining: usize) -> Self {
        Self { remaining }
    }

    /// Spends one level, or `None` when the budget is used up.
    pub(crate) const fn descend(self) -> Option<Self> {
        match self.remaining.checked_sub(1) {
            Some(remaining) => Some(Self { remaining }),
            None => None,
        }
    }
}

/// Parses `sql` as `DataFusion`'s `SessionState::sql_to_statement` does, refusing input over
/// [`MAX_STATEMENT_BYTES`] bytes before tokenizing and counting tokens first so a statement with
/// more than [`MAX_STATEMENT_TOKENS`] is refused before any of its tree exists.
pub(crate) fn statement(state: &SessionState, sql: &str) -> Result<Statement, DataFusionError> {
    if sql.len() > MAX_STATEMENT_BYTES {
        return Err(DataFusionError::ResourcesExhausted(format!(
            "statement is too long: more than {MAX_STATEMENT_BYTES} bytes"
        )));
    }
    let options = &state.config_options().sql_parser;
    let generic = SqlDialect;
    let alternate = if options.dialect == Dialect::Generic {
        None
    } else {
        let Some(dialect) = dialect_from_str(options.dialect) else {
            return Err(DataFusionError::Plan(format!(
                "Unsupported SQL dialect: {}. Available dialects: {}.",
                options.dialect,
                Dialect::available()
            )));
        };
        Some(dialect)
    };
    let dialect = alternate.as_deref().unwrap_or(&generic);
    let mut tokens =
        Tokenizer::new(dialect, sql).tokenize_with_location().map_err(ParserError::from)?;
    let significant =
        tokens.iter_mut().filter(|token| !matches!(token.token, Token::Whitespace(_)));
    for (counted, token) in significant.enumerate() {
        if counted == MAX_STATEMENT_TOKENS {
            return Err(DataFusionError::ResourcesExhausted(format!(
                "statement is too long: more than {MAX_STATEMENT_TOKENS} tokens; branches that read one entry at different blocks are one join, as in `blocks b JOIN table_versions('Pallet.Entry') v ON v.version = b.number`"
            )));
        }
        if let Token::Number(text, _) = &mut token.token {
            positional(text)?;
        }
    }
    let recursion = options.recursion_limit.get();
    let parsed = DFParserBuilder::new(tokens)
        .with_dialect(dialect)
        .with_recursion_limit(recursion)
        .build()?
        .parse_statements();
    let mut statements = parsed.map_err(|error| parser_error(error, recursion))?;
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
    Ok(statement)
}

/// Writes a number literal whose exponent exceeds its fraction digits as the digits it denotes:
/// `1e9` as `1000000000.`, which reads as `Decimal128(10, 0)`. `DataFusion` 55 reads `1e9` as
/// `Decimal128(1, -9)`, and its simplifier overflows on a negative scale (`casts.rs:268`); the
/// `DataFusion` upgrade rechecks that and deletes this rewrite once upstream no longer needs it.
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
    let widest = usize::from(DECIMAL256_MAX_PRECISION);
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
