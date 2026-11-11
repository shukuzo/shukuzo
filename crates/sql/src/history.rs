mod batches;
mod decode;
mod latest;
mod native;
mod projection;
use futures::TryStreamExt as _;

pub(crate) use projection::ValuePaths;

use crate::error::{SqlError, external};
use crate::session::{self, Depth};
use crate::tables::Statement;
use crate::{status, table};
use arrow::array::{AsArray as _, BinaryArray, BooleanArray};
use arrow::compute::SortOptions;
use arrow::datatypes::{DataType, SchemaRef};
use datafusion::catalog::TableProvider;
use datafusion::catalog::view::ViewTable;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode as _, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::datasource::provider_as_source;
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use datafusion::logical_expr::{
    ColumnarValue, Expr, LogicalPlan, LogicalPlanBuilder, Operator, ScalarUDF,
    TableProviderFilterPushDown, TableType, Volatility, create_udf,
};
use datafusion::physical_expr::expressions::{
    BinaryExpr, CaseExpr, Column, InListExpr, IsNotNullExpr, IsNullExpr, Literal, NotExpr,
};
use datafusion::physical_expr::{
    EquivalenceProperties, Partitioning, PhysicalExpr, PhysicalSortExpr, ScalarFunctionExpr,
};
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation, PushedDown,
};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricBuilder, MetricsSet};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::streaming::PartitionStream;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
    SortOrderPushdownResult,
};
use parity_scale_codec::Decode as _;

use datafusion::prelude::{col, lit};

use core::ops::RangeInclusive;
use shukuzo_core::memory::{Budget, Charge, MemoryError};
use shukuzo_core::merkle::Entry;
use shukuzo_store::import::History;
use shukuzo_store::{StoreError, file};
use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;

/// The union of `entry`'s history over `ranges`, none for no range.
pub(crate) fn union(
    statement: &Statement,
    entry: &Entry,
    ranges: impl IntoIterator<Item = RangeInclusive<u32>>,
    fields: &SchemaRef,
) -> Result<Option<LogicalPlan>> {
    table::union(ranges.into_iter().map(|blocks| {
        table(statement, entry.clone(), blocks, Arc::clone(fields))
            .map(|(_, history)| history.logical_plan().clone())
    }))
}

pub(crate) fn table(
    statement: &Statement,
    entry: Entry,
    blocks: RangeInclusive<u32>,
    schema: SchemaRef,
) -> Result<(RangeInclusive<u32>, ViewTable)> {
    let from = *blocks.start();
    let (_, plan) =
        read(statement, entry.clone(), blocks.clone(), from, &Relation::Typed(schema), None)?;
    let table = status::table(statement, plan, Some(BTreeSet::from([entry])), blocks.clone())?;
    Ok((blocks, table))
}

pub(crate) enum Relation {
    /// The key and value columns of the stored rows, which only the tests of the raw source read.
    #[cfg(test)]
    Raw,
    /// The columns of the entry's decoded type.
    Typed(SchemaRef),
    /// Native Index rows selected by this exact value predicate.
    Index(ScalarUDF),
}

/// Reads each key's latest logical version before decoding its declared value.
pub(crate) fn point(
    statement: &Statement,
    entry: Entry,
    block: u32,
    storage: Option<Arc<shukuzo_store::schema::Storage>>,
    prefix: Option<Vec<u8>>,
    allocation: Option<Arc<Charge>>,
    sources: Option<shukuzo_store::availability::Sources>,
) -> Result<LogicalPlan> {
    let keyless = storage.as_ref().is_some_and(|storage| storage.hashers().is_empty());
    let (schema, typed) = point_schema(statement, &entry, block, storage)?;
    // reason: a complete key, or a value without key parts, is one key the store reads at the
    // block, which needs no capture of the entry's history.
    let exact = prefix.is_some() || keyless;
    let (captured, sources) = match (exact, sources) {
        (_, Some(sources)) => (None, Some(sources)),
        (true, None) => (
            None,
            Some(
                statement
                    .tables
                    .store
                    .require_point(&statement.tables.head, &entry, block)
                    .map_err(external("storage"))?,
            ),
        ),
        (false, None) => {
            let captured = statement.captured();
            captured
                .require(&BTreeSet::from([entry.clone()]), block..=block, None)
                .map_err(external("storage"))?;
            (Some(captured), None)
        }
    };
    let prefix = match prefix {
        Some(prefix) => prefix,
        None => match &entry {
            Entry::Main(key) => Vec::from(key.bytes()),
            Entry::Child(_) | Entry::Extrinsics | Entry::Index(_) => Vec::new(),
        },
    };
    let bytes = 3 * size_of::<Input>()
        + size_of::<Charge>()
        + 2 * size_of::<usize>()
        + 2 * HISTORY_TABLE_BYTES;
    let inputs = match &captured {
        Some(captured) => charge(captured, bytes),
        None => query(&statement.pool)?.charge(bytes).map_err(StoreError::from),
    }
    .map_err(external("point"))?;
    let inputs = Arc::new(inputs);
    LogicalPlanBuilder::scan(
        "point",
        provider_as_source(Arc::new(HistoryTable {
            inputs: vec![Input {
                typed,
                read: Read::Point {
                    history: captured,
                    sources: sources.map(Arc::new),
                    entry,
                    block,
                    prefix,
                    exact,
                    provenance: shukuzo_store::availability::Provenance::Reported,
                    _allocation: allocation,
                    _inputs: inputs,
                },
            }],
            index: None,
            schema,
            selection: None,
            pool: Arc::clone(&statement.pool),
        })),
        None,
    )?
    .build()
}

/// The schema of a point read of `entry` at `block` and the typing of its values; `storage`
/// types them when supplied, and the rows are raw otherwise.
fn point_schema(
    statement: &Statement,
    entry: &Entry,
    block: u32,
    storage: Option<Arc<shukuzo_store::schema::Storage>>,
) -> Result<(SchemaRef, Option<Typed>)> {
    let Some(storage) = storage else {
        return Ok((shukuzo_store::schema::raw("key", "value"), None));
    };
    let (state, context) = shukuzo_store::code::state(block);
    let metadata = statement.metadata(state, context)?;
    // The block's own metadata decodes its values; the supplied storage, compatible
    // with it, types the result.
    let Some(own) =
        statement.tables.store.storage(&metadata, entry).map_err(external("history"))?
    else {
        return Err(DataFusionError::Plan(format!(
            "runtime metadata at block {block} does not declare the storage"
        )));
    };
    Ok((
        table::views(&storage.fields()),
        Some(Typed {
            metadata,
            storage: Some(own),
            extrinsics: None,
            prefix: Vec::new(),
            columns: None,
            runs: Arc::from([]),
        }),
    ))
}

pub(crate) fn read(
    statement: &Statement,
    entry: Entry,
    blocks: RangeInclusive<u32>,
    from: u32,
    relation: &Relation,
    point: Option<&Arc<shukuzo_store::schema::Storage>>,
) -> Result<(RangeInclusive<u32>, LogicalPlan)> {
    if matches!(entry, Entry::Index(_)) {
        return index(statement, crate::index::prepare(statement, entry, blocks)?, from, relation);
    }
    let captured = statement.captured();
    let selected = sources(&captured, &entry, blocks.clone(), from)?;
    let view = FileView { history: captured, index: None };
    read_selected(statement, view, entry, blocks, from, relation, point, selected)
}

pub(crate) fn index(
    statement: &Statement,
    complete: shukuzo_store::import::Index,
    from: u32,
    relation: &Relation,
) -> Result<(RangeInclusive<u32>, LogicalPlan)> {
    let captured = complete.history();
    let entry = complete.entry().clone();
    let blocks = complete.blocks();
    let mut allocation = charge(&captured, 4 * HISTORY_TABLE_BYTES).map_err(external("index"))?;
    let mut files = Vec::new();
    for (kind, span) in complete.files() {
        allocation
            .grow(size_of::<Source>() + entry_bytes(&entry)?)
            .map_err(StoreError::from)
            .map_err(external("index"))?;
        files
            .try_reserve_exact(1)
            .map_err(|error| DataFusionError::ResourcesExhausted(format!("{error}")))?;
        files.push(Source { kind: kind.clone(), blocks: span });
    }
    let selected =
        select_sources(&entry, blocks.clone(), from, files, Vec::new(), Arc::new(allocation), None);
    let view = FileView { history: captured, index: Some(Arc::new(complete)) };
    read_selected(statement, view, entry, blocks, from, relation, None, selected)
}

#[expect(
    clippy::too_many_arguments,
    reason = "the prepared relation receives its captured source owner and exact selected source recipe"
)]
fn read_selected(
    statement: &Statement,
    view: FileView,
    entry: Entry,
    blocks: RangeInclusive<u32>,
    from: u32,
    relation: &Relation,
    point: Option<&Arc<shukuzo_store::schema::Storage>>,
    selected: Inputs,
) -> Result<(RangeInclusive<u32>, LogicalPlan)> {
    let schema = match relation {
        #[cfg(test)]
        Relation::Raw => shukuzo_store::schema::raw("key", "value"),
        Relation::Typed(fields) => table::views(fields),
        Relation::Index(_) => table::views(&shukuzo_store::schema::raw("suffix", "value")),
    };
    let Inputs { files, occurrences: occurring, open, absent, allocation } = selected;
    let typed = typed(statement, &entry, &blocks, relation, point)?;
    if !absent.is_empty() {
        let recipes = recipes(files, &entry, &blocks, open);
        let plan = LogicalPlanBuilder::scan(
            "history",
            provider_as_source(Arc::new(HistoryTable {
                inputs: vec![Input {
                    typed,
                    read: Read::Latest {
                        history: view.history,
                        entry,
                        blocks: 0..=*blocks.end(),
                        sources: recipes,
                        absent,
                        _allocation: allocation,
                    },
                }],
                index: None,
                schema,
                selection: None,
                pool: Arc::clone(&statement.pool),
            })),
            None,
        )?
        .filter(col("block").gt_eq(lit(from)))?
        .build()?;
        return Ok((blocks, plan));
    }
    let count =
        files.iter().map(|(group, _)| group.len()).sum::<usize>() + usize::from(open.is_some());
    let mut main = Vec::with_capacity(count);
    for (group, begin) in files {
        append(&view, &blocks, typed.as_ref(), &allocation, group, begin, &mut main);
    }
    // reason: the store's files end before the open blocks, which one open read serves.
    if let Some(first) = open {
        main.push(Input {
            typed: typed.clone(),
            read: Read::File {
                view: view.clone(),
                kind: file::Storage::Changes(entry.clone()),
                blocks: first..=*blocks.end(),
                _allocation: Some(Arc::clone(&allocation)),
            },
        });
    }
    let mut plans = Vec::new();
    if !main.is_empty() {
        plans.push(scan(statement, relation, &schema, main)?);
    }
    if let Some((group, block)) = occurring {
        let mut inputs = Vec::with_capacity(group.len());
        append(&view, &blocks, typed.as_ref(), &allocation, group, block, &mut inputs);
        plans.push(occurrences(statement, relation, &schema, inputs, block)?);
    }
    let Some(plan) = table::union(plans.into_iter().map(Ok))? else {
        return Ok((blocks, table::empty(schema)?));
    };
    Ok((blocks, plan))
}

/// The typed decoding of a read of `entry` over `blocks`, when `relation` is typed.
fn typed(
    statement: &Statement,
    entry: &Entry,
    blocks: &RangeInclusive<u32>,
    relation: &Relation,
    point: Option<&Arc<shukuzo_store::schema::Storage>>,
) -> Result<Option<Typed>> {
    if !matches!(relation, Relation::Typed(_)) || matches!(entry, Entry::Index(_)) {
        return Ok(None);
    }
    let (state, context) = shukuzo_store::code::state(*blocks.end());
    let metadata = statement.metadata(state, context)?;
    let Declaration { storage, extrinsics } = declared(statement, entry, point, &metadata)?;
    // Each row decodes under the metadata of the code that typed its block, one decode per
    // run of rows under one metadata; a point read is one block.
    let mut runs: Vec<Run> = Vec::new();
    let preparation = if point.is_none() { Some(statement.preparation()?) } else { None };
    let typed_runs = preparation
        .as_ref()
        .map(|preparation| preparation.entry(entry, blocks.clone()))
        .transpose()
        .map_err(external("history"))?;
    for (run, run_state, run_context) in typed_runs.into_iter().flatten() {
        let run_metadata = statement.metadata(run_state, run_context)?;
        match runs.last_mut() {
            Some(last) if last.metadata.identity() == run_metadata.identity() => {
                last.blocks = *last.blocks.start()..=*run.end();
            }
            Some(_) | None => {
                let Declaration { storage: run_storage, extrinsics: run_extrinsics } =
                    declared(statement, entry, point, &run_metadata)?;
                runs.push(Run {
                    blocks: run,
                    metadata: run_metadata,
                    storage: run_storage,
                    extrinsics: run_extrinsics,
                });
            }
        }
    }
    if runs.len() == 1 {
        runs.clear();
    }
    Ok(Some(Typed {
        metadata,
        storage,
        extrinsics,
        prefix: Vec::new(),
        columns: None,
        runs: Arc::from(runs),
    }))
}

/// The files of each group over `blocks`, each from the first block its group contributes, then
/// the open blocks of `entry`.
fn recipes(
    files: Vec<(Vec<Source>, u32)>,
    entry: &Entry,
    blocks: &RangeInclusive<u32>,
    open: Option<u32>,
) -> Vec<(file::Storage, RangeInclusive<u32>)> {
    let mut recipes = Vec::new();
    for (group, begin) in files {
        for source in group {
            recipes.push((
                source.kind,
                begin.max(*source.blocks.start())..=(*blocks.end()).min(*source.blocks.end()),
            ));
        }
    }
    if let Some(first) = open {
        recipes.push((file::Storage::Changes(entry.clone()), first..=*blocks.end()));
    }
    recipes
}

/// The rows of `inputs`, the changes file of an index's snapshot block, that are not members of
/// the snapshot.
fn occurrences(
    statement: &Statement,
    relation: &Relation,
    schema: &SchemaRef,
    inputs: Vec<Input>,
    block: u32,
) -> Result<LogicalPlan> {
    // reason: the snapshot holds the storage membership at its block; of the rows the changes
    // file writes there, only body and event occurrences are not members.
    let (state, context) = shukuzo_store::code::state(block);
    let metadata = statement.metadata(state, context)?;
    let members: Vec<Entry> =
        [Some(&Entry::Extrinsics), metadata.events()].into_iter().flatten().cloned().collect();
    let plan = scan(statement, relation, schema, inputs)?;
    let key = Arc::clone(plan.schema().field(0));
    let occurrence = create_udf(
        "occurrence",
        vec![key.data_type().clone()],
        DataType::Boolean,
        Volatility::Immutable,
        Arc::new(move |arguments| {
            let arrays = ColumnarValue::values_to_arrays(arguments)?;
            let [keys] = arrays.as_slice() else {
                return Err(DataFusionError::Internal(String::from(
                    "occurrence takes one argument",
                )));
            };
            let suffixes = arrow::compute::cast(keys, &DataType::Binary)?;
            let flags = occurrence_flags(suffixes.as_binary::<i32>(), &members)?;
            Ok(ColumnarValue::Array(Arc::new(flags)))
        }),
    );
    LogicalPlanBuilder::from(plan)
        .filter(col("block").gt(lit(block)).or(occurrence.call(vec![col(key.name())])))?
        .build()
}

/// The storage and the extrinsic table a runtime metadata declares for an entry.
struct Declaration {
    storage: Option<Arc<shukuzo_store::schema::Storage>>,
    extrinsics: Option<Arc<shukuzo_core::extrinsic::table::Table>>,
}

/// The typed storage and extrinsic table that `metadata` declares for `entry`; `point` is the
/// storage a point read supplies in place of the declared one.
fn declared(
    statement: &Statement,
    entry: &Entry,
    point: Option<&Arc<shukuzo_store::schema::Storage>>,
    metadata: &shukuzo_store::runtime::Metadata,
) -> Result<Declaration> {
    let storage = match entry {
        Entry::Main(_) => match point {
            Some(storage) => Some(Arc::clone(storage)),
            None => statement.tables.store.storage(metadata, entry).map_err(external("history"))?,
        },
        Entry::Child(_) | Entry::Extrinsics | Entry::Index(_) => None,
    };
    let extrinsics = if matches!(entry, Entry::Extrinsics) {
        statement.tables.store.extrinsic_table(metadata).map_err(external("history"))?
    } else {
        None
    };
    Ok(Declaration { storage, extrinsics })
}

/// Adds to `inputs` a read of each of `files`, in order, from `from` within `blocks`.
fn append(
    view: &FileView,
    blocks: &RangeInclusive<u32>,
    typed: Option<&Typed>,
    allocation: &Arc<Charge>,
    mut files: Vec<Source>,
    from: u32,
    inputs: &mut Vec<Input>,
) {
    files.sort_unstable_by(|left, right| {
        (&left.kind, left.blocks.start()).cmp(&(&right.kind, right.blocks.start()))
    });
    for source in files {
        inputs.push(Input {
            typed: typed.cloned(),
            read: Read::File {
                view: view.clone(),
                kind: source.kind,
                blocks: from.max(*source.blocks.start())
                    ..=(*blocks.end()).min(*source.blocks.end()),
                _allocation: Some(Arc::clone(allocation)),
            },
        });
    }
}

/// A scan of `inputs` under `schema`, as `relation` selects the rows.
fn scan(
    statement: &Statement,
    relation: &Relation,
    schema: &SchemaRef,
    inputs: Vec<Input>,
) -> Result<LogicalPlan> {
    let source = Arc::new(HistoryTable {
        inputs,
        index: match relation {
            Relation::Index(predicate) => Some(predicate.clone()),
            Relation::Typed(_) => None,
            #[cfg(test)]
            Relation::Raw => None,
        },
        schema: Arc::clone(schema),
        selection: None,
        pool: Arc::clone(&statement.pool),
    });
    LogicalPlanBuilder::scan("history", provider_as_source(source), None)?.build()
}

/// Whether each index change of `suffixes` names an entry of `occurring`.
fn occurrence_flags(suffixes: &BinaryArray, occurring: &[Entry]) -> Result<BooleanArray> {
    let mut flags = Vec::new();
    for suffix in suffixes {
        let Some(suffix) = suffix else {
            return Err(DataFusionError::Execution(String::from("an index change has no key")));
        };
        let (_, entry) =
            <(Vec<u8>, Entry)>::decode(&mut &suffix[..]).map_err(external("history"))?;
        flags.push(Some(occurring.contains(&entry)));
    }
    Ok(BooleanArray::from(flags))
}

/// A logical source remains valid while physical files are replaced.
pub(crate) struct Source {
    pub kind: file::Storage,
    pub blocks: RangeInclusive<u32>,
}

/// One entry's imported inputs over `blocks`, selected once for relational plans and native folds.
pub(crate) struct Inputs {
    /// Snapshot then changes files, each group with the first block it contributes.
    pub files: Vec<(Vec<Source>, u32)>,
    /// An index's changes file containing its snapshot's block, read from that block, where it
    /// adds only the block's body and event occurrences, which the snapshot does not hold.
    pub occurrences: Option<(Vec<Source>, u32)>,
    /// The first committed open block the range reads, when the overlay reaches it.
    pub open: Option<u32>,
    /// Blocks at which the inventory proves the entry empty after it was not.
    pub absent: Vec<u32>,
    pub allocation: Arc<Charge>,
}

fn entry_bytes(entry: &Entry) -> Result<usize> {
    Ok(match entry {
        Entry::Main(shukuzo_core::merkle::Key::Short(key)) | Entry::Child(key) => key.len(),
        Entry::Index(path) => {
            let Some(mut bytes) = path.segments.len().checked_mul(size_of::<String>()) else {
                return Err(external("history")(SqlError::SizeOverflow));
            };
            for segment in &path.segments {
                let Some(total) = bytes.checked_add(segment.len()) else {
                    return Err(external("history")(SqlError::SizeOverflow));
                };
                bytes = total;
            }
            bytes
        }
        Entry::Main(
            shukuzo_core::merkle::Key::Prefix(_) | shukuzo_core::merkle::Key::ChildRoots,
        )
        | Entry::Extrinsics => 0,
    })
}

pub(crate) fn sources(
    captured: &History,
    entry: &Entry,
    blocks: RangeInclusive<u32>,
    from: u32,
) -> Result<Inputs> {
    let required = if from == 0
        && !matches!(entry, Entry::Extrinsics)
        && let Some(open) = captured.open_blocks()
        && let Some(first) = captured.first()
        && open.start() <= blocks.end()
    {
        // reason: the open rows apply over the flat state, read from the first history point's
        // snapshots once a read starts there.
        let base = open.start().saturating_sub(1).max(first);
        (*blocks.start()).min(base)..=*blocks.end()
    } else {
        blocks.clone()
    };
    let plan_bytes = size_of::<Charge>() + 2 * size_of::<usize>() + 4 * HISTORY_TABLE_BYTES;
    let mut allocation = charge(captured, plan_bytes).map_err(external("history"))?;
    let entry_bytes = entry_bytes(entry)?;
    let Some(grown) =
        entry_bytes.checked_mul(3).and_then(|bytes| bytes.checked_add(3 * size_of::<Input>()))
    else {
        return Err(external("history")(SqlError::SizeOverflow));
    };
    allocation.grow(grown).map_err(StoreError::from).map_err(external("history"))?;
    let mut files = Vec::new();
    captured
        .scan_sources(entry, required.clone(), |kind, span| {
            // Source partitions and three recipe copies coexist through execution.
            let Some(copies) = entry_bytes.checked_mul(4).and_then(|bytes| {
                bytes.checked_add(6 * size_of::<Source>() + 3 * size_of::<Input>())
            }) else {
                return Err(StoreError::SizeOverflow);
            };
            allocation.grow(copies)?;
            let Ok(()) = files.try_reserve_exact(1) else { return Err(StoreError::OutOfMemory) };
            files.push(Source { kind: kind.clone(), blocks: span });
            Ok(())
        })
        .map_err(external("history"))?;
    let empty = if files.is_empty() {
        Vec::new()
    } else {
        captured.empty_points(entry, &required, &mut allocation).map_err(external("history"))?
    };
    let allocation = Arc::new(allocation);
    Ok(select_sources(entry, blocks, from, files, empty, allocation, captured.open_blocks()))
}

fn select_sources(
    entry: &Entry,
    blocks: RangeInclusive<u32>,
    from: u32,
    files: Vec<Source>,
    absent: Vec<u32>,
    allocation: Arc<Charge>,
    open: Option<RangeInclusive<u32>>,
) -> Inputs {
    #[expect(
        clippy::disallowed_methods,
        reason = "without a snapshot no change precedes one, and `first` alone bounds the changes"
    )]
    let after = if matches!(entry, Entry::Extrinsics) {
        0
    } else {
        files
            .iter()
            .find(|source| matches!(&source.kind, file::Storage::Snapshot(_)))
            .map_or(0, |file| u64::from(*file.blocks.start()) + 1)
    };
    let first = if absent.is_empty() { from } else { 0 };
    let (mut snapshot, changes): (Vec<_>, Vec<_>) =
        files.into_iter().partition(|source| matches!(&source.kind, file::Storage::Snapshot(_)));
    snapshot.retain(|file| *file.blocks.end() >= first);
    let block = snapshot
        .first()
        .filter(|_| matches!(entry, Entry::Index(_)))
        .map(|file| *file.blocks.start());
    let (occurrences, mut changes): (Vec<_>, Vec<_>) = changes
        .into_iter()
        .partition(|file| block.is_some_and(|block| file.blocks.contains(&block)));
    // reason: changes after the snapshot are read only where the blocks reach past it.
    let start = after.max(u64::from(first));
    changes
        .retain(|file| u64::from(*file.blocks.end()) >= start && start <= u64::from(*blocks.end()));
    let occurrences = block.filter(|_| !occurrences.is_empty()).map(|block| (occurrences, block));
    let groups = [(snapshot, u64::from(first)), (changes, start)]
        .into_iter()
        .filter(|(group, _)| !group.is_empty())
        // reason: a kept file's range is u32, so a nonempty list starts at most at its end.
        .map(|(group, begin)| (group, u32::try_from(begin).expect("start within a file")))
        .collect();
    let open = open
        .filter(|open| open.start() <= blocks.end() && start <= u64::from(*blocks.end()))
        // reason: the filter keeps `start` at most the end block, which is a u32.
        .map(|open| {
            u32::try_from(start).expect("start is within the block range").max(*open.start())
        });
    Inputs { files: groups, occurrences, open, absent, allocation }
}

/// The prefix of the index members a statement fixes, with the reservation that holds it.
type IndexPrefix = Arc<(Vec<u8>, MemoryReservation)>;

const HISTORY_TABLE_BYTES: usize = size_of::<HistoryTable>() + 2 * size_of::<usize>();

/// The reservation that holds the value paths a statement reads, and the programs that decode them.
#[derive(Clone)]
struct Selection {
    _memory: Arc<MemoryReservation>,
    programs: Programs,
}

#[derive(Clone)]
struct HistoryTable {
    inputs: Vec<Input>,
    index: Option<ScalarUDF>,
    schema: SchemaRef,
    /// The `value` paths the statement reads, which `schema` declares; none decodes the whole value.
    selection: Option<Selection>,
    /// The statement's pool, which admits the narrowed schema of a selection.
    pool: Arc<dyn MemoryPool>,
}

/// One read of a scan, and the metadata that types its values where they are typed.
#[derive(Clone)]
struct Input {
    typed: Option<Typed>,
    read: Read,
}

/// The history capture or the exact Index files prepared from it.
#[derive(Clone)]
struct FileView {
    history: Arc<History>,
    index: Option<Arc<shukuzo_store::import::Index>>,
}

#[derive(Clone)]
enum Read {
    Latest {
        history: Arc<History>,
        entry: Entry,
        blocks: RangeInclusive<u32>,
        sources: Vec<(file::Storage, RangeInclusive<u32>)>,
        /// Blocks at which the inventory proves the entry empty after it was not.
        absent: Vec<u32>,
        _allocation: Arc<Charge>,
    },
    Point {
        /// The statement's capture, which a scan of the entry's keys reads; none where the input
        /// reads one complete key, which the store reads as a client reads one value.
        history: Option<Arc<History>>,
        /// The store's proof that it keeps the entry at the block and its read of one key there,
        /// where planning read one key.
        sources: Option<Arc<shukuzo_store::availability::Sources>>,
        entry: Entry,
        block: u32,
        prefix: Vec<u8>,
        exact: bool,
        /// Whether the statement selects `block`, whose write a flat row derives.
        provenance: shukuzo_store::availability::Provenance,
        _allocation: Option<Arc<Charge>>,
        _inputs: Arc<Charge>,
    },
    File {
        view: FileView,
        kind: file::Storage,
        blocks: RangeInclusive<u32>,
        _allocation: Option<Arc<Charge>>,
    },
}

const _: () = assert!(size_of::<Input>() <= 512, "an input is copied into every plan of a scan");

#[derive(Clone)]
struct Typed {
    metadata: shukuzo_store::runtime::Metadata,
    /// The declared storage of a storage read, which encodes its key prefix.
    storage: Option<Arc<shukuzo_store::schema::Storage>>,
    extrinsics: Option<Arc<shukuzo_core::extrinsic::table::Table>>,
    /// The key suffix prefix that equalities on leading key parts fix.
    prefix: Vec<u8>,
    /// The selected fields; none selected counts rows without decoding.
    columns: Option<Arc<[usize]>>,
    /// The range's code runs in block order where it holds more than one metadata.
    runs: Arc<[Run]>,
}

/// One run of blocks typed by one metadata, with what that metadata declares for the entry.
#[derive(Clone)]
struct Run {
    blocks: RangeInclusive<u32>,
    metadata: shukuzo_store::runtime::Metadata,
    storage: Option<Arc<shukuzo_store::schema::Storage>>,
    extrinsics: Option<Arc<shukuzo_core::extrinsic::table::Table>>,
}

impl fmt::Debug for HistoryTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HistoryTable").finish_non_exhaustive()
    }
}

#[tonic::async_trait]
impl TableProvider for HistoryTable {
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
        Ok(filters.iter().map(|filter| self.pushdown(filter)).collect())
    }

    async fn scan(
        &self,
        state: &dyn datafusion::catalog::Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let decoded = self.inputs.iter().all(declares_value);
        let schema = match projection.filter(|_| decoded) {
            Some(columns) => Arc::new(self.schema.project(columns)?),
            None => Arc::clone(&self.schema),
        };
        let selection = projection.filter(|_| !decoded);
        let projection_memory = projection::memory(projection, &state.runtime_env().memory_pool)?;
        let typed_columns: Option<Arc<[usize]>> =
            projection.filter(|_| decoded).map(|columns| Arc::from(columns.as_slice()));
        let mut inputs = Vec::with_capacity(self.inputs.len());
        for input in self.inputs.iter() {
            let prepared =
                self.prepared(input.clone(), projection, filters, typed_columns.as_ref())?;
            inputs.extend(prepared);
        }
        if inputs.is_empty() {
            let empty_schema = match projection {
                Some(columns) => Arc::new(self.schema.project(columns)?),
                None => Arc::clone(&self.schema),
            };
            return Ok(Arc::new(EmptyExec::new(empty_schema)));
        }
        #[expect(
            clippy::disallowed_methods,
            reason = "inputs that start at the same block keep the order their sources were selected in"
        )]
        inputs.sort_by_key(|input| input.blocks().map(|blocks| *blocks.start()));
        let source = Arc::new(Self {
            inputs,
            index: self.index.clone(),
            schema,
            selection: self.selection.clone(),
            pool: Arc::clone(&self.pool),
        });
        let properties = source.properties();
        let mut plan: Arc<dyn ExecutionPlan> = Arc::new(Scan {
            source,
            projection_memory,
            prefix: self.index_prefix(filters, state)?,
            properties,
            metrics: ExecutionPlanMetricsSet::new(),
            fetch: limit,
            exclude_empty: filters.iter().any(present_index) && self.drops_absent(),
            reverse: shukuzo_store::import::Direction::Forward,
            pruning: Vec::new(),
        });
        if let Some(projected) = selection {
            let mut expressions = Vec::with_capacity(projected.len());
            for &column in projected {
                let name = self.schema.field(column).name();
                let expression: Arc<dyn PhysicalExpr> = Arc::new(Column::new(name, column));
                expressions.push((expression, name.clone()));
            }
            plan = Arc::new(ProjectionExec::try_new(expressions, plan)?);
        }
        Ok(plan)
    }
}

impl HistoryTable {
    /// `input` read under `projection` and `filters`; none when its blocks are all excluded.
    fn prepared(
        &self,
        mut input: Input,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        typed_columns: Option<&Arc<[usize]>>,
    ) -> Result<Option<Input>> {
        self.provenance(&mut input, projection);
        if let Some(typed) = &mut input.typed {
            select(typed, filters, typed_columns)?;
        }
        if let Input {
            typed: Some(typed),
            read:
                Read::Point {
                    entry: Entry::Main(key),
                    prefix,
                    exact: false,
                    history: _,
                    sources: _,
                    block: _,
                    provenance: _,
                    _allocation: _,
                    _inputs: _,
                },
        } = &mut input
        {
            *prefix = [key.bytes(), typed.prefix.as_slice()].concat();
        }
        if let Input {
            typed: Some(typed),
            read:
                Read::Point {
                    exact,
                    history: _,
                    sources: _,
                    entry: _,
                    block: _,
                    prefix: _,
                    provenance: _,
                    _allocation: _,
                    _inputs: _,
                },
        } = &mut input
            && let Some(storage) = &typed.storage
        {
            let fixed: BTreeSet<_> = filters
                .iter()
                .filter_map(|filter| crate::storage::key_part(storage, filter))
                .map(|(root, _)| root)
                .collect();
            *exact |= fixed.len() == storage.hashers().len();
        }
        Ok(if !emptied(&mut input, filters) { Some(input) } else { None })
    }

    /// Sets the provenance a point read reports: only a statement reading `block` needs a flat
    /// row's write, which the held files' version metadata name.
    fn provenance(&self, input: &mut Input, projection: Option<&Vec<usize>>) {
        if let Read::Point {
            provenance,
            history: _,
            sources: _,
            entry: _,
            block: _,
            prefix: _,
            exact: _,
            _allocation: _,
            _inputs: _,
        } = &mut input.read
        {
            *provenance = match (projection, self.schema.index_of("block")) {
                (Some(columns), Ok(index)) if columns.contains(&index) => {
                    shukuzo_store::availability::Provenance::Reported
                }
                (None, Ok(_)) => shukuzo_store::availability::Provenance::Reported,
                _ => shukuzo_store::availability::Provenance::Applied,
            };
        }
    }

    /// The prefix of the index members that `filters` fix, held in the pool of `state`.
    fn index_prefix(
        &self,
        filters: &[Expr],
        state: &dyn datafusion::catalog::Session,
    ) -> Result<Option<IndexPrefix>> {
        let Some(prefix) = self.index.as_ref().and_then(|predicate| {
            filters.iter().find_map(|filter| crate::index::prefix(filter, predicate))
        }) else {
            return Ok(None);
        };
        let memory =
            MemoryConsumer::new("index member prefix").register(&state.runtime_env().memory_pool);
        memory.try_grow(prefix.len())?;
        Ok(Some(Arc::new((Vec::from(prefix), memory))))
    }

    /// Whether the source answers `filter` exactly: a block number over file inputs, or the
    /// presence of an element index where absent rows are dropped.
    fn pushdown(&self, filter: &Expr) -> TableProviderFilterPushDown {
        let files_only = self.inputs.iter().all(|input| {
            matches!(input.read, Read::File { view: _, kind: _, blocks: _, _allocation: _ })
        });
        let by_block = files_only && crate::block::exact_number_filter(filter, "block");
        if by_block || self.drops_absent() && present_index(filter) {
            TableProviderFilterPushDown::Exact
        } else {
            TableProviderFilterPushDown::Inexact
        }
    }

    fn extrinsics(&self) -> bool {
        self.inputs.iter().all(|input| {
            matches!(
                input.read,
                Read::File {
                    kind: file::Storage::Changes(Entry::Extrinsics)
                        | file::Storage::Snapshot(Entry::Extrinsics),
                    view: _,
                    blocks: _,
                    _allocation: _
                }
            )
        })
    }

    /// Whether the source can drop the rows without an element index: a body file's empty-body
    /// marker, or an indexed entry's empty or deleted vector.
    fn drops_absent(&self) -> bool {
        self.extrinsics()
            || self.schema.index_of("index").is_ok()
                && self.inputs.iter().all(|input| {
                    matches!(
                        input,
                        Input {
                            typed: Some(Typed {
                                storage: Some(_),
                                metadata: _,
                                extrinsics: _,
                                prefix: _,
                                columns: _,
                                runs: _
                            }),
                            read: Read::File { view: _, kind: _, blocks: _, _allocation: _ }
                        }
                    )
                })
    }

    fn ordered(&self) -> Option<RangeInclusive<u32>> {
        let mut blocks: Option<RangeInclusive<u32>> = None;
        for input in &self.inputs {
            let input = input.blocks()?;
            blocks = Some(match blocks {
                Some(blocks) if blocks.end() > input.start() => return None,
                Some(blocks) => *blocks.start()..=*input.end(),
                None => input.clone(),
            });
        }
        blocks
    }

    fn properties(&self) -> Arc<PlanProperties> {
        let block = self.schema.fields().iter().position(|field| field.name() == "block");
        let order = block.filter(|_| self.ordered().is_some()).map(|index| {
            [PhysicalSortExpr::new(
                Arc::new(Column::new("block", index)),
                SortOptions { descending: false, nulls_first: false },
            )]
        });
        Arc::new(PlanProperties::new(
            EquivalenceProperties::new_with_orderings(Arc::clone(&self.schema), order),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ))
    }

    fn stream(
        self: &Arc<Self>,
        context: Arc<TaskContext>,
        scan: Option<&Scan>,
        blocks: Option<RangeInclusive<u32>>,
        counters: Option<native::Counters>,
    ) -> SendableRecordBatchStream {
        let fields = match scan {
            Some(scan) => Arc::clone(scan.properties.eq_properties.schema()),
            None => Arc::clone(&self.schema),
        };
        let source = Arc::clone(self);
        let scan = scan.cloned();
        table::published_stream("history", fields, Arc::clone(&context), move |output, active| {
            batches::batches(source, context, scan, blocks, counters, Arc::clone(output), active)
        })
    }
}

/// Whether `input` decodes its values under a declared storage or extrinsic table.
fn declares_value(input: &Input) -> bool {
    input.typed.as_ref().is_some_and(|typed| typed.storage.is_some() || typed.extrinsics.is_some())
}

/// `blocks` narrowed by the exact block bounds among `filters`.
fn select(typed: &mut Typed, filters: &[Expr], columns: Option<&Arc<[usize]>>) -> Result<()> {
    if let Some(storage) = &typed.storage {
        typed.prefix = crate::storage::prefix(storage, filters)?;
    }
    typed.columns = columns.cloned();
    Ok(())
}

/// Narrows a file input to the blocks `filters` select; true when none are left.
fn emptied(input: &mut Input, filters: &[Expr]) -> bool {
    let Read::File { blocks, view: _, kind: _, _allocation: _ } = &mut input.read else {
        return false;
    };
    if blocks.is_empty() {
        return false;
    }
    *blocks = narrowed(blocks.clone(), filters);
    blocks.is_empty()
}

fn narrowed(mut blocks: RangeInclusive<u32>, filters: &[Expr]) -> RangeInclusive<u32> {
    for filter in filters {
        if let Some(selected) = crate::block::exact_bounds(filter, "block", blocks.clone()) {
            blocks = selected;
        }
    }
    blocks
}

impl PartitionStream for HistoryTable {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        Arc::new(self.clone()).stream(ctx, None, None, None)
    }
}

type Programs = Arc<[([u8; session::METADATA_HASH_LEN], Arc<shukuzo_store::schema::Selected>)]>;

/// The programs decoding `paths` under each metadata identity `inputs` carry: one per identity,
/// whatever the number of blocks or files the inputs read.
fn programs(
    inputs: &[Input],
    paths: &[Vec<usize>],
    memory: &Arc<MemoryReservation>,
) -> Result<Programs> {
    let mut programs: Vec<(
        [u8; session::METADATA_HASH_LEN],
        Arc<shukuzo_store::schema::Selected>,
    )> = Vec::new();
    for input in inputs {
        let Some(typed) = &input.typed else { continue };
        // reason: rows of a range holding more than one metadata decode under their run's.
        let typed = if typed.runs.is_empty() {
            vec![(&typed.metadata, &typed.storage, &typed.extrinsics)]
        } else {
            typed.runs.iter().map(|run| (&run.metadata, &run.storage, &run.extrinsics)).collect()
        };
        for (metadata, storage, extrinsics) in typed {
            if programs.iter().any(|(identity, _)| *identity == metadata.identity()) {
                continue;
            }
            let selected = match (storage, extrinsics) {
                (Some(storage), _) => shukuzo_store::schema::Selected::storage(storage, paths),
                (None, Some(table)) => shukuzo_store::schema::Selected::extrinsics(table, paths),
                (None, None) => continue,
            }
            .map_err(external("history"))?;
            // reason: the plan holds the programs for as long as the selection's reservation.
            memory.try_grow(match &selected {
                shukuzo_store::schema::Selected::Storage { program, .. } => program.size(),
                shukuzo_store::schema::Selected::Extrinsics { selection, .. } => selection.size(),
            })?;
            programs.push((metadata.identity(), Arc::new(selected)));
        }
    }
    Ok(Arc::from(programs))
}

/// The program `programs` holds for `metadata`.
fn compiled(
    programs: &Programs,
    metadata: &shukuzo_store::runtime::Metadata,
) -> Result<Arc<shukuzo_store::schema::Selected>> {
    let Some((_, selected)) =
        programs.iter().find(|(identity, _)| *identity == metadata.identity())
    else {
        return Err(DataFusionError::Internal(String::from(
            "value paths compiled for no metadata of the scan",
        )));
    };
    Ok(Arc::clone(selected))
}

#[derive(Debug, Clone)]
struct Scan {
    source: Arc<HistoryTable>,
    projection_memory: Arc<MemoryReservation>,
    prefix: Option<IndexPrefix>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
    fetch: Option<usize>,
    exclude_empty: bool,
    reverse: shukuzo_store::import::Direction,
    pruning: Vec<Arc<dyn PhysicalExpr>>,
}

impl DisplayAs for Scan {
    fn fmt_as(&self, _display: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.source.inputs.as_slice() {
            [
                Input {
                    typed: _,
                    read:
                        Read::Point {
                            history: _,
                            sources: _,
                            entry: _,
                            block: _,
                            prefix: _,
                            exact: _,
                            provenance: _,
                            _allocation: _,
                            _inputs: _,
                        },
                },
            ] => write!(f, "History latest keys"),
            _ => write!(f, "History inputs"),
        }
    }
}

impl ExecutionPlan for Scan {
    fn name(&self) -> &str {
        "History"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }
    fn with_new_children(
        // claim(receiver-type): DataFusion's `ExecutionPlan` declares this method with an `Arc<Self>` receiver.
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(DataFusionError::Internal(String::from("History has no inputs")));
        }
        Ok(self)
    }
    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        for filter in &self.pruning {
            match f(filter)? {
                TreeNodeRecursion::Continue => {}
                recursion @ (TreeNodeRecursion::Jump | TreeNodeRecursion::Stop) => {
                    return Ok(recursion);
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    }
    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        let mut scan = self.clone();
        scan.fetch = limit;
        if limit.is_some() {
            scan.pruning = Vec::new();
        }
        Some(Arc::new(scan))
    }
    fn fetch(&self) -> Option<usize> {
        self.fetch
    }
    fn try_pushdown_sort(
        &self,
        order: &[PhysicalSortExpr],
    ) -> Result<SortOrderPushdownResult<Arc<dyn ExecutionPlan>>> {
        // reason: inputs read in block order only where their blocks do not overlap.
        if self.source.ordered().is_none() {
            return Ok(SortOrderPushdownResult::Unsupported);
        }
        let reverse = self.reverse == shukuzo_store::import::Direction::Reverse;
        let reading = crate::order::Reading { reverse, limited: self.fetch.is_some() };
        Ok(crate::order::pushdown("block", reading, order, |first| {
            let properties = Arc::new(self.properties.as_ref().clone().with_eq_properties(
                EquivalenceProperties::new_with_orderings(self.schema(), [[first.clone()]]),
            ));
            Arc::new(Self {
                source: Arc::clone(&self.source),
                projection_memory: Arc::clone(&self.projection_memory),
                prefix: self.prefix.clone(),
                properties,
                metrics: self.metrics.clone(),
                fetch: self.fetch,
                exclude_empty: self.exclude_empty,
                reverse: if first.options.descending {
                    shukuzo_store::import::Direction::Reverse
                } else {
                    shukuzo_store::import::Direction::Forward
                },
                pruning: self.pruning.clone(),
            })
        }))
    }

    fn handle_child_pushdown_result(
        &self,
        _phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        _config: &ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        let mut scan = self.clone();
        for filter in child_pushdown_result.parent_filters.iter().filter(|_| self.fetch.is_none()) {
            // reason: a join's dynamic filter is one expression over every key until it resolves,
            // so its conjuncts are split when the scan reads them, not here.
            let columns = datafusion::physical_expr::utils::collect_columns(&filter.filter);
            if columns.iter().any(|column| column.name() == "block") {
                scan.pruning.push(Arc::clone(&filter.filter));
            }
        }
        // reason: the scan only skips blocks the filters reject; answering `No` leaves every
        // filter with the parent, which applies it to the rows the scan keeps.
        Ok(FilterPushdownPropagation {
            filters: vec![PushedDown::No; child_pushdown_result.parent_filters.len()],
            updated_node: Some(Arc::new(scan)),
        })
    }
    // claim(receiver-type): DataFusion's `ExecutionPlan` declares this method with an `Arc<Self>` receiver.
    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        // A reset TopK owns a fresh filter; an old bound must not prune its next execution.
        Ok(Arc::new(Self {
            source: Arc::clone(&self.source),
            projection_memory: Arc::clone(&self.projection_memory),
            prefix: self.prefix.clone(),
            properties: Arc::clone(&self.properties),
            metrics: ExecutionPlanMetricsSet::new(),
            fetch: self.fetch,
            exclude_empty: self.exclude_empty,
            reverse: self.reverse,
            pruning: Vec::new(),
        }))
    }
    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let blocks = self.source.ordered();
        let counters = native::Counters {
            reads: ["bytes_scanned", "payloads_read", "metadata_frames_read", "payloads_cached"]
                .map(|name| MetricBuilder::new(&self.metrics).counter(name, partition)),
            rows: MetricBuilder::new(&self.metrics).counter("rows_read", partition),
        };
        let memory = self.projection_memory.new_empty();
        memory.try_grow(
            size_of::<MemoryReservation>()
                + size_of::<SendableRecordBatchStream>()
                + size_of::<SchemaRef>()
                + 12 * size_of::<usize>()
                + self.pruning.len() * size_of::<Arc<dyn PhysicalExpr>>(),
        )?;
        let owners = (
            Arc::clone(&self.projection_memory),
            // reason: the source owns the value selection its batches' schema states.
            Arc::clone(&self.source),
            memory,
        );
        let fields = Arc::clone(self.properties.eq_properties.schema());
        // reason: the producer reads a join's dynamic filter when it starts; the join polls its
        // probe side only once its build side has resolved the filter.
        let scan = self.clone();
        let stream = futures::StreamExt::flatten(futures::stream::once(async move {
            scan.source.stream(context, Some(&scan), blocks, Some(counters))
        }));
        Ok(Box::pin(datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
            fields,
            stream.map_ok(move |batch| {
                let _owners_guard = &owners;
                batch
            }),
        )))
    }
}

/// The conjuncts the scan evaluates on `block` alone, over [`blocks`], that `filters` at their
/// current values imply: a row the filters keep has a block every conjunct admits. The parent
/// applies `filters` themselves.
fn admitting(filters: &[Arc<dyn PhysicalExpr>]) -> Result<Vec<Arc<dyn PhysicalExpr>>> {
    let schema = blocks();
    let mut admitting = Vec::new();
    for filter in filters {
        let filter = Arc::clone(filter)
            .transform_up(|expr| {
                Ok(match expr.snapshot()? {
                    Some(snapshot) => Transformed::yes(snapshot),
                    None => Transformed::no(expr),
                })
            })?
            .data;
        if let Some(implied) = implied(&filter, &schema, Depth::ROOT)? {
            admitting.extend(
                datafusion::physical_expr::split_conjunction(&implied).into_iter().cloned(),
            );
        }
    }
    Ok(admitting)
}

/// An expression over [`blocks`] true for the block of every row `expr` keeps; none when `expr`
/// implies nothing about the block.
fn implied(
    expr: &Arc<dyn PhysicalExpr>,
    schema: &SchemaRef,
    depth: Depth,
) -> Result<Option<Arc<dyn PhysicalExpr>>> {
    // An expression nested deeper than the budget implies nothing about the block.
    let Some(below) = depth.descend() else { return Ok(None) };
    if evaluable(expr)? {
        return Ok(Some(datafusion::physical_expr::utils::reassign_expr_columns(
            Arc::clone(expr),
            schema,
        )?));
    }
    // reason: a join on several keys keeps the rows whose keys, as one struct, are among its
    // build rows', so a kept row's block is one of those rows' blocks.
    if let Some(list) = expr.downcast_ref::<InListExpr>()
        && !list.negated()
        && let Some(keys) = list.expr().downcast_ref::<ScalarFunctionExpr>()
        && keys.name() == "struct"
        && let Some(field) = keys.args().iter().position(|key| {
            key.downcast_ref::<Column>().is_some_and(|column| column.name() == "block")
        })
    {
        let mut blocks = Vec::with_capacity(list.len());
        for row in list.list() {
            let Some(ScalarValue::Struct(row)) = row.downcast_ref::<Literal>().map(Literal::value)
            else {
                return Ok(None);
            };
            if row.column(field).data_type() != &DataType::UInt32 {
                return Ok(None);
            }
            let block: Arc<dyn PhysicalExpr> =
                Arc::new(Literal::new(ScalarValue::try_from_array(row.column(field), 0)?));
            blocks.push(block);
        }
        return Ok(Some(Arc::new(InListExpr::try_new(
            Arc::new(Column::new("block", 0)),
            blocks,
            false,
            schema,
        )?)));
    }
    if let Some(binary) = expr.downcast_ref::<BinaryExpr>() {
        let left = implied(binary.left(), schema, below)?;
        let right = implied(binary.right(), schema, below)?;
        return Ok(match (binary.op(), left, right) {
            (Operator::And, Some(left), Some(right)) => {
                Some(Arc::new(BinaryExpr::new(left, Operator::And, right)))
            }
            (Operator::And, Some(side), None) | (Operator::And, None, Some(side)) => Some(side),
            (Operator::Or, Some(left), Some(right)) => {
                Some(Arc::new(BinaryExpr::new(left, Operator::Or, right)))
            }
            _ => None,
        });
    }
    // reason: a row a CASE keeps is kept by one of its results, as DataFusion's partitioned
    // hash join routes each row to its partition's filter.
    if let Some(case) = expr.downcast_ref::<CaseExpr>() {
        let mut results: Vec<_> = case.when_then_expr().iter().map(|(_, then)| then).collect();
        results.extend(case.else_expr());
        let mut either: Option<Arc<dyn PhysicalExpr>> = None;
        for result in results {
            let Some(result) = implied(result, schema, below)? else { return Ok(None) };
            let joined: Arc<dyn PhysicalExpr> = match either {
                Some(left) => Arc::new(BinaryExpr::new(left, Operator::Or, result)),
                None => result,
            };
            either = Some(joined);
        }
        return Ok(either);
    }
    Ok(None)
}

/// The schema of one `block` column the admitting conjuncts read.
fn blocks() -> SchemaRef {
    Arc::new(arrow::datatypes::Schema::new(vec![arrow::datatypes::Field::new(
        "block",
        DataType::UInt32,
        false,
    )]))
}

/// Whether `expr` names only `block` and literals through comparisons, conjunctions,
/// disjunctions, negation, null tests and lists, none of which fails on a block number.
fn evaluable(expr: &Arc<dyn PhysicalExpr>) -> Result<bool> {
    expr.exists(|node| {
        let leaf = node.downcast_ref::<Column>().is_some_and(|column| column.name() == "block")
            || node.downcast_ref::<Literal>().is_some();
        let comparison = node.downcast_ref::<BinaryExpr>().is_some_and(|binary| {
            matches!(
                binary.op(),
                Operator::Eq
                    | Operator::NotEq
                    | Operator::Lt
                    | Operator::LtEq
                    | Operator::Gt
                    | Operator::GtEq
                    | Operator::IsDistinctFrom
                    | Operator::IsNotDistinctFrom
                    | Operator::And
                    | Operator::Or
            )
        });
        let list_or_not =
            node.downcast_ref::<InListExpr>().is_some() || node.downcast_ref::<NotExpr>().is_some();
        let null_test = node.downcast_ref::<IsNullExpr>().is_some()
            || node.downcast_ref::<IsNotNullExpr>().is_some();
        let named = leaf || comparison;
        let wrapped = list_or_not || null_test;
        Ok(!(named || wrapped))
    })
    .map(|unsupported| !unsupported)
}

/// Whether the admitting conjuncts can admit a block of `input`'s range.
fn selected(input: &Input, admitting: &[Arc<dyn PhysicalExpr>]) -> Result<bool> {
    let Some(blocks) = input.blocks() else { return Ok(true) };
    let schema = self::blocks();
    for filter in admitting {
        if datafusion::physical_expr::intervals::utils::check_support(filter, &schema)
            && crate::block::physical_bounds(filter, &schema, "block", blocks.clone())?.is_none()
        {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Keeps the rows of `rows` whose block every admitting conjunct admits, holding the block
/// column and its masks in `memory`.
fn admit(
    rows: &mut Vec<file::Row>,
    admitting: &[Arc<dyn PhysicalExpr>],
    memory: &MemoryReservation,
) -> Result<()> {
    if admitting.is_empty() || rows.is_empty() {
        return Ok(());
    }
    let groups = rows.chunk_by(|row, next| row.block == next.block);
    let count = groups.clone().count();
    // reason: the block column, each conjunct's mask and validity, and their conjunction.
    memory.try_grow(count * size_of::<u32>() + 4 * count.div_ceil(8))?;
    // reason: `chunk_by` yields no empty group.
    let first_blocks =
        groups.map(|group| group.first().expect("a chunk holds at least one row").block);
    let batch = arrow::array::RecordBatch::try_new(
        blocks(),
        vec![Arc::new(arrow::array::UInt32Array::from_iter_values(first_blocks))],
    )?;
    let mut admitted = BooleanArray::from(vec![true; count]);
    for conjunct in admitting {
        let mask = conjunct.evaluate(&batch)?.into_array(batch.num_rows())?;
        admitted = arrow::compute::and(&admitted, mask.as_boolean())?;
    }
    // reason: rows arrive grouped by block, in the order of the block column.
    let mut at = 0;
    // reason: the early return above leaves rows nonempty.
    let mut previous = rows.first().expect("rows are nonempty past the early return").block;
    rows.retain(|row| admits(row.block, &mut previous, &mut at, &admitted));
    let _ = memory.free();
    Ok(())
}

/// Whether `admitted` admits `block`, the block of the next row: the block at `at`, which moves
/// on to the next one where `block` differs from `previous`, the block of the row before.
fn admits(block: u32, previous: &mut u32, at: &mut usize, admitted: &BooleanArray) -> bool {
    if block != *previous {
        *at += 1;
        *previous = block;
    }
    // reason: a block a conjunct maps to NULL fails it, as in a WHERE clause.
    arrow::array::Array::is_valid(admitted, *at) && admitted.value(*at)
}

fn present_index(filter: &Expr) -> bool {
    matches!(filter, Expr::IsNotNull(expr) if matches!(expr.as_ref(), Expr::Column(column) if column.name == "index"))
}

impl Input {
    fn blocks(&self) -> Option<&RangeInclusive<u32>> {
        match &self.read {
            Read::File { blocks, view: _, kind: _, _allocation: _ } => Some(blocks),
            Read::Point {
                history: _,
                sources: _,
                entry: _,
                block: _,
                prefix: _,
                exact: _,
                provenance: _,
                _allocation: _,
                _inputs: _,
            }
            | Read::Latest {
                history: _,
                entry: _,
                blocks: _,
                sources: _,
                absent: _,
                _allocation: _,
            } => None,
        }
    }
}

/// The query account of a statement's store reads: its pool's limit, with each allocation it
/// admits mirrored into the pool.
pub(crate) fn query(pool: &Arc<dyn MemoryPool>) -> Result<Arc<Budget>> {
    let MemoryLimit::Finite(limit) = pool.memory_limit() else {
        return Err(DataFusionError::ResourcesExhausted(String::from(
            "store reads require a finite query memory limit",
        )));
    };
    let memory = MemoryConsumer::new("store reads").register(pool);
    let budget = Budget::with_reservation(limit, move |bytes| {
        memory.try_resize(bytes).map_err(|error| MemoryError::Reservation(Box::new(error)))
    })
    .map_err(StoreError::from)
    .map_err(external("tables"))?;
    Ok(Arc::new(budget))
}

pub(crate) fn charge(history: &History, bytes: usize) -> Result<Charge, StoreError> {
    let blocks = history.blocks();
    let budget = blocks.budget().ok_or(StoreError::MissingAdmission)?;
    Ok(budget.charge(bytes)?)
}

#[cfg(test)]
pub(crate) mod tests;
