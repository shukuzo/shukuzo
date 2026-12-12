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
use arrow::array::{AsArray as _, BooleanArray};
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
    Expr, LogicalPlan, LogicalPlanBuilder, Operator, TableProviderFilterPushDown, TableType,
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

use datafusion::prelude::{col, lit};

use core::ops::RangeInclusive;
use shukuzo_core::memory::{Budget, Charge, MemoryError};
use shukuzo_core::merkle::Entry;
use shukuzo_store::import::History;
use shukuzo_store::{StoreError, file};
use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;

// Short fixed-width histories do less work than starting multiple cursors.
const SMALL_SCALAR_RANGE: u64 = 128;

pub(crate) fn changes(
    statement: &Statement,
    name: &datafusion::common::TableReference,
    runs: Vec<crate::storage::Run>,
    blocks: RangeInclusive<u32>,
    keys: &[(usize, ScalarValue)],
    aligned: &Arc<crate::storage::Aligned>,
) -> Result<ViewTable> {
    let captured = statement.captured();
    let mut entries = BTreeSet::new();
    let mut reads = Vec::new();
    let mut one_key = true;
    for crate::storage::Run { span, declared, removed } in runs {
        let (entry, storage) = (&declared.entry, &declared.storage);
        let _ = entries.insert(entry.clone());
        let lookup = crate::storage::lookup(
            statement,
            name,
            storage,
            keys,
            crate::storage::KeyScope::Prefix,
        )?;
        let prefix = match lookup {
            crate::storage::Lookup::Key(prefix) => prefix,
            crate::storage::Lookup::Scan => Vec::new(),
            crate::storage::Lookup::Missing => continue,
        };
        one_key &=
            (0..storage.hashers().len()).all(|root| keys.iter().any(|(key, _)| *key == root));
        let relation = Relation::Changes { aligned: Arc::clone(aligned), prefix, removed };
        // reason: the writes of a range leave no block absent.
        let Inputs { files, open, absent: _, allocation } = capture_sources(
            &captured,
            entry,
            span.clone(),
            *span.start(),
            relation.input_history(),
        )?;
        let typed = typed(statement, entry, &span, &relation, Some(declared.as_ref()))?;
        reads.extend(inputs(&captured, entry, &span, typed.as_ref(), files, open, &allocation));
    }
    // Each run's rows decode under its own declaration; one scan shares the blocks of them all.
    let plan =
        scan(statement, &table::views(&aligned.fields()), reads, None, usize::from(one_key))?;
    status::table(statement, plan, Some(entries), blocks)
}

pub(crate) enum Relation {
    /// The key and value columns of the stored rows, which only the tests of the raw source read.
    #[cfg(test)]
    Raw,
    /// The columns of one local declaration, read by the native decoding tests.
    #[cfg(test)]
    Typed(SchemaRef),
    /// The stable block and ordinal fields, which need no typed body declaration.
    BodyPositions,
    /// The envelope members requested by a body statement, aligned across its code runs.
    AlignedBodies(Arc<crate::storage::Aligned>),
    /// Body rows extended by the events of the same pinned block.
    Outcomes { aligned: Option<Arc<crate::storage::Aligned>>, plan: Arc<crate::outcome::Plan> },
    /// Committed whole-item writes, optionally for one encoded suffix.
    Changes { aligned: Arc<crate::storage::Aligned>, prefix: Vec<u8>, removed: Option<Arc<str>> },
}

impl Relation {
    fn fields(&self) -> SchemaRef {
        match self {
            #[cfg(test)]
            Self::Raw => shukuzo_store::schema::raw("key", "value"),
            #[cfg(test)]
            Self::Typed(fields) => table::views(fields),
            Self::BodyPositions => table::views(&shukuzo_store::schema::extrinsics(
                &arrow::datatypes::Field::new("value", DataType::Binary, true),
            )),
            Self::Changes { aligned, prefix: _, removed: _ } | Self::AlignedBodies(aligned) => {
                table::views(&aligned.fields())
            }
            Self::Outcomes { aligned, plan } => {
                let body = match aligned {
                    Some(aligned) => table::views(&aligned.fields()),
                    None => Self::BodyPositions.fields(),
                };
                plan.schema(&body)
            }
        }
    }
    fn outcomes(&self) -> Option<Arc<crate::outcome::Plan>> {
        if let Self::Outcomes { aligned: _, plan } = self { Some(Arc::clone(plan)) } else { None }
    }

    /// The versions a read of this relation captures: the writes for committed changes, every
    /// version otherwise.
    const fn input_history(&self) -> InputHistory {
        match self {
            Self::Changes { aligned: _, prefix: _, removed: _ } => InputHistory::Writes,
            Self::BodyPositions
            | Self::AlignedBodies(_)
            | Self::Outcomes { aligned: _, plan: _ } => InputHistory::All,
            #[cfg(test)]
            Self::Typed(_) | Self::Raw => InputHistory::All,
        }
    }

    /// The block shares a scan of this relation partitions its blocks by; zero leaves them whole.
    const fn block_shares(&self) -> usize {
        match self {
            Self::BodyPositions
            | Self::AlignedBodies(_)
            | Self::Outcomes { aligned: _, plan: _ } => 1,
            // The changes of an entry share their blocks across every run in one scan.
            Self::Changes { aligned: _, prefix: _, removed: _ } => 0,
            #[cfg(test)]
            Self::Typed(_) | Self::Raw => 0,
        }
    }
}

/// Reads each key's latest logical version before decoding its declared value.
pub(crate) fn point(
    statement: &Statement,
    entry: Entry,
    block: u32,
    declared: Option<(shukuzo_store::runtime::Metadata, Arc<shukuzo_store::schema::Storage>)>,
    aligned: Option<Arc<crate::storage::Aligned>>,
    prefix: Option<Vec<u8>>,
) -> Result<LogicalPlan> {
    let keyless = declared.as_ref().is_some_and(|(_, storage)| storage.hashers().is_empty());
    let (schema, typed) = point_schema(declared, aligned);
    // reason: a complete key, or a value without key parts, is one key the store reads at the
    // block, which needs no capture of the entry's history.
    let exact = prefix.is_some() || keyless;
    let (captured, sources) = if exact {
        (
            None,
            Some(
                statement
                    .view
                    .require_point(&statement.tables.head, &entry, block)
                    .map_err(external("storage"))?,
            ),
        )
    } else {
        let captured = statement.captured();
        captured
            .require(&BTreeSet::from([entry.clone()]), block..=block, None)
            .map_err(external("storage"))?;
        (Some(captured), None)
    };
    let prefix = match prefix {
        Some(prefix) => prefix,
        None => entry_prefix(&entry),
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
                    _inputs: inputs,
                },
            }],
            outcomes: None,
            schema,
            selection: None,
            block_shares: 0,
            pool: Arc::clone(&statement.pool),
        })),
        None,
    )?
    .build()
}

/// The schema of a point read and the typing of its values: `declared`, a metadata and the
/// storage it declares, decodes them, and the rows are raw without it.
fn point_schema(
    declared: Option<(shukuzo_store::runtime::Metadata, Arc<shukuzo_store::schema::Storage>)>,
    aligned: Option<Arc<crate::storage::Aligned>>,
) -> (SchemaRef, Option<Typed>) {
    let Some((metadata, storage)) = declared else {
        return (shukuzo_store::schema::raw("key", "value"), None);
    };
    let fields = match &aligned {
        Some(aligned) => aligned.fields(),
        None => storage.fields(),
    };
    (
        table::views(&fields),
        Some(Typed {
            declared: Declared {
                metadata,
                storage: Some(storage),
                extrinsics: None,
                projection: None,
            },
            prefix: Vec::new(),
            aligned,
            removed: None,
            columns: None,
            runs: Arc::from([]),
        }),
    )
}

/// The key prefix of `entry`'s items: a main entry's key, and none for the others.
fn entry_prefix(entry: &Entry) -> Vec<u8> {
    match entry {
        Entry::Main(key) => Vec::from(key.bytes()),
        Entry::Child(_) | Entry::Extrinsics | Entry::Index(_) => Vec::new(),
    }
}

pub(crate) fn read(
    statement: &Statement,
    entry: Entry,
    blocks: RangeInclusive<u32>,
    from: u32,
    relation: &Relation,
    point: Option<&crate::storage::Declaration>,
) -> Result<(RangeInclusive<u32>, LogicalPlan)> {
    let captured = statement.captured();
    let selected =
        capture_sources(&captured, &entry, blocks.clone(), from, relation.input_history())?;
    let schema = relation.fields();
    let Inputs { files, open, absent, allocation } = selected;
    let typed = typed(statement, &entry, &blocks, relation, point)?;
    if !absent.is_empty() {
        let recipes = recipes(files, &entry, &blocks, open);
        let plan = LogicalPlanBuilder::scan(
            "history",
            provider_as_source(Arc::new(HistoryTable {
                inputs: vec![Input {
                    typed,
                    read: Read::Latest {
                        history: captured,
                        entry,
                        blocks: 0..=*blocks.end(),
                        sources: recipes,
                        absent,
                        _allocation: allocation,
                    },
                }],
                outcomes: relation.outcomes(),
                schema,
                selection: None,
                block_shares: 0,
                pool: Arc::clone(&statement.pool),
            })),
            None,
        )?
        .filter(col("block").gt_eq(lit(from)))?
        .build()?;
        return Ok((blocks, plan));
    }
    let main = inputs(&captured, &entry, &blocks, typed.as_ref(), files, open, &allocation);
    let plan = if main.is_empty() {
        table::empty(schema)?
    } else {
        scan(statement, &schema, main, relation.outcomes(), relation.block_shares())?
    };
    Ok((blocks, plan))
}

/// The reads of `entry` over `blocks`: each group of `files` from its first block, then the open
/// blocks from `open`.
fn inputs(
    captured: &Arc<History>,
    entry: &Entry,
    blocks: &RangeInclusive<u32>,
    typed: Option<&Typed>,
    files: Vec<(Vec<Source>, u32)>,
    open: Option<u32>,
    allocation: &Arc<Charge>,
) -> Vec<Input> {
    let count =
        files.iter().map(|(group, _)| group.len()).sum::<usize>() + usize::from(open.is_some());
    let mut inputs = Vec::with_capacity(count);
    for (group, begin) in files {
        append(captured, blocks, typed, allocation, group, begin, &mut inputs);
    }
    // reason: the store's files end before the open blocks, which one open read serves.
    if let Some(first) = open {
        inputs.push(Input {
            typed: typed.cloned(),
            read: Read::File {
                view: Arc::clone(captured),
                kind: file::Storage::Changes(entry.clone()),
                blocks: first..=*blocks.end(),
                _allocation: Some(Arc::clone(allocation)),
            },
        });
    }
    inputs
}

/// The typed decoding of a read of `entry` over `blocks`, when `relation` is typed.
fn typed(
    statement: &Statement,
    entry: &Entry,
    blocks: &RangeInclusive<u32>,
    relation: &Relation,
    point: Option<&crate::storage::Declaration>,
) -> Result<Option<Typed>> {
    let typed = match relation {
        Relation::Changes { aligned: _, prefix: _, removed: _ } | Relation::AlignedBodies(_) => {
            true
        }
        Relation::BodyPositions => false,
        Relation::Outcomes { aligned, plan: _ } => aligned.is_some(),
        #[cfg(test)]
        Relation::Typed(_) => true,
        #[cfg(test)]
        Relation::Raw => false,
    };
    if !typed || matches!(entry, Entry::Index(_)) {
        return Ok(None);
    }
    let metadata = match point {
        Some(declaration) => declaration.metadata(&statement.tables.store)?,
        None => statement.metadata(shukuzo_store::code::state(*blocks.end()).0)?,
    };
    let point = point.map(|declaration| &declaration.storage);
    let Declaration { storage, extrinsics } = declared(statement, entry, point, &metadata)?;
    // Each row decodes under the metadata of the code that typed its block, one decode per
    // run of rows under one metadata; a supplied declaration decodes every row of its blocks.
    let mut runs: Vec<Run> = Vec::new();
    let preparation = if point.is_none() { Some(statement.preparation()?) } else { None };
    let typed_runs = preparation
        .as_ref()
        .map(|preparation| preparation.entry(entry, blocks.clone()))
        .transpose()
        .map_err(external("history"))?;
    for (run, run_state, _) in typed_runs.into_iter().flatten() {
        let run_metadata = statement.metadata(run_state)?;
        match runs.last_mut() {
            Some(last) if last.declared.metadata.identity() == run_metadata.identity() => {
                last.blocks = *last.blocks.start()..=*run.end();
            }
            Some(_) | None => {
                let Declaration { storage: run_storage, extrinsics: run_extrinsics } =
                    declared(statement, entry, point, &run_metadata)?;
                runs.push(Run {
                    blocks: run,
                    declared: Declared {
                        metadata: run_metadata,
                        storage: run_storage,
                        extrinsics: run_extrinsics,
                        projection: None,
                    },
                });
            }
        }
    }
    if runs.len() == 1 {
        runs.clear();
    }
    let (aligned, prefix, removed) = match relation {
        Relation::Changes { aligned, prefix, removed } => {
            (Some(Arc::clone(aligned)), prefix.clone(), removed.clone())
        }
        Relation::AlignedBodies(aligned) => (Some(Arc::clone(aligned)), Vec::new(), None),
        Relation::Outcomes { aligned, plan: _ } => (aligned.clone(), Vec::new(), None),
        Relation::BodyPositions => (None, Vec::new(), None),
        #[cfg(test)]
        Relation::Raw | Relation::Typed(_) => (None, Vec::new(), None),
    };
    Ok(Some(Typed {
        declared: Declared { metadata, storage, extrinsics, projection: None },
        prefix,
        aligned,
        removed,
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
    view: &Arc<History>,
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
                view: Arc::clone(view),
                kind: source.kind,
                blocks: from.max(*source.blocks.start())
                    ..=(*blocks.end()).min(*source.blocks.end()),
                _allocation: Some(Arc::clone(allocation)),
            },
        });
    }
}

/// A scan of `inputs` under `schema`.
fn scan(
    statement: &Statement,
    schema: &SchemaRef,
    inputs: Vec<Input>,
    outcomes: Option<Arc<crate::outcome::Plan>>,
    block_shares: usize,
) -> Result<LogicalPlan> {
    let source = Arc::new(HistoryTable {
        inputs,
        outcomes,
        schema: Arc::clone(schema),
        selection: None,
        block_shares,
        pool: Arc::clone(&statement.pool),
    });
    LogicalPlanBuilder::scan("history", provider_as_source(source), None)?.build()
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
    capture_sources(captured, entry, blocks, from, InputHistory::All)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum InputHistory {
    All,
    Writes,
}

fn capture_sources(
    captured: &History,
    entry: &Entry,
    blocks: RangeInclusive<u32>,
    from: u32,
    history: InputHistory,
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
            if history == InputHistory::Writes
                && matches!(kind, file::Storage::Snapshot(_))
                && *span.start() != 0
            {
                return Ok(());
            }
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
    let empty = if history == InputHistory::Writes || files.is_empty() {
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
    let (mut snapshot, mut changes): (Vec<_>, Vec<_>) =
        files.into_iter().partition(|source| matches!(&source.kind, file::Storage::Snapshot(_)));
    snapshot.retain(|file| *file.blocks.end() >= first);
    // reason: changes after the snapshot are read only where the blocks reach past it.
    let start = after.max(u64::from(first));
    changes
        .retain(|file| u64::from(*file.blocks.end()) >= start && start <= u64::from(*blocks.end()));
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
    Inputs { files: groups, open, absent, allocation }
}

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
    outcomes: Option<Arc<crate::outcome::Plan>>,
    schema: SchemaRef,
    /// The `value` paths the statement reads, which `schema` declares; none decodes the whole value.
    selection: Option<Selection>,
    /// This ordered provider's share of a history's worker target, or zero for an unsplit read.
    block_shares: usize,
    /// The statement's pool, which admits the narrowed schema of a selection.
    pool: Arc<dyn MemoryPool>,
}

/// One read of a scan, and the metadata that types its values where they are typed.
#[derive(Clone)]
struct Input {
    typed: Option<Typed>,
    read: Read,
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
        _inputs: Arc<Charge>,
    },
    File {
        view: Arc<History>,
        kind: file::Storage,
        blocks: RangeInclusive<u32>,
        _allocation: Option<Arc<Charge>>,
    },
}

const _: () = assert!(size_of::<Input>() <= 512, "an input is copied into every plan of a scan");

#[derive(Clone)]
struct Typed {
    declared: Declared,
    /// The key suffix prefix that equalities on leading key parts fix.
    prefix: Vec<u8>,
    aligned: Option<Arc<crate::storage::Aligned>>,
    /// The name last declaring the prefix, which can contribute only clean-up deletes.
    removed: Option<Arc<str>>,
    /// The selected fields; none selected counts rows without decoding.
    columns: Option<Arc<[usize]>>,
    /// The range's code runs in block order where it holds more than one metadata.
    runs: Arc<[Run]>,
}

/// What one metadata declares for the entry, and how its rows decode.
#[derive(Clone)]
struct Declared {
    metadata: shukuzo_store::runtime::Metadata,
    /// The declared storage of a storage read, which encodes its key prefix.
    storage: Option<Arc<shukuzo_store::schema::Storage>>,
    extrinsics: Option<Arc<shukuzo_core::extrinsic::table::Table>>,
    projection: Option<decode::Recipe>,
}

/// One run of blocks typed by one metadata.
#[derive(Clone)]
struct Run {
    blocks: RangeInclusive<u32>,
    declared: Declared,
}

fn decoder_declaration(
    storage: Option<&Arc<shukuzo_store::schema::Storage>>,
    extrinsics: Option<&Arc<shukuzo_core::extrinsic::table::Table>>,
) -> Option<decode::Declaration> {
    match (storage, extrinsics) {
        (Some(storage), _) => Some(decode::Declaration::Storage(Arc::clone(storage))),
        (None, Some(table)) => Some(decode::Declaration::Body(Arc::clone(table))),
        (None, None) => None,
    }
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
        let projection_memory = projection::memory(projection, &state.runtime_env().memory_pool)?;
        let body = if decoded { crate::outcome::Body::Typed } else { crate::outcome::Body::Raw };
        let outcomes = self.project_outcomes(state, projection, body)?;
        let schema = match (&outcomes, projection.filter(|_| decoded)) {
            (Some(outcomes), _) => Arc::clone(outcomes.body()),
            (None, Some(columns)) => Arc::new(self.schema.project(columns)?),
            (None, None) => Arc::clone(&self.schema),
        };
        let selection = projection.filter(|_| !decoded && outcomes.is_none());
        let source_projection = match &outcomes {
            Some(outcomes) => outcomes.source(),
            None => projection,
        };
        let typed_columns: Option<Arc<[usize]>> =
            source_projection.filter(|_| decoded).map(|columns| Arc::from(columns.as_slice()));
        let mut inputs = Vec::with_capacity(self.inputs.len());
        let mut shapes = decode::Shapes::new(Arc::clone(&projection_memory));
        for input in self.inputs.iter() {
            let prepared = self.prepared(
                input.clone(),
                source_projection,
                filters,
                typed_columns.as_ref(),
                &projection_memory,
                &mut shapes,
            )?;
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
            outcomes: None,
            schema,
            selection: self.selection.clone(),
            block_shares: self.block_shares,
            pool: Arc::clone(&self.pool),
        });
        let fields = outcomes.as_ref().map(|outcomes| outcomes.fields()).unwrap_or(&source.schema);
        let target = state.config_options().execution.target_partitions;
        let properties = source.properties(fields, limit, target);
        let plan: Arc<dyn ExecutionPlan> = Arc::new(Scan {
            source,
            outcomes,
            projection_memory,
            properties,
            metrics: ExecutionPlanMetricsSet::new(),
            fetch: limit,
            exclude_empty: self.excludes_empty(filters),
            reverse: shukuzo_store::import::Direction::Forward,
            pruning: Vec::new(),
        });
        match selection {
            Some(columns) => self.select(plan, columns),
            None => Ok(plan),
        }
    }
}

impl HistoryTable {
    /// Projects the undecoded rows of `plan` onto the selected `columns` of this table.
    fn select(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        columns: &[usize],
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let mut expressions = Vec::with_capacity(columns.len());
        for &column in columns {
            let name = self.schema.field(column).name();
            let expression: Arc<dyn PhysicalExpr> = Arc::new(Column::new(name, column));
            expressions.push((expression, name.clone()));
        }
        Ok(Arc::new(ProjectionExec::try_new(expressions, plan)?))
    }

    fn project_outcomes(
        &self,
        state: &dyn datafusion::catalog::Session,
        projection: Option<&Vec<usize>>,
        body: crate::outcome::Body,
    ) -> Result<Option<Arc<crate::outcome::Projection>>> {
        let Some(plan) = &self.outcomes else { return Ok(None) };
        let memory = MemoryConsumer::new("extrinsic outcome projection")
            .register(&state.runtime_env().memory_pool);
        let charge = table::charge(Arc::new(memory))?;
        let projected =
            crate::outcome::Projection::new(plan, &self.schema, projection, body, charge)?;
        Ok(Some(Arc::new(projected)))
    }

    /// `input` read under `projection` and `filters`; none when its blocks are all excluded.
    fn prepared(
        &self,
        mut input: Input,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        typed_columns: Option<&Arc<[usize]>>,
        memory: &Arc<MemoryReservation>,
        shapes: &mut decode::Shapes,
    ) -> Result<Option<Input>> {
        self.provenance(&mut input, projection);
        if emptied(&mut input, filters) {
            return Ok(None);
        }
        if let Some(typed) = &mut input.typed {
            typed.columns = if let (Some(columns), Some(storage)) =
                (typed_columns, typed.declared.storage.as_ref())
                && typed.aligned.is_some()
            {
                Some(self.storage_columns(columns, &storage.fields(), memory)?)
            } else {
                typed_columns.cloned()
            };
            self.decoder_shapes(typed, typed_columns, memory, shapes)?;
        }
        Ok(Some(input))
    }

    fn decoder_shapes(
        &self,
        typed: &mut Typed,
        columns: Option<&Arc<[usize]>>,
        memory: &Arc<MemoryReservation>,
        shapes: &mut decode::Shapes,
    ) -> Result<()> {
        if columns.is_some_and(|columns| columns.is_empty()) {
            return Ok(());
        }
        let programs = self.selection.as_ref().map(|selection| &selection.programs);
        if typed.runs.is_empty() {
            let declared = &mut typed.declared;
            let declaration =
                decoder_declaration(declared.storage.as_ref(), declared.extrinsics.as_ref());
            if let Some(declaration) = declaration {
                declared.projection = Some(shapes.recipe(
                    declaration,
                    typed.columns.as_ref(),
                    &declared.metadata,
                    programs,
                )?);
            }
            return Ok(());
        }
        memory.try_grow(2 * size_of_val(typed.runs.as_ref()))?;
        let mut runs = Vec::from(typed.runs.as_ref());
        for Run { blocks: _, declared } in &mut runs {
            let Some(declaration) =
                decoder_declaration(declared.storage.as_ref(), declared.extrinsics.as_ref())
            else {
                continue;
            };
            let chosen = match (&declared.storage, columns) {
                (Some(storage), Some(columns)) => {
                    Some(self.storage_columns(columns, &storage.fields(), memory)?)
                }
                (None, Some(columns)) => Some(Arc::clone(columns)),
                (_, None) => None,
            };
            declared.projection =
                Some(shapes.recipe(declaration, chosen.as_ref(), &declared.metadata, programs)?);
        }
        typed.runs = Arc::from(runs);
        Ok(())
    }

    fn storage_columns(
        &self,
        columns: &Arc<[usize]>,
        native: &SchemaRef,
        memory: &Arc<MemoryReservation>,
    ) -> Result<Arc<[usize]>> {
        if columns.iter().all(|&column| {
            native
                .fields()
                .get(column)
                .is_some_and(|field| field.name() == self.schema.field(column).name())
        }) {
            return Ok(Arc::clone(columns));
        }
        memory.try_grow(2 * size_of_val(columns.as_ref()) + 2 * size_of::<usize>())?;
        let mut native_columns = Vec::with_capacity(columns.len());
        for &column in columns.iter() {
            native_columns.push(native.index_of(self.schema.field(column).name())?);
        }
        Ok(Arc::from(native_columns))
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

    fn drops_absent(&self) -> bool {
        self.extrinsics()
    }

    /// Whether a scan drops the markers of empty bodies. Outcomes join extrinsics, and a marker
    /// is none.
    fn excludes_empty(&self, filters: &[Expr]) -> bool {
        self.outcomes.is_some() || (filters.iter().any(present_index) && self.drops_absent())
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

    fn scalar_storage(&self) -> bool {
        self.inputs.iter().all(|input| {
            input.typed.as_ref().and_then(|typed| typed.declared.storage.as_ref()).is_some_and(
                |storage| {
                    storage.fields().fields().iter().all(|field| {
                        field.data_type().primitive_width().is_some()
                            || matches!(field.data_type(), DataType::Boolean | DataType::Null)
                    })
                },
            )
        })
    }

    /// Body windows keep each block's native ordinal, and disjoint inputs never restart
    /// the ordinal in the same block at an input boundary.
    fn body_index(&self, schema: &SchemaRef) -> Option<usize> {
        let index = schema.fields().iter().position(|field| field.name() == "index")?;
        let disjoint = self.extrinsics()
            && self.inputs.array_windows().all(|[left, right]| {
                matches!((left.blocks(), right.blocks()), (Some(left), Some(right)) if left.end() < right.start())
            });
        if disjoint { Some(index) } else { None }
    }

    fn properties(
        &self,
        schema: &SchemaRef,
        limit: Option<usize>,
        target: usize,
    ) -> Arc<PlanProperties> {
        let ordered = self.ordered();
        let count = match ordered.as_ref() {
            Some(blocks) if self.block_shares > 0 && limit.is_none() => {
                let blocks = table::block_count(blocks);
                let count = table::partitions(blocks, target / self.block_shares);
                if count > 1 && blocks <= SMALL_SCALAR_RANGE && self.scalar_storage() {
                    1
                } else {
                    count
                }
            }
            Some(_) | None => 1,
        };
        let block = schema.fields().iter().position(|field| field.name() == "block");
        let block = block.filter(|_| ordered.is_some());
        let ascending = SortOptions { descending: false, nulls_first: false };
        let ordinal = block
            .and_then(|_| self.body_index(schema))
            .map(|index| PhysicalSortExpr::new(Arc::new(Column::new("index", index)), ascending));
        let order = block.map(|block| {
            core::iter::once(PhysicalSortExpr::new(
                Arc::new(Column::new("block", block)),
                ascending,
            ))
            .chain(ordinal)
        });
        Arc::new(PlanProperties::new(
            EquivalenceProperties::new_with_orderings(Arc::clone(schema), order),
            Partitioning::UnknownPartitioning(count),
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
        partition: usize,
    ) -> SendableRecordBatchStream {
        let fields = match scan {
            Some(scan) => Arc::clone(scan.properties.eq_properties.schema()),
            None => Arc::clone(&self.schema),
        };
        let source = Arc::clone(self);
        let scan = scan.cloned();
        if let Some((projection, reads)) =
            scan.as_ref().and_then(|scan| scan.outcome_read(partition))
        {
            return table::published_stream(
                "extrinsic outcomes",
                fields,
                Arc::clone(&context),
                move |output, active| {
                    let (body, charge) = outcome_output(output)?;
                    let bodies =
                        batches::batches(source, context, scan, blocks, counters, body, active)?;
                    Ok(crate::outcome::Batches::new(bodies, projection, charge, reads))
                },
            );
        }
        table::published_stream("history", fields, Arc::clone(&context), move |output, active| {
            let charge = table::charge(Arc::clone(output))?;
            batches::batches(source, context, scan, blocks, counters, charge, active)
        })
    }
}

/// Body batches and outcome columns share one absolute reservation for the stream.
fn outcome_output(output: &Arc<MemoryReservation>) -> Result<(Charge, Charge)> {
    let mut outcomes = table::charge(Arc::clone(output))?;
    Ok((outcomes.split(0), outcomes))
}

/// Whether `input` decodes its values under a declared storage or extrinsic table.
fn declares_value(input: &Input) -> bool {
    input.typed.as_ref().is_some_and(|typed| {
        typed.declared.storage.is_some() || typed.declared.extrinsics.is_some()
    })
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
        if let Some(selected) = crate::block::narrowed_bounds(filter, "block", blocks.clone()) {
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
        Arc::new(self.clone()).stream(ctx, None, None, None, 0)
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
        let typed_alignment = typed.aligned.as_deref();
        // reason: rows of a range holding more than one metadata decode under their run's.
        let typed = if typed.runs.is_empty() {
            vec![&typed.declared]
        } else {
            typed.runs.iter().map(|run| &run.declared).collect()
        };
        for Declared { metadata, storage, extrinsics, projection: _ } in typed {
            if programs.iter().any(|(identity, _)| *identity == metadata.identity()) {
                continue;
            }
            let selected = match (storage, extrinsics) {
                (Some(storage), _) => {
                    let paths = native_paths(typed_alignment, storage.value().field(), paths)?;
                    shukuzo_store::schema::Selected::storage(storage, &paths)
                }
                (None, Some(table)) => {
                    let paths = native_paths(typed_alignment, table.field(), paths)?;
                    shukuzo_store::schema::Selected::extrinsics(table, &paths)
                }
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

fn native_paths<'paths>(
    aligned: Option<&crate::storage::Aligned>,
    native: &arrow::datatypes::FieldRef,
    paths: &'paths [Vec<usize>],
) -> Result<std::borrow::Cow<'paths, [Vec<usize>]>> {
    let Some(aligned) = aligned else { return Ok(std::borrow::Cow::Borrowed(paths)) };
    let fields = aligned.fields();
    let field = fields.field_with_name("value")?;
    let native = native.data_type();
    let result = paths.iter().filter_map(|path| native_path(field.data_type(), native, path));
    Ok(std::borrow::Cow::Owned(result.collect()))
}

fn native_path(
    mut aligned: &DataType,
    mut native: &DataType,
    path: &[usize],
) -> Option<Vec<usize>> {
    let mut result = Vec::with_capacity(path.len());
    for &index in path {
        let (DataType::Struct(names), DataType::Struct(layout)) = (aligned, native) else {
            return None;
        };
        if let Some((_, tag)) = names.find("tag")
            && tag.data_type().is_string()
            && layout.find("tag").is_some_and(|(_, field)| field.data_type() == &DataType::UInt8)
        {
            return Some(result);
        }
        let field = names.get(index)?;
        let (position, target) = layout.find(field.name())?;
        result.push(position);
        aligned = field.data_type();
        native = target.data_type();
    }
    Some(result)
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
    outcomes: Option<Arc<crate::outcome::Projection>>,
    projection_memory: Arc<MemoryReservation>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
    fetch: Option<usize>,
    exclude_empty: bool,
    reverse: shukuzo_store::import::Direction,
    pruning: Vec<Arc<dyn PhysicalExpr>>,
}

/// One worker for a bounded ordered body read small enough for one decoder window.
pub(crate) fn serial_top(
    plan: &dyn ExecutionPlan,
    column: usize,
    fetch: usize,
) -> Option<Arc<dyn ExecutionPlan>> {
    let scan = plan.downcast_ref::<Scan>()?;
    let block_order = scan.schema().fields().get(column)?.name() == "block";
    if scan.properties.partitioning.partition_count() == 1 || !block_order {
        return None;
    }
    if !scan.source.extrinsics() || fetch > shukuzo_store::schema::batch_rows(&scan.source.schema) {
        return None;
    }
    let mut serial = scan.clone();
    serial.single_partition();
    Some(Arc::new(serial))
}

impl Scan {
    fn single_partition(&mut self) {
        self.properties = Arc::new(
            self.properties
                .as_ref()
                .clone()
                .with_partitioning(Partitioning::UnknownPartitioning(1)),
        );
    }

    fn outcome_read(
        &self,
        partition: usize,
    ) -> Option<(Arc<crate::outcome::Projection>, Option<datafusion::physical_plan::metrics::Count>)>
    {
        let projection = self.outcomes.as_ref()?;
        let reads = MetricBuilder::new(&self.metrics).counter("event_blocks_read", partition);
        Some((Arc::clone(projection), Some(reads)))
    }
}

impl DisplayAs for Scan {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if matches!(t, DisplayFormatType::Verbose)
            && let Some(blocks) = self.source.ordered()
        {
            return write!(
                f,
                "History inputs: blocks={}..={}, partitions={}",
                blocks.start(),
                blocks.end(),
                self.properties.partitioning.partition_count()
            );
        }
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
        // plainstyle-allow(receiver-type): DataFusion's `ExecutionPlan` declares this method with an `Arc<Self>` receiver.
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
            if scan.properties.partitioning.partition_count() > 1 {
                scan.single_partition();
            }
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
                outcomes: self.outcomes.clone(),
                projection_memory: Arc::clone(&self.projection_memory),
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
    // plainstyle-allow(receiver-type): DataFusion's `ExecutionPlan` declares this method with an `Arc<Self>` receiver.
    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        // A reset TopK owns a fresh filter; an old bound must not prune its next execution.
        Ok(Arc::new(Self {
            source: Arc::clone(&self.source),
            outcomes: self.outcomes.clone(),
            projection_memory: Arc::clone(&self.projection_memory),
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
        let count = self.properties.partitioning.partition_count();
        if partition >= count {
            return Err(DataFusionError::Internal(format!(
                "history partition {partition} outside {count}"
            )));
        }
        let blocks = if count == 1 {
            None
        } else {
            self.source.ordered().map(|blocks| table::block_partition(&blocks, partition, count))
        };
        let counters = native::Counters {
            reads: ["bytes_scanned", "payloads_read", "metadata_frames_read", "payloads_cached"]
                .map(|name| MetricBuilder::new(&self.metrics).counter(name, partition)),
            rows: MetricBuilder::new(&self.metrics).counter("rows_read", partition),
            partition,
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
            scan.source.stream(context, Some(&scan), blocks, Some(counters), partition)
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
    rows: &mut Vec<file::Version<'_>>,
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
    query_for(pool, "store reads")
}

pub(crate) fn query_for(pool: &Arc<dyn MemoryPool>, name: &'static str) -> Result<Arc<Budget>> {
    let MemoryLimit::Finite(limit) = pool.memory_limit() else {
        return Err(DataFusionError::ResourcesExhausted(String::from(
            "store reads require a finite query memory limit",
        )));
    };
    let memory = MemoryConsumer::new(name).register(pool);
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
