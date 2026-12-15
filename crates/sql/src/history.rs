use core::ops::RangeInclusive;
use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray as _, BooleanArray};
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
    BinaryExpr, Column, DynamicFilterPhysicalExpr, InListExpr, IsNotNullExpr, IsNullExpr, Literal,
    NotExpr,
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
use futures::TryStreamExt as _;
use shukuzo_core::memory::{Budget, Charge, MemoryError};
use shukuzo_core::merkle::Entry;
use shukuzo_kernel::limits::Depth;
use shukuzo_store::finality::Finalized;
use shukuzo_store::import::History;
use shukuzo_store::{ReadView, StoreError, file};

use crate::error::{self, SqlError};
use crate::relation::{self, Exact};
use crate::session::control::{BlockSet, StatementControl};
use crate::tables::Statement;
use crate::{block, session, status, table};

mod batches;
mod decode;
mod native;
mod projection;

pub(crate) use decode::timestamp_column;
pub(crate) use native::{KeyWrite, KeyWriteSpec, KeyWrites, key_writes};
pub(crate) use projection::ValuePaths;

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
    for crate::storage::Run { span, declared, removed } in runs {
        let entry = &declared.entry;
        let _ = entries.insert(entry.clone());
        let lookup = crate::storage::lookup(
            statement,
            name,
            &declared,
            keys,
            crate::storage::KeyScope::Prefix,
        )?;
        let prefix = match lookup {
            crate::storage::Lookup::Key(prefix) => prefix,
            crate::storage::Lookup::Scan => Vec::new(),
            crate::storage::Lookup::Missing => continue,
        };
        let relation =
            Relation::Changes { aligned: Arc::clone(aligned), prefix: prefix.clone(), removed };
        let exact_key = declared.hasher_count() == 0
            || (0..declared.hasher_count())
                .all(|part| keys.iter().any(|(index, _)| *index == part));
        let sub_spans = if exact_key {
            let mut range_charge = charge(&captured, 0).map_err(error::external("history"))?;
            let full_key = slot(entry, &prefix);
            statement
                .view
                .key_write_ranges(
                    &statement.tables.head,
                    entry,
                    &full_key,
                    &span,
                    &mut range_charge,
                )
                .map_err(error::external("history"))?
        } else {
            vec![span.clone()]
        };
        let typed = typed(&span, &relation, Some(Arc::clone(&declared)))?;
        for part in sub_spans {
            let Inputs { files, open, allocation } = capture_sources(
                &captured,
                entry,
                part.clone(),
                *part.start(),
                relation.input_history(),
            )?;
            reads.extend(inputs(&captured, entry, &part, typed.as_ref(), files, open, &allocation));
        }
    }
    // Each run's rows decode under its own declaration; one scan reads them all.
    let schema = block::time::fields(&table::views(&aligned.fields()));
    let plan = scan(statement, &schema, reads)?;
    status::table(statement, plan, Some(entries), blocks)
}

/// Batched D1 `AsOf` point lookup over `(key, block)` pairs, recording reads into `control`.
pub(crate) fn as_of_pairs(
    view: &ReadView,
    head: &Finalized,
    entry: &Entry,
    pairs: &[(Option<&[u8]>, u32)],
    provenance: shukuzo_store::availability::Provenance,
    admit: &mut Charge,
    control: Option<&StatementControl>,
) -> Result<Vec<Option<file::Row>>> {
    let (rows, reads) = view
        .point_pairs(head, entry, pairs, provenance, admit)
        .map_err(error::external("point"))?;
    if let Some(control) = control {
        let mut bytes: u64 = 0;
        for read in reads {
            bytes = bytes.saturating_add(read.bytes);
        }
        control.add_bytes(bytes);
        control.record_blocks(rows.iter().flatten().map(|row| row.block));
    }
    Ok(rows)
}

pub(crate) enum Relation {
    /// The stable block and ordinal fields, which need no typed body declaration.
    BodyPositions,
    /// The envelope members requested by a body statement, aligned across its code runs.
    AlignedBodies {
        aligned: Arc<crate::storage::Aligned>,
        declarations: Vec<Arc<crate::storage::BodyDeclaration>>,
    },
    /// Committed whole-item writes, optionally for one encoded suffix.
    Changes { aligned: Arc<crate::storage::Aligned>, prefix: Vec<u8>, removed: Option<Arc<str>> },
}

impl Relation {
    fn fields(&self) -> SchemaRef {
        let base = match self {
            Self::BodyPositions => table::views(&shukuzo_store::schema::extrinsics(
                &arrow::datatypes::Field::new("value", DataType::Binary, true),
            )),
            Self::Changes { aligned, prefix: _, removed: _ }
            | Self::AlignedBodies { aligned, declarations: _ } => table::views(&aligned.fields()),
        };
        if base.index_of("block").is_ok() { block::time::fields(&base) } else { base }
    }

    /// The versions a read of this relation captures: the writes for committed changes, every
    /// version otherwise.
    const fn input_history(&self) -> InputHistory {
        match self {
            Self::Changes { aligned: _, prefix: _, removed: _ } => InputHistory::Writes,
            Self::BodyPositions | Self::AlignedBodies { aligned: _, declarations: _ } => {
                InputHistory::All
            }
        }
    }
}

/// Reads each key's latest logical version before decoding its declared value.
pub(crate) fn point(
    statement: &Statement,
    entry: Entry,
    block: u32,
    declared: Option<Arc<crate::storage::Declaration>>,
    aligned: Option<Arc<crate::storage::Aligned>>,
    prefix: Option<Vec<u8>>,
) -> Result<LogicalPlan> {
    let keyless = declared.as_ref().is_some_and(|declared| declared.hasher_count() == 0);
    let (schema, typed) = point_schema(statement, block, declared, aligned)?;
    let exact = prefix.is_some() || keyless;
    let key = match prefix {
        Some(prefix) => prefix,
        None => entry_prefix(&entry),
    };
    let pool = Arc::clone(&statement.pool);
    let ss58 = crate::ss58::format(statement.tables.store.chain().ss58_format());
    let head = Arc::new(statement.tables.head.clone());
    let sources = statement
        .view
        .require_point(&statement.tables.head, &entry, block)
        .map_err(error::external("storage"))?;
    let inputs = query(&pool)?
        .charge(POINT_BYTES)
        .map_err(StoreError::from)
        .map_err(error::external("point"))?;
    let read = Read::Point {
        view: statement.view.clone(),
        head: Arc::clone(&head),
        sources: if exact { Some(Arc::new(sources)) } else { None },
        entry,
        block,
        blocks: 0..=block,
        prefix: key,
        exact,
        provenance: shukuzo_store::availability::Provenance::Reported,
        _inputs: Arc::new(inputs),
    };
    let table = HistoryTable {
        inputs: vec![Input { typed, read }],
        schema,
        selection: None,
        pool,
        ss58,
        view: Some(statement.view.clone()),
    };
    LogicalPlanBuilder::scan("point", provider_as_source(Arc::new(table)), None)?.build()
}

/// What the inputs of one point read hold beside its rows.
const POINT_BYTES: usize =
    3 * size_of::<Input>() + size_of::<Charge>() + 2 * size_of::<usize>() + 2 * HISTORY_TABLE_BYTES;

/// The key of `entry` that `suffix` completes.
pub(crate) fn slot(entry: &Entry, suffix: &[u8]) -> Vec<u8> {
    [entry_prefix(entry).as_slice(), suffix].concat()
}

/// The schema of a point read and the typing of its values: `declared` decodes them, and the
/// rows are raw without it.
fn point_schema(
    statement: &Statement,
    block: u32,
    declared: Option<Arc<crate::storage::Declaration>>,
    aligned: Option<Arc<crate::storage::Aligned>>,
) -> Result<(SchemaRef, Option<Arc<Typed>>)> {
    let Some(declared) = declared else {
        return Ok((shukuzo_store::schema::raw("key", "value"), None));
    };
    let aligned = match aligned {
        Some(aligned) => aligned,
        None => crate::storage::point_shape(
            Some(statement),
            &datafusion::common::TableReference::bare("point"),
            core::slice::from_ref(&declared),
            block,
        )?,
    };
    let fields = aligned.fields();
    Ok((block::time::fields(&table::views(&fields)), Some(point_typed(declared, Some(aligned)))))
}

/// What types the values of a point read.
fn point_typed(
    declared: Arc<crate::storage::Declaration>,
    aligned: Option<Arc<crate::storage::Aligned>>,
) -> Arc<Typed> {
    Arc::new(Typed {
        declared: Declared { storage: Some(declared), extrinsics: None, projection: None },
        prefix: Vec::new(),
        aligned,
        removed: None,
        columns: None,
        runs: Arc::from([]),
    })
}

/// The key prefix of `entry`'s items: a main entry's key, and none for the others.
fn entry_prefix(entry: &Entry) -> Vec<u8> {
    match entry {
        Entry::Main(key) => Vec::from(key.bytes()),
        Entry::Child(_) | Entry::Extrinsics | Entry::Index(_) => Vec::new(),
    }
}

/// Reads `entry` over `blocks` from block `from`. `postings` divides the blocks into runs of a
/// signer's extrinsics, each read through its postings where it has them and from its bodies
/// where it has none; without runs the blocks are read as one.
struct ScanRange<'entry> {
    entry: &'entry Entry,
    blocks: RangeInclusive<u32>,
    from: u32,
    schema: SchemaRef,
    input_history: InputHistory,
}

pub(crate) fn read(
    statement: &Statement,
    entry: &Entry,
    blocks: RangeInclusive<u32>,
    from: u32,
    relation: &Relation,
    point: Option<Arc<crate::storage::Declaration>>,
    postings: Vec<(RangeInclusive<u32>, Option<crate::lookup::Prepared>)>,
) -> Result<(RangeInclusive<u32>, LogicalPlan)> {
    let range = ScanRange {
        entry,
        blocks,
        from,
        schema: relation.fields(),
        input_history: relation.input_history(),
    };
    read_with_typed(statement, range, postings, |range| typed(range, relation, point))
}

fn read_with_typed<F: FnOnce(&RangeInclusive<u32>) -> Result<Option<Arc<Typed>>>>(
    statement: &Statement,
    range: ScanRange<'_>,
    postings: Vec<(RangeInclusive<u32>, Option<crate::lookup::Prepared>)>,
    resolve_typed: F,
) -> Result<(RangeInclusive<u32>, LogicalPlan)> {
    let ScanRange { entry, blocks, from, schema, input_history } = range;
    let captured = statement.captured();
    let runs = if postings.is_empty() { vec![(blocks.clone(), None)] } else { postings };
    let mut main = Vec::new();
    for (run, indexed) in runs {
        if let Some(indexed) = indexed {
            let read = Read::Indexed {
                postings: Arc::new(indexed),
                bodies: captured.blocks(),
                blocks: run,
            };
            main.push(Input { typed: None, read });
            continue;
        }
        // reason: a later run reads its blocks from its first.
        let first = if run.start() == blocks.start() { from } else { *run.start() };
        let Inputs { files, open, allocation } =
            capture_sources(&captured, entry, run.clone(), first, input_history)?;
        main.extend(inputs(&captured, entry, &run, None, files, open, &allocation));
    }
    // reason: the capture refuses blocks the store does not keep before their typing is read.
    let typed = resolve_typed(&blocks)?;
    for input in &mut main {
        input.typed.clone_from(&typed);
    }
    let plan =
        if main.is_empty() { table::empty(schema)? } else { scan(statement, &schema, main)? };
    Ok((blocks, plan))
}

/// The reads of `entry` over `blocks`: each group of `files` from its first block, then the open
/// blocks from `open`.
fn inputs(
    captured: &Arc<History>,
    entry: &Entry,
    blocks: &RangeInclusive<u32>,
    typed: Option<&Arc<Typed>>,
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

/// The typed decoding of a read over `blocks`, when `relation` is typed.
fn typed(
    blocks: &RangeInclusive<u32>,
    relation: &Relation,
    point: Option<Arc<crate::storage::Declaration>>,
) -> Result<Option<Arc<Typed>>> {
    match relation {
        Relation::BodyPositions => Ok(None),
        Relation::Changes { aligned, prefix, removed } => {
            let Some(declared) = point else {
                return Err(DataFusionError::Internal(String::from(
                    "storage changes require a declaration",
                )));
            };
            Ok(Some(Arc::new(Typed {
                declared: Declared { storage: Some(declared), extrinsics: None, projection: None },
                prefix: prefix.clone(),
                aligned: Some(Arc::clone(aligned)),
                removed: removed.clone(),
                columns: None,
                runs: Arc::from([]),
            })))
        }
        Relation::AlignedBodies { aligned, declarations } => {
            let Some(last) = declarations.last() else { return Ok(None) };
            let mut runs: Vec<Run> = Vec::new();
            for (index, declaration) in declarations.iter().enumerate() {
                let end = declarations
                    .get(index + 1)
                    .map_or(*blocks.end(), |next| next.first.saturating_sub(1).min(*blocks.end()));
                let span = declaration.first.max(*blocks.start())..=end;
                if span.is_empty() {
                    continue;
                }
                runs.push(Run {
                    blocks: span,
                    declared: Declared {
                        storage: None,
                        extrinsics: Some(Arc::clone(declaration)),
                        projection: None,
                    },
                });
            }
            if runs.len() == 1 {
                runs.clear();
            }
            Ok(Some(Arc::new(Typed {
                declared: Declared {
                    storage: None,
                    extrinsics: Some(Arc::clone(last)),
                    projection: None,
                },
                prefix: Vec::new(),
                aligned: Some(Arc::clone(aligned)),
                removed: None,
                columns: None,
                runs: Arc::from(runs),
            })))
        }
    }
}

/// Adds to `inputs` a read of each of `files`, in order, from `from` within `blocks`.
fn append(
    view: &Arc<History>,
    blocks: &RangeInclusive<u32>,
    typed: Option<&Arc<Typed>>,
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
fn scan(statement: &Statement, schema: &SchemaRef, inputs: Vec<Input>) -> Result<LogicalPlan> {
    let source = Arc::new(HistoryTable {
        inputs,
        schema: Arc::clone(schema),
        selection: None,
        pool: Arc::clone(&statement.pool),
        ss58: crate::ss58::format(statement.tables.store.chain().ss58_format()),
        view: Some(statement.view.clone()),
    });
    LogicalPlanBuilder::scan("history", provider_as_source(source), None)?.build()
}

/// A logical source remains valid while physical files are replaced.
struct Source {
    kind: file::Storage,
    blocks: RangeInclusive<u32>,
}

/// One entry's imported inputs over `blocks`, selected once for relational plans and native folds.
struct Inputs {
    /// Snapshot then changes files, each group with the first block it contributes.
    files: Vec<(Vec<Source>, u32)>,
    /// The first committed open block the range reads, when the overlay reaches it.
    open: Option<u32>,
    allocation: Arc<Charge>,
}

fn entry_bytes(entry: &Entry) -> Result<usize> {
    Ok(match entry {
        Entry::Main(shukuzo_core::merkle::Key::Short(key)) | Entry::Child(key) => key.len(),
        Entry::Index(path) => {
            let Some(mut bytes) = path.segments.len().checked_mul(size_of::<String>()) else {
                return Err(error::external("history")(SqlError::SizeOverflow));
            };
            for segment in &path.segments {
                let Some(total) = bytes.checked_add(segment.len()) else {
                    return Err(error::external("history")(SqlError::SizeOverflow));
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
    let mut allocation = charge(captured, plan_bytes).map_err(error::external("history"))?;
    let entry_bytes = entry_bytes(entry)?;
    let Some(grown) =
        entry_bytes.checked_mul(3).and_then(|bytes| bytes.checked_add(3 * size_of::<Input>()))
    else {
        return Err(error::external("history")(SqlError::SizeOverflow));
    };
    allocation.grow(grown).map_err(StoreError::from).map_err(error::external("history"))?;
    let mut files = Vec::new();
    captured
        .scan_sources(entry, required, |kind, span| {
            let skip_snapshot = match history {
                InputHistory::Writes => {
                    matches!(kind, file::Storage::Snapshot(_)) && *span.start() != 0
                }
                InputHistory::All => false,
            };
            if skip_snapshot {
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
        .map_err(error::external("history"))?;
    let allocation = Arc::new(allocation);
    Ok(select_sources(entry, blocks, from, files, allocation, captured.open_blocks()))
}

fn select_sources(
    entry: &Entry,
    blocks: RangeInclusive<u32>,
    from: u32,
    files: Vec<Source>,
    allocation: Arc<Charge>,
    open: Option<RangeInclusive<u32>>,
) -> Inputs {
    let mut snapshot = Vec::new();
    let mut changes = Vec::new();
    for source in files {
        match source.kind {
            file::Storage::Snapshot(_) => snapshot.push(source),
            file::Storage::Changes(_) => changes.push(source),
        }
    }
    let after = match snapshot.first() {
        Some(file) if !matches!(entry, Entry::Extrinsics) => u64::from(*file.blocks.start()) + 1,
        Some(_) | None => 0,
    };
    snapshot.retain(|file| *file.blocks.end() >= from);
    // reason: changes after the snapshot are read only where the blocks reach past it.
    let start = after.max(u64::from(from));
    changes
        .retain(|file| u64::from(*file.blocks.end()) >= start && start <= u64::from(*blocks.end()));
    let groups = [(snapshot, u64::from(from)), (changes, start)]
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
    Inputs { files: groups, open, allocation }
}

const HISTORY_TABLE_BYTES: usize = size_of::<HistoryTable>() + 2 * size_of::<usize>();

/// The reservation that holds the value paths a statement reads.
#[derive(Clone)]
struct Selection {
    _memory: Arc<MemoryReservation>,
    paths: Arc<[Vec<usize>]>,
}

#[derive(Clone)]
struct HistoryTable {
    inputs: Vec<Input>,
    schema: SchemaRef,
    /// The `value` paths the statement reads, which `schema` declares; none decodes the whole value.
    selection: Option<Selection>,
    /// The statement's pool, which admits the narrowed schema of a selection.
    pool: Arc<dyn MemoryPool>,
    ss58: Option<shukuzo_core::ss58::Format>,
    view: Option<ReadView>,
}

/// One read of a scan, and the metadata that types its values where they are typed.
#[derive(Clone)]
struct Input {
    /// Shared by the inputs of one group, which a plan projects once.
    typed: Option<Arc<Typed>>,
    read: Read,
}

#[derive(Clone)]
enum Read {
    Point {
        /// The pinned publication used on poll for bounded `AsOf` scans and exact lookups.
        view: ReadView,
        head: Arc<Finalized>,
        /// The store's proof that it keeps the entry at the block and its read of one key there,
        /// where planning read one key.
        sources: Option<Arc<shukuzo_store::availability::Sources>>,
        entry: Entry,
        block: u32,
        blocks: RangeInclusive<u32>,
        prefix: Vec<u8>,
        exact: bool,
        /// Whether the statement selects `block` or `timestamp`, whose write a flat row derives.
        provenance: shukuzo_store::availability::Provenance,
        _inputs: Arc<Charge>,
    },
    File {
        view: Arc<History>,
        kind: file::Storage,
        blocks: RangeInclusive<u32>,
        _allocation: Option<Arc<Charge>>,
    },
    /// The extrinsics a signer's postings name within `blocks`, read from `bodies`.
    Indexed {
        postings: Arc<crate::lookup::Prepared>,
        bodies: Arc<shukuzo_store::import::Blocks>,
        blocks: RangeInclusive<u32>,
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

impl Typed {
    fn uses_errors(&self) -> bool {
        self.aligned.as_ref().is_some_and(|aligned| aligned.uses_errors())
    }
}

/// What one declaration carries for the entry, and how its rows decode.
#[derive(Clone)]
struct Declared {
    storage: Option<Arc<crate::storage::Declaration>>,
    extrinsics: Option<Arc<crate::storage::BodyDeclaration>>,
    projection: Option<decode::Recipe>,
}

/// One run of blocks typed by one declaration.
#[derive(Clone)]
struct Run {
    blocks: RangeInclusive<u32>,
    declared: Declared,
}

fn decoder_declaration(
    storage: Option<&Arc<crate::storage::Declaration>>,
    extrinsics: Option<&Arc<crate::storage::BodyDeclaration>>,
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
        self.plan(&state.runtime_env().memory_pool, projection, filters, limit)
    }
}

impl HistoryTable {
    /// The plan of this table's inputs under `projection` and `filters`, its memory held in
    /// `pool`.
    fn plan(
        &self,
        pool: &Arc<dyn MemoryPool>,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let decoded = self.inputs.iter().all(declares_value);
        let projection_memory = projection::memory(projection, pool)?;
        let typed_columns: Option<Arc<[usize]>> =
            projection.filter(|_| decoded).map(|columns| Arc::from(columns.as_slice()));
        let include_timestamp = self.needs_timestamp(projection);
        let mut inputs =
            self.prepared(projection, filters, typed_columns.as_ref(), &projection_memory)?;
        let schema = match projection.filter(|_| decoded || inputs.is_empty()) {
            Some(columns) => Arc::new(self.schema.project(columns)?),
            None => Arc::clone(&self.schema),
        };
        if inputs.is_empty() {
            return Ok(Arc::new(EmptyExec::new(schema)));
        }
        #[expect(
            clippy::disallowed_methods,
            reason = "inputs that start at the same block keep the order their sources were selected in"
        )]
        inputs.sort_by_key(|input| input.blocks().map(|blocks| *blocks.start()));
        let uses_errors =
            inputs.iter().any(|input| input.typed.as_deref().is_some_and(Typed::uses_errors));
        let view = if include_timestamp || uses_errors { self.view.clone() } else { None };
        let source = Arc::new(Self {
            inputs,
            schema,
            selection: self.selection.clone(),
            pool: Arc::clone(&self.pool),
            ss58: self.ss58,
            view,
        });
        let properties = source.properties();
        let plan: Arc<dyn ExecutionPlan> = Arc::new(Scan {
            source,
            projection_memory,
            properties,
            metrics: ExecutionPlanMetricsSet::new(),
            fetch: limit,
            exclude_empty: filters.iter().any(present_index) && self.drops_absent(),
            reverse: shukuzo_store::import::Direction::Forward,
            pruning: Vec::new(),
        });
        match projection.filter(|_| !decoded) {
            Some(columns) => self.select(plan, columns),
            None => Ok(plan),
        }
    }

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

    /// The inputs read under `projection` and `filters`, without those whose blocks are all
    /// excluded; the typing of each group decodes `columns`, projected once into `memory`.
    fn prepared(
        &self,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        columns: Option<&Arc<[usize]>>,
        memory: &Arc<MemoryReservation>,
    ) -> Result<Vec<Input>> {
        let mut inputs = Vec::with_capacity(self.inputs.len());
        let literal = value_literal(filters)?;
        let mut shapes = decode::Shapes::new(Arc::clone(memory), self.ss58, literal);
        // reason: the inputs of one group are adjacent and share their typing.
        let mut group: Option<(&Arc<Typed>, Arc<Typed>)> = None;
        let needs_time = self.needs_timestamp(projection);
        let has_time_filter = filters.iter().any(|filter| {
            relation::span(filter, "timestamp", block::time::literal, session::STATEMENT).is_some()
        });
        for original in &self.inputs {
            let mut input = original.clone();
            self.provenance(&mut input, projection);
            let time_check =
                if needs_time || has_time_filter { TimeCheck::Needed } else { TimeCheck::Unused };
            if self.narrow_input(&mut input, filters, time_check)? {
                continue;
            }
            if let Some(typed) = &original.typed {
                input.typed = Some(match &group {
                    Some((shared, projected)) if Arc::ptr_eq(shared, typed) => {
                        Arc::clone(projected)
                    }
                    Some(_) | None => {
                        let projected =
                            Arc::new(self.projected(typed, columns, memory, &mut shapes)?);
                        group = Some((typed, Arc::clone(&projected)));
                        projected
                    }
                });
            }
            inputs.push(input);
        }
        Ok(inputs)
    }

    /// `typed` decoding the `columns` a scan reads, its shapes held in `memory`.
    fn projected(
        &self,
        typed: &Typed,
        columns: Option<&Arc<[usize]>>,
        memory: &Arc<MemoryReservation>,
        shapes: &mut decode::Shapes,
    ) -> Result<Typed> {
        let mut typed = typed.clone();
        typed.columns = columns.cloned();
        if columns.is_some_and(|columns| columns.is_empty()) {
            return Ok(typed);
        }
        let target = match columns {
            Some(columns) => Arc::new(self.schema.project(columns)?),
            None => Arc::clone(&self.schema),
        };
        let value_paths = self.selection.as_ref().map(|selection| selection.paths.as_ref());
        if typed.runs.is_empty() {
            let declared = &mut typed.declared;
            let declaration =
                decoder_declaration(declared.storage.as_ref(), declared.extrinsics.as_ref());
            if let Some(declaration) = declaration {
                declared.projection = Some(shapes.recipe(
                    declaration,
                    typed.columns.as_ref(),
                    &target,
                    typed.aligned.as_deref(),
                    value_paths,
                    typed.removed.is_some(),
                )?);
            }
            return Ok(typed);
        }
        memory.try_grow(2 * size_of_val(typed.runs.as_ref()))?;
        let mut runs = Vec::from(typed.runs.as_ref());
        for Run { blocks: _, declared } in &mut runs {
            let Some(declaration) =
                decoder_declaration(declared.storage.as_ref(), declared.extrinsics.as_ref())
            else {
                continue;
            };
            declared.projection = Some(shapes.recipe(
                declaration,
                typed.columns.as_ref(),
                &target,
                typed.aligned.as_deref(),
                value_paths,
                typed.removed.is_some(),
            )?);
        }
        typed.runs = Arc::from(runs);
        Ok(typed)
    }

    fn needs_timestamp(&self, projection: Option<&Vec<usize>>) -> bool {
        let Ok(index) = self.schema.index_of("timestamp") else { return false };
        match projection {
            Some(columns) => columns.contains(&index),
            None => true,
        }
    }

    /// Narrows `input` by `block` and `timestamp` filters, checking clock coverage whenever
    /// `timestamp` is projected or filtered; returns true when no blocks remain.
    fn narrow_input(
        &self,
        input: &mut Input,
        filters: &[Expr],
        check_time: TimeCheck,
    ) -> Result<bool> {
        match &mut input.read {
            Read::File { blocks, view: _, kind: _, _allocation: _ }
            | Read::Indexed { blocks, postings: _, bodies: _ } => {
                if blocks.is_empty() {
                    return Ok(false);
                }
                let mut selected = narrowed(blocks.clone(), filters);
                if check_time == TimeCheck::Needed
                    && let Some(view) = &self.view
                {
                    let clock = view.clock().map_err(error::external("timestamp"))?;
                    selected = narrow_by_time(clock.as_ref(), selected, filters)?;
                    block::time::require(clock.as_ref(), &selected, "block")?;
                }
                *blocks = selected;
                Ok(blocks.is_empty())
            }
            Read::Point {
                blocks,
                view: _,
                head: _,
                sources: _,
                entry: _,
                block: _,
                prefix: _,
                exact: _,
                provenance: _,
                _inputs: _,
            } => {
                let mut selected = narrowed(blocks.clone(), filters);
                if selected.is_empty() {
                    return Ok(true);
                }
                if let Some(view) = &self.view
                    && filters.iter().any(|filter| {
                        relation::span(
                            filter,
                            "timestamp",
                            block::time::literal,
                            session::STATEMENT,
                        )
                        .is_some()
                    })
                {
                    let clock = view.clock().map_err(error::external("timestamp"))?;
                    selected = narrow_by_time(clock.as_ref(), selected, filters)?;
                    block::time::require(clock.as_ref(), &selected, "block")?;
                    if selected.is_empty() {
                        return Ok(true);
                    }
                }
                *blocks = selected;
                Ok(false)
            }
        }
    }

    /// Sets the provenance a point read reports: a statement reading `block` or `timestamp` needs
    /// a flat row's write, which the held files' version metadata name.
    fn provenance(&self, input: &mut Input, projection: Option<&Vec<usize>>) {
        if let Read::Point {
            provenance,
            view: _,
            head: _,
            sources: _,
            entry: _,
            block: _,
            blocks: _,
            prefix: _,
            exact: _,
            _inputs: _,
        } = &mut input.read
        {
            let needs_block = match projection {
                Some(columns) => {
                    let block_column = self.schema.index_of("block").ok();
                    let time = self.schema.index_of("timestamp").ok();
                    block_column.is_some_and(|index| columns.contains(&index))
                        || time.is_some_and(|index| columns.contains(&index))
                }
                None => {
                    self.schema.index_of("block").is_ok()
                        || self.schema.index_of("timestamp").is_ok()
                }
            };
            *provenance = if needs_block {
                shukuzo_store::availability::Provenance::Reported
            } else {
                shukuzo_store::availability::Provenance::Applied
            };
        }
    }

    /// Whether the source answers `filter` exactly: a block or timestamp bound over inputs read
    /// over block ranges, or the presence of an element index where absent rows are dropped.
    fn pushdown(&self, filter: &Expr) -> TableProviderFilterPushDown {
        let ranged = self.inputs.iter().all(|input| input.blocks().is_some());
        let by_block = ranged && block::exact_number_filter(filter, "block");
        let by_time = ranged
            && matches!(
                relation::span(filter, "timestamp", block::time::literal, session::STATEMENT),
                Some((_, Exact::Yes))
            );
        let by_index = self.drops_absent() && present_index(filter);
        if by_block || by_time || by_index {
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
                } | Read::Indexed { postings: _, bodies: _, blocks: _ }
            )
        })
    }

    fn drops_absent(&self) -> bool {
        self.extrinsics()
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

    /// Body windows keep each block's native ordinal, and disjoint inputs never restart
    /// the ordinal in the same block at an input boundary.
    fn body_index(&self) -> Option<usize> {
        let index = self.schema.fields().iter().position(|field| field.name() == "index")?;
        let disjoint = self.extrinsics()
            && self.inputs.array_windows().all(|[left, right]| {
                matches!((left.blocks(), right.blocks()), (Some(left), Some(right)) if left.end() < right.start())
            });
        if disjoint { Some(index) } else { None }
    }

    fn properties(&self) -> Arc<PlanProperties> {
        let ordered = self.ordered();
        let block = self.schema.fields().iter().position(|field| field.name() == "block");
        let block = block.filter(|_| ordered.is_some());
        let ascending = SortOptions { descending: false, nulls_first: false };
        let ordinal = block
            .and_then(|_| self.body_index())
            .map(|index| PhysicalSortExpr::new(Arc::new(Column::new("index", index)), ascending));
        let order = block.map(|block| {
            core::iter::once(PhysicalSortExpr::new(
                Arc::new(Column::new("block", block)),
                ascending,
            ))
            .chain(ordinal)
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
        counters: Option<native::Counters>,
    ) -> SendableRecordBatchStream {
        let fields = Arc::clone(&self.schema);
        let source = Arc::clone(self);
        let scan = scan.cloned();
        table::published_stream("history", fields, Arc::clone(&context), move |output| {
            let charge = table::charge(Arc::clone(output))?;
            batches::batches(source, context, scan, counters, charge)
        })
    }
}

/// Whether `input` decodes its values under a declared storage or extrinsic table.
fn declares_value(input: &Input) -> bool {
    input.typed.as_ref().is_some_and(|typed| {
        typed.declared.storage.is_some() || typed.declared.extrinsics.is_some()
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TimeCheck {
    Needed,
    Unused,
}

fn narrow_by_time(
    clock: &shukuzo_store::Clock,
    mut selected: RangeInclusive<u32>,
    filters: &[Expr],
) -> Result<RangeInclusive<u32>> {
    for filter in filters {
        if let Some((times, _)) =
            relation::span(filter, "timestamp", block::time::literal, session::STATEMENT)
            && !selected.is_empty()
        {
            selected = block::time::narrowed(clock, selected, &times, filter, "block")?;
        }
    }
    Ok(selected)
}

fn narrowed(mut blocks: RangeInclusive<u32>, filters: &[Expr]) -> RangeInclusive<u32> {
    for filter in filters {
        if let Some(selected) = block::narrowed_bounds(filter, "block", blocks.clone()) {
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
        Arc::new(self.clone()).stream(ctx, None, None)
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Scan {
    source: Arc<HistoryTable>,
    projection_memory: Arc<MemoryReservation>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
    fetch: Option<usize>,
    exclude_empty: bool,
    reverse: shukuzo_store::import::Direction,
    pruning: Vec<Arc<dyn PhysicalExpr>>,
}

impl Scan {
    pub(crate) fn describe(&self) -> Result<Option<String>> {
        let Some(first) = self.source.inputs.first() else { return Ok(None) };
        let storage = first.typed.as_ref().and_then(|typed| typed.declared.storage.as_ref());
        let mut detail = match storage {
            Some(declared) => format!("{} ", declared.name),
            None if self.source.extrinsics() => String::from("extrinsics "),
            None => String::from("history "),
        };
        let point = first.point_read();
        let keys = if point.is_none() { self.dynamic_keys()? } else { None };
        if keys == Some(1) {
            detail.push_str("blocks depend on a filter computed during execution");
        } else {
            let selected = self.planned_blocks(point.map(|(block, _)| block))?;
            if selected.ranges().next().is_none() {
                return Ok(None);
            }
            let runs = self.runtimes(&selected);
            detail.push_str(&session::execution::spans(selected.ranges(), runs));
            if keys.is_some() {
                detail.push_str(", filter on several keys computed during execution");
            }
        }
        if self.source.inputs.iter().any(Input::indexed) {
            detail.push_str(", signer key given");
        } else if matches!(point, Some((_, true)))
            && storage.is_some_and(|declared| declared.hasher_count() > 0)
        {
            detail.push_str(", key given");
        } else if first.typed.as_ref().is_some_and(|typed| !typed.prefix.is_empty()) {
            detail.push_str(", key prefix given");
        }
        Ok(Some(detail))
    }

    /// Only a filter on block alone is certain to supply a block predicate.
    fn dynamic_keys(&self) -> Result<Option<usize>> {
        let mut count = None;
        for filter in &self.pruning {
            if filter.exists(|expr| {
                if !expr.is::<DynamicFilterPhysicalExpr>() {
                    return Ok(false);
                }
                let keys = expr.children();
                if keys.iter().any(|key| {
                    key.downcast_ref::<Column>().is_some_and(|column| column.name() == "block")
                }) {
                    count = Some(keys.len());
                }
                Ok(count == Some(1))
            })? {
                break;
            }
        }
        Ok(count)
    }

    fn runtimes(&self, selected: &BlockSet) -> Option<usize> {
        let mut declarations = BTreeSet::new();
        for input in &self.source.inputs {
            let typed = input.typed.as_ref()?;
            if typed.removed.is_some()
                || input.blocks().is_some_and(|range| !overlaps(selected, range))
            {
                continue;
            }
            if let Some(storage) = &typed.declared.storage {
                let _ = declarations.insert(storage.first);
            }
            if let Some(body) = &typed.declared.extrinsics {
                // All body files share their runs. The last declaration also types a single run.
                if selected.ranges().any(|range| body.first <= *range.end()) {
                    let _ = declarations.insert(body.first);
                }
                declarations.extend(
                    typed
                        .runs
                        .iter()
                        .filter(|run| overlaps(selected, &run.blocks))
                        .filter_map(|run| run.declared.extrinsics.as_ref())
                        .map(|declared| declared.first),
                );
                break;
            }
        }
        if declarations.is_empty() { None } else { Some(declarations.len()) }
    }

    fn planned_blocks(&self, point: Option<u32>) -> Result<BlockSet> {
        let mut spans = BlockSet::default();
        if let Some(block) = point {
            spans.insert_range(block..=block);
            return Ok(spans);
        }
        let filters = admitting(&self.pruning)?;
        let mut files = BlockSet::default();
        for input in &self.source.inputs {
            let Some(range) = input.blocks() else { continue };
            if !filters.is_empty() && !input.indexed() {
                files.insert_range(range.clone());
            } else if filters.is_empty() || selected(input, &filters)? {
                spans.insert_range(range.clone());
            }
        }
        if files.ranges().next().is_some() {
            filter_blocks(&files, &filters, &mut spans)?;
        }
        Ok(spans)
    }
}

fn overlaps(selected: &BlockSet, blocks: &RangeInclusive<u32>) -> bool {
    selected.ranges().any(|range| crate::preparation::overlap(range, blocks).is_some())
}

/// An admitted comparison changes truth only at an integer literal or just above it.
/// Evaluate the same mask as the scan once at the start of each such interval.
fn filter_blocks(
    spans: &BlockSet,
    filters: &[Arc<dyn PhysicalExpr>],
    selected: &mut BlockSet,
) -> Result<()> {
    let mut cuts = BTreeSet::new();
    for filter in filters {
        let _ = filter.apply(|expr| {
            if let Some(ScalarValue::UInt32(Some(value))) =
                expr.downcast_ref::<Literal>().map(Literal::value)
            {
                let _ = cuts.insert(*value);
                let _ = cuts.insert(value.saturating_add(1));
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
    }
    let mut intervals = Vec::new();
    for span in spans.ranges() {
        let mut start = *span.start();
        #[expect(clippy::disallowed_methods, reason = "a block set holds only nonempty spans")]
        for &cut in cuts.range(span.clone()) {
            if start < cut {
                intervals.push(start..=cut - 1);
                start = cut;
            }
        }
        intervals.push(start..=*span.end());
    }
    let starts = intervals.iter().map(|span| *span.start());
    let mask = block_mask(arrow::array::UInt32Array::from_iter_values(starts), filters)?;
    // reason: the mask has one entry for the start of each interval.
    for (range, admitted) in intervals.into_iter().zip(&mask) {
        if admitted == Some(true) {
            selected.insert_range(range);
        }
    }
    Ok(())
}

impl DisplayAs for Scan {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let inputs = self.source.inputs.as_slice();
        let name = match inputs {
            [
                Input {
                    typed: _,
                    read:
                        Read::Point {
                            view: _,
                            head: _,
                            sources: _,
                            entry: _,
                            block: _,
                            blocks: _,
                            prefix: _,
                            exact: _,
                            provenance: _,
                            _inputs: _,
                        },
                },
            ] => "History latest keys",
            _ if inputs.iter().any(Input::indexed) => "History indexed inputs",
            _ => "History inputs",
        };
        if matches!(t, DisplayFormatType::Verbose)
            && let Some(blocks) = self.source.ordered()
        {
            return write!(f, "{name}: blocks={}..={}", blocks.start(), blocks.end());
        }
        write!(f, "{name}")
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
            scan.source.stream(context, Some(&scan), Some(counters))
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
        if let Some(implied) = implied(&filter, &schema, session::STATEMENT)? {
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
            && block::physical_bounds(filter, &schema, "block", blocks.clone())?.is_none()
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
    let admitted =
        block_mask(arrow::array::UInt32Array::from_iter_values(first_blocks), admitting)?;
    // reason: rows arrive grouped by block, in the order of the block column.
    let mut at = 0;
    // reason: the early return above leaves rows nonempty.
    let mut previous = rows.first().expect("rows are nonempty past the early return").block;
    rows.retain(|row| admits(row.block, &mut previous, &mut at, &admitted));
    let _ = memory.free();
    Ok(())
}

fn block_mask(
    numbers: arrow::array::UInt32Array,
    admitting: &[Arc<dyn PhysicalExpr>],
) -> Result<BooleanArray> {
    let batch = arrow::array::RecordBatch::try_new(blocks(), vec![Arc::new(numbers)])?;
    let mut admitted = BooleanArray::from(vec![true; batch.num_rows()]);
    for conjunct in admitting {
        let mask = conjunct.evaluate(&batch)?.into_array(batch.num_rows())?;
        admitted = arrow::compute::and(&admitted, mask.as_boolean())?;
    }
    Ok(admitted)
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

fn value_literal(filters: &[Expr]) -> Result<Option<ArrayRef>> {
    let Some(value) =
        filters.iter().filter_map(|filter| value_equality(filter, session::STATEMENT)).next()
    else {
        return Ok(None);
    };
    Ok(Some(value.to_array()?))
}

fn value_equality(filter: &Expr, depth: Depth) -> Option<&ScalarValue> {
    let below = depth.descend()?;
    let Expr::BinaryExpr(expr) = filter else { return None };
    if expr.op == Operator::And {
        return match value_equality(&expr.left, below) {
            Some(value) => Some(value),
            None => value_equality(&expr.right, below),
        };
    }
    if expr.op != Operator::Eq {
        return None;
    }
    let other = if is_value_column(&expr.left) {
        &expr.right
    } else if is_value_column(&expr.right) {
        &expr.left
    } else {
        return None;
    };
    let Expr::Literal(value, _) = other.as_ref() else { return None };
    if value.is_null() { None } else { Some(value) }
}

fn is_value_column(expr: &Expr) -> bool {
    matches!(expr, Expr::Column(column) if column.name == "value")
}

impl Input {
    fn point_read(&self) -> Option<(u32, bool)> {
        if let Read::Point {
            block,
            exact,
            view: _,
            head: _,
            sources: _,
            entry: _,
            blocks: _,
            prefix: _,
            provenance: _,
            _inputs: _,
        } = &self.read
        {
            Some((*block, *exact))
        } else {
            None
        }
    }

    /// Whether this input reads its rows through index postings.
    const fn indexed(&self) -> bool {
        matches!(self.read, Read::Indexed { postings: _, bodies: _, blocks: _ })
    }

    fn blocks(&self) -> Option<&RangeInclusive<u32>> {
        match &self.read {
            Read::File { blocks, view: _, kind: _, _allocation: _ }
            | Read::Indexed { blocks, postings: _, bodies: _ } => Some(blocks),
            Read::Point {
                view: _,
                head: _,
                sources: _,
                entry: _,
                block: _,
                blocks: _,
                prefix: _,
                exact: _,
                provenance: _,
                _inputs: _,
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
    let memory = Arc::new(MemoryConsumer::new(name).register(pool));
    let record = Arc::clone(&memory);
    let budget = Budget::with_account(
        limit,
        move |bytes| {
            memory.try_resize(bytes).map_err(|error| MemoryError::Reservation(Box::new(error)))
        },
        move |bytes| record.resize(bytes),
    )
    .map_err(StoreError::from)
    .map_err(error::external("tables"))?;
    Ok(Arc::new(budget))
}

pub(crate) fn charge(history: &History, bytes: usize) -> Result<Charge, StoreError> {
    let blocks = history.blocks();
    let budget = blocks.budget().ok_or(StoreError::MissingAdmission)?;
    Ok(budget.charge(bytes)?)
}

#[cfg(test)]
pub(crate) mod tests;
