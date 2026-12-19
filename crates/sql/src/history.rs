use core::num::{NonZeroU32, NonZeroUsize};
use core::ops::RangeInclusive;
use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray as _, BooleanArray};
use arrow::datatypes::{DataType, SchemaRef};
use datafusion::catalog::TableProvider;
use datafusion::catalog::view::ViewTable;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode as _, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result, ScalarValue};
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
use datafusion::physical_expr::{PhysicalExpr, PhysicalSortExpr, ScalarFunctionExpr};
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation, PushedDown,
};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricBuilder, MetricsSet};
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
use shukuzo_store::import::{Direction, History, Occurrence};
use shukuzo_store::{ReadView, StoreError, file};

use crate::boundary::{self, Client, Handle};
use crate::predicate::{self, Predicate};
use crate::session::control::{BlockSet, StatementControl};
use crate::tables::Statement;
use crate::{block, error, relation, session, status, table};

mod batches;
mod decode;
mod native;
mod projection;

pub(crate) use native::{KeyWrite, KeyWriteSpec, KeyWrites, key_writes};
pub(crate) use projection::ValuePaths;

pub(crate) fn changes(
    statement: &Statement,
    runs: Vec<crate::storage::Run>,
    kept: Vec<RangeInclusive<u32>>,
    blocks: RangeInclusive<u32>,
    keys: &[(usize, ScalarValue)],
    aligned: &Arc<crate::storage::Aligned>,
    selected: &Arc<crate::storage::Declaration>,
) -> Result<ViewTable> {
    let source = Source::Pinned(Arc::clone(&statement.client));
    let mut entries = BTreeSet::new();
    let mut reads = change_boundaries(&source, kept, &blocks, aligned, selected);
    let mut leading = Vec::with_capacity(keys.len());
    for part in 0..keys.len() {
        let Some((_, value)) = keys.iter().find(|(index, _)| *index == part) else { break };
        leading.push(value.clone());
    }
    let leading = Arc::<[ScalarValue]>::from(leading);
    let first = aligned.first().unwrap_or(0);
    for crate::storage::Run { span, declared, removed } in runs {
        let entry = &declared.entry;
        let _ = entries.insert(entry.clone());
        let mut interval = (*span.start()).max(first)..=*span.end();
        if interval.is_empty() {
            continue;
        }
        let lookup =
            crate::storage::lookup(statement, &declared, keys, crate::storage::KeyScope::Prefix)?;
        let prefix = match lookup {
            crate::storage::Lookup::Key(prefix) => prefix,
            crate::storage::Lookup::Scan => Vec::new(),
            crate::storage::Lookup::Missing => continue,
        };
        let typed = Arc::new(Typed {
            declared: Declared::Storage(Arc::clone(&declared)),
            prefix,
            keys: Arc::clone(&leading),
            aligned: Some(Arc::clone(aligned)),
            removed,
        });
        // Genesis records its writes in a snapshot.
        if interval.contains(&0) {
            reads.push(Input {
                typed: Some(Arc::clone(&typed)),
                read: Read::Range {
                    source: source.clone(),
                    kind: file::Storage::Snapshot(entry.clone()),
                    blocks: 0..=0,
                },
            });
            interval = 1..=*interval.end();
        }
        if !interval.is_empty() {
            reads.push(Input {
                typed: Some(typed),
                read: Read::Range {
                    source: source.clone(),
                    kind: file::Storage::Changes(entry.clone()),
                    blocks: interval,
                },
            });
        }
    }
    // Each run's rows decode under its own declaration; one scan reads them all.
    let schema = block::time::fields(&aligned.fields());
    let plan = scan(statement, &schema, reads)?;
    status::table(statement, plan, Some(entries), blocks)
}

fn change_boundaries(
    source: &Source,
    kept: Vec<RangeInclusive<u32>>,
    blocks: &RangeInclusive<u32>,
    aligned: &Arc<crate::storage::Aligned>,
    selected: &Arc<crate::storage::Declaration>,
) -> Vec<Input> {
    let mut reads = Vec::new();
    let first = aligned.first().unwrap_or(0);
    let mut rest = Some(blocks.clone());
    for part in kept {
        let start = *rest.as_ref().expect("write ranges are disjoint").start();
        if start < *part.start() {
            reads.push(Input {
                typed: None,
                read: Read::Missing { blocks: start..=*part.start() - 1 },
            });
        }
        if *part.start() < first {
            reads.push(Input {
                typed: Some(point_typed(Arc::clone(selected), Some(Arc::clone(aligned)))),
                read: Read::Range {
                    source: source.clone(),
                    kind: file::Storage::Changes(selected.entry.clone()),
                    blocks: *part.start()..=(*part.end()).min(first - 1),
                },
            });
        }
        rest = after(&(*part.start()..=*blocks.end()), &part, Direction::Forward);
    }
    if let Some(gap) = rest {
        reads.push(Input { typed: None, read: Read::Missing { blocks: gap } });
    }
    reads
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
    let client = boundary::loopback(view.clone(), head, None)?;
    let mut keys = Vec::with_capacity(pairs.len());
    for &(key, block) in pairs {
        keys.push((key.map(Vec::from), block));
    }
    let (rows, reads) = client
        .point_pairs(entry.clone(), keys, provenance)
        .map_err(|error| error.into_error().context("point"))?;
    let mut held = rows.capacity() * size_of::<Option<file::Row>>();
    for row in rows.iter().flatten() {
        held += row.capacity();
    }
    admit.grow(held).map_err(StoreError::from).map_err(error::external("point"))?;
    if let Some(control) = control {
        let mut bytes: u64 = 0;
        for read in reads {
            bytes = bytes.saturating_add(read.bytes);
        }
        control.add_bytes_fetched(bytes);
        control.record_blocks(rows.iter().flatten().map(|row| row.block));
    }
    Ok(rows)
}

pub(crate) fn row_limit(bound: NonZeroUsize) -> NonZeroU32 {
    NonZeroU32::try_from(bound).unwrap_or(NonZeroU32::MAX)
}

pub(crate) fn first(blocks: &RangeInclusive<u32>, direction: Direction) -> u32 {
    match direction {
        Direction::Forward => *blocks.start(),
        Direction::Reverse => *blocks.end(),
    }
}

pub(crate) fn coverage(
    view: &ReadView,
    blocks: &RangeInclusive<u32>,
    direction: Direction,
) -> RangeInclusive<u32> {
    file_span(view.store().chain().blocks_per_file(), blocks, direction)
}

fn file_span(
    width: u32,
    blocks: &RangeInclusive<u32>,
    direction: Direction,
) -> RangeInclusive<u32> {
    let (first, last) = (*blocks.start(), *blocks.end());
    match direction {
        Direction::Forward => first..=last.min((first / width * width).saturating_add(width - 1)),
        Direction::Reverse => first.max(last / width * width)..=last,
    }
}

/// A node reader held until the last consumer of its deliveries drops it.
#[clippy::has_significant_drop]
pub(crate) struct Capture {
    pub client: Arc<Client>,
    pub id: Handle,
}

impl Drop for Capture {
    fn drop(&mut self) {
        let (Ok(()) | Err(_)) = self.client.release(self.id);
    }
}

impl Capture {
    pub(crate) fn history(
        client: &Arc<Client>,
        entry: &Entry,
        blocks: RangeInclusive<u32>,
        operation: &'static str,
    ) -> Result<Self> {
        let input =
            shukuzo_store::import::Requested { entries: BTreeSet::from([entry.clone()]), blocks };
        let id =
            client.history(vec![input]).map_err(|error| error.into_error().context(operation))?;
        Ok(Self { client: Arc::clone(client), id })
    }

    fn entered(
        client: &Arc<Client>,
        entry: &Entry,
        blocks: &RangeInclusive<u32>,
        direction: Direction,
        relation: &'static str,
    ) -> Result<(Self, RangeInclusive<u32>)> {
        let span = file_span(client.open().blocks_per_file, blocks, direction);
        let block = first(&span, direction);
        let captured = Self::history(client, entry, span.clone(), "tables")?;
        let kept = client
            .kept(captured.id, entry.clone(), span)
            .map_err(|error| error.into_error().context(relation))?;
        let covered =
            kept.0.into_iter().find(|part| part.contains(&block)).unwrap_or(block..=block);
        Ok((captured, covered))
    }

    fn scan(
        &self,
        kind: file::Storage,
        blocks: RangeInclusive<u32>,
        direction: Direction,
        prefix: Option<Vec<u8>>,
        relation: &'static str,
    ) -> Result<Self> {
        let id = self
            .client
            .scan(self.id, kind, blocks, direction, prefix)
            .map_err(|error| error.into_error().context(relation))?;
        Ok(Self { client: Arc::clone(&self.client), id })
    }
}

/// Capture only the file the scan entered and stop at its first gap.
pub(crate) fn capture(
    view: &ReadView,
    head: &Finalized,
    entry: &Entry,
    blocks: &RangeInclusive<u32>,
    direction: Direction,
    budget: Option<&Arc<Budget>>,
    relation: &'static str,
) -> Result<(History, RangeInclusive<u32>)> {
    let span = coverage(view, blocks, direction);
    let request = shukuzo_store::import::Requested {
        entries: BTreeSet::from([entry.clone()]),
        blocks: span.clone(),
    };
    let history = view.history(head, &[request], budget).map_err(error::external("tables"))?;
    let span = extent(&history, entry, span, direction).map_err(error::external(relation))?;
    Ok((history, span))
}

/// At a gap the store checks the block reached, in either direction.
pub(crate) fn extent(
    captured: &History,
    entry: &Entry,
    span: RangeInclusive<u32>,
    direction: Direction,
) -> Result<RangeInclusive<u32>, StoreError> {
    let block = first(&span, direction);
    let kept = captured.kept(entry, span)?;
    Ok(kept.into_iter().find(|part| part.contains(&block)).unwrap_or(block..=block))
}

pub(crate) fn after(
    blocks: &RangeInclusive<u32>,
    span: &RangeInclusive<u32>,
    direction: Direction,
) -> Option<RangeInclusive<u32>> {
    if blocks == span {
        return None;
    }
    Some(match direction {
        Direction::Forward => *span.end() + 1..=*blocks.end(),
        Direction::Reverse => *blocks.start()..=*span.start() - 1,
    })
}

pub(crate) enum Relation {
    /// The stable block and ordinal fields, which need no typed body declaration.
    BodyPositions,
    Calls {
        schema: SchemaRef,
        name: datafusion::common::TableReference,
    },
    /// The envelope members requested by a body statement, aligned across its code runs.
    AlignedBodies {
        aligned: Arc<crate::storage::Aligned>,
        source: crate::storage::BodySource,
        calls: Option<Arc<crate::calls::Read>>,
    },
}

impl Relation {
    fn fields(&self) -> SchemaRef {
        let base = match self {
            Self::Calls { schema, name: _ } => return Arc::clone(schema),
            Self::BodyPositions => table::body_fields(&shukuzo_store::schema::extrinsics(
                &arrow::datatypes::Field::new("value", DataType::Binary, true),
            )),
            Self::AlignedBodies { aligned, source: _, calls: None } => {
                table::body_fields(&aligned.fields())
            }
            Self::AlignedBodies { aligned, source: _, calls: Some(_) } => aligned.fields(),
        };
        if base.index_of("block").is_ok() { block::time::fields(&base) } else { base }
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
    let ss58 = crate::ss58::format(
        statement.client.open().ss58_format.map(sp_core::crypto::Ss58AddressFormat::from),
    );
    let _ = statement
        .client
        .require_point(entry.clone(), block)
        .map_err(|error| error.into_error().context("storage"))?;
    let inputs = query(&pool)?
        .charge(POINT_BYTES)
        .map_err(StoreError::from)
        .map_err(error::external("point"))?;
    let read = Read::Point {
        client: Arc::clone(&statement.client),
        entry,
        block,
        blocks: 0..=block,
        prefix: key,
        exact,
        provenance: shukuzo_store::availability::Provenance::Reported,
        inputs: Arc::new(inputs),
    };
    let table = HistoryTable {
        inputs: vec![Input { typed, read }],
        schema,
        selection: None,
        pool,
        ss58,
        view: Some(Publication {
            declarations: statement.view.clone(),
            client: Arc::clone(&statement.client),
        }),
    };
    LogicalPlanBuilder::scan(
        "point",
        datafusion::datasource::provider_as_source(Arc::new(table)),
        None,
    )?
    .build()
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
    Ok((block::time::fields(&fields), Some(point_typed(declared, Some(aligned)))))
}

/// What types the values of a point read.
fn point_typed(
    declared: Arc<crate::storage::Declaration>,
    aligned: Option<Arc<crate::storage::Aligned>>,
) -> Arc<Typed> {
    Arc::new(Typed {
        declared: Declared::Storage(declared),
        prefix: Vec::new(),
        keys: Arc::default(),
        aligned,
        removed: None,
    })
}

/// The key prefix of `entry`'s items: a main entry's key, and none for the others.
fn entry_prefix(entry: &Entry) -> Vec<u8> {
    match entry {
        Entry::Main(key) => Vec::from(key.bytes()),
        Entry::Child(_) | Entry::Extrinsics | Entry::Index(_) => Vec::new(),
    }
}

/// Reads bodies directly or through the signer's postings where its index is declared.
pub(crate) fn read(
    statement: &Statement,
    blocks: RangeInclusive<u32>,
    relation: &Relation,
    mut postings: Vec<(RangeInclusive<u32>, Option<crate::lookup::Request>)>,
) -> Result<LogicalPlan> {
    let typed = match relation {
        Relation::BodyPositions => None,
        Relation::Calls { name, schema: _ } => Some(bodies(
            crate::storage::BodySource::new(&statement.view, name, None),
            Some(Arc::new(crate::calls::Read::default())),
            None,
        )),
        Relation::AlignedBodies { aligned, source, calls } => {
            Some(bodies(source.clone(), calls.clone(), Some(Arc::clone(aligned))))
        }
    };
    if postings.is_empty() {
        postings.push((blocks, None));
    }
    let mut inputs = Vec::with_capacity(postings.len());
    for (span, request) in postings {
        let read = match request {
            Some(request) => Read::Indexed { postings: Arc::new(request), blocks: span },
            None => Read::Range {
                source: Source::Pinned(Arc::clone(&statement.client)),
                kind: file::Storage::Changes(Entry::Extrinsics),
                blocks: span,
            },
        };
        inputs.push(Input { typed: typed.clone(), read });
    }
    scan(statement, &relation.fields(), inputs)
}

fn bodies(
    source: crate::storage::BodySource,
    calls: Option<Arc<crate::calls::Read>>,
    aligned: Option<Arc<crate::storage::Aligned>>,
) -> Arc<Typed> {
    Arc::new(Typed {
        declared: Declared::Bodies { source, calls },
        prefix: Vec::new(),
        keys: Arc::default(),
        aligned,
        removed: None,
    })
}

/// A scan of `inputs` under `schema`.
fn scan(statement: &Statement, schema: &SchemaRef, inputs: Vec<Input>) -> Result<LogicalPlan> {
    let source = Arc::new(HistoryTable {
        inputs,
        schema: Arc::clone(schema),
        selection: None,
        pool: Arc::clone(&statement.pool),
        ss58: crate::ss58::format(
            statement.client.open().ss58_format.map(sp_core::crypto::Ss58AddressFormat::from),
        ),
        view: Some(Publication {
            declarations: statement.view.clone(),
            client: Arc::clone(&statement.client),
        }),
    });
    LogicalPlanBuilder::scan("history", datafusion::datasource::provider_as_source(source), None)?
        .build()
}

#[derive(Clone)]
enum Source {
    Pinned(Arc<Client>),
    #[cfg(test)]
    Captured(Arc<Capture>),
}

const HISTORY_TABLE_BYTES: usize = size_of::<HistoryTable>() + 2 * size_of::<usize>();

type Paths = Arc<[Vec<usize>]>;

#[derive(Clone)]
struct HistoryTable {
    inputs: Vec<Input>,
    schema: SchemaRef,
    /// The reservation, value paths and schema of a narrowed output projection.
    selection: Option<(Arc<MemoryReservation>, Option<Paths>, SchemaRef)>,
    /// The statement's pool, which admits the narrowed schema of a selection.
    pool: Arc<dyn MemoryPool>,
    ss58: Option<shukuzo_core::ss58::Format>,
    view: Option<Publication>,
}

#[derive(Clone)]
struct Publication {
    declarations: ReadView,
    client: Arc<Client>,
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
    Range {
        source: Source,
        kind: file::Storage,
        blocks: RangeInclusive<u32>,
    },
    Missing {
        blocks: RangeInclusive<u32>,
    },
    Point {
        /// The pinned publication used on poll for bounded `AsOf` scans and exact lookups.
        client: Arc<Client>,
        entry: Entry,
        block: u32,
        blocks: RangeInclusive<u32>,
        prefix: Vec<u8>,
        exact: bool,
        /// Whether the statement selects `block` or `timestamp`, whose write a flat row derives.
        provenance: shukuzo_store::availability::Provenance,
        #[expect(dead_code, reason = "holds the charge for the point read")]
        inputs: Arc<Charge>,
    },
    /// The extrinsics a signer's postings name within `blocks`.
    Indexed {
        postings: Arc<crate::lookup::Request>,
        blocks: RangeInclusive<u32>,
    },
}

const _: () = assert!(size_of::<Input>() <= 512, "an input is copied into every plan of a scan");

#[derive(Clone)]
struct Typed {
    declared: Declared,
    /// The key suffix prefix that equalities on leading key parts fix.
    prefix: Vec<u8>,
    keys: Arc<[ScalarValue]>,
    aligned: Option<Arc<crate::storage::Aligned>>,
    /// The name last declaring the prefix, which can contribute only clean-up deletes.
    removed: Option<Arc<str>>,
}

impl Typed {
    fn uses_errors(&self) -> bool {
        self.aligned.as_ref().is_some_and(|aligned| aligned.uses_errors())
    }
}

#[derive(Clone)]
enum Declared {
    Storage(Arc<crate::storage::Declaration>),
    Bodies { source: crate::storage::BodySource, calls: Option<Arc<crate::calls::Read>> },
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
        Ok(vec![TableProviderFilterPushDown::Exact; filters.len()])
    }

    async fn scan(
        &self,
        state: &dyn datafusion::catalog::Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.plan(state, projection, filters, limit)
    }
}

impl HistoryTable {
    fn plan(
        &self,
        state: &dyn datafusion::catalog::Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let projection_memory = projection::memory(projection, &state.runtime_env().memory_pool)?;
        let output = self.selection.as_ref().map(|(_, _, fields)| fields).unwrap_or(&self.schema);
        let schema = match projection {
            Some(columns) => Arc::new(output.project(columns)?),
            None => Arc::clone(output),
        };
        let name = self.call_name(filters.iter());
        let predicate = self.predicate(state, filters, name.as_ref())?;
        let time = Self::needs(&schema, predicate.as_deref(), "timestamp");
        let provenance = if time || Self::needs(&schema, predicate.as_deref(), "block") {
            shukuzo_store::availability::Provenance::Reported
        } else {
            shukuzo_store::availability::Provenance::Applied
        };
        let mut inputs = self.prepared(filters, provenance)?;
        if inputs.is_empty() {
            return Ok(Arc::new(EmptyExec::new(schema)));
        }
        let mut hash = None;
        if self.extrinsics() {
            for filter in filters {
                let Some((expected, _)) =
                    relation::hash_equality(filter, "hash", session::STATEMENT)
                else {
                    continue;
                };
                if hash.is_some_and(|previous| previous != expected) {
                    return Ok(Arc::new(EmptyExec::new(schema)));
                }
                hash = Some(expected);
            }
        }
        for input in &mut inputs {
            if hash.is_some() {
                input.seek(Occurrence::Hashes);
            } else if name.is_some() || input.calls().is_some() {
                input.seek(Occurrence::Calls);
            }
        }
        let typed = inputs.iter().any(|input| input.typed.is_some());
        let view = if time || typed { self.view.clone() } else { None };
        let source = Arc::new(Self {
            inputs,
            schema,
            selection: self.selection.clone(),
            pool: Arc::clone(&self.pool),
            ss58: self.ss58,
            view,
        });
        let properties = source.properties()?;
        let plan: Arc<dyn ExecutionPlan> = Arc::new(Scan {
            source,
            projection_memory,
            value_literal: value_literal(filters)?,
            hash,
            name,
            properties,
            metrics: ExecutionPlanMetricsSet::new(),
            fetch: limit,
            predicate,
            exclude_empty: self.schema.fields().find("extrinsic").is_some(),
            reverse: Direction::Forward,
            pruning: Vec::new(),
        });
        Ok(plan)
    }

    fn needs(schema: &SchemaRef, predicate: Option<&Predicate>, column: &str) -> bool {
        schema.index_of(column).is_ok()
            || predicate.is_some_and(|filter| filter.schema.index_of(column).is_ok())
    }

    fn predicate(
        &self,
        state: &dyn datafusion::catalog::Session,
        filters: &[Expr],
        name: Option<&crate::calls::Name>,
    ) -> Result<Option<Arc<Predicate>>> {
        let ranged = self.inputs.iter().all(|input| input.blocks().is_some());
        let bodies = self.extrinsics();
        Predicate::compile(
            state,
            &self.schema,
            filters
                .iter()
                .filter(|filter| !ranged || !predicate::ranged(filter))
                .filter(|filter| !bodies || !predicate::hashed(filter))
                .filter(|filter| {
                    !name.is_some_and(|arm| arm.answers(filter)) && !self.sought_key(filter)
                }),
        )
    }

    /// The inputs that remain after narrowing the statement's block and time bounds.
    fn prepared(
        &self,
        filters: &[Expr],
        provenance: shukuzo_store::availability::Provenance,
    ) -> Result<Vec<Input>> {
        let mut inputs = Vec::with_capacity(self.inputs.len());
        let has_time_filter = filters.iter().any(|filter| {
            relation::span(filter, "timestamp", block::time::literal, session::STATEMENT).is_some()
        });
        let clock = if has_time_filter && let Some(view) = &self.view {
            Some(view.declarations.clock().map_err(error::external("timestamp"))?)
        } else {
            None
        };
        for original in &self.inputs {
            let mut input = original.clone();
            if Self::narrow_input(&mut input, filters, clock.as_deref(), provenance)? {
                continue;
            }
            if let Some(runs) = input.calls() {
                input.split_calls(runs, &mut inputs);
            } else {
                input.split_window(&mut inputs);
            }
        }
        #[expect(
            clippy::disallowed_methods,
            reason = "inputs that start at the same block keep the order their sources were selected in"
        )]
        inputs.sort_by_key(|input| input.blocks().map(|blocks| *blocks.start()));
        Ok(inputs)
    }

    /// True when no blocks remain after applying block and timestamp bounds.
    fn narrow_input(
        input: &mut Input,
        filters: &[Expr],
        clock: Option<&shukuzo_store::Clock>,
        provenance: shukuzo_store::availability::Provenance,
    ) -> Result<bool> {
        let blocks = match &mut input.read {
            Read::Missing { blocks }
            | Read::Range { blocks, source: _, kind: _ }
            | Read::Indexed { blocks, postings: _ } => blocks,
            Read::Point {
                blocks,
                client: _,
                entry: _,
                block: _,
                prefix: _,
                exact: _,
                provenance: current,
                inputs: _,
            } => {
                *current = provenance;
                blocks
            }
        };
        if blocks.is_empty() {
            return Ok(false);
        }
        let mut selected = narrowed(blocks.clone(), filters);
        if let Some(clock) = clock
            && !selected.is_empty()
        {
            selected = narrow_by_time(clock, selected, filters)?;
        }
        *blocks = selected;
        Ok(blocks.is_empty())
    }

    fn call_name<'filter, I: Iterator<Item = &'filter Expr> + Clone>(
        &self,
        filters: I,
    ) -> Option<crate::calls::Name> {
        if !self.extrinsics() {
            return None;
        }
        crate::calls::Name::parse(filters)
    }

    fn sought_key(&self, filter: &Expr) -> bool {
        let Expr::BinaryExpr(expr) = filter else { return false };
        if expr.op != Operator::Eq {
            return false;
        }
        let ((Expr::Column(column), Expr::Literal(value, _))
        | (Expr::Literal(value, _), Expr::Column(column))) =
            (expr.left.as_ref(), expr.right.as_ref())
        else {
            return false;
        };
        let Some(index) =
            column.name.strip_prefix("key_").and_then(|part| part.parse::<usize>().ok())
        else {
            return false;
        };
        for input in &self.inputs {
            if matches!(input.read, Read::Missing { blocks: _ }) {
                continue;
            }
            let Some(typed) = &input.typed else { return false };
            let Declared::Storage(declared) = &typed.declared else { return false };
            let Some(key) = typed.keys.get(index) else { return false };
            if index >= declared.hasher_count() {
                return false;
            }
            if key != value {
                let integers = relation::is_integer(&key.data_type())
                    && relation::is_integer(&value.data_type());
                if !integers || !key.cast_to(&value.data_type()).is_ok_and(|cast| cast == *value) {
                    return false;
                }
            }
        }
        true
    }

    fn extrinsics(&self) -> bool {
        self.inputs.iter().all(|input| {
            matches!(
                input.read,
                Read::Range {
                    kind: file::Storage::Changes(Entry::Extrinsics)
                        | file::Storage::Snapshot(Entry::Extrinsics),
                    source: _,
                    blocks: _,
                } | Read::Indexed { postings: _, blocks: _ }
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

    /// Body windows keep each block's native ordinal, and disjoint inputs never restart
    /// the ordinal in the same block at an input boundary.
    fn properties(&self) -> Result<Arc<PlanProperties>> {
        let blocks = self.ordered();
        let order: &[&str] = if blocks.is_none() {
            &[]
        } else if self.extrinsics()
            && self.inputs.array_windows().all(|[left, right]| {
                matches!((left.blocks(), right.blocks()), (Some(left), Some(right)) if left.end() < right.start())
            })
        {
            if self.schema.fields().find("extrinsic").is_some() {
                &["block", "extrinsic", "call"]
            } else {
                &["block", "index"]
            }
        } else {
            &["block"]
        };
        let mut properties = crate::order::properties(&self.schema, order);
        if let Some(blocks) = blocks
            && let Some(view) = &self.view
        {
            properties = block::time::ordered(properties, &view.declarations, &blocks)?;
        }
        Ok(Arc::new(properties))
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
            selected = block::time::narrowed(clock, selected, &times, filter)?;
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
    value_literal: Option<ArrayRef>,
    hash: Option<sp_core::H256>,
    name: Option<crate::calls::Name>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
    fetch: Option<usize>,
    predicate: Option<Arc<Predicate>>,
    exclude_empty: bool,
    reverse: Direction,
    pruning: Vec<Arc<dyn PhysicalExpr>>,
}

impl Scan {
    pub(crate) fn unfiltered_blocks(&self) -> Option<RangeInclusive<u32>> {
        if self.predicate.is_some() || !self.pruning.is_empty() {
            return None;
        }
        for input in &self.source.inputs {
            if input.indexed() || input.typed.as_ref().is_some_and(|typed| !typed.keys.is_empty()) {
                return None;
            }
        }
        self.source.ordered()
    }

    pub(crate) fn describe(&self) -> Result<Option<String>> {
        let Some(first) = self.source.inputs.first() else { return Ok(None) };
        let storage = first.typed.as_ref().and_then(|typed| match &typed.declared {
            Declared::Storage(storage) => Some(storage),
            Declared::Bodies { source: _, calls: _ } => None,
        });
        let mut detail = match storage {
            Some(declared) => {
                let pallet = declared.name.schema().expect("a storage entry names a pallet");
                format!("{pallet}.{} ", declared.name.table())
            }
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
            detail.push_str(&session::execution::spans(selected.ranges()));
            if keys.is_some() {
                detail.push_str(", filter on several keys computed during execution");
            }
        }
        if self.source.inputs.iter().any(Input::indexed) {
            detail.push_str(", index key given");
        } else if matches!(point, Some((_, true)))
            && storage.is_some_and(|declared| declared.hasher_count() > 0)
        {
            detail.push_str(", key given");
        } else if first.typed.as_ref().is_some_and(|typed| !typed.prefix.is_empty()) {
            detail.push_str(", key prefix given");
        }
        predicate::describe(&mut detail, self.reverse, self.fetch, self.predicate.as_deref())?;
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

    fn admitting(&self) -> Result<Vec<Arc<dyn PhysicalExpr>>> {
        let schema = blocks();
        let mut admitting = Vec::new();
        for filter in self.pruning.iter().chain(
            self.predicate
                .iter()
                .filter(|filter| filter.schema.index_of("block").is_ok())
                .map(|filter| &filter.expression),
        ) {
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

    fn planned_blocks(&self, point: Option<u32>) -> Result<BlockSet> {
        let mut spans = BlockSet::default();
        if let Some(block) = point {
            spans.insert_range(block..=block);
            return Ok(spans);
        }
        let filters = self.admitting()?;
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
                            client: _,
                            entry: _,
                            block: _,
                            blocks: _,
                            prefix: _,
                            exact: _,
                            provenance: _,
                            inputs: _,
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
        for filter in
            self.pruning.iter().chain(self.predicate.iter().map(|predicate| &predicate.expression))
        {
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
        scan.fetch = crate::order::fetch(self.fetch, limit);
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
        crate::order::pushdown(self, order, |reverse, properties| {
            let mut scan = self.clone();
            scan.properties = properties;
            scan.reverse = reverse;
            Arc::new(scan)
        })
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
            value_literal: self.value_literal.clone(),
            hash: self.hash,
            name: self.name.clone(),
            properties: Arc::clone(&self.properties),
            metrics: ExecutionPlanMetricsSet::new(),
            fetch: self.fetch,
            predicate: self.predicate.clone(),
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
            reads: ["bytes_fetched", "payloads_read", "metadata_frames_read", "payloads_cached"]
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
    fn seek(&mut self, occurrence: Occurrence) {
        if let Read::Range {
            source: Source::Pinned(client),
            kind: file::Storage::Changes(Entry::Extrinsics),
            blocks,
        } = &self.read
        {
            self.read = Read::Indexed {
                postings: crate::lookup::Request::member(client, occurrence),
                blocks: blocks.clone(),
            };
        }
    }

    fn calls(&self) -> Option<&crate::calls::Runs> {
        let Declared::Bodies { source: _, calls: Some(read) } = &self.typed.as_ref()?.declared
        else {
            return None;
        };
        read.runs()
    }

    /// Keep the incompatible part as its own input. A limit can end before it is opened.
    fn split_calls(&self, runs: &crate::calls::Runs, inputs: &mut Vec<Self>) {
        let range = self.blocks().expect("a call reads bodies over a block range");
        runs.parts(range, |part| {
            let mut input = self.clone();
            input.restrict(part);
            input.split_window(inputs);
        });
    }

    fn split_window(mut self, inputs: &mut Vec<Self>) {
        if let Some(aligned) = self.typed.as_ref().and_then(|typed| typed.aligned.as_deref())
            && let Some(first) = aligned.first()
            && let Some(range) = self.blocks().cloned()
            && *range.start() < first
            && first <= *range.end()
        {
            let mut earlier = self.clone();
            earlier.restrict(*range.start()..=first - 1);
            inputs.push(earlier);
            self.restrict(first..=*range.end());
        }
        inputs.push(self);
    }

    fn restrict(&mut self, part: RangeInclusive<u32>) {
        let (Read::Missing { blocks }
        | Read::Range { blocks, source: _, kind: _ }
        | Read::Indexed { blocks, postings: _ }) = &mut self.read
        else {
            unreachable!("a body input spans a block range")
        };
        *blocks = part;
    }

    fn point_read(&self) -> Option<(u32, bool)> {
        if let Read::Point {
            block,
            exact,
            client: _,
            entry: _,
            blocks: _,
            prefix: _,
            provenance: _,
            inputs: _,
        } = &self.read
        {
            Some((*block, *exact))
        } else {
            None
        }
    }

    /// Whether this input reads its rows through index postings.
    const fn indexed(&self) -> bool {
        matches!(self.read, Read::Indexed { postings: _, blocks: _ })
    }

    fn blocks(&self) -> Option<&RangeInclusive<u32>> {
        match &self.read {
            Read::Missing { blocks }
            | Read::Range { blocks, source: _, kind: _ }
            | Read::Indexed { blocks, postings: _ } => Some(blocks),
            Read::Point {
                client: _,
                entry: _,
                block: _,
                blocks: _,
                prefix: _,
                exact: _,
                provenance: _,
                inputs: _,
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

#[cfg(test)]
pub(crate) mod tests;
