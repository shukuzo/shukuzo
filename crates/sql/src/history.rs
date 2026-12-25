use core::fmt::Write as _;
use core::num::{NonZeroU32, NonZeroUsize};
use core::ops::RangeInclusive;
use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;

use arrow::array::ArrayRef;
use arrow::datatypes::{DataType, SchemaRef};
use datafusion::catalog::TableProvider;
use datafusion::catalog::view::ViewTable;
use datafusion::common::config::ConfigOptions;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Result, ScalarValue, Statistics};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{
    Expr, LogicalPlan, LogicalPlanBuilder, Operator, TableProviderFilterPushDown, TableType,
};
use datafusion::physical_expr::{PhysicalExpr, PhysicalSortExpr};
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation,
};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricBuilder, MetricsSet};
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
    SortOrderPushdownResult,
};
use shukuzo_core::merkle::Entry;
use shukuzo_store::file;
use shukuzo_store::import::{Direction, Occurrence};

use crate::block::set::BlockSet;
use crate::boundary::{Client, Handle};
use crate::predicate::{self, Predicate};
use crate::pruning::Pruning;
use crate::session::control::StatementControl;
use crate::tables::Statement;
use crate::{block, error, relation, session, status, table};

mod batches;
mod decode;
mod keys;
mod native;
pub(crate) mod projection;

pub(crate) use native::{KeyWrite, KeyWrites, key_writes};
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
    let mut entries = BTreeSet::new();
    let mut reads = change_boundaries(kept, &blocks, aligned, selected);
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
                    kind: file::Storage::Snapshot(entry.clone()),
                    blocks: BlockSet::from(0..=0),
                },
            });
            interval = 1..=*interval.end();
        }
        if !interval.is_empty() {
            reads.push(Input {
                typed: Some(typed),
                read: Read::Range {
                    kind: file::Storage::Changes(entry.clone()),
                    blocks: BlockSet::from(interval),
                },
            });
        }
    }
    // Each run's rows decode under its own declaration; one scan reads them all.
    let schema = block::time::fields(&aligned.fields());
    let plan = scan(statement, &schema, reads)?;
    status::table(statement, plan, entries, blocks)
}

fn change_boundaries(
    kept: Vec<RangeInclusive<u32>>,
    blocks: &RangeInclusive<u32>,
    aligned: &Arc<crate::storage::Aligned>,
    selected: &Arc<crate::storage::Declaration>,
) -> Vec<Input> {
    let mut reads = Vec::new();
    let first = aligned.first().unwrap_or(0);
    let mut start = *blocks.start();
    for part in kept {
        if start < *part.start() {
            reads.push(Input {
                typed: None,
                read: Read::Missing { blocks: BlockSet::from(start..=*part.start() - 1) },
            });
        }
        if *part.start() < first {
            reads.push(Input {
                typed: Some(point_typed(Arc::clone(selected), Some(Arc::clone(aligned)))),
                read: Read::Range {
                    kind: file::Storage::Changes(selected.entry.clone()),
                    blocks: BlockSet::from(*part.start()..=(*part.end()).min(first - 1)),
                },
            });
        }
        if part.end() == blocks.end() {
            return reads;
        }
        start = *part.end() + 1;
    }
    let blocks = BlockSet::from(start..=*blocks.end());
    reads.push(Input { typed: None, read: Read::Missing { blocks } });
    reads
}

/// The rows of `key` as of each of `blocks`, borrowed from `reply`, with their reads recorded in
/// `control`.
pub(crate) fn as_of_blocks<'reply, Blocks: Iterator<Item = u32>>(
    client: &Client,
    entry: &Entry,
    blocks: Blocks,
    provenance: shukuzo_store::availability::Provenance,
    reply: &'reply mut Vec<u8>,
    control: Option<&StatementControl>,
) -> Result<Vec<Option<file::RowRef<'reply>>>> {
    let key = bytes::Bytes::copy_from_slice(entry.prefix());
    let pairs = blocks.map(|block| (Some(key.clone()), block)).collect();
    let (rows, reads) =
        client.borrow_pairs(entry, pairs, provenance, reply).map_err(error::remote("point"))?;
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

    /// A capture for `blocks`, and the part of it that holds the first of them in reading order:
    /// that one alone when no part does, so that its read refuses it.
    pub(crate) fn entered(
        client: &Arc<Client>,
        entry: &Entry,
        blocks: &BlockSet,
        direction: Direction,
        relation: &'static str,
    ) -> Result<(Self, RangeInclusive<u32>)> {
        let hull = blocks.hull();
        let block = first(&hull, direction);
        let captured = Self::history(client, entry, hull.clone(), relation)?;
        let kept = client
            .kept(captured.id, entry.clone(), hull)
            .map_err(|error| error.into_error().context(relation))?;
        let covered = kept.into_iter().find(|part| part.contains(&block)).unwrap_or(block..=block);
        Ok((captured, covered))
    }

    fn scan(
        &self,
        kind: file::Storage,
        blocks: BlockSet,
        direction: Direction,
        prefixes: Option<Vec<Vec<u8>>>,
        relation: &'static str,
    ) -> Result<Self> {
        let id = self
            .client
            .scan(self.id, kind, blocks, direction, prefixes)
            .map_err(|error| error.into_error().context(relation))?;
        Ok(Self { client: Arc::clone(&self.client), id })
    }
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
        calls: Option<crate::calls::Read>,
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
    declared: Arc<crate::storage::Declaration>,
    aligned: Arc<crate::storage::Aligned>,
) -> Result<LogicalPlan> {
    let schema = block::time::fields(&aligned.fields());
    let typed = Some(point_typed(declared, Some(aligned)));
    let ss58 = statement.client.format();
    let read = Read::Point {
        entry,
        block,
        blocks: BlockSet::from(0..=block),
        provenance: shukuzo_store::availability::Provenance::Reported,
    };
    let table = HistoryTable {
        inputs: vec![Input { typed, read }],
        schema,
        selection: None,
        ss58,
        client: Arc::clone(&statement.client),
    };
    LogicalPlanBuilder::scan(
        "point",
        datafusion::datasource::provider_as_source(Arc::new(table)),
        None,
    )?
    .build()
}

/// The key of `entry` that `suffix` completes.
pub(crate) fn slot(entry: &Entry, suffix: &[u8]) -> Vec<u8> {
    [entry.prefix(), suffix].concat()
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
            crate::storage::BodySource::new(&statement.client, name, None),
            Some(crate::calls::Read::All),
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
            Some(request) => {
                Read::Indexed { postings: Arc::new(request), blocks: BlockSet::from(span) }
            }
            None => Read::Range {
                kind: file::Storage::Changes(Entry::Extrinsics),
                blocks: BlockSet::from(span),
            },
        };
        inputs.push(Input { typed: typed.clone(), read });
    }
    scan(statement, &relation.fields(), inputs)
}

fn bodies(
    source: crate::storage::BodySource,
    calls: Option<crate::calls::Read>,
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
        ss58: statement.client.format(),
        client: Arc::clone(&statement.client),
    });
    LogicalPlanBuilder::scan("history", datafusion::datasource::provider_as_source(source), None)?
        .build()
}

type Paths = Arc<[Vec<usize>]>;

#[derive(Clone)]
struct HistoryTable {
    inputs: Vec<Input>,
    schema: SchemaRef,
    /// The value paths and schema of a narrowed output projection.
    selection: Option<(Option<Paths>, SchemaRef)>,
    ss58: Option<shukuzo_core::ss58::Format>,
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
        kind: file::Storage,
        blocks: BlockSet,
    },
    Missing {
        blocks: BlockSet,
    },
    Point {
        entry: Entry,
        block: u32,
        blocks: BlockSet,
        /// Whether the statement selects `block` or `timestamp`, whose write a flat row derives.
        provenance: shukuzo_store::availability::Provenance,
    },
    /// The extrinsics a signer's postings name within `blocks`.
    Indexed {
        postings: Arc<crate::lookup::Request>,
        blocks: BlockSet,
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
    Bodies { source: crate::storage::BodySource, calls: Option<crate::calls::Read> },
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
        projection: Option<&[usize]>,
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
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let output = self.selection.as_ref().map(|(_, fields)| fields).unwrap_or(&self.schema);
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
                let Some((expected, _)) = relation::hash_equality(filter, "hash") else {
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
                input.seek(&self.client, Occurrence::Hashes);
            } else if name.is_some() || input.calls().is_some() {
                input.seek(&self.client, Occurrence::Calls);
            }
        }
        let source = Arc::new(Self {
            inputs,
            schema,
            selection: self.selection.clone(),
            ss58: self.ss58,
            client: Arc::clone(&self.client),
        });
        let properties = source.properties()?;
        let plan: Arc<dyn ExecutionPlan> = Arc::new(Scan {
            source,
            value_literal: value_literal(filters)?,
            hash,
            name,
            properties,
            metrics: ExecutionPlanMetricsSet::new(),
            fetch: limit,
            predicate,
            exclude_empty: self.schema.fields().find("extrinsic").is_some(),
            reverse: Direction::Forward,
            pruning: Pruning::default(),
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
        for original in &self.inputs {
            let mut input = original.clone();
            if Self::narrow_input(&mut input, filters, &self.client, provenance)? {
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
        inputs.sort_by_key(|input| {
            input.blocks().and_then(|blocks| blocks.first(Direction::Forward))
        });
        Ok(inputs)
    }

    /// True when no blocks remain after applying block and timestamp bounds.
    fn narrow_input(
        input: &mut Input,
        filters: &[Expr],
        client: &Client,
        provenance: shukuzo_store::availability::Provenance,
    ) -> Result<bool> {
        let blocks = match &mut input.read {
            Read::Missing { blocks }
            | Read::Range { blocks, kind: _ }
            | Read::Indexed { blocks, postings: _ } => blocks,
            Read::Point { blocks, entry: _, block: _, provenance: current } => {
                *current = provenance;
                blocks
            }
        };
        *blocks = block::narrow(client, blocks.clone(), filters)?;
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
                Read::Range { kind: file::Storage::Changes(Entry::Extrinsics), blocks: _ }
                    | Read::Indexed { postings: _, blocks: _ }
            )
        })
    }

    /// The blocks of the inputs that read more than one.
    fn blocks(&self) -> BlockSet {
        self.inputs.iter().filter_map(Input::blocks).flat_map(BlockSet::ranges).collect()
    }

    fn ordered(&self) -> Option<RangeInclusive<u32>> {
        let mut blocks: Option<RangeInclusive<u32>> = None;
        for input in &self.inputs {
            let input = input.blocks()?.hull();
            blocks = Some(match blocks {
                Some(blocks) if blocks.end() > input.start() => return None,
                Some(blocks) => *blocks.start()..=*input.end(),
                None => input,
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
                matches!((left.blocks(), right.blocks()), (Some(left), Some(right)) if left.hull().end() < right.hull().start())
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
        if let Some(blocks) = blocks {
            properties = block::time::order(properties, &self.client, &blocks)?;
        }
        Ok(Arc::new(properties))
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Scan {
    source: Arc<HistoryTable>,
    value_literal: Option<ArrayRef>,
    hash: Option<sp_core::H256>,
    name: Option<crate::calls::Name>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
    fetch: Option<usize>,
    predicate: Option<Arc<Predicate>>,
    exclude_empty: bool,
    reverse: Direction,
    pruning: Pruning,
}

impl Scan {
    pub(crate) fn unfiltered_blocks(&self) -> Option<BlockSet> {
        if self.predicate.is_some() || !self.pruning.is_empty() {
            return None;
        }
        for input in &self.source.inputs {
            if input.indexed() || input.typed.as_ref().is_some_and(|typed| !typed.keys.is_empty()) {
                return None;
            }
        }
        self.source.ordered().map(|_| self.source.blocks())
    }

    /// Whether it hands on nothing but how many rows it reads.
    fn counts(&self) -> bool {
        self.source.schema.fields().is_empty() && self.predicate.is_none()
    }

    /// How many rows `entry` has at `block`, where its store keeps the count, and the reads.
    fn live_rows(&self, entry: &Entry, block: u32) -> Result<(Option<usize>, native::Reads)> {
        let (count, reads) = self
            .source
            .client
            .live_rows(entry.clone(), block)
            .map_err(|error| error.into_error().context("storage"))?;
        Ok((count.map(|count| usize::try_from(count).expect("a count fits memory")), reads))
    }

    /// The stored columns its schema, predicate and value literal read.
    fn columns(&self) -> shukuzo_store::import::Columns {
        let filter = self.predicate.as_ref().map(|predicate| &predicate.schema);
        let mut names = [Some(&self.source.schema), filter]
            .into_iter()
            .flatten()
            .flat_map(|schema| schema.fields().iter().map(|field| field.name().as_str()));
        shukuzo_store::import::Columns {
            keys: names.clone().any(|name| name.starts_with("key_")),
            values: self.value_literal.is_some() || names.any(|name| name == "value"),
        }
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
        let blocks = match first.point_read() {
            Some(block) => Some(session::execution::blocks(&BlockSet::from(block..=block))),
            None => self.pruning.describe(self.source.blocks(), &self.source.schema)?,
        };
        let Some(blocks) = blocks else { return Ok(None) };
        detail.push_str(&blocks);
        if self.source.inputs.iter().any(Input::indexed) {
            detail.push_str(", index key given");
        } else if first.entry().is_some() {
            let mut read = None;
            // reason: a key may fit the declaration of a later input only.
            for input in &self.source.inputs {
                let Some(entry) = input.entry() else { continue };
                let targets = self.targets(entry, input.typed.as_deref())?;
                if !targets.is_empty() {
                    read = Some((entry, targets));
                    break;
                }
            }
            let Some((entry, targets)) = read else { return Ok(None) };
            // reason: the changes of a whole key are read as those under a prefix.
            let exact = first.point_read().is_some() && targets.iter().all(|target| target.exact);
            match (targets.as_slice(), exact) {
                ([target], _) if target.key.len() == entry.prefix().len() => {}
                ([_], true) => detail.push_str(", key given"),
                ([_], false) => detail.push_str(", key prefix given"),
                (_, true) => write!(detail, ", {} keys given", targets.len())?,
                (_, false) => write!(detail, ", {} key prefixes given", targets.len())?,
            }
            if self.pruning.computed_keys(|name| name.starts_with("key_"))?.is_some() {
                detail.push_str(", filter on keys computed during execution");
            }
        }
        predicate::describe(&mut detail, self.reverse, self.fetch, self.predicate.as_deref())?;
        Ok(Some(detail))
    }

    /// Whether it hands on nothing but how many rows it reads.
    fn counts(&self) -> bool {
        self.source.schema.fields().is_empty() && self.predicate.is_none()
    }

    /// The stored columns its schema, predicate and value literal read, and the write each row
    /// counts as.
    fn columns(
        &self,
        blocks: shukuzo_store::availability::Provenance,
    ) -> shukuzo_store::import::Columns {
        let filter = self.predicate.as_ref().map(|predicate| &predicate.schema);
        let mut names = [Some(&self.source.schema), filter]
            .into_iter()
            .flatten()
            .flat_map(|schema| schema.fields().iter().map(|field| field.name().as_str()));
        shukuzo_store::import::Columns {
            keys: names.clone().any(|name| name.starts_with("key_")),
            blocks,
            values: self.value_literal.is_some() || names.any(|name| name == "value"),
        }
    }

    /// The reads of `entry` that the filters leave, as far as they are computed.
    fn targets(&self, entry: &Entry, typed: Option<&Typed>) -> Result<Vec<keys::Target>> {
        let mut filters = self.pruning.resolved(&self.source.schema)?;
        filters.extend(self.predicate.iter().map(|own| Arc::clone(&own.expression)));
        let filter = datafusion::physical_expr::conjunction(filters);
        keys::targets(entry, typed, &filter, self.source.ss58)
    }
}

impl DisplayAs for Scan {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let inputs = self.source.inputs.as_slice();
        let name = match inputs {
            [
                Input {
                    typed: _,
                    read: Read::Point { entry: _, block: _, blocks: _, provenance: _ },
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
            return Err(error::defect("History has no inputs"));
        }
        Ok(self)
    }
    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        self.pruning.visit(self.predicate.as_deref(), f)
    }
    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        let mut scan = self.clone();
        scan.fetch = crate::order::fetch(self.fetch, limit);
        if limit.is_some() {
            scan.pruning = Pruning::default();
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
        let point = self.source.inputs.iter().any(|input| input.point_read().is_some());
        Ok(Pruning::pushdown(
            self.clone(),
            &child_pushdown_result,
            |name| name == "block" || name.starts_with("key_") || (point && name == "value"),
            |scan| &mut scan.pruning,
        ))
    }
    // plainstyle-allow(receiver-type): DataFusion's `ExecutionPlan` declares this method with an `Arc<Self>` receiver.
    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        // A reset TopK owns a fresh filter; an old bound must not prune its next execution.
        let mut scan = self.as_ref().clone();
        scan.metrics = ExecutionPlanMetricsSet::new();
        scan.pruning = Pruning::default();
        Ok(Arc::new(scan))
    }
    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
    fn statistics_from_inputs(
        &self,
        _inputs: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        let mut statistics = Statistics::new_unknown(&self.schema());
        if let [Input { typed, read: Read::Point { entry, block, blocks: _, provenance: _ } }] =
            self.source.inputs.as_slice()
        {
            let targets = self.targets(entry, typed.as_deref())?;
            // reason: a prefix bounds no rows and a filter keeps an unknown share of them, and a
            // join keeps the order written when a side states none.
            let rows = if targets.iter().all(|target| target.exact) {
                Some(targets.len())
            } else if self.predicate.is_none() && self.pruning.is_empty() {
                let stored = self.source.client.stored_rows(entry.clone(), *block);
                let stored = stored.map_err(|error| error.into_error().context("storage"))?;
                stored.map(|rows| usize::try_from(rows).expect("a count fits memory"))
            } else {
                None
            };
            if let Some(rows) = rows {
                let fetch = self.fetch.unwrap_or(usize::MAX);
                statistics.num_rows = Precision::Inexact(rows.min(fetch));
            }
        } else {
            let whole = self.unfiltered_blocks();
            statistics.num_rows =
                relation::expected(&self.source.blocks(), whole.as_ref(), self.fetch);
        }
        Ok(Arc::new(statistics))
    }
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let count = self.properties.partitioning.partition_count();
        if partition >= count {
            return Err(error::defect(&format!("history partition {partition} outside {count}")));
        }
        let counters = native::Counters {
            reads: ["bytes_fetched", "payloads_read", "metadata_frames_read", "payloads_cached"]
                .map(|name| MetricBuilder::new(&self.metrics).counter(name, partition)),
            rows: MetricBuilder::new(&self.metrics).counter("rows_read", partition),
            decoded: MetricBuilder::new(&self.metrics).counter("blocks_decoded", partition),
        };
        let fields = Arc::clone(self.properties.eq_properties.schema());
        // reason: the producer reads a join's dynamic filter when it starts; the join polls its
        // probe side only once its build side has resolved the filter.
        let scan = self.clone();
        Ok(table::stream(fields, Arc::clone(&context), move || {
            Ok(batches::batches(context, scan, counters))
        }))
    }
}

fn value_literal(filters: &[Expr]) -> Result<Option<ArrayRef>> {
    let Some(value) = filters.iter().filter_map(value_equality).next() else {
        return Ok(None);
    };
    Ok(Some(value.to_array()?))
}

fn value_equality(filter: &Expr) -> Option<&ScalarValue> {
    let mut stack = vec![filter];
    // Bound: each pop inspects one conjunct node in the finite expression tree.
    while let Some(current) = stack.pop() {
        let Expr::BinaryExpr(expr) = current else { continue };
        if expr.op == Operator::And {
            stack.push(&expr.right);
            stack.push(&expr.left);
            continue;
        }
        if expr.op != Operator::Eq {
            continue;
        }
        let other = if is_value_column(&expr.left) {
            &expr.right
        } else if is_value_column(&expr.right) {
            &expr.left
        } else {
            continue;
        };
        if let Expr::Literal(value, _) = other.as_ref()
            && !value.is_null()
        {
            return Some(value);
        }
    }
    None
}

fn is_value_column(expr: &Expr) -> bool {
    matches!(expr, Expr::Column(column) if column.name == "value")
}

impl Input {
    fn seek(&mut self, client: &Arc<Client>, occurrence: Occurrence) {
        if let Read::Range { kind: file::Storage::Changes(Entry::Extrinsics), blocks } = &self.read
        {
            self.read = Read::Indexed {
                postings: crate::lookup::Request::member(client, occurrence),
                blocks: blocks.clone(),
            };
        }
    }

    fn calls(&self) -> Option<&crate::calls::Runs> {
        let Declared::Bodies { source: _, calls: Some(crate::calls::Read::Arm(runs)) } =
            &self.typed.as_ref()?.declared
        else {
            return None;
        };
        Some(runs)
    }

    /// Keep the incompatible part as its own input. A limit can end before it is opened.
    fn split_calls(&self, runs: &crate::calls::Runs, inputs: &mut Vec<Self>) {
        let blocks = self.blocks().expect("a call reads bodies over a block range");
        runs.parts(&blocks.hull(), |part| {
            if let Some(input) = self.within(&part) {
                input.split_window(inputs);
            }
        });
    }

    fn split_window(self, inputs: &mut Vec<Self>) {
        if let Some(aligned) = self.typed.as_ref().and_then(|typed| typed.aligned.as_deref())
            && let Some(last) = aligned.first().and_then(|first| first.checked_sub(1))
            && self.blocks().is_some()
        {
            inputs.extend(self.within(&(0..=last)));
            inputs.extend(self.within(&(last + 1..=u32::MAX)));
        } else {
            inputs.push(self);
        }
    }

    /// The input over its blocks in `part`; none when no block is.
    fn within(&self, part: &RangeInclusive<u32>) -> Option<Self> {
        let mut input = self.clone();
        let (Read::Missing { blocks }
        | Read::Range { blocks, kind: _ }
        | Read::Indexed { blocks, postings: _ }) = &mut input.read
        else {
            unreachable!("a body input spans a block range")
        };
        *blocks = blocks.within(part);
        if blocks.is_empty() { None } else { Some(input) }
    }

    /// The entry whose rows it reads itself.
    const fn entry(&self) -> Option<&Entry> {
        match &self.read {
            Read::Point { entry, block: _, blocks: _, provenance: _ }
            | Read::Range {
                kind: file::Storage::Changes(entry) | file::Storage::Snapshot(entry),
                blocks: _,
            } => Some(entry),
            Read::Missing { blocks: _ } | Read::Indexed { postings: _, blocks: _ } => None,
        }
    }

    fn point_read(&self) -> Option<u32> {
        if let Read::Point { block, entry: _, blocks: _, provenance: _ } = &self.read {
            Some(*block)
        } else {
            None
        }
    }

    /// Whether this input reads its rows through index postings.
    const fn indexed(&self) -> bool {
        matches!(self.read, Read::Indexed { postings: _, blocks: _ })
    }

    fn blocks(&self) -> Option<&BlockSet> {
        match &self.read {
            Read::Missing { blocks }
            | Read::Range { blocks, kind: _ }
            | Read::Indexed { blocks, postings: _ } => Some(blocks),
            Read::Point { entry: _, block: _, blocks: _, provenance: _ } => None,
        }
    }
}

#[cfg(test)]
pub(crate) mod tests;
