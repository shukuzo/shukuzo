use core::fmt::Write as _;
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
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::{Transformed, TreeNode as _, TreeNodeRecursion};
use datafusion::common::{Result, ScalarValue, Statistics};
use datafusion::execution::TaskContext;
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
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
    SortOrderPushdownResult,
};
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;
use shukuzo_store::import::{Direction, Occurrence};
use shukuzo_store::{StoreError, file};

use crate::boundary::{Client, Handle};
use crate::predicate::{self, Predicate};
use crate::session::control::{BlockSet, StatementControl};
use crate::tables::Statement;
use crate::{block, error, relation, session, status, table};

mod batches;
mod decode;
mod keys;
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
                read: Read::Range { kind: file::Storage::Snapshot(entry.clone()), blocks: 0..=0 },
            });
            interval = 1..=*interval.end();
        }
        if !interval.is_empty() {
            reads.push(Input {
                typed: Some(typed),
                read: Read::Range { kind: file::Storage::Changes(entry.clone()), blocks: interval },
            });
        }
    }
    // Each run's rows decode under its own declaration; one scan reads them all.
    let schema = block::time::fields(&aligned.fields());
    let plan = scan(statement, &schema, reads)?;
    status::table(statement, plan, Some(entries), blocks)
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
                read: Read::Missing { blocks: start..=*part.start() - 1 },
            });
        }
        if *part.start() < first {
            reads.push(Input {
                typed: Some(point_typed(Arc::clone(selected), Some(Arc::clone(aligned)))),
                read: Read::Range {
                    kind: file::Storage::Changes(selected.entry.clone()),
                    blocks: *part.start()..=(*part.end()).min(first - 1),
                },
            });
        }
        if part.end() == blocks.end() {
            return reads;
        }
        start = *part.end() + 1;
    }
    reads.push(Input { typed: None, read: Read::Missing { blocks: start..=*blocks.end() } });
    reads
}

/// Batched D1 `AsOf` point lookup over `(key, block)` pairs, recording reads into `control`.
pub(crate) fn as_of_pairs(
    client: &Client,
    entry: &Entry,
    pairs: &[(Option<&[u8]>, u32)],
    provenance: shukuzo_store::availability::Provenance,
    admit: &mut Charge,
    control: Option<&StatementControl>,
) -> Result<Vec<Option<file::Row>>> {
    let (rows, reads) = client.point_pairs(entry, point_keys(pairs), provenance, "point", admit)?;
    let temporary = size_of_val(reads.as_slice());
    if let Some(control) = control {
        let mut bytes: u64 = 0;
        for read in reads {
            bytes = bytes.saturating_add(read.bytes);
        }
        control.add_bytes_fetched(bytes);
        control.record_blocks(rows.iter().flatten().map(|row| row.block));
    }
    admit.shrink(temporary);
    Ok(rows)
}

fn point_keys(
    pairs: &[(Option<&[u8]>, u32)],
) -> impl FnMut(&mut Charge) -> Result<Option<(Option<bytes::Bytes>, u32)>> {
    let mut pairs = pairs.iter();
    move |charge| {
        let Some(&(key, block)) = pairs.next() else { return Ok(None) };
        if let Some(key) = key {
            charge.grow(key.len()).map_err(StoreError::from).map_err(error::external("point"))?;
        }
        Ok(Some((key.map(bytes::Bytes::copy_from_slice), block)))
    }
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

    pub(crate) fn entered(
        client: &Arc<Client>,
        entry: &Entry,
        blocks: &RangeInclusive<u32>,
        direction: Direction,
        relation: &'static str,
    ) -> Result<(Self, RangeInclusive<u32>)> {
        let span = file_span(client.open().blocks_per_file, blocks, direction);
        let block = first(&span, direction);
        let captured = Self::history(client, entry, span.clone(), relation)?;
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
    declared: Option<Arc<crate::storage::Declaration>>,
    aligned: Option<Arc<crate::storage::Aligned>>,
) -> Result<LogicalPlan> {
    let (schema, typed) = point_schema(block, declared, aligned)?;
    let ss58 = statement.client.format();
    let read = Read::Point {
        entry,
        block,
        blocks: 0..=block,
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
    [entry_prefix(entry), suffix].concat()
}

/// The schema of a point read and the typing of its values: `declared` decodes them, and the
/// rows are raw without it.
fn point_schema(
    block: u32,
    declared: Option<Arc<crate::storage::Declaration>>,
    aligned: Option<Arc<crate::storage::Aligned>>,
) -> Result<(SchemaRef, Option<Arc<Typed>>)> {
    let Some(declared) = declared else {
        return Ok((shukuzo_store::schema::raw("key", "value"), None));
    };
    let aligned = match aligned {
        Some(aligned) => aligned,
        None => crate::storage::shape(
            &datafusion::common::TableReference::bare("point"),
            block..=block,
            core::slice::from_ref(&declared),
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
fn entry_prefix(entry: &Entry) -> &[u8] {
    match entry {
        Entry::Main(key) => key.bytes(),
        Entry::Child(_) | Entry::Extrinsics | Entry::Index(_) => &[],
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
            Some(request) => Read::Indexed { postings: Arc::new(request), blocks: span },
            None => Read::Range { kind: file::Storage::Changes(Entry::Extrinsics), blocks: span },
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
        blocks: RangeInclusive<u32>,
    },
    Missing {
        blocks: RangeInclusive<u32>,
    },
    Point {
        entry: Entry,
        block: u32,
        blocks: RangeInclusive<u32>,
        /// Whether the statement selects `block` or `timestamp`, whose write a flat row derives.
        provenance: shukuzo_store::availability::Provenance,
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
        inputs.sort_by_key(|input| input.blocks().map(|blocks| *blocks.start()));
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
        if blocks.is_empty() {
            return Ok(false);
        }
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
                Read::Range {
                    kind: file::Storage::Changes(Entry::Extrinsics)
                        | file::Storage::Snapshot(Entry::Extrinsics),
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
        let keys = if point.is_none() { self.dynamic_keys(|name| name == "block")? } else { None };
        if keys == Some(1) {
            detail.push_str("blocks depend on a filter computed during execution");
        } else {
            let selected = self.planned_blocks(point)?;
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
        } else if let Read::Point { entry, block: _, blocks: _, provenance: _ } = &first.read {
            let targets = self.targets(entry, first.typed.as_deref())?;
            let exact = targets.iter().all(|target| target.exact);
            match (targets.as_slice(), exact) {
                ([], _) => return Ok(None),
                ([target], _) if target.key.len() == entry_prefix(entry).len() => {}
                ([_], true) => detail.push_str(", key given"),
                ([_], false) => detail.push_str(", key prefix given"),
                (_, true) => write!(detail, ", {} keys given", targets.len())?,
                (_, false) => write!(detail, ", {} key prefixes given", targets.len())?,
            }
            if self.dynamic_keys(|name| name.starts_with("key_"))?.is_some() {
                detail.push_str(", filter on keys computed during execution");
            }
        } else if first.typed.as_ref().is_some_and(|typed| !typed.prefix.is_empty()) {
            detail.push_str(", key prefix given");
        }
        predicate::describe(&mut detail, self.reverse, self.fetch, self.predicate.as_deref())?;
        Ok(Some(detail))
    }

    /// The number of columns in a filter computed during execution that reads a `named` one.
    /// Only a filter on block alone is certain to supply a block predicate.
    fn dynamic_keys<Named: Fn(&str) -> bool>(&self, named: Named) -> Result<Option<usize>> {
        let mut count = None;
        for filter in &self.pruning {
            if filter.exists(|expr| {
                if !expr.is::<DynamicFilterPhysicalExpr>() {
                    return Ok(false);
                }
                let keys = expr.children();
                if keys.iter().any(|key| {
                    key.downcast_ref::<Column>().is_some_and(|column| named(column.name()))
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
            if let Some(implied) = implied(&resolved(filter)?, &schema)? {
                admitting.extend(
                    datafusion::physical_expr::split_conjunction(&implied).into_iter().cloned(),
                );
            }
        }
        Ok(admitting)
    }

    /// The reads of `entry` that the filters leave, as far as they are computed.
    fn targets(&self, entry: &Entry, typed: Option<&Typed>) -> Result<Vec<keys::Target>> {
        let filters = self.pruning.iter().chain(self.predicate.iter().map(|own| &own.expression));
        let filter = datafusion::physical_expr::conjunction(filters.cloned());
        keys::targets(entry, typed, &resolved(&filter)?, self.source.ss58)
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
        let point = self.source.inputs.iter().any(|input| input.point_read().is_some());
        for filter in child_pushdown_result.parent_filters.iter().filter(|_| self.fetch.is_none()) {
            // reason: a join's dynamic filter is one expression over every key until it resolves,
            // so its conjuncts are split when the scan reads them, not here.
            let columns = datafusion::physical_expr::utils::collect_columns(&filter.filter);
            if columns.iter().any(|column| {
                column.name() == "block" || (point && column.name().starts_with("key_"))
            }) {
                scan.pruning.push(Arc::clone(&filter.filter));
            }
        }
        // reason: the scan only skips blocks and keys the filters reject; answering `No` leaves
        // every filter with the parent, which applies it to the rows the scan keeps.
        Ok(FilterPushdownPropagation {
            filters: vec![PushedDown::No; child_pushdown_result.parent_filters.len()],
            updated_node: Some(Arc::new(scan)),
        })
    }
    // plainstyle-allow(receiver-type): DataFusion's `ExecutionPlan` declares this method with an `Arc<Self>` receiver.
    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        // A reset TopK owns a fresh filter; an old bound must not prune its next execution.
        let mut scan = self.as_ref().clone();
        scan.metrics = ExecutionPlanMetricsSet::new();
        scan.pruning = Vec::new();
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
        if let [Input { typed, read: Read::Point { entry, block: _, blocks: _, provenance: _ } }] =
            self.source.inputs.as_slice()
        {
            let targets = self.targets(entry, typed.as_deref())?;
            // reason: a join builds on the side of fewer rows only when both sides state some, and
            // a prefix bounds none.
            let exact = targets.iter().all(|target| target.exact);
            statistics.num_rows =
                Precision::Inexact(if exact { targets.len() } else { usize::MAX });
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

/// `filter` with the filters computed during execution as they now stand.
fn resolved(filter: &Arc<dyn PhysicalExpr>) -> Result<Arc<dyn PhysicalExpr>> {
    Ok(Arc::clone(filter)
        .transform_up(|expr| {
            Ok(match expr.snapshot()? {
                Some(snapshot) => Transformed::yes(snapshot),
                None => Transformed::no(expr),
            })
        })?
        .data)
}

enum Step<'expr> {
    Visit(&'expr Arc<dyn PhysicalExpr>),
    Combine(Operator),
}

/// An expression over [`blocks`] true for the block of every row `expr` keeps; none when `expr`
/// implies nothing about the block.
fn implied(
    expr: &Arc<dyn PhysicalExpr>,
    schema: &SchemaRef,
) -> Result<Option<Arc<dyn PhysicalExpr>>> {
    folded(
        expr,
        |current| {
            if !evaluable(current)? {
                return implied_struct_block_list(current, schema);
            }
            let current = Arc::clone(current);
            datafusion::physical_expr::utils::reassign_expr_columns(current, schema).map(Some)
        },
        |op, left, right| Arc::new(BinaryExpr::new(left, op, right)),
    )
}

/// What `leaf` makes of the operands of `expr`, joined by `both` across conjunctions and
/// disjunctions; none when `expr` keeps rows that `leaf` says nothing about.
fn folded<
    T,
    Leaf: Fn(&Arc<dyn PhysicalExpr>) -> Result<Option<T>>,
    Both: Fn(Operator, T, T) -> T,
>(
    expr: &Arc<dyn PhysicalExpr>,
    leaf: Leaf,
    both: Both,
) -> Result<Option<T>> {
    let mut stack = vec![Step::Visit(expr)];
    let mut values = Vec::new();
    // Bound: each pop visits one expression node or combines two child results.
    while let Some(step) = stack.pop() {
        match step {
            Step::Visit(current) => {
                let value = leaf(current)?;
                if value.is_none()
                    && let Some(binary) = current.downcast_ref::<BinaryExpr>()
                    && matches!(binary.op(), Operator::And | Operator::Or)
                {
                    stack.push(Step::Combine(*binary.op()));
                    stack.push(Step::Visit(binary.right()));
                    stack.push(Step::Visit(binary.left()));
                    continue;
                }
                values.push(value);
            }
            Step::Combine(op) => {
                let right = values.pop().expect("right operand pushed before Combine");
                let left = values.pop().expect("left operand pushed before Combine");
                values.push(match (left, right) {
                    (Some(left), Some(right)) => Some(both(op, left, right)),
                    (Some(side), None) | (None, Some(side)) if op == Operator::And => Some(side),
                    _ => None,
                });
            }
        }
    }
    Ok(values.pop().expect("root expression produces one result"))
}

fn implied_struct_block_list(
    expr: &Arc<dyn PhysicalExpr>,
    schema: &SchemaRef,
) -> Result<Option<Arc<dyn PhysicalExpr>>> {
    // reason: a join on several keys keeps the rows whose keys, as one struct, are among its
    // build rows', so a kept row's block is one of those rows' blocks.
    let Some(list) = expr.downcast_ref::<InListExpr>() else { return Ok(None) };
    if list.negated() {
        return Ok(None);
    }
    let Some(keys) = list.expr().downcast_ref::<ScalarFunctionExpr>() else { return Ok(None) };
    if keys.name() != "struct" {
        return Ok(None);
    }
    let Some(field) = keys.args().iter().position(|key| {
        key.downcast_ref::<Column>().is_some_and(|column| column.name() == "block")
    }) else {
        return Ok(None);
    };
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
    Ok(Some(Arc::new(InListExpr::try_new(
        Arc::new(Column::new("block", 0)),
        blocks,
        false,
        schema,
    )?)))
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

/// Keeps the rows of `rows` whose block every admitting conjunct admits.
fn admit(rows: &mut Vec<file::Version<'_>>, admitting: &[Arc<dyn PhysicalExpr>]) -> Result<()> {
    if admitting.is_empty() || rows.is_empty() {
        return Ok(());
    }
    let groups = rows.chunk_by(|row, next| row.block == next.block);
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
        | Read::Range { blocks, kind: _ }
        | Read::Indexed { blocks, postings: _ }) = &mut self.read
        else {
            unreachable!("a body input spans a block range")
        };
        *blocks = part;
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

    fn blocks(&self) -> Option<&RangeInclusive<u32>> {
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
