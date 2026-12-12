use crate::error::external;
use crate::lookup::{self, Prepared};
use crate::storage::Aligned;
use crate::tables::Statement;
use crate::{history, outcome, table};
use arrow::array::{BooleanArray, RecordBatch, UInt32Array};
use arrow::datatypes::{DataType, SchemaRef};
use core::num::NonZeroUsize;
use core::ops::RangeInclusive;
use datafusion::catalog::streaming::StreamingTable;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::datasource::provider_as_source;
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::logical_expr::{LogicalPlan, LogicalPlanBuilder};
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::physical_plan::streaming::PartitionStream;
use parity_scale_codec::{Compact, Decode as _};
use shukuzo_core::extrinsic::table::{Selection, Table};
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;
use shukuzo_store::import::{Blocks, Direction, LookupMetadata, Occurrence};
use shukuzo_store::{StoreError, schema};
use std::fmt;
use std::sync::Arc;

/// A signer predicate can use an index in one execution run and scan in the next.
pub(crate) fn plan(
    statement: &Statement,
    blocks: &RangeInclusive<u32>,
    aligned: &Arc<Aligned>,
    literal: &ScalarValue,
    outcomes: Option<&Arc<outcome::Plan>>,
) -> Result<LogicalPlan> {
    let history = statement.captured();
    let (runs, _allocation) = history
        .lookup_metadata(&statement.tables.store, blocks.clone())
        .map_err(external("signed_account"))?;
    let extension = statement.tables.store.chain().extension();
    let fields = Fields::new(table::views(&aligned.fields()), outcomes);
    let native = match outcomes {
        Some(plan) => history::Relation::Outcomes {
            aligned: Some(Arc::clone(aligned)),
            plan: Arc::clone(plan),
        },
        None => history::Relation::AlignedBodies(Arc::clone(aligned)),
    };
    let selections =
        Arc::new(MemoryConsumer::new("indexed extrinsic selections").register(&statement.pool));
    let mut plans = Vec::new();
    let mut charge = history::charge(&history, 0).map_err(external("signed_account"))?;
    charge.reserve(&mut plans, runs.len()).map_err(lookup::memory)?;
    for LookupMetadata { blocks: span, metadata } in runs {
        let block = *span.start();
        let declaration = metadata
            .map(|metadata| statement.tables.store.extrinsic_table(&metadata))
            .transpose()
            .map_err(external("signed_account"))?
            .flatten();
        let Some(declaration) = declaration else {
            return Err(external("signed_account")(StoreError::MissingMetadata { block }));
        };
        let entry = declaration
            .account()
            .filter(|(_, path)| !path.segments.is_empty())
            .map(|(_, path)| Entry::Index(extension.index_path(path).clone()));
        let indexed = entry.as_ref().is_some_and(|entry| {
            history
                .lookup_runs(entry, span.clone())
                .next()
                .is_some_and(|(range, indexed)| indexed && range == span)
        });
        let entry = if indexed && representable(&declaration, literal, &mut charge)? {
            entry
        } else {
            None
        };
        let plan = match entry {
            Some(entry) => {
                let prepared = Prepared::new(statement, entry, Occurrence::Signers, literal, span)?;
                let selection = selection(&declaration, aligned)?;
                selections.try_grow(selection.size())?;
                let relation = Relation {
                    prepared: Arc::new(prepared),
                    blocks: history.blocks(),
                    declaration,
                    selection: Arc::new(selection),
                    aligned: Arc::clone(aligned),
                    fields: fields.clone(),
                    _selections: Arc::clone(&selections),
                };
                indexed_relation(relation)?
            }
            None => {
                let first = *span.start();
                history::read(statement, Entry::Extrinsics, span, first, &native, None)?.1
            }
        };
        plans.push(plan);
    }
    match table::union(plans.into_iter().map(Ok))? {
        Some(plan) => Ok(plan),
        None => table::empty(Arc::clone(fields.full())),
    }
}

fn representable(declaration: &Table, literal: &ScalarValue, charge: &mut Charge) -> Result<bool> {
    let Some((field, _)) = declaration.account() else { return Ok(false) };
    let mut scratch = charge.split(0);
    match lookup::literal(literal, field, &mut scratch) {
        Ok(_) => Ok(true),
        Err(error)
            if matches!(
                error.find_root(),
                DataFusionError::Plan(_) | DataFusionError::ArrowError(_, _)
            ) =>
        {
            Ok(false)
        }
        Err(error) => Err(error),
    }
}

/// The selection of `declaration` decoding the members `aligned` gives data: those the statement
/// reads, as `bodies` types every other member Null.
fn selection(declaration: &Table, aligned: &Aligned) -> Result<Selection> {
    let fields = aligned.fields();
    let value = fields.field_with_name("value")?;
    let (DataType::Struct(read), DataType::Struct(native)) =
        (value.data_type(), declaration.field().data_type())
    else {
        unreachable!("an extrinsic is a struct")
    };
    let paths: Vec<_> = read
        .iter()
        .filter(|member| member.data_type() != &DataType::Null)
        .filter_map(|member| native.find(member.name()).map(|(position, _)| vec![position]))
        .collect();
    declaration.selection(&paths).map_err(external("indexed extrinsic"))
}

fn indexed_relation(relation: Relation) -> Result<LogicalPlan> {
    let source =
        StreamingTable::try_new(Arc::clone(relation.fields.full()), vec![Arc::new(relation)])?;
    LogicalPlanBuilder::scan("signed_accounts", provider_as_source(Arc::new(source)), None)?.build()
}

#[derive(Clone)]
struct Relation {
    prepared: Arc<Prepared>,
    blocks: Arc<Blocks>,
    declaration: Arc<Table>,
    selection: Arc<Selection>,
    aligned: Arc<Aligned>,
    fields: Fields,
    /// The statement's reservation of every run's selection, held for as long as the plan.
    _selections: Arc<MemoryReservation>,
}

#[derive(Clone)]
struct Fields {
    body: SchemaRef,
    outcome: Option<Outcome>,
}

#[derive(Clone)]
struct Outcome {
    plan: Arc<outcome::Plan>,
    fields: SchemaRef,
}

impl Fields {
    fn new(body: SchemaRef, plan: Option<&Arc<outcome::Plan>>) -> Self {
        let outcome =
            plan.map(|plan| Outcome { plan: Arc::clone(plan), fields: plan.schema(&body) });
        Self { body, outcome }
    }

    fn full(&self) -> &SchemaRef {
        self.outcome.as_ref().map(|outcome| &outcome.fields).unwrap_or(&self.body)
    }
}

impl fmt::Debug for Relation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IndexedSigners").finish_non_exhaustive()
    }
}

impl PartitionStream for Relation {
    fn schema(&self) -> &SchemaRef {
        self.fields.full()
    }

    fn execute(&self, ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let limit = ctx.session_config().batch_size().max(1);
        if let Some(outcomes) = &self.fields.outcome {
            return self.with_outcomes(&ctx, limit, &outcomes.plan);
        }
        let relation = self.clone();
        lookup::stream(
            "indexed extrinsics",
            Arc::clone(self.fields.full()),
            &ctx,
            move |active, emit| relation.read(limit, active, |_, batch| emit(batch)),
        )
    }
}

impl Relation {
    fn with_outcomes(
        &self,
        context: &TaskContext,
        limit: usize,
        plan: &Arc<outcome::Plan>,
    ) -> SendableRecordBatchStream {
        let relation = self.clone();
        let plan = Arc::clone(plan);
        let memory = Arc::new(
            MemoryConsumer::new("indexed extrinsic outcomes").register(context.memory_pool()),
        );
        lookup::stream_published(Arc::clone(self.fields.full()), context, move |active, emit| {
            let mut charge = table::charge(memory)?;
            let projection = outcome::Projection::new(
                &plan,
                relation.fields.full(),
                None,
                outcome::Body::Typed,
                charge.split(0),
            )?;
            let mut rows = outcome::Rows::new(Arc::new(projection), charge.split(0), None);
            relation.read(limit, active, |block, body| {
                let bytes = body.get_array_memory_size();
                charge.grow(bytes).map_err(lookup::memory)?;
                let body = schema::output::owned(body, charge.split(bytes))
                    .map_err(external("indexed extrinsics"))?;
                emit(rows.append(block, &body)?)
            })
        })
    }

    fn read(
        &self,
        limit: usize,
        active: &dyn Fn() -> bool,
        mut emit: impl FnMut(u32, RecordBatch) -> Result<bool>,
    ) -> Result<()> {
        self.prepared.grouped(limit, active, signer, |block, positions, charge| {
            emit(block, self.body(block, positions, active, charge)?)
        })
    }

    fn body(
        &self,
        block: u32,
        positions: &[(u32, u32)],
        active: &dyn Fn() -> bool,
        charge: &mut Charge,
    ) -> Result<RecordBatch> {
        let mut scratch = charge.split(0);
        let bodies = self
            .blocks
            .bodies_batch(
                block..=block,
                Direction::Forward,
                NonZeroUsize::MIN,
                NonZeroUsize::MIN,
                &mut scratch,
                Some(active),
            )
            .map_err(external("indexed body"))?;
        let Some(input) = bodies.and_then(|(_, mut bodies)| bodies.remove(&block)) else {
            return Err(external("indexed body")(StoreError::MissingHistory { block }));
        };
        let mut selected = Vec::new();
        scratch.reserve(&mut selected, positions.len()).map_err(lookup::memory)?;
        for &(_, ordinal) in positions {
            let candidate = usize::try_from(ordinal).ok().and_then(|at| input.get(at));
            let Some(encoded) = candidate else {
                return Err(DataFusionError::Execution(format!(
                    "indexed extrinsic {ordinal} has no source at block {block}"
                )));
            };
            selected.push(Some(encoded.as_slice()));
        }
        let values = self
            .declaration
            .rows_selection(&selected, &self.selection, &mut scratch)
            .map_err(external("indexed extrinsic"))?;
        scratch.grow(4 * positions.len() * size_of::<u32>()).map_err(lookup::memory)?;
        let body = RecordBatch::try_new(
            schema::extrinsics(self.selection.field()),
            vec![
                Arc::new(UInt32Array::from_iter_values(positions.iter().map(|(_, index)| *index))),
                Arc::new(UInt32Array::from(vec![block; positions.len()])),
                Arc::new(BooleanArray::from(vec![false; positions.len()])),
                values,
            ],
        )?;
        self.aligned.project(body, &self.fields.body, &mut scratch)
    }
}

fn signer(row: &shukuzo_store::file::Row, prefix: &[u8]) -> Result<(u32, u32)> {
    let (entry, mut suffix) = lookup::source(row, prefix)?;
    let ordinal = Compact::<u32>::decode(&mut suffix).map_err(external("signer posting"))?.0;
    if entry != Entry::Extrinsics || !suffix.is_empty() {
        return Err(external("signer posting")(StoreError::UnexpectedKey));
    }
    Ok((row.block, ordinal))
}
