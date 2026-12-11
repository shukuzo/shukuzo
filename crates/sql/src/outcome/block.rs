use super::{Plan, Run, fault};
use crate::error::external;
use crate::events::Encoded;
use arrow::array::{
    ArrayRef, AsArray as _, BooleanArray, Decimal256Array, RecordBatch, RecordBatchOptions,
    StringViewArray, StructArray, UInt32Array, new_null_array,
};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, UInt32Type, i256};
use datafusion::common::{DataFusionError, Result};
use shukuzo_core::memory::Charge;
use std::fmt;
use std::sync::Arc;

pub(crate) struct Projection {
    plan: Arc<Plan>,
    body: SchemaRef,
    source: Option<Vec<usize>>,
    fields: SchemaRef,
    order: Vec<Column>,
    outcome: SchemaRef,
    _charge: Charge,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Body {
    Typed,
    Raw,
}

enum Column {
    Body(usize),
    Outcome(usize),
}

const _: () = assert!(size_of::<Column>() == 16);

impl Projection {
    pub(crate) fn new(
        plan: &Arc<Plan>,
        full: &SchemaRef,
        projected: Option<&Vec<usize>>,
        body_layout: Body,
        mut charge: Charge,
    ) -> Result<Self> {
        let width = plan.body_width(full);
        let mut requested = Vec::new();
        let mut source = Vec::new();
        let mut extra = Vec::new();
        let mut order = Vec::new();
        let count = projected.map(Vec::len).unwrap_or(full.fields().len());
        charge.reserve(&mut requested, count).map_err(memory)?;
        charge.reserve(&mut source, width).map_err(memory)?;
        charge.reserve(&mut extra, count).map_err(memory)?;
        charge.reserve(&mut order, count).map_err(memory)?;
        match projected {
            Some(projected) => requested.extend_from_slice(projected),
            None => requested.extend(0..full.fields().len()),
        }
        if body_layout == Body::Typed {
            source.extend(requested.iter().copied().filter(|column| *column < width));
            for name in ["block", "index"] {
                let position = full.index_of(name)?;
                if !source.contains(&position) {
                    source.push(position);
                }
            }
        } else {
            source.extend(0..width);
        }
        let body = Arc::new(full.project(&source)?);
        for &column in &requested {
            if column < width {
                let Some(index) = source.iter().position(|position| *position == column) else {
                    return Err(internal("a requested body column was left out"));
                };
                order.push(Column::Body(index));
            } else {
                order.push(Column::Outcome(extra.len()));
                let Some(field) = full.fields().get(column) else {
                    return Err(internal("a requested outcome lies outside the schema"));
                };
                extra.push(Arc::clone(field));
            }
        }
        let fields = Arc::new(full.project(&requested)?);
        let outcome = Arc::new(Schema::new(extra));
        Ok(Self {
            plan: Arc::clone(plan),
            body,
            source: if body_layout == Body::Typed { Some(source) } else { None },
            fields,
            order,
            outcome,
            _charge: charge,
        })
    }

    pub(crate) const fn source(&self) -> Option<&Vec<usize>> {
        self.source.as_ref()
    }

    pub(crate) const fn body(&self) -> &SchemaRef {
        &self.body
    }

    pub(crate) const fn fields(&self) -> &SchemaRef {
        &self.fields
    }
}

impl fmt::Debug for Projection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExtrinsicOutcomes").field("fields", &self.outcome.fields()).finish()
    }
}

/// The sorted results of one block, kept only while its body is emitted.
struct Block {
    number: u32,
    outcomes: Vec<(u32, Verdict)>,
    fees: Vec<(u32, [Option<u128>; 2])>,
    _charge: Charge,
}

const _: () = assert!(
    size_of::<Block>() == size_of::<[Vec<()>; 2]>() + size_of::<Charge>() + size_of::<usize>(),
    "a block's results are two lists, their charge and its number in one word",
);

enum Verdict {
    Success,
    Failure(Option<fault::Failure>),
}

struct Row<'block> {
    success: bool,
    failure: Option<&'block fault::Failure>,
    fees: [Option<u128>; 2],
}

impl Block {
    fn read(plan: &Plan, number: u32, run: &Run, mut charge: Charge) -> Result<Self> {
        let mut outcomes = Vec::new();
        let mut fees = Vec::new();
        plan.reader.visit_encoded(number, &mut charge, |record, charge| {
            input(run, number, &record, &mut outcomes, &mut fees, charge)
        })?;
        outcomes.sort_unstable_by_key(|(index, _)| *index);
        fees.sort_unstable_by_key(|(index, _)| *index);
        Ok(Self { number, outcomes, fees, _charge: charge })
    }

    fn row(&self, run: &Run, index: u32) -> Result<Row<'_>> {
        let (success, failure) = if run.status.is_some() {
            match found(&self.outcomes, index) {
                [(_, Verdict::Success)] => (true, None),
                [(_, Verdict::Failure(failure))] => (false, failure.as_ref()),
                _ => {
                    return Err(at_index(
                        self.number,
                        index,
                        "expected exactly one System outcome",
                    ));
                }
            }
        } else {
            (false, None)
        };
        let fees = match found(&self.fees, index) {
            [] => [None, None],
            [(_, amounts)] => *amounts,
            _ => return Err(at_index(self.number, index, "duplicate TransactionFeePaid")),
        };
        Ok(Row { success, failure, fees })
    }
}

fn input(
    run: &Run,
    block: u32,
    record: &Encoded<'_>,
    outcomes: &mut Vec<(u32, Verdict)>,
    fees: &mut Vec<(u32, [Option<u128>; 2])>,
    charge: &mut Charge,
) -> Result<()> {
    let Some(index) = record.extrinsic_index else { return Ok(()) };
    if let Some(status) = &run.status {
        let state = if record.encoded.starts_with(&status.success) {
            Some(Verdict::Success)
        } else if record.encoded.starts_with(&status.failed) {
            let fault = status
                .error
                .as_ref()
                .map(|error| error.read(record.payload, charge))
                .transpose()
                .map_err(|error| {
                    error.context(format!("extrinsic outcome at block {block} index {index}"))
                })?;
            Some(Verdict::Failure(fault))
        } else {
            None
        };
        if let Some(state) = state {
            push(outcomes, (index, state), charge)?;
            return Ok(());
        }
    }
    if let Some(fee) = run.fees.as_ref().filter(|fee| fee.matches(record.encoded)) {
        let amounts = fee.read(record.payload, charge).map_err(|error| {
            error.context(format!("TransactionFeePaid at block {block} index {index}"))
        })?;
        push(fees, (index, amounts), charge)?;
    }
    Ok(())
}

fn push<T>(items: &mut Vec<T>, value: T, charge: &mut Charge) -> Result<()> {
    if items.len() == items.capacity() {
        let additional = items.capacity().max(8);
        charge.reserve(items, additional).map_err(memory)?;
    }
    items.push(value);
    Ok(())
}

fn found<T>(items: &[(u32, T)], index: u32) -> &[(u32, T)] {
    let first = items.partition_point(|(at, _)| *at < index);
    let rest = items.get(first..).expect("partition starts within its input");
    let last = rest.partition_point(|(at, _)| *at == index);
    rest.get(..last).expect("partition ends within its input")
}

fn render(
    rows: &[Row<'_>],
    run: &Run,
    projection: &Projection,
    charge: &mut Charge,
) -> Result<RecordBatch> {
    let mut arrays = Vec::new();
    charge.reserve(&mut arrays, projection.outcome.fields().len()).map_err(memory)?;
    for field in projection.outcome.fields() {
        let array: ArrayRef = match field.name().as_str() {
            "success" => {
                reservation(charge, rows.len(), 1)?;
                Arc::new(rows.iter().map(|row| Some(row.success)).collect::<BooleanArray>())
            }
            "error" => error_column(projection, run, field, rows, charge)?,
            "fee" => amounts(rows, 0, charge)?,
            "tip" => amounts(rows, 1, charge)?,
            _ => return Err(internal("unknown outcome field")),
        };
        arrays.push(array);
    }
    let options = RecordBatchOptions::new().with_row_count(Some(rows.len()));
    let batch =
        RecordBatch::try_new_with_options(Arc::clone(&projection.outcome), arrays, &options)?;
    let bytes = batch.get_array_memory_size();
    charge.resize(bytes).map_err(memory)?;
    shukuzo_store::schema::output::owned(batch, charge.split(bytes))
        .map_err(external("extrinsic outcomes"))
}

fn amounts(rows: &[Row<'_>], component: usize, charge: &mut Charge) -> Result<ArrayRef> {
    reservation(charge, rows.len(), size_of::<i256>() + 1)?;
    let amounts: Decimal256Array = rows
        .iter()
        .map(|row| {
            row.fees.get(component).copied().flatten().map(|amount| i256::from_parts(amount, 0))
        })
        .collect();
    Ok(Arc::new(amounts.with_precision_and_scale(39, 0)?))
}

fn error_column(
    projection: &Projection,
    run: &Run,
    field: &Field,
    rows: &[Row<'_>],
    charge: &mut Charge,
) -> Result<ArrayRef> {
    let DataType::Struct(fields) = field.data_type() else {
        return Err(internal("error field must be a record"));
    };
    let error = run
        .status
        .as_ref()
        .and_then(|status| status.error.as_ref())
        .expect("an error column has one local error declaration");
    let failures = rows.iter().map(|row| row.failure);
    let mut labels = Vec::new();
    let mut scratch = charge.split(0);
    scratch.reserve(&mut labels, rows.len()).map_err(memory)?;
    labels.extend(failures.clone().map(|failure| match failure {
        Some(failure) => error.labels(failure),
        None => (None, None),
    }));
    let mut copied = 0_usize;
    for &(pallet, name) in &labels {
        let next = copied
            .checked_add(pallet.map(str::len).unwrap_or(0))
            .and_then(|sum| sum.checked_add(name.map(str::len).unwrap_or(0)));
        let Some(next) = next else {
            return Err(internal("dispatch error label bytes exceed usize"));
        };
        copied = next;
    }
    reservation(charge, rows.len(), 2 * 17 + 1)?;
    reservation(charge, copied, 2)?;
    let pallet: StringViewArray = labels.iter().map(|&(pallet, _)| pallet).collect();
    let name: StringViewArray = labels.iter().map(|&(_, name)| name).collect();
    let (_, value_field) = fields.find("value").expect("an error record has a value field");
    let value = match &projection.plan.domain {
        Some(domain) => error.values(domain, value_field, failures.clone(), charge)?,
        None => new_null_array(value_field.data_type(), rows.len()),
    };
    let valid = NullBuffer::from(failures.map(|failure| failure.is_some()).collect::<Vec<_>>());
    Ok(Arc::new(StructArray::try_new_with_length(
        fields.clone(),
        vec![Arc::new(pallet), Arc::new(name), value],
        Some(valid),
        rows.len(),
    )?))
}

fn reservation(charge: &mut Charge, count: usize, bytes: usize) -> Result<()> {
    let Some(bytes) = count.checked_mul(bytes) else {
        return Err(internal("extrinsic outcome bytes exceed usize"));
    };
    charge.grow(bytes).map_err(memory)
}

fn at_index(block: u32, index: u32, problem: &str) -> DataFusionError {
    DataFusionError::Execution(format!("extrinsics at block {block} index {index}: {problem}"))
}

fn internal(problem: &str) -> DataFusionError {
    DataFusionError::Internal(String::from(problem))
}

fn memory(error: shukuzo_core::memory::MemoryError) -> DataFusionError {
    external("extrinsic outcomes")(shukuzo_store::StoreError::from(error))
}

pub(crate) struct Batches<I> {
    input: I,
    next: Option<RecordBatch>,
    offset: usize,
    rows: Rows,
}

/// Attaches the captured events of each block to the body positions emitted by either reader.
pub(crate) struct Rows {
    projection: Arc<Projection>,
    /// Between batches, the last one's last block, which the next can start inside.
    events: Vec<Block>,
    charge: Charge,
    reads: Option<datafusion::physical_plan::metrics::Count>,
}

impl<I: Iterator<Item = Result<RecordBatch>>> Batches<I> {
    pub(crate) const fn new(
        input: I,
        projection: Arc<Projection>,
        charge: Charge,
        reads: Option<datafusion::physical_plan::metrics::Count>,
    ) -> Self {
        Self { input, next: None, offset: 0, rows: Rows::new(projection, charge, reads) }
    }

    fn advance(&mut self) -> Result<Option<RecordBatch>> {
        loop {
            if self.next.as_ref().is_none_or(|batch| self.offset == batch.num_rows()) {
                self.next = self.input.next().transpose()?;
                self.offset = 0;
            }
            let Some(batch) = &self.next else { return Ok(None) };
            let blocks = coordinate(batch, "block")?;
            let remaining =
                blocks.values().get(self.offset..).expect("the offset is inside its batch");
            let plan = &self.rows.projection.plan;
            let Some(rows @ [block, ..]) = plan.declared(remaining).next() else { continue };
            let (block, chunk) = (*block, batch.slice(self.offset, rows.len()));
            self.offset += chunk.num_rows();
            return self.rows.append(block, &chunk).map(Some);
        }
    }
}

impl Rows {
    pub(crate) const fn new(
        projection: Arc<Projection>,
        charge: Charge,
        reads: Option<datafusion::physical_plan::metrics::Count>,
    ) -> Self {
        Self { projection, events: Vec::new(), charge, reads }
    }

    /// Adds the outcome columns to `batch`, whose extrinsics execute under `block`'s declaration
    /// and stand together by block.
    pub(crate) fn append(&mut self, block: u32, batch: &RecordBatch) -> Result<RecordBatch> {
        let Self { projection, events, charge, reads } = self;
        let blocks = coordinate(batch, "block")?.values();
        let indexes = coordinate(batch, "index")?.values();
        let run = projection.plan.run(block)?;
        events.retain(|held| blocks.first() == Some(&held.number));
        let count = blocks.chunk_by(|left, right| left == right).count();
        charge.reserve(events, count - events.len()).map_err(memory)?;
        for &number in blocks {
            if events.last().is_some_and(|held| held.number == number) {
                continue;
            }
            if let Some(reads) = reads {
                reads.add(1);
            }
            events.push(Block::read(&projection.plan, number, run, charge.split(0))?);
        }
        let mut work = charge.split(0);
        let mut rows = Vec::new();
        work.reserve(&mut rows, batch.num_rows()).map_err(memory)?;
        let mut positions = indexes.iter();
        // reason: `events` holds one block for each chunk of equal blocks.
        for (held, chunk) in events.iter().zip(blocks.chunk_by(|left, right| left == right)) {
            for index in positions.by_ref().take(chunk.len()) {
                rows.push(held.row(run, *index)?);
            }
        }
        let mut output = charge.split(0);
        let outcomes = render(&rows, run, projection, &mut output)?;
        let last = events.pop();
        events.clear();
        events.extend(last);
        let arrays = self
            .projection
            .order
            .iter()
            .map(|column| match *column {
                Column::Body(index) => Arc::clone(batch.column(index)),
                Column::Outcome(index) => Arc::clone(outcomes.column(index)),
            })
            .collect();
        let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        Ok(RecordBatch::try_new_with_options(
            Arc::clone(&self.projection.fields),
            arrays,
            &options,
        )?)
    }
}

impl<I: Iterator<Item = Result<RecordBatch>>> Iterator for Batches<I> {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        self.advance().transpose()
    }
}

fn coordinate<'batch>(batch: &'batch RecordBatch, name: &str) -> Result<&'batch UInt32Array> {
    let Some(values) =
        batch.column_by_name(name).and_then(|values| values.as_primitive_opt::<UInt32Type>())
    else {
        return Err(internal("body projection omitted its block or index"));
    };
    Ok(values)
}
