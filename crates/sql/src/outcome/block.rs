use super::{Plan, Run, fault};
use crate::error::external;
use crate::events::Encoded;
use arrow::array::{
    Array as _, ArrayRef, AsArray as _, BooleanArray, Decimal256Array, RecordBatch,
    RecordBatchOptions, StringViewArray, StructArray, UInt32Array, new_null_array,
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

/// The sorted results from the current block, kept only while that block's body is emitted.
struct Block {
    number: u32,
    outcomes: Vec<(u32, Verdict)>,
    fees: Vec<(u32, [Option<u128>; 2])>,
    _charge: Charge,
}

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
    block: &Block,
    run: &Run,
    projection: &Projection,
    indexes: &UInt32Array,
    charge: &mut Charge,
) -> Result<RecordBatch> {
    let mut rows = Vec::new();
    charge.reserve(&mut rows, indexes.len()).map_err(memory)?;
    for index in indexes.values() {
        rows.push(block.row(run, *index)?);
    }
    let mut arrays = Vec::new();
    charge.reserve(&mut arrays, projection.outcome.fields().len()).map_err(memory)?;
    for field in projection.outcome.fields() {
        let array: ArrayRef = match field.name().as_str() {
            "success" => {
                reservation(charge, rows.len(), 1)?;
                Arc::new(rows.iter().map(|row| Some(row.success)).collect::<BooleanArray>())
            }
            "error" => error_column(projection, run, field, &rows, charge)?,
            "fee" => amounts(&rows, 0, charge)?,
            "tip" => amounts(&rows, 1, charge)?,
            _ => return Err(internal("unknown outcome field")),
        };
        arrays.push(array);
    }
    let options = RecordBatchOptions::new().with_row_count(Some(rows.len()));
    let batch =
        RecordBatch::try_new_with_options(Arc::clone(&projection.outcome), arrays, &options)?;
    let bytes = crate::table::batch_bytes(&batch);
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
    let labels = failures.clone().map(|failure| match failure {
        Some(failure) => error.labels(failure),
        None => (None, None),
    });
    let mut copied = 0_usize;
    for (pallet, name) in labels.clone() {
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
    let pallet: StringViewArray = labels.clone().map(|(pallet, _)| pallet).collect();
    let name: StringViewArray = labels.map(|(_, name)| name).collect();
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

/// Attaches one captured event block to the body positions emitted by either reader.
pub(crate) struct Rows {
    projection: Arc<Projection>,
    block: Option<Block>,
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
            if batch.num_rows() == 0 {
                continue;
            }
            let blocks = coordinate(batch, "block")?;
            let number = blocks.value(self.offset);
            let remaining =
                blocks.values().get(self.offset..).expect("the offset is inside its batch");
            let count = remaining.iter().take_while(|&&block| block == number).count();
            let chunk = batch.slice(self.offset, count);
            self.offset += count;
            let indexes = coordinate(&chunk, "index")?;
            if indexes.null_count() == count {
                continue;
            }
            if indexes.null_count() != 0 {
                return Err(internal("a body has both extrinsics and an empty marker"));
            }
            return self.rows.extend(number, indexes, &chunk).map(Some);
        }
    }
}

impl Rows {
    pub(crate) const fn new(
        projection: Arc<Projection>,
        charge: Charge,
        reads: Option<datafusion::physical_plan::metrics::Count>,
    ) -> Self {
        Self { projection, block: None, charge, reads }
    }

    pub(crate) fn append(&mut self, number: u32, batch: &RecordBatch) -> Result<RecordBatch> {
        let indexes = coordinate(batch, "index")?;
        self.extend(number, indexes, batch)
    }

    fn extend(
        &mut self,
        number: u32,
        indexes: &UInt32Array,
        chunk: &RecordBatch,
    ) -> Result<RecordBatch> {
        let plan = &self.projection.plan;
        let run = plan.run(number)?;
        if self.block.as_ref().is_none_or(|block| block.number != number) {
            self.block = None;
            if let Some(reads) = &self.reads {
                reads.add(1);
            }
            self.block = Some(Block::read(plan, number, run, self.charge.split(0))?);
        }
        let block = self.block.as_ref().expect("this block's event record was loaded");
        let mut charge = self.charge.split(0);
        let outcomes = render(block, run, &self.projection, indexes, &mut charge)?;
        let arrays = self
            .projection
            .order
            .iter()
            .map(|column| match *column {
                Column::Body(index) => Arc::clone(chunk.column(index)),
                Column::Outcome(index) => Arc::clone(outcomes.column(index)),
            })
            .collect();
        let options = RecordBatchOptions::new().with_row_count(Some(chunk.num_rows()));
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
