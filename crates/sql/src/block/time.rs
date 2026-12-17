//! The session's block clock. Compare instants in nanoseconds so a strict bound
//! between two milliseconds never becomes a bound on the earlier millisecond.
use core::ops::{Bound, RangeInclusive};
use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray as _, TimestampMillisecondBuilder};
use arrow::compute::SortOptions;
use arrow::datatypes::{DataType, Schema, SchemaRef, TimeUnit, UInt32Type};
use datafusion::catalog::TableProvider;
use datafusion::catalog::view::ViewTable;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{DFSchema, DataFusionError, Result, ScalarValue};
use datafusion::datasource;
use datafusion::logical_expr::expr_rewriter::FunctionRewrite;
use datafusion::logical_expr::{self, ColumnarValue, Expr, LogicalPlanBuilder, Volatility};
use datafusion::physical_expr::PhysicalSortExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::PlanProperties;
use shukuzo_store::{Clock, ReadView, StoreError};

use crate::error::{self, SqlError};
use crate::relation::Span;
use crate::session::arithmetic;

const BATCH: usize = 1024;
const MILLIS: i128 = 1_000_000;

pub(crate) fn literal(expr: &Expr) -> Option<i128> {
    let Expr::Literal(value, _) = expr else { return None };
    value_nanos(value)
}

pub(crate) fn value(value: &ScalarValue) -> Option<i128> {
    value_nanos(value)
}

fn value_nanos(value: &ScalarValue) -> Option<i128> {
    if let ScalarValue::Utf8(Some(text))
    | ScalarValue::LargeUtf8(Some(text))
    | ScalarValue::Utf8View(Some(text)) = value
    {
        let time = match text.parse::<chrono::NaiveDate>() {
            Ok(date) => date.and_time(chrono::NaiveTime::MIN).and_utc(),
            Err(_) => chrono::DateTime::parse_from_rfc3339(text).ok()?.to_utc(),
        };
        return Some(
            i128::from(time.timestamp()) * 1_000_000_000
                + i128::from(time.timestamp_subsec_nanos()),
        );
    }
    instant(value)
}

pub(crate) fn instant(value: &ScalarValue) -> Option<i128> {
    #[expect(clippy::wildcard_enum_match_arm, reason = "only timestamp scalars name instants")]
    match value {
        ScalarValue::TimestampSecond(Some(value), _) => Some(i128::from(*value) * 1_000_000_000),
        ScalarValue::TimestampMillisecond(Some(value), _) => Some(i128::from(*value) * MILLIS),
        ScalarValue::TimestampMicrosecond(Some(value), _) => Some(i128::from(*value) * 1000),
        ScalarValue::TimestampNanosecond(Some(value), _) => Some(i128::from(*value)),
        _ => None,
    }
}

fn below(
    written: &dyn core::fmt::Display,
    column: &'static str,
    from: u32,
    first: u32,
    end: u32,
) -> DataFusionError {
    error::declared::column(
        written,
        first..=end.min(from - 1),
        format_args!("this node holds the runtime from block {from}"),
        "are headers whose time it cannot state",
        format_args!("{column} >= {from}"),
        "timestamp",
    )
}

/// Refuse only the time the scan reached. The remedy names the whole requested interval.
pub(crate) fn require(
    view: &ReadView,
    reached: &RangeInclusive<u32>,
    requested: &RangeInclusive<u32>,
) -> Result<()> {
    let clock = view.clock().map_err(error::external("timestamp"))?;
    let first = (*reached.start()).max(1);
    let from = *clock.blocks().start();
    if first < from && first <= *reached.end() {
        return Err(below(
            &"timestamp",
            "block",
            from,
            (*requested.start()).max(1),
            *requested.end(),
        ));
    }
    clock.require(reached).map_err(error::external("timestamp"))
}

fn at(clock: &Clock, block: u32) -> Result<String> {
    let ms = clock.at(block).map_err(error::external("timestamp"))?;
    let Some(time) = chrono::DateTime::from_timestamp_millis(ms) else {
        return Err(error::external("timestamp")(StoreError::TimeOverflow));
    };
    Ok(time.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true))
}

fn outside(clock: &Clock, head: u32, written: &dyn core::fmt::Display) -> Result<DataFusionError> {
    let from = *clock.blocks().start();
    let span = if from <= head {
        Some(Box::new((from, at(clock, from)?, at(clock, head)?)))
    } else {
        None
    };
    Ok(DataFusionError::External(Box::new(SqlError::TimeRange {
        written: format!("{written}").into_boxed_str(),
        span,
        head,
    })))
}

/// AS OF alone chooses the last block at or before the requested instant.
pub(crate) fn resolve(clock: &Clock, head: u32, time: i128, written: &str) -> Result<u32> {
    let from = *clock.blocks().start();
    let blocks = from..=head;
    clock.require(&blocks).map_err(error::external("TIMESTAMP AS OF"))?;
    let after = clock
        .first(blocks, |at| i128::from(at) * MILLIS > time)
        .map_err(error::external("TIMESTAMP AS OF"))?;
    if after == from
        || (after > head
            && i128::from(clock.at(head).map_err(error::external("TIMESTAMP AS OF"))?) * MILLIS
                < time)
    {
        return Err(outside(clock, head, &written)?);
    }
    Ok(after - 1)
}

#[derive(PartialEq, Eq)]
pub(crate) struct Filter {
    pub span: Span<i128>,
    pub written: String,
}

/// Extracts the combined `timestamp` span and a human-readable written predicate from pushed-down
/// `filters`.
pub(crate) fn filter(filters: &[Expr]) -> Option<Filter> {
    let mut combined: Option<Span<i128>> = None;
    let mut written: Option<String> = None;
    for expr in filters {
        if let Some((span, _)) =
            crate::relation::span(expr, "timestamp", literal, crate::session::STATEMENT)
        {
            combined = Some(match combined {
                Some(current) => current.intersect(span),
                None => span,
            });
            if written.is_none() {
                written = Some(format_filter(expr));
            }
        }
    }
    let written = match written {
        Some(text) => text,
        None => String::from("timestamp"),
    };
    Some(Filter { span: combined?, written })
}

fn format_nanos(nanos: i128) -> String {
    let Ok(nanos) = i64::try_from(nanos) else { return format!("{nanos}") };
    chrono::DateTime::from_timestamp_nanos(nanos)
        .to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)
}

fn format_filter(expr: &Expr) -> String {
    if let Expr::BinaryExpr(binary) = expr
        && let Some((op, other)) = crate::relation::comparison(binary, "timestamp")
        && let Some(nanos) = literal(other)
    {
        return format!("timestamp {op} '{}'", format_nanos(nanos));
    }
    if let Expr::Between(between) = expr
        && !between.negated
        && let (Some(low), Some(high)) = (literal(&between.low), literal(&between.high))
    {
        return format!("timestamp BETWEEN '{}' AND '{}'", format_nanos(low), format_nanos(high));
    }
    String::from("timestamp")
}

fn cut<F: Fn(i128) -> bool>(clock: &Clock, range: RangeInclusive<u32>, test: F) -> Result<u32> {
    clock.first(range, |ms| test(i128::from(ms) * MILLIS)).map_err(error::external("timestamp"))
}

/// Only genesis has no time. A shorter duration can invert adjacent slot starts.
pub(crate) fn ordered(
    properties: PlanProperties,
    view: &ReadView,
    blocks: &RangeInclusive<u32>,
) -> Result<PlanProperties> {
    let schema = properties.eq_properties.schema();
    let Some((index, _)) = schema.fields().find("timestamp") else { return Ok(properties) };
    let clock = view.clock().map_err(error::external("timestamp"))?;
    let mut shorter = false;
    let durations = clock.shorter_durations(blocks, |_| {
        shorter = true;
        Ok(())
    });
    if shorter || durations.is_err() {
        return Ok(properties);
    }
    let mut orders = properties.eq_properties.clone();
    let time = PhysicalSortExpr::new(
        Arc::new(Column::new("timestamp", index)),
        SortOptions::new(false, true),
    );
    if !blocks.contains(&0) {
        orders.add_ordering([time.clone().nulls_last()]);
    }
    orders.add_ordering([time]);
    Ok(properties.with_eq_properties(orders))
}

pub(crate) fn narrowed(
    clock: &Clock,
    blocks: RangeInclusive<u32>,
    times: &Span<i128>,
    written: &dyn core::fmt::Display,
    column: &'static str,
) -> Result<RangeInclusive<u32>> {
    let from = *clock.blocks().start();
    let end = *blocks.end();
    if blocks.is_empty() || end == 0 {
        return Ok(RangeInclusive::new(1, 0));
    }
    let first = (*blocks.start()).max(1);
    if first < from {
        if from > end {
            return Err(below(written, column, from, first, end));
        }
        let held = i128::from(clock.at(from).map_err(error::external("timestamp"))?) * MILLIS;
        match times.low {
            Bound::Included(value) | Bound::Excluded(value) if value >= held => {}
            Bound::Included(_) | Bound::Excluded(_) | Bound::Unbounded => {
                return Err(below(written, column, from, first, end));
            }
        }
    }
    let timed = first.max(from)..=end;
    clock.require(&timed).map_err(error::external("timestamp"))?;
    let start = match times.low {
        Bound::Unbounded => *timed.start(),
        Bound::Included(time) => cut(clock, timed, |at| at >= time)?,
        Bound::Excluded(time) => cut(clock, timed, |at| at > time)?,
    };
    let after = match times.high {
        Bound::Unbounded => end + 1,
        Bound::Included(time) => cut(clock, start..=end, |at| at > time)?,
        Bound::Excluded(time) => cut(clock, start..=end, |at| at >= time)?,
    };
    Ok(start..=after - 1)
}

pub(crate) fn array<I: Iterator<Item = Option<u32>>>(
    clock: &Clock,
    count: usize,
    blocks: I,
) -> Result<ArrayRef, StoreError> {
    let mut times = TimestampMillisecondBuilder::with_capacity(count);
    let mut batch = [0; BATCH];
    let mut used = 0;
    for number in blocks {
        if used == BATCH || number.is_none() {
            clock
                .gather(batch.get(..used).expect("the batch holds every filled slot"), |time| {
                    times.append_option(time)
                })?;
            used = 0;
        }
        if let Some(block) = number {
            *batch.get_mut(used).expect("a full batch was emitted") = block;
            used += 1;
        } else {
            times.append_null();
        }
    }
    clock.gather(batch.get(..used).expect("the batch holds every filled slot"), |time| {
        times.append_option(time)
    })?;
    Ok(Arc::new(times.finish().with_timezone("UTC")))
}

fn insert<T>(fields: &mut Vec<T>, block: usize, timestamp: T) {
    #[expect(clippy::disallowed_methods, reason = "the schema resolved block in this list")]
    fields.insert(block + 1, timestamp);
}

pub(crate) fn fields(schema: &SchemaRef) -> SchemaRef {
    let mut fields = Vec::from(schema.fields().as_ref());
    let block = schema.index_of("block").expect("a timed relation has a block");
    insert(&mut fields, block, Arc::new(crate::block::BlocksColumn::Timestamp.field()));
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

/// A projection lets the planner drop the gather entirely when time is unused.
pub(crate) fn column(
    table: Arc<dyn TableProvider>,
    view: ReadView,
    writes: Option<RangeInclusive<u32>>,
) -> Result<ViewTable> {
    let time = logical_expr::create_udf(
        "slot_start",
        vec![DataType::UInt32],
        DataType::Timestamp(TimeUnit::Millisecond, Some(Arc::from("UTC"))),
        Volatility::Immutable,
        Arc::new(move |arguments| {
            let arrays = ColumnarValue::values_to_arrays(arguments)?;
            let [blocks] = arrays.as_slice() else {
                return Err(DataFusionError::Internal(String::from("slot_start takes one block")));
            };
            let numbers = blocks.as_primitive::<UInt32Type>();
            let clock = view.clock().map_err(error::external("timestamp"))?;
            let times = array(&clock, numbers.len(), numbers.iter())
                .map_err(error::external("timestamp"))?;
            Ok(ColumnarValue::Array(times))
        }),
    );
    let mut input = LogicalPlanBuilder::scan("timed", datasource::provider_as_source(table), None)?;
    if let Some(writes) = writes {
        input = input.filter(
            logical_expr::col("block")
                .between(logical_expr::lit(*writes.start()), logical_expr::lit(*writes.end())),
        )?;
    }
    let mut fields: Vec<_> = input.schema().columns().into_iter().map(Expr::Column).collect();
    let block = input
        .schema()
        .index_of_column_by_name(None, "block")
        .expect("a timed relation has a block");
    insert(&mut fields, block, time.call(vec![logical_expr::col("block")]).alias("timestamp"));
    Ok(ViewTable::new(input.project(fields)?.build()?, None))
}

/// `DataFusion`'s cast simplifier can replace a widening timestamp cast on a column with
/// a truncating cast on the literal. Keep the comparison in the bound's finer unit.
#[derive(Debug)]
pub(crate) struct Precision;

impl Precision {
    pub(crate) fn needed(expr: &Expr) -> bool {
        matches!(expr, Expr::BinaryExpr(binary) if binary.op.supports_propagation())
            || matches!(expr, Expr::Between(_))
    }
}

fn finer(expr: &Expr, schema: &DFSchema) -> Result<bool> {
    if let Expr::Literal(value, _) = expr {
        return Ok(value_nanos(value).is_some_and(|time| time % MILLIS != 0));
    }
    Ok(matches!(
        arithmetic::operand_type(expr, schema)?,
        DataType::Timestamp(TimeUnit::Microsecond | TimeUnit::Nanosecond, _)
    ))
}

fn widen(
    column: &mut Expr,
    bound: &Expr,
    schema: &DFSchema,
    config: &ConfigOptions,
) -> Result<bool> {
    if !matches!(column, Expr::Column(_)) || !finer(bound, schema)? {
        return Ok(false);
    }
    if !matches!(
        arithmetic::operand_type(column, schema)?,
        DataType::Timestamp(TimeUnit::Millisecond, _)
    ) {
        return Ok(false);
    }
    *column =
        datafusion::functions::datetime::to_timestamp_nanos(config).call(vec![column.clone()]);
    Ok(true)
}

impl FunctionRewrite for Precision {
    fn name(&self) -> &str {
        "timestamp_comparisons"
    }

    fn rewrite(
        &self,
        mut expr: Expr,
        schema: &DFSchema,
        config: &ConfigOptions,
    ) -> Result<Transformed<Expr>> {
        if let Expr::BinaryExpr(binary) = &mut expr
            && binary.op.supports_propagation()
            && (widen(&mut binary.left, &binary.right, schema, config)?
                || widen(&mut binary.right, &binary.left, schema, config)?)
        {
            return Ok(Transformed::yes(expr));
        }
        if let Expr::Between(range) = &mut expr
            && (widen(&mut range.expr, &range.low, schema, config)?
                || widen(&mut range.expr, &range.high, schema, config)?)
        {
            return Ok(Transformed::yes(expr));
        }
        Ok(Transformed::no(expr))
    }
}
