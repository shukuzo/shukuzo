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

use crate::boundary::{Client, Failure};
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

fn below(written: &dyn core::fmt::Display, from: u32, first: u32, end: u32) -> DataFusionError {
    error::declared::column(
        written,
        first..=end.min(from - 1),
        format_args!("this node holds the runtime from block {from}"),
        "are headers whose time it cannot state",
        None,
    )
}

/// Refuse only the time the scan reached. The remedy names the whole requested interval.
pub(crate) fn require(
    view: &ReadView,
    reached: &RangeInclusive<u32>,
    requested: &RangeInclusive<u32>,
) -> Result<()> {
    require_span(crate::block::client(view.clone())?.as_ref(), reached, requested)
}

pub(crate) fn from(client: &Client) -> Result<u32> {
    let blocks = client.open().clock.as_ref().map_err(|failure| timestamp(failure.clone()))?;
    Ok(*blocks.start())
}

fn timestamp(failure: Failure) -> DataFusionError {
    failure.into_error().context("timestamp")
}

pub(crate) fn require_span(
    client: &Client,
    reached: &RangeInclusive<u32>,
    requested: &RangeInclusive<u32>,
) -> Result<()> {
    let first = (*reached.start()).max(1);
    let from = from(client)?;
    if first < from && first <= *reached.end() {
        return Err(below(&"timestamp", from, (*requested.start()).max(1), *requested.end()));
    }
    client.require_time(reached.clone()).map_err(timestamp)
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

/// Only genesis has no time. A shorter duration can invert adjacent slot starts.
pub(crate) fn ordered(
    properties: PlanProperties,
    view: &ReadView,
    blocks: &RangeInclusive<u32>,
) -> Result<PlanProperties> {
    order(properties, crate::block::client(view.clone())?.as_ref(), blocks)
}

pub(crate) fn order(
    properties: PlanProperties,
    client: &Client,
    blocks: &RangeInclusive<u32>,
) -> Result<PlanProperties> {
    let schema = properties.eq_properties.schema();
    let Some((index, _)) = schema.fields().find("timestamp") else { return Ok(properties) };
    let _ = from(client)?;
    match client.shorter_durations(blocks.clone()) {
        Ok(false) => {}
        Ok(true) => return Ok(properties),
        // Unavailable durations prevent proof of order. Only a scan reaching them must fail.
        Err(Failure::Status { code, message: _ }) if code == i32::from(tonic::Code::NotFound) => {
            return Ok(properties);
        }
        Err(failure) => return Err(timestamp(failure)),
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
) -> Result<RangeInclusive<u32>> {
    narrow(
        blocks,
        times,
        written,
        *clock.blocks().start(),
        |block| clock.at(block).map_err(error::external("timestamp")),
        |range| clock.require(&range).map_err(error::external("timestamp")),
        |range, ms| {
            clock.first(range, |at| i128::from(at) >= ms).map_err(error::external("timestamp"))
        },
    )
}

pub(crate) fn select(
    client: &Client,
    blocks: RangeInclusive<u32>,
    times: &Span<i128>,
    written: &dyn core::fmt::Display,
) -> Result<RangeInclusive<u32>> {
    narrow(
        blocks,
        times,
        written,
        from(client)?,
        |block| {
            let Some(Some(time)) = client.gather(vec![block]).map_err(timestamp)?.pop() else {
                unreachable!("a timed block has a slot start")
            };
            Ok(time)
        },
        |range| client.require_time(range).map_err(timestamp),
        |range, ms| client.first_time(range, ms).map_err(timestamp),
    )
}

fn narrow<
    At: FnOnce(u32) -> Result<i64>,
    Require: FnOnce(RangeInclusive<u32>) -> Result<()>,
    Cut: FnMut(RangeInclusive<u32>, i128) -> Result<u32>,
>(
    blocks: RangeInclusive<u32>,
    times: &Span<i128>,
    written: &dyn core::fmt::Display,
    from: u32,
    at: At,
    require: Require,
    mut cut: Cut,
) -> Result<RangeInclusive<u32>> {
    let end = *blocks.end();
    if blocks.is_empty() || end == 0 {
        return Ok(RangeInclusive::new(1, 0));
    }
    let first = (*blocks.start()).max(1);
    if first < from {
        if from > end {
            return Err(below(written, from, first, end));
        }
        let held = i128::from(at(from)?) * MILLIS;
        match times.low {
            Bound::Included(value) | Bound::Excluded(value) if value >= held => {}
            Bound::Included(_) | Bound::Excluded(_) | Bound::Unbounded => {
                return Err(below(written, from, first, end));
            }
        }
    }
    let timed = first.max(from)..=end;
    require(timed.clone())?;
    let start = match times.low {
        Bound::Unbounded => *timed.start(),
        Bound::Included(time) => cut(timed, ceiling(time))?,
        Bound::Excluded(time) => cut(timed, floor(time) + 1)?,
    };
    let after = match times.high {
        Bound::Unbounded => end + 1,
        Bound::Included(time) => cut(start..=end, floor(time) + 1)?,
        Bound::Excluded(time) => cut(start..=end, ceiling(time))?,
    };
    Ok(start..=after - 1)
}

fn floor(nanos: i128) -> i128 {
    nanos.checked_div_euclid(MILLIS).expect("a millisecond is positive")
}

fn ceiling(nanos: i128) -> i128 {
    let remainder = nanos.checked_rem_euclid(MILLIS).expect("a millisecond is positive");
    floor(nanos) + i128::from(remainder != 0)
}

pub(crate) fn array<I: Iterator<Item = Option<u32>>>(
    clock: &Clock,
    count: usize,
    blocks: I,
) -> Result<ArrayRef, StoreError> {
    build(count, blocks, |batch, times| clock.gather(&batch, |time| times.append_option(time)))
}

pub(crate) fn gather<I: Iterator<Item = Option<u32>>>(
    client: &Client,
    count: usize,
    blocks: I,
) -> Result<ArrayRef> {
    build(count, blocks, |batch, times| {
        times.extend(client.gather(batch).map_err(timestamp)?);
        Ok(())
    })
}

fn build<
    I: Iterator<Item = Option<u32>>,
    E,
    F: FnMut(Vec<u32>, &mut TimestampMillisecondBuilder) -> Result<(), E>,
>(
    count: usize,
    mut blocks: I,
    mut append: F,
) -> Result<ArrayRef, E> {
    let mut times = TimestampMillisecondBuilder::with_capacity(count);
    // Bound: consumes a finite block iterator in fixed-size chunks.
    loop {
        // Genesis and a null input both produce a null timestamp.
        let batch: Vec<_> = blocks.by_ref().take(BATCH).map(|block| block.unwrap_or(0)).collect();
        if batch.is_empty() {
            break;
        }
        append(batch, &mut times)?;
    }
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
    projected(table, crate::block::client(view)?, writes)
}

fn projected(
    table: Arc<dyn TableProvider>,
    client: Arc<Client>,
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
            let times = gather(&client, numbers.len(), numbers.iter())?;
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
