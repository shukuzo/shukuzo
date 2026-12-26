//! The session's block clock. Compare instants in nanoseconds so a strict bound
//! between two milliseconds never becomes a bound on the earlier millisecond.
use core::ops::{Bound, RangeInclusive};
use std::sync::Arc;

use arrow::array::{ArrayRef, TimestampMillisecondBuilder};
use arrow::compute::SortOptions;
use arrow::datatypes::{DataType, Schema, SchemaRef, TimeUnit};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{DFSchema, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::Expr;
use datafusion::logical_expr::expr_rewriter::FunctionRewrite;
use datafusion::physical_expr::PhysicalSortExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::PlanProperties;
use shukuzo_store::{Clock, StoreError};

use crate::block::set::BlockSet;
use crate::boundary::{Client, Failure};
use crate::error::{self, SqlError};
use crate::relation::{self, Exact, Span};
use crate::session::arithmetic;

const MILLIS: i128 = 1_000_000;
const DAY: i128 = 86_400 * 1_000 * MILLIS;

fn literal(expr: &Expr) -> Option<i128> {
    let Expr::Literal(value, _) = expr else { return None };
    value_nanos(value)
}

/// The instants that `filter` admits as the time of a block.
pub(crate) fn span(filter: &Expr) -> Option<(Span<i128>, Exact)> {
    relation::admitted(filter, |filter| match relation::compared(filter, column, literal) {
        Some(span) => Some(span),
        None => dated(filter),
    })
}

fn column(expr: &Expr) -> bool {
    relation::column(expr, "timestamp")
}

/// The instants of the days that one comparison of a block's date admits.
fn dated(filter: &Expr) -> Option<(Span<i128>, Exact)> {
    let (days, _) = relation::compared(filter, is_date, day)?;
    let low = match days.low {
        Bound::Included(day) => Bound::Included(day * DAY),
        Bound::Excluded(day) => Bound::Included((day + 1) * DAY),
        Bound::Unbounded => Bound::Unbounded,
    };
    let high = match days.high {
        Bound::Included(day) => Bound::Excluded((day + 1) * DAY),
        Bound::Excluded(day) => Bound::Excluded(day * DAY),
        Bound::Unbounded => Bound::Unbounded,
    };
    Some((Span { low, high }, Exact::Hull))
}

fn is_date(expr: &Expr) -> bool {
    matches!(expr, Expr::Cast(cast) if *cast.field.data_type() == DataType::Date32
        && matches!(&*cast.expr, Expr::Column(column) if column.name == "timestamp"))
}

fn day(expr: &Expr) -> Option<i128> {
    let Expr::Literal(value, _) = expr else { return None };
    if value.try_as_str().is_none() && value.data_type() != DataType::Date32 {
        return None;
    }
    let ScalarValue::Date32(day) = value.cast_to(&DataType::Date32).ok()? else { return None };
    day.map(i128::from)
}

pub(crate) fn value_nanos(value: &ScalarValue) -> Option<i128> {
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

pub(crate) fn from(client: &Client) -> Result<u32> {
    let blocks = client.open().clock.as_ref().map_err(|failure| timestamp(failure.clone()))?;
    Ok(*blocks.start())
}

fn timestamp(failure: Failure) -> DataFusionError {
    failure.into_error().context("timestamp")
}

/// Refuses `reached` when it begins below the blocks whose time the node can state.
pub(crate) fn require_from(
    client: &Client,
    reached: &RangeInclusive<u32>,
    requested: &RangeInclusive<u32>,
) -> Result<()> {
    let first = (*reached.start()).max(1);
    let from = from(client)?;
    if first < from && first <= *reached.end() {
        return Err(below(&"timestamp", from, (*requested.start()).max(1), *requested.end()));
    }
    Ok(())
}

pub(crate) fn require_span(client: &Client, blocks: &RangeInclusive<u32>) -> Result<()> {
    require_from(client, blocks, blocks)?;
    client.require_time(blocks.clone()).map_err(timestamp)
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
    let mut spans = filters.iter().filter_map(|expr| span(expr).map(|(span, _)| (span, expr)));
    let (mut span, first) = spans.next()?;
    for (other, _) in spans {
        span = span.intersect(other);
    }
    Some(Filter { span, written: format_filter(first) })
}

fn format_nanos(nanos: i128) -> String {
    let Ok(nanos) = i64::try_from(nanos) else { return format!("{nanos}") };
    chrono::DateTime::from_timestamp_nanos(nanos)
        .to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)
}

fn format_filter(expr: &Expr) -> String {
    if let Expr::BinaryExpr(binary) = expr
        && let Some((op, other)) = relation::comparison(binary, column)
        && let Some(nanos) = literal(other)
    {
        return format!("timestamp {op} '{}'", format_nanos(nanos));
    }
    if let Expr::Between(between) = expr
        && !between.negated
        && column(&between.expr)
        && let (Some(low), Some(high)) = (literal(&between.low), literal(&between.high))
    {
        return format!("timestamp BETWEEN '{}' AND '{}'", format_nanos(low), format_nanos(high));
    }
    String::from("timestamp")
}

/// Only genesis has no time. A shorter duration can invert adjacent slot starts.
pub(crate) fn order(
    properties: PlanProperties,
    client: &Client,
    blocks: &RangeInclusive<u32>,
) -> Result<PlanProperties> {
    let schema = properties.eq_properties.schema();
    let Some((index, _)) = schema.fields().find("timestamp") else { return Ok(properties) };
    // Unavailable times prevent proof of order. Only a scan reaching them must fail.
    if from(client).is_err() {
        return Ok(properties);
    }
    if client.shorter_durations(blocks.clone()).map_err(timestamp)? != Some(false) {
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

pub(crate) fn select(
    client: &Client,
    blocks: RangeInclusive<u32>,
    times: &Span<i128>,
    written: &dyn core::fmt::Display,
) -> Result<RangeInclusive<u32>> {
    let from = from(client)?;
    let end = *blocks.end();
    if blocks.is_empty() || end == 0 {
        return Ok(RangeInclusive::new(1, 0));
    }
    let first = (*blocks.start()).max(1);
    if first < from {
        if from > end {
            return Err(below(written, from, first, end));
        }
        let Some(time) = client.gather(vec![(from, from)]).map_err(timestamp)?.pop() else {
            return Err(timestamp(Failure::Malformed));
        };
        let held = i128::from(time) * MILLIS;
        match times.low {
            Bound::Included(value) | Bound::Excluded(value) if value >= held => {}
            Bound::Included(_) | Bound::Excluded(_) | Bound::Unbounded => {
                return Err(below(written, from, first, end));
            }
        }
    }
    let timed = first.max(from)..=end;
    client.require_time(timed.clone()).map_err(timestamp)?;
    let start = match times.low {
        Bound::Unbounded => *timed.start(),
        Bound::Included(time) => client.first_time(timed, ceiling(time)).map_err(timestamp)?,
        Bound::Excluded(time) => client.first_time(timed, floor(time) + 1).map_err(timestamp)?,
    };
    let after = match times.high {
        Bound::Unbounded => end + 1,
        Bound::Included(time) => {
            client.first_time(start..=end, floor(time) + 1).map_err(timestamp)?
        }
        Bound::Excluded(time) => {
            client.first_time(start..=end, ceiling(time)).map_err(timestamp)?
        }
    };
    Ok(start..=after - 1)
}

/// The numbers in `blocks` that `times` admit, with those whose time the node cannot state; all of
/// them where a shorter duration can invert their order.
pub(crate) fn admitted(
    client: &Client,
    blocks: RangeInclusive<u32>,
    times: &Span<i128>,
) -> Result<BlockSet> {
    let Ok(from) = from(client) else { return Ok(BlockSet::from(blocks)) };
    let first = (*blocks.start()).max(1);
    let end = *blocks.end();
    let timed = first.max(from)..=end;
    if client.shorter_durations(timed.clone()).map_err(timestamp)? != Some(false) {
        return Ok(BlockSet::from(blocks));
    }
    let timed = select(client, timed, times, &"timestamp")?;
    Ok([first..=end.min(from.saturating_sub(1)), timed].into_iter().collect())
}

fn floor(nanos: i128) -> i128 {
    nanos.checked_div_euclid(MILLIS).expect("a millisecond is positive")
}

fn ceiling(nanos: i128) -> i128 {
    let remainder = nanos.checked_rem_euclid(MILLIS).expect("a millisecond is positive");
    floor(nanos) + i128::from(remainder != 0)
}

/// The time of each of `count` rows, by its block. Genesis has none.
pub(crate) fn gather<I: Iterator<Item = Option<u32>>>(
    client: &Client,
    count: usize,
    blocks: I,
) -> Result<ArrayRef> {
    // Rows of one block share its time, and blocks that follow each other share a run.
    let mut rows = Vec::with_capacity(count);
    let mut runs: Vec<(u32, u32)> = Vec::new();
    let mut previous = 0;
    for block in blocks {
        let block = block.unwrap_or(0);
        rows.push(block);
        if block == 0 || block == previous {
            continue;
        }
        previous = block;
        match runs.last_mut() {
            Some((first, last)) if extends(*first, *last, block) => *last = block,
            Some(_) | None => runs.push((block, block)),
        }
    }
    let mut times = client.gather(runs).map_err(timestamp)?.into_iter();
    let mut builder = TimestampMillisecondBuilder::with_capacity(count);
    let mut held = (0, 0);
    for block in rows {
        if block == 0 {
            builder.append_null();
            continue;
        }
        if block != held.0 {
            let Some(time) = times.next() else { return Err(timestamp(Failure::Malformed)) };
            held = (block, time);
        }
        builder.append_value(held.1);
    }
    Ok(Arc::new(builder.finish().with_timezone("UTC")))
}

/// Whether `block` follows the run from `first` to `last`. A run of one block goes either way.
fn extends(first: u32, last: u32, block: u32) -> bool {
    let up = first <= last && last.checked_add(1) == Some(block);
    let down = first >= last && last.checked_sub(1) == Some(block);
    up || down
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
