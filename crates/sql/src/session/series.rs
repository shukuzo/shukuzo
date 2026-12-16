use core::cmp::Ordering;
use core::{fmt, hash};
use std::sync::Arc;

use arrow::array::timezone::Tz;
use arrow::datatypes::{
    DataType, Date32Type, IntervalMonthDayNano, TimeUnit, TimestampNanosecondType,
};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool};
use datafusion::logical_expr::{
    ColumnarValue, Documentation, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
};
use shukuzo_core::memory::Charge;

/// The Arrow list and value builders' initial allocation.
const BUILDER_BYTES: usize = 32 << 10;

pub(crate) const NAMES: [&str; 2] = ["range", "generate_series"];

pub(crate) fn functions(pool: &Arc<dyn MemoryPool>) -> [Arc<ScalarUDF>; 2] {
    [
        datafusion::functions_nested::range::range_udf(),
        datafusion::functions_nested::range::gen_series_udf(),
    ]
    .map(|engine| Arc::new(ScalarUDF::new_from_impl(Series { engine, pool: Arc::clone(pool) })))
}

/// The engine builds the series once the query admits its list buffers.
struct Series {
    engine: Arc<ScalarUDF>,
    pool: Arc<dyn MemoryPool>,
}

impl fmt::Debug for Series {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Series").field("engine", &self.engine).finish_non_exhaustive()
    }
}

impl PartialEq for Series {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.pool, &other.pool) && self.engine == other.engine
    }
}

impl Eq for Series {}

impl hash::Hash for Series {
    fn hash<H: hash::Hasher>(&self, state: &mut H) {
        self.engine.hash(state);
    }
}

impl ScalarUDFImpl for Series {
    fn name(&self) -> &str {
        self.engine.name()
    }

    fn signature(&self) -> &Signature {
        self.engine.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.engine.return_type(arg_types)
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.engine.documentation()
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let reservation = Arc::new(MemoryConsumer::new(self.name()).register(&self.pool));
        let mut charge = crate::table::charge(reservation)?;
        let upper = if self.name() == "range" { Upper::Excluded } else { Upper::Included };
        reserve(&args, upper, &mut charge)?;
        match self.engine.invoke_with_args(args)? {
            ColumnarValue::Array(values) => owned(&values, charge).map(ColumnarValue::Array),
            ColumnarValue::Scalar(ScalarValue::List(list)) => {
                let values: arrow::array::ArrayRef = list;
                let output = owned(&values, charge)?;
                ScalarValue::try_from_array(output.as_ref(), 0).map(ColumnarValue::Scalar)
            }
            ColumnarValue::Scalar(value) => Ok(ColumnarValue::Scalar(value)),
        }
    }
}

fn owned(values: &arrow::array::ArrayRef, charge: Charge) -> Result<arrow::array::ArrayRef> {
    shukuzo_store::schema::output::array(values, charge).map_err(crate::error::external("series"))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Upper {
    Excluded,
    Included,
}

fn oversized() -> DataFusionError {
    DataFusionError::from(arrow::error::ArrowError::MemoryError(String::from(
        "series result exceeds Arrow list limits",
    )))
}

fn grow(charge: &mut Charge, bytes: usize) -> Result<()> {
    charge
        .grow(bytes)
        .map_err(shukuzo_store::StoreError::from)
        .map_err(crate::error::external("series"))
}

fn reserve(args: &ScalarFunctionArgs, upper: Upper, charge: &mut Charge) -> Result<()> {
    let rows = args
        .args
        .iter()
        .filter_map(|value| match value {
            ColumnarValue::Array(array) => Some(array.len()),
            ColumnarValue::Scalar(_) => None,
        })
        .next()
        .unwrap_or(1);
    let Some(fixed) = rows.checked_mul(96).and_then(|bytes| bytes.checked_add(BUILDER_BYTES))
    else {
        return Err(oversized());
    };
    grow(charge, fixed)?;
    let mut sizing = Sizing { charge, total: 0 };
    for row in 0..rows {
        let values: Result<Vec<_>> = args
            .args
            .iter()
            .map(|argument| match argument {
                ColumnarValue::Array(array) => ScalarValue::try_from_array(array.as_ref(), row),
                ColumnarValue::Scalar(value) => Ok(value.clone()),
            })
            .collect();
        let values = values?;
        if values.iter().any(ScalarValue::is_null) {
            continue;
        }
        match values.as_slice() {
            [ScalarValue::Int64(Some(stop))] => sizing.add(integers(0, *stop, 1, upper)?)?,
            [ScalarValue::Int64(Some(start)), ScalarValue::Int64(Some(stop))] => {
                sizing.add(integers(*start, *stop, 1, upper)?)?;
            }
            [
                ScalarValue::Int64(Some(start)),
                ScalarValue::Int64(Some(stop)),
                ScalarValue::Int64(Some(step)),
            ] => sizing.add(integers(*start, *stop, *step, upper)?)?,
            [start, stop, ScalarValue::IntervalMonthDayNano(Some(step))] => {
                temporal(start, stop, *step, upper, &mut sizing)?;
            }
            _ => {
                return Err(DataFusionError::Internal(String::from(
                    "the series signature did not coerce its arguments",
                )));
            }
        }
    }
    Ok(())
}

/// Peak capacity for the Arrow buffers, including both sides of a reallocation.
struct Sizing<'charge> {
    charge: &'charge mut Charge,
    total: usize,
}

impl Sizing<'_> {
    fn add(&mut self, count: u64) -> Result<()> {
        let count = usize::try_from(count).map_err(|_overflow| oversized())?;
        let Some(length) = self.total.checked_add(count) else { return Err(oversized()) };
        if i32::try_from(length).is_err() {
            return Err(oversized());
        }
        // Each element is at most eight bytes. A doubling holds the old and new capacities.
        let Some(bytes) = count.checked_mul(24) else { return Err(oversized()) };
        grow(self.charge, bytes)?;
        self.total = length;
        Ok(())
    }
}

fn integers(start: i64, stop: i64, step: i64, upper: Upper) -> Result<u64> {
    if step == 0 {
        return Err(DataFusionError::Execution(String::from("series step cannot be zero")));
    }
    let past_stop = if step > 0 { start > stop } else { start < stop };
    if past_stop {
        return Ok(0);
    }
    let span = start.abs_diff(stop);
    let Some(included) = (match upper {
        Upper::Included => Some(span),
        Upper::Excluded => span.checked_sub(1),
    }) else {
        return Ok(0);
    };
    Ok((included / step.unsigned_abs()).saturating_add(1))
}

fn temporal(
    start: &ScalarValue,
    stop: &ScalarValue,
    step: IntervalMonthDayNano,
    upper: Upper,
    sizing: &mut Sizing<'_>,
) -> Result<()> {
    if matches!(start.data_type(), DataType::Date32 | DataType::Date64) {
        let start = start.cast_to(&DataType::Date32)?;
        let stop = stop.cast_to(&DataType::Date32)?;
        let (ScalarValue::Date32(Some(start)), ScalarValue::Date32(Some(stop))) = (start, stop)
        else {
            return Ok(());
        };
        return dates(start, stop, step, upper, sizing);
    }
    let DataType::Timestamp(_, start_zone) = start.data_type() else {
        return Err(DataFusionError::Execution(String::from("unsupported series endpoints")));
    };
    let DataType::Timestamp(_, stop_zone) = stop.data_type() else {
        return Err(DataFusionError::Execution(String::from("unsupported series endpoint")));
    };
    let zone: Tz = start_zone.as_deref().unwrap_or("+00").parse()?;
    let start = start.cast_to(&DataType::Timestamp(TimeUnit::Nanosecond, start_zone))?;
    let stop = stop.cast_to(&DataType::Timestamp(TimeUnit::Nanosecond, stop_zone))?;
    let (
        ScalarValue::TimestampNanosecond(Some(start), _),
        ScalarValue::TimestampNanosecond(Some(stop), _),
    ) = (start, stop)
    else {
        return Ok(());
    };
    let Some(second) = TimestampNanosecondType::add_month_day_nano(start, step, zone) else {
        return Err(DataFusionError::Execution(String::from("timestamp series step overflows")));
    };
    let direction = second.cmp(&start);
    let mut current = start;
    // Bound: each continued pass charges one element and Sizing::add limits the total to i32::MAX.
    while includes(&current, &stop, direction, upper) {
        let Some(following) = TimestampNanosecondType::add_month_day_nano(current, step, zone)
        else {
            break;
        };
        sizing.add(1)?;
        current = following;
    }
    Ok(())
}

fn dates(
    start: i32,
    stop: i32,
    step: IntervalMonthDayNano,
    upper: Upper,
    sizing: &mut Sizing<'_>,
) -> Result<()> {
    if step.months == 0_i32 && step.days == 0_i32 {
        return Err(DataFusionError::Execution(String::from("date series step must reach a day")));
    }
    let stop = match upper {
        Upper::Included => stop,
        Upper::Excluded => {
            let Some(endpoint) = Date32Type::subtract_month_day_nano_opt(stop, step) else {
                return Err(DataFusionError::Execution(String::from(
                    "date series endpoint overflows",
                )));
            };
            endpoint
        }
    };
    let direction =
        if step.months < 0_i32 || step.days < 0_i32 { Ordering::Less } else { Ordering::Greater };
    let mut current = start;
    // Bound: each continued pass charges one element and Sizing::add limits the total to i32::MAX.
    while includes(&current, &stop, direction, Upper::Included) {
        sizing.add(1)?;
        let Some(following) = Date32Type::add_month_day_nano_opt(current, step) else { break };
        current = following;
    }
    Ok(())
}

fn includes<T: Ord>(current: &T, stop: &T, direction: Ordering, upper: Upper) -> bool {
    match current.cmp(stop) {
        Ordering::Equal => upper == Upper::Included,
        Ordering::Less => direction != Ordering::Less,
        Ordering::Greater => direction == Ordering::Less,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::AsArray as _;
    use arrow::datatypes::Int64Type;
    use datafusion::common::DataFusionError;
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::prelude::{SessionConfig, SessionContext};

    #[tokio::test]
    async fn series_are_admitted_before_constant_or_array_materialization() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(128 << 10));
        let runtime =
            RuntimeEnvBuilder::new().with_memory_pool(Arc::clone(&pool)).build_arc().unwrap();
        let context = SessionContext::new_with_config_rt(SessionConfig::new(), runtime);
        for function in crate::session::series::functions(&pool) {
            context.register_udf(function.as_ref().clone());
        }
        for sql in [
            "SELECT range(0, 100000000)",
            "SELECT generate_series(0, value) FROM (VALUES (8), (100000000)) AS t(value)",
            "SELECT range(TIMESTAMP '2026-01-01', TIMESTAMP '2026-01-02', INTERVAL '1 microsecond')",
        ] {
            let frame = context.sql(sql).await.unwrap();
            let error = frame.collect().await.unwrap_err();
            assert!(
                matches!(error.find_root(), DataFusionError::ResourcesExhausted(_)),
                "{sql}: {error}"
            );
            assert_eq!(pool.reserved(), 0);
        }
        let rows = context
            .sql("SELECT range(5, 1, -2), generate_series(5, 1, -2)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            rows[0].column(0).as_list::<i32>().values().as_primitive::<Int64Type>().values(),
            &[5, 3]
        );
        assert_eq!(
            rows[0].column(1).as_list::<i32>().values().as_primitive::<Int64Type>().values(),
            &[5, 3, 1]
        );
        let rows = context
            .sql("SELECT range(DATE '1992-09-01', DATE '1993-03-01', INTERVAL '1 month')")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(rows[0].column(0).as_list::<i32>().value_length(0), 6);
    }
}
