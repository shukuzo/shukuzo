mod corpus;

use crate::session::Head;
use arrow::array::RecordBatch;
use arrow::datatypes::DataType;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use datafusion::common::{ParamValues, Result};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility, create_udf,
};
use futures::{StreamExt as _, TryStreamExt as _};
use std::sync::Arc;

#[tokio::test]
async fn partitions_and_aggregates_preserve_answers() {
    let (_scratch, store) = crate::history::tests::genesis_store(16);
    let calls = Arc::new(AtomicUsize::new(0));
    let mut head = Head::new(store);
    let count = Arc::clone(&calls);
    head.template.scalar_functions().get_or_insert_default().push(Arc::new(create_udf(
        "observe_number",
        vec![DataType::UInt32],
        DataType::UInt32,
        Volatility::Volatile,
        Arc::new(move |arguments| {
            let _ = count.fetch_add(1, Ordering::SeqCst);
            Ok(arguments[0].clone())
        }),
    )));
    let copied = head
        .session(None, 64 << 20)
        .unwrap()
        .unwrap()
        .stream("SELECT number FROM blocks", ParamValues::List(Vec::new()))
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let context = datafusion::prelude::SessionContext::new();
    let _ = context
        .register_batch(
            "blocks",
            arrow::compute::concat_batches(&copied[0].schema(), &copied).unwrap(),
        )
        .unwrap();
    context.register_udf(create_udf(
        "observe_number",
        vec![DataType::UInt32],
        DataType::UInt32,
        Volatility::Volatile,
        Arc::new(|arguments| Ok(arguments[0].clone())),
    ));
    for sql in [
        "SELECT observe_number(number) AS value FROM blocks UNION ALL SELECT observe_number(number) AS value FROM blocks ORDER BY value",
        "SELECT sum(observe_number(number)) AS total FROM blocks",
        "SELECT observe_number(a.number) AS value FROM blocks a JOIN blocks b ON a.number = b.number ORDER BY value",
    ] {
        let oracle = sql.replace(
            "sum(observe_number(number))",
            "sum(CAST(observe_number(number) AS DECIMAL(28, 0)))",
        );
        let expected = context.sql(&oracle).await.unwrap().collect().await.unwrap();
        let session = head.session(None, 64 << 20).unwrap().unwrap();
        let before = calls.load(Ordering::SeqCst);
        let stream = session.stream(sql, ParamValues::List(Vec::new())).await.unwrap();
        let actual = collect(stream).await;
        let expected = arrow::compute::concat_batches(&expected[0].schema(), &expected).unwrap();
        let actual = arrow::compute::concat_batches(&actual[0].schema(), &actual).unwrap();
        assert_eq!(actual.schema().fields(), expected.schema().fields(), "{sql}");
        assert_eq!(actual.columns(), expected.columns(), "{sql}");
        assert!(calls.load(Ordering::SeqCst) > before, "{sql}");
    }
}

async fn collect(stream: SendableRecordBatchStream) -> Vec<RecordBatch> {
    tokio::time::timeout(Duration::from_secs(5), stream.try_collect()).await.unwrap().unwrap()
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct PanicsTyping(Signature);

impl ScalarUDFImpl for PanicsTyping {
    fn name(&self) -> &str {
        "panics_typing"
    }

    fn signature(&self) -> &Signature {
        &self.0
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        panic!("typed")
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
        panic!("typed")
    }
}

/// Registers `panics_typing`, whose typing panics, and `panics`, whose call panics.
fn panicking(head: &mut Head) {
    let functions = head.template.scalar_functions().get_or_insert_default();
    functions.push(Arc::new(ScalarUDF::new_from_impl(PanicsTyping(Signature::any(
        1,
        Volatility::Volatile,
    )))));
    functions.push(Arc::new(create_udf(
        "panics",
        vec![DataType::Int64],
        DataType::Int64,
        Volatility::Volatile,
        Arc::new(|_: &[ColumnarValue]| -> Result<ColumnarValue> { panic!("invoked") }),
    )));
}

/// A panic in a statement's planning or in its rows ends that statement with an error and the rows
/// end after it. `DECIMAL(5,-2)` panics in
/// `DataFusion` 55's simplifier (`casts.rs:268`).
#[tokio::test]
async fn a_panic_ends_its_statement_with_an_error() {
    let (_scratch, store) = crate::history::tests::genesis_store(0);
    let mut head = Head::new(store);
    panicking(&mut head);
    for (sql, message) in [
        ("SELECT CAST(number AS DECIMAL(5,-2)) = 100 FROM blocks", "the statement panicked: "),
        ("SELECT panics_typing(7)", "the statement panicked: typed"),
    ] {
        let session = head.session(None, 64 << 20).unwrap().unwrap();
        let error = session.stream(sql, ParamValues::List(Vec::new())).await.err().unwrap();
        assert!(format!("{error}").contains(message), "{sql}: {error}");
    }
    let session = head.session(None, 64 << 20).unwrap().unwrap();
    let mut rows = session.stream("SELECT panics(7)", ParamValues::List(Vec::new())).await.unwrap();
    let error = rows.next().await.unwrap().unwrap_err();
    assert!(format!("{error}").contains("the statement panicked: invoked"), "{error}");
    assert!(rows.next().await.is_none());
}
