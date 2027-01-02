use std::sync::Arc;

use arrow::array::AsArray as _;
use arrow::datatypes::i256;
use datafusion::common::ScalarValue;
use datafusion::physical_plan;
use datafusion::sql::parser::DFParser;
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use sp_core::crypto::{AccountId32, Ss58Codec as _};

use crate::history::tests;
use crate::session::tests::Head;

#[tokio::test]
async fn integer_arithmetic_reports_overflow_before_returning_values() {
    let (_directory, store, _, _document) = tests::store(1, None);
    let session = tests::session(&store).await;
    for sql in [
        "SELECT CAST(18446744073709551615 AS BIGINT UNSIGNED) + CAST(1 AS BIGINT UNSIGNED)",
        "SELECT CAST(18446744073709551615 AS BIGINT UNSIGNED) * CAST(2 AS BIGINT UNSIGNED)",
        "SELECT v.x + CAST(1 AS BIGINT UNSIGNED) FROM (VALUES (CAST(18446744073709551615 AS BIGINT UNSIGNED))) v(x)",
        "SELECT key FROM keys(CAST(18446744073709551615 AS BIGINT UNSIGNED) + CAST(1 AS BIGINT UNSIGNED)) WHERE block = 4094",
    ] {
        let error = session.execute(sql, Vec::new()).await.unwrap_err().to_string();
        assert!(error.to_ascii_lowercase().contains("overflow"), "{sql}: {error}");
    }
    let query = "SELECT CAST(0 AS BIGINT UNSIGNED) - CAST(1 AS BIGINT UNSIGNED), \
                 CAST(0 AS INT UNSIGNED) - CAST(4294967295 AS INT UNSIGNED), \
                 x - y, y - x, sum(x - y) OVER () \
                 FROM (VALUES (CAST(0 AS BIGINT UNSIGNED), \
                 CAST(18446744073709551615 AS BIGINT UNSIGNED))) AS t(x, y)";
    let batch = session.execute(query, Vec::new()).await.unwrap();
    let max = i128::from(u64::MAX);
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(
        ScalarValue::try_from_array(batch.column(0), 0).unwrap(),
        ScalarValue::Decimal128(Some(-1), 20, 0)
    );
    assert_eq!(
        ScalarValue::try_from_array(batch.column(1), 0).unwrap(),
        ScalarValue::Int64(Some(-i64::from(u32::MAX)))
    );
    for (column, expected) in [(2, -max), (3, max)] {
        assert_eq!(
            ScalarValue::try_from_array(batch.column(column), 0).unwrap(),
            ScalarValue::Decimal128(Some(expected), 20, 0)
        );
    }
    assert_eq!(batch.column(4).as_primitive::<arrow::datatypes::Decimal128Type>().value(0), -max);
}

#[tokio::test]
async fn integer_arithmetic_below_a_union_reaches_the_steps_above() {
    let (_directory, store, _, _) = tests::store(1, None);
    let session = tests::session(&store).await;
    for (sql, rows) in [
        ("SELECT value * 3 FROM generate_series(1, 4) UNION SELECT value * 2 FROM generate_series(1, 4)", 7),
        (
            "SELECT b, count(*) FROM (SELECT * FROM (SELECT value + 1 AS b FROM generate_series(1, 4))
             UNION ALL SELECT value FROM generate_series(1, 4)) GROUP BY b",
            5,
        ),
    ] {
        let batch = session.execute(sql, Vec::new()).await.unwrap();
        assert_eq!(batch.num_rows(), rows, "{sql}");
        assert!(!batch.schema().field(0).is_nullable(), "{sql}");
    }
    let head = Head::new(Arc::clone(&store));
    let state = head.state();
    for (sql, rows) in [
        (
            "WITH c AS MATERIALIZED (SELECT value * 3 AS x FROM generate_series(1, 4)) SELECT x FROM c",
            4,
        ),
        (
            "WITH c AS MATERIALIZED (SELECT value * 3 AS x FROM generate_series(1, 4))
             SELECT x FROM c UNION ALL SELECT value FROM generate_series(1, 4)",
            8,
        ),
    ] {
        let statement = DFParser::parse_sql_with_dialect(sql, &PostgreSqlDialect {})
            .unwrap()
            .pop_front()
            .unwrap();
        let plan = state.statement_to_plan(statement).await.unwrap();
        let plan = state.optimize(&plan).unwrap();
        let physical = state.create_physical_plan(&plan).await.unwrap();
        let batches =
            physical_plan::collect(Arc::clone(&physical), state.task_ctx()).await.unwrap();
        let mut total = 0;
        for batch in batches {
            let count = batch.num_rows();
            let _ = batch.with_schema(physical.schema()).unwrap();
            total += count;
        }
        assert_eq!(total, rows, "{sql}");
        assert!(!physical.schema().field(0).is_nullable(), "{sql}");
    }
}

#[tokio::test]
async fn using_columns_keep_their_common_type() {
    let (_directory, store, _, _) = tests::store(1, Some(42));
    let mut session = tests::session(&store).await;
    let joined = "FROM (VALUES (8870605, 1, 0)) AS c(block, extrinsic, call)
                  JOIN (VALUES (8870605, 1)) AS e(block, extrinsic) USING (block, extrinsic)";
    let address = AccountId32::new([7; 32]).to_ss58check_with_version(42_u16.into());
    for (sql, expected) in [
        (
            String::from(
                "SELECT CAST(block AS VARCHAR) AS block FROM (VALUES (1)) AS t(block)
                 ORDER BY block = '1'",
            ),
            ScalarValue::Utf8(Some(String::from("1"))),
        ),
        (
            format!("SELECT block = 8870605 {joined} WHERE c.block = 8870605 AND call = 0"),
            ScalarValue::Boolean(Some(true)),
        ),
        (
            format!("SELECT block / 1e9 {joined}"),
            ScalarValue::Decimal128(Some(88_706_050_000_000), 36, 16),
        ),
        (
            format!("SELECT (block + 1) / 1e9 {joined}"),
            ScalarValue::Decimal128(Some(88_706_060_000_000), 36, 16),
        ),
        (
            String::from(
                "WITH t AS (SELECT CAST(0 AS BIGINT UNSIGNED) AS block)
                 SELECT block - CAST(1 AS BIGINT UNSIGNED) FROM t a JOIN t b USING (block)",
            ),
            ScalarValue::Decimal128(Some(-1), 20, 0),
        ),
        (
            format!(
                "WITH accounts AS (SELECT from_ss58('{address}') AS account)
                 SELECT account = '0x{}' AND account = from_ss58('{address}')
                 FROM accounts a JOIN accounts b USING (account)",
                "07".repeat(32)
            ),
            ScalarValue::Boolean(Some(true)),
        ),
    ] {
        let batch = tests::rows(&mut session, &sql).await;
        assert_eq!(batch.num_rows(), 1, "{sql}");
        assert_eq!(ScalarValue::try_from_array(batch.column(0), 0).unwrap(), expected, "{sql}");
    }
    let mixed = "FROM (SELECT 1 AS block) a JOIN (SELECT CAST(1 AS INT) AS block) b USING (block)";
    for sql in [
        format!("SELECT c.block {joined} WHERE block = 8870605 AND call = 0"),
        format!("SELECT block = 1 {mixed}"),
        format!("SELECT block / 1e9 {mixed}"),
        String::from(
            "SELECT block FROM (VALUES (1)) AS c(block)
             JOIN (VALUES (1)) AS e(block) ON c.block = e.block",
        ),
    ] {
        let error = session.prepare(&sql, Vec::new()).await.unwrap_err();
        assert_eq!(
            crate::error::wording(&error).to_string(),
            "column block is in more than one relation",
            "{sql}"
        );
    }
}

#[tokio::test]
async fn unsigned_differences_use_the_bound_parameter_type() {
    let (_directory, store) = tests::genesis_store(1);
    let session = tests::session(&store).await;
    let mut results = Vec::new();
    for (sql, value) in [
        ("SELECT CAST(0 AS BIGINT UNSIGNED) - $1", ScalarValue::UInt64(Some(1))),
        ("SELECT block - $1 FROM blocks WHERE block = 0", ScalarValue::UInt32(Some(1))),
        ("SELECT CAST(0 AS BIGINT UNSIGNED) - $1", ScalarValue::UInt64(Some(0))),
        ("SELECT CAST(0 AS BIGINT) - $1", ScalarValue::Int64(Some(-1))),
    ] {
        let batch = session.execute(sql, vec![value.into()]).await.unwrap();
        results.push(ScalarValue::try_from_array(batch.column(0), 0).unwrap());
    }
    assert_eq!(
        results,
        [
            ScalarValue::Decimal128(Some(-1), 20, 0),
            ScalarValue::Int64(Some(-1)),
            ScalarValue::Decimal128(Some(0), 20, 0),
            ScalarValue::Int64(Some(1)),
        ]
    );
}

#[tokio::test]
async fn integer_sums_use_exact_decimals() {
    let (_directory, store, _, _document) = tests::store(1, None);
    let session = tests::session(&store).await;
    for (selection, suffix, expected) in [
        ("sum(x)", "", 36_893_488_147_419_103_230_i128),
        ("sum(distinct x)", " GROUP BY g", 18_446_744_073_709_551_615_i128),
        ("sum(x) OVER (PARTITION BY g)", " LIMIT 1", 36_893_488_147_419_103_230_i128),
        (
            "sum(x) OVER (ORDER BY x ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)",
            " LIMIT 1",
            36_893_488_147_419_103_230_i128,
        ),
    ] {
        let sql = format!(
            "SELECT {selection} FROM (VALUES (1, CAST(18446744073709551615 AS BIGINT UNSIGNED)), (1, CAST(18446744073709551615 AS BIGINT UNSIGNED))) AS v(g, x){suffix}"
        );
        let batch = session.execute(&sql, Vec::new()).await.unwrap();
        assert_eq!(batch.num_rows(), 1, "{sql}");
        assert_eq!(
            ScalarValue::try_from_array(batch.column(0), 0).unwrap(),
            ScalarValue::Decimal128(Some(expected), 38, 0),
            "{sql}"
        );
    }
}

#[tokio::test]
async fn a_distinct_count_of_text_stands_beside_a_row_count() {
    let (_directory, store, _, _document) = tests::store(1, None);
    let session = tests::session(&store).await;
    let sql = "SELECT count(DISTINCT x), count(*), sum(1) FROM (VALUES ('a'), ('b'), ('a')) v(x)";
    let batch = session.execute(sql, Vec::new()).await.unwrap();
    let values: Vec<_> = batch
        .columns()
        .iter()
        .map(|column| ScalarValue::try_from_array(column, 0).unwrap())
        .collect();
    assert_eq!(
        values,
        [
            ScalarValue::Int64(Some(2)),
            ScalarValue::Int64(Some(3)),
            ScalarValue::Decimal128(Some(3), 38, 0),
        ]
    );
}

#[tokio::test]
async fn sql_rejects_ambiguous_struct_member_names() {
    let (_directory, store, _, _document) = tests::store(1, None);
    let session = tests::session(&store).await;
    for sql in [
        "SELECT named_struct('name', 1, 'name', 2)",
        "SELECT {'name': 1, 'name': 2}",
        "SELECT get_field(named_struct('name', 1, 'name', 2), 'name')",
    ] {
        let error = session.execute(sql, Vec::new()).await.unwrap_err().to_string();
        assert!(error.contains("duplicate struct member \"name\""), "{sql}: {error}");
    }
}

#[tokio::test]
async fn integer_sums_preserve_decimal_inputs_and_refuse_sliding_distinct() {
    let (_directory, store, _, _document) = tests::store(1, None);
    let session = tests::session(&store).await;
    let sql = "SELECT sum(x) FROM (VALUES (CAST(340282366920938463463374607431768211455 AS DECIMAL(39,0))), (CAST(340282366920938463463374607431768211455 AS DECIMAL(39,0)))) v(x)";
    let batch = session.execute(sql, Vec::new()).await.unwrap();
    assert_eq!(batch.num_rows(), 1);
    let expected = "680564733841876926926749214863536422910".parse::<i256>().unwrap();
    assert_eq!(
        ScalarValue::try_from_array(batch.column(0), 0).unwrap(),
        ScalarValue::Decimal256(Some(expected), 49, 0)
    );

    let sql = "SELECT sum(DISTINCT x) OVER (ORDER BY x ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM (VALUES (1), (2), (3)) v(x)";
    let error = session.execute(sql, Vec::new()).await.unwrap_err().to_string();
    assert!(error.contains("SUM(DISTINCT) over sliding window frames"), "{error}");
}
