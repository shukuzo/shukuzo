//! Statements under the node's panic hook: a matrix of generated statements, mutations
//! of the documented ones, and question shapes that ended the process before, each answered with
//! rows or an error while the process lives.

use core::time::Duration;
use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow::datatypes::DataType;
use datafusion::common::ParamValues;
use datafusion::common::runtime::SpawnedTask;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use futures::{StreamExt as _, TryStreamExt as _};

use crate::history::tests;
use crate::session::{Head, control};

/// A statement still running at this bound is cancelled and counted apart.
const MAX_ANSWER_TIME: Duration = Duration::from_secs(10);
const CANCELLED: &str = "cancelled at the bound";

const QUERYING: &str = include_str!("../../../../../../docs/QUERYING.md");
const EXAMPLES: [&str; 7] = [
    include_str!("../../../../../../docs/types/finney/account_activity.sql"),
    include_str!("../../../../../../docs/types/finney/account_events.sql"),
    include_str!("../../../../../../docs/types/finney/extrinsic_outcome.sql"),
    include_str!("../../../../../../docs/types/finney/metagraph.sql"),
    include_str!("../../../../../../docs/types/finney/open_events.sql"),
    include_str!("../../../../../../docs/types/finney/storage_upgrades.sql"),
    include_str!("../../../../../../docs/types/finney/subtensor_events.sql"),
];

/// Statements a person wrote against Finney, each of which ended the process through `1e9`.
const QUESTIONS: [&str; 14] = [
    r#"SELECT value.data.free / 1e9 AS free_tao,
       value.data.reserved / 1e9 AS reserved_tao,
       value.nonce AS nonce
FROM System.Account
WHERE key_0 = X'8ed1bb538da3040845945432aabc503a5c1bdbbcbf45486e4a4251b1687a8060'"#,
    r#"SELECT block, value.data.free / 1e9 AS free_tao
FROM table_changes('System.Account', 0)
WHERE key_0 = X'8ed1bb538da3040845945432aabc503a5c1bdbbcbf45486e4a4251b1687a8060'
  AND block < (
      SELECT min(block)
      FROM table_changes('Timestamp.Now', 1)
      WHERE to_timestamp_millis(CAST(value AS BIGINT)) >= TIMESTAMP '2024-03-01 00:00:00'
  )
ORDER BY block DESC
LIMIT 1"#,
    r#"WITH changes AS (
    SELECT block, value.data.free AS free, lag(value.data.free) OVER (ORDER BY block) AS previous
    FROM table_changes('System.Account', 0)
    WHERE key_0 = X'8ed1bb538da3040845945432aabc503a5c1bdbbcbf45486e4a4251b1687a8060'
)
SELECT c.block,
       to_timestamp_millis(CAST(t.value AS BIGINT)) AS at,
       c.free / 1e9 AS free_tao,
       (CAST(c.free AS DOUBLE) - CAST(c.previous AS DOUBLE)) / 1e9 AS change_tao
FROM changes c
LEFT JOIN table_changes('Timestamp.Now', 1) t ON t.block = c.block
WHERE c.previous IS NULL OR c.free IS DISTINCT FROM c.previous
ORDER BY c.block"#,
    r#"SELECT date_trunc('month', to_timestamp_millis(CAST(t.value AS BIGINT))) AS month,
       last_value(c.value.data.free ORDER BY c.block) / 1e9 AS free_tao
FROM table_changes('System.Account', 0) c
JOIN table_changes('Timestamp.Now', 1) t ON t.block = c.block
WHERE c.key_0 = X'8ed1bb538da3040845945432aabc503a5c1bdbbcbf45486e4a4251b1687a8060'
GROUP BY 1
ORDER BY 1"#,
    r#"SELECT count(*) AS accounts,
       sum(value.data.free) / 1e9 AS free_tao,
       sum(value.data.reserved) / 1e9 AS reserved_tao
FROM System.Account"#,
    r#"SELECT encode(key_0, 'hex') AS account, value.data.free / 1e9 AS free_tao
FROM System.Account
ORDER BY value.data.free DESC
LIMIT 20"#,
    r#"SELECT date_trunc('month', to_timestamp_millis(CAST(t.value AS BIGINT))) AS month,
       last_value(i.value ORDER BY i.block) / 1e9 AS total_issuance_tao
FROM table_changes('SubtensorModule.TotalIssuance', 0) i
JOIN table_changes('Timestamp.Now', 1) t ON t.block = i.block
GROUP BY 1
ORDER BY 1"#,
    r#"SELECT block,
       encode(tr."from", 'hex') AS sender,
       encode(tr."to", 'hex') AS recipient,
       tr.amount / 1e9 AS tao
FROM (
    SELECT block, variant(value.event, 'Balances', 'Transfer') AS tr
    FROM (SELECT block, unnest(value) AS value FROM table_changes('System.Events', 1))
    WHERE value.event.pallet = 'Balances' AND value.event.name = 'Transfer'
)
ORDER BY tr.amount DESC
LIMIT 20"#,
    r#"SELECT block, burn / 1e9 AS burn_tao
FROM (
    SELECT block, value AS burn, lag(value) OVER (ORDER BY block) AS previous
    FROM table_changes('SubtensorModule.Burn', 0)
    WHERE key_0 = 13
)
WHERE previous IS NULL OR burn IS DISTINCT FROM previous
ORDER BY block"#,
    r#"SELECT key_0 AS netuid, block AS written_at, value / 1e9 AS subnet_tao
FROM SubtensorModule.SubnetTAO VERSION AS OF 8000000
ORDER BY subnet_tao DESC"#,
    r#"WITH t AS (
    SELECT block, to_timestamp_millis(CAST(value AS BIGINT)) AS at
    FROM table_changes('Timestamp.Now', 1)
)
SELECT date_trunc('month', t.at) AS month,
       s.key_0 AS netuid,
       last_value(s.value ORDER BY s.block) / 1e9 AS subnet_tao
FROM table_changes('SubtensorModule.SubnetTAO', 0) s
JOIN t ON t.block = s.block
WHERE t.at >= TIMESTAMP '2025-02-13 00:00:00'
GROUP BY 1, 2
ORDER BY 1, 2"#,
    r#"SELECT encode(s.hotkey, 'hex') AS hotkey, s.netuid, s.stake / 1e9 AS stake_alpha
FROM (
    SELECT unnest(value) AS s
    FROM runtime_call('StakeInfoRuntimeApi', 'get_stake_info_for_coldkey', X'8ed1bb538da3040845945432aabc503a5c1bdbbcbf45486e4a4251b1687a8060')
)"#,
    r#"SELECT block, value / 1e9 AS cost_tao
FROM runtime_call('SubnetRegistrationRuntimeApi', 'get_network_registration_cost')"#,
    r#"SELECT coalesce(b.key_0, a.key_0) AS netuid,
       a.value / 1e9 AS tao_before,
       b.value / 1e9 AS tao_after,
       (CAST(coalesce(b.value, 0) AS DOUBLE) - CAST(coalesce(a.value, 0) AS DOUBLE)) / 1e9 AS change_tao
FROM SubtensorModule.SubnetTAO VERSION AS OF 8000000 AS a
FULL OUTER JOIN SubtensorModule.SubnetTAO VERSION AS OF 8870000 AS b ON b.key_0 = a.key_0
ORDER BY change_tao DESC"#,
];

const RELATIONS: [&str; 3] =
    ["Ledger.Map", "Ledger.Map VERSION AS OF 1", "table_changes('Ledger.Map', 0)"];

/// Each relation gets the same eight query forms at expression depths one to three.
/// Keep each statement with the head that declares its columns.
async fn corpus<'a>(head: &'a Head, recorded: &'a Head) -> Vec<(&'a Head, String)> {
    let session = head.session(None, 64 << 20).unwrap().unwrap();
    let (plan, _) = session
        .prepare("SELECT * FROM Ledger.Map", ParamValues::List(Vec::new()), false)
        .await
        .unwrap();
    let mut columns = plan
        .schema()
        .fields()
        .iter()
        .filter(|field| field.data_type().is_numeric())
        .map(|field| field.name().as_str());
    let first = columns.next().unwrap();
    let last = columns.next_back().unwrap();
    let mut cases = Vec::new();
    for expression in [
        format!("{first} / 1e9"),
        format!("abs({last} - 1e-3)"),
        format!("coalesce(CAST({last} AS DECIMAL(38, 0)) / 1e9, 0)"),
    ] {
        for source in RELATIONS {
            for sql in [
                format!("SELECT {expression}, {first} FROM {source} WHERE {last} > 0"),
                format!("SELECT sum({expression}) / 1e9 FROM {source}"),
                format!("SELECT {expression} AS x FROM {source} ORDER BY x DESC LIMIT 1"),
                format!(
                    "SELECT {expression} / 1e9, lag({last}) OVER (ORDER BY {first}) FROM {source}"
                ),
                format!("SELECT {expression} AS x, count(*) FROM {source} GROUP BY 1 ORDER BY 1"),
                format!("SELECT x FROM (SELECT {expression} AS x FROM {source}) WHERE x <> 1e9"),
                format!(
                    "WITH t AS (SELECT {expression} AS x FROM {source}) SELECT coalesce(a.x, b.x) / 1e9 FROM t a FULL OUTER JOIN t b ON a.x = b.x"
                ),
                format!("SELECT {expression} FROM {source} UNION ALL SELECT {last} FROM {source}"),
            ] {
                cases.push((head, sql));
            }
        }
    }
    let blocks = QUERYING.split("```sql").skip(1).filter_map(|block| block.split_once("```"));
    let written: Vec<_> = blocks
        .map(|(block, _)| block)
        .chain(EXAMPLES)
        .flat_map(|text| text.split(';'))
        .map(str::trim)
        .filter(|statement| !statement.is_empty())
        .chain(QUESTIONS)
        .collect();
    for sql in &written {
        let (before, after) = sql.split_once("SELECT ").unwrap();
        cases.push((recorded, format!("{before}SELECT -{after}")));
        cases.push((recorded, format!("{before}SELECT DISTINCT {after}")));
    }
    cases.extend(written.into_iter().map(|sql| (recorded, sql.to_owned())));
    cases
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

    fn return_type(&self, _: &[DataType]) -> datafusion::common::Result<DataType> {
        panic!("typed")
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> datafusion::common::Result<ColumnarValue> {
        panic!("typed")
    }
}

/// How the corpus was answered.
#[derive(Default)]
struct Outcome {
    answered: usize,
    errors: usize,
    cancelled: usize,
    panicked: Vec<String>,
}

/// The rows `sql` answers, or its error's text; a statement still running at [`MAX_ANSWER_TIME`] is dropped,
/// which cancels it.
async fn answer(head: &Head, sql: &str) -> Result<usize, String> {
    let session = head.session(None, 64 << 20).map_err(|error| format!("{error}"))?.unwrap();
    let rows = session
        .stream(sql, ParamValues::List(Vec::new()))
        .await
        .map_err(|error| format!("{error}"))?;
    let Ok(batches) = tokio::time::timeout(MAX_ANSWER_TIME, rows.try_collect::<Vec<_>>()).await
    else {
        return Err(String::from(CANCELLED));
    };
    batches
        .map(|batches| batches.iter().map(RecordBatch::num_rows).sum())
        .map_err(|error| format!("{error}"))
}

/// Answers the statements that panic by construction, then the corpus with the questions last.
async fn answered(head: &Head, corpus: &[(&Head, String)]) -> Outcome {
    for (sql, message) in [
        ("SELECT CAST(number AS DECIMAL(5,-2)) = 100 FROM blocks", "the statement panicked: "),
        ("SELECT panics_typing(7)", "the statement panicked: typed"),
    ] {
        let session = head.session(None, 64 << 20).unwrap().unwrap();
        let error = session.stream(sql, ParamValues::List(Vec::new())).await.err().unwrap();
        assert!(format!("{error}").contains(message), "{sql}: {error}");
    }
    for sql in ["SELECT panics(7)", "SELECT panics(CAST(number AS BIGINT)) FROM blocks"] {
        let session = head.session(None, 64 << 20).unwrap().unwrap();
        let mut rows = session.stream(sql, ParamValues::List(Vec::new())).await.unwrap();
        let error = rows.next().await.unwrap().unwrap_err();
        assert!(format!("{error}").contains("the statement panicked: invoked"), "{sql}: {error}");
        assert!(rows.next().await.is_none(), "{sql}");
    }
    assert_eq!(answer(head, "SELECT 1").await.unwrap(), 1);
    let mut outcome = Outcome::default();
    for (index, (source, sql)) in corpus.iter().enumerate() {
        match answer(source, sql).await {
            Ok(_) => outcome.answered += 1,
            Err(error) if error.contains("the statement panicked") => {
                assert!(index < corpus.len() - QUESTIONS.len(), "{sql}: {error}");
                outcome.panicked.push(format!("{sql}\n  {error}"));
            }
            Err(error) if error == CANCELLED => outcome.cancelled += 1,
            Err(_) => outcome.errors += 1,
        }
    }
    outcome
}

/// A panic in a task `DataFusion` spawns or in its blocking work leaves the process running.
fn spawned_panics_unwind(runtime: &tokio::runtime::Runtime) {
    let _entered = runtime.enter();
    let spawned = SpawnedTask::<()>::spawn(async { panic!("spawned") });
    let joined = control::contained(|| runtime.block_on(spawned.join_unwind())).unwrap_err();
    assert!(format!("{joined}").contains("the statement panicked: spawned"), "{joined}");
    let blocked = SpawnedTask::<()>::spawn_blocking(|| panic!("blocked"));
    let unblocked = control::contained(|| runtime.block_on(blocked.join_unwind())).unwrap_err();
    assert!(format!("{unblocked}").contains("the statement panicked: blocked"), "{unblocked}");
}

/// Under the node's panic hook, installed as the node installs it, a panic in spawned work, in a
/// statement's planning or in its rows ends the statement with an error, the questions end without
/// one, and every case of the corpus is answered with rows or an error. The test runs in its own
/// process, which the hook ends on a panic that escapes.
///
/// Handed a directory (`SHUKUZO_TEST_DIRECTORY`), it writes the corpus there as `corpus.sql0`,
/// statements ended by NUL, and the outcome as `outcome.txt`, the panics last.
#[test]
fn panics_end_their_statements_under_the_node_hook() {
    shukuzo_test_utils::process::alone(|| {
        control::install_panic_handler("test");
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        spawned_panics_unwind(&runtime);
        let built = tests::slice::build(32);
        let recorded = Head::new(built.store);
        let (_directory, store) = tests::genesis_store(8);
        let mut head = Head::new(store);
        let functions = head.template.scalar_functions().get_or_insert_default();
        functions.push(Arc::new(ScalarUDF::new_from_impl(PanicsTyping(Signature::any(
            1,
            Volatility::Volatile,
        )))));
        functions.push(Arc::new(datafusion::logical_expr::create_udf(
            "panics",
            vec![DataType::Int64],
            DataType::Int64,
            Volatility::Volatile,
            Arc::new(|_: &[ColumnarValue]| -> datafusion::common::Result<ColumnarValue> {
                panic!("invoked")
            }),
        )));
        let corpus = runtime.block_on(corpus(&head, &recorded));
        let handed = shukuzo_test_utils::process::handed_directory();
        if let Some(directory) = &handed {
            let file: Vec<u8> = corpus.iter().flat_map(|(_, sql)| sql.bytes().chain([0])).collect();
            std::fs::write(directory.join("corpus.sql0"), file).unwrap();
        }
        let outcome = runtime.block_on(answered(&head, &corpus));
        if let Some(directory) = &handed {
            let Outcome { answered, errors, cancelled, panicked } = &outcome;
            let report = format!(
                "cases {}\nanswered {answered}\nerrors {errors}\ncancelled {cancelled}\npanicked {}\n{}\n",
                corpus.len(),
                panicked.len(),
                panicked.join("\n")
            );
            std::fs::write(directory.join("outcome.txt"), report).unwrap();
        }
        assert!(outcome.answered > 0);
    });
}
