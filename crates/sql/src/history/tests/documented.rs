//! Every documented Finney statement answers the same rows over the committed slice whether or
//! not joins push their dynamic filters into the history scans, and decodes no more blocks with
//! them: a scan only skips blocks its filters reject and the parent applies every filter. Hashing
//! joins and aggregations out to many partitions answers the same rows too.
use crate::session::{Head, Session};
use core::sync::atomic::Ordering;
use core::time::Duration;
use datafusion::common::ParamValues;
use datafusion::common::tree_node::{TreeNode as _, TreeNodeRecursion};
use datafusion::physical_plan::ExecutionPlan;
use frame_metadata::v14;
use futures::StreamExt as _;
use parity_scale_codec::{DecodeAll as _, Encode as _};
use scale_info::meta_type;
use shukuzo_store::testing::RANDOMNESS;
use sp_storage::well_known_keys::CODE;
use std::collections::BTreeMap;
use std::sync::Arc;

#[path = "../../../tests/sql/slice.rs"]
mod slice;

fn built_slice() -> &'static slice::Built {
    static BUILT: std::sync::LazyLock<slice::Built> =
        std::sync::LazyLock::new(|| slice::build(32, &RANDOMNESS));
    &BUILT
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metagraph_discovery_distinguishes_bootstrap_from_typed_history() {
    let built = built_slice();
    let first = shukuzo_test_support::slice::slice().first.0.number;
    let last = built.store.finalized(None).unwrap().unwrap();
    let discovery = include_str!("../../../../../docs/types/metagraph_tables.sql");
    let sql = include_str!("../../../../../docs/types/finney/metagraph.sql");
    for number in [first, first + 1, last.header().number] {
        let head = built
            .store
            .finalized(Some(&sp_runtime::generic::BlockId::Number(number)))
            .unwrap()
            .unwrap();
        let session =
            Session::new(&Head::new(Arc::clone(&built.store)), head, 64 << 20).await.unwrap();
        let bounded = include_str!("../../../../../docs/types/metagraph_block.sql")
            .replace("FROM blocks", &format!("FROM blocks WHERE number >= {first}"));
        let (selected, _) = answer(&session, &bounded).await;
        assert_eq!(selected, [serde_json::json!({"number": number}).to_string()]);
        let (tables, _) = answer(&session, discovery).await;
        let prepared =
            session.prepare(sql, ParamValues::List(Vec::new()), false).await.map(|(plan, _)| plan);
        if number == first {
            assert!(tables.is_empty(), "{tables:?}");
            let error = prepared.unwrap_err();
            assert!(
                shukuzo_core::error::report(&error).contains("runtime metadata is unavailable"),
                "{error}"
            );
        } else {
            let expected: Vec<_> = [
                "Active",
                "Consensus",
                "Dividends",
                "Emission",
                "Incentive",
                "Keys",
                "LastUpdate",
                "TotalHotkeyAlpha",
                "ValidatorPermit",
                "ValidatorTrust",
            ]
            .map(|name| serde_json::json!({"table_name": name}).to_string())
            .into();
            assert_eq!(tables, expected);
            let _ = prepared.unwrap();
            let (rows, _) = answer(&session, sql).await;
            if number == last.header().number {
                assert_ne!(rows, Vec::<String>::new());
                let document = include_str!("../../../../../docs/QUERYING.md");
                let point = document
                    .split("\n## Read state at a block\n")
                    .nth(1)
                    .unwrap()
                    .split("```sql\n")
                    .nth(1)
                    .unwrap()
                    .split("\n```")
                    .next()
                    .unwrap()
                    .replace("BLOCK", &number.to_string());
                let (rows, _) = answer(&session, &point).await;
                let key = [
                    frame_decode::storage::encode_storage_key_prefix(
                        "SubtensorModule",
                        "SubnetTAO",
                    )
                    .as_slice(),
                    &5_u16.to_le_bytes(),
                ]
                .concat();
                let slice = shukuzo_test_support::slice::slice();
                let changes = slice.changes.last().unwrap();
                let (_, bytes) =
                    changes[&None].iter().find(|(changed, _)| changed == &key).unwrap();
                let bytes = bytes.as_ref().unwrap();
                assert_eq!(
                    rows,
                    [serde_json::json!({
                        "subnet_tao": u64::decode_all(&mut bytes.as_slice()).unwrap(),
                    })
                    .to_string()]
                );
            }
        }
    }
}

/// The answer in output order and the physical plan that measured its reads.
async fn observed(session: &Session, sql: &str) -> (Vec<String>, Arc<dyn ExecutionPlan>) {
    let plan = session
        .prepare(sql, ParamValues::List(Vec::new()), false)
        .await
        .map(|(plan, _)| plan)
        .unwrap();
    let plan = session.state().create_physical_plan(&plan).await.unwrap();
    let batches = datafusion::physical_plan::collect(Arc::clone(&plan), session.state().task_ctx())
        .await
        .unwrap();
    let mut writer = arrow_json::LineDelimitedWriter::new(Vec::new());
    writer.write_batches(&batches.iter().collect::<Vec<_>>()).unwrap();
    writer.finish().unwrap();
    let rows: Vec<_> =
        String::from_utf8(writer.into_inner()).unwrap().lines().map(str::to_owned).collect();
    (rows, plan)
}

/// The answer's rows in output order, and the blocks its history scans decoded.
async fn answer(session: &Session, sql: &str) -> (Vec<String>, usize) {
    let (rows, plan) = observed(session, sql).await;
    let mut decoded = 0;
    let _ = plan
        .apply(|node| {
            // reason: a scan the plan never polled started no producer and counted nothing.
            if node.name() == "History"
                && let Some(count) =
                    node.metrics().and_then(|metrics| metrics.sum_by_name("blocks_decoded"))
            {
                decoded += count.as_usize();
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
    (rows, decoded)
}

/// Over one build of the slice, which every check only reads: each documented statement plans no
/// repartition and fewer than 32 partitions per node on a host of 32 cores, and answers alike with
/// and without dynamic filters and hash repartitioning.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn statements_answer_alike_whatever_the_filters_and_partitions() {
    let built = built_slice();
    let head = built.store.finalized(None).unwrap().unwrap();
    let examples = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/types/finney");
    let mut paths: Vec<_> =
        std::fs::read_dir(&examples).unwrap().map(|entry| entry.unwrap().path()).collect();
    paths.sort();
    assert_eq!(paths.len(), 7);
    let mut planning =
        Session::new(&Head::new(Arc::clone(&built.store)), head.clone(), 64 << 20).await.unwrap();
    for path in &paths {
        let sql = std::fs::read_to_string(path).unwrap();
        let order: &[(&str, bool)] = match path.file_name().unwrap().to_str().unwrap() {
            "account_activity.sql" | "extrinsic_outcome.sql" => {
                &[("block", false), ("index", false)]
            }
            "account_events.sql" => &[("block", false), ("event", false)],
            "storage_upgrades.sql" => &[("block", false)],
            "metagraph.sql" => &[("uid", false)],
            "subtensor_events.sql" => &[("events", true), ("kind", false)],
            "open_events.sql" => &[("events", true), ("pallet", false)],
            other => panic!("undocumented ordering: {other}"),
        };
        let nodes = partitions(&mut planning, &sql, 32).await;
        assert!(
            nodes.iter().all(|(name, _)| name != "RepartitionExec"),
            "{}: {nodes:?}",
            path.display()
        );
        assert!(nodes.iter().all(|(_, count)| *count < 32), "{}: {nodes:?}", path.display());
        let mut answers = Vec::new();
        for (pushdown, repartition) in [("true", false), ("false", false), ("true", true)] {
            let mut session =
                Session::new(&Head::new(Arc::clone(&built.store)), head.clone(), 64 << 20)
                    .await
                    .unwrap();
            let options = session.state_mut().config_mut().options_mut();
            options.set("datafusion.optimizer.enable_dynamic_filter_pushdown", pushdown).unwrap();
            if repartition {
                options.execution.target_partitions = 32;
                options.optimizer.repartition_joins = true;
                options.optimizer.repartition_aggregations = true;
                options.optimizer.repartition_windows = true;
                options.optimizer.repartition_sorts = true;
            }
            let ordered = answer(&session, &sql).await;
            assert_ordered(&ordered.0, order);
            if path.file_name().unwrap() == "storage_upgrades.sql" {
                assert!(ordered.0.len() > 1);
                let descending = sql.replace("ORDER BY block", "ORDER BY block DESC");
                assert_ne!(descending, sql);
                let (reversed, _) = answer(&session, &descending).await;
                assert_ordered(&reversed, &[("block", true)]);
                let expected: Vec<_> = ordered.0.iter().rev().cloned().collect();
                assert_eq!(reversed, expected);
            }
            if path.file_name().unwrap() == "extrinsic_outcome.sql" {
                // A join's final sort can hide a backwards input; read its source directly too.
                assert_extrinsic_source_order(&session).await;
            }
            answers.push(ordered);
        }
        let [(filtered, filtered_blocks), (unfiltered, unfiltered_blocks), (repartitioned, _)] =
            answers.try_into().unwrap();
        assert!(!unfiltered.is_empty(), "{}", path.display());
        if path.file_name().unwrap() == "storage_upgrades.sql" {
            let key = [
                frame_decode::storage::encode_storage_key_prefix("SubtensorModule", "SubnetTAO")
                    .as_slice(),
                &5_u16.to_le_bytes(),
            ]
            .concat();
            let slice = shukuzo_test_support::slice::slice();
            let mut expected = Vec::new();
            for (block, changes) in slice.blocks.iter().zip(&slice.changes) {
                for (changed, value) in changes.get(&None).into_iter().flatten() {
                    if changed == &key {
                        let mut row = serde_json::json!({"block": block.header.number});
                        if let Some(value) = value {
                            row["subnet_tao"] =
                                u64::decode_all(&mut value.as_slice()).unwrap().into();
                        }
                        expected.push(row.to_string());
                    }
                }
            }
            assert_eq!(unfiltered, expected);
        }
        assert_eq!(filtered, unfiltered, "{}", path.display());
        assert_eq!(filtered, repartitioned, "{}", path.display());
        assert!(
            filtered_blocks <= unfiltered_blocks,
            "{}: {filtered_blocks} blocks decoded with dynamic filters, {unfiltered_blocks} without",
            path.display()
        );
    }
}

/// Every node's name and output partition count in `sql`'s physical plan.
pub(crate) async fn partitions(
    session: &mut Session,
    sql: &str,
    target: usize,
) -> Vec<(String, usize)> {
    session.state_mut().config_mut().options_mut().execution.target_partitions = target;
    let plan = session
        .prepare(sql, ParamValues::List(Vec::new()), false)
        .await
        .map(|(plan, _)| plan)
        .unwrap();
    let plan = session.state().create_physical_plan(&plan).await.unwrap();
    let mut nodes = Vec::new();
    let _ = plan
        .apply(|node| {
            nodes.push((
                String::from(node.name()),
                node.properties().output_partitioning().partition_count(),
            ));
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
    nodes
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partitioned_scans_keep_sql_rows_and_global_limits() {
    let built = built_slice();
    let head = built.store.finalized(None).unwrap().unwrap();
    let first = shukuzo_test_support::slice::slice().first.0.number + 1;
    let last = head.header().number;
    let mut session =
        Session::new(&Head::new(Arc::clone(&built.store)), head, 64 << 20).await.unwrap();
    let body = format!("FROM extrinsics WHERE block BETWEEN {first} AND {last}");
    let wide =
        format!("SELECT block, index, call.name AS name, success {body} ORDER BY block, index");
    let events = format!(
        "SELECT block, index, event.name AS name FROM events WHERE block BETWEEN {first} AND {last} ORDER BY block, index"
    );
    let history = format!(
        "SELECT block, value FROM table_changes('SubtensorModule.SubnetTAO', {first}, {last}) WHERE key_0 = 5 ORDER BY block"
    );
    let lists = format!(
        "SELECT block, array_length(value) AS size FROM table_changes('System.Events', {first}, {last}) ORDER BY block"
    );
    let mut ordered = Vec::new();
    for (sql, source, count) in [
        (&wide, "History", 8),
        (&events, "StreamingTableExec", 8),
        (&history, "History", 1),
        (&lists, "History", 8),
    ] {
        assert!(partitions(&mut session, sql, 1).await.contains(&(String::from(source), 1)));
        let (serial, _) = answer(&session, sql).await;
        assert_ne!(serial.len(), 0);
        let plan = partitions(&mut session, sql, 8).await;
        assert!(plan.contains(&(String::from(source), count)));
        let (split, _) = answer(&session, sql).await;
        assert_eq!(split, serial);
        if sql == &wide {
            assert!(plan.iter().any(|(node, _)| node == "SortPreservingMergeExec"), "{plan:?}");
            assert!(!plan.iter().any(|(node, _)| node == "SortExec"), "{plan:?}");
            ordered = serial;
        }
    }
    let descending = format!(
        "SELECT block, index, call.name AS name, success {body} ORDER BY block DESC, index DESC LIMIT 4 OFFSET 2"
    );
    let (limited, _) = answer(&session, &descending).await;
    assert_eq!(limited, ordered.into_iter().rev().skip(2).take(4).collect::<Vec<_>>());
    let short =
        format!("SELECT index FROM extrinsics WHERE block BETWEEN {} AND {last}", last - 62);
    assert!(partitions(&mut session, &short, 8).await.contains(&(String::from("History"), 1)));
    let fetch = format!("SELECT index {body} LIMIT 1");
    assert!(partitions(&mut session, &fetch, 8).await.contains(&(String::from("History"), 1)));
    ordered_limit_sources(&mut session, &body).await;
    ordered_body_projections(&mut session, &body).await;
    let missing = last + 1;
    let invalid =
        format!("SELECT index FROM extrinsics WHERE block BETWEEN {first} AND {missing} LIMIT 1");
    let error = session
        .prepare(&invalid, ParamValues::List(Vec::new()), false)
        .await
        .map(|_| ())
        .unwrap_err();
    assert!(format!("{error}").contains(&format!("cannot read a body at block {missing}")));
}

/// Aliases preserve the two coordinates for both the raw and typed body readers.
async fn ordered_body_projections(session: &mut Session, body: &str) {
    for (value, by_block, by_index) in [
        ("", false, false),
        (", call.name AS name", false, false),
        ("", true, false),
        ("", false, true),
    ] {
        let block = if by_block { "DESC" } else { "ASC" };
        let index = if by_index { "DESC" } else { "ASC" };
        let sql = format!(
            "SELECT index AS ordinal, block AS height{value} {body} ORDER BY height {block}, ordinal {index}"
        );
        let plan = partitions(session, &sql, 8).await;
        assert!(plan.contains(&(String::from("History"), 8)));
        let sorts =
            plan.iter().any(|(node, _)| matches!(node.as_str(), "SortExec" | "PartialSortExec"));
        assert_eq!(sorts, by_block || by_index, "{sql}: {plan:?}");
        let (many, _) = answer(session, &sql).await;
        let _ = partitions(session, &sql, 1).await;
        let (one, _) = answer(session, &sql).await;
        assert_eq!(many, one, "{sql}");
        assert_ordered(&many, &[("height", by_block), ("ordinal", by_index)]);
    }
}

/// Only a small bound with the source block first can keep its ordered reader.
async fn ordered_limit_sources(session: &mut Session, body: &str) {
    for (columns, order, fetch, count) in [
        ("block, index", "block DESC, index DESC", 3, 1),
        ("block AS slot, index AS ordinal", "slot DESC, ordinal DESC", 3, 1),
        ("block, index", "index DESC, block DESC", 3, 8),
        ("block, index", "block DESC, index DESC", 2048, 8),
    ] {
        let sql = format!("SELECT {columns} {body} ORDER BY {order} LIMIT {fetch} OFFSET 2");
        assert!(partitions(session, &sql, 8).await.contains(&(String::from("History"), count)));
        let (many, _) = answer(session, &sql).await;
        let _ = partitions(session, &sql, 1).await;
        let (one, _) = answer(session, &sql).await;
        assert_eq!(many, one);
        assert_eq!(many.len(), fetch);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropping_partitioned_body_stream_refunds_every_worker() {
    let built = built_slice();
    let head = built.store.finalized(None).unwrap().unwrap();
    let first = shukuzo_test_support::slice::slice().first.0.number + 1;
    let last = head.header().number;
    let mut session =
        Session::new(&Head::new(Arc::clone(&built.store)), head, 64 << 20).await.unwrap();
    let pool = Arc::clone(&session.state().runtime_env().memory_pool);
    let observed = Arc::new(crate::table::tests::Observations::default());
    let config = session.state_mut().config_mut();
    config.options_mut().execution.target_partitions = 8;
    config.set_extension(Arc::clone(&observed));
    let sql = format!(
        "SELECT block, index, call.name FROM extrinsics WHERE block BETWEEN {first} AND {last}"
    );
    let mut stream = session.stream(&sql, ParamValues::List(Vec::new())).await.unwrap();
    let batch = stream.next().await.unwrap().unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while observed.starts.load(Ordering::SeqCst) < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    drop(stream);
    assert!(pool.reserved() > 0 && batch.num_rows() > 0);
    drop(batch);
    tokio::time::timeout(Duration::from_secs(5), async {
        while pool.reserved() > 0
            || observed.completions.load(Ordering::SeqCst) != observed.starts.load(Ordering::SeqCst)
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

fn assert_ordered(rows: &[String], columns: &[(&str, bool)]) {
    let rows: Vec<serde_json::Value> =
        rows.iter().map(|row| serde_json::from_str(row).unwrap()).collect();
    for pair in rows.windows(2) {
        let order = columns
            .iter()
            .map(|(column, descending)| {
                let order = match (&pair[0][*column], &pair[1][*column]) {
                    (serde_json::Value::Number(left), serde_json::Value::Number(right)) => {
                        left.as_u64().unwrap().cmp(&right.as_u64().unwrap())
                    }
                    (serde_json::Value::String(left), serde_json::Value::String(right)) => {
                        left.cmp(right)
                    }
                    other => panic!("unordered column {column}: {other:?}"),
                };
                if *descending { order.reverse() } else { order }
            })
            .find(|order| *order != core::cmp::Ordering::Equal);
        assert!(
            order.is_none_or(|order| order == core::cmp::Ordering::Less),
            "{columns:?}: {:?} before {:?}",
            pair[0],
            pair[1]
        );
    }
}

async fn assert_extrinsic_source_order(session: &Session) {
    use arrow::array::AsArray as _;
    use arrow::datatypes::UInt32Type;

    let blocks = &shukuzo_test_support::slice::slice().blocks[..2];
    assert!(blocks.iter().all(|block| !block.body.is_empty()));
    let expected: Vec<_> = blocks
        .iter()
        .rev()
        .flat_map(|block| core::iter::repeat_n(block.header.number, block.body.len()))
        .collect();
    let sql = format!(
        "SELECT block FROM extrinsics WHERE block BETWEEN {} AND {} ORDER BY block DESC",
        blocks[0].header.number, blocks[1].header.number
    );
    let (logical, _) = session.prepare(&sql, ParamValues::List(Vec::new()), false).await.unwrap();
    let physical = session.state().create_physical_plan(&logical).await.unwrap();
    let mut scans = 0;
    let _ = physical
        .apply(|node| {
            assert!(!matches!(node.name(), "SortExec" | "PartialSortExec"));
            scans += usize::from(node.downcast_ref::<crate::history::Scan>().is_some());
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
    assert!(scans > 0);
    let batches =
        datafusion::physical_plan::collect(physical, session.state().task_ctx()).await.unwrap();
    let actual: Vec<_> = batches
        .iter()
        .flat_map(|batch| batch.column(0).as_primitive::<UInt32Type>().values().iter().copied())
        .collect();
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn extrinsic_bounds_follow_written_columns_and_occurrences() {
    let built = built_slice();
    let tail = built.store.finalized(None).unwrap().unwrap();
    let session = Session::new(&Head::new(Arc::clone(&built.store)), tail, 64 << 20).await.unwrap();
    let control = "SELECT count(*) AS n FROM extrinsics WHERE block = 8870600 AND index = 0";
    let expected = ["{\"n\":1}"];
    assert_eq!(answer(&session, control).await.0, expected);
    let mut failures = Vec::new();
    for sql in [
        "SELECT count(*) AS n FROM extrinsics AS e(height, block, p, a, s, c, x, signer) WHERE e.height = 8870600 AND e.block = 0",
        "SELECT count(*) AS n FROM extrinsics a CROSS JOIN extrinsics b WHERE a.block = 8870600 AND b.block = 8870600 AND a.index = 0 AND b.index = 0",
        "SELECT count(*) AS n FROM extrinsics a CROSS JOIN (extrinsics b CROSS JOIN (SELECT 1 AS pad) k) WHERE a.block = 8870600 AND b.block = 8870600 AND a.index = 0 AND b.index = 0",
        "WITH x AS (SELECT block AS height, index FROM extrinsics) SELECT count(*) AS n FROM x WHERE height = 8870600 AND index = 0",
        "SELECT count(*) AS n FROM extrinsics e JOIN (SELECT 1 AS n) k ON e.block = 8870600 WHERE e.index = 0",
        "SELECT count(*) AS n FROM public.extrinsics WHERE public.extrinsics.block = 8870600 AND index = 0",
    ] {
        if let Err(error) = session.prepare(sql, ParamValues::List(Vec::new()), false).await {
            failures.push(format!("{sql}: {error}"));
            continue;
        }
        let (actual, _) = answer(&session, sql).await;
        if actual != expected {
            failures.push(format!("{sql}: {actual:?}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[tokio::test]
async fn variant_inherits_a_correlated_scalar_source() {
    let built = built_slice();
    let tail = built.store.finalized(None).unwrap().unwrap();
    let session = Session::new(&Head::new(Arc::clone(&built.store)), tail, 64 << 20).await.unwrap();
    let (expected, _) = answer(
        &session,
        "SELECT count(variant(e.call, 'Timestamp', 'set')) AS n FROM extrinsics e WHERE e.block = 8870600",
    ).await;
    assert_eq!(expected, ["{\"n\":1}"]);
    for sql in [
        "SELECT count((SELECT e.call)) FROM extrinsics e WHERE e.block = 8870600",
        "SELECT count(variant((SELECT e.call), 'Timestamp', 'set')) FROM extrinsics e WHERE e.block = 8870600",
    ] {
        let (plan, _) = session.prepare(sql, ParamValues::List(Vec::new()), false).await.unwrap();
        let error = session.state().create_physical_plan(&plan).await.unwrap_err();
        assert!(
            error.to_string().contains("does not support logical expression ScalarSubquery"),
            "{error}"
        );
    }
}

#[tokio::test]
async fn history_refusals_name_the_missing_block_or_declaration() {
    let built = built_slice();
    let tail = built.store.finalized(None).unwrap().unwrap();
    let session = Session::new(&Head::new(Arc::clone(&built.store)), tail, 64 << 20).await.unwrap();
    assert_eq!(
        answer(&session, "SELECT count(*) AS n FROM extrinsics WHERE block = 8870703").await.0,
        ["{\"n\":12}"]
    );
    let cases: [(&str, &[&str]); 5] = [
        (
            "SELECT count(*) FROM extrinsics WHERE block BETWEEN 8870703 AND 8870704",
            &["8870704", "held intervals"],
        ),
        (
            "SELECT count(*) FROM table_changes('NotARealPallet.DoesNotExist', 8870600, 8870600)",
            &["no runtime of the chain declares the storage entry NotARealPallet.DoesNotExist"],
        ),
        ("SELECT count(*) FROM extrinsics WHERE block = 8870575", &["8870575", "held intervals"]),
        (
            "SELECT count(*) FROM extrinsics e LEFT JOIN (SELECT 1 AS n) k ON e.block = 8870600 WHERE e.index = 0",
            &["block 1", "held intervals"],
        ),
        (
            "WITH x AS (SELECT block, index FROM extrinsics ORDER BY block LIMIT 1) SELECT count(*) FROM x WHERE block = 8870600",
            &["block 1", "held intervals"],
        ),
    ];
    let mut failures = Vec::new();
    for (sql, expected) in cases {
        match session.prepare(sql, ParamValues::List(Vec::new()), false).await {
            Ok(_) => failures.push(format!("{sql}: unexpectedly planned")),
            Err(error) => {
                let message = shukuzo_core::error::report(&error);
                if !expected.iter().all(|part| message.contains(part)) {
                    failures.push(format!("{sql}: {message}"));
                }
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partitioned_state_keeps_each_keys_versions_in_one_fold() {
    let code = super::code(Vec::new());
    let states = (0..68_u32)
        .map(|block| {
            let mut state = BTreeMap::from([(Vec::from(CODE), code.clone())]);
            for tag in 1..=72_u8 {
                if tag % 3 != 0 || block < 32 {
                    let _ = state.insert(vec![tag; 33], (block / 32).encode());
                }
            }
            // Many successive writes under the first namespace, with deletes at shared files' edges.
            for item in 0..32_u8 {
                if (u32::from(item) + block) % 3 != 0 {
                    let _ = state.insert([vec![1_u8; 32], vec![item + 2]].concat(), block.encode());
                }
            }
            state
        })
        .collect::<Vec<_>>();
    let (_directory, store, headers, mut authority, _) =
        super::runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
    super::runtimes::append_remaining(&store, &mut authority, &headers, &states);
    let mut session = super::session(&store, 64 << 20).await;
    for query in [
        "SELECT encode(key, 'hex') AS key, from_block, to_block, encode(value, 'hex') AS value FROM state ORDER BY key, from_block",
        "SELECT encode(key, 'hex') AS key, encode(previous_value, 'hex') AS previous_value, encode(value, 'hex') AS value FROM storage_diff(0, 67) ORDER BY key",
    ] {
        assert!(partitions(&mut session, query, 1).await.contains(&(String::from("State"), 1)));
        let (serial, _) = answer(&session, query).await;
        assert!(serial.len() > 64);
        assert!(partitions(&mut session, query, 8).await.contains(&(String::from("State"), 8)));
        let (split, plan) = observed(&session, query).await;
        assert_eq!(split, serial);
        let mut work = [0; 8];
        let _ = plan
            .apply(|node| {
                if node.name() == "State"
                    && let Some(metrics) = node.metrics()
                {
                    for metric in
                        metrics.iter().filter(|metric| metric.value().name() == "rows_read")
                    {
                        work[metric.partition().unwrap()] += metric.value().as_usize();
                    }
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
        assert!(work.iter().all(|rows| *rows > 0));
        assert!(work.iter().max().unwrap() > &(4 * work.iter().min().unwrap()));
    }
    let fetch = "SELECT key, value FROM state LIMIT 1";
    assert!(partitions(&mut session, fetch, 8).await.contains(&(String::from("State"), 1)));
    let (rows, _) = answer(&session, fetch).await;
    assert_eq!(rows.len(), 1);

    Box::pin(assert_state_stream_lifetime(session)).await;
}

async fn assert_state_stream_lifetime(mut session: Session) {
    let sql = "SELECT key, value FROM state";
    let pool = Arc::clone(&session.state().runtime_env().memory_pool);
    let observed = Arc::new(crate::table::tests::Observations::default());
    let config = session.state_mut().config_mut();
    config.set_extension(Arc::clone(&observed));
    let mut stream = session.stream(sql, ParamValues::List(Vec::new())).await.unwrap();
    let batch = stream.next().await.unwrap().unwrap();
    assert!(batch.num_rows() > 0);
    drop(stream);
    assert!(pool.reserved() > 0);
    drop(batch);
    tokio::time::timeout(Duration::from_secs(5), async {
        while pool.reserved() > 0
            || observed.completions.load(Ordering::SeqCst) != observed.starts.load(Ordering::SeqCst)
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn long_scalar_key_history_keeps_its_partitions() {
    let code = super::code(vec![v14::PalletMetadata {
        name: "Numbers",
        storage: Some(v14::PalletStorageMetadata {
            prefix: "Numbers",
            entries: vec![v14::StorageEntryMetadata {
                name: "Counter",
                modifier: v14::StorageEntryModifier::Optional,
                ty: v14::StorageEntryType::Map {
                    hashers: vec![v14::StorageHasher::Identity],
                    key: meta_type::<u16>(),
                    value: meta_type::<u32>(),
                },
                default: Vec::new(),
                docs: Vec::new(),
            }],
        }),
        calls: None,
        event: None,
        constants: Vec::new(),
        error: None,
        index: 1,
    }]);
    let key = [
        frame_decode::storage::encode_storage_key_prefix("Numbers", "Counter").as_slice(),
        &4_u16.encode(),
    ]
    .concat();
    let states: Vec<_> = (0..=129_u32)
        .map(|block| {
            BTreeMap::from([(Vec::from(CODE), code.clone()), (key.clone(), block.encode())])
        })
        .collect();
    let (_directory, store, headers, mut authority, _) =
        super::runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
    super::runtimes::append_remaining(&store, &mut authority, &headers, &states);
    let mut session = super::session(&store, 64 << 20).await;
    for (first, expected) in [(1, 8), (2, 1)] {
        let sql = format!(
            "SELECT block, value FROM table_changes('Numbers.Counter', {first}, 129) WHERE key_0 = 4 ORDER BY block"
        );
        assert!(
            partitions(&mut session, &sql, 8).await.contains(&(String::from("History"), expected))
        );
        let (split, _) = answer(&session, &sql).await;
        let _ = partitions(&mut session, &sql, 1).await;
        let (one, _) = answer(&session, &sql).await;
        assert_eq!(split, one);
        assert_eq!(split.len(), 130 - first);
    }
}
