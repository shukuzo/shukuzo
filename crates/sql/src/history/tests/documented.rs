//! Every documented Finney statement answers the same rows over the committed slice whether or
//! not joins push their dynamic filters into the history scans, and decodes no more blocks with
//! them: a scan only skips blocks its filters reject and the parent applies every filter. Hashing
//! joins and aggregations out to many partitions answers the same rows too.
use crate::history::tests::RANDOMNESS;
use crate::session::{Head, Session};
use datafusion::common::ParamValues;
use datafusion::common::tree_node::{TreeNode as _, TreeNodeRecursion};
use parity_scale_codec::DecodeAll as _;
use std::sync::Arc;

#[path = "../../../tests/sql/slice.rs"]
mod slice;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metagraph_discovery_distinguishes_bootstrap_from_typed_history() {
    let built = slice::build(32, &RANDOMNESS);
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
        let (selected, _) =
            answer(&session, include_str!("../../../../../docs/types/metagraph_block.sql")).await;
        assert_eq!(selected, [serde_json::json!({"number": number}).to_string()]);
        let (tables, _) = answer(&session, discovery).await;
        let prepared =
            session.prepare(sql, ParamValues::List(Vec::new()), false).await.map(|(plan, _)| plan);
        if number == first {
            assert!(tables.is_empty(), "{tables:?}");
            let error = prepared.unwrap_err();
            assert!(
                shukuzo_core::error::report(&error).contains("SubtensorModule.Keys"),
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
                        "block": number,
                        "subnet_tao": u64::decode_all(&mut bytes.as_slice()).unwrap(),
                    })
                    .to_string()]
                );
            }
        }
    }
}

/// The answer's rows in output order, and the blocks its history scans decoded.
async fn answer(session: &Session, sql: &str) -> (Vec<String>, usize) {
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
    let built = slice::build(32, &RANDOMNESS);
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
        let nodes = partitions(&mut planning, &sql).await;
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

/// Every node's name and output partition count in `sql`'s physical plan, planned as on a host
/// of 32 cores.
async fn partitions(session: &mut Session, sql: &str) -> Vec<(String, usize)> {
    session.state_mut().config_mut().options_mut().execution.target_partitions = 32;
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
                node.name().to_owned(),
                node.properties().output_partitioning().partition_count(),
            ));
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
    nodes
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
