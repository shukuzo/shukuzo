//! Every documented Finney statement answers the same rows over the committed slice whether or
//! not joins push their dynamic filters into the history scans, and decodes no more blocks with
//! them: a scan only skips blocks its filters reject and the parent applies every filter.
use core::sync::atomic::Ordering;
use std::sync::Arc;

use datafusion::common::ParamValues;
use datafusion::common::tree_node::{TreeNode as _, TreeNodeRecursion};
use datafusion::physical_plan::ExecutionPlan;
use futures::StreamExt as _;

use crate::history::tests::slice;
use crate::session::{Head, Session};

/// The slice at 32 blocks per file. One build serves every check, which only reads it, and its
/// directory goes with the test.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slice_at_32_blocks_per_file() {
    let built = slice::build(32);
    metagraph_discovery_distinguishes_bootstrap_from_typed_history(&built).await;
    arm_catalogs_follow_the_session_block(&built).await;
    versions_bound_history_even_with_a_later_filter(&built).await;
    statements_answer_alike_whatever_the_filters(&built).await;
    scans_keep_sql_rows_and_global_limits(&built).await;
    dropping_body_stream_refunds_its_reservation(&built).await;
    extrinsic_bounds_follow_written_columns_and_occurrences(&built).await;
    correlated_fields_reach_the_engine(&built).await;
    history_refusals_name_the_missing_block_or_declaration(&built).await;
}

async fn arm_catalogs_follow_the_session_block(built: &slice::Built) {
    let source = Head::new(Arc::clone(&built.store));
    let at = sp_runtime::generic::BlockId::Number(8870604);
    let earlier = source.session(Some(&at), 64 << 20).unwrap().unwrap();
    let at = sp_runtime::generic::BlockId::Number(8870605);
    let later = source.session(Some(&at), 64 << 20).unwrap().unwrap();
    for relation in ["events.System.ExtrinsicSuccess", "calls.Timestamp.set"] {
        let sql = format!("SELECT max(block) AS latest FROM {relation} WHERE block >= 8870604");
        for (session, block) in [(&earlier, 8870604), (&later, 8870605)] {
            let (rows, _) = answer(session, &sql).await;
            assert_eq!(rows, [serde_json::json!({"latest": block}).to_string()], "{sql}");
        }
        let sql = format!("SELECT block FROM {relation} WHERE block = 8870605");
        let error = earlier.prepare(&sql, ParamValues::List(Vec::new()), false).await.unwrap_err();
        assert!(
            crate::error::wording(&error)
                .to_string()
                .contains("no history is kept at block 8870605"),
            "{sql}: {error}"
        );
        assert!(!answer(&later, &sql).await.0.is_empty(), "{sql}");
        let sql = format!("SELECT block FROM {relation} VERSION AS OF 9999999");
        let error = later.prepare(&sql, ParamValues::List(Vec::new()), false).await.unwrap_err();
        assert_eq!(
            crate::error::wording(&error).to_string(),
            format!("{relation} VERSION AS OF 9999999: this session reads up to block 8870605.")
        );
    }
}

async fn versions_bound_history_even_with_a_later_filter(built: &slice::Built) {
    let source = Head::new(Arc::clone(&built.store));
    let session = source.session(None, 64 << 20).unwrap().unwrap();
    for relation in [
        "events",
        "events.System.ExtrinsicSuccess",
        "extrinsics",
        "calls",
        "calls.Timestamp.set",
        "changes.System.Number",
    ] {
        let sql =
            format!("SELECT block FROM {relation} VERSION AS OF 8870604 WHERE block = 8870605");
        assert!(answer(&session, &sql).await.0.is_empty(), "{sql}");
    }
}

async fn metagraph_discovery_distinguishes_bootstrap_from_typed_history(built: &slice::Built) {
    let first = shukuzo_test_support::slice::slice().first.0.number;
    let last = built.store.finalized(None).unwrap().unwrap();
    let guide = include_str!("../../../../../docs/QUERYING.md");
    let section = guide.split_once("\n## Metagraph\n").unwrap().1;
    let mut statements =
        section.split("```sql\n").skip(1).map(|fence| fence.split_once("\n```").unwrap().0);
    let latest = statements.next().unwrap();
    let discovery = statements.next().unwrap();
    let (_, sql) = shukuzo_test_support::slice::examples()
        .into_iter()
        .find(|(name, _)| *name == "Neurons")
        .unwrap();
    for number in [first, first + 1, last.header().number] {
        let head = built
            .store
            .finalized(Some(&sp_runtime::generic::BlockId::Number(number)))
            .unwrap()
            .unwrap();
        let session = Session::new(&Head::new(Arc::clone(&built.store)), head, 64 << 20).unwrap();
        let error = session
            .prepare(latest, ParamValues::List(Vec::new()), false)
            .await
            .expect_err("the slice has no headers between genesis and its first block");
        assert_eq!(
            crate::error::wording(&error).to_string(),
            format!(
                "blocks: this node keeps blocks {first} to {number}. Bound block at or after {first}."
            )
        );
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
            let pallets = &session.tables().code.as_ref().unwrap().pallets;
            let mut names = discovery
                .split_once(") AND table_catalog")
                .unwrap()
                .0
                .split('\'')
                .skip(1)
                .step_by(2);
            let schema = names.next().unwrap();
            let (_, entries) = pallets.iter().find(|(pallet, _)| pallet == schema).unwrap();
            let mut expected: Vec<_> = names
                .map(|name| {
                    assert!(entries.iter().any(|member| member == name), "{name}");
                    serde_json::json!({"table_name": name}).to_string()
                })
                .collect();
            expected.sort_unstable();
            assert_eq!(tables, expected);
            let _ = prepared.unwrap();
            let (rows, _) = answer(&session, sql).await;
            if number == last.header().number {
                assert_ne!(rows, Vec::<String>::new());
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

/// Over one build of the slice, which every check only reads: each documented statement plans
/// every native scan at one partition and no repartition, and answers alike with and without
/// dynamic filters.
async fn statements_answer_alike_whatever_the_filters(built: &slice::Built) {
    let head = built.store.finalized(None).unwrap().unwrap();
    let source = Head::new(Arc::clone(&built.store));
    let planning = Session::new(&source, head.clone(), 64 << 20).unwrap();
    let sessions = ["true", "false"].map(|pushdown| {
        let mut session = Session::new(&source, head.clone(), 64 << 20).unwrap();
        let options = session.state_mut().config_mut().options_mut();
        options.set("datafusion.optimizer.enable_dynamic_filter_pushdown", pushdown).unwrap();
        session
    });
    for (heading, sql) in shukuzo_test_support::slice::examples() {
        let order: &[(&str, bool)] = match heading {
            "Account activity" | "Extrinsic outcomes" => &[("block", false), ("extrinsic", false)],
            "Account events" => &[("block", false), ("event", false)],
            "Subnet reserves" => &[("block", false)],
            "Neurons" => &[("uid", false)],
            "Subnet events" => &[("events", true), ("kind", false)],
            "Recent events" => &[("events", true), ("pallet", false)],
            other => panic!("undocumented ordering: {other}"),
        };
        let nodes = partitions(&planning, sql).await;
        assert!(nodes.iter().all(|(name, _)| name != "RepartitionExec"), "{}: {nodes:?}", heading);
        assert!(
            nodes
                .iter()
                .filter(|(name, _)| matches!(
                    name.as_str(),
                    "History" | "State" | "keys" | "runtimes" | "metadata"
                ))
                .all(|(_, count)| *count == 1),
            "{}: {nodes:?}",
            heading
        );
        let mut answers = Vec::new();
        for session in &sessions {
            let ordered = answer(session, sql).await;
            assert_ordered(&ordered.0, order);
            if heading == "Subnet reserves" {
                assert!(ordered.0.len() > 1);
                let descending = sql.replace("ORDER BY block", "ORDER BY block DESC");
                assert_ne!(descending, sql);
                let (reversed, _) = answer(session, &descending).await;
                assert_ordered(&reversed, &[("block", true)]);
                let expected: Vec<_> = ordered.0.iter().rev().cloned().collect();
                assert_eq!(reversed, expected);
            }
            if heading == "Extrinsic outcomes" {
                // A join's final sort can hide a backwards input; read its source directly too.
                assert_extrinsic_source_order(session).await;
            }
            answers.push(ordered);
        }
        let [(filtered, filtered_blocks), (unfiltered, unfiltered_blocks)] =
            answers.try_into().unwrap();
        assert!(!unfiltered.is_empty(), "{}", heading);
        if heading == "Subnet reserves" {
            let (pallet, member) = sql
                .split_once("FROM changes.")
                .unwrap()
                .1
                .split_whitespace()
                .next()
                .unwrap()
                .split_once('.')
                .unwrap();
            let id = sql
                .split_once("WHERE key_0 = ")
                .unwrap()
                .1
                .split_whitespace()
                .next()
                .unwrap()
                .parse()
                .unwrap();
            let name = datafusion::common::TableReference::partial(pallet, member);
            let number = head.header().number;
            let mut charge = shukuzo_core::memory::Charge::default();
            let declaration = crate::storage::Declared::read(
                &built.store.read_view(),
                &name,
                number,
                shukuzo_core::memory::Charge::default(),
            )
            .unwrap()
            .at(&name, number, &mut charge)
            .unwrap()
            .unwrap();
            let shukuzo_core::merkle::Entry::Main(prefix) = &declaration.entry else { panic!() };
            let storage = declaration.storage();
            let key_decl = shukuzo_core::schema::alignment::Declaration::bound(
                "key_0",
                declaration.binding(&storage.keys[0]).unwrap(),
                &mut charge,
            )
            .unwrap();
            let key_domain =
                shukuzo_core::schema::alignment::Domain::new_charged(&[key_decl], &mut charge)
                    .unwrap();
            let array = crate::relation::array(
                &datafusion::common::ScalarValue::UInt32(Some(id)),
                key_domain.field(),
            )
            .unwrap();
            let encoded_key =
                key_domain.literal(array.as_ref(), 0, None, &mut charge).unwrap().unwrap();
            let mut suffix = Vec::new();
            shukuzo_core::storage::append_reversible_key(
                declaration.hashers()[0],
                &encoded_key,
                &mut suffix,
            )
            .unwrap();
            let key = [prefix.bytes(), suffix.as_slice()].concat();
            let val_decl = shukuzo_core::schema::alignment::Declaration::bound_reserved(
                "value",
                &declaration.binding(&storage.value).unwrap(),
                &mut charge,
            )
            .unwrap();
            let val_domain =
                shukuzo_core::schema::alignment::Domain::new_charged(&[val_decl], &mut charge)
                    .unwrap();
            let val_program = shukuzo_core::decode::program::Program::declared(
                &declaration.binding(&storage.value).unwrap(),
                &val_domain.selection(),
                &mut charge,
            )
            .unwrap();
            let slice = shukuzo_test_support::slice::slice();
            let mut expected = Vec::new();
            for (block, changes) in slice.blocks.iter().zip(&slice.changes) {
                for (changed, value) in changes.get(&None).into_iter().flatten() {
                    if changed == &key {
                        let mut row = serde_json::json!({"block": block.header.number});
                        if let Some(value) = value {
                            let mut charge = shukuzo_core::memory::Charge::default();
                            let (decoder, rest) = val_program
                                .decoder(1, &mut charge)
                                .unwrap()
                                .append(value, &mut charge)
                                .unwrap();
                            assert_eq!(rest, b"", "{}", block.header.number);
                            let decoded = decoder.finish(&mut charge).unwrap();
                            let text =
                                arrow::util::display::array_value_to_string(decoded.value(), 0)
                                    .unwrap();
                            row["subnet_tao"] = serde_json::from_str(&text).unwrap();
                        }
                        expected.push(row);
                    }
                }
            }
            let last = expected.last().unwrap();
            assert_eq!(last["block"], number);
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
                .replace("8870703", &number.to_string());
            let (rows, _) = answer(&planning, &point).await;
            assert_eq!(rows, [serde_json::json!({"subnet_tao": last["subnet_tao"]}).to_string()]);
            let expected: Vec<_> = expected.iter().map(ToString::to_string).collect();
            assert_eq!(unfiltered, expected);
        }
        assert_eq!(filtered, unfiltered, "{}", heading);
        assert!(
            filtered_blocks <= unfiltered_blocks,
            "{}: {filtered_blocks} blocks decoded with dynamic filters, {unfiltered_blocks} without",
            heading
        );
    }
}

/// Every node's name and output partition count in `sql`'s physical plan.
pub(crate) async fn partitions(session: &Session, sql: &str) -> Vec<(String, usize)> {
    let plan = session
        .prepare(sql, ParamValues::List(Vec::new()), false)
        .await
        .map(|(plan, _)| plan)
        .unwrap();
    let plan = session.state().create_physical_plan(&plan).await.unwrap();
    nodes(&plan)
}

fn nodes(plan: &Arc<dyn ExecutionPlan>) -> Vec<(String, usize)> {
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

async fn scans_keep_sql_rows_and_global_limits(built: &slice::Built) {
    let head = built.store.finalized(None).unwrap().unwrap();
    let first = shukuzo_test_support::slice::slice().first.0.number + 1;
    let last = head.header().number;
    let session = Session::new(&Head::new(Arc::clone(&built.store)), head, 64 << 20).unwrap();
    let body = format!("FROM extrinsics WHERE block BETWEEN {first} AND {last}");
    let wide =
        format!("SELECT block, extrinsic, address, extensions {body} ORDER BY block, extrinsic");
    let events = format!(
        "SELECT block, event, name FROM events WHERE block BETWEEN {first} AND {last} ORDER BY block, event"
    );
    let history = format!(
        "SELECT block, value FROM changes.SubtensorModule.SubnetTAO WHERE block BETWEEN {first} AND {last} AND key_0 = 5 ORDER BY block"
    );
    let lists = format!(
        "SELECT block, array_length(value) AS size FROM changes.System.Events WHERE block BETWEEN {first} AND {last} ORDER BY block"
    );
    let mut ordered = Vec::new();
    for (sql, source) in
        [(&wide, "History"), (&events, "Events"), (&history, "History"), (&lists, "History")]
    {
        let (rows, physical) = observed(&session, sql).await;
        let plan = nodes(&physical);
        assert!(plan.contains(&(String::from(source), 1)), "{plan:?}");
        assert_ne!(rows.len(), 0);
        if sql == &wide {
            assert!(
                !plan.iter().any(|(node, _)| matches!(
                    node.as_str(),
                    "SortExec" | "SortPreservingMergeExec"
                )),
                "{plan:?}"
            );
            ordered = rows;
        }
    }
    let descending = format!(
        "SELECT block, extrinsic, address, extensions {body} ORDER BY block DESC, extrinsic DESC LIMIT 4 OFFSET 2"
    );
    let (limited, _) = answer(&session, &descending).await;
    assert_eq!(limited, ordered.into_iter().rev().skip(2).take(4).collect::<Vec<_>>());
    let short =
        format!("SELECT extrinsic FROM extrinsics WHERE block BETWEEN {} AND {last}", last - 62);
    assert!(partitions(&session, &short).await.contains(&(String::from("History"), 1)));
    let fetch = format!("SELECT extrinsic {body} LIMIT 1");
    assert!(partitions(&session, &fetch).await.contains(&(String::from("History"), 1)));
    ordered_limit_sources(&session, &body).await;
    ordered_body_projections(&session, &body).await;
    let missing = last + 1;
    let invalid = format!(
        "SELECT extrinsic FROM extrinsics WHERE block BETWEEN {first} AND {missing} LIMIT 1"
    );
    let error = session
        .prepare(&invalid, ParamValues::List(Vec::new()), false)
        .await
        .map(|_| ())
        .unwrap_err();
    assert_eq!(
        crate::error::wording(&error).to_string(),
        format!(
            "extrinsics: no history is kept at block {missing}; `shukuzo status` names the history this store keeps"
        )
    );
}

/// Aliases preserve the two coordinates for both positions and typed envelopes.
async fn ordered_body_projections(session: &Session, body: &str) {
    for (value, by_block, by_index) in
        [("", false, false), (", address", false, false), ("", true, false), ("", false, true)]
    {
        let block = if by_block { "DESC" } else { "ASC" };
        let index = if by_index { "DESC" } else { "ASC" };
        let sql = format!(
            "SELECT extrinsic AS ordinal, block AS height{value} {body} ORDER BY height {block}, ordinal {index}"
        );
        let (rows, physical) = observed(session, &sql).await;
        let plan = nodes(&physical);
        assert!(plan.contains(&(String::from("History"), 1)));
        let sorts =
            plan.iter().any(|(node, _)| matches!(node.as_str(), "SortExec" | "PartialSortExec"));
        assert_eq!(sorts, by_block || by_index, "{sql}: {plan:?}");
        assert_ordered(&rows, &[("height", by_block), ("ordinal", by_index)]);
    }
}

/// A bounded ordered read, with the source block first or not, reads one partition.
async fn ordered_limit_sources(session: &Session, body: &str) {
    for (columns, order, fetch) in [
        ("block, extrinsic", "block DESC, extrinsic DESC", 3),
        ("block AS slot, extrinsic AS ordinal", "slot DESC, ordinal DESC", 3),
        ("block, extrinsic", "extrinsic DESC, block DESC", 3),
        ("block, extrinsic", "block DESC, extrinsic DESC", 2048),
    ] {
        let sql = format!("SELECT {columns} {body} ORDER BY {order} LIMIT {fetch} OFFSET 2");
        let (rows, physical) = observed(session, &sql).await;
        assert!(nodes(&physical).contains(&(String::from("History"), 1)));
        assert_eq!(rows.len(), fetch);
    }
}

async fn dropping_body_stream_refunds_its_reservation(built: &slice::Built) {
    let head = built.store.finalized(None).unwrap().unwrap();
    let first = shukuzo_test_support::slice::slice().first.0.number + 1;
    let last = head.header().number;
    let mut session = Session::new(&Head::new(Arc::clone(&built.store)), head, 64 << 20).unwrap();
    let pool = Arc::clone(&session.state().runtime_env().memory_pool);
    let observed = Arc::new(crate::table::tests::Observations::default());
    session.state_mut().config_mut().set_extension(Arc::clone(&observed));
    let sql = format!(
        "SELECT block, extrinsic, address FROM extrinsics WHERE block BETWEEN {first} AND {last}"
    );
    let mut stream = session.stream(&sql, ParamValues::List(Vec::new())).await.unwrap();
    let batch = stream.next().await.unwrap().unwrap();
    let starts = observed.starts.load(Ordering::SeqCst);
    assert!(starts > 0);
    drop(stream);
    assert!(pool.reserved() > 0 && batch.num_rows() > 0);
    drop(batch);
    assert_eq!(pool.reserved(), 0);
    assert_eq!(observed.completions.load(Ordering::SeqCst), starts);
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

async fn extrinsic_bounds_follow_written_columns_and_occurrences(built: &slice::Built) {
    let tail = built.store.finalized(None).unwrap().unwrap();
    let session = Session::new(&Head::new(Arc::clone(&built.store)), tail, 64 << 20).unwrap();
    let control = "SELECT count(*) AS n FROM extrinsics WHERE block = 8870600 AND extrinsic = 0";
    let expected = ["{\"n\":1}"];
    assert_eq!(answer(&session, control).await.0, expected);
    let mut failures = Vec::new();
    for sql in [
        "SELECT count(*) AS n FROM extrinsics AS e(height, instant, block, a, x) WHERE e.height = 8870600 AND e.block = 0",
        "SELECT count(*) AS n FROM extrinsics a CROSS JOIN extrinsics b WHERE a.block = 8870600 AND b.block = 8870600 AND a.extrinsic = 0 AND b.extrinsic = 0",
        "SELECT count(*) AS n FROM extrinsics a CROSS JOIN (extrinsics b CROSS JOIN (SELECT 1 AS pad) k) WHERE a.block = 8870600 AND b.block = 8870600 AND a.extrinsic = 0 AND b.extrinsic = 0",
        "WITH x AS (SELECT block AS height, extrinsic FROM extrinsics) SELECT count(*) AS n FROM x WHERE height = 8870600 AND extrinsic = 0",
        "SELECT count(*) AS n FROM extrinsics e JOIN (SELECT 1 AS n) k ON e.block = 8870600 WHERE e.extrinsic = 0",
        "SELECT count(*) AS n FROM public.extrinsics WHERE public.extrinsics.block = 8870600 AND extrinsic = 0",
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

async fn correlated_fields_reach_the_engine(built: &slice::Built) {
    let tail = built.store.finalized(None).unwrap().unwrap();
    let session = Session::new(&Head::new(Arc::clone(&built.store)), tail, 64 << 20).unwrap();
    let (expected, _) = answer(
        &session,
        "SELECT count(e.value) AS n FROM calls.Timestamp.set e WHERE e.block = 8870600",
    )
    .await;
    assert_eq!(expected, ["{\"n\":1}"]);
    for sql in [
        "SELECT count((SELECT e.address)) FROM extrinsics e WHERE e.block = 8870600",
        "SELECT count((SELECT e.value)) FROM calls.Timestamp.set e WHERE e.block = 8870600",
    ] {
        let (plan, _) = session.prepare(sql, ParamValues::List(Vec::new()), false).await.unwrap();
        let error = session.state().create_physical_plan(&plan).await.unwrap_err();
        assert!(
            error.to_string().contains("does not support logical expression ScalarSubquery"),
            "{error}"
        );
    }
}

async fn history_refusals_name_the_missing_block_or_declaration(built: &slice::Built) {
    let tail = built.store.finalized(None).unwrap().unwrap();
    let session = Session::new(&Head::new(Arc::clone(&built.store)), tail, 64 << 20).unwrap();
    assert_eq!(
        answer(&session, "SELECT count(*) AS n FROM extrinsics WHERE block = 8870703").await.0,
        ["{\"n\":12}"]
    );
    let missing = |refused: &str, block: u32| {
        format!(
            "{refused}: no history is kept at block {block}; `shukuzo status` names the history this store keeps"
        )
    };
    let cases = [
        (
            "SELECT count(*) FROM extrinsics WHERE block BETWEEN 8870703 AND 8870704",
            missing("extrinsics", 8870704),
        ),
        (
            "SELECT count(*) FROM changes.NotARealPallet.DoesNotExist WHERE block = 8870600",
            "no runtime of the chain declares changes.NotARealPallet.DoesNotExist".to_owned(),
        ),
        ("SELECT count(*) FROM extrinsics WHERE block = 8870575", missing("extrinsics", 8870575)),
        (
            "SELECT count(*) FROM extrinsics e LEFT JOIN (SELECT 1 AS n) k ON e.block = 8870600 WHERE e.extrinsic = 0",
            missing("extrinsics", 1),
        ),
        (
            "WITH x AS (SELECT block, extrinsic FROM extrinsics ORDER BY block LIMIT 1) SELECT count(*) FROM x WHERE block = 8870600",
            missing("extrinsics", 1),
        ),
        (
            "SELECT count(*) FROM events WHERE block = 8870575",
            "events: no storage metadata is kept at block 8870575".to_owned(),
        ),
        (
            "SELECT count(*) FROM events WHERE block BETWEEN 8870703 AND 8870704",
            missing("events", 8870704),
        ),
    ];
    let mut failures = Vec::new();
    for (sql, expected) in cases {
        match session.prepare(sql, ParamValues::List(Vec::new()), false).await {
            Ok(_) => failures.push(format!("{sql}: unexpectedly planned")),
            Err(error) => {
                let message = crate::error::wording(&error).to_string();
                if message != expected {
                    failures.push(format!("{sql}: {message}"));
                }
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
