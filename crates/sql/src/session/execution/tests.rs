use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use arrow::array::{AsArray as _, RecordBatch};
use datafusion::common::DataFusionError;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool};
use frame_metadata::v15;
use futures::TryStreamExt as _;
use parity_scale_codec::Encode as _;
use shukuzo_store::schema::output::Grant as _;
use shukuzo_test_utils::directory::Scratch;
use sp_core::crypto::{AccountId32, Ss58Codec as _};
use sp_runtime::generic::Preamble;
use sp_runtime::{MultiAddress, OpaqueExtrinsic};
use sp_storage::well_known_keys;

use crate::history::tests::bodies::wire::{Call, Ledger};
use crate::history::tests::{self, bodies};
use crate::session::Head;
use crate::session::control::StatementControl;
use crate::session::pool::Pool;

#[tokio::test]
async fn recursive_work_tables_preserve_native_answers() {
    let (_directory, store, _, _) = tests::store(0, None);
    let head = Head::new(store);
    let sql =
        "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM t WHERE n<3) SELECT * FROM t";
    let expected =
        datafusion::prelude::SessionContext::new().sql(sql).await.unwrap().collect().await.unwrap();
    let actual = head
        .session(None, 64 << 20)
        .unwrap()
        .unwrap()
        .stream(sql, Vec::new())
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let expected = arrow::compute::concat_batches(&expected[0].schema(), &expected).unwrap();
    let actual = arrow::compute::concat_batches(&expected.schema(), &actual).unwrap();
    assert_eq!(expected.num_rows(), 3);
    assert_eq!(actual, expected);
}

fn explain_text(batches: &[RecordBatch]) -> String {
    batches
        .iter()
        .flat_map(|batch| batch.column(1).as_string::<i32>().iter().flatten().map(str::to_owned))
        .collect::<Vec<_>>()
        .join("\n")
}

#[tokio::test]
async fn explain_analyze_preserves_operator_metrics() {
    let (_directory, store, _, _) = tests::store(0, None);
    let head = Head::new(store);
    let sql = "EXPLAIN ANALYZE SELECT 1";
    let expected =
        datafusion::prelude::SessionContext::new().sql(sql).await.unwrap().collect().await.unwrap();
    let session = head.session(None, 64 << 20).unwrap().unwrap();
    let (plan, _statement) = session.prepare(sql, Vec::new(), false).await.unwrap();
    let actual = datafusion::dataframe::DataFrame::new(session.state().clone(), plan)
        .collect()
        .await
        .unwrap();
    for (name, text) in [("DataFusion", explain_text(&expected)), ("SQL", explain_text(&actual))] {
        assert!(text.contains("ProjectionExec"), "{name}: {text}");
        assert!(text.contains("output_rows=1"), "{name}: {text}");
        assert!(text.contains("elapsed_compute="), "{name}: {text}");
    }
}

#[test]
fn a_refusal_says_what_holds_the_statement_and_which_reader_asked() {
    let pool: Arc<dyn MemoryPool> = Arc::new(Pool::new(64 << 20));
    let first = MemoryConsumer::new("history input").register(&pool);
    first.try_grow(21 << 20).unwrap();
    let second = MemoryConsumer::new("history input").register(&pool);
    second.try_grow(21 << 20).unwrap();
    let output = MemoryConsumer::new("state output").register(&pool);
    output.try_grow(20 << 20).unwrap();
    let refusal = output.try_grow(4 << 20).unwrap_err();
    assert_eq!(
        crate::error::wording(&refusal).to_string(),
        "the statement held 65011712 of the 67108864 bytes a statement holds, 44040192 of them in \
         history input, when state output asked for 4194304 more. Read fewer blocks or fewer \
         columns."
    );
    let decode = crate::error::external("runtime call decode")(refusal);
    let shared = DataFusionError::Shared(Arc::new(decode)).context("Core.version at block 1");
    let control = StatementControl::new(Arc::clone(&pool));
    let started = tokio::time::Instant::now().into_std();
    let error = crate::session::pool::refusal(shared, &control, started);
    let text = crate::error::wording(&error).to_string();
    assert!(
        text.starts_with(
            "Core.version at block 1: runtime call decode: the statement held 65011712"
        ),
        "{text}"
    );
    assert!(output.try_grow(usize::MAX).is_err());
    assert_eq!(pool.reserved(), 62 << 20);

    drop((first, second));
    let rows = MemoryConsumer::new("RecursiveQuery").register(&pool);
    let keys = MemoryConsumer::new("RecursiveQueryHashTable").register(&pool);
    rows.try_grow(18 << 20).unwrap();
    keys.try_grow(19 << 20).unwrap();
    let refusal = output.try_grow(8 << 20).unwrap_err();
    assert!(refusal.to_string().contains("38797312 of them in WITH RECURSIVE"), "{refusal}");
}

#[tokio::test]
async fn a_series_limit_keeps_its_reason_after_a_recovered_pool_denial() {
    let (_directory, store, _, _) = tests::store(0, None);
    let head = Head::new(store);
    let limit = 64 << 20;
    for denied in [false, true] {
        let session = head.session(None, limit).unwrap().unwrap();
        if denied {
            let aggregate = MemoryConsumer::new("PartialHashAggregateStream")
                .register(session.control().pool());
            assert!(aggregate.try_grow(limit + 1).is_err());
        }
        let error = match session.stream("SELECT range(0, 2147483648)", Vec::new()).await {
            Ok(mut rows) => rows.try_next().await.unwrap_err(),
            Err(error) => error,
        };
        let status = tonic::Status::from(crate::error::wording(&error));
        assert_eq!(status.code(), tonic::Code::ResourceExhausted);
        assert_eq!(status.message(), "series result exceeds Arrow list limits");
    }
}

#[test]
fn reserved_settle_records_over_limit_growth_and_refuses_next_admission() {
    let pool: Arc<dyn MemoryPool> = Arc::new(Pool::new(1024));
    let mut reserved = crate::table::Reserved::new(MemoryConsumer::new("output").register(&pool));
    reserved.admit(768).unwrap();
    assert_eq!(pool.reserved(), 768);

    // Arrow settles an already-reallocated buffer above the pool limit.
    reserved.settle(1280);
    assert_eq!(reserved.held(), 1280);
    assert_eq!(pool.reserved(), 1280);

    // Next fallible admission refuses in words with the recorded total.
    let next = MemoryConsumer::new("reader").register(&pool);
    let refusal = next.try_grow(1).unwrap_err();
    assert_eq!(
        crate::error::wording(&refusal).to_string(),
        "the statement held 1280 of the 1024 bytes a statement holds, 1280 of them in output, \
         when reader asked for 1 more. Read fewer blocks or fewer columns."
    );

    // Partial shrink while still over limit succeeds and keeps pool exact.
    reserved.settle(1100);
    assert_eq!(reserved.held(), 1100);
    assert_eq!(pool.reserved(), 1100);
    assert!(next.try_grow(1).is_err());

    // Dropping releases the full recorded reservation.
    drop(reserved);
    assert_eq!(pool.reserved(), 0);
    next.try_grow(512).unwrap();
    assert_eq!(pool.reserved(), 512);
    drop(next);
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn statement_control_counts_actual_reads_and_resets_per_statement() {
    let (_directory, store, proven, _) = tests::store(3, None);
    let first = proven.blocks()[0].header().number;
    let head = Head::new(store);

    let numbers_only = head.session(None, 64 << 20).unwrap().unwrap();
    let numbers_control = Arc::clone(numbers_only.control());
    let _ = numbers_only
        .stream(&format!("SELECT block FROM blocks WHERE block >= {first}"), Vec::new())
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(numbers_control.blocks_read(), 0);
    assert_eq!(numbers_control.bytes_fetched(), 0);

    let with_headers = head.session(None, 64 << 20).unwrap().unwrap();
    let headers_control = Arc::clone(with_headers.control());
    let _ = with_headers
        .stream(&format!("SELECT block, hash FROM blocks WHERE block >= {first}"), Vec::new())
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(headers_control.blocks_read(), u64::try_from(proven.blocks().len()).unwrap());

    let fresh = head.session(None, 64 << 20).unwrap().unwrap();
    let fresh_control = Arc::clone(fresh.control());
    let _ = fresh
        .stream(&format!("SELECT block FROM blocks WHERE block >= {first} LIMIT 1"), Vec::new())
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(fresh_control.blocks_read(), 0);
    assert_eq!(fresh_control.bytes_fetched(), 0);
}

#[tokio::test]
async fn sort_refusals_keep_the_denied_growth_before_and_after_buffering() {
    let (_directory, store, _, _) = tests::store(0, None);
    let head = Head::new(store);
    // Each batch of 8192 integers reserves the input buffer and its sorted copy.
    let sql = "SELECT n FROM generate_series(1, 16384) AS t(n) ORDER BY n DESC";
    for (limit, held) in [(65_536_usize, 0_usize), (196_608, 131_072)] {
        let session = head.session(None, limit).unwrap().unwrap();
        let mut rows = session.stream(sql, Vec::new()).await.unwrap();
        let error = rows.try_next().await.unwrap_err();
        let text = crate::error::wording(&error).to_string();
        let Some((reason, progress)) = text.split_once(", after ") else { panic!("{text}") };
        let facts = format!(
            "the statement held {held} of the {limit} bytes a statement holds, {held} of them in "
        );
        assert!(reason.starts_with(&facts), "{text}");
        assert!(reason.ends_with("when ORDER BY asked for 131072 more"), "{text}");
        let (elapsed, reads) = progress.split_once(" ms, ").unwrap();
        let _ = elapsed.parse::<u128>().unwrap();
        assert_eq!(reads, "0 blocks read and 0 bytes fetched. Add LIMIT, or select fewer columns.");
    }
}

#[tokio::test]
async fn explain_plans_the_child_without_reading_it() {
    let (_directory, store) = tests::genesis_store(1);
    let head = Head::new(store);
    let sql =
        "EXPLAIN SELECT a.hash FROM blocks a JOIN blocks b ON a.hash = b.hash ORDER BY a.hash";
    let schema =
        head.session(None, 64 << 20).unwrap().unwrap().schema(sql, Vec::new()).await.unwrap();
    let session = head.session(None, 64 << 20).unwrap().unwrap();
    let control = Arc::clone(session.control());
    let rows = session.stream(sql, Vec::new()).await.unwrap();
    assert_eq!(schema.fields().fields(), rows.schema().fields());
    let batches = rows.try_collect::<Vec<_>>().await.unwrap();
    let text = explain_text(&batches);
    assert!(text.contains("left input to build the JOIN"), "{text}");
    assert!(text.contains("all input for ORDER BY"), "{text}");
    assert!(!text.contains("Exec") && !text.contains("bytes"), "{text}");
    assert_eq!((control.blocks_read(), control.bytes_fetched()), (0, 0));
}

fn signed_extrinsic(who: &AccountId32, amount: u64) -> OpaqueExtrinsic {
    let mut bytes = Preamble::<MultiAddress<AccountId32, u32>, [u8; 64], ()>::Signed(
        MultiAddress::Id(who.clone()),
        [9; 64],
        (),
    )
    .encode();
    bytes.extend(Call::Ledger(Ledger::Store(amount)).encode());
    OpaqueExtrinsic::from_bytes(&bytes.encode()).unwrap()
}

fn closed_reads_fixture() -> (Scratch, Vec<u8>, AccountId32) {
    let storage = ["First", "Second"]
        .into_iter()
        .map(|name| v15::StorageEntryMetadata {
            name,
            modifier: v15::StorageEntryModifier::Optional,
            ty: v15::StorageEntryType::Map {
                hashers: vec![v15::StorageHasher::Identity],
                key: scale_info::meta_type::<AccountId32>(),
                value: scale_info::meta_type::<u32>(),
            },
            default: Vec::new(),
            docs: Vec::new(),
        })
        .collect();
    let code = shukuzo_test_support::runtime::metadata_code(
        1,
        1,
        bodies::metadata(scale_info::meta_type::<MultiAddress<AccountId32, u32>>(), storage).into(),
    );
    let first_prefix = frame_decode::storage::encode_storage_key_prefix("Storage", "First");
    let second_prefix = frame_decode::storage::encode_storage_key_prefix("Storage", "Second");
    let alice = AccountId32::new([3; 32]);
    let bob = AccountId32::new([5; 32]);
    let base = BTreeMap::from([
        (Vec::from(well_known_keys::CODE), code),
        (
            [second_prefix.as_slice(), <[u8; 32]>::from(bob.clone()).as_slice()].concat(),
            1_u32.encode(),
        ),
    ]);
    let state_4093 = base.clone();
    let mut state_4094 = base.clone();
    let mut state_4095 = base;
    for id in 0_u8..6 {
        let key = [first_prefix.as_slice(), &[id; 32]].concat();
        let _ = state_4094.insert(key.clone(), u32::from(id).encode());
        let _ = state_4095.insert(key, (u32::from(id) + 100).encode());
    }
    let (directory, store, _, document) = tests::closed(
        vec![state_4093, state_4094, state_4095],
        [
            Vec::new(),
            vec![
                signed_extrinsic(&alice, 1),
                signed_extrinsic(&alice, 2),
                signed_extrinsic(&alice, 3),
            ],
            vec![signed_extrinsic(&bob, 4)],
        ],
        Some(42),
        &[],
    );
    assert!(shukuzo_store::testing::close_gap_blocks(&store, 4092..=4095).unwrap());
    drop(store);
    (directory, document, alice)
}

async fn run_cold(
    directory: &Path,
    document: &[u8],
    sql: &str,
    batch_size: usize,
) -> (usize, Arc<StatementControl>) {
    let store = tests::reopen_uncached(directory, document);
    let head = Head::new(store);
    let mut session = head.session(None, 64 << 20).unwrap().unwrap();
    *session.state_mut().config_mut() =
        session.state().config().clone().with_batch_size(batch_size);
    let control = Arc::clone(session.control());
    let batches =
        session.stream(sql, Vec::new()).await.unwrap().try_collect::<Vec<_>>().await.unwrap();
    let rows = batches.iter().map(RecordBatch::num_rows).sum();
    (rows, control)
}

#[tokio::test]
async fn statement_control_counts_closed_block_and_indexed_bytes() {
    let (directory, document, alice) = closed_reads_fixture();
    let (rows, headers_only) = run_cold(
        directory.path(),
        &document,
        "SELECT block, hash FROM blocks WHERE block >= 4093 ORDER BY block",
        64,
    )
    .await;
    assert_eq!(rows, 3);
    assert_eq!(headers_only.blocks_read(), 3);
    assert!(headers_only.bytes_fetched() > 0);

    let (rows, with_bodies) = run_cold(
        directory.path(),
        &document,
        "SELECT b.block, b.hash, e.address FROM blocks b LEFT JOIN extrinsics e USING (block) WHERE b.block >= 4093 ORDER BY b.block, e.extrinsic",
        64,
    )
    .await;
    assert_eq!(rows, 5);
    assert_eq!(with_bodies.blocks_read(), 3);
    assert!(with_bodies.bytes_fetched() > headers_only.bytes_fetched());

    let alice_ss58 = alice.to_ss58check_with_version(42_u16.into());
    let (rows, postings_only) = run_cold(
        directory.path(),
        &document,
        &format!(
            "SELECT block, pallet, name FROM keys(from_ss58('{alice_ss58}')) WHERE block BETWEEN 4094 AND 4095 ORDER BY block, pallet, name, key"
        ),
        64,
    )
    .await;
    assert_eq!(rows, 1);
    assert_eq!(postings_only.blocks_read(), 0);
    assert!(postings_only.bytes_fetched() > 0);

    let (rows, indexed_whole) = run_cold(
        directory.path(),
        &document,
        &format!(
            "SELECT address FROM extrinsics WHERE block BETWEEN 4093 AND 4095 AND address.\"Id\" = '{alice_ss58}' ORDER BY block, extrinsic"
        ),
        64,
    )
    .await;
    assert_eq!(rows, 3);
    assert_eq!(indexed_whole.blocks_read(), 1);
    assert!(indexed_whole.bytes_fetched() > postings_only.bytes_fetched());
}

#[tokio::test]
async fn statement_control_deduplicates_split_blocks_across_deliveries() {
    let (directory, document, alice) = closed_reads_fixture();
    let alice_ss58 = alice.to_ss58check_with_version(42_u16.into());

    let (rows, indexed_sliced) = run_cold(
        directory.path(),
        &document,
        &format!(
            "SELECT address FROM extrinsics WHERE block BETWEEN 4093 AND 4095 AND address.\"Id\" = '{alice_ss58}' ORDER BY block, extrinsic"
        ),
        2,
    )
    .await;
    assert_eq!(rows, 3);
    assert_eq!(indexed_sliced.blocks_read(), 1);
    assert!(indexed_sliced.bytes_fetched() > 0);

    let (rows, point_multi) = run_cold(
        directory.path(),
        &document,
        "SELECT key_0, value FROM Ledger.First VERSION AS OF 4094",
        2,
    )
    .await;
    assert_eq!(rows, 6);
    assert_eq!(point_multi.blocks_read(), 1);
    assert!(point_multi.bytes_fetched() > 0);

    let (rows, changes_multi) = run_cold(
        directory.path(),
        &document,
        "SELECT key_0, value FROM changes.Ledger.First WHERE block = 4094 ORDER BY key_0",
        2,
    )
    .await;
    assert_eq!(rows, 6);
    assert_eq!(changes_multi.blocks_read(), 1);
    assert!(changes_multi.bytes_fetched() > 0);
}
