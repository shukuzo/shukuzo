use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use arrow::array::{AsArray as _, RecordBatch};
use frame_metadata::v15;
use futures::TryStreamExt as _;
use parity_scale_codec::Encode as _;
use shukuzo_test_utils::directory::Scratch;
use sp_core::crypto::{AccountId32, Ss58Codec as _};
use sp_runtime::generic::Preamble;
use sp_runtime::{MultiAddress, OpaqueExtrinsic};
use sp_storage::well_known_keys;

use crate::history::tests::bodies::wire::{Call, Ledger};
use crate::history::tests::{self, bodies};
use crate::session::control::StatementControl;
use crate::session::tests::Head;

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
    assert_eq!(schema.fields(), rows.schema().fields());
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
