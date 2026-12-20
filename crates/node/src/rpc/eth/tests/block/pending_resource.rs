use core::fmt::Write as _;
use std::sync::Arc;

use frame_metadata::v14::{PalletConstantMetadata, PalletMetadata};
use jsonrpsee::{Extensions, RpcModule};
use parity_scale_codec::Encode as _;
use sc_transaction_pool_api::TransactionPool as _;
use serde_json::{Value, json};
use shukuzo_test_support::runtime;
use sp_core::H256;
use sp_inherents::InherentData;
use sp_runtime::transaction_validity::{TransactionSource, TransactionValidity, ValidTransaction};
use sp_runtime::{ApplyExtrinsicResult, ExtrinsicInclusionMode, OpaqueExtrinsic};

use crate::rpc::concurrency::Connection;
use crate::rpc::eth::block::format::Transactions;
use crate::rpc::eth::simulation::Simulation;
use crate::rpc::eth::tests::{self, Native};

const SLOT_MILLIS: u64 = 6_000;
const FIRST: u64 = 18_000;
const SECOND: u64 = 24_000;
const UNROUNDED: u64 = 19_111;
const WALL: u64 = UNROUNDED - SLOT_MILLIS;

#[tokio::test]
async fn a_canceled_pending_block_waiter_does_not_own_the_replaced_publication() {
    let node = tests::native(false);
    let simulation = node.simulation();
    let best = import_parent(&node, &simulation, 6_000).await;
    let old = Arc::downgrade(&node.remote.local_pool.snapshot());
    let _permit_guard = simulation.serving.try_acquire().unwrap();
    let mut extensions = Extensions::new();
    let _ = extensions.insert(Connection::new(Arc::clone(&simulation.serving), 1));
    let mut waiting = Box::pin(crate::rpc::eth::block::format::speculative(
        &simulation,
        &extensions,
        Transactions::Hashes,
    ));
    assert!(futures::poll!(waiting.as_mut()).is_pending());

    let transaction = shukuzo_test_support::generated::development::extrinsic(37);
    let hash = simulation.pool.hash_of(&transaction);
    assert_eq!(
        simulation.pool.submit_one(best, TransactionSource::Local, transaction).await.unwrap(),
        hash,
    );
    assert_eq!(simulation.pool.status().ready, 1);
    let owners_while_waiting = old.strong_count();
    drop(waiting);
    assert!(old.upgrade().is_none());
    assert_eq!(owners_while_waiting, 0);
}

#[tokio::test]
async fn a_pending_call_waiting_for_the_pool_view_holds_only_its_connection_slot() {
    let node = tests::native(false);
    let simulation = node.simulation();
    let _ = tests::read::import(&node, runtime_code());
    let mut rpc = pending_module(&simulation, || WALL);
    let connection = Connection::new(Arc::clone(&node.pool), 1);
    let _ = rpc.extensions_mut().insert(connection.clone());
    let mut waiting = Box::pin(pending_balance(&rpc));
    assert!(futures::poll!(waiting.as_mut()).is_pending());
    assert_eq!(connection.calls().available_permits(), 0);
    assert_eq!(node.pool.available_permits(), 1);
}

#[tokio::test]
async fn a_paused_connection_yields_the_pending_prefix_to_another_connection() {
    let node = tests::native(false);
    let simulation = node.simulation();
    let best = import_parent(&node, &simulation, 6_000).await;
    let transaction = shukuzo_test_support::generated::development::extrinsic(37);
    let _ = simulation.pool.submit_one(best, TransactionSource::Local, transaction).await.unwrap();
    let _ = simulation.pool.ready_for_block(&best, None).await.unwrap();
    let (pause, watch) = tokio::sync::watch::channel(false);
    let mut first = pending_module(&simulation, || WALL);
    let connection = Connection::new(Arc::clone(&node.pool), 1).with_pause(Some(watch));
    let _ = first.extensions_mut().insert(connection);
    let mut second = pending_module(&simulation, || WALL);
    let _ = second.extensions_mut().insert(Connection::new(Arc::clone(&node.pool), 1));

    let held = node.pool.try_acquire().unwrap();
    let mut waiting = Box::pin(pending_balance(&first));
    assert!(futures::poll!(waiting.as_mut()).is_pending());
    pause.send(true).unwrap();
    assert!(futures::poll!(waiting.as_mut()).is_pending());
    let mut other = Box::pin(pending_balance(&second));
    assert!(futures::poll!(other.as_mut()).is_pending());
    drop(held);
    assert_eq!(node.pool.available_permits(), 0);
    assert_eq!(other.await, "0x12");
    pause.send(false).unwrap();
    assert_eq!(waiting.await, "0x12");
    assert_eq!(node.memo.executions(), 1);
}

#[tokio::test]
async fn a_pending_prefix_waiter_leaves_the_other_serving_permit_free() {
    let node = tests::native(false);
    let simulation = node.simulation();
    let best = import_parent(&node, &simulation, 6_000).await;
    let transaction = shukuzo_test_support::generated::development::extrinsic(37);
    let _ = simulation.pool.submit_one(best, TransactionSource::Local, transaction).await.unwrap();
    let _ = simulation.pool.ready_for_block(&best, None).await.unwrap();
    let mut rpc = pending_module(&simulation, || WALL);
    let connection = Connection::new(Arc::clone(&node.pool), 2);
    let _ = rpc.extensions_mut().insert(connection.clone());

    // Hold the constructor at pool admission until both calls have taken their slots.
    node.pool.add_permits(1);
    let held = node.pool.try_acquire_many(2).unwrap();
    let mut first = Box::pin(pending_balance(&rpc));
    let mut second = Box::pin(pending_balance(&rpc));
    assert!(futures::poll!(first.as_mut()).is_pending());
    assert!(futures::poll!(second.as_mut()).is_pending());
    assert_eq!(connection.calls().available_permits(), 0);
    drop(held);
    assert_eq!(node.pool.available_permits(), 1);
    assert_eq!(first.await, "0x12");
    assert_eq!(second.await, "0x12");
    assert_eq!(node.memo.executions(), 1);
}

#[tokio::test]
async fn a_failed_pending_prefix_is_built_again_by_the_next_call() {
    let node = tests::native(false);
    let simulation = node.simulation();
    let _ = import_parent(&node, &simulation, 6_000).await;
    // The fixture traps when asked for inherents beyond its last slot.
    let rpc = pending_module(&simulation, || SECOND);
    for attempts in 1..=2 {
        let params = json!([sp_core::H160::zero(), "pending"]);
        let response = tests::response(&rpc, "eth_getBalance", params).await;
        assert_eq!(response["error"]["code"], -32603);
        assert_eq!(node.memo.executions(), attempts);
    }
}

#[tokio::test]
async fn pending_requests_reuse_the_prefix_until_the_slot_ready_view_or_parent_changes() {
    let node = tests::native(false);
    let simulation = node.simulation();
    let best = import_parent(&node, &simulation, 6_000).await;
    let within = pending_module(&simulation, || WALL);
    let later_in_slot = pending_module(&simulation, || 17_999);
    let next_slot = pending_module(&simulation, || 18_000);

    let first = pending_balance(&within).await;
    let second = pending_balance(&later_in_slot).await;
    assert_eq!(first, "0x12");
    assert_eq!(second, first);
    assert_eq!(node.memo.executions(), 1);

    assert_eq!(pending_balance(&next_slot).await, "0x18");
    assert_eq!(node.memo.executions(), 2);

    let transaction = shukuzo_test_support::generated::development::extrinsic(37);
    let hash = simulation.pool.hash_of(&transaction);
    assert_eq!(
        simulation.pool.submit_one(best, TransactionSource::Local, transaction).await.unwrap(),
        hash,
    );
    assert_eq!(pending_balance(&next_slot).await, "0x18");
    assert_eq!(node.memo.executions(), 3);

    let new_best = import_parent(&node, &simulation, 12_000).await;
    assert_ne!(new_best, best);
    assert_eq!(pending_balance(&next_slot).await, "0x18");
    assert_eq!(node.memo.executions(), 4);
}

#[tokio::test]
async fn pending_transaction_count_includes_ready_native_extrinsics() {
    let node = tests::native(false);
    let simulation = node.simulation();
    let best = import_parent(&node, &simulation, 6_000).await;
    let rpc = pending_module(&simulation, || WALL);
    let transaction = shukuzo_test_support::generated::development::extrinsic(37);
    let hash = simulation.pool.hash_of(&transaction);
    assert_eq!(
        simulation.pool.submit_one(best, TransactionSource::Local, transaction).await.unwrap(),
        hash,
    );
    assert_eq!(simulation.pool.status().ready, 1);

    let pending = tests::result(&rpc, "eth_getBlockByNumber", json!(["pending", true])).await;
    assert_eq!(pending["transactions"], json!([]));
    assert_eq!(
        tests::result(&rpc, "eth_getBlockTransactionCountByNumber", json!(["pending"])).await,
        "0x1",
    );
}

#[tokio::test]
async fn pending_requests_keep_the_original_timestamp_when_slot_start_is_too_early() {
    let node = tests::native(false);
    let simulation = node.simulation();
    let _ = import_parent(&node, &simulation, 15_500).await;
    let rpc = pending_module(&simulation, || WALL);

    assert_eq!(pending_balance(&rpc).await, "0x13");
    assert_eq!(pending_balance(&rpc).await, "0x13");
    assert_eq!(node.memo.executions(), 2);
}

fn pending_module(simulation: &Simulation, timestamp: fn() -> u64) -> RpcModule<()> {
    let simulation = Arc::new(Simulation {
        calls: simulation.calls.clone(),
        pool: Arc::clone(&simulation.pool),
        serving: Arc::clone(&simulation.serving),
        input: Arc::clone(&simulation.input),
        shield: Arc::clone(&simulation.shield),
        timestamp,
    });
    let mut module = crate::rpc::eth::read::module(Arc::clone(&simulation)).unwrap();
    module
        .merge(crate::rpc::eth::read::stored(simulation, crate::rpc::tests::clock).unwrap())
        .unwrap();
    module
}

async fn pending_balance(rpc: &RpcModule<()>) -> Value {
    tests::result(rpc, "eth_getBalance", json!([sp_core::H160::zero(), "pending"])).await
}

async fn import_parent(node: &Native, _simulation: &Simulation, timestamp: u64) -> H256 {
    let mut key = sp_core::hashing::twox_128(b"Timestamp").to_vec();
    key.extend(sp_core::hashing::twox_128(b"Now"));
    let best = tests::read::import_storage(
        node,
        vec![
            (sp_core::storage::well_known_keys::CODE.to_vec(), Some(runtime_code())),
            (key, Some(timestamp.encode())),
        ],
    )
    .hash();
    node.maintain_best(best).await;
    best
}

fn runtime_code() -> Vec<u8> {
    let mut data = runtime::Segment::default();
    let functions = data.exports(&fixed_exports());
    let validity = data.put(&ApplyExtrinsicResult::Ok(Ok(())).encode());
    let value = data.put(&[1]);
    let offset = timestamp_offset();
    let mut inherents = String::new();
    let mut apply = String::new();
    let mut current = String::new();
    for (time, marker) in [(FIRST, 0xE1_u8), (SECOND, 0xE2), (UNROUNDED, 0xE3)] {
        let inherent = OpaqueExtrinsic::from_bytes(&[4, marker]).unwrap();
        let encoded = data.put(&vec![inherent].encode());
        let key = data.put(&[marker]);
        let balance =
            data.put(&(sp_core::U256::from(time / 1_000), sp_core::U256::zero()).encode());
        write!(
            inherents,
            "(if (i64.eq (i64.load offset={offset} (local.get $input))
            (i64.const {time})) (then (return (i64.const {encoded}))))"
        )
        .unwrap();
        write!(
            apply,
            "(if (i32.eq (i32.load8_u offset=1 (local.get $input))
            (i32.const {marker})) (then (call $set (i64.const {key}) (i64.const {value}))))"
        )
        .unwrap();
        write!(
            current,
            "(if (call $exists (i64.const {key}))
            (then (return (i64.const {balance}))))"
        )
        .unwrap();
    }
    data.module(
        r#"(import "env" "ext_storage_set_version_1" (func $set (param i64 i64)))
        (import "env" "ext_storage_exists_version_1" (func $exists (param i64) (result i32)))"#,
        &format!(
            r#"{functions}
        (func (export "BlockBuilder_inherent_extrinsics") (param $input i32) (param i32) (result i64)
            {inherents} unreachable)
        (func (export "BlockBuilder_apply_extrinsic") (param $input i32) (param i32) (result i64)
            {apply} i64.const {validity})
        (func (export "EthereumRuntimeRPCApi_account_basic") (param i32 i32) (result i64)
            {current} unreachable)"#
        ),
    )
}

fn timestamp_offset() -> usize {
    let mut inherent = InherentData::new();
    let slot = sp_consensus_babe::Slot::from(FIRST / SLOT_MILLIS);
    inherent.put_data(sp_consensus_aura::inherents::INHERENT_IDENTIFIER, &slot).unwrap();
    let key =
        stp_shield::ShieldEncKey::try_from(vec![0; stp_shield::MLKEM768_ENC_KEY_LEN]).unwrap();
    inherent.put_data(stp_shield::INHERENT_IDENTIFIER, &Some(key)).unwrap();
    inherent.put_data(sp_timestamp::INHERENT_IDENTIFIER, &FIRST).unwrap();
    let ident = sp_timestamp::INHERENT_IDENTIFIER;
    let encoded = inherent.encode();
    let start = encoded.windows(ident.len()).position(|bytes| bytes == ident).unwrap();
    start + ident.len() + parity_scale_codec::Compact(8_u32).encode().len()
}

fn fixed_exports() -> [(&'static str, Vec<u8>); 7] {
    let metadata = runtime::pallets_metadata(vec![PalletMetadata {
        name: "Timestamp",
        storage: None,
        calls: None,
        event: None,
        constants: vec![PalletConstantMetadata {
            name: "MinimumPeriod",
            ty: scale_info::meta_type::<u64>(),
            value: (SLOT_MILLIS / 2).encode(),
            docs: Vec::new(),
        }],
        error: None,
        index: 1,
    }]);
    [
        (
            "Core_version",
            runtime::version(
                "ethereum",
                11,
                1,
                &[
                    ("Core", 5),
                    ("Metadata", 1),
                    ("AuraApi", 1),
                    ("EthereumRuntimeRPCApi", 6),
                    ("TaggedTransactionQueue", 3),
                ],
            )
            .encode(),
        ),
        ("Metadata_metadata", metadata.encode().encode()),
        ("AuraApi_slot_duration", SLOT_MILLIS.encode()),
        ("Core_initialize_block", ExtrinsicInclusionMode::AllExtrinsics.encode()),
        (
            "EthereumRuntimeRPCApi_pending_block",
            (Some(tests::block::number::populated(11, 0)), Some(Vec::<()>::new())).encode(),
        ),
        ("EthereumRuntimeRPCApi_gas_price", sp_core::U256::from(100).encode()),
        (
            "TaggedTransactionQueue_validate_transaction",
            TransactionValidity::Ok(ValidTransaction {
                provides: vec![vec![37]],
                ..ValidTransaction::default()
            })
            .encode(),
        ),
    ]
}
