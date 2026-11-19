use crate::rpc::concurrency::Connection;
use crate::rpc::eth::block::format::{Transactions, speculative};
use crate::rpc::eth::simulation::Simulation;
use crate::rpc::eth::tests::block::number::populated;
use crate::rpc::eth::tests::read::import_storage;
use crate::rpc::eth::tests::{Native, native, result};
use core::fmt::Write as _;
use core::sync::atomic::Ordering;
use frame_metadata::v14::{PalletConstantMetadata, PalletMetadata};
use jsonrpsee::{Extensions, RpcModule};
use parity_scale_codec::Encode as _;
use sc_transaction_pool_api::{ChainEvent, MaintainedTransactionPool as _, TransactionPool as _};
use serde_json::{Value, json};
use shukuzo_test_support::runtime;
use sp_core::hashing::twox_128;
use sp_core::storage::well_known_keys::CODE;
use sp_core::{H160, H256, U256};
use sp_inherents::InherentData;
use sp_runtime::transaction_validity::{TransactionSource, TransactionValidity, ValidTransaction};
use sp_runtime::{ApplyExtrinsicResult, ExtrinsicInclusionMode, OpaqueExtrinsic};
use std::sync::Arc;

const SLOT_MILLIS: u64 = 6_000;
const FIRST: u64 = 18_000;
const SECOND: u64 = 24_000;
const UNROUNDED: u64 = 19_111;
const WALL: u64 = UNROUNDED - SLOT_MILLIS;

#[tokio::test]
async fn a_canceled_pending_block_waiter_does_not_own_the_replaced_publication() {
    let node = native(false);
    let simulation = simulation(&node);
    let best = import_parent(&node, &simulation, 6_000).await;
    let old = Arc::downgrade(&simulation.pool.snapshot());
    let _permit_guard = simulation.serving.try_acquire().unwrap();
    let mut extensions = Extensions::new();
    let _ = extensions.insert(Connection::new(Arc::clone(&simulation.serving), 1));
    let mut waiting = Box::pin(speculative(&simulation, &extensions, Transactions::Hashes));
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
async fn pending_requests_reuse_the_prefix_until_the_slot_ready_view_or_parent_changes() {
    let node = native(false);
    let simulation = simulation(&node);
    let best = import_parent(&node, &simulation, 6_000).await;
    let within = pending_module(&simulation, || WALL);
    let later_in_slot = pending_module(&simulation, || 17_999);
    let next_slot = pending_module(&simulation, || 18_000);

    let first = pending_balance(&within).await;
    let second = pending_balance(&later_in_slot).await;
    assert_eq!(first, "0x12");
    assert_eq!(second, first);
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 1);

    assert_eq!(pending_balance(&next_slot).await, "0x18");
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 2);

    let transaction = shukuzo_test_support::generated::development::extrinsic(37);
    let hash = simulation.pool.hash_of(&transaction);
    assert_eq!(
        simulation.pool.submit_one(best, TransactionSource::Local, transaction).await.unwrap(),
        hash,
    );
    assert_eq!(pending_balance(&next_slot).await, "0x18");
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 3);

    let new_best = import_parent(&node, &simulation, 12_000).await;
    assert_ne!(new_best, best);
    assert_eq!(pending_balance(&next_slot).await, "0x18");
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 4);
}

#[tokio::test]
async fn pending_transaction_count_includes_ready_native_extrinsics() {
    let node = native(false);
    let simulation = simulation(&node);
    let best = import_parent(&node, &simulation, 6_000).await;
    let rpc = pending_module(&simulation, || WALL);
    let transaction = shukuzo_test_support::generated::development::extrinsic(37);
    let hash = simulation.pool.hash_of(&transaction);
    assert_eq!(
        simulation.pool.submit_one(best, TransactionSource::Local, transaction).await.unwrap(),
        hash,
    );
    assert_eq!(simulation.pool.status().ready, 1);

    let pending = result(&rpc, "eth_getBlockByNumber", json!(["pending", true])).await;
    assert_eq!(pending["transactions"], json!([]));
    assert_eq!(
        result(&rpc, "eth_getBlockTransactionCountByNumber", json!(["pending"])).await,
        "0x1",
    );
}

#[tokio::test]
async fn pending_requests_keep_the_original_timestamp_when_slot_start_is_too_early() {
    let node = native(false);
    let simulation = simulation(&node);
    let _ = import_parent(&node, &simulation, 15_500).await;
    let rpc = pending_module(&simulation, || WALL);

    assert_eq!(pending_balance(&rpc).await, "0x13");
    assert_eq!(pending_balance(&rpc).await, "0x13");
    assert_eq!(node.memo.executions().load(Ordering::Relaxed), 2);
}

fn simulation(node: &Native) -> Arc<Simulation> {
    crate::rpc::tests::simulation(
        node.calls(),
        Arc::clone(&node.pool),
        crate::rpc::server::input().unwrap(),
    )
}

fn pending_module(simulation: &Simulation, timestamp: fn() -> u64) -> RpcModule<()> {
    crate::rpc::eth::read::module(
        Arc::new(Simulation {
            calls: simulation.calls.clone(),
            pool: Arc::clone(&simulation.pool),
            serving: Arc::clone(&simulation.serving),
            input: Arc::clone(&simulation.input),
            timestamp,
        }),
        crate::rpc::tests::clock,
    )
    .unwrap()
}

async fn pending_balance(rpc: &RpcModule<()>) -> Value {
    result(rpc, "eth_getBalance", json!([H160::zero(), "pending"])).await
}

async fn import_parent(node: &Native, simulation: &Simulation, timestamp: u64) -> H256 {
    let mut key = twox_128(b"Timestamp").to_vec();
    key.extend(twox_128(b"Now"));
    let best = import_storage(
        node,
        vec![(CODE.to_vec(), Some(runtime_code())), (key, Some(timestamp.encode()))],
    )
    .hash();
    simulation.pool.maintain(ChainEvent::NewBestBlock { hash: best, tree_route: None }).await;
    best
}

fn runtime_code() -> Vec<u8> {
    let mut data = Vec::new();
    let mut put = |bytes: &[u8]| {
        let packed =
            (u64::try_from(bytes.len()).unwrap() << 32) | u64::try_from(data.len()).unwrap();
        data.extend_from_slice(bytes);
        packed
    };
    let mut functions = String::new();
    for (method, bytes) in fixed_exports() {
        let packed = put(&bytes);
        write!(
            functions,
            r#"(func (export "{method}") (param i32 i32) (result i64) i64.const {packed})"#
        )
        .unwrap();
    }
    let validity = put(&ApplyExtrinsicResult::Ok(Ok(())).encode());
    let value = put(&[1]);
    let offset = timestamp_offset();
    let mut inherents = String::new();
    let mut apply = String::new();
    let mut current = String::new();
    for (time, marker) in [(FIRST, 0xE1_u8), (SECOND, 0xE2), (UNROUNDED, 0xE3)] {
        let inherent = OpaqueExtrinsic::from_bytes(&[4, marker]).unwrap();
        let encoded = put(&vec![inherent].encode());
        let key = put(&[marker]);
        let balance = put(&(U256::from(time / 1_000), U256::zero()).encode());
        write!(
            inherents,
            r#"(if (i64.eq (i64.load offset={offset} (local.get $input))
            (i64.const {time})) (then (return (i64.const {encoded}))))"#
        )
        .unwrap();
        write!(
            apply,
            r#"(if (i32.eq (i32.load8_u offset=1 (local.get $input))
            (i32.const {marker})) (then (call $set (i64.const {key}) (i64.const {value}))))"#
        )
        .unwrap();
        write!(
            current,
            r#"(if (call $exists (i64.const {key}))
            (then (return (i64.const {balance}))))"#
        )
        .unwrap();
    }
    let data: String = data.iter().map(|byte| format!(r"\{byte:02x}")).collect();
    wat::parse_str(format!(r#"(module
        (import "env" "ext_storage_set_version_1" (func $set (param i64 i64)))
        (import "env" "ext_storage_exists_version_1" (func $exists (param i64) (result i32)))
        (memory (export "memory") 2)
        (global (export "__heap_base") i32 (i32.const 65536))
        (data (i32.const 0) "{data}") {functions}
        (func (export "BlockBuilder_inherent_extrinsics") (param $input i32) (param i32) (result i64)
            {inherents} unreachable)
        (func (export "BlockBuilder_apply_extrinsic") (param $input i32) (param i32) (result i64)
            {apply} i64.const {validity})
        (func (export "EthereumRuntimeRPCApi_account_basic") (param i32 i32) (result i64)
            {current} unreachable))"#)).unwrap()
}

fn timestamp_offset() -> usize {
    let mut inherent = InherentData::new();
    let slot = sp_consensus_babe::Slot::from(FIRST / SLOT_MILLIS);
    inherent.put_data(sp_consensus_aura::inherents::INHERENT_IDENTIFIER, &slot).unwrap();
    inherent.put_data(*b"shieldpk", &Option::<()>::None).unwrap();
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
            (Some(populated(11, 0)), Some(Vec::<()>::new())).encode(),
        ),
        ("EthereumRuntimeRPCApi_gas_price", U256::from(100).encode()),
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
