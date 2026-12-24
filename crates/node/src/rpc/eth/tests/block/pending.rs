use ethereum::{BlockV3, EnvelopedDecodable as _, PartialHeader, TransactionV3};
use jsonrpsee::RpcModule;
use parity_scale_codec::Encode as _;
use sc_transaction_pool_api::TransactionPool as _;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use shukuzo_test_support::runtime;
use sp_blockchain::HeaderBackend as _;
use sp_core::{H160, U256};
use sp_runtime::transaction_validity::{TransactionSource, TransactionValidity, ValidTransaction};
use sp_runtime::{ApplyExtrinsicResult, ExtrinsicInclusionMode, OpaqueExtrinsic};

use crate::rpc::eth::tests::{self, Native};

pub(crate) fn recorded() -> Value {
    serde_json::from_str(include_str!(
        "../../../../../../../vectors/finney/ethereum-pending-block.json"
    ))
    .unwrap()
}

#[tokio::test]
async fn full_pending_block_fills_transaction_coordinates() {
    let vector = recorded();
    let (_node, rpc) = load(&vector).await;
    let full = &vector["calls"][0];
    let hashes = &vector["calls"][1];
    let answer = request(&rpc, full).await;
    assert_eq!(answer["hash"], Value::Null);
    assert_eq!(answer["transactions"], full["result"]["transactions"]);
    assert_eq!(answer, full["result"]);
    assert_eq!(request(&rpc, hashes).await["transactions"], hashes["result"]["transactions"]);
}

#[tokio::test]
async fn transaction_by_index_is_null_even_with_a_ready_ethereum_transaction() {
    let vector = recorded();
    let (_node, rpc) = load(&vector).await;
    let call = &vector["calls"][2];
    assert_eq!(request(&rpc, call).await, call["result"]);
}

async fn request(rpc: &RpcModule<()>, call: &Value) -> Value {
    tests::result(rpc, call["method"].as_str().unwrap(), call["params"].clone()).await
}

fn field<T: DeserializeOwned>(block: &Value, key: &str) -> T {
    serde_json::from_value(block[key].clone()).unwrap()
}

fn stock_block(vector: &Value) -> BlockV3 {
    let expected = &vector["calls"][0]["result"];
    let envelope = vector["envelope"].as_str().unwrap().strip_prefix("0x").unwrap();
    let transaction = TransactionV3::decode(&hex::decode(envelope).unwrap()).unwrap();
    let part = PartialHeader {
        parent_hash: field(expected, "parentHash"),
        beneficiary: field(expected, "author"),
        state_root: field(expected, "stateRoot"),
        receipts_root: field(expected, "receiptsRoot"),
        logs_bloom: Default::default(),
        difficulty: field(expected, "difficulty"),
        number: field(expected, "number"),
        gas_limit: field(expected, "gasLimit"),
        gas_used: field(expected, "gasUsed"),
        timestamp: vector["timestampMillis"].as_u64().unwrap(),
        extra_data: Vec::new(),
        mix_hash: Default::default(),
        nonce: Default::default(),
    };
    let block = BlockV3::new(part, vec![transaction], Vec::new());
    assert_eq!(
        serde_json::to_value(block.header.hash()).unwrap(),
        expected["transactions"][0]["blockHash"],
    );
    block
}

async fn load(vector: &Value) -> (Native, RpcModule<()>) {
    let node = tests::native(false);
    let simulation = node.simulation();
    let extrinsic = shukuzo_test_support::generated::development::extrinsic(37);
    let block = stock_block(vector);
    let status = (
        block.transactions[0].hash(),
        0_u32,
        field::<H160>(&vector["calls"][0]["result"]["transactions"][0], "from"),
        field::<Option<H160>>(&vector["calls"][0]["result"]["transactions"][0], "to"),
        None::<H160>,
        Vec::<ethereum::Log>::new(),
        [0_u8; 256],
    );
    let mut child = block.clone();
    child.header.number += U256::one();
    child.header.gas_used = U256::from(0xCD3C);
    let parent = node.client.header(node.client.info().best_hash).unwrap().unwrap();
    let code = runtime::checking(
        &[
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
            ("Metadata_metadata", runtime::empty_metadata().encode().encode()),
            ("AuraApi_slot_duration", 6_000_u64.encode()),
            ("Core_initialize_block", ExtrinsicInclusionMode::AllExtrinsics.encode()),
            ("BlockBuilder_inherent_extrinsics", Vec::<OpaqueExtrinsic>::new().encode()),
            ("BlockBuilder_apply_extrinsic", ApplyExtrinsicResult::Ok(Ok(())).encode()),
            ("BlockBuilder_finalize_block", parent.encode()),
            (
                "EthereumRuntimeRPCApi_gas_price",
                field::<U256>(&vector["calls"][0]["result"], "baseFeePerGas").encode(),
            ),
            (
                "TaggedTransactionQueue_validate_transaction",
                TransactionValidity::Ok(ValidTransaction {
                    provides: vec![vec![37]],
                    ..ValidTransaction::default()
                })
                .encode(),
            ),
        ],
        &[(
            "EthereumRuntimeRPCApi_pending_block",
            vec![extrinsic.clone()].encode(),
            (Some(block), Some(vec![status])).encode(),
        )],
    );
    let best = tests::read::import_storage(
        &node,
        tests::read::committing(
            code,
            &[(shukuzo_core::block::ethereum::CURRENT_BLOCK, Some(child.encode()))],
        ),
    );
    let best = best.hash();
    node.maintain_best(best).await;
    let hash = simulation.pool.hash_of(&extrinsic);
    assert_eq!(
        simulation.pool.submit_one(best, TransactionSource::Local, extrinsic).await.unwrap(),
        hash
    );
    assert_eq!(simulation.pool.status().ready, 1);
    let rpc = tests::reads(&simulation);
    (node, rpc)
}

#[tokio::test]
async fn block_passes_all_ready_extrinsics_before_the_futures() {
    let node = tests::native(false);
    let simulation = node.simulation();
    let native = shukuzo_test_support::generated::development::extrinsic;
    let ethereum = |seed| {
        let transaction = tests::block::raw::typed(seed).transactions.remove(2);
        OpaqueExtrinsic::from_bytes(&transaction.encode().encode()).unwrap()
    };
    let ready = [native(11), ethereum(12), native(13)];
    let future = [ethereum(21), native(22)];
    let version = runtime::version(
        "ethereum",
        11,
        1,
        &[
            ("Core", 5),
            ("Metadata", 1),
            ("EthereumRuntimeRPCApi", 6),
            ("TaggedTransactionQueue", 2),
        ],
    );
    let exports = [
        ("Core_version", version.encode()),
        ("Metadata_metadata", runtime::empty_metadata().encode().encode()),
        ("Core_initialize_block", ExtrinsicInclusionMode::AllExtrinsics.encode()),
        ("EthereumRuntimeRPCApi_gas_price", U256::from(10).encode()),
    ];
    let mut calls = Vec::new();
    for (id, extrinsic) in ready.iter().chain(&future).enumerate() {
        let tag = u8::try_from(id).unwrap();
        let requires = if id < ready.len() { Vec::new() } else { vec![vec![99]] };
        calls.push((
            "TaggedTransactionQueue_validate_transaction",
            (TransactionSource::Local, extrinsic).encode(),
            TransactionValidity::Ok(ValidTransaction {
                priority: u64::from(u8::MAX - tag),
                provides: vec![vec![tag]],
                requires,
                ..ValidTransaction::default()
            })
            .encode(),
        ));
    }
    let block = (Some(tests::block::number::populated(11, 0)), Some(Vec::<()>::new())).encode();
    for order in [[&future[0], &future[1]], [&future[1], &future[0]]] {
        calls.push((
            "EthereumRuntimeRPCApi_pending_block",
            ready.iter().chain(order).collect::<Vec<_>>().encode(),
            block.clone(),
        ));
    }

    let code = runtime::checking(&exports, &calls);
    let best = tests::read::import(&node, code).hash();
    node.maintain_best(best).await;
    for extrinsic in future.into_iter().chain(ready) {
        let hash = simulation.pool.hash_of(&extrinsic);
        assert_eq!(
            simulation.pool.submit_one(best, TransactionSource::Local, extrinsic).await.unwrap(),
            hash
        );
    }
    let status = simulation.pool.status();
    assert_eq!(status.ready, 3);
    assert_eq!(status.future, 2);
    let rpc = tests::reads(&simulation);
    let pending = tests::result(&rpc, "eth_getBlockByNumber", json!(["pending", false])).await;
    assert_eq!(pending["number"], "0xb");
}

#[tokio::test]
async fn block_waits_for_a_runtime_slot_without_holding_a_serving_permit() {
    let vector = recorded();
    let (node, rpc) = load(&vector).await;
    let slots = node.memo.runtime_slots().available_permits();
    let held = std::sync::Arc::clone(node.memo.runtime_slots())
        .acquire_many_owned(u32::try_from(slots).unwrap())
        .await
        .unwrap();
    let mut call = Box::pin(tests::result(&rpc, "eth_getBlockByNumber", json!(["pending", false])));
    let _ =
        tokio::time::timeout(core::time::Duration::from_millis(50), &mut call).await.unwrap_err();
    assert_eq!(node.pool.available_permits(), 1);
    drop(held);
    let answer = call.await;
    assert_eq!(answer["hash"], Value::Null);
    assert_eq!(node.pool.available_permits(), 1);
    assert_eq!(node.memo.runtime_slots().available_permits(), slots);
}
