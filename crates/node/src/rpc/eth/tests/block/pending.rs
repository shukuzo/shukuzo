use crate::rpc::eth::tests::block::number::populated;
use crate::rpc::eth::tests::block::raw::typed;
use crate::rpc::eth::tests::read::import;
use crate::rpc::eth::tests::{Native, native, result};
use ethereum::{BlockV3, EnvelopedDecodable as _, PartialHeader, TransactionV3};
use jsonrpsee::RpcModule;
use parity_scale_codec::Encode as _;
use sc_transaction_pool_api::{ChainEvent, MaintainedTransactionPool as _, TransactionPool as _};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use shukuzo_test_support::runtime;
use sp_blockchain::HeaderBackend as _;
use sp_core::{H160, U256};
use sp_runtime::transaction_validity::{TransactionSource, TransactionValidity, ValidTransaction};
use sp_runtime::{ApplyExtrinsicResult, ExtrinsicInclusionMode, OpaqueExtrinsic};
use std::sync::Arc;

pub(crate) fn recorded() -> Value {
    serde_json::from_str(include_str!(
        "../../../../../../../vectors/finney/ethereum-pending-block.json"
    ))
    .unwrap()
}

#[tokio::test]
async fn gas_used_is_from_execution_on_the_best_post_state() {
    let vector = recorded();
    let (_node, rpc) = load(&vector).await;
    let call = &vector["calls"][0];
    let answer = request(&rpc, call).await;
    assert_eq!(answer["gasUsed"], call["result"]["gasUsed"]);
}

#[tokio::test]
async fn block_reports_the_runtime_number() {
    let vector = recorded();
    let (_node, rpc) = load(&vector).await;
    let call = &vector["calls"][0];
    let answer = request(&rpc, call).await;
    assert_eq!(answer["number"], call["result"]["number"]);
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
    result(rpc, call["method"].as_str().unwrap(), call["params"].clone()).await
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
    let node = native(false);
    let simulation = crate::rpc::tests::simulation(
        node.calls(),
        Arc::clone(&node.pool),
        crate::rpc::server::input().unwrap(),
    );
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
            ("EthereumRuntimeRPCApi_current_block", Some(child).encode()),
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
    let best = import(&node, code).hash();
    simulation.pool.maintain(ChainEvent::NewBestBlock { hash: best, tree_route: None }).await;
    let hash = simulation.pool.hash_of(&extrinsic);
    assert_eq!(
        simulation.pool.submit_one(best, TransactionSource::Local, extrinsic).await.unwrap(),
        hash
    );
    assert_eq!(simulation.pool.status().ready, 1);
    let rpc = crate::rpc::eth::read::module(simulation, crate::rpc::tests::clock).unwrap();
    (node, rpc)
}

#[tokio::test]
async fn block_passes_all_ready_extrinsics_before_the_futures() {
    let node = native(false);
    let simulation = crate::rpc::tests::simulation(
        node.calls(),
        Arc::clone(&node.pool),
        crate::rpc::server::input().unwrap(),
    );
    let native = shukuzo_test_support::generated::development::extrinsic;
    let ethereum = |seed| {
        let transaction = typed(seed).transactions.remove(2);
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
    let block = (Some(populated(11, 0)), Some(Vec::<()>::new())).encode();
    for order in [[&future[0], &future[1]], [&future[1], &future[0]]] {
        calls.push((
            "EthereumRuntimeRPCApi_pending_block",
            ready.iter().chain(order).collect::<Vec<_>>().encode(),
            block.clone(),
        ));
    }

    let code = runtime::checking(&exports, &calls);
    let best = import(&node, code).hash();
    simulation.pool.maintain(ChainEvent::NewBestBlock { hash: best, tree_route: None }).await;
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
    let rpc = crate::rpc::eth::read::module(simulation, crate::rpc::tests::clock).unwrap();
    let pending = result(&rpc, "eth_getBlockByNumber", json!(["pending", false])).await;
    assert_eq!(pending["number"], "0xb");
}
