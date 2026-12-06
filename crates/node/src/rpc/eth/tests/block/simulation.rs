use crate::rpc::eth::tests::block::number::populated;
use crate::rpc::eth::tests::block::raw::typed;
use crate::rpc::eth::tests::read::{exports, import_storage};
use crate::rpc::eth::tests::{
    Native, OVERRIDE_REQUEST_MIB, measured_input, native, override_request_at_limit, response,
    result,
};
use core::sync::atomic::{AtomicUsize, Ordering};
use ethereum::{BlockV3, PartialHeader, TransactionAction, TransactionV3};
use evm_core::{ExitReason, ExitSucceed};
use jsonrpsee::RpcModule;
use parity_scale_codec::Encode as _;
use sc_transaction_pool_api::{ChainEvent, MaintainedTransactionPool as _, TransactionPool as _};
use serde_json::{Value, json};
use shukuzo_core::block::ethereum::CURRENT_BLOCK;
use shukuzo_core::memory::Budget;
use shukuzo_test_support::runtime;
use sp_blockchain::HeaderBackend as _;
use sp_core::hashing::{blake2_128, twox_128};
use sp_core::storage::well_known_keys::CODE;
use sp_core::{H160, H256, U256};
use sp_runtime::transaction_validity::{TransactionSource, TransactionValidity, ValidTransaction};
use sp_runtime::{DispatchError, ExtrinsicInclusionMode};
use std::sync::Arc;

struct MeasuredInput {
    budget: Arc<Budget>,
    peak: Arc<AtomicUsize>,
}

fn ethereum_call(slots: u8) -> (RpcModule<()>, MeasuredInput, Native) {
    let (budget, peak) = measured_input(1 << 20);
    let (rpc, node) = call_on(slots, Arc::clone(&budget));
    (rpc, MeasuredInput { budget, peak }, node)
}

fn call_on(slots: u8, input: Arc<Budget>) -> (RpcModule<()>, Native) {
    let node = native(false);
    let simulation = crate::rpc::tests::simulation(node.calls(), Arc::clone(&node.pool), input);
    let gas = U256::from(21_000);
    let expected = (
        H160::zero(),
        H160::repeat_byte(1),
        Vec::<u8>::new(),
        U256::zero(),
        gas,
        None::<U256>,
        Some(U256::zero()),
        None::<U256>,
        false,
        Some(Vec::<(H160, Vec<H256>)>::new()),
    );
    let output = Ok::<_, DispatchError>((
        ExitReason::Succeed(ExitSucceed::Returned),
        vec![42_u8],
        gas,
        Vec::<ethereum::Log>::new(),
    ));
    let code = runtime::checking(
        &exports(11, 4),
        &[("EthereumRuntimeRPCApi_call", expected.encode(), output.encode())],
    );
    let mut state = vec![
        (CODE.to_vec(), Some(code)),
        (CURRENT_BLOCK.to_vec(), Some(populated(11, 0).encode())),
    ];
    for slot in 0..slots {
        state.push((slot_key(slot), Some(vec![slot; H256::len_bytes()])));
    }
    let _ = import_storage(&node, state);
    (simulation.module().unwrap(), node)
}

fn slot_key(index: u8) -> Vec<u8> {
    let address = H160::repeat_byte(1);
    let slot = H256::repeat_byte(index);
    [
        twox_128(b"EVM").as_slice(),
        twox_128(b"AccountStorages").as_slice(),
        blake2_128(address.as_bytes()).as_slice(),
        address.as_bytes(),
        blake2_128(slot.as_bytes()).as_slice(),
        slot.as_bytes(),
    ]
    .concat()
}

fn call(overrides: Value) -> Value {
    json!([{"to":H160::repeat_byte(1), "gas":"0x5208"}, "latest", overrides])
}

#[tokio::test]
async fn call_admits_a_slot_override_at_the_http_request_limit() {
    let mut configuration = crate::rpc::server::tests::configuration();
    configuration.max_request_size = OVERRIDE_REQUEST_MIB;
    let runtime = tokio::runtime::Handle::current();
    let bound = crate::rpc::server::bind(&configuration, &runtime).unwrap();
    let (rpc, node) = call_on(0, Arc::clone(bound.input()));
    let (server, _methods) = crate::rpc::server::start(
        &Arc::downgrade(&node.store),
        bound,
        None,
        &runtime,
        rpc,
        Vec::new(),
        None,
        Arc::clone(&node.pool),
        1,
        crate::sockets::FIRST_REQUEST,
        shukuzo_store::SeedableRandomState::fixed(),
    )
    .unwrap();
    let address = server.listen_addrs()[0];
    let (request, _, _) = override_request_at_limit();
    let reply = shukuzo_test_utils::wait::completed(
        "the call at the request limit answers",
        crate::rpc::server::tests::http(
            address,
            http::Method::POST,
            "/",
            &address.to_string(),
            bytes::Bytes::from(request),
        ),
    )
    .await;
    assert_eq!(reply.status(), http::StatusCode::OK);
    let answer: Value = serde_json::from_slice(reply.body()).unwrap();
    assert_eq!(answer.get("result"), Some(&json!("0x2a")), "{answer}");
}

#[tokio::test]
async fn call_admits_code_and_storage_overrides_at_the_remaining_input_budget() {
    let (rpc, MeasuredInput { budget, peak }, _node) = ethereum_call(0);
    let params = call(json!({(format!("{:#x}", H160::repeat_byte(1))): {
        "code": "0x60006000f3",
        "state": {(format!("{:#x}", H256::zero())): H256::repeat_byte(1)},
        "stateDiff": {(format!("{:#x}", H256::repeat_byte(2))): H256::repeat_byte(3)}
    }}));

    assert_eq!(result(&rpc, "eth_call", params.clone()).await, "0x2a");
    let required = peak.load(Ordering::Relaxed);
    assert!(required > params.to_string().len());
    assert_eq!(budget.remaining_shared(), budget.limit());

    let hold = budget.charge(budget.limit() - required).unwrap();
    assert_eq!(result(&rpc, "eth_call", params.clone()).await, "0x2a");
    let byte = budget.charge(1).unwrap();
    let refused = response(&rpc, "eth_call", params.clone()).await;
    assert_eq!(refused["error"]["code"], -32603);
    assert_eq!(
        refused["error"]["message"],
        "Ethereum state override memory: memory budget refused the request"
    );
    assert!(refused.get("result").is_none());
    assert_eq!(budget.remaining_shared(), required - 1);
    drop(byte);
    assert_eq!(result(&rpc, "eth_call", params).await, "0x2a");
    drop(hold);
    assert_eq!(budget.remaining_shared(), budget.limit());
}

#[tokio::test]
async fn a_full_replacement_at_the_tombstone_limit_releases_its_reservation() {
    let (rpc, MeasuredInput { budget, peak }, _node) = ethereum_call(3);
    let params = call(json!({(format!("{:#x}", H160::repeat_byte(1))): {"state": {}}}));
    assert_eq!(result(&rpc, "eth_call", params.clone()).await, "0x2a");
    let required = peak.load(Ordering::Relaxed);
    let hold = budget.charge(budget.limit() - required).unwrap();

    assert_eq!(result(&rpc, "eth_call", params).await, "0x2a");

    assert_eq!(budget.remaining_shared(), required);
    drop(hold);
    assert_eq!(budget.remaining_shared(), budget.limit());
}

#[tokio::test]
async fn a_refused_replacement_releases_every_tombstone_and_retries_identically() {
    let params = call(json!({(format!("{:#x}", H160::repeat_byte(1))): {"state": {}}}));
    let (smaller, MeasuredInput { budget: _, peak: smaller_peak }, _smaller_node) =
        ethereum_call(2);
    let (rpc, MeasuredInput { budget, peak }, node) = ethereum_call(3);
    assert_eq!(result(&smaller, "eth_call", params.clone()).await, "0x2a");
    assert_eq!(result(&rpc, "eth_call", params.clone()).await, "0x2a");
    let two_and_eof = smaller_peak.load(Ordering::Relaxed);
    let three_and_eof = peak.load(Ordering::Relaxed);
    let tombstone = three_and_eof - two_and_eof;
    assert!(tombstone > 2 * slot_key(0).len());
    // The third step needs the same credit as the smaller cursor's end probe.
    let available = two_and_eof - 1;
    let hold = budget.charge(budget.limit() - available).unwrap();
    let head = node.client.info().best_hash;
    for _ in 0..2 {
        let refused = response(&rpc, "eth_call", params.clone()).await;
        assert_eq!(refused["error"]["code"], -32603);
        assert_eq!(
            refused["error"]["message"],
            "Ethereum state override memory: memory budget refused the request"
        );
        assert!(refused.get("result").is_none());
        assert_eq!(budget.remaining_shared(), available);
        for slot in 0..3 {
            let value = node.store.value(&head, &slot_key(slot)).unwrap().unwrap();
            assert_eq!(value, vec![slot; H256::len_bytes()]);
        }
    }
    drop(hold);
    assert_eq!(budget.remaining_shared(), budget.limit());
}

#[tokio::test]
async fn an_unrecognized_block_override_does_not_consume_the_override_budget() {
    let (rpc, MeasuredInput { budget, peak: _ }, _node) = ethereum_call(0);
    let _hold = budget.charge(budget.limit()).unwrap();
    let request = json!({"to":H160::repeat_byte(1), "gas":"0x5208"});
    let positional = json!([request, "latest", null, {"number":"0x2a"}]);
    let named =
        json!({"request":request, "numberOrHash":"latest", "blockOverrides":{"number":"0x2a"}});

    assert_eq!(result(&rpc, "eth_call", positional).await, "0x2a");
    assert_eq!(result(&rpc, "eth_call", named).await, "0x2a");
}

#[tokio::test]
async fn a_pending_block_quotes_the_state_after_applying_pool_transactions() {
    let node = native(false);
    let simulation = crate::rpc::tests::simulation(
        node.calls(),
        Arc::clone(&node.pool),
        Arc::new(Budget::new(1 << 20).unwrap()),
    );
    let rpc =
        crate::rpc::eth::read::module(Arc::clone(&simulation), crate::rpc::tests::clock).unwrap();
    let expected_quote = U256::from(100);
    let applied_quote = U256::from(200);
    let extrinsic = shukuzo_test_support::generated::development::extrinsic(37);
    let block = (Some(populated(11, 0)), Some(Vec::<()>::new()));
    let mut data = Vec::new();
    let mut put = |bytes: &[u8]| {
        let packed =
            (u64::try_from(bytes.len()).unwrap() << 32) | u64::try_from(data.len()).unwrap();
        data.extend_from_slice(bytes);
        packed
    };
    let key = put(b"pending:fee-changed");
    let value = put(&[1]);
    let expected = put(&expected_quote.encode());
    let applied = put(&applied_quote.encode());
    let pending_block = put(&block.encode());
    let mut functions = String::new();
    for (name, bytes) in [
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
        ("Core_initialize_block", ExtrinsicInclusionMode::AllExtrinsics.encode()),
        (
            "TaggedTransactionQueue_validate_transaction",
            TransactionValidity::Ok(ValidTransaction {
                provides: vec![vec![37]],
                ..ValidTransaction::default()
            })
            .encode(),
        ),
    ] {
        let packed = put(&bytes);
        functions.push_str(&format!(
            r#"(func (export "{name}") (param i32 i32) (result i64) i64.const {packed})"#
        ));
    }
    let data: String = data.iter().map(|byte| format!(r"\{byte:02x}")).collect();
    let code = wat::parse_str(format!(
        r#"(module
        (import "env" "ext_storage_set_version_1" (func $set (param i64 i64)))
        (import "env" "ext_storage_exists_version_1" (func $exists (param i64) (result i32)))
        (memory (export "memory") 2)
        (global (export "__heap_base") i32 (i32.const 65536))
        (data (i32.const 0) "{data}") {functions}
        (func $price (export "EthereumRuntimeRPCApi_gas_price") (param i32 i32) (result i64)
            (if (result i64) (call $exists (i64.const {key}))
                (then (i64.const {applied}))
                (else (i64.const {expected}))))
        (func (export "EthereumRuntimeRPCApi_pending_block") (param $input i32) (param i32) (result i64)
            (if (i32.ne (i32.load8_u (local.get $input)) (i32.const 4)) (then unreachable))
            (call $set (i64.const {key}) (i64.const {value}))
            (if (i64.ne (call $price (i32.const 0) (i32.const 0)) (i64.const {applied}))
                (then unreachable))
            i64.const {pending_block}))"#
    ))
    .unwrap();
    let best = import_storage(&node, vec![(CODE.to_vec(), Some(code))]);
    simulation
        .pool
        .maintain(ChainEvent::NewBestBlock { hash: best.hash(), tree_route: None })
        .await;
    let hash = simulation.pool.hash_of(&extrinsic);
    let admitted =
        simulation.pool.submit_one(best.hash(), TransactionSource::Local, extrinsic).await.unwrap();
    assert_eq!(admitted, hash);

    let parent_quote = result(&rpc, "eth_gasPrice", json!([])).await;
    assert_eq!(parent_quote, json!(expected_quote));
    let pending = result(&rpc, "eth_getBlockByNumber", json!(["pending", false])).await;
    assert_eq!(pending["baseFeePerGas"], json!(applied_quote));
    assert_eq!(result(&rpc, "eth_gasPrice", json!([])).await, parent_quote);
}

#[tokio::test]
async fn a_full_pending_creation_reports_its_status_and_adjusted_type_two_price() {
    check_pending_creation(Some(10), "0xc").await;
}

#[tokio::test]
async fn a_pending_block_omits_a_failed_quote_and_prices_type_two_from_zero() {
    check_pending_creation(None, "0x2").await;
}

async fn check_pending_creation(quote: Option<u64>, price: &str) {
    let node = native(false);
    let simulation = crate::rpc::tests::simulation(
        node.calls(),
        Arc::clone(&node.pool),
        Arc::new(Budget::new(1 << 20).unwrap()),
    );
    let mut rpc =
        crate::rpc::eth::read::module(Arc::clone(&simulation), crate::rpc::tests::clock).unwrap();
    rpc.merge(crate::rpc::eth::submit::module(node.calls(), Arc::clone(&simulation.pool)).unwrap())
        .unwrap();
    let mut fixture = typed(11);
    let TransactionV3::EIP1559(mut creation) = fixture.transactions.remove(2) else {
        panic!("the third fixture transaction must be type 2");
    };
    creation.action = TransactionAction::Create;
    let transaction = TransactionV3::EIP1559(creation);
    let hash = transaction.hash();
    let extrinsic =
        sp_runtime::OpaqueExtrinsic::from_bytes(&transaction.encode().encode()).unwrap();
    let pool_inventory = vec![transaction.clone()].encode();
    let block = BlockV3::new(PartialHeader::from(fixture.header), vec![transaction], Vec::new());
    let header_hash = block.header.hash();
    let number = block.header.number;
    let address = H160::repeat_byte(0x41);
    let status = (
        hash,
        0_u32,
        H160::repeat_byte(0x21),
        None::<H160>,
        Some(address),
        Vec::<ethereum::Log>::new(),
        [0_u8; 256],
    );
    let mut exports = vec![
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
        ("EthereumRuntimeRPCApi_pending_block", (Some(block), Some(vec![status])).encode()),
        ("EthereumRuntimeRPCApi_extrinsic_filter", pool_inventory),
        (
            "TaggedTransactionQueue_validate_transaction",
            TransactionValidity::Ok(ValidTransaction {
                provides: vec![vec![37]],
                ..ValidTransaction::default()
            })
            .encode(),
        ),
    ];
    if let Some(quote) = quote {
        exports.push(("EthereumRuntimeRPCApi_gas_price", U256::from(quote).encode()));
    }
    let code = runtime::module(&exports);
    let best = import_storage(&node, vec![(CODE.to_vec(), Some(code))]).hash();
    simulation.pool.maintain(ChainEvent::NewBestBlock { hash: best, tree_route: None }).await;
    let admitted =
        simulation.pool.submit_one(best, TransactionSource::Local, extrinsic).await.unwrap();
    assert_eq!(
        Some(admitted),
        simulation
            .pool
            .ready()
            .next()
            .map(|ready| { *sc_transaction_pool_api::InPoolTransaction::hash(&*ready) })
    );

    let pending = result(&rpc, "eth_getBlockByNumber", json!(["pending", true])).await;
    assert_eq!(pending.get("baseFeePerGas").cloned(), quote.map(|fee| json!(U256::from(fee))));
    for field in ["hash", "miner", "nonce", "totalDifficulty"] {
        assert_eq!(pending.get(field), Some(&Value::Null));
    }
    let transactions = pending["transactions"].as_array().unwrap();
    assert_eq!(transactions.len(), 1);
    let creation = &transactions[0];
    assert_eq!(creation["type"], "0x2");
    assert_eq!(creation["hash"], json!(hash));
    assert_eq!(creation["maxPriorityFeePerGas"], "0x2");
    assert_eq!(creation["maxFeePerGas"], "0x14");
    assert_eq!(creation["gasPrice"], price);
    assert_eq!(creation.get("to"), Some(&Value::Null));
    assert_eq!(creation["blockHash"], json!(header_hash));
    assert_eq!(creation["blockNumber"], json!(number));
    assert_eq!(creation["transactionIndex"], "0x0");
    assert_eq!(creation["creates"], json!(address));
    let hashes = result(&rpc, "eth_getBlockByNumber", json!(["pending", false])).await;
    assert_eq!(hashes.get("baseFeePerGas"), pending.get("baseFeePerGas"));
    assert_eq!(hashes["transactions"], json!([hash]));
    let standalone = result(&rpc, "eth_pendingTransactions", json!([])).await;
    let standalone = standalone.as_array().unwrap();
    assert_eq!(standalone.len(), 1);
    assert_eq!(standalone[0]["hash"], json!(hash));
    assert_eq!(standalone[0]["gasPrice"], "0x14");
    assert_eq!(standalone[0].get("blockHash"), Some(&Value::Null));
    assert_eq!(standalone[0].get("blockNumber"), Some(&Value::Null));
    assert_eq!(standalone[0].get("transactionIndex"), Some(&Value::Null));
}

#[tokio::test]
async fn a_failed_pending_block_runtime_call_names_the_operation() {
    let node = native(false);
    let simulation = crate::rpc::tests::simulation(
        node.calls(),
        Arc::clone(&node.pool),
        Arc::new(Budget::new(1 << 20).unwrap()),
    );
    let rpc = crate::rpc::eth::read::module(simulation, crate::rpc::tests::clock).unwrap();
    let code = runtime::module(&exports(11, 6));
    let _ = import_storage(&node, vec![(CODE.to_vec(), Some(code))]);
    let answer = response(&rpc, "eth_getBlockByNumber", json!(["pending", false])).await;
    assert_eq!(answer["error"]["code"], -32603);
    assert!(
        answer["error"]["message"]
            .as_str()
            .unwrap()
            .starts_with("Fetch pending Ethereum block failed")
    );
}

#[tokio::test]
async fn a_pending_block_requires_serving_capacity_before_running() {
    let node = native(false);
    let simulation = crate::rpc::tests::simulation(
        node.calls(),
        Arc::clone(&node.pool),
        Arc::new(Budget::new(1 << 20).unwrap()),
    );
    let rpc =
        crate::rpc::eth::read::module(Arc::clone(&simulation), crate::rpc::tests::clock).unwrap();
    let mut exports = exports(11, 6).to_vec();
    exports.extend([
        (
            "EthereumRuntimeRPCApi_pending_block",
            (Some(populated(11, 0)), Some(Vec::<()>::new())).encode(),
        ),
        ("EthereumRuntimeRPCApi_gas_price", U256::from(10).encode()),
    ]);
    let code = runtime::module(&exports);
    let _ = import_storage(&node, vec![(CODE.to_vec(), Some(code))]);
    let answer = result(&rpc, "eth_getBlockByNumber", json!(["pending", false])).await;
    assert_eq!(answer["number"], "0xb");
    let available = u32::try_from(simulation.serving.available_permits()).unwrap();
    let held = simulation.serving.try_acquire_many(available).unwrap();
    let answer = response(&rpc, "eth_getBlockByNumber", json!(["pending", false])).await;
    assert_eq!(answer["error"]["message"], jsonrpsee::types::error::SERVER_IS_BUSY_MSG);
    drop(held);
    let answer = result(&rpc, "eth_getBlockByNumber", json!(["pending", false])).await;
    assert_eq!(answer["number"], "0xb");
}
