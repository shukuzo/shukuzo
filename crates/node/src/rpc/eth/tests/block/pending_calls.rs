use core::fmt::Write as _;
use std::sync::Arc;

use evm_core::{ExitError, ExitReason, ExitRevert, ExitSucceed};
use frame_metadata::v14::{PalletConstantMetadata, PalletMetadata};
use parity_scale_codec::Encode as _;
use sc_transaction_pool_api::{InPoolTransaction as _, TransactionPool as _};
use serde_json::{Value, json};
use shukuzo_test_support::generated::development;
use shukuzo_test_support::{levels, runtime};
use sp_core::{H160, H256};
use sp_runtime::transaction_validity::{
    InvalidTransaction, TransactionSource, TransactionValidity, ValidTransaction,
};
use sp_runtime::{ApplyExtrinsicResult, DispatchError, ExtrinsicInclusionMode, OpaqueExtrinsic};
use sp_state_machine::StorageCollection;

use crate::rpc::eth::simulation::Simulation;
use crate::rpc::eth::tests::{self, Native, read};

#[tokio::test]
async fn pending_nonce_advances_only_matching_first_ready_tags() {
    let node = tests::native();
    let simulation = node.simulation();
    let account = H160::repeat_byte(1);
    let other = H160::repeat_byte(2);
    let queued_account = H160::repeat_byte(3);
    let tag = |sender, nonce| (sender, sp_core::U256::from(nonce)).encode();
    let calls = [
        (development::extrinsic(7), 7, vec![tag(account, 7)], Vec::new()),
        (development::extrinsic(11), 6, vec![tag(other, 7)], Vec::new()),
        (development::extrinsic(8), 5, vec![tag(account, 8)], vec![tag(account, 7)]),
        (development::extrinsic(12), 4, vec![tag(other, 8)], vec![tag(other, 7)]),
        (development::extrinsic(9), 3, vec![vec![10], tag(account, 9)], Vec::new()),
        (development::extrinsic(13), 2, vec![tag(account, 10)], Vec::new()),
        (development::extrinsic(10), 8, vec![tag(queued_account, 7)], vec![vec![99]]),
    ];
    let mut exports = exports(6, 2, &[]).to_vec();
    exports.extend([
        (
            "BlockBuilder_apply_extrinsic",
            ApplyExtrinsicResult::Err(
                sp_runtime::transaction_validity::TransactionValidityError::from(
                    InvalidTransaction::Stale,
                ),
            )
            .encode(),
        ),
        (
            "EthereumRuntimeRPCApi_account_basic",
            (sp_core::U256::zero(), sp_core::U256::from(7)).encode(),
        ),
    ]);
    let validate = calls.each_ref().map(|(transaction, priority, provides, requires)| {
        (
            "TaggedTransactionQueue_validate_transaction",
            (TransactionSource::Local, transaction).encode(),
            TransactionValidity::Ok(ValidTransaction {
                priority: *priority,
                provides: provides.clone(),
                requires: requires.clone(),
                ..ValidTransaction::default()
            })
            .encode(),
        )
    });
    let best = read::import(&node, runtime::checking(&exports, &validate)).hash();
    node.maintain_best(best).await;
    let ordered =
        calls.each_ref().map(|(transaction, _, _, _)| simulation.pool.hash_of(transaction));
    for (transaction, _, _, _) in calls {
        submit(&simulation, best, transaction).await;
    }
    let status = simulation.pool.status();
    assert_eq!((status.ready, status.future), (6, 1));
    let ready: Vec<_> = simulation.pool.ready().map(|transaction| *transaction.hash()).collect();
    assert_eq!(ready, ordered[..6]);
    let rpc = tests::reads(&simulation);
    assert_eq!(
        tests::result(&rpc, "eth_getTransactionCount", json!([account, "latest"])).await,
        "0x7"
    );
    assert_eq!(
        tests::result(&rpc, "eth_getTransactionCount", json!([account, "pending"])).await,
        "0x9"
    );
    assert_eq!(
        tests::result(&rpc, "eth_getTransactionCount", json!([other, "pending"])).await,
        "0x9"
    );
    assert_eq!(
        tests::result(&rpc, "eth_getTransactionCount", json!([queued_account, "pending"])).await,
        "0x7",
    );
    assert_eq!(node.memo.executions(), 1);
}

fn exports(
    ethereum: u32,
    validation: u32,
    inherents: &[OpaqueExtrinsic],
) -> [(&'static str, Vec<u8>); 5] {
    let version = runtime::version(
        "ethereum",
        11,
        1,
        &[
            ("Core", 5),
            ("Metadata", 1),
            ("AuraApi", 1),
            ("EthereumRuntimeRPCApi", ethereum),
            ("TaggedTransactionQueue", validation),
        ],
    );
    // reason: a minimum period no slot start reaches gives each pending block its predicted
    // timestamp rather than the reused start of its slot.
    let metadata = runtime::pallets_metadata(vec![PalletMetadata {
        name: "Timestamp",
        storage: None,
        calls: None,
        event: None,
        constants: vec![PalletConstantMetadata {
            name: "MinimumPeriod",
            ty: scale_info::meta_type::<u64>(),
            value: u64::MAX.encode(),
            docs: Vec::new(),
        }],
        error: None,
        index: 1,
    }]);
    [
        ("Core_version", version.encode()),
        ("Metadata_metadata", metadata.encode().encode()),
        ("AuraApi_slot_duration", 6_000_u64.encode()),
        ("Core_initialize_block", ExtrinsicInclusionMode::AllExtrinsics.encode()),
        ("BlockBuilder_inherent_extrinsics", inherents.encode()),
    ]
}

async fn submit(simulation: &Simulation, best: H256, transaction: OpaqueExtrinsic) {
    let hash = simulation.pool.hash_of(&transaction);
    assert_eq!(
        simulation.pool.submit_one(best, TransactionSource::Local, transaction).await.unwrap(),
        hash,
    );
}

#[tokio::test]
async fn pending_destination_calls_use_the_state_selected_by_the_api_version() {
    let request = json!({"to": H160::repeat_byte(1), "gas": "0x493e0"});
    for version in 1..=6 {
        let (_node, rpc) = pending_runtime(version, 21_000, 40_000).await;
        let expected = if version < 4 { "0x22" } else { "0x11" };
        assert_eq!(tests::result(&rpc, "eth_call", json!([request, "pending"])).await, expected);
        assert_eq!(
            tests::result(
                &rpc,
                "eth_call",
                json!([{"to": H160::repeat_byte(1), "gas": "0x5208"}, "latest"])
            )
            .await,
            "0x11",
        );
    }
}

#[tokio::test]
async fn pending_destination_overrides_start_from_the_best_state() {
    let address = H160::repeat_byte(1);
    let request = json!({"to": address, "gas": "0x493e0"});
    let overrides = json!({(format!("{address:#x}")): {"code": "0x6000"}});
    for version in 4..=6 {
        let (_node, rpc) = pending_runtime(version, 21_000, 40_000).await;
        assert_eq!(
            tests::result(&rpc, "eth_call", json!([request, "pending", overrides])).await,
            "0x33"
        );
    }
}

#[tokio::test]
async fn pending_creation_reads_code_from_the_prepared_state() {
    let (_node, rpc) = pending_runtime(6, 21_000, 40_000).await;
    assert_eq!(
        tests::result(&rpc, "eth_call", json!([{"input": "0x6000", "gas": "0x493e0"}, "pending"]))
            .await,
        "0x22",
    );
}

#[tokio::test]
async fn pending_creation_applies_overrides_to_the_prepared_state() {
    let (_node, rpc) = pending_runtime(6, 21_000, 40_000).await;
    let address = H160::repeat_byte(1);
    let request = json!({"input": "0x6000", "gas": "0x493e0"});
    let overrides = json!({(format!("{address:#x}")): {"code": "0x6000"}});
    assert_eq!(
        tests::result(&rpc, "eth_call", json!([request, "pending", overrides])).await,
        "0x44"
    );
}

async fn pending_runtime(
    version: u32,
    best_gas: u64,
    pending_gas: u64,
) -> (Native, jsonrpsee::RpcModule<()>) {
    let node = tests::native();
    let simulation = node.simulation();
    let changes = execution_runtime(version, best_gas, pending_gas, false, &[]);
    let best = read::import_storage(&node, changes).hash();
    node.maintain_best(best).await;
    submit(&simulation, best, development::extrinsic(37)).await;
    assert_eq!(simulation.pool.status().ready, 1);
    let rpc = tests::connected(simulation.module().unwrap(), &simulation);
    (node, rpc)
}

fn execution_runtime(
    version: u32,
    best_gas: u64,
    pending_gas: u64,
    rejects_provider: bool,
    inherents: &[OpaqueExtrinsic],
) -> StorageCollection {
    let block = |gas| {
        let mut block = tests::block::number::populated(11, 0);
        block.header.gas_limit = sp_core::U256::from(gas);
        block.encode()
    };
    let create = Ok::<_, DispatchError>((
        ExitReason::Succeed(ExitSucceed::Returned),
        H160::repeat_byte(2),
        (sp_core::U256::from(21_000), sp_core::U256::from(21_000)),
        None::<()>,
        Vec::<ethereum::Log>::new(),
    ));
    let call = |byte: u8, gas: u64| {
        let reason = ExitReason::Succeed(ExitSucceed::Returned);
        let value = vec![byte];
        let gas = sp_core::U256::from(gas);
        let logs = Vec::<ethereum::Log>::new();
        if version < 5 {
            Ok::<_, DispatchError>((reason, value, gas, logs)).encode()
        } else {
            Ok::<_, DispatchError>((reason, value, (gas, gas), None::<()>, logs)).encode()
        }
    };
    let mut data = runtime::Segment::default();
    let marker = data.put(b"pending:ready-write");
    let one = data.put(&[1]);
    let current = data.put(&shukuzo_core::block::ethereum::CURRENT_BLOCK);
    let pending_block = data.put(&block(pending_gas));
    let applied = data.put(&ApplyExtrinsicResult::Ok(Ok(())).encode());
    let mut reject = String::new();
    let mut reject_leaked_write = String::new();
    if rejects_provider {
        let invalid_key = data.put(b"pending:rejected-write");
        let invalid =
            data.put(&ApplyExtrinsicResult::Err(InvalidTransaction::Stale.into()).encode());
        reject = format!(
            "(if (i32.eq (i32.load8_u offset=2 (local.get $input)) (i32.const 37))
            (then (call $set (i64.const {invalid_key}) (i64.const {one}))
            (return (i64.const {invalid}))))"
        );
        reject_leaked_write = format!(
            "(if (call $exists (i64.const {invalid_key}))
            (then unreachable))"
        );
    }
    let validation = |tag, requires| {
        TransactionValidity::Ok(ValidTransaction {
            provides: vec![vec![tag]],
            requires,
            ..ValidTransaction::default()
        })
        .encode()
    };
    let provider = data.put(&validation(37, Vec::new()));
    let dependent = data.put(&validation(38, vec![vec![37]]));
    let address = H160::repeat_byte(1);
    let override_key = data.put(&crate::rpc::eth::simulation::overrides::map_key(
        b"EVM",
        b"AccountCodes",
        address.as_bytes(),
    ));
    let override_call = data.put(&call(0x33, 29_000));
    let override_creation = data.put(&vec![0x44_u8].encode());
    let mut fixed = exports(version, 3, inherents).to_vec();
    fixed.push(("EthereumRuntimeRPCApi_create", create.encode()));
    let mut functions = data.exports(&fixed);
    for (method, best, pending) in [
        ("EthereumRuntimeRPCApi_account_code_at", vec![0x11_u8].encode(), vec![0x22_u8].encode()),
        ("EthereumRuntimeRPCApi_call", call(0x11, 29_000), call(0x22, 38_000)),
        (
            "EthereumRuntimeRPCApi_account_basic",
            (sp_core::U256::zero(), sp_core::U256::zero()).encode(),
            (sp_core::U256::from(42_001), sp_core::U256::zero()).encode(),
        ),
    ] {
        let best = data.put(&best);
        let pending = data.put(&pending);
        write!(functions, r#"(func (export "{method}") (param i32 i32) (result i64)"#).unwrap();
        if method == "EthereumRuntimeRPCApi_account_basic" {
            functions.push_str(&reject_leaked_write);
        }
        if method == "EthereumRuntimeRPCApi_account_code_at" {
            write!(
                functions,
                "(if (i32.and (call $exists (i64.const {marker}))
                     (call $exists (i64.const {override_key})))
                     (then (return (i64.const {override_creation}))))"
            )
            .unwrap();
        }
        write!(
            functions,
            "(if (call $exists (i64.const {marker}))
             (then (return (i64.const {pending}))))"
        )
        .unwrap();
        if method == "EthereumRuntimeRPCApi_call" {
            write!(
                functions,
                "(if (call $exists (i64.const {override_key}))
                    (then (return (i64.const {override_call}))))"
            )
            .unwrap();
        }
        write!(functions, "(i64.const {best}))").unwrap();
    }
    let code = data.module(
        r#"(import "env" "ext_storage_set_version_1" (func $set (param i64 i64)))
            (import "env" "ext_storage_exists_version_1" (func $exists (param i64) (result i32)))"#,
        &format!(
            r#"{functions}
            (func (export "EthereumRuntimeRPCApi_gas_limit_multiplier_support")
                (param i32 i32) (result i64)
                (if (call $exists (i64.const {marker})) (then (return (i64.const 0))))
                unreachable)
            (func (export "TaggedTransactionQueue_validate_transaction")
                (param $input i32) (param i32) (result i64)
                (if (i32.eq (i32.load8_u offset=3 (local.get $input)) (i32.const 38))
                    (then (return (i64.const {dependent}))))
                (i64.const {provider}))
            (func (export "BlockBuilder_apply_extrinsic")
                (param $input i32) (param i32) (result i64)
                {reject}
                (call $set (i64.const {marker}) (i64.const {one}))
                (call $set (i64.const {current}) (i64.const {pending_block}))
                (i64.const {applied}))"#
        ),
    );
    read::committing(code, &[(shukuzo_core::block::ethereum::CURRENT_BLOCK, Some(block(best_gas)))])
}

#[tokio::test]
async fn pending_estimation_uses_the_best_block_gas_limit() {
    let (_node, rpc) = pending_runtime(6, 60_000, 40_000).await;
    let mut request = json!({
        "from": H160::repeat_byte(2), "to": H160::repeat_byte(1), "input": "0x01",
        "gasPrice": "0x1", "value": "0x1",
    });
    assert_eq!(tests::result(&rpc, "eth_estimateGas", json!([request, "pending"])).await, "0x7148");
    request["gas"] = json!("0x7a120");
    assert_eq!(tests::result(&rpc, "eth_estimateGas", json!([request, "pending"])).await, "0x7148");
}

#[tokio::test]
async fn pending_applies_a_dependent_after_rolling_back_its_invalid_provider() {
    for inherent in [false, true] {
        let node = tests::native();
        let simulation = node.simulation();
        let extrinsics = [development::extrinsic(37), development::extrinsic(38)];
        let inherents = if inherent { &extrinsics[..] } else { &[] };
        let best =
            read::import_storage(&node, execution_runtime(6, 60_000, 40_000, true, inherents))
                .hash();
        node.maintain_best(best).await;
        if !inherent {
            let [provider, dependent] = extrinsics;
            assert_eq!(provider.encode()[2], 37);
            let expected =
                [simulation.pool.hash_of(&provider), simulation.pool.hash_of(&dependent)];
            submit(&simulation, best, provider).await;
            submit(&simulation, best, dependent).await;
            let ready: Vec<_> =
                simulation.pool.ready().map(|transaction| *transaction.hash()).collect();
            assert_eq!(ready, expected);
        }
        let rpc = tests::reads(&simulation);
        let sender = H160::repeat_byte(1);
        assert_eq!(tests::result(&rpc, "eth_getBalance", json!([sender, "latest"])).await, "0x0");
        assert_eq!(
            tests::result(&rpc, "eth_getBalance", json!([sender, "pending"])).await,
            "0xa411"
        );
    }
}

fn parity_runtime(created_code: bool) -> (Native, jsonrpsee::RpcModule<()>) {
    let node = tests::native();
    let simulation = node.simulation();
    let sender = H160::repeat_byte(2);
    let to = H160::repeat_byte(1);
    let gas = sp_core::U256::from(21_000);
    let zero = sp_core::U256::zero();
    let one = sp_core::U256::one();
    let inputs = |destination: Option<H160>, data: &[u8], gas, fees, nonce, estimate| {
        let mut bytes = sender.encode();
        if let Some(to) = destination {
            to.encode_to(&mut bytes);
        }
        (data, one, gas, fees, nonce, estimate, Some(Vec::<(H160, Vec<H256>)>::new()))
            .encode_to(&mut bytes);
        bytes
    };
    let reason = ExitReason::Succeed(ExitSucceed::Returned);
    let call_output = |reason, data: &[u8], used| {
        Ok::<_, DispatchError>((reason, data, used, Vec::<ethereum::Log>::new())).encode()
    };
    let call = call_output(reason.clone(), &[], gas);
    let create =
        Ok::<_, DispatchError>((reason.clone(), to, gas, Vec::<ethereum::Log>::new())).encode();
    let mut exports = exports(4, 2, &[]).to_vec();
    exports.push((
        "EthereumRuntimeRPCApi_account_basic",
        (sp_core::U256::from(42_001), zero).encode(),
    ));
    if created_code {
        exports.push(("EthereumRuntimeRPCApi_account_code_at", vec![42_u8].encode()));
    }
    let call_api = "EthereumRuntimeRPCApi_call";
    let create_api = "EthereumRuntimeRPCApi_create";
    let typed = (Some(one), Some(zero));
    let default = (None, Some(zero));
    let legacy = (None, None);
    let out_of_gas = call_output(ExitReason::Error(ExitError::OutOfGas), &[], gas);
    let revert = |data| call_output(ExitReason::Revert(ExitRevert::Reverted), data, gas);
    let mut cases = vec![
        (call_api, inputs(Some(to), &[], gas, legacy, None, false), call.clone()),
        (call_api, inputs(Some(to), &[], gas, default, None, false), call.clone()),
        (call_api, inputs(Some(to), &[], gas, default, None, true), call.clone()),
        (
            call_api,
            inputs(Some(to), &[], gas, typed, Some(sp_core::U256::from(7)), false),
            call.clone(),
        ),
        (
            create_api,
            inputs(None, &[], gas, typed, Some(sp_core::U256::from(7)), false),
            create.clone(),
        ),
        (
            call_api,
            inputs(Some(to), &[1], sp_core::U256::from(24_000), default, None, true),
            out_of_gas.clone(),
        ),
        (
            call_api,
            inputs(Some(to), &[1], sp_core::U256::from(24_000), default, None, false),
            call_output(reason, &[], sp_core::U256::from(23_900)),
        ),
        (
            call_api,
            inputs(Some(to), &[1], sp_core::U256::from(23_900), default, None, false),
            out_of_gas,
        ),
        (
            call_api,
            inputs(Some(to), &[2], sp_core::U256::from(22_000), legacy, None, false),
            call.clone(),
        ),
        (
            call_api,
            inputs(Some(to), &[3], sp_core::U256::from(22_000), legacy, None, false),
            revert(&[0xBE]),
        ),
    ];
    for measure in [true, false] {
        cases.push((call_api, inputs(Some(to), &[], gas, typed, None, measure), call.clone()));
        cases.push((create_api, inputs(None, &[], gas, typed, None, measure), create.clone()));
        cases.push((
            create_api,
            inputs(None, &[], sp_core::U256::from(22_000), typed, None, measure),
            create.clone(),
        ));
        for data in [[2], [3]] {
            cases.push((
                call_api,
                inputs(Some(to), &data, gas, legacy, None, measure),
                revert(&[0xDE]),
            ));
        }
    }
    let _ = read::import_storage(&node, stored_block(runtime::checking(&exports, &cases)));
    let rpc = tests::connected(simulation.module().unwrap(), &simulation);
    (node, rpc)
}

#[tokio::test]
async fn a_legacy_price_and_two_field_mixtures_use_stock_call_fees() {
    let (_node, rpc) = parity_runtime(true);
    for fields in [
        json!({"gasPrice": "0x1"}),
        json!({"gasPrice": "0x1", "maxFeePerGas": "0x2"}),
        json!({"gasPrice": "0x1", "maxPriorityFeePerGas": "0x2"}),
    ] {
        let mut request = json!({
            "from": H160::repeat_byte(2), "to": H160::repeat_byte(1),
            "gas": "0x5208", "value": "0x1",
        });
        request.as_object_mut().unwrap().extend(fields.as_object().unwrap().clone());
        assert_eq!(tests::result(&rpc, "eth_call", json!([request, "latest"])).await, "0x");
    }
    let request = json!({
        "to": H160::repeat_byte(1), "gas": "0x100000000",
        "maxFeePerGas": "0x1", "maxPriorityFeePerGas": "0x2",
    });
    let params = json!([request, "latest"]);
    let call = tests::response(&rpc, "eth_call", params.clone()).await;
    assert_eq!(call["error"]["code"], -32603);
    assert_eq!(
        call["error"]["message"],
        "Invalid input: `max_priority_fee_per_gas` greater than `max_fee_per_gas`",
    );
    let estimate = tests::response(&rpc, "eth_estimateGas", params).await;
    assert_eq!(estimate["error"]["code"], -32603);
    assert_eq!(
        estimate["error"]["message"],
        "provided gas limit is too high (can be up to 10x the block gas limit)",
    );
}

#[tokio::test]
async fn a_maximum_fee_alone_does_not_cap_the_estimate() {
    let (_node, rpc) = parity_runtime(true);
    let request = json!({
        "from": H160::repeat_byte(2), "to": H160::repeat_byte(1),
        "gas": "0x5208", "value": "0x1", "maxFeePerGas": "0xa411",
    });
    assert_eq!(tests::result(&rpc, "eth_estimateGas", json!([request, "latest"])).await, "0x5208");
}

#[tokio::test]
async fn estimates_omit_the_nonce_in_both_modes_for_calls_and_creation() {
    let (_node, rpc) = parity_runtime(true);
    for (to, call_result) in [(Some(H160::repeat_byte(1)), "0x"), (None, "0x2a")] {
        let request = json!({
            "from": H160::repeat_byte(2), "to": to, "value": "0x1", "gas": "0x5208",
            "maxFeePerGas": "0x1", "maxPriorityFeePerGas": "0x0", "nonce": "0x7",
        });
        let params = json!([request, "latest"]);
        assert_eq!(tests::result(&rpc, "eth_call", params.clone()).await, call_result);
        assert_eq!(tests::result(&rpc, "eth_estimateGas", params).await, "0x5208");
    }
}

#[test]
fn ordinary_upper_probe_keeps_its_verified_gas_when_used_gas_is_insufficient() {
    // The blocking worker's log subscriber is process-wide.
    shukuzo_test_utils::process::alone(|| {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        runtime.block_on(async {
            let passed = "estimate::ordinary-probe-passed";
            let failed = "estimate::ordinary-probe-failed";
            let sufficient = 27_000;
            assert_eq!([levels::logged_calls(passed), levels::logged_calls(failed)], [0, 0]);
            {
                let (_node, rpc) = parity_runtime(true);
                let request = json!({
                    "from": H160::repeat_byte(2), "to": H160::repeat_byte(1), "value": "0x1",
                    "gas": "0x5dc0", "input": "0x01",
                });
                assert_eq!(
                    tests::result(&rpc, "eth_estimateGas", json!([request, "latest"])).await,
                    "0x5dc0"
                );
            }
            let node = tests::native();
            let code = midpoint_runtime([passed, failed], sufficient);
            let _ = read::import_storage(&node, stored_block(code));
            let simulation = node.simulation();
            let rpc = tests::connected(simulation.module().unwrap(), &simulation);
            let request = json!({"to": H160::repeat_byte(1), "gas": "0x6d60"});
            assert_eq!(
                tests::result(&rpc, "eth_estimateGas", json!([request, "latest"])).await,
                format!("{sufficient:#x}"),
            );
            // 28,000 and 27,000 pass. 26,000, 26,500, and 26,750 fail. Five probes fit the bound.
            assert_eq!([levels::logged_calls(passed), levels::logged_calls(failed)], [2, 3]);
        });
    });
}

/// `code` over a state whose stored Ethereum block is the common empty block.
fn stored_block(code: Vec<u8>) -> StorageCollection {
    read::committing(
        code,
        &[(
            shukuzo_core::block::ethereum::CURRENT_BLOCK,
            Some(tests::block::number::populated(11, 0).encode()),
        )],
    )
}

fn midpoint_runtime(targets: [&str; 2], sufficient: u32) -> Vec<u8> {
    let mut data = runtime::Segment::default();
    let functions = data.exports(&exports(4, 2, &[]));
    let [passed, failed] = targets.map(|target| data.put(target.as_bytes()));
    let used = sp_core::U256::from(26_000);
    let [success, failure] =
        [ExitReason::Succeed(ExitSucceed::Returned), ExitReason::Error(ExitError::OutOfGas)].map(
            |reason| {
                data.put(
                    &Ok::<_, DispatchError>((
                        reason,
                        Vec::<u8>::new(),
                        used,
                        Vec::<ethereum::Log>::new(),
                    ))
                    .encode(),
                )
            },
        );
    let gas_offset =
        (H160::zero(), H160::zero(), Vec::<u8>::new(), sp_core::U256::zero()).encoded_size();
    data.module(
        r#"(import "env" "ext_logging_log_version_1" (func $log (param i32 i64 i64)))"#,
        &format!(
            r#"{functions}
            (func (export "EthereumRuntimeRPCApi_call") (param $input i32) (param i32) (result i64)
                (if (i32.ge_u (i32.load offset={gas_offset} (local.get $input)) (i32.const {sufficient}))
                    (then
                        (call $log (i32.const 2) (i64.const {passed}) (i64.const {passed}))
                        (return (i64.const {success}))))
                (call $log (i32.const 2) (i64.const {failed}) (i64.const {failed}))
                (i64.const {failure}))"#
        ),
    )
}

#[tokio::test]
async fn the_capped_revert_checks_the_requested_gas_allowance_once_more() {
    let (_node, rpc) = parity_runtime(true);
    let mut request = json!({
        "from": H160::repeat_byte(2), "to": H160::repeat_byte(1), "value": "0x1",
        "gas": "0x55f0", "gasPrice": "0x2", "input": "0x02",
    });
    let error = tests::response(&rpc, "eth_estimateGas", json!([request, "latest"])).await;
    assert_eq!(error["error"]["code"], -32603);
    assert_eq!(error["error"]["message"], "gas required exceeds allowance 21000");

    request["input"] = json!("0x03");
    let error = tests::response(&rpc, "eth_estimateGas", json!([request, "latest"])).await;
    assert_eq!(error["error"]["data"], "0xbe");
    request["gas"] = json!("0x5208");
    let error = tests::response(&rpc, "eth_estimateGas", json!([request, "latest"])).await;
    assert_eq!(error["error"]["data"], "0xde");
}

#[tokio::test]
async fn creation_estimate_verifies_gas_without_reading_the_created_code() {
    let (_node, rpc) = parity_runtime(false);
    let request = json!({
        "from": H160::repeat_byte(2), "value": "0x1", "gas": "0x55f0",
        "maxFeePerGas": "0x1", "maxPriorityFeePerGas": "0x0", "nonce": "0x7",
    });
    assert_eq!(tests::result(&rpc, "eth_estimateGas", json!([request, "latest"])).await, "0x5208");
}

#[tokio::test]
async fn a_pending_transaction_poll_filters_the_waiting_extrinsics_of_a_block_in_one_call() {
    let node = tests::native();
    let simulation = node.simulation();
    let waiting = [development::extrinsic(7), development::extrinsic(8)];
    let found = tests::block::raw::typed(1).transactions;
    let mut calls = vec![(
        "EthereumRuntimeRPCApi_extrinsic_filter",
        waiting.each_ref().to_vec().encode(),
        found.encode(),
    )];
    for (tag, transaction) in waiting.iter().enumerate() {
        calls.push((
            "TaggedTransactionQueue_validate_transaction",
            (TransactionSource::Local, transaction).encode(),
            TransactionValidity::Ok(ValidTransaction {
                provides: vec![vec![u8::try_from(tag).unwrap()]],
                ..ValidTransaction::default()
            })
            .encode(),
        ));
    }
    let best = read::import(&node, runtime::checking(&exports(6, 2, &[]), &calls)).hash();
    node.maintain_best(best).await;
    let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
    let mut filters = node.filters(&tasks);
    let _ = filters.extensions_mut().insert(tests::response_limit());
    let _ = filters.extensions_mut().insert(tests::whole_response());
    let id = tests::result(&filters, "eth_newPendingTransactionFilter", json!([])).await;
    let mut promoted = simulation.pool.subscribe_ready();
    let expected_count = waiting.len();
    for transaction in waiting {
        submit(&simulation, best, transaction).await;
    }
    for _ in 0..expected_count {
        let _ = shukuzo_test_utils::wait::completed(
            "pending promotion reaches filter",
            promoted.recv(),
        )
        .await
        .unwrap();
    }
    let hashes: Vec<_> = found.iter().map(ethereum::TransactionV3::hash).collect();
    assert_eq!(tests::result(&filters, "eth_getFilterChanges", json!([id])).await, json!(hashes));
    assert_eq!(node.memo.executions(), 1);
}

#[tokio::test]
async fn pending_filter_stops_before_filtering_later_blocks_once_the_limit_is_exceeded() {
    let node = tests::native();
    let simulation = node.simulation();
    let first_tx = development::extrinsic(1);
    let second_tx = development::extrinsic(2);
    let found = tests::block::raw::typed(1).transactions;
    let calls = |tx: &OpaqueExtrinsic, tag: u8| {
        vec![
            ("EthereumRuntimeRPCApi_extrinsic_filter", vec![tx].encode(), found.encode()),
            (
                "TaggedTransactionQueue_validate_transaction",
                (TransactionSource::Local, tx).encode(),
                TransactionValidity::Ok(ValidTransaction {
                    provides: vec![vec![tag]],
                    ..ValidTransaction::default()
                })
                .encode(),
            ),
        ]
    };
    let first_block =
        read::import(&node, runtime::checking(&exports(6, 2, &[]), &calls(&first_tx, 1))).hash();
    node.maintain_best(first_block).await;
    let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
    let mut filters = node.filters(&tasks);
    let _ = filters
        .extensions_mut()
        .insert(crate::rpc::answer::tests::response(128, &jsonrpsee::types::Id::Number(1)));
    let id = tests::result(&filters, "eth_newPendingTransactionFilter", json!([])).await;
    let mut promoted = simulation.pool.subscribe_ready();
    submit(&simulation, first_block, first_tx).await;
    let _ = shukuzo_test_utils::wait::completed("first promotion", promoted.recv()).await.unwrap();

    let second_block =
        read::import(&node, runtime::checking(&exports(6, 2, &[]), &calls(&second_tx, 2))).hash();
    node.maintain_best(second_block).await;
    submit(&simulation, second_block, second_tx).await;
    let _ = shukuzo_test_utils::wait::completed("second promotion", promoted.recv()).await.unwrap();

    let answer = tests::response(&filters, "eth_getFilterChanges", json!([id])).await;
    assert_eq!(answer["error"]["code"], jsonrpsee::types::error::OVERSIZED_RESPONSE_CODE);
    assert_eq!(node.memo.executions(), 1);
}

#[tokio::test]
async fn pending_transaction_subscribers_share_one_filter_execution() {
    let node = tests::native();
    let simulation = node.simulation();
    let transaction = development::extrinsic(7);
    let found = tests::block::raw::typed(1).transactions;
    let calls = [
        ("EthereumRuntimeRPCApi_extrinsic_filter", vec![&transaction].encode(), found.encode()),
        (
            "TaggedTransactionQueue_validate_transaction",
            (TransactionSource::Local, &transaction).encode(),
            TransactionValidity::Ok(ValidTransaction {
                provides: vec![vec![7]],
                ..ValidTransaction::default()
            })
            .encode(),
        ),
    ];
    let best = read::import(&node, runtime::checking(&exports(6, 2, &[]), &calls)).hash();
    node.maintain_best(best).await;
    let mut module = crate::rpc::eth::subscriptions::module(
        node.calls(),
        Arc::clone(&simulation.pool),
        Arc::clone(&node.remote.system),
        crate::rpc::eth::filters::Owner {
            maximum: 4,
            budget: crate::rpc::server::tests::input().unwrap(),
        },
        crate::rpc::tests::clock,
    )
    .unwrap();
    crate::rpc::server::outlet::tests::serve(&mut module, "eth_subscribe");
    let mut subscribers = Vec::new();
    for _ in 0..128 {
        subscribers
            .push(module.subscribe("eth_subscribe", ["newPendingTransactions"], 4).await.unwrap());
    }
    submit(&simulation, best, transaction).await;
    for subscriber in &mut subscribers {
        for expected in &found {
            let (sent, _) = shukuzo_test_utils::wait::completed(
                "the pending Ethereum transaction",
                subscriber.next::<Value>(),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(sent, json!(expected.hash()));
        }
    }
    assert_eq!(node.memo.executions(), 1);
}
