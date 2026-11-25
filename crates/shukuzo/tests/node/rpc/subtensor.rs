use std::collections::{BTreeMap, BTreeSet};

use parity_scale_codec::{Decode as _, DecodeAll as _, Encode as _};
use sc_client_api::backend::NewBlockState;
use sc_client_api::{CallExecutor as _, ExecutorProvider as _, HeaderBackend as _};
use serde_json::{Value, json};
use shukuzo_test_support::generated;
use sp_core::H256;
use sp_core::crypto::AccountId32;
use sp_core::traits::CallContext;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::InMemoryBackend;
use sp_storage::StateVersion;
use sp_storage::well_known_keys::CODE;

use crate::rpc::system::{start_code, start_code_with_serving};
use crate::rpc::{Node, writes};

mod bytes;
mod results;

const METHODS: [&str; 41] = [
    "delegateInfo_getDelegates",
    "delegateInfo_getDelegate",
    "delegateInfo_getDelegated",
    "neuronInfo_getNeuronsLite",
    "neuronInfo_getNeuronLite",
    "neuronInfo_getNeurons",
    "neuronInfo_getNeuron",
    "subnetInfo_getSubnetInfo",
    "subnetInfo_getSubnetsInfo",
    "subnetInfo_getSubnetInfo_v2",
    "subnetInfo_getSubnetsInfo_v2",
    "subnetInfo_getSubnetHyperparams",
    "subnetInfo_getSubnetHyperparamsV2",
    "subnetInfo_getAllDynamicInfo",
    "subnetInfo_getDynamicInfo",
    "subnetInfo_getAllMetagraphs",
    "subnetInfo_getMetagraph",
    "subnetInfo_getAllMechagraphs",
    "subnetInfo_getMechagraph",
    "subnetInfo_getSubnetState",
    "subnetInfo_getBlockEmission",
    "subnetInfo_getLockCost",
    "subnetInfo_getSelectiveMetagraph",
    "subnetInfo_getColdkeyAutoStakeHotkey",
    "subnetInfo_getSubnetEmissionWeights",
    "subnetInfo_getSelectiveMechagraph",
    "subnetInfo_getSubnetToPrune",
    "subnetInfo_getSubnetAccountId",
    "stakeInfo_getColdkeyLock",
    "betaBasket_getStakerOwed",
    "betaBasket_getStakerValidatorOwed",
    "betaBasket_getValidatorNav",
    "betaBasket_getValidatorBasket",
    "betaBasket_getTotalNav",
    "betaBasket_getValidatorSummary",
    "betaBasket_getAllBaskets",
    "betaBasket_getStakerPositions",
    "swap_currentAlphaPrice",
    "swap_currentAlphaPriceAll",
    "swap_simSwapTaoForAlpha",
    "swap_simSwapAlphaForTao",
];
const APIS: [(&str, u32); 4] = [
    ("SubnetInfoRuntimeApi", 3),
    ("SubnetRegistrationRuntimeApi", 1),
    ("BetaBasketRuntimeApi", 1),
    ("SwapRuntimeApi", 1),
];

struct Case {
    method: &'static str,
    api: &'static str,
    names: &'static [&'static str],
    values: Vec<Value>,
    input: Vec<u8>,
    error: &'static str,
}

pub(crate) fn method_names() -> impl Iterator<Item = &'static str> {
    cases()
        .into_iter()
        .map(|case| case.method)
        .chain(results::method_names())
        .chain(bytes::method_names())
}

fn cases() -> [Case; 7] {
    let hotkey = AccountId32::new([7; 32]);
    let coldkey = AccountId32::new([9; 32]);
    [
        Case {
            method: "subnetInfo_getBlockEmission",
            api: "SubnetInfoRuntimeApi_get_block_emission",
            names: &[],
            values: vec![],
            input: ().encode(),
            error: "Unable to get block emission",
        },
        Case {
            method: "subnetInfo_getLockCost",
            api: "SubnetRegistrationRuntimeApi_get_network_registration_cost",
            names: &[],
            values: vec![],
            input: ().encode(),
            error: "Unable to get subnet lock cost",
        },
        Case {
            method: "betaBasket_getStakerOwed",
            api: "BetaBasketRuntimeApi_get_root_basket_owed",
            names: &["coldkey"],
            values: vec![json!(coldkey)],
            input: coldkey.encode(),
            error: "Unable to get root basket owed",
        },
        Case {
            method: "betaBasket_getStakerValidatorOwed",
            api: "BetaBasketRuntimeApi_get_basket_payout",
            names: &["hotkey", "coldkey"],
            values: vec![json!(hotkey), json!(coldkey)],
            input: (&hotkey, &coldkey).encode(),
            error: "Unable to get staker validator owed",
        },
        Case {
            method: "betaBasket_getValidatorNav",
            api: "BetaBasketRuntimeApi_get_validator_basket_nav",
            names: &["hotkey"],
            values: vec![json!(hotkey)],
            input: hotkey.encode(),
            error: "Unable to get validator basket NAV",
        },
        Case {
            method: "betaBasket_getTotalNav",
            api: "BetaBasketRuntimeApi_get_root_basket_total_nav",
            names: &[],
            values: vec![],
            input: ().encode(),
            error: "Unable to get total basket NAV",
        },
        Case {
            method: "swap_currentAlphaPrice",
            api: "SwapRuntimeApi_current_alpha_price",
            names: &["netuid"],
            values: vec![json!(u16::MAX)],
            input: u16::MAX.encode(),
            error: "Unable to get current alpha price",
        },
    ]
}

fn code(cases: &[Case], base: u64) -> Vec<u8> {
    let calls = cases
        .iter()
        .enumerate()
        .map(|(index, case)| (case.api, case.input.clone(), (base - index as u64).encode()))
        .collect::<Vec<_>>();
    generated::runtime_calls(&APIS, &calls)
}

fn parameters(case: &Case, at: Option<Value>, named: bool) -> Value {
    if named {
        let mut values = case
            .names
            .iter()
            .zip(&case.values)
            .map(|(name, value)| ((*name).to_owned(), value.clone()))
            .collect::<serde_json::Map<_, _>>();
        if let Some(at) = at {
            let _ = values.insert("at".into(), at);
        }
        Value::Object(values)
    } else {
        let mut values = case.values.clone();
        values.extend(at);
        Value::Array(values)
    }
}

fn answer(node: &Node, case: &Case, at: H256) -> Value {
    let bytes =
        node.client.executor().call(at, case.api, &case.input, CallContext::Offchain).unwrap();
    let value = u64::decode_all(&mut &bytes[..]).unwrap();
    assert_eq!(value.encode(), bytes);
    json!(value)
}

async fn assert_answer(node: &Node, method: &str, params: Value, expected: &Value) {
    let actual = node.call(method, params).await;
    assert_eq!(actual, json!({"jsonrpc":"2.0", "id":1, "result":expected}), "{method}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subtensor_numbers_match_runtime_answers_and_registered_names() {
    let document = include_str!("../../../../../docs/QUERYING.md");
    let section = document.split("\n## Subtensor queries\n").nth(1).unwrap();
    let mut request: Value =
        serde_json::from_str(section.split("-d '").nth(1).unwrap().split('\'').next().unwrap())
            .unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let cases = cases();
    let node = start_code(directory.path(), code(&cases, u64::MAX));
    let best = node.client.info().best_hash;
    assert_eq!(request["params"][0], "BLOCK_HASH");
    request["params"][0] = json!(best);
    let method = request["method"].as_str().unwrap();
    let case = cases.iter().find(|case| case.method == method).unwrap();
    let expected = answer(&node, case, best);
    assert_answer(&node, method, request["params"].clone(), &expected).await;
    for case in &cases {
        let expected = answer(&node, case, best);
        for named in [false, true] {
            for at in [None, Some(Value::Null), Some(json!(best))] {
                assert_answer(&node, case.method, parameters(case, at, named), &expected).await;
            }
        }
    }
    let methods = node.call("rpc_methods", json!([])).await;
    let methods = methods["result"]["methods"].as_array().unwrap();
    assert_eq!(METHODS.into_iter().collect::<BTreeSet<_>>().len(), 41);
    let served = methods
        .iter()
        .map(|name| name.as_str().unwrap())
        .filter(|name| METHODS.contains(name))
        .collect::<Vec<_>>();
    let expected = method_names().collect::<BTreeSet<_>>();
    assert_eq!(served.len(), expected.len());
    assert_eq!(served.into_iter().collect::<BTreeSet<_>>(), expected);
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subtensor_numbers_answer_uncached_with_one_serving_permit() {
    let directory = shukuzo_test_utils::directory::scratch();
    let cases = cases();
    let node = start_code_with_serving(directory.path(), code(&cases, 100), 1);
    let best = node.client.info().best_hash;
    let mut results = Vec::new();
    for case in &cases {
        let expected = answer(&node, case, best);
        let actual = node.call(case.method, parameters(case, None, false)).await;
        results.push((case.method, expected, actual));
    }
    node.shutdown().await;
    for (method, expected, actual) in results {
        assert_eq!(actual, json!({"jsonrpc":"2.0", "id":1, "result":expected}), "{method}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subtensor_numbers_use_the_named_historical_state() {
    let directory = shukuzo_test_utils::directory::scratch();
    let cases = cases();
    let original = code(&cases, 100);
    let node = start_code(directory.path(), original.clone());
    let genesis = node.client.header(node.client.info().genesis_hash).unwrap().unwrap();
    let mut state = InMemoryBackend::<BlakeTwo256>::from((
        BTreeMap::from([(CODE.to_vec(), original)]),
        StateVersion::V1,
    ));
    let next = code(&cases, 200);
    let head = node.import(
        &genesis,
        &mut state,
        writes(None, &[(CODE, Some(&next))]),
        NewBlockState::Best,
    );
    assert_eq!(node.client.info().best_hash, head.hash());
    for case in &cases {
        let earlier = answer(&node, case, genesis.hash());
        let later = answer(&node, case, head.hash());
        assert_ne!(earlier, later);
        assert_answer(
            &node,
            case.method,
            parameters(case, Some(json!(genesis.hash())), false),
            &earlier,
        )
        .await;
        assert_answer(
            &node,
            case.method,
            parameters(case, Some(json!(head.hash())), false),
            &later,
        )
        .await;
        assert_answer(&node, case.method, parameters(case, None, false), &later).await;
    }
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subtensor_numbers_preserve_execution_errors() {
    let directory = shukuzo_test_utils::directory::scratch();
    let cases = cases();
    let calls = cases
        .iter()
        .map(|case| {
            let mut input = case.input.clone();
            input.push(0);
            (case.api, input, 100_u64.encode())
        })
        .collect::<Vec<_>>();
    let node = start_code(directory.path(), generated::runtime_calls(&APIS, &calls));
    let best = node.client.info().best_hash;
    for case in &cases {
        let error = node
            .client
            .executor()
            .call(best, case.api, &case.input, CallContext::Offchain)
            .unwrap_err();
        let error = sp_api::ApiError::from(error);
        let refused = node.call(case.method, parameters(case, None, false)).await;
        assert_eq!(
            refused["error"],
            json!({"code":1, "message":format!("{}: {error:?}", case.error)}),
        );
    }
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subtensor_numbers_preserve_parameter_and_runtime_errors() {
    let directory = shukuzo_test_utils::directory::scratch();
    let cases = cases();
    let node = start_code(directory.path(), code(&cases, 100));
    let unknown = H256::repeat_byte(99);
    for case in &cases {
        let mut invalid = case.values.clone();
        if invalid.is_empty() {
            invalid.push(Value::Bool(false));
        } else {
            invalid[0] = Value::Bool(false);
        }
        let refused = node.call(case.method, json!(invalid)).await;
        assert_eq!(refused["error"]["code"], -32602);
        let error = node
            .client
            .executor()
            .call(unknown, case.api, &case.input, CallContext::Offchain)
            .unwrap_err();
        let error = sp_api::ApiError::from(error);
        let refused = node.call(case.method, parameters(case, Some(json!(unknown)), false)).await;
        assert_eq!(
            refused["error"],
            json!({"code":1, "message":format!("{}: {error:?}", case.error)})
        );
    }
    node.shutdown().await;
    let directory = shukuzo_test_utils::directory::scratch();
    let calls = cases.iter().map(|case| (case.api, case.input.clone(), vec![])).collect::<Vec<_>>();
    let node = start_code(directory.path(), generated::runtime_calls(&APIS, &calls));
    for case in &cases {
        let error = sp_api::ApiError::FailedToDecodeReturnValue {
            function: case.api,
            error: u64::decode(&mut &[][..]).unwrap_err(),
            raw: vec![],
        };
        let refused = node.call(case.method, parameters(case, None, false)).await;
        assert_eq!(
            refused["error"],
            json!({"code":1, "message":format!("{}: {error:?}", case.error)})
        );
    }
    node.shutdown().await;
}
