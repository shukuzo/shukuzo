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

use crate::rpc::{Node, system};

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
const APIS: [(&str, u32); 7] = [
    ("DelegateInfoRuntimeApi", 1),
    ("StakeInfoRuntimeApi", 1),
    ("NeuronInfoRuntimeApi", 1),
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

fn calls(cases: &[Case], base: u64) -> Vec<(&'static str, Vec<u8>, Vec<u8>)> {
    cases
        .iter()
        .enumerate()
        .map(|(index, case)| (case.api, case.input.clone(), (base - index as u64).encode()))
        .collect()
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
    let document = include_str!("../../../../../docs/OPERATING.md");
    let section = document.split("\n## Subtensor queries\n").nth(1).unwrap();
    let mut request: Value =
        serde_json::from_str(section.split("-d '").nth(1).unwrap().split('\'').next().unwrap())
            .unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let cases = cases();
    let node = system::start_code(
        directory.path(),
        generated::runtime_calls(&APIS, &calls(&cases, u64::MAX)),
    );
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
async fn subtensor_numbers_use_the_named_historical_state() {
    let directory = shukuzo_test_utils::directory::scratch();
    let numbers = cases();
    let encoded = bytes::cases();
    let optional = results::cases();
    let mut initial = calls(&numbers, 100);
    initial.extend(bytes::calls(&encoded, bytes::returns(None, 0)));
    initial.extend(results::calls(None, &[]));
    let original = generated::runtime_calls(&APIS, &initial);
    let node = system::start_code(directory.path(), original.clone());
    let genesis = node.client.header(node.client.info().genesis_hash).unwrap().unwrap();
    let mut state = InMemoryBackend::<BlakeTwo256>::from((
        BTreeMap::from([(sp_storage::well_known_keys::CODE.to_vec(), original)]),
        StateVersion::V1,
    ));
    let mut updated = calls(&numbers, 200);
    updated.extend(bytes::calls(
        &encoded,
        bytes::returns(Some(AccountId32::new([255; 32])), u64::MAX),
    ));
    updated.extend(results::calls(Some(u16::MAX), &[(7, u64::MAX), (0, 0)]));
    let next = generated::runtime_calls(&APIS, &updated);
    let head = node.import(
        &genesis,
        &mut state,
        crate::rpc::writes(None, &[(sp_storage::well_known_keys::CODE, Some(&next))]),
        NewBlockState::Best,
    );
    assert_eq!(node.client.info().best_hash, head.hash());
    let check = async |case: &Case, earlier: Value, later: Value| {
        assert_ne!(earlier, later);
        for named in [false, true] {
            for (at, expected) in [
                (Some(json!(genesis.hash())), &earlier),
                (Some(json!(head.hash())), &later),
                (None, &later),
            ] {
                assert_answer(&node, case.method, parameters(case, at, named), expected).await;
            }
        }
    };
    for case in &numbers {
        check(case, answer(&node, case, genesis.hash()), answer(&node, case, head.hash())).await;
    }
    for case in &optional {
        check(
            case,
            results::answer(&node, case, genesis.hash()),
            results::answer(&node, case, head.hash()),
        )
        .await;
    }
    for (case, decode) in &encoded {
        check(
            case,
            bytes::answer(&node, case, *decode, genesis.hash()),
            bytes::answer(&node, case, *decode, head.hash()),
        )
        .await;
    }
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subtensor_numbers_preserve_parameter_and_runtime_errors() {
    let directory = shukuzo_test_utils::directory::scratch();
    let numbers = cases();
    let optional = results::cases();
    let encoded = bytes::cases();
    let mut valid = calls(&numbers, 100);
    valid.extend(results::calls(None, &[]));
    valid.extend(bytes::calls(&encoded, bytes::returns(None, 0)));
    let node = system::start_code(directory.path(), generated::runtime_calls(&APIS, &valid));
    let error = AccountId32::decode(&mut &[1_u8, 2, 3][..]).unwrap_err();
    for method in ["delegateInfo_getDelegate", "delegateInfo_getDelegated"] {
        let refused = node.call(method, json!([[1, 2, 3]])).await;
        assert_eq!(
            refused["error"],
            json!({"code": 1, "message": format!("Unable to get delegates info: {error:?}")}),
            "{method}"
        );
    }

    for case in numbers.iter().chain(&optional) {
        let mut invalid = case.values.clone();
        if invalid.is_empty() {
            invalid.push(Value::Bool(false));
        } else {
            invalid[0] = Value::Bool(false);
        }
        let refused = node.call(case.method, json!(invalid)).await;
        assert_eq!(refused["error"]["code"], -32602);
    }
    let check = async |node: &Node, case: &Case, at: H256, selector: Option<Value>| {
        let error = node
            .rpc
            .remote_client()
            .executor()
            .call(at, case.api, &case.input, CallContext::Offchain)
            .unwrap_err();
        let error = sp_api::ApiError::from(error);
        let refused = node.call(case.method, parameters(case, selector, false)).await;
        assert_eq!(
            refused["error"],
            json!({"code":1, "message":format!("{}: {error:?}", case.error)})
        );
    };
    let unknown = H256::repeat_byte(99);
    for case in numbers.iter().chain(&optional).chain(encoded.iter().map(|(case, _)| case)) {
        check(&node, case, unknown, Some(json!(unknown))).await;
    }
    node.shutdown().await;
    let directory = shukuzo_test_utils::directory::scratch();
    let mut wrong = Vec::new();
    for case in &numbers {
        let mut input = case.input.clone();
        input.push(0);
        wrong.push((case.api, input, 100_u64.encode()));
    }
    for (api, mut input, value) in bytes::calls(&encoded, bytes::returns(None, 0)) {
        input.push(255);
        wrong.push((api, input, value));
    }
    let node = system::start_code(directory.path(), generated::runtime_calls(&APIS, &wrong));
    let best = node.client.info().best_hash;
    for case in numbers.iter().chain(encoded.iter().map(|(case, _)| case)) {
        check(&node, case, best, None).await;
    }
    node.shutdown().await;
    let directory = shukuzo_test_utils::directory::scratch();
    let mut malformed =
        numbers.iter().map(|case| (case.api, case.input.clone(), vec![])).collect::<Vec<_>>();
    malformed
        .extend([(optional[0].api, ().encode(), vec![2]), (optional[1].api, ().encode(), vec![3])]);
    let node = system::start_code(directory.path(), generated::runtime_calls(&APIS, &malformed));
    for (case, (_, _, raw)) in numbers.iter().chain(&optional).zip(malformed) {
        let error = if case.api == optional[0].api {
            Option::<u16>::decode(&mut &raw[..]).unwrap_err()
        } else if case.api == optional[1].api {
            Vec::<(u16, u64)>::decode(&mut &raw[..]).unwrap_err()
        } else {
            u64::decode(&mut &raw[..]).unwrap_err()
        };
        let error = sp_api::ApiError::FailedToDecodeReturnValue { function: case.api, error, raw };
        let refused = node.call(case.method, parameters(case, None, false)).await;
        assert_eq!(
            refused["error"],
            json!({"code":1,"message":format!("{}: {error:?}",case.error)})
        );
    }
    node.shutdown().await;
}
