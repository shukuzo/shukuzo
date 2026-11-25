use crate::rpc::subtensor::{Case, assert_answer, parameters};
use crate::rpc::system::{start_code, start_code_with_serving};
use crate::rpc::{Node, writes};
use parity_scale_codec::{Decode as _, DecodeAll as _, Encode as _};
use sc_client_api::backend::NewBlockState;
use sc_client_api::{CallExecutor as _, ExecutorProvider as _, HeaderBackend as _};
use serde_json::{Value, json};
use shukuzo_test_support::generated;
use sp_core::H256;
use sp_core::traits::CallContext;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::InMemoryBackend;
use sp_storage::StateVersion;
use sp_storage::well_known_keys::CODE;
use std::collections::BTreeMap;

const APIS: [(&str, u32); 2] = [("SubnetInfoRuntimeApi", 3), ("SwapRuntimeApi", 1)];
const SUBNET: &str = "SubnetInfoRuntimeApi_get_subnet_to_prune";
const PRICES: &str = "SwapRuntimeApi_current_alpha_price_all";

fn cases() -> [Case; 2] {
    [
        Case {
            method: "subnetInfo_getSubnetToPrune",
            api: SUBNET,
            names: &[],
            values: vec![],
            input: ().encode(),
            error: "Unable to get subnet to prune",
        },
        Case {
            method: "swap_currentAlphaPriceAll",
            api: PRICES,
            names: &[],
            values: vec![],
            input: ().encode(),
            error: "Unable to get all current alpha prices",
        },
    ]
}

pub(crate) fn method_names() -> impl Iterator<Item = &'static str> {
    cases().into_iter().map(|case| case.method)
}

fn code(subnet: Option<u16>, prices: &[(u16, u64)]) -> Vec<u8> {
    generated::runtime_calls(
        &APIS,
        &[(SUBNET, ().encode(), subnet.encode()), (PRICES, ().encode(), prices.encode())],
    )
}

fn expected(case: &Case, bytes: &[u8]) -> Value {
    if case.api == SUBNET {
        let value = Option::<u16>::decode_all(&mut &bytes[..]).unwrap();
        assert_eq!(value.encode(), bytes);
        json!(value)
    } else {
        let values = Vec::<(u16, u64)>::decode_all(&mut &bytes[..]).unwrap();
        assert_eq!(values.encode(), bytes);
        json!(
            values
                .into_iter()
                .map(|(netuid, price)| json!({"netuid":netuid, "price":price}))
                .collect::<Vec<_>>()
        )
    }
}

fn answer(node: &Node, case: &Case, at: H256) -> Value {
    let bytes =
        node.client.executor().call(at, case.api, &case.input, CallContext::Offchain).unwrap();
    expected(case, &bytes)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn optional_subnet_and_prices_match_runtime_answers() {
    for (subnet, prices) in [
        (None, vec![]),
        (Some(0), vec![(0, 0)]),
        (Some(u16::MAX), vec![(7, 17), (0, u64::MAX), (u16::MAX, 0)]),
    ] {
        let directory = shukuzo_test_utils::directory::scratch();
        let node = start_code(directory.path(), code(subnet, &prices));
        let best = node.client.info().best_hash;
        for case in &cases() {
            let expected = answer(&node, case, best);
            for named in [false, true] {
                for at in [None, Some(Value::Null), Some(json!(best))] {
                    assert_answer(&node, case.method, parameters(case, at, named), &expected).await;
                }
            }
        }
        let methods = node.call("rpc_methods", json!([])).await;
        let methods = methods["result"]["methods"].as_array().unwrap();
        for method in method_names() {
            assert_eq!(methods.iter().filter(|name| *name == method).count(), 1);
        }
        node.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn optional_subnet_and_prices_answer_uncached_with_one_permit() {
    let directory = shukuzo_test_utils::directory::scratch();
    let node = start_code_with_serving(directory.path(), code(Some(u16::MAX), &[(0, u64::MAX)]), 1);
    let best = node.client.info().best_hash;
    let mut answers = Vec::new();
    for case in &cases() {
        let expected = answer(&node, case, best);
        let actual = node.call(case.method, parameters(case, None, false)).await;
        answers.push((case.method, expected, actual));
    }
    node.shutdown().await;
    for (method, expected, actual) in answers {
        assert_eq!(actual, json!({"jsonrpc":"2.0", "id":1, "result":expected}), "{method}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn optional_subnet_and_prices_use_the_named_historical_state() {
    let directory = shukuzo_test_utils::directory::scratch();
    let original = code(None, &[]);
    let node = start_code(directory.path(), original.clone());
    let genesis = node.client.header(node.client.info().genesis_hash).unwrap().unwrap();
    let mut state = InMemoryBackend::<BlakeTwo256>::from((
        BTreeMap::from([(CODE.to_vec(), original)]),
        StateVersion::V1,
    ));
    let next = code(Some(u16::MAX), &[(7, u64::MAX), (0, 0)]);
    let head = node.import(
        &genesis,
        &mut state,
        writes(None, &[(CODE, Some(&next))]),
        NewBlockState::Best,
    );
    assert_eq!(node.client.info().best_hash, head.hash());
    for case in &cases() {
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
async fn optional_subnet_and_prices_preserve_parameter_and_runtime_errors() {
    let directory = shukuzo_test_utils::directory::scratch();
    let node = start_code(directory.path(), code(None, &[]));
    let unknown = H256::repeat_byte(99);
    for case in &cases() {
        let invalid = node.call(case.method, json!([false])).await;
        assert_eq!(invalid["error"]["code"], -32602);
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
    let calls = [(SUBNET, ().encode(), vec![2]), (PRICES, ().encode(), vec![3])];
    let node = start_code(directory.path(), generated::runtime_calls(&APIS, &calls));
    for case in &cases() {
        let (raw, error) = if case.api == SUBNET {
            let raw = vec![2];
            let error = Option::<u16>::decode(&mut &raw[..]).unwrap_err();
            (raw, error)
        } else {
            let raw = vec![3];
            let error = Vec::<(u16, u64)>::decode(&mut &raw[..]).unwrap_err();
            (raw, error)
        };
        let error = sp_api::ApiError::FailedToDecodeReturnValue { function: case.api, raw, error };
        let refused = node.call(case.method, parameters(case, None, false)).await;
        assert_eq!(
            refused["error"],
            json!({"code":1, "message":format!("{}: {error:?}", case.error)})
        );
    }
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn optional_subnet_and_prices_decode_the_return_prefix() {
    let directory = shukuzo_test_utils::directory::scratch();
    let mut subnet = Some(0_u16).encode();
    subnet.extend_from_slice(&[11, 12]);
    let mut prices = vec![(u16::MAX, u64::MAX)].encode();
    prices.extend_from_slice(&[13, 14]);
    let calls = [(SUBNET, ().encode(), subnet), (PRICES, ().encode(), prices)];
    let node = start_code(directory.path(), generated::runtime_calls(&APIS, &calls));
    let cases = cases();
    assert_answer(&node, cases[0].method, json!([]), &json!(0)).await;
    assert_answer(
        &node,
        cases[1].method,
        json!([]),
        &json!([{"netuid":u16::MAX, "price":u64::MAX}]),
    )
    .await;
    node.shutdown().await;
}
