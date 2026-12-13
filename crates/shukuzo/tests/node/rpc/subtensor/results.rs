use parity_scale_codec::{DecodeAll as _, Encode as _};
use sc_client_api::{CallExecutor as _, ExecutorProvider as _, HeaderBackend as _};
use serde_json::{Value, json};
use shukuzo_test_support::generated;
use sp_core::H256;
use sp_core::traits::CallContext;

use crate::rpc::subtensor::{self, Case};
use crate::rpc::{Node, system};

const SUBNET: &str = "SubnetInfoRuntimeApi_get_subnet_to_prune";
const PRICES: &str = "SwapRuntimeApi_current_alpha_price_all";

pub(crate) fn cases() -> [Case; 2] {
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

pub(crate) fn calls(
    subnet: Option<u16>,
    prices: &[(u16, u64)],
) -> [(&'static str, Vec<u8>, Vec<u8>); 2] {
    [(SUBNET, ().encode(), subnet.encode()), (PRICES, ().encode(), prices.encode())]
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

pub(crate) fn answer(node: &Node, case: &Case, at: H256) -> Value {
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
        let node = system::start_code(
            directory.path(),
            generated::runtime_calls(&subtensor::APIS, &calls(subnet, &prices)),
        );
        let best = node.client.info().best_hash;
        for case in &cases() {
            let expected = answer(&node, case, best);
            for named in [false, true] {
                for at in [None, Some(Value::Null), Some(json!(best))] {
                    subtensor::assert_answer(
                        &node,
                        case.method,
                        subtensor::parameters(case, at, named),
                        &expected,
                    )
                    .await;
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
    let directory = shukuzo_test_utils::directory::scratch();
    let mut subnet = Some(0_u16).encode();
    subnet.extend_from_slice(&[11, 12]);
    let mut prices = vec![(u16::MAX, u64::MAX)].encode();
    prices.extend_from_slice(&[13, 14]);
    let calls = [(SUBNET, ().encode(), subnet), (PRICES, ().encode(), prices)];
    let node =
        system::start_code(directory.path(), generated::runtime_calls(&subtensor::APIS, &calls));
    let cases = cases();
    subtensor::assert_answer(&node, cases[0].method, json!([]), &json!(0)).await;
    subtensor::assert_answer(
        &node,
        cases[1].method,
        json!([]),
        &json!([{"netuid":u16::MAX, "price":u64::MAX}]),
    )
    .await;
    node.shutdown().await;
}
