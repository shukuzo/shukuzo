use parity_scale_codec::Encode as _;
use sc_client_api::{CallExecutor as _, ExecutorProvider as _, HeaderBackend as _};
use serde_json::{Value, json};
use shukuzo_test_support::generated;
use sp_core::H256;
use sp_core::crypto::AccountId32;
use sp_core::traits::CallContext;

use crate::rpc::subtensor::{self, Case};
use crate::rpc::{Node, system};

/// The 31 Subtensor RPC methods that return raw SCALE bytes as a JSON array of numbers.
const CASES: usize = 31;

fn case(
    method: &'static str,
    api: &'static str,
    names: &'static [&'static str],
    values: Vec<Value>,
    input: Vec<u8>,
    error: &'static str,
) -> Case {
    Case { method, api, names, values, input, error }
}

pub(crate) fn cases() -> [Case; CASES] {
    let coldkey = AccountId32::new([9; 32]);
    let hotkey = AccountId32::new([7; 32]);
    [
        case(
            "subnetInfo_getSubnetAccountId",
            "SubnetInfoRuntimeApi_get_subnet_account_id",
            &["netuid"],
            vec![json!(u16::MAX)],
            u16::MAX.encode(),
            "Unable to get subnet account ID",
        ),
        case(
            "subnetInfo_getColdkeyAutoStakeHotkey",
            "SubnetInfoRuntimeApi_get_coldkey_auto_stake_hotkey",
            &["coldkey", "netuid"],
            vec![json!(coldkey), json!(u16::MAX)],
            (&coldkey, u16::MAX).encode(),
            "Unable to get coldkey auto stake hotkey",
        ),
        case(
            "swap_simSwapTaoForAlpha",
            "SwapRuntimeApi_sim_swap_tao_for_alpha",
            &["netuid", "tao"],
            vec![json!(u16::MAX), json!(u64::MAX)],
            (u16::MAX, u64::MAX).encode(),
            "Unable to simulate tao -> alpha swap",
        ),
        case(
            "swap_simSwapAlphaForTao",
            "SwapRuntimeApi_sim_swap_alpha_for_tao",
            &["netuid", "alpha"],
            vec![json!(u16::MAX), json!(u64::MAX)],
            (u16::MAX, u64::MAX).encode(),
            "Unable to simulate alpha -> tao swap",
        ),
        case(
            "stakeInfo_getColdkeyLock",
            "StakeInfoRuntimeApi_get_coldkey_lock",
            &["coldkey", "netuid"],
            vec![json!(coldkey), json!(u16::MAX)],
            (&coldkey, u16::MAX).encode(),
            "Unable to get coldkey lock",
        ),
        case(
            "betaBasket_getValidatorBasket",
            "BetaBasketRuntimeApi_get_validator_basket",
            &["hotkey"],
            vec![json!(hotkey)],
            hotkey.encode(),
            "Unable to get validator basket",
        ),
        case(
            "betaBasket_getValidatorSummary",
            "BetaBasketRuntimeApi_get_validator_basket_summary",
            &["hotkey"],
            vec![json!(hotkey)],
            hotkey.encode(),
            "Unable to get validator basket summary",
        ),
        case(
            "betaBasket_getAllBaskets",
            "BetaBasketRuntimeApi_get_all_validator_baskets",
            &[],
            vec![],
            ().encode(),
            "Unable to get all validator baskets",
        ),
        case(
            "betaBasket_getStakerPositions",
            "BetaBasketRuntimeApi_get_root_basket_positions",
            &["coldkey"],
            vec![json!(coldkey)],
            coldkey.encode(),
            "Unable to get root basket positions",
        ),
        case(
            "neuronInfo_getNeuronsLite",
            "NeuronInfoRuntimeApi_get_neurons_lite",
            &["netuid"],
            vec![json!(u16::MAX)],
            u16::MAX.encode(),
            "Unable to get neurons lite info",
        ),
        case(
            "neuronInfo_getNeuronLite",
            "NeuronInfoRuntimeApi_get_neuron_lite",
            &["netuid", "uid"],
            vec![json!(u16::MAX), json!(1_u16)],
            (u16::MAX, 1_u16).encode(),
            "Unable to get neurons lite info",
        ),
        case(
            "neuronInfo_getNeurons",
            "NeuronInfoRuntimeApi_get_neurons",
            &["netuid"],
            vec![json!(u16::MAX)],
            u16::MAX.encode(),
            "Unable to get neurons info",
        ),
        case(
            "neuronInfo_getNeuron",
            "NeuronInfoRuntimeApi_get_neuron",
            &["netuid", "uid"],
            vec![json!(u16::MAX), json!(1_u16)],
            (u16::MAX, 1_u16).encode(),
            "Unable to get neuron info",
        ),
        case(
            "subnetInfo_getSubnetInfo",
            "SubnetInfoRuntimeApi_get_subnet_info",
            &["netuid"],
            vec![json!(u16::MAX)],
            u16::MAX.encode(),
            "Unable to get subnet info",
        ),
        case(
            "subnetInfo_getSubnetsInfo",
            "SubnetInfoRuntimeApi_get_subnets_info",
            &[],
            vec![],
            ().encode(),
            "Unable to get subnets info",
        ),
        case(
            "subnetInfo_getSubnetInfo_v2",
            "SubnetInfoRuntimeApi_get_subnet_info_v2",
            &["netuid"],
            vec![json!(u16::MAX)],
            u16::MAX.encode(),
            "Unable to get subnet info",
        ),
        case(
            "subnetInfo_getSubnetsInfo_v2",
            "SubnetInfoRuntimeApi_get_subnets_info_v2",
            &[],
            vec![],
            ().encode(),
            "Unable to get subnets info",
        ),
        case(
            "delegateInfo_getDelegates",
            "DelegateInfoRuntimeApi_get_delegates",
            &[],
            vec![],
            ().encode(),
            "Unable to get delegates info",
        ),
        case(
            "delegateInfo_getDelegate",
            "DelegateInfoRuntimeApi_get_delegate",
            &["delegate_account_vec"],
            vec![json!(hotkey.encode())],
            hotkey.encode(),
            "Unable to get delegates info",
        ),
        case(
            "delegateInfo_getDelegated",
            "DelegateInfoRuntimeApi_get_delegated",
            &["delegateeAccountVec"],
            vec![json!(coldkey.encode())],
            coldkey.encode(),
            "Unable to get delegates info",
        ),
        case(
            "subnetInfo_getSubnetHyperparams",
            "SubnetInfoRuntimeApi_get_subnet_hyperparams",
            &["netuid"],
            vec![json!(u16::MAX)],
            u16::MAX.encode(),
            "Unable to get subnet info",
        ),
        case(
            "subnetInfo_getSubnetHyperparamsV2",
            "SubnetInfoRuntimeApi_get_subnet_hyperparams_v2",
            &["netuid"],
            vec![json!(7)],
            7_u16.encode(),
            "Unable to get subnet info",
        ),
        case(
            "subnetInfo_getAllDynamicInfo",
            "SubnetInfoRuntimeApi_get_all_dynamic_info",
            &[],
            vec![],
            ().encode(),
            "Unable to get dynamic subnets info",
        ),
        case(
            "subnetInfo_getDynamicInfo",
            "SubnetInfoRuntimeApi_get_dynamic_info",
            &["netuid"],
            vec![json!(u16::MAX)],
            u16::MAX.encode(),
            "Unable to get dynamic subnets info",
        ),
        case(
            "subnetInfo_getAllMetagraphs",
            "SubnetInfoRuntimeApi_get_all_metagraphs",
            &[],
            vec![],
            ().encode(),
            "Unable to get metagraps",
        ),
        case(
            "subnetInfo_getMetagraph",
            "SubnetInfoRuntimeApi_get_metagraph",
            &["netuid"],
            vec![json!(u16::MAX)],
            u16::MAX.encode(),
            "Unable to get dynamic subnets info",
        ),
        case(
            "subnetInfo_getAllMechagraphs",
            "SubnetInfoRuntimeApi_get_all_mechagraphs",
            &[],
            vec![],
            ().encode(),
            "Unable to get metagraps",
        ),
        case(
            "subnetInfo_getMechagraph",
            "SubnetInfoRuntimeApi_get_mechagraph",
            &["netuid", "mecid"],
            vec![json!(u16::MAX), json!(u8::MAX)],
            (u16::MAX, u8::MAX).encode(),
            "Unable to get dynamic subnets info",
        ),
        case(
            "subnetInfo_getSubnetState",
            "SubnetInfoRuntimeApi_get_subnet_state",
            &["netuid"],
            vec![json!(u16::MAX)],
            u16::MAX.encode(),
            "Unable to get subnet state info",
        ),
        case(
            "subnetInfo_getSelectiveMetagraph",
            "SubnetInfoRuntimeApi_get_selective_metagraph",
            &["netuid", "metagraph_index"],
            vec![json!(u16::MAX), json!([0, 1, u16::MAX])],
            (u16::MAX, vec![0_u16, 1, u16::MAX]).encode(),
            "Unable to get selective metagraph",
        ),
        case(
            "subnetInfo_getSelectiveMechagraph",
            "SubnetInfoRuntimeApi_get_selective_mechagraph",
            &["netuid", "mecid", "metagraphIndex"],
            vec![json!(u16::MAX), json!(1), json!([])],
            (u16::MAX, 1_u8, Vec::<u16>::new()).encode(),
            "Unable to get selective metagraph",
        ),
    ]
}

pub(crate) fn method_names() -> impl Iterator<Item = &'static str> {
    cases().into_iter().map(|case| case.method)
}

pub(crate) fn returns(salt: u8) -> [Vec<u8>; CASES] {
    core::array::from_fn(|index| vec![salt, index as u8, 0, 99, 255])
}

pub(crate) fn calls(
    cases: &[Case; CASES],
    returns: [Vec<u8>; CASES],
) -> Vec<(&'static str, Vec<u8>, Vec<u8>)> {
    cases.iter().zip(returns).map(|(case, value)| (case.api, case.input.clone(), value)).collect()
}

pub(crate) fn answer(node: &Node, case: &Case, at: H256) -> Value {
    let bytes =
        node.client.executor().call(at, case.api, &case.input, CallContext::Offchain).unwrap();
    json!(bytes)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn match_runtime_answers() {
    let cases = cases();
    let directory = shukuzo_test_utils::directory::scratch();
    let node = system::start_code(
        directory.path(),
        generated::runtime_calls(&subtensor::APIS, &calls(&cases, returns(1))),
    );
    let best = node.client.info().best_hash;
    for case in &cases {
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
    let hotkey = AccountId32::new([7; 32]);
    let coldkey = AccountId32::new([9; 32]);
    for (method, alternate) in [
        ("delegateInfo_getDelegate", json!({"delegateAccountVec": hotkey.encode()})),
        ("delegateInfo_getDelegated", json!({"delegatee_account_vec": coldkey.encode()})),
        (
            "subnetInfo_getSelectiveMetagraph",
            json!({"netuid": u16::MAX, "metagraphIndex": [0, 1, u16::MAX]}),
        ),
        (
            "subnetInfo_getSelectiveMechagraph",
            json!({"netuid": u16::MAX, "mecid": 1, "metagraph_index": []}),
        ),
    ] {
        let case = cases.iter().find(|case| case.method == method).unwrap();
        let expected = answer(&node, case, best);
        subtensor::assert_answer(&node, method, alternate, &expected).await;
    }
    node.shutdown().await;

    let directory = shukuzo_test_utils::directory::scratch();
    let edge: [Vec<u8>; CASES] = core::array::from_fn(|index| match index {
        // 300,000 bytes of 255 encode as 1,200,001 bytes in JSON decimal array form, exceeding the
        // 1 MiB response limit even though the raw SCALE payload fits.
        0 => vec![255; 300_000],
        index if index % 3 == 0 => Vec::new(),
        index if index % 3 == 1 => vec![255; 17],
        _ => vec![index as u8, 7, 8, 9],
    });
    let document = system::code_document(generated::runtime_calls(
        &subtensor::APIS,
        &calls(&cases, edge.clone()),
    ));
    let (mut config, command) = crate::node::configuration(
        &document,
        directory.path(),
        &["--sync=full", "--rpc-methods=unsafe"],
        32,
    );
    config.rpc.max_response_size = 1;
    for endpoint in config.rpc.addr.iter_mut().flatten() {
        endpoint.max_payload_out_mb = 1;
    }
    let node = crate::rpc::configured(config, command, &document);
    let oversized = node.call(cases[0].method, subtensor::parameters(&cases[0], None, false)).await;
    assert_eq!(
        oversized["error"]["code"],
        jsonrpsee::types::error::OVERSIZED_RESPONSE_CODE,
        "{oversized}"
    );
    for (case, bytes) in cases.iter().zip(edge).skip(1) {
        subtensor::assert_answer(
            &node,
            case.method,
            subtensor::parameters(case, None, false),
            &json!(bytes),
        )
        .await;
    }
    node.shutdown().await;
}
