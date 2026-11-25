use crate::rpc::subtensor::{Case, assert_answer, parameters};
use crate::rpc::system::{start_code, start_code_with_serving};
use crate::rpc::{Node, writes};
use parity_scale_codec::{Compact, Decode as _, DecodeAll, Encode};
use sc_client_api::backend::NewBlockState;
use sc_client_api::{CallExecutor as _, ExecutorProvider as _, HeaderBackend as _};
use serde_json::{Value, json};
use shukuzo_test_support::generated;
use sp_core::H256;
use sp_core::crypto::AccountId32;
use sp_core::traits::CallContext;
use sp_runtime::PerU16;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::InMemoryBackend;
use sp_storage::StateVersion;
use sp_storage::well_known_keys::CODE;
use std::collections::BTreeMap;

const APIS: [(&str, u32); 6] = [
    ("SubnetInfoRuntimeApi", 3),
    ("DelegateInfoRuntimeApi", 1),
    ("SwapRuntimeApi", 1),
    ("StakeInfoRuntimeApi", 1),
    ("BetaBasketRuntimeApi", 1),
    ("NeuronInfoRuntimeApi", 1),
];
const ACCOUNT: &str = "SubnetInfoRuntimeApi_get_subnet_account_id";
const AUTO_STAKE: &str = "SubnetInfoRuntimeApi_get_coldkey_auto_stake_hotkey";
const TAO: &str = "SwapRuntimeApi_sim_swap_tao_for_alpha";
const ALPHA: &str = "SwapRuntimeApi_sim_swap_alpha_for_tao";
const LOCK: &str = "StakeInfoRuntimeApi_get_coldkey_lock";
const BASKET: &str = "BetaBasketRuntimeApi_get_validator_basket";
const SUMMARY: &str = "BetaBasketRuntimeApi_get_validator_basket_summary";
const BASKETS: &str = "BetaBasketRuntimeApi_get_all_validator_baskets";
const POSITIONS: &str = "BetaBasketRuntimeApi_get_root_basket_positions";
const NEURONS_LITE: &str = "NeuronInfoRuntimeApi_get_neurons_lite";
const NEURON_LITE: &str = "NeuronInfoRuntimeApi_get_neuron_lite";
const NEURONS: &str = "NeuronInfoRuntimeApi_get_neurons";
const NEURON: &str = "NeuronInfoRuntimeApi_get_neuron";
const SUBNET_INFO: &str = "SubnetInfoRuntimeApi_get_subnet_info";
const SUBNETS_INFO: &str = "SubnetInfoRuntimeApi_get_subnets_info";
const SUBNET_INFO_V2: &str = "SubnetInfoRuntimeApi_get_subnet_info_v2";
const SUBNETS_INFO_V2: &str = "SubnetInfoRuntimeApi_get_subnets_info_v2";

type Decoder = fn(&[u8]) -> Vec<u8>;
type BasketSummary = (AccountId32, u64, u64, u64, u64, u64, Vec<(u16, u64, u64, u64)>);
type Axon = (u64, u32, u128, u16, u8, u8, u8, u8);
type Prometheus = (u64, u32, u128, u16, u8);
type NeuronInfoLite = (
    (
        AccountId32,
        AccountId32,
        Compact<u16>,
        Compact<u16>,
        bool,
        Axon,
        Prometheus,
        Vec<(AccountId32, Compact<u64>)>,
    ),
    (
        Compact<u16>,
        Compact<u64>,
        Compact<PerU16>,
        Compact<PerU16>,
        Compact<PerU16>,
        Compact<PerU16>,
        Compact<PerU16>,
        Compact<u64>,
        bool,
    ),
    Compact<u16>,
);
type Neuron = (
    (
        AccountId32,
        AccountId32,
        Compact<u16>,
        Compact<u16>,
        bool,
        Axon,
        Prometheus,
        Vec<(AccountId32, Compact<u64>)>,
    ),
    (
        Compact<u16>,
        Compact<u64>,
        Compact<PerU16>,
        Compact<PerU16>,
        Compact<PerU16>,
        Compact<PerU16>,
        Compact<PerU16>,
        Compact<u64>,
        bool,
    ),
    Vec<(Compact<u16>, Compact<u16>)>,
    Vec<(Compact<u16>, Compact<u16>)>,
    Compact<u16>,
);
type Subnet = (
    [Compact<u16>; 3],
    Compact<u64>,
    [Compact<u16>; 7],
    Compact<u64>,
    [Compact<u16>; 2],
    Vec<[u16; 2]>,
    [Compact<u64>; 2],
    AccountId32,
);
type SubnetInfov2 = (Subnet, Option<[Vec<u8>; 8]>);

fn decode<T: DecodeAll + Encode>(mut bytes: &[u8]) -> Vec<u8> {
    T::decode_all(&mut bytes).unwrap().encode()
}

/// A runtime answer the node passes through without reading it.
fn opaque(bytes: &[u8]) -> Vec<u8> {
    bytes.to_vec()
}

/// One case of a method whose answer the node passes through: its runtime API, its parameter
/// names, values and SCALE input, and Subtensor's error message.
fn passed(
    method: &'static str,
    api: &'static str,
    names: &'static [&'static str],
    values: Vec<Value>,
    input: Vec<u8>,
    error: &'static str,
) -> (Case, Decoder) {
    (Case { method, api, names, values, input, error }, opaque)
}

fn cases() -> [(Case, Decoder); CASES] {
    let coldkey = AccountId32::new([9; 32]);
    let hotkey = AccountId32::new([7; 32]);
    [
        (
            Case {
                method: "subnetInfo_getSubnetAccountId",
                api: ACCOUNT,
                names: &["netuid"],
                values: vec![json!(u16::MAX)],
                input: u16::MAX.encode(),
                error: "Unable to get subnet account ID",
            },
            decode::<Option<AccountId32>>,
        ),
        (
            Case {
                method: "subnetInfo_getColdkeyAutoStakeHotkey",
                api: AUTO_STAKE,
                names: &["coldkey", "netuid"],
                values: vec![json!(coldkey), json!(u16::MAX)],
                input: (&coldkey, u16::MAX).encode(),
                error: "Unable to get coldkey auto stake hotkey",
            },
            decode::<Option<AccountId32>>,
        ),
        (
            Case {
                method: "swap_simSwapTaoForAlpha",
                api: TAO,
                names: &["netuid", "tao"],
                values: vec![json!(u16::MAX), json!(u64::MAX)],
                input: (u16::MAX, u64::MAX).encode(),
                error: "Unable to simulate tao -> alpha swap",
            },
            decode::<(u64, u64, u64, u64, u64, u64)>,
        ),
        (
            Case {
                method: "swap_simSwapAlphaForTao",
                api: ALPHA,
                names: &["netuid", "alpha"],
                values: vec![json!(u16::MAX), json!(u64::MAX)],
                input: (u16::MAX, u64::MAX).encode(),
                error: "Unable to simulate alpha -> tao swap",
            },
            decode::<(u64, u64, u64, u64, u64, u64)>,
        ),
        (
            Case {
                method: "stakeInfo_getColdkeyLock",
                api: LOCK,
                names: &["coldkey", "netuid"],
                values: vec![json!(coldkey), json!(u16::MAX)],
                input: (&coldkey, u16::MAX).encode(),
                error: "Unable to get coldkey lock",
            },
            decode::<Option<(u64, u128, u64)>>,
        ),
        (
            Case {
                method: "betaBasket_getValidatorBasket",
                api: BASKET,
                names: &["hotkey"],
                values: vec![json!(hotkey)],
                input: hotkey.encode(),
                error: "Unable to get validator basket",
            },
            decode::<Vec<(u16, u64, u64)>>,
        ),
        (
            Case {
                method: "betaBasket_getValidatorSummary",
                api: SUMMARY,
                names: &["hotkey"],
                values: vec![json!(hotkey)],
                input: hotkey.encode(),
                error: "Unable to get validator basket summary",
            },
            decode::<BasketSummary>,
        ),
        (
            Case {
                method: "betaBasket_getAllBaskets",
                api: BASKETS,
                names: &[],
                values: vec![],
                input: ().encode(),
                error: "Unable to get all validator baskets",
            },
            decode::<Vec<BasketSummary>>,
        ),
        (
            Case {
                method: "betaBasket_getStakerPositions",
                api: POSITIONS,
                names: &["coldkey"],
                values: vec![json!(coldkey)],
                input: coldkey.encode(),
                error: "Unable to get root basket positions",
            },
            decode::<Vec<(AccountId32, u64, u64)>>,
        ),
        (
            Case {
                method: "neuronInfo_getNeuronsLite",
                api: NEURONS_LITE,
                names: &["netuid"],
                values: vec![json!(u16::MAX)],
                input: u16::MAX.encode(),
                error: "Unable to get neurons lite info",
            },
            decode::<Vec<NeuronInfoLite>>,
        ),
        (
            Case {
                method: "neuronInfo_getNeuronLite",
                api: NEURON_LITE,
                names: &["netuid", "uid"],
                values: vec![json!(u16::MAX), json!(1_u16)],
                input: (u16::MAX, 1_u16).encode(),
                error: "Unable to get neurons lite info",
            },
            decode::<Option<NeuronInfoLite>>,
        ),
        (
            Case {
                method: "neuronInfo_getNeurons",
                api: NEURONS,
                names: &["netuid"],
                values: vec![json!(u16::MAX)],
                input: u16::MAX.encode(),
                error: "Unable to get neurons info",
            },
            decode::<Vec<Neuron>>,
        ),
        (
            Case {
                method: "neuronInfo_getNeuron",
                api: NEURON,
                names: &["netuid", "uid"],
                values: vec![json!(u16::MAX), json!(1_u16)],
                input: (u16::MAX, 1_u16).encode(),
                error: "Unable to get neuron info",
            },
            decode::<Option<Neuron>>,
        ),
        (
            Case {
                method: "subnetInfo_getSubnetInfo",
                api: SUBNET_INFO,
                names: &["netuid"],
                values: vec![json!(u16::MAX)],
                input: u16::MAX.encode(),
                error: "Unable to get subnet info",
            },
            decode::<Option<Subnet>>,
        ),
        (
            Case {
                method: "subnetInfo_getSubnetsInfo",
                api: SUBNETS_INFO,
                names: &[],
                values: vec![],
                input: ().encode(),
                error: "Unable to get subnets info",
            },
            decode::<Vec<Option<Subnet>>>,
        ),
        (
            Case {
                method: "subnetInfo_getSubnetInfo_v2",
                api: SUBNET_INFO_V2,
                names: &["netuid"],
                values: vec![json!(u16::MAX)],
                input: u16::MAX.encode(),
                error: "Unable to get subnet info",
            },
            decode::<Option<SubnetInfov2>>,
        ),
        (
            Case {
                method: "subnetInfo_getSubnetsInfo_v2",
                api: SUBNETS_INFO_V2,
                names: &[],
                values: vec![],
                input: ().encode(),
                error: "Unable to get subnets info",
            },
            decode::<Vec<Option<SubnetInfov2>>>,
        ),
        passed(
            "delegateInfo_getDelegates",
            "DelegateInfoRuntimeApi_get_delegates",
            &[],
            vec![],
            ().encode(),
            "Unable to get delegates info",
        ),
        passed(
            "delegateInfo_getDelegate",
            "DelegateInfoRuntimeApi_get_delegate",
            &["delegate_account_vec"],
            vec![json!(hotkey.encode())],
            hotkey.encode(),
            "Unable to get delegates info",
        ),
        passed(
            "delegateInfo_getDelegated",
            "DelegateInfoRuntimeApi_get_delegated",
            &["delegateeAccountVec"],
            vec![json!(coldkey.encode())],
            coldkey.encode(),
            "Unable to get delegates info",
        ),
        passed(
            "subnetInfo_getSubnetHyperparams",
            "SubnetInfoRuntimeApi_get_subnet_hyperparams",
            &["netuid"],
            vec![json!(u16::MAX)],
            u16::MAX.encode(),
            "Unable to get subnet info",
        ),
        passed(
            "subnetInfo_getSubnetHyperparamsV2",
            "SubnetInfoRuntimeApi_get_subnet_hyperparams_v2",
            &["netuid"],
            vec![json!(7)],
            7_u16.encode(),
            "Unable to get subnet info",
        ),
        passed(
            "subnetInfo_getAllDynamicInfo",
            "SubnetInfoRuntimeApi_get_all_dynamic_info",
            &[],
            vec![],
            ().encode(),
            "Unable to get dynamic subnets info",
        ),
        passed(
            "subnetInfo_getDynamicInfo",
            "SubnetInfoRuntimeApi_get_dynamic_info",
            &["netuid"],
            vec![json!(u16::MAX)],
            u16::MAX.encode(),
            "Unable to get dynamic subnets info",
        ),
        passed(
            "subnetInfo_getAllMetagraphs",
            "SubnetInfoRuntimeApi_get_all_metagraphs",
            &[],
            vec![],
            ().encode(),
            "Unable to get metagraps",
        ),
        passed(
            "subnetInfo_getMetagraph",
            "SubnetInfoRuntimeApi_get_metagraph",
            &["netuid"],
            vec![json!(u16::MAX)],
            u16::MAX.encode(),
            "Unable to get dynamic subnets info",
        ),
        passed(
            "subnetInfo_getAllMechagraphs",
            "SubnetInfoRuntimeApi_get_all_mechagraphs",
            &[],
            vec![],
            ().encode(),
            "Unable to get metagraps",
        ),
        passed(
            "subnetInfo_getMechagraph",
            "SubnetInfoRuntimeApi_get_mechagraph",
            &["netuid", "mecid"],
            vec![json!(u16::MAX), json!(u8::MAX)],
            (u16::MAX, u8::MAX).encode(),
            "Unable to get dynamic subnets info",
        ),
        passed(
            "subnetInfo_getSubnetState",
            "SubnetInfoRuntimeApi_get_subnet_state",
            &["netuid"],
            vec![json!(u16::MAX)],
            u16::MAX.encode(),
            "Unable to get subnet state info",
        ),
        passed(
            "subnetInfo_getSelectiveMetagraph",
            "SubnetInfoRuntimeApi_get_selective_metagraph",
            &["netuid", "metagraph_index"],
            vec![json!(u16::MAX), json!([0, 1, u16::MAX])],
            (u16::MAX, vec![0_u16, 1, u16::MAX]).encode(),
            "Unable to get selective metagraph",
        ),
        passed(
            "subnetInfo_getSelectiveMechagraph",
            "SubnetInfoRuntimeApi_get_selective_mechagraph",
            &["netuid", "mecid", "metagraphIndex"],
            vec![json!(u16::MAX), json!(1), json!([])],
            (u16::MAX, 1_u8, Vec::<u16>::new()).encode(),
            "Unable to get selective metagraph",
        ),
    ]
}

/// The cases: the methods answering typed runtime results, then those passed through.
const CASES: usize = 31;

pub(crate) fn method_names() -> impl Iterator<Item = &'static str> {
    cases().into_iter().map(|(case, _)| case.method)
}

fn returns(account: Option<AccountId32>, balance: u64) -> [Vec<u8>; CASES] {
    let holdings = account.iter().map(|_| (u16::MAX, balance, 0_u64, u64::MAX)).collect::<Vec<_>>();
    let summary = (AccountId32::new([7; 32]), balance, 0_u64, 1_u64, 2_u64, 3_u64, holdings);
    let baskets = account.iter().map(|_| summary.clone()).collect::<Vec<_>>();
    let basket = account.iter().map(|_| (u16::MAX, balance, 0_u64)).collect::<Vec<_>>();
    let positions =
        account.iter().map(|account| (account.clone(), balance, u64::MAX)).collect::<Vec<_>>();
    let identity = (
        AccountId32::new([7; 32]),
        AccountId32::new([9; 32]),
        Compact(u16::MAX),
        Compact(64_u16),
        balance != 0,
        (balance, u32::MAX, u128::MAX, u16::MAX, 6_u8, 1_u8, 0_u8, 255_u8),
        (balance, 1_u32, 0_u128, 9944_u16, 4_u8),
        vec![
            (AccountId32::new([9; 32]), Compact(balance)),
            (AccountId32::new([0; 32]), Compact(0_u64)),
        ],
    );
    let metrics = (
        Compact(63_u16),
        Compact(balance),
        Compact(PerU16::from_parts(64)),
        Compact(PerU16::from_parts(16383)),
        Compact(PerU16::from_parts(16384)),
        Compact(PerU16::from_parts(u16::MAX)),
        Compact(PerU16::from_parts(0)),
        Compact(balance),
        balance != 0,
    );
    let lite = (identity.clone(), metrics, Compact(u16::MAX));
    let neuron = (
        identity,
        metrics,
        vec![(Compact(0_u16), Compact(u16::MAX)), (Compact(u16::MAX), Compact(1_u16))],
        vec![(Compact(64_u16), Compact(16384_u16))],
        Compact(u16::MAX),
    );
    let subnet = (
        [Compact(u16::MAX), Compact(63_u16), Compact(64_u16)],
        Compact(balance),
        [
            Compact(0_u16),
            Compact(1_u16),
            Compact(16383_u16),
            Compact(16384_u16),
            Compact(u16::MAX),
            Compact(7_u16),
            Compact(9_u16),
        ],
        Compact(balance),
        [Compact(2_u16), Compact(0_u16)],
        vec![[u16::MAX, 0_u16], [1_u16, 2_u16]],
        [Compact(0_u64), Compact(balance)],
        AccountId32::new([7; 32]),
    );
    let identity: Option<[Vec<u8>; 8]> = if balance == 0 {
        None
    } else {
        Some([
            vec![],
            vec![1],
            vec![2; 63],
            vec![3; 64],
            vec![4; 65],
            vec![5; 127],
            vec![6; 128],
            vec![255; 255],
        ])
    };
    let subnet_v2 = (subnet.clone(), identity);
    let subnets =
        account.iter().flat_map(|_| [None, Some(subnet.clone()), None]).collect::<Vec<_>>();
    let subnets_v2 =
        account.iter().flat_map(|_| [None, Some(subnet_v2.clone()), None]).collect::<Vec<_>>();
    [
        account.encode(),
        account.encode(),
        (balance, 1_u64, 2_u64, 3_u64, 4_u64, 5_u64).encode(),
        (5_u64, 4_u64, 3_u64, 2_u64, 1_u64, balance).encode(),
        account.as_ref().map(|_| (balance, u128::MAX, 0_u64)).encode(),
        basket.encode(),
        summary.encode(),
        baskets.encode(),
        positions.encode(),
        account.iter().map(|_| lite.clone()).collect::<Vec<_>>().encode(),
        account.as_ref().map(|_| &lite).encode(),
        account.iter().map(|_| neuron.clone()).collect::<Vec<_>>().encode(),
        account.as_ref().map(|_| &neuron).encode(),
        account.as_ref().map(|_| &subnet).encode(),
        subnets.encode(),
        account.as_ref().map(|_| &subnet_v2).encode(),
        subnets_v2.encode(),
        (&account, balance, 0_u8).encode(),
        (&account, balance, 1_u8).encode(),
        (&account, balance, 2_u8).encode(),
        (&account, balance, 3_u8).encode(),
        (&account, balance, 4_u8).encode(),
        (&account, balance, 5_u8).encode(),
        (&account, balance, 6_u8).encode(),
        (&account, balance, 7_u8).encode(),
        (&account, balance, 8_u8).encode(),
        (&account, balance, 9_u8).encode(),
        (&account, balance, 10_u8).encode(),
        (&account, balance, 11_u8).encode(),
        (&account, balance, 12_u8).encode(),
        (&account, balance, 13_u8).encode(),
    ]
}

fn code(cases: &[(Case, Decoder); CASES], returns: [Vec<u8>; CASES]) -> Vec<u8> {
    let calls = cases
        .iter()
        .zip(returns)
        .map(|((case, _), value)| (case.api, case.input.clone(), value))
        .collect::<Vec<_>>();
    generated::runtime_calls(&APIS, &calls)
}

fn answer(node: &Node, case: &Case, decode: Decoder, at: H256) -> Value {
    let bytes =
        node.client.executor().call(at, case.api, &case.input, CallContext::Offchain).unwrap();
    let encoded = decode(&bytes);
    assert_eq!(encoded, bytes, "{}", case.method);
    json!(encoded)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn match_runtime_answers() {
    let cases = cases();
    for (account, balance) in [
        (None, 0),
        (Some(AccountId32::new([255; 32])), 0),
        (Some(AccountId32::new([255; 32])), u64::MAX),
    ] {
        let directory = shukuzo_test_utils::directory::scratch();
        let node = start_code(directory.path(), code(&cases, returns(account, balance)));
        let best = node.client.info().best_hash;
        for (case, decode) in &cases {
            let expected = answer(&node, case, *decode, best);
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
async fn answer_uncached_with_one_permit() {
    let directory = shukuzo_test_utils::directory::scratch();
    let cases = cases();
    let node = start_code_with_serving(
        directory.path(),
        code(&cases, returns(Some(AccountId32::new([255; 32])), u64::MAX)),
        1,
    );
    let best = node.client.info().best_hash;
    let mut answers = Vec::new();
    for (case, decode) in &cases {
        let expected = answer(&node, case, *decode, best);
        let actual = node.call(case.method, parameters(case, None, false)).await;
        answers.push((case.method, expected, actual));
    }
    node.shutdown().await;
    for (method, expected, actual) in answers {
        assert_eq!(actual, json!({"jsonrpc":"2.0", "id":1, "result":expected}), "{method}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn use_the_named_historical_state() {
    let directory = shukuzo_test_utils::directory::scratch();
    let cases = cases();
    let original = code(&cases, returns(None, 0));
    let node = start_code(directory.path(), original.clone());
    let genesis = node.client.header(node.client.info().genesis_hash).unwrap().unwrap();
    let mut state = InMemoryBackend::<BlakeTwo256>::from((
        BTreeMap::from([(CODE.to_vec(), original)]),
        StateVersion::V1,
    ));
    let next = code(&cases, returns(Some(AccountId32::new([255; 32])), u64::MAX));
    let head = node.import(
        &genesis,
        &mut state,
        writes(None, &[(CODE, Some(&next))]),
        NewBlockState::Best,
    );
    for (case, decode) in &cases {
        let earlier = answer(&node, case, *decode, genesis.hash());
        let later = answer(&node, case, *decode, head.hash());
        assert_ne!(earlier, later);
        for named in [false, true] {
            assert_answer(
                &node,
                case.method,
                parameters(case, Some(json!(genesis.hash())), named),
                &earlier,
            )
            .await;
            assert_answer(
                &node,
                case.method,
                parameters(case, Some(json!(head.hash())), named),
                &later,
            )
            .await;
            assert_answer(&node, case.method, parameters(case, None, named), &later).await;
        }
    }
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn preserve_execution_errors() {
    let directory = shukuzo_test_utils::directory::scratch();
    let mut wrong_inputs = cases();
    for (case, _) in &mut wrong_inputs {
        case.input.push(255);
    }
    let cases = cases();
    let node = start_code(directory.path(), code(&cases, returns(None, 0)));
    for (case, _) in &cases {
        let unknown = H256::repeat_byte(99);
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
    let node = start_code(directory.path(), code(&wrong_inputs, returns(None, 0)));
    for (case, _) in &cases {
        let error = node
            .client
            .executor()
            .call(node.client.info().best_hash, case.api, &case.input, CallContext::Offchain)
            .unwrap_err();
        let error = sp_api::ApiError::from(error);
        let failed = node.call(case.method, parameters(case, None, false)).await;
        assert_eq!(
            failed["error"],
            json!({"code":1, "message":format!("{}: {error:?}", case.error)})
        );
    }
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn preserve_the_complete_runtime_answer() {
    let cases = cases();
    let valid = returns(Some(AccountId32::new([255; 32])), u64::MAX);
    for returns in [
        core::array::from_fn(|_| vec![]),
        core::array::from_fn(|_| vec![255; 17]),
        valid.map(|mut value| {
            value.extend_from_slice(&[7, 8, 9]);
            value
        }),
    ] {
        let directory = shukuzo_test_utils::directory::scratch();
        let node = start_code(directory.path(), code(&cases, returns.clone()));
        for ((case, _), bytes) in cases.iter().zip(returns) {
            assert_answer(&node, case.method, parameters(case, None, false), &json!(bytes)).await;
        }
        node.shutdown().await;
    }
}

/// An account given as bytes that does not decode refuses the call with Subtensor's message and
/// the decoder's error, as Subtensor's method decodes it after reading its parameters.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refuse_account_bytes_that_do_not_decode() {
    let directory = shukuzo_test_utils::directory::scratch();
    let cases = cases();
    let node = start_code(directory.path(), code(&cases, returns(None, 0)));
    let error = AccountId32::decode(&mut &[1_u8, 2, 3][..]).unwrap_err();
    for method in ["delegateInfo_getDelegate", "delegateInfo_getDelegated"] {
        let refused = node.call(method, json!([[1, 2, 3]])).await;
        assert_eq!(
            refused["error"],
            json!({"code": 1, "message": format!("Unable to get delegates info: {error:?}")}),
            "{method}"
        );
    }
    node.shutdown().await;
}
