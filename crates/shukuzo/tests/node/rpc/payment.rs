use std::collections::BTreeMap;

use parity_scale_codec::{Compact, Decode as _, DecodeAll as _, Encode as _};
use sc_client_api::backend::NewBlockState;
use sc_client_api::{CallExecutor as _, ExecutorProvider as _, HeaderBackend as _};
use serde_json::{Value, json};
use shukuzo_test_support::generated;
use sp_core::H256;
use sp_core::traits::CallContext;
use sp_runtime::OpaqueExtrinsic;
use sp_runtime::generic::UncheckedExtrinsic;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::InMemoryBackend;
use sp_storage::StateVersion;

use crate::rpc::{Node, system};
const METHODS: [(&str, &str, &str); 2] = [
    ("payment_queryInfo", "TransactionPaymentApi_query_info", "Unable to query dispatch info."),
    (
        "payment_queryFeeDetails",
        "TransactionPaymentApi_query_fee_details",
        "Unable to query fee details.",
    ),
];

fn extrinsics() -> Vec<Vec<u8>> {
    let signed = system::signed(7).encode();
    let bare: OpaqueExtrinsic = UncheckedExtrinsic::<(), u8, (), ()>::new_bare(42).into();
    let mut trailing = signed.clone();
    trailing.extend_from_slice(&[11, 12]);
    vec![signed, bare.encode(), trailing]
}

fn arguments(encoded: &[u8]) -> Vec<u8> {
    let extrinsic = OpaqueExtrinsic::decode(&mut &encoded[..]).unwrap();
    (extrinsic, encoded.len() as u32).encode()
}

fn code(extrinsics: &[Vec<u8>], fee: u64) -> Vec<u8> {
    let mut calls = Vec::new();
    for (class, encoded) in extrinsics.iter().enumerate() {
        let input = arguments(encoded);
        calls.push((
            METHODS[0].1,
            input.clone(),
            (Compact(1234_u64), Compact(56_u64), class as u8, fee).encode(),
        ));
        let inclusion = if class == 1 { None } else { Some((u64::MAX, encoded.len() as u64, fee)) };
        calls.push((METHODS[1].1, input, (inclusion, 19_u64).encode()));
    }
    generated::runtime_calls(&[("TransactionPaymentApi", 4)], &calls)
}

fn runtime(node: &Node, method: &str, encoded: &[u8], at: H256) -> Vec<u8> {
    node.client.executor().call(at, method, &arguments(encoded), CallContext::Offchain).unwrap()
}

fn expected(method: &str, bytes: &[u8]) -> Value {
    if method == METHODS[0].1 {
        let (Compact(ref_time), Compact(proof_size), class, fee) =
            <(Compact<u64>, Compact<u64>, u8, u64)>::decode_all(&mut &bytes[..]).unwrap();
        json!({
            "weight":{"ref_time":ref_time, "proof_size":proof_size},
            "class":(["normal", "operational", "mandatory"][usize::from(class)]),
            "partialFee":fee.to_string(),
        })
    } else {
        let (inclusion, tip) =
            <(Option<(u64, u64, u64)>, u64)>::decode_all(&mut &bytes[..]).unwrap();
        assert_eq!(tip, 19);
        json!({"inclusionFee": inclusion.map(|(base, length, weight)| json!({
            "baseFee":base, "lenFee":length, "adjustedWeightFee":weight,
        }))})
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn payment_queries_match_runtime_answers_and_parameter_forms() {
    let directory = shukuzo_test_utils::directory::scratch();
    let extrinsics = extrinsics();
    let node = system::start_code(directory.path(), code(&extrinsics, u64::MAX));
    let best = node.client.info().best_hash;
    for (rpc, api, _) in METHODS {
        for encoded in &extrinsics {
            let expected = expected(api, &runtime(&node, api, encoded, best));
            let hex = format!("0x{}", hex::encode(encoded));
            for params in [
                json!([hex]),
                json!([hex, null]),
                json!([hex, best]),
                json!({"encoded_xt":hex}),
                json!({"encoded_xt":hex, "at":null}),
                json!({"encoded_xt":hex, "at":best}),
                json!({"encodedXt":hex}),
                json!({"encodedXt":hex, "at":null}),
                json!({"encodedXt":hex, "at":best}),
            ] {
                let answer = node.call(rpc, params).await;
                assert_eq!(answer["result"], expected, "{rpc}: {answer}");
            }
            let raw = node
                .call(
                    "state_call",
                    json!([api, format!("0x{}", hex::encode(arguments(encoded))), best]),
                )
                .await;
            assert_eq!(
                raw["result"],
                format!("0x{}", hex::encode(runtime(&node, api, encoded, best)))
            );
        }
    }
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn payment_queries_preserve_decode_and_runtime_errors() {
    let directory = shukuzo_test_utils::directory::scratch();
    let extrinsics = extrinsics();
    let original = code(&extrinsics, 7);
    let node = system::start_code(directory.path(), original.clone());
    let best = node.client.info().best_hash;
    for (rpc, api, message) in METHODS {
        for malformed in [vec![], vec![0xFF], vec![0x10, 0x84]] {
            let error = OpaqueExtrinsic::decode(&mut &malformed[..]).unwrap_err();
            let answer = node.call(rpc, json!([format!("0x{}", hex::encode(&malformed))])).await;
            assert_eq!(
                answer["error"],
                json!({"code":2, "message":message, "data":format!("{error:?}")})
            );
        }
        for params in [json!([]), json!([null]), json!(["not-hex"]), json!({"extrinsic":"0x00"})] {
            let answer = node.call(rpc, params).await;
            assert_eq!(answer["error"]["code"], -32602);
        }
        for (encoded, at) in [(vec![4, 128], best), (extrinsics[0].clone(), H256::repeat_byte(99))]
        {
            let error = node
                .rpc
                .remote_client()
                .executor()
                .call(at, api, &arguments(&encoded), CallContext::Offchain)
                .unwrap_err();
            let answer = node.call(rpc, json!([format!("0x{}", hex::encode(encoded)), at])).await;
            assert_eq!(
                answer["error"],
                json!({"code":1, "message":message, "data":error.to_string()})
            );
        }
    }
    let genesis = node.client.header(node.client.info().genesis_hash).unwrap().unwrap();
    let mut state = InMemoryBackend::<BlakeTwo256>::from((
        BTreeMap::from([(sp_storage::well_known_keys::CODE.to_vec(), original)]),
        StateVersion::V1,
    ));
    let next = code(&extrinsics, 29);
    let head = node.import(
        &genesis,
        &mut state,
        crate::rpc::writes(None, &[(sp_storage::well_known_keys::CODE, Some(&next))]),
        NewBlockState::Best,
    );
    assert_eq!(node.client.info().best_hash, head.hash());
    let encoded = &extrinsics[0];
    let hex = format!("0x{}", hex::encode(encoded));
    for (rpc, api, _) in METHODS {
        let earlier = expected(api, &runtime(&node, api, encoded, genesis.hash()));
        let later = expected(api, &runtime(&node, api, encoded, head.hash()));
        assert_ne!(earlier, later);
        assert_eq!(node.call(rpc, json!([hex, genesis.hash()])).await["result"], earlier);
        assert_eq!(node.call(rpc, json!([hex, head.hash()])).await["result"], later);
        assert_eq!(node.call(rpc, json!([hex])).await["result"], later);
    }
    node.shutdown().await;
    let directory = shukuzo_test_utils::directory::scratch();
    let (info_rpc, info_api, info_message) = METHODS[0];
    let (rpc, api, message) = METHODS[1];
    let raw = None::<(u64, u64, u64)>.encode();
    let invalid_class = (Compact(1_u64), Compact(2_u64), 3_u8, 4_u64).encode();
    let code = generated::runtime_calls(
        &[("TransactionPaymentApi", 4)],
        &[(info_api, arguments(encoded), invalid_class), (api, arguments(encoded), raw.clone())],
    );
    let node = system::start_code(directory.path(), code);
    let error = sp_api::ApiError::FailedToDecodeReturnValue {
        function: api,
        error: u64::decode(&mut &[][..]).unwrap_err().chain("Could not decode `FeeDetails.tip`"),
        raw,
    };
    let answer = node.call(rpc, json!([hex])).await;
    let bad_class = node.call(info_rpc, json!([hex])).await;
    node.shutdown().await;
    assert_eq!(answer["error"], json!({"code":1, "message":message, "data":error.to_string()}),);
    assert_eq!(bad_class["error"]["code"], 1, "{bad_class}");
    assert_eq!(bad_class["error"]["message"], info_message, "{bad_class}");
    assert!(
        bad_class["error"]["data"].as_str().is_some_and(
            |data| data.contains("Could not decode `DispatchClass`, variant doesn't exist")
        ),
        "{bad_class}"
    );
}
