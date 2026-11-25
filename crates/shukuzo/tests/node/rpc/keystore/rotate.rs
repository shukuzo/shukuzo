use core::time::Duration;
use std::fs;

use parity_scale_codec::Encode as _;
use sc_rpc_api::DenyUnsafe;
use sc_service::KeystoreContainer;
use sc_service::config::KeystoreConfig;
use serde_json::{Value, json};
use shukuzo_test_support::{history, runtime, spec};
use sp_core::H256;
use sp_core::crypto::KeyTypeId;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::StateVersion;
use sp_storage::well_known_keys::CODE;

use crate::node;
use crate::rpc::keystore::{answer, request};
use crate::rpc::{Node, configured};

const ANSWER: Duration = Duration::from_secs(3);

fn document(seed: Option<&str>, fail: bool) -> Vec<u8> {
    let mut data = Vec::new();
    let mut put = |bytes: &[u8]| {
        let packed = sp_runtime_interface::pack_ptr_and_len(data.len() as u32, bytes.len() as u32);
        data.extend_from_slice(bytes);
        packed
    };
    let version = put(&runtime::version(
        "session",
        1,
        1,
        &[("Core", 5), ("Metadata", 1), ("AuraApi", 1), ("SessionKeys", 1)],
    )
    .encode());
    let metadata = put(&runtime::empty_metadata().encode().encode());
    let slot = put(&6000_u64.encode());
    let babe = put(b"babe") as u32;
    let grandpa = put(b"gran") as u32;
    let seed = put(&seed.map(|seed| seed.as_bytes().to_vec()).encode());
    let generated = put(&vec![0_u8; 64].encode());
    let decoded = put(&Some(vec![
        (vec![0_u8; 32], KeyTypeId(*b"babe")),
        (vec![0_u8; 32], KeyTypeId(*b"gran")),
    ])
    .encode());
    // reason: SCALE Vec<u8> with 64 bytes starts with two compact length bytes; the decoded
    // Some<Vec<(Vec<u8>, KeyTypeId)>> starts with Some, two entries and a compact key length.
    let public = generated as u32 + 2;
    let first = decoded as u32 + 3;
    let second = first + 32 + 4 + 1;
    let data: String = data.iter().map(|byte| format!("\\{byte:02x}")).collect();
    let code = wat::parse_str(format!(
        r#"(module
        (import "env" "ext_crypto_sr25519_generate_version_1" (func $sr (param i32 i64) (result i32)))
        (import "env" "ext_crypto_ed25519_generate_version_1" (func $ed (param i32 i64) (result i32)))
        (memory (export "memory") 2)
        (global (export "__heap_base") i32 (i32.const 65536))
        (data (i32.const 0) "{data}")
        (func $copy32 (param $target i32) (param $source i32)
            (local $i i32)
            (loop $copy
                (i32.store8 (i32.add (local.get $target) (local.get $i))
                    (i32.load8_u (i32.add (local.get $source) (local.get $i))))
                (local.set $i (i32.add (local.get $i) (i32.const 1)))
                (br_if $copy (i32.lt_u (local.get $i) (i32.const 32)))))
        (func (export "Core_version") (param i32 i32) (result i64) i64.const {version})
        (func (export "Metadata_metadata") (param i32 i32) (result i64) i64.const {metadata})
        (func (export "Core_execute_block") (param i32 i32) (result i64) i64.const 0)
        (func (export "AuraApi_slot_duration") (param i32 i32) (result i64) i64.const {slot})
        (func (export "SessionKeys_generate_session_keys") (param $input i32) (param $length i32) (result i64)
            (if (i32.or (i32.ne (local.get $length) (i32.const 1))
                        (i32.ne (i32.load8_u (local.get $input)) (i32.const 0))) (then unreachable))
            (call $copy32 (i32.const {public}) (call $sr (i32.const {babe}) (i64.const {seed})))
            (call $copy32 (i32.const {next}) (call $ed (i32.const {grandpa}) (i64.const {seed})))
            {trap}
            i64.const {generated})
        (func (export "SessionKeys_decode_session_keys") (param $input i32) (param i32) (result i64)
            (call $copy32 (i32.const {first}) (i32.add (local.get $input) (i32.const 2)))
            (call $copy32 (i32.const {second}) (i32.add (local.get $input) (i32.const 34)))
            i64.const {decoded}))"#,
        next = public + 32,
        trap = if fail { "unreachable" } else { "" },
    ))
    .unwrap();
    let top = vec![(CODE.to_vec(), code)];
    let root = BlakeTwo256::trie_root(top.clone(), StateVersion::V1);
    let genesis = history::header(0, H256::zero(), root);
    serde_json::to_vec(&spec::document("session", top, &[spec::fork(0, (genesis.hash(), 0))]))
        .unwrap()
}

async fn local(node: &Node, method: &str, params: Value) -> Value {
    let (response, _) = tokio::time::timeout(ANSWER, node.rpc.rpc_query(&request(method, params)))
        .await
        .unwrap()
        .unwrap();
    serde_json::from_str(&response).unwrap()
}

/// Rotated keys answer as the SDK's and persist as its keystore persists them: generated keys
/// are written and survive a restart, keys from a seed are kept in memory.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rotate_keys_match_sdk_and_survive_restart() {
    for seed in [None, Some("//Alice")] {
        let directory = shukuzo_test_utils::directory::scratch();
        let document = document(seed, false);
        let args = ["--sync=full", "--rpc-methods=unsafe"];
        let (config, command) = node::configuration(&document, directory.path(), &args, 32);
        let path = config.data_path.join("keystore");
        let node = configured(config, command, &document);
        let expected = KeystoreContainer::new(&KeystoreConfig::Path {
            path: directory.path().join("expected-keystore"),
            password: None,
        })
        .unwrap();
        let sdk = node.sdk_with_keystore(&args, DenyUnsafe::No, expected.keystore());
        let reference = tokio::time::timeout(ANSWER, answer(&sdk, "author_rotateKeys", json!([])))
            .await
            .unwrap();
        assert!(reference.get("error").is_none(), "{reference}");
        let rotated = node.call("author_rotateKeys", json!([])).await;
        assert!(rotated.get("error").is_none(), "{rotated}");
        if seed.is_some() {
            assert_eq!(rotated, reference);
        }
        let encoded: sp_core::Bytes = serde_json::from_value(rotated["result"].clone()).unwrap();
        let keys: [u8; 64] = encoded.0.try_into().unwrap();
        // reason: the SDK keystore writes generated keys and keeps a seed's keys in memory only.
        let written = fs::read_dir(directory.path().join("expected-keystore")).unwrap().count();
        assert_eq!(written, if seed.is_some() { 0 } else { 2 });
        assert_eq!(fs::read_dir(&path).unwrap().count(), written);
        for query in [json!([rotated["result"]]), json!({"session_keys": rotated["result"]})] {
            assert_eq!(node.call("author_hasSessionKeys", query).await["result"], json!(true));
        }
        drop(sdk);
        node.shutdown().await;
        let (config, command) = node::configuration(&document, directory.path(), &args, 32);
        let node = configured(config, command, &document);
        let kept = json!(seed.is_none());
        for (public, key_type) in [(&keys[..32], "babe"), (&keys[32..], "gran")] {
            let params = json!([format!("0x{}", hex::encode(public)), key_type]);
            assert_eq!(local(&node, "author_hasKey", params).await["result"], kept);
        }
        assert_eq!(
            local(&node, "author_hasSessionKeys", json!([rotated["result"]])).await["result"],
            kept
        );
        node.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rotate_keys_preserve_sdk_unsafe_and_parameter_errors() {
    for (policy, flag) in
        [(DenyUnsafe::Yes, "--rpc-methods=safe"), (DenyUnsafe::No, "--rpc-methods=unsafe")]
    {
        let directory = shukuzo_test_utils::directory::scratch();
        let document = document(Some("//Alice"), false);
        let args = ["--sync=full", flag];
        let (config, command) = node::configuration(&document, directory.path(), &args, 32);
        let node = configured(config, command, &document);
        let mut sdk = node.sdk(&args, policy);
        for params in [json!([]), json!({}), json!([1]), json!({"seed": "//Bob"})] {
            let _ = sdk.extensions_mut().insert(policy);
            let expected =
                tokio::time::timeout(ANSWER, answer(&sdk, "author_rotateKeys", params.clone()))
                    .await
                    .unwrap();
            assert_eq!(
                node.call("author_rotateKeys", params.clone()).await,
                expected,
                "{policy:?}: {params}"
            );
            let _ = sdk.extensions_mut().insert(DenyUnsafe::No);
            let expected =
                tokio::time::timeout(ANSWER, answer(&sdk, "author_rotateKeys", params.clone()))
                    .await
                    .unwrap();
            assert_eq!(
                local(&node, "author_rotateKeys", params.clone()).await,
                expected,
                "{policy:?}: {params}"
            );
        }
        drop(sdk);
        node.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rotate_keys_runtime_failure_answers_as_the_sdk() {
    let directory = shukuzo_test_utils::directory::scratch();
    let document = document(Some("//Alice"), true);
    let args = ["--sync=full", "--rpc-methods=unsafe"];
    let (config, command) = node::configuration(&document, directory.path(), &args, 32);
    let node = configured(config, command, &document);
    let sdk = node.sdk(&args, DenyUnsafe::No);
    let expected =
        tokio::time::timeout(ANSWER, answer(&sdk, "author_rotateKeys", json!([]))).await.unwrap();
    assert!(expected.get("error").is_some(), "{expected}");
    assert_eq!(node.call("author_rotateKeys", json!([])).await, expected);
    drop(sdk);
    node.shutdown().await;
}
