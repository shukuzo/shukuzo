use core::time::Duration;
use std::fs;

use jsonrpsee::RpcModule;
use parity_scale_codec::Encode as _;
use sc_rpc_api::DenyUnsafe;
use sc_service::KeystoreContainer;
use sc_service::config::KeystoreConfig;
use serde_json::{Value, json};
use shukuzo_test_support::{history, runtime, spec};
use sp_core::crypto::KeyTypeId;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::StateVersion;

use crate::node;
use crate::rpc::{self, Node};

const ANSWER: Duration = Duration::from_secs(3);

fn document(seed: Option<&str>, fail: bool) -> Vec<u8> {
    let mut data = runtime::Segment::default();
    let version = data.put(
        &runtime::version(
            "session",
            1,
            1,
            &[("Core", 5), ("Metadata", 1), ("AuraApi", 1), ("SessionKeys", 1)],
        )
        .encode(),
    );
    let metadata = data.put(&runtime::empty_metadata().encode().encode());
    let slot = data.put(&6000_u64.encode());
    let babe = data.place(b"babe");
    let grandpa = data.place(b"gran");
    let seed = data.put(&seed.map(|seed| seed.as_bytes().to_vec()).encode());
    let generated = data.put(&vec![0_u8; 64].encode());
    let decoded = data.put(
        &Some(vec![(vec![0_u8; 32], KeyTypeId(*b"babe")), (vec![0_u8; 32], KeyTypeId(*b"gran"))])
            .encode(),
    );
    // reason: SCALE Vec<u8> with 64 bytes starts with two compact length bytes; the decoded
    // Some<Vec<(Vec<u8>, KeyTypeId)>> starts with Some, two entries and a compact key length.
    let public = generated as u32 + 2;
    let first = decoded as u32 + 3;
    let second = first + 32 + 4 + 1;
    let code = data.module(
        r#"(import "env" "ext_crypto_sr25519_generate_version_1" (func $sr (param i32 i64) (result i32)))
        (import "env" "ext_crypto_ed25519_generate_version_1" (func $ed (param i32 i64) (result i32)))"#,
        &format!(
            r#"(func $copy32 (param $target i32) (param $source i32)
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
            i64.const {decoded})"#,
            next = public + 32,
            trap = if fail { "unreachable" } else { "" },
        ),
    );
    let top = vec![(sp_storage::well_known_keys::CODE.to_vec(), code)];
    let root = BlakeTwo256::trie_root(top.clone(), StateVersion::V1);
    let genesis = history::header(0, sp_core::H256::zero(), root);
    serde_json::to_vec(&spec::document("session", top, &[spec::fork(0, (genesis.hash(), 0))]))
        .unwrap()
}

fn request(method: &str, params: Value) -> String {
    json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).to_string()
}

async fn answer(sdk: &RpcModule<()>, method: &str, params: Value) -> Value {
    let (answer, _) = sdk.raw_json_request(&request(method, params), 1).await.unwrap();
    serde_json::from_str(&answer).unwrap()
}

async fn local(node: &Node, method: &str, params: Value) -> Value {
    let (response, _) =
        tokio::time::timeout(ANSWER, node.rpc.handlers().rpc_query(&request(method, params)))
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
        let node = rpc::configured(config, command, &document);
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
        let cases = [
            ("test", "not a secret URI", format!("0x{}", hex::encode([7; 32]))),
            ("babe", "//Alice", format!("0x{}", hex::encode([8; 32]))),
            ("test", "", "0x".to_owned()),
            ("\u{e9}\u{e9}", "//Bob", "0x09".to_owned()),
            ("test", "//Bob", format!("0x{}", hex::encode([7; 32]))),
        ];
        let membership = async |node: &Node, sdk: &RpcModule<()>, public: &str, kind: &str| {
            let params = json!([public, kind]);
            let reference = answer(sdk, "author_hasKey", params.clone()).await;
            assert_eq!(node.call("author_hasKey", params.clone()).await, reference);
            assert_eq!(local(node, "author_hasKey", params).await, reference);
            reference["result"].clone()
        };
        if seed.is_none() {
            for (kind, _, public) in &cases {
                assert_eq!(membership(&node, &sdk, public, kind).await, false);
            }
            for (kind, suri, public) in &cases {
                let params = json!([kind, suri, public]);
                let inserted = answer(&sdk, "author_insertKey", params.clone()).await;
                assert_eq!(inserted.get("result"), Some(&Value::Null), "{inserted}");
                assert_eq!(node.call("author_insertKey", params.clone()).await, inserted);
                assert_eq!(membership(&node, &sdk, public, kind).await, true);
                assert_eq!(local(&node, "author_insertKey", params).await, inserted);
                assert_eq!(membership(&node, &sdk, public, kind).await, true);
            }
            assert_eq!(membership(&node, &sdk, "0x", "babe").await, false);
            assert_eq!(membership(&node, &sdk, "0x010203", "test").await, false);
        }
        drop(sdk);
        node.shutdown().await;
        let (config, command) = node::configuration(&document, directory.path(), &args, 32);
        let node = rpc::configured(config, command, &document);
        if seed.is_none() {
            let sdk = node.sdk_with_keystore(&args, DenyUnsafe::No, expected.keystore());
            for (kind, _, public) in &cases {
                assert_eq!(membership(&node, &sdk, public, kind).await, true);
            }
            assert_eq!(membership(&node, &sdk, "0x", "babe").await, false);
            assert_eq!(membership(&node, &sdk, "0x010203", "test").await, false);
        }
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
    for (policy, flag, fail) in [
        (DenyUnsafe::Yes, "--rpc-methods=safe", false),
        (DenyUnsafe::No, "--rpc-methods=unsafe", false),
        (DenyUnsafe::No, "--rpc-methods=unsafe", true),
    ] {
        let directory = shukuzo_test_utils::directory::scratch();
        let document = document(Some("//Alice"), fail);
        let args = ["--sync=full", flag];
        let expected = KeystoreContainer::new(&KeystoreConfig::Path {
            path: directory.path().join("expected-keystore"),
            password: None,
        })
        .unwrap();
        let (config, command) = node::configuration(&document, directory.path(), &args, 32);
        let node = rpc::configured(config, command, &document);
        let mut sdk = node.sdk_with_keystore(&args, policy, expected.keystore());
        if !fail {
            for params in [
                json!(["test", "//Alice", "0x01"]),
                json!(["bad", "//Alice", "0x01"]),
                json!(["", "//Alice", "0x01"]),
                json!(["longer", "//Alice", "0x01"]),
                json!(["test", "//Alice"]),
                json!(["test", "//Alice", "0x0"]),
                json!({"key_type": "test", "suri": "//Alice", "public": "0x01"}),
                json!({"keyType": "test", "suri": "//Alice", "public": "0x01"}),
            ] {
                assert_eq!(
                    node.call("author_insertKey", params.clone()).await,
                    answer(&sdk, "author_insertKey", params.clone()).await,
                    "{policy:?}: {params}",
                );
                let query = json!(["0x01", "test"]);
                assert_eq!(
                    node.call("author_hasKey", query.clone()).await,
                    answer(&sdk, "author_hasKey", query).await
                );
            }
            for (method, params) in [
                ("author_hasKey", json!(["0x0102", "bad"])),
                ("author_hasSessionKeys", json!(["0x"])),
                ("author_hasSessionKeys", json!(["0x010203"])),
            ] {
                assert_eq!(
                    node.call(method, params.clone()).await,
                    answer(&sdk, method, params.clone()).await,
                    "{policy:?}: {method} {params}",
                );
            }
        }
        for params in [json!([]), json!({}), json!([1]), json!({"seed": "//Bob"})] {
            let _ = sdk.extensions_mut().insert(policy);
            let expected =
                tokio::time::timeout(ANSWER, answer(&sdk, "author_rotateKeys", params.clone()))
                    .await
                    .unwrap();
            let actual = node.call("author_rotateKeys", params.clone()).await;
            if fail {
                let expected_message = expected["error"]["message"].as_str().unwrap();
                let actual_message = actual["error"]["message"].as_str().unwrap();
                assert_eq!(actual["error"]["code"], expected["error"]["code"], "{actual}");
                assert_eq!(
                    actual_message.split_once("0x").map(|(prefix, _)| prefix),
                    expected_message.split_once("0x").map(|(prefix, _)| prefix),
                    "{actual} vs {expected}"
                );
                assert_eq!(
                    actual_message.rsplit_once(" - ").map(|(_, suffix)| suffix),
                    expected_message.rsplit_once(" - ").map(|(_, suffix)| suffix),
                    "{actual} vs {expected}"
                );
                if matches!(policy, DenyUnsafe::No) {
                    assert_eq!(
                        local(&node, "author_rotateKeys", params.clone()).await,
                        actual,
                        "{policy:?}: {params}"
                    );
                }
            } else {
                assert_eq!(actual, expected, "{policy:?}: {params}");
                if matches!(policy, DenyUnsafe::No) {
                    assert_eq!(
                        local(&node, "author_rotateKeys", params.clone()).await,
                        expected,
                        "{policy:?}: {params}"
                    );
                }
            }
        }
        drop(sdk);
        node.shutdown().await;
    }
    for (decoded, expected) in [
        (None, None),
        (Some(Vec::new()), None),
        (Some(vec![(vec![7_u8; 32], KeyTypeId(*b"test"))]), Some(true)),
        (Some(vec![(vec![8_u8; 32], KeyTypeId(*b"test"))]), Some(false)),
        (Some(vec![(vec![7_u8; 32], KeyTypeId(*b"babe"))]), Some(false)),
    ] {
        let directory = shukuzo_test_utils::directory::scratch();
        let code = runtime::module(&[
            (
                "Core_version",
                runtime::version(
                    "session",
                    1,
                    1,
                    &[("Core", 5), ("Metadata", 1), ("AuraApi", 1), ("SessionKeys", 1)],
                )
                .encode(),
            ),
            ("Metadata_metadata", runtime::empty_metadata().encode().encode()),
            ("Core_execute_block", Vec::new()),
            ("AuraApi_slot_duration", sp_consensus_aura::SlotDuration::from_millis(6000).encode()),
            ("SessionKeys_decode_session_keys", decoded.encode()),
        ]);
        let top = vec![(sp_storage::well_known_keys::CODE.to_vec(), code)];
        let root = BlakeTwo256::trie_root(top.clone(), StateVersion::V1);
        let genesis = history::header(0, sp_core::H256::zero(), root);
        let document = serde_json::to_vec(&spec::document(
            "session",
            top,
            &[spec::fork(0, (genesis.hash(), 0))],
        ))
        .unwrap();
        let args = ["--sync=full", "--rpc-methods=unsafe"];
        let (config, command) = node::configuration(&document, directory.path(), &args, 32);
        let reference = KeystoreContainer::new(&KeystoreConfig::Path {
            path: directory.path().join("expected-keystore"),
            password: None,
        })
        .unwrap();
        let node = rpc::configured(config, command, &document);
        let sdk = node.sdk_with_keystore(&args, DenyUnsafe::No, reference.keystore());
        let insert = json!(["test", "//Alice", format!("0x{}", hex::encode([7; 32]))]);
        let inserted = answer(&sdk, "author_insertKey", insert.clone()).await;
        assert!(inserted.get("error").is_none(), "{inserted}");
        assert_eq!(node.call("author_insertKey", insert).await, inserted);
        let params = json!(["0x010203"]);
        let reference = answer(&sdk, "author_hasSessionKeys", params.clone()).await;
        match expected {
            Some(value) => assert_eq!(reference["result"], json!(value)),
            None => assert!(reference.get("error").is_some(), "{reference}"),
        }
        assert_eq!(node.call("author_hasSessionKeys", params.clone()).await, reference);
        assert_eq!(local(&node, "author_hasSessionKeys", params).await, reference);
        drop(sdk);
        node.shutdown().await;
    }
}
