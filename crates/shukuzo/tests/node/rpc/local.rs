use std::fs;
use std::fs::File;
use std::io::Write as _;
use std::path::Path;

use jsonrpsee::RpcModule;
use parity_scale_codec::Encode as _;
use sc_rpc_api::DenyUnsafe;
use sc_rpc_api::offchain::OffchainApiServer as _;
use sc_service::KeystoreContainer;
use sc_service::config::KeystoreConfig;
use serde_json::{Value, json};
use shukuzo_test_support::{history, runtime, spec};
use sp_core::H256;
use sp_core::crypto::KeyTypeId;
use sp_core::offchain::storage::InMemOffchainStorage;
use sp_core::offchain::{OffchainStorage as _, STORAGE_PREFIX};
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::StateVersion;
use sp_storage::well_known_keys::CODE;

use crate::node;
use crate::rpc::{configured, document, genesis};

async fn sdk_answer(module: &RpcModule<()>, method: &str, params: Value) -> Value {
    let request = json!({
        "jsonrpc": "2.0", "id": 1, "method": method, "params": params,
    })
    .to_string();
    let (answer, _) = module.raw_json_request(&request, 1).await.unwrap();
    serde_json::from_str(&answer).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn offchain_mutations_match_sdk_and_survive_restart() {
    let directory = shukuzo_test_utils::directory::scratch();
    let document = document(genesis());
    let args = ["--sync=full", "--rpc-methods=unsafe"];
    let mut sdk = sc_rpc::offchain::Offchain::new(InMemOffchainStorage::default())
        .into_rpc()
        .remove_context();
    let _ = sdk.extensions_mut().insert(DenyUnsafe::No);
    for pass in 0..2 {
        let (config, command) = node::configuration(&document, directory.path(), &args, 32);
        let path = config.data_path.join("offchain").join("1");
        let node = configured(config, command, &document);
        for key in ["0x", "0x00ff"] {
            let params = json!(["PERSISTENT", key]);
            assert_eq!(
                node.call("offchain_localStorageGet", params.clone()).await,
                sdk_answer(&sdk, "offchain_localStorageGet", params).await,
            );
        }
        for (index, (method, params)) in [
            ("offchain_localStorageSet", json!(["PERSISTENT", "0x", "0x"])),
            ("offchain_localStorageSet", json!(["PERSISTENT", "0x00ff", "0xff0001"])),
            ("offchain_localStorageSet", json!(["PERSISTENT", "0x", "0x0102"])),
            ("offchain_localStorageClear", json!(["PERSISTENT", "0x00ff"])),
            ("offchain_localStorageClear", json!(["PERSISTENT", "0x00ff"])),
            ("offchain_localStorageSet", json!(["PERSISTENT", "0x00ff", "0x0203"])),
        ]
        .into_iter()
        .enumerate()
        {
            let expected = sdk_answer(&sdk, method, params.clone()).await;
            assert_eq!(expected["result"], Value::Null);
            assert!(expected.get("error").is_none(), "{expected}");
            let actual = if (pass + index) % 2 == 0 {
                node.call(method, params).await
            } else {
                let request = json!({
                    "jsonrpc": "2.0", "id": 1, "method": method, "params": params,
                })
                .to_string();
                let (answer, _) = node.rpc.rpc_query(&request).await.unwrap();
                serde_json::from_str(&answer).unwrap()
            };
            assert_eq!(actual, expected, "{method}");
            assert!(path.is_file(), "a successful write has a selected record file");
            for key in ["0x", "0x00ff", "0x01"] {
                let params = json!(["PERSISTENT", key]);
                let expected = sdk_answer(&sdk, "offchain_localStorageGet", params.clone()).await;
                assert_eq!(node.call("offchain_localStorageGet", params.clone()).await, expected);
                let request = json!({
                    "jsonrpc": "2.0", "id": 1, "method": "offchain_localStorageGet", "params": params,
                })
                .to_string();
                let (answer, _) = node.rpc.rpc_query(&request).await.unwrap();
                assert_eq!(serde_json::from_str::<Value>(&answer).unwrap(), expected);
            }
        }
        node.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn offchain_mutations_preserve_sdk_policy_and_storage_errors() {
    for (policy, flag) in
        [(DenyUnsafe::Yes, "--rpc-methods=safe"), (DenyUnsafe::No, "--rpc-methods=unsafe")]
    {
        let directory = shukuzo_test_utils::directory::scratch();
        let document = document(genesis());
        let args = ["--sync=full", flag];
        let (config, command) = node::configuration(&document, directory.path(), &args, 32);
        let node = configured(config, command, &document);
        let mut sdk = sc_rpc::offchain::Offchain::new(InMemOffchainStorage::default())
            .into_rpc()
            .remove_context();
        let _ = sdk.extensions_mut().insert(policy);
        for kind in ["PERSISTENT", "LOCAL"] {
            for (method, params) in [
                ("offchain_localStorageSet", json!([kind, "0x00ff", "0x0102"])),
                ("offchain_localStorageGet", json!([kind, "0x00ff"])),
                ("offchain_localStorageClear", json!([kind, "0x00ff"])),
            ] {
                assert_eq!(
                    node.call(method, params.clone()).await,
                    sdk_answer(&sdk, method, params).await,
                    "{policy:?}: {method} {kind}",
                );
            }
        }
        node.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_only_offchain_records_match_sdk_after_restart() {
    let directory = shukuzo_test_utils::directory::scratch();
    let document = document(genesis());
    let args = ["--sync=full", "--rpc-methods=unsafe"];
    let (config, _) = node::configuration(&document, directory.path(), &args, 32);
    let path = config.data_path.join("offchain");
    drop(config);
    fs::create_dir_all(&path).unwrap();
    let rows = [(Vec::new(), Vec::new()), (vec![0, 255], vec![255, 0, 1])];
    let mut file = File::create(path.join("1")).unwrap();
    file.write_all(&1_u32.to_le_bytes()).unwrap();
    file.write_all(&u32::try_from(rows.len()).unwrap().to_le_bytes()).unwrap();
    let mut storage = InMemOffchainStorage::default();
    for (key, value) in &rows {
        file.write_all(&u32::try_from(key.len()).unwrap().to_le_bytes()).unwrap();
        file.write_all(&u32::try_from(value.len()).unwrap().to_le_bytes()).unwrap();
        file.write_all(key).unwrap();
        file.write_all(value).unwrap();
        storage.set(STORAGE_PREFIX, key, value);
    }
    drop(file);

    for _ in 0..2 {
        let (config, command) = node::configuration(&document, directory.path(), &args, 32);
        let node = configured(config, command, &document);
        let mut sdk = node.sdk(&args, DenyUnsafe::No);
        sdk.merge(sc_rpc::offchain::Offchain::new(storage.clone()).into_rpc()).unwrap();
        for key in [Vec::new(), vec![0, 255], vec![1]] {
            let params = json!(["PERSISTENT", format!("0x{}", hex::encode(key))]);
            let request = json!({
                "jsonrpc": "2.0", "id": 1, "method": "offchain_localStorageGet", "params": params,
            })
            .to_string();
            let (expected, _) = sdk.raw_json_request(&request, 1).await.unwrap();
            let expected: Value = serde_json::from_str(&expected).unwrap();
            assert_eq!(node.call("offchain_localStorageGet", params).await, expected);
            let (local, _) = node.rpc.rpc_query(&request).await.unwrap();
            assert_eq!(serde_json::from_str::<Value>(&local).unwrap(), expected);
        }
        drop(sdk);
        node.shutdown().await;
    }
}

fn session_document(decoded: Option<Vec<(Vec<u8>, KeyTypeId)>>) -> Vec<u8> {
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
    let top = vec![(CODE.to_vec(), code)];
    let root = BlakeTwo256::trie_root(top.clone(), StateVersion::V1);
    let genesis = history::header(0, H256::zero(), root);
    serde_json::to_vec(&spec::document("session", top, &[spec::fork(0, (genesis.hash(), 0))]))
        .unwrap()
}

fn insert(path: &Path) {
    KeystoreContainer::new(&KeystoreConfig::Path { path: path.to_path_buf(), password: None })
        .unwrap()
        .keystore()
        .insert(KeyTypeId(*b"test"), "//Alice", &[7; 32])
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_only_session_keys_use_runtime_decoding_and_sdk_membership() {
    for (decoded, expected) in [
        (None, None),
        (Some(Vec::new()), Some(true)),
        (Some(vec![(vec![7; 32], KeyTypeId(*b"test"))]), Some(true)),
        (Some(vec![(vec![8; 32], KeyTypeId(*b"test"))]), Some(false)),
        (Some(vec![(vec![7; 32], KeyTypeId(*b"babe"))]), Some(false)),
    ] {
        let directory = shukuzo_test_utils::directory::scratch();
        let document = session_document(decoded);
        let args = ["--sync=full", "--rpc-methods=unsafe"];
        let (config, command) = node::configuration(&document, directory.path(), &args, 32);
        insert(&config.data_path.join("keystore"));
        let expected_path = directory.path().join("expected-keystore");
        insert(&expected_path);
        let expected_keystore =
            KeystoreContainer::new(&KeystoreConfig::Path { path: expected_path, password: None })
                .unwrap();
        let node = configured(config, command, &document);
        let sdk = node.sdk_with_keystore(&args, DenyUnsafe::No, expected_keystore.keystore());
        let params = json!(["0x010203"]);
        let request = json!({
            "jsonrpc": "2.0", "id": 1, "method": "author_hasSessionKeys", "params": params,
        })
        .to_string();
        let (answer, _) = sdk.raw_json_request(&request, 1).await.unwrap();
        let answer: Value = serde_json::from_str(&answer).unwrap();
        match expected {
            Some(expected) => assert_eq!(answer["result"], json!(expected)),
            None => assert!(answer.get("error").is_some(), "{answer}"),
        }
        assert_eq!(node.call("author_hasSessionKeys", params).await, answer);
        let (local, _) = node.rpc.rpc_query(&request).await.unwrap();
        assert_eq!(serde_json::from_str::<Value>(&local).unwrap(), answer);
        drop(sdk);
        node.shutdown().await;
    }
}
