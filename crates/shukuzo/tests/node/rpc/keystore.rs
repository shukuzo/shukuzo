use crate::node;
use crate::rpc::{Node, configured, document, genesis};
use jsonrpsee::RpcModule;
use sc_rpc_api::DenyUnsafe;
use sc_service::KeystoreContainer;
use sc_service::config::KeystoreConfig;
use serde_json::{Value, json};

mod rotate;
mod startup;

fn request(method: &str, params: Value) -> String {
    json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).to_string()
}

async fn answer(sdk: &RpcModule<()>, method: &str, params: Value) -> Value {
    let (answer, _) = sdk.raw_json_request(&request(method, params), 1).await.unwrap();
    serde_json::from_str(&answer).unwrap()
}

async fn membership(node: &Node, sdk: &RpcModule<()>, public: &str, key_type: &str) {
    let params = json!([public, key_type]);
    let expected = answer(sdk, "author_hasKey", params.clone()).await;
    assert_eq!(node.call("author_hasKey", params.clone()).await, expected);
    let (local, _) = node.rpc.rpc_query(&request("author_hasKey", params)).await.unwrap();
    assert_eq!(serde_json::from_str::<Value>(&local).unwrap(), expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn insert_key_matches_sdk_opaque_records_and_survives_restart() {
    let directory = shukuzo_test_utils::directory::scratch();
    let document = document(genesis());
    let args = ["--sync=full", "--rpc-methods=unsafe"];
    let expected = KeystoreContainer::new(&KeystoreConfig::Path {
        path: directory.path().join("expected-keystore"),
        password: None,
    })
    .unwrap();
    let cases = [
        ("test", "not a secret URI", format!("0x{}", hex::encode([7; 32]))),
        ("babe", "//Alice", format!("0x{}", hex::encode([8; 32]))),
        ("test", "", "0x".to_owned()),
        ("\u{e9}\u{e9}", "//Bob", "0x09".to_owned()),
        ("test", "//Bob", format!("0x{}", hex::encode([7; 32]))),
    ];
    for pass in 0..2 {
        let (config, command) = node::configuration(&document, directory.path(), &args, 32);
        let node = configured(config, command, &document);
        let sdk = node.sdk_with_keystore(&args, DenyUnsafe::No, expected.keystore());
        for (key_type, _, public) in &cases {
            membership(&node, &sdk, public, key_type).await;
        }
        for (index, (key_type, suri, public)) in cases.iter().enumerate() {
            let params = json!([key_type, suri, public]);
            let expected = answer(&sdk, "author_insertKey", params.clone()).await;
            assert!(expected.get("error").is_none(), "{expected}");
            assert_eq!(expected["result"], Value::Null);
            let actual = if (pass + index) % 2 == 0 {
                node.call("author_insertKey", params).await
            } else {
                let (actual, _) =
                    node.rpc.rpc_query(&request("author_insertKey", params)).await.unwrap();
                serde_json::from_str(&actual).unwrap()
            };
            assert_eq!(actual, expected);
            membership(&node, &sdk, public, key_type).await;
            let present = answer(&sdk, "author_hasKey", json!([public, key_type])).await;
            assert_eq!(present["result"], json!(true));
        }
        membership(&node, &sdk, "0x", "babe").await;
        membership(&node, &sdk, "0x010203", "test").await;
        drop(sdk);
        node.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn insert_key_preserves_sdk_policy_key_type_and_parameter_errors() {
    for (policy, flag) in
        [(DenyUnsafe::Yes, "--rpc-methods=safe"), (DenyUnsafe::No, "--rpc-methods=unsafe")]
    {
        let directory = shukuzo_test_utils::directory::scratch();
        let document = document(genesis());
        let args = ["--sync=full", flag];
        let expected = KeystoreContainer::new(&KeystoreConfig::Path {
            path: directory.path().join("expected-keystore"),
            password: None,
        })
        .unwrap();
        let (config, command) = node::configuration(&document, directory.path(), &args, 32);
        let node = configured(config, command, &document);
        let sdk = node.sdk_with_keystore(&args, policy, expected.keystore());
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
        drop(sdk);
        node.shutdown().await;
    }
}
