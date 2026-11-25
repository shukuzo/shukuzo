use crate::node;
use crate::rpc::{configured, document, genesis};
use core::time::Duration;
use sc_service::KeystoreContainer;
use sc_service::config::KeystoreConfig;
use serde_json::json;
use sp_core::crypto::{KeyTypeId, SecretString};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_keys_copy_missing_aura_records_to_babe_without_overwriting() {
    let directory = shukuzo_test_utils::directory::scratch();
    let document = document(genesis());
    let args = ["--sync=full", "--rpc-methods=unsafe"];
    let root = directory.path().join("custom-keystore");
    let configuration = KeystoreConfig::Path {
        path: root.clone(),
        password: Some(SecretString::new("password".to_owned())),
    };
    let keys = KeystoreContainer::new(&configuration).unwrap();
    for (key_type, phrase, public) in [
        ("aura", "copied", vec![7; 32]),
        ("aura", "source", vec![8; 32]),
        ("babe", "existing", vec![8; 32]),
        ("aura", "empty", Vec::new()),
    ] {
        keys.keystore().insert(KeyTypeId::try_from(key_type).unwrap(), phrase, &public).unwrap();
    }
    drop(keys);
    for _ in 0..2 {
        let (mut config, command) = node::configuration(&document, directory.path(), &args, 32);
        config.keystore = configuration.clone();
        let node = configured(config, command, &document);
        for (public, present) in [(vec![7; 32], true), (vec![8; 32], true), (Vec::new(), false)] {
            let answer = tokio::time::timeout(
                Duration::from_secs(3),
                node.call("author_hasKey", json!([format!("0x{}", hex::encode(public)), "babe"])),
            )
            .await
            .unwrap();
            assert_eq!(answer["result"], json!(present), "{answer}");
        }
        node.shutdown().await;
        let keys = KeystoreContainer::new(&KeystoreConfig::Path {
            path: root.clone(),
            password: Some(SecretString::new("password".to_owned())),
        })
        .unwrap();
        for (public, expected) in [([7; 32], "copied"), ([8; 32], "existing")] {
            assert_eq!(
                keys.local_keystore()
                    .key_phrase_by_type(&public, KeyTypeId(*b"babe"))
                    .unwrap()
                    .as_deref(),
                Some(expected)
            );
        }
    }
}
