use std::ffi::OsString;
use std::sync::Arc;

use parity_scale_codec::Encode as _;
use shukuzo_core::merkle::StorageBytes;
use shukuzo_node::cli::proof::ProofError;
use shukuzo_node::cli::{self, Command};
use shukuzo_test_support::{history, spec};
use sp_runtime::traits::BlakeTwo256;
use sp_storage::ChildInfo;
use sp_trie::{LayoutV1, TrieConfiguration as _};

#[tokio::test]
async fn verify_reads_the_proof_written_by_prove() {
    let directory = shukuzo_test_utils::directory::scratch();
    let key = b"unit".to_vec();
    let value = vec![7];
    let child = ChildInfo::new_default(b"child");
    let child_key = b"leaf".to_vec();
    let child_value = vec![9, 10];
    let child_root = LayoutV1::<BlakeTwo256>::trie_root([(&child_key, &child_value)]);
    let root = LayoutV1::<BlakeTwo256>::trie_root([
        (key.as_slice(), value.as_slice()),
        (child.prefixed_storage_key().as_slice(), child_root.encode().as_slice()),
    ]);
    let header = history::header(1, sp_core::H256::zero(), root);
    let hash = header.hash();
    let chain = crate::support::chain::chain(&[spec::fork(0, (hash, 1))]);
    let store = crate::setup::store_chain(directory.path(), chain.clone());
    let finalized = store.authority_set().advance(&[header], None).unwrap().unwrap();
    let rows = [
        shukuzo_store::Row { child: None, key, value: StorageBytes::inline(value) },
        shukuzo_store::Row {
            child: None,
            key: child.prefixed_storage_key().into_inner(),
            value: StorageBytes::inline(child_root.encode()),
        },
        shukuzo_store::Row {
            child: Some(child.clone()),
            key: child_key,
            value: StorageBytes::inline(child_value),
        },
    ];
    shukuzo_store::testing::bootstrap(&store, rows, &finalized);

    let parse = |args: &[&str]| {
        cli::options::parse(&args.iter().map(OsString::from).collect::<Vec<_>>()).unwrap().command
    };
    let hash_arg = format!("{hash:#x}");
    for at in ["1", hash_arg.as_str()] {
        let path = directory.path().join(format!("point-{at}.scale"));
        let path = path.to_str().unwrap();
        let Command::Prove(prove) = parse(&[
            "shukuzo",
            "prove",
            "--chain",
            "chain.json",
            "--at",
            at,
            "--output",
            path,
            "--key",
            "0x756e6974",
        ]) else {
            panic!("prove")
        };
        prove.run(Arc::clone(&store), shukuzo_store::proof::VERIFY_BYTES).await.unwrap();
        let Command::Verify(verify) = parse(&["shukuzo", "verify", "--chain", "chain.json", path])
        else {
            panic!("verify")
        };
        let mut output = Vec::new();
        verify.run(&chain, &mut output).unwrap();
        assert!(output.ends_with(b"\n"));
        let report: serde_json::Value = serde_json::from_slice(&output).unwrap();
        assert_eq!(
            report["block"],
            serde_json::json!({"number": 1, "hash": hash, "state_root": root})
        );
        assert_eq!(report["trie"], serde_json::Value::Null);
        assert_eq!(report["rows"], serde_json::json!([{"key": "0x756e6974", "value": "0x07"}]));
    }

    let child_path = directory.path().join("child.scale");
    let child_path = child_path.to_str().unwrap();
    let child_trie = format!("0x{}", hex::encode(child.storage_key()));
    let Command::Prove(child_prove) = parse(&[
        "shukuzo",
        "prove",
        "--chain",
        "chain.json",
        "--at",
        "1",
        "--trie",
        &child_trie,
        "--output",
        child_path,
        "--key",
        "0x6c656166",
    ]) else {
        panic!("prove child")
    };
    let unverified = child_prove.run(Arc::clone(&store), 1).await.unwrap_err();
    assert!(matches!(unverified, ProofError::Unverified { budget: 1 }), "{unverified}");
    assert!(!std::path::Path::new(child_path).exists());
    child_prove.run(store, shukuzo_store::proof::VERIFY_BYTES).await.unwrap();
    let Command::Verify(verify) =
        parse(&["shukuzo", "verify", "--chain", "chain.json", child_path])
    else {
        panic!("verify child")
    };
    let mut output = Vec::new();
    verify.run(&chain, &mut output).unwrap();
    let report: serde_json::Value = serde_json::from_slice(&output).unwrap();
    assert_eq!(
        report["trie"],
        format!("0x{}", hex::encode(child.prefixed_storage_key().as_slice()))
    );
    assert_eq!(report["rows"], serde_json::json!([{"key": "0x6c656166", "value": "0x090a"}]));

    let interval_dir = shukuzo_test_utils::directory::scratch();
    let (interval_store, generated) =
        crate::setup::native(interval_dir.path(), 29, 31, |base, doc| {
            crate::setup::store(&crate::setup::store_directory(base, doc), doc, 32)
        });
    let interval_chain = crate::setup::chain(&generated.document, 32);
    let interval_path = interval_dir.path().join("interval.scale");
    let interval_path = interval_path.to_str().unwrap();
    let Command::Prove(interval_prove) = parse(&[
        "shukuzo",
        "prove",
        "--chain",
        "chain.json",
        "--from",
        "30",
        "--to",
        "31",
        "--entry",
        "Physical.Item",
        "--output",
        interval_path,
    ]) else {
        panic!("prove interval")
    };
    interval_prove.run(interval_store, shukuzo_store::proof::VERIFY_BYTES).await.unwrap();
    let Command::Verify(verify) =
        parse(&["shukuzo", "verify", "--chain", "chain.json", interval_path])
    else {
        panic!("verify interval")
    };
    let mut output = Vec::new();
    verify.run(&interval_chain, &mut output).unwrap();
    let report: serde_json::Value = serde_json::from_slice(&output).unwrap();
    assert_eq!(report["blocks"], serde_json::json!([30, 31]));
    assert_eq!(report["genesis_hash"], serde_json::json!(interval_chain.genesis().hash()));
    assert_eq!(report["chain_specification_hash"], serde_json::json!(interval_chain.hash()));
}
