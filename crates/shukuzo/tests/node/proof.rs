use std::ffi::OsString;

use shukuzo_core::merkle::StorageBytes;
use shukuzo_node::cli::{self, Command};
use shukuzo_test_support::{history, spec};
use sp_runtime::traits::BlakeTwo256;
use sp_trie::{LayoutV1, TrieConfiguration as _};

#[tokio::test]
async fn verify_reads_the_proof_written_by_prove() {
    let directory = shukuzo_test_utils::directory::scratch();
    let key = b"unit".to_vec();
    let value = vec![7];
    let root = LayoutV1::<BlakeTwo256>::trie_root([(&key, &value)]);
    let header = history::header(1, sp_core::H256::zero(), root);
    let hash = header.hash();
    let chain = crate::support::chain::chain(&[spec::fork(0, (hash, 1))]);
    let store = crate::setup::store_chain(directory.path(), chain.clone());
    let finalized = store.authority_set().advance(&[header], None).unwrap().unwrap();
    let row = shukuzo_store::Row { child: None, key, value: StorageBytes::inline(value) };
    shukuzo_store::testing::bootstrap(&store, [row], &finalized);

    let path = directory.path().join("point.scale");
    let path = path.to_str().unwrap();
    let parse = |args: &[&str]| {
        cli::options::parse(&args.iter().map(OsString::from).collect::<Vec<_>>()).unwrap().command
    };
    let Command::Prove(prove) = parse(&[
        "shukuzo",
        "prove",
        "--chain",
        "chain.json",
        "--at",
        "1",
        "--output",
        path,
        "--key",
        "0x756e6974",
    ]) else {
        panic!("prove")
    };
    prove.run(store, shukuzo_store::proof::VERIFY_BYTES).await.unwrap();
    let Command::Verify(verify) = parse(&["shukuzo", "verify", "--chain", "chain.json", path])
    else {
        panic!("verify")
    };
    let mut output = Vec::new();
    verify.run(&chain, &mut output).unwrap();
    assert!(output.ends_with(b"\n"));
    let report: serde_json::Value = serde_json::from_slice(&output).unwrap();
    assert_eq!(report["block"], serde_json::json!({"number": 1, "hash": hash, "state_root": root}));
    assert_eq!(report["rows"], serde_json::json!([{"key": "0x756e6974", "value": "0x07"}]));
}
