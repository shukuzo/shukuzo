//! Chain inputs: the SDK's raw chain spec JSON with Shukuzo's extension.

use crate::{history, runtime};
use sc_consensus_grandpa::AuthoritySetHardFork;
use serde_json::{Value, json};
use shukuzo_test_utils::vectors::protected;
use sp_core::{H256, ed25519};
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::StateVersion;
use sp_storage::well_known_keys::CODE;
use std::sync::LazyLock;

/// A block header of the workspace's chains.
pub type Header = sp_runtime::generic::Header<u32, BlakeTwo256>;

/// A block of the workspace's chains.
pub type Block = sp_runtime::generic::Block<Header, sp_runtime::OpaqueExtrinsic>;

/// The hard fork at `block` that starts GRANDPA set `set_id`, whose one authority signs nothing.
pub fn fork(set_id: u64, block: (H256, u32)) -> AuthoritySetHardFork<Block> {
    AuthoritySetHardFork {
        set_id,
        block,
        authorities: vec![(ed25519::Public::from_raw([1; 32]).into(), 1)],
        last_finalized: None,
    }
}

/// A raw chain spec named `id` whose genesis holds `top`, with the hard forks `forks`.
pub fn document(
    id: &str,
    top: impl IntoIterator<Item = (Vec<u8>, Vec<u8>)>,
    forks: &[AuthoritySetHardFork<Block>],
) -> Value {
    let top: serde_json::Map<String, Value> = top
        .into_iter()
        .map(|(key, value)| {
            (format!("0x{}", hex::encode(key)), json!(format!("0x{}", hex::encode(value))))
        })
        .collect();
    let mut document = json!({
        "name": id, "id": id, "bootNodes": [], "properties": {"ss58Format": 42},
        "genesis": {"raw": {"top": top, "childrenDefault": {}}}
    });
    extension(&mut document, forks);
    document
}

/// The genesis storage of `small`: a runtime of empty metadata and the keys `a` and `b`, built
/// once per process.
fn small_top() -> Vec<(Vec<u8>, Vec<u8>)> {
    static TOP: LazyLock<Vec<(Vec<u8>, Vec<u8>)>> = LazyLock::new(|| {
        vec![
            (CODE.to_vec(), runtime::metadata_code(1, 1, runtime::empty_metadata())),
            (b"a".to_vec(), b"one".to_vec()),
            (b"b".to_vec(), b"two".to_vec()),
        ]
    });
    TOP.clone()
}

/// The chain input whose genesis is `small_top`, with the hard forks `forks`.
pub fn small(forks: &[AuthoritySetHardFork<Block>]) -> Vec<u8> {
    serde_json::to_vec(&document("generated", small_top(), forks)).unwrap()
}

/// The hard fork at `small`'s genesis, set 0.
pub fn small_genesis() -> AuthoritySetHardFork<Block> {
    let state_root = BlakeTwo256::trie_root(small_top(), StateVersion::V1);
    fork(0, (history::header(0, H256::zero(), state_root).hash(), 0))
}

/// Finney's chain spec, protected, with the hard forks `forks`.
pub fn finney(forks: &[AuthoritySetHardFork<Block>]) -> Vec<u8> {
    let mut document = finney_source();
    extension(&mut document, forks);
    serde_json::to_vec(&document).unwrap()
}

/// The hard fork at Finney's genesis, set 0.
pub fn finney_genesis() -> AuthoritySetHardFork<Block> {
    let expected: Value = serde_json::from_slice(&protected("chain/finney/expected.json")).unwrap();
    fork(0, (serde_json::from_value(expected["genesis_hash"].clone()).unwrap(), 0))
}

/// Finney's protected chain spec, as Subtensor ships it, without Shukuzo's extension, parsed
/// once per process.
pub fn finney_source() -> Value {
    static SOURCE: LazyLock<Value> =
        LazyLock::new(|| serde_json::from_slice(&protected("chain/finney/source.json")).unwrap());
    SOURCE.clone()
}

/// The finalized header of `document`'s `grandpaWarpSyncCheckpoint`.
pub fn checkpoint(document: &Value) -> Header {
    let header = document["grandpaWarpSyncCheckpoint"]["finalizedBlockHeader"].as_str().unwrap();
    parity_scale_codec::DecodeAll::decode_all(
        &mut hex::decode(header.strip_prefix("0x").unwrap()).unwrap().as_slice(),
    )
    .unwrap()
}

/// `document` with Shukuzo's extension stating `forks`, and no timestamp or index alias. A chain
/// spec with a `grandpaWarpSyncCheckpoint` states no fork beyond it, because the chain input
/// derives the checkpoint's hard fork itself.
pub fn extension(document: &mut Value, forks: &[AuthoritySetHardFork<Block>]) {
    document["shukuzo"] = json!({
        "hardForks": forks.iter().map(|fork| json!({
            "setId": fork.set_id, "block": fork.block,
            "authorities": fork.authorities, "lastFinalized": fork.last_finalized
        })).collect::<Vec<_>>(),
        "timestamp": null, "indexAliases": []
    });
}

/// The raw chain spec `document` declaring that a new store keeps files of `blocks_per_file`
/// blocks, as a test chain shortens the file range to cross it with few blocks.
pub fn declaring_blocks_per_file(document: &[u8], blocks_per_file: u32) -> Vec<u8> {
    let mut document: Value = serde_json::from_slice(document).unwrap();
    document["shukuzo"]["blocksPerFile"] = json!(blocks_per_file);
    serde_json::to_vec(&document).unwrap()
}
