//! A recorded block's changes and the state they apply to, as the slice keeps them.
use std::collections::BTreeMap;

/// One trie's changed keys with their new values, `None` for a removed key.
pub type Rows = Vec<(Vec<u8>, Option<Vec<u8>>)>;

/// A block's changes by trie: the main trie under `None`, which holds the changed child roots
/// too, and each child trie under its unprefixed storage key.
pub type Changes = BTreeMap<Option<Vec<u8>>, Rows>;

/// Every trie's keys and values, the main trie under `None`.
pub type Tries = BTreeMap<Option<Vec<u8>>, BTreeMap<Vec<u8>, Vec<u8>>>;

/// Applies a block's changes to the state they follow.
pub fn apply(tries: &mut Tries, changes: Changes) {
    for (child, rows) in changes {
        let trie = tries.entry(child.clone()).or_default();
        for (key, value) in rows {
            match value {
                Some(value) => {
                    let _ = trie.insert(key, value);
                }
                None => {
                    let _ = trie.remove(&key);
                }
            }
        }
        if child.is_some() && trie.is_empty() {
            let _ = tries.remove(&child);
        }
    }
}

/// The recorded Finney runtimes that serve only metadata V14, oldest first: each one's spec
/// version, its `state_getMetadata` bytes and the extrinsics of its recorded blocks, each with
/// its length prefix.
pub fn v14_bodies() -> Vec<(u64, Vec<u8>, Vec<Vec<u8>>)> {
    use std::io::Read as _;
    let document: serde_json::Value =
        serde_json::from_slice(&shukuzo_test_utils::vectors::protected("v14-bodies/bodies.json"))
            .unwrap();
    document["runtimes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|runtime| {
            let spec = runtime["spec_version"].as_u64().unwrap();
            let mut metadata = Vec::new();
            let _ = flate2::read::GzDecoder::new(
                &shukuzo_test_utils::vectors::protected(format!(
                    "v14-bodies/metadata/{spec}.scale.gz"
                ))[..],
            )
            .read_to_end(&mut metadata)
            .unwrap();
            assert_eq!(
                hex::encode(sp_crypto_hashing::sha2_256(&metadata)),
                runtime["metadata_sha256"].as_str().unwrap()
            );
            let extrinsics = runtime["blocks"]
                .as_array()
                .unwrap()
                .iter()
                .flat_map(|block| block["extrinsics"].as_array().unwrap())
                .map(|extrinsic| hex::decode(&extrinsic.as_str().unwrap()[2..]).unwrap())
                .collect();
            (spec, metadata, extrinsics)
        })
        .collect()
}
