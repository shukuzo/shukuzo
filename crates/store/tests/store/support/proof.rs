use std::collections::BTreeMap;

use serde::Deserialize;
use sp_core::H256;

pub(crate) const FILES: [(&str, &[u8]); 4] = [
    ("main-v0.json", include_bytes!("../../../../../vectors/proof/main-v0.json")),
    ("main-v1.json", include_bytes!("../../../../../vectors/proof/main-v1.json")),
    ("child-v0.json", include_bytes!("../../../../../vectors/proof/child-v0.json")),
    ("child-v1.json", include_bytes!("../../../../../vectors/proof/child-v1.json")),
];
pub(crate) const MANIFEST: &[u8] = include_bytes!("../../../../../vectors/proof/manifest.json");

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Recorded {
    state_version: String,
    root: String,
    trie: Option<String>,
    keys: Vec<String>,
    proof: Vec<String>,
    expected: Vec<(String, Option<String>)>,
}

pub(crate) struct Vector {
    pub root: H256,
    pub trie: Option<Vec<u8>>,
    pub keys: Vec<Vec<u8>>,
    pub nodes: Vec<Vec<u8>>,
    pub expected: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
}

fn bytes(value: &str) -> Vec<u8> {
    hex::decode(value.strip_prefix("0x").expect("a vector's hex starts with 0x"))
        .expect("a vector's hex decodes")
}

pub(crate) fn read(data: &[u8]) -> Vector {
    let data: Recorded = serde_json::from_slice(data).expect("the vector parses");
    assert!(matches!(data.state_version.as_str(), "v0" | "v1"));
    Vector {
        root: H256::from_slice(&bytes(&data.root)),
        trie: data.trie.as_deref().map(bytes),
        keys: data.keys.iter().map(|key| bytes(key)).collect(),
        nodes: data.proof.iter().map(|node| bytes(node)).collect(),
        expected: data
            .expected
            .iter()
            .map(|(key, value)| (bytes(key), value.as_deref().map(bytes)))
            .collect(),
    }
}
