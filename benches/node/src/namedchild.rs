use std::collections::HashMap;

use sc_rpc_api::child_state::ChildStateApiServer as _;
use serde_json::json;
use sp_core::storage::{StorageData, StorageKey};
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::ChildInfo;
use sp_trie::StorageProof;

use crate::{calls, enumeration, network};

pub(crate) fn run() {
    let child = ChildInfo::new_default(b"served");
    let missing = ChildInfo::new_default(b"missing");
    calls::run_child(&child, enumeration::key, |calls| {
        let executor = calls::executor();
        let (_, sdk) = calls::state(&calls.built.client, executor.clone());
        let (_, memory) = calls::state(&calls.built.memory, executor);
        for (place, number) in
            network::places().into_iter().filter(|(_, number)| *number >= network::FIRST)
        {
            let header = &calls.built.headers[number as usize];
            let hash = header.hash();
            let mut marker_value = vec![8; 64];
            marker_value[..4].copy_from_slice(&number.to_le_bytes());
            for (child_name, selected) in
                [("a present child", &child), ("an absent child", &missing)]
            {
                let storage_key = selected.prefixed_storage_key();
                for (value_name, key, value) in [
                    (
                        "a 1-byte value",
                        StorageKey(enumeration::key(0, number)),
                        Some(StorageData(vec![8; 1])),
                    ),
                    (
                        "a 16-byte value",
                        StorageKey(enumeration::key(1, number)),
                        Some(StorageData(vec![8; 16])),
                    ),
                    (
                        "a 256-byte value",
                        StorageKey(enumeration::key(2, number)),
                        Some(StorageData(vec![8; 256])),
                    ),
                    (
                        "a 64-byte marker",
                        StorageKey(enumeration::key(network::KEYS - 1, number)),
                        Some(StorageData(marker_value.clone())),
                    ),
                    (
                        "a main-only code key",
                        StorageKey(sp_storage::well_known_keys::CODE.to_vec()),
                        None,
                    ),
                ] {
                    let expected = if selected == &child { value } else { None };
                    assert_eq!(
                        memory.storage(storage_key.clone(), key.clone(), Some(hash)).unwrap(),
                        expected
                    );
                    let shape = format!("for {value_name} in {child_name} {place}");
                    let params = [
                        ("child_storage_key", json!(&storage_key)),
                        ("key", json!(&key)),
                        ("hash", json!(hash)),
                    ];
                    calls::parameters(
                        &calls,
                        &["childstate_getStorage"],
                        &shape,
                        &params,
                        &serde_json::to_value(&expected).unwrap(),
                        || sdk.storage(storage_key.clone(), key.clone(), Some(hash)).unwrap(),
                        calls::Iterations { rpc: 100, sdk: 100 },
                    );
                    let expected_hash = expected.as_ref().map(|value| BlakeTwo256::hash(&value.0));
                    assert_eq!(
                        memory.storage_hash(storage_key.clone(), key.clone(), Some(hash)).unwrap(),
                        expected_hash
                    );
                    calls::parameters(
                        &calls,
                        &["childstate_getStorageHash"],
                        &shape,
                        &params,
                        &serde_json::to_value(expected_hash).unwrap(),
                        || sdk.storage_hash(storage_key.clone(), key.clone(), Some(hash)).unwrap(),
                        calls::Iterations { rpc: 100, sdk: 100 },
                    );
                    let expected_size = expected.as_ref().map(|value| value.0.len() as u64);
                    assert_eq!(
                        memory.storage_size(storage_key.clone(), key.clone(), Some(hash)).unwrap(),
                        expected_size
                    );
                    calls::parameters(
                        &calls,
                        &["childstate_getStorageSize"],
                        &shape,
                        &params,
                        &serde_json::to_value(expected_size).unwrap(),
                        || sdk.storage_size(storage_key.clone(), key.clone(), Some(hash)).unwrap(),
                        calls::Iterations { rpc: 100, sdk: 100 },
                    );
                }
                for count in [1, 16, 256] {
                    let pairs: Vec<_> = (network::KEYS - count..network::KEYS)
                        .map(|index| {
                            let value = if selected == &child {
                                let mut value = vec![
                                    8;
                                    match index {
                                        0 => 1,
                                        1 => 16,
                                        2 => 256,
                                        _ => 64,
                                    }
                                ];
                                if index == network::KEYS - 1 {
                                    value[..4].copy_from_slice(&number.to_le_bytes());
                                }
                                Some(StorageData(value))
                            } else {
                                None
                            };
                            (StorageKey(enumeration::key(index, number)), value)
                        })
                        .collect();
                    let keys: Vec<_> = pairs.iter().map(|(key, _)| key.clone()).rev().collect();
                    let expected: Vec<_> =
                        pairs.iter().map(|(_, value)| value.clone()).rev().collect();
                    assert_eq!(
                        memory
                            .storage_entries(storage_key.clone(), keys.clone(), Some(hash))
                            .unwrap(),
                        expected
                    );
                    let shape = format!("for {count} keys in {child_name} {place}");
                    let params = [
                        ("child_storage_key", json!(&storage_key)),
                        ("keys", json!(&keys)),
                        ("hash", json!(hash)),
                    ];
                    let iterations = (128 / count).clamp(2, 100);
                    calls::parameters(
                        &calls,
                        &["childstate_getStorageEntries"],
                        &shape,
                        &params,
                        &serde_json::to_value(&expected).unwrap(),
                        || {
                            sdk.storage_entries(storage_key.clone(), keys.clone(), Some(hash))
                                .unwrap()
                        },
                        calls::Iterations { rpc: iterations, sdk: iterations },
                    );
                    let marker = enumeration::key(network::KEYS - 1, number);
                    let prefix = StorageKey(
                        marker[..match count {
                            1 => 37,
                            16 => 33,
                            _ => 32,
                        }]
                            .to_vec(),
                    );
                    let mut expected_keys: Vec<_> = pairs
                        .iter()
                        .filter(|(_, value)| value.is_some())
                        .map(|(key, _)| key.clone())
                        .collect();
                    expected_keys.sort();
                    assert_eq!(
                        memory
                            .storage_keys(storage_key.clone(), prefix.clone(), Some(hash))
                            .unwrap(),
                        expected_keys
                    );
                    calls::parameters(
                        &calls,
                        &["childstate_getKeys"],
                        &shape,
                        &[
                            ("child_storage_key", json!(&storage_key)),
                            ("prefix", json!(&prefix)),
                            ("hash", json!(hash)),
                        ],
                        &serde_json::to_value(&expected_keys).unwrap(),
                        || {
                            sdk.storage_keys(storage_key.clone(), prefix.clone(), Some(hash))
                                .unwrap()
                        },
                        calls::Iterations { rpc: iterations, sdk: iterations },
                    );
                    let start = StorageKey(Vec::new());
                    for limit in [1, 16, 256].into_iter().filter(|limit| *limit <= count) {
                        let page: Vec<_> =
                            expected_keys.iter().take(limit as usize).cloned().collect();
                        assert_eq!(
                            memory
                                .storage_keys_paged(
                                    storage_key.clone(),
                                    Some(prefix.clone()),
                                    limit,
                                    Some(start.clone()),
                                    Some(hash)
                                )
                                .unwrap(),
                            page
                        );
                        let page_shape = format!(
                            "for a limit of {limit}, {} keys from a prefix for {count} keys in {child_name} {place}",
                            page.len()
                        );
                        calls::parameters(
                            &calls,
                            &["childstate_getKeysPaged"],
                            &page_shape,
                            &[
                                ("child_storage_key", json!(&storage_key)),
                                ("prefix", json!(&prefix)),
                                ("count", json!(limit)),
                                ("start_key", json!(&start)),
                                ("hash", json!(hash)),
                            ],
                            &serde_json::to_value(&page).unwrap(),
                            || {
                                sdk.storage_keys_paged(
                                    storage_key.clone(),
                                    Some(prefix.clone()),
                                    limit,
                                    Some(start.clone()),
                                    Some(hash),
                                )
                                .unwrap()
                            },
                            calls::Iterations { rpc: iterations, sdk: iterations },
                        );
                    }
                    let answer = memory
                        .read_child_proof(storage_key.clone(), keys.clone(), Some(hash))
                        .unwrap();
                    assert_eq!(answer.at, hash);
                    let proof = StorageProof::new(answer.proof.iter().map(|node| node.0.clone()));
                    let values: HashMap<_, _> = pairs
                        .iter()
                        .map(|(key, value)| {
                            (key.0.clone(), value.as_ref().map(|value| value.0.clone()))
                        })
                        .collect();
                    assert_eq!(
                        sp_state_machine::read_child_proof_check::<BlakeTwo256, _>(
                            header.state_root,
                            proof,
                            selected,
                            keys.iter().map(|key| &key.0)
                        )
                        .unwrap(),
                        values
                    );
                    calls::parameters(
                        &calls,
                        &["state_getChildReadProof"],
                        &shape,
                        &params,
                        &serde_json::to_value(&answer).unwrap(),
                        || {
                            sdk.read_child_proof(storage_key.clone(), keys.clone(), Some(hash))
                                .unwrap()
                        },
                        calls::Iterations { rpc: iterations, sdk: iterations },
                    );
                }
            }
        }
    });
}
