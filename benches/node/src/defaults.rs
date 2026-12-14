use std::collections::BTreeSet;

use jsonrpsee::Extensions;
use sc_rpc_api::DenyUnsafe;
use sc_rpc_api::state::StateApiServer as _;
use serde_json::json;
use sp_core::storage::{StorageChangeSet, StorageData, StorageKey};
use sp_runtime::traits::{BlakeTwo256, Hash as _};

use crate::{calls, enumeration, network};

pub(crate) fn run() {
    calls::run_keys(enumeration::key, |calls| {
        let executor = calls::executor();
        let (sdk, _) = calls::state(&calls.built.client, executor.clone());
        let (memory, _) = calls::state(&calls.built.memory, executor);
        let hash = calls.built.headers[network::LAST as usize].hash();
        assert_ne!(
            value(network::KEYS - 1, network::FIRST),
            value(network::KEYS - 1, network::LAST)
        );
        let mut extensions = Extensions::new();
        let _ = extensions.insert(DenyUnsafe::No);
        for (selection, at) in [
            ("an omitted block", None),
            ("a null block", Some(None)),
            ("an explicit head", Some(Some(hash))),
        ] {
            for index in [0, 1, 2, network::KEYS - 1, network::KEYS] {
                let key = StorageKey(enumeration::key(index, network::LAST));
                let expected = value(index, network::LAST);
                let mut params = vec![("key", json!(&key))];
                if let Some(at) = at {
                    params.push(("hash", json!(at)));
                }
                let shape = match &expected {
                    Some(value) => format!("for {} bytes with {selection}", value.0.len()),
                    None => format!("for an absent key with {selection}"),
                };
                assert_eq!(memory.storage(key.clone(), at.flatten()).unwrap(), expected);
                calls::parameters(
                    &calls,
                    &["state_getStorage"],
                    &shape,
                    &params,
                    &serde_json::to_value(&expected).unwrap(),
                    || sdk.storage(key.clone(), at.flatten()).unwrap(),
                    calls::Iterations { rpc: 100, sdk: 100 },
                );
                let expected_hash = expected.as_ref().map(|value| BlakeTwo256::hash(&value.0));
                assert_eq!(memory.storage_hash(key.clone(), at.flatten()).unwrap(), expected_hash);
                calls::parameters(
                    &calls,
                    &["state_getStorageHash"],
                    &shape,
                    &params,
                    &serde_json::to_value(expected_hash).unwrap(),
                    || sdk.storage_hash(key.clone(), at.flatten()).unwrap(),
                    calls::Iterations { rpc: 100, sdk: 100 },
                );
                let expected_size = expected.as_ref().map(|value| value.0.len() as u64);
                assert_eq!(
                    calls
                        .wait(memory.storage_size(&extensions, key.clone(), at.flatten()))
                        .unwrap(),
                    expected_size
                );
                calls::parameters(
                    &calls,
                    &["state_getStorageSize"],
                    &shape,
                    &params,
                    &serde_json::to_value(expected_size).unwrap(),
                    || {
                        calls
                            .wait(sdk.storage_size(&extensions, key.clone(), at.flatten()))
                            .unwrap()
                    },
                    calls::Iterations { rpc: 100, sdk: 100 },
                );
            }
            let mut inputs = vec![("0 keys".to_owned(), Vec::new())];
            for count in [1, 16, 256] {
                let present: Vec<_> = (network::KEYS - count..network::KEYS).rev().collect();
                inputs.push((format!("{count} present keys"), present));
                inputs.push((
                    format!("{count} repeated keys"),
                    vec![network::KEYS - 1; count as usize],
                ));
                inputs.push((
                    format!("{count} absent keys"),
                    (network::KEYS..network::KEYS + count).rev().collect(),
                ));
            }
            for (shape, indices) in inputs {
                let keys: Vec<_> = indices
                    .iter()
                    .map(|index| StorageKey(enumeration::key(*index, network::LAST)))
                    .collect();
                let mut seen = BTreeSet::new();
                let unique: Vec<_> =
                    indices.into_iter().filter(|index| seen.insert(*index)).collect();
                let expected: Vec<_> = (if !unique.is_empty() {
                    Some(StorageChangeSet {
                        block: hash,
                        changes: unique
                            .iter()
                            .map(|index| {
                                (
                                    StorageKey(enumeration::key(*index, network::LAST)),
                                    value(*index, network::LAST),
                                )
                            })
                            .collect(),
                    })
                } else {
                    None
                })
                .into_iter()
                .collect();
                assert_eq!(memory.query_storage_at(keys.clone(), at.flatten()).unwrap(), expected);
                let mut params = vec![("keys", json!(&keys))];
                if let Some(at) = at {
                    params.push(("at", json!(at)));
                }
                calls::parameters(
                    &calls,
                    &["state_queryStorageAt"],
                    &format!("for {shape} with {selection}"),
                    &params,
                    &serde_json::to_value(&expected).unwrap(),
                    || sdk.query_storage_at(keys.clone(), at.flatten()).unwrap(),
                    calls::Iterations { rpc: 20, sdk: 20 },
                );
            }
            for span in [1, 16, 128, network::LAST - network::FIRST + 1] {
                let first = network::LAST + 1 - span;
                let from = calls.built.headers[first as usize].hash();
                for count in [1, 16, 256] {
                    let indices: Vec<_> = (network::KEYS - count..network::KEYS).rev().collect();
                    let keys: Vec<_> = indices
                        .iter()
                        .map(|index| StorageKey(enumeration::key(*index, network::LAST)))
                        .collect();
                    let expected: Vec<_> = (first..=network::LAST)
                        .map(|number| StorageChangeSet {
                            block: calls.built.headers[number as usize].hash(),
                            changes: indices
                                .iter()
                                .filter(|index| {
                                    number == first
                                        || (**index == network::KEYS - 1 && number == network::LAST)
                                })
                                .map(|index| {
                                    (
                                        StorageKey(enumeration::key(*index, network::LAST)),
                                        value(*index, number),
                                    )
                                })
                                .collect(),
                        })
                        .filter(|changes| !changes.changes.is_empty())
                        .collect();
                    assert_eq!(
                        memory
                            .query_storage(&extensions, keys.clone(), from, at.flatten())
                            .unwrap(),
                        expected
                    );
                    let mut params = vec![("keys", json!(&keys)), ("block", json!(from))];
                    if let Some(at) = at {
                        params.push(("hash", json!(at)));
                    }
                    calls::parameters(
                        &calls,
                        &["state_queryStorage"],
                        &format!("for {count} keys over {span} blocks with {selection}"),
                        &params,
                        &serde_json::to_value(&expected).unwrap(),
                        || {
                            sdk.query_storage(&extensions, keys.clone(), from, at.flatten())
                                .unwrap()
                        },
                        calls::Iterations { rpc: 2, sdk: 2 },
                    );
                }
            }
            let prefix = StorageKey(vec![77; 32]);
            let expected: Vec<_> = (0..network::KEYS)
                .map(|index| StorageKey(enumeration::key(index, network::LAST)))
                .collect();
            assert_eq!(memory.storage_keys(prefix.clone(), at.flatten()).unwrap(), expected);
            let mut params = vec![("prefix", json!(&prefix))];
            if let Some(at) = at {
                params.push(("hash", json!(at)));
            }
            calls::parameters(
                &calls,
                &["state_getKeys"],
                &format!("for a 256-key prefix with {selection}"),
                &params,
                &serde_json::to_value(&expected).unwrap(),
                || sdk.storage_keys(prefix.clone(), at.flatten()).unwrap(),
                calls::Iterations { rpc: 20, sdk: 20 },
            );
            for limit in [1, 16, 256] {
                let page: Vec<_> = expected.iter().take(limit as usize).cloned().collect();
                assert_eq!(
                    memory
                        .storage_keys_paged(Some(prefix.clone()), limit, None, at.flatten())
                        .unwrap(),
                    page
                );
                let mut params = vec![("prefix", json!(&prefix)), ("count", json!(limit))];
                if let Some(at) = at {
                    params.push(("start_key", json!(null)));
                    params.push(("hash", json!(at)));
                }
                calls::parameters(
                    &calls,
                    &["state_getKeysPaged"],
                    &format!("for limit {limit} on a 256-key prefix with {selection}"),
                    &params,
                    &serde_json::to_value(&page).unwrap(),
                    || {
                        sdk.storage_keys_paged(Some(prefix.clone()), limit, None, at.flatten())
                            .unwrap()
                    },
                    calls::Iterations { rpc: 20, sdk: 20 },
                );
            }
        }
    });
}

fn value(index: u32, number: u32) -> Option<StorageData> {
    if index >= network::KEYS || (index == network::KEYS - 1 && number != network::LAST) {
        return None;
    }
    let mut bytes = vec![
        9;
        match index {
            0 => 1,
            1 => 16,
            2 => 256,
            _ => 64,
        }
    ];
    if index == network::KEYS - 1 {
        bytes[..4].copy_from_slice(&number.to_le_bytes());
    }
    Some(StorageData(bytes))
}
