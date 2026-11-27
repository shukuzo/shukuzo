use crate::{calls, network};

use jsonrpsee::{Extensions, rpc_params};
use sc_client_api::StorageProvider as _;
use sc_rpc_api::DenyUnsafe;
use sc_rpc_api::state::StateApiServer as _;
use serde_json::json;
use shukuzo_store::{BlockTrie, FlatStorage};
use sp_core::storage::{StorageData, StorageKey};
use sp_state_machine::{Backend as _, IterArgs};

pub(crate) fn run() {
    calls::run_keys(key, |calls| {
        let executor = calls::executor();
        let (sdk, _) = calls::state(&calls.built.client, executor.clone());
        let (memory, _) = calls::state(&calls.built.memory, executor);
        let mut extensions = Extensions::new();
        let _ = extensions.insert(DenyUnsafe::No);
        for (place, number) in
            network::places().into_iter().filter(|(_, number)| *number >= network::FIRST)
        {
            let hash = calls.built.headers[number as usize].hash();
            let state = calls.built.client.state_at(hash).unwrap();
            let marker = key(network::KEYS - 1, number);
            for count in [1, 16, 256] {
                let prefix = StorageKey(
                    marker[..match count {
                        1 => 37,
                        16 => 33,
                        _ => 32,
                    }]
                        .to_vec(),
                );
                let expected: Vec<_> = (0..network::KEYS)
                    .map(|index| {
                        let mut value = vec![
                            9;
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
                        (StorageKey(key(index, number)), StorageData(value))
                    })
                    .filter(|(key, _)| key.0.starts_with(&prefix.0))
                    .collect();
                assert_eq!(expected.len(), count as usize);
                let expected_keys: Vec<_> = expected.iter().map(|(key, _)| key.clone()).collect();
                assert_eq!(memory.storage_keys(prefix.clone(), Some(hash)).unwrap(), expected_keys);
                assert_eq!(
                    memory.storage_pairs(&extensions, prefix.clone(), Some(hash)).unwrap(),
                    expected
                );
                let shape = format!("{count} keys {place}");
                calls::iterators(
                    &calls,
                    &["state_getKeys"],
                    &shape,
                    &[json!(&prefix), json!(hash)],
                    &expected_keys,
                    calls::Layers {
                        wire: |method: &str| calls.call(method, rpc_params![&prefix, hash]),
                        sdk: || sdk.storage_keys(prefix.clone(), Some(hash)).unwrap(),
                        client: || {
                            calls
                                .built
                                .client
                                .storage_keys(hash, Some(&prefix), None)
                                .unwrap()
                                .collect::<Vec<_>>()
                        },
                        captured: || keys(&state, Some(&prefix), None, usize::MAX),
                    },
                );
                calls::iterators(
                    &calls,
                    &["state_getPairs"],
                    &shape,
                    &[json!(&prefix), json!(hash)],
                    &expected,
                    calls::Layers {
                        wire: |method: &str| calls.call(method, rpc_params![&prefix, hash]),
                        sdk: || sdk.storage_pairs(&extensions, prefix.clone(), Some(hash)).unwrap(),
                        client: || {
                            calls
                                .built
                                .client
                                .storage_pairs(hash, Some(&prefix), None)
                                .unwrap()
                                .collect::<Vec<_>>()
                        },
                        captured: || pairs(&state, &prefix),
                    },
                );
                for (position, start) in [
                    ("from the beginning", None),
                    ("from before the prefix", Some(StorageKey(Vec::new()))),
                    ("after the first key", Some(expected_keys[0].clone())),
                    ("after the last key", Some(expected_keys.last().unwrap().clone())),
                ] {
                    let expected: Vec<_> = expected_keys
                        .iter()
                        .filter(|key| match &start {
                            Some(start) => key.0 > start.0,
                            None => true,
                        })
                        .take(count as usize)
                        .cloned()
                        .collect();
                    assert_eq!(
                        memory
                            .storage_keys_paged(
                                Some(prefix.clone()),
                                count,
                                start.clone(),
                                Some(hash)
                            )
                            .unwrap(),
                        expected
                    );
                    let shape =
                        format!("limit {count}, {} keys {position} {place}", expected.len());
                    calls::iterators(
                        &calls,
                        &["state_getKeysPaged", "state_getKeysPagedAt"],
                        &shape,
                        &[json!(&prefix), json!(count), json!(&start), json!(hash)],
                        &expected,
                        calls::Layers {
                            wire: |method: &str| {
                                calls.call(method, rpc_params![&prefix, count, &start, hash])
                            },
                            sdk: || {
                                sdk.storage_keys_paged(
                                    Some(prefix.clone()),
                                    count,
                                    start.clone(),
                                    Some(hash),
                                )
                                .unwrap()
                            },
                            client: || {
                                calls
                                    .built
                                    .client
                                    .storage_keys(hash, Some(&prefix), start.as_ref())
                                    .unwrap()
                                    .take(count as usize)
                                    .collect::<Vec<_>>()
                            },
                            captured: || {
                                keys(&state, Some(&prefix), start.as_ref(), count as usize)
                            },
                        },
                    );
                }
            }
        }
    });
}

pub(crate) fn key(index: u32, number: u32) -> Vec<u8> {
    let mut key = [&[77; 32][..], &[(index / 16) as u8], &index.to_be_bytes()].concat();
    if index == network::KEYS - 1 {
        key.extend_from_slice(&number.to_be_bytes());
    }
    key
}

pub(crate) fn keys(
    state: &BlockTrie<FlatStorage>,
    prefix: Option<&StorageKey>,
    start: Option<&StorageKey>,
    count: usize,
) -> Vec<StorageKey> {
    let mut args = IterArgs::default();
    args.prefix = prefix.map(|key| key.0.as_slice());
    args.start_at = start.map(|key| key.0.as_slice());
    args.start_at_exclusive = true;
    state.keys(args).unwrap().take(count).map(|key| StorageKey(key.unwrap())).collect()
}

fn pairs(state: &BlockTrie<FlatStorage>, prefix: &StorageKey) -> Vec<(StorageKey, StorageData)> {
    let mut args = IterArgs::default();
    args.prefix = Some(&prefix.0);
    state
        .pairs(args)
        .unwrap()
        .map(|pair| {
            let (key, value) = pair.unwrap();
            (StorageKey(key), StorageData(value))
        })
        .collect()
}
