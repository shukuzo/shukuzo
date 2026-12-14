use std::collections::BTreeSet;

use jsonrpsee::rpc_params;
use sc_rpc_api::state::StateApiServer as _;
use serde_json::json;
use shukuzo_store::BlockTrie;
use sp_core::H256;
use sp_core::storage::{StorageChangeSet, StorageData, StorageKey};
use sp_state_machine::Backend as _;

use crate::{calls, cases, network};

pub(crate) fn run() {
    calls::run(|calls| {
        let executor = calls::executor();
        let (sdk, _) = calls::state(&calls.built.client, executor.clone());
        let (memory, _) = calls::state(&calls.built.memory, executor);
        let mut inputs = vec![
            ("0 keys".to_owned(), Vec::new()),
            ("1 absent key".to_owned(), vec![network::KEYS]),
        ];
        for count in [1, 16, 256] {
            let mut group = cases::indices(count, "descending");
            if count > 1 {
                let ascending = group[0].1.iter().rev().copied().collect();
                group.push((format!("{count} ascending keys"), ascending));
            }
            inputs.extend(group);
        }
        for (place, number) in
            network::places().into_iter().filter(|(_, number)| *number >= network::FIRST)
        {
            let hash = calls.built.headers[number as usize].hash();
            let state = calls.built.client.state_at(hash).unwrap();
            for (shape, indices) in &inputs {
                let keys: Vec<_> =
                    indices.iter().map(|index| StorageKey(network::key(*index))).collect();
                let mut seen = BTreeSet::new();
                let unique: Vec<_> =
                    indices.iter().copied().filter(|index| seen.insert(*index)).collect();
                let expected: Vec<_> = (if !unique.is_empty() {
                    Some(StorageChangeSet {
                        block: hash,
                        changes: unique
                            .iter()
                            .map(|index| {
                                let value = if *index >= network::KEYS {
                                    None
                                } else {
                                    let bytes = match index {
                                        0 => 1,
                                        1 => 16,
                                        2 => 256,
                                        _ => 64,
                                    };
                                    let mut value = vec![9; bytes];
                                    if *index == network::KEYS - 1 {
                                        value[..4].copy_from_slice(&number.to_le_bytes());
                                    }
                                    Some(StorageData(value))
                                };
                                (StorageKey(network::key(*index)), value)
                            })
                            .collect(),
                    })
                } else {
                    None
                })
                .into_iter()
                .collect();
                assert_eq!(sdk.query_storage_at(keys.clone(), Some(hash)).unwrap(), expected);
                assert_eq!(memory.query_storage_at(keys.clone(), Some(hash)).unwrap(), expected);
                let unique: Vec<_> =
                    unique.into_iter().map(|index| StorageKey(network::key(index))).collect();
                assert_eq!(read(&state, hash, &unique), expected);
                let expected = serde_json::to_value(&expected).unwrap();
                let request = serde_json::to_string(&json!({
                    "jsonrpc": "2.0", "id": 1, "method": "state_queryStorageAt", "params": [&keys, hash],
                })).unwrap();
                assert_eq!(calls.call("state_queryStorageAt", rpc_params![&keys, hash]), expected);
                let response: serde_json::Value =
                    serde_json::from_str(&calls.local(&request)).unwrap();
                assert_eq!(response["result"], expected);
                shukuzo_test_utils::bench::bench(
                    &format!("state_queryStorageAt of {shape} {place}"),
                    200,
                    || calls.call("state_queryStorageAt", rpc_params![&keys, hash]),
                );
                shukuzo_test_utils::bench::bench(
                    &format!("transportless query of {shape} {place}"),
                    200,
                    || calls.local(&request),
                );
                shukuzo_test_utils::bench::bench(
                    &format!("SDK query of {shape} {place}"),
                    1_000,
                    || sdk.query_storage_at(keys.clone(), Some(hash)).unwrap(),
                );
                shukuzo_test_utils::bench::bench(
                    &format!("SDK memory query of {shape} {place}"),
                    1_000 / keys.len().max(1) as u32,
                    || memory.query_storage_at(keys.clone(), Some(hash)).unwrap(),
                );
                shukuzo_test_utils::bench::bench(
                    &format!("capture and read {} distinct keys for {shape} {place}", unique.len()),
                    1_000,
                    || read(&calls.built.client.state_at(hash).unwrap(), hash, &unique),
                );
                shukuzo_test_utils::bench::bench(
                    &format!("read {} captured distinct keys for {shape} {place}", unique.len()),
                    1_000,
                    || read(&state, hash, &unique),
                );
                let answer = sdk.query_storage_at(keys.clone(), Some(hash)).unwrap();
                shukuzo_test_utils::bench::bench(
                    &format!("encode query of {shape} as JSON {place}"),
                    1_000,
                    || serde_json::to_vec(&answer).unwrap(),
                );
            }
        }
    });
}

fn read(state: &BlockTrie, hash: H256, keys: &[StorageKey]) -> Vec<StorageChangeSet<H256>> {
    (if !keys.is_empty() {
        Some(StorageChangeSet {
            block: hash,
            changes: keys
                .iter()
                .map(|key| (key.clone(), state.storage(&key.0).unwrap().map(StorageData)))
                .collect(),
        })
    } else {
        None
    })
    .into_iter()
    .collect()
}
