use std::collections::HashMap;

use jsonrpsee::Extensions;
use sc_rpc_api::DenyUnsafe;
use sc_rpc_api::state::StateApiServer as _;
use serde_json::json;
use sp_core::storage::{StorageChangeSet, StorageData, StorageKey};
use sp_runtime::traits::BlakeTwo256;
use sp_trie::StorageProof;

use crate::{calls, enumeration, network};

pub(crate) fn run() {
    calls::run_keys(enumeration::key, |calls| {
        let executor = calls::executor();
        let (sdk, _) = calls::state(&calls.built.client, executor.clone());
        let (memory, _) = calls::state(&calls.built.memory, executor);
        let mut extensions = Extensions::new();
        let _ = extensions.insert(DenyUnsafe::No);
        for (place, number) in
            network::places().into_iter().filter(|(_, number)| *number >= network::FIRST)
        {
            let header = &calls.built.headers[number as usize];
            let hash = header.hash();
            for count in [1, 16, 256] {
                let marker = enumeration::key(network::KEYS - 1, number);
                let prefix = StorageKey(
                    marker[..match count {
                        1 => 37,
                        16 => 33,
                        _ => 32,
                    }]
                        .to_vec(),
                );
                let pairs: Vec<_> = (0..network::KEYS)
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
                        (StorageKey(enumeration::key(index, number)), Some(StorageData(value)))
                    })
                    .filter(|(key, _)| key.0.starts_with(&prefix.0))
                    .collect();
                assert_eq!(pairs.len(), count as usize);
                let keys: Vec<_> = pairs.iter().map(|(key, _)| key.clone()).rev().collect();
                let expected = vec![StorageChangeSet {
                    block: hash,
                    changes: pairs.iter().rev().cloned().collect(),
                }];
                assert_eq!(memory.query_storage_at(keys.clone(), Some(hash)).unwrap(), expected);
                let shape = format!("for {count} keys {place}");
                let iterations = (128 / count).clamp(2, 100);
                calls::parameters(
                    &calls,
                    &["state_queryStorageAt"],
                    &shape,
                    &[("keys", json!(&keys)), ("at", json!(hash))],
                    &serde_json::to_value(&expected).unwrap(),
                    || sdk.query_storage_at(keys.clone(), Some(hash)).unwrap(),
                    calls::Iterations { rpc: iterations, sdk: iterations },
                );
                let first = (number + 1 - 16).max(network::FIRST);
                let from = calls.built.headers[first as usize].hash();
                let mut history = expected.clone();
                history[0].block = from;
                if first != number {
                    history[0].changes[0].1 = None;
                    history.push(StorageChangeSet {
                        block: hash,
                        changes: vec![pairs.last().unwrap().clone()],
                    });
                }
                let shape = format!("for {count} keys over {} blocks {place}", number + 1 - first);
                calls::parameters(
                    &calls,
                    &["state_queryStorage"],
                    &shape,
                    &[("keys", json!(&keys)), ("block", json!(from)), ("hash", json!(hash))],
                    &serde_json::to_value(&history).unwrap(),
                    || sdk.query_storage(&extensions, keys.clone(), from, Some(hash)).unwrap(),
                    calls::Iterations { rpc: iterations, sdk: iterations },
                );
                let expected_pairs: Vec<_> = pairs
                    .iter()
                    .map(|(key, value)| (key.clone(), value.clone().unwrap()))
                    .collect();
                assert_eq!(
                    memory.storage_pairs(&extensions, prefix.clone(), Some(hash)).unwrap(),
                    expected_pairs
                );
                let shape = format!("for {count} keys {place}");
                calls::parameters(
                    &calls,
                    &["state_getPairs"],
                    &shape,
                    &[("prefix", json!(&prefix)), ("hash", json!(hash))],
                    &serde_json::to_value(&expected_pairs).unwrap(),
                    || sdk.storage_pairs(&extensions, prefix.clone(), Some(hash)).unwrap(),
                    calls::Iterations { rpc: iterations, sdk: iterations },
                );
                let start = StorageKey(Vec::new());
                let expected_keys: Vec<_> = pairs.iter().map(|(key, _)| key.clone()).collect();
                assert_eq!(
                    memory
                        .storage_keys_paged(
                            Some(prefix.clone()),
                            count,
                            Some(start.clone()),
                            Some(hash)
                        )
                        .unwrap(),
                    expected_keys
                );
                calls::parameters(
                    &calls,
                    &["state_getKeysPaged"],
                    &shape,
                    &[
                        ("prefix", json!(&prefix)),
                        ("count", json!(count)),
                        ("start_key", json!(&start)),
                        ("hash", json!(hash)),
                    ],
                    &serde_json::to_value(&expected_keys).unwrap(),
                    || {
                        sdk.storage_keys_paged(
                            Some(prefix.clone()),
                            count,
                            Some(start.clone()),
                            Some(hash),
                        )
                        .unwrap()
                    },
                    calls::Iterations { rpc: iterations, sdk: iterations },
                );
                let answer = memory.read_proof(keys.clone(), Some(hash)).unwrap();
                assert_eq!(answer.at, hash);
                let proof = StorageProof::new(answer.proof.iter().map(|node| node.0.clone()));
                let values: HashMap<_, _> = pairs
                    .iter()
                    .map(|(key, value)| {
                        (key.0.clone(), value.as_ref().map(|value| value.0.clone()))
                    })
                    .collect();
                assert_eq!(
                    sp_state_machine::read_proof_check::<BlakeTwo256, _>(
                        header.state_root,
                        proof,
                        keys.iter().map(|key| &key.0)
                    )
                    .unwrap(),
                    values
                );
                calls::parameters(
                    &calls,
                    &["state_getReadProof"],
                    &shape,
                    &[("keys", json!(&keys)), ("hash", json!(hash))],
                    &serde_json::to_value(&answer).unwrap(),
                    || sdk.read_proof(keys.clone(), Some(hash)).unwrap(),
                    calls::Iterations { rpc: iterations, sdk: iterations },
                );
            }
        }
    });
}
