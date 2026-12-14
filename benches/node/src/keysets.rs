use std::collections::BTreeSet;

use jsonrpsee::Extensions;
use sc_rpc_api::DenyUnsafe;
use sc_rpc_api::state::StateApiServer as _;
use serde_json::json;
use shukuzo_store::BlockTrie;
use sp_core::H256;
use sp_core::storage::{StorageChangeSet, StorageData, StorageKey};
use sp_state_machine::Backend as _;

use crate::{calls, network, sparse};

pub(crate) fn run() {
    calls::run_changes(sparse::value, |calls| {
        let executor = calls::executor();
        let (sdk, _) = calls::state(&calls.built.client, executor.clone());
        let (memory, _) = calls::state(&calls.built.memory, executor);
        let mut extensions = Extensions::new();
        let _ = extensions.insert(DenyUnsafe::No);
        let mut inputs = vec![("0 keys".to_owned(), Vec::new())];
        for count in [1, 16, 256] {
            inputs.push((
                format!("{count} absent keys"),
                (network::KEYS..network::KEYS + count).rev().collect(),
            ));
            inputs.push((
                format!("{count} copies of the changing key"),
                vec![network::KEYS - 1; count as usize],
            ));
            inputs.push((
                format!("{count} mixed and repeated keys"),
                (0..count)
                    .rev()
                    .map(|offset| match offset % 4 {
                        0 | 3 => network::KEYS - 1,
                        1 => network::KEYS + offset,
                        _ => offset / 4,
                    })
                    .collect(),
            ));
        }
        for (place, number) in
            network::places().into_iter().filter(|(_, number)| *number >= network::FIRST)
        {
            let spans: Vec<_> = [1, 16, 128, network::LAST - network::FIRST + 1]
                .into_iter()
                .filter(|span| *span <= number - network::FIRST + 1)
                .collect();
            for span in spans {
                let first = number + 1 - span;
                let hashes: Vec<_> =
                    (first..=number).map(|at| calls.built.headers[at as usize].hash()).collect();
                let from = hashes[0];
                let to = *hashes.last().unwrap();
                let states: Vec<_> =
                    hashes.iter().map(|hash| calls.built.client.state_at(*hash).unwrap()).collect();
                for (shape, indices) in &inputs {
                    let keys: Vec<_> =
                        indices.iter().map(|index| StorageKey(network::key(*index))).collect();
                    let mut seen = BTreeSet::new();
                    let unique: Vec<_> =
                        indices.iter().copied().filter(|index| seen.insert(*index)).collect();
                    let expected: Vec<_> = (first..=number)
                        .filter_map(|at| {
                            let changes: Vec<_> = unique
                                .iter()
                                .filter(|index| {
                                    at == first || stored(**index, at) != stored(**index, at - 1)
                                })
                                .map(|index| (StorageKey(network::key(*index)), stored(*index, at)))
                                .collect();
                            if !changes.is_empty() {
                                Some(StorageChangeSet {
                                    block: calls.built.headers[at as usize].hash(),
                                    changes,
                                })
                            } else {
                                None
                            }
                        })
                        .collect();
                    let unique: Vec<_> =
                        unique.into_iter().map(|index| StorageKey(network::key(index))).collect();
                    assert_eq!(
                        memory.query_storage(&extensions, keys.clone(), from, Some(to)).unwrap(),
                        expected
                    );
                    assert_eq!(read(&states, &hashes, &unique), expected);
                    let shape = format!("for {shape} over {span} blocks {place}");
                    let iterations = (256 / (span * keys.len().max(1) as u32)).clamp(2, 20);
                    calls::parameters(
                        &calls,
                        &["state_queryStorage"],
                        &shape,
                        &[("keys", json!(&keys)), ("block", json!(from)), ("hash", json!(to))],
                        &serde_json::to_value(&expected).unwrap(),
                        || sdk.query_storage(&extensions, keys.clone(), from, Some(to)).unwrap(),
                        calls::Iterations { rpc: iterations, sdk: iterations },
                    );
                    shukuzo_test_utils::bench::bench(
                        &format!("SDK memory history {shape}"),
                        iterations,
                        || memory.query_storage(&extensions, keys.clone(), from, Some(to)).unwrap(),
                    );
                    shukuzo_test_utils::bench::bench(
                        &format!("captured history of {} distinct keys {shape}", unique.len()),
                        iterations,
                        || read(&states, &hashes, &unique),
                    );
                }
            }
        }
    });
}

fn stored(index: u32, number: u32) -> Option<StorageData> {
    if index >= network::KEYS {
        return None;
    }
    if index == network::KEYS - 1 {
        let offset = number % 16;
        if (4..8).contains(&offset) {
            return None;
        }
        let written = number / 16 * 16 + if offset >= 8 { 8 } else { 0 };
        let mut bytes = vec![9; 64];
        bytes[..4].copy_from_slice(&written.to_le_bytes());
        Some(StorageData(bytes))
    } else {
        Some(StorageData(vec![
            9;
            match index {
                0 => 1,
                1 => 16,
                2 => 256,
                _ => 64,
            }
        ]))
    }
}

fn read(states: &[BlockTrie], hashes: &[H256], keys: &[StorageKey]) -> Vec<StorageChangeSet<H256>> {
    let mut previous = vec![None; keys.len()];
    let mut answer = Vec::new();
    for (offset, (state, hash)) in states.iter().zip(hashes).enumerate() {
        let mut changes = Vec::new();
        for (key, previous) in keys.iter().zip(&mut previous) {
            let current = state.storage(&key.0).unwrap().map(StorageData);
            if offset == 0 || current != *previous {
                changes.push((key.clone(), current.clone()));
            }
            *previous = current;
        }
        if !changes.is_empty() {
            answer.push(StorageChangeSet { block: *hash, changes });
        }
    }
    answer
}
