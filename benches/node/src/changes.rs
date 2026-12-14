use core::ops::ControlFlow;

use jsonrpsee::{Extensions, rpc_params};
use sc_rpc_api::DenyUnsafe;
use sc_rpc_api::state::StateApiServer as _;
use serde_json::json;
use shukuzo_store::BlockTrie;
use sp_core::storage::{StorageChangeSet, StorageData, StorageKey};
use sp_state_machine::Backend as _;

use crate::{calls, network};

pub(crate) fn run() {
    calls::run(|calls| {
        let (sdk, _) = calls::state(&calls.built.client, calls::executor());
        let mut extensions = Extensions::new();
        let _ = extensions.insert(DenyUnsafe::No);
        for (place, number) in
            network::places().into_iter().filter(|(_, number)| *number >= network::FIRST)
        {
            let mut spans = vec![1, 16, 128];
            if number == network::LAST {
                spans.push(network::LAST - network::FIRST + 1);
            }
            for span in spans.into_iter().filter(|span| *span <= number - network::FIRST + 1) {
                let first = number + 1 - span;
                let headers = &calls.built.headers[first as usize..=number as usize];
                let from = headers[0].hash();
                let to = headers.last().unwrap().hash();
                let states: Vec<_> = headers
                    .iter()
                    .map(|header| calls.built.client.state_at(header.hash()).unwrap())
                    .collect();
                let last = states.last().unwrap();
                for count in [1, 16, 256] {
                    for changed in [true, false] {
                        let indices: Vec<_> =
                            if changed {
                                (network::KEYS - count..network::KEYS).rev().collect()
                            } else {
                                (0..count)
                                    .map(|index| {
                                        if index == network::KEYS - 1 {
                                            network::KEYS
                                        } else {
                                            index
                                        }
                                    })
                                    .collect()
                            };
                        let keys: Vec<_> =
                            indices.iter().map(|index| StorageKey(network::key(*index))).collect();
                        let expected: Vec<_> = (first..=number)
                            .filter_map(|at| {
                                let changes: Vec<_> = indices
                                    .iter()
                                    .filter(|index| at == first || **index == network::KEYS - 1)
                                    .map(|index| {
                                        (StorageKey(network::key(*index)), value(*index, at))
                                    })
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
                        assert_eq!(
                            sdk.query_storage(&extensions, keys.clone(), from, Some(to)).unwrap(),
                            expected
                        );
                        let values: Vec<Vec<_>> = (first..=number)
                            .map(|at| indices.iter().map(|index| value(*index, at)).collect())
                            .collect();
                        assert_eq!(read(&states, &keys), values);
                        let candidates: Vec<Vec<_>> = indices
                            .iter()
                            .map(|index| {
                                if *index == network::KEYS - 1 {
                                    (first + 1..=number)
                                        .map(|at| (at, value(*index, at).map(|value| value.0)))
                                        .collect()
                                } else {
                                    Vec::new()
                                }
                            })
                            .collect();
                        assert_eq!(transitions(last, &keys, first + 1, number), candidates);
                        let request = serde_json::to_string(&json!({
                            "jsonrpc": "2.0", "id": 1, "method": "state_queryStorage", "params": [&keys, from, to],
                        })).unwrap();
                        let json = serde_json::to_value(&expected).unwrap();
                        assert_eq!(
                            calls.call("state_queryStorage", rpc_params![&keys, from, to]),
                            json
                        );
                        let response: serde_json::Value =
                            serde_json::from_str(&calls.local(&request)).unwrap();
                        assert_eq!(response["result"], json);
                        if count == 16 && changed {
                            let repeated: Vec<_> =
                                keys.iter().flat_map(|key| [key.clone(), key.clone()]).collect();
                            assert_eq!(
                                sdk.query_storage(&extensions, repeated.clone(), from, Some(to))
                                    .unwrap(),
                                expected
                            );
                            assert_eq!(
                                calls.call("state_queryStorage", rpc_params![&repeated, from, to]),
                                json
                            );
                        }
                        let shape = if changed { "changing" } else { "unchanged" };
                        let shape = format!("{span} blocks and {count} {shape} keys {place}");
                        let iterations = (1_024 / (span * count)).clamp(4, 200);
                        shukuzo_test_utils::bench::bench(
                            &format!("state_queryStorage of {shape}"),
                            iterations,
                            || calls.call("state_queryStorage", rpc_params![&keys, from, to]),
                        );
                        shukuzo_test_utils::bench::bench(
                            &format!("transportless changes of {shape}"),
                            iterations,
                            || calls.local(&request),
                        );
                        shukuzo_test_utils::bench::bench(
                            &format!("SDK changes by value walk of {shape}"),
                            iterations,
                            || {
                                sdk.query_storage(&extensions, keys.clone(), from, Some(to))
                                    .unwrap()
                            },
                        );
                        shukuzo_test_utils::bench::bench(
                            &format!("read captured states of {shape}"),
                            iterations,
                            || read(&states, &keys),
                        );
                        shukuzo_test_utils::bench::bench(
                            &format!("collect transition candidates of {shape}"),
                            iterations,
                            || transitions(last, &keys, first + 1, number),
                        );
                        shukuzo_test_utils::bench::bench(
                            &format!("encode changes of {shape} as JSON"),
                            iterations,
                            || serde_json::to_vec(&expected).unwrap(),
                        );
                    }
                }
            }
        }
    });
}

fn value(index: u32, number: u32) -> Option<StorageData> {
    if index >= network::KEYS {
        return None;
    }
    let bytes = match index {
        0 => 1,
        1 => 16,
        2 => 256,
        _ => 64,
    };
    let mut value = vec![9; bytes];
    if index == network::KEYS - 1 {
        value[..4].copy_from_slice(&number.to_le_bytes());
    }
    Some(StorageData(value))
}

pub(crate) fn read(states: &[BlockTrie], keys: &[StorageKey]) -> Vec<Vec<Option<StorageData>>> {
    states
        .iter()
        .map(|state| {
            keys.iter().map(|key| state.storage(&key.0).unwrap().map(StorageData)).collect()
        })
        .collect()
}

pub(crate) fn transitions(
    state: &BlockTrie,
    keys: &[StorageKey],
    first: u32,
    last: u32,
) -> Vec<Vec<(u32, Option<Vec<u8>>)>> {
    keys.iter()
        .map(|key| {
            if first > last {
                return Vec::new();
            }
            // reason: the generated chain committed every incoming transition in this range.
            let ControlFlow::Continue(Some(changes)) =
                state.storage_changes(None, &key.0, first..=last, || false).unwrap()
            else {
                panic!("committed transitions are available")
            };
            changes.map(|change| change.unwrap()).collect()
        })
        .collect()
}
