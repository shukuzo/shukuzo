use jsonrpsee::{Extensions, rpc_params};
use sc_rpc_api::DenyUnsafe;
use sc_rpc_api::state::StateApiServer as _;
use serde_json::json;
use sp_core::storage::{StorageChangeSet, StorageData, StorageKey};

use crate::{calls, changes, network};

pub(crate) fn run() {
    calls::run_changes(value, |calls| {
        let (sdk, _) = calls::state(&calls.built.client, calls::executor());
        let mut extensions = Extensions::new();
        let _ = extensions.insert(DenyUnsafe::No);
        let phase = network::LAST / 16 * 16;
        let headers = &calls.built.headers;
        assert_ne!(
            headers[(phase + 3) as usize].state_root,
            headers[(phase + 4) as usize].state_root
        );
        assert_eq!(
            headers[(phase + 4) as usize].state_root,
            headers[(phase + 5) as usize].state_root
        );
        assert_ne!(
            headers[(phase + 7) as usize].state_root,
            headers[(phase + 8) as usize].state_root
        );
        assert_eq!(
            headers[(phase + 8) as usize].state_root,
            headers[(phase + 9) as usize].state_root
        );
        let places: Vec<_> = network::places()
            .into_iter()
            .filter(|(_, number)| *number >= network::FIRST)
            .chain([
                ("at deletion", phase + 4),
                ("after repeated deletion", phase + 5),
                ("at recreation", phase + 8),
                ("after repeated write", phase + 9),
            ])
            .collect();
        for (place, number) in places {
            let mut spans = vec![1, 16, 128];
            if number == network::LAST {
                spans.push(network::LAST - network::FIRST + 1);
            }
            for span in spans.into_iter().filter(|span| *span <= number - network::FIRST + 1) {
                let first = number + 1 - span;
                let from = headers[first as usize].hash();
                let to = headers[number as usize].hash();
                let states: Vec<_> = (first..=number)
                    .map(|at| calls.built.client.state_at(headers[at as usize].hash()).unwrap())
                    .collect();
                let last = states.last().unwrap();
                for count in [1, 16, 256] {
                    let indices: Vec<_> = (network::KEYS - count..network::KEYS).rev().collect();
                    let keys: Vec<_> =
                        indices.iter().map(|index| StorageKey(network::key(*index))).collect();
                    let expected: Vec<_> = (first..=number)
                        .filter_map(|at| {
                            let changes: Vec<_> = indices
                                .iter()
                                .filter(|index| {
                                    at == first || stored(**index, at) != stored(**index, at - 1)
                                })
                                .map(|index| {
                                    (
                                        StorageKey(network::key(*index)),
                                        stored(*index, at).map(StorageData),
                                    )
                                })
                                .collect();
                            if !changes.is_empty() {
                                Some(StorageChangeSet {
                                    block: headers[at as usize].hash(),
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
                        .map(|at| {
                            indices
                                .iter()
                                .map(|index| stored(*index, at).map(StorageData))
                                .collect()
                        })
                        .collect();
                    assert_eq!(changes::read(&states, &keys), values);
                    let candidates = changes::transitions(last, &keys, first + 1, number);
                    for (index, candidates) in indices.iter().zip(&candidates) {
                        let mut previous = stored(*index, first);
                        let mut after = first;
                        let mut effective = Vec::new();
                        for (at, value) in candidates {
                            assert!(*at > after && *at <= number);
                            assert_eq!(value, &stored(*index, *at));
                            if value != &previous {
                                effective.push((*at, value.clone()));
                            }
                            previous = value.clone();
                            after = *at;
                        }
                        let expected: Vec<_> = (first + 1..=number)
                            .filter(|at| stored(*index, *at) != stored(*index, *at - 1))
                            .map(|at| (at, stored(*index, at)))
                            .collect();
                        assert_eq!(effective, expected);
                    }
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
                    let shape = format!("{span} blocks and {count} keys {place}");
                    let iterations = (1_024 / (span * count)).clamp(2, 100);
                    shukuzo_test_utils::bench::bench(
                        &format!("state_queryStorage with sparse writes over {shape}"),
                        iterations,
                        || calls.call("state_queryStorage", rpc_params![&keys, from, to]),
                    );
                    shukuzo_test_utils::bench::bench(
                        &format!("transportless sparse changes over {shape}"),
                        iterations,
                        || calls.local(&request),
                    );
                    shukuzo_test_utils::bench::bench(
                        &format!("SDK sparse changes by value walk over {shape}"),
                        iterations,
                        || sdk.query_storage(&extensions, keys.clone(), from, Some(to)).unwrap(),
                    );
                    shukuzo_test_utils::bench::bench(
                        &format!("read captured sparse states over {shape}"),
                        iterations,
                        || changes::read(&states, &keys),
                    );
                    shukuzo_test_utils::bench::bench(
                        &format!("collect sparse transition candidates over {shape}"),
                        iterations,
                        || changes::transitions(last, &keys, first + 1, number),
                    );
                    shukuzo_test_utils::bench::bench(
                        &format!("encode sparse changes over {shape} as JSON"),
                        iterations,
                        || serde_json::to_vec(&expected).unwrap(),
                    );
                }
            }
        }
    });
}

pub(crate) fn value(number: u32) -> Option<Vec<u8>> {
    let phase = number / 16 * 16;
    let at = match number % 16 {
        0..=3 => phase,
        4..=7 => return None,
        _ => phase + 8,
    };
    let mut value = vec![9; 64];
    value[..4].copy_from_slice(&at.to_le_bytes());
    Some(value)
}

fn stored(index: u32, number: u32) -> Option<Vec<u8>> {
    if index == network::KEYS - 1 {
        value(number)
    } else {
        Some(vec![
            9;
            match index {
                0 => 1,
                1 => 16,
                2 => 256,
                _ => 64,
            }
        ])
    }
}
