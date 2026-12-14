use std::collections::HashMap;

use jsonrpsee::rpc_params;
use sc_client_api::StorageProvider as _;
use sc_rpc_api::child_state::ChildStateApiServer as _;
use serde_json::json;
use sp_core::storage::{StorageData, StorageKey};
use sp_state_machine::Backend as _;
use sp_storage::ChildInfo;

use crate::{calls, cases, enumeration, network};

pub(crate) fn run() {
    let child = ChildInfo::new_default(b"served");
    let missing = ChildInfo::new_default(b"missing");
    calls::run_child(&child, enumeration::key, |calls| {
        let executor = calls::executor();
        let (_, sdk) = calls::state(&calls.built.client, executor.clone());
        let (_, memory) = calls::state(&calls.built.memory, executor);
        let mut inputs = vec![
            ("0 keys".to_owned(), Vec::new()),
            ("1 absent key".to_owned(), vec![network::KEYS]),
        ];
        for count in [1, 16, 256] {
            inputs.extend(cases::indices(count, "present"));
        }
        for (place, number) in
            network::places().into_iter().filter(|(_, number)| *number >= network::FIRST)
        {
            let hash = calls.built.headers[number as usize].hash();
            let state = calls.built.client.state_at(hash).unwrap();
            let known: HashMap<_, _> = (0..network::KEYS)
                .map(|index| {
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
                    (StorageKey(enumeration::key(index, number)), StorageData(value))
                })
                .collect();
            let mut requests: Vec<_> = inputs
                .iter()
                .map(|(shape, indices)| {
                    (
                        shape.clone(),
                        indices
                            .iter()
                            .map(|index| StorageKey(enumeration::key(*index, number)))
                            .collect::<Vec<_>>(),
                    )
                })
                .collect();
            requests.push((
                "1 main-only key".to_owned(),
                vec![StorageKey(sp_storage::well_known_keys::CODE.to_vec())],
            ));
            for (child_name, selected) in [("present child", &child), ("absent child", &missing)] {
                let storage_key = selected.prefixed_storage_key();
                for (shape, keys) in &requests {
                    let expected: Vec<_> = keys
                        .iter()
                        .map(|key| if selected == &child { known.get(key).cloned() } else { None })
                        .collect();
                    assert_eq!(
                        sdk.storage_entries(storage_key.clone(), keys.clone(), Some(hash)).unwrap(),
                        expected
                    );
                    assert_eq!(
                        memory
                            .storage_entries(storage_key.clone(), keys.clone(), Some(hash))
                            .unwrap(),
                        expected
                    );
                    let client = || {
                        keys.iter()
                            .map(|key| {
                                calls.built.client.child_storage(hash, selected, key).unwrap()
                            })
                            .collect::<Vec<_>>()
                    };
                    let captured = || {
                        keys.iter()
                            .map(|key| {
                                state.child_storage(selected, &key.0).unwrap().map(StorageData)
                            })
                            .collect::<Vec<_>>()
                    };
                    assert_eq!(client(), expected);
                    assert_eq!(captured(), expected);
                    let request = serde_json::to_string(&json!({
                        "jsonrpc": "2.0", "id": 1, "method": "childstate_getStorageEntries", "params": [&storage_key, keys, hash],
                    })).unwrap();
                    let json = serde_json::to_value(&expected).unwrap();
                    assert_eq!(
                        calls.call(
                            "childstate_getStorageEntries",
                            rpc_params![&storage_key, keys, hash]
                        ),
                        json
                    );
                    let response: serde_json::Value =
                        serde_json::from_str(&calls.local(&request)).unwrap();
                    assert_eq!(response["result"], json);
                    let shape = format!("{shape} in a {child_name} {place}");
                    let iterations = (1_024 / keys.len().max(1) as u32).clamp(4, 200);
                    shukuzo_test_utils::bench::bench(
                        &format!("childstate_getStorageEntries of {shape}"),
                        iterations,
                        || {
                            calls.call(
                                "childstate_getStorageEntries",
                                rpc_params![&storage_key, keys, hash],
                            )
                        },
                    );
                    shukuzo_test_utils::bench::bench(
                        &format!("transportless child entries of {shape}"),
                        iterations,
                        || calls.local(&request),
                    );
                    shukuzo_test_utils::bench::bench(
                        &format!("SDK child entries of {shape}"),
                        iterations,
                        || {
                            sdk.storage_entries(storage_key.clone(), keys.clone(), Some(hash))
                                .unwrap()
                        },
                    );
                    shukuzo_test_utils::bench::bench(
                        &format!("client child entries of {shape}"),
                        iterations,
                        client,
                    );
                    shukuzo_test_utils::bench::bench(
                        &format!("captured child entries of {shape}"),
                        iterations,
                        captured,
                    );
                    shukuzo_test_utils::bench::bench(
                        &format!("encode child entries of {shape} as JSON"),
                        iterations,
                        || serde_json::to_vec(&expected).unwrap(),
                    );
                }
            }
        }
    });
}
