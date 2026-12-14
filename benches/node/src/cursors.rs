use jsonrpsee::rpc_params;
use sc_client_api::StorageProvider as _;
use sc_rpc_api::state::StateApiServer as _;
use serde_json::json;
use sp_core::storage::StorageKey;

use crate::{calls, enumeration, network};

pub(crate) fn run() {
    calls::run_keys(enumeration::key, |calls| {
        let executor = calls::executor();
        let (sdk, _) = calls::state(&calls.built.client, executor.clone());
        let (memory, _) = calls::state(&calls.built.memory, executor);
        for (place, number) in
            network::places().into_iter().filter(|(_, number)| *number >= network::FIRST)
        {
            let hash = calls.built.headers[number as usize].hash();
            let state = calls.built.client.state_at(hash).unwrap();
            let marker = StorageKey(enumeration::key(network::KEYS - 1, number));
            let previous_marker = StorageKey(enumeration::key(network::KEYS - 1, number - 1));
            let generated = StorageKey(marker.0[..32].to_vec());
            let single = StorageKey(marker.0[..37].to_vec());
            let empty = StorageKey(Vec::new());
            let mut all = vec![StorageKey(sp_core::storage::well_known_keys::CODE.to_vec())];
            all.extend((0..network::KEYS).map(|index| StorageKey(enumeration::key(index, number))));
            all.sort();
            let mut pages = Vec::new();
            for count in [1, 16, 256] {
                let before = if count == network::KEYS {
                    StorageKey(sp_core::storage::well_known_keys::CODE.to_vec())
                } else {
                    StorageKey(enumeration::key(network::KEYS - count - 1, number))
                };
                let mut absent = before.0.clone();
                absent.push(0);
                let absent = StorageKey(absent);
                assert!(!all.contains(&absent));
                assert!(!all.contains(&previous_marker));
                pages.extend([
                    ("without a prefix before the final page", None, Some(before.clone()), count),
                    (
                        "with an empty prefix before the final page",
                        Some(empty.clone()),
                        Some(before),
                        count,
                    ),
                    (
                        "with a generated prefix after an absent cursor",
                        Some(generated.clone()),
                        Some(absent),
                        count,
                    ),
                    (
                        "with a single-key prefix after a historical cursor",
                        Some(single.clone()),
                        Some(previous_marker.clone()),
                        count,
                    ),
                ]);
            }
            pages.extend([
                ("without a prefix and a zero limit", None, None, 0),
                ("with an empty prefix and a zero limit", Some(empty), None, 0),
                (
                    "with a generated prefix and a zero limit",
                    Some(generated),
                    Some(previous_marker),
                    0,
                ),
                ("without a prefix after the final key", None, Some(marker), 1),
                (
                    "without a prefix past the entire key space",
                    None,
                    Some(StorageKey(vec![255])),
                    1,
                ),
                ("with a missing lower prefix", Some(StorageKey(vec![0])), None, 1),
                ("with a missing upper prefix", Some(StorageKey(vec![255])), None, 1),
            ]);
            for (description, prefix, start, count) in pages {
                let expected: Vec<_> = all
                    .iter()
                    .filter(|key| {
                        let matches = match &prefix {
                            Some(prefix) => key.0.starts_with(&prefix.0),
                            None => true,
                        };
                        let after = match &start {
                            Some(start) => key.0 > start.0,
                            None => true,
                        };
                        matches && after
                    })
                    .take(count as usize)
                    .cloned()
                    .collect();
                assert_eq!(
                    memory
                        .storage_keys_paged(prefix.clone(), count, start.clone(), Some(hash))
                        .unwrap(),
                    expected
                );
                let shape = format!("limit {count}, {} keys {description} {place}", expected.len());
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
                            sdk.storage_keys_paged(prefix.clone(), count, start.clone(), Some(hash))
                                .unwrap()
                        },
                        client: || {
                            calls
                                .built
                                .client
                                .storage_keys(hash, prefix.as_ref(), start.as_ref())
                                .unwrap()
                                .take(count as usize)
                                .collect::<Vec<_>>()
                        },
                        captured: || {
                            enumeration::keys(
                                &state,
                                prefix.as_ref(),
                                start.as_ref(),
                                count as usize,
                            )
                        },
                    },
                );
                if let Some(last) = expected.last() {
                    assert_eq!(
                        sdk.storage_keys_paged(
                            prefix.clone(),
                            count,
                            Some(last.clone()),
                            Some(hash)
                        )
                        .unwrap(),
                        Vec::<StorageKey>::new()
                    );
                    for method in ["state_getKeysPaged", "state_getKeysPagedAt"] {
                        assert_eq!(
                            calls.call(method, rpc_params![&prefix, count, last, hash]),
                            json!([])
                        );
                    }
                }
            }
        }
    });
}
