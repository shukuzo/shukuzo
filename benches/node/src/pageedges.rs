use sc_client_api::StorageProvider as _;
use sc_rpc_api::child_state::ChildStateApiServer as _;
use serde_json::json;
use sp_core::storage::StorageKey;
use sp_storage::ChildInfo;

use crate::{calls, childkeys, enumeration, network};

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
            let hash = calls.built.headers[number as usize].hash();
            let state = calls.built.client.state_at(hash).unwrap();
            let mut all: Vec<_> = (0..network::KEYS)
                .map(|index| StorageKey(enumeration::key(index, number)))
                .collect();
            all.sort();
            let marker = StorageKey(enumeration::key(network::KEYS - 1, number));
            let previous = StorageKey(enumeration::key(network::KEYS - 1, number - 1));
            let generated = StorageKey(marker.0[..32].to_vec());
            let empty = StorageKey(Vec::new());
            let mut middle = enumeration::key(127, number);
            middle.push(0);
            let middle = StorageKey(middle);
            assert!(!all.contains(&middle));
            assert!(!all.contains(&previous));
            let mut pages = Vec::new();
            for count in [1, 16, 256] {
                pages.extend([
                    ("with a null prefix", None, None, count),
                    ("with an empty prefix", Some(empty.clone()), None, count),
                    (
                        "with a cursor before the prefix",
                        Some(generated.clone()),
                        Some(StorageKey(vec![0])),
                        count,
                    ),
                    (
                        "after an absent middle cursor",
                        Some(generated.clone()),
                        Some(middle.clone()),
                        count,
                    ),
                    (
                        "after a historical cursor without a prefix",
                        None,
                        Some(previous.clone()),
                        count,
                    ),
                ]);
            }
            pages.extend([
                ("without a prefix and a zero limit", None, None, 0),
                ("with an empty prefix and a zero limit", Some(empty), None, 0),
                ("with a generated prefix and a zero limit", Some(generated), Some(middle), 0),
                ("after the final key without a prefix", None, Some(marker), 1),
                ("past the key space without a prefix", None, Some(StorageKey(vec![255])), 1),
                ("with a missing lower prefix", Some(StorageKey(vec![0])), None, 1),
                ("with a missing upper prefix", Some(StorageKey(vec![255])), None, 1),
            ]);
            for (child_name, selected) in
                [("a present child", &child), ("an absent child", &missing)]
            {
                let storage_key = selected.prefixed_storage_key();
                for (description, prefix, start, count) in &pages {
                    let expected: Vec<_> = all
                        .iter()
                        .filter(|key| {
                            let matches = match prefix {
                                Some(prefix) => key.0.starts_with(&prefix.0),
                                None => true,
                            };
                            let after = match start {
                                Some(start) => key.0 > start.0,
                                None => true,
                            };
                            selected == &child && matches && after
                        })
                        .take(*count as usize)
                        .cloned()
                        .collect();
                    assert_eq!(
                        memory
                            .storage_keys_paged(
                                storage_key.clone(),
                                prefix.clone(),
                                *count,
                                start.clone(),
                                Some(hash)
                            )
                            .unwrap(),
                        expected
                    );
                    let client = || {
                        calls
                            .built
                            .client
                            .child_storage_keys(
                                hash,
                                selected.clone(),
                                prefix.as_ref(),
                                start.as_ref(),
                            )
                            .unwrap()
                            .take(*count as usize)
                            .collect::<Vec<_>>()
                    };
                    let captured = || {
                        childkeys::keys(
                            &state,
                            selected,
                            prefix.as_ref(),
                            start.as_ref(),
                            *count as usize,
                        )
                    };
                    assert_eq!(client(), expected);
                    assert_eq!(captured(), expected);
                    let shape = format!(
                        "for limit {count}, {} keys {description} in {child_name} {place}",
                        expected.len()
                    );
                    let iterations = (128 / (*count).max(1)).clamp(2, 20);
                    let methods = ["childstate_getKeysPaged", "childstate_getKeysPagedAt"];
                    calls::parameters(
                        &calls,
                        &methods,
                        &shape,
                        &[
                            ("child_storage_key", json!(&storage_key)),
                            ("prefix", json!(prefix)),
                            ("count", json!(count)),
                            ("start_key", json!(start)),
                            ("hash", json!(hash)),
                        ],
                        &serde_json::to_value(&expected).unwrap(),
                        || {
                            sdk.storage_keys_paged(
                                storage_key.clone(),
                                prefix.clone(),
                                *count,
                                start.clone(),
                                Some(hash),
                            )
                            .unwrap()
                        },
                        calls::Iterations { rpc: iterations, sdk: iterations },
                    );
                    let method = methods[0];
                    shukuzo_test_utils::bench::bench(
                        &format!("client iterator for {method} {shape}"),
                        iterations,
                        client,
                    );
                    shukuzo_test_utils::bench::bench(
                        &format!("captured iterator for {method} {shape}"),
                        iterations,
                        captured,
                    );
                }
            }
        }
    });
}
