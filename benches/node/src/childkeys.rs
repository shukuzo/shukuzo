use crate::{calls, enumeration, network};

use jsonrpsee::rpc_params;
use sc_client_api::StorageProvider as _;
use sc_rpc_api::child_state::ChildStateApiServer as _;
use serde_json::json;
use shukuzo_store::{BlockTrie, FlatStorage};
use sp_core::storage::StorageKey;
use sp_state_machine::{Backend as _, IterArgs};
use sp_storage::ChildInfo;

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
            let marker = enumeration::key(network::KEYS - 1, number);
            let mut all: Vec<_> = (0..network::KEYS)
                .map(|index| StorageKey(enumeration::key(index, number)))
                .collect();
            all.sort();
            for count in [1, 16, 256] {
                let prefix = StorageKey(
                    marker[..match count {
                        1 => 37,
                        16 => 33,
                        _ => 32,
                    }]
                        .to_vec(),
                );
                let matching: Vec<_> =
                    all.iter().filter(|key| key.0.starts_with(&prefix.0)).cloned().collect();
                assert_eq!(matching.len(), count as usize);
                for (child_name, selected) in
                    [("a present child", &child), ("an absent child", &missing)]
                {
                    let storage_key = selected.prefixed_storage_key();
                    let expected = if selected == &child { matching.clone() } else { Vec::new() };
                    assert_eq!(
                        memory
                            .storage_keys(storage_key.clone(), prefix.clone(), Some(hash))
                            .unwrap(),
                        expected
                    );
                    let shape = format!(
                        "a prefix for {count} keys, {} returned in {child_name} {place}",
                        expected.len()
                    );
                    calls::iterators(
                        &calls,
                        &["childstate_getKeys"],
                        &shape,
                        &[json!(&storage_key), json!(&prefix), json!(hash)],
                        &expected,
                        calls::Layers {
                            wire: |method: &str| {
                                calls.call(method, rpc_params![&storage_key, &prefix, hash])
                            },
                            sdk: || {
                                sdk.storage_keys(storage_key.clone(), prefix.clone(), Some(hash))
                                    .unwrap()
                            },
                            client: || {
                                calls
                                    .built
                                    .client
                                    .child_storage_keys(hash, selected.clone(), Some(&prefix), None)
                                    .unwrap()
                                    .collect::<Vec<_>>()
                            },
                            captured: || keys(&state, selected, Some(&prefix), None, usize::MAX),
                        },
                    );
                    for (position, start) in [
                        ("from the beginning", None),
                        ("after the first key", Some(matching[0].clone())),
                        ("after the last key", Some(matching.last().unwrap().clone())),
                        (
                            "after a historical marker",
                            Some(StorageKey(enumeration::key(network::KEYS - 1, number - 1))),
                        ),
                    ] {
                        for limit in [1, 16, 256].into_iter().filter(|limit| *limit <= count) {
                            let expected: Vec<_> = expected
                                .iter()
                                .filter(|key| match &start {
                                    Some(start) => key.0 > start.0,
                                    None => true,
                                })
                                .take(limit as usize)
                                .cloned()
                                .collect();
                            assert_eq!(
                                memory
                                    .storage_keys_paged(
                                        storage_key.clone(),
                                        Some(prefix.clone()),
                                        limit,
                                        start.clone(),
                                        Some(hash)
                                    )
                                    .unwrap(),
                                expected
                            );
                            let shape = format!(
                                "limit {limit}, {} keys {position} from a prefix for {count} keys in {child_name} {place}",
                                expected.len()
                            );
                            calls::iterators(
                                &calls,
                                &["childstate_getKeysPaged", "childstate_getKeysPagedAt"],
                                &shape,
                                &[
                                    json!(&storage_key),
                                    json!(&prefix),
                                    json!(limit),
                                    json!(&start),
                                    json!(hash),
                                ],
                                &expected,
                                calls::Layers {
                                    wire: |method: &str| {
                                        calls.call(
                                            method,
                                            rpc_params![&storage_key, &prefix, limit, &start, hash],
                                        )
                                    },
                                    sdk: || {
                                        sdk.storage_keys_paged(
                                            storage_key.clone(),
                                            Some(prefix.clone()),
                                            limit,
                                            start.clone(),
                                            Some(hash),
                                        )
                                        .unwrap()
                                    },
                                    client: || {
                                        calls
                                            .built
                                            .client
                                            .child_storage_keys(
                                                hash,
                                                selected.clone(),
                                                Some(&prefix),
                                                start.as_ref(),
                                            )
                                            .unwrap()
                                            .take(limit as usize)
                                            .collect::<Vec<_>>()
                                    },
                                    captured: || {
                                        keys(
                                            &state,
                                            selected,
                                            Some(&prefix),
                                            start.as_ref(),
                                            limit as usize,
                                        )
                                    },
                                },
                            );
                        }
                    }
                }
            }
        }
    });
}

pub(crate) fn keys(
    state: &BlockTrie<FlatStorage>,
    child: &ChildInfo,
    prefix: Option<&StorageKey>,
    start: Option<&StorageKey>,
    count: usize,
) -> Vec<StorageKey> {
    let mut args = IterArgs::default();
    args.child_info = Some(child.clone());
    args.prefix = prefix.map(|key| key.0.as_slice());
    args.start_at = start.map(|key| key.0.as_slice());
    args.start_at_exclusive = true;
    state.keys(args).unwrap().take(count).map(|key| StorageKey(key.unwrap())).collect()
}
