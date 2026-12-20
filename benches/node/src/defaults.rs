use serde_json::json;
use sp_core::storage::StorageKey;

use crate::{calls, enumeration, network};

pub(crate) fn run() {
    calls::run(network::Fixture { key: enumeration::key, ..Default::default() }, |calls| {
        let hash = calls.headers[network::LAST as usize].hash();
        for (selection, at) in [
            ("an omitted block", None),
            ("a null block", Some(None)),
            ("an explicit head", Some(Some(hash))),
        ] {
            for index in [0, 1, 2, network::KEYS - 1, network::KEYS] {
                let key = StorageKey(enumeration::key(index, network::LAST));
                let shape = match index {
                    0 => format!("for 1 byte with {selection}"),
                    1 => format!("for 16 bytes with {selection}"),
                    2 => format!("for 256 bytes with {selection}"),
                    network::KEYS => format!("for an absent key with {selection}"),
                    _ => format!("for 64 bytes with {selection}"),
                };
                let mut params = vec![("key", json!(&key))];
                if let Some(at) = at {
                    params.push(("hash", json!(at)));
                }
                calls::parameters(
                    &calls,
                    &["state_getStorage", "state_getStorageHash", "state_getStorageSize"],
                    &shape,
                    &params,
                    100,
                );
            }
            let mut inputs = vec![("0 keys".to_owned(), Vec::new())];
            for count in [1, 16, 256] {
                let present: Vec<_> = (network::KEYS - count..network::KEYS).rev().collect();
                inputs.push((format!("{count} present keys"), present));
                inputs.push((
                    format!("{count} repeated keys"),
                    vec![network::KEYS - 1; count as usize],
                ));
                inputs.push((
                    format!("{count} absent keys"),
                    (network::KEYS..network::KEYS + count).rev().collect(),
                ));
            }
            for (shape, indices) in inputs {
                let keys: Vec<_> = indices
                    .iter()
                    .map(|index| StorageKey(enumeration::key(*index, network::LAST)))
                    .collect();
                let mut params = vec![("keys", json!(&keys))];
                if let Some(at) = at {
                    params.push(("at", json!(at)));
                }
                calls::parameters(
                    &calls,
                    &["state_queryStorageAt"],
                    &format!("for {shape} with {selection}"),
                    &params,
                    20,
                );
            }
            for span in [1, 16, 128, network::LAST - network::FIRST + 1] {
                let first = network::LAST + 1 - span;
                let from = calls.headers[first as usize].hash();
                for count in [1, 16, 256] {
                    let indices: Vec<_> = (network::KEYS - count..network::KEYS).rev().collect();
                    let keys: Vec<_> = indices
                        .iter()
                        .map(|index| StorageKey(enumeration::key(*index, network::LAST)))
                        .collect();
                    let mut params = vec![("keys", json!(&keys)), ("block", json!(from))];
                    if let Some(at) = at {
                        params.push(("hash", json!(at)));
                    }
                    calls::parameters(
                        &calls,
                        &["state_queryStorage"],
                        &format!("for {count} keys over {span} blocks with {selection}"),
                        &params,
                        2,
                    );
                }
            }
            let prefix = StorageKey(vec![77; 32]);
            let mut params = vec![("prefix", json!(&prefix))];
            if let Some(at) = at {
                params.push(("hash", json!(at)));
            }
            calls::parameters(
                &calls,
                &["state_getKeys"],
                &format!("for a 256-key prefix with {selection}"),
                &params,
                20,
            );
            for limit in [1, 16, 256] {
                let mut params = vec![("prefix", json!(&prefix)), ("count", json!(limit))];
                if let Some(at) = at {
                    params.push(("start_key", json!(null)));
                    params.push(("hash", json!(at)));
                }
                calls::parameters(
                    &calls,
                    &["state_getKeysPaged"],
                    &format!("for limit {limit} on a 256-key prefix with {selection}"),
                    &params,
                    20,
                );
            }
        }
    });
}
