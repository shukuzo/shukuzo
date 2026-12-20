use serde_json::json;
use sp_core::storage::StorageKey;

use crate::{calls, enumeration, network};

pub(crate) fn run() {
    calls::run(network::Fixture { key: enumeration::key, ..Default::default() }, |calls| {
        for (place, number) in
            network::places().into_iter().filter(|(_, number)| *number >= network::FIRST)
        {
            let header = &calls.headers[number as usize];
            let hash = header.hash();
            for (count, prefix, mut keys) in enumeration::pages(number) {
                keys.reverse();
                let shape = format!("for {count} keys {place}");
                let iterations = (128 / count).clamp(2, 100);
                calls::parameters(
                    &calls,
                    &["state_queryStorageAt"],
                    &shape,
                    &[("keys", json!(&keys)), ("at", json!(hash))],
                    iterations,
                );
                let first = (number + 1 - 16).max(network::FIRST);
                let from = calls.headers[first as usize].hash();
                let shape = format!("for {count} keys over {} blocks {place}", number + 1 - first);
                calls::parameters(
                    &calls,
                    &["state_queryStorage"],
                    &shape,
                    &[("keys", json!(&keys)), ("block", json!(from)), ("hash", json!(hash))],
                    iterations,
                );
                let shape = format!("for {count} keys {place}");
                calls::parameters(
                    &calls,
                    &["state_getPairs"],
                    &shape,
                    &[("prefix", json!(&prefix)), ("hash", json!(hash))],
                    iterations,
                );
                let start = StorageKey(Vec::new());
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
                    iterations,
                );
                calls::parameters(
                    &calls,
                    &["state_getReadProof"],
                    &shape,
                    &[("keys", json!(&keys)), ("hash", json!(hash))],
                    iterations,
                );
            }
        }
    });
}
