use jsonrpsee::rpc_params;
use sp_core::storage::StorageKey;

use crate::{calls, enumeration, network};

pub(crate) fn run() {
    calls::run(network::Fixture { key: enumeration::key, ..Default::default() }, |calls| {
        for (place, number) in
            network::places().into_iter().filter(|(_, number)| *number >= network::FIRST)
        {
            let hash = calls.headers[number as usize].hash();
            let marker = StorageKey(enumeration::key(network::KEYS - 1, number));
            let previous_marker = StorageKey(enumeration::key(network::KEYS - 1, number - 1));
            let generated = StorageKey(marker.0[..32].to_vec());
            let single = StorageKey(marker.0[..37].to_vec());
            let empty = StorageKey(Vec::new());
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
                let shape = format!("limit {count}, {description} {place}");
                calls::positional(
                    &["state_getKeysPaged", "state_getKeysPagedAt"],
                    &shape,
                    |method: &str| calls.call(method, rpc_params![&prefix, count, &start, hash]),
                );
            }
        }
    });
}
