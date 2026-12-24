use jsonrpsee::rpc_params;
use shukuzo_test_utils::bench;
use sp_core::storage::StorageKey;

use crate::{calls, network};

pub(crate) fn run() {
    calls::run(network::Fixture { key, ..Default::default() }, |calls| {
        for (place, number) in network::kept() {
            let hash = calls.headers[number as usize].hash();
            for (count, prefix, expected_keys) in pages(number) {
                let shape = format!("{count} keys {place}");
                bench::bench(&format!("state_getKeys of {shape}"), 200, || {
                    calls.call("state_getKeys", rpc_params![&prefix, hash])
                });
                bench::bench(&format!("state_getPairs of {shape}"), 200, || {
                    calls.call("state_getPairs", rpc_params![&prefix, hash])
                });
                for (position, start) in [
                    ("from the beginning", None),
                    ("from before the prefix", Some(StorageKey(Vec::new()))),
                    ("after the first key", Some(expected_keys[0].clone())),
                    ("after the last key", Some(expected_keys.last().unwrap().clone())),
                ] {
                    let shape = format!(
                        "limit {count}, {} keys {position} {place}",
                        match &start {
                            Some(start) =>
                                expected_keys.iter().filter(|key| key.0 > start.0).count(),
                            None => expected_keys.len(),
                        }
                    );
                    bench::bench(&format!("state_getKeysPaged of {shape}"), 200, || {
                        calls.call("state_getKeysPaged", rpc_params![&prefix, count, &start, hash])
                    });
                }
            }
        }
    });
}

pub(crate) fn key(index: u32, number: u32) -> Vec<u8> {
    let mut key = [&[77; 32][..], &[(index / 16) as u8], &index.to_be_bytes()].concat();
    if index == network::KEYS - 1 {
        key.extend_from_slice(&number.to_be_bytes());
    }
    key
}

// The big-endian index orders each group of sixteen keys, with the marker last.
pub(crate) fn pages(number: u32) -> impl Iterator<Item = (u32, StorageKey, Vec<StorageKey>)> {
    [(1, 37), (16, 33), (network::KEYS, 32)].into_iter().map(move |(count, length)| {
        let keys: Vec<_> = (network::KEYS - count..network::KEYS)
            .map(|index| StorageKey(key(index, number)))
            .collect();
        (count, StorageKey(keys[0].0[..length].to_vec()), keys)
    })
}
