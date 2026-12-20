use jsonrpsee::rpc_params;
use sp_core::storage::StorageKey;

use crate::{calls, network};

pub(crate) fn run() {
    calls::run(network::Fixture { value, ..Default::default() }, |calls| {
        let phase = network::LAST / 16 * 16;
        let headers = &calls.headers;
        assert_ne!(
            headers[(phase + 3) as usize].state_root,
            headers[(phase + 4) as usize].state_root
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
                for count in [1, 16, 256] {
                    let indices: Vec<_> = (network::KEYS - count..network::KEYS).rev().collect();
                    let keys: Vec<_> =
                        indices.iter().map(|index| StorageKey(network::key(*index))).collect();
                    let shape = format!("{span} blocks and {count} keys {place}");
                    let iterations = (1_024 / (span * count)).clamp(2, 100);
                    shukuzo_test_utils::bench::bench(
                        &format!("state_queryStorage with sparse writes over {shape}"),
                        iterations,
                        || calls.call("state_queryStorage", rpc_params![&keys, from, to]),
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
