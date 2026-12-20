use jsonrpsee::rpc_params;
use sp_core::storage::StorageKey;

use crate::{calls, network};

pub(crate) fn run() {
    calls::run(network::Fixture::default(), |calls| {
        for (place, number) in
            network::places().into_iter().filter(|(_, number)| *number >= network::FIRST)
        {
            let mut spans = vec![1, 16, 128];
            if number == network::LAST {
                spans.push(network::LAST - network::FIRST + 1);
            }
            for span in spans.into_iter().filter(|span| *span <= number - network::FIRST + 1) {
                let first = number + 1 - span;
                let headers = &calls.headers[first as usize..=number as usize];
                let from = headers[0].hash();
                let to = headers.last().unwrap().hash();
                for count in [1, 16, 256] {
                    for changed in [true, false] {
                        let indices: Vec<_> =
                            if changed {
                                (network::KEYS - count..network::KEYS).rev().collect()
                            } else {
                                (0..count)
                                    .map(|index| {
                                        if index == network::KEYS - 1 {
                                            network::KEYS
                                        } else {
                                            index
                                        }
                                    })
                                    .collect()
                            };
                        let keys: Vec<_> =
                            indices.iter().map(|index| StorageKey(network::key(*index))).collect();
                        let shape = if changed { "changing" } else { "unchanged" };
                        let shape = format!("{span} blocks and {count} {shape} keys {place}");
                        let iterations = (1_024 / (span * count)).clamp(4, 200);
                        shukuzo_test_utils::bench::bench(
                            &format!("state_queryStorage of {shape}"),
                            iterations,
                            || calls.call("state_queryStorage", rpc_params![&keys, from, to]),
                        );
                    }
                }
            }
        }
    });
}
