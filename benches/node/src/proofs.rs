use jsonrpsee::rpc_params;
use sp_core::storage::StorageKey;

use crate::{calls, cases, network};

pub(crate) fn run() {
    calls::run(network::Fixture::default(), |calls| {
        let mut inputs = vec![("1 absent key".to_owned(), vec![network::KEYS])];
        for count in [1, 16, 256] {
            inputs.extend(cases::indices(count, "present"));
        }
        for (place, number) in
            network::places().into_iter().filter(|(_, number)| *number >= network::FIRST)
        {
            let header = &calls.headers[number as usize];
            let hash = header.hash();
            for (shape, indices) in &inputs {
                let keys: Vec<_> =
                    indices.iter().map(|index| StorageKey(network::key(*index))).collect();
                shukuzo_test_utils::bench::bench(
                    &format!("state_getReadProof of {shape} {place}"),
                    100,
                    || calls.call("state_getReadProof", rpc_params![&keys, hash]),
                );
            }
        }
    });
}
