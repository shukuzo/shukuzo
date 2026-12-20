use jsonrpsee::rpc_params;
use sp_core::storage::StorageKey;

use crate::{calls, cases, network};

pub(crate) fn run() {
    calls::run(network::Fixture::default(), |calls| {
        let mut inputs = vec![
            ("0 keys".to_owned(), Vec::new()),
            ("1 absent key".to_owned(), vec![network::KEYS]),
        ];
        for count in [1, 16, 256] {
            let mut group = cases::indices(count, "descending");
            if count > 1 {
                let ascending = group[0].1.iter().rev().copied().collect();
                group.push((format!("{count} ascending keys"), ascending));
            }
            inputs.extend(group);
        }
        for (place, number) in
            network::places().into_iter().filter(|(_, number)| *number >= network::FIRST)
        {
            let hash = calls.headers[number as usize].hash();
            for (shape, indices) in &inputs {
                let keys: Vec<_> =
                    indices.iter().map(|index| StorageKey(network::key(*index))).collect();
                shukuzo_test_utils::bench::bench(
                    &format!("state_queryStorageAt of {shape} {place}"),
                    200,
                    || calls.call("state_queryStorageAt", rpc_params![&keys, hash]),
                );
            }
        }
    });
}
