use jsonrpsee::rpc_params;
use shukuzo_test_support::runtime;
use shukuzo_test_utils::bench;
use sp_core::storage::StorageKey;

use crate::{calls, network};

pub(crate) fn run() {
    let codes: [_; network::CODES] = core::array::from_fn(|index| {
        runtime::metadata_code(index as u32 + 1, 1, runtime::empty_metadata())
    });
    calls::run(network::Fixture { codes: Some(&codes), ..Default::default() }, |calls| {
        let key = StorageKey(network::key(network::KEYS - 1));
        for (place, number) in network::runtime_places() {
            let hash = calls.headers[number as usize].hash();
            bench::bench(&format!("chain_getHeader {place}"), 200, || {
                calls.call("chain_getHeader", rpc_params![hash])
            });
            bench::bench(&format!("chain_getBlockHash {place}"), 200, || {
                calls.call("chain_getBlockHash", rpc_params![number])
            });
            bench::bench(&format!("state_getStorage {place}"), 200, || {
                calls.call("state_getStorage", rpc_params![&key, hash])
            });
            let spec = number / network::BLOCKS_PER_FILE + 1;
            bench::bench(&format!("state_getRuntimeVersion of spec {spec} {place}"), 200, || {
                calls.call("state_getRuntimeVersion", rpc_params![hash])
            });
        }
    });
}
