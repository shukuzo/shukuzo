use jsonrpsee::rpc_params;
use serde_json::json;
use shukuzo_test_support::runtime;
use sp_core::storage::StorageKey;

use crate::{calls, network};

pub(crate) fn run() {
    let codes: [_; network::CODES] = core::array::from_fn(|index| {
        runtime::metadata_code(index as u32 + 1, 1, runtime::empty_metadata())
    });
    calls::run(network::Fixture { codes: Some(&codes), ..Default::default() }, |calls| {
        for (place, number) in network::runtime_places() {
            let header = &calls.headers[number as usize];
            let hash = header.hash();
            calls::parameters(&calls, &["chain_getHeader"], &place, &[("hash", json!(hash))], 200);
            calls::parameters(
                &calls,
                &["chain_getBlockHash"],
                &place,
                &[("hash", json!(number))],
                200,
            );
            let key = StorageKey(network::key(network::KEYS - 1));
            calls::parameters(
                &calls,
                &["state_getStorage"],
                &place,
                &[("key", json!(&key)), ("hash", json!(hash))],
                200,
            );
            let spec = number / network::BLOCKS_PER_FILE + 1;
            calls::parameters(
                &calls,
                &["state_getRuntimeVersion"],
                &place,
                &[("hash", json!(hash))],
                200,
            );
            let method = "chain_getRuntimeVersion";
            shukuzo_test_utils::bench::bench(
                &format!("{method} of spec {spec} {place}"),
                200,
                || calls.call(method, rpc_params![hash]),
            );
        }
    });
}
