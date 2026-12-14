use jsonrpsee::rpc_params;
use sc_rpc_api::chain::ChainApiServer as _;
use sc_rpc_api::state::StateApiServer as _;
use serde_json::json;
use shukuzo_test_support::runtime;
use sp_core::storage::StorageKey;
use sp_core::traits::CallContext;
use sp_rpc::list::ListOrValue;
use sp_rpc::number::NumberOrHex;

use crate::{calls, network};

pub(crate) fn run() {
    let codes: [_; network::CODES] = core::array::from_fn(|index| {
        runtime::metadata_code(index as u32 + 1, 1, runtime::empty_metadata())
    });
    calls::run_codes(&codes, |calls| {
        let executor = calls::executor();
        let chain = calls::chain(&calls.built.client, executor.clone());
        let (sdk, _) = calls::state(&calls.built.client, executor);
        for (place, number) in network::runtime_places() {
            let header = &calls.built.headers[number as usize];
            let hash = header.hash();
            calls::parameters(
                &calls,
                &["chain_getHeader"],
                &place,
                &[("hash", json!(hash))],
                &serde_json::to_value(header).unwrap(),
                || chain.header(Some(hash)).unwrap(),
                calls::Iterations { rpc: 200, sdk: 1_000 },
            );
            calls::parameters(
                &calls,
                &["chain_getBlockHash"],
                &place,
                &[("hash", json!(number))],
                &json!(hash),
                || chain.block_hash(Some(ListOrValue::Value(NumberOrHex::from(number)))).unwrap(),
                calls::Iterations { rpc: 200, sdk: 1_000 },
            );
            let key = StorageKey(network::key(network::KEYS - 1));
            let mut value = vec![9; 64];
            value[..4].copy_from_slice(&number.to_le_bytes());
            calls::parameters(
                &calls,
                &["state_getStorage"],
                &place,
                &[("key", json!(&key)), ("hash", json!(hash))],
                &json!(format!("0x{}", hex::encode(value))),
                || sdk.storage(key.clone(), Some(hash)).unwrap(),
                calls::Iterations { rpc: 200, sdk: 1_000 },
            );
            let spec = number / network::BLOCKS_PER_FILE + 1;
            let expected = runtime::version("generated", spec, 1, &[("Core", 4), ("Metadata", 1)]);
            assert_eq!(sdk.runtime_version(Some(hash)).unwrap(), expected);
            let state = calls.built.client.state_at(hash).unwrap();
            assert_eq!(state.code(CallContext::Offchain).unwrap().code().version(), &expected);
            let json = serde_json::to_value(&expected).unwrap();
            calls::parameters(
                &calls,
                &["state_getRuntimeVersion"],
                &place,
                &[("hash", json!(hash))],
                &json,
                || sdk.runtime_version(Some(hash)).unwrap(),
                calls::Iterations { rpc: 200, sdk: 1_000 },
            );
            let method = "chain_getRuntimeVersion";
            let request = serde_json::to_string(
                &json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": [hash]}),
            )
            .unwrap();
            assert_eq!(calls.call(method, rpc_params![hash]), json);
            let local: serde_json::Value = serde_json::from_str(&calls.local(&request)).unwrap();
            assert_eq!(local["result"], json);
            shukuzo_test_utils::bench::bench(
                &format!("{method} of spec {spec} {place}"),
                200,
                || calls.call(method, rpc_params![hash]),
            );
            shukuzo_test_utils::bench::bench(
                &format!("transportless {method} of spec {spec} {place}"),
                200,
                || calls.local(&request),
            );
            shukuzo_test_utils::bench::bench(
                &format!("select stored runtime of spec {spec} {place}"),
                1_000,
                || calls.built.client.state_at(hash).unwrap().code(CallContext::Offchain).unwrap(),
            );
            shukuzo_test_utils::bench::bench(
                &format!("select captured runtime of spec {spec} {place}"),
                1_000,
                || state.code(CallContext::Offchain).unwrap(),
            );
        }
    });
}
