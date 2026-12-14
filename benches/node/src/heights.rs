use jsonrpsee::core::params::ArrayParams;
use sc_rpc_api::chain::ChainApiServer as _;
use serde_json::json;
use sp_blockchain::HeaderBackend as _;
use sp_rpc::list::ListOrValue;
use sp_rpc::number::NumberOrHex;

use crate::{calls, network};

pub(crate) fn run() {
    calls::run(|calls| {
        let chain = calls::chain(&calls.built.client, calls::executor());
        for (place, number) in network::places() {
            let scalar = core::iter::once((
                "scalar height".to_owned(),
                Some(ListOrValue::Value(NumberOrHex::Number(u64::from(number)))),
            ));
            let lists =
                [1, 16, 256].into_iter().filter(|count| *count <= number + 1).map(|count| {
                    (
                        format!("list of {count} heights"),
                        Some(ListOrValue::List(
                            (0..count)
                                .map(|offset| NumberOrHex::Number(u64::from(number - offset)))
                                .collect(),
                        )),
                    )
                });
            let best = if number == network::LAST {
                Some(("without a height".to_owned(), None))
            } else {
                None
            };
            for (shape, input) in scalar.chain(lists).chain(best) {
                let expected = match &input {
                    Some(input) => input.clone().map(|number| {
                        let number: u32 = number.into_u256().try_into().unwrap();
                        Some(calls.built.headers[number as usize].hash())
                    }),
                    None => {
                        ListOrValue::Value(Some(calls.built.headers[network::LAST as usize].hash()))
                    }
                };
                let store = || match &input {
                    Some(input) => input.clone().map(|number| {
                        let number: u32 = number.into_u256().try_into().unwrap();
                        calls.built.store.hash(number).unwrap()
                    }),
                    None => ListOrValue::Value(Some(calls.built.store.info().best_hash)),
                };
                assert_eq!(chain.block_hash(input.clone()).unwrap(), expected);
                assert_eq!(store(), expected);
                let json = serde_json::to_value(&expected).unwrap();
                let params = || {
                    let mut params = ArrayParams::new();
                    if let Some(input) = &input {
                        params.insert(input).unwrap();
                    }
                    params
                };
                let values = match &input {
                    Some(input) => json!([input]),
                    None => json!([]),
                };
                for method in ["chain_getBlockHash", "chain_getHead"] {
                    let request = serde_json::to_string(
                        &json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": values}),
                    )
                    .unwrap();
                    assert_eq!(calls.call(method, params()), json);
                    let local: serde_json::Value =
                        serde_json::from_str(&calls.local(&request)).unwrap();
                    assert_eq!(local["result"], json);
                    shukuzo_test_utils::bench::bench(
                        &format!("{method} {shape} {place}"),
                        200,
                        || calls.call(method, params()),
                    );
                    shukuzo_test_utils::bench::bench(
                        &format!("transportless {method} {shape} {place}"),
                        200,
                        || calls.local(&request),
                    );
                }
                shukuzo_test_utils::bench::bench(
                    &format!("SDK hashes for {shape} {place}"),
                    1_000,
                    || chain.block_hash(input.clone()).unwrap(),
                );
                shukuzo_test_utils::bench::bench(
                    &format!("store hashes for {shape} {place}"),
                    1_000,
                    store,
                );
                shukuzo_test_utils::bench::bench(
                    &format!("encode hashes for {shape} as JSON {place}"),
                    1_000,
                    || serde_json::to_vec(&expected).unwrap(),
                );
            }
        }
    });
}
