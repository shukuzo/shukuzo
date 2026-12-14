use jsonrpsee::rpc_params;
use sc_rpc_api::chain::ChainApiServer as _;
use serde_json::json;
use sp_blockchain::HeaderBackend as _;
use sp_runtime::DigestItem;

use crate::{calls, network};

pub(crate) fn run() {
    for bytes in [1, 16, 256] {
        calls::run_headers(bytes, |calls| {
            let chain = calls::chain(&calls.built.client, calls::executor());
            for (place, number) in network::places() {
                let header = &calls.built.headers[number as usize];
                assert_eq!(header.digest.logs(), &[DigestItem::Other(vec![number as u8; bytes])]);
                let hash = header.hash();
                let expected = serde_json::to_value(header).unwrap();
                assert_eq!(chain.header(Some(hash)).unwrap().as_ref(), Some(header));
                assert_eq!(calls.built.store.header(hash).unwrap().as_ref(), Some(header));
                assert_eq!(calls.call("chain_getHeader", rpc_params![hash]), expected);
                let request = serde_json::to_string(&json!({"jsonrpc": "2.0", "id": 1,
                    "method": "chain_getHeader", "params": [hash]}))
                .unwrap();
                let local: serde_json::Value =
                    serde_json::from_str(&calls.local(&request)).unwrap();
                assert_eq!(local["result"], expected);
                shukuzo_test_utils::bench::bench(
                    &format!("chain_getHeader with {bytes} digest bytes {place}"),
                    200,
                    || calls.call("chain_getHeader", rpc_params![hash]),
                );
                shukuzo_test_utils::bench::bench(
                    &format!("transportless header with {bytes} digest bytes {place}"),
                    200,
                    || calls.local(&request),
                );
                shukuzo_test_utils::bench::bench(
                    &format!("SDK header with {bytes} digest bytes {place}"),
                    1_000,
                    || chain.header(Some(hash)).unwrap(),
                );
                shukuzo_test_utils::bench::bench(
                    &format!("store header with {bytes} digest bytes {place}"),
                    1_000,
                    || calls.built.store.header(hash).unwrap(),
                );
                shukuzo_test_utils::bench::bench(
                    &format!("encode header with {bytes} digest bytes as JSON {place}"),
                    1_000,
                    || serde_json::to_vec(header).unwrap(),
                );
            }
        });
    }
}
