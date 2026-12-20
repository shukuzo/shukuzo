use jsonrpsee::rpc_params;
use sp_runtime::DigestItem;

use crate::{calls, network};

pub(crate) fn run() {
    for bytes in [1, 16, 256] {
        calls::run(network::Fixture { digest: bytes, ..Default::default() }, |calls| {
            for (place, number) in network::places() {
                let header = &calls.headers[number as usize];
                assert_eq!(header.digest.logs(), &[DigestItem::Other(vec![number as u8; bytes])]);
                let hash = header.hash();
                shukuzo_test_utils::bench::bench(
                    &format!("chain_getHeader with {bytes} digest bytes {place}"),
                    200,
                    || calls.call("chain_getHeader", rpc_params![hash]),
                );
            }
        });
    }
}
