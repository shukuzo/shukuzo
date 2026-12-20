use jsonrpsee::core::params::ArrayParams;
use sp_rpc::list::ListOrValue;
use sp_rpc::number::NumberOrHex;

use crate::{calls, network};

pub(crate) fn run() {
    calls::run(network::Fixture::default(), |calls| {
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
                let params = || {
                    let mut params = ArrayParams::new();
                    if let Some(input) = &input {
                        params.insert(input).unwrap();
                    }
                    params
                };
                for method in ["chain_getBlockHash", "chain_getHead"] {
                    shukuzo_test_utils::bench::bench(
                        &format!("{method} {shape} {place}"),
                        200,
                        || calls.call(method, params()),
                    );
                }
            }
        }
    });
}
