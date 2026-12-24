use jsonrpsee::rpc_params;
use shukuzo_test_utils::bench;
use sp_core::storage::StorageKey;
use sp_storage::ChildInfo;

use crate::{calls, enumeration, network};

pub(crate) fn run() {
    let child = ChildInfo::new_default(b"served");
    let missing = ChildInfo::new_default(b"missing");
    calls::run(
        network::Fixture { key: enumeration::key, child: Some(&child), ..Default::default() },
        |calls| {
            for (place, number) in network::kept() {
                let hash = calls.headers[number as usize].hash();
                for (count, prefix, matching) in enumeration::pages(number) {
                    for (child_name, selected) in
                        [("a present child", &child), ("an absent child", &missing)]
                    {
                        let storage_key = selected.prefixed_storage_key();
                        let expected = if selected == &child { matching.as_slice() } else { &[] };
                        let shape = format!(
                            "a prefix for {count} keys, {} returned in {child_name} {place}",
                            expected.len()
                        );
                        bench::bench(&format!("childstate_getKeys of {shape}"), 200, || {
                            calls.call(
                                "childstate_getKeys",
                                rpc_params![&storage_key, &prefix, hash],
                            )
                        });
                        for (position, start) in [
                            ("from the beginning", None),
                            ("after the first key", Some(matching[0].clone())),
                            ("after the last key", Some(matching.last().unwrap().clone())),
                            (
                                "after a historical marker",
                                Some(StorageKey(enumeration::key(network::KEYS - 1, number - 1))),
                            ),
                        ] {
                            for limit in [1, 16, 256].into_iter().filter(|limit| *limit <= count) {
                                let returned = expected
                                    .iter()
                                    .filter(|key| match &start {
                                        Some(start) => key.0 > start.0,
                                        None => true,
                                    })
                                    .take(limit as usize)
                                    .count();
                                let shape = format!(
                                    "limit {limit}, {returned} keys {position} from a prefix for {count} keys in {child_name} {place}"
                                );
                                bench::bench(
                                    &format!("childstate_getKeysPaged of {shape}"),
                                    200,
                                    || {
                                        calls.call(
                                            "childstate_getKeysPaged",
                                            rpc_params![&storage_key, &prefix, limit, &start, hash],
                                        )
                                    },
                                );
                            }
                        }
                    }
                }
            }
        },
    );
}
