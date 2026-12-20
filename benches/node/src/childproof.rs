use jsonrpsee::rpc_params;
use sp_core::storage::StorageKey;
use sp_storage::ChildInfo;

use crate::{calls, cases, enumeration, network};

pub(crate) fn run() {
    let child = ChildInfo::new_default(b"served");
    let missing = ChildInfo::new_default(b"missing");
    calls::run(
        network::Fixture { key: enumeration::key, child: Some(&child), ..Default::default() },
        |calls| {
            let mut inputs = vec![("1 absent key".to_owned(), vec![network::KEYS])];
            for count in [1, 16, 256] {
                inputs.extend(cases::indices(count, "present"));
            }
            for (place, number) in
                network::places().into_iter().filter(|(_, number)| *number >= network::FIRST)
            {
                let header = &calls.headers[number as usize];
                let hash = header.hash();
                for (child_name, selected) in
                    [("a present child", &child), ("an absent child", &missing)]
                {
                    let storage_key = selected.prefixed_storage_key();
                    for (shape, indices) in &inputs {
                        let keys: Vec<_> = indices
                            .iter()
                            .map(|index| StorageKey(enumeration::key(*index, number)))
                            .collect();
                        let shape = format!("{shape} in {child_name} {place}");
                        let iterations = (128 / keys.len() as u32).clamp(2, 100);
                        shukuzo_test_utils::bench::bench(
                            &format!("state_getChildReadProof of {shape}"),
                            iterations,
                            || {
                                calls.call(
                                    "state_getChildReadProof",
                                    rpc_params![&storage_key, &keys, hash],
                                )
                            },
                        );
                    }
                }
            }
        },
    );
}
