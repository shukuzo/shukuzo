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
            let mut inputs = vec![
                ("0 keys".to_owned(), Vec::new()),
                ("1 absent key".to_owned(), vec![network::KEYS]),
            ];
            for count in [1, 16, 256] {
                inputs.extend(cases::indices(count, "present"));
            }
            for (place, number) in
                network::places().into_iter().filter(|(_, number)| *number >= network::FIRST)
            {
                let hash = calls.headers[number as usize].hash();
                let mut requests: Vec<_> = inputs
                    .iter()
                    .map(|(shape, indices)| {
                        (
                            shape.clone(),
                            indices
                                .iter()
                                .map(|index| StorageKey(enumeration::key(*index, number)))
                                .collect::<Vec<_>>(),
                        )
                    })
                    .collect();
                requests.push((
                    "1 main-only key".to_owned(),
                    vec![StorageKey(sp_storage::well_known_keys::CODE.to_vec())],
                ));
                for (child_name, selected) in
                    [("present child", &child), ("absent child", &missing)]
                {
                    let storage_key = selected.prefixed_storage_key();
                    for (shape, keys) in &requests {
                        let shape = format!("{shape} in a {child_name} {place}");
                        let iterations = (1_024 / keys.len().max(1) as u32).clamp(4, 200);
                        shukuzo_test_utils::bench::bench(
                            &format!("childstate_getStorageEntries of {shape}"),
                            iterations,
                            || {
                                calls.call(
                                    "childstate_getStorageEntries",
                                    rpc_params![&storage_key, keys, hash],
                                )
                            },
                        );
                    }
                }
            }
        },
    );
}
