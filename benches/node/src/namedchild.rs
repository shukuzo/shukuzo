use serde_json::json;
use sp_core::storage::StorageKey;
use sp_storage::ChildInfo;

use crate::{calls, enumeration, network};

pub(crate) fn run() {
    let child = ChildInfo::new_default(b"served");
    let missing = ChildInfo::new_default(b"missing");
    calls::run(
        network::Fixture { key: enumeration::key, child: Some(&child), ..Default::default() },
        |calls| {
            for (place, number) in
                network::places().into_iter().filter(|(_, number)| *number >= network::FIRST)
            {
                let header = &calls.headers[number as usize];
                let hash = header.hash();
                for (child_name, selected) in
                    [("a present child", &child), ("an absent child", &missing)]
                {
                    let storage_key = selected.prefixed_storage_key();
                    for (value_name, key) in [
                        ("a 1-byte value", StorageKey(enumeration::key(0, number))),
                        ("a 16-byte value", StorageKey(enumeration::key(1, number))),
                        ("a 256-byte value", StorageKey(enumeration::key(2, number))),
                        (
                            "a 64-byte marker",
                            StorageKey(enumeration::key(network::KEYS - 1, number)),
                        ),
                        (
                            "a main-only code key",
                            StorageKey(sp_storage::well_known_keys::CODE.to_vec()),
                        ),
                    ] {
                        let shape = format!("for {value_name} in {child_name} {place}");
                        let params = [
                            ("child_storage_key", json!(&storage_key)),
                            ("key", json!(&key)),
                            ("hash", json!(hash)),
                        ];
                        calls::parameters(
                            &calls,
                            &[
                                "childstate_getStorage",
                                "childstate_getStorageHash",
                                "childstate_getStorageSize",
                            ],
                            &shape,
                            &params,
                            100,
                        );
                    }
                    for (count, prefix, mut keys) in enumeration::pages(number) {
                        keys.reverse();
                        let shape = format!("for {count} keys in {child_name} {place}");
                        let params = [
                            ("child_storage_key", json!(&storage_key)),
                            ("keys", json!(&keys)),
                            ("hash", json!(hash)),
                        ];
                        let iterations = (128 / count).clamp(2, 100);
                        calls::parameters(
                            &calls,
                            &["childstate_getStorageEntries"],
                            &shape,
                            &params,
                            iterations,
                        );
                        calls::parameters(
                            &calls,
                            &["childstate_getKeys"],
                            &shape,
                            &[
                                ("child_storage_key", json!(&storage_key)),
                                ("prefix", json!(&prefix)),
                                ("hash", json!(hash)),
                            ],
                            iterations,
                        );
                        let start = StorageKey(Vec::new());
                        for limit in [1, 16, 256].into_iter().filter(|limit| *limit <= count) {
                            let page_shape = format!(
                                "for a limit of {limit}, {} keys from a prefix for {count} keys in {child_name} {place}",
                                if selected == &child { limit } else { 0 }
                            );
                            calls::parameters(
                                &calls,
                                &["childstate_getKeysPaged"],
                                &page_shape,
                                &[
                                    ("child_storage_key", json!(&storage_key)),
                                    ("prefix", json!(&prefix)),
                                    ("count", json!(limit)),
                                    ("start_key", json!(&start)),
                                    ("hash", json!(hash)),
                                ],
                                iterations,
                            );
                        }
                        calls::parameters(
                            &calls,
                            &["state_getChildReadProof"],
                            &shape,
                            &params,
                            iterations,
                        );
                    }
                }
            }
        },
    );
}
