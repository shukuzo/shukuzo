use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{AsArray as _, RecordBatch};
use arrow::datatypes::{Int64Type, UInt32Type, UInt64Type};
use frame_metadata::v14;
use parity_scale_codec::Encode as _;
use shukuzo_store::Store;

use crate::history::tests;

fn key(id: u32) -> Vec<u8> {
    tests::map_key("Ledger", id)
}

fn stored(count: u32) -> (shukuzo_test_utils::directory::Scratch, Arc<Store>) {
    let entries = [
        tests::entry(
            "Number",
            v14::StorageEntryType::Plain(scale_info::meta_type::<u32>()),
            Some(0_u32.encode()),
        ),
        tests::entry(
            "Map",
            v14::StorageEntryType::Map {
                hashers: vec![v14::StorageHasher::Blake2_128Concat],
                key: scale_info::meta_type::<u32>(),
                value: scale_info::meta_type::<u64>(),
            },
            None,
        ),
    ];
    let metadata = shukuzo_test_support::runtime::pallets_metadata(
        ["Clock", "Ledger"]
            .into_iter()
            .zip(entries)
            .enumerate()
            .map(|(index, (name, entry))| tests::pallet((name, index as u8), name, vec![entry]))
            .collect(),
    );
    let number = frame_decode::storage::encode_storage_key_prefix("Clock", "Number").to_vec();
    let mut state: BTreeMap<_, _> =
        (0..count).map(|id| (key(id), u64::from(id).encode())).collect();
    let _ = state.insert(
        sp_storage::well_known_keys::CODE.to_vec(),
        shukuzo_test_support::runtime::metadata_code(1, 1, metadata),
    );
    let _ = state.insert(number.clone(), 42_u32.encode());
    let mut states = vec![state.clone()];
    let _ = state.insert(key(0), 999_u64.encode());
    let _ = state.insert(number.clone(), 43_u32.encode());
    states.push(state.clone());
    let _ = state.remove(&key(0));
    let _ = state.insert(key(count), 1000_u64.encode());
    let _ = state.insert(number, 44_u32.encode());
    states.push(state);
    states.push(states[1].clone());
    let (directory, store, headers, mut authority, _) =
        tests::runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 4093);
    for point in 1..states.len() {
        tests::runtimes::append(
            &store,
            &mut authority,
            &headers[point],
            &states[point - 1],
            &states[point],
        );
    }
    let _ = tests::close(&store);
    (directory, store)
}

fn values(batch: &RecordBatch) -> RecordBatch {
    batch
        .project(
            &batch
                .schema()
                .fields()
                .iter()
                .enumerate()
                .filter_map(
                    |(index, field)| if field.name() != "block" { Some(index) } else { None },
                )
                .collect::<Vec<_>>(),
        )
        .unwrap()
}

#[tokio::test]
async fn and_entry_at_read_as_a_closed_block() {
    let mut observations = Vec::new();
    for size in [16, 256] {
        let (_directory, store) = stored(size);
        let mut session = tests::session(&store).await;
        for (name, head, closed) in [
            (
                "Number",
                r#"SELECT block, value FROM "Clock"."Number""#.to_owned(),
                r#"SELECT block, value FROM "Clock"."Number" VERSION AS OF 4094"#.to_owned(),
            ),
            (
                "Map count",
                r#"SELECT count(*) FROM "Ledger"."Map""#.to_owned(),
                r#"SELECT count(*) FROM "Ledger"."Map" VERSION AS OF 4094"#.to_owned(),
            ),
            (
                "entry_at",
                r#"SELECT key_0,value FROM "Ledger"."Map" VERSION AS OF 4096 ORDER BY key_0"#
                    .to_owned(),
                r#"SELECT key_0,value FROM "Ledger"."Map" VERSION AS OF 4094 ORDER BY key_0"#
                    .to_owned(),
            ),
        ] {
            let actual = values(&tests::rows(&mut session, &head).await);
            let expected = values(&tests::rows(&mut session, &closed).await);
            let correct = match name {
                "Number" => {
                    actual.num_rows() == 1
                        && actual
                            .column_by_name("value")
                            .unwrap()
                            .as_primitive::<UInt32Type>()
                            .value(0)
                            == 43
                }
                "Map count" => {
                    actual.num_rows() == 1
                        && actual.column(0).as_primitive::<Int64Type>().value(0) == i64::from(size)
                }
                "entry_at" => {
                    actual.num_rows() == size as usize
                        && (0..size as usize).all(|row| {
                            actual.column(0).as_primitive::<UInt32Type>().value(row) == row as u32
                                && actual.column(1).as_primitive::<UInt64Type>().value(row)
                                    == if row == 0 { 999 } else { row as u64 }
                        })
                }
                _ => unreachable!(),
            };
            let mut costs = Vec::new();
            for sql in [&head, &closed] {
                let explained = tests::measured(&session, sql).await;
                costs.push(
                    ["bytes_fetched", "payloads_read", "metadata_frames_read", "payloads_cached"]
                        .map(|name| tests::metric(&explained, name).into_iter().sum::<usize>()),
                );
            }
            observations.push((
                size,
                name,
                actual == expected && correct,
                actual.num_rows(),
                costs,
            ));
        }
    }
    assert!(
        observations.iter().all(|(_, _, equal, _, cost)| {
            *equal
                && cost[0].iter().zip(cost[1]).all(|(head, closed)| *head <= closed)
                && cost[1][1] + cost[1][3] > 0
        }),
        "(input keys, query, head equals closed, output rows, [head, closed] [bytes, payloads, metadata, cached]): {observations:?}"
    );
}

/// The store keeps how many rows a map has now: a count reads none of them, and a join holds the
/// smaller side in memory.
#[tokio::test]
async fn a_map_states_its_rows_without_reading_them() {
    let (_directory, store) = stored(256);
    let session = tests::session(&store).await;
    let counted = tests::measured(&session, "SELECT count(*) FROM Ledger.Map").await;
    assert_eq!(tests::metric(&counted, "rows_read"), [256]);
    for reads in ["bytes_fetched", "payloads_read", "metadata_frames_read", "payloads_cached"] {
        assert_eq!(tests::metric(&counted, reads).into_iter().sum::<usize>(), 0, "{reads}");
    }
    for sides in [
        "Ledger.Map w JOIN (SELECT * FROM Ledger.Map WHERE key_0 IN (1, 2, 3)) f",
        "(SELECT * FROM Ledger.Map WHERE key_0 IN (1, 2, 3)) f JOIN Ledger.Map w",
    ] {
        let sql = format!("SELECT count(*) FROM {sides} ON w.value = f.value");
        let joined = tests::measured(&session, &sql).await;
        assert_eq!(tests::metric(&joined, "rows_read"), [3, 256], "{sql}");
    }
}
