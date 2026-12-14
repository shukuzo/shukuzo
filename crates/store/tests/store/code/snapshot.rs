use core::assert_matches;
use std::collections::BTreeMap;

use frame_metadata::{RuntimeMetadataPrefixed, v14, v15};
use parity_scale_codec::Encode as _;
use serde_json::json;
use shukuzo_core::merkle::Entry;
use shukuzo_store::file::{self, Kind};
use shukuzo_store::{ErrorKind, verify};
use sp_runtime::OpaqueExtrinsic;
use sp_storage::StateVersion;

use crate::code::written;

fn runtime(typed: bool) -> Vec<u8> {
    let pallets = vec![v14::PalletMetadata {
        name: "Physical",
        storage: Some(v14::PalletStorageMetadata {
            prefix: "Physical",
            entries: vec![v14::StorageEntryMetadata {
                name: "Rows",
                modifier: v14::StorageEntryModifier::Optional,
                ty: v14::StorageEntryType::Plain(scale_info::meta_type::<Vec<u32>>()),
                default: Vec::new(),
                docs: Vec::new(),
            }],
        }),
        calls: None,
        event: None,
        constants: Vec::new(),
        error: None,
        index: 0,
    }];
    let metadata: RuntimeMetadataPrefixed = if typed {
        v15::RuntimeMetadataV15::new(
            pallets
                .into_iter()
                .map(|pallet| v15::PalletMetadata {
                    name: pallet.name,
                    storage: pallet.storage,
                    calls: pallet.calls,
                    event: pallet.event,
                    constants: pallet.constants,
                    error: pallet.error,
                    index: pallet.index,
                    docs: Vec::new(),
                })
                .collect(),
            v15::ExtrinsicMetadata {
                version: 4,
                address_ty: scale_info::meta_type::<()>(),
                call_ty: scale_info::meta_type::<()>(),
                signature_ty: scale_info::meta_type::<()>(),
                extra_ty: scale_info::meta_type::<()>(),
                signed_extensions: Vec::new(),
            },
            scale_info::meta_type::<()>(),
            Vec::new(),
            v15::OuterEnums {
                call_enum_ty: scale_info::meta_type::<()>(),
                event_enum_ty: scale_info::meta_type::<()>(),
                error_enum_ty: scale_info::meta_type::<()>(),
            },
            v15::CustomMetadata { map: BTreeMap::new() },
        )
        .into()
    } else {
        shukuzo_test_support::runtime::pallets_metadata(pallets)
    };
    crate::code::metadata_code(1, 1, metadata)
}

#[test]
fn snapshot_counts_logical_writes() {
    let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Rows");
    let entry = Entry::Main(Entry::of(&prefix).into_owned());
    let mut unexpected = Vec::new();
    for (typed, snapshot) in [(false, 0), (true, 2)] {
        let code = runtime(typed);
        let states: Vec<_> = (0..69)
            .map(|at| {
                let mut state =
                    BTreeMap::from([(sp_storage::well_known_keys::CODE.to_vec(), code.clone())]);
                if at != 3 {
                    let value = if at == 2 { Vec::new() } else { vec![at.min(4) as u32; 5] };
                    let _ = state.insert(prefix.to_vec(), value.encode());
                }
                state
            })
            .collect();
        let mut bodies = vec![(StateVersion::V1, Vec::new()); states.len()];
        bodies
            .last_mut()
            .unwrap()
            .1
            .push(OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&vec![4])).unwrap());
        let (_directory, store, headers, finalized, document) =
            crate::code::signed_history(&states, 27, json!({}), &bodies, |_| {
                shukuzo_store::pruning::Pruning::default()
            });
        for at in 1..states.len() {
            crate::code::commit_body(
                &store,
                &finalized[at],
                &headers[at],
                &states[at - 1],
                &states[at],
                &bodies[at].1,
            );
            let number = headers[at].number;
            if at == snapshot {
                let proven = verify::merkle_values(
                    vec![(headers[at].clone(), store.state().unwrap().merkle().unwrap().clone())],
                    &finalized[at],
                    crate::budget().charge(0).unwrap(),
                )
                .unwrap();
                // reason: a peer's store bootstrapped at the block before types the snapshot this
                // store receives at its first history point.
                let bytes = {
                    let (_directory, peer) = crate::code::bootstrapped_from(
                        &document,
                        &headers,
                        &states[..=at],
                        &bodies[..=at],
                        at - 1,
                        Some(&finalized),
                        shukuzo_store::pruning::Pruning::default(),
                    );
                    let kind = Kind::Storage(file::Storage::Snapshot(entry.clone()));
                    crate::code::file(&peer, &kind, number).unwrap()
                };
                let _ = written::storage(&store, &store, &bytes, &proven).unwrap();
            }
            if number == 31 {
                {
                    let _closing = store.import_lock().upgradable_read();
                    store.close().map(|closed| assert_eq!(closed, Some(29..=31)))
                }
                .unwrap();
                let changes = store
                    .changes(&Kind::Storage(file::Storage::Changes(entry.clone())), 28)
                    .unwrap();
                assert_eq!(
                    crate::code::typed_batches(&store, &changes)
                        .unwrap()
                        .iter()
                        .map(arrow::array::RecordBatch::num_rows)
                        .sum::<usize>(),
                    4
                );
                // reason: the bootstrap state's `:code` types the snapshot at 28 as it types the
                // changes from 28, so no schema starts within the file range.
                assert_matches!(
                    store.pin(&Kind::Storage(file::Storage::Snapshot(entry.clone())), 31),
                    Err(ref error) if error.kind() == ErrorKind::Unavailable
                );
            } else if number == 63 {
                {
                    let _closing = store.import_lock().upgradable_read();
                    store.close().map(|closed| assert_eq!(closed, Some(32..=63)))
                }
                .unwrap();
                if store.pin(&Kind::Storage(file::Storage::Snapshot(entry.clone())), 63).is_ok() {
                    unexpected.push((typed, "storage", 64));
                }
                assert_matches!(
                    store.pin(&Kind::Storage(file::Storage::Snapshot(Entry::Extrinsics)),
                        63
                    ),
                    Err(ref error) if error.kind() == ErrorKind::Unavailable
                );
            } else if number == 95 {
                {
                    let _closing = store.import_lock().upgradable_read();
                    store.close().map(|closed| assert_eq!(closed, Some(64..=95)))
                }
                .unwrap();
                if store.pin(&Kind::Storage(file::Storage::Snapshot(entry.clone())), 95).is_ok() {
                    unexpected.push((typed, "storage", 96));
                }
                if store.pin(&Kind::Storage(file::Storage::Snapshot(Entry::Extrinsics)), 95).is_ok()
                {
                    unexpected.push((typed, "empty bodies", 96));
                }
            }
        }
    }
    assert!(unexpected.is_empty(), "physical rows selected snapshots: {unexpected:?}");
}
