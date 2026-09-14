use core::ops::ControlFlow;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use frame_decode::storage::{StorageTypeInfo as _, encode_storage_key_prefix};
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use parity_scale_codec::{Compact, Decode as _, DecodeAll as _, Encode as _};
use shukuzo_core::decode::program::Program;
use shukuzo_core::encode;
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::Schema;
use shukuzo_core::storage::KeyBatch;
use shukuzo_test_utils::vectors::protected;

use crate::support::decode;

#[test]
fn entries() {
    let recorded: serde_json::Value =
        serde_json::from_slice(&protected("shapes/finney/entries.json")).unwrap();
    assert_eq!(recorded["format"], 1);
    let mut samples = BTreeMap::new();
    for row in recorded["samples"].as_array().unwrap() {
        let key = hex::decode(row["key"].as_str().unwrap()).unwrap();
        let prefix: [u8; 32] = key[..32].try_into().unwrap();
        assert!(
            samples
                .insert(
                    prefix,
                    (
                        row["pallet"].as_str().unwrap().to_owned(),
                        row["entry"].as_str().unwrap().to_owned(),
                        key,
                        hex::decode(row["value"].as_str().unwrap()).unwrap(),
                    )
                )
                .is_none()
        );
    }
    assert_eq!(samples.len(), 269);
    let metadata = RuntimeMetadataPrefixed::decode_all(
        &mut protected("shapes/finney/metadata.scale").as_slice(),
    )
    .unwrap();
    let owner = Arc::new(metadata);
    let RuntimeMetadata::V16(metadata) = &owner.1 else { panic!("kept V16 metadata") };
    let mut decoded = 0;
    let mut declared = 0;
    for pallet in &metadata.pallets {
        let Some(storage) = &pallet.storage else {
            continue;
        };
        for entry in &storage.entries {
            declared += 1;
            let prefix = encode_storage_key_prefix(&storage.prefix, &entry.name);
            let Some((pallet_name, entry_name, key, value)) = samples.remove(prefix.as_slice())
            else {
                continue;
            };
            assert_eq!(pallet_name, pallet.name);
            assert_eq!(entry_name, entry.name);
            let info = metadata.storage_info(&pallet.name, &entry.name).unwrap();
            let names: Vec<_> = (0..info.keys.len()).map(|index| format!("key_{index}")).collect();
            let mut roots: Vec<_> = info
                .keys
                .iter()
                .zip(&names)
                .map(|(key, name)| (name.as_str(), key.key_id))
                .collect();
            roots.push(("value", info.value_id));
            let schema = Schema::new(Arc::clone(&owner), &crate::support::schema::IDENTITY, &roots)
                .map_err(|error| format!("{}.{} schema: {error}", pallet.name, entry.name))
                .unwrap();

            let hashers: Vec<_> = info.keys.iter().map(|key| key.hasher).collect();
            let programs = decode::programs(&schema);
            let key_row = KeyBatch::new(&programs, &hashers, &[&key[32..]], &mut Charge::default())
                .map_err(|error| format!("{}.{} key: {error}", pallet.name, entry.name))
                .unwrap();
            assert_eq!(
                crate::decode::reencoded(&key_row, &schema, &hashers, 0),
                key[32..],
                "{}.{} key reconstruction",
                pallet.name,
                entry.name
            );
            let mut cursor = value.as_slice();
            let column = decode::column(&schema, info.keys.len(), &mut cursor)
                .map_err(|error| format!("{}.{} value: {error}", pallet.name, entry.name))
                .unwrap();
            assert_eq!(
                encode::rows(&schema, info.keys.len(), column.value().as_ref())
                    .unwrap()
                    .row(0)
                    .unwrap(),
                value
            );
            assert!(cursor.is_empty(), "{}.{} trailing value bytes", pallet.name, entry.name);
            decoded += 1;
        }
    }
    assert_eq!(decoded, 269);
    assert_eq!(declared, 374);
    assert!(samples.is_empty());
}

#[test]
fn kept_nested_rows_reconstruct() {
    let metadata = RuntimeMetadataPrefixed::decode_all(
        &mut protected("shapes/finney/metadata.scale").as_slice(),
    )
    .unwrap();
    let owner = Arc::new(metadata);
    let RuntimeMetadata::V16(metadata) = &owner.1 else { panic!("kept V16 metadata") };
    let event_id = metadata.storage_info("System", "Events").unwrap().value_id;
    let events =
        Schema::new(Arc::clone(&owner), &crate::support::schema::IDENTITY, &[("value", event_id)])
            .unwrap();
    for number in [8_870_129, 8_870_204, 8_874_603] {
        let vector: serde_json::Value =
            serde_json::from_slice(&protected(format!("shapes/finney/{number}.json"))).unwrap();
        let bytes = hex::decode(vector["events"].as_str().unwrap()).unwrap();
        let mut cursor = bytes.as_slice();

        let column = decode::column(&events, 0, &mut cursor).unwrap();
        assert_eq!(cursor, [0_u8; 0]);
        assert_eq!(
            encode::rows(&events, 0, column.value().as_ref()).unwrap().row(0).unwrap(),
            bytes
        );
    }
}

#[test]
fn finney_event_scans_report_compact_u64_values() {
    let metadata = Arc::new(
        RuntimeMetadataPrefixed::decode_all(
            &mut protected("shapes/finney/metadata.scale").as_slice(),
        )
        .unwrap(),
    );
    let RuntimeMetadata::V16(native) = &metadata.1 else { panic!("Finney V16") };
    let id = native.storage_info("System", "Events").unwrap().value_id;
    let scale_info::TypeDef::Sequence(sequence) = &native.types.resolve(id).unwrap().type_def
    else {
        panic!("events sequence")
    };
    let schema = Schema::new(
        Arc::clone(&metadata),
        &crate::support::schema::IDENTITY,
        &[("record", sequence.type_param.id)],
    )
    .unwrap();
    let accounts: BTreeSet<_> = native
        .types
        .types
        .iter()
        .filter(|ty| ty.ty.path.segments.last().is_some_and(|name| name == "AccountId32"))
        .map(|ty| ty.id)
        .collect();
    let integers: BTreeSet<_> = native
        .types
        .types
        .iter()
        .filter(|ty| {
            matches!(
                ty.ty.type_def,
                scale_info::TypeDef::Primitive(scale_info::TypeDefPrimitive::U64)
            )
        })
        .map(|ty| ty.id)
        .collect();
    let types = accounts.union(&integers).copied().collect();
    let scanner = Program::scanner(&schema, 0, &types, &mut Charge::default()).unwrap();
    let mut records = 0;
    let mut account_matches = 0;
    let mut integer_matches = 0;
    for number in [8_870_129, 8_870_204, 8_874_603] {
        let vector: serde_json::Value =
            serde_json::from_slice(&protected(format!("shapes/finney/{number}.json"))).unwrap();
        let bytes = hex::decode(vector["events"].as_str().unwrap()).unwrap();
        let mut input = bytes.as_slice();
        let count = Compact::<u32>::decode(&mut input).unwrap().0;
        let mut reconstructed = Compact(count).encode();
        let mut seen = 0;
        let _ = scanner
            .scan::<(), _>(&mut input, count, &mut Charge::default(), |position, record, found| {
                assert_eq!(position, seen);
                seen += 1;
                let mut cursor = record;
                let _ = decode::column(&schema, 0, &mut cursor).unwrap();
                assert_eq!(cursor, [0_u8; 0]);
                reconstructed.extend_from_slice(record);
                for (id, range) in found {
                    assert!(range.start <= range.end && range.end <= record.len());
                    if accounts.contains(id) {
                        assert_eq!(range.len(), 32);
                        account_matches += 1;
                    } else {
                        assert!(integers.contains(id));
                        integer_matches += 1;
                    }
                }
                ControlFlow::Continue(())
            })
            .unwrap();
        assert_eq!(seen, count);
        assert_eq!(input, [0_u8; 0]);
        assert_eq!(reconstructed, bytes);
        records += seen;
    }
    assert_eq!(records, 488);
    assert_eq!(account_matches, 436);
    assert!(integer_matches > 0);
}
