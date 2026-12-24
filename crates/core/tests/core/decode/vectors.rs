use core::ops::ControlFlow;
use std::collections::BTreeMap;
use std::sync::Arc;

use frame_decode::storage::StorageTypeInfo as _;
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use parity_scale_codec::{Compact, Decode as _, DecodeAll as _, Encode as _};
use scale_info::TypeDefPrimitive;
use shukuzo_core::decode::program::Program;
use shukuzo_core::decode::program::declared::{Binding, Report, Site};
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::OuterEnum;
use shukuzo_core::schema::declaration::{Runtime, Tree};
use shukuzo_core::storage::KeyBatch;
use shukuzo_test_utils::vectors;

use crate::support::decode;
use crate::support::schema::Declared;

#[test]
fn entries() {
    let recorded: serde_json::Value =
        serde_json::from_slice(&vectors::protected("shapes/finney/entries.json")).unwrap();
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
        &mut vectors::protected("shapes/finney/metadata.scale").as_slice(),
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
            let prefix =
                frame_decode::storage::encode_storage_key_prefix(&storage.prefix, &entry.name);
            let Some((pallet_name, entry_name, key, value)) = samples.remove(prefix.as_slice())
            else {
                continue;
            };
            assert_eq!(pallet_name, pallet.name);
            assert_eq!(entry_name, entry.name);
            let info = metadata.storage_info(&pallet.name, &entry.name).unwrap();
            let keys: Vec<_> = info
                .keys
                .iter()
                .map(|key| Declared::try_new(Arc::clone(&owner), key.key_id).unwrap())
                .collect();
            let value_declared = Declared::try_new(Arc::clone(&owner), info.value_id).unwrap();

            let hashers: Vec<_> = info.keys.iter().map(|key| key.hasher).collect();
            let programs: Vec<_> = keys.iter().map(Declared::program).collect();
            let key_row = KeyBatch::selected_with(
                &programs,
                &hashers,
                &[&key[32..]],
                None,
                None,
                &mut Charge::default(),
            )
            .map_err(|error| format!("{}.{} key: {error}", pallet.name, entry.name))
            .unwrap();
            assert_eq!(
                crate::decode::reencoded(&key_row, &keys, &hashers, 0),
                key[32..],
                "{}.{} key reconstruction",
                pallet.name,
                entry.name
            );
            let mut cursor = value.as_slice();
            let column = decode::column(&value_declared, &mut cursor)
                .map_err(|error| format!("{}.{} value: {error}", pallet.name, entry.name))
                .unwrap();
            assert!(cursor.is_empty(), "{}.{} trailing value bytes", pallet.name, entry.name);
            assert_eq!(
                value_declared.encode(column.as_ref(), 0).unwrap(),
                Some(value),
                "{}.{} value round-trip",
                pallet.name,
                entry.name
            );
            decoded += 1;
        }
    }
    assert_eq!(decoded, 269);
    assert_eq!(declared, 374);
    assert!(samples.is_empty());
}

#[test]
fn finney_event_scans_report_compact_u64_values() {
    let metadata = Arc::new(
        RuntimeMetadataPrefixed::decode_all(
            &mut vectors::protected("shapes/finney/metadata.scale").as_slice(),
        )
        .unwrap(),
    );
    let RuntimeMetadata::V16(native) = &metadata.1 else { panic!("Finney V16") };
    let id = native.storage_info("System", "Events").unwrap().value_id;
    let scale_info::TypeDef::Sequence(sequence) = &native.types.resolve(id).unwrap().type_def
    else {
        panic!("events sequence")
    };
    let runtime = Runtime::read(&metadata.1).unwrap();
    let record_declared = Declared::try_new(Arc::clone(&metadata), sequence.type_param.id).unwrap();
    let aliases = |site: Binding<'_>| {
        let mut names = Vec::new();
        match site.tree {
            Tree::Account => names.push((String::from("account"), 0)),
            Tree::Primitive(TypeDefPrimitive::U64) => names.push((String::from("u64"), 0)),
            Tree::Compact(inner)
                if matches!(inner.as_ref(), Tree::Primitive(TypeDefPrimitive::U64)) =>
            {
                names.push((String::from("u64"), 0));
            }
            _ => {}
        }
        Ok(names)
    };
    let outer = [
        runtime.outer()[0].map(|id| {
            crate::support::schema::store_outer(
                OuterEnum::Call,
                &runtime.outer_tree(id).unwrap(),
                aliases,
            )
        }),
        runtime.outer()[1].map(|id| {
            crate::support::schema::store_outer(
                OuterEnum::Event,
                &runtime.outer_tree(id).unwrap(),
                aliases,
            )
        }),
    ];
    let binding = Binding {
        tree: &record_declared.wire.root,
        definitions: &record_declared.wire.definitions,
        outer: [outer[0].as_ref(), outer[1].as_ref()],
    };
    let account_id = native
        .types
        .types
        .iter()
        .find(|ty| ty.ty.path.segments.last().is_some_and(|name| name == "AccountId32"))
        .unwrap()
        .id;
    let integer_tag = account_id.wrapping_add(1);
    let scanner = Program::reporting(
        &binding,
        &crate::support::schema::scan_selection(),
        Report::Members(&mut |site| match site {
            Site::Local(site) => match site.tree {
                Tree::Account => Ok(Some(account_id)),
                Tree::Primitive(TypeDefPrimitive::U64) => Ok(Some(integer_tag)),
                Tree::Compact(inner)
                    if matches!(inner.as_ref(), Tree::Primitive(TypeDefPrimitive::U64)) =>
                {
                    Ok(Some(integer_tag))
                }
                _ => Ok(None),
            },
            Site::Stored(names) => {
                if names.iter().any(|(path, _)| path == "account") {
                    Ok(Some(account_id))
                } else if names.iter().any(|(path, _)| path == "u64") {
                    Ok(Some(integer_tag))
                } else {
                    Ok(None)
                }
            }
        }),
        &mut Charge::default(),
    )
    .unwrap();
    let recorded = [
        (8_870_129, 186, 148, "ee2cef8b6b509b683702932f80ad124437c023bc24f5b20adefcf89648ee6de2"),
        (8_870_204, 174, 164, "70917506882ede1ec90c4bd4cb24833b42eeb860f88d600d80b34afad66aba86"),
        (8_874_603, 128, 124, "ad1db88cc943688f472a0a47f96b32a82d78804ef0ee42f72fbe6020a81c6abd"),
    ];
    let mut records = 0;
    let mut account_matches = 0_usize;
    let mut integer_matches = 0_usize;
    for (number, expected_records, expected_accounts, digest) in recorded {
        let vector: serde_json::Value =
            serde_json::from_slice(&vectors::protected(format!("shapes/finney/{number}.json")))
                .unwrap();
        let bytes = hex::decode(vector["events"].as_str().unwrap()).unwrap();
        let mut input = bytes.as_slice();
        let count = Compact::<u32>::decode(&mut input).unwrap().0;
        let mut reconstructed = Compact(count).encode();
        let mut encoded_reports = Compact(count).encode();
        let mut seen = 0;
        let mut block_accounts = 0;
        let _ = scanner
            .scan_members::<(), _>(
                &mut input,
                count,
                &mut Charge::default(),
                |position, record, found| {
                    assert_eq!(position, seen);
                    seen += 1;
                    let mut cursor = record;
                    let _ = decode::column(&record_declared, &mut cursor).unwrap();
                    assert_eq!(cursor, [0_u8; 0]);
                    reconstructed.extend_from_slice(record);
                    let mut accounts = Vec::new();
                    for member in found {
                        let range = member.range();
                        assert!(range.start <= range.end && range.end <= record.len());
                        if member.ty() == account_id {
                            assert_eq!(range.len(), 32);
                            accounts.push((
                                account_id,
                                u32::try_from(range.start).unwrap(),
                                u32::try_from(range.end).unwrap(),
                            ));
                            account_matches += 1;
                            block_accounts += 1;
                        } else {
                            assert_eq!(member.ty(), integer_tag);
                            integer_matches += 1;
                        }
                    }
                    (position, &accounts).encode_to(&mut encoded_reports);
                    ControlFlow::Continue(())
                },
            )
            .unwrap();
        assert_eq!(seen, count);
        assert_eq!(input, [0_u8; 0]);
        assert_eq!(reconstructed, bytes);
        assert_eq!(
            (seen, block_accounts, hex::encode(sp_crypto_hashing::blake2_256(&encoded_reports))),
            (expected_records, expected_accounts, digest.to_owned())
        );
        records += seen;
    }
    assert_eq!(records, 488);
    assert_eq!(account_matches, 436);
    assert!(integer_matches > 0);
}
