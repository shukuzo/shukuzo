//! Closing recorded Finney values into typed files.

use std::collections::BTreeMap;

use arrow::array::{Array as _, AsArray as _};
use arrow::datatypes::{UInt8Type, UInt32Type};
use frame_decode::helpers;
use frame_decode::helpers::scale_decode::visitor::IgnoreVisitor;
use parity_scale_codec::{Compact, Decode as _, DecodeAll as _};
use serde_json::Value;
use shukuzo_core::merkle::{Entry, StorageBytes};
use shukuzo_core::schema::OuterEnum;
use shukuzo_test_utils::vectors::protected;
use sp_storage::TRIE_VALUE_NODE_THRESHOLD;

use crate::Store;
use crate::chain::tests::finney;
use crate::close::tests::{segment_rows, written};
use crate::file::{Kind, Storage};
use crate::generation::KeyRef;
use crate::pruning::Pruning;
use crate::runtime::Metadata;

#[test]
fn typed_rows_follow_arrow_shape() {
    let number = 8_867_449_u32;
    let bytes = protected("shapes/finney/metadata.scale");
    assert_eq!(
        hex::encode(sp_crypto_hashing::blake2_256(&bytes)),
        "f606ffa18a8255a267acc5b1c5c5d7dcced8c74d35844fb8814400257a9ba6ae"
    );
    let metadata = Metadata::try_new(&bytes).unwrap();
    let directory = tempfile::tempdir().unwrap();
    let store = Store::open(
        directory.path(),
        finney(&[shukuzo_test_support::spec::finney_genesis()]),
        Some(Pruning::default()),
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            effects: crate::sync::testing::observed,
            budgets: crate::Budgets { cache_bytes: 64 << 20_i32 },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    let facts = store.facts(&metadata).unwrap().unwrap();
    let recorded: Value = serde_json::from_slice(&protected("shapes/finney/closing.json")).unwrap();
    assert_eq!(recorded["number"], number);
    let threshold = usize::try_from(TRIE_VALUE_NODE_THRESHOLD).unwrap();
    let mut values = BTreeMap::new();
    for row in recorded["values"].as_array().unwrap() {
        let key = hex::decode(row["key"].as_str().unwrap()).unwrap();
        let entry = Entry::Main(Entry::of(&key).into_owned());
        let name = facts
            .pallets()
            .iter()
            .find_map(|pallet| {
                pallet
                    .entries()
                    .find(|(_, declared, _)| *declared == &entry)
                    .map(|(name, _, _)| format!("{}.{name}", pallet.name()))
            })
            .unwrap();
        assert_eq!(name, row["name"]);
        assert!(
            values
                .insert(entry, (key, hex::decode(row["value"].as_str().unwrap()).unwrap()))
                .is_none()
        );
    }
    assert_eq!(values.len(), 2);
    assert!(values.contains_key(&metadata.resolution().as_ref().unwrap().event().unwrap()));
    segment_rows(
        &store,
        values
            .values()
            .map(|(key, value)| {
                crate::close::tests::change(
                    KeyRef::Storage { child: None, key },
                    number,
                    Some(StorageBytes { hashed: value.len() >= threshold, bytes: value }),
                )
                .unwrap()
            })
            .collect(),
    )
    .unwrap();
    for (entry, (key, value)) in values {
        let storage = store.storage(&metadata, &entry).unwrap().unwrap();
        let kind = Kind::Storage(Storage::Changes(entry.clone()));
        let raw = written(&store, &kind, number..=number).unwrap().unwrap();
        assert_eq!(written(&store, &kind, number..=number).unwrap().unwrap(), raw);
        let rows = crate::close::tests::selected_native(&raw, None).2;
        let versions = crate::tests::versions(&rows);
        assert_eq!(versions.len(), 1);
        assert_eq!(versions[0].key, key);
        assert_eq!(versions[0].block, number);
        assert_eq!(versions[0].value.unwrap().bytes, value);
        let hashed = value.len() >= threshold;
        let mut charge = shukuzo_core::memory::Charge::default();
        charge.grow(crate::import::batch_bytes(&entry, &versions).unwrap()).unwrap();
        let batch = crate::import::batch(
            &entry,
            &versions,
            crate::import::Keys::Suffix,
            crate::import::Empty::Include,
        )
        .unwrap();
        let mut batches =
            crate::close::changes::storage_batch(batch, &storage, None, None, charge.split(0))
                .unwrap();
        let typed = batches.next().unwrap().unwrap();
        assert!(batches.next().is_none());
        assert_eq!(typed.num_rows(), 1);
        assert_eq!(typed.schema(), storage.fields());
        assert_eq!(
            typed.column_by_name("block").unwrap().as_primitive::<UInt32Type>().iter().next(),
            Some(Some(number))
        );
        assert_eq!(
            typed.column_by_name("hashed").unwrap().as_boolean().iter().next(),
            Some(Some(hashed))
        );
        let actual = typed.column_by_name("value").unwrap();
        assert!(actual.is_valid(0));
        if metadata.resolution().as_ref().unwrap().event().as_ref() != Some(&entry) {
            let keys = Vec::<u8>::decode_all(&mut &value[..]).unwrap();
            assert_eq!(actual.as_binary::<i32>().value(0), keys);
            continue;
        }

        let records = actual.as_list::<i32>().value(0);
        let records = records.as_struct();
        let phase = records.column_by_name("phase").unwrap().as_struct();
        let tag = phase.column(0).as_primitive::<UInt8Type>();
        let variants = phase.column(1).as_struct();
        let applied = variants.column_by_name("ApplyExtrinsic").unwrap().as_struct();
        let index = applied.column(0).as_primitive::<UInt32Type>();
        let event = records.column_by_name("event").unwrap().as_struct();
        let topics = records.column_by_name("topics").unwrap().as_list::<i32>();
        let mut input = value.as_slice();
        let Compact(count) = Compact::<u32>::decode(&mut input).unwrap();
        assert_eq!(records.len(), count as usize);
        for row in 0..records.len() {
            assert!(records.is_valid(row) && phase.is_valid(row) && tag.is_valid(row));
            let which = u8::decode(&mut input).unwrap();
            assert_eq!(tag.value(row), which);
            assert!(variants.is_valid(row));
            assert_eq!(applied.is_valid(row), which == 0);
            assert_eq!(index.is_valid(row), which == 0);
            if which == 0 {
                assert_eq!(index.value(row), u32::decode(&mut input).unwrap());
            }
            for (name, variant) in [("Finalization", 1), ("Initialization", 2)] {
                let unit = variants.column_by_name(name).unwrap().as_boolean();
                assert_eq!(unit.is_valid(row), which == variant);
                if which == variant {
                    assert!(unit.value(row));
                }
            }

            let types = storage.types();
            let encoded = input;
            helpers::decode_with_visitor(
                &mut input,
                types.outer()[1].unwrap(),
                types.registry(),
                IgnoreVisitor::new(),
            )
            .unwrap();
            let encoded = &encoded[..encoded.len() - input.len()];
            assert!(event.is_valid(row) && event.columns().iter().all(|field| field.is_valid(row)));
            let pallet = event.column(0).as_string_view().value(row);
            let name = event.column(1).as_string_view().value(row);
            assert_eq!(
                types.outer_variant(OuterEnum::Event, pallet, name).unwrap().0,
                encoded[..2]
            );
            assert_eq!(event.column(2).as_binary::<i32>().value(row), encoded);
            assert_eq!(event.column(3).as_fixed_size_binary().value(row), metadata.identity());
            assert!(topics.is_valid(row));
            let expected = Vec::<[u8; 32]>::decode(&mut input).unwrap();
            let hashes = topics.value(row);
            assert!(
                hashes
                    .as_fixed_size_binary()
                    .iter()
                    .eq(expected.iter().map(|hash| Some(hash.as_slice())))
            );
        }
        assert_eq!(input, b"");
    }
}
