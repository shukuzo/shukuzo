//! Closing recorded Finney values and decoding them through tree declarations.

use std::collections::BTreeMap;

use arrow::array::{Array as _, AsArray as _};
use arrow::datatypes::UInt32Type;
use frame_decode::helpers;
use frame_decode::helpers::scale_decode::visitor::IgnoreVisitor;
use parity_scale_codec::{Compact, Decode as _, DecodeAll as _};
use serde_json::Value;
use shukuzo_core::decode::program::Program;
use shukuzo_core::merkle::{Entry, StorageBytes};
use shukuzo_core::schema::OuterEnum;
use shukuzo_core::schema::alignment::{Declaration, Domain};
use shukuzo_test_utils::vectors;

use crate::code::declared::reader::Point;
use crate::code::declared::{Definition, StorageName};
use crate::file::{Kind, Storage};
use crate::generation::KeyRef;
use crate::pruning::Pruning;
use crate::runtime::Metadata;

#[test]
fn typed_rows_follow_arrow_shape() {
    let number = 8_867_449_u32;
    let bytes = vectors::protected("shapes/finney/metadata.scale");
    assert_eq!(
        hex::encode(sp_crypto_hashing::blake2_256(&bytes)),
        "f606ffa18a8255a267acc5b1c5c5d7dcced8c74d35844fb8814400257a9ba6ae"
    );
    let metadata = Metadata::try_new(&bytes).unwrap();
    let directory = tempfile::tempdir().unwrap();
    let store = crate::testing::open(
        directory.path(),
        crate::chain::tests::finney(&[shukuzo_test_support::spec::finney_genesis()]),
        Some(Pruning::default()),
        crate::sync::testing::observed,
    );
    let recorded: Value =
        serde_json::from_slice(&vectors::protected("shapes/finney/closing.json")).unwrap();
    assert_eq!(recorded["number"], number);
    let threshold = usize::try_from(sp_storage::TRIE_VALUE_NODE_THRESHOLD).unwrap();
    let mut values = BTreeMap::new();
    for row in recorded["values"].as_array().unwrap() {
        let key = hex::decode(row["key"].as_str().unwrap()).unwrap();
        let entry = Entry::Main(Entry::of(&key).into_owned());
        let (pallet, member) = crate::schema::pallets(&metadata.original().1)
            .unwrap()
            .iter()
            .find_map(|pallet| {
                pallet
                    .entries()
                    .find(|(_, declared, _)| *declared == &entry)
                    .map(|(name, _, _)| (pallet.name().to_owned(), name.to_owned()))
            })
            .unwrap();
        assert_eq!(format!("{pallet}.{member}"), row["name"]);
        assert!(
            values
                .insert(
                    entry,
                    (pallet, member, key, hex::decode(row["value"].as_str().unwrap()).unwrap()),
                )
                .is_none()
        );
    }
    assert_eq!(values.len(), 2);
    assert!(values.contains_key(&metadata.resolution().as_ref().unwrap().event().unwrap()));
    crate::close::tests::segment_rows(
        &store,
        values
            .values()
            .map(|(_, _, key, value)| {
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
    let mut point = Point::fresh(&metadata).unwrap();
    let registry = shukuzo_core::schema::registry(&metadata.original().1).unwrap();
    let outer_event_id = metadata.resolution().as_ref().unwrap().outer.events[0];
    for (entry, (pallet, member, key, value)) in values {
        let kind = Kind::Storage(Storage::Changes(entry.clone()));
        let raw = crate::close::tests::written(&store, &kind, number..=number).unwrap().unwrap();
        assert_eq!(
            crate::close::tests::written(&store, &kind, number..=number).unwrap().unwrap(),
            raw
        );
        let rows = crate::close::tests::selected_native(&raw, None).2;
        let versions = crate::tests::versions(&rows);
        assert_eq!(versions.len(), 1);
        assert_eq!(versions[0].key, key);
        assert_eq!(versions[0].block, number);
        assert_eq!(versions[0].value.unwrap().bytes, value);
        let mut charge = shukuzo_core::memory::Charge::default();
        let Entry::Main(shukuzo_core::merkle::Key::Prefix(prefix)) = &entry else {
            panic!("main prefix entry")
        };
        let resolved = point
            .storage(&StorageName { pallet, name: member, prefix: *prefix }, &mut charge)
            .unwrap();
        let Definition::Storage { entry: storage_wire, prefix: _ } = resolved.definition().as_ref()
        else {
            panic!("storage declaration")
        };
        let binding = resolved.bind(&storage_wire.root.value, &storage_wire.definitions).unwrap();
        let decl = Declaration::bound("value", &binding, &mut charge).unwrap();
        let domain = Domain::new_charged(&[decl], &mut charge).unwrap();
        let program = Program::declared(&binding, &domain.selection(), &mut charge).unwrap();
        let (decoder, rest) =
            program.decoder(1, &mut charge).unwrap().append(&value, &mut charge).unwrap();
        assert_eq!(rest, b"");
        let column = decoder.finish(&mut charge).unwrap();
        let actual = column.value();
        assert!(actual.is_valid(0));
        if metadata.resolution().as_ref().unwrap().event().as_ref() != Some(&entry) {
            let keys = Vec::<u8>::decode_all(&mut &value[..]).unwrap();
            assert_eq!(actual.as_binary_view().value(0), keys);
            continue;
        }

        let records = actual.as_list::<i32>().value(0);
        let records = records.as_struct();
        let phase = records.column_by_name("phase").unwrap().as_struct();
        let tag = phase.column_by_name("tag").unwrap().as_string_view();
        let index = phase.column_by_name("ApplyExtrinsic").unwrap().as_primitive::<UInt32Type>();
        let event = records.column_by_name("event").unwrap().as_struct();
        let topics = records.column_by_name("topics").unwrap().as_list::<i32>();
        let outer_events = resolved.outer(OuterEnum::Event).unwrap();
        let mut input = value.as_slice();
        let Compact(count) = Compact::<u32>::decode(&mut input).unwrap();
        assert_eq!(records.len(), count as usize);
        for row in 0..records.len() {
            assert!(records.is_valid(row) && phase.is_valid(row) && tag.is_valid(row));
            let which = u8::decode(&mut input).unwrap();
            let expected_tag = match which {
                0 => "ApplyExtrinsic",
                1 => "Finalization",
                2 => "Initialization",
                other => panic!("unexpected phase tag {other}"),
            };
            assert_eq!(tag.value(row), expected_tag);
            assert_eq!(index.is_valid(row), which == 0);
            if which == 0 {
                assert_eq!(index.value(row), u32::decode(&mut input).unwrap());
            }

            let encoded = input;
            helpers::decode_with_visitor(
                &mut input,
                outer_event_id,
                registry,
                IgnoreVisitor::new(),
            )
            .unwrap();
            let encoded = &encoded[..encoded.len() - input.len()];
            assert_eq!(event.columns().len(), 3);
            assert!(event.is_valid(row) && event.columns().iter().all(|field| field.is_valid(row)));
            let pallet_name = event.column(0).as_string_view().value(row);
            let variant_name = event.column(1).as_string_view().value(row);
            let pallet_arm = outer_events
                .pallets()
                .unwrap()
                .choices()
                .find(|arm| arm.name() == pallet_name)
                .unwrap();
            let inner = outer_events.wrapped(&pallet_arm).unwrap();
            let event_arm = inner.choices().find(|arm| arm.name() == variant_name).unwrap();
            assert_eq!([pallet_arm.index(), event_arm.index()], encoded[..2]);
            assert_eq!(event.column(2).as_binary_view().value(row), encoded);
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
