use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::AsArray as _;
use arrow::datatypes::{DataType, Field};
use frame_decode::storage::StorageTypeInfo as _;
use frame_metadata::RuntimeMetadata;
use parity_scale_codec::Encode as _;
use serde_json::json;
use shukuzo_core::encode;
use shukuzo_core::merkle::Entry;
use shukuzo_core::schema::{Schema, SelectedStorage};
use shukuzo_store::file::{Kind, Storage};
use shukuzo_store::runtime::Code;
use shukuzo_store::verify;
use shukuzo_test_support::runtime::executor;
use sp_storage::well_known_keys;

use crate::code::{self, written};

#[test]
fn events_are_the_system_changes() {
    let (blob, metadata) = crate::support::finney_metadata();
    let RuntimeMetadata::V16(portable) = &metadata.original().1 else {
        panic!("kept metadata version")
    };
    let key = frame_decode::storage::encode_storage_key_prefix("System", "Events");
    let info = portable.storage_info("System", "Events").unwrap();
    let SelectedStorage { schema, hashers } =
        Schema::try_new(Arc::clone(metadata.original()), &metadata.identity(), &[])
            .unwrap()
            .storage(&info)
            .unwrap();
    assert_eq!(hashers, []);
    let mut field = schema.columns()[0].1.as_ref().clone().with_nullable(true);
    let _ = field.metadata_mut().insert(String::from("modifier"), String::from("Default"));
    let _ = field.metadata_mut().insert(String::from("default"), String::from("0x00"));
    let fields = Arc::new(arrow::datatypes::Schema::new(vec![
        Arc::new(Field::new("block", DataType::UInt32, false)),
        Arc::new(Field::new("hashed", DataType::Boolean, true)),
        Arc::new(field),
    ]));
    // reason: one recorded block shows the receive path; the SQL test
    // `kept_events_and_extrinsics_reencode_from_sql` and core's decode tests re-encode all three.
    {
        let number = 8_870_129;
        let input = shukuzo_test_utils::vectors::protected(format!("shapes/finney/{number}.json"));
        let vector: serde_json::Value = serde_json::from_slice(&input).unwrap();
        let bytes = vector["events"].as_str().unwrap();
        let bytes = hex::decode(bytes).unwrap();
        let before = BTreeMap::from([
            (well_known_keys::CODE.to_vec(), blob.clone()),
            (key.to_vec(), vec![0]),
        ]);
        let states = [
            before.clone(),
            before,
            BTreeMap::from([
                (well_known_keys::CODE.to_vec(), blob.clone()),
                (key.to_vec(), bytes.clone()),
            ]),
        ];
        // reason: bootstrapped at 4093, the store closes the changes from 4094 through the file
        // range's last block, 4095, which writes the events.
        let block = 4095;
        let (_directory, source, headers, mut authority, _document) =
            code::history(&states, block - 2, json!({}));
        let code = code::file(
            &source,
            &Kind::Storage(Storage::Snapshot(Entry::Main(
                Entry::of(well_known_keys::CODE).into_owned(),
            ))),
            block - 2,
        )
        .unwrap();
        let mut merkle =
            vec![(headers[0].clone(), source.state().unwrap().merkle().unwrap().clone())];
        code::advance(&source, &mut authority, &headers[1], &states[0], &states[1]);
        let snapshot = code::file(
            &source,
            &Kind::Storage(Storage::Snapshot(Entry::Main(Entry::of(&key).into_owned()))),
            block - 1,
        )
        .unwrap();
        merkle.push((headers[1].clone(), source.state().unwrap().merkle().unwrap().clone()));
        code::advance(&source, &mut authority, &headers[2], &states[1], &states[2]);
        merkle.push((headers[2].clone(), source.state().unwrap().merkle().unwrap().clone()));
        let proven = verify::merkle_values(
            merkle,
            authority.head().unwrap(),
            crate::budget().charge(0).unwrap(),
        )
        .unwrap();
        let changes = code::file(
            &source,
            &Kind::Storage(Storage::Changes(Entry::Main(Entry::of(&key).into_owned()))),
            block - 1,
        )
        .unwrap();
        let _ = written::storage(&source, &source, &code, &proven).unwrap();
        let _ = written::storage(&source, &source, &snapshot, &proven).unwrap();
        let imported = written::storage(&source, &source, &changes, &proven).unwrap();
        assert_eq!(imported.kind(), &Storage::Changes(Entry::Main(Entry::of(&key).into_owned())));
        assert_eq!(imported.range(), block - 1..=block);
        assert_eq!(
            source.pin(&Kind::Storage(imported.kind().clone()), block - 1).unwrap().file(),
            imported.file()
        );
        let rows = code::typed_batches(&source, &imported).unwrap();
        assert_eq!(rows[0].schema().fields(), fields.fields());
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].num_rows(), 1);
        assert_eq!(
            rows[0].column(0).as_primitive::<arrow::datatypes::UInt32Type>().value(0),
            block
        );
        let encode = encode::rows(&schema, 0, rows[0].column(2).as_ref()).unwrap();
        assert_eq!(encode.row(0).unwrap(), bytes, "{number}");
    }
}

#[test]
fn event_entry_moves_with_runtime_metadata() {
    let old = code::storage_runtime(
        1,
        scale_info::meta_type::<u32>(),
        scale_info::meta_type::<u32>(),
        vec![frame_metadata::v14::StorageHasher::Identity],
        scale_info::meta_type::<Vec<code::EventRecord<u32>>>(),
    );
    let executor = executor();
    let metadata = Code::new(&old, &executor).unwrap().metadata().unwrap();
    let mut declared =
        <frame_metadata::RuntimeMetadataPrefixed as parity_scale_codec::DecodeAll>::decode_all(
            &mut metadata.original().encode().as_slice(),
        )
        .unwrap();
    let RuntimeMetadata::V14(portable) = &mut declared.1 else { unreachable!() };
    let inner = portable
        .types
        .types
        .iter()
        .find(|ty| ty.ty.path.segments.last().is_some_and(|name| name == "Emitted"))
        .unwrap()
        .id;
    portable.pallets[0].name = "Emitted".into();
    portable.pallets[0].event = Some(frame_metadata::v14::PalletEventMetadata { ty: inner.into() });
    let old = code::metadata_code(1, 1, declared);
    let original = Code::new(&old, &executor).unwrap().metadata().unwrap();
    let mut updated =
        <frame_metadata::RuntimeMetadataPrefixed as parity_scale_codec::DecodeAll>::decode_all(
            &mut original.original().encode().as_slice(),
        )
        .unwrap();
    let RuntimeMetadata::V14(portable) = &mut updated.1 else { unreachable!() };
    portable.pallets[0].storage.as_mut().unwrap().prefix = "Moved".into();
    let new = code::metadata_code(2, 1, updated);
    let current = Code::new(&new, &executor).unwrap().metadata().unwrap();
    let old_key = frame_decode::storage::encode_storage_key_prefix("Physical", "Stable");
    let new_key = frame_decode::storage::encode_storage_key_prefix("Moved", "Stable");
    assert_eq!(
        original.resolution().as_ref().unwrap().event().as_ref(),
        Some(&Entry::Main(Entry::of(&old_key).into_owned()))
    );
    assert_eq!(
        current.resolution().as_ref().unwrap().event().as_ref(),
        Some(&Entry::Main(Entry::of(&new_key).into_owned()))
    );
    let states = [
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), old),
            (old_key.to_vec(), code::event(code::Phase::Initialization, 1_u32)),
        ]),
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), new.clone()),
            (old_key.to_vec(), code::event(code::Phase::Finalization, 2_u32)),
        ]),
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), new.clone()),
            (new_key.to_vec(), code::event(code::Phase::ApplyExtrinsic(0), 3_u32)),
        ]),
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), new),
            (new_key.to_vec(), code::event(code::Phase::ApplyExtrinsic(1), 4_u32)),
        ]),
    ];
    // reason: history begins after the bootstrap block, so 4091 bootstraps the state 4092
    // keeps.
    let all: Vec<_> = core::iter::once(states[0].clone()).chain(states.iter().cloned()).collect();
    let (_directory, store, all_headers, mut authority, _document) =
        code::history(&all, 4091, json!({}));
    let headers = &all_headers[1..];
    code::advance(&store, &mut authority, &headers[0], &all[0], &states[0]);
    assert_eq!(code::close(&store).unwrap(), Some(4092..=4092));
    code::advance_through(&store, &mut authority, headers, &states);
    assert_eq!(code::close(&store).unwrap(), Some(4093..=4095));
    for (key, block, identity) in
        [(old_key, 4092, original.identity()), (new_key, 4094, current.identity())]
    {
        let changes = store
            .changes(
                &Kind::Storage(Storage::Changes(Entry::Main(Entry::of(&key).into_owned()))),
                4092,
            )
            .unwrap();
        assert_eq!(code::declaration(&store, block).unwrap().unwrap().identity(), identity);
        let rows = code::native_rows(&changes).unwrap();
        assert_eq!(
            rows.iter().map(|row| row.block).collect::<Vec<_>>(),
            if block == 4092 { vec![4093, 4094] } else { vec![4094, 4095] }
        );
        for row in &rows {
            assert_eq!(
                shukuzo_store::file::storage(row.payload())
                    .unwrap()
                    .map(|value| value.bytes.to_vec()),
                states[(row.block - 4092) as usize].get(key.as_slice()).cloned()
            );
        }
        assert_eq!(
            code::typed_batches(&store, &changes)
                .unwrap()
                .iter()
                .map(arrow::array::RecordBatch::num_rows)
                .sum::<usize>(),
            2
        );
    }
}
