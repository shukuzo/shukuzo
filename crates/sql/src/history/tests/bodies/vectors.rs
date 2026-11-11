use crate::history::tests;
use crate::history::tests::closed;
use crate::{history, table};
use arrow::array::{Array, ArrayRef, AsArray as _, StructArray};
use arrow::datatypes::{DataType, UInt8Type, UInt32Type};
use frame_metadata::RuntimeMetadata;
use frame_metadata::v14::StorageEntryType;
use parity_scale_codec::{Compact, Decode as _, DecodeAll as _, Encode as _};
use shukuzo_core::encode;
use shukuzo_core::extrinsic::table::Table;
use shukuzo_core::merkle::Entry;
use shukuzo_core::schema::Schema;
use shukuzo_store::runtime::Code;
use shukuzo_test_utils::vectors::protected;
use sp_runtime::OpaqueExtrinsic;
use sp_runtime::generic::Preamble;
use sp_storage::well_known_keys::CODE;
use std::collections::BTreeMap;
use std::sync::Arc;

#[tokio::test]
async fn kept_events_and_extrinsics_reencode_from_sql() {
    let blob = protected("shapes/finney/runtime.code");
    let metadata = Code::new(&blob, &tests::executor()).unwrap().metadata().unwrap();
    let RuntimeMetadata::V16(portable) = &metadata.original().1 else {
        panic!("kept metadata version")
    };
    let declaration = portable
        .pallets
        .iter()
        .find(|pallet| pallet.name == "System")
        .unwrap()
        .storage
        .as_ref()
        .unwrap()
        .entries
        .iter()
        .find(|entry| entry.name == "Events")
        .unwrap();
    let StorageEntryType::Plain(ty) = declaration.ty else { panic!("event vector declaration") };
    let shukuzo_core::schema::SelectedStorage { schema, hashers, sequence } =
        Schema::new(Arc::clone(metadata.original()), &metadata.identity(), &[])
            .unwrap()
            .storage(&frame_decode::storage::StorageInfo {
                keys: Vec::new().into(),
                value_id: ty.id,
                default_value: None,
                use_old_v9_storage_hashers: false,
            })
            .unwrap();
    assert_eq!(hashers, []);
    assert_eq!(sequence, Some(0));

    let native_record = shukuzo_core::schema::view(&schema.columns()[0].1);
    let DataType::Struct(record_fields) = native_record.data_type() else {
        panic!("EventRecord fields")
    };
    let body_types =
        Table::new(Arc::clone(metadata.original()), &metadata.identity()).unwrap().unwrap();
    let native_body = shukuzo_core::schema::view(body_types.field());
    let DataType::Struct(body_fields) = native_body.data_type() else { panic!("extrinsic fields") };
    let key = frame_decode::storage::encode_storage_key_prefix("System", "Events").to_vec();
    for number in [8_870_129, 8_870_204, 8_874_603] {
        let bytes = protected(format!("shapes/finney/{number}.json"));
        let vector: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let events =
            hex::decode(vector["events"].as_str().unwrap().trim_start_matches("0x")).unwrap();
        let body: Vec<_> = vector["body"]
            .as_array()
            .unwrap()
            .iter()
            .map(|encoded| hex::decode(encoded.as_str().unwrap().trim_start_matches("0x")).unwrap())
            .collect();
        let before = BTreeMap::from([(CODE.to_vec(), blob.clone()), (key.clone(), vec![0])]);
        let state = BTreeMap::from([(CODE.to_vec(), blob.clone()), (key.clone(), events.clone())]);
        let (_directory, store, _, _document) = closed(
            vec![before.clone(), state, before],
            [
                Vec::new(),
                body.iter()
                    .map(|bytes| OpaqueExtrinsic::decode_all(&mut bytes.as_slice()).unwrap())
                    .collect(),
                Vec::new(),
            ],
            None,
            true,
            &[],
            &[],
        );
        let session = tests::session(&store, 64 << 20).await;
        let context = tests::context(&session);
        let records = session.tables().code.as_ref().unwrap().metadata.events().unwrap().clone();
        let (_, source) = history::table(
            &tests::statement(&session),
            records.clone(),
            4094..=4095,
            tests::fields(session.tables(), records, 4094..=4095),
        )
        .unwrap();
        let _ = context.register_table("records", Arc::new(source)).unwrap();
        let mut reconstructed = BTreeMap::new();
        for pallet in portable.pallets.iter().filter(|pallet| pallet.event.is_some()) {
            let batches = context
                .sql(&format!("SELECT block, index, value.phase AS phase, value.event AS event, value.topics AS topics FROM records WHERE index IS NOT NULL AND value.event.pallet = '{}' ORDER BY block, index", pallet.name))
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            for batch in batches {
                let records = StructArray::try_new(
                    record_fields.clone(),
                    record_fields
                        .iter()
                        .map(|field| Arc::clone(batch.column_by_name(field.name()).unwrap()))
                        .collect(),
                    None,
                )
                .unwrap();
                let blocks = batch.column_by_name("block").unwrap().as_primitive::<UInt32Type>();
                let indices = batch.column_by_name("index").unwrap().as_primitive::<UInt32Type>();
                for index in 0..records.len() {
                    assert_eq!(blocks.value(index), 4094);
                    let record = encode::rows(&schema, 0, &records.slice(index, 1))
                        .and_then(|encode| encode.row(0))
                        .unwrap();
                    assert!(reconstructed.insert(indices.value(index), record).is_none());
                }
            }
        }
        assert!(reconstructed.keys().copied().eq(0..reconstructed.len() as u32));
        let count = reconstructed.len();
        let mut actual = Compact(count as u32).encode();
        actual.extend(reconstructed.into_values().flatten());
        assert_eq!(actual, events, "{number} event vector");

        let (_, source) = history::table(
            &tests::statement(&session),
            Entry::Extrinsics,
            4094..=4095,
            tests::fields(session.tables(), Entry::Extrinsics, 4094..=4095),
        )
        .unwrap();
        let _ = context
            .register_table(
                "items",
                Arc::new(table::extrinsics(source.logical_plan().clone()).unwrap()),
            )
            .unwrap();
        let batches = context
            .sql("SELECT * FROM items ORDER BY block, index")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let mut actual = Vec::new();
        for batch in batches {
            let rows = StructArray::try_new(
                body_fields.clone(),
                body_fields
                    .iter()
                    .map(|field| Arc::clone(batch.column_by_name(field.name()).unwrap()))
                    .collect::<Vec<ArrayRef>>(),
                None,
            )
            .unwrap();
            let blocks = batch.column_by_name("block").unwrap().as_primitive::<UInt32Type>();
            let indices = batch.column_by_name("index").unwrap().as_primitive::<UInt32Type>();
            let encoded = encode_extrinsics(&body_types, &rows);
            for (index, encoded) in encoded.into_iter().enumerate() {
                assert_eq!(blocks.value(index), 4094);
                assert_eq!(indices.value(index), actual.len() as u32);
                actual.push(encoded);
            }
        }
        assert_eq!(actual, body, "{number} body");
    }
}

fn encode_extrinsics(table: &Table, rows: &StructArray) -> Vec<Vec<u8>> {
    let preambles = rows.column(0).as_primitive::<UInt8Type>();
    let mut roots: Vec<&dyn Array> = rows.columns()[1..4].iter().map(AsRef::as_ref).collect();
    let mut versions = BTreeMap::new();
    let extension = if matches!(rows.column(4).data_type(), DataType::Null) {
        None
    } else {
        let extension = rows.column(4).as_struct();
        let variants = extension.column(1).as_struct();
        for (field, member) in variants.fields().iter().zip(variants.columns()) {
            let start = roots.len();
            if let DataType::Struct(_) = member.data_type() {
                roots.extend(member.as_struct().columns().iter().map(AsRef::as_ref));
            }
            let _ = versions.insert(field.name().parse::<u8>().unwrap(), start..roots.len());
        }
        Some((extension, extension.column(0).as_primitive::<UInt8Type>()))
    };
    let encoders = roots
        .iter()
        .enumerate()
        .map(|(root, value)| encode::rows(table.types(), root, *value).unwrap())
        .collect::<Vec<_>>();
    (0..rows.len())
        .map(|row| {
            let mut header = vec![preambles.value(row)];
            if let Some((extension, tags)) = extension
                && !extension.is_null(row)
            {
                header.push(tags.value(row));
            }
            let preamble = Preamble::<(), (), ()>::decode(&mut header.as_slice()).unwrap();
            let (signed, version) = match preamble {
                Preamble::Bare(_) => (false, None),
                Preamble::Signed(..) => (true, Some(0)),
                Preamble::General(version, ()) => (false, Some(version)),
            };
            let mut payload = preamble.encode();
            let members = version.into_iter().flat_map(|version| versions[&version].clone());
            for root in [0, 1].into_iter().filter(|_| signed).chain(members).chain([2]) {
                payload.extend(encoders[root].row(row).unwrap());
            }
            let mut bytes = Compact(u32::try_from(payload.len()).unwrap()).encode();
            bytes.extend(payload);
            bytes
        })
        .collect()
}
