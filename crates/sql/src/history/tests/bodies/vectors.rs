use crate::history::tests;
use crate::history::tests::closed;
use crate::table;
use arrow::array::{Array as _, AsArray as _};
use arrow::datatypes::{DataType, UInt8Type, UInt32Type};
use parity_scale_codec::{Compact, Decode as _, DecodeAll as _, Encode as _};
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;
use shukuzo_core::schema::alignment::Declaration;
use shukuzo_core::schema::declaration::Tree;
use shukuzo_store::code::declared::{Definition, Held, Kind, Resolved};
use shukuzo_test_utils::vectors::protected;
use sp_runtime::OpaqueExtrinsic;
use sp_runtime::generic::Preamble;
use sp_storage::well_known_keys::CODE;
use std::collections::BTreeMap;
use std::sync::Arc;

#[tokio::test]
async fn kept_events_and_extrinsics_reencode_from_sql() {
    let blob = protected("shapes/finney/runtime.code");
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
            Some(42),
            &[],
        );
        let session = tests::session(&store, 64 << 20).await;
        let context = tests::context(&session);
        let view = store.read_view();
        let mut charge = Charge::default();
        let (state_at, _) = shukuzo_store::code::state(4094);
        let event_resolved = match view
            .declarations(Kind::Storage, "System", "Events", state_at, &mut charge)
            .unwrap()
            .pop()
            .unwrap()
            .1
        {
            Held::Typed { declared: Some((resolved, _)), retained: _ } => resolved,
            other => panic!("unexpected System.Events declaration: {other:?}"),
        };
        let event_decl = Declaration::bound(
            "value",
            event_resolved
                .bind(&event_resolved.storage().root.value, &event_resolved.storage().definitions)
                .unwrap(),
            &mut charge,
        )
        .unwrap();
        let ext_resolved = match view
            .declarations(Kind::Extension, "", "", state_at, &mut charge)
            .unwrap()
            .pop()
            .unwrap()
            .1
        {
            Held::Typed { declared: Some((resolved, _)), retained: _ } => resolved,
            other => panic!("unexpected Extension declaration: {other:?}"),
        };

        let events_key = frame_decode::storage::encode_storage_key_prefix("System", "Events");
        let records = Entry::Main(Entry::of(&events_key).into_owned());
        let (_, source) = tests::table(
            &tests::statement(&session, [records.clone()]),
            records.clone(),
            4094..=4095,
            tests::fields(session.tables(), records, 4094..=4095),
        )
        .unwrap();
        let _ = context.register_table("records", Arc::new(source)).unwrap();
        let batches = context
            .sql("SELECT block, value FROM records WHERE block = 4094")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
        assert_eq!(batches[0].column(0).as_primitive::<UInt32Type>().value(0), 4094);
        let ss58 = shukuzo_core::ss58::Format::bind(42);
        let encoded_events = event_decl
            .native_literal(batches[0].column(1).as_ref(), 0, ss58, &mut charge)
            .unwrap()
            .unwrap();
        assert_eq!(encoded_events, events, "{number} event vector");

        let (_, source) = tests::table(
            &tests::statement(&session, [Entry::Extrinsics]),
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
            let blocks = batch.column_by_name("block").unwrap().as_primitive::<UInt32Type>();
            let indices = batch.column_by_name("index").unwrap().as_primitive::<UInt32Type>();
            let encoded = encode_extrinsics(&ext_resolved, &batch, ss58, &mut charge);
            for (index, encoded) in encoded.into_iter().enumerate() {
                assert_eq!(blocks.value(index), 4094);
                assert_eq!(indices.value(index), actual.len() as u32);
                actual.push(encoded);
            }
        }
        assert_eq!(actual, body, "{number} body");
    }
}

fn encode_extrinsics(
    resolved: &Resolved,
    batch: &arrow::array::RecordBatch,
    ss58: Option<shukuzo_core::ss58::Format>,
    charge: &mut Charge,
) -> Vec<Vec<u8>> {
    let Definition::Extension(envelope) = resolved.definition.as_ref() else {
        panic!("extension definition")
    };
    let address_decl = Declaration::bound(
        "address",
        resolved.bind(&envelope.root.components[0], &envelope.definitions).unwrap(),
        charge,
    )
    .unwrap();
    let signature_decl = Declaration::bound(
        "signature",
        resolved.bind(&envelope.root.components[1], &envelope.definitions).unwrap(),
        charge,
    )
    .unwrap();
    let call_decl = Declaration::bound(
        "call",
        resolved.bind(&Tree::OuterCall, &envelope.definitions).unwrap(),
        charge,
    )
    .unwrap();
    let version_decls: BTreeMap<u8, Declaration> = envelope
        .root
        .versions
        .iter()
        .map(|(version, fields)| {
            let record = Tree::Record(
                fields.iter().map(|(name, ty)| (Some(name.clone()), ty.clone())).collect(),
            );
            let decl = Declaration::bound(
                &version.to_string(),
                resolved.bind(&record, &envelope.definitions).unwrap(),
                charge,
            )
            .unwrap();
            (*version, decl)
        })
        .collect();
    let preambles = batch.column_by_name("preamble").unwrap().as_primitive::<UInt8Type>();
    let addresses = batch.column_by_name("address").unwrap();
    let signatures = batch.column_by_name("signature").unwrap();
    let calls = batch.column_by_name("call").unwrap();
    let extensions = batch.column_by_name("extensions").unwrap();
    let ext_struct = if matches!(extensions.data_type(), DataType::Null) {
        None
    } else {
        let ext = extensions.as_struct();
        Some((ext, ext.column_by_name("tag").unwrap().as_string_view()))
    };
    (0..batch.num_rows())
        .map(|row| {
            let mut header = vec![preambles.value(row)];
            if let Some((ext, tags)) = ext_struct
                && !ext.is_null(row)
            {
                header.push(tags.value(row).parse::<u8>().unwrap());
            }
            let preamble = Preamble::<(), (), ()>::decode(&mut header.as_slice()).unwrap();
            let (signed, version) = match preamble {
                Preamble::Bare(_) => (false, None),
                Preamble::Signed(..) => (true, Some(0)),
                Preamble::General(version, ()) => (false, Some(version)),
            };
            let mut payload = preamble.encode();
            if signed {
                payload.extend(
                    address_decl
                        .native_literal(addresses.as_ref(), row, ss58, charge)
                        .unwrap()
                        .unwrap(),
                );
                payload.extend(
                    signature_decl
                        .native_literal(signatures.as_ref(), row, ss58, charge)
                        .unwrap()
                        .unwrap(),
                );
            }
            if let Some(version) = version
                && let Some((ext, _)) = ext_struct
                && let Some(col) = ext.column_by_name(&version.to_string())
            {
                payload.extend(
                    version_decls[&version]
                        .native_literal(col.as_ref(), row, ss58, charge)
                        .unwrap()
                        .unwrap(),
                );
            }
            payload.extend(
                call_decl.native_literal(calls.as_ref(), row, ss58, charge).unwrap().unwrap(),
            );
            let mut bytes = Compact(u32::try_from(payload.len()).unwrap()).encode();
            bytes.extend(payload);
            bytes
        })
        .collect()
}
