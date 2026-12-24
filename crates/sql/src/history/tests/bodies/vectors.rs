use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{Array as _, AsArray as _};
use arrow::datatypes::UInt32Type;
use parity_scale_codec::DecodeAll as _;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;
use shukuzo_core::schema::alignment::Declaration;
use shukuzo_core::schema::declaration::Tree;
use shukuzo_store::code::declared::{Definition, Held, Kind, References};
use shukuzo_test_utils::vectors;
use sp_runtime::OpaqueExtrinsic;
use sp_storage::well_known_keys;

use crate::history::tests;

#[tokio::test]
async fn kept_events_and_extrinsics_reencode_from_sql() {
    let blob = vectors::protected("shapes/finney/runtime.code");
    let metadata = frame_metadata::RuntimeMetadataPrefixed::decode_all(
        &mut &vectors::protected("shapes/finney/metadata.scale")[..],
    )
    .unwrap();
    let frame_metadata::RuntimeMetadata::V16(native) = &metadata.1 else {
        panic!("kept V16 metadata")
    };
    let key = frame_decode::storage::encode_storage_key_prefix("System", "Events").to_vec();
    let blocks = [8_870_129, 8_870_204, 8_874_603].map(|number| {
        let bytes = vectors::protected(format!("shapes/finney/{number}.json"));
        let vector: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let events =
            hex::decode(vector["events"].as_str().unwrap().trim_start_matches("0x")).unwrap();
        let body: Vec<_> = vector["body"]
            .as_array()
            .unwrap()
            .iter()
            .map(|encoded| hex::decode(encoded.as_str().unwrap().trim_start_matches("0x")).unwrap())
            .collect();
        (number, events, body)
    });
    let state = |events: &[u8]| {
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), blob.clone()),
            (key.clone(), events.to_vec()),
        ])
    };
    let mut states = vec![state(&[0])];
    states.extend(blocks.iter().map(|(_, events, _)| state(events)));
    let extrinsics = |body: &[Vec<u8>]| {
        body.iter().map(|bytes| OpaqueExtrinsic::decode_all(&mut &bytes[..]).unwrap()).collect()
    };
    let [first, second, third] = blocks.each_ref().map(|(_, _, body)| extrinsics(body));
    let (_directory, store, _, _document) = tests::bootstrapped(
        blob.clone(),
        states,
        [Vec::new(), first, second, third],
        &tests::Setup { format: Some(42), snapshots: &[], close: true },
    );
    let mut session = tests::session(&store).await;
    let context = tests::context(&session);
    let view = store.read_view();
    let mut charge = Charge::default();
    let state_at = shukuzo_store::code::state(4094);
    let event_def = match view
        .declarations(Kind::Storage, "System", "Events", state_at, &mut charge)
        .unwrap()
        .pop()
        .unwrap()
        .1
    {
        Held::Typed { declared: Some((definition, _)), retained: _ } => definition,
        other => panic!("unexpected System.Events declaration: {other:?}"),
    };
    let Definition::Storage { entry: event_storage, prefix: _ } = event_def.as_ref() else {
        panic!("storage definition")
    };
    let (_, event_outers) = view
        .outers(
            state_at,
            References::required(&[&event_storage.root.value], &event_storage.definitions),
            &mut charge,
        )
        .unwrap();
    let event_decl = Declaration::bound(
        "value",
        &shukuzo_core::decode::program::declared::Binding {
            tree: &event_storage.root.value,
            definitions: &event_storage.definitions,
            outer: event_outers.each_ref().map(Option::as_ref),
        },
        &mut charge,
    )
    .unwrap();
    let ext_def = match view
        .declarations(Kind::Extension, "", "", state_at, &mut charge)
        .unwrap()
        .pop()
        .unwrap()
        .1
    {
        Held::Typed { declared: Some((definition, _)), retained: _ } => definition,
        other => panic!("unexpected Extension declaration: {other:?}"),
    };

    let events_key = frame_decode::storage::encode_storage_key_prefix("System", "Events");
    let records = Entry::Main(Entry::of(&events_key).into_owned());
    let (_, source) = tests::table(
        &tests::statement(&session),
        records.clone(),
        4094..=4096,
        tests::fields(&session, records, 4094..=4096),
    )
    .unwrap();
    let _ = context.register_table("records", Arc::new(source)).unwrap();
    let ss58 = shukuzo_core::ss58::Format::bind(42);
    for (block, (number, events, body)) in (4094..).zip(&blocks) {
        let batches = context
            .sql(&format!("SELECT block, value FROM records WHERE block = {block}"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
        assert_eq!(batches[0].column(0).as_primitive::<UInt32Type>().value(0), block);
        let encoded_events = event_decl
            .native()
            .native_literal(batches[0].column(1).as_ref(), 0, ss58, &mut charge)
            .unwrap()
            .unwrap();
        assert_eq!(&encoded_events, events, "{number} event vector");

        let items = tests::rows(
            &mut session,
            &format!(
                "SELECT x.*, c.pallet, c.name FROM extrinsics x \
                 JOIN calls c USING (block, extrinsic) \
                 WHERE x.block = {block} AND c.block = {block} AND c.call = 0 ORDER BY x.extrinsic"
            ),
        )
        .await;
        assert_eq!(items.num_rows(), body.len(), "{number} body");
        check_extrinsics(
            (&view, state_at),
            &ext_def,
            &items,
            (block, body),
            native,
            ss58,
            &mut charge,
        );
    }
}

fn check_extrinsics(
    (view, state_at): (&shukuzo_store::ReadView, u32),
    definition: &Definition,
    batch: &arrow::array::RecordBatch,
    (block, body): (u32, &[Vec<u8>]),
    native: &frame_metadata::v16::RuntimeMetadataV16,
    ss58: Option<shukuzo_core::ss58::Format>,
    charge: &mut Charge,
) {
    let Definition::Extension(envelope) = definition else { panic!("extension definition") };
    let (_, addr_outers) = view
        .outers(
            state_at,
            References::required(&[&envelope.root.components[0]], &envelope.definitions),
            charge,
        )
        .unwrap();
    let address_decl = Declaration::bound(
        "address",
        &shukuzo_core::decode::program::declared::Binding {
            tree: &envelope.root.components[0],
            definitions: &envelope.definitions,
            outer: addr_outers.each_ref().map(Option::as_ref),
        },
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
            let (_, ext_outers) = view
                .outers(state_at, References::required(&[&record], &envelope.definitions), charge)
                .unwrap();
            let decl = Declaration::bound(
                &version.to_string(),
                &shukuzo_core::decode::program::declared::Binding {
                    tree: &record,
                    definitions: &envelope.definitions,
                    outer: ext_outers.each_ref().map(Option::as_ref),
                },
                charge,
            )
            .unwrap();
            (*version, decl)
        })
        .collect();
    let addresses = batch.column_by_name("address").unwrap();
    let extensions = batch.column_by_name("extensions").unwrap().as_struct();
    let tags = extensions.column_by_name("tag").unwrap().as_string::<i32>();
    for (row, bytes) in body.iter().enumerate() {
        let decoded = frame_decode::extrinsics::decode_extrinsic(
            &mut bytes.as_slice(),
            native,
            &native.types,
        )
        .unwrap();
        assert_eq!(
            batch.column_by_name("block").unwrap().as_primitive::<UInt32Type>().value(row),
            block
        );
        assert_eq!(
            batch.column_by_name("extrinsic").unwrap().as_primitive::<UInt32Type>().value(row),
            row as u32
        );
        assert_eq!(
            batch.column_by_name("pallet").unwrap().as_string::<i32>().value(row),
            decoded.pallet_name()
        );
        assert_eq!(
            batch.column_by_name("name").unwrap().as_string::<i32>().value(row),
            decoded.call_name()
        );
        if let Some(signature) = decoded.signature_payload() {
            let address = address_decl
                .native()
                .native_literal(addresses.as_ref(), row, ss58, charge)
                .unwrap()
                .unwrap();
            assert_eq!(address, bytes[signature.address_range()]);
        } else {
            assert!(addresses.is_null(row));
        }
        if let Some(payload) = decoded.transaction_extension_payload() {
            let version = payload.version();
            assert_eq!(tags.value(row), version.to_string());
            let field = extensions.column_by_name(&version.to_string()).unwrap();
            let encoded = version_decls[&version]
                .native()
                .native_literal(field.as_ref(), row, ss58, charge)
                .unwrap()
                .unwrap();
            assert_eq!(encoded, bytes[payload.range()]);
        } else {
            assert!(extensions.is_null(row));
        }
    }
}
