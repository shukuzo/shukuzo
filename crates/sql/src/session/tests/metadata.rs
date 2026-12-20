use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::AsArray as _;
use datafusion::prelude::SessionContext;
use frame_metadata::v14;
use futures::TryStreamExt as _;
use parity_scale_codec::Encode as _;
use serde_json::json;
use shukuzo_store::Store;
use sp_storage::well_known_keys;

use crate::history::tests::{self, runtimes};

fn at_block(store: &Arc<Store>, head: u32) -> SessionContext {
    let context = SessionContext::new();
    let view = store.read_view();
    let at = view.finalized(Some(&sp_runtime::generic::BlockId::Number(head))).unwrap().unwrap();
    let provider = crate::metadata::Table::Metadata {
        client: crate::boundary::tests::connect(view, &at).unwrap(),
        name: datafusion::common::TableReference::bare("metadata"),
    };
    let _ = context.register_table("metadata", Arc::new(provider)).unwrap();
    context
}

#[derive(parity_scale_codec::Encode, scale_info::TypeInfo)]
struct Record<T> {
    member: T,
}

type Eight<T> = Record<Record<Record<Record<Record<Record<Record<Record<T>>>>>>>>;

#[tokio::test]
async fn counts_each_named_record_once() {
    let ty = scale_info::meta_type::<Record<Record<Eight<Eight<Eight<Eight<u32>>>>>>>();
    let code = tests::code(vec![tests::tables::pallet("Nested", ty)]);
    let state = BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]);
    let (_directory, store, _, _, _) = runtimes::setup(&[state], json!({}), json!({}), 0);
    let rows = runtimes::collect(&at_block(&store, 0), "SELECT type FROM metadata").await;
    let expected = format!("{}integer{}", "struct(member ".repeat(34), ")".repeat(34));
    assert_eq!(rows.column(0).as_string::<i32>().value(0), expected);
}

#[tokio::test]
async fn filters_before_rendering() {
    let mut first = tests::bodies::metadata(scale_info::meta_type::<[u8; 32]>(), Vec::new());
    first.pallets[0].constants.push(v14::PalletConstantMetadata {
        name: String::from("Initial"),
        ty: first.outer_enums.event_enum_ty,
        value: vec![7, 1],
        docs: Vec::new(),
    });
    let mut second = first.clone();
    let event = second.pallets[0].event.as_ref().unwrap().ty.id;
    let scale_info::TypeDef::Variant(arms) = &mut second.types.types[event as usize].ty.type_def
    else {
        unreachable!()
    };
    arms.variants[1].name = String::from("Renamed");
    second.pallets[0].storage.as_mut().unwrap().entries[0].default.clear();
    let state = |spec, runtime| {
        BTreeMap::from([(
            well_known_keys::CODE.to_vec(),
            shukuzo_test_support::runtime::metadata_code(spec, 1, runtime),
        )])
    };
    let mut third = first.clone();
    third.pallets[0].storage.as_mut().unwrap().entries[0].default.clear();
    let valid = state(1, first.into());
    let states =
        [valid.clone(), state(2, second.into()), state(3, third.into()), valid.clone(), valid];
    let (_directory, store, headers, mut authority, _) =
        runtimes::setup(&states, json!({}), json!({}), 0);
    runtimes::append_remaining(&store, &mut authority, &headers, &states);
    let context = at_block(&store, 2);
    let calls = runtimes::collect(&context, "SELECT value FROM metadata WHERE kind = 'call'").await;
    assert_eq!(calls.num_rows(), 2);
    for predicate in ["first_block <= 1", "last_block = 1"] {
        let sql = format!("SELECT value FROM metadata WHERE kind = 'entry' AND {predicate}");
        let rows = runtimes::collect(&context, &sql).await;
        assert_eq!(rows.column(0).as_string::<i32>().iter().collect::<Vec<_>>(), [Some("[]")]);
    }
    let entries =
        runtimes::collect(&context, "SELECT name FROM metadata WHERE kind = 'entry'").await;
    assert_eq!(entries.num_rows(), 2);
    assert_eq!(
        tests::count(&context, "SELECT count(*) FROM metadata WHERE kind = 'constant'").await,
        2
    );
    let changed = runtimes::collect(
        &context,
        "SELECT value FROM metadata WHERE kind = 'constant' AND first_block = 2",
    )
    .await;
    assert_eq!(changed.num_rows(), 1);
    assert!(changed.column(0).as_string::<i32>().value(0).contains("Renamed"));
    let invalid = context.sql("SELECT value FROM metadata WHERE first_block = 2").await.unwrap();
    let failure = invalid.collect().await.unwrap_err();
    assert!(failure.to_string().contains("Ledger.Events"), "{failure}");

    let context = at_block(&store, 4);
    for (predicate, expected) in [("last_block > 10", 0), ("first_block = 4", 1)] {
        let sql = format!("SELECT value FROM metadata WHERE kind = 'entry' AND {predicate}");
        assert_eq!(runtimes::collect(&context, &sql).await.num_rows(), expected);
    }
}

#[tokio::test]
async fn keeps_one_run_across_unrelated_outer_changes() {
    let mut first = tests::bodies::metadata(scale_info::meta_type::<[u8; 32]>(), Vec::new());
    let call = first.pallets[0].calls.as_ref().unwrap().ty.id;
    let scale_info::TypeDef::Variant(arms) = &mut first.types.types[call as usize].ty.type_def
    else {
        unreachable!()
    };
    arms.variants[1].name = arms.variants[0].name.clone();
    first.pallets[0].constants.push(v14::PalletConstantMetadata {
        name: String::from("Initial"),
        ty: first.outer_enums.call_enum_ty,
        value: vec![7, 3],
        docs: Vec::new(),
    });
    let mut second = first.clone();
    let event = second.pallets[1].event.as_ref().unwrap().ty.id;
    let scale_info::TypeDef::Variant(arms) = &mut second.types.types[event as usize].ty.type_def
    else {
        unreachable!()
    };
    arms.variants[0].name = String::from("Added");
    let before = BTreeMap::from([(
        well_known_keys::CODE.to_vec(),
        shukuzo_test_support::runtime::metadata_code(1, 1, first.into()),
    )]);
    let after = BTreeMap::from([(
        well_known_keys::CODE.to_vec(),
        shukuzo_test_support::runtime::metadata_code(2, 1, second.into()),
    )]);
    let states = [before, after.clone(), after];
    let (_directory, store, headers, mut authority, _) =
        runtimes::setup(&states, json!({}), json!({}), 0);
    runtimes::append_remaining(&store, &mut authority, &headers, &states);
    let declarations = store
        .read_view()
        .declarations(
            shukuzo_store::code::declared::Kind::Storage,
            "Ledger",
            "Events",
            1,
            &mut shukuzo_core::memory::Charge::default(),
        )
        .unwrap();
    assert_eq!(declarations.len(), 1);
    let rows = runtimes::collect(
        &at_block(&store, 2),
        r#"SELECT first_block, last_block, "type", value FROM metadata
           WHERE kind = 'entry' AND pallet = 'Ledger' AND name = 'Events'"#,
    )
    .await;
    assert_eq!(rows.column(0).as_primitive::<arrow::datatypes::UInt32Type>().values(), &[0]);
    assert_eq!(rows.column(1).as_primitive::<arrow::datatypes::UInt32Type>().values(), &[2]);
    let word = rows.column(2).as_string::<i32>().value(0);
    assert!(word.contains("ApplyExtrinsic(integer)"), "{word}");
    assert_eq!(rows.column(3).as_string::<i32>().value(0), "[]");
    let names = runtimes::collect(
        &at_block(&store, 2),
        "SELECT name FROM metadata WHERE kind = 'constant'",
    )
    .await;
    assert_eq!(names.column(0).as_string::<i32>().iter().collect::<Vec<_>>(), [Some("Initial")]);
}

#[tokio::test]
async fn dates_api_changes_from_the_upgrade_block() {
    let state = |spec, method: &str| {
        let mut runtime = tests::bodies::metadata(scale_info::meta_type::<[u8; 32]>(), Vec::new());
        runtime.apis.push(frame_metadata::v15::RuntimeApiMetadata {
            name: String::from("Api"),
            methods: vec![frame_metadata::v15::RuntimeApiMethodMetadata {
                name: String::from(method),
                inputs: Vec::new(),
                output: runtime.ty,
                docs: Vec::new(),
            }],
            docs: Vec::new(),
        });
        BTreeMap::from([(
            well_known_keys::CODE.to_vec(),
            shukuzo_test_support::runtime::metadata_code(spec, 1, runtime.into()),
        )])
    };
    let mut states = vec![state(1, "old"); 4];
    states.extend(core::iter::repeat_n(state(2, "foo"), 2));
    let (_directory, store, headers, mut authority, _) =
        runtimes::setup(&states, json!({}), json!({}), 0);
    runtimes::append_remaining(&store, &mut authority, &headers, &states[..5]);
    let at_upgrade = runtimes::collect(
        &at_block(&store, 4),
        "SELECT first_block, last_block FROM metadata
         WHERE kind = 'api' AND pallet = 'Api' AND name = 'foo'",
    )
    .await;
    runtimes::append(&store, &mut authority, &headers[5], &states[4], &states[5]);
    let after = runtimes::collect(
        &at_block(&store, 5),
        "SELECT name, first_block, last_block FROM metadata
         WHERE kind = 'api' AND pallet = 'Api' ORDER BY first_block",
    )
    .await;
    assert_eq!(at_upgrade.column(0).as_primitive::<arrow::datatypes::UInt32Type>().values(), &[4]);
    assert_eq!(at_upgrade.column(1).as_primitive::<arrow::datatypes::UInt32Type>().values(), &[4]);
    assert_eq!(
        after.column(0).as_string::<i32>().iter().collect::<Vec<_>>(),
        [Some("old"), Some("foo")]
    );
    assert_eq!(after.column(1).as_primitive::<arrow::datatypes::UInt32Type>().values(), &[0, 4]);
    assert_eq!(after.column(2).as_primitive::<arrow::datatypes::UInt32Type>().values(), &[3, 5]);
}

#[tokio::test]
async fn refuses_an_unread_runtime_or_family() {
    let old = runtimes::legacy_code(2);

    let mut states =
        vec![BTreeMap::from([(well_known_keys::CODE.to_vec(), tests::code(Vec::new()))]); 4];
    states.push(BTreeMap::from([(well_known_keys::CODE.to_vec(), old.clone())]));
    let (_directory, store, headers, mut authority, _) =
        runtimes::setup(&states, json!({}), json!({}), 0);
    runtimes::append_remaining(&store, &mut authority, &headers, &states);
    let frame = at_block(&store, 4).sql("SELECT * FROM metadata").await.unwrap();
    let failure = frame.collect().await.unwrap_err();
    let words = crate::error::wording(&failure).to_string();
    assert!(words.contains("metadata version 13"), "{words}");

    let broken = shukuzo_test_support::runtime::pallets_metadata(vec![v14::PalletMetadata {
        name: "Broken",
        storage: None,
        calls: Some(v14::PalletCallMetadata { ty: scale_info::meta_type::<u32>() }),
        event: None,
        constants: Vec::new(),
        error: None,
        index: 7,
    }]);
    for (code, reason) in [
        (old, "metadata version 13"),
        (shukuzo_test_support::runtime::metadata_code(1, 1, broken), "is not an enum"),
    ] {
        let state = BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]);
        let (_directory, store, _, _, _) = runtimes::setup(&[state], json!({}), json!({}), 0);
        let frame = at_block(&store, 0).sql("SELECT * FROM metadata").await.unwrap();
        let failure = frame.collect().await.unwrap_err();
        let words = crate::error::wording(&failure).to_string();
        assert!(words.contains(reason), "{words}");
    }
}

fn large_metadata_code(spec: u32, payload_len: usize, tag: u8) -> Vec<u8> {
    let mut data = shukuzo_test_support::runtime::Segment::default();
    let version = shukuzo_test_support::runtime::version(
        "generated",
        spec,
        1,
        &[("Core", 4), ("Metadata", 2)],
    );
    let selected = tests::bodies::metadata(scale_info::meta_type::<[u8; 32]>(), Vec::new());
    let mut functions = data.exports(&[
        ("Core_version", version.encode()),
        ("Metadata_metadata_versions", vec![15_u32].encode()),
        (
            "Metadata_metadata_at_version",
            Some(frame_metadata::RuntimeMetadataPrefixed::from(selected).encode()).encode(),
        ),
    ]);
    let compact = parity_scale_codec::Compact(u32::try_from(payload_len).unwrap()).encode();
    assert_eq!(compact.len(), 4);
    let prefix_le = u32::from_le_bytes(<[u8; 4]>::try_from(compact).unwrap());
    let base: usize = 65_536;
    let total = 4 + payload_len;
    let extra_pages = (base + total).div_ceil(65_536).saturating_sub(2);
    let packed = (u64::try_from(total).unwrap() << 32) | u64::try_from(base).unwrap();
    functions.push_str(&format!(
        r#"(func (export "Metadata_metadata") (param i32 i32) (result i64)
            (drop (memory.grow (i32.const {extra_pages})))
            (i32.store (i32.const {base}) (i32.const {prefix_le}))
            (i32.store8 (i32.const {tag_at}) (i32.const {tag}))
            (i64.const {packed}))"#,
        tag_at = base + 4,
    ));
    data.module("", &functions)
}

#[tokio::test]
async fn batches_split_at_batch_bytes() {
    let half = crate::table::BATCH_BYTES / 2 + 64;
    let oversized = crate::table::BATCH_BYTES + 64;
    let specs = [(1_u32, half, 11_u8), (2, half, 22), (3, oversized, 33), (4, half, 44)];
    let codes: Vec<_> =
        specs.iter().map(|&(spec, len, tag)| large_metadata_code(spec, len, tag)).collect();
    let states = [
        BTreeMap::from([(well_known_keys::CODE.to_vec(), codes[0].clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), codes[1].clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), codes[2].clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), codes[3].clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), codes[3].clone())]),
    ];
    let (_directory, store, headers, mut authority, _) =
        runtimes::setup(&states, json!({}), json!({}), 0);
    runtimes::append_remaining(&store, &mut authority, &headers, &states);

    let budget = 3 * crate::table::BATCH_BYTES;
    let session = tests::session(&store, budget).await;
    let pool = Arc::clone(&session.state().runtime_env().memory_pool);
    let mut stream = session.stream("SELECT * FROM runtimes", Vec::new()).await.unwrap();
    let mut batch_rows = Vec::new();
    let mut observed = Vec::new();
    while let Some(batch) = stream.try_next().await.unwrap() {
        batch_rows.push(batch.num_rows());
        let versions = batch
            .column_by_name("spec_version")
            .unwrap()
            .as_primitive::<arrow::datatypes::UInt32Type>();
        let metadata = batch.column_by_name("metadata").unwrap().as_binary::<i32>();
        for row in 0..batch.num_rows() {
            let bytes = metadata.value(row);
            observed.push((versions.value(row), bytes.len(), bytes[0]));
        }
    }
    drop(stream);
    assert_eq!(pool.reserved(), 0);
    assert_eq!(batch_rows, [2, 1, 1]);
    assert_eq!(observed, specs);

    let session = tests::session(&store, budget).await;
    let unprojected = session
        .stream("SELECT first_block, spec_version FROM runtimes", Vec::new())
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(unprojected.len(), 1);
    assert_eq!(unprojected[0].num_rows(), specs.len());
}
