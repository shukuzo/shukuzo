use core::num::NonZeroU32;
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{Array as _, AsArray as _, RecordBatch};
use arrow::datatypes::UInt32Type;
use arrow_flight::decode::{DecodedPayload, FlightDataDecoder};
use frame_metadata::v15;
use futures::TryStreamExt as _;
use parity_scale_codec::Encode as _;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use shukuzo_core::block::{Block, Header};
use shukuzo_core::merkle::StorageBytes;
use shukuzo_store::Store;
use shukuzo_store::pruning::Pruning;
use shukuzo_test_support::{generated, history, runtime, spec};
use sp_runtime::generic::BlockId;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::{StateVersion, Storage, well_known_keys};
use sp_trie::{LayoutV1, TrieConfiguration as _};

use crate::boundary::{QueryPayload, Terminal};

#[tokio::test]
async fn unavailable_state_reaches_flight() {
    let top = BTreeMap::from([(
        well_known_keys::CODE.to_vec(),
        runtime::metadata_code(1, 1, runtime::empty_metadata()),
    )]);
    let genesis =
        history::header(0, sp_core::H256::zero(), LayoutV1::<BlakeTwo256>::trie_root(&top));
    let next = history::child(&genesis, genesis.state_root);
    let forks = [spec::fork(0, (genesis.hash(), 0)), spec::fork(1, (next.hash(), 1))];
    let document = serde_json::to_vec(&spec::document("generated", top.clone(), &forks)).unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let pruning = Pruning { states: NonZeroU32::new(1), blocks: NonZeroU32::new(1) };
    let chain = shukuzo_store::chain::Request::try_new(
        &document,
        &runtime::executor(),
        NonZeroU32::new(32),
        None,
    )
    .unwrap()
    .0;
    let store = shukuzo_store::testing::open(
        directory.path(),
        chain,
        Some(pruning),
        shukuzo_store::sync::testing::observed,
    );
    let mut authority = store.authority_set();
    let first = authority.advance(core::slice::from_ref(&genesis), None).unwrap().unwrap();
    let rows = top.iter().map(|(key, value)| shukuzo_store::Row {
        child: None,
        key: key.clone(),
        value: StorageBytes { hashed: value.len() >= 33, bytes: value.clone() },
    });
    shukuzo_store::testing::bootstrap(&store, rows, &first);
    let second = authority.advance(core::slice::from_ref(&next), None).unwrap().unwrap();
    shukuzo_store::testing::commit_empty(&store, &second).unwrap();
    store.record_first_kept_test(second.header().number).unwrap();
    let client = crate::boundary::tests::connect(store.read_view(), &second).unwrap();
    for block in [0, 2] {
        let refusal = client.require_state_range(block..=block).unwrap_err().into_error();
        let status = tonic::Status::from(crate::error::wording(&refusal));
        assert_eq!(status.code(), tonic::Code::NotFound, "{status}");
        assert!(
            status.message().contains(&format!("no history is kept at block {block}")),
            "{status}"
        );
    }
}

#[test]
fn call_coverage_stays_at_the_captured_publication_during_import() {
    let top = BTreeMap::from([(
        well_known_keys::CODE.to_vec(),
        runtime::metadata_code(1, 1, runtime::empty_metadata()),
    )]);
    let root = LayoutV1::<BlakeTwo256>::trie_root(&top);
    let headers = history::headers(
        0,
        sp_core::H256::zero(),
        core::iter::repeat_n(
            (root, LayoutV1::<BlakeTwo256>::ordered_trie_root(Vec::<Vec<u8>>::new())),
            3,
        ),
    );
    let (forks, proofs) = generated::finality(&[&headers[1], &headers[2]]);
    let document =
        serde_json::to_vec(&spec::document("call-backfill", top.clone(), &forks)).unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let chain = shukuzo_store::chain::Request::try_new(
        &document,
        &runtime::executor(),
        NonZeroU32::new(32),
        None,
    )
    .unwrap()
    .0;
    let store = shukuzo_store::testing::open(
        directory.path(),
        chain,
        None,
        shukuzo_store::sync::testing::observed,
    );
    let fragments: Vec<_> = headers[1..]
        .iter()
        .zip(proofs)
        .map(|(header, justification)| shukuzo_store::finality::WarpSyncFragment {
            header: header.clone(),
            justification,
        })
        .collect();
    store.warp(&fragments).unwrap();
    let storage = Storage { top, children_default: Default::default() };
    let mut operation = store.begin_operation().unwrap();
    let _ = operation.reset_storage(storage, StateVersion::V1).unwrap();
    operation
        .set_block_data(headers[2].clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();
    let _ = shukuzo_store::testing::record_ancestry(
        &store,
        vec![(headers[1].clone(), Vec::new()), (headers[0].clone(), Vec::new())],
    )
    .unwrap();

    let view = store.read_view();
    let head = view.finalized(None).unwrap().unwrap();
    let at = view.head().unwrap();
    let revision = view.revision();
    assert_eq!(at, (2, headers[2].hash()));
    assert!(!store.have_state_at(headers[0].hash(), 0));
    let before =
        crate::tables::Statement::capture(crate::boundary::tests::connect(view, &head).unwrap());
    assert_eq!(before.client.open().revision, revision);
    let next = history::child(&headers[2], root);
    let mut operation = store.begin_operation().unwrap();
    store.begin_state_operation(&mut operation, headers[2].hash()).unwrap();
    operation.update_storage(Vec::new(), Vec::new()).unwrap();
    operation
        .set_block_data(next.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();
    store.close_all().unwrap();
    assert_eq!(store.head(), Some((3, next.hash())));
    assert!(store.revision() > revision);
    assert!(store.have_state_at(next.hash(), 3));
    assert_eq!(before.client.open().latest, at);
    assert_eq!(before.client.open().revision, revision);
    let error = before.client.require_state_range(3..=3).unwrap_err().into_error();
    let report = shukuzo_core::error::report(&error);
    assert!(report.contains("no history is kept at block 3"), "{report}");

    let view = store.read_view();
    let head = view.finalized(None).unwrap().unwrap();
    let after =
        crate::tables::Statement::capture(crate::boundary::tests::connect(view, &head).unwrap());
    assert_eq!(after.client.open().latest, (3, next.hash()));
    assert!(after.client.open().revision > revision);
    after.client.require_state_range(3..=3).unwrap();
}

#[test]
fn timestamp_arguments_keep_null_rows_in_place() {
    let (_directory, store) = crate::history::tests::genesis_store_at(2, 3);
    let head = crate::session::tests::Head::new(store);
    let session = head.session(None, 64 << 20).unwrap().unwrap();
    let sql = "SELECT Ledger.Map(1, timestamp => CASE WHEN block = 2 THEN NULL ELSE timestamp END)
               FROM blocks WHERE block >= 1 ORDER BY block";
    let mut rows = session.execute(sql, Vec::new()).unwrap();
    let batch = rows.next().unwrap().unwrap();
    assert_eq!(
        batch.column(0).as_primitive::<UInt32Type>().iter().collect::<Vec<_>>(),
        [Some(3), None, Some(7)]
    );
    assert!(rows.next().is_none());
}

#[tokio::test]
async fn unread_post_state_api_reports_its_own_spec_and_interval() {
    let first_meta = v15::RuntimeMetadataV15::new(
        Vec::new(),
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
    );
    let mut second_meta = v15::RuntimeMetadataV15::new(
        Vec::new(),
        v15::ExtrinsicMetadata {
            version: 4,
            address_ty: scale_info::meta_type::<()>(),
            call_ty: scale_info::meta_type::<()>(),
            signature_ty: scale_info::meta_type::<()>(),
            extra_ty: scale_info::meta_type::<()>(),
            signed_extensions: Vec::new(),
        },
        scale_info::meta_type::<()>(),
        vec![v15::RuntimeApiMetadata {
            name: "Foo",
            methods: vec![v15::RuntimeApiMethodMetadata {
                name: "bar",
                inputs: vec![v15::RuntimeApiMethodParamMetadata {
                    name: "key",
                    ty: scale_info::meta_type::<u32>(),
                }],
                output: scale_info::meta_type::<()>(),
                docs: Vec::new(),
            }],
            docs: Vec::new(),
        }],
        v15::OuterEnums {
            call_enum_ty: scale_info::meta_type::<()>(),
            event_enum_ty: scale_info::meta_type::<()>(),
            error_enum_ty: scale_info::meta_type::<()>(),
        },
        v15::CustomMetadata { map: BTreeMap::new() },
    );
    second_meta.apis[0].methods[0].output = u32::MAX.into();
    let code_v1 = runtime::metadata_code(1, 1, first_meta.into());
    let code_v2 = runtime::metadata_code(2, 1, second_meta.into());
    let (_directory, store, _, _) = crate::history::tests::imported(
        vec![
            BTreeMap::from([(well_known_keys::CODE.to_vec(), code_v1)]),
            BTreeMap::from([(well_known_keys::CODE.to_vec(), code_v2.clone())]),
            BTreeMap::from([(well_known_keys::CODE.to_vec(), code_v2)]),
        ],
        [Vec::new(), Vec::new(), Vec::new()],
        None,
        &[],
        false,
    );

    let owner = crate::session::tests::Head::new(store);
    let session = owner.session(None, 64 << 20).unwrap().unwrap();
    let error = session
        .prepare("SELECT Foo.bar(1, block => 4094)", Vec::new(), false)
        .await
        .expect_err("unread post-state API must refuse");
    let text = crate::error::wording(&error).to_string();
    assert!(
        text.contains("spec 2") && text.contains("blocks 4094 to 4095"),
        "post-state unread API must name spec 2 over blocks 4094 to 4095: {text}"
    );
}

#[tokio::test]
async fn a_statement_resolves_only_the_names_it_uses() {
    let (_directory, store) = crate::history::tests::genesis_store(2);
    let head = crate::session::tests::Head::new(store);
    let session = head.session(None, 64 << 20).unwrap().unwrap();
    assert!(!session.state().scalar_functions().contains_key("Ledger.Map"));
    let rows = tokio::task::spawn_blocking(move || {
        session.execute("SELECT 1", Vec::new()).unwrap().collect::<Result<Vec<_>, _>>().unwrap()
    })
    .await
    .unwrap();
    assert_eq!(rows[0].num_rows(), 1);
    let session = head.session(None, 64 << 20).unwrap().unwrap();
    assert!(!session.state().scalar_functions().contains_key("Ledger.Map"));
    let _ = session
        .prepare("EXPLAIN EXPLAIN ANALYZE SELECT Ledger.Map(1)", Vec::new(), false)
        .await
        .unwrap();
}

#[tokio::test]
async fn quoted_declared_function_name_does_not_report_missing_declaration() {
    let (_directory, store) = crate::history::tests::genesis_store(2);
    let head = crate::session::tests::Head::new(store);
    let session = head.session(None, 64 << 20).unwrap().unwrap();
    let error = session
        .prepare("SELECT \"Ledger\".\"Map\"(1)", Vec::new(), false)
        .await
        .expect_err("quoted two-part function name should be refused by the engine");
    let text = crate::error::wording(&error).to_string();
    assert_eq!(text, "Invalid function '\"Ledger\".\"Map\"'; Possible function 'Ledger.Map'");
}

fn series_code(
    spec: u32,
    pallets: Vec<v15::PalletMetadata>,
    inputs: Vec<v15::RuntimeApiMethodParamMetadata>,
    output: scale_info::MetaType,
    call: (Vec<u8>, Vec<u8>),
) -> Vec<u8> {
    let metadata: frame_metadata::RuntimeMetadataPrefixed = v15::RuntimeMetadataV15::new(
        pallets,
        v15::ExtrinsicMetadata {
            version: 4,
            address_ty: scale_info::meta_type::<()>(),
            call_ty: scale_info::meta_type::<()>(),
            signature_ty: scale_info::meta_type::<()>(),
            extra_ty: scale_info::meta_type::<()>(),
            signed_extensions: Vec::new(),
        },
        scale_info::meta_type::<()>(),
        vec![v15::RuntimeApiMetadata {
            name: "Example",
            methods: vec![v15::RuntimeApiMethodMetadata {
                name: "read",
                inputs,
                output,
                docs: Vec::new(),
            }],
            docs: Vec::new(),
        }],
        v15::OuterEnums {
            call_enum_ty: scale_info::meta_type::<()>(),
            event_enum_ty: scale_info::meta_type::<()>(),
            error_enum_ty: scale_info::meta_type::<()>(),
        },
        v15::CustomMetadata { map: BTreeMap::new() },
    )
    .into();
    runtime::checking(
        &[
            (
                "Core_version",
                runtime::version(
                    "generated",
                    spec,
                    1,
                    &[("Core", 4), ("Metadata", 1), ("Example", 1), ("AuraApi", 1)],
                )
                .encode(),
            ),
            ("Metadata_metadata", metadata.encode().encode()),
            ("AuraApi_slot_duration", 1000_u64.encode()),
        ],
        &[("Example_read", call.0, call.1)],
    )
}

/// A store finalized through one block per code of `codes`, each block's state holding only that
/// code.
fn series_store<const N: usize>(
    codes: [Vec<u8>; N],
) -> (shukuzo_test_utils::directory::Scratch, Arc<Store>, Vec<Header>) {
    let states = codes.map(|code| BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]));
    let headers = history::headers(
        0,
        sp_core::H256::zero(),
        states.iter().map(|state| {
            (
                BlakeTwo256::trie_root(state.clone().into_iter().collect(), StateVersion::V1),
                BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V1),
            )
        }),
    );
    let forks: Vec<_> =
        headers.iter().map(|header| spec::fork(0, (header.hash(), header.number))).collect();
    let document =
        serde_json::to_vec(&spec::document("call-series", states[0].clone(), &forks)).unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let (chain, _) = shukuzo_store::chain::Request::try_new(
        &document,
        &runtime::executor(),
        NonZeroU32::new(32),
        None,
    )
    .unwrap();
    let store = shukuzo_store::testing::open(
        directory.path(),
        chain,
        None,
        shukuzo_store::sync::testing::observed,
    );
    let mut authority = store.authority_set();
    for (header, state) in headers.iter().zip(states) {
        let at = authority.advance(core::slice::from_ref(header), None).unwrap().unwrap();
        if header.number == 0 {
            let rows = state.into_iter().map(|(key, value)| shukuzo_store::Row {
                child: None,
                key,
                value: StorageBytes::hashed(value),
            });
            shukuzo_store::testing::bootstrap(&store, rows, &at);
        } else {
            let main = state.into_iter().map(|(key, value)| (key, Some(value))).collect();
            let header = header.clone();
            let body = history::empty_body();
            shukuzo_store::testing::commit(&store, header, main, Vec::new(), body, &at).unwrap();
        }
    }
    (directory, store, headers)
}

#[derive(parity_scale_codec::Encode, scale_info::TypeInfo)]
struct Before {
    shared: u16,
    earlier: u32,
}

#[derive(parity_scale_codec::Encode, scale_info::TypeInfo)]
struct After {
    added: bool,
    shared: u32,
}

async fn query(
    store: &Arc<Store>,
    at: Option<BlockId<Block>>,
    sql: &str,
) -> Result<RecordBatch, String> {
    let payload = QueryPayload::Sql { sql: sql.to_owned(), parameters: Vec::new() };
    let (frames, terminal) = crate::flight::tests::execute_frames(store, at, payload).await;
    if let Terminal::Refusal { message, code: _ } = terminal {
        return Err(message);
    }
    assert!(matches!(terminal, Terminal::Cost { .. }), "{terminal:?}");
    let mut messages = FlightDataDecoder::new(futures::stream::iter(frames.into_iter().map(Ok)));
    let DecodedPayload::Schema(schema) = messages.try_next().await.unwrap().unwrap().payload else {
        panic!("schema first")
    };
    let mut batches = Vec::new();
    while let Some(data) = messages.try_next().await.unwrap() {
        let DecodedPayload::RecordBatch(batch) = data.payload else { panic!("batch after schema") };
        batches.push(batch);
    }
    Ok(arrow::compute::concat_batches(&schema, &batches).unwrap())
}

async fn call_error(store: &Arc<Store>, sql: &str) -> String {
    query(store, None, sql).await.unwrap_err()
}

fn text(batch: &RecordBatch, column: usize) -> String {
    arrow::util::display::array_value_to_string(batch.column(column), 0).unwrap()
}

#[tokio::test]
async fn call_series_uses_post_state_and_maps_arguments_by_name() {
    let parameter = |name, ty| v15::RuntimeApiMethodParamMetadata { name, ty };
    let first = series_code(
        1,
        Vec::new(),
        vec![
            parameter("block", scale_info::meta_type::<u16>()),
            parameter("flag", scale_info::meta_type::<bool>()),
        ],
        scale_info::meta_type::<Before>(),
        ((8_u16, true).encode(), Before { shared: 10, earlier: 11 }.encode()),
    );
    let second = series_code(
        2,
        Vec::new(),
        vec![
            parameter("flag", scale_info::meta_type::<bool>()),
            parameter("block", scale_info::meta_type::<u32>()),
        ],
        scale_info::meta_type::<After>(),
        ((true, 9_u32).encode(), After { added: true, shared: 70_000 }.encode()),
    );
    let third = series_code(
        3,
        Vec::new(),
        vec![
            parameter("flag", scale_info::meta_type::<bool>()),
            parameter("different", scale_info::meta_type::<u32>()),
        ],
        scale_info::meta_type::<After>(),
        ((true, 9_u32).encode(), vec![1_u8]),
    );
    let (_directory, store, headers) = series_store([first, second, third]);
    let at_one = BlockId::Number(1);
    let rows = query(&store,
            Some(at_one),
            "SELECT block, timestamp, Example.read(true, block + 8, block => block) AS value FROM blocks ORDER BY block",
        )
        .await
        .unwrap();
    let status = crate::flight::tests::status(&rows.schema());
    assert_eq!(status["head"]["number"], 1);
    assert_eq!(status["head"]["hash"], format!("{:x}", headers[1].hash()));
    assert_eq!(status["inputs"][0]["from_block"], 0);
    assert_eq!(status["inputs"][0]["to_block"], 2);
    assert_eq!(rows.num_rows(), 2);
    let times =
        rows.column(1).as_any().downcast_ref::<arrow::array::TimestampMillisecondArray>().unwrap();
    assert!(times.is_null(0));
    assert_eq!(times.value(1), 1000);
    let values = rows.column(2).as_any().downcast_ref::<arrow::array::StructArray>().unwrap();
    assert_eq!(values.column_names(), ["added", "shared", "earlier"]);
    assert_eq!(
        values.column(1).as_any().downcast_ref::<arrow::array::UInt32Array>().unwrap().values(),
        &[10, 70_000]
    );
    assert_eq!(arrow::util::display::array_value_to_string(rows.column(0), 0).unwrap(), "0");
    assert_eq!(arrow::util::display::array_value_to_string(rows.column(0), 1).unwrap(), "1");
    assert!(values.column(0).is_null(0));
    assert!(values.column(2).is_null(1));
    assert_eq!(arrow::util::display::array_value_to_string(values.column(2), 0).unwrap(), "11");

    let row = query(
        &store,
        Some(at_one),
        "SELECT Example.read(true, 8, block => 0)['shared'] AS earlier, \
                    Example.read(true, 9)['shared'] AS current",
    )
    .await
    .unwrap();
    assert_eq!(text(&row, 0), "10");
    assert_eq!(text(&row, 1), "70000");

    let error = call_error(
        &store,
        "SELECT Example.read(true, 9, block => block) FROM blocks WHERE block = 0",
    )
    .await;
    assert!(
        error.contains("block 2") && error.contains("different") && error.contains("spec 3"),
        "{error}"
    );
}

#[tokio::test]
async fn call_series_names_a_changed_result_declaration() {
    let first = series_code(
        1,
        Vec::new(),
        Vec::new(),
        scale_info::meta_type::<u32>(),
        (Vec::new(), 7_u32.encode()),
    );
    let second = series_code(
        2,
        Vec::new(),
        Vec::new(),
        scale_info::meta_type::<bool>(),
        (Vec::new(), true.encode()),
    );
    let (_directory, store, _) = series_store([first, second]);
    let error =
        call_error(&store, "SELECT Example.read(block => block) FROM blocks WHERE block = 0").await;
    assert!(
        error.contains(
            "cannot read runtime API Example.read.value over blocks 0 to 1: at block 1 the \
             declaration changes from UInt32 (spec 1) to Boolean (spec 2). This change is absent \
             from blocks up to 0 and from blocks 1 on."
        ),
        "{error}"
    );
}

#[tokio::test]
async fn unavailable_state_precedes_skipped_and_invalid_arguments() {
    let code = |spec| {
        series_code(
            spec,
            Vec::new(),
            vec![v15::RuntimeApiMethodParamMetadata {
                name: "key",
                ty: scale_info::meta_type::<[u8; 32]>(),
            }],
            scale_info::meta_type::<u32>(),
            (vec![0; 32], 7_u32.encode()),
        )
    };
    let (_directory, store, headers) = series_store([code(1), code(2)]);
    let sql = |value: &str| {
        format!("SELECT Example.read({value}, block => block - 1) FROM blocks WHERE block = 1")
    };
    let invalid = call_error(&store, &sql("X'00'")).await;
    assert!(invalid.contains("block 0 (spec 1)") && invalid.contains("length"), "{invalid}");
    let skipped = query(&store, None, &sql("NULL")).await.unwrap();
    assert_eq!(skipped.num_rows(), 1);
    assert!(skipped.column(0).is_null(0));
    store.record_first_kept_test(1).unwrap();
    assert!(!store.have_state_at(headers[0].hash(), 0));
    for input in ["NULL", "X'00'"] {
        let error = call_error(&store, &sql(input)).await;
        assert!(error.contains("no history is kept at block 0"), "{input}: {error}");
    }
}

#[tokio::test]
async fn a_call_series_starts_at_the_first_held_state() {
    let code = series_code(
        1,
        Vec::new(),
        Vec::new(),
        scale_info::meta_type::<u32>(),
        (Vec::new(), 7_u32.encode()),
    );
    let top = BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]);
    let root = BlakeTwo256::trie_root(top.clone().into_iter().collect(), StateVersion::V1);
    let headers = history::headers(
        0,
        sp_core::H256::zero(),
        core::iter::repeat_n(
            (root, BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V1)),
            3,
        ),
    );
    let (forks, proofs) = generated::finality(&[&headers[1], &headers[2]]);
    let document = serde_json::to_vec(&spec::document("call-gap", top.clone(), &forks)).unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    // Another store can drop while its compiler still has this same code queued.
    let (chain, _) = shukuzo_store::chain::Request::try_new(
        &document,
        &runtime::isolated_executor(),
        NonZeroU32::new(32),
        None,
    )
    .unwrap();
    let store = shukuzo_store::testing::open(
        directory.path(),
        chain,
        None,
        shukuzo_store::sync::testing::observed,
    );
    let fragments: Vec<_> = headers[1..]
        .iter()
        .zip(proofs)
        .map(|(header, justification)| shukuzo_store::finality::WarpSyncFragment {
            header: header.clone(),
            justification,
        })
        .collect();
    store.warp(&fragments).unwrap();
    let target = &headers[2];
    let storage = Storage { top, children_default: Default::default() };
    let mut operation = store.begin_operation().unwrap();
    let _ = operation.reset_storage(storage, StateVersion::V1).unwrap();
    operation
        .set_block_data(target.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();
    let _ = shukuzo_store::testing::record_ancestry(
        &store,
        vec![(headers[1].clone(), Vec::new()), (headers[0].clone(), Vec::new())],
    )
    .unwrap();
    let head_before = store.head();
    let revision_before = store.revision();
    let point = "SELECT Example.read(block => 0)";
    let unavailable = call_error(&store, point).await;
    assert!(unavailable.contains("no history is kept at block 0"), "{unavailable}");

    assert!(!store.have_state_at(headers[0].hash(), 0));
    assert!(!store.have_state_at(headers[1].hash(), 1));
    assert!(store.have_state_at(target.hash(), 2));

    assert_eq!(store.head(), head_before);
    assert_eq!(store.revision(), revision_before);
    let error = call_error(
        &store,
        "SELECT block FROM blocks WHERE block = 1 AND Example.read(block => block) = 0",
    )
    .await;
    assert!(error.contains("no history is kept at block 1"), "{error}");

    let at = store.finalized(None).unwrap().unwrap();
    assert!(!store.read_view().write_ranges(&at).iter().any(|range| range.contains(&2)));
    let row = query(&store, None, "SELECT Example.read(block => 2)").await.unwrap();
    assert_eq!(text(&row, 0), "7");

    let rows = query(
        &store,
        None,
        "SELECT block, Example.read(block => block) FROM blocks \
             WHERE block = 2",
    )
    .await
    .unwrap();
    let status = crate::flight::tests::status(&rows.schema());
    assert_eq!(status["inputs"][0]["from_block"], 2);
    assert_eq!(status["inputs"][0]["to_block"], 3);
    assert_eq!(text(&rows, 0), "2");
    assert_eq!(text(&rows, 1), "7");

    let rows = query(
        &store,
        None,
        "SELECT block, Example.read(block => block) FROM blocks WHERE block > 2",
    )
    .await
    .unwrap();
    assert_eq!(rows.schema().field(1).data_type(), &arrow::datatypes::DataType::UInt32);
    assert_eq!(rows.num_rows(), 0);
    let third = history::child(target, root);
    let mut operation = store.begin_operation().unwrap();
    store.begin_state_operation(&mut operation, target.hash()).unwrap();
    operation.update_storage(Vec::new(), Vec::new()).unwrap();
    operation.set_block_data(third, Some(Vec::new()), None, None, NewBlockState::Final).unwrap();
    store.commit_operation(operation).unwrap();
    let row = query(
        &store,
        None,
        "SELECT a.block, b.block, Example.read(block => a.block), Example.read(block => b.block) \
             FROM blocks a CROSS JOIN blocks b \
             WHERE a.block = 2 AND b.block = 3",
    )
    .await
    .unwrap();
    assert_eq!(text(&row, 0), "2");
    assert_eq!(text(&row, 1), "3");
    assert_eq!(text(&row, 2), "7");
    assert_eq!(text(&row, 3), "7");
}

#[derive(scale_info::TypeInfo)]
#[expect(dead_code, reason = "only the declared error enum shape is read")]
enum ErrorV1 {
    #[codec(index = 9)]
    Denied,
}

#[derive(scale_info::TypeInfo)]
#[expect(dead_code, reason = "only the declared error enum shape is read")]
enum ErrorV2 {
    #[codec(index = 9)]
    Frozen,
}

#[tokio::test]
async fn runtime_call_resolves_module_error_against_post_state() {
    let make_code = |spec: u32, error_ty: scale_info::MetaType| -> Vec<u8> {
        let returned =
            sp_runtime::ModuleError { index: 7, error: [9, 0, 0, 0], message: None }.encode();
        let pallet = v15::PalletMetadata {
            name: "Ledger",
            storage: None,
            calls: None,
            event: None,
            constants: Vec::new(),
            error: Some(v15::PalletErrorMetadata { ty: error_ty }),
            index: 7,
            docs: Vec::new(),
        };
        series_code(
            spec,
            vec![pallet],
            Vec::new(),
            scale_info::meta_type::<sp_runtime::ModuleError>(),
            (Vec::new(), returned),
        )
    };

    let codes = [
        make_code(1, scale_info::meta_type::<ErrorV1>()),
        make_code(2, scale_info::meta_type::<ErrorV2>()),
    ];
    let (_directory, store, _) = series_store(codes);
    let at_upgrade = BlockId::Number(1);
    let rows = query(
        &store,
        Some(at_upgrade),
        "SELECT value.pallet, value.name FROM (SELECT Example.read(block => 1) AS value)",
    )
    .await
    .unwrap();
    assert_eq!(rows.num_rows(), 1);
    let pallet =
        rows.column(0).as_any().downcast_ref::<arrow::array::StringArray>().unwrap().value(0);
    let name =
        rows.column(1).as_any().downcast_ref::<arrow::array::StringArray>().unwrap().value(0);
    assert_eq!((pallet, name), ("Ledger", "Frozen"));
}
