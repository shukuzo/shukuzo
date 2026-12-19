use core::num::NonZeroU32;
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::AsArray as _;
use arrow::datatypes::UInt32Type;
use datafusion::common::DataFusionError;
use frame_metadata::v15;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use sc_client_api::blockchain::Error;
use shukuzo_core::merkle::StorageBytes;
use shukuzo_store::ErrorKind;
use shukuzo_store::pruning::Pruning;
use shukuzo_test_support::{generated, history, runtime, spec};
use sp_runtime::traits::BlakeTwo256;
use sp_storage::{StateVersion, Storage, well_known_keys};
use sp_trie::{LayoutV1, TrieConfiguration as _};

use crate::call;
use crate::error::SqlError;

/// A block below the recorded first kept block and a block the store never held both refuse a
/// pin as unavailable history, which Flight reports as `NotFound`.
#[tokio::test]
async fn refused_pins_are_unavailable() {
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
    for (source, kind, code) in [
        (
            store.pin_block(genesis.hash()).unwrap_err(),
            ErrorKind::Unavailable,
            tonic::Code::NotFound,
        ),
        (
            store.pin_block(sp_core::H256::repeat_byte(0xAB)).unwrap_err(),
            ErrorKind::Unavailable,
            tonic::Code::NotFound,
        ),
        (Error::Backend("database read failed".into()), ErrorKind::Backend, tonic::Code::Internal),
    ] {
        let variant = core::mem::discriminant(&source);
        let message = source.to_string();
        let refusal = call::pinned(source);
        let DataFusionError::External(error) = &refusal else {
            panic!("pin refusal lost its store error");
        };
        let error = error.downcast_ref::<SqlError>().unwrap();
        assert_eq!(error.kind(), kind);
        let SqlError::PinBlock(source) = error else {
            panic!("pin refusal is not a pin failure: {error:?}");
        };
        assert_eq!(core::mem::discriminant(&**source), variant);
        assert_eq!(source.to_string(), message);
        crate::flight::Server::assert_pin_refusal(Arc::clone(&store), refusal, code).await;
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
    let tables = Arc::new(crate::tables::Tables::new(&view, head));
    let pool: Arc<dyn datafusion::execution::memory_pool::MemoryPool> =
        Arc::new(datafusion::execution::memory_pool::GreedyMemoryPool::new(16 << 20));
    let before = crate::tables::Statement::capture(&tables, &pool);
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
    let error = before.client.pin(vec![3]).unwrap_err().into_error();
    let report = shukuzo_core::error::report(&error);
    assert!(report.contains("no history is kept at block 3"), "{report}");

    let view = store.read_view();
    let tables =
        Arc::new(crate::tables::Tables::new(&view, view.finalized(None).unwrap().unwrap()));
    let after = crate::tables::Statement::capture(&tables, &pool);
    assert_eq!(after.client.open().latest, (3, next.hash()));
    assert!(after.client.open().revision > revision);
    assert_eq!(after.client.pin(vec![3]).unwrap(), [next.hash()]);
}

#[test]
fn timestamp_arguments_keep_null_rows_in_place() {
    let (_directory, store) = crate::history::tests::genesis_store_at(2, 3);
    let head = crate::session::Head::new(store);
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

    let owner = crate::session::Head::new(store);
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
    let head = crate::session::Head::new(store);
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
    let head = crate::session::Head::new(store);
    let session = head.session(None, 64 << 20).unwrap().unwrap();
    let error = session
        .prepare("SELECT \"Ledger\".\"Map\"(1)", Vec::new(), false)
        .await
        .expect_err("quoted two-part function name should be refused by the engine");
    let text = crate::error::wording(&error).to_string();
    assert_eq!(text, "Invalid function '\"Ledger\".\"Map\"'; Possible function 'Ledger.Map'");
}
