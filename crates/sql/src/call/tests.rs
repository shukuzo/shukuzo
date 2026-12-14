use crate::call::{Function, Pin, Request, pinned};
use crate::error::SqlError;
use core::num::NonZeroU32;
use datafusion::common::DataFusionError;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use sc_client_api::blockchain::Error;
use shukuzo_core::merkle::{Entry, StorageBytes};
use shukuzo_store::ErrorKind;
use shukuzo_store::pruning::Pruning;
use shukuzo_test_support::runtime::{empty_metadata, executor, metadata_code};
use shukuzo_test_support::{generated, history, spec};
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_storage::well_known_keys::CODE;
use sp_storage::{StateVersion, Storage};
use sp_trie::{LayoutV1, TrieConfiguration as _};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// A block below the recorded first kept block and a block the store never held both refuse a
/// pin as unavailable history, which Flight reports as `NotFound`.
#[test]
fn refused_pins_are_unavailable() {
    let top = BTreeMap::from([(CODE.to_vec(), metadata_code(1, 1, empty_metadata()))]);
    let genesis = history::header(0, H256::zero(), LayoutV1::<BlakeTwo256>::trie_root(&top));
    let next = history::child(&genesis, genesis.state_root);
    let forks = [spec::fork(0, (genesis.hash(), 0)), spec::fork(1, (next.hash(), 1))];
    let document = serde_json::to_vec(&spec::document("generated", top.clone(), &forks)).unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let pruning = Pruning { states: NonZeroU32::new(1), blocks: NonZeroU32::new(1) };
    let chain =
        shukuzo_store::chain::Request::new(&document, &executor(), NonZeroU32::new(32), None)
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
    for (source, kind) in [
        (store.pin_block(genesis.hash()).unwrap_err(), ErrorKind::Unavailable),
        (store.pin_block(H256::repeat_byte(0xAB)).unwrap_err(), ErrorKind::Unavailable),
        (Error::Backend("database read failed".into()), ErrorKind::Backend),
    ] {
        let variant = core::mem::discriminant(&source);
        let message = source.to_string();
        let DataFusionError::External(error) = pinned(source) else {
            panic!("pin refusal lost its store error");
        };
        let error = error.downcast_ref::<SqlError>().unwrap();
        assert_eq!(error.kind(), kind);
        let SqlError::PinBlock(source) = error else {
            panic!("pin refusal is not a pin failure: {error:?}");
        };
        assert_eq!(core::mem::discriminant(&**source), variant);
        assert_eq!(source.to_string(), message);
    }
}

#[test]
fn call_coverage_stays_at_the_captured_publication_during_import() {
    let top = BTreeMap::from([(CODE.to_vec(), metadata_code(1, 1, empty_metadata()))]);
    let root = LayoutV1::<BlakeTwo256>::trie_root(&top);
    let headers = history::headers(
        0,
        H256::zero(),
        core::iter::repeat_n(
            (root, LayoutV1::<BlakeTwo256>::ordered_trie_root(Vec::<Vec<u8>>::new())),
            3,
        ),
    );
    let (forks, proofs) = generated::finality(&[&headers[1], &headers[2]]);
    let document =
        serde_json::to_vec(&spec::document("call-backfill", top.clone(), &forks)).unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let chain =
        shukuzo_store::chain::Request::new(&document, &executor(), NonZeroU32::new(32), None)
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
    let at = view.head();
    let revision = view.revision();
    assert_eq!(at, Some((2, headers[2].hash())));
    assert!(!store.have_state_at(headers[0].hash(), 0));
    let tables = Arc::new(crate::tables::Tables::new(&view, head).unwrap());
    let pool: Arc<dyn datafusion::execution::memory_pool::MemoryPool> =
        Arc::new(datafusion::execution::memory_pool::GreedyMemoryPool::new(16 << 20));
    let inputs = [shukuzo_store::import::Requested {
        entries: BTreeSet::from([Entry::Main(Entry::of(CODE).into_owned())]),
        blocks: 2..=2,
    }];
    let before = crate::tables::Statement::capture(&tables, &pool, &inputs);
    assert_eq!(before.view.revision(), revision);
    let request = Request {
        function: Function::Api,
        owner: String::from("Core"),
        name: String::from("version"),
        blocks: 3..=3,
        inputs: Vec::new(),
    };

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
    assert_eq!(before.view.head(), at);
    assert_eq!(before.view.revision(), revision);
    let error =
        Pin::new(&before, &request).err().expect("the old statement cannot use newly held state");
    let report = shukuzo_core::error::report(&error);
    assert!(report.contains("no history is kept at block 3"), "{report}");

    let view = store.read_view();
    let tables = Arc::new(
        crate::tables::Tables::new(&view, view.finalized(None).unwrap().unwrap()).unwrap(),
    );
    let after = crate::tables::Statement::capture(&tables, &pool, &inputs);
    assert_eq!(after.view.head(), Some((3, next.hash())));
    assert!(after.view.revision() > revision);
    let pin = Pin::new(&after, &request).unwrap();
    assert_eq!(pin.hash, next.hash());
}

#[test]
fn unread_post_state_api_reports_its_own_spec_and_interval() {
    use frame_metadata::v15;
    use scale_info::meta_type;

    let first_meta = v15::RuntimeMetadataV15::new(
        Vec::new(),
        v15::ExtrinsicMetadata {
            version: 4,
            address_ty: meta_type::<()>(),
            call_ty: meta_type::<()>(),
            signature_ty: meta_type::<()>(),
            extra_ty: meta_type::<()>(),
            signed_extensions: Vec::new(),
        },
        meta_type::<()>(),
        Vec::new(),
        v15::OuterEnums {
            call_enum_ty: meta_type::<()>(),
            event_enum_ty: meta_type::<()>(),
            error_enum_ty: meta_type::<()>(),
        },
        v15::CustomMetadata { map: BTreeMap::new() },
    );
    let mut second_meta = v15::RuntimeMetadataV15::new(
        Vec::new(),
        v15::ExtrinsicMetadata {
            version: 4,
            address_ty: meta_type::<()>(),
            call_ty: meta_type::<()>(),
            signature_ty: meta_type::<()>(),
            extra_ty: meta_type::<()>(),
            signed_extensions: Vec::new(),
        },
        meta_type::<()>(),
        vec![v15::RuntimeApiMetadata {
            name: "Foo",
            methods: vec![v15::RuntimeApiMethodMetadata {
                name: "bar",
                inputs: Vec::new(),
                output: meta_type::<()>(),
                docs: Vec::new(),
            }],
            docs: Vec::new(),
        }],
        v15::OuterEnums {
            call_enum_ty: meta_type::<()>(),
            event_enum_ty: meta_type::<()>(),
            error_enum_ty: meta_type::<()>(),
        },
        v15::CustomMetadata { map: BTreeMap::new() },
    );
    second_meta.apis[0].methods[0].output = u32::MAX.into();
    let code_v1 = metadata_code(1, 1, first_meta.into());
    let code_v2 = metadata_code(2, 1, second_meta.into());
    let (_directory, store, _, _) = crate::history::tests::imported(
        vec![
            BTreeMap::from([(CODE.to_vec(), code_v1)]),
            BTreeMap::from([(CODE.to_vec(), code_v2.clone())]),
            BTreeMap::from([(CODE.to_vec(), code_v2)]),
        ],
        [Vec::new(), Vec::new(), Vec::new()],
        None,
        &[],
        false,
    );

    let view = store.read_view();
    let request = Request {
        function: Function::Api,
        owner: String::from("Foo"),
        name: String::from("bar"),
        blocks: 4094..=4094,
        inputs: Vec::new(),
    };
    let error = crate::call::declared::compile(
        &view,
        &request,
        4094..=4094,
        &crate::arguments::Columns::default(),
        &mut shukuzo_core::memory::Charge::default(),
    )
    .err()
    .expect("unread post-state API must refuse");
    let text = crate::error::wording(&error).to_string();
    assert!(
        text.contains("spec 2") && text.contains("blocks 4094 to 4095"),
        "post-state unread API must name spec 2 over blocks 4094 to 4095: {text}"
    );
}
