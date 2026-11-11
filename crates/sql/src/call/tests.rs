use crate::call::pinned;
use crate::error::SqlError;
use core::num::NonZeroU32;
use datafusion::common::DataFusionError;
use rayon::ThreadPoolBuilder;
use sc_client_api::backend::Backend as _;
use sc_client_api::blockchain::Error;
use shukuzo_core::merkle::StorageBytes;
use shukuzo_store::chain::Request;
use shukuzo_store::pruning::Pruning;
use shukuzo_store::{ErrorKind, Store, Unfinalized};
use shukuzo_test_support::runtime::{empty_metadata, metadata_code};
use shukuzo_test_support::{history, spec};
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_storage::StateVersion;
use sp_storage::well_known_keys::CODE;
use sp_trie::{LayoutV1, TrieConfiguration as _};
use std::collections::BTreeMap;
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
    let store = Store::open(
        directory.path(),
        Request::new(&document, &crate::history::tests::executor(), NonZeroU32::new(32)).unwrap().0,
        Vec::new(),
        Some(Pruning { states: NonZeroU32::new(1), blocks: NonZeroU32::new(1) }),
        shukuzo_store::Resources {
            pools: shukuzo_store::Pools {
                state: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                closing: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                sync: shukuzo_store::sync::testing::observed,
            },
            budgets: shukuzo_store::Budgets {
                cache_bytes: 64 << 20,
                open_files: crate::history::tests::OPEN_FILES,
            },
        },
        None,
        &crate::history::tests::RANDOMNESS,
    )
    .unwrap();
    let mut authority = store.authority_set();
    let first = authority.advance(core::slice::from_ref(&genesis), None).unwrap().unwrap();
    let _ = {
        let _import = store.import_lock().write();
        store.bootstrap(
            top.iter().map(|(key, value)| {
                Ok(shukuzo_store::Row {
                    child: None,
                    key: key.clone(),
                    value: StorageBytes { hashed: value.len() >= 33, bytes: value.clone() },
                })
            }),
            &first,
            None,
        )
    }
    .unwrap();
    let second = authority.advance(core::slice::from_ref(&next), None).unwrap().unwrap();
    let _ = {
        let _import = store.import_lock().write();
        store.commit(
            shukuzo_store::Candidate {
                changes: Unfinalized::new(next, Vec::new(), Vec::new(), StateVersion::V1),
                body: history::empty_body(),
                version: StateVersion::V1,
            },
            &second,
        )
    }
    .unwrap();
    store.record_first_kept_test(second.header().number).unwrap();
    for hash in [genesis.hash(), H256::repeat_byte(0xAB)] {
        let error = store.pin_block(hash).map_err(pinned).unwrap_err();
        assert!(
            matches!(&error, DataFusionError::External(source) if matches!(source.downcast_ref::<SqlError>(), Some(error @ SqlError::PinBlock(_)) if error.kind() == ErrorKind::Unavailable)),
            "{error}"
        );
    }
}

#[test]
fn pin_errors_preserve_unavailable_and_backend_causes() {
    for (source, kind) in [
        (Error::UnknownBlock("discarded state".into()), ErrorKind::Unavailable),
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
