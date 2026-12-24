use core::num::NonZeroU32;
use std::collections::HashMap;
use std::sync::Arc;

use parity_scale_codec::Encode as _;
use sc_chain_spec::{GenericChainSpec, NoExtension};
use sc_client_api::backend::BlockImportOperation as _;
use sc_client_api::{HeaderBackend as _, ProofProvider as _};
use sc_service::BuildGenesisBlock as _;
use shukuzo_core::block::Block;
use shukuzo_node::cli::Chain;
use shukuzo_node::service;
use shukuzo_store::BlockImportOperation;
use shukuzo_test_support::{generated, history};
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::{Backend as _, InMemoryBackend};
use sp_storage::{ChildInfo, StateVersion, well_known_keys};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn child_storage_starts_through_the_sdk_client() {
    let directory = shukuzo_test_utils::directory::scratch();
    let child = ChildInfo::new_default(b"light");
    let empty = ChildInfo::new_default(b"empty");
    let key = b"key".to_vec();
    let value = b"value".to_vec();
    let sdk = InMemoryBackend::<BlakeTwo256>::from((
        generated::storage(
            [(well_known_keys::CODE.to_vec(), generated::code())],
            [(child.clone(), vec![(key.clone(), value.clone())]), (empty.clone(), Vec::new())],
        ),
        StateVersion::V1,
    ));
    let genesis = history::header(0, sp_core::H256::zero(), *sdk.root());
    let mut document: serde_json::Value =
        serde_json::from_slice(&generated::document(&[(genesis.hash(), 0)])).unwrap();
    document["genesis"]["raw"]["childrenDefault"] = serde_json::json!({
        (format!("0x{}", hex::encode(child.storage_key()))): {
            (format!("0x{}", hex::encode(&key))): format!("0x{}", hex::encode(&value))
        },
        (format!("0x{}", hex::encode(empty.storage_key()))): {}
    });
    let document = serde_json::to_vec(&document).unwrap();
    let (store, partial) = crate::setup::full(directory.path(), &document);
    assert_eq!(store.chain().genesis(), &genesis);
    let hash = genesis.hash();
    assert_eq!(partial.parts.client.info().finalized_hash, hash);
    let state = partial.parts.client.state_at(hash).unwrap();
    assert_eq!(*state.root(), *sdk.root());
    assert_eq!(state.child_storage(&child, &key).unwrap(), Some(value.clone()));
    for child in [&child, &empty] {
        let root = child.prefixed_storage_key();
        assert_eq!(state.storage(root.as_slice()).unwrap(), sdk.storage(root.as_slice()).unwrap());
    }
    let proof = partial
        .parts
        .client
        .read_child_proof(hash, &child, &mut [key.as_slice()].into_iter())
        .unwrap();
    let expected = sp_state_machine::prove_child_read(sdk, &child, [&key]).unwrap();
    assert_eq!(proof, expected);
    assert_eq!(
        sp_state_machine::read_child_proof_check::<BlakeTwo256, _>(
            genesis.state_root,
            proof,
            &child,
            [&key],
        )
        .unwrap(),
        HashMap::from([(key, Some(value))]),
    );
    drop((state, store));
    crate::setup::close(partial).await;
}

#[tokio::test]
async fn chain_child_roots_match_sdk_genesis_with_wrong_or_absent_supplied_roots() {
    let child = ChildInfo::new_default(b"light");
    let root_key = child.prefixed_storage_key().into_inner();
    for populated in [true, false] {
        let mut document: serde_json::Value =
            serde_json::from_slice(&generated::document(&[(generated::genesis().hash(), 0)]))
                .unwrap();
        document["genesis"]["raw"]["childrenDefault"] = serde_json::json!({
            (format!("0x{}", hex::encode(child.storage_key()))): if populated {
                serde_json::json!({"0x6b6579": "0x76616c7565"})
            } else {
                serde_json::json!({})
            }
        });
        let sdk_spec = GenericChainSpec::<NoExtension>::from_json_bytes(
            serde_json::to_vec(&document).unwrap(),
        )
        .unwrap();
        let sdk_backend = Arc::new(sc_client_db::Backend::<Block>::new_test(32, 0));
        let (sdk, _operation) = sc_service::GenesisBlockBuilder::new(
            &sdk_spec,
            true,
            sdk_backend,
            shukuzo_test_support::runtime::executor(),
        )
        .unwrap()
        .build_genesis_block()
        .unwrap();
        document["shukuzo"]["hardForks"][0]["block"] = serde_json::json!([sdk.header.hash(), 0]);
        let directory = shukuzo_test_utils::directory::scratch();
        for supplied in [None, Some(sp_core::H256::repeat_byte(9))] {
            let mut document = document.clone();
            if let Some(root) = supplied {
                document["genesis"]["raw"]["top"][format!("0x{}", hex::encode(&root_key))] =
                    serde_json::json!(format!("{root:#x}"));
            }
            let document = serde_json::to_vec(&document).unwrap();
            let (config, _) =
                crate::node::configuration(&document, directory.path(), &["--sync=full"], 32);
            let (chain, _) = service::chain(
                &config,
                shukuzo_store::chain::input::Input::read(document.as_slice()).unwrap(),
                None,
                NonZeroU32::new(32),
                None,
            )
            .unwrap();
            assert_eq!(chain.genesis(), &sdk.header);
        }
    }
}

#[test]
fn local_presets_match_sdk_genesis() {
    let executor = shukuzo_test_support::runtime::executor();
    for preset in [Chain::Dev, Chain::Local] {
        let (chain, state) = shukuzo_store::chain::Request::try_from_input(
            preset.document(None).unwrap(),
            &executor,
            None,
            None,
        )
        .unwrap();
        let version = chain.code().version().state_version();
        let sdk = InMemoryBackend::<BlakeTwo256>::from((state.into_storage(), version));
        let block = sc_chain_spec::construct_genesis_block::<Block>(*sdk.root(), version);
        assert_eq!(chain.genesis().state_root, *sdk.root());
        assert_eq!(chain.genesis_hash(), block.header.hash());
    }
}

#[test]
fn genesis_refuses_incorrect_or_orphaned_child_roots() {
    let child = ChildInfo::new_default(b"light");
    for version in [StateVersion::V0, StateVersion::V1] {
        let values = vec![(b"key".to_vec(), vec![7; 64])];
        let child_root = BlakeTwo256::trie_root(values.clone(), version);
        let raw = generated::storage([], [(child.clone(), values)]);
        let expected = InMemoryBackend::<BlakeTwo256>::from((raw.clone(), version));
        let mut operation: BlockImportOperation = Default::default();
        assert_eq!(
            operation.set_genesis_state(raw.clone(), false, version).unwrap(),
            *expected.root(),
        );
        let mut supplied = raw;
        let _ = supplied.top.insert(child.prefixed_storage_key().into_inner(), child_root.encode());
        for commit in [false, true] {
            assert_eq!(
                operation.set_genesis_state(supplied.clone(), commit, version).unwrap(),
                *expected.root(),
            );
        }
        assert_eq!(operation.reset_storage(supplied, version).unwrap(), *expected.root(),);

        let mut empty = generated::storage([], [(child.clone(), Vec::new())]);
        let _ = empty.top.insert(
            child.prefixed_storage_key().into_inner(),
            BlakeTwo256::trie_root(Vec::new(), version).encode(),
        );
        let mut operation: BlockImportOperation = Default::default();
        assert!(matches!(
            operation.set_genesis_state(empty, false, version),
            Err(sp_blockchain::Error::InvalidState)
        ));
        for rows in [vec![(b"key".to_vec(), b"value".to_vec())], Vec::new()] {
            let child_root = BlakeTwo256::trie_root(rows.clone(), version);
            let mut supplied = generated::storage([], [(child.clone(), rows)]);
            let _ = supplied.top.insert(
                child.prefixed_storage_key().into_inner(),
                sp_core::H256::repeat_byte(9).encode(),
            );
            let mut orphaned =
                sp_storage::Storage { children_default: Default::default(), ..supplied.clone() };
            let _ =
                orphaned.top.insert(child.prefixed_storage_key().into_inner(), child_root.encode());
            for storage in [supplied, orphaned] {
                let mut operation: BlockImportOperation = Default::default();
                assert!(matches!(
                    operation.set_genesis_state(storage, false, version),
                    Err(sp_blockchain::Error::InvalidState)
                ));
            }
        }
    }
}
