use core::num::NonZeroU32;
use parity_scale_codec::Encode as _;
use sc_chain_spec::{ChainSpec as _, ChainType, GenericChainSpec, NoExtension, Properties};
use sc_client_api::backend::BlockImportOperation as _;
use sc_client_api::{HeaderBackend as _, ProofProvider as _};
use shukuzo_core::block::Block;
use shukuzo_node::service;
use shukuzo_store::BlockImportOperation;
use shukuzo_test_support::{generated, history};
use sp_core::H256;
use sp_core::{Pair as _, crypto::AccountId32, ed25519, sr25519};
use sp_runtime::BuildStorage as _;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::{Backend as _, InMemoryBackend};
use sp_storage::{ChildInfo, StateVersion, well_known_keys::CODE};
use std::collections::HashMap;

/// The Subtensor single-authority genesis patch, applied by the supplied runtime.
const DEVELOPMENT: &str = include_str!("../../../../vectors/development/development.json");

/// A raw local Bittensor chain document whose storage the runtime builds from `patch`.
fn build(runtime: &[u8], patch: serde_json::Value) -> Result<String, String> {
    let properties: Properties = [
        (String::from("tokenSymbol"), serde_json::Value::from("TAO")),
        (String::from("tokenDecimals"), serde_json::Value::from(9_i32)),
        (String::from("ss58Format"), serde_json::Value::from(42_i32)),
    ]
    .into_iter()
    .collect();
    let builder = GenericChainSpec::<NoExtension>::builder(runtime, None)
        .with_name("Bittensor")
        .with_id("bittensor")
        .with_protocol_id("bittensor")
        .with_chain_type(ChainType::Local);
    builder.with_properties(properties).with_genesis_config_patch(patch).build().as_json(true)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn child_storage_starts_through_the_sdk_client() {
    let directory = shukuzo_test_utils::directory::scratch();
    let child = ChildInfo::new_default(b"light");
    let empty = ChildInfo::new_default(b"empty");
    let key = b"key".to_vec();
    let value = b"value".to_vec();
    let sdk = InMemoryBackend::<BlakeTwo256>::from((
        generated::storage(
            [(CODE.to_vec(), generated::code())],
            [(child.clone(), vec![(key.clone(), value.clone())]), (empty.clone(), Vec::new())],
        ),
        StateVersion::V1,
    ));
    let genesis = history::header(0, H256::zero(), *sdk.root());
    let mut document: serde_json::Value =
        serde_json::from_slice(&generated::document(&[(genesis.hash(), 0)])).unwrap();
    document["genesis"]["raw"]["childrenDefault"] = serde_json::json!({
        (format!("0x{}", hex::encode(child.storage_key()))): {
            (format!("0x{}", hex::encode(&key))): format!("0x{}", hex::encode(&value))
        },
        (format!("0x{}", hex::encode(empty.storage_key()))): {}
    });
    let document = serde_json::to_vec(&document).unwrap();
    let (store, partial) = crate::client::start(directory.path(), &document);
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
    let service::Service { task_manager, parts } = partial;
    drop(parts);
    shukuzo_test_support::service::shutdown(task_manager).await;
}

#[test]
fn genesis_child_roots_match_the_supplied_children() {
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
    }
}

#[tokio::test]
async fn chain_child_roots_match_sdk_genesis_with_wrong_or_absent_supplied_roots() {
    use sc_service::BuildGenesisBlock as _;
    use std::sync::Arc;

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
        for supplied in [None, Some(H256::repeat_byte(9))] {
            let mut document = document.clone();
            if let Some(root) = supplied {
                document["genesis"]["raw"]["top"][format!("0x{}", hex::encode(&root_key))] =
                    serde_json::json!(format!("{root:#x}"));
            }
            let document = serde_json::to_vec(&document).unwrap();
            let (config, _) =
                crate::node::configuration(&document, directory.path(), &["--sync=full"], 32);
            let (chain, storage) =
                service::chain(&config, &document, None, NonZeroU32::new(32), None).unwrap();
            assert_eq!(chain.genesis().state_root, sdk.header.state_root);
            assert_eq!(chain.genesis_hash(), sdk.header.hash());
            assert_eq!(chain.genesis(), &sdk.header);
            assert_eq!(storage.top.contains_key(&root_key), populated);
            assert_eq!(storage.children_default[child.storage_key()].data.is_empty(), !populated,);
        }
    }
}

fn development() -> &'static (GenericChainSpec, sp_storage::Storage) {
    static DEVELOPMENT: std::sync::LazyLock<(GenericChainSpec, sp_storage::Storage)> =
        std::sync::LazyLock::new(|| {
            let bytes = zstd::stream::decode_all(
                &include_bytes!("../../../../vectors/development/dev-raw.json.zst")[..],
            )
            .unwrap();
            assert_eq!(bytes.len(), 5_282_781);
            assert_eq!(
                hex::encode(sp_crypto_hashing::sha2_256(&bytes)),
                "1c9d17764b442979d2b8121732e4576e9e1ea38bed73b2804a93c47fecee4f57",
            );
            let document = GenericChainSpec::from_json_bytes(bytes).unwrap();
            let storage = document.build_storage().unwrap();
            (document, storage)
        });
    &DEVELOPMENT
}

fn storage_key(pallet: &[u8], entry: &[u8]) -> Vec<u8> {
    [sp_crypto_hashing::twox_128(pallet), sp_crypto_hashing::twox_128(entry)].concat()
}

#[test]
fn development_genesis_matches_node_subtensor() {
    let (recorded, expected) = development();
    assert_eq!(expected.top.len(), 113);
    assert!(expected.children_default.is_empty());
    assert_eq!(
        hex::encode(sp_crypto_hashing::blake2_256(&expected.top[CODE])),
        "2ac850cd714946f74ae9d57c21eefad35531705b44fc3dc61984a55e1f2632a0",
    );
    let patch: serde_json::Value = serde_json::from_str(DEVELOPMENT).unwrap();
    let raw = build(&expected.top[CODE], patch.clone()).unwrap();
    let (chain, storage) = shukuzo_store::chain::Request::new(
        raw.as_bytes(),
        &shukuzo_test_support::runtime::executor(),
        NonZeroU32::new(32),
        None,
    )
    .unwrap();
    assert_eq!(storage.top, expected.top);
    assert_eq!(storage.children_default, expected.children_default);
    let actual = GenericChainSpec::<NoExtension>::from_json_bytes(raw.into_bytes()).unwrap();
    let sdk_storage = actual.build_storage().unwrap();
    assert_eq!(sdk_storage.top, expected.top);
    assert_eq!(sdk_storage.children_default, expected.children_default);
    assert_eq!(actual.name(), recorded.name());
    assert_eq!(actual.id(), recorded.id());
    assert_eq!(actual.chain_type(), recorded.chain_type());
    assert_eq!(actual.protocol_id(), recorded.protocol_id());
    assert_eq!(actual.properties(), recorded.properties());
    assert_eq!(actual.boot_nodes(), recorded.boot_nodes());

    let executor = sc_executor::WasmExecutor::<shukuzo_executor::HostFunctions>::builder().build();
    let version =
        sc_chain_spec::resolve_state_version_from_wasm::<_, BlakeTwo256>(expected, &executor)
            .unwrap();
    assert_eq!(chain.code().version().state_version(), version);
    let sdk = InMemoryBackend::<BlakeTwo256>::from((expected.clone(), version));
    let block = sc_chain_spec::construct_genesis_block::<Block>(*sdk.root(), version);
    assert_eq!(chain.genesis(), &block.header);
    assert_eq!(chain.genesis_hash(), block.header.hash());

    let funded: Vec<(AccountId32, u64)> =
        serde_json::from_value(patch["balances"]["balances"].clone()).unwrap();
    assert_eq!(funded.len(), 11);
    for ((name, expected), (account, balance)) in [
        ("Alice", 1_000_000_000_000_000),
        ("Bob", 1_000_000_000_000_000),
        ("Charlie", 1_000_000_000_000_000),
        ("Dave", 2_000_000_000_000),
        ("Eve", 2_000_000_000_000),
        ("Ferdie", 2_000_000_000_000),
        ("One", 2_000_000_000_000),
        ("Two", 2_000_000_000_000),
        ("Three", 2_000_000_000_000),
    ]
    .into_iter()
    .zip(&funded)
    {
        let public = sr25519::Pair::from_string(&format!("//{name}"), None).unwrap().public();
        assert_eq!(account, &AccountId32::from(public.0), "{name}");
        assert_eq!(*balance, expected, "{name}");
    }
    for (account, balance) in &funded {
        let account_bytes: &[u8] = account.as_ref();
        let key = [
            storage_key(b"System", b"Account"),
            sp_crypto_hashing::blake2_128(account_bytes).to_vec(),
            account_bytes.to_vec(),
        ]
        .concat();
        let account: (u32, u32, u32, u32, u64, u64, u64, u128) =
            shukuzo_core::scale::decode_all(&storage.top[&key]).unwrap();
        assert_eq!(account.4, *balance);
    }
    let alice = AccountId32::from(sr25519::Pair::from_string("//Alice", None).unwrap().public().0);
    assert_eq!(
        shukuzo_core::scale::decode_all::<AccountId32>(&storage.top[&storage_key(b"Sudo", b"Key")])
            .unwrap(),
        alice,
    );
    let aura: Vec<sp_consensus_aura::sr25519::AuthorityId> =
        shukuzo_core::scale::decode_all(&storage.top[&storage_key(b"Aura", b"Authorities")])
            .unwrap();
    assert_eq!(aura, vec![sr25519::Pair::from_string("//One", None).unwrap().public().into()],);
    let grandpa: sp_consensus_grandpa::AuthorityList =
        shukuzo_core::scale::decode_all(&storage.top[&storage_key(b"Grandpa", b"Authorities")])
            .unwrap();
    assert_eq!(
        grandpa,
        vec![(ed25519::Pair::from_string("//One", None).unwrap().public().into(), 1)],
    );
    assert_eq!(chain.extension().hard_forks()[0].authorities, grandpa);
    assert_eq!(
        shukuzo_core::scale::decode_all::<u64>(
            &storage.top[&storage_key(b"EVMChainId", b"ChainId")]
        )
        .unwrap(),
        42,
    );
}

#[test]
fn development_genesis_refuses_invalid_configuration_or_missing_runtime_api() {
    let (_, storage) = development();
    let mut patch: serde_json::Value = serde_json::from_str(DEVELOPMENT).unwrap();
    patch["balances"]["balances"][0][0] = serde_json::json!("invalid account");
    let _ = build(&storage.top[CODE], patch).unwrap_err();
    let _ = build(&generated::code(), serde_json::json!({})).unwrap_err();
}

#[test]
fn genesis_refuses_incorrect_or_orphaned_child_roots() {
    let child = ChildInfo::new_default(b"light");
    for version in [StateVersion::V0, StateVersion::V1] {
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
            let _ = supplied
                .top
                .insert(child.prefixed_storage_key().into_inner(), H256::repeat_byte(9).encode());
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
