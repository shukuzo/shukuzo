use std::collections::{BTreeMap, BTreeSet};
use std::io::Read as _;

use parity_scale_codec::{DecodeAll as _, Encode as _};
use sc_consensus_grandpa::AuthoritySetHardFork;
use serde_json::{Value, json};
use shukuzo_core::block::Header;
use shukuzo_core::merkle::StorageBytes;
use shukuzo_store::chain::{Request, Spec};
use shukuzo_store::pruning::Pruning;
use shukuzo_store::{ErrorKind, Store, StoreError};
use sp_consensus_grandpa::{AuthorityList, LegacyAuthorityList};
use sp_core::{H256, Pair as _, ed25519};
use sp_runtime::BuildStorage as _;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::{Backend as _, IterArgs};
use sp_storage::{ChildInfo, StateVersion, StorageData, StorageKey};

fn extension() -> Value {
    json!({
        "hardForks": [{
            "setId": 3,
            "block": [H256::repeat_byte(7), 100],
            "authorities": [[ed25519::Public::from_raw([8; 32]), 1]],
            "lastFinalized": null
        }],
    })
}

fn runtime(state_version: u8) -> Vec<u8> {
    shukuzo_test_support::runtime::module(&[(
        "Core_version",
        shukuzo_test_support::runtime::version("generated", 1, state_version, &[("Core", 4)])
            .encode(),
    )])
}

/// The chain `document` declares, under the test executor.
fn new(document: &[u8]) -> Result<(Request, sp_storage::Storage), StoreError> {
    Request::try_new(
        document,
        &shukuzo_test_support::runtime::executor(),
        core::num::NonZeroU32::new(32),
        None,
    )
}

fn document() -> Value {
    json!({"name": "generated", "id": "generated", "bootNodes": [], "genesis": {"raw": {
        "top": {"0x3a636f6465": format!("0x{}", hex::encode(runtime(1)))},
        "childrenDefault": {}
    }}, "shukuzo": extension()})
}

#[test]
fn code_substitutes_are_unambiguous() {
    let bytes = format!("0x{}", hex::encode(runtime(1)));
    for number in ["0x1234", "-1", "4294967296"] {
        let mut input = document();
        input["codeSubstitutes"] = json!({number: bytes});
        assert!(
            matches!(new(&serde_json::to_vec(&input).unwrap()), Err(error) if error.kind() == ErrorKind::Source && matches!(error, StoreError::InvalidCodeSubstitute))
        );
    }
    let mut input = document();
    input["codeSubstitutes"] = json!({"1": bytes, "01": bytes});
    assert!(
        matches!(new(&serde_json::to_vec(&input).unwrap()), Err(error) if error.kind() == ErrorKind::Source && matches!(error, StoreError::DuplicateCodeSubstitute { block: 1 }))
    );
    input["codeSubstitutes"] = json!({"1": bytes, "2": bytes});
    assert!(
        matches!(new(&serde_json::to_vec(&input).unwrap()), Err(error) if error.kind() == ErrorKind::Source && matches!(error, StoreError::DuplicateSpecVersion { version: 1 }))
    );
    input["codeSubstitutes"] = json!({"1": "0x010203"});
    assert_eq!(new(&serde_json::to_vec(&input).unwrap()).unwrap_err().kind(), ErrorKind::Source);
    input["codeSubstitutes"] = json!({"1": "0xgg"});
    assert!(
        matches!(new(&serde_json::to_vec(&input).unwrap()), Err(error) if error.kind() == ErrorKind::Source && matches!(&error, StoreError::ParseChainSpec(source) if source.to_string().contains(" at line ")))
    );
}

#[test]
fn imports_are_chain_bound() {
    let mut stores = Vec::new();
    let mut documents = Vec::new();
    let mut directories = Vec::new();
    let source: Value =
        serde_json::from_slice(&shukuzo_test_utils::vectors::protected("chain/finney/source.json"))
            .unwrap();
    let expected: Value = serde_json::from_slice(&shukuzo_test_utils::vectors::protected(
        "chain/finney/expected.json",
    ))
    .unwrap();
    for variant in 0..2 {
        let mut genesis: Header = serde_json::from_value(expected["genesis"].clone()).unwrap();
        let mut input = source.clone();
        if variant == 1 {
            input["genesis"]["raw"]["top"]["0x666f726569676e"] = json!("0x01");
            let top = input["genesis"]["raw"]["top"]
                .as_object()
                .unwrap()
                .iter()
                .map(|(key, value)| {
                    (
                        hex::decode(key.trim_start_matches("0x")).unwrap(),
                        hex::decode(value.as_str().unwrap().trim_start_matches("0x")).unwrap(),
                    )
                })
                .collect();
            genesis.state_root = BlakeTwo256::trie_root(top, StateVersion::V1);
        }
        input["shukuzo"] = extension();
        input["shukuzo"]["hardForks"] = json!([{
            "setId": 0, "block": [genesis.hash(), 0],
            "authorities": [[ed25519::Public::from_raw([8; 32]), 1]], "lastFinalized": null
        }]);
        let document = serde_json::to_vec(&input).unwrap();
        let (chain, storage) = new(&document).unwrap();
        if variant == 1 {
            assert_eq!(chain.genesis(), &genesis);
            assert_eq!(chain.hash(), BlakeTwo256::hash(&document));
            documents.push(document);
            continue;
        }
        let hashed = |value: &[u8]| {
            chain.code().version().state_version() == StateVersion::V1
                && value.len() >= sp_storage::TRIE_VALUE_NODE_THRESHOLD as usize
        };
        let mut rows = storage
            .top
            .iter()
            .map(|(key, value)| {
                Ok(shukuzo_store::Row {
                    child: None,
                    key: key.clone(),
                    value: StorageBytes { hashed: hashed(value), bytes: value.clone() },
                })
            })
            .collect::<Vec<_>>();
        for child in storage.children_default.values() {
            rows.extend(child.data.iter().map(|(key, value)| {
                Ok(shukuzo_store::Row {
                    child: Some(child.child_info.clone()),
                    key: key.clone(),
                    value: StorageBytes { hashed: hashed(value), bytes: value.clone() },
                })
            }));
        }
        let directory = shukuzo_test_utils::directory::scratch();
        let store = shukuzo_store::testing::open(
            directory.path(),
            chain,
            Some(Pruning::default()),
            shukuzo_store::sync::testing::observed,
        );
        let finalized = store
            .authority_set()
            .advance(core::slice::from_ref(store.chain().genesis()), None)
            .unwrap()
            .unwrap();
        assert_eq!(finalized.header(), &genesis);
        assert_eq!(store.chain().hash(), BlakeTwo256::hash(&document));
        {
            let _import = store.import_lock().write();
            let _ = store.bootstrap(rows.into_iter(), finalized.header(), None).unwrap();
        }
        documents.push(document);
        stores.push(store);
        directories.push(directory);
    }
    assert_eq!(stores.len(), 1);
    drop(stores);
    let open = |document: &[u8]| {
        Store::open(
            directories[0].path(),
            new(document).unwrap().0,
            Some(Pruning::default()),
            shukuzo_store::Resources {
                hasher: shukuzo_store::SeedableRandomState::fixed(),
                effects: shukuzo_store::sync::testing::observed,
                budgets: shukuzo_store::Budgets { cache_bytes: 64 << 20 },
            },
            None,
            &crate::RANDOMNESS,
        )
    };
    drop(open(&documents[0]).unwrap());
    let pending = directories[0].path().join("pending");
    std::fs::create_dir(&pending).unwrap();
    std::fs::write(pending.join("preserve"), b"pending bytes").unwrap();
    let (stored, other) = (new(&documents[0]).unwrap().0, new(&documents[1]).unwrap().0);
    assert_ne!(stored.genesis_hash(), other.genesis_hash());
    assert!(
        matches!(open(&documents[1]), Err(error) if error.kind() == ErrorKind::Request && matches!(error, StoreError::ChainMismatch { genesis } if genesis == stored.genesis_hash()))
    );
    assert_eq!(std::fs::read(pending.join("preserve")).unwrap(), b"pending bytes");
    let mut whitespace = documents[0].clone();
    whitespace.push(b'\n');
    drop(open(&whitespace).unwrap());
    assert!(!pending.exists());

    let db = redb::Database::open(directories[0].path().join("store.redb")).unwrap();
    let write = db.begin_write().unwrap();
    let _ = write
        .open_table(redb::TableDefinition::<u8, &[u8]>::new("chain"))
        .unwrap()
        .remove(0)
        .unwrap();
    write.commit().unwrap();
    drop(db);
    assert!(
        matches!(open(&documents[0]), Err(error) if error.kind() == ErrorKind::Damaged && matches!(error, StoreError::MissingRecord))
    );

    let mut bad = document();
    bad["shukuzo"]["hardForks"] = json!([]);
    assert!(
        matches!(new(&serde_json::to_vec(&bad).unwrap()), Err(error) if error.kind() == ErrorKind::Source && matches!(error, StoreError::InvalidHardForks))
    );
    bad["shukuzo"] = extension();
    bad["shukuzo"]["hardForks"][0]["block"][1] = json!(0);
    assert!(
        matches!(new(&serde_json::to_vec(&bad).unwrap()), Err(error) if error.kind() == ErrorKind::Source && matches!(error, StoreError::GenesisMismatch { found } if found == new(&serde_json::to_vec(&document()).unwrap()).unwrap().0.genesis_hash()))
    );
}

#[test]
fn genesis_matches_sdk() {
    for name in ["finney", "asset-hub"] {
        let expected: Value = serde_json::from_slice(&shukuzo_test_utils::vectors::protected(
            format!("chain/{name}/expected.json"),
        ))
        .unwrap();
        let fork = (7, H256::repeat_byte(7));
        let bad = H256::repeat_byte(9);
        let (bytes, declared) = {
            let mut input: Value = {
                let bytes =
                    shukuzo_test_utils::vectors::protected(format!("chain/{name}/source.json"));
                assert_eq!(
                    hex::encode(sp_crypto_hashing::sha2_256(&bytes)),
                    expected["source_sha256"]
                );
                serde_json::from_slice(&bytes).unwrap()
            };
            // reason: only the asset-hub chain spec carries parachain keys.
            for key in ["relay_chain", "para_id"] {
                let _ = input.as_object_mut().unwrap().remove(key);
            }
            input["shukuzo"] = extension();
            input["forkBlocks"] = json!([fork]);
            input["badBlocks"] = json!([bad]);
            (serde_json::to_vec(&input).unwrap(), genesis_storage(&input))
        };
        let document_hash = BlakeTwo256::hash(&bytes);
        let (chain, storage) = new(&bytes).unwrap();
        {
            let sdk: sc_chain_spec::GenericChainSpec =
                sc_chain_spec::GenericChainSpec::from_json_bytes(bytes).unwrap();
            let native = sdk.build_storage().unwrap();
            assert_eq!(chain.fork_blocks(), &Some(vec![fork]));
            assert_eq!(chain.bad_blocks(), &Some([bad].into()));
            assert_eq!(native.top, storage.top);
            assert_eq!(native.children_default, storage.children_default);
            let substitutes: BTreeMap<u32, Vec<u8>> =
                sc_chain_spec::ChainSpec::code_substitutes(&sdk)
                    .into_iter()
                    .map(|(number, code)| (number.parse().unwrap(), code))
                    .collect();
            let actual: BTreeMap<u32, Vec<u8>> = chain
                .substitutes()
                .values()
                .map(|(number, code)| (*number, code.blob().to_vec()))
                .collect();
            assert_eq!(substitutes, actual);
        }
        let genesis: Header = serde_json::from_value(expected["genesis"].clone()).unwrap();
        assert_eq!(chain.genesis(), &genesis);
        assert_eq!(
            chain.genesis().hash(),
            serde_json::from_value::<H256>(expected["genesis_hash"].clone()).unwrap()
        );
        assert_eq!(chain.hash(), document_hash);
        assert_eq!(chain.code().blob(), storage.top[sp_storage::well_known_keys::CODE]);
        assert_eq!(
            chain.code().hash(),
            sp_crypto_hashing::blake2_256(&storage.top[sp_storage::well_known_keys::CODE])
        );
        assert_bootstrap_rows(&chain, storage, declared);
    }
}

#[test]
fn bootstrap_rows_equal_sdk_pairs() {
    let mut inputs = Vec::new();
    for version in [0, 1] {
        let mut input = document();
        input["genesis"]["raw"]["top"]["0x3a636f6465"] =
            json!(format!("0x{}", hex::encode(runtime(version))));
        let child = ChildInfo::new_default(b"child");
        let empty = ChildInfo::new_default(b"empty");
        for key in [child.prefixed_storage_key(), empty.prefixed_storage_key()] {
            input["genesis"]["raw"]["top"][format!("0x{}", hex::encode(key.as_slice()))] =
                json!(format!("0x{}", hex::encode([0xBB; 32])));
        }
        input["genesis"]["raw"]["childrenDefault"] = json!({
            "0x6368696c64": {"0x": "0x", "0x6b6579": "0x"}, "0x656d707479": {}
        });
        for len in [
            sp_storage::TRIE_VALUE_NODE_THRESHOLD - 1,
            sp_storage::TRIE_VALUE_NODE_THRESHOLD,
            sp_storage::TRIE_VALUE_NODE_THRESHOLD + 1,
        ] {
            let key = format!("0x{}", hex::encode([len as u8]));
            let value = json!(format!("0x{}", hex::encode(vec![len as u8; len as usize])));
            input["genesis"]["raw"]["top"][&key] = value.clone();
            input["genesis"]["raw"]["childrenDefault"]["0x6368696c64"][key] = value;
        }
        inputs.push(input);
    }
    for input in inputs {
        let (chain, storage) = new(&serde_json::to_vec(&input).unwrap()).unwrap();
        assert_bootstrap_rows(&chain, storage, genesis_storage(&input));
    }
}

fn genesis_storage(input: &Value) -> sp_storage::Storage {
    let top: BTreeMap<StorageKey, StorageData> =
        serde_json::from_value(input["genesis"]["raw"]["top"].clone()).unwrap();
    let children: BTreeMap<StorageKey, BTreeMap<StorageKey, StorageData>> =
        serde_json::from_value(input["genesis"]["raw"]["childrenDefault"].clone()).unwrap();
    shukuzo_test_support::generated::storage(
        top.into_iter().map(|(key, value)| (key.0, value.0)),
        children.into_iter().map(|(key, rows)| {
            (ChildInfo::new_default(&key.0), rows.into_iter().map(|(key, value)| (key.0, value.0)))
        }),
    )
}

fn assert_bootstrap_rows(
    chain: &Spec<impl Sized>,
    storage: sp_storage::Storage,
    declared: sp_storage::Storage,
) {
    let version = chain.code().version().state_version();
    let backend = sp_state_machine::new_in_mem::<BlakeTwo256>();
    let (root, nodes) = backend.full_storage_root(
        declared.top.iter().map(|(key, value)| (key.as_slice(), Some(value.as_slice()))),
        declared.children_default.values().map(|child| {
            (
                &child.child_info,
                child.data.iter().map(|(key, value)| (key.as_slice(), Some(value.as_slice()))),
            )
        }),
        version,
    );
    assert_eq!(root, chain.genesis().state_root);
    let backend = backend.update_backend(root, nodes);
    let mut expected = Vec::new();
    for child in core::iter::once(None)
        .chain(declared.children_default.values().map(|child| Some(child.child_info.clone())))
    {
        let mut args = IterArgs::default();
        args.child_info = child.clone();
        for row in backend.pairs(args).unwrap() {
            let (key, value) = row.unwrap();
            let hashed = version == StateVersion::V1
                && value.len() >= sp_storage::TRIE_VALUE_NODE_THRESHOLD as usize;
            expected.push(shukuzo_store::Row {
                child: child.clone(),
                key,
                value: StorageBytes { hashed, bytes: value },
            });
        }
    }
    assert_eq!(
        shukuzo_store::genesis::rows(storage, chain.code().version().state_version())
            .collect::<Vec<_>>(),
        expected
    );
}

#[test]
fn genesis_includes_children_and_runtime_state_version() {
    let mut roots = BTreeSet::new();
    for version in [StateVersion::V0, StateVersion::V1] {
        let code = runtime(version.into());
        let child = ChildInfo::new_default(b"child");
        let rows = vec![(vec![], vec![3; 200]), (b"key".to_vec(), Vec::new())];
        let child_root = BlakeTwo256::trie_root(rows, version);
        let top = BTreeMap::from([
            (sp_storage::well_known_keys::CODE.to_vec(), code.clone()),
            (b"main".to_vec(), vec![2; 100]),
            (child.prefixed_storage_key().to_vec(), child_root.encode()),
        ]);
        let expected = BlakeTwo256::trie_root(top.into_iter().collect(), version);
        let mut input = document();
        input["genesis"]["raw"]["top"] = json!({
            "0x3a636f6465": format!("0x{}", hex::encode(&code)),
            "0x6d61696e": format!("0x{}", hex::encode([2; 100]))
        });
        input["genesis"]["raw"]["childrenDefault"] = json!({"0x6368696c64": {
            "0x": format!("0x{}", hex::encode([3; 200])), "0x6b6579": "0x"
        }});

        let (chain, storage) = new(&serde_json::to_vec(&input).unwrap()).unwrap();
        assert_eq!(chain.genesis().state_root, expected);
        assert_eq!(chain.code().version().state_version(), version);
        assert_eq!(storage.children_default[b"child".as_slice()].child_info, child);
        let _ = roots.insert(expected);
    }
    assert_eq!(roots.len(), 2);
}

#[test]
fn genesis_uses_the_declared_pq_grandpa_api() {
    let scheme = subtensor_pq_consensus::ConsensusSchemeId::MlDsa44;
    let public = scheme.public_from_seed(&[9; 32]).unwrap();
    let authorities: AuthorityList =
        vec![(sp_consensus_grandpa::AuthorityId::new(scheme, public).unwrap(), 1)];
    let version = shukuzo_test_support::runtime::version(
        "generated",
        1,
        1,
        &[("Core", 4), ("PqGrandpaConsensusApi", 3)],
    );
    let wasm = shukuzo_test_support::runtime::module(&[
        ("Core_version", version.encode()),
        ("GrandpaApi_grandpa_authorities", LegacyAuthorityList::new().encode()),
        ("PqGrandpaConsensusApi_pq_grandpa_authorities", authorities.encode()),
    ]);
    let mut input = document();
    let _ = input.as_object_mut().unwrap().remove("shukuzo");
    input["genesis"]["raw"]["top"]["0x3a636f6465"] = json!(format!("0x{}", hex::encode(wasm)));
    let (chain, _) = new(&serde_json::to_vec(&input).unwrap()).unwrap();
    assert_eq!(chain.extension().hard_forks()[0].authorities, authorities);
}

#[test]
fn a_streamed_raw_spec_can_cross_the_old_file_limit() {
    let bytes = serde_json::to_vec(&document()).unwrap();
    let (expected, storage) = new(&bytes).unwrap();
    // Keep the fixture small while crossing the old 256 MiB bound inside the storage map.
    let top = bytes.windows(7).position(|key| key == br#""top":{"#).unwrap() + 7;
    let (head, tail) = bytes.split_at(top);
    let reader = head.chain(std::io::repeat(b' ').take(256 << 20)).chain(tail);
    let input = shukuzo_store::chain::input::Input::read(reader).unwrap();
    let (chain, actual) =
        Request::try_from_input(input, &shukuzo_test_support::runtime::executor(), None, None)
            .unwrap();
    assert_eq!(actual.pairs().top, storage.top);
    assert_eq!(chain.genesis(), expected.genesis());
    assert_ne!(chain.hash(), expected.hash());
}

#[test]
fn extension_identity_is_typed_and_document_identity_is_exact() {
    let input = document();
    let compact = serde_json::to_vec(&input).unwrap();
    let pretty = serde_json::to_vec_pretty(&input).unwrap();

    let from_compact = new(&compact).unwrap().0;
    let from_pretty = new(&pretty).unwrap().0;
    assert_ne!(from_compact.hash(), from_pretty.hash());
    assert_eq!(from_compact.genesis(), from_pretty.genesis());
    assert_eq!(from_compact.extension().hash(), from_pretty.extension().hash());
    let forks: Vec<AuthoritySetHardFork<shukuzo_core::block::Block>> =
        vec![AuthoritySetHardFork::<shukuzo_core::block::Block> {
            set_id: 3,
            block: (H256::repeat_byte(7), 100),
            authorities: vec![(ed25519::Public::from_raw([8; 32]).into(), 1)],
            last_finalized: None,
        }];
    let fields = forks
        .iter()
        .map(|fork| {
            (
                fork.set_id,
                fork.block,
                sp_consensus_grandpa::legacy_authority_list(&fork.authorities),
                fork.last_finalized,
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(from_compact.extension().hash(), BlakeTwo256::hash(&fields.encode()));
    assert_eq!(from_compact.extension().hard_forks().len(), forks.len());
    for (actual, expected) in from_compact.extension().hard_forks().iter().zip(&forks) {
        assert_eq!(
            (actual.set_id, actual.block, &actual.authorities, actual.last_finalized),
            (expected.set_id, expected.block, &expected.authorities, expected.last_finalized)
        );
    }
}

/// An unknown chain-document key refuses naming it rather than loading without its declaration.
#[test]
fn unknown_top_level_key_refuses_naming_it() {
    let mut input = document();
    let declaration = input.as_object_mut().unwrap().remove("shukuzo").unwrap();
    input["unknownField"] = declaration;
    let error = new(&serde_json::to_vec(&input).unwrap()).err().unwrap();
    assert_eq!(error.kind(), ErrorKind::Source, "{error:?}");
    let message = shukuzo_core::error::report(&error);
    assert!(
        message.contains(
            "unknown field `unknownField`, expected one of `name`, `id`, `chainType`, `bootNodes`, \
             `telemetryEndpoints`, `protocolId`, `consensusEngine`, `forkId`, `properties`, \
             `codeSubstitutes`, `genesis`, `shukuzo`, `grandpaWarpSyncCheckpoint`, \
             `forkBlocks`, `badBlocks`"
        ),
        "{message}"
    );
    let mut parachain = document();
    parachain["para_id"] = json!(1000);
    let error = new(&serde_json::to_vec(&parachain).unwrap()).err().unwrap();
    assert_eq!(error.kind(), ErrorKind::Source, "{error:?}");
    assert!(shukuzo_core::error::report(&error).contains("unknown field `para_id`"), "{error:?}");
}

/// The SDK's retired `consensusEngine` key loads as the SDK's loader reads it, as `null` only
/// (`chain_spec.rs:300-303`), and changes nothing.
#[test]
fn retired_consensus_engine_key_loads_as_null_only() {
    let plain = new(&serde_json::to_vec(&document()).unwrap()).unwrap().1;
    let mut retired = document();
    retired["consensusEngine"] = Value::Null;
    let bytes = serde_json::to_vec(&retired).unwrap();
    let _: sc_chain_spec::GenericChainSpec =
        sc_chain_spec::GenericChainSpec::from_json_bytes(bytes.clone()).unwrap();
    let loaded = new(&bytes).unwrap().1;
    assert_eq!(loaded.top, plain.top);
    assert_eq!(loaded.children_default, plain.children_default);
    retired["consensusEngine"] = json!("aura");
    let bytes = serde_json::to_vec(&retired).unwrap();
    let sdk: Result<sc_chain_spec::GenericChainSpec, _> =
        sc_chain_spec::GenericChainSpec::from_json_bytes(bytes.clone());
    assert!(sdk.is_err());
    assert_eq!(new(&bytes).unwrap_err().kind(), ErrorKind::Source);
}

#[test]
fn chain_input_refuses_invalid_boundaries() {
    let input = document();

    // reason: an absent `shukuzo` extension is an SDK chain spec's, which
    // `sdk_chain_spec_starts_at_genesis_set` opens.
    for field in ["name", "id", "bootNodes", "genesis"] {
        let mut malformed = input.clone();
        let _ = malformed.as_object_mut().unwrap().remove(field);
        let error = new(&serde_json::to_vec(&malformed).unwrap()).err().unwrap();
        assert!(
            shukuzo_core::error::report(&error).contains(&format!("missing field `{field}`")),
            "{error:?}"
        );
    }
    {
        let field = "hardForks";
        let mut malformed = input.clone();
        let _ = malformed["shukuzo"].as_object_mut().unwrap().remove(field);
        let error = new(&serde_json::to_vec(&malformed).unwrap()).err().unwrap();
        assert!(
            shukuzo_core::error::report(&error).contains(&format!("missing field `{field}`")),
            "{error:?}"
        );
    }

    let mut retired = input.clone();
    retired["shukuzo"]["counterPairs"] = json!({});
    assert!(
        matches!(new(&serde_json::to_vec(&retired).unwrap()), Err(error) if error.kind() == ErrorKind::Source && matches!(&error, StoreError::ParseChainSpec(source) if source.to_string().contains("unknown field `counterPairs`")))
    );
    let mut aliased = input.clone();
    aliased["shukuzo"]["indexAliases"] = json!([]);
    assert!(
        matches!(new(&serde_json::to_vec(&aliased).unwrap()), Err(error) if error.kind() == ErrorKind::Source && matches!(&error, StoreError::ParseChainSpec(source) if source.to_string().contains("unknown field `indexAliases`")))
    );
    let mut misspelt = input.clone();
    misspelt["shukuzo"]["hardForkz"] = misspelt["shukuzo"]["hardForks"].take();
    let _ = misspelt["shukuzo"].as_object_mut().unwrap().remove("hardForks");
    assert!(
        matches!(new(&serde_json::to_vec(&misspelt).unwrap()), Err(error) if error.kind() == ErrorKind::Source && matches!(&error, StoreError::ParseChainSpec(source) if source.to_string().starts_with("unknown field `hardForkz`, expected `hardForks` or `blocksPerFile`")))
    );

    assert!(
        matches!(new(b"{"), Err(error) if error.kind() == ErrorKind::Source && matches!(&error, StoreError::ParseChainSpec(source) if source.to_string().contains(" at line ")))
    );
    for genesis in [json!({"runtime": {}}), json!({"raw": {}, "runtimeGenesis": {}})] {
        let mut bad = input.clone();
        bad["genesis"] = genesis;
        let error = new(&serde_json::to_vec(&bad).unwrap()).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Source);
        assert!(matches!(error, StoreError::ParseChainSpec(_)), "{error:?}");
    }
    let mut hash_only = input.clone();
    hash_only["genesis"] = json!({"stateRootHash": H256::zero()});
    let error = new(&serde_json::to_vec(&hash_only).unwrap()).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Source);
    assert!(matches!(error, StoreError::UnsupportedGenesis), "{error:?}");
    assert_eq!(
        format!("{error}"),
        "the chain spec provides no genesis storage or runtime configuration"
    );
    {
        // reason: a `Value` keeps one of repeated keys, so the repetition is spelled in the bytes.
        for field in ["badBlocks", "shukuzo"] {
            let bytes = format!(r#"{{"{field}":null,"{field}":null}}"#);
            let error = new(bytes.as_bytes()).unwrap_err();
            assert!(shukuzo_core::error::report(&error).contains("duplicate field"));
        }
        let raw = serde_json::to_string(&input["genesis"]["raw"]).unwrap();
        let mut repeated = input.clone();
        repeated["genesis"] = json!({"raw": "repeated"});
        let bytes = serde_json::to_string(&repeated)
            .unwrap()
            .replace(r#"{"raw":"repeated"}"#, &format!(r#"{{"raw":{raw},"raw":{raw}}}"#));
        assert!(
            matches!(new(bytes.as_bytes()), Err(error) if error.kind() == ErrorKind::Source && matches!(error, StoreError::ParseChainSpec(_)))
        );
    }
    for path in ["shukuzo", "raw"] {
        let mut bad = input.clone();
        if path == "shukuzo" {
            bad[path]["unknown"] = json!(true);
        } else {
            bad["genesis"][path]["unknown"] = json!(true);
        }
        assert!(
            matches!(new(&serde_json::to_vec(&bad).unwrap()), Err(error) if error.kind() == ErrorKind::Source && matches!(&error, StoreError::ParseChainSpec(source) if source.to_string().contains("unknown field `unknown`")))
        );
    }
    let mut bad = input.clone();
    bad["genesis"]["raw"]["top"] = json!({});
    assert!(
        matches!(new(&serde_json::to_vec(&bad).unwrap()), Err(error) if error.kind() == ErrorKind::Source && matches!(error, StoreError::MissingCodeEntry { block: 0 }))
    );
    let mut bad = input.clone();
    bad["genesis"]["raw"]["top"]["0x3a636f6465"] = json!("0x00");
    assert_eq!(new(&serde_json::to_vec(&bad).unwrap()).unwrap_err().kind(), ErrorKind::Source);
    for field in ["blockProfile", "events", "relay"] {
        let mut bad = input.clone();
        bad["shukuzo"][field] = json!(null);
        assert!(
            matches!(new(&serde_json::to_vec(&bad).unwrap()), Err(error) if error.kind() == ErrorKind::Source && matches!(&error, StoreError::ParseChainSpec(source) if source.to_string().contains(&format!("unknown field `{field}`"))))
        );
    }
}

mod bindings;

/// Subtensor's Finney chain spec, as it ships, starts GRANDPA at genesis with set 0 and keeps its
/// trusted checkpoint as the later element warp sync starts from: genesis's voters are those
/// `GrandpaApi_grandpa_authorities` answers over the genesis storage, as the SDK client reads them,
/// and equal the legacy `:grandpa_authorities` value that genesis storage holds, 20 voters.
#[test]
fn finney_chain_spec_starts_at_genesis_set_then_its_checkpoint() {
    let source = shukuzo_test_utils::vectors::protected("chain/finney/source.json");
    let input: Value = serde_json::from_slice(&source).unwrap();
    assert!(input.get("shukuzo").is_none());
    let checkpoint: Value = serde_json::from_slice(&shukuzo_test_utils::vectors::protected(
        "chain/finney/checkpoint.json",
    ))
    .unwrap();
    let (chain, storage) = new(&source).unwrap();
    let [genesis, trusted] = chain.extension().hard_forks() else {
        panic!("genesis and the checkpoint")
    };
    assert_eq!(chain.first_hard_fork(), (chain.genesis_hash(), 0));
    assert_eq!(
        (genesis.set_id, genesis.block, genesis.last_finalized),
        (0, (chain.genesis_hash(), 0), None)
    );
    let (version, legacy) = <(u8, LegacyAuthorityList)>::decode_all(
        &mut storage.top[b":grandpa_authorities".as_slice()].as_slice(),
    )
    .unwrap();
    assert_eq!(version, 1);
    assert_eq!(sp_consensus_grandpa::legacy_authority_list(&genesis.authorities), legacy);
    assert_eq!(genesis.authorities.len(), 20);
    assert_eq!(
        format!("{:?}", BlakeTwo256::hash_of(&legacy)),
        "0xfab8a7406500f49498fb3611fbde2ab10712ad8f04e59b5aa531a522834fdaac"
    );
    assert_eq!(
        trusted.block,
        (
            serde_json::from_value::<H256>(json!(format!(
                "0x{}",
                checkpoint["hash"].as_str().unwrap()
            )))
            .unwrap(),
            checkpoint["number"].as_u64().unwrap() as u32
        )
    );
    assert_eq!(trusted.set_id, checkpoint["signing_set_id"].as_u64().unwrap());
}

#[test]
fn chain_input_states_checkpoint_once() {
    let checkpoint: Value = serde_json::from_slice(&shukuzo_test_utils::vectors::protected(
        "chain/finney/checkpoint.json",
    ))
    .unwrap();
    let mut input: Value =
        serde_json::from_slice(&shukuzo_test_utils::vectors::protected("chain/finney/source.json"))
            .unwrap();
    input["shukuzo"] = extension();
    input["shukuzo"]["hardForks"] = json!([]);
    let stated = input["grandpaWarpSyncCheckpoint"].clone();
    let (set_id, authorities) = <(u64, LegacyAuthorityList)>::decode_all(
        &mut hex::decode(
            stated["grandpaAuthoritySet"].as_str().unwrap().strip_prefix("0x").unwrap(),
        )
        .unwrap()
        .as_slice(),
    )
    .unwrap();
    let (chain, _) = new(&serde_json::to_vec(&input).unwrap()).unwrap();
    let [fork] = chain.extension().hard_forks() else {
        panic!("one hard fork");
    };
    assert_eq!(format!("{:x}", fork.block.0), checkpoint["hash"].as_str().unwrap());
    assert_eq!(fork.block.1, checkpoint["number"].as_u64().unwrap() as u32);
    assert_eq!(fork.set_id, checkpoint["signing_set_id"].as_u64().unwrap());
    assert_eq!(fork.set_id, set_id);
    assert_eq!(sp_consensus_grandpa::legacy_authority_list(&fork.authorities), authorities);
    assert_eq!(fork.authorities.len() as u64, checkpoint["signing_authorities"].as_u64().unwrap());
    assert_eq!(fork.last_finalized, None);
    assert_eq!(chain.first_hard_fork(), fork.block);

    let refused = |input: &Value, expected: fn(&StoreError) -> bool| {
        let error = new(&serde_json::to_vec(input).unwrap()).err().unwrap();
        assert_eq!(error.kind(), ErrorKind::Source, "{error:?}");
        assert!(expected(&error), "{error:?}");
    };
    let declared = |set_id: u64, block: (H256, u32)| {
        json!({
            "setId": set_id, "block": block,
            "authorities": [[ed25519::Public::from_raw([8; 32]), 1]], "lastFinalized": null
        })
    };
    let mut bad = input.clone();
    bad["shukuzo"]["hardForks"] = json!([{
        "setId": fork.set_id, "block": fork.block,
        "authorities": fork.authorities, "lastFinalized": null
    }]);
    refused(&bad, |error| matches!(error, StoreError::DuplicateCheckpoint));
    for field in ["finalizedBlockHeader", "grandpaAuthoritySet"] {
        let digits = stated[field].as_str().unwrap().strip_prefix("0x").unwrap();
        let mut bad = input.clone();
        bad["grandpaWarpSyncCheckpoint"][field] = json!(digits);
        refused(&bad, |error| matches!(error, StoreError::InvalidCheckpoint));
        bad["grandpaWarpSyncCheckpoint"][field] = json!(format!("0x{digits}0"));
        refused(&bad, |error| matches!(error, StoreError::InvalidCheckpoint));
    }
    let mut bad = input.clone();
    bad["grandpaWarpSyncCheckpoint"]["finalizedBlockHeader"] = json!(format!(
        "0x{}",
        hex::encode(
            Header {
                number: fork.block.1,
                parent_hash: H256::zero(),
                state_root: H256::zero(),
                extrinsics_root: H256::zero(),
                digest: Default::default(),
            }
            .encode()
        )
    ));
    refused(&bad, |error| matches!(error, StoreError::InvalidCheckpoint));

    let earlier = (H256::repeat_byte(7), 100);
    let later = (H256::repeat_byte(9), fork.block.1 + 1);
    let mut ordered = input.clone();
    ordered["shukuzo"]["hardForks"] = json!([declared(3, earlier), declared(9, later)]);
    let (chain, _) = new(&serde_json::to_vec(&ordered).unwrap()).unwrap();
    assert_eq!(
        chain
            .extension()
            .hard_forks()
            .iter()
            .map(|fork| (fork.set_id, fork.block))
            .collect::<Vec<_>>(),
        [(3, earlier), (fork.set_id, fork.block), (9, later)]
    );
    let mut unordered = input.clone();
    unordered["shukuzo"]["hardForks"] = json!([declared(9, later), declared(3, earlier)]);
    refused(&unordered, |error| matches!(error, StoreError::InvalidHardForks));
}

#[test]
fn recovery_checkpoint_binds_the_ordinary_header_and_signing_set() {
    let key = sp_consensus_grandpa::AuthorityPair::from_seed(&[8; 32]);
    let header =
        shukuzo_test_support::history::header(7, H256::repeat_byte(1), H256::repeat_byte(2));
    let proof = shukuzo_test_support::justification::justification(
        &header,
        core::slice::from_ref(&key),
        1,
        3,
    );
    let mut input: Value = serde_json::from_slice(&shukuzo_test_support::spec::small(&[])).unwrap();
    let legacy: LegacyAuthorityList = vec![(key.public(), 1)];
    let tagged: AuthorityList = vec![(key.public().into(), 1)];
    for list in [legacy.encode(), tagged.encode()] {
        input["grandpaWarpSyncCheckpoint"] = json!({
            "finalizedBlockHeader": format!("0x{}", hex::encode(header.encode())),
            "grandpaAuthoritySet": format!("0x{}", hex::encode([3_u64.encode(), list].concat())),
            "finalizedJustification": format!("0x{}", hex::encode(proof.encode())),
        });
        let (chain, _) = new(&serde_json::to_vec(&input).unwrap()).unwrap();
        let (start, fork) = chain.warp_start();
        assert_eq!(start, header.parent_hash);
        assert_eq!(fork.unwrap().authorities, tagged);
    }
    let change =
        sp_consensus_grandpa::ScheduledChange { next_authorities: tagged.clone(), delay: 2 };
    for log in [
        sp_consensus_grandpa::ConsensusLog::<u32>::ScheduledChange(change.clone()),
        sp_consensus_grandpa::ConsensusLog::ForcedChange(1, change),
    ] {
        let mut signal = header.clone();
        signal.digest.push(sp_runtime::DigestItem::Consensus(
            sp_consensus_grandpa::GRANDPA_ENGINE_ID,
            log.encode(),
        ));
        let signed = shukuzo_test_support::justification::justification(
            &signal,
            core::slice::from_ref(&key),
            1,
            3,
        );
        assert!(matches!(
            shukuzo_store::finality::verify_recovery(&signal, 3, &tagged, &signed.encode()),
            Err(StoreError::InvalidCheckpoint)
        ));
    }
    for set in [(4_u64, tagged.clone()), (3, [tagged.clone(), tagged].concat())] {
        input["grandpaWarpSyncCheckpoint"]["grandpaAuthoritySet"] =
            json!(format!("0x{}", hex::encode(set.encode())));
        assert_eq!(
            new(&serde_json::to_vec(&input).unwrap()).unwrap_err().kind(),
            ErrorKind::Source
        );
    }
}

#[test]
fn checkpoint_documents_refuse_incomplete_bytes_and_genesis_headers() {
    let authorities: AuthorityList =
        [8, 9].map(|byte| (ed25519::Public::from_raw([byte; 32]).into(), 1)).to_vec();
    let mut header =
        shukuzo_test_support::history::header(1, H256::repeat_byte(1), H256::repeat_byte(2));
    header.digest.push(sp_runtime::DigestItem::Consensus(
        sp_consensus_grandpa::GRANDPA_ENGINE_ID,
        sp_consensus_grandpa::ConsensusLog::<u32>::ScheduledChange(
            sp_consensus_grandpa::ScheduledChange {
                next_authorities: authorities.clone(),
                delay: 0,
            },
        )
        .encode(),
    ));
    let header_bytes = header.encode();
    let authority_bytes = (3_u64, authorities.clone()).encode();
    let mut input: Value = serde_json::from_slice(&shukuzo_test_support::spec::small(&[])).unwrap();
    input["grandpaWarpSyncCheckpoint"] = json!({
        "finalizedBlockHeader": format!("0x{}", hex::encode(&header_bytes)),
        "grandpaAuthoritySet": format!("0x{}", hex::encode(&authority_bytes)),
    });
    let (chain, _) = new(&serde_json::to_vec(&input).unwrap()).unwrap();
    let (start, fork) = chain.warp_start();
    let fork = fork.unwrap();
    assert_eq!(start, header.parent_hash);
    assert_eq!(fork.block, (header.hash(), 1));
    assert_eq!(fork.set_id, 3);
    assert_eq!(fork.authorities, authorities);

    let header_error =
        Header::decode_all(&mut &header_bytes[..header_bytes.len() - 1]).unwrap_err().to_string();
    let authority_error =
        <(u64, AuthorityList)>::decode_all(&mut &authority_bytes[..authority_bytes.len() - 1])
            .unwrap_err()
            .to_string();
    for (field, bytes, truncated_error) in [
        ("finalizedBlockHeader", header_bytes, header_error),
        ("grandpaAuthoritySet", authority_bytes, authority_error),
    ] {
        let mut trailing = bytes.clone();
        trailing.push(0);
        let truncated = bytes[..bytes.len() - 1].to_vec();
        for (damaged, trailing) in [(truncated, None), (trailing, Some(1))] {
            let mut bad = input.clone();
            bad["grandpaWarpSyncCheckpoint"][field] = json!(format!("0x{}", hex::encode(damaged)));
            let error = new(&serde_json::to_vec(&bad).unwrap()).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Source);
            let StoreError::InvalidScale(cause) = &error else {
                panic!("{field}: {error:?}");
            };
            match (cause, trailing) {
                (shukuzo_core::scale::ScaleError::Decode(cause), None) => {
                    assert_eq!(cause.to_string(), truncated_error, "{field}");
                }
                (shukuzo_core::scale::ScaleError::UnexpectedBytes { count }, Some(expected)) => {
                    assert_eq!(*count, expected, "{field}");
                }
                (cause, _) => panic!("{field}: {cause:?}"),
            }
        }
    }
    header.number = 0;
    let mut bad = input;
    bad["grandpaWarpSyncCheckpoint"]["finalizedBlockHeader"] =
        json!(format!("0x{}", hex::encode(header.encode())));
    let error = new(&serde_json::to_vec(&bad).unwrap()).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Source);
    assert!(matches!(error, StoreError::InvalidCheckpoint), "{error:?}");
}
