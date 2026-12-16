use std::path::Path;

use sc_consensus_grandpa::AuthoritySetHardFork;
use serde_json::json;
use shukuzo_test_support::{generated, runtime, spec};

use crate::StoreError;
use crate::chain::Request;

/// The SDK's descriptors of a chain's `forks`, which the test documents are built from.
pub(crate) fn sdk_forks(
    forks: &[crate::chain::AuthoritySetHardFork],
) -> Vec<AuthoritySetHardFork<shukuzo_core::block::Block>> {
    forks
        .iter()
        .map(|fork| AuthoritySetHardFork {
            set_id: fork.set_id,
            block: fork.block,
            authorities: fork.authorities.clone(),
            last_finalized: fork.last_finalized,
        })
        .collect()
}

pub(crate) fn chain(hard_forks: &[AuthoritySetHardFork<shukuzo_core::block::Block>]) -> Request {
    chain_with_blocks_per_file(hard_forks, 32)
}

pub(crate) fn chain_with_blocks_per_file(
    hard_forks: &[AuthoritySetHardFork<shukuzo_core::block::Block>],
    blocks_per_file: u32,
) -> Request {
    Request::try_new(
        &spec::small(hard_forks),
        &runtime::executor(),
        Some(core::num::NonZeroU32::new(blocks_per_file).unwrap()),
        None,
    )
    .unwrap()
    .0
}

pub(crate) fn finney(hard_forks: &[AuthoritySetHardFork<shukuzo_core::block::Block>]) -> Request {
    Request::try_new(
        &spec::finney(hard_forks),
        &runtime::executor(),
        core::num::NonZeroU32::new(4096),
        None,
    )
    .unwrap()
    .0
}

/// The SDK chain spec of `sdk_chain_spec_starts_at_genesis_set`, its genesis changed by the top
/// trie `rows`.
fn undeclared(rows: &[(&str, &str)]) -> Vec<u8> {
    let declared = generated::document(&[(generated::genesis().hash(), 0)]);
    let mut document: serde_json::Value = serde_json::from_slice(&declared).unwrap();
    let _ = document.as_object_mut().unwrap().remove("shukuzo").unwrap();
    for (key, value) in rows {
        document["genesis"]["raw"]["top"][*key] = json!(value);
    }
    serde_json::to_vec(&document).unwrap()
}

fn resources() -> crate::Resources {
    crate::Resources {
        hasher: crate::SeedableRandomState::fixed(),
        effects: crate::sync::testing::observed,
        budgets: crate::Budgets { cache_bytes: 64 << 20_u32 },
    }
}

/// The chain `document` types on the first startup of a store at `path`, which makes the store.
fn first_startup(path: &Path, document: &[u8]) -> Request {
    let admission = crate::Store::admit_to_create(path, 64 << 20_u32).unwrap();
    let (chain, _) =
        Request::try_new(document, &runtime::executor(), None, admission.chain()).unwrap();
    let store = admission
        .accept(
            chain.clone(),
            crate::pruning::Request::default(),
            resources(),
            None,
            &crate::testing::RANDOMNESS,
        )
        .unwrap()
        .open()
        .unwrap();
    store.close_all().unwrap();
    chain
}

#[test]
fn token_properties_require_the_declared_scalar_types() {
    let mut document: serde_json::Value =
        serde_json::from_slice(&spec::small(&[spec::small_genesis()])).unwrap();
    document["id"] = json!("test-id");
    document["properties"] = json!({"tokenSymbol": "UNIT", "tokenDecimals": 255});
    let bytes = serde_json::to_vec(&document).unwrap();
    let chain = Request::try_new(&bytes, &runtime::executor(), None, None).unwrap().0.create();
    assert_eq!(chain.id(), "test-id");
    assert_eq!(chain.token_symbol(), Some("UNIT"));
    assert_eq!(chain.token_decimals(), Some(u8::MAX));
    for (name, value) in [
        ("tokenSymbol", json!(["UNIT"])),
        ("tokenSymbol", json!(null)),
        ("tokenDecimals", json!([9])),
        ("tokenDecimals", json!(256)),
        ("tokenDecimals", json!(-1)),
    ] {
        document["properties"] = json!({name: value});
        let bytes = serde_json::to_vec(&document).unwrap();
        let error = Request::try_new(&bytes, &runtime::executor(), None, None).unwrap_err();
        assert!(
            matches!(error, StoreError::ParseChainSpec(source) if source.to_string().contains(name))
        );
    }
}

#[test]
fn ss58_format_is_imported_once() {
    let mut document: serde_json::Value =
        serde_json::from_slice(&spec::small(&[spec::small_genesis()])).unwrap();
    for format in [json!(16384), json!(46), json!(47), json!(-1), json!("42"), json!(null)] {
        document["properties"]["ss58Format"] = format.clone();
        let error = Request::try_new(
            &serde_json::to_vec(&document).unwrap(),
            &runtime::executor(),
            core::num::NonZeroU32::new(32),
            None,
        )
        .err()
        .unwrap();
        assert!(matches!(error, StoreError::InvalidSs58Format), "{format}: {error}");
    }
}

/// An SDK chain spec without Shukuzo's extension, as Subtensor builds its development spec, starts
/// GRANDPA at genesis with set id 0 and the authorities its genesis code answers through
/// `GrandpaApi_grandpa_authorities` over genesis storage, as the SDK client reads them.
#[test]
fn sdk_chain_spec_starts_at_genesis_set() {
    let declared = generated::document(&[(generated::genesis().hash(), 0)]);
    let mut document: serde_json::Value = serde_json::from_slice(&declared).unwrap();
    let _ = document.as_object_mut().unwrap().remove("shukuzo").unwrap();
    let (chain, _) = Request::try_new(
        &serde_json::to_vec(&document).unwrap(),
        &runtime::executor(),
        core::num::NonZeroU32::new(32),
        None,
    )
    .unwrap();
    let declared =
        Request::try_new(&declared, &runtime::executor(), core::num::NonZeroU32::new(32), None)
            .unwrap()
            .0;
    let [fork] = chain.extension().hard_forks() else { panic!("one hard fork") };
    assert_eq!(fork.set_id, 0);
    assert_eq!(fork.block, (generated::genesis().hash(), 0));
    assert_eq!(fork.authorities, declared.extension().hard_forks()[0].authorities);
    assert_eq!(chain.hard_forks(), declared.hard_forks());
}

#[test]
fn blocks_per_file_requires_whole_open_files() {
    let document = spec::small(&[spec::small_genesis()]);
    let (created, _) = Request::try_new(&document, &runtime::executor(), None, None).unwrap();
    assert_eq!(created.create().blocks_per_file(), crate::chain::DEFAULT_BLOCKS_PER_FILE.get());
    for blocks in [1, 3, 16, 31, 33, u32::MAX] {
        let error = Request::try_new(
            &document,
            &runtime::executor(),
            Some(core::num::NonZeroU32::new(blocks).unwrap()),
            None,
        )
        .err()
        .unwrap();
        assert!(matches!(error, StoreError::InvalidBlocksPerFile), "{blocks}: {error}");
    }
}

/// The identity encoding of the chain inputs is the SDK's hard fork, field by field.
#[test]
fn chain_inputs_keep_their_identity_bytes() {
    let fork = crate::chain::AuthoritySetHardFork {
        set_id: 3,
        block: (sp_core::H256::repeat_byte(7), 100),
        authorities: vec![(sp_core::ed25519::Public::from_raw([8; 32]).into(), 1)],
        last_finalized: Some(5),
    };
    let extension = crate::chain::extension::Extension::new(vec![fork]);
    let expected = [
        "04",
        "0300000000000000",
        &"07".repeat(32),
        "64000000",
        "04",
        &"08".repeat(32),
        "0100000000000000",
        "0105000000",
    ]
    .concat();
    assert_eq!(
        hex::encode(parity_scale_codec::Encode::encode(&extension.inputs(u32::MAX))),
        expected
    );
    assert_eq!(hex::encode(parity_scale_codec::Encode::encode(&extension.inputs(99))), "00");
}

/// A store's first startup derives the same genesis hard forks as a declared specification.
#[test]
fn first_startup_derives_genesis_hard_forks() {
    let directory = shukuzo_test_utils::directory::scratch();
    let chain = first_startup(&directory.path().join("store"), &undeclared(&[]));
    let declared = generated::document(&[(generated::genesis().hash(), 0)]);
    let declared = Request::try_new(&declared, &runtime::executor(), None, None).unwrap().0;
    assert_eq!(chain.hard_forks(), declared.hard_forks());
}

/// An existing store reopens its chain with the same hard forks and refuses another genesis.
#[test]
fn existing_store_reopens_its_chain_and_refuses_another_genesis() {
    let directory = shukuzo_test_utils::directory::scratch();
    let path = directory.path().join("store");
    let document = undeclared(&[]);
    let created = first_startup(&path, &document);
    let admission = crate::Store::admit_directory(&path, 64 << 20_u32).unwrap();
    let (chain, _) =
        Request::try_new(&document, &runtime::executor(), None, admission.chain()).unwrap();
    assert_eq!(chain.hard_forks(), created.hard_forks());
    let other = undeclared(&[("0x00", "0x00")]);
    let (other, _) =
        Request::try_new(&other, &runtime::executor(), None, admission.chain()).unwrap();
    let refused = admission.open_existing(other, resources()).map(drop);
    let genesis = created.genesis().hash();
    assert!(matches!(refused, Err(StoreError::ChainMismatch { genesis: kept }) if kept == genesis));
    let admission = crate::Store::admit_directory(&path, 64 << 20_u32).unwrap();
    admission.open_existing(chain, resources()).unwrap().close_all().unwrap();
}
