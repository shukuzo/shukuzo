use crate::StoreError;
use crate::chain::Request;
use crate::runtime::HostFunctions;
use sc_consensus_grandpa::AuthoritySetHardFork;
use serde_json::json;
use shukuzo_executor::Executor;
use shukuzo_test_support::{generated, spec};
use std::sync::LazyLock;

thread_local! {
    pub(crate) static WRITES: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
    pub(crate) static IDENTITIES: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
    pub(crate) static ENCODINGS: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
}

/// The process's executor, which tests hand to `Request::new` and `Code::new`: its clones share
/// its runtime cache, and its compiled runtimes persist in the SDK's on-disk cache.
pub(crate) fn executor() -> Executor<HostFunctions> {
    static EXECUTOR: LazyLock<Executor<HostFunctions>> = LazyLock::new(|| {
        shukuzo_test_support::runtime::executor(sc_executor::DEFAULT_HEAP_ALLOC_PAGES)
    });
    EXECUTOR.clone()
}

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
    Request::new(
        &spec::small(hard_forks),
        &executor(),
        Some(core::num::NonZeroU32::new(blocks_per_file).unwrap()),
    )
    .unwrap()
    .0
}

pub(crate) fn finney(hard_forks: &[AuthoritySetHardFork<shukuzo_core::block::Block>]) -> Request {
    Request::new(&spec::finney(hard_forks), &executor(), core::num::NonZeroU32::new(4096))
        .unwrap()
        .0
}

#[test]
fn ss58_format_is_imported_once() {
    let mut document: serde_json::Value =
        serde_json::from_slice(&spec::small(&[spec::small_genesis()])).unwrap();
    for format in [json!(16384), json!(46), json!(47), json!(-1), json!("42"), json!(null)] {
        document["properties"]["ss58Format"] = format.clone();
        let error = Request::new(
            &serde_json::to_vec(&document).unwrap(),
            &executor(),
            core::num::NonZeroU32::new(32),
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
    let (chain, _) = Request::new(
        &serde_json::to_vec(&document).unwrap(),
        &executor(),
        core::num::NonZeroU32::new(32),
    )
    .unwrap();
    let declared = Request::new(&declared, &executor(), core::num::NonZeroU32::new(32)).unwrap().0;
    let [fork] = chain.extension().hard_forks() else { panic!("one hard fork") };
    assert_eq!(fork.set_id, 0);
    assert_eq!(fork.block, (generated::genesis().hash(), 0));
    assert_eq!(fork.authorities, declared.extension().hard_forks()[0].authorities);
    assert_eq!(chain.hard_forks(), declared.hard_forks());
}

#[test]
fn blocks_per_file_requires_whole_open_files() {
    let document = spec::small(&[spec::small_genesis()]);
    let (created, _) = Request::new(&document, &executor(), None).unwrap();
    assert_eq!(created.create().blocks_per_file(), crate::chain::DEFAULT_BLOCKS_PER_FILE.get());
    for blocks in [1, 3, 16, 31, 33, u32::MAX] {
        let error =
            Request::new(&document, &executor(), Some(core::num::NonZeroU32::new(blocks).unwrap()))
                .err()
                .unwrap();
        assert!(matches!(error, StoreError::InvalidBlocksPerFile), "{blocks}: {error}");
    }
}

/// The identity encoding of the chain inputs is the SDK's hard fork, field by field, then the
/// timestamp binding and the alias groups.
#[test]
fn chain_inputs_keep_their_identity_bytes() {
    let fork = crate::chain::AuthoritySetHardFork {
        set_id: 3,
        block: (sp_core::H256::repeat_byte(7), 100),
        authorities: vec![(sp_core::ed25519::Public::from_raw([8; 32]).into(), 1)],
        last_finalized: Some(5),
    };
    let extension = crate::chain::extension::Extension::new(vec![fork], None, Vec::new()).unwrap();
    let expected = [
        "04",
        "0300000000000000",
        &"07".repeat(32),
        "64000000",
        "04",
        &"08".repeat(32),
        "0100000000000000",
        "0105000000",
        "00",
        "00",
    ]
    .concat();
    assert_eq!(
        hex::encode(parity_scale_codec::Encode::encode(&extension.inputs(u32::MAX))),
        expected
    );
    assert_eq!(hex::encode(parity_scale_codec::Encode::encode(&extension.inputs(99))), "000000");
}
