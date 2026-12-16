//! The node tests' process executor and the store tests' chain builder.

use std::sync::LazyLock;

use sp_runtime::traits::Hash as _;

#[path = "../../../store/tests/store/support/chain.rs"]
pub(crate) mod chain;

static RUNTIME143: LazyLock<(Vec<u8>, Vec<u8>)> = LazyLock::new(|| {
    let hash = "739c4e2fd73553e1f28e3eb3559111ffc78b19067d371af24a28d036460c8c77";
    let code = shukuzo_test_utils::vectors::protected(format!("runtime/{hash}.blob"));
    assert_eq!(hex::encode(sp_crypto_hashing::blake2_256(&code)), hash);
    (code, shukuzo_test_utils::vectors::protected(format!("runtime/{hash}.metadata")))
});

/// The recorded spec-143 runtime and its independently recorded metadata bytes.
pub(crate) fn runtime_143() -> &'static (Vec<u8>, Vec<u8>) {
    &RUNTIME143
}

static SUBTENSOR: LazyLock<(Vec<u8>, sp_storage::StateVersion, sp_core::H256)> =
    LazyLock::new(|| {
        let code = shukuzo_test_utils::vectors::protected("shapes/finney/runtime.code");
        let version = shukuzo_store::runtime::Code::try_new(
            &code,
            &shukuzo_test_support::runtime::executor(),
        )
        .unwrap()
        .version()
        .state_version();
        let root = sp_runtime::traits::BlakeTwo256::trie_root(
            vec![(sp_storage::well_known_keys::CODE.to_vec(), code.clone())],
            version,
        );
        (code, version, root)
    });

/// Subtensor's spec-447 code, its state version and the root of a state holding only that code.
pub(crate) fn subtensor() -> &'static (Vec<u8>, sp_storage::StateVersion, sp_core::H256) {
    &SUBTENSOR
}
