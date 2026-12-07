//! The node tests' process executor and the store tests' chain builder.

use shukuzo_executor::Executor;
use shukuzo_store::runtime::HostFunctions;
use sp_runtime::traits::Hash as _;
use std::sync::{Arc, LazyLock};

#[path = "../../../store/tests/store/support/chain.rs"]
pub(crate) mod chain;

/// The process's executor, whose clones share its runtime cache and whose compiled runtimes
/// persist in the SDK's on-disk cache.
pub(crate) fn executor() -> Executor<HostFunctions> {
    static EXECUTOR: LazyLock<Executor<HostFunctions>> = LazyLock::new(|| {
        shukuzo_test_support::runtime::executor(sc_executor::DEFAULT_HEAP_ALLOC_PAGES)
    });
    EXECUTOR.clone()
}

/// The recorded spec-143 runtime and its independently recorded metadata bytes.
pub(crate) fn runtime_143() -> &'static (Vec<u8>, Vec<u8>) {
    static RUNTIME: LazyLock<(Vec<u8>, Vec<u8>)> = LazyLock::new(|| {
        let hash = "739c4e2fd73553e1f28e3eb3559111ffc78b19067d371af24a28d036460c8c77";
        let code = shukuzo_test_utils::vectors::protected(format!("runtime/{hash}.blob"));
        assert_eq!(hex::encode(sp_crypto_hashing::blake2_256(&code)), hash);
        (code, shukuzo_test_utils::vectors::protected(format!("runtime/{hash}.metadata")))
    });
    &RUNTIME
}

/// A state and a closing pool of their own for one store, so no other test's work runs on
/// their threads.
pub(crate) fn pools() -> shukuzo_store::Pools {
    let pool = || Arc::new(rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap());
    shukuzo_store::Pools {
        state: pool(),
        closing: pool(),
        effects: shukuzo_store::sync::testing::observed,
    }
}

/// Subtensor's spec-447 code, its state version and the root of a state holding only that code.
pub(crate) fn subtensor() -> &'static (Vec<u8>, sp_storage::StateVersion, sp_core::H256) {
    static RUNTIME: LazyLock<(Vec<u8>, sp_storage::StateVersion, sp_core::H256)> =
        LazyLock::new(|| {
            let code = shukuzo_test_utils::vectors::protected("shapes/finney/runtime.code");
            let version = shukuzo_store::runtime::Code::new(&code, &executor())
                .unwrap()
                .version()
                .state_version();
            let root = sp_runtime::traits::BlakeTwo256::trie_root(
                vec![(sp_storage::well_known_keys::CODE.to_vec(), code.clone())],
                version,
            );
            (code, version, root)
        });
    &RUNTIME
}
