use sc_consensus_grandpa::AuthoritySetHardFork;
use shukuzo_executor::Executor;
use shukuzo_store::chain::Request;
use shukuzo_store::runtime::HostFunctions;
use shukuzo_test_support::spec;
use std::sync::{Arc, LazyLock};

/// The process's executor, whose clones share its runtime cache and whose compiled runtimes persist in the SDK's on-disk cache.
pub fn executor() -> Executor<HostFunctions> {
    static EXECUTOR: LazyLock<Executor<HostFunctions>> = LazyLock::new(|| {
        shukuzo_test_support::runtime::executor(sc_executor::DEFAULT_HEAP_ALLOC_PAGES)
    });
    EXECUTOR.clone()
}

pub fn chain(hard_forks: &[AuthoritySetHardFork<shukuzo_core::block::Block>]) -> Request {
    Request::new(&spec::small(hard_forks), &executor(), core::num::NonZeroU32::new(32)).unwrap().0
}

/// A state and a closing pool of their own for one store, so no other test's work runs on
/// their threads.
pub(crate) fn pools() -> shukuzo_store::Pools {
    let pool = || Arc::new(rayon::ThreadPoolBuilder::new().num_threads(2).build().unwrap());
    shukuzo_store::Pools {
        state: pool(),
        closing: pool(),
        effects: shukuzo_store::sync::testing::observed,
    }
}
