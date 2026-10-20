use shukuzo_executor::Executor;
use shukuzo_store::runtime::HostFunctions;
use std::sync::LazyLock;

pub mod chain;
pub mod gap;
pub mod proof;

/// The process's executor, whose clones share its runtime cache and whose compiled runtimes persist in the SDK's on-disk cache.
pub fn executor() -> Executor<HostFunctions> {
    static EXECUTOR: LazyLock<Executor<HostFunctions>> = LazyLock::new(|| {
        shukuzo_test_support::runtime::executor(sc_executor::DEFAULT_HEAP_ALLOC_PAGES)
    });
    EXECUTOR.clone()
}

pub(crate) fn finney_metadata() -> &'static (Vec<u8>, shukuzo_store::runtime::Metadata) {
    static METADATA: LazyLock<(Vec<u8>, shukuzo_store::runtime::Metadata)> = LazyLock::new(|| {
        let blob = shukuzo_test_utils::vectors::protected("shapes/finney/runtime.code");
        assert_eq!(
            hex::encode(sp_crypto_hashing::blake2_256(&blob)),
            "2cd343bec81ad88125ebc68a76e176fb566da800dabc0c2421a10bd6ff90f189"
        );
        let metadata =
            shukuzo_store::runtime::Code::new(&blob, &executor()).unwrap().metadata().unwrap();
        assert_eq!(metadata.original().1.version(), 16);
        (blob, metadata)
    });
    &METADATA
}
