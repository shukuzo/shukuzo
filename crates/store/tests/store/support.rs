use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, LazyLock};

use shukuzo_store::chain::Request;
use shukuzo_store::pruning::Pruning;
use shukuzo_store::{Budgets, Resources, Store, StoreError};

pub mod chain;
pub mod gap;
pub mod proof;

static METADATA: LazyLock<(Vec<u8>, shukuzo_store::runtime::Metadata)> = LazyLock::new(|| {
    let blob = shukuzo_test_utils::vectors::protected("shapes/finney/runtime.code");
    assert_eq!(
        hex::encode(sp_crypto_hashing::blake2_256(&blob)),
        "2cd343bec81ad88125ebc68a76e176fb566da800dabc0c2421a10bd6ff90f189"
    );
    let metadata =
        shukuzo_store::runtime::Code::try_new(&blob, &shukuzo_test_support::runtime::executor())
            .unwrap()
            .metadata()
            .unwrap();
    assert_eq!(metadata.original().1.version(), 16);
    (blob, metadata)
});

pub(crate) fn finney_metadata() -> &'static (Vec<u8>, shukuzo_store::runtime::Metadata) {
    &METADATA
}

pub(crate) fn resources(cache_bytes: u64) -> Resources {
    Resources {
        hasher: shukuzo_store::SeedableRandomState::fixed(),
        effects: shukuzo_store::sync::testing::observed,
        budgets: Budgets { cache_bytes, ..Budgets::DEFAULT },
    }
}

pub(crate) fn open(
    path: &Path,
    chain: Request,
    pruning: Option<Pruning>,
    cache_bytes: u64,
) -> Result<Arc<Store>, StoreError> {
    Store::open(
        path,
        chain,
        pruning,
        resources(cache_bytes),
        None,
        &shukuzo_store::testing::RANDOMNESS,
    )
}

pub(crate) fn rows(top: &BTreeMap<Vec<u8>, Vec<u8>>) -> shukuzo_store::genesis::Rows {
    shukuzo_store::genesis::rows(
        sp_storage::Storage { top: top.clone(), ..Default::default() },
        sp_storage::StateVersion::V1,
    )
}

pub(crate) fn close(store: &Store) -> Result<Option<core::ops::RangeInclusive<u32>>, StoreError> {
    let _closing = store.import_lock().upgradable_read();
    store.close()
}

pub(crate) fn settle(store: &Store) {
    while close(store).unwrap().is_some() {}
}
