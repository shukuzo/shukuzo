use core::time::Duration;
use std::collections::BTreeSet;
use std::sync::Arc;

use jsonrpsee::core::server::ConnectionId;
use jsonrpsee::types::ErrorObjectOwned;

use crate::rpc::eth::filters::Progress;
use crate::rpc::eth::filters::registry::{self, Registry};

#[tokio::test]
async fn a_fixed_generator_issues_each_serial_once_even_after_removal() {
    let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
    let registry = Arc::new(Registry::new(Arc::new(tasks.spawn_handle()), [7, 19]));
    let budget = crate::rpc::server::tests::input().unwrap();
    let mut issued = BTreeSet::new();
    for _ in 0..4096 {
        let progress = Progress::Chain { created: 0, delivered: None, previous: None };
        let id =
            registry.create(ConnectionId(0), 1, budget.charge(0).unwrap(), None, progress).unwrap();
        assert!(issued.insert(id));
        assert!(registry.uninstall(u64::try_from(id).unwrap()).unwrap());
    }
}

#[tokio::test]
async fn registry_enforces_global_filter_cap_across_clients() {
    let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
    let registry = Arc::new(Registry::new(Arc::new(tasks.spawn_handle()), [11, 29]));
    let budget = Arc::new(
        shukuzo_core::memory::Budget::try_new(crate::rpc::eth::filters::FILTER_BUDGET_BYTES)
            .unwrap(),
    );
    let mut ids = Vec::with_capacity(crate::rpc::eth::filters::MAX_FILTERS);
    for index in 0..crate::rpc::eth::filters::MAX_FILTERS {
        let progress = Progress::Chain { created: 0, delivered: None, previous: None };
        let id = registry
            .create(ConnectionId(index), 8, budget.charge(0).unwrap(), None, progress)
            .unwrap();
        ids.push(u64::try_from(id).unwrap());
    }
    let overflow = registry.create(
        ConnectionId(crate::rpc::eth::filters::MAX_FILTERS + 1),
        8,
        budget.charge(0).unwrap(),
        None,
        Progress::Chain { created: 0, delivered: None, previous: None },
    );
    let _ = overflow.unwrap_err();
    for id in ids {
        assert!(registry.uninstall(id).unwrap());
    }
}

#[tokio::test(start_paused = true)]
async fn registry_enforces_client_cap_expiration_renewal_and_active_poll_deferral() {
    let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
    let registry = Arc::new(Registry::new(Arc::new(tasks.spawn_handle()), [13, 37]));
    let budget = Arc::new(shukuzo_core::memory::Budget::try_new(64 << 10).unwrap());
    let chain = || Progress::Chain { created: 0, delivered: None, previous: None };

    // Per-client maximum cap isolates one connection from another.
    let first = u64::try_from(
        registry.create(ConnectionId(1), 2, budget.charge(1024).unwrap(), None, chain()).unwrap(),
    )
    .unwrap();
    let second = u64::try_from(
        registry.create(ConnectionId(1), 2, budget.charge(1024).unwrap(), None, chain()).unwrap(),
    )
    .unwrap();
    let overflow = registry
        .create(ConnectionId(1), 2, budget.charge(0).unwrap(), None, chain())
        .err()
        .unwrap();
    assert_eq!(
        ErrorObjectOwned::from(overflow).message(),
        "maximum filters for this client reached"
    );
    let other_client = u64::try_from(
        registry.create(ConnectionId(2), 2, budget.charge(1024).unwrap(), None, chain()).unwrap(),
    )
    .unwrap();
    assert_eq!(budget.remaining(), (64 << 10) - 3072);

    // Renewing extends lifetime past the original IDLE deadline while an unrenewed filter expires
    // and releases its budget.
    tokio::time::advance(registry::IDLE - Duration::from_secs(60)).await;
    registry.renewed(second);
    let active_lease = registry.lease(other_client).unwrap();
    let poll_guard = active_lease.progress().lock().await;

    tokio::time::advance(Duration::from_secs(61)).await;
    // `first` is overdue and idle: lease/uninstall reject it and release its 1024-byte charge.
    let expired_err = registry.lease(first).err().unwrap();
    assert_eq!(
        ErrorObjectOwned::from(expired_err).message(),
        format!("Filter id {first} does not exist.")
    );
    assert_eq!(budget.remaining(), (64 << 10) - 2048);

    // `second` was renewed so it remains live; `other_client` is overdue but actively polled so
    // `create` defers its expiration until the poll lock drops.
    let _ = registry.lease(second).unwrap();
    let replacement = u64::try_from(
        registry.create(ConnectionId(1), 2, budget.charge(0).unwrap(), None, chain()).unwrap(),
    )
    .unwrap();
    let _ = registry.lease(other_client).unwrap();

    drop(poll_guard);
    drop(active_lease);
    // Once the poll lock drops, uninstalling an overdue filter reports missing and releases budget.
    let stale_uninstall = registry.uninstall(other_client).unwrap_err();
    assert_eq!(
        ErrorObjectOwned::from(stale_uninstall).message(),
        format!("Filter id {other_client} does not exist.")
    );
    assert_eq!(budget.remaining(), (64 << 10) - 1024);

    // Advance past `second`'s renewed deadline and confirm it expires too.
    tokio::time::advance(registry::IDLE).await;
    assert!(registry.lease(second).is_err());
    let _ = registry.uninstall(replacement).unwrap_err();
    assert_eq!(budget.remaining(), 64 << 10);
}
