use std::collections::BTreeSet;
use std::sync::Arc;

use crate::rpc::eth::filters::Progress;
use crate::rpc::eth::filters::registry::Registry;

#[tokio::test]
async fn a_fixed_generator_issues_each_serial_once_even_after_removal() {
    let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
    let registry = Arc::new(Registry::new(Arc::new(tasks.spawn_handle()), [7, 19]));
    let budget = crate::rpc::server::input().unwrap();
    let mut issued = BTreeSet::new();
    for _ in 0..4096 {
        let progress = Progress::Chain { created: 0, delivered: None, previous: None };
        let id = registry
            .create(
                jsonrpsee::core::server::ConnectionId(0),
                1,
                budget.charge(0).unwrap(),
                None,
                progress,
            )
            .unwrap();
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
            .create(
                jsonrpsee::core::server::ConnectionId(index),
                8,
                budget.charge(0).unwrap(),
                None,
                progress,
            )
            .unwrap();
        ids.push(u64::try_from(id).unwrap());
    }
    let overflow = registry.create(
        jsonrpsee::core::server::ConnectionId(crate::rpc::eth::filters::MAX_FILTERS + 1),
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
