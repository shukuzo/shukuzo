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
