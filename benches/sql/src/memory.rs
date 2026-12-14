use std::sync::Arc;

use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool};
use shukuzo_core::memory::{Budget, Charge, MemoryError};

pub(crate) const QUERY_BYTES: usize = 64 << 20;

pub(crate) fn pool() -> Arc<dyn MemoryPool> {
    Arc::new(GreedyMemoryPool::new(QUERY_BYTES))
}

pub(crate) fn admission(name: &str, pool: &Arc<dyn MemoryPool>) -> Charge {
    let memory = MemoryConsumer::new(name).register(pool);
    let account = Budget::with_reservation(QUERY_BYTES, move |bytes| {
        memory.try_resize(bytes).map_err(|failure| MemoryError::Reservation(Box::new(failure)))
    })
    .unwrap();
    Arc::new(account).charge(0).unwrap()
}

pub(crate) fn budget(pool: &Arc<dyn MemoryPool>) -> Arc<Budget> {
    let memory = MemoryConsumer::new("captured sources").register(pool);
    Arc::new(
        Budget::with_reservation(QUERY_BYTES, move |bytes| {
            memory.try_resize(bytes).map_err(|error| MemoryError::Reservation(Box::new(error)))
        })
        .unwrap(),
    )
}
