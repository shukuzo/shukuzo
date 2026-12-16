use std::sync::{Arc, Weak};

use datafusion::catalog::MemoryCatalogProviderList;
use datafusion::execution::context::SessionConfig;
use datafusion::execution::memory_pool::MemoryLimit;
use datafusion::execution::{FunctionRegistry as _, SessionState};
use parking_lot::Mutex;

use crate::session::Session;

/// Each admitted execution borrows one state until its reader drops.
#[derive(Default)]
pub(crate) struct Idle {
    states: Mutex<Vec<SessionState>>,
    empty: Arc<MemoryCatalogProviderList>,
}

impl Idle {
    pub(crate) fn take(&self, limit: &MemoryLimit) -> Option<SessionState> {
        let MemoryLimit::Finite(limit) = limit else { return None };
        let state = self.states.lock().pop()?;
        match state.runtime_env().memory_pool.memory_limit() {
            MemoryLimit::Finite(bytes) if bytes == *limit => Some(state),
            MemoryLimit::Finite(_) | MemoryLimit::Infinite | MemoryLimit::Unknown => None,
        }
    }
}

/// A place's configuration before request extensions and the names bound by its borrower.
pub(crate) struct Reuse {
    #[expect(
        clippy::disallowed_types,
        reason = "a request that outlives its head keeps only its own session"
    )]
    slot: Weak<Idle>,
    original: SessionConfig,
    names: Vec<Arc<str>>,
}

impl Reuse {
    pub(crate) fn new(slot: &Arc<Idle>, original: SessionConfig) -> Self {
        Self { slot: Arc::downgrade(slot), original, names: Vec::new() }
    }

    pub(crate) const fn names(&mut self) -> &mut Vec<Arc<str>> {
        &mut self.names
    }

    fn put(self, mut state: SessionState) {
        let Some(slot) = self.slot.upgrade() else { return };
        if !exclusive(state.runtime_env()) {
            return;
        }
        for name in self.names {
            if state.deregister_udf(&name).is_err() {
                return;
            }
        }
        state.register_catalog_list(Arc::<MemoryCatalogProviderList>::clone(&slot.empty));
        *state.config_mut() = self.original;
        // Each series function holds one reference to the place's pool.
        for name in crate::session::series::NAMES {
            let function = state.scalar_functions().get(name).expect("each place binds series");
            if !exclusive(function) || !exclusive(function.inner()) {
                return;
            }
        }
        let pool = &state.runtime_env().memory_pool;
        if Arc::strong_count(pool) != 1 + crate::session::series::NAMES.len()
            || Arc::weak_count(pool) != 0
            || pool.reserved() != 0
        {
            return;
        }
        slot.states.lock().push(state);
    }
}

fn exclusive<T: ?Sized>(value: &Arc<T>) -> bool {
    Arc::strong_count(value) == 1 && Arc::weak_count(value) == 0
}

/// Returns the session only after all stream owners have been dropped.
#[clippy::has_significant_drop]
pub(crate) struct Return(pub Option<Session>);

impl Drop for Return {
    fn drop(&mut self) {
        let Some(session) = self.0.take() else { return };
        {
            let control = session.control;
            let _ = control;
        }
        if let Some(reuse) = session.reuse {
            reuse.put(session.state);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::execution::memory_pool::MemoryPool;

    use crate::session::Head;
    use crate::session::pool::Pool;

    #[tokio::test]
    async fn overlapping_readers_return_both_places() {
        let (_directory, store) = crate::history::tests::genesis_store(2);
        let head = Head::new(store);
        let declared = head.declared(None).unwrap().unwrap();
        let start = || {
            let pool: Arc<dyn MemoryPool> = Arc::new(Pool::new(64 << 20));
            let offered = Arc::as_ptr(&pool);
            let session = head.served(&declared, pool).unwrap();
            let reused = !core::ptr::eq(offered, Arc::as_ptr(session.control().pool()));
            (session, reused)
        };
        let left = start().0.stream("SELECT Ledger.Map(1)", Vec::new()).await.unwrap();
        let right = start()
            .0
            .stream("SELECT routine_name FROM information_schema.routines", Vec::new())
            .await
            .unwrap();
        drop((left, right));

        let (first, second) = (start(), start());
        for (session, reused) in [first, second] {
            assert!(reused);
            assert!(!session.state().scalar_functions().contains_key("Ledger.Map"));
        }
    }
}
