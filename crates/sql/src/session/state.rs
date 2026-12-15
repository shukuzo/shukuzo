use std::sync::{Arc, Weak};

use datafusion::catalog::MemoryCatalogProviderList;
use datafusion::common::alias::AliasGenerator;
use datafusion::execution::context::SessionConfig;
use datafusion::execution::memory_pool::MemoryLimit;
use datafusion::execution::{FunctionRegistry as _, SessionState};
use parking_lot::Mutex;

use crate::session::Session;

/// A head retains one idle native session to reuse its function registries.
#[derive(Default)]
pub(crate) struct Idle(Mutex<Option<SessionState>>);

impl Idle {
    pub(crate) fn take(&self, id: &str, limit: &MemoryLimit) -> Option<SessionState> {
        let MemoryLimit::Finite(limit) = limit else { return None };
        let mut slot = self.0.try_lock()?;
        let state = slot.as_ref()?;
        if state.session_id() != id
            || !matches!(state.runtime_env().memory_pool.memory_limit(), MemoryLimit::Finite(bytes) if bytes == *limit)
        {
            return None;
        }
        slot.take()
    }
}

/// A session's empty-slot destination and configuration before request extensions.
pub(crate) struct Reuse {
    #[expect(
        clippy::disallowed_types,
        reason = "a request that outlives its head keeps only its own session"
    )]
    slot: Weak<Idle>,
    original: SessionConfig,
}

impl Reuse {
    pub(crate) fn new(slot: &Arc<Idle>, original: SessionConfig) -> Self {
        Self { slot: Arc::downgrade(slot), original }
    }

    fn put(self, mut state: SessionState) {
        let Some(slot) = self.slot.upgrade() else { return };
        if Arc::strong_count(state.runtime_env()) != 1 || Arc::weak_count(state.runtime_env()) != 0
        {
            return;
        }
        drop(state.deregister_udf("variant"));
        for name in super::series::NAMES {
            drop(state.deregister_udf(name));
        }
        for name in crate::tables::CALL_FUNCTIONS {
            drop(state.deregister_udtf(name));
        }
        state.register_catalog_list(Arc::new(MemoryCatalogProviderList::new()));
        *state.config_mut() = self.original;
        let pool = &state.runtime_env().memory_pool;
        if Arc::strong_count(pool) != 1 || Arc::weak_count(pool) != 0 || pool.reserved() != 0 {
            return;
        }
        state.execution_props_mut().alias_generator = Arc::new(AliasGenerator::new());
        let Some(mut idle) = slot.0.try_lock() else { return };
        let previous = idle.replace(state);
        drop(idle);
        drop(previous);
    }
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
