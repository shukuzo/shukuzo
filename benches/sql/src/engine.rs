use std::sync::Arc;

use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::MemoryPool;
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};

use crate::memory;

pub(crate) fn environment(pool: Arc<dyn MemoryPool>) -> Arc<RuntimeEnv> {
    RuntimeEnvBuilder::new()
        .with_memory_pool(pool)
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
        )
        .with_metadata_cache_limit(0)
        .with_object_list_cache_limit(0)
        .with_file_statistics_cache_limit(0)
        .build_arc()
        .unwrap()
}

/// Starts `DataFusion` sessions of its own functions, each over a pool of its own, from one
/// template that plans one partition as the node does.
pub(crate) fn sessions() -> impl Fn() -> SessionContext {
    let mut config = SessionConfig::new().with_target_partitions(1);
    config.options_mut().sql_parser.parse_float_as_decimal = true;
    config.options_mut().optimizer.prefer_existing_sort = true;
    config.options_mut().optimizer.repartition_sorts = false;
    let template = SessionStateBuilder::new_with_default_features().with_config(config);
    move || {
        SessionContext::new_with_state(
            template.clone().with_runtime_env(environment(memory::pool())).build(),
        )
    }
}
