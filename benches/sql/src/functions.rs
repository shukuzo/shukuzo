use std::collections::BTreeSet;
use std::sync::Arc;

use arrow::array::RecordBatch;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::MemoryPool;
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::prelude::SessionContext;

use crate::memory;

pub(crate) const SQL: &str = "SELECT DISTINCT routine_name FROM information_schema.routines \
                       WHERE function_type = 'SCALAR'";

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

pub(crate) fn context<F: FnOnce() -> SessionStateBuilder>(template: F) -> SessionContext {
    let environment = environment(memory::pool());
    SessionContext::new_with_state(template().with_runtime_env(environment).build())
}

pub(crate) fn names(batches: &[RecordBatch]) -> BTreeSet<String> {
    batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(|row| {
                arrow::util::display::array_value_to_string(batch.column(0), row).unwrap()
            })
        })
        .collect()
}

pub(crate) fn retain(template: &mut SessionStateBuilder, enabled: &BTreeSet<String>) {
    template
        .scalar_functions()
        .as_mut()
        .unwrap()
        .retain(|function| enabled.contains(function.name()));
}

pub(crate) fn assert_matching(context: &SessionContext, enabled: &BTreeSet<String>) {
    let upstream = SessionStateBuilder::new_with_default_features().build();
    let expected: BTreeSet<_> = upstream
        .scalar_functions()
        .keys()
        .filter(|name| enabled.contains(*name))
        .cloned()
        .collect();
    let actual: BTreeSet<_> = context.state().scalar_functions().keys().cloned().collect();
    assert_eq!(actual, expected);
}
