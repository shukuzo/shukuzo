use crate::LIVE;
use std::path::Path;
use wasmtime::{
    Cache, CacheConfig, Config, Engine, InstanceAllocationStrategy, OptLevel,
    PoolingAllocationConfig, WasmFeatures,
};

const WASM_FEATURES: WasmFeatures = WasmFeatures::FLOATS
    .union(WasmFeatures::MUTABLE_GLOBAL)
    .union(WasmFeatures::SIGN_EXTENSION)
    .union(WasmFeatures::SATURATING_FLOAT_TO_INT);

/// The executor's static-memory engine, so instantiation and module loading have the same
/// compiler, memory initialization and pooling limits as the complete runtime call.
pub(crate) fn engine(cache: Option<&Path>) -> Engine {
    let mut config = Config::new();
    let _ = config.cranelift_opt_level(OptLevel::SpeedAndSize);
    let _ = config.cranelift_nan_canonicalization(false);
    let _ = config.max_wasm_stack(1024 * 1024);
    let _ = config.parallel_compilation(true);
    let _ = config.wasm_features(WasmFeatures::all(), false);
    let _ = config.wasm_features(WASM_FEATURES, true);
    let _ = config.memory_guaranteed_dense_image_size(u64::MAX);
    let _ = config.memory_init_cow(true);
    let mut pooling = PoolingAllocationConfig::default();
    let _ = pooling
        .max_unused_warm_slots(4)
        .max_core_instance_size(128 * 1024)
        .table_elements(8192)
        .max_memory_size(0x10000 * 65536)
        .max_tables_per_module(1)
        .max_memories_per_module(1)
        .total_core_instances(LIVE.get())
        .total_tables(LIVE.get())
        .total_memories(LIVE.get())
        .total_component_instances(0);
    let _ = config.allocation_strategy(InstanceAllocationStrategy::Pooling(pooling));
    if let Some(cache) = cache {
        let root = cache.join("wasmtime");
        std::fs::create_dir_all(&root).expect("cache directory");
        let root = root.canonicalize().expect("cache path");
        let mut cache_config = CacheConfig::new();
        let _ = cache_config.with_directory(root);
        let cache = Cache::new(cache_config).expect("cache config");
        let _ = config.cache(Some(cache));
    }
    Engine::new(&config).expect("engine")
}
