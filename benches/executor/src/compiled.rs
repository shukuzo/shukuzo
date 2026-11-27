use crate::LIVE;
use std::io::Write as _;
use std::path::Path;
use wasmtime::{Config, Engine, InstanceAllocationStrategy, OptLevel, PoolingAllocationConfig};

/// The executor's static-memory engine, so instantiation and module loading have the same
/// compiler, memory initialization and pooling limits as the complete runtime call.
pub(crate) fn engine(cache: Option<&Path>) -> Engine {
    let mut config = Config::new();
    let _ = config.cranelift_opt_level(OptLevel::SpeedAndSize);
    let _ = config.cranelift_nan_canonicalization(false);
    #[expect(deprecated, reason = "the executor uses the pinned SDK's compiler settings")]
    let _ = config.cranelift_use_egraphs(false);
    let _ = config.max_wasm_stack(1024 * 1024);
    let _ = config.parallel_compilation(true);
    let _ = config.wasm_reference_types(false);
    let _ = config.wasm_simd(false);
    let _ = config.wasm_bulk_memory(false);
    let _ = config.wasm_multi_value(false);
    let _ = config.wasm_multi_memory(false);
    let _ = config.wasm_threads(false);
    let _ = config.wasm_memory64(false);
    let _ = config.memory_guaranteed_dense_image_size(u64::MAX);
    let _ = config.memory_init_cow(true);
    let mut pooling = PoolingAllocationConfig::default();
    let _ = pooling
        .max_unused_warm_slots(4)
        .instance_size(128 * 1024)
        .instance_table_elements(8192)
        .instance_memory_pages(0x10000)
        .instance_tables(1)
        .instance_memories(1)
        .instance_count(LIVE.get());
    let _ = config.allocation_strategy(InstanceAllocationStrategy::Pooling(pooling));
    if let Some(cache) = cache {
        let root = cache.join("wasmtime");
        std::fs::create_dir_all(&root).expect("cache directory");
        let root = root.canonicalize().expect("cache path");
        let mut file = tempfile::NamedTempFile::new_in(&root).expect("cache config");
        writeln!(file, "[cache]\nenabled = true\ndirectory = \"{}\"", root.display())
            .expect("cache config bytes");
        let _ = config.cache_config_load(file.path()).expect("cache config");
    }
    Engine::new(&config).expect("engine")
}
