//! Preparation from populated compile caches beside the SDK and transformed-module loading.

use core::sync::atomic::{AtomicUsize, Ordering};
use std::collections::BTreeMap;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt as _;
use std::path::{Path, PathBuf};

use sc_executor::{HeapAllocStrategy, RuntimeVersionOf as _, WasmExecutor};
use sc_executor_common::runtime_blob::RuntimeBlob;
use shukuzo_executor::Executor;
use sp_state_machine::BasicExternalities;
use tracing::log::{self, Level, LevelFilter, Log, Metadata, Record};

use crate::{HostFunctions, compiled, historical, versions};

const CALLS: u32 = 2;

pub(crate) fn run() {
    log::set_logger(&EVENTS).expect("disk loading owns the process logger");
    for recorded in historical::codes() {
        let temporary = tempfile::Builder::new()
            .prefix("diskload-")
            .tempdir_in(shukuzo_test_utils::directory::build().0)
            .unwrap();
        let cache = temporary.path();
        let mut blob = RuntimeBlob::uncompress_if_needed(&recorded.bytes).unwrap();
        blob.convert_memory_import_into_export().unwrap();
        blob.setup_memory_according_to_heap_alloc_strategy(HeapAllocStrategy::Static {
            extra_pages: crate::HEAP_PAGES,
        })
        .unwrap();
        let wasm = blob.serialize();
        let code_bytes = recorded.bytes.len();
        let source = versions::Code::new(recorded.bytes);
        let code = source.runtime();
        let mut ext = BasicExternalities::new_empty();
        let warm_sdk = sdk(cache);
        let expected = warm_sdk.runtime_version(&mut ext, &code).unwrap();
        assert_eq!(expected.spec_version, recorded.spec);
        historical::check(&warm_sdk, &code, &expected);
        let warm =
            Executor::try_new(crate::HEAP_PAGES, crate::LIVE, crate::KEPT, Some(cache)).unwrap();
        assert_eq!(warm.runtime_version(&mut ext, &code).unwrap(), expected);
        historical::check(&warm, &code, &expected);
        let engine = compiled::engine(Some(cache));
        let module = wasmtime::Module::new(&engine, &wasm).unwrap();
        assert!(module.exports().any(|export| export.name() == "Core_version"));
        let directory = cache.join("wasmtime/modules");
        let populated = modules(&directory);
        assert!(
            populated.len() >= 2,
            "the recorded module and memory-restoration module are cached"
        );
        if recorded.spec == 101 {
            let uncached =
                Executor::try_new(crate::HEAP_PAGES, crate::LIVE, crate::KEPT, None).unwrap();
            let (version, activity) = observe(&directory, &populated, || {
                uncached.runtime_version(&mut ext, &code).unwrap()
            });
            assert_eq!(version, expected);
            assert_eq!(activity.lookups, 0);
            assert_eq!(activity.updates, 0);
            assert!(activity.translated > 0, "uncached compilation translates functions");
        }
        let name = format!(
            "prepare the recorded Finney spec {} {} runtime from {code_bytes} code bytes and {} serialized bytes through a populated compile cache with {HEAP_PAGES} extra heap pages",
            recorded.spec,
            recorded.form,
            wasm.len(),
            HEAP_PAGES = crate::HEAP_PAGES
        );

        let before = source.fetches();
        let mut owners: Vec<_> = (0..CALLS + 2).map(|_| sdk(cache)).collect();
        let mut prepare_sdk = || {
            let executor = owners.pop().unwrap();
            let mut ext = BasicExternalities::new_empty();
            let version = executor.runtime_version(&mut ext, &code).unwrap();
            (executor, version)
        };
        let ((prepared, version), activity) = observe(&directory, &populated, &mut prepare_sdk);
        assert_eq!(activity, Activity::HIT);
        assert_eq!(version, expected);
        assert_eq!(source.fetches(), before + 1);
        historical::check(&prepared, &code, &expected);
        assert_eq!(source.fetches(), before + 1);
        shukuzo_test_utils::bench::bench(
            &format!("{name} with a fresh SDK executor"),
            CALLS,
            prepare_sdk,
        );
        assert!(owners.is_empty());
        assert_eq!(source.fetches(), before + (CALLS + 2) as usize);
        assert_eq!(modules(&directory), populated, "SDK loading reuses the compiled files");

        let before = source.fetches();
        let mut owners: Vec<_> = (0..CALLS + 2)
            .map(|_| {
                Executor::try_new(crate::HEAP_PAGES, crate::LIVE, crate::KEPT, Some(cache)).unwrap()
            })
            .collect();
        let mut prepare = || {
            let executor = owners.pop().unwrap();
            let mut ext = BasicExternalities::new_empty();
            let version = executor.runtime_version(&mut ext, &code).unwrap();
            (executor, version)
        };
        let ((prepared, version), activity) = observe(&directory, &populated, &mut prepare);
        assert_eq!(activity, Activity::HIT);
        assert_eq!(version, expected);
        assert_eq!(source.fetches(), before + 1);
        historical::check(&prepared, &code, &expected);
        assert_eq!(source.fetches(), before + 1);
        shukuzo_test_utils::bench::bench(&format!("{name} with a fresh executor"), CALLS, prepare);
        assert!(owners.is_empty());
        assert_eq!(source.fetches(), before + (CALLS + 2) as usize);
        assert_eq!(modules(&directory), populated, "executor loading reuses the compiled files");

        let mut engines: Vec<_> = (0..CALLS + 2).map(|_| compiled::engine(Some(cache))).collect();
        let mut load = || {
            let engine = engines.pop().unwrap();
            let module = wasmtime::Module::new(&engine, &wasm).unwrap();
            (engine, module)
        };
        let ((_, module), activity) = observe(&directory, &populated, &mut load);
        assert_eq!(activity, Activity::HIT);
        assert!(module.exports().any(|export| export.name() == "Core_version"));
        shukuzo_test_utils::bench::bench(
            &format!(
                "load the transformed Wasmtime module component for Finney spec {} {} from {} serialized bytes through the populated compile cache",
                recorded.spec,
                recorded.form,
                wasm.len()
            ),
            CALLS,
            load,
        );
        assert!(engines.is_empty());
        assert_eq!(modules(&directory), populated, "module loading reuses the compiled files");
    }
}

fn observe<T>(
    directory: &Path,
    populated: &BTreeMap<PathBuf, ModuleFile>,
    operation: impl FnOnce() -> T,
) -> (T, Activity) {
    for count in [&EVENTS.lookups, &EVENTS.updates, &EVENTS.translated] {
        count.store(0, Ordering::SeqCst);
    }
    let previous = log::max_level();
    log::set_max_level(LevelFilter::Trace);
    let output = operation();
    log::set_max_level(previous);
    let activity = Activity {
        lookups: EVENTS.lookups.load(Ordering::SeqCst),
        updates: EVENTS.updates.load(Ordering::SeqCst),
        translated: EVENTS.translated.load(Ordering::SeqCst),
    };
    assert_eq!(modules(directory), *populated, "compiled files are unchanged");
    (output, activity)
}

#[derive(Debug, PartialEq, Eq)]
struct Activity {
    lookups: usize,
    updates: usize,
    translated: usize,
}

impl Activity {
    const HIT: Self = Self { lookups: 1, updates: 0, translated: 0 };
}

static EVENTS: CacheEvents = CacheEvents {
    lookups: AtomicUsize::new(0),
    updates: AtomicUsize::new(0),
    translated: AtomicUsize::new(0),
};

struct CacheEvents {
    lookups: AtomicUsize,
    updates: AtomicUsize,
    translated: AtomicUsize,
}

impl Log for CacheEvents {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        matches!(
            (metadata.target(), metadata.level()),
            ("wasmtime_cache", Level::Trace) | ("wasmtime_cranelift::compiler", Level::Debug)
        )
    }

    fn log(&self, record: &Record<'_>) {
        if !self.enabled(record.metadata()) {
            return;
        }
        let message = record.args().to_string();
        let counter = match (record.target(), record.level()) {
            ("wasmtime_cache", Level::Trace) if message.starts_with("get_data() for path: ") => {
                &self.lookups
            }
            ("wasmtime_cache", Level::Trace) if message.starts_with("update_data() for path: ") => {
                &self.updates
            }
            ("wasmtime_cranelift::compiler", Level::Debug)
                if message.contains(" translated in ") =>
            {
                &self.translated
            }
            _ => return,
        };
        let _ = counter.fetch_add(1, Ordering::SeqCst);
    }

    fn flush(&self) {}
}

fn sdk(cache: &Path) -> WasmExecutor<HostFunctions> {
    let heap = HeapAllocStrategy::Static { extra_pages: crate::HEAP_PAGES };
    WasmExecutor::builder()
        .with_onchain_heap_alloc_strategy(heap)
        .with_offchain_heap_alloc_strategy(heap)
        .with_max_runtime_instances(crate::LIVE.get() as usize)
        .with_runtime_cache_size(crate::KEPT.get() as u8)
        .with_cache_path(cache)
        .build()
}

#[derive(Debug, PartialEq)]
struct ModuleFile {
    bytes: u64,
    hash: [u8; 32],
    #[cfg(unix)]
    identity: (u64, u64),
}

fn modules(root: &Path) -> BTreeMap<PathBuf, ModuleFile> {
    let mut pending = vec![root.to_path_buf()];
    let mut files = BTreeMap::new();
    while let Some(directory) = pending.pop() {
        for entry in std::fs::read_dir(directory).unwrap() {
            let entry = entry.unwrap();
            let kind = entry.file_type().unwrap();
            let path = entry.path();
            if kind.is_dir() {
                pending.push(path);
            } else if kind.is_file() && path.extension().is_none() {
                // reason: the Wasmtime cache names modules by an unpadded URL-safe base64 SHA-256.
                // Statistics and atomic-write files have extensions and change asynchronously.
                assert_eq!(entry.file_name().len(), 43);
                let metadata = entry.metadata().unwrap();
                #[cfg(unix)]
                let identity = (metadata.dev(), metadata.ino());
                let _ = files.insert(
                    path.strip_prefix(root).unwrap().to_path_buf(),
                    ModuleFile {
                        bytes: metadata.len(),
                        hash: sp_crypto_hashing::blake2_256(&std::fs::read(&path).unwrap()),
                        #[cfg(unix)]
                        identity,
                    },
                );
            }
        }
    }
    files
}
