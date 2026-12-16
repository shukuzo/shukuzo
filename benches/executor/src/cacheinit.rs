//! Cached executor construction over fresh directory paths.

use std::borrow::Cow;

use sc_executor::{HeapAllocStrategy, WasmExecutor};
use shukuzo_executor::Executor;
use sp_core::traits::{CodeExecutor, RuntimeCode, WrappedRuntimeCode};
use sp_state_machine::BasicExternalities;

use crate::{HostFunctions, host, runtime};

const CALLS: u32 = 4;

pub(crate) fn run() {
    let wasm = host::runtime(
        r#"(module
        (memory (export "memory") 1)
        (global (export "__heap_base") i32 (i32.const 1024))
        (data (i32.const 0) "Z")
        (func (export "answer") (param i32 i32) (result i64) (i64.const 0x100000000)))"#,
    );
    let fetcher = WrappedRuntimeCode(Cow::Borrowed(&wasm));
    let code = runtime::runtime(&fetcher);
    for existing in [false, true] {
        for depth in [0, 4, 16] {
            for route in ["the executor", "the SDK builder"] {
                let temporary = tempfile::Builder::new()
                    .prefix("cacheinit-")
                    .tempdir_in(shukuzo_test_utils::directory::build())
                    .unwrap();
                let mut parent = temporary.path().to_path_buf();
                for _ in 0..depth {
                    parent.push("d");
                }
                std::fs::create_dir_all(&parent).unwrap();
                let paths: Vec<_> =
                    (0..CALLS + 2).map(|index| parent.join(format!("cache-{index:04}"))).collect();
                for path in &paths {
                    assert!(!path.exists());
                    if existing {
                        std::fs::create_dir_all(path.join("wasmtime")).unwrap();
                    }
                }
                let path_bytes = paths[0].as_os_str().len();
                let placement =
                    if existing { "an existing empty directory" } else { "a new directory" };
                let name = format!(
                    "construct {route} with a compile cache in {placement} below {depth} extra directory levels in {path_bytes} path bytes"
                );
                let mut remaining = paths.iter();
                match route {
                    "the executor" => {
                        let mut create = || {
                            Executor::try_new(
                                crate::HEAP_PAGES,
                                crate::LIVE,
                                crate::KEPT,
                                Some(remaining.next().unwrap()),
                            )
                            .unwrap()
                        };
                        check(&create(), &code);
                        shukuzo_test_utils::bench::bench(&name, CALLS, create);
                    }
                    "the SDK builder" => {
                        let mut create = || {
                            let heap = HeapAllocStrategy::Static { extra_pages: crate::HEAP_PAGES };
                            WasmExecutor::<HostFunctions>::builder()
                                .with_onchain_heap_alloc_strategy(heap)
                                .with_offchain_heap_alloc_strategy(heap)
                                .with_max_runtime_instances(crate::LIVE.get() as usize)
                                .with_runtime_cache_size(crate::KEPT.get() as u8)
                                .with_cache_path(remaining.next().unwrap())
                                .build()
                        };
                        check(&create(), &code);
                        shukuzo_test_utils::bench::bench(&name, CALLS, create);
                    }
                    _ => unreachable!("two construction operations"),
                }
                assert_eq!(remaining.len(), 0);
                for path in paths.iter().skip(1) {
                    if existing {
                        assert_eq!(std::fs::read_dir(path.join("wasmtime")).unwrap().count(), 0);
                    } else {
                        assert!(!path.exists());
                    }
                }
            }
        }
    }
}

fn check(executor: &impl CodeExecutor, code: &RuntimeCode<'_>) {
    let mut ext = BasicExternalities::new_empty();
    assert_eq!(runtime::call(executor, &mut ext, code, "answer", &[]), [b'Z']);
}
