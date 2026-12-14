//! Uncached compilation, linking and calls consume independently prepared runtime blobs.

use sc_executor::{HeapAllocStrategy, WasmExecutor};
use sc_executor_common::runtime_blob::RuntimeBlob;
use shukuzo_executor::{Executor, MissingImports};
use sp_state_machine::BasicExternalities;

use crate::HostFunctions;

const CALLS: u32 = 1;

pub(crate) fn run() {
    for heap_pages in [0, crate::HEAP_PAGES] {
        let executor = Executor::try_new(heap_pages, crate::LIVE, crate::KEPT, None).unwrap();
        let heap = HeapAllocStrategy::Static { extra_pages: heap_pages };
        let sdk = WasmExecutor::<HostFunctions>::builder()
            .with_onchain_heap_alloc_strategy(heap)
            .with_offchain_heap_alloc_strategy(heap)
            .with_max_runtime_instances(crate::LIVE.get() as usize)
            .with_runtime_cache_size(crate::KEPT.get() as u8)
            .build();
        for initialized in [0, 4096, 65536] {
            let data = "Z".repeat(initialized);
            for (imports, allow_missing, placement) in [
                ("", false, "known imports"),
                ("", true, "known imports with stubs allowed"),
                (
                    r#"(import "env" "missing" (func $missing (param i32) (result i32)))"#,
                    true,
                    "an unused missing import",
                ),
            ] {
                let wasm = wat::parse_str(format!(r#"(module {imports}
                    (memory (export "memory") {})
                    (global (export "__heap_base") i32 (i32.const {}))
                    (data (i32.const 0) "{data}")
                    (func (export "echo") (param $input i32) (param $length i32) (result i64)
                        (i64.or (i64.extend_i32_u (local.get $input))
                            (i64.shl (i64.extend_i32_u (local.get $length)) (i64.const 32))))
                    (func (export "return") (param $input i32) (param i32) (result i64)
                        (i64.shl (i64.extend_i32_u (i32.load (local.get $input))) (i64.const 32))))"#,
                    (initialized + 2 * 65536 + 2048) / 65536 + 1, initialized + 65536 + 1024,
                )).unwrap();
                let blob = RuntimeBlob::new(&wasm).unwrap();
                assert!(sc_executor::read_embedded_version(&blob).unwrap().is_none());
                for bytes in [0, 32, 4096, 65536] {
                    for method in ["echo", "return"] {
                        let input = if method == "echo" {
                            vec![0xAB; bytes]
                        } else {
                            (bytes as u32).to_le_bytes().to_vec()
                        };
                        let expected = if method == "echo" {
                            input.clone()
                        } else {
                            let mut bytes = vec![0; bytes];
                            let filled = initialized.min(bytes.len());
                            bytes[..filled].fill(b'Z');
                            bytes
                        };
                        let name = format!(
                            "{method} {bytes} bytes through an uncached runtime with {initialized} initialized bytes and {heap_pages} extra heap pages and {placement}"
                        );
                        let mut ext = BasicExternalities::new_empty();
                        let mut blobs: Vec<_> = (0..CALLS + 2).map(|_| blob.clone()).collect();
                        let mut ours = || {
                            executor
                                .uncached_call(
                                    blobs.pop().unwrap(),
                                    &mut ext,
                                    if allow_missing {
                                        MissingImports::Stub
                                    } else {
                                        MissingImports::Reject
                                    },
                                    method,
                                    &input,
                                )
                                .unwrap()
                        };
                        assert_eq!(ours(), expected);
                        shukuzo_test_utils::bench::bench(
                            &format!("{name} in the executor"),
                            CALLS,
                            ours,
                        );
                        assert!(blobs.is_empty());
                        let mut blobs: Vec<_> = (0..CALLS + 2).map(|_| blob.clone()).collect();
                        let mut sdk_call = || {
                            sdk.uncached_call(
                                blobs.pop().unwrap(),
                                &mut ext,
                                allow_missing,
                                method,
                                &input,
                            )
                            .unwrap()
                        };
                        assert_eq!(sdk_call(), expected);
                        shukuzo_test_utils::bench::bench(
                            &format!("{name} with the SDK executor"),
                            CALLS,
                            sdk_call,
                        );
                        assert!(blobs.is_empty());
                    }
                }
            }
        }
    }
}
