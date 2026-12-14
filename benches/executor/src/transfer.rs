//! Complete runtime-shaped calls with independent input and output lengths and initialized
//! memory sizes. The direct Wasmtime call uses the same heap, input allocation and output copy.

use std::borrow::Cow;

use sc_allocator::FreeingBumpHeapAllocator;
use sc_executor_common::runtime_blob::RuntimeBlob;
use sc_executor_common::wasm_runtime::HeapAllocStrategy;
use shukuzo_executor::Executor;
use sp_core::traits::WrappedRuntimeCode;
use sp_state_machine::BasicExternalities;
use wasmtime::{Engine, InstancePre, Store};

use crate::{compiled, host, runtime};

const PAGE: usize = 65536;
const CALLS: u32 = 1024;

pub(crate) fn run() {
    let executor = Executor::try_new(crate::HEAP_PAGES, crate::LIVE, crate::KEPT, None).unwrap();
    let sdk = runtime::sdk();
    let engine = compiled::engine(None);
    let mut ext = BasicExternalities::new_empty();
    for pages in [0, 1, 16] {
        let initialized = "Z".repeat(pages * PAGE);
        let module = format!(
            r#"(module
                (memory (export "memory") {})
                (global (export "__heap_base") i32 (i32.const {}))
                (data (i32.const 0) "{initialized}")
                (func (export "empty") (param i32 i32) (result i64) (i64.const 0))
                (func (export "echo") (param $input i32) (param $length i32) (result i64)
                    (i64.or (i64.extend_i32_u (local.get $input))
                        (i64.shl (i64.extend_i32_u (local.get $length)) (i64.const 32))))
                (func (export "return") (param $input i32) (param i32) (result i64)
                    (i64.shl (i64.extend_i32_u (i32.load (local.get $input))) (i64.const 32)))
                (func $dirty (export "dirty") (param $input i32) (param i32) (result i64)
                    (local $at i32) (local $pointer i32)
                    (block $done (loop $next
                        (br_if $done (i32.ge_u (local.get $at) (i32.load (local.get $input))))
                        (local.set $pointer (i32.shl (local.get $at) (i32.const 16)))
                        (i32.store8 (local.get $pointer)
                            (i32.xor (i32.load8_u (local.get $pointer)) (i32.const 255)))
                        (local.set $at (i32.add (local.get $at) (i32.const 1)))
                        (br $next)))
                    (i64.const 0x100000000))
                (func (export "dirty_pages") (param $input i32) (param $length i32) (result i64)
                    (drop (call $dirty (local.get $input) (local.get $length)))
                    (i64.const {})))"#,
            pages + 2,
            (pages + 1) * PAGE + 1024,
            ((pages + 1) * PAGE) as u64 * (1_u64 << 32),
        );
        let wasm = host::runtime(&module);
        let fetcher = WrappedRuntimeCode(Cow::Borrowed(&wasm));
        let code = runtime::runtime(&fetcher);
        let mut blob = RuntimeBlob::new(&wasm).unwrap();
        blob.convert_memory_import_into_export().unwrap();
        blob.setup_memory_according_to_heap_alloc_strategy(HeapAllocStrategy::Static {
            extra_pages: crate::HEAP_PAGES,
        })
        .unwrap();
        let module = wasmtime::Module::new(&engine, blob.serialize()).unwrap();
        let pre = wasmtime::Linker::<()>::new(&engine).instantiate_pre(&module).unwrap();
        let mut measure = |method: &str, input: &[u8], expected: &[u8], name: &str| {
            for _ in 0..2 {
                if method == "dirty" {
                    check_dirty(
                        &runtime::call(&executor, &mut ext, &code, "dirty_pages", input),
                        pages,
                    );
                    check_dirty(&runtime::call(&sdk, &mut ext, &code, "dirty_pages", input), pages);
                    check_dirty(&direct(&engine, &pre, "dirty_pages", input), pages);
                }
                assert_eq!(runtime::call(&executor, &mut ext, &code, method, input), expected);
                assert_eq!(runtime::call(&sdk, &mut ext, &code, method, input), expected);
                assert_eq!(direct(&engine, &pre, method, input), expected);
            }
            shukuzo_test_utils::bench::bench(&format!("{name} in a runtime"), CALLS, || {
                runtime::call(&executor, &mut ext, &code, method, input)
            });
            shukuzo_test_utils::bench::bench(
                &format!("{name} with the SDK executor"),
                CALLS,
                || runtime::call(&sdk, &mut ext, &code, method, input),
            );
            shukuzo_test_utils::bench::bench(&format!("{name} with Wasmtime"), CALLS, || {
                direct(&engine, &pre, method, input)
            });
        };
        measure("empty", &[], &[], &format!("call an empty export with {pages} initialized pages"));
        let byte = if pages == 0 { 0 } else { b'Z' };
        for bytes in [0, 32, 4096, PAGE] {
            let input = vec![0xAB; bytes];
            measure(
                "echo",
                &input,
                &input,
                &format!("echo {bytes} bytes with {pages} initialized pages"),
            );
            measure(
                "return",
                &(bytes as u32).to_le_bytes(),
                &vec![byte; bytes],
                &format!("return {bytes} bytes with {pages} initialized pages"),
            );
        }
        measure(
            "dirty",
            &(pages as u32).to_le_bytes(),
            &[if pages == 0 { byte } else { byte ^ 255 }],
            &format!("dirty {pages} initialized pages"),
        );
    }
}

fn check_dirty(output: &[u8], pages: usize) {
    assert_eq!(output.len(), (pages + 1) * PAGE);
    for (at, page) in output.as_chunks::<PAGE>().0.iter().enumerate() {
        let byte = if at < pages { b'Z' } else { 0 };
        let first = if at < pages { byte ^ 255 } else { byte };
        assert_eq!(page[0], first, "dirty page {at}");
        assert!(page[1..].iter().all(|&value| value == byte), "unchanged bytes in page {at}");
    }
}

fn direct(engine: &Engine, pre: &InstancePre<()>, method: &str, input: &[u8]) -> Vec<u8> {
    let mut store = Store::new(engine, ());
    let instance = pre.instantiate(&mut store).unwrap();
    let memory = instance.get_memory(&mut store, "memory").unwrap();
    let heap_base =
        instance.get_global(&mut store, "__heap_base").unwrap().get(&mut store).i32().unwrap()
            as u32;
    let entry = instance.get_typed_func::<(u32, u32), u64>(&mut store, method).unwrap();
    let mut heap = FreeingBumpHeapAllocator::new(heap_base);
    let pointer =
        heap.allocate(&mut Linear(memory.data_mut(&mut store)), input.len() as u32).unwrap();
    memory.write(&mut store, usize::from(pointer), input).unwrap();
    let result = entry.call(&mut store, (pointer.into(), input.len() as u32)).unwrap();
    let (pointer, length) = sp_runtime_interface::unpack_ptr_and_len(result);
    memory.data(&store)[pointer as usize..pointer as usize + length as usize].to_vec()
}

struct Linear<'a>(&'a mut [u8]);

impl sc_allocator::Memory for Linear<'_> {
    fn with_access_mut<R>(&mut self, run: impl FnOnce(&mut [u8]) -> R) -> R {
        run(self.0)
    }

    fn with_access<R>(&self, run: impl FnOnce(&[u8]) -> R) -> R {
        run(self.0)
    }

    fn grow(&mut self, _: u32) -> Result<(), ()> {
        Err(())
    }

    fn pages(&self) -> u32 {
        (self.0.len() / PAGE) as u32
    }

    fn max_pages(&self) -> Option<u32> {
        Some(self.pages())
    }
}
