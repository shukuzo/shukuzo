//! A crafted runtime's calls through the executor: one that does nothing, beside wasmtime
//! instantiating and calling an empty export and calling one instance's again; and one, a hundred
//! and ten thousand storage reads, storage writes and allocations, each beside the same work on
//! the externalities or the SDK's allocator directly, so the difference is the host functions'.

use std::borrow::Cow;

use parity_scale_codec::Encode as _;
use sc_allocator::FreeingBumpHeapAllocator;
use sc_executor_common::runtime_blob::RuntimeBlob;
use sc_executor_common::wasm_runtime::HeapAllocStrategy;
use shukuzo_executor::Executor;
use sp_core::traits::{CodeExecutor, RuntimeCode, WrappedRuntimeCode};
use sp_externalities::Externalities as _;
use sp_state_machine::BasicExternalities;

use crate::compiled;
use crate::runtime::{self, call};

/// The crafted runtime: each loop runs the count its input holds; keys are the 28 bytes at 0 and
/// the loop's index after them, the value the 32 bytes at 32.
const MODULE: &str = r#"(module
    (import "env" "ext_storage_get_version_1" (func $get (param i64) (result i64)))
    (import "env" "ext_storage_set_version_1" (func $set (param i64 i64)))
    (import "env" "ext_allocator_malloc_version_1" (func $malloc (param i32) (result i32)))
    (import "env" "ext_allocator_free_version_1" (func $free (param i32)))
    (memory (export "memory") 1)
    (global (export "__heap_base") i32 (i32.const 1024))
    (data (i32.const 0) "\ab\ab\ab\ab\ab\ab\ab\ab\ab\ab\ab\ab\ab\ab\ab\ab\ab\ab\ab\ab\ab\ab\ab\ab\ab\ab\ab\ab")
    (data (i32.const 32) "\01\01\01\01\01\01\01\01\01\01\01\01\01\01\01\01\01\01\01\01\01\01\01\01\01\01\01\01\01\01\01\01")
    (func (export "empty") (param i32 i32) (result i64) (i64.const 0))
    (func (export "read") (param $input i32) (param i32) (result i64) (local $at i32)
        (block $done (loop $next
            (br_if $done (i32.ge_u (local.get $at) (i32.load (local.get $input))))
            (i32.store (i32.const 28) (local.get $at))
            (drop (call $get (i64.const 0x2000000000)))
            (local.set $at (i32.add (local.get $at) (i32.const 1)))
            (br $next)))
        (i64.const 0))
    (func (export "write") (param $input i32) (param i32) (result i64) (local $at i32)
        (block $done (loop $next
            (br_if $done (i32.ge_u (local.get $at) (i32.load (local.get $input))))
            (i32.store (i32.const 28) (local.get $at))
            (call $set (i64.const 0x2000000000) (i64.const 0x2000000020))
            (local.set $at (i32.add (local.get $at) (i32.const 1)))
            (br $next)))
        (i64.const 0))
    (func (export "allocate") (param $input i32) (param i32) (result i64) (local $at i32)
        (block $done (loop $next
            (br_if $done (i32.ge_u (local.get $at) (i32.load (local.get $input))))
            (call $free (call $malloc (i32.const 32)))
            (local.set $at (i32.add (local.get $at) (i32.const 1)))
            (br $next)))
        (i64.const 0)))"#;

const COUNTS: [u32; 3] = [1, 100, 10_000];
/// The reads, writes or allocations each line makes over all its calls.
const WORK: u32 = 10_000;

fn key(index: u32) -> Vec<u8> {
    let mut key = vec![0xAB; 28];
    key.extend(index.to_le_bytes());
    key
}

/// `module` as a runtime's build leaves it, its version in a `runtime_version` custom section.
pub(crate) fn runtime(module: &str) -> Vec<u8> {
    let mut wasm = wat::parse_str(module).expect("crafted module");
    let mut content = vec![15];
    content.extend(b"runtime_version");
    content.extend(sp_version::RuntimeVersion::default().encode());
    wasm.push(0);
    let mut length = content.len();
    while length >= 0x80 {
        wasm.push((length & 0x7F) as u8 | 0x80);
        length >>= 7;
    }
    wasm.push(length as u8);
    wasm.extend(content);
    wasm
}

/// A module whose host functions count their calls, prepared once on its engine.
pub(crate) struct Counted<'module, T: 'static> {
    /// The engine the module was compiled on.
    pub engine: &'module wasmtime::Engine,
    /// The module with the counting host functions linked.
    pub pre: &'module wasmtime::InstancePre<T>,
}

pub(crate) fn invoke<T: 'static>(
    store: &mut wasmtime::Store<T>,
    pre: &wasmtime::InstancePre<T>,
    method: &str,
    pointer: u32,
    input: &[u8],
) -> (wasmtime::Memory, u64) {
    let instance = pre.instantiate(&mut *store).unwrap();
    let memory = instance.get_memory(&mut *store, "memory").unwrap();
    memory.write(&mut *store, pointer as usize, input).unwrap();
    let entry = instance.get_typed_func::<(u32, u32), u64>(&mut *store, method).unwrap();
    let result = entry.call(&mut *store, (pointer, input.len() as u32)).unwrap();
    (memory, result)
}

/// sc-allocator's memory over a plain buffer, as a runtime's linear memory of `pages` pages.
pub(crate) struct Plain(pub Vec<u8>);

impl sc_allocator::Memory for Plain {
    fn with_access_mut<R>(&mut self, run: impl FnOnce(&mut [u8]) -> R) -> R {
        run(&mut self.0)
    }

    fn with_access<R>(&self, run: impl FnOnce(&[u8]) -> R) -> R {
        run(&self.0)
    }

    fn grow(&mut self, _: u32) -> Result<(), ()> {
        Err(())
    }

    fn pages(&self) -> u32 {
        (self.0.len() / 65536) as u32
    }

    fn max_pages(&self) -> Option<u32> {
        Some(self.pages())
    }
}

pub(crate) fn run() {
    let wasm = runtime(MODULE);
    let fetcher = WrappedRuntimeCode(Cow::Borrowed(&wasm));
    let code = runtime::runtime(&fetcher);
    let executor =
        Executor::try_new(crate::HEAP_PAGES, crate::LIVE, crate::KEPT, None).expect("executor");
    check_writes(&executor, &code);
    let mut ext = BasicExternalities::new_empty();
    for index in 0..WORK {
        ext.insert(key(index), vec![1; 32]);
    }
    let keys: Vec<_> = (0..WORK).map(key).collect();
    {
        let mut call = |method: &str, count: u32| {
            let input = count.to_le_bytes();
            call(&executor, &mut ext, &code, method, &input)
        };
        shukuzo_test_utils::bench::bench("call an empty runtime function", WORK, || {
            call("empty", 0)
        });
        for count in COUNTS {
            let calls = WORK / count;
            let read = format!("read {count} storage values");
            shukuzo_test_utils::bench::bench(&format!("{read} in a runtime"), calls, || {
                call("read", count)
            });
            let write = format!("write {count} storage values");
            shukuzo_test_utils::bench::bench(&format!("{write} in a runtime"), calls, || {
                call("write", count)
            });
            let allocate = format!("allocate and free {count} times");
            shukuzo_test_utils::bench::bench(&format!("{allocate} in a runtime"), calls, || {
                call("allocate", count)
            });
        }
    }

    for count in COUNTS {
        let calls = WORK / count;
        shukuzo_test_utils::bench::bench(
            &format!("read {count} storage values from the externalities"),
            calls,
            || {
                for index in 0..count {
                    let _ = core::hint::black_box(ext.storage(&key(index)));
                }
            },
        );
        shukuzo_test_utils::bench::bench(
            &format!("read {count} storage values with prebuilt keys"),
            calls,
            || {
                for key in &keys[..count as usize] {
                    let _ = core::hint::black_box(ext.storage(key));
                }
            },
        );
        shukuzo_test_utils::bench::bench(
            &format!("write {count} storage values to the externalities"),
            calls,
            || {
                for index in 0..count {
                    ext.set_storage(key(index), vec![1; 32]);
                }
            },
        );
        let mut memory = Plain(vec![0; 2 * 65536]);
        shukuzo_test_utils::bench::bench(
            &format!("allocate and free {count} times with the SDK allocator"),
            calls,
            || {
                let mut heap = FreeingBumpHeapAllocator::new(1024);
                for _ in 0..count {
                    let pointer = heap.allocate(&mut memory, 32).expect("allocation");
                    heap.deallocate(&mut memory, pointer).expect("free");
                }
            },
        );
    }

    let engine = wasmtime::Engine::default();
    let empty = wat::parse_str(r#"(module (func (export "empty")))"#).expect("empty module");
    let module = wasmtime::Module::new(&engine, empty).expect("module");
    let instance_pre = wasmtime::Linker::new(&engine).instantiate_pre(&module).expect("instance");
    shukuzo_test_utils::bench::bench(
        "instantiate and call an empty export with wasmtime",
        WORK,
        || {
            let mut store = wasmtime::Store::new(&engine, ());
            let instance = instance_pre.instantiate(&mut store).expect("instance");
            let empty = instance.get_typed_func::<(), ()>(&mut store, "empty");
            empty.expect("export").call(&mut store, ()).expect("call")
        },
    );
    let mut store = wasmtime::Store::new(&engine, ());
    let instance = instance_pre.instantiate(&mut store).expect("instance");
    let empty = instance.get_typed_func::<(), ()>(&mut store, "empty").expect("export");
    shukuzo_test_utils::bench::bench(
        "call an empty export of one instance with wasmtime",
        WORK,
        || empty.call(&mut store, ()).expect("call"),
    );

    pooled(&wasm);
}

fn check_writes(executor: &impl CodeExecutor, code: &RuntimeCode<'_>) {
    for count in COUNTS {
        let mut ext = BasicExternalities::new_empty();
        for index in 0..count {
            ext.insert(key(index), vec![0x11; 32]);
        }
        ext.insert(b"untouched".to_vec(), vec![0x33]);
        let answer = call(executor, &mut ext, code, "write", &count.to_le_bytes());
        assert_eq!(answer, Vec::<u8>::new());
        for index in 0..count {
            assert_eq!(ext.storage(&key(index)), Some(vec![1; 32]));
        }
        assert_eq!(ext.storage(b"untouched"), Some(vec![0x33]));
    }
}

fn pooled(wasm: &[u8]) {
    let engine = compiled::engine(None);
    let mut blob = RuntimeBlob::new(wasm).expect("runtime blob");
    blob.convert_memory_import_into_export().expect("memory");
    blob.setup_memory_according_to_heap_alloc_strategy(HeapAllocStrategy::Static {
        extra_pages: crate::HEAP_PAGES,
    })
    .expect("static heap");
    let module = wasmtime::Module::new(&engine, blob.serialize()).expect("module");
    let mut linker = wasmtime::Linker::<()>::new(&engine);
    // reason: the empty export calls none of these imports; the allocation loop measures the
    // same two host transitions without running an allocator.
    let _ =
        linker.func_wrap("env", "ext_storage_get_version_1", |_: u64| 0_u64).expect("get import");
    let _ = linker
        .func_wrap("env", "ext_storage_set_version_1", |_: u64, _: u64| ())
        .expect("set import");
    let _ = linker
        .func_wrap("env", "ext_allocator_malloc_version_1", |size: u32| size)
        .expect("malloc import");
    let _ =
        linker.func_wrap("env", "ext_allocator_free_version_1", |_: u32| ()).expect("free import");
    let instance_pre = linker.instantiate_pre(&module).expect("instance");
    shukuzo_test_utils::bench::bench(
        "instantiate and call with pooled memory and runtime imports",
        WORK,
        || {
            let mut store = wasmtime::Store::new(&engine, ());
            let instance = instance_pre.instantiate(&mut store).expect("instance");
            let empty =
                instance.get_typed_func::<(u32, u32), u64>(&mut store, "empty").expect("export");
            empty.call(&mut store, (0, 0)).expect("call")
        },
    );
    let mut store = wasmtime::Store::new(&engine, ());
    let instance = instance_pre.instantiate(&mut store).expect("instance");
    let memory = instance.get_memory(&mut store, "memory").expect("memory");
    let allocate =
        instance.get_typed_func::<(u32, u32), u64>(&mut store, "allocate").expect("export");
    for count in COUNTS {
        memory.data_mut(&mut store)[1024..1028].copy_from_slice(&count.to_le_bytes());
        shukuzo_test_utils::bench::bench(
            &format!("call two empty host functions {count} times"),
            WORK / count,
            || allocate.call(&mut store, (1024, 4)).expect("call"),
        );
    }
}
