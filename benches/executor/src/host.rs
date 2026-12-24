//! What Wasmtime alone charges for the calls the other groups make: instantiating and calling an
//! empty export on demand and from the executor's pool, calling one instance again, and calls of
//! two empty host functions.

use sc_executor_common::runtime_blob::RuntimeBlob;
use sc_executor_common::wasm_runtime::HeapAllocStrategy;
use shukuzo_executor::Executor;
use wasmtime::{Engine, Linker, Module, Store};

const MODULE: &str = r#"(module
    (import "env" "ext_allocator_malloc_version_1" (func $malloc (param i32) (result i32)))
    (import "env" "ext_allocator_free_version_1" (func $free (param i32)))
    (memory (export "memory") 1)
    (global (export "__heap_base") i32 (i32.const 1024))
    (func (export "empty") (param i32 i32) (result i64) (i64.const 0))
    (func (export "allocate") (param $count i32) (param i32) (result i64) (local $at i32)
        (loop $next
            (call $free (call $malloc (i32.const 32)))
            (local.set $at (i32.add (local.get $at) (i32.const 1)))
            (br_if $next (i32.lt_u (local.get $at) (local.get $count))))
        (i64.const 0)))"#;

const WORK: u32 = 10_000;

pub(crate) fn run() {
    let engine = Engine::default();
    let module =
        Module::new(&engine, wat::parse_str(r#"(module (func (export "empty")))"#).unwrap())
            .unwrap();
    let instance_pre = Linker::new(&engine).instantiate_pre(&module).unwrap();
    shukuzo_test_utils::bench::bench(
        "instantiate and call an empty export with wasmtime",
        WORK,
        || {
            let mut store = Store::new(&engine, ());
            let instance = instance_pre.instantiate(&mut store).unwrap();
            let empty = instance.get_typed_func::<(), ()>(&mut store, "empty").unwrap();
            empty.call(&mut store, ()).unwrap();
        },
    );
    let mut store = Store::new(&engine, ());
    let instance = instance_pre.instantiate(&mut store).unwrap();
    let empty = instance.get_typed_func::<(), ()>(&mut store, "empty").unwrap();
    shukuzo_test_utils::bench::bench(
        "call an empty export of one instance with wasmtime",
        WORK,
        || empty.call(&mut store, ()).unwrap(),
    );
    pooled();
}

fn pooled() {
    let executor = Executor::try_new(crate::HEAP_PAGES, crate::LIVE, crate::KEPT, None).unwrap();
    let engine = executor.engine();
    let mut blob = RuntimeBlob::new(&wat::parse_str(MODULE).unwrap()).unwrap();
    blob.convert_memory_import_into_export().unwrap();
    blob.setup_memory_according_to_heap_alloc_strategy(HeapAllocStrategy::Static {
        extra_pages: crate::HEAP_PAGES,
    })
    .unwrap();
    let module = Module::new(engine, blob.serialize()).unwrap();
    let mut linker = Linker::<()>::new(engine);
    let _ = linker.func_wrap("env", "ext_allocator_malloc_version_1", |size: u32| size).unwrap();
    let _ = linker.func_wrap("env", "ext_allocator_free_version_1", |_: u32| ()).unwrap();
    let instance_pre = linker.instantiate_pre(&module).unwrap();
    shukuzo_test_utils::bench::bench(
        "instantiate and call with pooled memory and runtime imports",
        WORK,
        || {
            let mut store = Store::new(engine, ());
            let instance = instance_pre.instantiate(&mut store).unwrap();
            let empty = instance.get_typed_func::<(u32, u32), u64>(&mut store, "empty").unwrap();
            empty.call(&mut store, (0, 0)).unwrap()
        },
    );
    let mut store = Store::new(engine, ());
    let instance = instance_pre.instantiate(&mut store).unwrap();
    let allocate = instance.get_typed_func::<(u32, u32), u64>(&mut store, "allocate").unwrap();
    for count in [1, 100, WORK] {
        shukuzo_test_utils::bench::bench(
            &format!("call two empty host functions {count} times"),
            WORK / count,
            || allocate.call(&mut store, (count, 0)).unwrap(),
        );
    }
}
