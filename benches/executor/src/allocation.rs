//! Runtime allocation sizes and immediate reuse versus multiple live blocks, beside the same
//! SDK module and `FreeingBumpHeapAllocator` sequence over reusable linear memory.

use std::borrow::Cow;

use sc_allocator::FreeingBumpHeapAllocator;
use shukuzo_executor::Executor;
use sp_core::traits::WrappedRuntimeCode;
use sp_state_machine::BasicExternalities;
use sp_wasm_interface::Pointer;
use wasmtime::{Caller, Engine, InstancePre, Store};

use crate::{compiled, host, runtime};

const MODULE: &str = r#"(module
    (import "env" "ext_allocator_malloc_version_1" (func $malloc (param i32) (result i32)))
    (import "env" "ext_allocator_free_version_1" (func $free (param i32)))
    (memory (export "memory") 1)
    (global (export "__heap_base") i32 (i32.const 1024))
    (func (export "allocate") (param $input i32) (param i32) (result i64)
        (local $at i32) (local $pointer i32) (local $sum i32)
        (loop $next
            (local.set $pointer (call $malloc (i32.load offset=4 (local.get $input))))
            (local.set $sum (i32.add (local.get $sum) (local.get $pointer)))
            (if (i32.load offset=8 (local.get $input))
                (then (i32.store (i32.shl (local.get $at) (i32.const 2)) (local.get $pointer)))
                (else (call $free (local.get $pointer))))
            (local.set $at (i32.add (local.get $at) (i32.const 1)))
            (br_if $next (i32.lt_u (local.get $at) (i32.load (local.get $input)))))
        (if (i32.load offset=8 (local.get $input))
            (then
                (local.set $at (i32.const 0))
                (loop $next
                    (call $free (i32.load (i32.shl (local.get $at) (i32.const 2))))
                    (local.set $at (i32.add (local.get $at) (i32.const 1)))
                    (br_if $next (i32.lt_u (local.get $at) (i32.load (local.get $input)))))))
        (i32.store (i32.const 0) (local.get $sum))
        (i64.const 0x400000000)))"#;

const COUNT: usize = 256;
const WORK: u32 = 4096;

#[derive(Debug, PartialEq, Eq)]
enum Event {
    Allocate { bytes: u32, pointer: u32 },
    Free(u32),
}

pub(crate) fn run() {
    let wasm = host::runtime(MODULE);
    let engine = compiled::engine(None);
    let module = wasmtime::Module::new(&engine, &wasm).unwrap();
    let mut linker = wasmtime::Linker::new(&engine);
    let _ = linker
        .func_wrap(
            "env",
            "ext_allocator_malloc_version_1",
            |mut caller: Caller<'_, Vec<Event>>, bytes: u32| -> u32 {
                let pointer = 4096 + 8 * caller.data().len() as u32;
                caller.data_mut().push(Event::Allocate { bytes, pointer });
                pointer
            },
        )
        .unwrap();
    let _ = linker
        .func_wrap(
            "env",
            "ext_allocator_free_version_1",
            |mut caller: Caller<'_, Vec<Event>>, pointer: u32| {
                caller.data_mut().push(Event::Free(pointer));
            },
        )
        .unwrap();
    let counted = linker.instantiate_pre(&module).unwrap();
    let fetcher = WrappedRuntimeCode(Cow::Borrowed(&wasm));
    let code = runtime::runtime(&fetcher);
    let executor = Executor::try_new(crate::HEAP_PAGES, crate::LIVE, crate::KEPT, None).unwrap();
    let sdk = runtime::sdk();
    let mut ext = BasicExternalities::new_empty();
    let mut memory = host::Plain(vec![0; 32 * 65536]);
    let mut pointers = vec![Pointer::new(0); COUNT];
    for live in [false, true] {
        let pattern = if live { "held together" } else { "reused immediately" };
        for bytes in [0_u32, 32, 4096] {
            for count in [1_u32, 16, COUNT as u32] {
                let mut input = count.to_le_bytes().to_vec();
                input.extend_from_slice(&bytes.to_le_bytes());
                input.extend_from_slice(&u32::from(live).to_le_bytes());
                check(&engine, &counted, &input, count, bytes, live);
                let mut direct =
                    || allocate(&mut memory, &mut pointers, &input, count, bytes, live);
                let expected = direct();
                assert_eq!(runtime::call(&executor, &mut ext, &code, "allocate", &input), expected);
                assert_eq!(runtime::call(&sdk, &mut ext, &code, "allocate", &input), expected);
                let operation =
                    format!("allocate and free {count} blocks of {bytes} bytes {pattern}");
                let iterations = WORK / count;
                shukuzo_test_utils::bench::bench(
                    &format!("{operation} in a runtime"),
                    iterations,
                    || runtime::call(&executor, &mut ext, &code, "allocate", &input),
                );
                shukuzo_test_utils::bench::bench(
                    &format!("{operation} through the SDK host"),
                    iterations,
                    || runtime::call(&sdk, &mut ext, &code, "allocate", &input),
                );
                shukuzo_test_utils::bench::bench(
                    &format!("{operation} with the SDK allocator"),
                    iterations,
                    direct,
                );
            }
        }
    }
}

fn check(
    engine: &Engine,
    pre: &InstancePre<Vec<Event>>,
    input: &[u8],
    count: u32,
    bytes: u32,
    live: bool,
) {
    let mut store = Store::new(engine, Vec::new());
    let (memory, result) = host::invoke(&mut store, pre, "allocate", 1024, input);
    let mut expected = Vec::with_capacity(2 * count as usize);
    let mut sum = 0_u32;
    for at in 0..count {
        let pointer = 4096 + if live { 8 } else { 16 } * at;
        sum = sum.wrapping_add(pointer);
        expected.push(Event::Allocate { bytes, pointer });
        if !live {
            expected.push(Event::Free(pointer));
        }
    }
    if live {
        for at in 0..count {
            expected.push(Event::Free(4096 + 8 * at));
        }
    }
    assert_eq!(store.data().len(), 2 * count as usize, "allocator event count");
    assert_eq!(store.data(), &expected, "allocator event order");
    let (pointer, length) = sp_runtime_interface::unpack_ptr_and_len(result);
    assert_eq!(
        &memory.data(&store)[pointer as usize..pointer as usize + length as usize],
        sum.to_le_bytes()
    );
}

fn allocate(
    memory: &mut host::Plain,
    pointers: &mut [Pointer<u8>],
    input: &[u8],
    count: u32,
    bytes: u32,
    live: bool,
) -> Vec<u8> {
    let mut heap = FreeingBumpHeapAllocator::new(1024);
    let input_pointer = usize::from(heap.allocate(memory, input.len() as u32).unwrap());
    memory.0[input_pointer..input_pointer + input.len()].copy_from_slice(input);
    let mut sum = 0_u32;
    for slot in &mut pointers[..count as usize] {
        let pointer = heap.allocate(memory, core::hint::black_box(bytes)).unwrap();
        sum = sum.wrapping_add(u32::from(pointer));
        if live {
            *slot = pointer;
        } else {
            heap.deallocate(memory, pointer).unwrap();
        }
    }
    if live {
        for &pointer in &pointers[..count as usize] {
            heap.deallocate(memory, pointer).unwrap();
        }
    }
    sum.to_le_bytes().to_vec()
}
