//! Borrowed storage inputs at independent key lengths, value lengths and call counts, beside
//! the SDK host functions and direct externalities. Every write call starts with empty storage.

use std::borrow::Cow;

use parity_scale_codec::Encode as _;
use shukuzo_executor::Executor;
use sp_core::traits::{CodeExecutor, RuntimeCode, WrappedRuntimeCode};
use sp_externalities::Externalities as _;
use sp_state_machine::BasicExternalities;
use wasmtime::{Caller, Engine, InstancePre, Store};

use crate::{compiled, host, runtime};

const MODULE: &str = r#"(module
    (import "env" "ext_storage_get_version_1" (func $get (param i64) (result i64)))
    (import "env" "ext_storage_set_version_1" (func $set (param i64 i64)))
    (memory (export "memory") 1)
    (global (export "__heap_base") i32 (i32.const 1024))
    (func $key (param $input i32) (param $index i32) (result i64)
        (i32.store
            (i32.add (local.get $input)
                (i32.add (i32.const 8) (i32.load offset=4 (local.get $input))))
            (local.get $index))
        (i64.or
            (i64.extend_i32_u (i32.add (local.get $input) (i32.const 12)))
            (i64.shl (i64.extend_i32_u (i32.load offset=4 (local.get $input)))
                (i64.const 32))))
    (func (export "get") (param $input i32) (param i32) (result i64)
        (local $at i32) (local $value i64)
        (loop $next
            (local.set $value (call $get (call $key (local.get $input) (local.get $at))))
            (local.set $at (i32.add (local.get $at) (i32.const 1)))
            (br_if $next (i32.lt_u (local.get $at) (i32.load (local.get $input)))))
        (local.get $value))
    (func (export "set") (param $input i32) (param i32) (result i64)
        (local $at i32) (local $value i64)
        (local.set $value
            (i64.or
                (i64.extend_i32_u (i32.add (local.get $input)
                    (i32.add (i32.const 12) (i32.load offset=4 (local.get $input)))))
                (i64.shl (i64.extend_i32_u (i32.load offset=8 (local.get $input)))
                    (i64.const 32))))
        (loop $next
            (call $set (call $key (local.get $input) (local.get $at)) (local.get $value))
            (local.set $at (i32.add (local.get $at) (i32.const 1)))
            (br_if $next (i32.lt_u (local.get $at) (i32.load (local.get $input)))))
        (i64.const 0)))"#;

const COUNT: u32 = 256;
const WORK: u32 = 4096;

struct Reads {
    keys: Vec<Vec<u8>>,
    writes: u32,
    reply: Vec<u8>,
}

pub(crate) fn run() {
    let wasm = host::runtime(MODULE);
    let engine = compiled::engine(None);
    let module = wasmtime::Module::new(&engine, &wasm).unwrap();
    let mut linker = wasmtime::Linker::new(&engine);
    let _ = linker
        .func_wrap(
            "env",
            "ext_storage_get_version_1",
            |mut caller: Caller<'_, Reads>, span: u64| -> u64 {
                let memory = caller.get_export("memory").unwrap().into_memory().unwrap();
                let (pointer, length) = sp_runtime_interface::unpack_ptr_and_len(span);
                let key = memory.data(&caller)
                    [pointer as usize..pointer as usize + length as usize]
                    .to_vec();
                caller.data_mut().keys.push(key);
                let reply = caller.data().reply.clone();
                memory.write(&mut caller, 8192, &reply).unwrap();
                sp_runtime_interface::pack_ptr_and_len(8192, reply.len() as u32)
            },
        )
        .unwrap();
    let _ = linker
        .func_wrap(
            "env",
            "ext_storage_set_version_1",
            |mut caller: Caller<'_, Reads>, _: u64, _: u64| {
                caller.data_mut().writes += 1;
            },
        )
        .unwrap();
    let counted = linker.instantiate_pre(&module).unwrap();
    let fetcher = WrappedRuntimeCode(Cow::Borrowed(&wasm));
    let code = runtime::runtime(&fetcher);
    let executor = Executor::try_new(crate::HEAP_PAGES, crate::LIVE, crate::KEPT, None).unwrap();
    let sdk = runtime::sdk();
    for (width, bytes) in [
        (4, Some(32)),
        (32, Some(0)),
        (32, Some(32)),
        (32, Some(4096)),
        (256, Some(32)),
        (4, None),
        (32, None),
        (256, None),
    ] {
        let keys: Vec<_> = (0..COUNT)
            .map(|index| {
                let mut key = vec![0xAB; width];
                key[width - 4..].copy_from_slice(&index.to_le_bytes());
                key
            })
            .collect();
        let value = bytes.map(|bytes| vec![1; bytes]);
        let mut ext = BasicExternalities::new_empty();
        if let Some(value) = &value {
            for key in &keys {
                ext.insert(key.clone(), value.clone());
            }
        }
        for count in [1_u32, 16, COUNT] {
            let keys = &keys[..count as usize];
            let mut input = count.to_le_bytes().to_vec();
            input.extend_from_slice(&(width as u32).to_le_bytes());
            input.extend_from_slice(&0_u32.to_le_bytes());
            input.extend_from_slice(&keys[0]);
            let name = match bytes {
                Some(bytes) => {
                    format!("{count} storage values of {bytes} bytes with {width} byte keys")
                }
                None => format!("{count} missing storage values with {width} byte keys"),
            };
            let iterations = WORK / count;
            check(&engine, &counted, &input, keys, &value);
            assert_eq!(runtime::call(&executor, &mut ext, &code, "get", &input), value.encode());
            assert_eq!(runtime::call(&sdk, &mut ext, &code, "get", &input), value.encode());
            shukuzo_test_utils::bench::bench(
                &format!("read {name} in a runtime"),
                iterations,
                || runtime::call(&executor, &mut ext, &code, "get", &input),
            );
            shukuzo_test_utils::bench::bench(
                &format!("read {name} through the SDK host"),
                iterations,
                || runtime::call(&sdk, &mut ext, &code, "get", &input),
            );
            shukuzo_test_utils::bench::bench(
                &format!("read {name} from the externalities"),
                iterations,
                || {
                    let mut value = None;
                    for key in keys {
                        value = core::hint::black_box(ext.storage(core::hint::black_box(key)));
                    }
                    value.encode()
                },
            );
            if let Some(value) = &value {
                input[8..12].copy_from_slice(&(value.len() as u32).to_le_bytes());
                input.extend_from_slice(value);
                writes(
                    &executor,
                    &code,
                    &input,
                    &format!("write {name} in a runtime"),
                    keys,
                    value,
                    iterations,
                );
                writes(
                    &sdk,
                    &code,
                    &input,
                    &format!("write {name} through the SDK host"),
                    keys,
                    value,
                    iterations,
                );
                let mut states: Vec<_> =
                    (0..=iterations).map(|_| BasicExternalities::new_empty()).collect();
                shukuzo_test_utils::bench::bench(
                    &format!("write {name} to the externalities"),
                    iterations,
                    || {
                        let mut ext = states.pop().unwrap();
                        for key in keys {
                            ext.set_storage(key.clone(), value.clone());
                        }
                        (ext, Vec::<u8>::new())
                    },
                );
            }
        }
    }
}

fn check(
    engine: &Engine,
    pre: &InstancePre<Reads>,
    input: &[u8],
    keys: &[Vec<u8>],
    value: &Option<Vec<u8>>,
) {
    let mut store =
        Store::new(engine, Reads { keys: Vec::new(), writes: 0, reply: value.encode() });
    let (memory, result) = host::invoke(&mut store, pre, "get", 1024, input);
    assert_eq!(store.data().writes, 0);
    assert_eq!(store.data().keys.len(), keys.len(), "storage read count");
    assert_eq!(store.data().keys.as_slice(), keys, "storage read key sequence");
    let (pointer, length) = sp_runtime_interface::unpack_ptr_and_len(result);
    assert_eq!(
        &memory.data(&store)[pointer as usize..pointer as usize + length as usize],
        store.data().reply.as_slice()
    );
}

fn writes(
    executor: &impl CodeExecutor,
    code: &RuntimeCode<'_>,
    input: &[u8],
    name: &str,
    keys: &[Vec<u8>],
    value: &[u8],
    iterations: u32,
) {
    let mut ext = BasicExternalities::new_empty();
    assert_eq!(runtime::call(executor, &mut ext, code, "set", input), [0_u8; 0]);
    for key in keys {
        assert_eq!(ext.storage(key).as_deref(), Some(value));
    }
    let mut states: Vec<_> = (0..=iterations).map(|_| BasicExternalities::new_empty()).collect();
    shukuzo_test_utils::bench::bench(name, iterations, || {
        let mut ext = states.pop().unwrap();
        let output = runtime::call(executor, &mut ext, code, "set", input);
        (ext, output)
    });
}
