//! Generated hashing host functions over the same guest bytes, beside identical SDK calls
//! and each native digest primitive. One prepared module contains all eight exports.

use std::borrow::Cow;

use shukuzo_executor::Executor;
use sp_core::traits::{CodeExecutor, RuntimeCode, WrappedRuntimeCode};
use sp_state_machine::BasicExternalities;

use crate::runtime;

const WORK: u32 = 4096;

pub(crate) fn run() {
    let mut imports = String::new();
    let mut exports = String::new();
    for (name, bytes) in [
        ("twox_128", 16),
        ("keccak_256", 32),
        ("keccak_512", 64),
        ("sha2_256", 32),
        ("blake2_128", 16),
        ("blake2_256", 32),
        ("twox_256", 32),
        ("twox_64", 8),
    ] {
        imports.push_str(&format!(
            r#"(import "env" "ext_hashing_{name}_version_1" (func ${name} (param i64) (result i32)))"#
        ));
        exports.push_str(&format!(
            r#"(func (export "{name}") (param $input i32) (param $length i32) (result i64)
                (local $at i32) (local $digest i32) (local $data i64)
                (local.set $data
                    (i64.or
                        (i64.extend_i32_u (i32.add (local.get $input) (i32.const 4)))
                        (i64.shl
                            (i64.extend_i32_u (i32.sub (local.get $length) (i32.const 4)))
                            (i64.const 32))))
                (loop $next
                    (local.set $digest (call ${name} (local.get $data)))
                    (local.set $at (i32.add (local.get $at) (i32.const 1)))
                    (br_if $next (i32.lt_u (local.get $at) (i32.load (local.get $input)))))
                (i64.or (i64.shl (i64.const {bytes}) (i64.const 32))
                    (i64.extend_i32_u (local.get $digest))))"#
        ));
    }
    let wasm = runtime::embedded(&format!(
        r#"(module {imports}
            (memory (export "memory") 1)
            (global (export "__heap_base") i32 (i32.const 1024))
            {exports})"#
    ));
    let fetcher = WrappedRuntimeCode(Cow::Borrowed(&wasm));
    let code = runtime::runtime(&fetcher);
    let executor = Executor::try_new(crate::HEAP_PAGES, crate::LIVE, crate::KEPT, None).unwrap();
    let sdk = runtime::sdk(crate::HEAP_PAGES, crate::KEPT, None);
    measure("twox_128", sp_crypto_hashing::twox_128, &code, &executor, &sdk);
    measure("keccak_256", sp_crypto_hashing::keccak_256, &code, &executor, &sdk);
    measure("keccak_512", sp_crypto_hashing::keccak_512, &code, &executor, &sdk);
    measure("sha2_256", sp_crypto_hashing::sha2_256, &code, &executor, &sdk);
    measure("blake2_128", sp_crypto_hashing::blake2_128, &code, &executor, &sdk);
    measure("blake2_256", sp_crypto_hashing::blake2_256, &code, &executor, &sdk);
    measure("twox_256", sp_crypto_hashing::twox_256, &code, &executor, &sdk);
    measure("twox_64", sp_crypto_hashing::twox_64, &code, &executor, &sdk);
}

fn measure<const N: usize>(
    algorithm: &'static str,
    hash: fn(&[u8]) -> [u8; N],
    code: &RuntimeCode<'_>,
    executor: &impl CodeExecutor,
    sdk: &impl CodeExecutor,
) {
    let mut ext = BasicExternalities::new_empty();
    for bytes in [0, 32, 4096] {
        let data = vec![0xAB; bytes];
        let expected = hash(&data);
        for count in [1_u32, 16, 256] {
            let mut input = count.to_le_bytes().to_vec();
            input.extend_from_slice(&data);
            assert_eq!(runtime::call(executor, &mut ext, code, algorithm, &input), expected);
            let name = format!("hash {bytes} bytes {count} times with {algorithm}");
            let iterations = WORK / count;
            shukuzo_test_utils::bench::bench(&format!("{name} in a runtime"), iterations, || {
                runtime::call(executor, &mut ext, code, algorithm, &input)
            });
            shukuzo_test_utils::bench::bench(
                &format!("{name} through the SDK host"),
                iterations,
                || runtime::call(sdk, &mut ext, code, algorithm, &input),
            );
            shukuzo_test_utils::bench::bench(
                &format!("{name} with sp-crypto-hashing"),
                iterations,
                || {
                    let mut digest = [0; N];
                    for _ in 0..count {
                        digest = core::hint::black_box(hash(core::hint::black_box(&data)));
                    }
                    digest.to_vec()
                },
            );
        }
    }
}
