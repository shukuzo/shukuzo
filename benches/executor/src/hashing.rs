//! The runtime's `twox_128` host call at independent byte lengths and call counts, beside the
//! identical SDK runtime call and the native primitive on the same bytes.

use std::borrow::Cow;

use shukuzo_executor::Executor;
use sp_core::traits::WrappedRuntimeCode;
use sp_state_machine::BasicExternalities;

use crate::{host, runtime};

const MODULE: &str = r#"(module
    (import "env" "ext_hashing_twox_128_version_1" (func $hash (param i64) (result i32)))
    (memory (export "memory") 1)
    (global (export "__heap_base") i32 (i32.const 1024))
    (func (export "hash") (param $input i32) (param $length i32) (result i64)
        (local $at i32) (local $digest i32) (local $data i64)
        (local.set $data
            (i64.or
                (i64.extend_i32_u (i32.add (local.get $input) (i32.const 4)))
                (i64.shl
                    (i64.extend_i32_u (i32.sub (local.get $length) (i32.const 4)))
                    (i64.const 32))))
        (loop $next
            (local.set $digest (call $hash (local.get $data)))
            (local.set $at (i32.add (local.get $at) (i32.const 1)))
            (br_if $next (i32.lt_u (local.get $at) (i32.load (local.get $input)))))
        (i64.or (i64.const 0x1000000000) (i64.extend_i32_u (local.get $digest)))))"#;

const WORK: u32 = 4096;

pub(crate) fn run() {
    let wasm = host::runtime(MODULE);
    let fetcher = WrappedRuntimeCode(Cow::Borrowed(&wasm));
    let code = runtime::runtime(&fetcher);
    let executor = Executor::try_new(crate::HEAP_PAGES, crate::LIVE, crate::KEPT, None).unwrap();
    let sdk = runtime::sdk();
    let mut ext = BasicExternalities::new_empty();
    for bytes in [0, 32, 4096] {
        let data = vec![0xAB; bytes];
        let expected = sp_crypto_hashing::twox_128(&data);
        for count in [1_u32, 16, 256] {
            let mut input = count.to_le_bytes().to_vec();
            input.extend_from_slice(&data);
            assert_eq!(runtime::call(&executor, &mut ext, &code, "hash", &input), expected);
            let operation = format!("hash {bytes} bytes {count} times with twox_128");
            let iterations = WORK / count;
            shukuzo_test_utils::bench::bench(
                &format!("{operation} in a runtime"),
                iterations,
                || runtime::call(&executor, &mut ext, &code, "hash", &input),
            );
            shukuzo_test_utils::bench::bench(
                &format!("{operation} through the SDK host"),
                iterations,
                || runtime::call(&sdk, &mut ext, &code, "hash", &input),
            );
            shukuzo_test_utils::bench::bench(
                &format!("{operation} with sp-crypto-hashing"),
                iterations,
                || {
                    let mut digest = [0; 16];
                    for _ in 0..count {
                        digest = core::hint::black_box(sp_crypto_hashing::twox_128(
                            core::hint::black_box(&data),
                        ));
                    }
                    digest.to_vec()
                },
            );
        }
    }
}
