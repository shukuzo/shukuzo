//! Compressed and uncompressed ECDSA recovery, including encoded errors, through both runtime
//! executors and the SDK's native body. The input and final encoded result are identical.

use core::hint;
use std::borrow::Cow;

use parity_scale_codec::Encode as _;
use shukuzo_executor::Executor;
use sp_core::traits::{CodeExecutor, RuntimeCode, WrappedRuntimeCode};
use sp_core::{Pair as _, ecdsa};
use sp_io::EcdsaVerifyError;
use sp_state_machine::BasicExternalities;

use crate::runtime;

const WORK: u32 = 256;

type Recover<const N: usize> = fn(&[u8; 65], &[u8; 32]) -> Result<[u8; N], EcdsaVerifyError>;

pub(crate) fn run() {
    let mut imports = String::new();
    let mut exports = String::new();
    for (method, name) in [
        ("uncompressed", "secp256k1_ecdsa_recover_version_2"),
        ("compressed", "secp256k1_ecdsa_recover_compressed_version_2"),
    ] {
        imports.push_str(&format!(
            r#"(import "env" "ext_crypto_{name}" (func ${method} (param i32 i32) (result i64)))"#
        ));
        exports.push_str(&format!(
            r#"
            (func (export "{method}") (param $input i32) (param $length i32) (result i64)
                (local $at i32) (local $result i64)
                (loop $next
                    (local.set $result
                        (call ${method}
                            (i32.add (local.get $input) (i32.const 4))
                            (i32.add (local.get $input) (i32.const 69))))
                    (local.set $at (i32.add (local.get $at) (i32.const 1)))
                    (br_if $next (i32.lt_u (local.get $at) (i32.load (local.get $input)))))
                (local.get $result))
        "#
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
    measure::<64>("uncompressed", sp_io::crypto::secp256k1_ecdsa_recover, &code, &executor, &sdk);
    measure::<33>(
        "compressed",
        sp_io::crypto::secp256k1_ecdsa_recover_compressed,
        &code,
        &executor,
        &sdk,
    );
}

fn measure<const N: usize>(
    form: &'static str,
    recover: Recover<N>,
    code: &RuntimeCode<'_>,
    executor: &impl CodeExecutor,
    sdk: &impl CodeExecutor,
) {
    let pair = ecdsa::Pair::from_seed(&[7; 32]);
    let message = [0xAB; 32];
    let signature = pair.sign_prehashed(&message).to_raw();
    assert!(signature[64] < 2);
    let mut ethereum = signature;
    ethereum[64] += 27;
    let mut invalid_id = signature;
    invalid_id[64] = 255;
    let mut overflowing = [0xFF; 65];
    overflowing[64] = 0;
    let mut ext = BasicExternalities::new_empty();
    for (case, signature) in [
        ("a valid signature", signature),
        ("a recovery id of 27 or 28", ethereum),
        ("an invalid recovery id", invalid_id),
        ("overflowing scalars", overflowing),
        ("zero scalars", [0; 65]),
    ] {
        let expected = recover(&signature, &message).encode();
        for count in [1_u32, 16, 256] {
            let mut input = count.to_le_bytes().to_vec();
            input.extend_from_slice(&signature);
            input.extend_from_slice(&message);
            let native = || {
                let mut result = Vec::new();
                for _ in 0..count {
                    result = hint::black_box(
                        recover(hint::black_box(&signature), hint::black_box(&message)).encode(),
                    );
                }
                result
            };
            assert_eq!(runtime::call(executor, &mut ext, code, form, &input), expected);
            let name = format!("recover {count} {form} ECDSA keys from {case}");
            let iterations = WORK / count;
            shukuzo_test_utils::bench::bench(&format!("{name} in a runtime"), iterations, || {
                runtime::call(executor, &mut ext, code, form, &input)
            });
            shukuzo_test_utils::bench::bench(
                &format!("{name} through the SDK host"),
                iterations,
                || runtime::call(sdk, &mut ext, code, form, &input),
            );
            shukuzo_test_utils::bench::bench(
                &format!("{name} with native SDK crypto and the codec"),
                iterations,
                native,
            );
        }
    }
}
