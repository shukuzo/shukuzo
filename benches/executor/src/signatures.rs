//! Signature verification over the same signed bytes and public keys through both runtime
//! executors and the native SDK primitive. Signing and module preparation precede measurement.

use core::hint;
use std::borrow::Cow;

use shukuzo_executor::Executor;
use sp_core::traits::{CodeExecutor, RuntimeCode, WrappedRuntimeCode};
use sp_core::{Pair, ecdsa, ed25519, sr25519};
use sp_state_machine::BasicExternalities;

use crate::{host, runtime};

const WORK: u32 = 256;

pub(crate) fn run() {
    let mut imports = String::new();
    let mut exports = String::new();
    for (method, host, signature, public, prehashed) in [
        ("ed25519", "ed25519_verify_version_1", 64, 32, false),
        ("sr25519", "sr25519_verify_version_2", 64, 32, false),
        ("ecdsa", "ecdsa_verify_version_2", 65, 33, false),
        ("ecdsa_prehashed", "ecdsa_verify_prehashed_version_1", 65, 33, true),
    ] {
        let offset = 4 + signature + public;
        let public = 4 + signature;
        let (parameter, message) = if prehashed {
            ("i32", format!("(i32.add (local.get $input) (i32.const {offset}))"))
        } else {
            ("i64", "(local.get $data)".into())
        };
        imports.push_str(&format!(r#"(import "env" "ext_crypto_{host}" (func ${method} (param i32 {parameter} i32) (result i32)))"#));
        exports.push_str(&format!(
            r#"
            (func (export "{method}") (param $input i32) (param $length i32) (result i64)
                (local $at i32) (local $passed i32) (local $data i64)
                (local.set $data
                    (i64.or
                        (i64.extend_i32_u (i32.add (local.get $input) (i32.const {offset})))
                        (i64.shl
                            (i64.extend_i32_u (i32.sub (local.get $length) (i32.const {offset})))
                            (i64.const 32))))
                (loop $next
                    (local.set $passed
                        (i32.add (local.get $passed)
                            (call ${method}
                                (i32.add (local.get $input) (i32.const 4))
                                {message}
                                (i32.add (local.get $input) (i32.const {public})))))
                    (local.set $at (i32.add (local.get $at) (i32.const 1)))
                    (br_if $next (i32.lt_u (local.get $at) (i32.load (local.get $input)))))
                (i32.store (i32.const 0) (local.get $passed))
                (i64.const 0x400000000))
        "#
        ));
    }
    let wasm = host::runtime(&format!(
        r#"(module {imports}
        (memory (export "memory") 1)
        (global (export "__heap_base") i32 (i32.const 1024))
        {exports})"#
    ));
    let fetcher = WrappedRuntimeCode(Cow::Borrowed(&wasm));
    let code = runtime::runtime(&fetcher);
    let executor = Executor::try_new(crate::HEAP_PAGES, crate::LIVE, crate::KEPT, None).unwrap();
    let sdk = runtime::sdk();
    measure::<ed25519::Pair>(
        &Verifier { method: "ed25519", scheme: "Ed25519" },
        &[0, 32, 4096],
        &code,
        &executor,
        &sdk,
        ed25519::Pair::sign,
        |signature, message, public| ed25519::Pair::verify(signature, message, public),
    );
    measure::<sr25519::Pair>(
        &Verifier { method: "sr25519", scheme: "Sr25519" },
        &[0, 32, 4096],
        &code,
        &executor,
        &sdk,
        sr25519::Pair::sign,
        |signature, message, public| sr25519::Pair::verify(signature, message, public),
    );
    measure::<ecdsa::Pair>(
        &Verifier { method: "ecdsa", scheme: "ECDSA" },
        &[0, 32, 4096],
        &code,
        &executor,
        &sdk,
        ecdsa::Pair::sign,
        |signature, message, public| ecdsa::Pair::verify(signature, message, public),
    );
    measure::<ecdsa::Pair>(
        &Verifier { method: "ecdsa_prehashed", scheme: "prehashed ECDSA" },
        &[32],
        &code,
        &executor,
        &sdk,
        |pair, message| pair.sign_prehashed(message.try_into().unwrap()),
        |signature, message, public| {
            ecdsa::Pair::verify_prehashed(signature, message.try_into().unwrap(), public)
        },
    );
}

/// A signature scheme's verification as the runtime exports it.
#[derive(Clone, Copy)]
struct Verifier {
    /// The runtime method and host function suffix that verify a signature.
    method: &'static str,
    /// The scheme as the benchmark names read it.
    scheme: &'static str,
}

fn measure<P: Pair>(
    &Verifier { method, scheme }: &Verifier,
    sizes: &[usize],
    code: &RuntimeCode<'_>,
    executor: &impl CodeExecutor,
    sdk: &impl CodeExecutor,
    sign: fn(&P, &[u8]) -> P::Signature,
    verify: fn(&P::Signature, &[u8], &P::Public) -> bool,
) {
    let pair = P::from_seed_slice(&[7; 32]).unwrap();
    let public = pair.public();
    let another = P::from_seed_slice(&[8; 32]).unwrap().public();
    let mut ext = BasicExternalities::new_empty();
    for &bytes in sizes {
        let message = vec![0xAB; bytes];
        let signature = sign(&pair, &message);
        for (name, public, valid) in [("the signing", &public, true), ("another", &another, false)]
        {
            assert_eq!(verify(&signature, &message, public), valid);
            for count in [1_u32, 16, 256] {
                let mut input = count.to_le_bytes().to_vec();
                input.extend_from_slice(signature.as_ref());
                input.extend_from_slice(public.as_ref());
                input.extend_from_slice(&message);
                let native = || {
                    let mut passed = 0_u32;
                    for _ in 0..count {
                        passed += u32::from(hint::black_box(verify(
                            hint::black_box(&signature),
                            hint::black_box(&message),
                            hint::black_box(public),
                        )));
                    }
                    passed.to_le_bytes().to_vec()
                };
                let expected = (if valid { count } else { 0 }).to_le_bytes();
                assert_eq!(native(), expected);
                assert_eq!(runtime::call(executor, &mut ext, code, method, &input), expected);
                assert_eq!(runtime::call(sdk, &mut ext, code, method, &input), expected);
                let name = format!(
                    "verify {count} {scheme} signatures over {bytes} bytes with {name} public key"
                );
                let iterations = WORK / count;
                shukuzo_test_utils::bench::bench(
                    &format!("{name} in a runtime"),
                    iterations,
                    || runtime::call(executor, &mut ext, code, method, &input),
                );
                shukuzo_test_utils::bench::bench(
                    &format!("{name} through the SDK host"),
                    iterations,
                    || runtime::call(sdk, &mut ext, code, method, &input),
                );
                shukuzo_test_utils::bench::bench(
                    &format!("{name} with sp-core"),
                    iterations,
                    native,
                );
            }
        }
    }
}
