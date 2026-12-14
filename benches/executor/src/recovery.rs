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
use wasmtime::{Caller, Store};

use crate::{compiled, host, runtime};

const WORK: u32 = 256;

type Recover<const N: usize> = fn(&[u8; 65], &[u8; 32]) -> Result<[u8; N], EcdsaVerifyError>;

struct Recoveries {
    form: &'static str,
    calls: u32,
    signature: [u8; 65],
    message: [u8; 32],
    reply: Vec<u8>,
}

pub(crate) fn run() {
    let mut imports = String::new();
    let mut exports = String::new();
    let engine = compiled::engine(None);
    let mut linker = wasmtime::Linker::new(&engine);
    for (method, name) in [
        ("uncompressed", "secp256k1_ecdsa_recover_version_2"),
        ("compressed", "secp256k1_ecdsa_recover_compressed_version_2"),
    ] {
        let _ = linker
            .func_wrap(
                "env",
                &format!("ext_crypto_{name}"),
                move |mut caller: Caller<'_, Recoveries>, signature: u32, message: u32| -> u64 {
                    assert_eq!(caller.data().form, method);
                    let memory = caller.get_export("memory").unwrap().into_memory().unwrap();
                    assert_eq!(
                        &memory.data(&caller)[signature as usize..signature as usize + 65],
                        caller.data().signature
                    );
                    assert_eq!(
                        &memory.data(&caller)[message as usize..message as usize + 32],
                        caller.data().message
                    );
                    caller.data_mut().calls += 1;
                    let reply = caller.data().reply.clone();
                    memory.write(&mut caller, 0, &reply).unwrap();
                    sp_runtime_interface::pack_ptr_and_len(0, reply.len() as u32)
                },
            )
            .unwrap();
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
    let wasm = host::runtime(&format!(
        r#"(module {imports}
        (memory (export "memory") 1)
        (global (export "__heap_base") i32 (i32.const 1024))
        {exports})"#
    ));
    let module = wasmtime::Module::new(&engine, &wasm).unwrap();
    let counted = linker.instantiate_pre(&module).unwrap();
    let checked = &host::Counted { engine: &engine, pre: &counted };
    let fetcher = WrappedRuntimeCode(Cow::Borrowed(&wasm));
    let code = runtime::runtime(&fetcher);
    let executor = Executor::try_new(crate::HEAP_PAGES, crate::LIVE, crate::KEPT, None).unwrap();
    let sdk = runtime::sdk();
    measure::<64>(
        "uncompressed",
        sp_io::crypto::secp256k1_ecdsa_recover,
        &code,
        &executor,
        &sdk,
        checked,
    );
    measure::<33>(
        "compressed",
        sp_io::crypto::secp256k1_ecdsa_recover_compressed,
        &code,
        &executor,
        &sdk,
        checked,
    );
}

fn measure<const N: usize>(
    form: &'static str,
    recover: Recover<N>,
    code: &RuntimeCode<'_>,
    executor: &impl CodeExecutor,
    sdk: &impl CodeExecutor,
    checked: &host::Counted<'_, Recoveries>,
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
    for (case, signature, valid) in [
        ("a valid signature", signature, true),
        ("a recovery id of 27 or 28", ethereum, true),
        ("an invalid recovery id", invalid_id, false),
        ("overflowing scalars", overflowing, false),
        ("zero scalars", [0; 65], false),
    ] {
        let result = recover(&signature, &message);
        if valid {
            let Ok(public) = result else { panic!("valid signed message") };
            assert_eq!(ecdsa::Public::from_full(&public).unwrap(), pair.public());
        } else {
            let _ = result.unwrap_err();
        }
        let expected = recover(&signature, &message).encode();
        for count in [1_u32, 16, 256] {
            let mut input = count.to_le_bytes().to_vec();
            input.extend_from_slice(&signature);
            input.extend_from_slice(&message);
            check(checked, form, &input, &expected);
            let native = || {
                let mut result = Vec::new();
                for _ in 0..count {
                    result = hint::black_box(
                        recover(hint::black_box(&signature), hint::black_box(&message)).encode(),
                    );
                }
                result
            };
            assert_eq!(native(), expected);
            assert_eq!(runtime::call(executor, &mut ext, code, form, &input), expected);
            assert_eq!(runtime::call(sdk, &mut ext, code, form, &input), expected);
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

fn check(
    &host::Counted { engine, pre }: &host::Counted<'_, Recoveries>,
    form: &'static str,
    input: &[u8],
    expected: &[u8],
) {
    let count = u32::from_le_bytes(input[..4].try_into().unwrap());
    let mut store = Store::new(
        engine,
        Recoveries {
            form,
            calls: 0,
            signature: input[4..69].try_into().unwrap(),
            message: input[69..].try_into().unwrap(),
            reply: expected.to_vec(),
        },
    );
    let (memory, result) = host::invoke(&mut store, pre, form, 1024, input);
    assert_eq!(store.data().calls, count, "recovery invocations");
    let (pointer, length) = sp_runtime_interface::unpack_ptr_and_len(result);
    assert_eq!(
        &memory.data(&store)[pointer as usize..pointer as usize + length as usize],
        expected
    );
}
