//! Crafted modules through both executors: every refusal and boundary of the call protocol answers
//! with the SDK executor's exact value.

mod proofs;
mod trie_roots;

use core::assert_matches;
use std::borrow::Cow;
use std::sync::Arc;

use parity_scale_codec::Encode as _;
use parking_lot::Mutex;
use sc_executor::error::Error;
use sc_executor::{RuntimeVersionOf as _, WasmExecutor};
use shukuzo_executor::{Executor, MissingImports, OutputAdmission};
use sp_core::traits::{
    CallContext, CodeExecutor as _, ReadRuntimeVersion as _, WrappedRuntimeCode,
};
use sp_state_machine::{BasicExternalities, ReadOnlyExternalities};

use crate::wasm;

/// An entry point that returns its input.
pub(crate) const ECHO: &str = r#"(func (export "echo") (param $ptr i32) (param $len i32) (result i64)
    (i64.or
        (i64.extend_i32_u (local.get $ptr))
        (i64.shl (i64.extend_i32_u (local.get $len)) (i64.const 32))))"#;

/// A runtime whose `Core_version` returns `answer` from its data.
pub(crate) fn answering(answer: &[u8]) -> String {
    let bytes: String = answer.iter().map(|byte| format!("\\{byte:02x}")).collect();
    format!(
        r#"(data (i32.const 0) "{bytes}")
        (func (export "Core_version") (param i32 i32) (result i64)
            (i64.shl (i64.const {}) (i64.const 32)))"#,
        answer.len()
    )
}

/// The SDK's executor and Shukuzo's, as the node builds them.
struct Pair {
    sdk: WasmExecutor<crate::HostFunctions>,
    ours: Executor,
}

impl Pair {
    fn new() -> Self {
        Self { sdk: crate::sdk(), ours: crate::ours() }
    }

    /// Both executors' answers to `method` of `wasm`, on chain with `heap_pages` or off chain.
    fn call(
        &self,
        wasm: &[u8],
        heap_pages: Option<u64>,
        context: CallContext,
        method: &str,
        data: &[u8],
    ) -> [Result<Vec<u8>, Error>; 2] {
        let fetcher = WrappedRuntimeCode(Cow::Borrowed(wasm));
        let code = wasm::code(&fetcher, heap_pages);
        let mut ext = BasicExternalities::default();
        [
            self.sdk.call(&mut ext, &code, method, data, context).0,
            self.ours.call(&mut ext, &code, method, data, context).0,
        ]
    }

    fn onchain(&self, wasm: &[u8], method: &str, data: &[u8]) -> [Result<Vec<u8>, Error>; 2] {
        self.call(wasm, None, CallContext::Onchain, method, data)
    }

    /// Both executors' `runtime_version` and `read_runtime_version` of `wasm`.
    fn versions(&self, wasm: &[u8]) -> [String; 4] {
        let fetcher = WrappedRuntimeCode(Cow::Borrowed(wasm));
        let code = wasm::code(&fetcher, None);
        let mut ext = BasicExternalities::default();
        [
            format!("{:?}", self.sdk.runtime_version(&mut ext, &code)),
            format!("{:?}", self.ours.runtime_version(&mut ext, &code)),
            format!("{:?}", self.sdk.read_runtime_version(wasm, &mut ext)),
            format!("{:?}", self.ours.read_runtime_version(wasm, &mut ext)),
        ]
    }
}

/// The SDK's answer is `expected`, and Shukuzo's is the SDK's.
fn assert_answers(answers: [Result<Vec<u8>, Error>; 2], expected: &str) {
    let [sdk, ours] = answers.map(|answer| format!("{answer:?}"));
    assert_eq!(sdk, expected);
    assert_eq!(ours, sdk);
}

/// The SDK's answer is an error whose debug form starts with `prefix`, and Shukuzo's is the SDK's.
/// Returns that form.
fn assert_refusals(answers: [Result<Vec<u8>, Error>; 2], prefix: &str) -> String {
    let [sdk, ours] = answers.map(|answer| format!("{answer:?}"));
    assert!(sdk.starts_with(prefix), "{sdk}");
    assert_eq!(ours, sdk);
    sdk
}

#[test]
fn memory_forms_answer_as_the_sdk() {
    let pair = Pair::new();
    let input = b"forms";
    let success = format!("{:?}", Ok::<_, Error>(input.to_vec()));
    let unexported = r#"Err(Other("memory is not exported under `memory` name"))"#;
    for (field, expected) in [
        (wasm::MEMORY, success.as_str()),
        (r#"(import "env" "memory" (memory 1))"#, success.as_str()),
        (r#"(import "env" "heap" (memory 1))"#, unexported),
        ("(memory 1)", unexported),
        (
            r#"(memory 1)
(global (export "memory") i32 (i32.const 0))"#,
            r#"Err(Other("the `memory` export should have memory type"))"#,
        ),
    ] {
        assert_answers(
            pair.onchain(&wasm::runtime(&[field, wasm::HEAP_BASE, ECHO]), "echo", input),
            expected,
        );
    }
}

#[test]
fn heap_base_forms_answer_as_the_sdk() {
    let pair = Pair::new();
    for (field, expected) in [
        ("", r#"Err(Other("__heap_base is not found"))"#),
        (r#"(func (export "__heap_base"))"#, r#"Err(Other("__heap_base is not a global"))"#),
        (
            r#"(global (export "__heap_base") i64 (i64.const 1024))"#,
            r#"Err(Other("__heap_base is not a i32"))"#,
        ),
    ] {
        assert_answers(
            pair.onchain(&wasm::runtime(&[wasm::MEMORY, field, ECHO]), "echo", &[]),
            expected,
        );
    }
}

#[test]
fn entry_point_forms_answer_as_the_sdk() {
    let pair = Pair::new();
    for (field, expected) in [
        ("", r#"Err(Other("Exported method echo is not found"))"#),
        (
            r#"(global (export "echo") i32 (i32.const 0))"#,
            r#"Err(Other("Export echo is not a function"))"#,
        ),
        (
            r#"(func (export "echo") (param i32) (result i64) (i64.const 0))"#,
            r#"Err(Other("Exported function 'echo' has invalid signature."))"#,
        ),
    ] {
        assert_answers(
            pair.onchain(&wasm::runtime(&[wasm::MEMORY, wasm::HEAP_BASE, field]), "echo", &[]),
            expected,
        );
    }
}

/// The SDK resolves the entry point before it builds an allocator from `__heap_base`
/// (`runtime.rs:169-173`), so a hostile heap base is never reached for a missing method.
#[test]
fn a_hostile_heap_base_answers_as_the_sdk() {
    let pair = Pair::new();
    let hostile = r#"(global (export "__heap_base") i32 (i32.const -1))"#;
    assert_answers(
        pair.onchain(&wasm::runtime(&[wasm::MEMORY, hostile]), "echo", &[]),
        r#"Err(Other("Exported method echo is not found"))"#,
    );
    assert_answers(
        pair.onchain(&wasm::runtime(&[wasm::MEMORY, hostile, ECHO]), "echo", &[]),
        r#"Err(RuntimePanicked("attempt to multiply with overflow"))"#,
    );
}

#[test]
fn imports_answer_as_the_sdk() {
    let pair = Pair::new();
    for (field, expected) in [
        (
            r#"(import "other" "f" (func))"#,
            r#"Err(RuntimeConstruction(Other("host doesn't provide any imports from non-env module: other:f")))"#,
        ),
        (
            r#"(import "env" "g" (global i32))"#,
            r#"Err(RuntimeConstruction(Other("host doesn't provide any non function imports: env:g")))"#,
        ),
        (
            r#"(import "env" "t" (table 1 funcref))"#,
            r#"Err(RuntimeConstruction(Other("host doesn't provide any non function imports: env:t")))"#,
        ),
        (
            r#"(import "env" "ext_missing_version_1" (func))"#,
            r#"Err(RuntimeConstruction(Other("runtime requires function imports which are not present on the host: 'env:ext_missing_version_1'")))"#,
        ),
    ] {
        assert_answers(
            pair.onchain(
                &wasm::runtime(&[field, wasm::MEMORY, wasm::HEAP_BASE, ECHO]),
                "echo",
                &[],
            ),
            expected,
        );
    }
}

/// A preparation refused for an import the host lacks is held in place of the runtime: every
/// later call returns that refusal as its own value, and the SDK still reads its text. Only that
/// refusal is held.
#[test]
fn a_missing_import_is_held_in_place_of_the_runtime() {
    let pair = Pair::new();
    let missing = wasm::runtime(&[
        r#"(import "env" "ext_missing_version_1" (func))"#,
        wasm::MEMORY,
        wasm::HEAP_BASE,
        ECHO,
    ]);
    let other =
        wasm::runtime(&[r#"(import "other" "f" (func))"#, wasm::MEMORY, wasm::HEAP_BASE, ECHO]);
    let fetcher = WrappedRuntimeCode(Cow::Borrowed(missing.as_slice()));
    let unheld = WrappedRuntimeCode(Cow::Borrowed(other.as_slice()));
    let other = wasm::code(&unheld, None);
    let code = wasm::code(&fetcher, None);
    let mut ext = BasicExternalities::default();
    let failure = pair.ours.execute_call(&mut ext, &code, "echo", &[], CallContext::Onchain);
    let Err(shukuzo_executor::Failure::Unpreparable(refusal)) = failure else {
        panic!("{failure:?}");
    };
    assert_eq!(refusal.imports(), ["env:ext_missing_version_1"]);
    let _ = pair.onchain(&missing, "echo", &[]);
    let failure = pair.ours.execute_call(&mut ext, &code, "echo", &[], CallContext::Onchain);
    let Err(shukuzo_executor::Failure::Unpreparable(again)) = failure else {
        panic!("{failure:?}");
    };
    assert!(Arc::ptr_eq(&again, &refusal));
    for _ in 0..2 {
        let failure = pair.ours.execute_call(&mut ext, &other, "echo", &[], CallContext::Onchain);
        assert!(matches!(failure, Err(shukuzo_executor::Failure::Sdk(_))), "{failure:?}");
    }
    assert_eq!(
        format!("{:?}", pair.ours.call(&mut ext, &code, "echo", &[], CallContext::Onchain).0),
        r#"Err(RuntimeConstruction(Other("runtime requires function imports which are not present on the host: 'env:ext_missing_version_1'")))"#
    );
}

#[test]
fn traps_and_panics_answer_as_the_sdk() {
    let pair = Pair::new();
    let _ = assert_refusals(
        pair.onchain(
            &wasm::runtime(&[
                wasm::MEMORY,
                wasm::HEAP_BASE,
                r#"(func (export "echo") (param i32 i32) (result i64) unreachable)"#,
            ]),
            "echo",
            &[],
        ),
        r#"Err(AbortedDueToTrap(MessageWithBacktrace { message: "wasm trap: wasm `unreachable` instruction executed", backtrace: Some("#,
    );
    let _ = assert_refusals(
        pair.onchain(
            &wasm::runtime(&[
                r#"(import "env" "ext_panic_handler_abort_on_panic_version_1" (func $abort (param i64)))"#,
                wasm::MEMORY,
                wasm::HEAP_BASE,
                r#"(data (i32.const 0) "boom")"#,
                r#"(func (export "echo") (param i32 i32) (result i64)
                    (call $abort (i64.const 0x400000000))
                    unreachable)"#,
            ]),
            "echo",
            &[],
        ),
        r#"Err(AbortedDueToPanic(MessageWithBacktrace { message: "boom", backtrace: Some("#,
    );
    let mangled = "_ZN4core9panicking18panic_bounds_check17h576f605a1331a0a1E";
    let named = wasm::with_func_name(
        wasm::runtime(&[
            wasm::MEMORY,
            wasm::HEAP_BASE,
            &format!(r#"(func (export "{mangled}") (param i32 i32) (result i64) unreachable)"#),
        ]),
        0,
        mangled,
    );
    let demangled = assert_refusals(
        pair.onchain(&named, mangled, &[]),
        r#"Err(AbortedDueToTrap(MessageWithBacktrace { message: "wasm trap: wasm `unreachable` instruction executed", backtrace: Some("#,
    );
    assert!(
        demangled.contains("core::panicking::panic_bounds_check::h576f605a1331a0a1"),
        "{demangled}"
    );
}

#[test]
fn memory_bounds_answer_as_the_sdk() {
    let pair = Pair::new();
    let returning = |answer: &str| {
        wasm::runtime(&[
            wasm::MEMORY,
            wasm::HEAP_BASE,
            &format!(r#"(func (export "echo") (param i32 i32) (result i64) (i64.const {answer}))"#),
        ])
    };
    assert_answers(
        pair.onchain(&returning("0xffffffff00000000"), "echo", &[]),
        "Err(OutputExceedsBounds)",
    );
    assert_answers(
        pair.onchain(&returning("0x00000001ffffffff"), "echo", &[]),
        "Err(OutputExceedsBounds)",
    );
    assert_answers(pair.onchain(&returning("0x0000000000010000"), "echo", &[]), "Ok([])");
    let one_page = wasm::runtime(&[
        r#"(memory (export "memory") 1 1)"#,
        wasm::HEAP_BASE,
        r#"(data (i32.const 65535) "\ab")"#,
        r#"(func (export "last_byte") (param i32 i32) (result i64)
            (i64.const 0x000000010000ffff))
        (func (export "empty_at_end") (param i32 i32) (result i64)
            (i64.const 0x0000000000010000))
        (func (export "empty_past_end") (param i32 i32) (result i64)
            (i64.const 0x0000000000010001))
        (func (export "at_end") (param i32 i32) (result i64)
            (i64.const 0x0000000100010000))
        (func (export "across_end") (param i32 i32) (result i64)
            (i64.const 0x000000020000ffff))"#,
    ]);
    for (method, expected) in [
        ("last_byte", "Ok([171])"),
        ("empty_at_end", "Ok([])"),
        ("empty_past_end", "Err(OutputExceedsBounds)"),
        ("at_end", "Err(OutputExceedsBounds)"),
        ("across_end", "Err(OutputExceedsBounds)"),
    ] {
        assert_answers(pair.call(&one_page, Some(0), CallContext::Onchain, method, &[]), expected);
    }
    let refusal = assert_refusals(
        pair.onchain(
            &wasm::runtime(&[
                r#"(import "env" "ext_misc_print_utf8_version_1" (func $print (param i64)))"#,
                wasm::MEMORY,
                wasm::HEAP_BASE,
                r#"(func (export "echo") (param i32 i32) (result i64)
                    (call $print (i64.const 0x00000010fffffff8))
                    (i64.const 0))"#,
            ]),
            "echo",
            &[],
        ),
        "Err(AbortedDueToTrap(MessageWithBacktrace { message: ",
    );
    assert!(refusal.contains("memory read is out of bounds"), "{refusal}");
}

#[test]
fn output_admission_sees_the_validated_length_once() {
    let pair = Pair::new();
    let wasm = wasm::runtime(&[
        wasm::MEMORY,
        wasm::HEAP_BASE,
        ECHO,
        r#"(func (export "invalid") (param i32 i32) (result i64)
            (i64.const 0x00000001ffffffff))"#,
    ]);
    let fetcher = WrappedRuntimeCode(Cow::Borrowed(&wasm));
    let code = wasm::code(&fetcher, None);
    let input = b"known output";
    let expected = pair
        .sdk
        .call(&mut BasicExternalities::default(), &code, "echo", input, CallContext::Offchain)
        .0
        .unwrap();
    let backend = sp_state_machine::new_in_mem::<sp_core::Blake2Hasher>();
    let mut direct = ReadOnlyExternalities::from(&backend);
    let unextended = pair.ours.call(&mut direct, &code, "echo", input, CallContext::Offchain).0;
    assert_eq!(unextended.unwrap(), expected);

    let executor = pair.ours.for_state_machine();
    for admit in [false, true] {
        let mut ext = BasicExternalities::default();
        let observed = Arc::new(Mutex::new(None));
        let witness = Arc::clone(&observed);
        ext.register_extension(OutputAdmission::new(move |bytes| {
            *witness.lock() = Some(Vec::from(bytes));
            if admit { Some(Vec::new()) } else { None }
        }));
        let result = executor.call(&mut ext, &code, "echo", input, CallContext::Offchain).0;
        assert_eq!(observed.lock().as_deref(), Some(expected.as_slice()));
        if admit {
            assert_eq!(result.unwrap(), Vec::<u8>::new());
        } else {
            assert_matches!(
                result,
                Err(Error::Other(message)) if message == "the caller refused the runtime result"
            );
        }
        let repeated = executor.call(&mut ext, &code, "echo", input, CallContext::Offchain).0;
        assert_eq!(repeated.unwrap(), expected);
    }

    let mut ext = BasicExternalities::default();
    ext.register_extension(OutputAdmission::new(|_| panic!("invalid output cannot be admitted")));
    let result = executor.call(&mut ext, &code, "invalid", input, CallContext::Offchain).0;
    assert!(matches!(result, Err(Error::OutputExceedsBounds)));
}

/// With `:heappages` zero the memory is the module's one page: a heap from 32,744 holds the empty
/// input's 16 bytes and one 32 KiB allocation ending exactly at the page boundary, and no byte more.
#[test]
fn heap_exhaustion_at_the_page_boundary_answers_as_the_sdk() {
    let pair = Pair::new();
    let wasm = wasm::runtime(&[
        r#"(import "env" "ext_allocator_malloc_version_1" (func $malloc (param i32) (result i32)))"#,
        wasm::MEMORY,
        r#"(global (export "__heap_base") i32 (i32.const 32744))"#,
        r#"(func (export "fill") (param i32 i32) (result i64)
            (i32.store (i32.const 0) (call $malloc (i32.const 32768)))
            (i64.const 0x400000000))"#,
        r#"(func (export "overflow") (param i32 i32) (result i64)
            (drop (call $malloc (i32.const 32768)))
            (drop (call $malloc (i32.const 1)))
            (i64.const 0))"#,
    ]);
    let zero = Some(0);
    assert_answers(
        pair.call(&wasm, zero, CallContext::Onchain, "fill", &[]),
        &format!("{:?}", Ok::<_, Error>(32768_u32.to_le_bytes().to_vec())),
    );
    let _ = assert_refusals(
        pair.call(&wasm, zero, CallContext::Onchain, "overflow", &[]),
        r#"Err(AbortedDueToTrap(MessageWithBacktrace { message: "host code panicked while being called by the runtime: Failed to allocate memory: \"Allocator ran out of space\"""#,
    );
    assert_answers(
        pair.call(&wasm, zero, CallContext::Onchain, "fill", &[0; 40_000]),
        "Err(Allocator(AllocatorOutOfSpace))",
    );
    assert_answers(
        pair.onchain(&wasm, "fill", &vec![0; 33 * 1024 * 1024]),
        "Err(Allocator(RequestedAllocationTooLarge))",
    );
}

/// The allocator's imports return the SDK's pointers for one sequence of allocations and frees,
/// and refuse an invalid free, a second free and an oversized allocation with the SDK's trap text.
#[test]
fn allocator_calls_answer_as_the_sdk() {
    let pair = Pair::new();
    let imports = [
        r#"(import "env" "ext_allocator_malloc_version_1" (func $malloc (param i32) (result i32)))"#,
        r#"(import "env" "ext_allocator_free_version_1" (func $free (param i32)))"#,
    ];
    let sequence = wasm::runtime(&[
        imports[0],
        imports[1],
        wasm::MEMORY,
        wasm::HEAP_BASE,
        r#"(func (export "sequence") (param i32 i32) (result i64)
            (local $first i32) (local $second i32)
            (local.set $first (call $malloc (i32.const 8)))
            (local.set $second (call $malloc (i32.const 100)))
            (call $free (local.get $first))
            (i32.store (i32.const 0) (local.get $first))
            (i32.store (i32.const 4) (local.get $second))
            (i32.store (i32.const 8) (call $malloc (i32.const 5)))
            (call $free (local.get $second))
            (i32.store (i32.const 12) (call $malloc (i32.const 70000)))
            (i32.store (i32.const 16) (call $malloc (i32.const 0)))
            (i32.store (i32.const 20) (call $malloc (i32.const 100)))
            (i64.const 0x1800000000))"#,
    ]);
    let [sdk, ours] = pair.onchain(&sequence, "sequence", &[]).map(|answer| format!("{answer:?}"));
    assert!(sdk.starts_with("Ok(["), "{sdk}");
    assert_eq!(ours, sdk);
    let refusing = |body: &str| {
        wasm::runtime(&[
            imports[0],
            imports[1],
            wasm::MEMORY,
            wasm::HEAP_BASE,
            &format!(
                r#"(func (export "refused") (param i32 i32) (result i64) {body} (i64.const 0))"#
            ),
        ])
    };
    let trap = r#"Err(AbortedDueToTrap(MessageWithBacktrace { message: "host code panicked while being called by the runtime: "#;
    let _ = assert_refusals(
        pair.onchain(&refusing("(call $free (i32.const 12))"), "refused", &[]),
        &format!("{trap}Failed to deallocate memory: "),
    );
    let _ = assert_refusals(
        pair.onchain(
            &refusing(
                "(call $free (call $malloc (i32.const 8)))
                (call $free (i32.sub (call $malloc (i32.const 16)) (i32.const 16)))",
            ),
            "refused",
            &[],
        ),
        &format!("{trap}Failed to deallocate memory: "),
    );
    let _ = assert_refusals(
        pair.onchain(&refusing("(drop (call $malloc (i32.const 0x2000001)))"), "refused", &[]),
        &format!(r#"{trap}Failed to allocate memory: \"Requested allocation size is too large\"""#),
    );
}

const TWOX_128: &str =
    r#"(import "env" "ext_hashing_twox_128_version_1" (func $twox_128 (param i64) (result i32)))"#;

/// The hash's import returns the SDK's digests at the SDK's pointers, and refuses an input beyond
/// the memory and a digest the heap cannot hold with the SDK's trap text.
#[test]
fn hash_calls_answer_as_the_sdk() {
    let pair = Pair::new();
    let hashes = wasm::runtime(&[
        TWOX_128,
        wasm::MEMORY,
        wasm::HEAP_BASE,
        r#"(data (i32.const 0) "shukuzo")"#,
        r#"(func (export "hashes") (param i32 i32) (result i64)
            (local $first i32) (local $second i32)
            (local.set $first (call $twox_128 (i64.const 0x700000000)))
            (local.set $second (call $twox_128 (i64.const 0)))
            (i32.store (i32.const 64) (local.get $first))
            (i32.store (i32.const 68) (local.get $second))
            (i64.store (i32.const 72) (i64.load (local.get $first)))
            (i64.store (i32.const 80) (i64.load offset=8 (local.get $first)))
            (i64.store (i32.const 88) (i64.load (local.get $second)))
            (i64.store (i32.const 96) (i64.load offset=8 (local.get $second)))
            (i64.const 0x2800000040))"#,
    ]);
    let [sdk, ours] = pair.onchain(&hashes, "hashes", &[]).map(|answer| format!("{answer:?}"));
    let digest = |input: &[u8]| {
        let digest = format!("{:?}", sp_core::hashing::twox_128(input));
        digest[1..digest.len() - 1].to_owned()
    };
    assert!(sdk.starts_with("Ok(["), "{sdk}");
    assert!(sdk.contains(&digest(b"shukuzo")), "{sdk}");
    assert!(sdk.contains(&digest(b"")), "{sdk}");
    assert_eq!(ours, sdk);
    let refusal = assert_refusals(
        pair.onchain(
            &wasm::runtime(&[
                TWOX_128,
                wasm::MEMORY,
                wasm::HEAP_BASE,
                r#"(func (export "unbounded") (param i32 i32) (result i64)
                    (drop (call $twox_128 (i64.const 0x00000010fffffff8)))
                    (i64.const 0))"#,
            ]),
            "unbounded",
            &[],
        ),
        "Err(AbortedDueToTrap(MessageWithBacktrace { message: ",
    );
    assert!(
        refusal.contains("memory read is out of bounds: could not marshal the 'data' argument through the WASM FFI boundary while executing 'twox_128' from interface 'Hashing'"),
        "{refusal}"
    );
    let exhausted = wasm::runtime(&[
        r#"(import "env" "ext_allocator_malloc_version_1" (func $malloc (param i32) (result i32)))"#,
        TWOX_128,
        wasm::MEMORY,
        r#"(global (export "__heap_base") i32 (i32.const 32744))"#,
        r#"(func (export "exhausted") (param i32 i32) (result i64)
            (drop (call $malloc (i32.const 32768)))
            (drop (call $twox_128 (i64.const 0)))
            (i64.const 0))"#,
    ]);
    let _ = assert_refusals(
        pair.call(&exhausted, Some(0), CallContext::Onchain, "exhausted", &[]),
        r#"Err(AbortedDueToTrap(MessageWithBacktrace { message: "Allocator ran out of space""#,
    );
}

/// An allocation whose arithmetic overflows unwinds inside the allocator. The SDK has moved its
/// allocator out of the host state for the allocation, so reading its statistics after the call
/// panics; a legacy runtime's version then fails to prepare instead of being unknown. The memory is
/// the whole 4 GiB, and the empty input's 16 bytes leave the heap 24 bytes below 2^32, which one
/// 16-byte allocation and its header exceed.
#[test]
fn an_unwinding_allocator_answers_as_the_sdk() {
    let pair = Pair::new();
    let malloc = r#"(import "env" "ext_allocator_malloc_version_1" (func $malloc (param i32) (result i32)))"#;
    let memory = r#"(memory (export "memory") 5536)"#;
    let heap_base = r#"(global (export "__heap_base") i32 (i32.const -40))"#;
    let unwinding = |name: &str| {
        format!(
            r#"(func (export "{name}") (param i32 i32) (result i64)
                (drop (call $malloc (i32.const 16)))
                (i64.const 0))"#
        )
    };
    assert_answers(
        pair.onchain(
            &wasm::runtime(&[malloc, memory, heap_base, &unwinding("unwind")]),
            "unwind",
            &[],
        ),
        r#"Err(RuntimePanicked("Allocator is always set and only unavailable when doing an allocation/deallocation; qed"))"#,
    );
    let [sdk, ours, sdk_read, ours_read] =
        pair.versions(&wasm::legacy(&[malloc, memory, heap_base, &unwinding("Core_version")]));
    assert_eq!(
        sdk,
        r#"Err(RuntimeConstruction(Instantiation("panic in call to get runtime version")))"#
    );
    assert_eq!(ours, sdk);
    assert!(sdk_read.contains("Allocator is always set and only unavailable"), "{sdk_read}");
    assert_eq!(ours_read, sdk_read);
}

/// The input's own allocation ending at 2^32 panics before the SDK's host state holds the allocator.
#[test]
fn an_overflowing_input_answers_as_the_sdk() {
    let pair = Pair::new();
    let memory = r#"(memory (export "memory") 5536)"#;
    let heap_base = r#"(global (export "__heap_base") i32 (i32.const -16))"#;
    let entry = |name: &str| {
        format!(r#"(func (export "{name}") (param i32 i32) (result i64) (i64.const 0))"#)
    };
    assert_answers(
        pair.onchain(&wasm::runtime(&[memory, heap_base, &entry("input")]), "input", &[]),
        r#"Err(RuntimePanicked("attempt to add with overflow"))"#,
    );
    let [sdk, ours, sdk_read, ours_read] =
        pair.versions(&wasm::legacy(&[memory, heap_base, &entry("Core_version")]));
    assert_eq!(
        sdk,
        r#"Err(RuntimeConstruction(Instantiation("panic in call to get runtime version")))"#
    );
    assert_eq!(ours, sdk);
    assert!(sdk_read.contains("attempt to add with overflow"), "{sdk_read}");
    assert_eq!(ours_read, sdk_read);
}

/// On chain `:heappages` selects the heap, truncated to `u32` as the SDK casts it; off chain the
/// executor's own.
#[test]
fn heap_pages_select_the_memory_as_the_sdk() {
    let pair = Pair::new();
    let wasm = wasm::runtime(&[
        wasm::MEMORY,
        wasm::HEAP_BASE,
        r#"(func (export "pages") (param i32 i32) (result i64)
            (i32.store (i32.const 0) (memory.size))
            (i64.const 0x400000000))"#,
    ]);
    let pages = |count: u32| format!("{:?}", Ok::<_, Error>(count.to_le_bytes().to_vec()));
    let three = Some(3);
    assert_answers(pair.call(&wasm, three, CallContext::Onchain, "pages", &[]), &pages(4));
    assert_answers(
        pair.call(&wasm, three, CallContext::Offchain, "pages", &[]),
        &pages(1 + crate::HEAP_PAGES),
    );
    assert_answers(
        pair.call(&wasm, None, CallContext::Onchain, "pages", &[]),
        &pages(1 + crate::HEAP_PAGES),
    );
    assert_answers(
        pair.call(&wasm, Some(u64::from(u32::MAX) + 4), CallContext::Onchain, "pages", &[]),
        &pages(4),
    );
}

fn assert_versions(pair: &Pair, wasm: &[u8], prepared: &str, read: &str) {
    let [sdk, ours, sdk_read, ours_read] = pair.versions(wasm);
    assert_eq!(sdk, prepared);
    assert_eq!(ours, sdk);
    assert_eq!(sdk_read, read);
    assert_eq!(ours_read, sdk_read);
}

#[test]
fn versions_answer_as_the_sdk() {
    let pair = Pair::new();
    let embedded = wasm::version(1);
    assert_versions(
        &pair,
        &wasm::runtime(&[wasm::MEMORY, wasm::HEAP_BASE]),
        &format!("{:?}", Ok::<_, Error>(embedded.clone())),
        &format!("{:?}", Ok::<_, String>(embedded.encode())),
    );
    let answered = wasm::version(2);
    let answer = answering(&answered.encode());
    assert_versions(
        &pair,
        &wasm::legacy(&[wasm::MEMORY, wasm::HEAP_BASE, &answer]),
        &format!("{:?}", Ok::<_, Error>(answered.clone())),
        &format!("{:?}", Ok::<_, String>(answered.encode())),
    );
    assert_versions(
        &pair,
        &wasm::legacy(&[wasm::MEMORY, wasm::HEAP_BASE]),
        r#"Err(ApiError("Unknown version"))"#,
        r#"Err("Other: Exported method Core_version is not found")"#,
    );
    assert_versions(
        &pair,
        &wasm::legacy(&[wasm::MEMORY, wasm::HEAP_BASE, &answering(&[1])]),
        r#"Err(RuntimeConstruction(Instantiation("failed to decode \"Core_version\" result using old runtime version")))"#,
        &format!("{:?}", Ok::<_, String>(vec![1_u8])),
    );
    // A legacy runtime may import what the host lacks: the read stubs it, and a call of it traps.
    let missing = r#"(import "env" "ext_missing_version_1" (func $missing))"#;
    assert_versions(
        &pair,
        &wasm::legacy(&[missing, wasm::MEMORY, wasm::HEAP_BASE, &answer]),
        r#"Err(RuntimeConstruction(Other("runtime requires function imports which are not present on the host: 'env:ext_missing_version_1'")))"#,
        &format!("{:?}", Ok::<_, String>(answered.encode())),
    );
    let [_, _, sdk_read, ours_read] = pair.versions(&wasm::legacy(&[
        missing,
        wasm::MEMORY,
        wasm::HEAP_BASE,
        r#"(func (export "Core_version") (param i32 i32) (result i64) (call $missing) (i64.const 0))"#,
    ]));
    assert!(
        sdk_read.starts_with(r#"Err("Execution aborted due to trap: call to a missing function env:ext_missing_version_1"#),
        "{sdk_read}"
    );
    assert_eq!(ours_read, sdk_read);
    let [_, _, sdk_read, ours_read] = pair.versions(b"not a module");
    assert!(
        sdk_read.starts_with(
            r#"Err("Failed to create runtime blob: Other(\"invalid wasm module: magic header not detected"#
        ),
        "{sdk_read}"
    );
    assert_eq!(ours_read, sdk_read);
}

/// A start function that calls the host runs before any heap exists. Both executors refuse the
/// call as an instantiation failure; the SDK's host function panics on its unset memory and its
/// wrapper turns the panic into the trap, Shukuzo's host function returns its error.
#[test]
fn a_start_function_calling_the_host_is_refused() {
    let pair = Pair::new();
    let wasm = wasm::runtime(&[
        r#"(import "env" "ext_allocator_malloc_version_1" (func $malloc (param i32) (result i32)))"#,
        wasm::MEMORY,
        wasm::HEAP_BASE,
        "(func $start (drop (call $malloc (i32.const 8))))",
        "(start $start)",
        ECHO,
    ]);
    let [sdk, ours] = pair.onchain(&wasm, "echo", &[]).map(|answer| format!("{answer:?}"));
    assert!(
        sdk.starts_with(
            r#"Err(RuntimeConstruction(Other("failed to instantiate a new WASM module instance: "#
        ),
        "{sdk}"
    );
    assert!(
        sdk.contains(
            "host code panicked while being called by the runtime: memory is always set; qed"
        ),
        "{sdk}"
    );
    assert!(
        ours.starts_with(
            r#"Err(RuntimeConstruction(Other("failed to instantiate a new WASM module instance: "#
        ),
        "{ours}"
    );
    assert!(ours.contains("the runtime called the host before its instance existed"), "{ours}");
}

/// `uncached_call` reads no version and caches nothing: a runtime whose `Core_version` answers
/// bytes no version decodes from still answers its export, a missing host function is refused or
/// stubbed as asked, and a trap is the SDK's.
#[test]
fn uncached_calls_answer_as_the_sdk() {
    let pair = Pair::new();
    let uncached = |wasm: &[u8], allow_missing: bool, method: &str| -> [String; 2] {
        let blob = || sc_executor_common::runtime_blob::RuntimeBlob::new(wasm).expect("blob");
        let mut ext = BasicExternalities::default();
        let missing = if allow_missing { MissingImports::Stub } else { MissingImports::Reject };
        [
            format!(
                "{:?}",
                pair.sdk.uncached_call(blob(), &mut ext, allow_missing, method, &[1, 2, 3])
            ),
            format!("{:?}", pair.ours.uncached_call(blob(), &mut ext, missing, method, &[1, 2, 3])),
        ]
    };
    let malformed = wasm::legacy(&[wasm::MEMORY, wasm::HEAP_BASE, ECHO, &answering(&[0xFF])]);
    let answers = uncached(&malformed, false, "echo");
    assert_eq!(answers[0], "Ok([1, 2, 3])");
    assert_eq!(answers[1], answers[0]);
    let missing = wasm::legacy(&[
        r#"(import "env" "ext_missing_version_1" (func $missing))"#,
        wasm::MEMORY,
        wasm::HEAP_BASE,
        ECHO,
        r#"(func (export "calls_missing") (param i32 i32) (result i64) call $missing i64.const 0)"#,
    ]);
    for (allow_missing, method, prefix) in [
        (false, "echo", "Err(Other(\"Failed to create module"),
        (true, "echo", "Ok([1, 2, 3])"),
        (true, "calls_missing", "Err(AbortedDueToTrap("),
    ] {
        let answers = uncached(&missing, allow_missing, method);
        assert!(answers[0].starts_with(prefix), "{}", answers[0]);
        assert_eq!(answers[1], answers[0]);
    }
}

/// The SDK validates these features before compilation, including on the `set_code`
/// (`read_runtime_version`) path and before the executor can lower any opcode.
#[test]
fn disabled_wasm_features_are_refused_as_the_sdk() {
    let pair = Pair::new();
    let allowed = wasm::runtime(&[wasm::MEMORY, wasm::HEAP_BASE, ECHO]);
    assert_answers(pair.onchain(&allowed, "echo", b"ok"), "Ok([111, 107])");
    for (feature, memory, extra, refusal) in [
        (
            "simd",
            wasm::MEMORY,
            "(func (drop (v128.const i32x4 0 0 0 0)))",
            "unexpected SIMD opcode: 0xfd",
        ),
        (
            "reference types",
            wasm::MEMORY,
            "(func (drop (ref.null func)))",
            "reference types support is not enabled",
        ),
        (
            "bulk memory",
            wasm::MEMORY,
            "(func (memory.copy (i32.const 0) (i32.const 0) (i32.const 0)))",
            "bulk memory support is not enabled",
        ),
        (
            "wide arithmetic",
            wasm::MEMORY,
            "(func i64.const 1 i64.const 2 i64.mul_wide_u drop drop)",
            "wide arithmetic support is not enabled",
        ),
        (
            "sign extension",
            wasm::MEMORY,
            "(func (drop (i32.extend8_s (i32.const 0))))",
            "sign extension operations support is not enabled",
        ),
        (
            "multi value",
            wasm::MEMORY,
            "(func (result i32 i32) (i32.const 0) (i32.const 0))",
            "func type returns multiple values but the multi-value feature is not enabled",
        ),
        (
            "multi value block",
            wasm::MEMORY,
            "(func (i32.const 0) (block (param i32) (result i32)) drop)",
            "when multi-value is not enabled",
        ),
        ("multi memory", wasm::MEMORY, "(memory 1)", "multiple memories"),
        (
            "threads",
            r#"(memory (export "memory") 1 2 shared)"#,
            "",
            "threads must be enabled for shared memories",
        ),
        (
            "memory64",
            r#"(memory (export "memory") i64 1)"#,
            "",
            "memory64 must be enabled for 64-bit memories",
        ),
    ] {
        let wasm = wasm::runtime(&[memory, wasm::HEAP_BASE, ECHO, extra]);
        let refused = assert_refusals(
            pair.onchain(&wasm, "echo", b"ok"),
            r#"Err(RuntimeConstruction(Other("invalid wasm module: "#,
        );
        assert!(refused.contains(refusal), "{feature}: {refused}");
        let [sdk_ver, our_ver, sdk_read, our_read] = pair.versions(&wasm);
        assert_eq!(our_ver, sdk_ver, "{feature} runtime_version");
        assert_eq!(our_read, sdk_read, "{feature} read_runtime_version");
        assert!(
            our_read.starts_with("Err(\"Failed to create runtime blob: ")
                && our_read.contains(refusal),
            "{feature} read_runtime_version: {our_read}",
        );
    }
    assert_answers(pair.onchain(&allowed, "echo", b"ok"), "Ok([111, 107])");
}

/// Shukuzo accepts every instance the SDK's pool admits, up to the SDK's largest; one import more
/// the SDK refuses and Shukuzo, whose pool limit only checks, still accepts.
#[test]
fn instance_size_is_bounded_as_the_sdk() {
    let pair = Pair::new();
    let with =
        |imports: usize| wasm::runtime(&[&imported(imports), wasm::MEMORY, wasm::HEAP_BASE, ECHO]);
    let sdk_accepts = |imports| pair.onchain(&with(imports), "echo", b"ok")[0].is_ok();
    // 8,192 imported functions take 128 KiB alone.
    let (mut fits, mut over) = (0, 8_192);
    assert!(sdk_accepts(fits) && !sdk_accepts(over));
    while over - fits > 1 {
        let middle = usize::midpoint(fits, over);
        if sdk_accepts(middle) {
            fits = middle;
        } else {
            over = middle;
        }
    }
    for imports in [fits - 1, fits] {
        assert_answers(pair.onchain(&with(imports), "echo", b"ok"), "Ok([111, 107])");
    }
    let [sdk, ours] = pair.onchain(&with(over), "echo", b"ok").map(|answer| format!("{answer:?}"));
    assert!(sdk.contains("instance allocation for this module requires"), "{over} imports: {sdk}");
    assert_eq!(ours, "Ok([111, 107])", "{over} imports");
}

/// `count` imports of one host function.
fn imported(count: usize) -> String {
    r#"(import "env" "ext_allocator_free_version_1" (func (param i32)))"#.repeat(count)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SpanPhase {
    NewSpan,
    Enter,
    Exit,
}

struct AllocatorTraceSubscriber {
    level: tracing::level_filters::LevelFilter,
    span_name: &'static str,
    phase: SpanPhase,
}

impl AllocatorTraceSubscriber {
    const TARGET_ID: u64 = 1;
    const OTHER_ID: u64 = 2;
}

impl tracing::Subscriber for AllocatorTraceSubscriber {
    fn register_callsite(
        &self,
        _: &'static tracing::Metadata<'static>,
    ) -> tracing::subscriber::Interest {
        tracing::subscriber::Interest::sometimes()
    }

    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() <= self.level
    }

    fn max_level_hint(&self) -> Option<tracing::level_filters::LevelFilter> {
        Some(self.level)
    }

    fn new_span(&self, span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        let metadata = span.metadata();
        let matched = metadata.target() == "sp_io::allocator" && metadata.name() == self.span_name;
        assert!(
            !(matched && self.phase == SpanPhase::NewSpan),
            "trace subscriber panicked in new_span on {}",
            self.span_name
        );
        tracing::span::Id::from_u64(if matched { Self::TARGET_ID } else { Self::OTHER_ID })
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

    fn event(&self, _: &tracing::Event<'_>) {}

    fn enter(&self, span: &tracing::span::Id) {
        assert!(
            !(span.into_u64() == Self::TARGET_ID && self.phase == SpanPhase::Enter),
            "trace subscriber panicked in enter on {}",
            self.span_name
        );
    }

    fn exit(&self, span: &tracing::span::Id) {
        assert!(
            !(span.into_u64() == Self::TARGET_ID && self.phase == SpanPhase::Exit),
            "trace subscriber panicked in exit on {}",
            self.span_name
        );
    }
}

/// A tracing subscriber that panics inside `sp_io::allocator`'s trace spans must turn into the
/// SDK's host-panic trap (in ordinary calls, legacy `Core_version`, and `start` functions),
/// leaving the runtime usable afterwards and surviving Substrate's panic hook; below trace level
/// the subscriber is never entered. A build whose static level is below trace has no such spans,
/// and every call answers as below trace level; its `start` function answers as in
/// `a_start_function_calling_the_host_is_refused`.
#[test]
fn allocator_trace_subscriber_panics_answer_as_the_sdk() {
    shukuzo_test_utils::process::alone(|| {
        sp_panic_handler::set("", "test");
        // reason: the node's `release_max_level_debug`, which a workspace build unifies into
        // this test, compiles every trace span out of the release profiles.
        let traced = tracing::Level::TRACE <= tracing::level_filters::STATIC_MAX_LEVEL;
        let pair = Pair::new();
        let malloc = r#"(import "env" "ext_allocator_malloc_version_1" (func $malloc (param i32) (result i32)))"#;
        let free = r#"(import "env" "ext_allocator_free_version_1" (func $free (param i32)))"#;
        let body = r#"(func (export "alloc_and_free") (param i32 i32) (result i64)
            (call $free (call $malloc (i32.const 8)))
            (i64.const 0))"#;
        let wasm = wasm::runtime(&[malloc, free, wasm::MEMORY, wasm::HEAP_BASE, body]);
        let legacy_wasm = wasm::legacy(&[
            malloc,
            free,
            wasm::MEMORY,
            wasm::HEAP_BASE,
            r#"(func (export "Core_version") (param i32 i32) (result i64)
                (call $free (call $malloc (i32.const 8)))
                (i64.const 0))"#,
        ]);
        let start_wasm = wasm::runtime(&[
            malloc,
            wasm::MEMORY,
            wasm::HEAP_BASE,
            "(func $start (drop (call $malloc (i32.const 8))))",
            "(start $start)",
            ECHO,
        ]);

        for (span_name, phase) in [
            ("malloc_version_1", SpanPhase::NewSpan),
            ("malloc_version_1", SpanPhase::Enter),
            ("malloc_version_1", SpanPhase::Exit),
            ("free_version_1", SpanPhase::NewSpan),
            ("free_version_1", SpanPhase::Enter),
            ("free_version_1", SpanPhase::Exit),
        ] {
            let subscriber = || AllocatorTraceSubscriber {
                level: tracing::level_filters::LevelFilter::TRACE,
                span_name,
                phase,
            };
            let answers = tracing::subscriber::with_default(subscriber(), || {
                tracing::callsite::rebuild_interest_cache();
                pair.onchain(&wasm, "alloc_and_free", &[])
            });
            if traced {
                let trapped = assert_refusals(
                    answers,
                    r#"Err(AbortedDueToTrap(MessageWithBacktrace { message: "host code panicked while being called by the runtime: trace subscriber panicked"#,
                );
                assert!(trapped.contains(span_name), "{span_name}: {trapped}");
            } else {
                assert_answers(answers, "Ok([])");
            }

            // The runtime stays usable once the subscriber no longer panics.
            assert_answers(pair.onchain(&wasm, "alloc_and_free", &[]), "Ok([])");

            // Below trace level the subscriber is not entered and both executors succeed.
            let debug_subscriber = AllocatorTraceSubscriber {
                level: tracing::level_filters::LevelFilter::DEBUG,
                span_name,
                phase,
            };
            let debug_answers = tracing::subscriber::with_default(debug_subscriber, || {
                tracing::callsite::rebuild_interest_cache();
                pair.onchain(&wasm, "alloc_and_free", &[])
            });
            assert_answers(debug_answers, "Ok([])");

            let [sdk, ours, sdk_read, ours_read] =
                tracing::subscriber::with_default(subscriber(), || {
                    tracing::callsite::rebuild_interest_cache();
                    pair.versions(&legacy_wasm)
                });
            if traced {
                assert_eq!(sdk, r#"Err(ApiError("Unknown version"))"#, "{span_name}: {sdk}");
                assert!(
                    sdk_read.contains(
                        "host code panicked while being called by the runtime: trace subscriber panicked"
                    ),
                    "{span_name}: {sdk_read}"
                );
            } else {
                assert_eq!(
                    sdk,
                    r#"Err(RuntimeConstruction(Instantiation("failed to decode \"Core_version\" result using old runtime version")))"#,
                    "{span_name}: {sdk}"
                );
                assert_eq!(sdk_read, "Ok([])", "{span_name}: {sdk_read}");
            }
            assert_eq!(ours, sdk, "{span_name}: ours={ours} vs sdk={sdk}");
            assert_eq!(
                ours_read, sdk_read,
                "{span_name}: ours_read={ours_read} vs sdk_read={sdk_read}"
            );
        }

        if !traced {
            return;
        }
        let start_subscriber = AllocatorTraceSubscriber {
            level: tracing::level_filters::LevelFilter::TRACE,
            span_name: "malloc_version_1",
            phase: SpanPhase::NewSpan,
        };
        let [sdk_start, ours_start] = tracing::subscriber::with_default(start_subscriber, || {
            tracing::callsite::rebuild_interest_cache();
            pair.onchain(&start_wasm, "echo", &[]).map(|answer| format!("{answer:?}"))
        });
        assert!(
            sdk_start.starts_with(
                r#"Err(RuntimeConstruction(Other("failed to instantiate a new WASM module instance: "#
            ),
            "{sdk_start}"
        );
        assert!(
            sdk_start.contains(
                "host code panicked while being called by the runtime: trace subscriber panicked"
            ),
            "{sdk_start}"
        );
        assert!(
            ours_start.starts_with(
                r#"Err(RuntimeConstruction(Other("failed to instantiate a new WASM module instance: "#
            ),
            "{ours_start}"
        );
        assert!(
            ours_start.contains(
                "host code panicked while being called by the runtime: trace subscriber panicked"
            ),
            "{ours_start}"
        );
    });
}

/// Static heaps fix `min == max` pages, so guest `memory.grow` always fails (`-1`) and the
/// allocator's cached page count stays identical to the memory's live size.
#[test]
fn static_memory_grow_refusal_keeps_allocator_pages_as_the_sdk() {
    let pair = Pair::new();
    let malloc = r#"(import "env" "ext_allocator_malloc_version_1" (func $malloc (param i32) (result i32)))"#;
    let free = r#"(import "env" "ext_allocator_free_version_1" (func $free (param i32)))"#;
    let wasm = wasm::runtime(&[
        malloc,
        free,
        wasm::MEMORY,
        wasm::HEAP_BASE,
        r#"(func (export "grow_and_alloc") (param i32 i32) (result i64)
            (local $grown i32)
            (local $pages i32)
            (local $ptr i32)
            (local.set $grown (memory.grow (i32.const 1)))
            (local.set $pages (memory.size))
            (local.set $ptr (call $malloc (i32.const 16)))
            (call $free (local.get $ptr))
            (i32.store (i32.const 0) (local.get $grown))
            (i32.store (i32.const 4) (local.get $pages))
            (i32.store (i32.const 8) (local.get $ptr))
            (i64.const 0xc00000000))"#,
    ]);
    let [sdk, ours] = pair.call(&wasm, Some(1), CallContext::Onchain, "grow_and_alloc", &[]);
    let sdk = sdk.expect("SDK grow_and_alloc");
    let ours = ours.expect("Shukuzo grow_and_alloc");
    assert_eq!(ours, sdk);
    assert_eq!(ours.get(0..4), Some((-1_i32).to_le_bytes().as_slice()));
    assert_eq!(ours.get(4..8), Some(2_u32.to_le_bytes().as_slice()));
}
