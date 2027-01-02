use wasm_encoder::{
    CodeSection, EntityType, ExportKind, ExportSection, Function, FunctionSection, ImportSection,
    MemArg, MemorySection, MemoryType, TypeSection, ValType,
};
use wasmtime::{Engine, Func, Instance, Module, Store, Trap, WasmBacktrace};

const MEMORY_LEN: usize = 65_536;
const RANDOM_PAIRS: usize = 250_000;
type Operands = (i32, i64, i64, i64, i64);

/// A caller of `body` that keeps the last operand in a local of its own over the call and then
/// writes it to address 0.
fn module(body: &[u8]) -> Vec<u8> {
    module_of(body, 1, 0)
}

/// The same caller with this many locals, and with this many instructions that do nothing.
fn module_of(body: &[u8], locals: u32, nops: usize) -> Vec<u8> {
    let mut types = TypeSection::new();
    types.ty().function([ValType::I32, ValType::I64, ValType::I64, ValType::I64, ValType::I64], []);
    types.ty().function([], []);
    let mut imports = ImportSection::new();
    let _ = imports.import("env", "unused", EntityType::Function(1));
    let mut functions = FunctionSection::new();
    let _ = functions.function(0).function(0);
    let mut memories = MemorySection::new();
    let _ = memories.memory(MemoryType {
        minimum: 1,
        maximum: Some(1),
        memory64: false,
        shared: false,
        page_size_log2: None,
    });
    let mut exports = ExportSection::new();
    let _ = exports.export("memory", ExportKind::Memory, 0).export("multiply", ExportKind::Func, 2);
    let mut caller = Function::new([(locals, ValType::I64)]);
    let _ = caller.raw(core::iter::repeat_n(0x01, nops));
    let mut sink = caller.instructions();
    let _ = sink.local_get(4).local_set(5);
    for index in 0..5 {
        let _ = sink.local_get(index);
    }
    let _ = sink
        .call(1)
        .i32_const(0)
        .local_get(5)
        .i64_store(MemArg { offset: 0, align: 3, memory_index: 0 })
        .end();
    let mut code = CodeSection::new();
    let _ = code.raw(body).function(&caller);
    let mut wasm = wasm_encoder::Module::new();
    let _ = wasm
        .section(&types)
        .section(&imports)
        .section(&functions)
        .section(&memories)
        .section(&exports)
        .section(&code);
    wasm.finish()
}

fn store(
    engine: &Engine,
    binary: &[u8],
) -> (Store<()>, wasmtime::TypedFunc<Operands, ()>, wasmtime::Memory) {
    let module = Module::new(engine, binary).expect("valid Wasm");
    let mut store = Store::new(engine, ());
    let unused = Func::wrap(&mut store, || {});
    let instance = Instance::new(&mut store, &module, &[unused.into()]).expect("instance");
    let memory = instance.get_memory(&mut store, "memory").expect("memory");
    let multiply = instance.get_typed_func(&mut store, "multiply").expect("multiply");
    (store, multiply, memory)
}

fn operands(ptr: i32, left: u128, right: u128) -> Operands {
    let [al, ah, bl, bh] = [
        left.to_le_bytes().get(..8).expect("low word"),
        left.to_le_bytes().get(8..).expect("high word"),
        right.to_le_bytes().get(..8).expect("low word"),
        right.to_le_bytes().get(8..).expect("high word"),
    ]
    .map(|bytes| i64::from_le_bytes(bytes.try_into().expect("word")));
    (ptr, al, ah, bl, bh)
}

fn repeatable_word(seed: &mut u64) -> u128 {
    *seed ^= *seed << 13;
    *seed ^= *seed >> 7;
    *seed ^= *seed << 17;
    u128::from(*seed)
}

#[test]
fn rewritten_products_equal_native_products() {
    let engine = Engine::new(&crate::compiler()).expect("engine");
    let mut edges = vec![0, 1, 2, u128::MAX, u128::MAX - 1, 0xAAAA_AAAA_AAAA_AAAA];
    for bit in [31, 32, 33, 63, 64, 65, 95, 96, 97, 127] {
        let power = 1_u128 << bit;
        edges.extend([power - 1, power, power + 1, !power]);
    }
    let mut seed = 0x2843_90DB_4C56_20C1;
    for body in crate::wide_multiply::MULTIPLY_BODIES {
        let original = module(body);
        let rewritten = crate::wide_multiply::lower(original.clone());
        assert_ne!(rewritten, original);
        let mut instances = [store(&engine, &original), store(&engine, &rewritten)];
        let mut check = |left, right| {
            let input = operands(19, left, right);
            let expected = left.wrapping_mul(right).to_le_bytes();
            for (store, multiply, memory) in &mut instances {
                multiply.call(&mut *store, input).expect("multiplication");
                let mut answer = [0; 16];
                memory.read(&*store, 19, &mut answer).expect("result words");
                assert_eq!(answer, expected);
                let mut kept = [0; 8];
                memory.read(&*store, 0, &mut kept).expect("the caller's local");
                assert_eq!(i64::from_le_bytes(kept), input.4);
            }
        };
        for &left in &edges {
            for &right in &edges {
                check(left, right);
            }
        }
        for _ in 0..RANDOM_PAIRS {
            let left = repeatable_word(&mut seed) | (repeatable_word(&mut seed) << 64);
            let right = repeatable_word(&mut seed) | (repeatable_word(&mut seed) << 64);
            check(left, right);
        }
    }
}

#[test]
fn rewritten_stores_keep_traps_and_partial_writes() {
    let engine = Engine::new(&crate::compiler()).expect("engine");
    let left = u128::MAX;
    let right = 0x1000_0000_FFFF_FFFF_8888_8888_1234_5678;
    let low = left.wrapping_mul(right).to_le_bytes();
    let offset = MEMORY_LEN - 17;
    for body in crate::wide_multiply::MULTIPLY_BODIES {
        let original = module(body);
        let rewritten = crate::wide_multiply::lower(original.clone());
        let mut instances = [store(&engine, &original), store(&engine, &rewritten)];
        for ptr in
            (MEMORY_LEN - 15..=MEMORY_LEN + 1).chain([usize::try_from(u32::MAX).expect("pointer")])
        {
            let mut expected = [0xA5; 17];
            if ptr <= MEMORY_LEN - 8 {
                expected
                    .get_mut(ptr - offset..ptr - offset + 8)
                    .expect("the low word")
                    .copy_from_slice(low.get(..8).expect("low bytes"));
            }
            for ((store, multiply, memory), frames) in instances.iter_mut().zip([2, 1]) {
                let args = operands(
                    i32::from_ne_bytes(u32::try_from(ptr).expect("pointer").to_ne_bytes()),
                    left,
                    right,
                );
                let mut observed = [0xA5; 17];
                memory.write(&mut *store, offset, &observed).expect("guard");
                let trap = multiply.call(&mut *store, args).expect_err("a store exceeds the page");
                memory.read(&*store, offset, &mut observed).expect("guard");
                assert_eq!(observed, expected);
                assert_eq!(trap.downcast_ref::<Trap>(), Some(&Trap::MemoryOutOfBounds));
                let trace = trap.downcast_ref::<WasmBacktrace>().expect("trace");
                assert_eq!(trace.frames().len(), frames, "pointer {ptr}");
            }
        }
    }
}

#[test]
fn a_different_body_is_left_unchanged() {
    for body in crate::wide_multiply::MULTIPLY_BODIES {
        for index in 0..body.len() {
            let mut changed = *body;
            *changed.get_mut(index).expect("body byte") ^= 1;
            let original = module(&changed);
            assert_eq!(crate::wide_multiply::lower(original.clone()), original);
        }
    }
}

#[test]
fn a_function_is_rewritten_up_to_the_limits_and_kept_beyond() {
    let engine = Engine::new(&crate::compiler()).expect("engine");
    let [body, ..] = crate::wide_multiply::MULTIPLY_BODIES;
    let lower = |locals, nops| {
        let original = module_of(body, locals, nops);
        let lowered = crate::wide_multiply::lower(original.clone());
        Module::validate(&engine, &lowered).expect("the limits hold");
        (lowered != original).then_some(lowered.len())
    };
    // Five parameters, and five locals of the product.
    assert!(lower(49_990, 0).is_some());
    assert!(lower(49_991, 0).is_none());
    assert!(lower(49_995, 0).is_none());

    let mut caller = 0;
    let rewritten = crate::wide_multiply::lower(module(body));
    for payload in wasmparser::Parser::new(0).parse_all(&rewritten) {
        if let wasmparser::Payload::CodeSectionEntry(function) = payload.expect("valid Wasm") {
            caller = function.as_bytes().len();
        }
    }
    let nops = crate::wide_multiply::MAX_BODY_LEN - caller;
    assert!(lower(1, nops).is_some());
    assert!(lower(1, nops + 1).is_none());
}
