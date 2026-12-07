use wasm_encoder::{
    CodeSection, ExportKind, ExportSection, Function, FunctionSection, Instruction, MemorySection,
    MemoryType, TypeSection, ValType,
};
use wasmtime::{Config, Engine, Instance, Module, OptLevel, Store, Trap, WasmBacktrace};

use super::{MULTIPLY_BODIES, lower};

const MEMORY_LEN: usize = 65_536;
const RANDOM_PAIRS: usize = 250_000;
type Operands = (i32, i64, i64, i64, i64);

fn module(body: &[u8]) -> Vec<u8> {
    let mut types = TypeSection::new();
    types.ty().function([ValType::I32, ValType::I64, ValType::I64, ValType::I64, ValType::I64], []);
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
    let _ = exports.export("memory", ExportKind::Memory, 0).export("multiply", ExportKind::Func, 1);
    let mut caller = Function::new([]);
    for index in 0..5 {
        let _ = caller.instruction(&Instruction::LocalGet(index));
    }
    let _ = caller.instruction(&Instruction::Call(0)).instruction(&Instruction::End);
    let mut code = CodeSection::new();
    let _ = code.raw(body).function(&caller);
    let mut wasm = wasm_encoder::Module::new();
    let _ = wasm
        .section(&types)
        .section(&functions)
        .section(&memories)
        .section(&exports)
        .section(&code);
    wasm.finish()
}

fn config() -> Config {
    let mut config = Config::new();
    let _ = config.cranelift_opt_level(OptLevel::SpeedAndSize).wasm_wide_arithmetic(true);
    config
}

fn store(
    engine: &Engine,
    binary: &[u8],
) -> (Store<()>, wasmtime::TypedFunc<Operands, ()>, wasmtime::Memory) {
    let module = Module::new(engine, binary).expect("valid Wasm");
    let mut store = Store::new(engine, ());
    let instance = Instance::new(&mut store, &module, &[]).expect("instance");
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
    let engine = Engine::new(&config()).expect("engine");
    let mut edges = vec![0, 1, 2, u128::MAX, u128::MAX - 1, 0xAAAA_AAAA_AAAA_AAAA];
    for bit in [31, 32, 33, 63, 64, 65, 95, 96, 97, 127] {
        let power = 1_u128 << bit;
        edges.extend([power - 1, power, power + 1, !power]);
    }
    let mut seed = 0x2843_90DB_4C56_20C1;
    for body in MULTIPLY_BODIES {
        let original = module(body);
        let mut rewritten = original.clone();
        lower(&mut rewritten);
        assert_ne!(rewritten, original);
        assert_eq!(rewritten.len(), original.len());
        let mut instances = [store(&engine, &original), store(&engine, &rewritten)];
        let mut check = |left, right| {
            let input = operands(19, left, right);
            let expected = left.wrapping_mul(right).to_le_bytes();
            for (store, multiply, memory) in &mut instances {
                multiply.call(&mut *store, input).expect("multiplication");
                let mut answer = [0; 16];
                memory.read(&*store, 19, &mut answer).expect("result words");
                assert_eq!(answer, expected);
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
fn rewritten_stores_keep_trap_frames_and_partial_writes() {
    let engine = Engine::new(&config()).expect("engine");
    let left = u128::MAX;
    let right = 0x1000_0000_FFFF_FFFF_8888_8888_1234_5678;
    let low = left.wrapping_mul(right).to_le_bytes();
    let offset = MEMORY_LEN - 17;
    for body in MULTIPLY_BODIES {
        let original = module(body);
        let mut rewritten = original.clone();
        lower(&mut rewritten);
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
            let mut traps = instances.iter_mut().map(|(store, multiply, memory)| {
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
                assert_eq!(trap.downcast_ref::<WasmBacktrace>().expect("trace").frames().len(), 2);
                format!("{trap:#}")
            });
            assert_eq!(
                traps.next().expect("before"),
                traps.next().expect("after"),
                "pointer {ptr}"
            );
        }
    }
}

#[test]
fn a_different_body_is_left_unchanged() {
    for body in MULTIPLY_BODIES {
        for index in 0..body.len() {
            let mut changed = *body;
            *changed.get_mut(index).expect("body byte") ^= 1;
            let original = module(&changed);
            let mut actual = original.clone();
            lower(&mut actual);
            assert_eq!(actual, original);
        }
    }
}

#[test]
fn an_original_cache_entry_cannot_satisfy_the_rewrite() {
    let dir = tempfile::tempdir().expect("cache directory");
    let mut cache_config = wasmtime::CacheConfig::new();
    let _ = cache_config.with_directory(dir.path());
    let cache = wasmtime::Cache::new(cache_config).expect("cache");
    let mut config = config();
    let _ = config.cache(Some(cache.clone()));
    let engine = Engine::new(&config).expect("engine");
    let body = MULTIPLY_BODIES.first().expect("known body");
    let original = module(body.as_slice());
    let mut rewritten = original.clone();
    lower(&mut rewritten);
    for binary in [&original, &rewritten, &rewritten] {
        let _ = Module::new(&engine, binary).expect("compile");
    }
    assert_eq!(cache.cache_misses(), 2);
    assert_eq!(cache.cache_hits(), 1);
}

#[test]
fn runtime_blob_only_accepts_the_original_product() {
    let body = MULTIPLY_BODIES.first().expect("recorded product");
    let mut binary = module(body.as_slice());
    let _ = sc_executor_common::runtime_blob::RuntimeBlob::uncompress_if_needed(&binary)
        .expect("the original product is an SDK runtime blob");
    lower(&mut binary);
    assert!(sc_executor_common::runtime_blob::RuntimeBlob::uncompress_if_needed(&binary).is_err());
}
