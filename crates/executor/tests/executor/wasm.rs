//! Constructed Wasm with the same runtime-version section and code identity as an on-chain runtime.

use parity_scale_codec::Encode as _;
use sp_core::traits::{RuntimeCode, WrappedRuntimeCode};
use sp_version::RuntimeVersion;

/// The memory and heap base of a single-page runtime.
pub(crate) const MEMORY: &str = r#"(memory (export "memory") 1)"#;
pub(crate) const HEAP_BASE: &str = r#"(global (export "__heap_base") i32 (i32.const 1024))"#;

/// The version the crafted runtimes embed, and the one legacy runtimes answer from `Core_version`.
pub(crate) fn version(spec_version: u32) -> RuntimeVersion {
    RuntimeVersion {
        spec_name: "crafted".into(),
        impl_name: "crafted".into(),
        spec_version,
        transaction_version: 1,
        ..Default::default()
    }
}

/// `parts` as one module's fields, its version embedded as a runtime's build embeds it.
pub(crate) fn runtime(parts: &[&str]) -> Vec<u8> {
    let mut wasm = legacy(parts);
    let payload = version(1).encode();
    let name = "runtime_version";
    let mut content = leb128(name.len());
    content.extend(name.as_bytes());
    content.extend(payload);
    wasm.push(0);
    wasm.extend(leb128(content.len()));
    wasm.extend(content);
    wasm
}

/// `parts` as one module's fields, with no embedded version.
pub(crate) fn legacy(parts: &[&str]) -> Vec<u8> {
    wat::parse_str(format!("(module\n{}\n)", parts.join("\n"))).expect("crafted module")
}

/// Appends a WebAssembly `name` custom section naming function `index` as `func_name`.
pub(crate) fn with_func_name(mut wasm: Vec<u8>, index: usize, func_name: &str) -> Vec<u8> {
    let mut sub = leb128(1);
    sub.extend(leb128(index));
    sub.extend(leb128(func_name.len()));
    sub.extend(func_name.as_bytes());
    let section = "name";
    let mut content = leb128(section.len());
    content.extend(section.as_bytes());
    content.push(1);
    content.extend(leb128(sub.len()));
    content.extend(sub);
    wasm.push(0);
    wasm.extend(leb128(content.len()));
    wasm.extend(content);
    wasm
}

fn leb128(mut value: usize) -> Vec<u8> {
    let mut bytes = Vec::new();
    loop {
        // reason: the low seven bits of `value`.
        let byte = (value & 0x7F) as u8;
        value >>= 7;
        if value == 0 {
            bytes.push(byte);
            return bytes;
        }
        bytes.push(byte | 0x80);
    }
}

/// `wasm` as the state's runtime code, `:heappages` as given.
pub(crate) fn code<'a>(
    fetcher: &'a WrappedRuntimeCode<'a>,
    heap_pages: Option<u64>,
) -> RuntimeCode<'a> {
    RuntimeCode {
        code_fetcher: fetcher,
        hash: sp_core::hashing::blake2_256(&fetcher.0).to_vec(),
        heap_pages,
    }
}
