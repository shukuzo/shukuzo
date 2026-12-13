//! Lowers exact compiler builtin bodies without changing Wasm backtrace offsets.

use core::ops::Range;

use wasm_encoder::{Encode as _, Instruction};
use wasmparser::{Parser, Payload, ValType};

/// The recorded bodies include their locals and both stores. All four have the same ABI and
/// layout, but schedule the 32-bit products differently.
const MULTIPLY_BODIES: [&[u8; 110]; 4] = [
    b"\x01\x06\x7e\x20\x00\x20\x03\x42\xff\xff\xff\xff\x0f\x83\x22\x05\
     \x20\x01\x42\xff\xff\xff\xff\x0f\x83\x22\x06\x7e\x22\x07\x20\x03\
     \x42\x20\x88\x22\x08\x20\x06\x7e\x22\x06\x20\x05\x20\x01\x42\x20\
     \x88\x22\x09\x7e\x7c\x22\x05\x42\x20\x86\x7c\x22\x0a\x37\x03\x00\
     \x20\x00\x20\x08\x20\x09\x7e\x20\x04\x20\x01\x7e\x20\x03\x20\x02\
     \x7e\x7c\x7c\x20\x05\x20\x06\x54\xad\x42\x20\x86\x20\x05\x42\x20\
     \x88\x84\x7c\x20\x0a\x20\x07\x54\xad\x7c\x37\x03\x08\x0b",
    b"\x01\x06\x7e\x20\x00\x20\x03\x42\xff\xff\xff\xff\x0f\x83\x22\x05\
     \x20\x01\x42\xff\xff\xff\xff\x0f\x83\x22\x06\x7e\x22\x07\x20\x03\
     \x42\x20\x88\x22\x08\x20\x06\x7e\x22\x06\x20\x05\x20\x01\x42\x20\
     \x88\x22\x09\x7e\x7c\x22\x05\x42\x20\x86\x7c\x22\x0a\x37\x03\x00\
     \x20\x00\x20\x08\x20\x09\x7e\x20\x05\x20\x06\x54\xad\x42\x20\x86\
     \x20\x05\x42\x20\x88\x84\x7c\x20\x0a\x20\x07\x54\xad\x7c\x20\x04\
     \x20\x01\x7e\x20\x03\x20\x02\x7e\x7c\x7c\x37\x03\x08\x0b",
    b"\x01\x06\x7e\x20\x00\x20\x03\x42\xff\xff\xff\xff\x0f\x83\x22\x05\
     \x20\x01\x42\xff\xff\xff\xff\x0f\x83\x22\x06\x7e\x22\x07\x20\x05\
     \x20\x01\x42\x20\x88\x22\x08\x7e\x22\x09\x20\x03\x42\x20\x88\x22\
     \x0a\x20\x06\x7e\x7c\x22\x05\x42\x20\x86\x7c\x22\x06\x37\x03\x00\
     \x20\x00\x20\x0a\x20\x08\x7e\x20\x05\x20\x09\x54\xad\x42\x20\x86\
     \x20\x05\x42\x20\x88\x84\x7c\x20\x06\x20\x07\x54\xad\x7c\x20\x04\
     \x20\x01\x7e\x20\x03\x20\x02\x7e\x7c\x7c\x37\x03\x08\x0b",
    b"\x01\x07\x7e\x20\x00\x20\x03\x42\xff\xff\xff\xff\x0f\x83\x22\x05\
     \x20\x01\x42\x20\x88\x22\x06\x7e\x22\x07\x20\x03\x42\x20\x88\x22\
     \x08\x20\x01\x42\xff\xff\xff\xff\x0f\x83\x22\x09\x7e\x7c\x22\x0a\
     \x42\x20\x86\x22\x0b\x20\x05\x20\x09\x7e\x7c\x22\x05\x37\x03\x00\
     \x20\x00\x20\x0a\x20\x07\x54\xad\x42\x20\x86\x20\x0a\x42\x20\x88\
     \x84\x20\x08\x20\x06\x7e\x7c\x20\x05\x20\x0b\x54\xad\x7c\x20\x04\
     \x20\x01\x7e\x20\x03\x20\x02\x7e\x7c\x7c\x37\x03\x08\x0b",
];

const PARAMS: [ValType; 5] = [ValType::I32, ValType::I64, ValType::I64, ValType::I64, ValType::I64];
const LOCALS_END: usize = 3;
const LOW_STORE: usize = 61;
const LOW_STORE_END: usize = 64;
const HIGH_STORE: usize = 106;
const NOP: u8 = 0x01;

/// Walk the serialized runtime by function body. The original signatures and bytes must match
/// the builtin exactly. The lowering is an optional rewrite: a module that does not parse is
/// left unchanged for `Module::new` to refuse.
pub(crate) fn lower(wasm: &mut [u8]) {
    let Some(bodies) = multiply_bodies(wasm) else { return };
    if bodies.is_empty() {
        return;
    }

    let (low, high) = multiply();
    for range in bodies {
        // reason: each range was parsed from this module.
        let body = wasm.get_mut(range).expect("a function body lies inside its module");
        lay_out(body, LOCALS_END..LOW_STORE, &low);
        lay_out(body, LOW_STORE_END..HIGH_STORE, &high);
    }
}

fn multiply_bodies(wasm: &[u8]) -> Option<Vec<Range<usize>>> {
    let mut types = Vec::new();
    let mut functions = None;
    let mut bodies = Vec::new();
    for payload in Parser::new(0).parse_all(wasm) {
        let payload = payload.ok()?;
        if let Payload::TypeSection(section) = payload {
            types.try_reserve_exact(usize::try_from(section.count()).ok()?).ok()?;
            for ty in section.into_iter_err_on_gc_types() {
                let ty = ty.ok()?;
                types.push(ty.params() == PARAMS && ty.results().is_empty());
            }
        } else if let Payload::FunctionSection(section) = payload {
            functions = Some(section.into_iter());
        } else if let Payload::CodeSectionEntry(body) = payload {
            let ty = usize::try_from(functions.as_mut()?.next()?.ok()?).ok()?;
            if types.get(ty) == Some(&true)
                && MULTIPLY_BODIES.iter().any(|known| body.as_bytes() == known.as_slice())
            {
                let range = body.range();
                bodies.try_reserve(1).ok()?;
                bodies.push(usize::try_from(range.start).ok()?..usize::try_from(range.end).ok()?);
            }
        }
    }
    Some(bodies)
}

fn multiply() -> (Vec<u8>, Vec<u8>) {
    let mut low = Vec::with_capacity(LOW_STORE - LOCALS_END);
    let mut high = Vec::with_capacity(HIGH_STORE - LOW_STORE_END);
    // The low product contributes both words. The two mixed products contribute only to the
    // high word, since each is already shifted by 64 bits. The high product is discarded.
    for instruction in [
        Instruction::LocalGet(1),
        Instruction::LocalGet(4),
        Instruction::I64Mul,
        Instruction::LocalGet(2),
        Instruction::LocalGet(3),
        Instruction::I64Mul,
        Instruction::I64Add,
        Instruction::LocalSet(5),
        Instruction::LocalGet(0),
        Instruction::LocalGet(1),
        Instruction::LocalGet(3),
        Instruction::I64MulWideU,
        Instruction::LocalGet(5),
        Instruction::I64Add,
        Instruction::LocalSet(5),
    ] {
        instruction.encode(&mut low);
    }
    for instruction in [Instruction::LocalGet(0), Instruction::LocalGet(5)] {
        instruction.encode(&mut high);
    }
    (low, high)
}

fn lay_out(body: &mut [u8], range: Range<usize>, instructions: &[u8]) {
    let Some(bytes) = body.get_mut(range) else { return };
    let Some((encoded, padding)) = bytes.split_at_mut_checked(instructions.len()) else {
        return;
    };
    #[expect(
        clippy::disallowed_methods,
        reason = "the split gives the instruction bytes exactly their length"
    )]
    encoded.copy_from_slice(instructions);
    padding.fill(NOP);
}

#[cfg(test)]
mod tests;
