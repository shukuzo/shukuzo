//! Replaces calls of the exact compiler builtin for a 128-bit product by the product itself.

use core::convert::Infallible;
use std::vec;

use wasm_encoder::reencode::{Error, Reencode};
use wasm_encoder::{CodeSection, Function, Instruction, MemArg, Module};
use wasmparser::{FuncType, FunctionBody, Operator, Parser, Payload, TypeRef, ValType};

/// The recorded bodies include their locals and both stores. All four have the same ABI, but
/// schedule the 32-bit products differently.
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

/// The parameters and locals of one function, and the bytes of its body, that `wasmparser` takes at
/// most. It keeps both numbers to itself.
const MAX_LOCALS: u32 = 50_000;
const MAX_BODY_LEN: usize = 7_654_321;

/// Rewrites every direct call of a function whose signature and bytes match the builtin exactly,
/// except in a function that would pass a limit by it.
pub(crate) fn lower(wasm: Vec<u8>) -> Vec<u8> {
    lowered(&wasm).unwrap_or(wasm)
}

/// `None` for a module without the builtin, and for one that does not parse, which `Module::new`
/// refuses.
fn lowered(wasm: &[u8]) -> Option<Vec<u8>> {
    let mut calls = Calls::read(wasm)?;
    if calls.multiply.is_empty() {
        return None;
    }
    let mut module = Module::new();
    calls.parse_core_module(&mut module, Parser::new(0), wasm).ok()?;
    Some(module.finish())
}

/// What the rewritten bodies need of their module.
struct Calls {
    /// The indices of the builtin's copies, ascending.
    multiply: Vec<u32>,
    /// The parameter count of each body still to be written; the body's locals follow them.
    params: vec::IntoIter<u32>,
}

impl Calls {
    fn read(wasm: &[u8]) -> Option<Self> {
        let mut types: Vec<FuncType> = Vec::new();
        let mut functions = Vec::new();
        let mut imported = 0;
        let mut multiply = Vec::new();
        let mut params = Vec::new();
        for payload in Parser::new(0).parse_all(wasm) {
            let payload = payload.ok()?;
            if let Payload::TypeSection(section) = payload {
                types = section.into_iter_err_on_gc_types().collect::<Result<_, _>>().ok()?;
            } else if let Payload::ImportSection(section) = payload {
                for import in section.into_imports() {
                    imported += u32::from(matches!(import.ok()?.ty, TypeRef::Func(_)));
                }
            } else if let Payload::FunctionSection(section) = payload {
                for ty in section {
                    functions.push(usize::try_from(ty.ok()?).ok()?);
                }
            } else if let Payload::CodeSectionEntry(body) = payload {
                let ty = types.get(*functions.get(params.len())?)?;
                if ty.params() == PARAMS
                    && ty.results().is_empty()
                    && MULTIPLY_BODIES.iter().any(|known| body.as_bytes() == known.as_slice())
                {
                    multiply.push(imported + u32::try_from(params.len()).ok()?);
                }
                params.push(u32::try_from(ty.params().len()).ok()?);
            }
        }
        Some(Self { multiply, params: params.into_iter() })
    }

    fn multiplies(&self, operator: &Operator<'_>) -> bool {
        matches!(operator, Operator::Call { function_index }
            if self.multiply.binary_search(function_index).is_ok())
    }

    /// The function with the product in place of each call, its own locals from `first`. `None` for
    /// one without a call, and for one that would pass a limit.
    fn rewritten(
        &mut self,
        func: &FunctionBody<'_>,
        mut first: u32,
    ) -> Result<Option<Function>, Error<Infallible>> {
        let mut operators = func.get_operators_reader()?.into_iter();
        if !operators.any(|operator| operator.is_ok_and(|operator| self.multiplies(&operator))) {
            return Ok(None);
        }
        let mut locals = Vec::new();
        for group in func.get_locals_reader()? {
            let (count, ty) = group?;
            first = first.saturating_add(count);
            locals.push((count, self.val_type(ty)?));
        }
        if first > MAX_LOCALS - 5 {
            return Ok(None);
        }
        locals.extend([(1, wasm_encoder::ValType::I32), (4, wasm_encoder::ValType::I64)]);
        let mut function = Function::new(locals);
        for operator in func.get_operators_reader()? {
            let operator = operator?;
            if self.multiplies(&operator) {
                product(first, &mut function);
            } else {
                let _ = function.instruction(&self.instruction(operator)?);
            }
            if function.byte_len() > MAX_BODY_LEN {
                return Ok(None);
            }
        }
        Ok(Some(function))
    }
}

impl Reencode for Calls {
    type Error = Infallible;

    fn parse_function_body(
        &mut self,
        code: &mut CodeSection,
        func: FunctionBody<'_>,
    ) -> Result<(), Error<Infallible>> {
        // reason: `read` counted the parameters of every body.
        let params = self.params.next().expect("a body has a type");
        let _ = match self.rewritten(&func, params)? {
            Some(function) => code.function(&function),
            None => code.raw(func.as_bytes()),
        };
        Ok(())
    }
}

/// The builtin's product and its two stores, in their order, with the operands on the stack and
/// five locals free from `pointer`.
fn product(pointer: u32, function: &mut Function) {
    let [left, left_high, right, high] = [1, 2, 3, 4].map(|local| pointer + local);
    let [low, upper] = [0, 8].map(|offset| MemArg { offset, align: 3, memory_index: 0 });
    for instruction in [
        Instruction::LocalSet(high),
        Instruction::LocalSet(right),
        Instruction::LocalSet(left_high),
        Instruction::LocalSet(left),
        Instruction::LocalTee(pointer),
        // The low product contributes both words. The two mixed products contribute only to the
        // high word, since each is already shifted by 64 bits. The high product is discarded.
        Instruction::LocalGet(left),
        Instruction::LocalGet(right),
        Instruction::I64MulWideU,
        Instruction::LocalGet(left),
        Instruction::LocalGet(high),
        Instruction::I64Mul,
        Instruction::I64Add,
        Instruction::LocalGet(left_high),
        Instruction::LocalGet(right),
        Instruction::I64Mul,
        Instruction::I64Add,
        Instruction::LocalSet(high),
        Instruction::I64Store(low),
        Instruction::LocalGet(pointer),
        Instruction::LocalGet(high),
        Instruction::I64Store(upper),
    ] {
        let _ = function.instruction(&instruction);
    }
}

#[cfg(test)]
mod tests;
