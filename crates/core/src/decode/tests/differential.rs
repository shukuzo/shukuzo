//! Differential checks of the program decoder against `scale-decode` validation, skipping,
//! round-trip encoding, and whole-column projection.

use std::sync::Arc;

use arrow::array::{Array as _, AsArray as _};
use arrow::datatypes::{DataType, FieldRef};
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use parity_scale_codec::{Compact, DecodeAll as _, Encode};
use scale_decode::visitor::IgnoreVisitor;
use scale_info::{PortableRegistry, TypeDef, TypeDefPrimitive};

use crate::decode::DecodeError;
use crate::decode::program::Program;
use crate::decode::program::declared::{Binding, Selection};
use crate::memory::Charge;
use crate::schema::alignment::{Declaration, Domain};
use crate::schema::declaration::{Runtime, Tree, Wire};
use crate::ss58::Format;

/// A seeded xorshift64* stream.
struct Seed(u64);

impl Seed {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }

    fn bytes(&mut self, count: usize, output: &mut Vec<u8>) {
        output.extend((0..count).map(|_| self.next() as u8));
    }
}

/// The primitive a compact's target reaches through single-field composites and tuples.
#[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
fn compact_primitive(types: &PortableRegistry, mut id: u32) -> Option<TypeDefPrimitive> {
    loop {
        match &types.resolve(id)?.type_def {
            TypeDef::Primitive(primitive) => return Some(primitive.clone()),
            TypeDef::Composite(composite) if composite.fields.len() == 1 => {
                id = composite.fields[0].ty.id;
            }
            TypeDef::Tuple(tuple) if tuple.fields.len() == 1 => id = tuple.fields[0].id,
            TypeDef::Compact(compact) => id = compact.type_param.id,
            _ => return None,
        }
    }
}

/// Appends one canonical SCALE value of portable type `id`; past `depth` 4 sequences are empty and
/// variants take their fewest fields, so recursive types end.
#[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
fn generate(types: &PortableRegistry, id: u32, seed: &mut Seed, depth: u32, output: &mut Vec<u8>) {
    let deep = depth > 4;
    // reason: every id comes from the registry's own type references.
    match &types.resolve(id).expect("registry type").type_def {
        TypeDef::Primitive(primitive) => match primitive {
            TypeDefPrimitive::Bool => output.push(seed.below(2) as u8),
            TypeDefPrimitive::Char => {
                let char = char::from_u32(seed.below(0xD7FF) as u32)
                    .expect("a scalar below the surrogates");
                (char as u32).encode_to(output);
            }
            TypeDefPrimitive::Str => {
                let length = if deep { 0 } else { seed.below(12) as usize };
                let text: String =
                    (0..length).map(|_| char::from(b'a' + seed.below(26) as u8)).collect();
                text.encode_to(output);
            }
            TypeDefPrimitive::U8 | TypeDefPrimitive::I8 => seed.bytes(1, output),
            TypeDefPrimitive::U16 | TypeDefPrimitive::I16 => seed.bytes(2, output),
            TypeDefPrimitive::U32 | TypeDefPrimitive::I32 => seed.bytes(4, output),
            TypeDefPrimitive::U64 | TypeDefPrimitive::I64 => seed.bytes(8, output),
            TypeDefPrimitive::U128 | TypeDefPrimitive::I128 => seed.bytes(16, output),
            TypeDefPrimitive::U256 | TypeDefPrimitive::I256 => seed.bytes(32, output),
        },
        TypeDef::Compact(compact) => {
            let value = seed.next() >> seed.below(64);
            match compact_primitive(types, compact.type_param.id) {
                Some(TypeDefPrimitive::U8) => Compact(value as u8).encode_to(output),
                Some(TypeDefPrimitive::U16) => Compact(value as u16).encode_to(output),
                Some(TypeDefPrimitive::U32) => Compact(value as u32).encode_to(output),
                Some(TypeDefPrimitive::U64) => Compact(value).encode_to(output),
                Some(TypeDefPrimitive::U128) => {
                    Compact(u128::from(value) << seed.below(64)).encode_to(output);
                }
                // reason: a compact over a unit encodes as nothing.
                None => {}
                Some(other) => panic!("compact over {other:?}"),
            }
        }
        TypeDef::Sequence(sequence) => {
            let length = if deep || !inhabited(types, sequence.type_param.id, 0) {
                0
            } else {
                seed.below(4) as u32
            };
            Compact(length).encode_to(output);
            for _ in 0..length {
                generate(types, sequence.type_param.id, seed, depth + 1, output);
            }
        }
        TypeDef::Array(array) => {
            for _ in 0..array.len {
                generate(types, array.type_param.id, seed, depth + 1, output);
            }
        }
        TypeDef::Tuple(tuple) => {
            for field in &tuple.fields {
                generate(types, field.id, seed, depth + 1, output);
            }
        }
        TypeDef::Composite(composite) => {
            for field in &composite.fields {
                generate(types, field.ty.id, seed, depth + 1, output);
            }
        }
        TypeDef::Variant(variant) => {
            let candidates: Vec<_> = variant
                .variants
                .iter()
                .filter(|variant| {
                    variant.fields.iter().all(|field| inhabited(types, field.ty.id, 0))
                })
                .collect();
            let chosen = if deep {
                candidates.iter().min_by_key(|variant| variant.fields.len())
            } else {
                candidates.get(seed.below(candidates.len().max(1) as u64) as usize)
            };
            // reason: an uninhabited enum has no value to generate.
            let chosen = chosen.expect("inhabited variant");
            output.push(chosen.index);
            for field in &chosen.fields {
                generate(types, field.ty.id, seed, depth + 1, output);
            }
        }
        TypeDef::BitSequence(bits) => {
            let width = match &types.resolve(bits.bit_store_type.id).unwrap().type_def {
                TypeDef::Primitive(TypeDefPrimitive::U8) => 1,
                TypeDef::Primitive(TypeDefPrimitive::U16) => 2,
                TypeDef::Primitive(TypeDefPrimitive::U32) => 4,
                _ => 8,
            };
            let words = if deep { 0 } else { seed.below(3) as usize };
            Compact((words * width * 8) as u32).encode_to(output);
            seed.bytes(words * width, output);
        }
    }
}

/// Whether a value of `id` can be generated: no uninhabited enum is reachable on every path.
fn inhabited(types: &PortableRegistry, id: u32, depth: u32) -> bool {
    if depth > 64 {
        return true;
    }
    match &types.resolve(id).unwrap().type_def {
        TypeDef::Variant(variant) => variant.variants.iter().any(|variant| {
            variant.fields.iter().all(|field| inhabited(types, field.ty.id, depth + 1))
        }),
        TypeDef::Composite(composite) => {
            composite.fields.iter().all(|field| inhabited(types, field.ty.id, depth + 1))
        }
        TypeDef::Tuple(tuple) => {
            tuple.fields.iter().all(|field| inhabited(types, field.id, depth + 1))
        }
        TypeDef::Array(array) => array.len == 0 || inhabited(types, array.type_param.id, depth + 1),
        TypeDef::Primitive(_)
        | TypeDef::Compact(_)
        | TypeDef::Sequence(_)
        | TypeDef::BitSequence(_) => true,
    }
}

type Decoded = Result<(arrow::array::ArrayRef, usize), DecodeError>;

fn programmed(program: &Program, rows: &[&[u8]]) -> Decoded {
    let mut charge = Charge::default();
    let mut decoder = program.decoder(rows.len(), &mut charge)?;
    let mut rest = 0;
    for row in rows {
        let (next, left) = decoder.append(row, &mut charge)?;
        rest += left.len();
        decoder = next;
    }
    let column = decoder.finish(&mut charge)?;
    Ok((Arc::clone(column.value()), rest))
}

fn batched(program: &Program, rows: &[&[u8]]) -> Decoded {
    let mut charge = Charge::default();
    let mut inputs = rows.to_vec();
    let column = program
        .decoder(rows.len(), &mut charge)?
        .extend(&mut inputs, &mut charge)?
        .finish(&mut charge)?;
    let rest = inputs.iter().map(|left| left.len()).sum();
    Ok((Arc::clone(column.value()), rest))
}

fn skipped(program: &Program, rows: &[&[u8]]) -> Result<usize, DecodeError> {
    let mut charge = Charge::default();
    let mut rest = 0;
    for row in rows {
        let mut input = *row;
        program.pass(&mut input, &mut charge)?;
        rest += input.len();
    }
    Ok(rest)
}

fn same(left: &Decoded, right: &Decoded, context: &str) {
    match (left, right) {
        (Ok((left, left_rest)), Ok((right, right_rest))) => {
            assert_eq!(left.data_type(), right.data_type(), "{context}");
            assert_eq!(left, right, "{context}");
            assert_eq!(left_rest, right_rest, "{context}");
        }
        (Err(left), Err(right)) => {
            assert!(
                crate::decode::tests::same_refusal(left, right),
                "{context}: {left:?} versus {right:?}"
            )
        }
        (left, right) => panic!("{context}: {left:?} versus {right:?}"),
    }
}

fn same_pass(decoded: &Decoded, passed: &Result<usize, DecodeError>, context: &str) {
    match (decoded, passed) {
        (Ok((_, left_rest)), Ok(right_rest)) => assert_eq!(left_rest, right_rest, "{context}"),
        (Err(left), Err(right)) => {
            assert!(
                crate::decode::tests::same_refusal(left, right),
                "{context}: {left:?} versus {right:?}"
            )
        }
        (left, right) => panic!("{context}: {left:?} versus {right:?}"),
    }
}

fn same_pass_prefix(decoded: &Decoded, passed: &Result<usize, DecodeError>, context: &str) {
    match (decoded, passed) {
        (Ok((_, left_rest)), Ok(right_rest)) => assert_eq!(left_rest, right_rest, "{context}"),
        (Err(left), Err(right)) => {
            assert_eq!(left.kind(), right.kind(), "{context}: {left:?} versus {right:?}");
        }
        (left, right) => panic!("{context}: {left:?} versus {right:?}"),
    }
}

pub(crate) struct DeclaredType {
    pub wire: Arc<Wire<Tree>>,
    pub declaration: Declaration,
    pub field: FieldRef,
}

impl DeclaredType {
    pub(crate) fn program(&self, paths: Option<&[Vec<usize>]>) -> Program {
        let mut selection = Selection::new(Arc::clone(&self.field)).with_ss58(Format::bind(42));
        if let Some(paths) = paths {
            let borrowed: Vec<&[usize]> = paths.iter().map(Vec::as_slice).collect();
            selection = selection.project(&borrowed).unwrap();
        }
        Program::declared(&Binding::from(self.wire.as_ref()), &selection, &mut Charge::default())
            .unwrap()
    }

    pub(crate) fn skip(&self) -> Program {
        Program::skip_declared(&Binding::from(self.wire.as_ref()), &mut Charge::default()).unwrap()
    }
}

pub(crate) fn declared_of(registry: PortableRegistry, id: u32) -> DeclaredType {
    let metadata = crate::schema::tests::metadata(registry);
    let runtime = Runtime::read(&metadata.1).unwrap();
    let wire = Arc::new(runtime.tree(id).unwrap());
    let mut charge = Charge::default();
    let declaration = Declaration::bound("value", &wire.as_ref().into(), &mut charge).unwrap();
    let domain = Domain::new_charged(core::slice::from_ref(&declaration), &mut charge).unwrap();
    let field = Arc::clone(domain.field());
    DeclaredType { wire, declaration, field }
}

/// Every accepted type of the kept metadata: generated values as one batch, each value alone, and
/// every truncation of the first values decode alike through the program, batching, and skipping,
/// and agree with `scale-decode` on consumed bytes.
#[expect(
    clippy::disallowed_methods,
    reason = "the test owns the threads its independent types are checked on"
)]
#[test]
fn program_decodes_every_type_as_the_visitor() {
    let owner = Arc::new(
        RuntimeMetadataPrefixed::decode_all(
            &mut &shukuzo_test_utils::vectors::protected("shapes/finney/metadata.scale")[..],
        )
        .unwrap(),
    );
    let RuntimeMetadata::V16(metadata) = &owner.1 else { panic!("kept V16 metadata") };
    let types = &metadata.types;
    let runtime = Runtime::read(&owner.1).unwrap();
    let outer: [Option<crate::decode::program::walk::Stored>; 2] =
        [crate::schema::OuterEnum::Call, crate::schema::OuterEnum::Event]
            .into_iter()
            .zip(runtime.outer())
            .map(|(kind, id)| {
                id.map(|id| {
                    let bytes = crate::decode::program::walk::encode(
                        kind,
                        &runtime.outer_tree(id).unwrap(),
                        |_| Ok(Vec::new()),
                    )
                    .unwrap();
                    crate::decode::program::walk::Stored::read(&bytes, &mut Charge::default())
                        .unwrap()
                })
            })
            .collect::<Vec<_>>()
            .try_into()
            .unwrap();
    let mut accepted = Vec::new();
    for ty in &types.types {
        if !inhabited(types, ty.id, 0) {
            continue;
        }
        let Ok(wire) = runtime.tree(ty.id) else {
            continue;
        };
        let wire = Arc::new(wire);
        let binding = Binding {
            tree: &wire.root,
            definitions: &wire.definitions,
            outer: [outer[0].as_ref(), outer[1].as_ref()],
        };
        let mut charge = Charge::default();
        let Ok(declaration) = Declaration::bound("value", &binding, &mut charge) else {
            continue;
        };
        let Ok(domain) = Domain::new_charged(core::slice::from_ref(&declaration), &mut charge)
        else {
            continue;
        };
        let selection = Selection::new(Arc::clone(domain.field())).with_ss58(Format::bind(42));
        let Ok(program) = Program::declared(&binding, &selection, &mut charge) else {
            continue;
        };
        let skip = Program::skip_declared(&binding, &mut charge).unwrap();
        accepted.push((ty.id, declaration, program, skip));
    }
    let check = |(id, declaration, program, skip): &(u32, Declaration, Program, Program)| {
        let values: Vec<Vec<u8>> = (0..8)
            .map(|seed| {
                let mut seed = Seed::new((u64::from(*id) << 8) | seed);
                let mut bytes = Vec::new();
                generate(types, *id, &mut seed, 0, &mut bytes);
                bytes
            })
            .collect();
        let rows: Vec<&[u8]> = values.iter().map(Vec::as_slice).collect();
        let alone = programmed(program, &rows);
        same(&alone, &batched(program, &rows), &format!("type {id} batch"));
        if !program.uses_errors() {
            same_pass(&alone, &skipped(skip, &rows), &format!("type {id} skip"));
        }
        if let Ok((column, rest)) = &alone {
            assert_eq!(*rest, 0, "type {id} leftover bytes");
            for (row_index, row) in rows.iter().enumerate() {
                let mut cursor = *row;
                match scale_decode::visitor::decode_with_visitor(
                    &mut cursor,
                    *id,
                    types,
                    IgnoreVisitor::new(),
                ) {
                    Ok(()) => assert!(cursor.is_empty(), "type {id} visitor leftover bytes"),
                    Err(scale_decode::visitor::DecodeError::CannotDecodeCompactIntoType) => {}
                    Err(other) => panic!("type {id} visitor error: {other:?}"),
                }
                if !program.uses_errors() {
                    let mut encode_charge = Charge::default();
                    let reencoded = declaration
                        .native()
                        .native_literal(
                            column.as_ref(),
                            row_index,
                            Format::bind(42),
                            &mut encode_charge,
                        )
                        .unwrap();
                    assert_eq!(
                        reencoded.as_deref(),
                        Some(*row),
                        "type {id} row {row_index} reencode mismatch"
                    );
                }
            }
        }
        if !program.uses_errors() {
            for value in &values[..2] {
                for end in 0..value.len() {
                    let mut padded = value[..end].to_vec();
                    let decoded = programmed(program, &[&padded]);
                    same_pass_prefix(
                        &decoded,
                        &skipped(skip, &[&padded]),
                        &format!("type {id} prefix {end} of {value:?}"),
                    );
                    padded.push(0xFF);
                    let decoded = programmed(program, &[&padded]);
                    same_pass_prefix(
                        &decoded,
                        &skipped(skip, &[&padded]),
                        &format!("type {id} prefix {end} then 0xff"),
                    );
                }
            }
        }
    };
    let next = core::sync::atomic::AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for _ in 0..std::thread::available_parallelism().unwrap().get() {
            let _ = scope.spawn(|| {
                while let Some(kind) =
                    accepted.get(next.fetch_add(1, core::sync::atomic::Ordering::Relaxed))
                {
                    check(kind);
                }
            });
        }
    });
    assert!(accepted.len() > 500, "{} accepted types", accepted.len());
}

/// `array` restricted to `paths`, as a selection keeps it.
fn projected(
    array: &arrow::array::ArrayRef,
    field: &FieldRef,
    paths: &[&[usize]],
) -> arrow::array::ArrayRef {
    if paths.iter().any(|path| path.is_empty()) {
        return Arc::clone(array);
    }
    if paths.is_empty() {
        return arrow::array::new_null_array(&DataType::Null, array.len());
    }
    let nested = |index: usize| -> Vec<&[usize]> {
        paths.iter().filter(|path| path[0] == index).map(|path| &path[1..]).collect()
    };
    let selected = crate::decode::select(field, paths).unwrap();
    match (field.data_type(), selected.data_type()) {
        (DataType::Struct(fields), DataType::Struct(kept)) => {
            let array = array.as_struct();
            let columns = (0..fields.len())
                .filter(|&index| !nested(index).is_empty())
                .map(|index| projected(array.column(index), &fields[index], &nested(index)))
                .collect();
            Arc::new(arrow::array::StructArray::new(kept.clone(), columns, array.nulls().cloned()))
        }
        (DataType::List(item), DataType::List(kept)) => {
            let array = array.as_list::<i32>();
            Arc::new(arrow::array::ListArray::new(
                kept.clone(),
                array.offsets().clone(),
                projected(array.values(), item, &nested(0)),
                array.nulls().cloned(),
            ))
        }
        (DataType::FixedSizeList(item, width), DataType::FixedSizeList(kept, _)) => {
            let array = array.as_fixed_size_list();
            Arc::new(arrow::array::FixedSizeListArray::new(
                kept.clone(),
                *width,
                projected(array.values(), item, &nested(0)),
                array.nulls().cloned(),
            ))
        }
        _ => unreachable!("selection descends containers"),
    }
}

pub(crate) fn registered<T: scale_info::TypeInfo + 'static>() -> (PortableRegistry, u32) {
    let mut registry = scale_info::Registry::new();
    let id = registry.register_type(&scale_info::meta_type::<T>()).id;
    (registry.into(), id)
}

/// A compact over a unit tuple consumes nothing and writes every selected column valid.
#[test]
fn compact_unit_tuples_decode_as_the_visitor() {
    let (mut registry, id) = registered::<(Compact<u32>, ((),))>();
    let TypeDef::Tuple(tuple) = &registry.types[id as usize].ty.type_def else { panic!("tuple") };
    let (compact, unit) = (tuple.fields[0].id, tuple.fields[1].id);
    let TypeDef::Compact(def) = &mut registry.types[compact as usize].ty.type_def else {
        panic!("compact")
    };
    def.type_param = unit.into();
    let declared = declared_of(registry, compact);
    let whole_program = declared.program(None);
    for paths in [None, Some(vec![]), Some(vec![vec![0]])] {
        let program = declared.program(paths.as_deref());
        for rows in [&[][..], &[&[][..], &[7][..]][..]] {
            let actual = programmed(&program, rows);
            let expected = programmed(&whole_program, rows).map(|(array, rest)| {
                let Some(paths) = paths.as_deref() else {
                    return (array, rest);
                };
                let borrowed: Vec<&[usize]> = paths.iter().map(Vec::as_slice).collect();
                (projected(&array, &declared.field, &borrowed), rest)
            });
            same(&expected, &actual, &format!("{paths:?} {rows:?}"));
        }
    }
}

#[derive(parity_scale_codec::CompactAs, Encode, scale_info::TypeInfo)]
struct Unit {
    value: (),
}

#[test]
fn a_null_compact_unit_has_no_wire_encoding() {
    let (registry, id) = registered::<Compact<Unit>>();
    let declared = declared_of(registry, id);
    let null = arrow::array::new_null_array(declared.field.data_type(), 1);
    let mut charge = Charge::default();
    assert_eq!(
        declared.declaration.native().native_literal(null.as_ref(), 0, None, &mut charge).unwrap(),
        None
    );
}

fn check_fixed_columns<T: Encode + scale_info::TypeInfo + 'static>(values: &[T]) {
    let (registry, id) = registered::<T>();
    let declared = declared_of(registry, id);
    let program = declared.program(None);
    let skip = declared.skip();
    let encoded: Vec<_> = values.iter().map(Encode::encode).collect();
    let suffixed: Vec<_> =
        encoded.iter().map(|bytes| [bytes.as_slice(), &[0xA7, 0x19]].concat()).collect();
    let rows: Vec<_> = suffixed.iter().map(Vec::as_slice).collect();
    let mut inputs = rows.clone();
    let mut charge = Charge::default();
    let column = program
        .decoder(rows.len(), &mut charge)
        .unwrap()
        .extend(&mut inputs, &mut charge)
        .unwrap()
        .finish(&mut charge)
        .unwrap();
    assert!(inputs.iter().all(|rest| *rest == [0xA7, 0x19]));
    let bulk = Ok((Arc::clone(column.value()), inputs.iter().map(|rest| rest.len()).sum()));
    same(&programmed(&program, &rows), &bulk, "fixed columns appended separately");
    for (row, bytes) in encoded.iter().enumerate() {
        let mut charge = Charge::default();
        assert_eq!(
            declared
                .declaration
                .native()
                .native_literal(column.value().as_ref(), row, None, &mut charge)
                .unwrap(),
            Some(bytes.clone())
        );
        for end in 0..bytes.len() {
            let rows = [&bytes[..end]];
            same_pass(&programmed(&program, &rows), &skipped(&skip, &rows), "short fixed columns");
        }
    }
}

#[test]
fn fixed_columns_preserve_offsets_sparse_rows_and_short_input_errors() {
    let items = core::array::from_fn::<_, 4, _>(|index| {
        (
            index as u16 * 257,
            (0x8123_4567 + index as u32, i64::MIN + index as i64),
            [index as u8, 0xAB, 0xCD],
            u128::MAX - index as u128,
            i128::MIN + index as i128,
            (),
        )
    });
    check_fixed_columns(&[
        Some(items),
        None,
        Some(items.map(|(short, pair, bytes, wide, signed, unit)| {
            (short, pair, bytes, wide / 3, signed / 3, unit)
        })),
    ]);
    check_fixed_columns(&[Vec::new(), items[..3].to_vec(), items[1..].to_vec()]);
    check_fixed_columns(&[[false, true]; 2]);

    check_fixed_columns(&[vec![(1_u16, 2_u32), (3, 4)]]);
    check_fixed_columns(&[vec![((1_u16, 2_u32), (3_u64, ())), ((4, 5), (6, ()))]]);
    check_fixed_columns(&[Vec::new(), vec![(1_u16, Compact(Unit { value: () }))]]);
}

/// A fixed array of mixed leaves passed over unselected: compiled in time and memory linear in its
/// declaration, and short input fails as its first incomplete leaf does.
#[test]
fn unselected_mixed_arrays_pass_as_the_visitor() {
    let (registry, id) = registered::<([(u16, [u8; 1]); 65_536], u32)>();
    let declared = declared_of(registry, id);
    let program = declared.program(Some(&[vec![1]]));
    let skip = declared.skip();
    let whole = ([(7_u16, [9_u8]); 65_536], 5_u32).encode();
    for end in [0, 1, 2, 3, 4, whole.len() - 4, whole.len() - 1, whole.len()] {
        let rows = [&whole[..end]];
        same_pass(&programmed(&program, &rows), &skipped(&skip, &rows), &format!("{end}"));
    }

    let (mut registry, id) = registered::<([u8; 32], u32)>();
    let TypeDef::Tuple(tuple) = &registry.types[id as usize].ty.type_def else { panic!("tuple") };
    let integer = tuple.fields[0].id;
    let bytes = ([255_u8; 32], 0x1234_5678_u32).encode();
    let rows = [bytes.as_slice()];
    for primitive in [TypeDefPrimitive::U256, TypeDefPrimitive::I256] {
        registry.types[integer as usize].ty.type_def = TypeDef::Primitive(primitive);
        let declared = declared_of(registry.clone(), id);
        let whole = programmed(&declared.program(None), &rows);
        let (whole, rest) = whole.unwrap();
        assert_eq!(rest, 0);
        let selected = programmed(&declared.program(Some(&[vec![1]])), &rows);
        let expected = projected(&whole, &declared.field, &[&[1]]);
        same(&Ok((expected, 0)), &selected, "omitted integer");
        let (value, _) = selected.unwrap();
        let value = value.as_any().downcast_ref::<arrow::array::StructArray>().unwrap();
        assert_eq!(
            value.column(0).as_any().downcast_ref::<arrow::array::UInt32Array>().unwrap().value(0),
            0x1234_5678
        );
    }
}

/// An array whose size exceeds `usize` compiles; any input is too short for it.
#[test]
fn arrays_beyond_usize_compile_and_refuse_short_input() {
    // Four nested arrays of 65,536 elements of u16: the metadata of
    // `[[[[u16; 65_536]; 65_536]; 65_536]; 65_536]`, written out because the compiler refuses
    // that Rust type as too big for the target.
    let mut builder = scale_info::PortableRegistryBuilder::new();
    let mut id = builder.register_type(scale_info::Type::new(
        scale_info::Path::default(),
        Vec::new(),
        TypeDef::Primitive(TypeDefPrimitive::U16),
        Vec::new(),
    ));
    for _ in 0..4 {
        id = builder.register_type(scale_info::Type::new(
            scale_info::Path::default(),
            Vec::new(),
            TypeDef::Array(scale_info::TypeDefArray::new(65_536, id.into())),
            Vec::new(),
        ));
    }
    let declared = declared_of(builder.finish(), id);
    for program in [declared.program(None), declared.program(Some(&[]))] {
        assert_eq!(
            programmed(&program, &[&[1, 2, 3]]).unwrap_err().kind(),
            crate::error::ErrorKind::Source
        );
    }
}

#[derive(Encode, scale_info::TypeInfo)]
pub(crate) struct Inner {
    left: u16,
    right: Vec<u8>,
}

#[expect(trivial_numeric_casts, reason = "the derived encoder casts each variant index")]
mod derived;

use derived::Call;

fn compare_selections<T: Encode + scale_info::TypeInfo + 'static>(
    values: &[T],
    selections: &[Vec<Vec<usize>>],
) {
    let (registry, id) = registered::<T>();
    let declared = declared_of(registry, id);
    let encoded: Vec<_> = values.iter().map(Encode::encode).collect();
    let suffixed: Vec<_> =
        encoded.iter().map(|bytes| [bytes.as_slice(), &[0xAF]].concat()).collect();
    let rows: Vec<_> = suffixed.iter().map(Vec::as_slice).collect();
    let whole = programmed(&declared.program(None), &rows).unwrap().0;
    let first = &encoded[0];
    let cut = [&first[..first.len() - 1]];
    for selection in selections {
        let program = declared.program(Some(selection));
        let mut charge = Charge::default();
        let mut decoder = program.decoder(rows.len(), &mut charge).unwrap();
        for row in &rows {
            let (next, suffix) = decoder.append(row, &mut charge).unwrap();
            assert_eq!(suffix, [0xAF]);
            decoder = next;
        }
        let column = decoder.finish(&mut charge).unwrap();
        let selected = column.value();
        let borrowed: Vec<&[usize]> = selection.iter().map(Vec::as_slice).collect();
        let expected = projected(&whole, &declared.field, &borrowed);
        assert_eq!(selected.to_data(), expected.to_data(), "{selection:?}");
        let _ = programmed(&program, &cut).unwrap_err();
    }
    for program in [declared.program(None), declared.program(Some(&[]))] {
        let _ = programmed(&program, &cut).unwrap_err();
    }
}

/// Selecting one variant of an enum keeps its optional fields as the whole value holds them:
/// `Some` stays `Some` with its value, `None` stays `None`, and a row of another variant is NULL.
#[test]
fn a_selected_variant_keeps_its_optional_fields() {
    let (registry, id) = registered::<Call>();
    let declared = declared_of(registry, id);
    let DataType::Struct(fields) = declared.field.data_type() else { panic!("call") };
    let (announce, _) = fields.find("Announce").unwrap();
    let values = [
        Call::Other(1),
        Call::Announce {
            bytes: Some(vec![129, 18, 7]),
            number: Some(5),
            inner: Some(Inner { left: 9, right: vec![1, 2] }),
        },
        Call::Announce { bytes: None, number: None, inner: None },
        Call::Announce {
            bytes: Some(Vec::new()),
            number: None,
            inner: Some(Inner { left: 0, right: Vec::new() }),
        },
    ];
    compare_selections(
        &values,
        &[
            vec![],
            vec![vec![]],
            vec![vec![0]],
            vec![vec![announce]],
            vec![vec![announce, 0]],
            vec![vec![announce, 2]],
            vec![vec![announce, 0], vec![announce, 2]],
            vec![vec![0], vec![announce, 0], vec![announce, 1]],
        ],
    );
    let [other, present, absent, partial] = values;
    let siblings = [(7_u64, other, 2_u32), (8, present, 3), (9, absent, 4), (10, partial, 5)];
    compare_selections(
        &siblings,
        &[vec![vec![0]], vec![vec![0], vec![2]], vec![vec![1, announce, 1]], vec![vec![1, 0]]],
    );
    compare_selections(&[Some(vec![(7_u64, 2_u32), (8, 3)]), None], &[vec![vec![0, 1]]]);
}

/// A truncated sequence claiming a huge count fails on its first missing item instead of
/// pre-allocating a cursor slice proportional to the unverified count.
#[test]
fn truncated_huge_sequence_does_not_preallocate_cursors() {
    let truncated: [u8; 4] = [0x02, 0x00, 0x01, 0xFF];
    for (registry, id) in [registered::<Vec<u32>>(), registered::<Vec<String>>()] {
        let declared = declared_of(registry, id);
        let program = declared.program(None);
        let skip = declared.skip();
        let decoded = programmed(&program, &[&truncated]);
        let passed = skipped(&skip, &[&truncated]);
        assert!(decoded.is_err());
        same_pass_prefix(&decoded, &passed, "truncated huge sequence");
    }
}
