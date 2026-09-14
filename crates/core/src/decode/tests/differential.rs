//! Generated canonical values for every portable type of the kept metadata, decoded into Arrow and
//! re-encoded. The plan decoder's differential compares against these same inputs.

use crate::decode::DecodeError;
use crate::decode::program::Program;
use crate::decode::tests::ReferenceError;
use crate::decode::tests::visitor::Builder;
use crate::encode;
use crate::memory::Charge;
use crate::schema::Schema;
use arrow::datatypes::DataType;
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use parity_scale_codec::{Compact, DecodeAll as _, Encode};
use scale_info::{PortableRegistry, TypeDef, TypeDefPrimitive};
use shukuzo_test_utils::vectors::protected;
use std::sync::Arc;

/// A seeded xorshift64* stream.
pub(crate) struct Seed(u64);

impl Seed {
    pub(crate) fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    pub(crate) fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }

    fn bytes(&mut self, count: usize, out: &mut Vec<u8>) {
        out.extend((0..count).map(|_| self.next() as u8));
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
pub(crate) fn generate(
    types: &PortableRegistry,
    id: u32,
    seed: &mut Seed,
    depth: u32,
    out: &mut Vec<u8>,
) {
    let deep = depth > 4;
    // reason: every id comes from the registry's own type references.
    match &types.resolve(id).expect("registry type").type_def {
        TypeDef::Primitive(primitive) => match primitive {
            TypeDefPrimitive::Bool => out.push(seed.below(2) as u8),
            TypeDefPrimitive::Char => {
                let char = char::from_u32(seed.below(0xD7FF) as u32)
                    .expect("a scalar below the surrogates");
                (char as u32).encode_to(out);
            }
            TypeDefPrimitive::Str => {
                let length = if deep { 0 } else { seed.below(12) as usize };
                let text: String =
                    (0..length).map(|_| char::from(b'a' + seed.below(26) as u8)).collect();
                text.encode_to(out);
            }
            TypeDefPrimitive::U8 | TypeDefPrimitive::I8 => seed.bytes(1, out),
            TypeDefPrimitive::U16 | TypeDefPrimitive::I16 => seed.bytes(2, out),
            TypeDefPrimitive::U32 | TypeDefPrimitive::I32 => seed.bytes(4, out),
            TypeDefPrimitive::U64 | TypeDefPrimitive::I64 => seed.bytes(8, out),
            TypeDefPrimitive::U128 | TypeDefPrimitive::I128 => seed.bytes(16, out),
            TypeDefPrimitive::U256 | TypeDefPrimitive::I256 => seed.bytes(32, out),
        },
        TypeDef::Compact(compact) => {
            let value = seed.next() >> seed.below(64);
            match compact_primitive(types, compact.type_param.id) {
                Some(TypeDefPrimitive::U8) => Compact(value as u8).encode_to(out),
                Some(TypeDefPrimitive::U16) => Compact(value as u16).encode_to(out),
                Some(TypeDefPrimitive::U32) => Compact(value as u32).encode_to(out),
                Some(TypeDefPrimitive::U64) => Compact(value).encode_to(out),
                Some(TypeDefPrimitive::U128) => {
                    Compact(u128::from(value) << seed.below(64)).encode_to(out);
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
            Compact(length).encode_to(out);
            for _ in 0..length {
                generate(types, sequence.type_param.id, seed, depth + 1, out);
            }
        }
        TypeDef::Array(array) => {
            for _ in 0..array.len {
                generate(types, array.type_param.id, seed, depth + 1, out);
            }
        }
        TypeDef::Tuple(tuple) => {
            for field in &tuple.fields {
                generate(types, field.id, seed, depth + 1, out);
            }
        }
        TypeDef::Composite(composite) => {
            for field in &composite.fields {
                generate(types, field.ty.id, seed, depth + 1, out);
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
            out.push(chosen.index);
            for field in &chosen.fields {
                generate(types, field.ty.id, seed, depth + 1, out);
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
            Compact((words * width * 8) as u32).encode_to(out);
            seed.bytes(words * width, out);
        }
    }
}

/// Whether a value of `id` can be generated: no uninhabited enum is reachable on every path.
pub(crate) fn inhabited(types: &PortableRegistry, id: u32, depth: u32) -> bool {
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

#[test]
fn generated_values_of_every_type_reconstruct() {
    let owner = Arc::new(
        RuntimeMetadataPrefixed::decode_all(&mut &protected("shapes/finney/metadata.scale")[..])
            .unwrap(),
    );
    let RuntimeMetadata::V16(metadata) = &owner.1 else { panic!("kept V16 metadata") };
    let types = &metadata.types;
    let base = Schema::new(Arc::clone(&owner), &crate::schema::tests::IDENTITY, &[]).unwrap();
    let (mut accepted, mut values) = (0, 0);
    for ty in &types.types {
        if !inhabited(types, ty.id, 0) {
            continue;
        }
        let Ok(schema) = base.select(&[("value", ty.id)]) else {
            continue;
        };
        accepted += 1;
        for seed in 0..8 {
            let mut seed = Seed::new((u64::from(ty.id) << 8) | seed);
            let mut bytes = Vec::new();
            generate(types, ty.id, &mut seed, 0, &mut bytes);
            let mut charge = Charge::default();
            let appended =
                Builder::with_capacity(&schema, 0, 0, 0, &mut charge).unwrap().append(&bytes);
            let (builder, rest) = match appended {
                Ok(appended) => appended,
                Err(error) => panic!("type {}: {error:?}", ty.id),
            };
            assert!(rest.is_empty(), "type {} leaves {} bytes", ty.id, rest.len());
            let column = builder.finish().unwrap();
            assert_eq!(
                encode::rows(&schema, 0, column.value().as_ref()).unwrap().row(0).unwrap(),
                bytes,
                "type {}",
                ty.id
            );
            values += 1;
        }
    }
    assert!(accepted > 500, "{accepted} accepted types");
    assert_eq!(values, accepted * 8);
}

type Decoded = Result<(arrow::array::ArrayRef, usize), DecodeError>;

/// Today's visitor over `rows`, selected by `paths`.
fn visited(schema: &Schema, paths: Option<&[Vec<usize>]>, rows: &[&[u8]]) -> Decoded {
    let mut charge = Charge::default();
    let mut builder = match paths {
        Some(paths) => {
            Builder::selected_with_capacity(schema, 0, paths, rows.len(), 0, &mut charge)
        }
        None => Builder::with_capacity(schema, 0, rows.len(), 0, &mut charge),
    }
    .map_err(ReferenceError::decoded)?;
    let mut rest = 0;
    for row in rows {
        let (next, left) = builder.append(row).map_err(ReferenceError::decoded)?;
        rest += left.len();
        builder = next;
    }
    let column = builder.finish().map_err(ReferenceError::decoded)?;
    Ok((Arc::clone(column.value()), rest))
}

fn programmed(program: &Program, rows: &[&[u8]]) -> Decoded {
    let mut charge = Charge::default();
    let mut decoder = program.decoder(rows.len(), 0, &mut charge)?;
    let mut rest = 0;
    for row in rows {
        let (next, left) = decoder.append(row, &mut charge)?;
        rest += left.len();
        decoder = next;
    }
    let column = decoder.finish(&mut charge)?;
    Ok((Arc::clone(column.value()), rest))
}

fn same(left: &Decoded, right: &Decoded, context: &str) {
    match (left, right) {
        (Ok((left, left_rest)), Ok((right, right_rest))) => {
            assert_eq!(left.data_type(), right.data_type(), "{context}");
            assert_eq!(left, right, "{context}");
            assert_eq!(left_rest, right_rest, "{context}");
        }
        (Err(left), Err(right)) => {
            assert!(super::same_refusal(left, right), "{context}: {left:?} versus {right:?}")
        }
        (left, right) => panic!("{context}: {left:?} versus {right:?}"),
    }
}

pub(crate) fn finney() -> Arc<RuntimeMetadataPrefixed> {
    Arc::new(
        RuntimeMetadataPrefixed::decode_all(&mut &protected("shapes/finney/metadata.scale")[..])
            .unwrap(),
    )
}

/// Every accepted type of the kept metadata: generated values as one batch, each value alone, and
/// every truncation of the first values decode alike through the program and the visitor. The
/// types are independent, so the machine's threads take them in turn; a type that decodes apart
/// still fails the test, naming it.
#[expect(
    clippy::disallowed_methods,
    reason = "the test owns the threads its independent types are checked on"
)]
#[test]
fn program_decodes_every_type_as_the_visitor() {
    let owner = finney();
    let RuntimeMetadata::V16(metadata) = &owner.1 else { panic!("kept V16 metadata") };
    let types = &metadata.types;
    let base = Schema::new(Arc::clone(&owner), &crate::schema::tests::IDENTITY, &[]).unwrap();
    let mut accepted = Vec::new();
    for ty in &types.types {
        if !inhabited(types, ty.id, 0) {
            continue;
        }
        let Ok(schema) = base.select(&[("value", ty.id)]) else {
            continue;
        };
        accepted.push((ty.id, schema));
    }
    let check = |(id, schema): &(u32, Schema)| {
        let program = Program::new(schema, 0).unwrap();
        let values: Vec<Vec<u8>> = (0..8)
            .map(|seed| {
                let mut seed = Seed::new((u64::from(*id) << 8) | seed);
                let mut bytes = Vec::new();
                generate(types, *id, &mut seed, 0, &mut bytes);
                bytes
            })
            .collect();
        let rows: Vec<&[u8]> = values.iter().map(Vec::as_slice).collect();
        same(
            &visited(schema, None, &rows),
            &programmed(&program, &rows),
            &format!("type {id} batch"),
        );
        for value in &values[..2] {
            for end in 0..value.len() {
                let mut padded = value[..end].to_vec();
                same(
                    &visited(schema, None, &[&padded]),
                    &programmed(&program, &[&padded]),
                    &format!("type {id} prefix {end} of {value:?}"),
                );
                padded.push(0xFF);
                same(
                    &visited(schema, None, &[&padded]),
                    &programmed(&program, &[&padded]),
                    &format!("type {id} prefix {end} then 0xff"),
                );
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

/// The Arrow field paths below `field`, to `depth` levels.
#[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
pub(crate) fn paths(
    field: &arrow::datatypes::Field,
    depth: usize,
    prefix: &mut Vec<usize>,
    out: &mut Vec<Vec<usize>>,
) {
    if depth == 0 {
        return;
    }
    let children: Vec<&arrow::datatypes::FieldRef> = match field.data_type() {
        DataType::Struct(fields) => fields.iter().collect(),
        DataType::List(item) | DataType::FixedSizeList(item, _) => vec![item],
        _ => return,
    };
    for (index, child) in children.into_iter().enumerate() {
        prefix.push(index);
        out.push(prefix.clone());
        paths(child, depth - 1, prefix, out);
        let _ = prefix.pop();
    }
}

/// `array` restricted to `paths`, as a selection keeps it.
fn projected(
    array: &arrow::array::ArrayRef,
    field: &arrow::datatypes::FieldRef,
    paths: &[&[usize]],
) -> arrow::array::ArrayRef {
    use arrow::array::{Array as _, AsArray as _};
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

/// For the richest accepted types, selections of one, two and three paths decode as the visitor
/// decodes them and as the whole value's arrays projected to those paths.
#[test]
fn selected_programs_equal_the_projected_whole() {
    let owner = finney();
    let RuntimeMetadata::V16(metadata) = &owner.1 else { panic!("kept V16 metadata") };
    let types = &metadata.types;
    let base = Schema::new(Arc::clone(&owner), &crate::schema::tests::IDENTITY, &[]).unwrap();
    let mut rich: Vec<(usize, u32)> = Vec::new();
    for ty in &types.types {
        if !inhabited(types, ty.id, 0) {
            continue;
        }
        let Ok(schema) = base.select(&[("value", ty.id)]) else {
            continue;
        };
        let mut all = Vec::new();
        paths(&schema.columns()[0].1, 64, &mut Vec::new(), &mut all);
        rich.push((all.len(), ty.id));
    }
    rich.sort_unstable();
    let mut checked = 0;
    for &(_, id) in rich.iter().rev().take(6) {
        let schema = base.select(&[("value", id)]).unwrap();
        let field = &schema.columns()[0].1;
        let values: Vec<Vec<u8>> = (0..16)
            .map(|seed| {
                let mut seed = Seed::new((u64::from(id) << 8) | seed);
                let mut bytes = Vec::new();
                generate(types, id, &mut seed, 0, &mut bytes);
                bytes
            })
            .collect();
        let rows: Vec<&[u8]> = values.iter().map(Vec::as_slice).collect();
        let whole = programmed(&Program::new(&schema, 0).unwrap(), &rows).unwrap().0;
        let mut candidates = Vec::new();
        paths(field, 4, &mut Vec::new(), &mut candidates);
        let mut seed = Seed::new(u64::from(id));
        let mut selections: Vec<Vec<Vec<usize>>> = vec![Vec::new()];
        selections.extend(candidates.iter().map(|path| vec![path.clone()]));
        for size in [2, 3] {
            for _ in 0..candidates.len() {
                let mut chosen: Vec<Vec<usize>> = (0..size)
                    .map(|_| candidates[(seed.next() % candidates.len() as u64) as usize].clone())
                    .collect();
                chosen.sort();
                chosen.dedup();
                selections.push(chosen);
            }
        }
        for selection in selections {
            let program = Program::selected(&schema, 0, &selection).unwrap();
            let decoded = programmed(&program, &rows);
            same(
                &visited(&schema, Some(&selection), &rows),
                &decoded,
                &format!("type {id} selection {selection:?}"),
            );
            let borrowed: Vec<&[usize]> = selection.iter().map(Vec::as_slice).collect();
            assert_eq!(
                &decoded.unwrap().0,
                &projected(&whole, field, &borrowed),
                "type {id} selection {selection:?}"
            );
            checked += 1;
        }
    }
    assert!(checked > 100, "{checked} selections");
}

pub(crate) fn registered<T: scale_info::TypeInfo + 'static>() -> (PortableRegistry, u32) {
    let mut registry = scale_info::Registry::new();
    let id = registry.register_type(&scale_info::meta_type::<T>()).id;
    (registry.into(), id)
}

pub(crate) fn schema_of(registry: PortableRegistry, id: u32) -> Schema {
    Schema::new(
        crate::schema::tests::metadata(registry),
        &crate::schema::tests::IDENTITY,
        &[("value", id)],
    )
    .unwrap()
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
    let schema = schema_of(registry, compact);
    for paths in [None, Some(vec![]), Some(vec![vec![0]])] {
        let program = match &paths {
            Some(paths) => Program::selected(&schema, 0, paths).unwrap(),
            None => Program::new(&schema, 0).unwrap(),
        };
        for rows in [&[][..], &[&[][..], &[7][..]][..]] {
            same(
                &visited(&schema, paths.as_deref(), rows),
                &programmed(&program, rows),
                &format!("{paths:?} {rows:?}"),
            );
        }
    }
}

#[test]
fn fixed_columns_preserve_offsets_sparse_rows_and_short_input_errors() {
    fn check<T: Encode + scale_info::TypeInfo + 'static>(values: &[T]) {
        let (registry, id) = registered::<T>();
        let schema = schema_of(registry, id);
        let program = Program::new(&schema, 0).unwrap();
        let encoded: Vec<_> = values.iter().map(Encode::encode).collect();
        let suffixed: Vec<_> =
            encoded.iter().map(|bytes| [bytes.as_slice(), &[0xA7, 0x19]].concat()).collect();
        let rows: Vec<_> = suffixed.iter().map(Vec::as_slice).collect();
        let mut inputs = rows.clone();
        let mut charge = Charge::default();
        let column = program
            .decoder(rows.len(), 0, &mut charge)
            .unwrap()
            .extend(&mut inputs, &mut charge)
            .unwrap()
            .finish(&mut charge)
            .unwrap();
        assert!(inputs.iter().all(|rest| *rest == [0xA7, 0x19]));
        let bulk = Ok((Arc::clone(column.value()), inputs.iter().map(|rest| rest.len()).sum()));
        same(&visited(&schema, None, &rows), &bulk, "fixed columns in a batch");
        same(&programmed(&program, &rows), &bulk, "fixed columns appended separately");
        let encode = encode::rows(&schema, 0, column.value().as_ref()).unwrap();
        for (row, bytes) in encoded.iter().enumerate() {
            assert_eq!(encode.row(row).unwrap(), *bytes);
            for end in 0..bytes.len() {
                let rows = [&bytes[..end]];
                same(
                    &visited(&schema, None, &rows),
                    &programmed(&program, &rows),
                    "short fixed columns",
                );
            }
        }
    }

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
    check(&[
        Some(items),
        None,
        Some(items.map(|(short, pair, bytes, wide, signed, unit)| {
            (short, pair, bytes, wide / 3, signed / 3, unit)
        })),
    ]);
    check(&[Vec::new(), items[..3].to_vec(), items[1..].to_vec()]);
    check(&[[false, true]; 2]);
}

/// A fixed array of mixed leaves passed over unselected: compiled in time and memory linear in its
/// declaration, and short input fails as its first incomplete leaf does.
#[test]
fn unselected_mixed_arrays_pass_as_the_visitor() {
    let (registry, id) = registered::<([(u16, [u8; 1]); 65_536], u32)>();
    let schema = schema_of(registry, id);
    let program = Program::selected(&schema, 0, &[vec![1]]).unwrap();
    let whole = ([(7_u16, [9_u8]); 65_536], 5_u32).encode();
    for end in [0, 1, 2, 3, 4, whole.len() - 4, whole.len() - 1, whole.len()] {
        let rows = [&whole[..end]];
        same(
            &visited(&schema, Some(&[vec![1]]), &rows),
            &programmed(&program, &rows),
            &format!("{end}"),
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
    let schema = schema_of(builder.finish(), id);
    for program in [Program::new(&schema, 0).unwrap(), Program::selected(&schema, 0, &[]).unwrap()]
    {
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

/// Selecting one variant of an enum keeps its optional fields as the whole value holds them:
/// `Some` stays `Some` with its value, `None` stays `None`, and a row of another variant is NULL.
#[test]
fn a_selected_variant_keeps_its_optional_fields() {
    let (registry, id) = registered::<Call>();
    let schema = schema_of(registry, id);
    let field = &schema.columns()[0].1;
    let DataType::Struct(members) = field.data_type() else { panic!("enum struct") };
    let (member, variants) = members.find("variants").unwrap();
    let DataType::Struct(variants) = variants.data_type() else { panic!("variants struct") };
    let (position, _) = variants.find("Announce").unwrap();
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
    ]
    .map(|value| value.encode());
    let rows: Vec<&[u8]> = values.iter().map(Vec::as_slice).collect();
    let whole = programmed(&Program::new(&schema, 0).unwrap(), &rows).unwrap().0;
    for selection in [
        vec![vec![member, position]],
        vec![vec![member, position, 0]],
        vec![vec![member, position, 2]],
    ] {
        let decoded = programmed(&Program::selected(&schema, 0, &selection).unwrap(), &rows);
        same(
            &visited(&schema, Some(&selection), &rows),
            &decoded,
            &format!("selection {selection:?}"),
        );
        let borrowed: Vec<&[usize]> = selection.iter().map(Vec::as_slice).collect();
        assert_eq!(
            &decoded.unwrap().0,
            &projected(&whole, field, &borrowed),
            "selection {selection:?}"
        );
    }
}
