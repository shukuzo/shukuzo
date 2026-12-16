//! Storage declarations retain ordered key hashers and the whole declared value.

use std::sync::Arc;

use frame_decode::storage::{StorageHasher, StorageInfo, StorageKeyInfo};
use parity_scale_codec::Encode;
use scale_info::{PortableRegistry, Registry, TypeDef, TypeDefPrimitive, TypeInfo};
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::alignment::{Declaration, Domain};
use shukuzo_core::schema::declaration::Runtime;

use crate::view_cases;

const CALLS: u32 = 256;

#[derive(Encode, TypeInfo)]
struct Wrapped<T>(T);

pub(crate) fn run() {
    measure::<u32, u32>("scalar", None);
    measure::<Vec<u8>, Vec<u8>>("binary", None);
    measure::<Vec<u32>, u32>("whole sequence", Some(0));
    measure::<Wrapped<Vec<u32>>, u32>("one newtype around a whole sequence", Some(1));
    measure::<Wrapped<Wrapped<Wrapped<Wrapped<Vec<u32>>>>>, u32>(
        "four newtypes around a whole sequence",
        Some(4),
    );
    measure::<Vec<Vec<u8>>, Vec<u8>>("whole binary sequence", Some(0));
    measure::<Option<Vec<u32>>, Option<Vec<u32>>>("optional sequence", None);
    measure::<[u32; 4], [u32; 4]>("fixed array", None);
    measure::<Vec<(u32, Vec<u8>, String)>, (u32, Vec<u8>, String)>(
        "whole record sequence",
        Some(0),
    );
}

fn measure<T: TypeInfo + 'static, E: TypeInfo + 'static>(shape: &str, sequence: Option<usize>) {
    let mut registry = Registry::new();
    let key_ids = [
        registry.register_type(&scale_info::meta_type::<u32>()).id,
        registry.register_type(&scale_info::meta_type::<Vec<u8>>()).id,
        registry.register_type(&scale_info::meta_type::<(u32, Vec<u8>)>()).id,
    ];
    let value_id = registry.register_type(&scale_info::meta_type::<T>()).id;
    let element_id = registry.register_type(&scale_info::meta_type::<E>()).id;
    let metadata = crate::columns::metadata(registry.into());
    let runtime = Runtime::read(&metadata.1).unwrap();
    for count in [0, 1, 4, 16] {
        for mode in ["identity", "concatenated", "mixed"] {
            if count == 0 && mode != "identity" {
                continue;
            }
            let hashers: Vec<_> = (0..count)
                .map(|index| match mode {
                    "identity" => StorageHasher::Identity,
                    "concatenated" => StorageHasher::Blake2_128Concat,
                    "mixed" => [
                        StorageHasher::Twox64Concat,
                        StorageHasher::Blake2_256,
                        StorageHasher::Identity,
                        StorageHasher::Twox128,
                    ][index % 4],
                    _ => unreachable!("three ordered hasher sets"),
                })
                .collect();
            let info = StorageInfo {
                keys: hashers
                    .iter()
                    .enumerate()
                    .map(|(index, &hasher)| StorageKeyInfo {
                        hasher,
                        key_id: key_ids[index % key_ids.len()],
                    })
                    .collect::<Vec<_>>()
                    .into(),
                value_id,
                default_value: None,
                use_old_v9_storage_hashers: false,
            };
            let compile = || {
                let mut charge = Charge::default();
                let mut fields = Vec::with_capacity(info.keys.len() + 1);
                for (index, key) in info.keys.iter().enumerate() {
                    let wire = runtime.tree(key.key_id).unwrap();
                    let decl =
                        Declaration::bound(&format!("key_{index}"), &(&wire).into(), &mut charge)
                            .unwrap();
                    let domain = Domain::new_charged(&[decl], &mut charge).unwrap();
                    fields.push(Arc::clone(domain.field()));
                }
                let wire = runtime.tree(info.value_id).unwrap();
                let decl = Declaration::bound("value", &(&wire).into(), &mut charge).unwrap();
                let domain = Domain::new_charged(&[decl], &mut charge).unwrap();
                fields.push(Arc::clone(domain.field()));
                (fields, hashers.clone())
            };
            let selected = compile();
            let direct = || {
                let fields = selected
                    .0
                    .iter()
                    .map(|field| Arc::new(view_cases::construct(field)))
                    .collect::<Vec<_>>();
                (fields, hashers.clone())
            };
            assert_eq!(selected, direct());
            assert_eq!(
                sequence_shape(runtime.registry(), info.value_id),
                sequence.map(|depth| (element_id, depth)),
                "value sequence element and newtype depth"
            );
            let name = format!("a {shape} storage declaration with {count} {mode} keys");
            shukuzo_test_utils::bench::bench(&format!("select {name}"), CALLS, compile);
            shukuzo_test_utils::bench::bench(&format!("assemble {name} with arrow"), CALLS, direct);
        }
    }
}

/// The sequence element and transparent newtype depth recorded by a fixture's declaration.
fn sequence_shape(registry: &PortableRegistry, id: u32) -> Option<(u32, usize)> {
    let mut definition = &registry.resolve(id)?.type_def;
    let mut depth = 0;
    while let TypeDef::Composite(composite) = definition {
        let [field] = composite.fields.as_slice() else { return None };
        if field.name.is_some() {
            return None;
        }
        definition = &registry.resolve(field.ty.id)?.type_def;
        depth += 1;
    }
    let TypeDef::Sequence(sequence) = definition else { return None };
    let element = sequence.type_param.id;
    if registry.resolve(element)?.type_def == TypeDef::Primitive(TypeDefPrimitive::U8) {
        None
    } else {
        Some((element, depth))
    }
}
