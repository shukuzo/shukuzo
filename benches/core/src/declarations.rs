//! Storage declarations retain ordered key hashers and the whole declared value.

use std::sync::Arc;

use frame_decode::storage::{StorageHasher, StorageInfo, StorageKeyInfo};
use parity_scale_codec::Encode;
use scale_info::{PortableRegistry, Registry, TypeDef, TypeDefPrimitive, TypeInfo};
use shukuzo_core::schema::Schema;

use crate::view_cases;

const CALLS: u32 = 256;
const IDENTITY: [u8; 32] = [0xA5; 32];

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
    let owner = Schema::try_new(
        Arc::new(metadata),
        &IDENTITY,
        &[
            ("integer", key_ids[0]),
            ("binary", key_ids[1]),
            ("record", key_ids[2]),
            ("stored", value_id),
            ("element", element_id),
        ],
    )
    .unwrap();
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
            let names: Vec<_> = (0..count).map(|index| format!("key_{index}")).collect();
            let mut roots: Vec<_> = names
                .iter()
                .enumerate()
                .map(|(index, name)| (name.as_str(), key_ids[index % key_ids.len()]))
                .collect();
            roots.push(("value", value_id));
            let declared = owner.select(&roots).unwrap();
            let direct = || {
                let _source = owner.clone();
                let fields = declared
                    .columns()
                    .iter()
                    .map(|(id, field)| (*id, Arc::new(view_cases::construct(field))))
                    .collect::<Vec<_>>();
                (fields, hashers.clone())
            };
            let selected = owner.clone().storage(&info).unwrap();
            let expected = direct();
            assert_eq!(selected.schema.columns(), expected.0);
            assert_eq!(selected.hashers, expected.1, "ordered storage hashers");
            assert_eq!(
                sequence_shape(selected.schema.registry(), info.value_id),
                sequence.map(|depth| (element_id, depth)),
                "value sequence element and newtype depth"
            );
            assert_eq!(selected.schema.identity(), IDENTITY);
            assert!(selected.schema.is_shared());
            assert!(core::ptr::eq(selected.schema.registry(), owner.registry()));
            let name = format!("a {shape} storage declaration with {count} {mode} keys");
            shukuzo_test_utils::bench::bench(&format!("select {name}"), CALLS, || {
                owner.clone().storage(&info).unwrap()
            });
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
