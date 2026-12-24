//! Declaration compatibility beside comparing the registries' type definitions.

use core::hint;

use scale_info::{PortableRegistry, TypeDef, TypeDefPrimitive};

use crate::columns;
use crate::support::schema;

const CALLS: u32 = 1024;

pub(crate) fn run() {
    for fields in [1, 16, 256] {
        let (registry, id) = columns::integers(fields);
        let widened = |index: usize| {
            let mut other = registry.clone();
            other.types[index].ty.type_def = TypeDef::Primitive(TypeDefPrimitive::U64);
            other
        };
        let renamed = |index: usize| {
            let mut other = registry.clone();
            let TypeDef::Composite(record) = &mut other.types[id as usize].ty.type_def else {
                panic!("the root declares a record")
            };
            record.fields[index].name = Some("changed".to_owned());
            other
        };
        let left = schema::from_registry(registry.clone(), id);
        for (difference, other) in [
            ("identical declarations", registry.clone()),
            ("the first integer widened", widened(0)),
            ("the last integer widened", widened(fields - 1)),
            ("the first member renamed", renamed(0)),
            ("the last member renamed", renamed(fields - 1)),
        ] {
            let expected = other == registry;
            let right = schema::from_registry(other, id);
            let ours = || hint::black_box(&left.wire) == hint::black_box(&right.wire);
            let library = || {
                definitions(hint::black_box(left.registry()))
                    .eq(definitions(hint::black_box(right.registry())))
            };
            assert_eq!([ours(), library()], [expected; 2], "{difference}");
            let name = format!("compare records of {fields} fields with {difference}");
            shukuzo_test_utils::bench::bench(&name, CALLS, ours);
            shukuzo_test_utils::bench::bench(&format!("{name} with scale-info"), CALLS, library);
        }
    }
}

fn definitions(
    registry: &PortableRegistry,
) -> impl Iterator<Item = &TypeDef<scale_info::form::PortableForm>> {
    registry.types.iter().map(|ty| &ty.ty.type_def)
}
