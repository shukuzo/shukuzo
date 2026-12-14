//! Schema compatibility beside scale-info comparisons over aligned portable type identifiers.

use std::sync::Arc;

use parity_scale_codec::Encode;
use scale_info::{PortableRegistry, Registry, TypeDef, TypeDefPrimitive, TypeInfo};
use shukuzo_core::schema::Schema;

const CALLS: u32 = 1024;

#[derive(Encode, TypeInfo)]
struct Record {
    first: u32,
    last: u32,
}

pub(crate) fn run() {
    let mut registry = Registry::new();
    let root = registry.register_type(&scale_info::meta_type::<Record>()).id;
    let primitive = registry.register_type(&scale_info::meta_type::<u32>()).id;
    let original: PortableRegistry = registry.into();
    for fields in [1, 16, 256] {
        let mut types: Vec<_> = (0..fields)
            .map(|index| {
                let mut ty = original.types[primitive as usize].clone();
                ty.id = index as u32;
                ty
            })
            .collect();
        let mut parent = original.types[root as usize].clone();
        parent.id = fields as u32;
        let TypeDef::Composite(record) = &mut parent.ty.type_def else {
            panic!("the root declares a record")
        };
        let member = record.fields[0].clone();
        record.fields = (0..fields)
            .map(|index| {
                let mut member = member.clone();
                member.name = Some(format!("field_{index}"));
                member.ty = (index as u32).into();
                member
            })
            .collect();
        types.push(parent);
        let registry = PortableRegistry { types };
        let id = fields as u32;
        let left = schema(registry.clone(), id, [0xA5; 32]);
        for difference in [
            "shared declarations",
            "separate metadata identities",
            "first primitive changed",
            "last primitive changed",
            "first member renamed",
            "last member renamed",
            "root renamed",
            "no roots",
            "nominal type renamed",
        ] {
            let mut other = registry.clone();
            match difference {
                "first primitive changed" => {
                    other.types[0].ty.type_def = TypeDef::Primitive(TypeDefPrimitive::U64);
                }
                "last primitive changed" => {
                    other.types[fields - 1].ty.type_def = TypeDef::Primitive(TypeDefPrimitive::U64);
                }
                "first member renamed" | "last member renamed" => {
                    let TypeDef::Composite(record) = &mut other.types[fields].ty.type_def else {
                        panic!("the root declares a record")
                    };
                    let index = if difference == "first member renamed" { 0 } else { fields - 1 };
                    record.fields[index].name = Some("changed".to_owned());
                }
                "nominal type renamed" => {
                    other.types[fields].ty.path.segments[0] = "OtherRecord".to_owned();
                }
                "shared declarations"
                | "separate metadata identities"
                | "root renamed"
                | "no roots" => {}
                _ => unreachable!("nine compatibility comparisons"),
            }
            let right = if difference == "shared declarations" {
                left.clone()
            } else {
                let right = schema(other, id, [0x5A; 32]);
                match difference {
                    "root renamed" => right.select(&[("other", id)]).unwrap(),
                    "no roots" => right.select(&[]).unwrap(),
                    _ => right,
                }
            };
            for source in [&left, &right] {
                assert!(
                    source
                        .registry()
                        .types
                        .iter()
                        .enumerate()
                        .all(|(index, ty)| ty.id as usize == index)
                );
            }
            let same_type = !matches!(
                difference,
                "first primitive changed"
                    | "last primitive changed"
                    | "first member renamed"
                    | "last member renamed"
            );
            let same_schema = same_type && !matches!(difference, "root renamed" | "no roots");
            let library_type = || declarations(left.registry(), right.registry());
            let library_schema = || {
                left.columns()
                    .iter()
                    .map(|(_, field)| field.name())
                    .eq(right.columns().iter().map(|(_, field)| field.name()))
                    && library_type()
            };
            assert_eq!(left.compatible(&right), same_schema, "schema: {difference}");
            assert_eq!(library_schema(), same_schema, "scale-info schema: {difference}");
            assert_eq!(left.compatible_type(id, &right, id), same_type, "type: {difference}");
            assert_eq!(library_type(), same_type, "scale-info type: {difference}");
            let name = format!("{fields} field schemas with {difference}");
            shukuzo_test_utils::bench::bench(&format!("compare {name}"), CALLS, || {
                left.compatible(&right)
            });
            shukuzo_test_utils::bench::bench(
                &format!("compare {name} with scale-info"),
                CALLS,
                library_schema,
            );
            let name = format!("{fields} field types with {difference}");
            shukuzo_test_utils::bench::bench(&format!("compare {name}"), CALLS, || {
                left.compatible_type(id, &right, id)
            });
            shukuzo_test_utils::bench::bench(
                &format!("compare {name} with scale-info"),
                CALLS,
                library_type,
            );
        }
    }
}

fn declarations(left: &PortableRegistry, right: &PortableRegistry) -> bool {
    left.types.len() == right.types.len()
        && left
            .types
            .iter()
            .zip(&right.types)
            .all(|(left, right)| left.ty.type_def == right.ty.type_def)
}

fn schema(types: PortableRegistry, id: u32, identity: [u8; 32]) -> Schema {
    let metadata = crate::columns::metadata(types);
    Schema::try_new(Arc::new(metadata), &identity, &[("value", id)]).unwrap()
}
