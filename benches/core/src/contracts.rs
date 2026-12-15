//! Declaration compatibility beside scale-info comparisons over aligned portable type identifiers.

use parity_scale_codec::Encode;
use scale_info::{PortableRegistry, Registry, TypeDef, TypeDefPrimitive, TypeInfo};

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
        let left = crate::columns::portable(registry.clone(), id);
        for difference in [
            "identical declarations",
            "first primitive changed",
            "last primitive changed",
            "first member renamed",
            "last member renamed",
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
                "identical declarations" => {}
                _ => unreachable!("five compatibility comparisons"),
            }
            let right = crate::columns::portable(other, id);
            let same_type = difference == "identical declarations";
            let library_type = || declarations(left.registry(), right.registry());
            assert_eq!(left.wire == right.wire, same_type, "type: {difference}");
            assert_eq!(library_type(), same_type, "scale-info type: {difference}");
            let name = format!("{fields} field types with {difference}");
            shukuzo_test_utils::bench::bench(&format!("compare {name}"), CALLS, || {
                left.wire == right.wire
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
