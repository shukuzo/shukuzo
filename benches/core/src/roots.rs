//! Shared portable-schema root selection beside construction of its declared Arrow fields.

use std::sync::Arc;

use scale_info::{Registry, TypeInfo};
use shukuzo_core::schema::Schema;

use crate::view_cases;

const CALLS: u32 = 256;
const IDENTITY: [u8; 32] = [0xA5; 32];

pub(crate) fn run() {
    measure::<u32>("scalar");
    measure::<(u32, Vec<u8>, String)>("record");
    measure::<Vec<(u32, Vec<u8>)>>("list");
}

fn measure<T: TypeInfo + 'static>(shape: &str) {
    let mut registry = Registry::new();
    let id = registry.register_type(&scale_info::meta_type::<T>()).id;
    let metadata = crate::columns::metadata(registry.into());
    let source = Schema::try_new(Arc::new(metadata), &IDENTITY, &[("value", id)]).unwrap();
    let names: Vec<_> =
        source.registry().types.iter().map(|ty| format!("type_{}", ty.id)).collect();
    let roots: Vec<_> = names
        .iter()
        .zip(&source.registry().types)
        .map(|(name, ty)| (name.as_str(), ty.id))
        .collect();
    let catalog = source.select(&roots).unwrap();
    let types = source.registry().types.len();
    for count in [0, 1, 16, 256] {
        let names: Vec<_> = (0..count).map(|index| format!("root_{index}")).collect();
        for reverse in [false, true] {
            let mut declarations: Vec<_> = names
                .iter()
                .enumerate()
                .map(|(index, name)| {
                    let (id, field) = &catalog.columns()[index % catalog.columns().len()];
                    (name.as_str(), *id, field)
                })
                .collect();
            if reverse {
                declarations.reverse();
            }
            let roots: Vec<_> = declarations.iter().map(|&(name, id, _)| (name, id)).collect();
            let direct = || {
                declarations
                    .iter()
                    .map(|&(name, id, field)| {
                        (id, Arc::new(view_cases::construct(field).with_name(name)))
                    })
                    .collect::<Vec<_>>()
            };
            let selected = source.select(&roots).unwrap();
            assert_eq!(selected.columns(), direct());
            assert!(selected.is_shared());
            assert!(core::ptr::eq(selected.registry(), source.registry()));
            assert_eq!(selected.identity(), IDENTITY, "selected metadata identity");
            let order = if reverse { "reversed" } else { "ordered" };
            let name = format!("{count} {order} roots from a {shape} schema of {types} types");
            shukuzo_test_utils::bench::bench(&format!("select {name}"), CALLS, || {
                source.select(&roots).unwrap()
            });
            shukuzo_test_utils::bench::bench(&format!("assemble {name} with arrow"), CALLS, direct);
        }
    }
}
