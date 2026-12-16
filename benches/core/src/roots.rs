//! Declaration tree compilation beside construction of its declared Arrow fields.

use std::sync::Arc;

use scale_info::{Registry, TypeInfo};
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::alignment::{Declaration, Domain};
use shukuzo_core::schema::declaration::Runtime;

use crate::view_cases;

const CALLS: u32 = 256;

pub(crate) fn run() {
    measure::<u32>("scalar");
    measure::<(u32, Vec<u8>, String)>("record");
    measure::<Vec<(u32, Vec<u8>)>>("list");
}

fn measure<T: TypeInfo + 'static>(shape: &str) {
    let mut registry = Registry::new();
    let _ = registry.register_type(&scale_info::meta_type::<T>()).id;
    let metadata = crate::columns::metadata(registry.into());
    let runtime = Runtime::read(&metadata.1).unwrap();
    let catalog: Vec<_> = runtime
        .registry()
        .types
        .iter()
        .map(|ty| {
            let wire = runtime.tree(ty.id).unwrap();
            let mut charge = Charge::default();
            let decl = Declaration::bound(&format!("type_{}", ty.id), &(&wire).into(), &mut charge)
                .unwrap();
            let domain = Domain::new_charged(&[decl], &mut charge).unwrap();
            (ty.id, Arc::clone(domain.field()))
        })
        .collect();
    let types = runtime.registry().types.len();
    for count in [0, 1, 16, 256] {
        let names: Vec<_> = (0..count).map(|index| format!("root_{index}")).collect();
        for reverse in [false, true] {
            let mut declarations: Vec<_> = names
                .iter()
                .enumerate()
                .map(|(index, name)| {
                    let (id, field) = &catalog[index % catalog.len()];
                    (name.as_str(), *id, field)
                })
                .collect();
            if reverse {
                declarations.reverse();
            }
            let roots: Vec<_> = declarations.iter().map(|&(name, id, _)| (name, id)).collect();
            let compile = || {
                let mut charge = Charge::default();
                roots
                    .iter()
                    .map(|&(name, id)| {
                        let wire = runtime.tree(id).unwrap();
                        let decl = Declaration::bound(name, &(&wire).into(), &mut charge).unwrap();
                        let domain = Domain::new_charged(&[decl], &mut charge).unwrap();
                        (id, Arc::clone(domain.field()))
                    })
                    .collect::<Vec<_>>()
            };
            let direct = || {
                declarations
                    .iter()
                    .map(|&(name, id, field)| {
                        (id, Arc::new(view_cases::construct(field).with_name(name)))
                    })
                    .collect::<Vec<_>>()
            };
            assert_eq!(compile(), direct());
            let order = if reverse { "reversed" } else { "ordered" };
            let name = format!("{count} {order} roots from a {shape} runtime of {types} types");
            shukuzo_test_utils::bench::bench(&format!("select {name}"), CALLS, compile);
            shukuzo_test_utils::bench::bench(&format!("assemble {name} with arrow"), CALLS, direct);
        }
    }
}
