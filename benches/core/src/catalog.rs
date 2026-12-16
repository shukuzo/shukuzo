//! Cold portable declarations beside graph analysis and declared Arrow field construction.

use std::sync::Arc;

use shukuzo_core::memory::Charge;
use shukuzo_core::schema::alignment::{Declaration, Domain};
use shukuzo_core::schema::declaration::Runtime;

use crate::{catalog_cases, view_cases};

const CALLS: u32 = 128;

pub(crate) fn run() {
    catalog_cases::cases(|count, shape, registry| {
        let metadata = Arc::new(crate::columns::metadata(registry));
        let runtime = Runtime::read(&metadata.1).unwrap();
        catalog_cases::roots(count, |roots| {
            let expected: Vec<_> = roots
                .iter()
                .map(|&(name, id)| {
                    let wire = runtime.tree(id).unwrap();
                    let mut charge = Charge::default();
                    let decl = Declaration::bound(name, &(&wire).into(), &mut charge).unwrap();
                    let domain = Domain::new_charged(&[decl], &mut charge).unwrap();
                    Arc::clone(domain.field())
                })
                .collect();
            let name = format!("{count} types and {} roots of {shape}", roots.len());
            shukuzo_test_utils::bench::bench(
                &format!("prepare declarations of {name}"),
                CALLS,
                || {
                    let runtime = Runtime::read(&metadata.1).unwrap();
                    roots
                        .iter()
                        .map(|&(name, id)| {
                            let wire = runtime.tree(id).unwrap();
                            let mut charge = Charge::default();
                            let decl =
                                Declaration::bound(name, &(&wire).into(), &mut charge).unwrap();
                            let domain = Domain::new_charged(&[decl], &mut charge).unwrap();
                            Arc::clone(domain.field())
                        })
                        .collect::<Vec<_>>()
                },
            );
            shukuzo_test_utils::bench::bench(
                &format!("analyze the type graph of {name} with petgraph"),
                CALLS,
                || catalog_cases::graph(runtime.registry()),
            );
            shukuzo_test_utils::bench::bench(
                &format!("assemble the declared fields of {name} with arrow"),
                CALLS,
                || {
                    expected
                        .iter()
                        .map(|field| Arc::new(view_cases::construct(field)))
                        .collect::<Vec<_>>()
                },
            );
        });
    });
}
