//! Reading a runtime's types and declaring the requested roots, beside finding which types are
//! recursive in their graph.

use shukuzo_core::schema::declaration::Runtime;

use crate::support::schema;
use crate::{catalog_cases, columns};

const CALLS: u32 = 128;

pub(crate) fn run() {
    catalog_cases::cases(|count, shape, registry| {
        let metadata = schema::metadata(registry);
        let runtime = Runtime::read(&metadata.1).unwrap();
        let types = runtime.registry();
        let graph = || catalog_cases::graph(types);
        for (ty, recursive) in types.types.iter().zip(graph()) {
            assert_eq!(!runtime.tree(ty.id).unwrap().definitions.is_empty(), recursive);
        }
        shukuzo_test_utils::bench::bench(
            &format!("find the recursive types of {count} {shape} with petgraph"),
            CALLS,
            graph,
        );
        catalog_cases::roots(count, |roots| {
            shukuzo_test_utils::bench::bench(
                &format!("read {count} {shape} and declare {} roots", roots.len()),
                CALLS,
                || {
                    let runtime = Runtime::read(&metadata.1).unwrap();
                    roots
                        .iter()
                        .map(|&(name, id)| {
                            columns::declare(name, &(&runtime.tree(id).unwrap()).into())
                        })
                        .collect::<Vec<_>>()
                },
            );
        });
    });
}
