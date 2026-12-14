//! Cold portable schemas beside graph analysis and declared Arrow field construction.

use std::sync::Arc;

use shukuzo_core::schema::Schema;

use crate::catalog_cases;

const CALLS: u32 = 128;

pub(crate) fn run() {
    catalog_cases::cases(|count, shape, registry| {
        let metadata = Arc::new(crate::columns::metadata(registry));
        let source = Schema::try_new(Arc::clone(&metadata), &catalog_cases::IDENTITY, &[]).unwrap();
        catalog_cases::roots(count, |roots| {
            let expected = source.select(roots).unwrap();
            let name = format!("{count} types and {} roots of {shape}", roots.len());
            shukuzo_test_utils::bench::bench(&format!("prepare a schema of {name}"), CALLS, || {
                Schema::try_new(Arc::clone(&metadata), &catalog_cases::IDENTITY, roots).unwrap()
            });
            shukuzo_test_utils::bench::bench(
                &format!("analyze the type graph of {name} with petgraph"),
                CALLS,
                || catalog_cases::graph(source.registry()),
            );
            shukuzo_test_utils::bench::bench(
                &format!("assemble the declared fields of {name} with arrow"),
                CALLS,
                || catalog_cases::fields(&expected),
            );
        });
    });
}
