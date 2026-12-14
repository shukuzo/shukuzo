//! Arrow view fields across independent field counts and nesting depths.

use crate::view_cases;

const CALLS: u32 = 1024;

pub(crate) fn run() {
    view_cases::cases(|count, depth, shape, source, expected| {
        let name = format!("the view schema of {count} {shape} fields at depth {depth}");
        shukuzo_test_utils::bench::bench(&format!("build {name}"), CALLS, || {
            shukuzo_core::schema::view(source)
        });
        shukuzo_test_utils::bench::bench(
            &format!("build {name} from declarations with arrow"),
            CALLS,
            || view_cases::construct(expected),
        );
    });
}
