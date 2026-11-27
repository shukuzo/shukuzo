//! Arrow view fields across independent field counts and nesting depths.

use crate::view_cases;
use shukuzo_core::schema::view;
use shukuzo_test_utils::bench::bench;

const CALLS: u32 = 1024;

pub(crate) fn run() {
    view_cases::cases(|count, depth, shape, source, expected| {
        let name = format!("the view schema of {count} {shape} fields at depth {depth}");
        bench(&format!("build {name}"), CALLS, || view(source));
        bench(&format!("build {name} from declarations with arrow"), CALLS, || {
            view_cases::construct(expected)
        });
    });
}
