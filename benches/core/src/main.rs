//! The core library's benchmarks, one module per subject: `cargo run --locked --release -p shukuzo-core_bench -- merkle`
//! runs one.
//!
//! With no argument it prints the counts of every group.

#[path = "../../allocator.rs"]
mod allocator;
mod arrays;
mod bits;
mod boundary;
mod catalog;
#[path = "../../../crates/core/tests/core/catalog_cases.rs"]
mod catalog_cases;
mod choices;
mod columns;
#[path = "../../command.rs"]
mod command;
mod compiling;
mod contracts;
mod entry;
mod envelope;
mod events;
mod extrinsic;
mod finney;
mod inventory;
mod keys;
mod merkle;
mod nodes;
mod padding;
mod paths;
mod payload;
#[path = "../../../crates/core/tests/core/payload_cases.rs"]
mod payload_cases;
mod projection;
mod recursion;
mod runtimes;
mod scanning;
mod shapes;
pub mod support;
mod text;
mod variants;

use shukuzo_test_utils::bench::counts;

fn main() -> std::process::ExitCode {
    let catalogue = counts::Catalogue::new(
        &[
            ("extrinsic", extrinsic::run),
            ("merkle", merkle::run),
            ("shapes", shapes::run),
            ("payload", payload::run),
            ("boundary", boundary::run),
            ("catalog", catalog::run),
            ("choices", choices::run),
            ("compiling", compiling::run),
            ("runtimes", runtimes::run),
            ("keys", keys::run),
            ("projection", projection::run),
            ("envelope", envelope::run),
            ("text", text::run),
            ("arrays", arrays::run),
            ("bits", bits::run),
            ("recursion", recursion::run),
            ("inventory", inventory::run),
            ("nodes", nodes::run),
            ("entry", entry::run),
            ("events", events::run),
            ("padding", padding::run),
            ("paths", paths::run),
            ("variants", variants::run),
            ("contracts", contracts::run),
            ("scanning", scanning::run),
        ],
        &[],
    );
    command::run(&catalogue)
}
