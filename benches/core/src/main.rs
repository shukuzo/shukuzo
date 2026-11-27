//! The core library's benchmarks, one module per subject: `cargo run --locked --profile production -p shukuzo-core_bench -- value`
//! runs one.
//!
//! With no argument it checks its section of the workspace counts file.

mod agreements;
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
mod compiling;
mod contracts;
#[path = "../../counts.rs"]
mod counts;
mod declarations;
mod entry;
mod envelope;
mod events;
mod extrinsic;
mod inventory;
mod keys;
mod merkle;
mod nodes;
mod padding;
mod paths;
mod payload;
#[path = "../../../crates/core/tests/core/payload_cases.rs"]
mod payload_cases;
mod programs;
mod projection;
mod reconstruct;
mod recursion;
mod roots;
mod scanning;
mod shapes;
mod tables;
mod text;
mod trie;
mod value;
mod variants;
#[path = "../../../crates/core/tests/core/view_cases.rs"]
mod view_cases;
mod views;

fn main() -> std::process::ExitCode {
    #[expect(
        clippy::disallowed_methods,
        reason = "main reads the arguments and opens the standard streams for the benchmark"
    )]
    let (arguments, program, output, errors) = (
        std::env::args_os().skip(1).collect::<Vec<_>>(),
        std::env::current_exe(),
        std::io::stdout().lock(),
        std::io::stderr().lock(),
    );
    let catalogue = counts::Catalogue::new(
        &[
            ("value", value::run),
            ("agreements", agreements::run),
            ("extrinsic", extrinsic::run),
            ("merkle", merkle::run),
            ("shapes", shapes::run),
            ("payload", payload::run),
            ("boundary", boundary::run),
            ("catalog", catalog::run),
            ("choices", choices::run),
            ("compiling", compiling::run),
            ("tables", tables::run),
            ("keys", keys::run),
            ("projection", projection::run),
            ("programs", programs::run),
            ("trie", trie::run),
            ("envelope", envelope::run),
            ("text", text::run),
            ("arrays", arrays::run),
            ("bits", bits::run),
            ("recursion", recursion::run),
            ("reconstruct", reconstruct::run),
            ("inventory", inventory::run),
            ("nodes", nodes::run),
            ("entry", entry::run),
            ("events", events::run),
            ("padding", padding::run),
            ("views", views::run),
            ("paths", paths::run),
            ("roots", roots::run),
            ("variants", variants::run),
            ("declarations", declarations::run),
            ("contracts", contracts::run),
            ("scanning", scanning::run),
        ],
        &[],
    );
    counts::main(&arguments, program, output, errors, &catalogue)
}
