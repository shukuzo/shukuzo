//! The store's benchmarks, one module per subject: `cargo run --locked --profile production -p shukuzo-store_bench -- read` runs
//! one. Without a selection each subject runs in a process of its own.

#[path = "../../allocator.rs"]
mod allocator;
mod backend;
mod block;
mod body;
mod bootstrap;
mod close_execution;
mod closing;
mod diffs;
mod drain;
mod finalization;
mod flushing;
#[path = "../../../crates/store/tests/store/generated.rs"]
mod generated;
mod history;
mod host;
mod index;
mod ingestion;
mod places;
mod proofs;
mod read;
mod removal;
mod runtime;
mod runtime_closed;
mod slice;
mod snapshot;
mod state_proof;
mod storage_diff;
mod value;
mod walk;
mod warp;

// plainstyle-allow(use-constant): the shared generated store reads `crate::RANDOMNESS` from each binary.
use shukuzo_store::testing::RANDOMNESS;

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
    let catalogue = shukuzo_test_utils::bench::counts::Catalogue::new(
        &[
            ("read", read::run),
            ("walk", walk::run),
            ("body", body::run),
            ("drain", drain::run),
            ("close_execution", close_execution::run),
            ("storage_diff", storage_diff::run),
            ("warp", warp::run),
            ("state_proof", state_proof::run),
            ("runtime", runtime::run),
            ("historical", runtime_closed::run),
            ("value", value::run),
            ("backend", backend::run),
            ("host", host::run),
            ("history", history::run),
            ("block", block::run),
            ("diffs", diffs::run),
            ("proofs", proofs::run),
            ("index", index::run),
            ("finalization", finalization::run),
            ("ingestion", ingestion::run),
            ("flushing", flushing::run),
            ("snapshot", snapshot::run),
            ("closing", closing::run),
            ("removal", removal::run),
            ("bootstrap", bootstrap::run),
        ],
        &[],
    );
    shukuzo_test_utils::bench::counts::main(&arguments, program, output, errors, &catalogue)
}
