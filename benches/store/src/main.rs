//! The store's benchmarks, one module per subject: `cargo run --locked --profile production -p shukuzo-store_bench -- read` runs
//! one. Without a selection each subject runs in a process of its own.

#[path = "../../allocator.rs"]
mod allocator;
mod backend;
mod block;
mod body;
mod bootstrap;
mod close;
mod close_execution;
mod closing;
#[path = "../../counts.rs"]
mod counts;
mod diffs;
mod drain;
mod finalization;
mod flushing;
#[path = "../../../crates/store/tests/store/generated.rs"]
mod generated;
mod history;
mod host;
mod import;
mod index;
mod ingestion;
#[path = "../../../crates/store/tests/store/persisted.rs"]
mod persisted;
mod places;
mod proofs;
mod read;
mod removal;
mod runtime;
mod runtime_closed;
mod slice;
mod snapshot;
mod startup;
mod state_proof;
mod storage_diff;
mod value;
mod walk;
mod warp;

/// The caller-drawn values of every store a benchmark creates.
pub(crate) const OPEN_FILES: core::num::NonZeroU32 = core::num::NonZeroU32::new(1024).unwrap();

pub(crate) const RANDOMNESS: shukuzo_store::Randomness =
    shukuzo_store::Randomness { identity: [1; 32] };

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
            ("read", read::run),
            ("walk", walk::run),
            ("body", body::run),
            ("import", import::run),
            ("drain", drain::run),
            ("close", close::run),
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
            ("startup", startup::run),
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
    counts::main(&arguments, program, output, errors, &catalogue)
}
