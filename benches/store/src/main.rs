//! The store's benchmarks, one module per subject: `cargo run --locked --profile production -p shukuzo-store_bench -- value` runs
//! one. Without a selection each subject runs in a process of its own.

#[path = "../../allocator.rs"]
mod allocator;
mod backend;
mod block;
mod body;
mod bootstrap;
mod closing;
#[path = "../../command.rs"]
mod command;
mod diffs;
mod drain;
mod finalization;
mod flushing;
mod history;
mod host;
mod index;
mod ingestion;
mod places;
mod proofs;
mod removal;
mod runtime;
mod slice;
mod snapshot;
mod state_proof;
mod storage_diff;
mod value;
mod warp;

fn main() -> std::process::ExitCode {
    let catalogue = shukuzo_test_utils::bench::counts::Catalogue::new(
        &[
            ("body", body::run),
            ("drain", drain::run),
            ("storage_diff", storage_diff::run),
            ("warp", warp::run),
            ("state_proof", state_proof::run),
            ("runtime", runtime::run),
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
    command::run(&catalogue)
}
