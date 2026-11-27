//! The node's benchmarks, one module per subject: `cargo run --locked --profile production -p shukuzo-node_bench -- rpc` runs one.
//! Without a selection each subject runs in a process of its own.

#[path = "../../allocator.rs"]
mod allocator;
mod announcement;
mod archive;
mod backfill;
mod blocks;
mod calls;
mod cases;
mod changes;
mod childkeys;
mod childproof;
#[path = "../../counts.rs"]
mod counts;
mod cursors;
mod defaults;
mod entries;
mod enumeration;
mod flight;
mod headers;
mod heights;
mod history;
mod keysets;
mod lifecycle;
mod metadata;
mod namedchild;
mod network;
mod objects;
mod pageedges;
#[path = "../../../crates/store/tests/store/persisted.rs"]
mod persisted;
mod proofs;
mod queries;
mod rpc;
#[path = "../../../crates/sql/tests/sql/slice.rs"]
mod slice;
mod sparse;
mod state;
mod transports;
mod versions;

const RANDOMNESS: shukuzo_store::Randomness = shukuzo_store::Randomness { identity: [0x74; 32] };

fn rpc_listeners(config: &sc_service::Configuration) -> shukuzo_node::service::Listeners {
    shukuzo_node::service::listen(config, || tokio::time::Instant::now().into_std(), [7, 19])
        .unwrap()
}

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
        &[("announcement", announcement::run)],
        // Serving fixtures retain a cache worker or an assembled service, often both.
        &[
            ("rpc", rpc::run),
            ("blocks", blocks::run),
            ("archive", archive::run),
            ("flight", flight::run),
            ("state", state::run),
            ("backfill", backfill::run),
            ("history", history::run),
            ("lifecycle", lifecycle::run),
            ("transports", transports::run),
            ("headers", headers::run),
            ("heights", heights::run),
            ("versions", versions::run),
            ("metadata", metadata::run),
            ("queries", queries::run),
            ("changes", changes::run),
            ("enumeration", enumeration::run),
            ("proofs", proofs::run),
            ("objects", objects::run),
            ("sparse", sparse::run),
            ("cursors", cursors::run),
            ("entries", entries::run),
            ("childkeys", childkeys::run),
            ("childproof", childproof::run),
            ("namedchild", namedchild::run),
            ("defaults", defaults::run),
            ("keysets", keysets::run),
            ("pageedges", pageedges::run),
        ],
    );
    counts::main(&arguments, program, output, errors, &catalogue)
}
