//! The node's benchmarks, one module per subject: `cargo run --locked --release -p shukuzo-node_bench -- rpc` runs one.
//! Without a selection each subject runs in a process of its own.

#[path = "../../allocator.rs"]
mod allocator;
mod backfill;
mod blocks;
mod calls;
mod cases;
mod changes;
mod childkeys;
mod childproof;
#[path = "../../command.rs"]
mod command;
mod entries;
mod enumeration;
mod flight;
mod heights;
mod lifecycle;
#[path = "../../loopback.rs"]
mod loopback;
mod metadata;
mod network;
mod proofs;
mod queries;
mod rpc;
#[path = "../../../crates/sql/tests/sql/slice.rs"]
mod slice;
mod sparse;
mod state;
mod versions;

fn rpc_listeners(config: &sc_service::Configuration) -> shukuzo_node::service::Listeners {
    shukuzo_node::service::reserve(
        config,
        &shukuzo_node::cli::Run::DEFAULT,
        core::num::NonZero::<usize>::MIN,
    )
    .unwrap()
}

pub(crate) fn start_rpc(
    listeners: shukuzo_node::service::Listeners,
    config: sc_service::Configuration,
    partial: shukuzo_node::service::Service,
) -> (shukuzo_node::service::Started, shukuzo_node::rpc::serving::local::ServingRpc) {
    shukuzo_node::rpc::serving::local::start(
        listeners,
        config,
        &shukuzo_node::cli::Run::DEFAULT,
        partial,
        &shukuzo_node::service::Moment::now(),
        None,
        None,
    )
    .unwrap()
}

fn main() -> std::process::ExitCode {
    #[expect(
        clippy::disallowed_methods,
        reason = "the inherited control socket selects the zygote role before benchmark startup"
    )]
    if std::env::var_os(shukuzo_workers::zygote::SOCKET).is_some_and(|fd| fd == "0") {
        return match shukuzo_workers::zygote::run(
            shukuzo_sql::worker::load,
            shukuzo_sql::worker::serve,
        ) {
            Ok(()) => std::process::ExitCode::SUCCESS,
            Err(_) => std::process::ExitCode::FAILURE,
        };
    }
    let catalogue = shukuzo_test_utils::bench::counts::Catalogue::new(
        &[],
        // Serving fixtures retain an assembled service.
        &[
            ("rpc", rpc::run),
            ("blocks", blocks::run),
            ("flight", flight::run),
            ("state", state::run),
            ("backfill", backfill::run),
            ("lifecycle", lifecycle::run),
            ("heights", heights::run),
            ("versions", versions::run),
            ("metadata", metadata::run),
            ("queries", queries::run),
            ("changes", changes::run),
            ("enumeration", enumeration::run),
            ("proofs", proofs::run),
            ("sparse", sparse::run),
            ("entries", entries::run),
            ("childkeys", childkeys::run),
            ("childproof", childproof::run),
        ],
    );
    command::run(&catalogue)
}
