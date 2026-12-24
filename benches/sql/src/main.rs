//! The SQL library's benchmarks, one module per subject, each in a process of its own:
//! `cargo run --locked --release -p shukuzo-sql_bench -- point` runs one.

mod actions;
mod addresses;
#[path = "../../allocator.rs"]
mod allocator;
mod blocks;
mod bodies;
mod catalog;
#[path = "../../command.rs"]
mod command;
mod description;
mod discovery;
mod engine;
mod exports;
mod flight;
mod frontend;
mod history;
mod in_memory;
mod inventory;
mod lookup;
#[path = "../../loopback.rs"]
mod loopback;
mod maps;
mod memory;
mod ordering;
mod point;
mod prefixes;
mod query;
mod recorded;
mod relations;
mod scalars;
#[path = "../../../crates/sql/tests/sql/slice.rs"]
mod slice;
mod small;
mod sorting;
mod statements;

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
        &[
            ("actions", actions::run),
            ("prefixes", prefixes::run),
            ("addresses", addresses::run),
            ("point", point::run),
            ("frontend", frontend::run),
            ("statements", statements::run),
            ("relations", relations::run),
            ("in_memory", in_memory::run),
            ("exports", exports::run),
            ("scalars", scalars::run),
            ("flight", flight::run),
            ("blocks", blocks::run),
            ("bodies", bodies::run),
            ("ordering", ordering::run),
            ("sorting", sorting::run),
            ("history", history::run),
            ("lookup", lookup::run),
            ("maps", maps::run),
            ("inventory", inventory::run),
            ("catalog", catalog::run),
            ("description", description::run),
            ("discovery", discovery::run),
        ],
    );
    command::run(&catalogue)
}
