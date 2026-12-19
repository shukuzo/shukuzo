//! The SQL library's benchmarks, one module per subject, each in a process of its own:
//! `cargo run --locked --profile production -p shukuzo-sql_bench -- point` runs one.

mod actions;
mod addresses;
#[path = "../../allocator.rs"]
mod allocator;
mod blocks;
mod bodies;
mod catalog;
mod csv_output;
mod defaults;
mod description;
mod discovery;
mod exports;
mod flight;
mod frontend;
mod functions;
mod history;
mod in_memory;
mod inventory;
mod json_output;
mod lookup;
mod maps;
mod memory;
mod ordering;
mod output;
mod parquet_output;
mod point;
mod prefixes;
mod prepared;
mod query;
mod relations;
mod scalars;
#[path = "../../../crates/sql/tests/sql/slice.rs"]
mod slice;
mod small;
mod sorting;
mod statements;
mod validation;

/// The `System.Account` entries at the committed slice's final block: the accounts of its first
/// state with every block's recorded changes applied.
const ACCOUNTS: usize = 999;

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
            ("actions", actions::run),
            ("prefixes", prefixes::run),
            ("addresses", addresses::run),
            ("defaults", defaults::run),
            ("point", point::run),
            ("frontend", frontend::run),
            ("statements", statements::run),
            ("relations", relations::run),
            ("in_memory", in_memory::run),
            ("exports", exports::run),
            ("parquet", parquet_output::run),
            ("json", json_output::run),
            ("csv", csv_output::run),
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
            ("prepared", prepared::run),
            ("validation", validation::run),
            ("validation_budget", validation::budget),
        ],
        &[],
    );
    shukuzo_test_utils::bench::counts::main(&arguments, program, output, errors, &catalogue)
}
