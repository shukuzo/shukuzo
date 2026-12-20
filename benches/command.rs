use shukuzo_test_utils::bench::counts;

#[expect(
    clippy::disallowed_methods,
    reason = "the benchmark reads its arguments and opens the standard streams"
)]
pub(crate) fn run(catalogue: &counts::Catalogue<'_>) -> std::process::ExitCode {
    counts::main(
        &std::env::args_os().skip(1).collect::<Vec<_>>(),
        std::env::current_exe(),
        std::io::stdout().lock(),
        std::io::stderr().lock(),
        catalogue,
    )
}
