use crate::cli::compat::{Class, Preset, ROWS, Values};
use crate::cli::{Cli, Subcommand};
use clap::{CommandFactory as _, Parser as _};
use core::fmt::Write as _;
use sc_cli::{CliConfiguration as _, SubstrateCli as _};
use std::collections::BTreeSet;
use std::path::Path;

fn options(text: &str) -> BTreeSet<&str> {
    text.lines()
        .filter(|line| line.starts_with("      --") || line.starts_with("  -"))
        .flat_map(|line| line.split_whitespace().take_while(|word| word.starts_with('-')))
        .filter_map(|word| word.strip_prefix("--"))
        .map(|word| word.trim_end_matches(','))
        .collect()
}

/// The options node-subtensor's recorded help lists that are neither an argument of ours nor a
/// refused spelling.
fn uncovered<'text>(command: &clap::Command, help: &'text str) -> BTreeSet<&'text str> {
    let arguments = command.get_arguments().filter_map(clap::Arg::get_long);
    let refused = ROWS.iter().filter(|row| row.commands.contains(&"") && row.refused());
    let known = arguments.chain(refused.map(|row| row.name)).collect::<BTreeSet<_>>();
    options(help).into_iter().filter(|name| !known.contains(name)).collect()
}

fn commands(text: &str) -> BTreeSet<&str> {
    let mut listing = false;
    text.lines()
        .filter_map(|line| {
            if line == "Commands:" {
                listing = true;
                return None;
            }
            if listing && !line.is_empty() && !line.starts_with(' ') {
                listing = false;
            }
            (if listing && line.starts_with("  ") && !line.starts_with("   ") {
                Some(line.split_whitespace().next())
            } else {
                None
            })
            .flatten()
        })
        .collect()
}

fn arguments(mut command: clap::Command, name: &str) {
    command.build();
    for row in ROWS.iter().filter(|row| row.commands.contains(&name)) {
        let arg = command
            .get_arguments()
            .find(|arg| arg.get_id().as_str() == row.argument)
            .unwrap_or_else(|| panic!("{name} has no argument {}", row.argument));
        if row.name.starts_with('-') {
            assert_eq!(arg.get_long(), None);
            assert_eq!(arg.get_short(), row.name.chars().nth(1));
        } else {
            assert_eq!(arg.get_long(), Some(row.name));
        }
        assert_eq!(arg.is_hide_set(), super::refused(name, row.argument));
    }
    for child in command.get_subcommands().filter(|child| child.get_name() != "help") {
        arguments(child.clone(), child.get_name());
    }
}

#[test]
fn every_row_names_a_scoped_argument_once() {
    let mut identities = BTreeSet::new();
    for row in ROWS {
        assert!(!row.cases.is_empty());
        for name in row.commands {
            assert!(identities.insert((name, row.argument)), "{name} {}", row.argument);
        }
        for case in row.cases {
            assert_ne!(case.line, "");
        }
    }
    arguments(Cli::command(), "");
}

#[test]
fn recorded_storage_options_name_the_supported_way() {
    for (option, value, remedy) in
        [("--database", "paritydb", "omit --database"), ("--db-cache", "64", "omit --db-cache")]
    {
        for value in [value, "banana", "private-value"] {
            for chain in [None, Some("--chain=chain.json")] {
                let argument = format!("{option}={value}");
                let error = Cli::try_from_iter(
                    core::iter::once("shukuzo").chain(chain).chain([argument.as_str()]),
                )
                .unwrap_err();
                assert_eq!(error.kind(), clap::error::ErrorKind::ValueValidation);
                let message = error.to_string();
                assert_eq!(message.lines().count(), 1, "{message}");
                assert!(message.starts_with(&format!("error: {option}: refused; ")), "{message}");
                assert!(message.contains(remedy), "{message}");
                if option == "--database" {
                    assert!(message.contains("--base-path"), "{message}");
                }
                assert!(!message.contains("private-value"), "{message}");
            }
        }
    }
}

#[test]
fn sdk_value_grammar_is_preserved_with_each_alias_refused() {
    let mut ours = Cli::setup_command(Cli::command());
    let mut sdk = sc_cli::RunCmd::command();
    ours.build();
    sdk.build();
    for row in ROWS.iter().filter(|row| row.alias_of.is_none() && row.commands.contains(&"")) {
        let ours = ours.get_arguments().find(|arg| arg.get_id().as_str() == row.argument).unwrap();
        let Some(sdk) = sdk.get_arguments().find(|arg| arg.get_id().as_str() == row.argument)
        else {
            continue;
        };
        assert_eq!(ours.get_short(), None, "{}", row.argument);
        assert_eq!(ours.get_all_aliases(), None, "{}", row.argument);
        let spellings = sdk
            .get_all_aliases()
            .into_iter()
            .flatten()
            .map(str::to_owned)
            .chain(sdk.get_short().map(|short| format!("-{short}")));
        for spelling in spellings {
            let former = ROWS
                .iter()
                .find(|former| {
                    former.commands.contains(&"")
                        && former.alias_of == Some(row.argument)
                        && former.name == spelling
                })
                .unwrap();
            assert!(super::refused("", former.argument), "{spelling}");
        }
        assert_eq!(
            core::mem::discriminant(ours.get_action()),
            core::mem::discriminant(sdk.get_action()),
            "{}",
            row.argument
        );
        assert_eq!(ours.get_num_args(), sdk.get_num_args(), "{}", row.argument);
        let names = |arg: &clap::Arg| {
            arg.get_possible_values()
                .iter()
                .map(|value| value.get_name().to_owned())
                .collect::<Vec<_>>()
        };
        assert_eq!(names(ours), names(sdk), "{}", row.argument);
    }
}

#[test]
fn recorded_options_keep_their_value_or_switch_shape() {
    let root = include_str!("../../../../../vectors/node-subtensor/root.long.txt");
    let mut command = Cli::command();
    command.build();
    for line in root.lines() {
        for name in options(line) {
            let arg = command.get_arguments().find(|arg| arg.get_long() == Some(name)).unwrap();
            assert_eq!(arg.get_action().takes_values(), line.contains('<'), "{name}");
        }
    }
}

#[test]
fn reference_version_refusal_and_native_version_are_distinct() {
    let recorded: serde_json::Value =
        serde_json::from_str(include_str!("../../../../../vectors/node-subtensor-version.json"))
            .unwrap();
    assert_eq!(recorded["revision"], "d1718c99c");
    assert_eq!(recorded["version"]["argv"], serde_json::json!(["--version"]));
    assert_eq!(recorded["version"]["status"], 2);
    assert_eq!(recorded["version"]["stdout"], "");
    assert!(
        recorded["version"]["stderr"].as_str().unwrap().contains("unexpected argument '--version'")
    );
    assert_eq!(
        Cli::try_from_iter(["shukuzo", "--version"]).unwrap_err().kind(),
        clap::error::ErrorKind::DisplayVersion
    );
}

#[test]
fn zero_spellings_are_refused_before_constructing_pruning() {
    for value in ["0", "00", "000", "+0"] {
        let error =
            Cli::try_from_iter(["shukuzo", "--chain", "chain.json", "--state-pruning", value])
                .unwrap_err();
        assert!(error.to_string().starts_with("error: --state-pruning: refused; "), "{error}");
    }
}

#[test]
fn recorded_help_covers_its_command_tree_without_renaming_usage() {
    let directory = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../vectors/node-subtensor");
    let mut captured = BTreeSet::new();
    let mut declared = BTreeSet::from(["root".to_owned()]);
    for entry in std::fs::read_dir(&directory).unwrap() {
        let path = entry.unwrap().path();
        let Some(name) = path.file_name().unwrap().to_str().unwrap().strip_suffix(".long.txt")
        else {
            continue;
        };
        let long = std::fs::read_to_string(&path).unwrap();
        let short = std::fs::read_to_string(directory.join(format!("{name}.short.txt"))).unwrap();
        assert!(long.contains("Usage: node-subtensor-d1718c99c"));
        assert!(short.contains("Usage: node-subtensor-d1718c99c"));
        assert_eq!(options(&long), options(&short), "{name}");
        assert_eq!(commands(&long), commands(&short), "{name}");
        for child in commands(&long).into_iter().filter(|child| *child != "help") {
            let _ = declared.insert(if name == "root" {
                child.to_owned()
            } else {
                format!("{name}-{child}")
            });
        }
        let _ = captured.insert(name.to_owned());
    }
    assert_eq!(captured.len(), 16);
    assert_eq!(captured, declared);
    assert!(!captured.iter().any(|name| name.starts_with("benchmark")));
}

#[test]
fn value_cases_are_disjoint_and_cover_sdk_values() {
    let command = Cli::setup_command(Cli::command());
    for row in ROWS.iter().filter(|row| row.commands.contains(&"")) {
        if row.cases.iter().any(|case| matches!(case.values, Values::Any)) {
            assert_eq!(row.cases.len(), 1, "{}", row.argument);
            continue;
        }
        let mut samples = BTreeSet::new();
        let arg =
            command.get_arguments().find(|arg| arg.get_id().as_str() == row.argument).unwrap();
        samples.extend(arg.get_possible_values().iter().map(|value| value.get_name().to_owned()));
        for case in row.cases {
            match case.values {
                Values::Any => {}
                Values::Named(names) => samples.extend(names.iter().map(|name| (*name).to_owned())),
                Values::Number { first, last } => {
                    assert!(first <= last);
                    samples.extend([first, last].map(|number| number.to_string()));
                }
            }
        }
        for sample in samples {
            let matches = command
                .clone()
                .try_get_matches_from([
                    "shukuzo",
                    "--chain",
                    "chain.json",
                    &format!("--{}", row.name),
                    &sample,
                ])
                .unwrap();
            let count = row
                .cases
                .iter()
                .filter(|case| match case.values {
                    Values::Any => true,
                    Values::Named(names) => {
                        names.iter().any(|name| sample.eq_ignore_ascii_case(name))
                    }
                    Values::Number { first, last } => {
                        sample.parse::<u32>().is_ok_and(|number| (first..=last).contains(&number))
                    }
                })
                .count();
            assert_eq!(count, 1, "{} {sample}", row.argument);
            if row.case(&matches).class == Class::Refused {
                let _ = super::resolve(&matches).unwrap_err();
            } else {
                let _ = super::resolve(&matches).unwrap();
            }
        }
    }
}

#[test]
fn refusals_precede_warnings_and_never_print_values() {
    let matches = Cli::setup_command(Cli::command())
        .try_get_matches_from([
            "shukuzo",
            "--chain",
            "chain.json",
            "--unsafe-force-node-key-generation",
            "--node-key",
            "private-value",
        ])
        .unwrap();
    let error = super::resolve(&matches).unwrap_err().to_string();
    assert_eq!(error.lines().count(), 1);
    assert!(error.starts_with("error: --node-key: refused; "), "{error}");
    assert!(!error.contains("private-value"));
    assert!(!error.contains("warning:"));
    let matches = Cli::setup_command(Cli::command())
        .try_get_matches_from(["shukuzo", "--chain", "chain.json", "--no-private-ipv4"])
        .unwrap();
    let error = super::resolve(&matches).unwrap_err().to_string();
    assert!(error.starts_with("error: --no-private-ipv4: refused; "), "{error}");
}

#[test]
fn compatibility_refusals_precede_missing_native_arguments() {
    for (flags, option) in [
        (&["--dev"][..], "--dev"),
        (&["--node-key", "private-value"], "--node-key"),
        (&["--state-pruning", "0"], "--state-pruning"),
        (&["--state-pruning", "archive-canonical"], "--state-pruning"),
        (&["--max-blocks-per-request", "129"], "--max-blocks-per-request"),
        (
            &["--rpc-message-buffer-capacity-per-connection", "0"],
            "--rpc-message-buffer-capacity-per-connection",
        ),
        (&["import", "--blocks-pruning", "archive"], "--blocks-pruning"),
        (&["query", "--dev"], "--dev"),
        (&["shell", "--dev"], "--dev"),
        (&["prove", "--dev"], "--dev"),
        (&["prove", "--at", "0", "--dev"], "--dev"),
        (&["query", "--format", "parquet", "--dev"], "--dev"),
        (&["verify", "--base-path", "private-value"], "--base-path"),
        (&["status", "--dev"], "--dev"),
        (&["check-store", "--dev"], "--dev"),
    ] {
        let error = Cli::try_from_iter(core::iter::once("shukuzo").chain(flags.iter().copied()))
            .unwrap_err();
        assert_eq!(error.kind(), clap::error::ErrorKind::ValueValidation, "{flags:?}: {error}");
        let message = error.to_string();
        assert_eq!(message.lines().count(), 1, "{flags:?}: {message}");
        assert!(
            message.starts_with(&format!("error: {option}: refused; ")),
            "{flags:?}: {message}"
        );
        assert!(!message.contains("private-value"), "{flags:?}: {message}");
    }
}

#[test]
fn every_wholly_refused_row_has_one_diagnostic_on_each_command() {
    let mut command = Cli::setup_command(Cli::command());
    command.build();
    for row in ROWS.iter().filter(|row| row.cases.iter().all(|case| case.class == Class::Refused)) {
        for scope in row.commands {
            let selected =
                if scope.is_empty() { &command } else { command.find_subcommand(scope).unwrap() };
            let arg =
                selected.get_arguments().find(|arg| arg.get_id().as_str() == row.argument).unwrap();
            let mut args = vec!["shukuzo".to_owned()];
            if !scope.is_empty() {
                args.push((*scope).to_owned());
            }
            if *scope != "status" {
                args.extend(["--chain".to_owned(), "chain.json".to_owned()]);
            }
            match *scope {
                "import" => args.extend(["--source".to_owned(), "archive".to_owned()]),
                "query" => args.push("SELECT 1".to_owned()),
                "verify" => args.push("proof".to_owned()),
                "prove" => args.extend([
                    "--at=0".to_owned(),
                    "--key=0x00".to_owned(),
                    "--output=proof".to_owned(),
                ]),
                "" | "shell" | "status" | "check-store" => {}
                _ => panic!("unknown command {scope}"),
            }
            args.push(row.option());
            if arg.get_action().takes_values() {
                let value = if row.argument == "telemetry_endpoints" {
                    "wss://private-value.invalid 0".to_owned()
                } else if matches!(row.argument, "pruning" | "keep_blocks") {
                    "64".to_owned()
                } else if let Some(value) = arg.get_default_values().first() {
                    value.to_str().unwrap().to_owned()
                } else if let Some(value) = arg.get_possible_values().first() {
                    value.get_name().to_owned()
                } else {
                    "private-value".to_owned()
                };
                args.push(value);
            }
            let error = Cli::try_from_iter(args).unwrap_err().to_string();
            assert_eq!(error.lines().count(), 1, "{scope}: {error}");
            assert!(
                error.starts_with(&format!("error: {}: refused; ", row.option())),
                "{scope}: {error}"
            );
            assert!(error.contains(row.cases[0].line), "{scope}: {error}");
            assert!(!error.contains("private-value"), "{scope}: {error}");
        }
    }
}

#[test]
fn changed_defaults_are_announced_only_when_absent() {
    let command = Cli::setup_command(Cli::command());
    let base = ["shukuzo", "--chain", "chain.json"];
    let matches = command.clone().try_get_matches_from(base).unwrap();
    let warnings = super::resolve(&matches).unwrap();
    assert_eq!(warnings.len(), ROWS.iter().filter(|row| row.default.is_some()).count());
    for row in ROWS {
        if let Some(default) = &row.default {
            let notice = format!("warning: --{}: {}", row.name, default.line);
            assert!(warnings.contains(&notice));
            let matches = command
                .clone()
                .try_get_matches_from(
                    base.into_iter()
                        .map(str::to_owned)
                        .chain([format!("--{}", row.name), default.value.text()]),
                )
                .unwrap();
            assert!(!super::resolve(&matches).unwrap().contains(&notice));
        }
    }
}

#[test]
fn endpoint_limits_do_not_announce_unused_global_defaults() {
    for (endpoint, connections, subscriptions) in [
        ("listen-addr=127.0.0.1:9944", 100, 1024),
        ("listen-addr=127.0.0.1:9944,max-connections=7,max-subscriptions-per-connection=9", 7, 9),
    ] {
        let matches = Cli::setup_command(Cli::command())
            .try_get_matches_from([
                "shukuzo",
                "--chain",
                "chain.json",
                "--experimental-rpc-endpoint",
                endpoint,
            ])
            .unwrap();
        let (parsed, warnings) = crate::cli::parse(&matches).unwrap();
        let Subcommand::Run(run) = parsed.command else { panic!("service command") };
        let endpoints = run.rpc_addr(9944).unwrap().unwrap();
        assert_eq!(endpoints.len(), 1);
        assert_eq!(endpoints[0].max_connections, connections);
        assert_eq!(endpoints[0].max_subscriptions_per_connection, subscriptions);
        for option in ["--rpc-max-connections", "--rpc-max-subscriptions-per-connection"] {
            assert!(
                !warnings.iter().any(|line| line.starts_with(&format!("warning: {option}: "))),
                "{endpoint}: {warnings:?}"
            );
        }
        for option in ["--sync", "--max-blocks-per-request"] {
            assert!(
                warnings.iter().any(|line| line.starts_with(&format!("warning: {option}: "))),
                "{endpoint}: {warnings:?}"
            );
        }
    }
}

#[test]
fn supported_controls_emit_no_migration_diagnostic() {
    for flags in
        [&["--sync", "full"][..], &["--sync", "warp"], &["--node-key-file", "private-value"]]
    {
        let matches = Cli::command()
            .try_get_matches_from(
                ["shukuzo", "--chain", "chain.json"].into_iter().chain(flags.iter().copied()),
            )
            .unwrap();
        let warnings = super::resolve(&matches).unwrap();
        assert!(warnings.iter().all(|line| !line.contains(flags[0])), "{warnings:?}");
        assert!(warnings.iter().all(|line| !line.contains("private-value")));
    }
}

#[test]
fn controls_without_effect_are_refused_with_the_supported_way() {
    for (flags, option, remedy) in [
        (
            &["--unsafe-force-node-key-generation"][..],
            "--unsafe-force-node-key-generation",
            "omit --unsafe-force-node-key-generation",
        ),
        (&["--sync", "fast"], "--sync", "--sync warp"),
        (&["--sync", "fast-unsafe"], "--sync", "--sync warp"),
        (&["--offchain-worker", "always"], "--offchain-worker", "omit --offchain-worker"),
        (&["--offchain-worker", "never"], "--offchain-worker", "omit --offchain-worker"),
        (&["--offchain-worker", "when-authority"], "--offchain-worker", "omit --offchain-worker"),
        (
            &["--enable-offchain-indexing", "true"],
            "--enable-offchain-indexing",
            "omit --enable-offchain-indexing",
        ),
        (
            &["--enable-offchain-indexing", "false"],
            "--enable-offchain-indexing",
            "omit --enable-offchain-indexing",
        ),
        (
            &["--telemetry-url", "wss://private-value.invalid 0"],
            "--telemetry-url",
            "omit --telemetry-url",
        ),
        (&["--no-telemetry"], "--no-telemetry", "omit --no-telemetry"),
        (&["--keystore-path", "private-value"], "--keystore-path", "omit --keystore-path"),
        (&["--password", "private-value"], "--password", "omit --password"),
        (&["--password-interactive"], "--password-interactive", "omit --password-interactive"),
        (
            &["--password-filename", "private-value"],
            "--password-filename",
            "omit --password-filename",
        ),
    ] {
        let error = Cli::try_from_iter(core::iter::once("shukuzo").chain(flags.iter().copied()))
            .unwrap_err();
        assert_eq!(error.kind(), clap::error::ErrorKind::ValueValidation, "{flags:?}: {error}");
        let message = error.to_string();
        assert_eq!(message.lines().count(), 1, "{flags:?}: {message}");
        assert!(message.starts_with(&format!("error: {option}: refused; ")), "{message}");
        assert!(message.contains(remedy), "{message}");
        assert!(!message.contains("private-value"), "{message}");
        assert!(!message.contains("warning:"), "{message}");
    }
}

#[test]
fn legacy_option_spellings_name_the_supported_way() {
    for (flags, option, remedy) in [
        (&["--pruning", "64"][..], "--pruning", "--state-pruning"),
        (&["--keep-blocks", "64"], "--keep-blocks", "--state-pruning"),
        (&["--no-private-ipv4"], "--no-private-ipv4", "omit"),
        (&["--allow-private-ipv4"], "--allow-private-ipv4", "omit"),
        (&["--rpc_no_batch_requests"], "--rpc_no_batch_requests", "--rpc-disable-batch-requests"),
        (&["-d", "private-value"], "-d", "--base-path"),
        (&["-l", "off"], "-l", "--log"),
        (&["-h"], "-h", "--help"),
        (&["-V"], "-V", "--version"),
    ] {
        let error = Cli::try_from_iter(core::iter::once("shukuzo").chain(flags.iter().copied()))
            .unwrap_err();
        assert_eq!(error.kind(), clap::error::ErrorKind::ValueValidation, "{flags:?}: {error}");
        let message = error.to_string();
        assert_eq!(message.lines().count(), 1, "{flags:?}: {message}");
        assert!(message.starts_with(&format!("error: {option}: refused; ")), "{message}");
        assert!(message.contains(remedy), "{message}");
        assert!(!message.contains("private-value"), "{message}");
    }
}

#[test]
fn legacy_values_cannot_replace_the_migration_remedy() {
    for scope in ["", "import"] {
        for option in ["--pruning", "--keep-blocks"] {
            for value in ["banana", "0", "-1", "4294967296", "private-value"] {
                let argument = format!("{option}={value}");
                let error = Cli::try_from_iter(
                    core::iter::once("shukuzo")
                        .chain(if !scope.is_empty() { Some(scope) } else { None })
                        .chain([argument.as_str()]),
                )
                .unwrap_err();
                assert_eq!(error.kind(), clap::error::ErrorKind::ValueValidation);
                let message = error.to_string();
                assert_eq!(message.lines().count(), 1, "{scope}: {message}");
                assert!(message.starts_with(&format!("error: {option}: refused; ")), "{message}");
                assert!(message.contains("--state-pruning"), "{message}");
                assert!(!message.contains("private-value"), "{message}");
            }
        }
    }
}

#[test]
fn wholly_refused_values_cannot_replace_the_migration_remedy() {
    let mut command = Cli::setup_command(Cli::command());
    command.build();
    for row in ROWS.iter().filter(|row| row.cases.iter().all(|case| case.class == Class::Refused)) {
        for scope in row.commands {
            let selected =
                if scope.is_empty() { &command } else { command.find_subcommand(scope).unwrap() };
            let arg =
                selected.get_arguments().find(|arg| arg.get_id().as_str() == row.argument).unwrap();
            if !arg.get_action().takes_values() {
                continue;
            }
            for value in ["banana", "0", "-1", "4294967296", "private-value"] {
                let argument = format!("{}={value}", row.option());
                let error = Cli::try_from_iter(
                    core::iter::once("shukuzo")
                        .chain(if !scope.is_empty() { Some(*scope) } else { None })
                        .chain([argument.as_str()]),
                )
                .unwrap_err();
                assert_eq!(error.kind(), clap::error::ErrorKind::ValueValidation);
                assert_eq!(
                    error.to_string(),
                    format!("error: {}: refused; {}", row.option(), row.cases[0].line),
                    "{scope} {argument}",
                );
            }
        }
    }
}

#[test]
fn wholly_refused_spellings_have_one_remedy_across_scopes() {
    let mut command = Cli::command();
    command.build();
    let mut remedies = std::collections::BTreeMap::new();
    for row in ROWS.iter().filter(|row| row.cases.iter().all(|case| case.class == Class::Refused)) {
        for scope in row.commands {
            let selected =
                if scope.is_empty() { &command } else { command.find_subcommand(scope).unwrap() };
            let arg =
                selected.get_arguments().find(|arg| arg.get_id().as_str() == row.argument).unwrap();
            if super::taken(&command, &arg.to_string()) {
                continue;
            }
            for case in row.cases {
                if let Some(line) = remedies.insert(arg.to_string(), case.line) {
                    assert_eq!(line, case.line, "{scope} {}", row.option());
                }
            }
        }
    }
}

#[test]
fn command_parsing_keeps_the_sdk_defaults_typed() {
    let cli = Cli::try_from_iter(["shukuzo", "--chain=chain.json"]).unwrap();
    let Subcommand::Run(run) = cli.command else {
        panic!("the service command");
    };
    assert!(matches!(run.network_params.network_backend, sc_cli::NetworkBackendType::Litep2p));
    assert_eq!(run.shared_params().tracing_receiver, sc_cli::TracingReceiver::Log);
}

#[test]
fn parser_entry_points_preserve_the_same_refusal() {
    let args = ["shukuzo", "--network-backend=private-value"];
    let expected = Cli::try_from_iter(args).unwrap_err().to_string();
    let matches = crate::cli::matches(Cli::command(), args).unwrap_err();
    assert_eq!(matches.to_string(), expected);
}

#[test]
fn command_parsing_preserves_other_clap_errors() {
    for args in [
        &["shukuzo", "--chain=chain.json", "--base-path="][..],
        &["shukuzo", "query", "--chain=chain.json", "--base-path="],
        &["shukuzo", "verify", "--chain=chain.json", "--base-path="],
        &["shukuzo", "--sync=banana"],
        &["shukuzo", "--rpc-port=banana"],
        &["shukuzo", "--unknown-option"],
        &["shukuzo", "--node-key-file"],
        &["shukuzo", "--no-private-ip", "--allow-private-ip"],
    ] {
        let original = Cli::command().try_get_matches_from(args).unwrap_err();
        let error = crate::cli::matches(Cli::command(), args).unwrap_err();
        assert_eq!(error.kind(), original.kind(), "{args:?}");
        assert_eq!(error.to_string(), original.to_string(), "{args:?}");
    }
}

#[test]
fn canonical_values_keep_their_sdk_syntax_errors() {
    for value in ["banana", "-1", "4294967296"] {
        let argument = format!("--state-pruning={value}");
        let error = Cli::try_from_iter(["shukuzo", argument.as_str()]).unwrap_err();
        assert_eq!(error.kind(), clap::error::ErrorKind::ValueValidation);
        let message = error.to_string();
        assert!(message.contains("invalid value"), "{message}");
        assert!(!message.contains("--state-pruning: refused;"), "{message}");
    }
}

#[test]
fn node_names_follow_the_pinned_cli_validation() {
    for (name, valid) in
        [("rack.1", false), ("rack@1", false), ("rack\\1", false), ("rack-1", true)]
    {
        let cli = Cli::try_from_iter(["shukuzo", "--chain", "chain.json", "--name", name]).unwrap();
        let Subcommand::Run(run) = cli.command else {
            panic!("the service command names the node");
        };
        let ours = run.node_name();
        let sdk =
            sc_cli::RunCmd::try_parse_from(["node-subtensor", "--name", name]).unwrap().node_name();
        assert_eq!(ours.is_ok(), valid, "{name}");
        assert_eq!(
            ours.map_err(|error| error.to_string()),
            sdk.map_err(|error| error.to_string()),
            "{name}",
        );
    }
}

#[test]
fn sdk_archive_spellings_name_all_on_every_store_creating_command() {
    for scope in ["", "import"] {
        for value in ["archive", "archive-canonical"] {
            let error = Cli::try_from_iter(
                core::iter::once("shukuzo")
                    .chain(if !scope.is_empty() { Some(scope) } else { None })
                    .chain(["--state-pruning", value]),
            )
            .unwrap_err();
            assert_eq!(
                error.kind(),
                clap::error::ErrorKind::ValueValidation,
                "{scope} {value}: {error}"
            );
            let message = error.to_string();
            assert_eq!(message.lines().count(), 1, "{scope} {value}: {message}");
            assert!(message.starts_with("error: --state-pruning: refused; "), "{message}");
            assert!(message.contains("keep every state with --state-pruning all"), "{message}");
        }
    }
}

#[test]
fn all_and_positive_windows_construct_the_requested_pruning() {
    for scope in ["", "import"] {
        for (value, blocks) in [("all", None), ("64", Some(64))] {
            let cli = Cli::try_from_iter(
                core::iter::once("shukuzo")
                    .chain(if !scope.is_empty() { Some(scope) } else { None })
                    .chain(["--chain", "chain.json", "--state-pruning", value])
                    .chain(
                        (if scope == "import" { Some(["--source", "source"]) } else { None })
                            .into_iter()
                            .flatten(),
                    ),
            )
            .unwrap();
            let params = match cli.command {
                Subcommand::Run(run) => run.store_params,
                Subcommand::Import(import) => import.store_params,
                other @ (Subcommand::Query(_)
                | Subcommand::Shell(_)
                | Subcommand::Prove(_)
                | Subcommand::Verify(_)
                | Subcommand::Status(_)
                | Subcommand::CheckStore(_)) => panic!("{other:?} cannot create a store"),
            };
            let pruning = crate::cli::pruning::parse(&params, crate::cli::pruning::Existence::New);
            let stated = blocks.and_then(core::num::NonZeroU32::new);
            assert_eq!(pruning.states, shukuzo_store::pruning::Count::stated(stated));
            assert_eq!(pruning.blocks, shukuzo_store::pruning::Count::All);
        }
    }
}

impl Values {
    fn description(self) -> String {
        match self {
            Self::Any => String::from("any valid value"),
            Self::Named(names) => names.join(", "),
            Self::Number { first, last } => format!("{first}..={last}"),
        }
    }
}

impl Preset {
    fn text(&self) -> String {
        match self {
            Self::Text(value) => String::from(*value),
            Self::Number(value) => format!("{value}"),
        }
    }
}

/// The migration page, derived from the same rows as command-line diagnostics.
fn page() -> String {
    let mut page = String::from("# Migrating from node-subtensor\n\n");
    page.push_str("The [development genesis patch](../vectors/node-subtensor/development.json), raw chain spec and command help are in [vectors/node-subtensor/](../vectors/node-subtensor/).\n\n");
    page.push_str(include_str!("../../../../../vectors/node-subtensor/ORIGIN.md"));
    page.push_str("\nThis page covers the command line. See [JSON-RPC compatibility](OPERATING.md#json-rpc-compatibility) for the served interface. See [request admission](OPERATING.md#request-admission) and [local offchain storage](QUERYING.md#local-offchain-storage) for the extra limits. The [historical basket queries](OPERATING.md#historical-basket-queries) explain the two runtime-specific replies. Shared arguments are listed by `--help`. The tables use `run` for starting the node with no subcommand.\n\nUse `--help` or `help [COMMAND]` for help and `--version` for the package version. The short spellings `-h`, `-V`, `-d` and `-l` are refused as shown below. `--log-format json` applies across commands. `--connect` conflicts with `--chain` and `--base-path`.\n\nThe spellings in the refusal table print `error: <option>: refused; <remedy>` and exit 2 before configuration. These diagnostics omit supplied values and precede default notices. Unknown flags and subcommands, conflicts and missing values use clap's usage errors.\n\nUse a separate base for a trial. The SDK block database is separate from Shukuzo's `store/`, but the two executables can share the peer key and keystore at the same base and chain ID. See [data directory](OPERATING.md#data-directory) for what to preserve. `--chain FILE` reads a local raw specification. The recorded node-subtensor refuses `--version` with exit status 2.\n\nA first import requires a state retention choice. Pass `--state-pruning all` for an archive or a positive block count for a window. See [import finalized blocks](OPERATING.md#import-finalized-blocks).\n\nFor peer selection, RPC endpoint options and transaction pool limits, see [ports and network settings](OPERATING.md#ports). Set `methods`, `max-connections` and `max-batch-request-len` on each explicit `--experimental-rpc-endpoint`. This option conflicts with `--rpc-methods`, `--rpc-max-connections` and `--rpc-max-batch-request-len`.\n\n| Commands | Refused spelling | Values | Shukuzo's way |\n|---|---|---|---|\n");
    for row in ROWS {
        let commands = row
            .commands
            .iter()
            .map(|name| if name.is_empty() { "run" } else { name })
            .collect::<Vec<_>>()
            .join(", ");
        for case in row.cases.iter().filter(|case| case.class == Class::Refused) {
            writeln!(
                page,
                "| {commands} | `{}` | {} | {} |",
                row.option(),
                case.values.description(),
                case.line.replace('|', "\\|"),
            )
            .unwrap();
        }
    }
    page.push_str("\n## Current default differences\n\n| Argument | Shukuzo default | Startup notice | Overridden by |\n|---|---|---|---|\n");
    for row in ROWS {
        if let Some(default) = &row.default {
            let overridden_by = match default.overridden_by {
                Some(argument) => {
                    // reason: catalogue references name an argument on the same commands.
                    let command = Cli::command();
                    let overriding =
                        command.get_arguments().find(|arg| arg.get_id() == argument).unwrap();
                    format!("`--{}`", overriding.get_long().unwrap())
                }
                None => String::new(),
            };
            writeln!(
                page,
                "| `--{}` | `{}` | {} | {overridden_by} |",
                row.name,
                default.value.text(),
                default.line
            )
            .unwrap();
        }
    }
    page
}

#[test]
fn migration_page_contains_only_refused_spellings_and_their_remedies() {
    let page = page();
    assert!(page.starts_with("# Migrating from node-subtensor\n"));
    assert!(!page.contains("ACCEPTED WITHOUT EFFECT"));
    assert!(!page.contains("| SAME |"));
    for spelling in ["archive", "archive-canonical", "fast", "fast-unsafe"] {
        assert!(page.contains(spelling), "{spelling}");
    }
    assert!(page.contains("keep every state with --state-pruning all"));
    assert!(page.contains("--rpc_no_batch_requests"));
    assert!(page.contains("--rpc-disable-batch-requests"));
}

#[test]
fn compatibility_page_is_the_catalogue() {
    assert_eq!(page(), include_str!("../../../../../docs/COMPATIBILITY.md"));
}

#[test]
fn every_recorded_node_subtensor_option_is_an_argument_or_refused() {
    let root = include_str!("../../../../../vectors/node-subtensor/root.long.txt");
    let mut command = Cli::setup_command(Cli::command());
    command.build();
    assert_eq!(uncovered(&command, root), BTreeSet::new());
    let changed = root.replace("--node-key-file", "--changed-key-file");
    assert_eq!(uncovered(&command, &changed), BTreeSet::from(["changed-key-file"]));
}

#[tokio::test]
async fn supported_sync_modes_reach_sdk_configuration() {
    let directory = shukuzo_test_utils::directory::scratch();
    let path = directory.path().join("chain.json");
    std::fs::write(
        &path,
        shukuzo_test_support::generated::document(&[(
            shukuzo_test_support::generated::genesis().hash(),
            0,
        )]),
    )
    .unwrap();
    let base = directory.path().join("base");
    let configured = |flags: &[&str]| {
        let matches = Cli::setup_command(Cli::command())
            .try_get_matches_from(
                [
                    "shukuzo",
                    "--chain",
                    path.to_str().unwrap(),
                    "--base-path",
                    base.to_str().unwrap(),
                    "--name",
                    "compatibility",
                ]
                .into_iter()
                .chain(flags.iter().copied()),
            )
            .unwrap();
        let (parsed, _) = crate::cli::parse(&matches).unwrap();
        crate::cli::configuration(&parsed, tokio::runtime::Handle::current())
            .unwrap()
            .network
            .sync_mode
    };
    assert!(configured(&[]).is_warp());
    assert!(configured(&["--sync", "warp"]).is_warp());
    assert!(!configured(&["--sync", "full"]).is_warp());
}
