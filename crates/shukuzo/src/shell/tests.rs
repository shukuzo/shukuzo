use core::assert_matches;
use std::io::Write as _;
use std::process::{Command, Stdio};

use shukuzo_node::cli;
use shukuzo_sql::sqlparser::dialect::{DatabricksDialect, GenericDialect};
use shukuzo_sql::sqlparser::parser::Parser;
use shukuzo_sql::sqlparser::tokenizer::TokenizerError;
use sp_runtime::generic::BlockId;

use crate::{shell, tests};

#[test]
fn published_guides_have_parsed_commands_and_sql() {
    let parse_sql = |specimen: &str| {
        let statements = if specimen.contains(" AS OF ") {
            // The generic dialect does not enable table version syntax.
            let sql = specimen.replace("VERSION AS OF BLOCK", "VERSION AS OF 1");
            Parser::parse_sql(&DatabricksDialect, &sql)
        } else {
            Parser::parse_sql(&GenericDialect, specimen)
        };
        assert!(!statements.unwrap().is_empty(), "empty SQL example");
    };
    let guides = [
        ("README.md", include_str!("../../../../README.md")),
        (
            "website/src/content/docs/bittensor-tools.md",
            include_str!("../../../../website/src/content/docs/bittensor-tools.md"),
        ),
        (
            "website/src/content/docs/block-examples.md",
            include_str!("../../../../website/src/content/docs/block-examples.md"),
        ),
        (
            "website/src/content/docs/build.md",
            include_str!("../../../../website/src/content/docs/build.md"),
        ),
        (
            "website/src/content/docs/cli.md",
            include_str!("../../../../website/src/content/docs/cli.md"),
        ),
        (
            "website/src/content/docs/data.md",
            include_str!("../../../../website/src/content/docs/data.md"),
        ),
        (
            "website/src/content/docs/docker.md",
            include_str!("../../../../website/src/content/docs/docker.md"),
        ),
        (
            "website/src/content/docs/from-node-subtensor.md",
            include_str!("../../../../website/src/content/docs/from-node-subtensor.md"),
        ),
        (
            "website/src/content/docs/functions.md",
            include_str!("../../../../website/src/content/docs/functions.md"),
        ),
        (
            "website/src/content/docs/glossary.md",
            include_str!("../../../../website/src/content/docs/glossary.md"),
        ),
        (
            "website/src/content/docs/how-it-works.md",
            include_str!("../../../../website/src/content/docs/how-it-works.md"),
        ),
        (
            "website/src/content/docs/index.md",
            include_str!("../../../../website/src/content/docs/index.md"),
        ),
        (
            "website/src/content/docs/json-rpc.md",
            include_str!("../../../../website/src/content/docs/json-rpc.md"),
        ),
        (
            "website/src/content/docs/keeping.md",
            include_str!("../../../../website/src/content/docs/keeping.md"),
        ),
        (
            "website/src/content/docs/log-events.md",
            include_str!("../../../../website/src/content/docs/log-events.md"),
        ),
        (
            "website/src/content/docs/metrics.md",
            include_str!("../../../../website/src/content/docs/metrics.md"),
        ),
        (
            "website/src/content/docs/monitoring.md",
            include_str!("../../../../website/src/content/docs/monitoring.md"),
        ),
        (
            "website/src/content/docs/numbers.md",
            include_str!("../../../../website/src/content/docs/numbers.md"),
        ),
        (
            "website/src/content/docs/ports.md",
            include_str!("../../../../website/src/content/docs/ports.md"),
        ),
        (
            "website/src/content/docs/proofs.md",
            include_str!("../../../../website/src/content/docs/proofs.md"),
        ),
        (
            "website/src/content/docs/quick-start.md",
            include_str!("../../../../website/src/content/docs/quick-start.md"),
        ),
        (
            "website/src/content/docs/recipes.md",
            include_str!("../../../../website/src/content/docs/recipes.md"),
        ),
        (
            "website/src/content/docs/relations.md",
            include_str!("../../../../website/src/content/docs/relations.md"),
        ),
        (
            "website/src/content/docs/service.md",
            include_str!("../../../../website/src/content/docs/service.md"),
        ),
        (
            "website/src/content/docs/sql.md",
            include_str!("../../../../website/src/content/docs/sql.md"),
        ),
        (
            "website/src/content/docs/storage-entries.md",
            include_str!("../../../../website/src/content/docs/storage-entries.md"),
        ),
        (
            "website/src/content/docs/troubleshooting.md",
            include_str!("../../../../website/src/content/docs/troubleshooting.md"),
        ),
        (
            "website/src/content/docs/upgrading.md",
            include_str!("../../../../website/src/content/docs/upgrading.md"),
        ),
    ];
    let mut totals = (0, 0);
    for (path, source) in guides {
        let parts = source.split("```").collect::<Vec<_>>();
        assert_eq!(parts.len() % 2, 1, "{path} has an unclosed code block");
        let mut proofs = Vec::new();
        let mut published = (0, 0);
        let mut consumed = (0, 0);
        for (index, part) in parts.iter().enumerate() {
            if index % 2 == 0 {
                for inline in part.split('`').skip(1).step_by(2) {
                    if inline.starts_with('\\') {
                        published.0 += 1;
                        let candidate = if inline == "\\at" {
                            "\\at 1".to_owned()
                        } else {
                            inline.replace("BLOCK", "1").replace("NAME", "blocks")
                        };
                        let _ = shell::Command::parse(&candidate).unwrap();
                        consumed.0 += 1;
                    }
                    if path == "README.md" {
                        assert!(
                            !["cargo ", "shukuzo ", "curl ", "SELECT ", "WITH "]
                                .iter()
                                .any(|prefix| inline.starts_with(prefix)),
                            "{path} needs a code block for {inline}"
                        );
                    }
                }
                continue;
            }
            let (language, specimen) = part.split_once('\n').unwrap();
            match language {
                "sh" => {
                    let commands = specimen
                        .replace("\\\n", " ")
                        .replace("BLOCK", "1")
                        .replace("P2P_PORT", "30333")
                        .replace("RPC_PORT", "9944")
                        .replace("FLIGHT_PORT", "8815")
                        .replace("PROMETHEUS_PORT", "9615")
                        .replace("PORT", "9944");
                    let count = commands
                        .lines()
                        .filter(|line| {
                            !line.trim().is_empty() && !line.trim_start().starts_with('#')
                        })
                        .count();
                    published.0 += count;
                    let mut child = Command::new("/bin/sh")
                        .arg("-n")
                        .stdin(Stdio::piped())
                        .stdout(Stdio::piped())
                        .stderr(Stdio::piped())
                        .spawn()
                        .unwrap();
                    child.stdin.take().unwrap().write_all(specimen.as_bytes()).unwrap();
                    let output = child.wait_with_output().unwrap();
                    assert!(
                        output.status.success(),
                        "{path} command {specimen}: {}",
                        String::from_utf8_lossy(&output.stderr)
                    );
                    consumed.0 += count;
                    for command in commands.lines().map(str::trim) {
                        if command.starts_with("shukuzo ") {
                            let mut quoted = command.split('"');
                            let mut arguments =
                                quoted.next().unwrap().split_whitespace().collect::<Vec<_>>();
                            if let Some(sql) = quoted.next() {
                                if quoted.next() != Some("") || quoted.next().is_some() {
                                    continue;
                                }
                                arguments.push(sql);
                            }
                            if arguments.iter().any(|argument| {
                                *argument == "N"
                                    || *argument == "SECONDS"
                                    || argument.contains("HOST")
                                    || argument.contains('[')
                                    || argument.contains('<')
                            }) {
                                continue;
                            }
                            match tests::parse(&arguments).command {
                                cli::Command::Query(query) => {
                                    if let Some(sql) = &query.sql {
                                        published.1 += 1;
                                        parse_sql(sql);
                                        consumed.1 += 1;
                                    }
                                }
                                cli::Command::Prove(prove) => {
                                    let kind = match prove.scope {
                                        cli::proof::Scope::Point { at: _, keys: _, trie: _ } => {
                                            "point"
                                        }
                                        cli::proof::Scope::Interval {
                                            from: _,
                                            to: _,
                                            entries: _,
                                        } => "interval",
                                    };
                                    proofs.push((kind, prove.output));
                                }
                                cli::Command::Verify(verify) => {
                                    proofs.push(("verify", verify.proof))
                                }
                                _ => {}
                            }
                        }
                    }
                    if specimen.trim_start().starts_with("curl ")
                        && let Some(payload) = specimen.split("-d '").nth(1)
                    {
                        let request = payload.split('\'').next().unwrap();
                        let request: serde_json::Value = serde_json::from_str(request).unwrap();
                        let requests = match &request {
                            serde_json::Value::Array(requests) => {
                                assert_ne!(requests.len(), 0, "{path} has an empty RPC batch");
                                requests.as_slice()
                            }
                            _ => core::slice::from_ref(&request),
                        };
                        for request in requests {
                            assert_eq!(request["jsonrpc"], "2.0");
                            assert!(request["method"].is_string());
                            assert!(request["params"].is_array());
                        }
                    }
                }
                "sql" => {
                    let mut sql_lines = Vec::new();
                    for line in specimen.lines() {
                        let trimmed = line.trim();
                        if trimmed.starts_with('\\') {
                            published.0 += 1;
                            let _ = shell::Command::parse(trimmed).unwrap();
                            consumed.0 += 1;
                        } else if !trimmed.is_empty() {
                            sql_lines.push(line);
                        }
                    }
                    let sql = sql_lines.join("\n");
                    if !sql.is_empty() {
                        published.1 += 1;
                        parse_sql(&sql);
                        consumed.1 += 1;
                    }
                }
                "text" => {
                    for command in specimen.lines().filter(|line| line.starts_with('\\')) {
                        published.0 += 1;
                        let _ = shell::Command::parse(command).unwrap();
                        consumed.0 += 1;
                    }
                }
                "ini" => {
                    let unit = specimen.replace("\\\n", " ");
                    let command =
                        unit.lines().find_map(|line| line.strip_prefix("ExecStart=")).unwrap();
                    published.0 += 1;
                    let _ = tests::parse(&command.split_whitespace().collect::<Vec<_>>());
                    consumed.0 += 1;
                }
                "python" | "rust" => {}
                other if other.starts_with("drawing ") => {}
                language => panic!("{path} has an unconsumed {language} example"),
            }
        }
        if path == "website/src/content/docs/proofs.md" {
            assert_eq!(
                proofs,
                [
                    ("point", "point.proof".into()),
                    ("verify", "point.proof".into()),
                    ("interval", "range.proof".into()),
                ]
            );
        }
        assert_eq!(consumed, published, "{path} parsed command and SQL counts");
        totals.0 += published.0;
        totals.1 += published.1;
    }
    assert!(totals.0 > 40 && totals.1 > 30, "unexpectedly few parsed examples: {totals:?}");
}

#[test]
fn shell_commands_preserve_names_and_sdk_block_ids() {
    for (text, expected) in [
        ("\\help", shell::Command::Help),
        ("\\tables", shell::Command::Tables(None)),
        ("\\tables  Subnet% ", shell::Command::Tables(Some("Subnet%"))),
        ("\\head", shell::Command::Head),
        ("\\quit", shell::Command::Quit),
        (" \\at\t4294967295  ", shell::Command::At(BlockId::Number(u32::MAX))),
        ("\\at 0", shell::Command::At(BlockId::Number(0))),
        ("\\schema System.Account", shell::Command::Schema("System.Account")),
        (
            "\\schema \"pallet name\".\"a\"\"b\"",
            shell::Command::Schema("\"pallet name\".\"a\"\"b\""),
        ),
    ] {
        assert_eq!(shell::Command::parse(text).unwrap(), expected);
    }
    assert_eq!(
        shell::Command::parse(&format!("\\at 0x{}", "ab".repeat(32))).unwrap(),
        shell::Command::At(BlockId::Hash([0xAB; 32].into()))
    );
    for text in [
        "",
        " ",
        "\\schema",
        "\\at",
        "\\head 1",
        "\\availability extra",
        "\\quit extra",
        "\\help extra",
        "\\at 1 2",
        "\\at latest",
        "\\at -1",
        "\\at 4294967296",
        "\\at 0x00",
        "\\at 2026-09-08",
        "\\unknown",
        "SELECT 1",
    ] {
        assert!(shell::Command::parse(text).is_err(), "{text}");
    }
    for (input, expected, trailing) in [
        ("SELECT 1; SELECT 2;", vec!["SELECT 1;", "SELECT 2;"], ""),
        (
            "SELECT\n1 AS one;\n\\at 42\nSELECT 2;\n\\quit",
            vec!["SELECT\n1 AS one;", "\\at 42", "SELECT 2;", "\\quit"],
            "",
        ),
        (
            "SELECT 'it''s;' AS \"\u{e9};\u{1f600}\";\r\nSELECT 2;",
            vec!["SELECT 'it''s;' AS \"\u{e9};\u{1f600}\";", "SELECT 2;"],
            "",
        ),
        ("SELECT 'a\n\\quit\nb';\n\\head", vec!["SELECT 'a\n\\quit\nb';", "\\head"], ""),
        ("SELECT $$;\n\\quit\n$$;\n\\head", vec!["SELECT $$;\n\\quit\n$$;", "\\head"], ""),
        ("-- ; \\quit\n/* ; */ SELECT 1; /* ; */", vec!["-- ; \\quit\n/* ; */ SELECT 1;"], ""),
        ("/* prefix */\n\\at 42\nSELECT 3;", vec!["\\at 42", "SELECT 3;"], ""),
        (
            "\\timing yes\nSELECT 4;\n\\unknown\nSELECT 5;",
            vec!["\\timing yes", "SELECT 4;", "\\unknown", "SELECT 5;"],
            "",
        ),
        ("\\schema \"unfinished\nSELECT 6;", vec!["\\schema \"unfinished", "SELECT 6;"], ""),
        ("SELECT 1", Vec::new(), "SELECT 1"),
        ("SELECT 1; SELECT 'unfinished", vec!["SELECT 1;"], "SELECT 'unfinished"),
        ("/* unfinished", Vec::new(), "/* unfinished"),
    ] {
        let mut rest = input;
        let mut statements = Vec::new();
        while let shell::Statement::Ready { text: statement, rest: remaining } =
            shell::statement(rest)
        {
            if !statement.trim().is_empty() {
                statements.push(statement.trim());
            }
            rest = remaining;
            if rest.is_empty() {
                break;
            }
        }
        assert_eq!(statements, expected, "{input}");
        assert_eq!(rest.trim(), trailing, "{input}");
    }
    assert!(matches!(shell::statement("SELECT 1"), shell::Statement::Incomplete(None)));
    for incomplete in
        ["SELECT 'unfinished", "/* unfinished", "SELECT \"unfinished", "SELECT $$unfinished"]
    {
        assert_matches!(
            shell::statement(incomplete),
            shell::Statement::Incomplete(Some(TokenizerError { message: _, location: _ })),
            "{incomplete}"
        );
    }
    for malformed in ["SELECT ._a;", "SELECT ._a;\nSELECT 1;", "SELECT U&'\\zzzz';"] {
        assert_matches!(
            shell::statement(malformed),
            shell::Statement::Malformed(TokenizerError { message: _, location: _ }),
            "{malformed}"
        );
    }
}

#[test]
fn documented_metagraph_selects_the_current_finalized_head() {
    let document = include_str!("../../../../website/src/content/docs/sql.md");
    let section = document.split("\n## The interactive prompt\n").nth(1).unwrap();
    let head = section.split('`').skip(1).step_by(2).find(|text| *text == "\\head").unwrap();
    assert_eq!(shell::Command::parse(head).unwrap(), shell::Command::Head);
    let pin = section
        .split('`')
        .skip(1)
        .step_by(2)
        .find(|text| *text == "\\at BLOCK")
        .unwrap()
        .replace("BLOCK", "1");
    assert_eq!(shell::Command::parse(&pin).unwrap(), shell::Command::At(BlockId::Number(1)));
}
