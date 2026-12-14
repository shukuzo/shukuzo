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
        ("README.md", include_str!("../../../../README.md"), (8, 0)),
        ("docs/CRATES.md", include_str!("../../../../docs/CRATES.md"), (10, 0)),
        ("docs/QUERYING.md", include_str!("../../../../docs/QUERYING.md"), (24, 26)),
        ("docs/OPERATING.md", include_str!("../../../../docs/OPERATING.md"), (23, 2)),
    ];
    for (path, source, expected) in guides {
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
                        let _ = shell::Command::parse(&inline.replace("BLOCK", "1")).unwrap();
                        consumed.0 += 1;
                    }
                    assert!(
                        !["cargo ", "shukuzo ", "curl ", "SELECT ", "WITH "]
                            .iter()
                            .any(|prefix| inline.starts_with(prefix)),
                        "{path} needs a code block for {inline}"
                    );
                }
                continue;
            }
            let (language, specimen) = part.split_once('\n').unwrap();
            match language {
                "sh" => {
                    let commands = specimen.replace("\\\n", " ").replace("BLOCK", "1");
                    let count = commands.lines().filter(|line| !line.is_empty()).count();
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
                    for command in commands.lines() {
                        if command.starts_with("shukuzo ") {
                            let mut quoted = command.split('"');
                            let mut arguments =
                                quoted.next().unwrap().split_whitespace().collect::<Vec<_>>();
                            if let Some(sql) = quoted.next() {
                                arguments.push(sql);
                                assert_eq!(quoted.next(), Some(""));
                                assert_eq!(quoted.next(), None);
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
                    if specimen.starts_with("curl ") {
                        let request =
                            specimen.split("-d '").nth(1).unwrap().split('\'').next().unwrap();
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
                    published.1 += 1;
                    parse_sql(specimen);
                    consumed.1 += 1;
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
                language => panic!("{path} has an unconsumed {language} example"),
            }
        }
        let directory = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..").join(path);
        let links = source
            .split("](")
            .skip(1)
            .map(|link| link.split_once(')').unwrap().0)
            .filter(|link| link.ends_with(".sql"))
            .collect::<std::collections::BTreeSet<_>>();
        for link in links {
            let sql = std::fs::read_to_string(directory.parent().unwrap().join(link)).unwrap();
            published.1 += 1;
            parse_sql(&sql);
            consumed.1 += 1;
        }
        if path == "docs/QUERYING.md" {
            assert_eq!(
                proofs,
                [
                    ("point", "point.proof".into()),
                    ("interval", "range.proof".into()),
                    ("verify", "point.proof".into()),
                    ("verify", "range.proof".into()),
                ]
            );
        }
        assert_eq!(published, expected, "{path} command and SQL counts");
        assert_eq!(consumed, published, "{path} parsed command and SQL counts");
    }
}

#[test]
fn shell_commands_preserve_names_and_sdk_block_ids() {
    for (text, expected) in [
        ("\\help", shell::Command::Help),
        ("\\tables", shell::Command::Tables),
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
        "\\tables extra",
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
        while let Ok(Some((statement, remaining))) = shell::statement(rest) {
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
    assert!(matches!(shell::statement("SELECT 1"), Ok(None)));
    assert_matches!(
        shell::statement("SELECT 'unfinished"),
        Err(TokenizerError { message: _, location: _ })
    );
    assert_matches!(
        shell::statement("/* unfinished"),
        Err(TokenizerError { message: _, location: _ })
    );
}

#[test]
fn documented_metagraph_selects_the_current_finalized_head() {
    let document = include_str!("../../../../docs/QUERYING.md");
    let section = document.split("\n## Metagraph\n").nth(1).unwrap();
    let command = section.split("```text\n").nth(1).unwrap().split("\n```").next().unwrap();
    assert_eq!(shell::Command::parse(command).unwrap(), shell::Command::Head);
    let pin = section
        .split('`')
        .skip(1)
        .step_by(2)
        .find(|text| *text == "\\at BLOCK")
        .unwrap()
        .replace("BLOCK", "1");
    assert_eq!(shell::Command::parse(&pin).unwrap(), shell::Command::At(BlockId::Number(1)));
}
