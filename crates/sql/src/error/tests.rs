use std::io;
use std::sync::Arc;

use arrow::error::ArrowError;
use datafusion::common::{self, Column, DataFusionError, Diagnostic, TableReference};
use datafusion::sql::sqlparser::parser::ParserError;
use shukuzo_core::schema::declaration::{Address, Outer};
use shukuzo_store::StoreError;
use shukuzo_store::code::declared::{Outcomes, Run, StorageName, Unread};

use crate::error::declared::Rule;
use crate::error::{self, SqlError};

#[test]
fn a_store_refusal_reads_in_the_stores_words() {
    let refused = error::external("blocks timestamp")(SqlError::from(StoreError::MissingHistory {
        block: 1,
    }));
    assert_eq!(
        error::wording(&refused).to_string(),
        "blocks timestamp: no history is kept at block 1"
    );
    let damaged = error::external("declarations")(StoreError::RecordMismatch);
    assert_eq!(error::wording(&damaged).to_string(), "declarations: database records disagree");
}

#[test]
fn a_missing_column_names_the_columns_there_are() {
    for (valid_fields, expected) in [
        (
            vec![Column::new(Some("blocks"), "block"), Column::new_unqualified("hash")],
            "blocks.nope: no such column. Its columns are blocks.block, hash.",
        ),
        (Vec::new(), "blocks.nope: no such column."),
    ] {
        let failure = DataFusionError::SchemaError(
            Box::new(common::SchemaError::FieldNotFound {
                field: Box::new(Column::new(Some("blocks"), "nope")),
                valid_fields,
            }),
            Box::new(None),
        );
        assert_eq!(error::wording(&failure).to_string(), expected);
    }
}

#[tokio::test]
async fn no_refusal_carries_engine_rust_or_arrow_spelling() {
    let task = tokio::spawn(core::future::pending::<()>());
    task.abort();
    let cancelled = task.await.unwrap_err();
    let column = || Box::new(Column::new(Some("blocks"), "block"));
    let plan = || DataFusionError::Plan(String::from("table 'missing_table' not found"));
    let mut failures: Vec<_> = [
        ArrowError::NotYetImplemented(String::from("the kernel for this type")),
        ArrowError::ExternalError(Box::new(SqlError::MalformedTime {
            written: String::from("'nope'"),
        })),
        ArrowError::CastError(String::from("Cannot cast string 'a' to value of Int64 type")),
        ArrowError::MemoryError(String::from("could not allocate 64 bytes")),
        ArrowError::ParseError(String::from("'a' is not a number")),
        ArrowError::SchemaError(String::from("the batch has 2 columns and its schema 3")),
        ArrowError::ComputeError(String::from("the pattern does not compile")),
        ArrowError::DivideByZero,
        ArrowError::ArithmeticOverflow(String::from("Overflow happened on: 1 + 2")),
        ArrowError::CsvError(String::from("the row has 2 fields")),
        ArrowError::JsonError(String::from("the value is not a number")),
        ArrowError::AvroError(String::from("the block does not decode")),
        ArrowError::IoError(String::from("the pipe closed"), io::Error::other("the pipe closed")),
        ArrowError::IpcError(String::from("the message does not decode")),
        ArrowError::InvalidArgumentError(String::from("the lengths differ")),
        ArrowError::ParquetError(String::from("the page does not decode")),
        ArrowError::CDataInterface(String::from("the array is released")),
        ArrowError::DictionaryKeyOverflowError,
        ArrowError::RunEndIndexOverflowError,
        ArrowError::OffsetOverflowError(7),
    ]
    .into_iter()
    .map(|failure| DataFusionError::ArrowError(Box::new(failure), None))
    .collect();
    failures.extend([
        DataFusionError::ObjectStore(Box::new(datafusion::object_store::Error::Generic {
            store: "memory",
            source: Box::new(io::Error::other("the store is closed")),
        })),
        DataFusionError::IoError(io::Error::other("the pipe closed")),
        DataFusionError::SQL(
            Box::new(ParserError::ParserError(String::from(
                "Expected: end of statement, found: 5 at Line: 1, Column: 37",
            ))),
            None,
        ),
        DataFusionError::SQL(
            Box::new(ParserError::TokenizerError(String::from(
                "Unterminated string literal at Line: 1, Column: 8",
            ))),
            None,
        ),
        DataFusionError::SQL(Box::new(ParserError::RecursionLimitExceeded), None),
        DataFusionError::NotImplemented(String::from("Unsupported ast node in sqltorel")),
        DataFusionError::Internal(String::from("the projection lost a column")),
        plan(),
        DataFusionError::Configuration(String::from("the option takes a number")),
        DataFusionError::Execution(String::from("the value does not parse")),
        DataFusionError::ExecutionJoin(Box::new(cancelled)),
        DataFusionError::ResourcesExhausted(String::from("the statement held 7 of 8 bytes")),
        DataFusionError::External(Box::new(tonic::Status::cancelled("SQL statement cancelled"))),
        DataFusionError::External(Box::new(SqlError::MalformedTime {
            written: String::from("'nope'"),
        })),
        DataFusionError::External(Box::new(StoreError::MissingHistory { block: 1 })),
        DataFusionError::Context(String::from("history"), Box::new(plan())),
        DataFusionError::Substrait(String::from("the plan does not decode")),
        DataFusionError::Diagnostic(
            Box::new(Diagnostic::new_error("column 'nope' not found", None)),
            Box::new(plan()),
        ),
        DataFusionError::Collection(vec![plan(), plan()]),
        DataFusionError::Collection(Vec::new()),
        DataFusionError::Shared(Arc::new(plan())),
        DataFusionError::Ffi(String::from("the library is unloaded")),
    ]);
    failures.extend(
        [
            common::SchemaError::AmbiguousReference { field: column() },
            common::SchemaError::DuplicateQualifiedField {
                qualifier: Box::new(TableReference::bare("blocks")),
                name: String::from("number"),
            },
            common::SchemaError::DuplicateUnqualifiedField { name: String::from("number") },
            common::SchemaError::FieldNotFound { field: column(), valid_fields: vec![*column()] },
        ]
        .map(|failure| DataFusionError::SchemaError(Box::new(failure), Box::new(None))),
    );
    for failure in &failures {
        let text = error::wording(failure).to_string();
        for spelling in ["DataFusion", "Arrow", "Error during", "internal error:", "::"] {
            assert!(!text.contains(spelling), "{failure:?} reads {text}");
        }
    }
}

#[test]
fn declaration_refusals_name_the_runtime_interval_and_the_next_read() {
    let missing = Outcomes {
        identity: [0; 32],
        outer: Outer { calls: Vec::new(), events: Vec::new() },
        events: Ok(Vec::new()),
        accounts: Vec::new(),
        address: Ok(Address::None),
    };
    let mut several = missing.clone();
    several.address = Ok(Address::Several(vec!["address.Id".into(), "address.Raw".into()]));
    several.outer.calls = vec![1, 2];
    several.outer.events = vec![3, 4];
    let mut events = missing.clone();
    events.outer.events.push(3);
    let mut entries = events.clone();
    for pallet in ["System", "Foo"] {
        entries.events.as_mut().unwrap().push(StorageName {
            pallet: pallet.into(),
            name: "Events".into(),
            prefix: [0; 32],
        });
    }
    let mut three = entries.clone();
    three.events.as_mut().unwrap().push(StorageName {
        pallet: "Bar".into(),
        name: "Events".into(),
        prefix: [0; 32],
    });
    let mut unclassified = events.clone();
    unclassified.events = Err(Unread::Invalid(String::from("a reason")));
    let mut accounts = missing.clone();
    accounts.accounts = vec![5, 6];
    for (rule, resolution, next, written, expected) in [
        (
            Rule::Account,
            Ok(accounts),
            Some(10),
            "events('5F\u{2026}')",
            "events('5F\u{2026}') over blocks 4 to 9: the runtime of these blocks (spec 7) declares 2 sp_core::crypto::AccountId32 types. The next runtime declaring one starts at block 10.",
        ),
        (
            Rule::Events,
            Ok(three),
            Some(10),
            "events",
            "events over blocks 4 to 9: the runtime of these blocks (spec 7) declares 3 storage entries holding its event records, System.Events, Foo.Events and Bar.Events.",
        ),
        (
            Rule::Events,
            Ok(unclassified),
            Some(10),
            "events",
            "events over blocks 4 to 9: the runtime of these blocks (spec 7) declares storage this node cannot classify (a reason). The next readable runtime starts at block 10.",
        ),
        (
            Rule::Account,
            Ok(missing.clone()),
            Some(10),
            "events('5F\u{2026}')",
            "events('5F\u{2026}') over blocks 4 to 9: the runtime of these blocks (spec 7) declares no sp_core::crypto::AccountId32, so no account appears in them. The next runtime declaring one starts at block 10.",
        ),
        (
            Rule::Account,
            Ok(missing.clone()),
            None,
            "events('5F\u{2026}')",
            "events('5F\u{2026}') over blocks 4 to 9: the runtime of these blocks (spec 7) declares no sp_core::crypto::AccountId32, so no account appears in them. No later runtime of this chain supplies the required declaration.",
        ),
        (
            Rule::Events,
            Ok(events.clone()),
            Some(10),
            "events",
            "events over blocks 4 to 9: the runtime of these blocks (spec 7) declares no storage entry whose value is a list of records holding its event type. The next readable runtime starts at block 10.",
        ),
        (
            Rule::Events,
            Ok(entries.clone()),
            Some(10),
            "events",
            "events over blocks 4 to 9: the runtime of these blocks (spec 7) declares 2 storage entries holding its event records, System.Events and Foo.Events.",
        ),
        (
            Rule::Events,
            Ok(missing.clone()),
            Some(10),
            "events",
            "events over blocks 4 to 9: the runtime of these blocks (spec 7) declares no type wrapping every pallet's events. The next readable runtime starts at block 10.",
        ),
        (
            Rule::Events,
            Ok(several.clone()),
            Some(10),
            "events",
            "events over blocks 4 to 9: the runtime of these blocks (spec 7) declares 2 types wrapping every pallet's events. The next readable runtime starts at block 10.",
        ),
        (
            Rule::Call,
            Ok(missing.clone()),
            Some(10),
            "extrinsics",
            "extrinsics over blocks 4 to 9: the runtime of these blocks (spec 7) declares no type wrapping every pallet's calls. The next readable runtime starts at block 10.",
        ),
        (
            Rule::Call,
            Ok(several.clone()),
            Some(10),
            "extrinsics",
            "extrinsics over blocks 4 to 9: the runtime of these blocks (spec 7) declares 2 types wrapping every pallet's calls. The next readable runtime starts at block 10.",
        ),
        (
            Rule::Events,
            Err(Unread::Version(13)),
            None,
            "events",
            "events over blocks 4 to 9: the runtime of these blocks (spec 7) declares metadata this node does not read (metadata version 13). No later runtime of this chain supplies the required declaration.",
        ),
        (
            Rule::Events,
            Err(Unread::Version(13)),
            Some(10),
            "events",
            "events over blocks 4 to 9: the runtime of these blocks (spec 7) declares metadata this node does not read (metadata version 13). The next readable runtime starts at block 10.",
        ),
    ] {
        let run = Run { blocks: 4..=9, spec: 7, resolution };
        let refused = error::wording(&error::converted(rule.refusal(&run, &written, next)));
        assert_eq!(refused.to_string(), expected);
        assert_eq!(tonic::Status::from(refused).code(), tonic::Code::InvalidArgument);
    }
}

#[test]
fn an_absent_name_lists_the_merged_spans_that_declare_it() {
    let name = TableReference::partial("Ledger", "Map");
    for (empty, spans, expected) in [
        (None, vec![], "no runtime of the chain declares Ledger.Map"),
        (
            None,
            vec![1..=5, 2..=3, 6..=7, 9..=9, 11..=u32::MAX, 12..=13],
            "Ledger.Map is not declared at block 8. It is declared over blocks 1 to 7, 9 to 9, 11 to 4294967295.",
        ),
        (
            Some("calls"),
            vec![1..=5, 6..=7],
            "Ledger.Map is not declared at block 8: the runtime's metadata there declares no calls. It is declared over blocks 1 to 7.",
        ),
    ] {
        let absent = error::declared::absent(&name, 8, empty, spans.into_iter());
        assert_eq!(error::wording(&absent).to_string(), expected);
    }
}

#[test]
fn external_errors_share_the_nesting_limit() {
    let mut failure = DataFusionError::Plan(String::from("reason"));
    for _ in 1..64 {
        failure = DataFusionError::External(Box::new(failure));
    }
    assert_eq!(error::wording(&failure).to_string(), "reason");
    let nested = DataFusionError::External(Box::new(failure));
    let refused = tonic::Status::from(error::wording(&nested));
    assert_eq!(refused.code(), tonic::Code::Internal);
    assert_eq!(refused.message(), "the error chain exceeds 64 levels");
}

#[test]
fn own_defects_omit_datafusion_bug_footer() {
    let failure = error::defect("statement socket closed");
    let raw = format!("{failure}");
    assert!(!raw.contains("DataFusion"), "{raw}");
    assert!(!raw.contains("bug report"), "{raw}");
    assert!(raw.contains("statement socket closed"), "{raw}");
    let status = tonic::Status::from(error::wording(&failure));
    assert_eq!(status.code(), tonic::Code::Internal);
    assert_eq!(
        status.message(),
        "the node failed on this statement: statement socket closed. This is a defect of the node."
    );
}
