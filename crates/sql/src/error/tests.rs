use crate::error::{SqlError, external, wording};
use arrow::error::ArrowError;
use datafusion::common::{self, Column, DataFusionError, Diagnostic, TableReference};
use datafusion::sql::sqlparser::parser::ParserError;
use shukuzo_store::StoreError;
use std::io;
use std::sync::Arc;

#[test]
fn a_store_refusal_reads_in_the_stores_words() {
    let refused =
        external("blocks timestamp")(SqlError::from(StoreError::MissingHistory { block: 1 }));
    assert_eq!(
        wording(&refused).to_string(),
        "blocks timestamp: no history is kept at block 1; `shukuzo status` names the history this store keeps"
    );
}

#[test]
fn a_missing_column_names_the_columns_there_are() {
    for (valid_fields, expected) in [
        (
            vec![Column::new(Some("blocks"), "number"), Column::new_unqualified("hash")],
            "blocks.nope: no such column. Its columns are blocks.number, hash.",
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
        assert_eq!(wording(&failure).to_string(), expected);
    }
}

/// One failure of each Arrow class, each reason written as a kernel words it.
fn arrow_failures() -> Vec<ArrowError> {
    vec![
        ArrowError::NotYetImplemented(String::from("the kernel for this type")),
        ArrowError::ExternalError(Box::new(SqlError::SizeOverflow)),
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
}

/// The engine's text of a failure in its own class.
fn plan() -> DataFusionError {
    DataFusionError::Plan(String::from("table 'missing_table' not found"))
}

#[tokio::test]
async fn no_refusal_carries_engine_rust_or_arrow_spelling() {
    let task = tokio::spawn(core::future::pending::<()>());
    task.abort();
    let cancelled = task.await.unwrap_err();
    let column = || Box::new(Column::new(Some("blocks"), "number"));
    let mut failures: Vec<_> = arrow_failures()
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
        DataFusionError::External(Box::new(SqlError::SizeOverflow)),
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
        let text = wording(failure).to_string();
        for spelling in ["DataFusion", "Arrow", "Error during", "internal error:", "::"] {
            assert!(!text.contains(spelling), "{failure:?} reads {text}");
        }
    }
}
