use core::sync::atomic::{AtomicUsize, Ordering};
use std::collections::HashMap;
use std::fs;
use std::io::{Error, ErrorKind};
use std::path::Path;
use std::sync::{Arc, mpsc};

use arrow::array::{
    Array as _, DictionaryArray, FixedSizeBinaryArray, Int32Array, Int64Array, RecordBatch,
    RecordBatchIterator, RecordBatchReader, RunArray, StringArray, UInt32Array, UInt64Array,
};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::error::ArrowError;
use parking_lot::Mutex;
use shukuzo_node::cli::output::OutputError;
use shukuzo_node::cli::{self, Command, Format};
use shukuzo_test_utils::wait;
use sp_core::crypto::{AccountId32, Ss58AddressFormat, Ss58Codec as _};

use crate::{CommandError, output, tests};

const ANSWER: core::time::Duration = core::time::Duration::from_secs(10);

#[derive(Clone, Default)]
struct Buffer(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Buffer {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn hash(first: [u8; 2], last: [u8; 2]) -> [u8; 32] {
    let mut hash = [0x55; 32];
    hash[..2].copy_from_slice(&first);
    hash[30..].copy_from_slice(&last);
    hash
}

/// What a table of `batches` under `schema` writes, and its row count.
async fn table(schema: &Arc<Schema>, batches: Vec<RecordBatch>) -> (String, usize) {
    let buffer = Buffer::default();
    let reader = RecordBatchIterator::new(batches.into_iter().map(Ok), Arc::clone(schema));
    let (_, rows) = wait::completed(
        "the query table is rendered",
        output::render(buffer.clone(), Format::Table, Box::new(reader)),
    )
    .await
    .unwrap();
    let bytes = buffer.0.lock().clone();
    (String::from_utf8(bytes).unwrap(), rows)
}

#[tokio::test]
async fn query_output_renders_as_designed() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("block", DataType::UInt32, false),
        Field::new("hash", DataType::FixedSizeBinary(32), false),
        Field::new("extrinsics", DataType::UInt32, false),
        Field::new("pallet", DataType::Utf8, true),
    ]));
    let batch = |blocks: Vec<u32>,
                 hashes: Vec<[u8; 32]>,
                 extrinsics: Vec<u32>,
                 pallets: Vec<Option<&str>>| {
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(UInt32Array::from(blocks)),
                Arc::new(FixedSizeBinaryArray::try_from_iter(hashes.into_iter()).unwrap()),
                Arc::new(UInt32Array::from(extrinsics)),
                Arc::new(StringArray::from(pallets)),
            ],
        )
        .unwrap()
    };
    let batches = vec![
        batch(
            vec![9_285_402, 9_285_403],
            vec![hash([0x8C, 0x1F], [0x20, 0xAB]), hash([0x1B, 0x9E], [0xC4, 0x02])],
            vec![41, 17],
            vec![Some("System"), None],
        ),
        batch(
            vec![1_009_285_404, 7],
            vec![hash([0x5D, 0x07], [0xE1, 0x9A]), hash([0x00, 0x01], [0x00, 0x02])],
            vec![1_029, 0],
            vec![Some("SubtensorModule"), Some("Aura")],
        ),
    ];
    // reason: the columns are fitted to the first batch, so a wider value of a later batch extends
    // its own row and a narrower one is padded to the first batch's width.
    assert_eq!(
        table(&schema, batches).await,
        (
            [
                String::from("block      hash                                                                  extrinsics    pallet"),
                format!("9285402    0x8c1f{}20ab            41    System", "55".repeat(28)),
                format!("9285403    0x1b9e{}c402            17    NULL", "55".repeat(28)),
                format!("1009285404    0x5d07{}e19a          1029    SubtensorModule", "55".repeat(28)),
                format!("      7    0x0001{}0002             0    Aura", "55".repeat(28)),
                String::new(),
            ]
            .join("\n"),
            4
        )
    );
    assert_eq!(
        table(&schema, Vec::new()).await,
        ("block    hash    extrinsics    pallet\n".to_owned(), 0)
    );
    assert_eq!(output::footer(3, 12), "\n3 rows in 12 ms\n");
    assert_eq!(output::footer(1, 1_500), "\n1 row in 1.5 s\n");
}

#[tokio::test]
async fn leading_empty_batch_does_not_lock_table_widths() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("block", DataType::UInt32, false),
        Field::new("pallet", DataType::Utf8, false),
    ]));
    let empty = RecordBatch::new_empty(Arc::clone(&schema));
    let data = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(UInt32Array::from(vec![9_285_402, 7])),
            Arc::new(StringArray::from(vec!["System", "Aura"])),
        ],
    )
    .unwrap();
    assert_eq!(
        table(&schema, vec![empty.clone(), data.clone()]).await,
        table(&schema, vec![data]).await
    );
    assert_eq!(table(&schema, vec![empty]).await, (String::from("block    pallet\n"), 0));
}

#[tokio::test]
async fn encoded_numeric_columns_right_align() {
    let dictionary = Arc::new(DictionaryArray::new(
        Int32Array::from(vec![0, 1]),
        Arc::new(UInt64Array::from(vec![1, 42])),
    ));
    let run_ends = Arc::new(
        RunArray::try_new(&Int32Array::from(vec![1, 2]), &Int64Array::from(vec![7, 99])).unwrap(),
    );
    let schema = Arc::new(Schema::new(vec![
        Field::new("count", dictionary.data_type().clone(), false),
        Field::new("amount", run_ends.data_type().clone(), false),
    ]));
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![dictionary, run_ends]).unwrap();
    assert_eq!(
        table(&schema, vec![batch]).await,
        (String::from("count    amount\n    1         7\n   42        99\n"), 2)
    );
}

struct Destination {
    write_fails: bool,
    bytes: Arc<Mutex<Vec<u8>>>,
    flushes: Arc<AtomicUsize>,
}

impl std::io::Write for Destination {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let mut written = self.bytes.lock();
        if self.write_fails {
            if !written.is_empty() {
                return Err(Error::new(ErrorKind::BrokenPipe, "destination write"));
            }
            written.extend_from_slice(&buf[..3]);
            return Ok(3);
        }
        written.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        let _ = self.flushes.fetch_add(1, Ordering::SeqCst);
        Err(Error::new(ErrorKind::PermissionDenied, "destination flush"))
    }
}

#[tokio::test]
async fn query_output_propagates_partial_write_and_final_flush_failures() {
    let schema = Arc::new(Schema::new(vec![Field::new("value", DataType::Utf8, false)]));
    let batch =
        RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(StringArray::from(vec!["a"]))])
            .unwrap();
    for empty in [false, true] {
        for write_fails in [true, false] {
            let batches = if empty { Vec::new() } else { vec![batch.clone(), batch.clone()] };
            let expected = table(&schema, batches.clone()).await.0;
            let mut batches = batches.into_iter();
            let reads = Arc::new(AtomicUsize::new(0));
            let observed = Arc::clone(&reads);
            let batches = RecordBatchIterator::new(
                core::iter::from_fn(move || {
                    let _ = observed.fetch_add(1, Ordering::SeqCst);
                    batches.next().map(Ok)
                }),
                Arc::clone(&schema),
            );
            let bytes = Arc::new(Mutex::new(Vec::new()));
            let flushes = Arc::new(AtomicUsize::new(0));
            let error = output::render(
                Destination {
                    write_fails,
                    bytes: Arc::clone(&bytes),
                    flushes: Arc::clone(&flushes),
                },
                Format::Table,
                Box::new(batches),
            )
            .await
            .unwrap_err();
            let CommandError::Write(error) = &error else {
                panic!("{error:?}");
            };
            let ArrowError::IoError(_, error) = error else {
                panic!("{error:?}");
            };
            if write_fails {
                assert_eq!(error.kind(), ErrorKind::BrokenPipe);
                assert_eq!(error.to_string(), "destination write");
                assert_eq!(&*bytes.lock(), b"val");
                assert_eq!(reads.load(Ordering::SeqCst), 1);
                assert_eq!(flushes.load(Ordering::SeqCst), 0);
            } else {
                assert_eq!(error.kind(), ErrorKind::PermissionDenied);
                assert_eq!(error.to_string(), "destination flush");
                assert_eq!(&*bytes.lock(), expected.as_bytes());
                assert_eq!(reads.load(Ordering::SeqCst), if empty { 1 } else { 3 });
                assert_eq!(flushes.load(Ordering::SeqCst), 1);
            }
        }
    }
}

#[tokio::test]
async fn table_distinguishes_empty_text_from_null_and_renders_accounts() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("text", DataType::Utf8, true),
        Field::new("address", DataType::Utf8, false),
    ]));
    let bytes = [11_u8; 32];
    let address =
        AccountId32::new(bytes).to_ss58check_with_version(Ss58AddressFormat::from(105_u16));
    let records = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec![Some(""), Some("NULL"), None])),
            Arc::new(StringArray::from_iter_values([address.as_str(); 3])),
        ],
    )
    .unwrap();
    let (lines, count) = table(&schema, vec![records]).await;
    assert_eq!(count, 3);
    assert_eq!(
        lines,
        format!(
            "text      address\n          {address}\n\"NULL\"    {address}\nNULL      {address}\n"
        )
    );
}

#[tokio::test]
async fn output_error_does_not_repeat_its_source() {
    let handle = tokio::spawn(async {
        core::future::pending::<()>().await;
    });
    handle.abort();
    let join = handle.await.unwrap_err();
    let errors: [&(dyn core::error::Error + 'static); 4] = [
        &OutputError::Io(Error::other("broken pipe")),
        &OutputError::Join(join),
        &CommandError::Write(ArrowError::ComputeError(String::from("bad column"))),
        &OutputError::Create {
            directory: std::path::PathBuf::from("/x"),
            source: Error::other("denied"),
        },
    ];
    for error in errors {
        let mut current: &(dyn core::error::Error + 'static) = error;
        while let Some(next) = current.source() {
            let outer = format!("{current}");
            let inner = format!("{next}");
            assert!(!outer.ends_with(&inner), "layer repeated its source: {outer} -> {inner}");
            current = next;
        }
    }
    assert_eq!(shukuzo_core::error::report(errors[0]), "broken pipe");
    assert_eq!(
        shukuzo_core::error::report(errors[3]),
        "cannot create output in output directory /x: denied"
    );
}

#[tokio::test]
async fn query_commands_use_the_export_and_output_owners() {
    let schema = Arc::new(Schema::new_with_metadata(
        vec![Field::new("value", DataType::UInt64, false)],
        HashMap::from([("shukuzo.status".into(), "{\"source\":\"generated\"}".into())]),
    ));
    let batch =
        RecordBatch::try_new(schema.clone(), vec![Arc::new(UInt64Array::from(vec![u64::MAX]))])
            .unwrap();
    // reason: file formats persist through the export owner; a table is written only here.
    let directory = shukuzo_test_utils::directory::scratch();
    let path = directory.path().join("result");
    let Command::Query(query) =
        tests::parse(&["shukuzo", "query", "SELECT 1", "--output", path.to_str().unwrap()]).command
    else {
        panic!("query");
    };
    fs::write(&path, b"previous").unwrap();
    let reader = Box::new(RecordBatchIterator::new(vec![Ok(batch.clone())], schema.clone()));
    assert_eq!(
        tokio::time::timeout(ANSWER, output::query(&query, reader, Box::new(std::io::sink())))
            .await
            .unwrap()
            .unwrap(),
        (schema.clone(), 1)
    );
    // reason: a table prints an integer's plain digits.
    assert!(String::from_utf8(fs::read(&path).unwrap()).unwrap().contains("18446744073709551615"));
    for format in ["table", "json", "csv"] {
        let Command::Query(query) = tests::parse(&[
            "shukuzo",
            "query",
            "--connect",
            "http://localhost:8815",
            "SELECT 1",
            "--format",
            format,
        ])
        .command
        else {
            panic!("query");
        };
        let buffer = Buffer::default();
        let reader = Box::new(RecordBatchIterator::new(vec![Ok(batch.clone())], schema.clone()));
        assert_eq!(
            tokio::time::timeout(ANSWER, output::query(&query, reader, Box::new(buffer.clone())))
                .await
                .unwrap()
                .unwrap(),
            (schema.clone(), 1)
        );
        let bytes = buffer.0.lock();
        // reason: every form prints an integer's plain digits.
        assert!(String::from_utf8(bytes.clone()).unwrap().contains("18446744073709551615"));
    }
}

fn batch(value: &str) -> RecordBatch {
    let schema = Arc::new(Schema::new_with_metadata(
        vec![Field::new("value", DataType::Utf8, false)],
        HashMap::from([("shukuzo.status".into(), "{\"generated\":true}".into())]),
    ));
    RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(vec![value]))]).unwrap()
}

fn reader(batches: Vec<Result<RecordBatch, ArrowError>>) -> Box<dyn RecordBatchReader + Send> {
    let schema = batches[0].as_ref().unwrap().schema();
    Box::new(RecordBatchIterator::new(batches, schema))
}

fn preserved(directory: &Path, destination: &Path) {
    assert_eq!(fs::read(destination).unwrap(), b"previous");
    assert_eq!(fs::read_dir(directory).unwrap().count(), 1);
}

#[tokio::test]
async fn exports_persist_complete_queries() {
    let directory = shukuzo_test_utils::directory::scratch();
    let schema = Arc::new(Schema::new_with_metadata(
        vec![Field::new("value", DataType::UInt64, false)],
        HashMap::from([("shukuzo.status".into(), "{\"generated\":true}".into())]),
    ));
    let batch =
        RecordBatch::try_new(schema.clone(), vec![Arc::new(UInt64Array::from(vec![u64::MAX]))])
            .unwrap();
    let destination = directory.path().join("result");
    for format in [Format::Table, Format::Json] {
        fs::write(&destination, b"previous").unwrap();
        let batches = Box::new(RecordBatchIterator::new(vec![Ok(batch.clone())], schema.clone()));
        let (returned, rows) = wait::completed(
            "the export finishes",
            output::write(destination.clone(), format, batches),
        )
        .await
        .unwrap();
        assert_eq!((&returned, rows), (&schema, 1));
        assert!(returned.metadata().contains_key("shukuzo.status"));
        let bytes = fs::read(&destination).unwrap();
        if matches!(format, Format::Table) {
            assert_eq!(bytes, b"value\n18446744073709551615\n");
        } else {
            let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(value[0]["value"], u64::MAX);
        }
        assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 1);
    }
}

#[tokio::test]
async fn export_failures_preserve_destination() {
    for format in [Format::Table, Format::Parquet, Format::Json, Format::Csv] {
        let directory = shukuzo_test_utils::directory::scratch();
        let destination = directory.path().join("result");
        fs::write(&destination, b"previous").unwrap();
        let error = wait::completed(
            "the export finishes",
            output::write(
                destination.clone(),
                format,
                reader(vec![
                    Ok(batch("first")),
                    Err(ArrowError::ComputeError("query failed after rows".into())),
                ]),
            ),
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("query failed after rows"));
        preserved(directory.path(), &destination);
        if matches!(format, Format::Table) {
            continue;
        }
        let schema = batch("later").schema();
        let mut metadata = schema.metadata().clone();
        let _ = metadata.insert("changed", "true");
        let later = batch("later")
            .with_schema(Arc::new(schema.as_ref().clone().with_metadata(metadata)))
            .unwrap();
        let error = wait::completed(
            "the export finishes",
            output::write(destination.clone(), format, reader(vec![Ok(batch("first")), Ok(later)])),
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("schema differs"));
        preserved(directory.path(), &destination);
    }
}

#[tokio::test]
async fn dropped_export_cannot_persist() {
    for format in [Format::Table, Format::Parquet, Format::Json, Format::Csv] {
        let directory = shukuzo_test_utils::directory::scratch();
        let destination = directory.path().join("result");
        fs::write(&destination, b"previous").unwrap();
        let (entered, entering) = tokio::sync::oneshot::channel();
        let mut entered = Some(entered);
        let (release, released) = mpsc::sync_channel(1);
        let (owner, dropped) = tokio::sync::oneshot::channel::<()>();
        let polls = Arc::new(AtomicUsize::new(0));
        let count = polls.clone();
        let rows = core::iter::from_fn(move || {
            let _owner = &owner;
            let _ = count.fetch_add(1, Ordering::SeqCst);
            if let Some(entered) = entered.take() {
                if entered.send(()).is_err()
                    || wait::receive("the output worker is released", &released).is_err()
                {
                    return None;
                }
                Some(Ok(batch("open")))
            } else {
                panic!("dropped export requested another batch");
            }
        });
        let source = Box::new(RecordBatchIterator::new(rows, batch("").schema()));
        let mut task = tokio::task::JoinSet::new();
        let _ = task.spawn(output::write(destination.clone(), format, source));
        wait::value(
            "the export reads its first batch",
            shukuzo_test_utils::process::PROGRESS,
            || format!("{} batch polls", polls.load(Ordering::SeqCst)),
            async {
                format!("the export ended before its first batch: {:?}", task.join_next().await)
            },
            entering,
        )
        .await
        .unwrap();
        assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 2);
        task.abort_all();
        assert!(
            tokio::time::timeout(wait::ANSWER, task.join_next())
                .await
                .expect("aborted export did not end")
                .unwrap()
                .unwrap_err()
                .is_cancelled()
        );
        preserved(directory.path(), &destination);
        release.send(()).unwrap();
        assert!(
            tokio::time::timeout(wait::ANSWER, dropped)
                .await
                .expect("dropped export retained its source")
                .is_err()
        );
        assert_eq!(polls.load(Ordering::SeqCst), 1);
        preserved(directory.path(), &destination);
    }
}

#[tokio::test]
async fn export_releases_batches_before_reading_successors() {
    for format in [Format::Table, Format::Parquet, Format::Json, Format::Csv] {
        let directory = shukuzo_test_utils::directory::scratch();
        let first = batch("first");
        let schema = first.schema();
        let weak = Arc::downgrade(first.column(0));
        let mut first = Some(first);
        let rows = core::iter::from_fn(move || {
            if let Some(batch) = first.take() {
                Some(Ok(batch))
            } else {
                assert_eq!(weak.strong_count(), 0, "previous batch remains owned");
                None
            }
        });
        let _ = wait::completed(
            "the export finishes",
            output::write(
                directory.path().join("result"),
                format,
                Box::new(RecordBatchIterator::new(rows, schema)),
            ),
        )
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn refused_export_drops_unpolled_source() {
    let directory = shukuzo_test_utils::directory::scratch();
    let destination = directory.path().join("result");
    let schema = Arc::new(Schema::new(vec![
        Field::new("number", DataType::UInt32, true),
        Field::new("number", DataType::UInt32, true),
    ]));
    let (owner, dropped) = tokio::sync::oneshot::channel::<()>();
    let rows = core::iter::from_fn(move || -> Option<Result<RecordBatch, ArrowError>> {
        let _owner = &owner;
        panic!("unsupported schema polled the source");
    });
    assert!(
        wait::completed(
            "the export finishes",
            output::write(
                destination,
                Format::Json,
                Box::new(RecordBatchIterator::new(rows, schema))
            )
        )
        .await
        .unwrap_err()
        .to_string()
        .contains("duplicate object key")
    );
    assert!(
        tokio::time::timeout(wait::ANSWER, dropped)
            .await
            .expect("refused export retained its source")
            .is_err()
    );
    assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 0);
    let destination = directory.path().join("absent/result");
    let (owner, dropped) = tokio::sync::oneshot::channel::<()>();
    let rows = core::iter::from_fn(move || -> Option<Result<RecordBatch, ArrowError>> {
        let _owner = &owner;
        panic!("unavailable destination polled the source");
    });
    assert!(
        wait::completed(
            "the export finishes",
            output::write(
                destination,
                Format::Json,
                Box::new(RecordBatchIterator::new(rows, batch("").schema()))
            )
        )
        .await
        .unwrap_err()
        .to_string()
        .contains("output directory")
    );
    assert!(
        tokio::time::timeout(wait::ANSWER, dropped)
            .await
            .expect("unavailable destination retained its source")
            .is_err()
    );
    assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 0);
}

#[tokio::test]
async fn empty_exports_and_persistence_refusals_keep_their_contract() {
    for format in [Format::Table, Format::Parquet, Format::Json, Format::Csv] {
        let directory = shukuzo_test_utils::directory::scratch();
        let destination = directory.path().join("result");
        let schema = batch("").schema();
        let empty = Box::new(RecordBatchIterator::new(core::iter::empty(), schema.clone()));
        assert_eq!(
            wait::completed(
                "the export finishes",
                output::write(destination.clone(), format, empty)
            )
            .await
            .unwrap(),
            (schema, 0)
        );
        let bytes = fs::read(&destination).unwrap();
        match format {
            Format::Table => assert_eq!(bytes, b"value\n"),
            Format::Json => assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&bytes).unwrap(),
                serde_json::json!([])
            ),
            Format::Csv => assert_eq!(bytes, b"\"value\"\n"),
            Format::Parquet => {
                assert!(bytes.starts_with(b"PAR1") && bytes.ends_with(b"PAR1"))
            }
        }
        fs::remove_file(&destination).unwrap();
        fs::create_dir(&destination).unwrap();
        let sentinel = destination.join("existing");
        fs::write(&sentinel, b"previous").unwrap();
        let error = wait::completed(
            "the export finishes",
            output::write(destination.clone(), format, reader(vec![Ok(batch("first"))])),
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("cannot persist output"), "{error}");
        assert_eq!(fs::read(sentinel).unwrap(), b"previous");
        assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 1);
    }

    let directory = shukuzo_test_utils::directory::scratch();
    let destination = directory.path().join("proof.scale");
    fs::write(&destination, b"previous").unwrap();
    wait::completed(
        "the output bytes are persisted",
        cli::output::bytes(destination.clone(), b"proof".to_vec()),
    )
    .await
    .unwrap();
    assert_eq!(fs::read(&destination).unwrap(), b"proof");
    assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 1);
    let blocked = directory.path().join("blocked");
    fs::create_dir(&blocked).unwrap();
    assert!(
        wait::completed(
            "the output bytes are persisted",
            cli::output::bytes(blocked.clone(), b"proof".to_vec())
        )
        .await
        .is_err()
    );
    assert!(blocked.is_dir());
    assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 2);
}
