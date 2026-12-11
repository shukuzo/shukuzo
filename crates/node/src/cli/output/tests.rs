use crate::cli::Format;
use arrow::array::{
    FixedSizeBinaryArray, RecordBatch, RecordBatchIterator, StringArray, UInt32Array,
};
use arrow::datatypes::{DataType, Field, Schema};
use parking_lot::Mutex;
use std::sync::Arc;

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
    let (_, rows) = shukuzo_test_utils::wait::completed(
        "the query table is rendered",
        crate::cli::output::render(buffer.clone(), Format::Table, Box::new(reader)),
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
                String::from("block        hash                                                                  extrinsics    pallet"),
                format!("9,285,402    0x8c1f{}20ab            41    System", "55".repeat(28)),
                format!("9,285,403    0x1b9e{}c402            17    NULL", "55".repeat(28)),
                format!("1,009,285,404    0x5d07{}e19a         1,029    SubtensorModule", "55".repeat(28)),
                format!("        7    0x0001{}0002             0    Aura", "55".repeat(28)),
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
    assert_eq!(crate::cli::output::footer(3, 12), "\n3 rows in 12 ms\n");
    assert_eq!(crate::cli::output::footer(1, 1_500), "\n1 row in 1.5 s\n");
}

#[tokio::test]
async fn query_output_propagates_partial_write_and_final_flush_failures() {
    use core::sync::atomic::{AtomicUsize, Ordering};
    use std::io::{Error, ErrorKind};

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
            let error = crate::cli::output::render(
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
            let crate::cli::output::OutputError::Write(error) = &error else {
                panic!("{error:?}");
            };
            let arrow::error::ArrowError::IoError(_, error) = error else {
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
    use shukuzo_core::schema::ACCOUNT;
    use shukuzo_sql::status::SS58_FORMAT;
    use sp_core::crypto::{AccountId32, Ss58AddressFormat, Ss58Codec as _};
    use std::collections::HashMap;

    let schema = Arc::new(
        Schema::new(vec![
            Field::new("text", DataType::Utf8, true),
            Field::new("address", DataType::FixedSizeBinary(32), false)
                .with_metadata(HashMap::from([(String::from(ACCOUNT), String::from("true"))])),
        ])
        .with_metadata(HashMap::from([(String::from(SS58_FORMAT), String::from("105"))])),
    );
    let bytes = [11_u8; 32];
    let address =
        AccountId32::new(bytes).to_ss58check_with_version(Ss58AddressFormat::from(105_u16));
    let records = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec![Some(""), Some("NULL"), None])),
            Arc::new(FixedSizeBinaryArray::try_from_iter([bytes; 3].into_iter()).unwrap()),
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
    let errors = [
        super::OutputError::Io(std::io::Error::other("broken pipe")),
        super::OutputError::Join(join),
        super::OutputError::Write(arrow::error::ArrowError::ComputeError(String::from(
            "bad column",
        ))),
        super::OutputError::Create {
            directory: std::path::PathBuf::from("/x"),
            source: std::io::Error::other("denied"),
        },
    ];
    for error in &errors {
        let mut current: &(dyn core::error::Error + 'static) = error;
        while let Some(next) = current.source() {
            let outer = format!("{current}");
            let inner = format!("{next}");
            assert!(!outer.ends_with(&inner), "layer repeated its source: {outer} -> {inner}");
            current = next;
        }
    }
    assert_eq!(shukuzo_core::error::report(&errors[0]), "broken pipe");
    assert_eq!(
        shukuzo_core::error::report(&errors[3]),
        "cannot create output in output directory /x: denied"
    );
}
