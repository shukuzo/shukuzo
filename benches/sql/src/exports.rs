//! Exports every row of `System.Account`, the largest map the committed slice of recorded Finney
//! blocks declares, from a store built from that slice, to Parquet, JSON and CSV, as
//! `shukuzo query --output` writes a file, into a sink. The answer is read once, before the counts.

use std::sync::Arc;

use arrow::record_batch::{RecordBatch, RecordBatchWriter as _};
use shukuzo_sql::export::{Format, Writer};

use crate::{query, recorded};

const SQL: &str = r#"SELECT key_0, value FROM "System"."Account""#;

pub(crate) fn run() {
    let (_built, head, owner) = recorded::whole();
    let (schema, batches) = query::batches(&owner, &head, SQL);
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), recorded::ACCOUNTS);
    for (name, format) in
        [("Parquet", Format::Parquet), ("JSON", Format::Json), ("CSV", Format::Csv)]
    {
        shukuzo_test_utils::bench::bench(
            &format!("export {} System.Account rows to {name}", recorded::ACCOUNTS),
            5,
            || {
                let mut writer =
                    Writer::try_new(std::io::sink(), Arc::clone(&schema), format).unwrap();
                for batch in &batches {
                    writer.write(batch).unwrap();
                }
                writer.close().unwrap();
            },
        );
    }
}
