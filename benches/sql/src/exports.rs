//! Exports every row of `System.Account`, the largest map the committed slice of recorded Finney
//! blocks declares, from a store built from that slice, to Parquet, JSON and CSV, as
//! `shukuzo query --output` writes a file, into a sink; beside the same answer read and not
//! written, so the writer's share is the difference. Each answer starts a session at the head
//! from the one owner of its declarations, plans the statement and reads every batch.
use std::sync::Arc;

use arrow::record_batch::RecordBatchWriter as _;
use shukuzo_sql::export::{Format, Writer};
use shukuzo_sql::session::Head;

use crate::{query, slice};

/// The slice's file width: closed ranges and an open range above them.
const BLOCKS_PER_FILE: u32 = 32;
const SQL: &str = r#"SELECT key_0, hashed, value FROM "System"."Account""#;

pub(crate) fn run() {
    let built = slice::build(BLOCKS_PER_FILE);
    let store = built.store;
    let head = store.finalized(None).unwrap().unwrap();
    // reason: a session's stream runs the partitions DataFusion spawns on the runtime's worker
    // while the calling thread reads its batches, so the runtime keeps one worker of its own.
    let runtime = query::runtime();
    // reason: the node holds one owner of the head's declarations for every statement it serves.
    let owner = Head::new(Arc::clone(&store));
    let export = |format: Option<Format>| {
        let reader = query::plan(&runtime, &owner, &head, SQL);
        let _entered = runtime.enter();
        let mut writer =
            format.map(|format| Writer::new(std::io::sink(), reader.schema(), format).unwrap());
        let mut rows = 0;
        for batch in reader {
            let batch = batch.unwrap();
            rows += batch.num_rows();
            if let Some(writer) = &mut writer {
                writer.write(&batch).unwrap();
            }
        }
        if let Some(writer) = writer {
            writer.close().unwrap();
        }
        assert_eq!(rows, crate::ACCOUNTS);
    };
    shukuzo_test_utils::bench::bench(
        &format!("answer {ACCOUNTS} System.Account rows", ACCOUNTS = crate::ACCOUNTS),
        5,
        || export(None),
    );
    for (name, format) in
        [("Parquet", Format::Parquet), ("JSON", Format::Json), ("CSV", Format::Csv)]
    {
        shukuzo_test_utils::bench::bench(
            &format!("export {ACCOUNTS} System.Account rows to {name}", ACCOUNTS = crate::ACCOUNTS),
            5,
            || {
                export(Some(format));
            },
        );
    }
}
