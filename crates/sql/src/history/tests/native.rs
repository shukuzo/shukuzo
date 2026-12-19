use std::collections::BTreeSet;
use std::sync::Arc;

use arrow::array::types::UInt32Type;
use arrow::array::{AsArray as _, RecordBatch};
use datafusion::catalog::TableProvider as _;
use datafusion::common::DataFusionError;
use datafusion::execution::memory_pool::MemoryConsumer;
use datafusion::physical_plan;
use shukuzo_core::merkle::Entry;
use shukuzo_store::file;

use crate::history::{self, tests};

fn values(batches: &[RecordBatch]) -> Vec<u32> {
    batches
        .iter()
        .flat_map(|batch| batch.column(0).as_primitive::<UInt32Type>().values().iter().copied())
        .collect()
}

#[tokio::test]
async fn reader_preserves_pool_and_logical_lease() {
    let rows = 4096;
    let limit = 64 << 20;
    let (_directory, store, _, _document) = tests::store(rows, None);
    let owner = Arc::downgrade(&store);
    let session = tests::session(&store, limit).await;
    let entry = Entry::Main(Entry::of(&[7; 32]).into_owned());
    let captured = store
        .history(
            &session.tables().head,
            &[shukuzo_store::import::Requested {
                entries: BTreeSet::from([entry.clone()]),
                blocks: 4093..=4093,
            }],
            None,
        )
        .unwrap();
    let mut files = Vec::new();
    let _ = captured
        .files(&entry, 4093..=4093, |kind, blocks| {
            files.push((kind.clone(), blocks));
            Ok(())
        })
        .unwrap();
    files.retain(|(kind, blocks)| {
        matches!(kind, file::Storage::Snapshot(_)) && *blocks.start() == 4093
    });
    assert_eq!(files.len(), 1);
    let schema = shukuzo_store::schema::raw("key", "value");
    let block = schema.index_of("block").unwrap();
    // Leave less than one delivery's version slots in the worker.
    let remaining = shukuzo_store::schema::batch_rows(&schema) * size_of::<file::Version<'_>>() / 2;
    let source = history::HistoryTable {
        inputs: vec![history::Input {
            typed: None,
            read: history::Read::Range {
                source: history::Source::Captured(tests::captured(
                    &tests::statement(&session),
                    &entry,
                )),
                kind: files.remove(0).0,
                blocks: 4093..=4093,
            },
        }],
        schema: Arc::clone(&schema),
        selection: None,
        pool: Arc::clone(&session.state().runtime_env().memory_pool),
        ss58: None,
        client: None,
    };
    let native = source.scan(session.state(), Some(&vec![block]), &[], None).await.unwrap();
    let table = tests::snapshot(&session, entry, 4093, schema);
    let context = tests::context(&session);
    let _ = context.register_table("rows", Arc::new(table)).unwrap();
    let current = context.sql("SELECT block FROM rows").await.unwrap();
    let expected = current.clone().collect().await.unwrap();
    let ordinary = physical_plan::collect(Arc::clone(&native), context.task_ctx()).await.unwrap();
    assert_eq!(values(&expected), vec![4093; rows as usize]);
    assert_eq!(values(&ordinary), values(&expected));
    drop(expected);
    drop(ordinary);
    let pool = Arc::clone(&session.state().runtime_env().memory_pool);
    let captured_bytes = pool.reserved();
    assert!(captured_bytes > 0, "the planned history owns its query reservation");
    let other = MemoryConsumer::new("competing query operator").register(&pool);
    other.try_grow(limit - remaining - captured_bytes).unwrap();
    let occupied = pool.reserved();
    let current_error = current.clone().collect().await.unwrap_err();
    assert!(matches!(current_error.find_root(), DataFusionError::ResourcesExhausted(_)));
    let native_error =
        physical_plan::collect(Arc::clone(&native), context.task_ctx()).await.unwrap_err();
    assert!(
        matches!(native_error.find_root(), DataFusionError::ResourcesExhausted(_)),
        "{native_error}"
    );
    assert_eq!(pool.reserved(), occupied);
    drop(other);
    let recovery = physical_plan::collect(Arc::clone(&native), context.task_ctx()).await.unwrap();
    assert_eq!(values(&recovery), vec![4093; rows as usize]);
    assert!(pool.reserved() > captured_bytes);
    drop(recovery);
    assert_eq!(pool.reserved(), captured_bytes);
    drop(source);
    drop(current);
    drop(context);
    drop(session);
    drop(store);
    assert!(owner.upgrade().is_some());
    drop(native);
    assert!(owner.upgrade().is_none());
    assert_eq!(pool.reserved(), 0);
}
