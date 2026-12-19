use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::AsArray as _;
use arrow::datatypes::UInt32Type;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::prelude::SessionContext;
use serde_json::json;

use crate::block;
use crate::history::tests::{self, runtimes};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn header_scans_grow_per_batch_and_file() {
    let states =
        vec![
            BTreeMap::from([(sp_storage::well_known_keys::CODE.to_vec(), tests::code(Vec::new()))]);
            160
        ];
    let (_directory, store, headers, mut authority, _document) =
        runtimes::setup_with_blocks_per_file(&states, json!({}), json!({}), 0, 32);
    runtimes::append_remaining(&store, &mut authority, &headers, &states);
    let scanned = 32..=127;
    assert!(*store.unclosed().unwrap().unwrap().start() > *scanned.end());
    let session = tests::session(&store, 64 << 20).await;
    let context = SessionContext::new_with_state(
        SessionStateBuilder::new_from_existing(tests::context(&session).state())
            .with_config(session.state().config().clone().with_batch_size(32))
            .build(),
    );
    let blocks = block::provider(Arc::clone(session.client()), "blocks".into(), scanned).unwrap();
    let _ = context.register_table("blocks", Arc::new(blocks)).unwrap();
    let batches =
        context.sql("SELECT block, hash FROM blocks").await.unwrap().collect().await.unwrap();
    assert_eq!(batches.len(), 3);
    for (index, batch) in batches.iter().enumerate() {
        let first = 32 * (1 + index as u32);
        assert_eq!(
            batch.column(0).as_primitive::<UInt32Type>().values(),
            &(first..first + 32).collect::<Vec<_>>()
        );
    }
}
