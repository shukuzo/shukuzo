//! Blocks imported through an SDK import queue, as the SDK's sync imports them.

use core::task::Poll;

use sc_consensus::{
    BasicQueue, BlockImportError, BlockImportStatus, ImportQueue as _, IncomingBlock, Link,
};
use sc_service::TaskManager;
use shukuzo_test_support::spec::Block;
use sp_consensus::BlockOrigin;
use sp_core::H256;

pub(crate) type Processed = Vec<(Result<BlockImportStatus<u32>, BlockImportError>, H256)>;

#[derive(Default)]
struct Results(parking_lot::Mutex<Processed>);

impl Link<Block> for Results {
    fn blocks_processed(&self, _: usize, _: usize, results: Processed) {
        self.0.lock().extend(results);
    }
}

/// Imports `blocks` through `queue` and returns each block's result once the queue has processed
/// all of them, as the SDK's sync does through its `Link`. `tasks` owns the queue's worker, an
/// essential task: its end fails the wait, as the queue reports no closed worker.
pub(crate) async fn import(
    tasks: &mut TaskManager,
    queue: &mut BasicQueue<Block>,
    origin: BlockOrigin,
    blocks: Vec<IncomingBlock<Block>>,
) -> Processed {
    let count = blocks.len();
    queue.service_ref().import_blocks(origin, blocks);
    let results = Results::default();
    shukuzo_test_utils::wait::value(
        &format!("the queue has processed {count} blocks"),
        shukuzo_test_utils::process::PROGRESS,
        || format!("{} of {count} blocks processed", results.0.lock().len()),
        async {
            format!("the import queue's worker ended: {}", crate::node::essential(tasks).await)
        },
        futures::future::poll_fn(|context| {
            queue.poll_actions(context, &results);
            if results.0.lock().len() == count { Poll::Ready(()) } else { Poll::Pending }
        }),
    )
    .await;
    results.0.into_inner()
}
