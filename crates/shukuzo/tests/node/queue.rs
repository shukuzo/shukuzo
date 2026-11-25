//! Blocks imported through an SDK import queue, as the SDK's sync imports them.

use crate::node::Mortal as _;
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
    import_while(tasks, queue, origin, blocks, core::future::ready(())).await
}

/// Keeps the queue's import interval open until `hold` completes.
pub(crate) async fn import_while(
    tasks: &mut TaskManager,
    queue: &mut BasicQueue<Block>,
    origin: BlockOrigin,
    blocks: Vec<IncomingBlock<Block>>,
    hold: impl Future<Output = ()>,
) -> Processed {
    let count = blocks.len();
    queue.service_ref().import_blocks(origin, blocks);
    let results = Results::default();
    shukuzo_test_utils::wait::value(
        &format!("the queue has processed {count} blocks"),
        shukuzo_test_utils::process::PROGRESS,
        || format!("{} of {count} blocks processed", results.0.lock().len()),
        async { format!("the import queue's worker ended: {}", tasks.died().await) },
        async {
            futures::join!(
                futures::future::poll_fn(|context| {
                    queue.poll_actions(context, &results);
                    if results.0.lock().len() == count { Poll::Ready(()) } else { Poll::Pending }
                }),
                hold,
            )
        },
    )
    .await;
    results.0.into_inner()
}
