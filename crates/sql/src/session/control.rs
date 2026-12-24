//! Statement scope and the statement's panic boundary.

use core::fmt;
use core::ops::RangeInclusive;
use core::sync::atomic::{AtomicU64, Ordering};
use core::task::Poll;
use std::collections::BTreeMap;

use arrow::array::RecordBatch;
use datafusion::common::runtime::JoinSetTracer;
use datafusion::common::{DataFusionError, Result};
use futures::future::BoxFuture;
use futures::{Stream, StreamExt as _};
use parking_lot::Mutex;

/// The three measurements of a completed statement, in Flight wire order.
///
/// Bytes fetched are spans of the store's closed files asked for by this statement;
/// peak bytes are what the statement added to the worker's mapped memory at its highest, when
/// measured.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Cost {
    pub blocks: u64,
    pub bytes: u64,
    pub peak: Option<u64>,
}

impl Cost {
    pub(crate) fn measured(control: &StatementControl) -> Self {
        Self {
            blocks: control.blocks_read(),
            bytes: control.bytes_fetched(),
            peak: shukuzo_allocator::peak_bytes()
                .map(|bytes| u64::try_from(bytes).expect("peak bytes fit in u64")),
        }
    }
}

impl fmt::Display for Cost {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { blocks, bytes, peak } = self;
        match peak {
            Some(peak) => {
                write!(f, "{blocks} blocks read, {bytes} bytes fetched, {peak} bytes held")
            }
            None => write!(f, "{blocks} blocks read, {bytes} bytes fetched, memory unmeasured"),
        }
    }
}

/// Disjoint, non-adjacent inclusive block intervals holding the distinct blocks one statement read.
#[derive(Default)]
pub(crate) struct BlockSet {
    ranges: BTreeMap<u32, u32>,
    count: u64,
}

impl BlockSet {
    pub(crate) fn ranges(&self) -> impl Iterator<Item = RangeInclusive<u32>> + Clone {
        self.ranges.iter().map(|(&first, &last)| first..=last)
    }

    pub(crate) fn insert_range(&mut self, range: RangeInclusive<u32>) {
        if range.is_empty() {
            return;
        }
        let mut start = *range.start();
        let mut end = *range.end();
        #[expect(
            clippy::disallowed_methods,
            reason = "..=start has an unbounded lower bound, so BTreeMap::range cannot panic"
        )]
        let previous = self.ranges.range(..=start).next_back().map(|(&first, &last)| (first, last));
        if let Some((previous_start, previous_end)) = previous {
            if previous_end >= end {
                return;
            }
            if u64::from(previous_end) + 1 >= u64::from(start) {
                start = previous_start;
                self.count -= u64::from(previous_end) - u64::from(previous_start) + 1;
                let _ = self.ranges.remove(&previous_start);
            }
        }
        let limit = end.saturating_add(1);
        // Bound: each pass removes one overlapping or right-adjacent interval from the finite map.
        while let Some((next_start, next_end)) = self.next_overlapping(start, limit) {
            end = end.max(next_end);
            self.count -= u64::from(next_end) - u64::from(next_start) + 1;
            let _ = self.ranges.remove(&next_start);
        }
        self.count += u64::from(end) - u64::from(start) + 1;
        let _ = self.ranges.insert(start, end);
    }

    fn next_overlapping(&self, start: u32, limit: u32) -> Option<(u32, u32)> {
        if start > limit {
            return None;
        }
        #[expect(
            clippy::disallowed_methods,
            reason = "start <= limit is checked on the line above"
        )]
        self.ranges.range(start..=limit).next().map(|(&first, &last)| (first, last))
    }
}

cfg_select! {
    test => { type PointFiles = Mutex<std::collections::BTreeSet<String>>; }
    _ => { type PointFiles = (); }
}

/// One statement's per-request scope: actual read counts.
#[derive(Default)]
pub(crate) struct StatementControl {
    point_files: PointFiles,
    blocks: Mutex<BlockSet>,
    #[expect(
        clippy::disallowed_types,
        reason = "concurrent operators share one statement's total of bytes fetched"
    )]
    bytes_fetched: AtomicU64,
}

impl fmt::Debug for StatementControl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StatementControl")
            .field("blocks_read", &self.blocks_read())
            .field("bytes_fetched", &self.bytes_fetched())
            .finish_non_exhaustive()
    }
}

impl StatementControl {
    pub(crate) fn record_point_file(&self, file: &shukuzo_store::File) {
        cfg_select! {
            test => { let _ = self.point_files.lock().insert(file.name()); }
            _ => { let _ = (&self.point_files, file); }
        }
    }

    /// Records every block in `range` as read by an operator of this statement; duplicates count
    /// once.
    pub(crate) fn record_range(&self, range: RangeInclusive<u32>) {
        if !range.is_empty() {
            self.blocks.lock().insert_range(range);
        }
    }

    /// Records every block yielded by `blocks` as read by an operator of this statement; duplicates
    /// count once across all operators, deliveries and slices.
    pub(crate) fn record_blocks<I: IntoIterator<Item = u32>>(&self, blocks: I) {
        let mut iter = blocks.into_iter();
        let Some(first) = iter.next() else { return };
        let mut set = self.blocks.lock();
        let mut run_start = first;
        let mut run_end = first;
        for block in iter {
            if (run_start..=run_end).contains(&block) {
                continue;
            }
            if u64::from(block) == u64::from(run_end) + 1 {
                run_end = block;
            } else if u64::from(block) + 1 == u64::from(run_start) {
                run_start = block;
            } else {
                set.insert_range(run_start..=run_end);
                run_start = block;
                run_end = block;
            }
        }
        set.insert_range(run_start..=run_end);
    }

    /// Adds `bytes` fetched from closed files by one operator.
    pub(crate) fn add_bytes_fetched(&self, bytes: u64) {
        if bytes != 0 {
            // reason: read counters are pure totals read after stream completion.
            let _ = self.bytes_fetched.fetch_add(bytes, Ordering::Relaxed);
        }
    }

    /// The total distinct blocks whose data this statement actually read.
    pub(crate) fn blocks_read(&self) -> u64 {
        self.blocks.lock().count
    }

    /// The bytes this statement requested from closed files, excluding cache hits.
    pub(crate) fn bytes_fetched(&self) -> u64 {
        // reason: read counters are pure totals synchronized by stream completion.
        self.bytes_fetched.load(Ordering::Relaxed)
    }

    /// Clears recorded read counts between statements served by one reused worker.
    pub(crate) fn reset(&self) {
        let mut blocks = self.blocks.lock();
        blocks.ranges.clear();
        blocks.count = 0;
        drop(blocks);
        // reason: reset runs between statements while no operator holds a reference.
        self.bytes_fetched.store(0, Ordering::Relaxed);
    }
}

/// A panic's payload, and the output `DataFusion`'s tracer erases from each task.
#[expect(
    clippy::disallowed_types,
    reason = "a panic's payload and DataFusion's traced task output are `dyn Any`"
)]
type Erased = Box<dyn core::any::Any + Send>;

/// Runs `work`, a statement's planning or one poll of its results, so that a panic in it ends the
/// statement with an error and not the node. The SDK's panic hook exits the process unless the
/// panicking thread holds an unwind guard (`sp-panic-handler` `lib.rs:152-188`).
#[expect(
    clippy::disallowed_methods,
    reason = "a statement is one request: a panic in its planning or execution ends that statement with an error, not the node"
)]
pub(crate) fn contained<T, F: FnOnce() -> T>(work: F) -> Result<T> {
    let _unwind_guard = sp_panic_handler::AbortGuard::force_unwind();
    std::panic::catch_unwind(core::panic::AssertUnwindSafe(work)).map_err(panicked)
}

/// The statement's error for a panic's `payload`, naming its message when it has one.
fn panicked(payload: Erased) -> DataFusionError {
    let message = match payload.downcast::<String>() {
        Ok(message) => *message,
        Err(payload) => {
            String::from(payload.downcast_ref::<&str>().copied().unwrap_or("a non-text payload"))
        }
    };
    DataFusionError::Execution(format!("the statement panicked: {message}"))
}

/// `rows` with each poll `contained`. A panic drops `rows` and ends the stream after its error.
pub(crate) fn contained_stream<Rows: Stream<Item = Result<RecordBatch>> + Send + 'static>(
    rows: Rows,
) -> impl Stream<Item = Result<RecordBatch>> + Send + 'static {
    let mut rows = Some(Box::pin(rows));
    futures::stream::poll_fn(move |context| {
        let Some(polled) = &mut rows else { return Poll::Ready(None) };
        match contained(|| polled.poll_next_unpin(context)) {
            Ok(next) => next,
            Err(error) => {
                rows = None;
                Poll::Ready(Some(Err(error)))
            }
        }
    })
}

/// Each planning poll is `contained`. A panic drops `work` and answers its error.
pub(crate) async fn contained_future<T, F: Future<Output = Result<T>>>(work: F) -> Result<T> {
    let mut work = core::pin::pin!(work);
    futures::future::poll_fn(|context| match contained(|| work.as_mut().poll(context)) {
        Ok(polled) => polled,
        Err(error) => Poll::Ready(Err(error)),
    })
    .await
}

/// Holds the unwind guard over each poll of a task `DataFusion` spawns. Tokio keeps the task's
/// panic in its join handle, and `DataFusion` raises it again in the statement awaiting the task,
/// inside `contained`.
struct Unwinding;

impl JoinSetTracer for Unwinding {
    fn trace_future(&self, mut fut: BoxFuture<'static, Erased>) -> BoxFuture<'static, Erased> {
        Box::pin(futures::future::poll_fn(move |context| {
            let _unwind_guard = sp_panic_handler::AbortGuard::force_unwind();
            fut.as_mut().poll(context)
        }))
    }

    fn trace_block(
        &self,
        f: Box<dyn FnOnce() -> Erased + Send>,
    ) -> Box<dyn FnOnce() -> Erased + Send> {
        Box::new(move || {
            let _unwind_guard = sp_panic_handler::AbortGuard::force_unwind();
            f()
        })
    }
}

/// Installs the `Unwinding` tracer for tasks `DataFusion` spawns in a worker.
pub(crate) fn install_tracer() {
    // reason: the tracer is set only here, so an earlier call already set this one.
    datafusion::common::runtime::set_join_set_tracer(&Unwinding).unwrap_or(());
}

#[cfg(test)]
mod tests;
