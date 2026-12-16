use core::fmt;
use std::collections::BTreeMap;

use datafusion::common::{DataFusionError, Result};
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use parking_lot::Mutex;

use crate::session::control::StatementControl;

/// What one statement may hold. A refusal names the reader with the largest share and the
/// reader that asked.
#[derive(Debug)]
pub(crate) struct Pool {
    limit: usize,
    held: Mutex<Held>,
}

impl Pool {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            limit,
            held: Mutex::new(Held { total: 0, peak: 0, denied: None, readers: Vec::new() }),
        }
    }

    pub(crate) fn peak(&self) -> usize {
        self.held.lock().peak
    }

    pub(crate) fn reset(&self) {
        let mut held = self.held.lock();
        held.peak = 0;
        held.denied = None;
    }
}

impl fmt::Display for Pool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let held = self.held.lock();
        write!(
            f,
            "{}(used: {}, peak: {}, pool_size: {})",
            self.name(),
            held.total,
            held.peak,
            self.limit
        )
    }
}

impl MemoryPool for Pool {
    fn name(&self) -> &str {
        "greedy"
    }

    fn register(&self, consumer: &MemoryConsumer) {
        let mut held = self.held.lock();
        let id = consumer.id();
        let next = held.readers.partition_point(|reader| reader.id < id);
        #[expect(
            clippy::disallowed_methods,
            reason = "partition_point returns an index at most the length"
        )]
        held.readers.insert(next, Share { id, name: String::from(consumer.name()), bytes: 0 });
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        let id = consumer.id();
        self.held.lock().readers.retain(|reader| reader.id != id);
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.held.lock().grow(reservation.consumer(), additional);
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        let mut held = self.held.lock();
        held.share(reservation.consumer()).bytes -= shrink;
        held.total -= shrink;
    }

    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        let mut held = self.held.lock();
        if held.total <= self.limit && additional <= self.limit - held.total {
            held.grow(reservation.consumer(), additional);
            return Ok(());
        }
        let mut readers = BTreeMap::new();
        for reader in &held.readers {
            *readers.entry(step(&reader.name)).or_insert(0) += reader.bytes;
        }
        let (largest, share) = readers
            .into_iter()
            .max_by_key(|&(_, bytes)| bytes)
            .expect("the reader that asked is registered");
        // A sorter can discard the error and try to spill before reporting exhaustion.
        let denial = Denial {
            held: held.total,
            limit: self.limit,
            largest: String::from(largest),
            share,
            reader: String::from(step(reservation.consumer().name())),
            additional,
        };
        let denial = held.denied.insert(denial);
        Err(DataFusionError::ResourcesExhausted(format!(
            "{denial}. Read fewer blocks or fewer columns."
        )))
    }

    fn reserved(&self) -> usize {
        self.held.lock().total
    }

    fn memory_limit(&self) -> MemoryLimit {
        MemoryLimit::Finite(self.limit)
    }
}

/// A concurrent release must not slip between a growth and recording its peak.
#[derive(Debug)]
struct Held {
    total: usize,
    peak: usize,
    denied: Option<Denial>,
    readers: Vec<Share>,
}

impl Held {
    fn share(&mut self, consumer: &MemoryConsumer) -> &mut Share {
        let index = self
            .readers
            .binary_search_by_key(&consumer.id(), |reader| reader.id)
            .expect("each reservation keeps its reader registered");
        self.readers.get_mut(index).expect("the search found this reader")
    }

    fn grow(&mut self, consumer: &MemoryConsumer, additional: usize) {
        self.share(consumer).bytes += additional;
        self.total += additional;
        self.peak = self.peak.max(self.total);
    }
}

#[derive(Debug)]
struct Share {
    id: usize,
    name: String,
    bytes: usize,
}

const _: () = assert!(
    size_of::<Share>() == size_of::<String>() + 2 * size_of::<usize>(),
    "each registration holds only its name, id and byte count"
);

#[derive(Debug)]
struct Denial {
    held: usize,
    limit: usize,
    largest: String,
    share: usize,
    reader: String,
    additional: usize,
}

impl fmt::Display for Denial {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { held, limit, largest, share, reader, additional } = self;
        write!(
            f,
            "the statement held {held} of the {limit} bytes a statement holds, {share} of them in {largest}, when {reader} asked for {additional} more"
        )
    }
}

/// The SQL step behind a partition's reservation. Node readers name their work directly.
fn step(reader: &str) -> &str {
    match reader.split('[').next().expect("a split yields at least one part") {
        "ExternalSorter" | "ExternalSorterMerge" | "SortPreservingMergeExec" => "ORDER BY",
        "TopK" | "PartitionedTopK" | "PartitionedTopKRank" => "ORDER BY with LIMIT",
        "HashJoinInput" | "NestedLoopJoinLoad" | "PiecewiseMergeJoinInput" => "JOIN build side",
        "NestedLoopJoinGlobalRightBitmaps" | "SMJStream" | "SymmetricHashJoinStream" => "JOIN",
        "CrossJoinExec" => "CROSS JOIN build side",
        "AggregateStream"
        | "SingleHashAggregateStream"
        | "OrderedFinalAggregateStream"
        | "OrderedPartialAggregateStream"
        | "PartialHashAggregateStream"
        | "FinalHashAggregateStream"
        | "PartialReduceHashAggregateStream"
        | "GroupedHashAggregateStream" => "aggregation",
        "RecursiveQuery" | "RecursiveQueryHashTable" => "WITH RECURSIVE",
        "RepartitionExec" | "BufferExec" => "buffering rows",
        _ => reader,
    }
}

/// Report the denied request even when the engine tried to spill and replaced the error.
pub(crate) fn refusal(
    error: DataFusionError,
    control: &StatementControl,
    started: std::time::Instant,
) -> DataFusionError {
    if !matches!(error.find_root(), DataFusionError::ResourcesExhausted(_)) {
        return error;
    }
    let Some(pool) = control.pool().downcast_ref::<Pool>() else { return error };
    let held = pool.held.lock();
    let Some(denial) = &held.denied else { return error };
    #[expect(clippy::disallowed_methods, reason = "a refusal reports the statement's elapsed time")]
    let elapsed = started.elapsed().as_millis();
    let blocks = control.blocks_read();
    let bytes = control.bytes_fetched();
    let advice = if denial.reader == "ORDER BY" {
        "Add LIMIT, or select fewer columns."
    } else {
        "Read fewer blocks or fewer columns."
    };
    let refusal = DataFusionError::ResourcesExhausted(format!(
        "{denial}, after {elapsed} ms, {blocks} blocks read and {bytes} bytes fetched. {advice}"
    ));
    let mut cause = &error;
    let mut contexts = Vec::new();
    // Bound: each context or shared join error points to its inner cause.
    loop {
        if let DataFusionError::Context(operation, inner) = cause {
            contexts.push(operation.as_str());
            cause = inner;
        } else if let DataFusionError::Shared(inner) = cause {
            cause = inner;
        } else {
            break;
        }
    }
    // The node wraps its operation around an external cause. Engine advice is for a different pool.
    if !matches!(cause, DataFusionError::External(_)) {
        return refusal;
    }
    contexts.into_iter().rev().fold(refusal, DataFusionError::context)
}

/// The three measurements of a completed statement, in Flight wire order.
///
/// Bytes fetched are spans of the store's closed files asked for by this statement;
/// what memory already held costs none.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Cost {
    pub blocks: u64,
    pub bytes: u64,
    pub peak: usize,
}

impl Cost {
    pub(crate) fn measured(control: &StatementControl) -> Self {
        let pool = control
            .pool()
            .downcast_ref::<Pool>()
            .expect("served statements use the statement pool");
        Self { blocks: control.blocks_read(), bytes: control.bytes_fetched(), peak: pool.peak() }
    }
}

impl fmt::Display for Cost {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { blocks, bytes, peak } = self;
        write!(f, "{blocks} blocks read, {bytes} bytes fetched, {peak} bytes held")
    }
}
