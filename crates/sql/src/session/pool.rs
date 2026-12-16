use core::fmt;
use core::sync::atomic::{AtomicUsize, Ordering};
use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::common::{DataFusionError, Result};
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use either::Either;
use parking_lot::Mutex;

use crate::session::control::StatementControl;

/// Resident bytes outside the pool per open Flight statement.
pub(crate) const SESSION_BYTES: usize = 56 << 10;

/// Query memory shared by every Flight statement on the server.
#[derive(Debug)]
pub(crate) struct Account {
    limit: usize,
    #[expect(clippy::disallowed_types, reason = "all statements draw from one byte count")]
    held: AtomicUsize,
}

impl Account {
    pub(crate) const fn new(limit: usize) -> Self {
        #[expect(clippy::disallowed_types, reason = "the count the held field declares")]
        let held = AtomicUsize::new(0);
        Self { limit, held }
    }

    pub(crate) fn statement(self: &Arc<Self>) -> Result<Charge> {
        if let Some(text) = self.take(SESSION_BYTES, 0, "This statement holds") {
            return Err(DataFusionError::ResourcesExhausted(text));
        }
        #[expect(clippy::disallowed_types, reason = "the count the output field declares")]
        let output = AtomicUsize::new(0);
        Ok(Charge(Arc::new(Statement { account: Arc::clone(self), output })))
    }

    /// Takes the bytes or returns the refusal at the count that failed.
    fn take(&self, additional: usize, held: usize, subject: &str) -> Option<String> {
        let limit = self.limit;
        // reason: this count publishes no other memory.
        let used = self
            .held
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                used.checked_add(additional).filter(|&total| total <= limit)
            })
            .err()?;
        // DataFusion can record a completed allocation even when the account is full.
        let free = limit.saturating_sub(used);
        Some(format!(
            "Query memory on this node is {limit} bytes, of which {free} are free. {subject} {held} bytes and asked for {additional} more."
        ))
    }

    fn release(&self, bytes: usize) {
        // reason: only the number of bytes is shared.
        let _ = self.held.fetch_sub(bytes, Ordering::Relaxed);
    }
}

#[derive(Debug)]
struct Statement {
    account: Arc<Account>,
    #[expect(clippy::disallowed_types, reason = "the encoder writes the bytes the pool reads")]
    output: AtomicUsize,
}

impl Statement {
    fn output(&self) -> usize {
        // reason: the count alone contributes to the statement limit.
        self.output.load(Ordering::Relaxed)
    }
}

/// The response owns this charge even after the session returns to idle.
#[clippy::has_significant_drop]
pub(crate) struct Charge(Arc<Statement>);

impl Charge {
    pub(crate) fn bind(&self, control: &StatementControl) {
        let pool = control.pool().downcast_ref::<Pool>().expect("Flight uses the statement pool");
        pool.held.lock().statement = Some(Arc::clone(&self.0));
    }

    pub(crate) fn encode(&self, bytes: usize, bound: usize) -> Result<()> {
        let output = self.0.output();
        let additional = bytes.min(bound - output);
        if additional == 0 {
            return Ok(());
        }
        if let Some(text) = self.0.account.take(
            additional,
            SESSION_BYTES + output,
            "This statement's session and encoded answer hold",
        ) {
            return Err(DataFusionError::ResourcesExhausted(text));
        }
        // reason: the one encoder publishes only the byte count to the pool.
        self.0.output.store(output + additional, Ordering::Relaxed);
        Ok(())
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        self.0.account.release(SESSION_BYTES + self.0.output());
    }
}

/// What one statement may hold. A refusal names the reader with the largest share and the
/// reader that asked.
#[derive(Debug)]
pub(crate) struct Pool {
    limit: usize,
    held: Mutex<Held>,
}

impl Pool {
    pub(crate) fn new(limit: usize) -> Self {
        Self { limit, held: Mutex::new(Held::default()) }
    }

    pub(crate) fn peak(&self) -> usize {
        self.held.lock().peak
    }

    pub(crate) fn reset(&self) {
        let mut held = self.held.lock();
        held.statement = None;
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
        let mut held = self.held.lock();
        if let Some(statement) = &held.statement {
            // reason: only the count is shared when DataFusion records an allocation.
            let _ = statement.account.held.fetch_add(additional, Ordering::Relaxed);
        }
        held.grow(reservation.consumer(), additional);
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        let mut held = self.held.lock();
        held.share(reservation.consumer()).bytes -= shrink;
        held.total -= shrink;
        if let Some(statement) = &held.statement {
            statement.account.release(shrink);
        }
    }

    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        let mut held = self.held.lock();
        let output = held.statement.as_deref().map(Statement::output).unwrap_or(0);
        let used = held.total + output;
        if used <= self.limit && additional <= self.limit - used {
            if let Some(statement) = &held.statement
                && let Some(text) =
                    statement.account.take(additional, SESSION_BYTES + used, "This statement holds")
            {
                held.denied = Some(Either::Right(text.clone()));
                return Err(DataFusionError::ResourcesExhausted(text));
            }
            held.grow(reservation.consumer(), additional);
            return Ok(());
        }
        let mut readers = BTreeMap::new();
        for reader in &held.readers {
            *readers.entry(step(&reader.name)).or_insert(0) += reader.bytes;
        }
        if output > 0 {
            let _ = readers.insert("encoded answer", output);
        }
        let (largest, share) = readers
            .into_iter()
            .max_by_key(|&(_, bytes)| bytes)
            .expect("the reader that asked is registered");
        // A sorter can discard the error and try to spill before reporting exhaustion.
        let denial = Denial {
            held: used,
            limit: self.limit,
            largest: String::from(largest),
            share,
            reader: String::from(step(reservation.consumer().name())),
            additional,
        };
        let denial = held.denied.insert(Either::Left(denial));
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
#[derive(Debug, Default)]
struct Held {
    statement: Option<Arc<Statement>>,
    total: usize,
    peak: usize,
    denied: Option<Either<Denial, String>>,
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
    let denial = match &held.denied {
        Some(Either::Left(denial)) => denial,
        Some(Either::Right(text)) => return DataFusionError::ResourcesExhausted(text.clone()),
        None => return error,
    };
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

#[cfg(test)]
mod tests {
    use super::*;

    impl Account {
        pub(crate) fn held(&self) -> usize {
            // reason: the test observes only the byte count.
            self.held.load(Ordering::Relaxed)
        }
    }
}
