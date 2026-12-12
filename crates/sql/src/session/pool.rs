use core::fmt;
use core::num::NonZeroUsize;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::memory_pool::{
    GreedyMemoryPool, MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
    TrackConsumersPool, human_readable_size,
};

/// What one statement may hold. A refusal says it of the statement, of the reader that holds the
/// largest share, and of the reader that asked.
#[derive(Debug)]
pub(crate) struct Pool {
    limit: usize,
    held: TrackConsumersPool<GreedyMemoryPool>,
}

impl Pool {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            limit,
            held: TrackConsumersPool::new(GreedyMemoryPool::new(limit), NonZeroUsize::MIN),
        }
    }

    /// The reader that holds the most, its consumers counted together, and what they hold.
    fn largest(&self) -> (String, usize) {
        let mut consumers = self.held.metrics();
        consumers.sort_unstable_by(|left, right| left.name.cmp(&right.name));
        let (reader, held) = consumers
            .chunk_by(|left, right| left.name == right.name)
            .map(|reader| (reader, reader.iter().map(|consumer| consumer.reserved).sum::<usize>()))
            .max_by_key(|&(_, held)| held)
            .expect("the reader that asked is registered");
        (reader.first().expect("chunk_by yields nonempty chunks").name.clone(), held)
    }
}

impl fmt::Display for Pool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self.held.inner(), f)
    }
}

impl MemoryPool for Pool {
    fn name(&self) -> &str {
        self.held.inner().name()
    }

    fn register(&self, consumer: &MemoryConsumer) {
        self.held.register(consumer);
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        self.held.unregister(consumer);
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.held.grow(reservation, additional);
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        self.held.shrink(reservation, shrink);
    }

    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        if self.held.try_grow(reservation, additional).is_ok() {
            return Ok(());
        }
        let (largest, share) = self.largest();
        Err(DataFusionError::ResourcesExhausted(format!(
            "a statement may hold {limit} and this one holds {held}, the largest share, {share}, in {largest}; {reader} asked for {more} more; nothing spills to disk. Bound its blocks, give every key part a value, or select fewer columns",
            limit = human_readable_size(self.limit),
            held = human_readable_size(self.held.reserved()),
            share = human_readable_size(share),
            reader = reservation.consumer().name(),
            more = human_readable_size(additional),
        )))
    }

    fn reserved(&self) -> usize {
        self.held.reserved()
    }

    fn memory_limit(&self) -> MemoryLimit {
        MemoryLimit::Finite(self.limit)
    }
}
