use core::fmt;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::memory_pool::{
    GreedyMemoryPool, MemoryLimit, MemoryPool, MemoryReservation, human_readable_size,
};

/// What one statement may hold. A refusal says it of the statement and of the reader that asked.
#[derive(Debug)]
pub(crate) struct Pool {
    limit: usize,
    held: GreedyMemoryPool,
}

impl Pool {
    pub(crate) fn new(limit: usize) -> Self {
        Self { limit, held: GreedyMemoryPool::new(limit) }
    }
}

impl fmt::Display for Pool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.held, f)
    }
}

impl MemoryPool for Pool {
    fn name(&self) -> &str {
        self.held.name()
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
        Err(DataFusionError::ResourcesExhausted(format!(
            "a statement may hold {limit} and this one holds {held}, {own} of it in {reader}, which asked for {more} more; nothing spills to disk. Bound its blocks, give every key part a value, or select fewer columns",
            limit = human_readable_size(self.limit),
            held = human_readable_size(self.held.reserved()),
            own = human_readable_size(reservation.size()),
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
