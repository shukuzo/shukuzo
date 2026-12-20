//! Independently retained Arrow output.

use std::sync::Arc;

use arrow::array::{Array as _, ArrayRef, RecordBatch};
use arrow_buffer::{MemoryPool, MemoryReservation};
use parking_lot::Mutex;
use shukuzo_core::memory::Charge;

use crate::StoreError;

/// Charges every allocation of `batch` to `grant` until the last buffer that shares it drops, so
/// a slice, projected child or single buffer that outlives the batch keeps its charge.
pub fn owned(batch: RecordBatch, grant: Charge) -> Result<RecordBatch, StoreError> {
    claimed(batch.get_array_memory_size(), grant, |pot| batch.claim(pot))?;
    Ok(batch)
}

/// Charges every allocation of `value` to `grant`, as [`owned`] does for a batch.
pub fn array(value: &ArrayRef, grant: Charge) -> Result<ArrayRef, StoreError> {
    claimed(value.get_array_memory_size(), grant, |pot| value.claim(pot))?;
    Ok(Arc::clone(value))
}

/// Admits `bytes`, the result's memory size, then lets `claim` give each allocation its share.
///
/// Arrow's memory size adds every buffer's capacity, the null buffers' and the children's, which
/// are the allocations a claim reserves at their capacities, so no share outgrows the pot; a
/// buffer two arrays share is admitted for each and keeps one share. The pot's rest is released
/// when the claim ends.
fn claimed<F: FnOnce(&dyn MemoryPool)>(
    bytes: usize,
    mut grant: Charge,
    claim: F,
) -> Result<(), StoreError> {
    grant.resize(bytes)?;
    claim(&Pot(Mutex::new(grant)));
    Ok(())
}

/// The admitted bytes a claim splits into shares.
#[derive(Debug)]
struct Pot(Mutex<Charge>);

/// One allocation's share of an admitted result.
#[derive(Debug)]
struct Share(Charge);

impl MemoryPool for Pot {
    fn reserve(&self, size: usize) -> Box<dyn MemoryReservation> {
        Box::new(Share(self.0.lock().split(size)))
    }

    fn available(&self) -> isize {
        isize::try_from(self.0.lock().bytes()).unwrap_or(isize::MAX)
    }

    fn used(&self) -> usize {
        0
    }

    fn capacity(&self) -> usize {
        self.0.lock().bytes()
    }
}

impl MemoryReservation for Share {
    fn size(&self) -> usize {
        self.0.bytes()
    }

    fn resize(&mut self, new_size: usize) {
        self.0.record(new_size);
    }
}

#[cfg(test)]
mod tests;
