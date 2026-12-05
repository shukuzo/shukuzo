use crate::StoreError;
use arrow::array::{Array as _, ArrayRef, RecordBatch};
use arrow_buffer::{MemoryPool, MemoryReservation};
use core::fmt;
use parking_lot::Mutex;
use shukuzo_core::memory::Charge;
use std::sync::Arc;

/// Memory admitted for a finished result, from which each of its allocations takes its share.
pub trait Grant: fmt::Debug + Send + Sync + Sized + 'static {
    /// Holds `bytes` in all, refused with the grant unchanged.
    fn admit(&mut self, bytes: usize) -> Result<(), StoreError>;
    /// Moves `bytes` of this grant to a new owner.
    fn take(&mut self, bytes: usize) -> Self;
    /// The bytes held.
    fn held(&self) -> usize;
    /// Holds `bytes` where the admission allows it, and keeps its size where it does not.
    fn settle(&mut self, bytes: usize);
}

impl Grant for Charge {
    fn admit(&mut self, bytes: usize) -> Result<(), StoreError> {
        Ok(self.resize(bytes)?)
    }

    fn take(&mut self, bytes: usize) -> Self {
        self.split(bytes)
    }

    fn held(&self) -> usize {
        self.bytes()
    }

    fn settle(&mut self, bytes: usize) {
        if self.resize(bytes).is_err() {
            // A refused growth keeps the bytes this result was charged for.
        }
    }
}

/// Charges every allocation of `batch` to `grant` until the last buffer that shares it drops, so
/// a slice, projected child or single buffer that outlives the batch keeps its charge.
pub fn owned<G: Grant>(batch: RecordBatch, grant: G) -> Result<RecordBatch, StoreError> {
    claimed(batch.get_array_memory_size(), grant, |pot| batch.claim(pot))?;
    Ok(batch)
}

/// Charges every allocation of `value` to `grant`, as [`owned`] does for a batch.
pub fn array<G: Grant>(value: &ArrayRef, grant: G) -> Result<ArrayRef, StoreError> {
    claimed(value.get_array_memory_size(), grant, |pot| value.claim(pot))?;
    Ok(Arc::clone(value))
}

/// Charges a store decoder's finished batch, where its charge has a budget.
pub(crate) fn export(batch: RecordBatch, charge: Charge) -> Result<RecordBatch, StoreError> {
    if charge.budget().is_none() {
        return Ok(batch);
    }
    owned(batch, charge)
}

/// Admits `bytes`, the result's memory size, then lets `claim` give each allocation its share.
///
/// Arrow's memory size adds every buffer's capacity, the null buffers' and the children's, which
/// are the allocations a claim reserves at their capacities, so no share outgrows the pot; a
/// buffer two arrays share is admitted for each and keeps one share. The pot's rest is released
/// when the claim ends.
fn claimed<G: Grant>(
    bytes: usize,
    mut grant: G,
    claim: impl FnOnce(&dyn MemoryPool),
) -> Result<(), StoreError> {
    grant.admit(bytes)?;
    claim(&Pot(Mutex::new(grant)));
    Ok(())
}

/// The admitted bytes a claim splits into shares.
#[derive(Debug)]
struct Pot<G>(Mutex<G>);

/// One allocation's share of an admitted result.
#[derive(Debug)]
struct Share<G>(G);

impl<G: Grant> MemoryPool for Pot<G> {
    fn reserve(&self, size: usize) -> Box<dyn MemoryReservation> {
        Box::new(Share(self.0.lock().take(size)))
    }

    fn available(&self) -> isize {
        isize::try_from(self.0.lock().held()).unwrap_or(isize::MAX)
    }

    fn used(&self) -> usize {
        0
    }

    fn capacity(&self) -> usize {
        self.0.lock().held()
    }
}

impl<G: Grant> MemoryReservation for Share<G> {
    fn size(&self) -> usize {
        self.0.held()
    }

    fn resize(&mut self, new_size: usize) {
        self.0.settle(new_size);
    }
}

#[cfg(test)]
mod tests;
