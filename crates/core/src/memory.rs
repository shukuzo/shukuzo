//! Byte admission for untrusted work and the allocations it retains.

use core::{error, fmt};
use std::sync::Arc;

use event_listener::Event;
use parking_lot::Mutex;

/// Why a byte reservation failed.
#[derive(Debug)]
pub enum MemoryError {
    /// The allocator refused a reservation.
    Allocation,
    /// Only an account without an external reservation can wait.
    CannotWait,
    /// The budget refused growth.
    Exhausted,
    /// The limit is zero.
    InvalidLimit,
    /// The requested size does not fit in `usize`.
    Overflow,
    /// An external reservation refused growth and supplied the cause.
    Reservation(Box<dyn error::Error + Send + Sync>),
}

impl fmt::Display for MemoryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidLimit => "memory limit must be positive",
            Self::Exhausted => "memory budget exhausted",
            Self::Reservation(_) => "external memory reservation refused growth",
            Self::Overflow => "memory size overflow",
            Self::Allocation => "memory allocation failed",
            Self::CannotWait => "this memory budget cannot wait",
        })
    }
}

impl error::Error for MemoryError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::Reservation(source) => Some(source.as_ref()),
            Self::InvalidLimit
            | Self::Exhausted
            | Self::Overflow
            | Self::Allocation
            | Self::CannotWait => None,
        }
    }
}

type Resize = dyn Fn(usize) -> Result<(), MemoryError> + Send + Sync;
type Record = dyn Fn(usize) + Send + Sync;

enum Backing {
    Admit(Box<Resize>),
    Account { admit: Box<Resize>, record: Box<Record> },
}

impl Backing {
    fn admit(&self, bytes: usize) -> Result<(), MemoryError> {
        match self {
            Self::Admit(callback) | Self::Account { admit: callback, record: _ } => callback(bytes),
        }
    }

    fn record(&self, bytes: usize) {
        match self {
            Self::Admit(callback) => {
                assert!(callback(bytes).is_ok(), "a reservation accepts shrink");
            }
            Self::Account { admit: _, record: callback } => callback(bytes),
        }
    }
}

/// The byte limit of one operation and the memory its results retain.
#[clippy::has_significant_drop]
pub struct Budget {
    limit: usize,
    used: Mutex<usize>,
    backing: Option<Backing>,
    active: Option<Box<dyn Fn() -> bool + Send + Sync>>,
    released: Event,
    /// Charges parked until released bytes admit them.
    waiting: Mutex<usize>,
}

impl Budget {
    /// An independent budget of `limit` bytes.
    pub fn try_new(limit: usize) -> Result<Self, MemoryError> {
        if limit == 0 {
            return Err(MemoryError::InvalidLimit);
        }
        Ok(Self {
            limit,
            used: Mutex::new(0),
            backing: None,
            active: None,
            released: Event::new(),
            waiting: Mutex::new(0),
        })
    }

    /// An independent budget whose external reservation also limits growth.
    ///
    /// The budget owns the callback and runs it under its account lock. It takes the new
    /// absolute byte count and must accept shrink, including rollback to the old count.
    pub fn with_reservation<F: Fn(usize) -> Result<(), MemoryError> + Send + Sync + 'static>(
        limit: usize,
        resize: F,
    ) -> Result<Self, MemoryError> {
        let mut budget = Self::try_new(limit)?;
        budget.backing = Some(Backing::Admit(Box::new(resize)));
        Ok(budget)
    }

    /// An independent budget backed by an external reservation that separates fallible admission
    /// from infallible post-allocation recording.
    ///
    /// Both callbacks run under this budget's account lock with the new absolute byte count.
    /// `admit` decides growth before allocation; `record` updates the backing reservation after an
    /// allocation has already changed size, on shrink and on rollback.
    pub fn with_account<
        A: Fn(usize) -> Result<(), MemoryError> + Send + Sync + 'static,
        R: Fn(usize) + Send + Sync + 'static,
    >(
        limit: usize,
        admit: A,
        record: R,
    ) -> Result<Self, MemoryError> {
        let mut budget = Self::try_new(limit)?;
        budget.backing =
            Some(Backing::Account { admit: Box::new(admit), record: Box::new(record) });
        Ok(budget)
    }

    /// Whether the owner still wants the next pass.
    pub fn active(&self) -> bool {
        self.active.as_ref().is_none_or(|active| active())
    }

    /// The byte limit, before any other applicable reservation.
    pub const fn limit(&self) -> usize {
        self.limit
    }

    /// The remaining capacity within this budget, or zero while recorded memory exceeds the limit.
    /// The backing hook may impose another limit when bytes are charged.
    pub fn remaining(&self) -> usize {
        self.limit.saturating_sub(*self.used.lock())
    }

    /// The charges parked on this account until released bytes admit them.
    pub fn waiting(&self) -> usize {
        *self.waiting.lock()
    }

    /// Admits bytes before allocating. The charge releases them when it drops.
    pub fn charge(self: &Arc<Self>, bytes: usize) -> Result<Charge, MemoryError> {
        self.reserve(bytes)?;
        Ok(Charge { budget: Some(Arc::clone(self)), bytes })
    }

    /// Admits bytes on a plain budget, waiting for releases when the budget is full.
    /// A request larger than the limit is refused. Dropping the future cancels the wait.
    pub async fn charge_wait(self: &Arc<Self>, bytes: usize) -> Result<Charge, MemoryError> {
        self.reserve_wait(bytes).await?;
        Ok(Charge { budget: Some(Arc::clone(self)), bytes })
    }

    /// Spends bytes for the lifetime of this budget. A plain owned budget needs no lock
    /// or allocation.
    pub fn spend(&mut self, bytes: usize) -> Result<(), MemoryError> {
        let used = self.used.get_mut();
        *used = Self::next(self.limit, self.backing.as_ref(), *used, bytes)?;
        Ok(())
    }

    /// Stops work between bounded passes when its owner has gone away.
    pub fn while_active<F: Fn() -> bool + Send + Sync + 'static>(mut self, active: F) -> Self {
        self.active = Some(Box::new(active));
        self
    }

    fn watch_wait(&self) -> Waiting<'_> {
        *self.waiting.lock() += 1;
        Waiting(&self.waiting)
    }

    fn reserve(&self, bytes: usize) -> Result<(), MemoryError> {
        let mut used = self.used.lock();
        *used = Self::next(self.limit, self.backing.as_ref(), *used, bytes)?;
        Ok(())
    }

    fn next(
        limit: usize,
        backing: Option<&Backing>,
        used: usize,
        bytes: usize,
    ) -> Result<usize, MemoryError> {
        let next = used.checked_add(bytes).ok_or(MemoryError::Overflow)?;
        if let Some(backing) = backing {
            backing.admit(next)?;
        }
        if next > limit {
            if let Some(backing) = backing {
                backing.record(used);
            }
            return Err(MemoryError::Exhausted);
        }
        Ok(next)
    }

    fn record(&self, old: usize, new: usize) {
        if old == new {
            return;
        }
        let mut used = self.used.lock();
        let next = if new > old {
            used.checked_add(new - old).expect("recorded memory fits in usize")
        } else {
            used.checked_sub(old - new).expect("the charge owns the released bytes")
        };
        *used = next;
        if let Some(backing) = &self.backing {
            backing.record(next);
        }
        drop(used);
        if new < old {
            self.released.notify_relaxed(usize::MAX);
        }
    }

    fn release(&self, bytes: usize) {
        if bytes > 0 {
            let mut used = self.used.lock();
            *used = used.checked_sub(bytes).expect("the charge owns the released bytes");
            if let Some(backing) = &self.backing {
                backing.record(*used);
            }
            drop(used);
            // The waiter's second lock check follows registration; waking after unlock lets
            // the waker inspect this account synchronously.
            self.released.notify_relaxed(usize::MAX);
        }
    }

    async fn reserve_wait(&self, bytes: usize) -> Result<(), MemoryError> {
        if self.backing.is_some() {
            return Err(MemoryError::CannotWait);
        }
        if bytes > self.limit {
            return self.reserve(bytes);
        }
        if self.reserve(bytes).is_ok() {
            return Ok(());
        }
        let _waiting_guard = self.watch_wait();
        // Bound: stop when the reservation fits, otherwise consume one release notification.
        loop {
            // Register before retrying so a concurrent release cannot be missed.
            let released = self.released.listen();
            if self.reserve(bytes).is_ok() {
                return Ok(());
            }
            released.await;
        }
    }
}

/// One charge parked on an account, counted until it is admitted or dropped.
#[clippy::has_significant_drop]
struct Waiting<'counter>(&'counter Mutex<usize>);

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        *self.0.lock() -= 1;
    }
}

impl fmt::Debug for Budget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Budget").field("limit", &self.limit).finish_non_exhaustive()
    }
}

impl Drop for Budget {
    fn drop(&mut self) {
        let spent = *self.used.get_mut();
        if spent > 0
            && let Some(backing) = &self.backing
        {
            backing.record(0);
        }
    }
}

/// A live allocation's share of a budget. A default charge records local memory
/// for an allocation owner that also has budgeted users.
#[derive(Default)]
#[clippy::has_significant_drop]
pub struct Charge {
    budget: Option<Arc<Budget>>,
    bytes: usize,
}

impl Charge {
    /// The budget whose bytes this charge holds, if it has one.
    pub const fn budget(&self) -> Option<&Arc<Budget>> {
        self.budget.as_ref()
    }

    /// Whether the owner still wants the next pass.
    pub fn active(&self) -> bool {
        self.budget.as_ref().is_none_or(|budget| budget.active())
    }

    /// The bytes held by this charge.
    pub const fn bytes(&self) -> usize {
        self.bytes
    }

    /// Transfers bytes from this charge to another owner of the same budget.
    ///
    /// # Panics
    ///
    /// Panics if `bytes` exceeds this charge.
    pub fn split(&mut self, bytes: usize) -> Self {
        self.bytes = self.bytes.checked_sub(bytes).expect("the charge owns the split bytes");
        Self { budget: self.budget.clone(), bytes }
    }

    /// Transfers another owner's reservation on the same budget into this charge.
    ///
    /// # Panics
    ///
    /// Panics if the charges have different budgets or their combined bytes overflow.
    pub fn absorb(&mut self, mut other: Self) {
        let same = match (self.budget(), other.budget()) {
            (Some(left), Some(right)) => Arc::ptr_eq(left, right),
            (None, None) => true,
            (Some(_), None) | (None, Some(_)) => false,
        };
        assert!(same, "the charges belong to the same budget");
        self.bytes = self.bytes.checked_add(other.bytes).expect("combined charge fits in usize");
        other.bytes = 0;
    }

    /// Charges `bytes` more before allocation. On refusal this charge is unchanged.
    pub fn grow(&mut self, bytes: usize) -> Result<(), MemoryError> {
        if bytes == 0 {
            return Ok(());
        }
        let grown = self.bytes.checked_add(bytes).ok_or(MemoryError::Overflow)?;
        if let Some(budget) = &self.budget {
            budget.reserve(bytes)?;
        }
        self.bytes = grown;
        Ok(())
    }

    /// Charges more bytes, waiting for room on a plain root if necessary. Cancelling
    /// the wait preserves the existing charge. Growth beyond the entire limit is refused.
    pub async fn grow_wait(&mut self, bytes: usize) -> Result<(), MemoryError> {
        let grown = self.bytes.checked_add(bytes).ok_or(MemoryError::Overflow)?;
        if let Some(budget) = &self.budget {
            if grown > budget.limit {
                return budget.reserve(bytes);
            }
            budget.reserve_wait(bytes).await?;
        }
        self.bytes = grown;
        Ok(())
    }

    /// Records the bytes this charge now holds after an allocation already changed size.
    pub fn record(&mut self, bytes: usize) {
        let old = self.bytes;
        if let Some(budget) = &self.budget {
            budget.record(old, bytes);
        }
        self.bytes = bytes;
    }

    /// Reserves room for `additional` items. Refusal by the budget or the allocator
    /// leaves the charge and vector as they were.
    pub fn reserve<T>(&mut self, items: &mut Vec<T>, additional: usize) -> Result<(), MemoryError> {
        let wanted = items.len().checked_add(additional).ok_or(MemoryError::Overflow)?;
        let slots = wanted.saturating_sub(items.capacity());
        let bytes = slots.checked_mul(size_of::<T>()).ok_or(MemoryError::Overflow)?;
        self.grow(bytes)?;
        if items.try_reserve_exact(additional).is_err() {
            self.shrink(bytes);
            return Err(MemoryError::Allocation);
        }
        Ok(())
    }

    /// Adjusts the bytes held to the new absolute size, leaving them intact on refusal.
    pub fn resize(&mut self, bytes: usize) -> Result<(), MemoryError> {
        if bytes > self.bytes {
            return self.grow(bytes - self.bytes);
        }
        self.shrink(self.bytes - bytes);
        Ok(())
    }

    /// Releases bytes from this charge.
    ///
    /// # Panics
    ///
    /// Panics if `bytes` exceeds this charge.
    pub fn shrink(&mut self, bytes: usize) {
        self.bytes = self.bytes.checked_sub(bytes).expect("the charge owns the released bytes");
        if let Some(budget) = &self.budget {
            budget.release(bytes);
        }
    }
}

impl fmt::Debug for Charge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Charge").field("bytes", &self.bytes).finish_non_exhaustive()
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        if let Some(budget) = &self.budget {
            budget.release(self.bytes);
        }
    }
}

#[cfg(test)]
mod tests;
