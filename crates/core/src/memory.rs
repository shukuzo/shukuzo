//! Byte admission for untrusted work and the allocations it retains.

use core::{error, fmt};
use std::sync::Arc;

use event_listener::Event;
use parking_lot::Mutex;

/// Why a byte reservation failed.
#[derive(Debug)]
pub enum MemoryError {
    /// The limit is zero.
    InvalidLimit,
    /// The budget refused growth.
    Exhausted,
    /// An external reservation refused growth and supplied the cause.
    Reservation(Box<dyn error::Error + Send + Sync>),
    /// The requested size does not fit in `usize`.
    Overflow,
    /// The allocator refused a reservation.
    Allocation,
    /// Only an account without a parent or an external reservation can wait.
    CannotWait,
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

#[cfg(feature = "testing")]
type Waiters = Mutex<usize>;
#[cfg(not(feature = "testing"))]
struct Waiters;
#[cfg(feature = "testing")]
type WaitGuard<'counter> = Waiting<'counter>;
#[cfg(not(feature = "testing"))]
type WaitGuard<'counter> = core::marker::PhantomData<&'counter ()>;

const fn waiters() -> Waiters {
    cfg_select! {
        feature = "testing" => Mutex::new(0),
        _ => Waiters,
    }
}

/// The byte limit of one operation and the memory its results retain.
#[clippy::has_significant_drop]
pub struct Budget {
    limit: usize,
    used: Mutex<usize>,
    parent: Option<Arc<Self>>,
    resize: Option<Box<Resize>>,
    released: Event,
    waiting: Waiters,
}

impl Budget {
    /// An independent budget of `limit` bytes.
    pub fn new(limit: usize) -> Result<Self, MemoryError> {
        if limit == 0 {
            return Err(MemoryError::InvalidLimit);
        }
        Ok(Self {
            limit,
            used: Mutex::new(0),
            parent: None,
            resize: None,
            released: Event::new(),
            waiting: waiters(),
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
        let mut budget = Self::new(limit)?;
        budget.resize = Some(Box::new(resize));
        Ok(budget)
    }

    /// A child that reserves first in its external pool, then in this parent.
    /// The callback follows the same contract as in [`Self::with_reservation`].
    pub fn child_with_reservation<
        F: Fn(usize) -> Result<(), MemoryError> + Send + Sync + 'static,
    >(
        self: &Arc<Self>,
        resize: F,
    ) -> Arc<Self> {
        Arc::new(Self {
            limit: self.limit,
            used: Mutex::new(0),
            parent: Some(Arc::clone(self)),
            resize: Some(Box::new(resize)),
            released: Event::new(),
            waiting: waiters(),
        })
    }

    /// The byte limit, before any other applicable reservation.
    pub const fn limit(&self) -> usize {
        self.limit
    }

    /// Spends bytes for the lifetime of this budget. A plain owned budget needs no lock
    /// or allocation.
    pub fn spend(&mut self, bytes: usize) -> Result<(), MemoryError> {
        let used = self.used.get_mut();
        *used =
            Self::next(self.limit, self.parent.as_deref(), self.resize.as_deref(), *used, bytes)?;
        Ok(())
    }

    /// The remaining capacity within this budget and its parents. The resize hook may
    /// impose another limit when bytes are charged.
    pub fn remaining(&mut self) -> usize {
        let mut remaining = self.limit - *self.used.get_mut();
        let mut parent = self.parent.as_deref();
        while let Some(account) = parent {
            remaining = remaining.min(account.limit - *account.used.lock());
            parent = account.parent.as_deref();
        }
        remaining
    }

    /// Unspent bytes in this account and its parents, for ownership tests.
    #[cfg(feature = "testing")]
    pub fn remaining_shared(&self) -> usize {
        let remaining = self.limit - *self.used.lock();
        match &self.parent {
            Some(parent) => remaining.min(parent.remaining_shared()),
            None => remaining,
        }
    }

    /// Admission listeners registered on the root, for wait and cancellation tests.
    #[cfg(feature = "testing")]
    pub fn waiting(&self) -> usize {
        *self.waiting.lock()
    }

    fn watch_wait(&self) -> WaitGuard<'_> {
        cfg_select! {
            feature = "testing" => {
                *self.waiting.lock() += 1;
                Waiting(&self.waiting)
            }
            _ => {
                let _ = &self.waiting;
                core::marker::PhantomData
            }
        }
    }

    /// Admits bytes before allocating. The charge releases them when it drops.
    pub fn charge(self: &Arc<Self>, bytes: usize) -> Result<Charge, MemoryError> {
        self.reserve(bytes)?;
        Ok(Charge { budget: Some(Arc::clone(self)), bytes })
    }

    fn reserve(&self, bytes: usize) -> Result<(), MemoryError> {
        let mut used = self.used.lock();
        *used =
            Self::next(self.limit, self.parent.as_deref(), self.resize.as_deref(), *used, bytes)?;
        Ok(())
    }

    fn next(
        limit: usize,
        parent: Option<&Self>,
        resize: Option<&Resize>,
        used: usize,
        bytes: usize,
    ) -> Result<usize, MemoryError> {
        let next = used.checked_add(bytes).ok_or(MemoryError::Overflow)?;
        if let Some(resize) = resize {
            resize(next)?;
        }
        let admitted = if next > limit {
            Err(MemoryError::Exhausted)
        } else if let Some(parent) = parent {
            parent.reserve(bytes)
        } else {
            Ok(())
        };
        if let Err(error) = admitted {
            if let Some(resize) = resize {
                assert!(resize(used).is_ok(), "a reservation accepts rollback");
            }
            return Err(error);
        }
        Ok(next)
    }

    fn release(&self, bytes: usize) {
        if bytes > 0 {
            let released = self.release_used(bytes);
            // The waiter's second lock check follows registration; waking after unlock lets
            // the waker inspect every account synchronously.
            released.notify_relaxed(usize::MAX);
        }
    }

    fn release_used(&self, bytes: usize) -> &Event {
        let mut used = self.used.lock();
        *used = used.checked_sub(bytes).expect("the charge owns the released bytes");
        if let Some(resize) = &self.resize {
            assert!(resize(*used).is_ok(), "a reservation accepts shrink");
        }
        match &self.parent {
            Some(parent) => parent.release_used(bytes),
            None => &self.released,
        }
    }

    /// Admits bytes on a plain root, waiting for releases when the budget is full.
    /// A request larger than the limit is refused. Dropping the future cancels the wait.
    pub async fn charge_wait(self: &Arc<Self>, bytes: usize) -> Result<Charge, MemoryError> {
        self.reserve_wait(bytes).await?;
        Ok(Charge { budget: Some(Arc::clone(self)), bytes })
    }

    async fn reserve_wait(&self, bytes: usize) -> Result<(), MemoryError> {
        if self.parent.is_some() || self.resize.is_some() {
            return Err(MemoryError::CannotWait);
        }
        if bytes > self.limit {
            return self.reserve(bytes);
        }
        if self.reserve(bytes).is_ok() {
            return Ok(());
        }
        let _waiting_guard = self.watch_wait();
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

#[cfg(feature = "testing")]
#[clippy::has_significant_drop]
struct Waiting<'counter>(&'counter Mutex<usize>);

#[cfg(feature = "testing")]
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
        if spent > 0 {
            if let Some(resize) = &self.resize {
                assert!(resize(0).is_ok(), "a reservation accepts shrink");
            }
            if let Some(parent) = &self.parent {
                parent.release(spent);
            }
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
