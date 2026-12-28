//! Byte admission for untrusted work and the allocations it retains.

use core::fmt;
use std::collections::BTreeMap;
use std::sync::Arc;

use event_listener::Event;
use parking_lot::Mutex;

/// Why a byte reservation failed.
#[derive(Debug)]
pub enum MemoryError {
    /// The allocator refused a reservation.
    Allocation,
    /// The external reservation refused while this budget held nothing whose release could help.
    CannotWait,
    /// The budget refused growth.
    Exhausted,
    /// The limit is zero.
    InvalidLimit,
    /// The requested size does not fit in `usize`.
    Overflow,
    /// An external reservation refused growth and supplied the cause.
    Reservation(Box<dyn core::error::Error + Send + Sync>),
}

impl fmt::Display for MemoryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidLimit => "memory limit must be positive",
            Self::Exhausted => "memory budget exhausted",
            Self::Reservation(_) => "external memory reservation refused growth",
            Self::Overflow => "memory size overflow",
            Self::Allocation => "memory allocation failed",
            Self::CannotWait => "external memory reservation refused with nothing left to release",
        })
    }
}

impl core::error::Error for MemoryError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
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

type Admit = dyn Fn(usize) -> Result<(), MemoryError> + Send + Sync;
type Record = dyn Fn(usize) + Send + Sync;

/// The external account that must cover a budget's bytes.
struct Backing {
    admit: Box<Admit>,
    record: Option<Box<Record>>,
    has_grower: bool,
}

#[derive(Clone, Copy)]
enum GrowResult {
    Granted,
    Refused,
}

enum Claim {
    Admitted,
    Wait,
    Kick,
}

enum Covered {
    Fit,
    Need(usize),
}

impl Backing {
    fn record(&self, bytes: usize) {
        match &self.record {
            Some(update) => update(bytes),
            None => assert!((self.admit)(bytes).is_ok(), "a reservation accepts shrink"),
        }
    }
}

/// The part of a budget that only small owners may use.
#[derive(Debug, Clone, Copy, Default)]
pub struct Small {
    /// The most bytes a small owner holds.
    pub most: usize,
    /// The bytes every larger owner leaves free.
    pub reserve: usize,
}

#[derive(Debug, Clone, Copy)]
enum Size {
    Small,
    Large,
}

/// The queue of a parked admission.
#[derive(Debug, Clone, Copy)]
enum Line {
    /// An owner that already holds bytes. The others may be waiting for those, so any that fits
    /// goes ahead of them.
    Growing,
    Fresh(Size),
}

/// An admission parked until released bytes fit it.
struct Waiter {
    /// The most bytes in use beside which it fits.
    beside: usize,
    turn: Arc<Event>,
}

/// Parked admissions by arrival.
type Queue = BTreeMap<u64, Waiter>;

/// Admissions to wake, at most one of each queue.
#[derive(Default)]
struct Next {
    growing: Option<Arc<Event>>,
    small: Option<Arc<Event>>,
    large: Option<Arc<Event>>,
}

/// The bytes of a budget that are taken.
#[derive(Debug, Clone, Copy, Default)]
struct Held {
    used: usize,
    /// The count the external reservation last took. It covers `used`, and the small reserve
    /// until small owners spend it.
    covered: usize,
}

#[derive(Default)]
struct Account {
    held: Held,
    /// Last byte count reported to the backing account, reconciled once no external grow runs.
    recorded: usize,
    /// Active `reserve` and `reserve_async` waiters parked on `grow_done`.
    grow_waiters: usize,
    /// Whether a background grow is queued or running.
    grow_active: bool,
    /// Whether the background grower has stopped.
    grower_stopped: bool,
    /// Highest byte target waiting for the background grower to pick up.
    requested_target: usize,
    /// Monotonic counter incremented on every background grow completion.
    grow_epoch: u64,
    /// Epoch and byte target of the most recent background grow refusal.
    grow_refused: Option<(u64, usize)>,
    arrivals: u64,
    growing: Queue,
    small: Queue,
    large: Queue,
}

impl Account {
    fn has_waiters(&self) -> bool {
        let queued = !self.growing.is_empty() || !self.small.is_empty() || !self.large.is_empty();
        self.grow_waiters > 0 || queued
    }

    fn refused_since(&self, asked_epoch: Option<u64>, target: usize) -> bool {
        matches!(
            (asked_epoch, self.grow_refused),
            (Some(asked), Some((epoch, refused))) if epoch > asked && target >= refused
        )
    }

    const fn queue(&mut self, line: Line) -> &mut Queue {
        match line {
            Line::Growing => &mut self.growing,
            Line::Fresh(Size::Small) => &mut self.small,
            Line::Fresh(Size::Large) => &mut self.large,
        }
    }

    /// Whether the admission with this ticket, or a new one without, may claim bytes now. Only
    /// the oldest fresh one of its size may, so a large one is not passed by the smaller ones
    /// behind it.
    fn may_claim(&self, line: Line, ticket: Option<u64>) -> bool {
        match line {
            Line::Growing => true,
            Line::Fresh(Size::Small) => oldest(&self.small) == ticket,
            Line::Fresh(Size::Large) => self.growing.is_empty() && oldest(&self.large) == ticket,
        }
    }

    /// The oldest growing admission behind this ticket, or of all without one, that the free
    /// bytes fit.
    fn growing_behind(&self, ticket: Option<u64>) -> Option<Arc<Event>> {
        let behind = self.growing.iter().filter(|(waiting, _)| Some(**waiting) > ticket);
        behind.filter_map(|(_, waiter)| waiter.fitting(self.held.used)).next()
    }

    /// The admissions whose turn it is and that the free bytes fit.
    fn next(&self) -> Next {
        let used = self.held.used;
        Next {
            growing: self.growing_behind(None),
            small: oldest_fitting(&self.small, used),
            large: if self.growing.is_empty() { oldest_fitting(&self.large, used) } else { None },
        }
    }

    /// The admission to try after this one could not claim: a smaller growth may still fit.
    fn after(&self, line: Line, ticket: Option<u64>) -> Next {
        match line {
            Line::Growing => Next { growing: self.growing_behind(ticket), ..Next::default() },
            Line::Fresh(_) => Next::default(),
        }
    }
}

impl Waiter {
    fn fitting(&self, used: usize) -> Option<Arc<Event>> {
        if used <= self.beside { Some(Arc::clone(&self.turn)) } else { None }
    }
}

fn oldest_fitting(queue: &Queue, used: usize) -> Option<Arc<Event>> {
    queue.first_key_value()?.1.fitting(used)
}

fn oldest(queue: &Queue) -> Option<u64> {
    queue.first_key_value().map(|(ticket, _)| *ticket)
}

/// Wakes the chosen admissions, after the account unlocks so that a waker may inspect it.
fn wake(next: Next) {
    for turn in [next.growing, next.small, next.large].into_iter().flatten() {
        turn.notify_relaxed(1);
    }
}

/// The byte limit of one operation and the memory its results retain.
#[clippy::has_significant_drop]
pub struct Budget {
    limit: usize,
    small: Small,
    account: Mutex<Account>,
    backing: Option<Backing>,
    grow_request: Event,
    grow_done: Event,
    active: Option<Box<dyn Fn() -> bool + Send + Sync>>,
}

impl Budget {
    /// An independent budget of `limit` bytes.
    pub fn try_new(limit: usize) -> Result<Self, MemoryError> {
        if limit == 0 {
            return Err(MemoryError::InvalidLimit);
        }
        Ok(Self {
            limit,
            small: Small::default(),
            account: Mutex::default(),
            backing: None,
            grow_request: Event::new(),
            grow_done: Event::new(),
            active: None,
        })
    }

    /// An independent budget whose external reservation also limits growth.
    ///
    /// `resize` runs under the account lock with the new absolute byte count and must not block;
    /// it must accept shrink, including rollback to the old count.
    pub fn with_reservation<F: Fn(usize) -> Result<(), MemoryError> + Send + Sync + 'static>(
        limit: usize,
        resize: F,
    ) -> Result<Self, MemoryError> {
        let mut budget = Self::try_new(limit)?;
        budget.backing = Some(Backing { admit: Box::new(resize), record: None, has_grower: false });
        Ok(budget)
    }

    /// An independent budget backed by an external reservation that separates fallible non-blocking
    /// admission from infallible post-allocation recording.
    ///
    /// `admit` runs under the account lock with the new absolute byte count and must not block;
    /// `record` updates the backing reservation after an allocation has already changed size, on
    /// shrink and on rollback.
    pub fn with_account<
        A: Fn(usize) -> Result<(), MemoryError> + Send + Sync + 'static,
        R: Fn(usize) + Send + Sync + 'static,
    >(
        limit: usize,
        admit: A,
        record: R,
    ) -> Result<Self, MemoryError> {
        let mut budget = Self::try_new(limit)?;
        budget.backing = Some(Backing {
            admit: Box::new(admit),
            record: Some(Box::new(record)),
            has_grower: false,
        });
        Ok(budget)
    }

    /// Whether the owner still wants the next pass.
    pub fn active(&self) -> bool {
        self.active.as_ref().is_none_or(|active| active())
    }

    /// Whether a background grower is installed on this budget.
    pub fn has_grower(&self) -> bool {
        self.backing.as_ref().is_some_and(|backing| backing.has_grower)
    }

    /// The byte limit, before any other applicable reservation.
    pub const fn limit(&self) -> usize {
        self.limit
    }

    /// The remaining capacity within this budget, or zero while recorded memory exceeds the limit.
    /// The external reservation may impose another limit when bytes are charged.
    pub fn remaining(&self) -> usize {
        self.limit.saturating_sub(self.account.lock().held.used)
    }

    #[cfg(feature = "testing")]
    /// The charges parked on this account until released bytes admit them.
    pub fn waiting(&self) -> usize {
        let account = self.account.lock();
        account.growing.len() + account.small.len() + account.large.len()
    }

    /// Admits bytes before allocating. The charge releases them when it drops.
    pub fn charge(self: &Arc<Self>, bytes: usize) -> Result<Charge, MemoryError> {
        self.reserve(bytes, bytes)?;
        Ok(Charge { budget: Some(Arc::clone(self)), bytes })
    }

    /// Whether `bytes` more for an owner already holding `own` bytes can ever fit in this budget.
    #[must_use]
    pub fn can_admit_for(&self, own: usize, bytes: usize) -> bool {
        own.checked_add(bytes)
            .is_some_and(|total| total <= self.limit.saturating_sub(self.ahead(self.size(total))))
    }

    /// Admits bytes without blocking on an external preempting grant: draws only from already
    /// covered bytes or non-blocking spare room, without scheduling a preempting grow on failure.
    pub fn try_charge(self: &Arc<Self>, bytes: usize) -> Result<Charge, MemoryError> {
        self.try_charge_for(0, bytes)
    }

    /// Admits `bytes` more for an owner already holding `own` bytes without blocking on an
    /// external preempting grant, classifying small-reserve eligibility by `own + bytes`.
    pub fn try_charge_for(
        self: &Arc<Self>,
        own: usize,
        bytes: usize,
    ) -> Result<Charge, MemoryError> {
        let total = own.checked_add(bytes).ok_or(MemoryError::Overflow)?;
        self.try_reserve(bytes, total)?;
        Ok(Charge { budget: Some(Arc::clone(self)), bytes })
    }

    /// Admits bytes without waiting on other callers, awaiting the background grower if installed
    /// instead of blocking the current thread on an external preempting grant.
    pub async fn charge_async(self: &Arc<Self>, bytes: usize) -> Result<Charge, MemoryError> {
        self.charge_async_for(0, bytes).await
    }

    /// Admits `bytes` more for an owner already holding `own` bytes without waiting on other
    /// callers, classifying small-reserve eligibility by `own + bytes`.
    pub async fn charge_async_for(
        self: &Arc<Self>,
        own: usize,
        bytes: usize,
    ) -> Result<Charge, MemoryError> {
        let total = own.checked_add(bytes).ok_or(MemoryError::Overflow)?;
        self.reserve_async(bytes, total).await?;
        Ok(Charge { budget: Some(Arc::clone(self)), bytes })
    }

    /// Admits bytes in arrival order, waiting for releases when the budget is full. Owners that
    /// grow go first. A request larger than the limit is refused, and so is one the external
    /// reservation refuses while this budget holds nothing to release. Dropping the future
    /// cancels the wait.
    pub async fn charge_wait(self: &Arc<Self>, bytes: usize) -> Result<Charge, MemoryError> {
        self.charge_wait_for(0, bytes).await
    }

    /// Admits `bytes` more for an owner already holding `own` bytes in arrival order, classifying
    /// small-reserve eligibility and growing-queue priority by `own + bytes`.
    pub async fn charge_wait_for(
        self: &Arc<Self>,
        own: usize,
        bytes: usize,
    ) -> Result<Charge, MemoryError> {
        let total = own.checked_add(bytes).ok_or(MemoryError::Overflow)?;
        self.reserve_wait(own, bytes, total).await?;
        Ok(Charge { budget: Some(Arc::clone(self)), bytes })
    }

    /// Admits `bytes` in arrival order beside `beside` independently draining bytes of the same
    /// connection, classifying small-reserve eligibility by `beside + bytes` without treating
    /// `beside` as unreleasable memory of this waiter.
    pub async fn charge_wait_beside(
        self: &Arc<Self>,
        beside: usize,
        bytes: usize,
    ) -> Result<Charge, MemoryError> {
        let total = beside.saturating_add(bytes);
        self.reserve_wait(0, bytes, total).await?;
        Ok(Charge { budget: Some(Arc::clone(self)), bytes })
    }

    /// Admits bytes for a cache: only from room that is already held or immediately available
    /// without blocking, and wanted by no waiter. It never waits or wakes the background grower.
    pub fn charge_spare(self: &Arc<Self>, bytes: usize) -> Option<Charge> {
        let mut account = self.account.lock();
        if account.grow_active || account.has_waiters() {
            return None;
        }
        let used = account.held.used.checked_add(bytes)?;
        let covered = used.checked_add(self.small.reserve)?;
        if covered > self.limit {
            return None;
        }
        if covered > account.held.covered {
            if let Some(backing) = &self.backing
                && (backing.admit)(covered).is_err()
            {
                return None;
            }
            account.held.covered = covered;
            account.recorded = account.recorded.max(covered);
        }
        account.held.used = used;
        drop(account);
        Some(Charge { budget: Some(Arc::clone(self)), bytes })
    }

    /// Services background grow requests on the current thread until [`Budget::stop_grower`] is
    /// called, invoking `grow` with the highest requested byte target outside the account lock.
    pub fn drive_grower<F: FnMut(usize) -> bool>(&self, mut grow: F) {
        let _stop_guard = StopGrower(self);
        // Bound: services one grow request per iteration until `stop_grower` ends the loop.
        while let Some(target) = self.next_grow() {
            let result = if grow(target) { GrowResult::Granted } else { GrowResult::Refused };
            self.finish_grow(target, result);
        }
    }

    /// Runs one pending background grow request synchronously if one is queued, returning the
    /// target byte count that was serviced.
    #[cfg(any(test, feature = "testing"))]
    pub fn step_grower<F: FnOnce(usize) -> bool>(&self, grow: F) -> Option<usize> {
        let target = {
            let mut account = self.account.lock();
            if account.grower_stopped || account.requested_target == 0 {
                return None;
            }
            account.grow_active = true;
            core::mem::take(&mut account.requested_target)
        };
        let result = if grow(target) { GrowResult::Granted } else { GrowResult::Refused };
        self.finish_grow(target, result);
        Some(target)
    }

    /// Stops the background grower and wakes both the grower loop and any waiting admissions.
    pub fn stop_grower(&self) {
        let next = {
            let mut account = self.account.lock();
            account.grower_stopped = true;
            account.grow_active = false;
            account.requested_target = 0;
            self.reconcile_if_idle(&mut account);
            account.next()
        };
        wake(next);
        self.grow_done.notify(usize::MAX);
        self.grow_request.notify(usize::MAX);
    }

    /// Spends bytes for the lifetime of this budget. A plain owned budget needs no lock
    /// or allocation.
    pub fn spend(&mut self, bytes: usize) -> Result<(), MemoryError> {
        let held = self.account.get_mut().held;
        match self.admit_covered(held, bytes, Size::Large)? {
            Covered::Fit => self.account.get_mut().held.used += bytes,
            Covered::Need(covered) => {
                if let Some(backing) = &self.backing {
                    (backing.admit)(covered)?;
                }
                let account = self.account.get_mut();
                account.held = Held { used: held.used + bytes, covered };
                account.recorded = account.recorded.max(covered);
            }
        }
        Ok(())
    }

    /// Routes external growth beyond non-blocking `admit` through a background grower driven by
    /// [`Budget::drive_grower`] or [`Budget::step_grower`].
    pub fn with_grower(mut self) -> Self {
        if let Some(backing) = &mut self.backing {
            backing.has_grower = true;
        }
        self
    }

    /// Keeps `small.reserve` bytes beside those already spent for owners of at most `small.most`
    /// bytes. An external reservation covers them from now on, so it cannot refuse them later.
    pub fn with_small(mut self, small: Small) -> Result<Self, MemoryError> {
        if small.reserve >= self.limit {
            return Err(MemoryError::InvalidLimit);
        }
        self.small = small;
        self.spend(0)?;
        Ok(self)
    }

    /// Stops work between bounded passes when its owner has gone away.
    pub fn while_active<F: Fn() -> bool + Send + Sync + 'static>(mut self, active: F) -> Self {
        self.active = Some(Box::new(active));
        self
    }

    fn next_grow(&self) -> Option<usize> {
        // Bound: waits until a target is requested or `stop_grower` ends the loop.
        loop {
            let wakeup = self.grow_request.listen();
            {
                let mut account = self.account.lock();
                if account.grower_stopped {
                    return None;
                }
                if account.requested_target > 0 {
                    account.grow_active = true;
                    return Some(core::mem::take(&mut account.requested_target));
                }
            }
            wakeup.wait();
        }
    }

    fn finish_grow(&self, target: usize, result: GrowResult) {
        let next = {
            let mut account = self.account.lock();
            account.grow_epoch = account.grow_epoch.wrapping_add(1);
            match result {
                GrowResult::Granted => {
                    account.held.covered = account.held.covered.max(target);
                    account.recorded = account.recorded.max(target);
                    if account.grower_stopped || account.requested_target <= account.held.covered {
                        account.grow_active = false;
                        account.requested_target = 0;
                        self.reconcile_if_idle(&mut account);
                    }
                }
                GrowResult::Refused => {
                    account.grow_refused = Some((account.grow_epoch, target));
                    account.grow_active = false;
                    account.requested_target = 0;
                    self.reconcile_if_idle(&mut account);
                }
            }
            account.next()
        };
        wake(next);
        self.grow_done.notify(usize::MAX);
    }

    /// The size of an owner that will hold `total` bytes.
    const fn size(&self, total: usize) -> Size {
        if total <= self.small.most { Size::Small } else { Size::Large }
    }

    /// The bytes an owner of this size leaves free.
    const fn ahead(&self, size: Size) -> usize {
        match size {
            Size::Small => 0,
            Size::Large => self.small.reserve,
        }
    }

    /// Non-blocking admission: takes covered bytes or non-blocking external room without waiting
    /// on or waking the background grower.
    fn try_reserve(&self, bytes: usize, total: usize) -> Result<(), MemoryError> {
        let size = self.size(total);
        let mut account = self.account.lock();
        match self.try_fast_admit(&mut account, bytes, size)? {
            Covered::Fit => Ok(()),
            Covered::Need(_) => Err(MemoryError::Exhausted),
        }
    }

    /// Admits `bytes` without waiting on peer releases, awaiting the background grower if
    /// installed so async worker threads never block on an external preempting grant.
    async fn reserve_async(&self, bytes: usize, total: usize) -> Result<(), MemoryError> {
        let size = self.size(total);
        if !self.has_grower() {
            let mut account = self.account.lock();
            let _ = self.try_fast_admit(&mut account, bytes, size)?;
            return Ok(());
        }
        let mut waiter_guard = None;
        let mut asked_epoch = None;
        // Bound: each pass admits, fails on limit/refusal/stop, or awaits one grow completion.
        loop {
            let finished = self.grow_done.listen();
            match self.try_grow_admit(bytes, size, &mut asked_epoch, &mut waiter_guard)? {
                Claim::Admitted => return Ok(()),
                Claim::Wait => {}
                Claim::Kick => self.grow_request.notify(1),
            }
            finished.await;
        }
    }

    /// Admits `bytes` for an owner that will hold `total`, blocking on the background grower if
    /// installed and non-blocking admission does not cover it.
    fn reserve(&self, bytes: usize, total: usize) -> Result<(), MemoryError> {
        let size = self.size(total);
        if !self.has_grower() {
            let mut account = self.account.lock();
            let _ = self.try_fast_admit(&mut account, bytes, size)?;
            return Ok(());
        }
        let mut waiter_guard = None;
        let mut asked_epoch = None;
        // Bound: each pass admits, fails on limit/refusal/stop, or waits for one grow completion.
        loop {
            let finished = self.grow_done.listen();
            match self.try_grow_admit(bytes, size, &mut asked_epoch, &mut waiter_guard)? {
                Claim::Admitted => return Ok(()),
                Claim::Wait => {}
                Claim::Kick => self.grow_request.notify(1),
            }
            finished.wait();
        }
    }

    fn try_grow_admit<'budget>(
        &'budget self,
        bytes: usize,
        size: Size,
        asked_epoch: &mut Option<u64>,
        waiter_guard: &mut Option<GrowWaiter<'budget>>,
    ) -> Result<Claim, MemoryError> {
        let mut account = self.account.lock();
        match self.try_fast_admit(&mut account, bytes, size)? {
            Covered::Fit => Ok(Claim::Admitted),
            Covered::Need(target) => {
                if account.grower_stopped || account.refused_since(*asked_epoch, target) {
                    return Err(MemoryError::Exhausted);
                }
                if waiter_guard.is_none() {
                    account.grow_waiters += 1;
                    *waiter_guard = Some(GrowWaiter { budget: self });
                }
                *asked_epoch = Some(account.grow_epoch);
                Ok(schedule_grow(&mut account, target))
            }
        }
    }

    fn try_fast_admit(
        &self,
        account: &mut Account,
        bytes: usize,
        size: Size,
    ) -> Result<Covered, MemoryError> {
        match self.admit_covered(account.held, bytes, size)? {
            Covered::Fit => {
                account.held.used += bytes;
                Ok(Covered::Fit)
            }
            Covered::Need(target) => {
                let Some(backing) = &self.backing else {
                    unreachable!("an unbacked budget never requests an external grow");
                };
                match (backing.admit)(target) {
                    Ok(()) => {
                        let used = account.held.used + bytes;
                        let covered = account.held.covered.max(target);
                        account.held = Held { used, covered };
                        account.recorded = account.recorded.max(covered);
                        Ok(Covered::Fit)
                    }
                    Err(_) if backing.has_grower => Ok(Covered::Need(target)),
                    Err(error) => Err(error),
                }
            }
        }
    }

    /// Checks whether `bytes` fits within `self.limit` and already-covered backing bytes.
    fn admit_covered(&self, held: Held, bytes: usize, size: Size) -> Result<Covered, MemoryError> {
        let used = held.used.checked_add(bytes).ok_or(MemoryError::Overflow)?;
        let covered = used.checked_add(self.ahead(size)).ok_or(MemoryError::Exhausted)?;
        if covered > self.limit {
            return Err(MemoryError::Exhausted);
        }
        if covered <= held.covered || self.backing.is_none() {
            return Ok(Covered::Fit);
        }
        Ok(Covered::Need(covered))
    }

    /// The count that covers `used` bytes and as much of the small reserve as the limit leaves.
    fn covering(&self, used: usize) -> usize {
        used.saturating_add(self.small.reserve).min(self.limit).max(used)
    }

    fn reconcile(&self, account: &mut Account) {
        if !account.grow_active
            && account.held.covered != account.recorded
            && let Some(backing) = &self.backing
        {
            backing.record(account.held.covered);
            account.recorded = account.held.covered;
        }
    }

    fn reconcile_if_idle(&self, account: &mut Account) {
        if !account.grow_active && !account.has_waiters() {
            let covered = account.held.covered.min(self.covering(account.held.used));
            account.held.covered = covered;
        }
        self.reconcile(account);
    }

    fn settle(&self, account: &mut Account, held: Held) {
        let covered = if account.grow_active || account.has_waiters() {
            account.held.covered.max(held.covered)
        } else {
            held.covered
        };
        account.held = Held { used: held.used, covered };
        self.reconcile(account);
    }

    fn record(&self, old: usize, new: usize) {
        if new <= old {
            return self.release(old - new);
        }
        let mut account = self.account.lock();
        let Held { used, covered } = account.held;
        let used = used.checked_add(new - old).expect("recorded memory fits in usize");
        self.settle(&mut account, Held { used, covered: covered.max(self.covering(used)) });
    }

    fn release(&self, bytes: usize) {
        if bytes > 0 {
            let mut account = self.account.lock();
            let Held { used, covered } = account.held;
            let used = used.checked_sub(bytes).expect("the charge owns the released bytes");
            self.settle(&mut account, Held { used, covered: covered.min(self.covering(used)) });
            let next = account.next();
            drop(account);
            wake(next);
        }
    }

    /// Admits `bytes` more for an owner of `own` unreleasable bytes, classifying small-reserve
    /// eligibility by `classify` and waiting for others to release theirs.
    async fn reserve_wait(
        &self,
        own: usize,
        bytes: usize,
        classify: usize,
    ) -> Result<(), MemoryError> {
        let needed = own.checked_add(bytes).ok_or(MemoryError::Overflow)?;
        let size = self.size(classify);
        let most = self.limit - self.ahead(size);
        if needed > most {
            return Err(MemoryError::Exhausted);
        }
        let line = if own > 0 { Line::Growing } else { Line::Fresh(size) };
        let mut place = {
            let mut account = self.account.lock();
            if account.may_claim(line, None) {
                match self.try_fast_admit(&mut account, bytes, size) {
                    Ok(Covered::Fit) => return Ok(()),
                    Ok(Covered::Need(_)) => {}
                    Err(_) if account.held.used > own => {}
                    Err(cause @ MemoryError::Reservation(_)) => return Err(cause),
                    Err(_) => return Err(MemoryError::CannotWait),
                }
            }
            let (ticket, turn) = (account.arrivals, Arc::new(Event::new()));
            account.arrivals += 1;
            let waiter = Waiter { beside: most - bytes, turn: Arc::clone(&turn) };
            let _ = account.queue(line).insert(ticket, waiter);
            Place { budget: self, line, ticket: Some(ticket), turn }
        };
        let mut asked_epoch = None;
        // Bound: stop when the reservation fits, otherwise consume one release or grow wake.
        loop {
            // Register before retrying so a concurrent release or grow completion cannot be missed.
            let released = place.turn.listen();
            let admitted =
                match self.try_claim(line, place.ticket, own, bytes, size, &mut asked_epoch)? {
                    Claim::Admitted => true,
                    Claim::Wait => false,
                    Claim::Kick => {
                        self.grow_request.notify(1);
                        false
                    }
                };
            let next = {
                let mut account = self.account.lock();
                if admitted {
                    let next = place.leave(&mut account);
                    self.reconcile_if_idle(&mut account);
                    next
                } else {
                    account.after(line, place.ticket)
                }
            };
            wake(next);
            if admitted {
                return Ok(());
            }
            released.await;
        }
    }

    fn try_claim(
        &self,
        line: Line,
        ticket: Option<u64>,
        own: usize,
        bytes: usize,
        size: Size,
        asked_epoch: &mut Option<u64>,
    ) -> Result<Claim, MemoryError> {
        let mut account = self.account.lock();
        if !account.may_claim(line, ticket) {
            return Ok(Claim::Wait);
        }
        match self.try_fast_admit(&mut account, bytes, size) {
            Ok(Covered::Fit) => Ok(Claim::Admitted),
            Ok(Covered::Need(target)) => {
                if account.grower_stopped || account.refused_since(*asked_epoch, target) {
                    if account.held.used <= own {
                        return Err(MemoryError::CannotWait);
                    }
                    return Ok(Claim::Wait);
                }
                *asked_epoch = Some(account.grow_epoch);
                Ok(schedule_grow(&mut account, target))
            }
            Err(_) if account.held.used > own => Ok(Claim::Wait),
            Err(cause @ MemoryError::Reservation(_)) => Err(cause),
            Err(_) => Err(MemoryError::CannotWait),
        }
    }
}

fn schedule_grow(account: &mut Account, target: usize) -> Claim {
    account.requested_target = account.requested_target.max(target);
    if account.grow_active {
        Claim::Wait
    } else {
        account.grow_active = true;
        Claim::Kick
    }
}

/// Ensures waiting admissions are woken if [`Budget::drive_grower`] exits or unwinds.
#[clippy::has_significant_drop]
struct StopGrower<'budget>(&'budget Budget);

impl Drop for StopGrower<'_> {
    fn drop(&mut self) {
        self.0.stop_grower();
    }
}

/// Keeps `grow_waiters` incremented across a grow wait and reconciles covered bytes if the last
/// waiter cancels before claiming them.
#[clippy::has_significant_drop]
struct GrowWaiter<'budget> {
    budget: &'budget Budget,
}

impl Drop for GrowWaiter<'_> {
    fn drop(&mut self) {
        let mut account = self.budget.account.lock();
        account.grow_waiters -= 1;
        self.budget.reconcile_if_idle(&mut account);
    }
}

/// A waiting admission's place in its queue. Leaving it, admitted or cancelled, passes the turn
/// to the next in line.
#[clippy::has_significant_drop]
struct Place<'budget> {
    budget: &'budget Budget,
    line: Line,
    /// `None` once it left.
    ticket: Option<u64>,
    turn: Arc<Event>,
}

impl Place<'_> {
    fn leave(&mut self, account: &mut Account) -> Next {
        let Some(ticket) = self.ticket.take() else { return Next::default() };
        let _ = account.queue(self.line).remove(&ticket);
        account.next()
    }
}

impl Drop for Place<'_> {
    fn drop(&mut self) {
        if self.ticket.is_some() {
            let budget = self.budget;
            let next = {
                let mut account = budget.account.lock();
                let next = self.leave(&mut account);
                budget.reconcile_if_idle(&mut account);
                next
            };
            wake(next);
        }
    }
}

impl fmt::Debug for Budget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Budget").field("limit", &self.limit).finish_non_exhaustive()
    }
}

impl Drop for Budget {
    fn drop(&mut self) {
        if let Some(backing) = &self.backing
            && self.account.get_mut().recorded > 0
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
            budget.reserve(bytes, grown)?;
        }
        self.bytes = grown;
        Ok(())
    }

    /// Charges `bytes` more without blocking on an external preempting grant. On refusal this
    /// charge is unchanged.
    pub fn try_grow(&mut self, bytes: usize) -> Result<(), MemoryError> {
        if bytes == 0 {
            return Ok(());
        }
        let grown = self.bytes.checked_add(bytes).ok_or(MemoryError::Overflow)?;
        if let Some(budget) = &self.budget {
            budget.try_reserve(bytes, grown)?;
        }
        self.bytes = grown;
        Ok(())
    }

    /// Charges more bytes, waiting for room if necessary. Cancelling the wait preserves the
    /// existing charge. Growth beyond what an owner of that size may hold is refused.
    pub async fn grow_wait(&mut self, bytes: usize) -> Result<(), MemoryError> {
        if bytes == 0 {
            return Ok(());
        }
        let grown = self.bytes.checked_add(bytes).ok_or(MemoryError::Overflow)?;
        if let Some(budget) = &self.budget {
            budget.reserve_wait(self.bytes, bytes, grown).await?;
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

    /// Adds `added` to `items`, whose capacity at least doubles where it is too small.
    pub fn extend<T: Copy>(&mut self, items: &mut Vec<T>, added: &[T]) -> Result<(), MemoryError> {
        if added.len() > items.capacity() - items.len() {
            self.reserve(items, added.len().max(items.capacity()))?;
        }
        items.extend_from_slice(added);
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
