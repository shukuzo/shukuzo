use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use core::task::{Context, Poll, Waker};
use std::task::Wake;

use super::*;

fn remaining(budget: &Budget) -> usize {
    budget.limit() - *budget.used.lock()
}

#[derive(Default)]
struct Notified(AtomicUsize);

impl Wake for Notified {
    fn wake(self: Arc<Self>) {
        let _ = self.0.fetch_add(1, Ordering::Relaxed);
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let _ = self.0.fetch_add(1, Ordering::Relaxed);
    }
}

#[test]
fn async_byte_admission_waits_for_released_capacity() {
    let budget = Arc::new(Budget::try_new(32).unwrap());
    let mut held = budget.charge(32).unwrap();
    let notified = Arc::new(Notified::default());
    let waker = Waker::from(Arc::clone(&notified));
    let mut context = Context::from_waker(&waker);
    let mut waiting = Box::pin(budget.charge_wait(16));
    assert!(waiting.as_mut().poll(&mut context).is_pending());
    assert_eq!(remaining(&budget), 0);
    held.shrink(8);
    assert!(notified.0.load(Ordering::Relaxed) > 0);
    assert!(waiting.as_mut().poll(&mut context).is_pending());
    assert_eq!(remaining(&budget), 8);
    let wakes = notified.0.load(Ordering::Relaxed);
    held.shrink(8);
    assert!(notified.0.load(Ordering::Relaxed) > wakes);
    let Poll::Ready(Ok(admitted)) = waiting.as_mut().poll(&mut context) else {
        panic!("released bytes must resume their waiting owner");
    };
    assert_eq!(admitted.bytes(), 16);
    assert!(Arc::ptr_eq(admitted.budget().unwrap(), &budget));
    assert_eq!(remaining(&budget), 0);
    drop((admitted, held));
    assert_eq!(remaining(&budget), 32);
}

#[test]
fn async_byte_admission_drop_wakes_every_fitting_waiter() {
    let budget = Arc::new(Budget::try_new(32).unwrap());
    let held = budget.charge(32).unwrap();
    let notified = [Arc::new(Notified::default()), Arc::new(Notified::default())];
    let wakers = notified.each_ref().map(|wake| Waker::from(Arc::clone(wake)));
    let mut waiters = wakers.each_ref().map(|waker| {
        let mut waiting = Box::pin(budget.charge_wait(16));
        assert!(waiting.as_mut().poll(&mut Context::from_waker(waker)).is_pending());
        waiting
    });
    drop(held);
    for wake in &notified {
        assert!(wake.0.load(Ordering::Relaxed) > 0);
    }
    let admitted = waiters.each_mut().map(|waiting| {
        let Poll::Ready(Ok(charge)) =
            waiting.as_mut().poll(&mut Context::from_waker(Waker::noop()))
        else {
            panic!("waiter did not receive released bytes");
        };
        charge
    });
    assert_eq!(remaining(&budget), 0);
    drop(admitted);
    assert_eq!(remaining(&budget), 32);
}

#[test]
fn async_byte_admission_observes_release_on_another_thread() {
    let budget = Arc::new(Budget::try_new(32).unwrap());
    let held = budget.charge(32).unwrap();
    let notified = Arc::new(Notified::default());
    let waker = Waker::from(Arc::clone(&notified));
    let mut context = Context::from_waker(&waker);
    let mut waiting = Box::pin(budget.charge_wait(32));
    assert!(waiting.as_mut().poll(&mut context).is_pending());
    let released_on = std::thread::scope(|scope| {
        std::thread::Builder::new()
            .spawn_scoped(scope, move || {
                drop(held);
                std::thread::current().id()
            })
            .unwrap()
            .join()
            .unwrap()
    });
    assert_ne!(released_on, std::thread::current().id());
    assert!(notified.0.load(Ordering::Relaxed) > 0);
    let Poll::Ready(Ok(admitted)) = waiting.as_mut().poll(&mut context) else {
        panic!("bytes released on another serving thread must wake admission");
    };
    assert_eq!(remaining(&budget), 0);
    drop(admitted);
    assert_eq!(remaining(&budget), 32);
}

#[test]
fn async_byte_admission_cancellation_preserves_the_existing_owner() {
    let budget = Arc::new(Budget::try_new(32).unwrap());
    let mut owner = budget.charge(8).unwrap();
    let mut held = budget.charge(24).unwrap();
    let mut context = Context::from_waker(Waker::noop());
    let mut growing = Box::pin(owner.grow_wait(8));
    assert!(growing.as_mut().poll(&mut context).is_pending());
    assert_eq!(remaining(&budget), 0);
    drop(growing);
    assert_eq!(owner.bytes(), 8);
    held.shrink(8);
    let mut waiting = Box::pin(budget.charge_wait(8));
    let Poll::Ready(Ok(admitted)) = waiting.as_mut().poll(&mut context) else {
        panic!("a cancelled wait must not retain a byte reservation");
    };
    assert_eq!(remaining(&budget), 0);
    drop((admitted, held, owner));
    assert_eq!(remaining(&budget), 32);
}

#[test]
fn async_byte_admission_growth_adds_only_the_released_bytes() {
    let budget = Arc::new(Budget::try_new(32).unwrap());
    let mut owner = budget.charge(8).unwrap();
    let mut held = budget.charge(24).unwrap();
    let mut context = Context::from_waker(Waker::noop());
    let mut growing = Box::pin(owner.grow_wait(8));
    assert!(growing.as_mut().poll(&mut context).is_pending());
    held.shrink(8);
    assert!(matches!(growing.as_mut().poll(&mut context), Poll::Ready(Ok(()))));
    drop(growing);
    assert_eq!(owner.bytes(), 16);
    assert_eq!(held.bytes(), 16);
    assert_eq!(remaining(&budget), 0);
    drop(owner);
    assert_eq!(remaining(&budget), 16);
    drop(held);
    assert_eq!(remaining(&budget), 32);
}

struct Inspect {
    budget: Arc<Budget>,
    unlocked: AtomicBool,
}

impl Wake for Inspect {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let unlocked = self.budget.used.try_lock().is_some();
        self.unlocked.store(unlocked, Ordering::Relaxed);
    }
}

#[test]
fn async_byte_admission_notifies_after_all_account_locks_are_released() {
    let budget = Arc::new(Budget::try_new(32).unwrap());
    let mut held = budget.charge(32).unwrap();
    let inspect =
        Arc::new(Inspect { budget: Arc::clone(&budget), unlocked: AtomicBool::new(false) });
    let waker = Waker::from(Arc::clone(&inspect));
    let mut context = Context::from_waker(&waker);
    let mut waiting = Box::pin(budget.charge_wait(16));
    assert!(waiting.as_mut().poll(&mut context).is_pending());
    held.shrink(16);
    assert!(inspect.unlocked.load(Ordering::Relaxed));
    let Poll::Ready(Ok(admitted)) = waiting.as_mut().poll(&mut context) else {
        panic!("the account must release before resuming admission");
    };
    assert_eq!(remaining(&budget), 0);
    drop((admitted, held));
    assert_eq!(remaining(&budget), 32);
}

#[test]
fn async_byte_admission_preserves_a_wakeup_before_the_next_poll() {
    let budget = Arc::new(Budget::try_new(32).unwrap());
    let held = budget.charge(32).unwrap();
    let mut context = Context::from_waker(Waker::noop());
    let mut waiting = Box::pin(budget.charge_wait(32));
    assert!(waiting.as_mut().poll(&mut context).is_pending());
    drop(held);
    // reason: ordinary charge can win the released bytes before the notified task is polled.
    let interloper = budget.charge(32).unwrap();
    assert!(waiting.as_mut().poll(&mut context).is_pending());
    drop(interloper);
    let Poll::Ready(Ok(admitted)) = waiting.as_mut().poll(&mut context) else {
        panic!("a lost retry race must register for the next release");
    };
    assert_eq!(admitted.bytes(), 32);
}

#[test]
fn async_byte_admission_rejects_impossible_requests() {
    let budget = Arc::new(Budget::try_new(32).unwrap());
    let mut context = Context::from_waker(Waker::noop());
    let mut too_large = Box::pin(budget.charge_wait(33));
    assert!(matches!(
        too_large.as_mut().poll(&mut context),
        Poll::Ready(Err(MemoryError::Exhausted))
    ));
    assert_eq!(remaining(&budget), 32);

    let mut owner = budget.charge(24).unwrap();
    let mut growing = Box::pin(owner.grow_wait(16));
    assert!(matches!(
        growing.as_mut().poll(&mut context),
        Poll::Ready(Err(MemoryError::Exhausted))
    ));
    drop(growing);
    assert_eq!(owner.bytes(), 24);
    assert_eq!(remaining(&budget), 8);
}

#[test]
fn admission_refuses_before_ownership_changes() {
    let budget = Arc::new(Budget::try_new(32).unwrap());
    assert!(matches!(budget.charge(33), Err(MemoryError::Exhausted)));
    let mut charge = budget.charge(8).unwrap();
    assert_eq!(remaining(&budget), 24);
    assert!(matches!(charge.grow(25), Err(MemoryError::Exhausted)));
    assert_eq!(remaining(&budget), 24);
    charge.grow(24).unwrap();
    charge.shrink(12);
    assert_eq!(remaining(&budget), 12);
    drop(charge);
    assert_eq!(remaining(&budget), 32);
}

/// A reservation the allocator refuses after its admission succeeded leaves the charge and
/// its budget as they were, and a later one that succeeds is admitted exactly once.
#[test]
fn refused_reservation_leaves_the_charge_unchanged() {
    let budget = Arc::new(Budget::try_new(usize::MAX).unwrap());
    let mut charge = budget.charge(3).unwrap();
    let mut items = vec![1_u8];
    let held = (charge.bytes(), remaining(&budget), items.capacity());
    // reason: the allocator refuses any capacity above `isize::MAX` bytes, which the budget
    // admits.
    assert!(matches!(
        charge.reserve(&mut items, isize::MAX.unsigned_abs()),
        Err(MemoryError::Allocation)
    ));
    assert_eq!((charge.bytes(), remaining(&budget), items.capacity()), held);
    charge.reserve(&mut items, 7).unwrap();
    assert_eq!(items.capacity(), 8);
    assert_eq!(charge.bytes(), 3 + 7);
    assert_eq!(remaining(&budget), usize::MAX - 10);
}

#[test]
fn transferred_byte_credit_keeps_each_allocation_owner_charged() {
    let budget = Arc::new(Budget::try_new(32).unwrap());
    let mut body = budget.charge(32).unwrap();
    let control = body.split(8);
    assert_eq!(body.bytes(), 24);
    assert_eq!(control.bytes(), 8);
    assert_eq!(remaining(&budget), 0);
    assert!(Arc::ptr_eq(body.budget().unwrap(), control.budget().unwrap()));
    body.absorb(control);
    assert_eq!(body.bytes(), 32);
    assert_eq!(remaining(&budget), 0);
    let control = body.split(8);
    drop(body);
    assert_eq!(remaining(&budget), 24);
    drop(control);
    assert_eq!(remaining(&budget), 32);
}

#[test]
fn stack_budget_admits_the_limit_and_distinguishes_overflow() {
    assert!(matches!(Budget::try_new(0), Err(MemoryError::InvalidLimit)));
    let mut budget = Budget::try_new(32).unwrap();
    assert_eq!(budget.remaining(), 32);
    budget.spend(32).unwrap();
    budget.spend(0).unwrap();
    assert!(matches!(budget.spend(1), Err(MemoryError::Exhausted)));
    assert!(matches!(budget.spend(usize::MAX), Err(MemoryError::Overflow)));
    assert_eq!(budget.remaining(), 0);
    let account = Arc::new(budget);
    let charge = account.charge(0).unwrap();
    drop(charge);
    assert_eq!(remaining(&account), 0);
}

#[test]
fn plain_budget_recorded_over_limit_sets_remaining_zero_and_refuses_next_admission() {
    let budget = Arc::new(Budget::try_new(16).unwrap());
    let mut charge = budget.charge(12).unwrap();
    charge.record(24);
    assert_eq!(budget.remaining(), 0);
    assert!(matches!(charge.grow(1), Err(MemoryError::Exhausted)));
    charge.shrink(6);
    assert_eq!(charge.bytes(), 18);
    assert_eq!(budget.remaining(), 0);
    assert!(matches!(budget.charge(1), Err(MemoryError::Exhausted)));
    drop(charge);
    assert_eq!(budget.remaining(), 16);
}
