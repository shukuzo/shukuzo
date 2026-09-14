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
    let budget = Arc::new(Budget::new(32).unwrap());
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
    let budget = Arc::new(Budget::new(32).unwrap());
    let held = budget.charge(32).unwrap();
    let notified = Arc::new(Notified::default());
    let waker = Waker::from(Arc::clone(&notified));
    let mut context = Context::from_waker(&waker);
    let mut first = Box::pin(budget.charge_wait(16));
    let mut second = Box::pin(budget.charge_wait(16));
    assert!(first.as_mut().poll(&mut context).is_pending());
    assert!(second.as_mut().poll(&mut context).is_pending());
    drop(held);
    assert!(notified.0.load(Ordering::Relaxed) >= 2);
    let Poll::Ready(Ok(first)) = first.as_mut().poll(&mut context) else {
        panic!("first waiter did not receive released bytes");
    };
    let Poll::Ready(Ok(second)) = second.as_mut().poll(&mut context) else {
        panic!("second waiter did not receive released bytes");
    };
    assert_eq!(remaining(&budget), 0);
    drop((first, second));
    assert_eq!(remaining(&budget), 32);
}

#[test]
fn async_byte_admission_observes_release_on_another_thread() {
    let budget = Arc::new(Budget::new(32).unwrap());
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
    let budget = Arc::new(Budget::new(32).unwrap());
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
    let budget = Arc::new(Budget::new(32).unwrap());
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

#[test]
fn async_byte_admission_notifies_after_all_account_locks_are_released() {
    struct Inspect {
        root: Arc<Budget>,
        child: Arc<Budget>,
        unlocked: AtomicBool,
    }

    impl Wake for Inspect {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            let unlocked =
                self.root.used.try_lock().is_some() && self.child.used.try_lock().is_some();
            self.unlocked.store(unlocked, Ordering::Relaxed);
        }
    }

    let budget = Arc::new(Budget::new(32).unwrap());
    let child = budget.child_with_reservation(|_| Ok(()));
    let mut held = child.charge(32).unwrap();
    let inspect =
        Arc::new(Inspect { root: Arc::clone(&budget), child, unlocked: AtomicBool::new(false) });
    let waker = Waker::from(Arc::clone(&inspect));
    let mut context = Context::from_waker(&waker);
    let mut waiting = Box::pin(budget.charge_wait(16));
    assert!(waiting.as_mut().poll(&mut context).is_pending());
    held.shrink(16);
    assert!(inspect.unlocked.load(Ordering::Relaxed));
    let Poll::Ready(Ok(admitted)) = waiting.as_mut().poll(&mut context) else {
        panic!("the child and root must release before resuming admission");
    };
    assert_eq!(remaining(&budget), 0);
    drop((admitted, held));
    assert_eq!(remaining(&budget), 32);
}

#[test]
fn async_byte_admission_preserves_a_wakeup_before_the_next_poll() {
    let budget = Arc::new(Budget::new(32).unwrap());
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
fn async_byte_admission_rejects_impossible_and_non_root_requests() {
    let budget = Arc::new(Budget::new(32).unwrap());
    let mut context = Context::from_waker(Waker::noop());
    let mut too_large = Box::pin(budget.charge_wait(33));
    assert!(matches!(
        too_large.as_mut().poll(&mut context),
        Poll::Ready(Err(MemoryError::Exhausted))
    ));
    let child = budget.child_with_reservation(|_| Ok(()));
    let mut wrong_account = Box::pin(child.charge_wait(1));
    assert!(matches!(
        wrong_account.as_mut().poll(&mut context),
        Poll::Ready(Err(MemoryError::CannotWait))
    ));
    assert_eq!(remaining(&budget), 32);
}

#[test]
fn async_byte_admission_rejects_growth_that_cannot_fit_its_owner() {
    let budget = Arc::new(Budget::new(32).unwrap());
    let mut owner = budget.charge(24).unwrap();
    let mut context = Context::from_waker(Waker::noop());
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
    let budget = Arc::new(Budget::new(32).unwrap());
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

#[test]
fn query_admission_rolls_back_parent_and_releases_with_the_last_owner() {
    let parent = Arc::new(Budget::new(32).unwrap());
    let observed = Arc::new(Mutex::new(0));
    let value = Arc::clone(&observed);
    let child = parent.child_with_reservation(move |bytes| {
        if bytes > 16 {
            return Err(MemoryError::Reservation(Box::new(std::io::Error::other("pool limit"))));
        }
        *value.lock() = bytes;
        Ok(())
    });
    let mut charge = child.charge(8).unwrap();
    assert_eq!(*observed.lock(), 8);
    assert_eq!(remaining(&parent), 24);
    let error = charge.grow(9).unwrap_err();
    let MemoryError::Reservation(source) = error else { panic!("the pool refused first") };
    assert_eq!(format!("{source}"), "pool limit");
    assert_eq!(*observed.lock(), 8);
    assert_eq!(remaining(&parent), 24);
    let sibling = parent.charge(24).unwrap();
    assert!(matches!(charge.grow(1), Err(MemoryError::Exhausted)));
    assert_eq!(*observed.lock(), 8);
    assert_eq!(remaining(&parent), 0);
    drop(sibling);
    drop(child);
    charge.shrink(4);
    assert_eq!(*observed.lock(), 4);
    drop(charge);
    assert_eq!(*observed.lock(), 0);
    assert_eq!(remaining(&parent), 32);
}

/// A reservation the allocator refuses after its admission succeeded leaves the charge and
/// its budget as they were, and a later one that succeeds is admitted exactly once.
#[test]
fn refused_reservation_leaves_the_charge_unchanged() {
    let budget = Arc::new(Budget::new(usize::MAX).unwrap());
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
    let budget = Arc::new(Budget::new(32).unwrap());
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
    assert!(matches!(Budget::new(0), Err(MemoryError::InvalidLimit)));
    let mut budget = Budget::new(32).unwrap();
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
fn owned_child_spends_through_its_parent_and_pool() {
    let parent = Arc::new(Budget::new(16).unwrap());
    let mirrored = Arc::new(Mutex::new(0));
    let pool = Arc::clone(&mirrored);
    let mut child = parent.child_with_reservation(move |bytes| {
        if bytes > 8 {
            return Err(MemoryError::Exhausted);
        }
        *pool.lock() = bytes;
        Ok(())
    });
    let owned = Arc::get_mut(&mut child).unwrap();
    owned.spend(7).unwrap();
    assert_eq!(*mirrored.lock(), 7);
    assert_eq!(remaining(&parent), 9);
    assert_eq!(owned.remaining(), 9);
    assert!(matches!(owned.spend(2), Err(MemoryError::Exhausted)));
    drop(child);
    assert_eq!(*mirrored.lock(), 0);
    assert_eq!(remaining(&parent), 16);
}

#[test]
fn mirrored_root_rolls_back_when_its_own_limit_refuses() {
    let mirrored = Arc::new(Mutex::new(0));
    let pool = Arc::clone(&mirrored);
    let mut budget = Budget::with_reservation(8, move |bytes| {
        *pool.lock() = bytes;
        Ok(())
    })
    .unwrap();
    budget.spend(7).unwrap();
    assert!(matches!(budget.spend(2), Err(MemoryError::Exhausted)));
    assert_eq!(budget.remaining(), 1);
    assert_eq!(*mirrored.lock(), 7);
    let budget = Arc::new(budget);
    let mut context = Context::from_waker(Waker::noop());
    let mut wait = Box::pin(budget.charge_wait(1));
    assert!(matches!(wait.as_mut().poll(&mut context), Poll::Ready(Err(MemoryError::CannotWait))));
    drop(wait);
    drop(budget);
    assert_eq!(*mirrored.lock(), 0);
}

#[test]
fn unchanged_charge_keeps_its_external_reservation() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let observed = Arc::clone(&calls);
    let budget = Arc::new(
        Budget::with_reservation(4, move |bytes| {
            observed.lock().push(bytes);
            Ok(())
        })
        .unwrap(),
    );
    let mut charge = budget.charge(3).unwrap();
    charge.grow(0).unwrap();
    charge.resize(3).unwrap();
    assert_eq!(&*calls.lock(), &[3]);
    charge.grow(1).unwrap();
    drop(charge);
    assert_eq!(&*calls.lock(), &[3, 4, 0]);
}

#[test]
fn zero_release_does_not_wake_waiters() {
    let budget = Arc::new(Budget::new(1).unwrap());
    let held = budget.charge(1).unwrap();
    let mut empty = budget.charge(0).unwrap();
    let notified = Arc::new(Notified::default());
    let waker = Waker::from(Arc::clone(&notified));
    let mut context = Context::from_waker(&waker);
    let mut waiting = Box::pin(budget.charge_wait(1));
    assert!(waiting.as_mut().poll(&mut context).is_pending());
    empty.shrink(0);
    drop(empty);
    assert_eq!(notified.0.load(Ordering::Relaxed), 0);
    drop(held);
    assert!(notified.0.load(Ordering::Relaxed) > 0);
    assert!(matches!(waiting.as_mut().poll(&mut context), Poll::Ready(Ok(_))));
}
