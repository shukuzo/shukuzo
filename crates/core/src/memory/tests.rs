use core::pin::Pin;
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use core::task::{Context, Poll, Waker};
use std::task::Wake;

use super::*;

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
    assert_eq!(budget.remaining(), 0);
    held.shrink(8);
    assert_eq!(notified.0.load(Ordering::Relaxed), 0, "8 free bytes do not fit 16");
    assert!(waiting.as_mut().poll(&mut context).is_pending());
    assert_eq!(budget.remaining(), 8);
    held.shrink(8);
    assert_eq!(notified.0.load(Ordering::Relaxed), 1);
    let Poll::Ready(Ok(admitted)) = waiting.as_mut().poll(&mut context) else {
        panic!("released bytes must resume their waiting owner");
    };
    assert_eq!(admitted.bytes(), 16);
    assert!(Arc::ptr_eq(admitted.budget().unwrap(), &budget));
    assert_eq!(budget.remaining(), 0);
    drop((admitted, held));
    assert_eq!(budget.remaining(), 32);
}

/// Polls a waiting admission once, reporting its wakeups to `notified`.
fn poll<T>(waiting: Pin<&mut impl Future<Output = T>>, notified: &Arc<Notified>) -> Poll<T> {
    waiting.poll(&mut Context::from_waker(&Waker::from(Arc::clone(notified))))
}

#[test]
fn a_release_wakes_waiters_one_by_one_in_arrival_order() {
    let budget = Arc::new(Budget::try_new(32).unwrap());
    let held = budget.charge(32).unwrap();
    let notified: [Arc<Notified>; 4] = Default::default();
    let mut waiters = [24, 8, 8, 8].map(|bytes| Box::pin(budget.charge_wait(bytes)));
    for (waiting, notified) in waiters.iter_mut().zip(&notified) {
        assert!(poll(waiting.as_mut(), notified).is_pending());
    }
    let wakes = || notified.each_ref().map(|notified| notified.0.load(Ordering::Relaxed));
    drop(held);
    assert_eq!(wakes(), [1, 0, 0, 0], "a release wakes only the oldest waiter");
    let [first, second, third, fourth] = &mut waiters;
    assert!(poll(second.as_mut(), &notified[1]).is_pending(), "a waiter passed an older one");
    let Poll::Ready(Ok(oldest)) = poll(first.as_mut(), &notified[0]) else {
        panic!("the oldest waiter fits");
    };
    assert_eq!(wakes(), [1, 1, 0, 0], "an admission wakes the next waiter the rest fits");
    // reason: a woken waiter that leaves before it is polled passes the wakeup on.
    second.set(budget.charge_wait(0));
    assert_eq!(wakes(), [1, 1, 1, 0]);
    let Poll::Ready(Ok(next)) = poll(third.as_mut(), &notified[2]) else {
        panic!("the cancelled waiter kept its turn");
    };
    assert_eq!(wakes(), [1, 1, 1, 0], "nothing is left for the last waiter");
    drop(oldest);
    let Poll::Ready(Ok(last)) = poll(fourth.as_mut(), &notified[3]) else {
        panic!("the last waiter fits");
    };
    assert_eq!(wakes(), [1, 1, 1, 1]);
    drop((next, last));
    assert_eq!(budget.remaining(), 32);
    assert_eq!(budget.waiting(), 0);
}

/// An external account of `pool` bytes, and the count it last took.
fn pooled(limit: usize, pool: usize) -> (Budget, Arc<AtomicUsize>) {
    let count = Arc::new(AtomicUsize::new(0));
    let [admitted, recorded] = [(); 2].map(|()| Arc::clone(&count));
    let budget = Budget::with_account(
        limit,
        move |bytes| {
            if bytes > pool {
                return Err(MemoryError::Exhausted);
            }
            admitted.store(bytes, Ordering::Relaxed);
            Ok(())
        },
        move |bytes| recorded.store(bytes, Ordering::Relaxed),
    )
    .unwrap();
    (budget, count)
}

#[test]
fn a_backed_budget_waits_for_its_own_release_and_refuses_when_it_holds_none() {
    let (budget, count) = pooled(64, 24);
    let budget = Arc::new(budget);
    let notified = Arc::default();
    let mut waiting = Box::pin(budget.charge_wait(32));
    let refused = poll(waiting.as_mut(), &notified);
    assert!(matches!(refused, Poll::Ready(Err(MemoryError::CannotWait))));
    let held = budget.charge(16).unwrap();
    waiting.set(budget.charge_wait(16));
    assert!(poll(waiting.as_mut(), &notified).is_pending());
    assert_eq!(count.load(Ordering::Relaxed), 16);
    drop(held);
    let Poll::Ready(Ok(admitted)) = poll(waiting.as_mut(), &notified) else {
        panic!("a release makes the external reservation fit");
    };
    assert_eq!(count.load(Ordering::Relaxed), 16);
    drop(admitted);
    assert_eq!(count.load(Ordering::Relaxed), 0);
}

#[test]
fn large_owners_leave_the_small_reserve_to_small_ones() {
    let (budget, count) = pooled(32, 32);
    let budget = Arc::new(budget.with_small(Small { most: 2, reserve: 8 }).unwrap());
    assert_eq!(count.load(Ordering::Relaxed), 8, "the reserve is covered from the start");
    assert!(matches!(budget.charge(25), Err(MemoryError::Exhausted)));
    let mut large = budget.charge(24).unwrap();
    assert_eq!(count.load(Ordering::Relaxed), 32);
    assert!(matches!(large.grow(1), Err(MemoryError::Exhausted)), "growth took the reserve");
    let notified: [Arc<Notified>; 2] = Default::default();
    let mut waiting = Box::pin(budget.charge_wait(3));
    assert!(poll(waiting.as_mut(), &notified[0]).is_pending());
    let mut small: Vec<_> = (0..4).map(|_| budget.charge(2).unwrap()).collect();
    assert_eq!(budget.remaining(), 0);
    let mut next = Box::pin(budget.charge_wait(2));
    assert!(poll(next.as_mut(), &notified[1]).is_pending());
    drop(small.pop());
    let Poll::Ready(Ok(admitted)) = poll(next.as_mut(), &notified[1]) else {
        panic!("a waiting large owner blocks no small one");
    };
    assert_eq!(notified[0].0.load(Ordering::Relaxed), 0);
    drop((large, admitted, small));
    assert!(matches!(poll(waiting.as_mut(), &notified[0]), Poll::Ready(Ok(_))));
    assert_eq!(count.load(Ordering::Relaxed), 8);
    drop((waiting, next));
    drop(budget);
    assert_eq!(count.load(Ordering::Relaxed), 0);
}

/// A budget of 32 bytes that keeps 8 for owners of at most 2, and the counts its external
/// reservation takes. The reservation refuses more than `pool` bytes with its own cause.
fn reserved(pool: usize) -> (Arc<Budget>, Arc<Mutex<Vec<usize>>>) {
    let counts = Arc::new(Mutex::new(Vec::new()));
    let taken = Arc::clone(&counts);
    let budget = Budget::with_reservation(32, move |bytes| {
        if bytes > pool {
            return Err(MemoryError::Reservation("the pool is full".into()));
        }
        taken.lock().push(bytes);
        Ok(())
    });
    (Arc::new(budget.unwrap().with_small(Small { most: 2, reserve: 8 }).unwrap()), counts)
}

#[test]
fn growth_into_the_small_reserve_is_refused_instead_of_parked() {
    let (budget, _) = reserved(32);
    let notified = Arc::default();
    let mut charge = budget.charge(20).unwrap();
    for bytes in [5, 13, usize::MAX - 20] {
        let refused = poll(core::pin::pin!(charge.grow_wait(bytes)), &notified);
        assert!(matches!(refused, Poll::Ready(Err(MemoryError::Exhausted))), "{bytes}");
    }
    let mut waiting = Box::pin(budget.charge_wait(8));
    assert!(poll(waiting.as_mut(), &notified).is_pending());
    assert!(matches!(poll(core::pin::pin!(charge.grow_wait(0)), &notified), Poll::Ready(Ok(()))));
    assert!(matches!(poll(core::pin::pin!(charge.grow_wait(4)), &notified), Poll::Ready(Ok(()))));
    assert_eq!((charge.bytes(), budget.waiting()), (24, 1));
}

#[test]
fn growth_the_reservation_refuses_ends_once_no_other_owner_can_release() {
    let (budget, _) = reserved(24);
    let notified = Arc::default();
    let mut charge = budget.charge(8).unwrap();
    let other = budget.charge(8).unwrap();
    {
        let mut growing = core::pin::pin!(charge.grow_wait(12));
        assert!(poll(growing.as_mut(), &notified).is_pending());
        drop(other);
        assert_eq!(notified.0.load(Ordering::Relaxed), 1);
        let refused = poll(growing.as_mut(), &notified);
        assert!(matches!(refused, Poll::Ready(Err(MemoryError::Reservation(_)))));
    }
    assert_eq!((charge.bytes(), budget.waiting()), (8, 0));
}

#[test]
fn an_owner_that_grows_passes_the_admissions_waiting_for_its_bytes() {
    let budget = Arc::new(Budget::try_new(32).unwrap());
    let notified: [Arc<Notified>; 3] = Default::default();
    let mut charges = [12, 12].map(|bytes| budget.charge(bytes).unwrap());
    let mut fresh = Box::pin(budget.charge_wait(24));
    assert!(poll(fresh.as_mut(), &notified[0]).is_pending());
    let [first, second] = &mut charges;
    let mut larger = Box::pin(first.grow_wait(16));
    assert!(poll(larger.as_mut(), &notified[1]).is_pending());
    assert!(matches!(
        poll(core::pin::pin!(second.grow_wait(8)), &notified[2]),
        Poll::Ready(Ok(()))
    ));
    second.shrink(20);
    assert_eq!(notified.each_ref().map(|count| count.0.load(Ordering::Relaxed)), [0, 1, 0]);
    assert!(poll(fresh.as_mut(), &notified[0]).is_pending(), "a new owner passed a growing one");
    assert!(matches!(poll(larger.as_mut(), &notified[1]), Poll::Ready(Ok(()))));
    drop(larger);
    assert_eq!(charges[0].bytes(), 28);
    assert_eq!(charges[1].bytes(), 0);
    assert_eq!(budget.remaining(), 4);
    drop(charges);
    assert_eq!(budget.remaining(), 32);
    assert!(matches!(poll(fresh.as_mut(), &notified[0]), Poll::Ready(Ok(_))));
}

#[test]
fn a_reservation_only_grows_on_admission_and_only_shrinks_on_release() {
    let (budget, counts) = reserved(32);
    let taken = || core::mem::take(&mut *counts.lock());
    assert_eq!(taken(), [8]);
    let mut large = budget.charge(10).unwrap();
    assert_eq!(taken(), [18]);
    let mut small: Vec<_> = (0..4).map(|_| budget.charge(2).unwrap()).collect();
    assert_eq!(taken(), [0; 0], "the reserve was covered already");
    small.push(budget.charge(2).unwrap());
    assert_eq!(taken(), [20]);
    drop(small.pop());
    assert_eq!(taken(), [0; 0], "a release grew the reservation");
    large.grow(6).unwrap();
    assert_eq!(taken(), [32]);
    small.extend((0..4).map(|_| budget.charge(2).unwrap()));
    assert_eq!((budget.remaining(), taken()), (0, vec![]));
    large.shrink(4);
    assert_eq!(taken(), [0; 0], "the free bytes are the reserve");
    large.shrink(8);
    assert_eq!(taken(), [28]);
    large.record(16);
    assert_eq!((budget.remaining(), taken()), (0, vec![32]));
    drop(small);
    assert_eq!(taken(), [30, 28, 26, 24]);
    drop(large);
    assert_eq!(taken(), [8]);
    drop(budget);
    assert_eq!(counts.lock().as_slice(), [0]);
}

#[test]
fn a_small_reserve_is_kept_beside_the_bytes_already_spent() {
    let small = Small { most: 2, reserve: 8 };
    let spent = |bytes| {
        let mut budget = Budget::try_new(32).unwrap();
        budget.spend(bytes).unwrap();
        budget.with_small(small)
    };
    assert!(matches!(spent(25), Err(MemoryError::Exhausted)));
    let budget = Arc::new(spent(20).unwrap());
    assert!(matches!(budget.charge(5), Err(MemoryError::Exhausted)));
    assert_eq!(budget.charge(4).unwrap().bytes(), 4);
}

#[test]
fn a_cache_takes_only_held_room_that_nobody_waits_for() {
    let (budget, count) = pooled(48, 30);
    let budget = Arc::new(budget.with_small(Small { most: 2, reserve: 4 }).unwrap());
    assert!(budget.charge_spare(27).is_none(), "a cache grew beyond the external account");
    assert_eq!(count.load(Ordering::Relaxed), 4);
    let cached = budget.charge_spare(26).unwrap();
    assert_eq!((cached.bytes(), count.load(Ordering::Relaxed)), (26, 30));
    drop(cached);
    let mut held = budget.charge(26).unwrap();
    let mut waiting = Box::pin(budget.charge_wait(20));
    assert!(poll(waiting.as_mut(), &Arc::default()).is_pending());
    held.shrink(20);
    assert!(budget.charge_spare(1).is_none(), "a cache passed a waiter");
    drop(waiting);
    assert!(budget.charge_spare(1).is_some());

    let plain = Arc::new(Budget::try_new(4).unwrap());
    assert!(plain.charge_spare(5).is_none());
    assert_eq!(plain.charge_spare(4).unwrap().bytes(), 4);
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
    assert_eq!(budget.remaining(), 0);
    drop(admitted);
    assert_eq!(budget.remaining(), 32);
}

#[test]
fn async_byte_admission_cancellation_preserves_the_existing_owner() {
    let budget = Arc::new(Budget::try_new(32).unwrap());
    let mut owner = budget.charge(8).unwrap();
    let mut held = budget.charge(24).unwrap();
    let mut context = Context::from_waker(Waker::noop());
    let mut growing = Box::pin(owner.grow_wait(8));
    assert!(growing.as_mut().poll(&mut context).is_pending());
    assert_eq!(budget.remaining(), 0);
    drop(growing);
    assert_eq!(owner.bytes(), 8);
    held.shrink(8);
    let mut waiting = Box::pin(budget.charge_wait(8));
    let Poll::Ready(Ok(admitted)) = waiting.as_mut().poll(&mut context) else {
        panic!("a cancelled wait must not retain a byte reservation");
    };
    assert_eq!(budget.remaining(), 0);
    drop((admitted, held, owner));
    assert_eq!(budget.remaining(), 32);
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
        let unlocked = self.budget.account.try_lock().is_some();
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
    assert_eq!(budget.remaining(), 0);
    drop((admitted, held));
    assert_eq!(budget.remaining(), 32);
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
    assert_eq!(budget.remaining(), 32);

    let mut owner = budget.charge(24).unwrap();
    let mut growing = Box::pin(owner.grow_wait(16));
    assert!(matches!(
        growing.as_mut().poll(&mut context),
        Poll::Ready(Err(MemoryError::Exhausted))
    ));
    drop(growing);
    assert_eq!(owner.bytes(), 24);
    assert_eq!(budget.remaining(), 8);
}

#[test]
fn admission_refuses_before_ownership_changes() {
    let budget = Arc::new(Budget::try_new(32).unwrap());
    assert!(matches!(budget.charge(33), Err(MemoryError::Exhausted)));
    let mut charge = budget.charge(8).unwrap();
    assert_eq!(budget.remaining(), 24);
    assert!(matches!(charge.grow(25), Err(MemoryError::Exhausted)));
    assert_eq!(budget.remaining(), 24);
    charge.grow(24).unwrap();
    charge.shrink(12);
    assert_eq!(budget.remaining(), 12);
    drop(charge);
    assert_eq!(budget.remaining(), 32);
}

/// A reservation the allocator refuses after its admission succeeded leaves the charge and
/// its budget as they were, and a later one that succeeds is admitted exactly once.
#[test]
fn refused_reservation_leaves_the_charge_unchanged() {
    let budget = Arc::new(Budget::try_new(usize::MAX).unwrap());
    let mut charge = budget.charge(3).unwrap();
    let mut items = vec![1_u8];
    let held = (charge.bytes(), budget.remaining(), items.capacity());
    // reason: the allocator refuses any capacity above `isize::MAX` bytes, which the budget
    // admits.
    assert!(matches!(
        charge.reserve(&mut items, isize::MAX.unsigned_abs()),
        Err(MemoryError::Allocation)
    ));
    assert_eq!((charge.bytes(), budget.remaining(), items.capacity()), held);
    charge.reserve(&mut items, 7).unwrap();
    assert_eq!(items.capacity(), 8);
    assert_eq!(charge.bytes(), 3 + 7);
    assert_eq!(budget.remaining(), usize::MAX - 10);
}

#[test]
fn transferred_byte_credit_keeps_each_allocation_owner_charged() {
    let budget = Arc::new(Budget::try_new(32).unwrap());
    let mut body = budget.charge(32).unwrap();
    let control = body.split(8);
    assert_eq!(body.bytes(), 24);
    assert_eq!(control.bytes(), 8);
    assert_eq!(budget.remaining(), 0);
    assert!(Arc::ptr_eq(body.budget().unwrap(), control.budget().unwrap()));
    body.absorb(control);
    assert_eq!(body.bytes(), 32);
    assert_eq!(budget.remaining(), 0);
    let control = body.split(8);
    drop(body);
    assert_eq!(budget.remaining(), 24);
    drop(control);
    assert_eq!(budget.remaining(), 32);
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
    assert_eq!(account.remaining(), 0);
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

#[test]
fn small_charge_and_release_complete_while_external_admit_waits() {
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let budget = Arc::new(
        Budget::with_account(
            128,
            |bytes| if bytes <= 16 { Ok(()) } else { Err(MemoryError::Exhausted) },
            |_bytes| {},
        )
        .unwrap()
        .with_grower()
        .with_small(Small { most: 4, reserve: 16 })
        .unwrap(),
    );
    let existing = budget.charge(4).unwrap();
    std::thread::scope(|scope| {
        let grower_budget = Arc::clone(&budget);
        let grower = std::thread::Builder::new()
            .spawn_scoped(scope, move || {
                grower_budget.drive_grower(|bytes| {
                    entered_tx.send(bytes).unwrap();
                    release_rx.recv().unwrap();
                    true
                });
            })
            .unwrap();
        let growing = Arc::clone(&budget);
        let waiter = std::thread::Builder::new()
            .spawn_scoped(scope, move || growing.charge(64).unwrap())
            .unwrap();
        let requested = entered_rx.recv().unwrap();
        assert_eq!(requested, 4 + 64 + 16);

        // Covered small charge and release complete without waiting on the blocked grower.
        let small = budget.charge(4).unwrap();
        assert!(budget.charge_spare(1).is_none());
        drop(existing);
        drop(small);

        release_tx.send(()).unwrap();
        let large = waiter.join().unwrap();
        assert_eq!(large.bytes(), 64);
        drop(large);
        budget.stop_grower();
        grower.join().unwrap();
    });
    assert_eq!(budget.remaining(), 128);
}

#[test]
fn async_grower_yields_without_blocking_same_thread_small_charges() {
    let budget = Arc::new(
        Budget::with_account(
            128,
            |bytes| if bytes <= 16 { Ok(()) } else { Err(MemoryError::Exhausted) },
            |_bytes| {},
        )
        .unwrap()
        .with_grower()
        .with_small(Small { most: 4, reserve: 16 })
        .unwrap(),
    );

    let mut waiting = core::pin::pin!(budget.charge_wait(64));
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    // Large wait yields immediately on the same thread instead of blocking in admit.
    assert!(waiting.as_mut().poll(&mut cx).is_pending());

    // A small charge on the same thread succeeds while the background grow runs, while
    // non-blocking try_charge and charge_spare fail fast without waking the grower.
    let small = budget.try_charge(4).unwrap();
    drop(small);
    assert!(matches!(budget.try_charge(32), Err(MemoryError::Exhausted)));
    assert!(budget.charge_spare(1).is_none());

    // Completing the background grow unblocks the waiting task.
    assert_eq!(budget.step_grower(|_target| true), Some(64 + 16));
    let Poll::Ready(Ok(large)) = waiting.as_mut().poll(&mut cx) else {
        panic!("completed background grow must admit the waiting charge");
    };
    assert_eq!(large.bytes(), 64);
    drop(large);
    assert_eq!(budget.remaining(), 128);

    // Refusal while another owner holds bytes parks without re-kicking until release lowers target.
    let held = budget.try_charge(4).unwrap();
    let mut blocked = core::pin::pin!(budget.charge_wait(64));
    assert!(blocked.as_mut().poll(&mut cx).is_pending());
    assert_eq!(budget.step_grower(|_target| false), Some(4 + 64 + 16));
    assert!(blocked.as_mut().poll(&mut cx).is_pending());
    assert_eq!(budget.step_grower(|_target| true), None);
    drop(held);
    assert!(blocked.as_mut().poll(&mut cx).is_pending());
    assert_eq!(budget.step_grower(|_target| true), Some(64 + 16));
    let Poll::Ready(Ok(admitted)) = blocked.as_mut().poll(&mut cx) else {
        panic!("lowered target after release must retry and admit");
    };
    drop(admitted);

    // Failed `try_charge` must not kick the grower, while `charge_async` yields and admits.
    assert!(matches!(budget.try_charge(48), Err(MemoryError::Exhausted)));
    assert_eq!(budget.step_grower(|_target| true), None);
    let mut async_charge = core::pin::pin!(budget.charge_async(48));
    assert!(async_charge.as_mut().poll(&mut cx).is_pending());
    assert_eq!(budget.step_grower(|_target| true), Some(48 + 16));
    let Poll::Ready(Ok(charged)) = async_charge.as_mut().poll(&mut cx) else {
        panic!("completed background grow must admit charge_async");
    };
    // `charge_async` fails immediately when the budget limit itself is full.
    let mut over = core::pin::pin!(budget.charge_async(80));
    assert!(matches!(over.as_mut().poll(&mut cx), Poll::Ready(Err(MemoryError::Exhausted))));
    drop(charged);

    // Stopping the grower wakes abandoned waiters with an immediate refusal.
    let notified = Arc::new(Notified::default());
    let mut abandoned = core::pin::pin!(budget.charge_async(48));
    assert!(poll(abandoned.as_mut(), &notified).is_pending());
    budget.stop_grower();
    assert!(notified.0.load(Ordering::Relaxed) > 0);
    assert!(matches!(
        poll(abandoned.as_mut(), &notified),
        Poll::Ready(Err(MemoryError::Exhausted))
    ));
}

#[test]
fn record_during_active_grow_reconciles_with_waiting_admissions() {
    let recorded = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&recorded);
    let budget = Arc::new(
        Budget::with_account(
            256,
            |bytes| if bytes <= 16 { Ok(()) } else { Err(MemoryError::Exhausted) },
            move |bytes| observed.store(bytes, Ordering::Relaxed),
        )
        .unwrap()
        .with_grower(),
    );
    let mut held = budget.try_charge(8).unwrap();
    let mut waiting = core::pin::pin!(budget.charge_wait(64));
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    assert!(waiting.as_mut().poll(&mut cx).is_pending());
    // While `grow_active` is true, `record` raises `held.covered` above `recorded` without
    // calling `backing.record`.
    held.record(48);
    assert_eq!(recorded.load(Ordering::Relaxed), 0);
    // Refusing the grow clears `grow_active` while `waiting` is still parked; `backing.record`
    // must immediately observe the raised `held.covered` (48).
    assert_eq!(budget.step_grower(|_target| false), Some(8 + 64));
    assert_eq!(recorded.load(Ordering::Relaxed), 48);
}

#[test]
fn charge_for_classifies_reserve_overflow_and_growing_priority() {
    let budget = Arc::new(
        Budget::with_account(
            32,
            |bytes| if bytes <= 24 { Ok(()) } else { Err(MemoryError::Exhausted) },
            |_bytes| {},
        )
        .unwrap()
        .with_grower()
        .with_small(Small { most: 4, reserve: 8 })
        .unwrap(),
    );
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(budget.try_charge_for(usize::MAX, 1), Err(MemoryError::Overflow)));
    assert!(matches!(
        core::pin::pin!(budget.charge_async_for(usize::MAX, 1)).poll(&mut cx),
        Poll::Ready(Err(MemoryError::Overflow))
    ));
    assert!(matches!(
        core::pin::pin!(budget.charge_wait_for(usize::MAX, 1)).poll(&mut cx),
        Poll::Ready(Err(MemoryError::Overflow))
    ));
    let large = budget.try_charge(16).unwrap();
    // `own + bytes <= most` uses the small reserve; `own + bytes > most` is refused non-blockingly.
    let small = budget.try_charge_for(2, 2).unwrap();
    assert_eq!(small.bytes(), 2);
    assert!(matches!(budget.try_charge_for(3, 2), Err(MemoryError::Exhausted)));
    assert_eq!(budget.step_grower(|_target| true), None);
    // `charge_async_for` yields to the grower when `own + bytes > most`.
    let mut grown = core::pin::pin!(budget.charge_async_for(3, 2));
    assert!(grown.as_mut().poll(&mut cx).is_pending());
    assert_eq!(budget.step_grower(|_target| true), Some(28));
    assert!(matches!(grown.as_mut().poll(&mut cx), Poll::Ready(Ok(_))));
    drop((grown, small, large));

    // `charge_wait_for` with `own > 0` takes the growing queue ahead of fresh waiters.
    let plain = Arc::new(Budget::try_new(32).unwrap());
    let held = plain.charge(32).unwrap();
    let notified: [Arc<Notified>; 2] = Default::default();
    let mut fresh = Box::pin(plain.charge_wait(16));
    let mut growing = Box::pin(plain.charge_wait_for(8, 16));
    assert!(poll(fresh.as_mut(), &notified[0]).is_pending());
    assert!(poll(growing.as_mut(), &notified[1]).is_pending());
    drop(held);
    assert_eq!(notified.each_ref().map(|count| count.0.load(Ordering::Relaxed)), [0, 1]);
    assert!(poll(fresh.as_mut(), &notified[0]).is_pending());
    let Poll::Ready(Ok(admitted)) = poll(growing.as_mut(), &notified[1]) else {
        panic!("growing owner goes first");
    };
    assert_eq!(admitted.bytes(), 16);
    drop(admitted);
    assert!(matches!(poll(fresh.as_mut(), &notified[0]), Poll::Ready(Ok(_))));
}

#[test]
fn try_grow_resize_and_while_active_preserve_invariants() {
    let active = Arc::new(AtomicBool::new(true));
    let flag = Arc::clone(&active);
    let budget = Arc::new(
        Budget::with_account(
            32,
            |bytes| if bytes <= 16 { Ok(()) } else { Err(MemoryError::Exhausted) },
            |_bytes| {},
        )
        .unwrap()
        .with_grower()
        .while_active(move || flag.load(Ordering::Relaxed)),
    );
    assert!(budget.active());
    let mut charge = budget.try_charge(8).unwrap();
    assert!(charge.active());
    active.store(false, Ordering::Relaxed);
    assert!(!budget.active());
    assert!(!charge.active());

    charge.try_grow(0).unwrap();
    assert!(matches!(charge.try_grow(16), Err(MemoryError::Exhausted)));
    assert_eq!(charge.bytes(), 8);
    assert_eq!(budget.step_grower(|_target| true), None);

    charge.resize(12).unwrap();
    assert_eq!((charge.bytes(), budget.remaining()), (12, 20));
    charge.resize(4).unwrap();
    assert_eq!((charge.bytes(), budget.remaining()), (4, 28));
    assert!(matches!(charge.resize(33), Err(MemoryError::Exhausted)));
    assert_eq!((charge.bytes(), budget.remaining()), (4, 28));
}
