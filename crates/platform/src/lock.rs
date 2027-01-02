//! A lock that jemalloc's extent hooks may take.
//!
//! They run while a thread ends too. On macOS the thread's variables are gone by then, and reading
//! one allocates them again, which jemalloc does not survive there. The standard lock reads one
//! whenever some thread panics.

/// The standard lock, which allocates nothing here and reads a variable that needs no memory.
#[cfg(target_os = "linux")]
#[expect(clippy::disallowed_types, reason = "one lock that hooks of the allocator may take")]
pub type Lock<T> = std::sync::Mutex<T>;

/// Holds a [`Lock`] until it is dropped.
#[cfg(target_os = "linux")]
pub type Guard<'lock, T> = std::sync::MutexGuard<'lock, T>;

/// The system's own lock, which a panic does not poison.
#[cfg(target_os = "macos")]
pub type Lock<T> = lock_api::Mutex<Unfair, T>;

/// Holds a [`Lock`] until it is dropped, in the thread that took it.
#[cfg(target_os = "macos")]
pub type Guard<'lock, T> = lock_api::MutexGuard<'lock, Unfair, T>;

/// The state of the system's lock.
#[cfg(target_os = "macos")]
#[expect(clippy::disallowed_types, reason = "the system changes a lock behind a reference")]
pub struct Unfair(core::cell::UnsafeCell<libc::os_unfair_lock>);

// SAFETY: threads share the state only through the system's calls.
#[cfg(target_os = "macos")]
unsafe impl Sync for Unfair {}

// SAFETY: the system lets one thread at a time hold the lock.
#[cfg(target_os = "macos")]
unsafe impl lock_api::RawMutex for Unfair {
    #[expect(clippy::disallowed_types, reason = "the system changes a lock behind a reference")]
    const INIT: Self = Self(core::cell::UnsafeCell::new(libc::OS_UNFAIR_LOCK_INIT));

    type GuardMarker = lock_api::GuardNoSend;

    fn lock(&self) {
        // SAFETY: the state was initialized and does not move while borrowed.
        unsafe { libc::os_unfair_lock_lock(self.0.get()) }
    }

    fn try_lock(&self) -> bool {
        // SAFETY: the state was initialized and does not move while borrowed.
        unsafe { libc::os_unfair_lock_trylock(self.0.get()) }
    }

    unsafe fn unlock(&self) {
        // SAFETY: the caller took the lock in this thread and gives it back once.
        unsafe { libc::os_unfair_lock_unlock(self.0.get()) }
    }
}

/// Waits for the lock. Gives nothing once a holder panicked.
#[cfg(target_os = "linux")]
pub fn take<T>(lock: &Lock<T>) -> Option<Guard<'_, T>> {
    lock.lock().ok()
}

/// Waits for the lock.
#[cfg(target_os = "macos")]
#[expect(clippy::unnecessary_wraps, reason = "only the standard lock refuses after a panic")]
pub fn take<T>(lock: &Lock<T>) -> Option<Guard<'_, T>> {
    Some(lock.lock())
}

/// Takes the lock if no thread holds it.
pub fn try_take<T>(lock: &Lock<T>) -> Option<Guard<'_, T>> {
    cfg_select! {
        target_os = "linux" => lock.try_lock().ok(),
        target_os = "macos" => lock.try_lock(),
    }
}
