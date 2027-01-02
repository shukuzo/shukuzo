//! Ending a guest from another thread.
//!
//! A stopped guest faults on its next linear-memory access or fails on its next host call. Loops
//! that touch no linear memory and Wasm `start` functions before linear memory binds do not fault.

use core::ptr;
use core::sync::atomic::{AtomicU32, Ordering};
use std::time::Instant;

use parking_lot::Mutex;
use rustix::mm::{self, MprotectFlags};

use crate::{RawView, Stop};

/// Set for good by [`Stop::stop`]. The bits below it count the borrows of the host.
const STOPPED: u32 = 1 << 31;

#[derive(Default)]
pub(crate) struct Guest {
    /// When the first of the calls got its memory.
    began: Option<Instant>,
    /// The accessible memory of the instance that exists.
    memory: Option<Extent>,
}

struct Extent {
    address: usize,
    bytes: usize,
}

impl Stop {
    /// The end of calls that have not begun: the host has the memory.
    #[must_use]
    pub fn of_calls() -> Self {
        #[expect(clippy::disallowed_types, reason = "the state that `Stop::state` declares")]
        let state = AtomicU32::new(1);
        Self { state, guest: Mutex::default() }
    }

    /// Ends the running call, and every later one at its start.
    pub fn stop(&self) {
        let guest = self.guest.lock();
        // reason: acquires the memory's last writes by the host and orders the next borrow after it.
        if self.state.fetch_or(STOPPED, Ordering::AcqRel) == 0 {
            close(guest.memory.as_ref());
        }
    }

    /// Marks the call as running if no start time has been recorded yet.
    pub fn begin(&self) {
        let mut guest = self.guest.lock();
        #[expect(clippy::disallowed_methods, reason = "marks the beginning of a preemptible call")]
        let _ = guest.began.get_or_insert_with(Instant::now);
    }

    /// When the first of the calls began to run.
    pub fn began(&self) -> Option<Instant> {
        self.guest.lock().began
    }

    /// Whether [`Self::stop`] was called.
    pub fn is_stopped(&self) -> bool {
        // reason: the flag guards no other memory.
        self.state.load(Ordering::Relaxed) & STOPPED != 0
    }

    /// Borrows the memory for the host. Returns whether the guest still has one to go back to.
    pub(crate) fn enter(&self) -> bool {
        // reason: pairs with `leave`; a stop that came first is seen here.
        self.state.fetch_add(1, Ordering::AcqRel) & STOPPED == 0
    }

    /// Ends a borrow of the host. Returns whether the guest still has memory to run with.
    pub(crate) fn leave(&self) -> bool {
        // reason: releases what the host wrote to whoever stops the guest.
        let previous = self.state.fetch_sub(1, Ordering::AcqRel);
        if previous == STOPPED | 1 {
            close(self.guest.lock().memory.as_ref());
        }
        previous & STOPPED == 0
    }

    /// Attaches one instance's memory. A second concurrent instance is forbidden until [`Self::end`].
    pub(crate) fn attach(&self, memory: RawView) {
        let RawView { base, len } = memory;
        let address = base.expose_provenance().get();
        let mut guest = self.guest.lock();
        assert!(guest.memory.is_none(), "one Stop serves one instance at a time");
        #[expect(clippy::disallowed_methods, reason = "the first memory is the call's beginning")]
        let _ = guest.began.get_or_insert_with(Instant::now);
        guest.memory = Some(Extent { address, bytes: len });
    }

    /// Updates the attached instance's memory after it grows.
    pub(crate) fn resize(&self, memory: RawView) {
        let RawView { base, len } = memory;
        let address = base.expose_provenance().get();
        let mut guest = self.guest.lock();
        assert!(guest.memory.is_some(), "cannot resize memory of an unattached Stop");
        guest.memory = Some(Extent { address, bytes: len });
    }

    /// Forgets the memory before it is unmapped. The host has it, however the guest ended.
    pub(crate) fn end(&self) {
        let mut guest = self.guest.lock();
        guest.memory = None;
        // reason: `stop` holds the lock too, so the flag it sets is not lost between the two.
        self.state.store(self.state.load(Ordering::Relaxed) & STOPPED | 1, Ordering::Relaxed);
    }
}

fn close(memory: Option<&Extent>) {
    let Some(&Extent { address, bytes }) = memory else { return };
    // SAFETY: the caller holds the lock under which `Growing::drop` forgets the memory before its
    // store unmaps it. The host has no borrow of it, and takes none after a stop: `Growing::enter`
    // drops the view and `BoundStore::memory` / `memory_mut` check `Turn::has_memory`. The engine
    // uses on-demand `MmapMemory` with signals-based traps and compiles every guest memory access
    // with a trap-table entry (no bulk memory, threads, or GC).
    unsafe {
        mm::mprotect(ptr::with_exposed_provenance_mut(address), bytes, MprotectFlags::empty())
    }
    .expect("the pages of one mapping take any protection");
}
