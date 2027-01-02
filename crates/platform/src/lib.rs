//! The system calls that differ between Linux and macOS, by the same names on both.

#![expect(
    unsafe_code,
    reason = "UNSAFE-2 entry 1: read what the kernel counts for this process and where a signal stopped it, set its name, class and socket options, and lock without allocating"
)]

pub mod limits;
pub mod lock;
pub mod memory;
pub mod process;
pub mod socket;
#[cfg(feature = "testing")]
pub mod testing;
