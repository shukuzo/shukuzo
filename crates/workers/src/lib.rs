//! Single-use statement workers, forked before calls arrive.

#![expect(
    unsafe_code,
    reason = "UNSAFE-2 entry 1: fork a single-threaded process, install signal handlers, probe a mapping, register a worker's socket with AsyncFd and exit a child"
)]

pub mod budget;
mod control;
pub mod pool;
pub mod serve;
pub mod shared_page;
pub mod socket;
pub mod zygote;
