//! Single-use statement workers, forked before calls arrive.

#![cfg_attr(
    target_os = "linux",
    expect(
        unsafe_code,
        reason = "UNSAFE-2 entry 1: fork a single-threaded process, install signal handlers, probe a mapping, receive native Wasmtime forms on the private boundary socket and exit a child"
    )
)]

pub mod budget;
#[cfg(target_os = "linux")]
mod control;
pub mod pool;
pub mod serve;
pub mod shared_page;
pub mod zygote;
