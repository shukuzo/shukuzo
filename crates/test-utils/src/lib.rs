//! Standard-library helpers the workspace's tests share: scratch directories, the protected inputs' paths and
//! a test run in its own process, as the SDK keeps `substrate-test-utils` beside its test clients.

#![expect(
    unsafe_code,
    reason = "this crate wraps the allocator seam of the standard library and the kernel's perf_event_open"
)]

// The dependency only selects how the SDK oracle's Wasmtime takes traps; see Cargo.toml.
#[cfg(target_os = "macos")]
use wasmtime_runtime as _;

pub mod allocations;
pub mod bench;
pub mod directory;
pub mod process;
pub mod vectors;
pub mod wait;
