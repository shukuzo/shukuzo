//! The global allocator Shukuzo uses on each platform.

#![expect(
    unsafe_code,
    reason = "this crate exports the malloc_conf symbol jemalloc reads before main to override its weak default"
)]

/// The platform's allocator for a Shukuzo process.
#[cfg(target_os = "linux")]
// plainstyle-allow(type-alias): a wrapper would add an unsafe GlobalAlloc implementation just to name jemalloc.
pub type Allocator = tikv_jemallocator::Jemalloc;

/// The platform's allocator for a Shukuzo process.
#[cfg(not(target_os = "linux"))]
// plainstyle-allow(type-alias): a wrapper would add an unsafe GlobalAlloc implementation just to name System.
pub type Allocator = std::alloc::System;

/// The allocator to install, directly or inside the benchmark's counting wrapper.
#[cfg(target_os = "linux")]
pub const GLOBAL: Allocator = tikv_jemallocator::Jemalloc;

/// The allocator to install, directly or inside the benchmark's counting wrapper.
#[cfg(not(target_os = "linux"))]
pub const GLOBAL: Allocator = std::alloc::System;

// Exported on every target so the crate holds unsafe code in every build; only jemalloc, the Linux
// allocator, reads it.
#[unsafe(export_name = "malloc_conf")]
static MALLOC_CONF: Option<&u8> = b"background_thread:true,thp:never\0".first();
