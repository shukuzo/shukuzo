//! The system calls that differ between Linux and macOS, by the same names on both.

#![forbid(unsafe_code)]

pub mod memory;
pub mod process;
pub mod socket;
