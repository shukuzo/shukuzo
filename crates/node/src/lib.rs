//! The node: its service, networking, sync, block execution and JSON-RPC server, over the store.

#![forbid(unsafe_code)]

pub mod backfill;
pub mod blocking;
pub mod cli;
mod closing;
pub mod execution;
pub mod flight;
mod informant;
pub mod listener;
mod pool;
mod prepared;
pub mod request;
mod rpc;
pub mod service;
pub mod sockets;
pub mod warp;

#[cfg(test)]
mod tests;
