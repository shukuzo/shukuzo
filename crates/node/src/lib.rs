//! The node: its service, networking, sync, block execution and JSON-RPC server, over the store.

#![forbid(unsafe_code)]

pub mod backfill;
pub mod blocking;
pub mod boundary;
mod cast;
pub mod cli;
mod closing;
pub mod execution;
mod fetch;
pub mod history;
mod informant;
pub mod listener;
mod pool;
mod prepared;
mod probe;
pub mod request;
pub mod rpc;
pub mod service;
pub mod sockets;
pub mod warp;

#[cfg(test)]
mod tests;

cfg_select! {
    test => {
        /// The counts and hooks of one value and the values it shares them with, which the tests
        /// read and set.
        type Counted = probe::tests::Table;
    }
    _ => {
        /// Nothing: production counts nothing.
        type Counted = ();
    }
}
