//! The node's integration tests, one test binary whose modules share its fixtures and
//! node configuration.
#![cfg(unix)]

mod author;
mod node;
mod queue;
mod relay;
mod setup;
mod support;

mod binary;
mod client;
mod committed;
mod execution;
mod flight;
mod genesis;
mod proof;
mod pruning;
mod rpc;
mod sync;

mod light;
mod pool;
mod prepared;
