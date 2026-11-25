//! The node's integration tests, one test binary whose modules share its archives and
//! node configuration.
#![cfg(unix)]

mod archive;
mod author;
mod node;
mod queue;
mod relay;
mod setup;
mod support;
mod warped;

mod binary;
mod client;
mod committed;
mod execution;
mod flight;
mod genesis;
mod index;
mod proof;
mod pruning;
mod roots;
mod rpc;
mod slice;
mod sync;

mod light;
mod pool;
mod prepared;

const RANDOMNESS: shukuzo_store::Randomness = shukuzo_store::Randomness { identity: [0x71; 32] };
