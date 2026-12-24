//! SQL over a `shukuzo_store::Store`: the node half of the query boundary, Arrow Flight SQL
//! serving over the worker pool, result export formatting, and the worker process entry points.

#![expect(
    unsafe_code,
    reason = "UNSAFE-2 entry 1: receive native Wasmtime forms on the private statement socket and register duplicated worker sockets with AsyncFd"
)]
#![deny(missing_docs, missing_debug_implementations)]
#![expect(
    clippy::pub_use,
    reason = "the query client uses the SQL parser without depending on DataFusion"
)]
mod block;
pub mod boundary;
mod call;
mod calls;
mod error;
mod errors;
mod events;
/// `DataFusion`'s SQL parser, for clients that split statements before sending them.
pub use datafusion::sql::sqlparser;
pub mod export;
pub mod flight;
mod history;
mod index;
mod lookup;
mod metadata;
mod order;
mod predicate;
mod preparation;
mod probe;
mod pruning;
mod relation;
mod runtime;
mod session;
mod ss58;
pub mod status;
mod storage;
mod table;
mod tables;
pub mod worker;
