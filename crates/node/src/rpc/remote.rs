//! Serving-process remote backend, executor, client, and service implementations over the boundary socket.

pub mod backend;
pub(crate) mod cache;
pub mod client;
pub mod executor;
pub mod services;

#[cfg(test)]
mod tests;
