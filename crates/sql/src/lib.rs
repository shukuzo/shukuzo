//! SQL over a `shukuzo_store::Store`: `DataFusion` sessions whose relations the runtime metadata at
//! a finalized block declares, exports of their results, and the Arrow Flight SQL server.
//!
//! The example opens a store as `shukuzo_store` shows, finalizes a block and queries it.
//!
//! ```
//! use shukuzo_core::block::Header;
//! use shukuzo_core::merkle::StorageBytes;
//! use shukuzo_sql::session::Head;
//! use shukuzo_sql::session::Session;
//! use shukuzo_store::Store;
//! use shukuzo_store::chain::Request;
//! use shukuzo_test_support::spec;
//! use std::num::NonZeroU32;
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let executor = shukuzo_test_support::runtime::executor();
//! let files = NonZeroU32::new(32);
//! let (genesis, storage) =
//!     Request::try_new(&spec::small(&[spec::small_genesis()]), &executor, files, None)?;
//! let header = Header {
//!     number: 100,
//!     parent_hash: Default::default(),
//!     state_root: genesis.genesis().state_root,
//!     extrinsics_root: genesis.genesis().extrinsics_root,
//!     digest: Default::default(),
//! };
//! let forks = [spec::fork(0, (header.hash(), header.number))];
//! let (chain, _) = Request::try_new(&spec::small(&forks), &executor, files, None)?;
//! let directory = shukuzo_test_utils::directory::scratch();
//! const RANDOMNESS: shukuzo_store::Randomness = shukuzo_store::Randomness { identity: [0x76; 32] };
//! let budgets = shukuzo_store::Budgets { cache_bytes: 8 << 20 };
//! let store = Store::open(
//!     directory.path(),
//!     chain,
//!     None,
//!     shukuzo_store::Resources {
//!         hasher: shukuzo_store::SeedableRandomState::fixed(),
//!         effects: shukuzo_store::sync::issue,
//!         budgets,
//!     },
//!     None,
//!     &RANDOMNESS,
//! )?;
//! let head = store.authority_set().advance(&[header], None)?.expect("a hard fork finalizes");
//! let rows = storage.top.iter().map(|(key, value)| {
//!     let value = StorageBytes { hashed: value.len() >= 33, bytes: value.clone() };
//!     Ok(shukuzo_store::Row { child: None, key: key.clone(), value })
//! });
//! {
//!     let _import = store.import_lock().write();
//!     store.bootstrap(rows, head.header(), None)?;
//! }
//!
//! let session = Session::try_new(&Head::new(store), head, 64 << 20)?;
//! let reader = session.execute("SELECT max(block) FROM blocks WHERE block>=100", Vec::new())?;
//! let batches = reader.collect::<Result<Vec<_>, _>>()?;
//! assert_eq!(batches[0].num_rows(), 1);
//! # Ok(())
//! # }
//! ```

#![expect(
    unsafe_code,
    reason = "UNSAFE-2 entry 1: receive native Wasmtime forms on the private statement socket"
)]
#![deny(missing_docs, missing_debug_implementations)]
#![expect(
    clippy::pub_use,
    reason = "the query client uses the session's parser without depending on DataFusion"
)]
mod block;
pub mod boundary;
mod call;
mod calls;
mod error;
mod errors;
/// A statement's failure in the words its author reads.
pub use error::{Refusal, wording};
mod events;
/// `DataFusion`'s error, for clients that report what a statement's planning or run refused.
pub use datafusion::common::DataFusionError;
/// `DataFusion`'s SQL parser, for clients that split statements before planning them.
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
mod relation;
mod runtime;
pub mod session;
mod ss58;
pub mod status;
mod storage;
mod table;
mod tables;
