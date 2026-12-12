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
//! use std::sync::Arc;
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let executor = shukuzo_test_support::runtime::executor();
//! let files = NonZeroU32::new(32);
//! let (genesis, storage) =
//!     Request::new(&spec::small(&[spec::small_genesis()]), &executor, files, None)?;
//! let header = Header {
//!     number: 100,
//!     parent_hash: Default::default(),
//!     state_root: genesis.genesis().state_root,
//!     extrinsics_root: genesis.genesis().extrinsics_root,
//!     digest: Default::default(),
//! };
//! let forks = [spec::fork(0, (header.hash(), header.number))];
//! let (chain, _) = Request::new(&spec::small(&forks), &executor, files, None)?;
//! // The store and its SQL readers run inside a Tokio runtime.
//! let runtime = tokio::runtime::Runtime::new()?;
//! let _runtime = runtime.enter();
//! let directory = shukuzo_test_utils::directory::scratch();
//! let pool = || Arc::new(rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap());
//! let pools =
//!     shukuzo_store::Pools { state: pool(), closing: pool(), effects: shukuzo_store::sync::issue };
//! const RANDOMNESS: shukuzo_store::Randomness = shukuzo_store::Randomness { identity: [0x76; 32] };
//! let budgets = shukuzo_store::Budgets { cache_bytes: 8 << 20 };
//! let store = Store::open(
//!     directory.path(),
//!     chain,
//!     Vec::new(),
//!     None,
//!     shukuzo_store::Resources { hasher: shukuzo_store::SeedableRandomState::fixed(), pools, budgets },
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
//!     store.bootstrap(rows, &head, None)?;
//! }
//!
//! // A session plans on Tokio; its reader blocks, so it is consumed on a blocking thread.
//! let reader = runtime.block_on(async {
//!     let session = Session::new(&Head::new(store), head, 64 << 20).await?;
//!     let parameters = datafusion::common::ParamValues::List(Vec::new());
//!     session.execute("SELECT max(number) FROM blocks WHERE number>=100", parameters).await
//! })?;
//! let batches = runtime
//!     .block_on(tokio::task::spawn_blocking(move || reader.collect::<Result<Vec<_>, _>>()))??;
//! assert_eq!(batches[0].num_rows(), 1);
//! # Ok(())
//! # }
//! ```

#![forbid(unsafe_code)]
#![deny(missing_docs, missing_debug_implementations)]
#![expect(
    clippy::pub_use,
    reason = "the crates that run statements name the parser and the parameter values through this crate and depend on no DataFusion crate"
)]
mod arguments;
mod block;
/// The order of a store's finalized block times, which the node records after each commit.
pub use block::time::record_finalized_order;
mod call;
mod error;
mod events;
/// `DataFusion`'s error, for clients that report what a statement's planning or run refused, and the
/// values that clients bind to the parameters of a statement.
pub use datafusion::common::{DataFusionError, ParamValues};
/// `DataFusion`'s SQL parser, for clients that split statements before planning them.
pub use datafusion::sql::sqlparser;
/// Writing a query result as a Parquet, JSON or CSV file.
pub mod export;
/// The Arrow Flight SQL service over a store.
pub mod flight;
mod history;
/// Block and type identifiers as the command line spells them.
pub mod identifier;
mod index;
mod lookup;
mod order;
mod outcome;
mod preparation;
mod probe;
mod relation;
mod runtime;
/// A query session at one finalized block.
pub mod session;
mod signers;
mod ss58;
mod state;
/// The schema metadata key that carries a relation's status.
pub mod status;
mod storage;
mod table;
mod tables;
mod variant;
