//! A verified Substrate history store: flat state at every kept block, immutable history files,
//! the finality that authenticates them, and the storage proofs a recipient checks against its
//! own chain specification.
//!
//! The example opens a store over a small chain specification, finalizes a block through a
//! declared hard fork, writes its state, reads a value at that block, produces a storage proof
//! and verifies it.
//!
//! ```
//! use either::Either;
//! use shukuzo_core::block::Header;
//! use shukuzo_core::merkle::StorageBytes;
//! use shukuzo_store::Store;
//! use shukuzo_store::chain::Request;
//! use shukuzo_store::proof;
//! use shukuzo_test_support::spec;
//! use std::collections::BTreeSet;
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
//!
//! let directory = shukuzo_test_utils::directory::scratch();
//! let store = Store::open(
//!     directory.path(),
//!     chain.clone(),
//!     None,
//!     shukuzo_store::Resources {
//!         effects: shukuzo_store::sync::issue,
//!         budgets: shukuzo_store::Budgets {
//!             cache_bytes: 8 << 20,
//!             ..shukuzo_store::Budgets::DEFAULT
//!         },
//!         hasher: shukuzo_store::SeedableRandomState::fixed(),
//!     },
//!     None,
//!     &shukuzo_store::Randomness { identity: [7; 32] },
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
//! let (key, value) = storage.top.first_key_value().expect("genesis holds storage");
//! assert_eq!(store.value(&head.hash(), key)?.as_ref(), Some(value));
//!
//! let keys = BTreeSet::from([key.clone()]);
//! let mut bytes = Vec::new();
//! proof::produce::write_point(&store, 100, None, &keys, None, &mut bytes)?;
//! let budget = std::sync::Arc::new(shukuzo_core::memory::Budget::try_new(8 << 20)?);
//! let Either::Left(read) = proof::verify::verify(&bytes[..], &chain, &budget)? else {
//!     unreachable!("a point proof verifies to a read");
//! };
//! assert_eq!(read.values().get(key), Some(&Some(value.clone())));
//! # Ok(())
//! # }
//! ```

#![forbid(unsafe_code)]
#![deny(missing_docs, missing_debug_implementations)]
#![expect(
    clippy::pub_use,
    reason = "the sql, node and test crates name these items at the crate root and under `import`"
)]
mod error;
pub use crate::error::{ChainInput, ErrorKind, IndexInput, StoreError, VersionedArtifact};
pub mod ethereum;

pub mod availability;
mod block;
pub mod cache;
mod cast;
pub mod chain;
mod changes;
pub mod close;
pub mod code;
pub mod execution;
pub mod file;
pub mod finality;
pub mod format;
pub mod frame;
mod generation;
pub mod genesis;
pub mod import;
mod inventory;
pub mod ladder;
pub mod limits;
pub mod metrics;
mod nodes;
pub(crate) mod pin;
pub(crate) mod point;
pub mod prepare;
mod probe;
pub mod proof;
pub(crate) mod prune;
pub mod pruning;
pub mod replay;
pub mod runtime;
pub mod schema;
pub(crate) mod state;
mod store;
pub mod sync;
#[cfg(any(test, feature = "testing"))]
pub mod testing;
mod unfinalized;

pub use foldhash::quality::SeedableRandomState;

pub use crate::file::File;
pub use crate::nodes::head::HeadTrie;
pub use crate::pin::{Identity, Pin};
#[cfg(any(test, feature = "testing"))]
pub use crate::state::RowSource;
pub use crate::state::backend::{RawIter, apply_trie, refuse};
pub use crate::state::diff::TransitionKeys;
pub use crate::state::versions::Versions;
pub use crate::state::{BlockTrie, FlatStorage, Rows};
pub use crate::store::gap::{Ancestry, Settlement, Window};
pub use crate::store::{
    Accepted, Admission, BelowCommitted, BlockImportOperation, Budgets, Cause, Changed, Checked,
    Clock, Closed, End, Extrinsics, HeadRuntime, Holding, ImportHold, Opening, Randomness,
    ReadView, Resources, Row, Settling, StateBlock, Store, Unsupported, Work,
};
pub use crate::unfinalized::{Materialized, Unfinalized};

pub mod verify;

#[cfg(test)]
mod tests;

cfg_select! {
    test => {
        /// One-shot per-store faults armed by tests.
        type Faults = store::tests::Faults;
    }
    _ => {
        /// Nothing: production arms no faults.
        type Faults = ();
    }
}
