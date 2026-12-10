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
//! use parity_scale_codec::Encode;
//! use shukuzo_core::block::Header;
//! use shukuzo_core::merkle::StorageBytes;
//! use shukuzo_store::Store;
//! use shukuzo_store::chain::Request;
//! use shukuzo_store::proof::Proof;
//! use shukuzo_test_support::spec;
//! use std::collections::BTreeSet;
//! use std::num::NonZeroU32;
//! use std::sync::Arc;
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let executor = shukuzo_test_support::runtime::executor::<shukuzo_store::runtime::HostFunctions>(
//!     sc_executor::DEFAULT_HEAP_ALLOC_PAGES,
//! );
//! let files = NonZeroU32::new(32);
//! let (genesis, storage) = Request::new(&spec::small(&[spec::small_genesis()]), &executor, files)?;
//! let header = Header {
//!     number: 100,
//!     parent_hash: Default::default(),
//!     state_root: genesis.genesis().state_root,
//!     extrinsics_root: genesis.genesis().extrinsics_root,
//!     digest: Default::default(),
//! };
//! let forks = [spec::fork(0, (header.hash(), header.number))];
//! let (chain, _) = Request::new(&spec::small(&forks), &executor, files)?;
//!
//! let directory = shukuzo_test_utils::directory::scratch();
//! let pool = || Arc::new(rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap());
//! let store = Store::open(
//!     directory.path(),
//!     chain.clone(),
//!     Vec::new(),
//!     None,
//!     shukuzo_store::Resources {
//!         pools: shukuzo_store::Pools {
//!             state: pool(),
//!             closing: pool(),
//!             effects: shukuzo_store::sync::issue,
//!         },
//!         budgets: shukuzo_store::Budgets { cache_bytes: 8 << 20 },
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
//!     store.bootstrap(rows, &head, None)?;
//! }
//!
//! let (key, value) = storage.top.first_key_value().expect("genesis holds storage");
//! assert_eq!(store.value(&head.hash(), key)?.as_ref(), Some(value));
//!
//! let keys = BTreeSet::from([key.clone()]);
//! let bytes = shukuzo_store::proof::produce::point(&store, 100, None, &keys, None)?.encode();
//! let budget = std::sync::Arc::new(shukuzo_core::memory::Budget::new(8 << 20)?);
//! let Either::Left(read) = Proof::from_bytes(&bytes)?.verify(&chain, &budget)? else {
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
pub use crate::error::{ErrorKind, IndexInput, StoreError, VersionedArtifact};
pub mod ethereum;

/// Which history entries the store keeps at each block.
pub mod availability;
mod block;
mod cache;
/// The chain a store follows and its fixed parameters.
pub mod chain;
mod changes;
/// Closing open history into immutable files.
pub mod close;
/// Runtime code selected for each block from authenticated state.
pub mod code;
pub mod execution;
/// Kept history files: their kinds, page formats and reads.
pub mod file;
/// Finality: authority sets, justifications and warp proofs.
pub mod finality;
pub mod format;
mod generation;
/// Genesis state rows.
pub mod genesis;
/// Importing history, and the memory budgets reads charge.
pub mod import;
mod inventory;
pub mod metrics;
mod nodes;
pub(crate) mod pin;
pub(crate) mod point;
pub mod prepare;
mod probe;
/// Finality and storage proofs the store produces.
pub mod proof;
pub(crate) mod prune;
/// The pruning a store keeps: which storage entries and how many finalized blocks.
pub mod pruning;
/// Runtime code, its metadata and calls into it through the SDK executor.
pub mod runtime;
/// Arrow schemas derived from runtime metadata.
pub mod schema;
pub(crate) mod state;
mod store;
pub mod sync;
/// Fixtures and observations shared by store and node tests.
#[cfg(any(test, feature = "testing"))]
pub mod testing;
mod unfinalized;

pub use crate::file::File;
pub use crate::pin::{Identity, Pin};
#[cfg(any(test, feature = "testing"))]
pub use crate::state::RowSource;
pub use crate::state::backend::RawIter;
pub use crate::state::diff::TransitionKeys;
pub use crate::state::versions::Versions;
// plainstyle-allow(imports): `RowSource` is gated behind `testing` while these sibling re-exports stay unconditional.
pub use crate::state::{BlockTrie, FlatStorage, Rows};
#[cfg(any(test, feature = "testing"))]
pub use crate::store::Candidate;
pub use crate::store::gap::{Ancestry, Settlement, Window};
// plainstyle-allow(imports): `Candidate` is gated behind `testing` while these sibling re-exports stay unconditional.
pub use crate::store::{
    Accepted, Admission, BACKLOG_BLOCKS, BelowCommitted, BlockImportOperation, BlockTimeOrder,
    BlockTimes, Budgets, Cause, Changed, Closed, End, Holding, ImportHold, Opening, Pools,
    Randomness, ReadView, Resources, Row, SEGMENT_BLOCKS, Settling, Store, Unsupported, Work,
};
pub use crate::unfinalized::{UNFINALIZED_BLOCKS, Unfinalized};
pub use foldhash::quality::SeedableRandomState;

/// Verification of SDK storage proofs at finalized states.
pub mod verify;

#[cfg(test)]
mod tests;

cfg_select! {
    test => {
        /// The counts and hooks of one value, which the tests read and set.
        type Counted = probe::tests::Table;
    }
    _ => {
        /// Nothing: production counts nothing.
        type Counted = ();
    }
}
