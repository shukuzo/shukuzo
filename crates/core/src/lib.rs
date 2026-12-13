//! Chain-independent values of a Substrate history: SCALE decoding and encoding bounded by
//! `scale::MAX_DECODE_BYTES` and `scale::MAX_DEPTH`, the merkle values that commit a state, and the Arrow
//! schemas that runtime metadata gives storage values and extrinsics.
//!
//! ```
//! use parity_scale_codec::Encode;
//! use shukuzo_core::block::Header;
//!
//! let header = Header {
//!     number: 1,
//!     parent_hash: Default::default(),
//!     state_root: Default::default(),
//!     extrinsics_root: Default::default(),
//!     digest: Default::default(),
//! };
//! let bytes = header.encode();
//! assert_eq!(shukuzo_core::scale::decode_all::<Header>(&bytes).unwrap(), header);
//! assert!(shukuzo_core::scale::decode_all::<Header>(&[bytes.as_slice(), &[0]].concat()).is_err());
//! ```

#![forbid(unsafe_code)]
#![deny(missing_docs, missing_debug_implementations)]
/// The block and header types of the chain.
pub mod block;
/// SCALE values decoded into Arrow columns through runtime metadata.
pub mod decode;
/// Arrow rows encoded back into canonical SCALE values.
pub mod encode;
/// The classes of failure callers act on, and the rendering of a cause chain.
pub mod error;
/// Extrinsic decoding and the Arrow table of a block's extrinsics.
pub mod extrinsic;
pub mod identifier;
/// Byte limits and ownership of charged allocations.
pub mod memory;
/// Merkle values: trie nodes, state roots and the proofs that commit a state.
pub mod merkle;
/// Bounded SCALE decoding: the decode limits and the refusals of a decode.
pub mod scale;
/// Arrow schemas that runtime metadata gives portable types.
pub mod schema;
/// Storage keys decoded into typed Arrow key columns.
pub mod storage;
