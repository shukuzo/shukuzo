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

pub mod block;
pub mod decode;
pub mod digits;
mod encode;
pub mod error;
pub mod extrinsic;
pub mod identifier;
pub mod memory;
pub mod merkle;
pub mod scale;
pub mod schema;
pub mod ss58;
pub mod storage;
