//! The block and header types of the chain.

/// The header of a Bittensor block: `u32` numbers hashed with BLAKE2-256.
pub type Header = sp_runtime::generic::Header<u32, sp_runtime::traits::BlakeTwo256>;

/// A block of the chain's headers and opaque extrinsics.
pub type Block = sp_runtime::generic::Block<Header, sp_runtime::OpaqueExtrinsic>;

pub mod ethereum;
