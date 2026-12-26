//! Finality and storage proofs the store produces.

#[cfg(any(test, feature = "testing"))]
use parity_scale_codec::{Decode, Encode};
#[cfg(any(test, feature = "testing"))]
use shukuzo_core::block::Header;
#[cfg(any(test, feature = "testing"))]
use sp_core::H256;

pub(crate) const VERSION: u32 = 1;
/// The memory a proof of this format verifies within. It belongs to the format beside `VERSION`:
/// a producer writes only proofs that verify within it, so any verifier accepts them.
pub const VERIFY_BYTES: usize = 256 << 20;

#[cfg(any(test, feature = "testing"))]
pub mod kind;
pub mod produce;
pub mod verify;

/// One whole proof as its file lays it out, which `produce` writes and `verify` reads in parts.
#[cfg(any(test, feature = "testing"))]
#[derive(Debug, Clone, Decode, Encode)]
pub struct Proof {
    /// The proof format version.
    pub version: u32,
    /// The genesis hash.
    pub chain: H256,
    /// The hash of the raw chain spec the producer imported.
    pub specification: H256,
    /// The hash of the producer's chain spec extensions.
    pub extension: H256,
    /// The SQL query the proof answers, if any.
    pub query: Option<String>,
    /// Headers with their justifications that finalize the proven blocks.
    pub finality: Vec<(Header, Option<Vec<u8>>)>,
    /// The storage proven.
    pub kind: kind::Kind,
}

#[cfg(any(test, feature = "testing"))]
impl Proof {
    /// Verifies this proof as the file it encodes to.
    pub fn verify<N>(
        &self,
        chain: &crate::chain::Spec<N>,
        budget: &std::sync::Arc<shukuzo_core::memory::Budget>,
    ) -> Result<either::Either<crate::verify::Read, crate::verify::Proven>, crate::StoreError> {
        verify::verify(&self.encode()[..], chain, budget)
    }
}

#[cfg(test)]
mod tests;
