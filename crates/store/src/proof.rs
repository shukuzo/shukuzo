use crate::StoreError;
use crate::chain::Spec;
use crate::verify::{Proven, Read};
use either::Either;
use parity_scale_codec::{Decode, Encode};
use shukuzo_core::block::Header;
use sp_core::H256;

const VERSION: u32 = 1;

/// The kinds of storage a proof can carry.
pub mod kind;
/// Building proofs from the local store.
pub mod produce;
mod verify;

/// Untrusted finality and storage proofs with producer context. Verification authenticates no SQL computation.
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

impl Proof {
    /// Decode one complete SCALE envelope within the shared codec allocation limit.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, StoreError> {
        let mut envelope = bytes;
        check_version(shukuzo_core::scale::decode_prefix(&mut envelope)?)?;
        let proof: Self = shukuzo_core::scale::decode_all(bytes)?;
        if proof.encode() != bytes {
            return Err(StoreError::NonCanonicalProof);
        }
        Ok(proof)
    }

    /// Uses only this in-memory proof and the recipient's accepted chain input.
    pub fn verify<N: Sized>(
        &self,
        chain: &Spec<N>,
        budget: &std::sync::Arc<shukuzo_core::memory::Budget>,
    ) -> Result<Either<Read, Proven>, StoreError> {
        self.validate()?;
        verify::verify(self, chain, budget)
    }

    fn validate(&self) -> Result<(), StoreError> {
        check_version(self.version)?;
        match &self.kind {
            kind::Kind::Point { block: _, child: _, rows, proof: _ } => {
                if rows.is_empty() || rows.array_windows().any(|[left, right]| left.0 >= right.0) {
                    return Err(StoreError::InvalidProof);
                }
            }
            kind::Kind::Interval { blocks, entries, merkle, files } => {
                // reason: `first` and `last` are both `Some` or both `None`, so `zip` loses nothing.
                let range = merkle.first().zip(merkle.last()).map(|(first, last)| first.0..=last.0);
                if blocks.is_empty()
                    || range.as_ref().is_none_or(|range| {
                        !range.contains(blocks.start())
                            || !range.contains(blocks.end())
                            || merkle.iter().map(|(block, _)| *block).ne(range.clone())
                    })
                {
                    return Err(StoreError::ProofRangeMismatch);
                }
                if entries.is_empty() {
                    return Err(StoreError::InvalidProof);
                }
                if files.array_windows().any(|[left, right]| left.hash() >= right.hash()) {
                    return Err(StoreError::InvalidProof);
                }
            }
        }
        Ok(())
    }
}

fn check_version(version: u32) -> Result<(), StoreError> {
    if version != VERSION {
        return Err(StoreError::UnsupportedProofVersion { version });
    }
    Ok(())
}

#[cfg(test)]
mod tests;
