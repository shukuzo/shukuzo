//! Finality and storage proofs the store produces.

use std::io::{BufRead, Read as _};

use either::Either;
use parity_scale_codec::{Decode, Encode};
use shukuzo_core::block::Header;
use shukuzo_core::memory::Charge;
use shukuzo_core::scale::ScaleError;
use sp_core::H256;

use crate::StoreError;
use crate::chain::Spec;
use crate::verify::{Proven, Read};

pub(crate) const VERSION: u32 = 1;
/// The memory a proof of this format verifies within. It belongs to the format beside `VERSION`:
/// a producer writes only proofs that verify within it, so any verifier accepts them.
pub const VERIFY_BYTES: usize = 256 << 20;

pub mod kind;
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
    /// Decodes one complete proof from `input`, charging each allocation to `held` before it is
    /// made, so a proof past the budget is refused before it is read whole.
    pub fn read<Source: BufRead>(mut input: Source, held: &mut Charge) -> Result<Self, StoreError> {
        let mut version = Vec::with_capacity(size_of::<u32>());
        let _ = input
            .by_ref()
            .take(crate::cast::widen_usize_to_u64(size_of::<u32>()))
            .read_to_end(&mut version)
            .map_err(StoreError::Read)?;
        check_version(shukuzo_core::scale::decode_prefix(&mut version.as_slice())?)?;
        let proof = shukuzo_core::scale::decode_prefix_with(
            &mut parity_scale_codec::IoReader(version.as_slice().chain(&mut input)),
            |bytes| held.grow(bytes).map_err(StoreError::from),
            StoreError::InvalidScale,
        )?;
        let rest = input.fill_buf().map_err(StoreError::Read)?.len();
        if rest != 0 {
            return Err(StoreError::InvalidScale(ScaleError::UnexpectedBytes { count: rest }));
        }
        Ok(proof)
    }

    /// Uses only this in-memory proof and the recipient's accepted chain input.
    pub fn verify<N>(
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
                // reason: an interval commits to exactly the blocks it proves.
                if merkle.blocks().as_ref() != Some(blocks) {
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
