use parity_scale_codec::{Decode, Encode, Output};
use sp_consensus_grandpa::{ConsensusLog, LegacyAuthorityList, ScheduledChange};

use crate::finality::record;

/// `authorities::DelayKind<u32>`.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub enum DelayKind {
    /// Enacted when the signalling block's descendant at the delay is finalized.
    Finalized,
    /// Enacted when the signalling block's descendant at the delay is imported.
    Best {
        /// The block GRANDPA finalizes before the change is enacted.
        median_last_finalized: u32,
    },
}

/// An epoch as `BabeApi_current_epoch` and `BabeApi_next_epoch` encode it, the SDK's
/// `sp_consensus_babe::Epoch`, which `sc_consensus_babe::Epoch` encodes unchanged.
pub(crate) struct Epoch<'bytes>(&'bytes [u8]);

impl<'bytes> Epoch<'bytes> {
    pub(crate) const fn new(bytes: &'bytes [u8]) -> Self {
        Self(bytes)
    }
}

impl Encode for Epoch<'_> {
    fn size_hint(&self) -> usize {
        self.0.len()
    }

    fn encode_to<T: Output + ?Sized>(&self, dest: &mut T) {
        dest.write(self.0);
    }
}

/// `sc_consensus_epochs::PersistedEpochHeader::Regular`, the slots an epoch spans.
#[derive(Encode)]
pub(crate) enum EpochHeader {
    #[codec(index = 1)]
    Regular { start_slot: u64, end_slot: u64 },
}

/// `sc_consensus_epochs::PersistedEpoch::Regular`.
#[derive(Encode)]
pub(crate) enum PersistedEpoch<'bytes> {
    #[codec(index = 1)]
    Regular(Epoch<'bytes>),
}

/// The two change logs kept in the original signal table, with untagged keys.
#[derive(Decode, Encode)]
pub(crate) enum LegacySignal {
    #[codec(index = 1)]
    Scheduled { list: LegacyAuthorityList, delay: u32 },
    #[codec(index = 2)]
    Forced { median: u32, list: LegacyAuthorityList, delay: u32 },
}

impl LegacySignal {
    pub(crate) fn raw(log: &ConsensusLog<u32>) -> Option<Self> {
        let (median, change) = match log {
            ConsensusLog::ScheduledChange(change) => (None, change),
            ConsensusLog::ForcedChange(median, change) => (Some(*median), change),
            ConsensusLog::OnDisabled(_) | ConsensusLog::Pause(_) | ConsensusLog::Resume(_) => {
                return None;
            }
        };
        let list: Option<_> = change.next_authorities.iter().map(record::legacy).collect();
        let list = list?;
        Some(match median {
            None => Self::Scheduled { list, delay: change.delay },
            Some(median) => Self::Forced { median, list, delay: change.delay },
        })
    }

    pub(crate) fn log(self) -> ConsensusLog<u32> {
        match self {
            Self::Scheduled { list, delay } => ConsensusLog::ScheduledChange(ScheduledChange {
                next_authorities: list.into_iter().map(record::authority).collect(),
                delay,
            }),
            Self::Forced { median, list, delay } => ConsensusLog::ForcedChange(
                median,
                ScheduledChange {
                    next_authorities: list.into_iter().map(record::authority).collect(),
                    delay,
                },
            ),
        }
    }
}
