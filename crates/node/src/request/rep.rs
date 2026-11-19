//! Sync's reputation changes for faulty block responses and failed requests
//! (`sc-network-sync` `strategy/chain_sync.rs:98-134` and `engine.rs:91-104`).

use sc_network::ReputationChange;

/// The store refused the blocks as the ancestry of the block above them, as sync's
/// `VERIFICATION_FAIL` (`chain_sync.rs:113`).
pub(crate) const VERIFICATION_FAIL: ReputationChange =
    ReputationChange::new(-(1 << 29), "Block verification failed");
/// More blocks than requested, as sync's `NOT_REQUESTED` (`chain_sync.rs:122`).
pub(crate) const NOT_REQUESTED: ReputationChange =
    ReputationChange::new(-(1 << 29), "Not requested block data");
/// A block without the requested header or body, as sync's `BAD_RESPONSE`
/// (`chain_sync.rs:131`).
pub(crate) const BAD_RESPONSE: ReputationChange =
    ReputationChange::new(-(1 << 12), "Incomplete response");
/// A response that does not decode, as sync's `BAD_MESSAGE` (`chain_sync.rs:134`).
pub(crate) const BAD_MESSAGE: ReputationChange = ReputationChange::new(-(1 << 12), "Bad message");
/// Sync's timeout penalty (cacb431 `engine.rs:102,995-1002`).
pub(crate) const TIMEOUT: ReputationChange = ReputationChange::new(-(1 << 10), "Request timeout");
/// Sync's refusal penalty (cacb431 `engine.rs:100,1013-1017`).
pub(crate) const REFUSED: ReputationChange = ReputationChange::new(-(1 << 10), "Request refused");
/// Sync's IO penalty (cacb431 `engine.rs:104,1034-1036`).
pub(crate) const IO: ReputationChange =
    ReputationChange::new(-(1 << 10), "IO error during request");
/// Sync's unsupported-protocol penalty (cacb431 `engine.rs:98,1004-1007`).
pub(crate) const BAD_PROTOCOL: ReputationChange =
    ReputationChange::new_fatal("Unsupported protocol");
