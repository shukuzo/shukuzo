//! The SDK traits Subtensor's runtime implements (`runtime/src/lib.rs`) that the client, the
//! transaction pool, consensus and JSON-RPC call.
//!
//! The account and nonce types are SDK types.

use shukuzo_core::block::Block;
use sp_consensus_aura::sr25519;
use sp_core::OpaqueMetadata;
use sp_core::crypto::{AccountId32, KeyTypeId};
use sp_runtime::traits::{self, NumberFor};
use sp_runtime::transaction_validity::{TransactionSource, TransactionValidity};
use sp_runtime::{ApplyExtrinsicResult, ExtrinsicInclusionMode};
use sp_version::RuntimeVersion;

/// The type the declaration is implemented on, as the SDK omni-node declares its client's APIs
/// (`cumulus/polkadot-omni-node/lib/src/fake_runtime_api`).
pub enum Runtime {}

// Every runtime API call executes the on-chain code through the client's executor, which checks
// the on-chain API version; the declaration's bodies are never called.
sp_api::impl_runtime_apis! {
    impl sp_api::Core<Block> for Runtime {
        fn version() -> RuntimeVersion {
            unreachable!("a runtime API executes on chain")
        }

        fn execute_block(_: Block) {
            unreachable!("a runtime API executes on chain")
        }

        fn initialize_block(_: &<Block as traits::Block>::Header) -> ExtrinsicInclusionMode {
            unreachable!("a runtime API executes on chain")
        }
    }

    impl sp_api::Metadata<Block> for Runtime {
        fn metadata() -> OpaqueMetadata {
            unreachable!("a runtime API executes on chain")
        }

        fn metadata_at_version(_: u32) -> Option<OpaqueMetadata> {
            unreachable!("a runtime API executes on chain")
        }

        fn metadata_versions() -> Vec<u32> {
            unreachable!("a runtime API executes on chain")
        }
    }

    impl sp_block_builder::BlockBuilder<Block> for Runtime {
        fn apply_extrinsic(_: <Block as traits::Block>::Extrinsic) -> ApplyExtrinsicResult {
            unreachable!("a runtime API executes on chain")
        }

        fn finalize_block() -> <Block as traits::Block>::Header {
            unreachable!("a runtime API executes on chain")
        }

        fn inherent_extrinsics(
            _: sp_inherents::InherentData,
        ) -> Vec<<Block as traits::Block>::Extrinsic> {
            unreachable!("a runtime API executes on chain")
        }

        fn check_inherents(
            _: Block,
            _: sp_inherents::InherentData,
        ) -> sp_inherents::CheckInherentsResult {
            unreachable!("a runtime API executes on chain")
        }
    }

    #[api_version(2)]
    impl stp_shield::ShieldApi<Block> for Runtime {
        fn try_decode_shielded_tx(_: <Block as traits::Block>::Extrinsic) -> Option<stp_shield::ShieldedTransaction> {
            unreachable!("a runtime API executes on chain")
        }

        fn is_shielded_using_current_key(_: &[u8; 16]) -> bool {
            unreachable!("a runtime API executes on chain")
        }

        fn try_unshield_tx(_: Vec<u8>, _: stp_shield::ShieldedTransaction) -> Option<<Block as traits::Block>::Extrinsic> {
            unreachable!("a runtime API executes on chain")
        }

        fn carrier_dispatched(_: <Block as traits::Block>::Extrinsic) -> bool {
            unreachable!("a runtime API executes on chain")
        }
    }

    impl sp_offchain::OffchainWorkerApi<Block> for Runtime {
        fn offchain_worker(_: &<Block as traits::Block>::Header) {
            unreachable!("a runtime API executes on chain")
        }
    }

    impl sp_transaction_pool::runtime_api::TaggedTransactionQueue<Block> for Runtime {
        fn validate_transaction(
            _: TransactionSource,
            _: <Block as traits::Block>::Extrinsic,
            _: <Block as traits::Block>::Hash,
        ) -> TransactionValidity {
            unreachable!("a runtime API executes on chain")
        }
    }

    impl sp_session::SessionKeys<Block> for Runtime {
        fn generate_session_keys(_: Option<Vec<u8>>) -> Vec<u8> {
            unreachable!("a runtime API executes on chain")
        }

        fn decode_session_keys(_: Vec<u8>) -> Option<Vec<(Vec<u8>, KeyTypeId)>> {
            unreachable!("a runtime API executes on chain")
        }
    }

    impl sp_consensus_aura::AuraApi<Block, sr25519::AuthorityId> for Runtime {
        fn slot_duration() -> sp_consensus_aura::SlotDuration {
            unreachable!("a runtime API executes on chain")
        }

        fn authorities() -> Vec<sr25519::AuthorityId> {
            unreachable!("a runtime API executes on chain")
        }
    }

    impl sp_consensus_aura::PqConsensusApi<Block> for Runtime {
        fn pq_aura_from_slot() -> Option<sp_consensus_aura::Slot> {
            unreachable!("a runtime API executes on chain")
        }

        fn pending_aura_authorities() -> Option<(sp_consensus_aura::Slot, Vec<Vec<u8>>)> {
            unreachable!("a runtime API executes on chain")
        }

        fn aura_authorities() -> Vec<Vec<u8>> {
            unreachable!("a runtime API executes on chain")
        }
    }

    impl sp_consensus_babe::BabeApi<Block> for Runtime {
        fn configuration() -> sp_consensus_babe::BabeConfiguration {
            unreachable!("a runtime API executes on chain")
        }

        fn current_epoch_start() -> sp_consensus_babe::Slot {
            unreachable!("a runtime API executes on chain")
        }

        fn current_epoch() -> sp_consensus_babe::Epoch {
            unreachable!("a runtime API executes on chain")
        }

        fn next_epoch() -> sp_consensus_babe::Epoch {
            unreachable!("a runtime API executes on chain")
        }

        fn generate_key_ownership_proof(
            _: sp_consensus_babe::Slot,
            _: sp_consensus_babe::AuthorityId,
        ) -> Option<sp_consensus_babe::OpaqueKeyOwnershipProof> {
            unreachable!("a runtime API executes on chain")
        }

        fn submit_report_equivocation_unsigned_extrinsic(
            _: sp_consensus_babe::EquivocationProof<<Block as traits::Block>::Header>,
            _: sp_consensus_babe::OpaqueKeyOwnershipProof,
        ) -> Option<()> {
            unreachable!("a runtime API executes on chain")
        }
    }

    impl sp_consensus_grandpa::GrandpaApi<Block> for Runtime {
        fn grandpa_authorities() -> sp_consensus_grandpa::LegacyAuthorityList {
            unreachable!("a runtime API executes on chain")
        }

        fn submit_report_equivocation_unsigned_extrinsic(
            _: sp_consensus_grandpa::EquivocationProof<<Block as traits::Block>::Hash, NumberFor<Block>>,
            _: sp_consensus_grandpa::OpaqueKeyOwnershipProof,
        ) -> Option<()> {
            unreachable!("a runtime API executes on chain")
        }

        fn generate_key_ownership_proof(
            _: sp_consensus_grandpa::SetId,
            _: sp_consensus_grandpa::AuthorityId,
        ) -> Option<sp_consensus_grandpa::OpaqueKeyOwnershipProof> {
            unreachable!("a runtime API executes on chain")
        }

        fn current_set_id() -> sp_consensus_grandpa::SetId {
            unreachable!("a runtime API executes on chain")
        }
    }

    impl sp_consensus_grandpa::PqGrandpaConsensusApi<Block> for Runtime {
        fn pq_aura_from_slot() -> Option<u64> {
            unreachable!("a runtime API executes on chain")
        }

        fn pq_grandpa_from_set_id() -> Option<sp_consensus_grandpa::SetId> {
            unreachable!("a runtime API executes on chain")
        }

        fn pq_grandpa_authorities() -> sp_consensus_grandpa::AuthorityList {
            unreachable!("a runtime API executes on chain")
        }
    }

    impl frame_system_rpc_runtime_api::AccountNonceApi<Block, AccountId32, u32> for Runtime {
        fn account_nonce(_: AccountId32) -> u32 {
            unreachable!("a runtime API executes on chain")
        }
    }
}
