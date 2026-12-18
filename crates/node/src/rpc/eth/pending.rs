//! The initialized state used by pending calls and account reads.
use frame_decode::constants::ConstantTypeInfo as _;
use frame_metadata::RuntimeMetadata;
use parity_scale_codec::{DecodeAll as _, Encode as _};
use sc_transaction_pool_api::InPoolTransaction as _;
use shukuzo_core::block::Header;
use sp_consensus_babe::digests::{CompatibleDigestItem as _, PreDigest, SecondaryPlainPreDigest};
use sp_consensus_babe::{BabeConfiguration, BabeConfigurationV1, Slot, SlotDuration};
use sp_inherents::{InherentData, InherentDataProvider as _};
use sp_runtime::generic::DigestItem;
use sp_runtime::traits::Header as _;
use sp_runtime::{ApplyExtrinsicResult, Digest, ExtrinsicInclusionMode, OpaqueExtrinsic};
use sp_state_machine::Backend as _;

use crate::pool::Ready;
use crate::rpc::RpcError;
use crate::rpc::eth::EthError;
use crate::rpc::eth::runtime::Execution;
use crate::service::engines;

const CORE_WITH_INCLUSION_MODE: u32 = 5;
pub(crate) fn apply(
    state: &mut Execution<'_>,
    timing: &Timing,
    ready: &Ready,
    shield: stp_shield::ShieldKeystorePtr,
) -> Result<(), RpcError> {
    let (digest, data) = timing.inherents(shield)?;
    let (parent_number, parent) = state.selection().at();
    let Some(number) = parent_number.checked_add(1) else {
        return Err(crate::rpc::eth::runtime::error("pending block number overflows"));
    };
    let header =
        Header::new(number, sp_core::H256::zero(), sp_core::H256::zero(), parent, digest).encode();
    let inclusion = if state
        .if_present::<()>("EthereumRuntimeRPCApi_initialize_pending_block", &header)?
        .is_some()
    {
        ExtrinsicInclusionMode::AllExtrinsics
    } else if state.api(b"Core").is_some_and(|version| version >= CORE_WITH_INCLUSION_MODE) {
        state.execute("Core_initialize_block", &header)?
    } else {
        state.execute::<()>("Core_initialize_block", &header)?;
        ExtrinsicInclusionMode::AllExtrinsics
    };
    let inherent: Vec<OpaqueExtrinsic> =
        state.discard(|state| state.execute("BlockBuilder_inherent_extrinsics", &data.encode()))?;
    for ext in &inherent {
        apply_one(state, ext)?;
    }
    if matches!(inclusion, ExtrinsicInclusionMode::AllExtrinsics) {
        for tx in ready.transactions() {
            apply_one(state, tx.data())?;
        }
    }
    Ok(())
}

fn apply_one(state: &mut Execution<'_>, ext: &OpaqueExtrinsic) -> Result<(), RpcError> {
    state.changes().start_transaction();
    let result =
        state.execute::<ApplyExtrinsicResult>("BlockBuilder_apply_extrinsic", &ext.encode());
    if matches!(result, Ok(Ok(_))) {
        state.changes().commit_transaction().expect("the host opened the extrinsic transaction");
    } else {
        state.changes().rollback_transaction().expect("the host opened the extrinsic transaction");
    }
    result.map(|_| ())
}

pub(crate) struct Timing {
    babe: bool,
    slot: Slot,
    timestamp: sp_timestamp::Timestamp,
    reusable: bool,
}

impl Timing {
    pub(crate) fn reusable_slot(&self) -> Option<Slot> {
        if self.reusable { Some(self.slot) } else { None }
    }

    fn inherents(
        &self,
        keystore: stp_shield::ShieldKeystorePtr,
    ) -> Result<(Digest, InherentData), RpcError> {
        let shield = stc_shield::InherentDataProvider::new(keystore);
        let (item, data) = if self.babe {
            let timestamp = sp_timestamp::InherentDataProvider::new(self.timestamp);
            let slot = sp_consensus_babe::inherents::InherentDataProvider::new(self.slot);
            let item =
                DigestItem::babe_pre_digest(PreDigest::SecondaryPlain(SecondaryPlainPreDigest {
                    slot: self.slot,
                    authority_index: 0,
                }));
            (item, futures::executor::block_on((slot, timestamp, shield).create_inherent_data()))
        } else {
            let item = <DigestItem as sp_consensus_aura::digests::CompatibleDigestItem<
                sp_consensus_aura::sr25519::AuthoritySignature,
            >>::aura_pre_digest(self.slot);
            let (slot, timestamp) = engines::slot_time(self.slot, self.timestamp);
            (item, futures::executor::block_on((slot, timestamp, shield).create_inherent_data()))
        };
        Ok((Digest { logs: vec![item] }, data.map_err(crate::rpc::eth::runtime::error)?))
    }
}

pub(crate) fn timing(
    state: &mut Execution<'_>,
    parent_header: &Header,
    now: u64,
) -> Result<Timing, RpcError> {
    let babe = engines::is_babe_digest(parent_header);
    let duration = if babe {
        match state.api(b"BabeApi") {
            Some(1) => {
                state.execute::<BabeConfigurationV1>("BabeApi_configuration", &[])?.slot_duration
            }
            Some(_) => {
                state.execute::<BabeConfiguration>("BabeApi_configuration", &[])?.slot_duration
            }
            None => return Err(RpcError::from(EthError::PendingState)),
        }
    } else if state.api(b"AuraApi").is_some() {
        state
            .selection()
            .code()
            .aura_slot_duration()
            .map_err(crate::rpc::eth::runtime::error)?
            .as_millis()
    } else {
        return Err(RpcError::from(EthError::PendingState));
    };
    if duration == 0 {
        return Err(crate::rpc::eth::runtime::error("consensus slot duration is zero"));
    }
    let predicted = now.saturating_add(duration);
    let slot_start = predicted - predicted % duration;
    let reusable = earliest_timestamp(state)? <= slot_start;
    let timestamp = sp_timestamp::Timestamp::new(if reusable { slot_start } else { predicted });
    let slot = Slot::from_timestamp(timestamp, SlotDuration::from_millis(duration));
    Ok(Timing { babe, slot, timestamp, reusable })
}

fn earliest_timestamp(state: &Execution<'_>) -> Result<u64, RpcError> {
    let metadata = state.selection().code().metadata().map_err(crate::rpc::eth::runtime::error)?;
    let metadata = &metadata.original().1;
    let constant = match metadata {
        RuntimeMetadata::V14(version) => version.constant_info("Timestamp", "MinimumPeriod"),
        RuntimeMetadata::V15(version) => version.constant_info("Timestamp", "MinimumPeriod"),
        RuntimeMetadata::V16(version) => version.constant_info("Timestamp", "MinimumPeriod"),
        RuntimeMetadata::V0(_)
        | RuntimeMetadata::V1(_)
        | RuntimeMetadata::V2(_)
        | RuntimeMetadata::V3(_)
        | RuntimeMetadata::V4(_)
        | RuntimeMetadata::V5(_)
        | RuntimeMetadata::V6(_)
        | RuntimeMetadata::V7(_)
        | RuntimeMetadata::V8(_)
        | RuntimeMetadata::V9(_)
        | RuntimeMetadata::V10(_)
        | RuntimeMetadata::V11(_)
        | RuntimeMetadata::V12(_)
        | RuntimeMetadata::V13(_) => {
            return Err(crate::rpc::eth::runtime::error("runtime metadata before V14"));
        }
    }
    .map_err(crate::rpc::eth::runtime::error)?;
    let mut constant_bytes = constant.bytes;
    let minimum = u64::decode_all(&mut constant_bytes).map_err(crate::rpc::eth::runtime::error)?;
    let key = [sp_core::hashing::twox_128(b"Timestamp"), sp_core::hashing::twox_128(b"Now")];
    let stored = state
        .captured()
        .state
        .storage(key.as_flattened())
        .map_err(crate::rpc::eth::runtime::error)?;
    let parent = match stored {
        Some(bytes) => {
            u64::decode_all(&mut bytes.as_slice()).map_err(crate::rpc::eth::runtime::error)?
        }
        // Timestamp.Now uses ValueQuery, with zero before the first timestamp inherent.
        None => 0,
    };
    // reason: the sum is only compared with a slot start, which a saturated sum exceeds as the
    // true sum would.
    Ok(parent.saturating_add(minimum))
}
