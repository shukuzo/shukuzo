use parity_scale_codec::Encode;
use scale_info::TypeInfo;
use sp_core::crypto::AccountId32;

#[derive(Encode, TypeInfo)]
pub(crate) enum Transfers {
    #[codec(index = 4)]
    Transfer { from: AccountId32, to: AccountId32, amount: u64 },
    #[codec(index = 5)]
    Endowed(Option<AccountId32>),
}

#[derive(Encode, TypeInfo)]
pub(crate) enum RuntimeEvent {
    #[codec(index = 9)]
    Balances(Transfers),
}

#[derive(Encode, TypeInfo)]
pub(crate) enum Phase {
    ApplyExtrinsic(u32),
    Finalization,
    Initialization,
}

#[derive(Encode, TypeInfo)]
pub(crate) enum Outer {
    Balances(Transfer),
}

#[derive(Encode, TypeInfo)]
pub(crate) enum Transfer {
    Empty,
    Paid(AccountId32),
}

#[derive(Encode, TypeInfo)]
pub(crate) enum Nested {
    #[codec(index = 1)]
    Contains(Outer),
}

#[derive(Encode, TypeInfo)]
pub(crate) enum LargeLedger {
    #[codec(index = 2)]
    Store(Vec<u8>),
}

#[derive(Encode, TypeInfo)]
pub(crate) enum LargeCall {
    #[codec(index = 7)]
    Ledger(LargeLedger),
}

#[derive(Encode, TypeInfo)]
pub(crate) enum PreFrontierEvent {
    Balances(Transfers),
}

#[derive(Encode, TypeInfo)]
pub(crate) struct PreFrontierRecord {
    pub phase: Phase,
    pub event: PreFrontierEvent,
    pub topics: Vec<[u8; 32]>,
}

#[derive(Encode, TypeInfo)]
pub(crate) struct EvmLog {
    pub address: sp_core::H160,
}

#[derive(Encode, TypeInfo)]
pub(crate) enum EthereumEvent {
    Executed { from: sp_core::H160, to: sp_core::H160 },
}

#[derive(Encode, TypeInfo)]
pub(crate) enum EvmEvent {
    Log { log: EvmLog },
}

#[derive(Encode, TypeInfo)]
#[expect(dead_code, reason = "Balances remains in post-Frontier metadata even if not emitted")]
pub(crate) enum PostFrontierEvent {
    Balances(Transfers),
    Ethereum(EthereumEvent),
    Evm(EvmEvent),
}

#[derive(Encode, TypeInfo)]
pub(crate) struct PostFrontierRecord {
    pub phase: Phase,
    pub event: PostFrontierEvent,
    pub topics: Vec<[u8; 32]>,
}

#[derive(Encode, TypeInfo)]
pub(crate) enum MultisigEvent {
    NewMultisig(AccountId32),
    MultisigApproval(AccountId32),
    MultisigExecuted(AccountId32),
    MultisigCancelled(AccountId32),
}

// 65 variants so `pallet = 'Big'` triggers `Selected::Broad` (> 64 variants) in `N`.
#[derive(Encode, TypeInfo)]
#[expect(dead_code, reason = "variants exist to exceed MAX_TAGS in metadata")]
pub(crate) enum BigEvent {
    V00(AccountId32),
    V01,
    V02,
    V03,
    V04,
    V05,
    V06,
    V07,
    V08,
    V09,
    V10,
    V11,
    V12,
    V13,
    V14,
    V15,
    V16,
    V17,
    V18,
    V19,
    V20,
    V21,
    V22,
    V23,
    V24,
    V25,
    V26,
    V27,
    V28,
    V29,
    V30,
    V31,
    V32,
    V33,
    V34,
    V35,
    V36,
    V37,
    V38,
    V39,
    V40,
    V41,
    V42,
    V43,
    V44,
    V45,
    V46,
    V47,
    V48,
    V49,
    V50,
    V51,
    V52,
    V53,
    V54,
    V55,
    V56,
    V57,
    V58,
    V59,
    V60,
    V61,
    V62,
    V63,
    V64(AccountId32),
}

#[derive(Encode, TypeInfo)]
pub(crate) enum MultiEventV1 {
    Balances(Transfers),
}

#[derive(Encode, TypeInfo)]
pub(crate) struct MultiRecordV1 {
    pub phase: Phase,
    pub event: MultiEventV1,
    pub topics: Vec<[u8; 32]>,
}

#[derive(Encode, TypeInfo)]
pub(crate) enum MultiEventV2 {
    Multisig(MultisigEvent),
    Balances(Transfers),
    Big(BigEvent),
}

#[derive(Encode, TypeInfo)]
pub(crate) struct MultiRecordV2 {
    pub phase: Phase,
    pub event: MultiEventV2,
    pub topics: Vec<[u8; 32]>,
}

#[derive(Encode, TypeInfo)]
pub(crate) enum ProxyCall {
    #[codec(index = 0)]
    Proxy(u32),
    #[codec(index = 1)]
    ProxyAnnounced(u32),
    #[codec(index = 2)]
    Other(u32),
}

#[derive(Encode, TypeInfo)]
pub(crate) enum UtilityCall {
    #[codec(index = 0)]
    Batch(Vec<MultiCall>),
}

#[derive(Encode, TypeInfo)]
pub(crate) enum MultiCall {
    #[codec(index = 3)]
    Proxy(ProxyCall),
    #[codec(index = 4)]
    Utility(UtilityCall),
}

#[derive(Encode, TypeInfo)]
pub(crate) struct EvmTopicLog {
    pub address: sp_core::H160,
    pub topics: Vec<sp_core::H256>,
}

#[derive(Encode, TypeInfo)]
pub(crate) enum EthereumTopicEvent {
    Executed { from: sp_core::H160, to: sp_core::H160, transaction_hash: sp_core::H256 },
}

#[derive(Encode, TypeInfo)]
pub(crate) enum EvmTopicEvent {
    Log { log: EvmTopicLog },
}

#[derive(Encode, TypeInfo)]
#[expect(dead_code, reason = "Balances remains in Frontier metadata even if not emitted")]
#[expect(
    clippy::upper_case_acronyms,
    reason = "matches Substrate Frontier RuntimeEvent::EVM variant spelling"
)]
pub(crate) enum EvmOuterEvent {
    Balances(Transfers),
    Ethereum(EthereumTopicEvent),
    EVM(EvmTopicEvent),
}

#[derive(Encode, TypeInfo)]
pub(crate) struct EvmTopicRecord {
    pub phase: Phase,
    pub event: EvmOuterEvent,
    pub topics: Vec<[u8; 32]>,
}
