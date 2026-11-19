use crate::rpc::eth::wire::{self, AccessListItem, AuthorizationListItem};
use serde::Deserialize;
use sp_core::{H160, U256};

/// A transaction to execute against the selected Finney state.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TransactionRequest {
    pub from: Option<H160>,
    pub to: Option<H160>,
    pub value: Option<U256>,
    pub nonce: Option<U256>,
    pub gas: Option<U256>,
    pub gas_price: Option<U256>,
    pub max_fee_per_gas: Option<U256>,
    pub max_priority_fee_per_gas: Option<U256>,
    #[serde(rename = "type")]
    pub _transaction_type: Option<U256>,
    #[serde(rename = "chainId", default, deserialize_with = "wire::chain_id")]
    pub _chain_id: Option<u64>,
    #[serde(flatten, deserialize_with = "wire::data")]
    pub data: Vec<u8>,
    pub access_list: Option<Vec<AccessListItem>>,
    pub authorization_list: Option<Vec<AuthorizationListItem>>,
}
