//! JSON fields carried by the signed envelope, shared by pending and included transactions.
use ethereum::eip2930::TransactionSignature;
use ethereum::{AccessList, AuthorizationList, TransactionAction, TransactionV3};
use serde::Serialize;
use serde_json::value::RawValue;
use sp_core::{H160, H256, U256};

use crate::rpc::eth::EthError;
use crate::rpc::{Hex, RpcError};

const SIGNATURE_LENGTH: usize = 65;

struct Terms<'envelope> {
    kind: u8,
    action: TransactionAction,
    nonce: U256,
    gas: U256,
    value: U256,
    input: Hex<&'envelope [u8]>,
    chain: Option<u64>,
}

pub(crate) struct Inclusion {
    pub block: H256,
    pub number: U256,
    pub position: u32,
    pub created: Option<H160>,
}

/// A transaction in an answer. One from the pool has no block coordinates and no contract
/// creation address.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Row<'envelope> {
    #[serde(rename = "type")]
    kind: U256,
    hash: H256,
    block_hash: Option<H256>,
    block_number: Option<U256>,
    transaction_index: Option<U256>,
    creates: Option<H160>,
    to: Option<H160>,
    nonce: U256,
    value: U256,
    gas: U256,
    gas_price: U256,
    input: Hex<&'envelope [u8]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    chain_id: Option<U256>,
    #[serde(flatten)]
    signed: Signed<'envelope>,
    from: H160,
}

/// The signature, and the terms only typed envelopes carry.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Signed<'envelope> {
    #[serde(rename = "v")]
    recovery: U256,
    #[serde(skip_serializing_if = "Option::is_none")]
    y_parity: Option<U256>,
    #[serde(rename = "r")]
    first: U256,
    #[serde(rename = "s")]
    second: U256,
    #[serde(skip_serializing_if = "Option::is_none")]
    access_list: Option<&'envelope AccessList>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_fee_per_gas: Option<U256>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_priority_fee_per_gas: Option<U256>,
    #[serde(skip_serializing_if = "Option::is_none")]
    authorization_list: Option<&'envelope AuthorizationList>,
}

/// The row of a transaction whose sender and price are known.
pub(crate) fn row<'envelope>(
    transaction: &'envelope TransactionV3,
    hash: &H256,
    included: Option<Inclusion>,
    price: &U256,
    from: &H160,
) -> Row<'envelope> {
    let Terms { kind, action, nonce, gas, value, input, chain } = terms(transaction);
    let to = match action {
        TransactionAction::Call(to) => Some(to),
        TransactionAction::Create => None,
    };
    let signed = match transaction {
        TransactionV3::Legacy(envelope) => Signed {
            recovery: U256::from(envelope.signature.v()),
            y_parity: None,
            first: U256::from_big_endian(envelope.signature.r().as_bytes()),
            second: U256::from_big_endian(envelope.signature.s().as_bytes()),
            access_list: None,
            max_fee_per_gas: None,
            max_priority_fee_per_gas: None,
            authorization_list: None,
        },
        TransactionV3::EIP2930(envelope) => typed(&envelope.signature, &envelope.access_list),
        TransactionV3::EIP1559(envelope) => {
            let mut signed = typed(&envelope.signature, &envelope.access_list);
            signed.max_fee_per_gas = Some(envelope.max_fee_per_gas);
            signed.max_priority_fee_per_gas = Some(envelope.max_priority_fee_per_gas);
            signed
        }
        TransactionV3::EIP7702(envelope) => {
            let mut signed = typed(&envelope.signature, &envelope.access_list);
            signed.max_fee_per_gas = Some(envelope.max_fee_per_gas);
            signed.max_priority_fee_per_gas = Some(envelope.max_priority_fee_per_gas);
            signed.authorization_list = Some(&envelope.authorization_list);
            signed
        }
    };
    Row {
        kind: U256::from(kind),
        hash: *hash,
        block_hash: included.as_ref().map(|at| at.block),
        block_number: included.as_ref().map(|at| at.number),
        transaction_index: included.as_ref().map(|at| U256::from(at.position)),
        creates: included.and_then(|at| at.created),
        to,
        nonce,
        value,
        gas,
        gas_price: *price,
        input,
        chain_id: chain.map(U256::from),
        signed,
        from: *from,
    }
}

fn terms(transaction: &TransactionV3) -> Terms<'_> {
    match transaction {
        TransactionV3::Legacy(envelope) => Terms {
            kind: 0,
            action: envelope.action,
            nonce: envelope.nonce,
            gas: envelope.gas_limit,
            value: envelope.value,
            input: Hex(&envelope.input),
            chain: envelope.signature.chain_id(),
        },
        TransactionV3::EIP2930(envelope) => Terms {
            kind: 1,
            action: envelope.action,
            nonce: envelope.nonce,
            gas: envelope.gas_limit,
            value: envelope.value,
            input: Hex(&envelope.input),
            chain: Some(envelope.chain_id),
        },
        TransactionV3::EIP1559(envelope) => Terms {
            kind: 2,
            action: envelope.action,
            nonce: envelope.nonce,
            gas: envelope.gas_limit,
            value: envelope.value,
            input: Hex(&envelope.input),
            chain: Some(envelope.chain_id),
        },
        TransactionV3::EIP7702(envelope) => Terms {
            kind: 4,
            action: envelope.destination,
            nonce: envelope.nonce,
            gas: envelope.gas_limit,
            value: envelope.value,
            input: Hex(&envelope.data),
            chain: Some(envelope.chain_id),
        },
    }
}

fn typed<'envelope>(
    sig: &TransactionSignature,
    access: &'envelope AccessList,
) -> Signed<'envelope> {
    let parity = U256::from(u8::from(sig.odd_y_parity()));
    Signed {
        recovery: parity,
        y_parity: Some(parity),
        first: U256::from_big_endian(sig.r().as_bytes()),
        second: U256::from_big_endian(sig.s().as_bytes()),
        access_list: Some(access),
        max_fee_per_gas: None,
        max_priority_fee_per_gas: None,
        authorization_list: None,
    }
}

/// A pool transaction with its recovered sender and pending gas bid.
pub(crate) fn pending(transaction: &TransactionV3) -> Result<Box<RawValue>, RpcError> {
    let (sig, price) = match transaction {
        TransactionV3::Legacy(envelope) => (
            signature(
                envelope.signature.r(),
                envelope.signature.s(),
                envelope.signature.standard_v(),
            ),
            envelope.gas_price,
        ),
        TransactionV3::EIP2930(envelope) => {
            (typed_signature(&envelope.signature), envelope.gas_price)
        }
        TransactionV3::EIP1559(envelope) => {
            (typed_signature(&envelope.signature), envelope.max_fee_per_gas)
        }
        TransactionV3::EIP7702(envelope) => {
            (typed_signature(&envelope.signature), envelope.max_fee_per_gas)
        }
    };
    let message = match transaction.clone() {
        TransactionV3::Legacy(envelope) => envelope.to_message().hash(),
        TransactionV3::EIP2930(envelope) => envelope.to_message().hash(),
        TransactionV3::EIP1559(envelope) => envelope.to_message().hash(),
        TransactionV3::EIP7702(envelope) => envelope.to_message().hash(),
    };
    let Ok(public) = sp_io::crypto::secp256k1_ecdsa_recover(&sig, &message.0) else {
        return Err(RpcError::from(EthError::Internal(
            "Ethereum transaction signature does not recover a sender",
        )));
    };
    let from = H160::from(H256::from(sp_core::keccak_256(&public)));
    serde_json::value::to_raw_value(&row(transaction, &transaction.hash(), None, &price, &from))
        .map_err(RpcError::Encode)
}

fn typed_signature(sig: &TransactionSignature) -> [u8; SIGNATURE_LENGTH] {
    signature(sig.r(), sig.s(), u8::from(sig.odd_y_parity()))
}

fn signature(r_bytes: &H256, s_bytes: &H256, parity: u8) -> [u8; SIGNATURE_LENGTH] {
    let mut bytes = [0_u8; SIGNATURE_LENGTH];
    let [parts @ .., last] = &mut bytes;
    // reason: the signature has two 32-byte scalars before its parity byte.
    for (part, scalar) in parts.as_chunks_mut::<32>().0.iter_mut().zip([r_bytes, s_bytes]) {
        *part = scalar.0;
    }
    *last = parity;
    bytes
}
