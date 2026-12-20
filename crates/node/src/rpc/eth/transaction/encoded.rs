//! JSON fields carried by the signed envelope, shared by pending and included transactions.
use ethereum::eip2930::TransactionSignature;
use ethereum::{AccessList, AuthorizationList, TransactionAction, TransactionV3};
use serde_json::{Map, Value, json};
use sp_core::{H160, H256, U256};

use crate::rpc::RpcError;
use crate::rpc::eth::EthError;

const SIGNATURE_LENGTH: usize = 65;

struct Terms<'envelope> {
    kind: u8,
    action: TransactionAction,
    nonce: U256,
    gas: U256,
    value: U256,
    input: &'envelope [u8],
    chain: Option<u64>,
}

pub(crate) struct Inclusion {
    pub block: H256,
    pub number: U256,
    pub position: u32,
    pub created: Option<H160>,
}

/// The terms and inclusion fields of a transaction whose sender and price are known.
/// Standalone pool transactions have no block coordinates or contract creation address.
pub(crate) fn fields(
    transaction: &TransactionV3,
    hash: &H256,
    included: Option<Inclusion>,
    price: &U256,
) -> Map<String, Value> {
    let Terms { kind, action, nonce, gas, value, input, chain } = terms(transaction);
    let destination = match action {
        TransactionAction::Call(to) => Some(to),
        TransactionAction::Create => None,
    };
    let mut fields = Map::from_iter([
        (String::from("type"), json!(U256::from(kind))),
        (String::from("hash"), json!(hash)),
        (String::from("blockHash"), json!(included.as_ref().map(|at| at.block))),
        (String::from("blockNumber"), json!(included.as_ref().map(|at| at.number))),
        (
            String::from("transactionIndex"),
            json!(included.as_ref().map(|at| U256::from(at.position))),
        ),
        (String::from("creates"), json!(included.and_then(|at| at.created))),
        (String::from("to"), json!(destination)),
        (String::from("nonce"), json!(nonce)),
        (String::from("value"), json!(value)),
        (String::from("gas"), json!(gas)),
        (String::from("gasPrice"), json!(price)),
        (String::from("input"), Value::String(sp_core::bytes::to_hex(input, false))),
    ]);
    if let Some(chain) = chain {
        drop(fields.insert(String::from("chainId"), json!(U256::from(chain))));
    }
    match transaction {
        TransactionV3::Legacy(envelope) => {
            fields.extend([
                (String::from("v"), json!(U256::from(envelope.signature.v()))),
                (
                    String::from("r"),
                    json!(U256::from_big_endian(envelope.signature.r().as_bytes())),
                ),
                (
                    String::from("s"),
                    json!(U256::from_big_endian(envelope.signature.s().as_bytes())),
                ),
            ]);
        }
        TransactionV3::EIP2930(envelope) => {
            typed(&mut fields, &envelope.signature, &envelope.access_list, None, None)
        }
        TransactionV3::EIP1559(envelope) => typed(
            &mut fields,
            &envelope.signature,
            &envelope.access_list,
            Some((&envelope.max_fee_per_gas, &envelope.max_priority_fee_per_gas)),
            None,
        ),
        TransactionV3::EIP7702(envelope) => typed(
            &mut fields,
            &envelope.signature,
            &envelope.access_list,
            Some((&envelope.max_fee_per_gas, &envelope.max_priority_fee_per_gas)),
            Some(&envelope.authorization_list),
        ),
    }
    fields
}

fn terms(transaction: &TransactionV3) -> Terms<'_> {
    match transaction {
        TransactionV3::Legacy(envelope) => Terms {
            kind: 0,
            action: envelope.action,
            nonce: envelope.nonce,
            gas: envelope.gas_limit,
            value: envelope.value,
            input: &envelope.input,
            chain: envelope.signature.chain_id(),
        },
        TransactionV3::EIP2930(envelope) => Terms {
            kind: 1,
            action: envelope.action,
            nonce: envelope.nonce,
            gas: envelope.gas_limit,
            value: envelope.value,
            input: &envelope.input,
            chain: Some(envelope.chain_id),
        },
        TransactionV3::EIP1559(envelope) => Terms {
            kind: 2,
            action: envelope.action,
            nonce: envelope.nonce,
            gas: envelope.gas_limit,
            value: envelope.value,
            input: &envelope.input,
            chain: Some(envelope.chain_id),
        },
        TransactionV3::EIP7702(envelope) => Terms {
            kind: 4,
            action: envelope.destination,
            nonce: envelope.nonce,
            gas: envelope.gas_limit,
            value: envelope.value,
            input: &envelope.data,
            chain: Some(envelope.chain_id),
        },
    }
}

fn typed(
    answer: &mut Map<String, Value>,
    sig: &TransactionSignature,
    access: &AccessList,
    fees: Option<(&U256, &U256)>,
    authorizations: Option<&AuthorizationList>,
) {
    let parity = U256::from(u8::from(sig.odd_y_parity()));
    answer.extend([
        (String::from("v"), json!(parity)),
        (String::from("yParity"), json!(parity)),
        (String::from("r"), json!(U256::from_big_endian(sig.r().as_bytes()))),
        (String::from("s"), json!(U256::from_big_endian(sig.s().as_bytes()))),
        (String::from("accessList"), json!(access)),
    ]);
    if let Some((cap, tip)) = fees {
        answer.extend([
            (String::from("maxFeePerGas"), json!(cap)),
            (String::from("maxPriorityFeePerGas"), json!(tip)),
        ]);
    }
    if let Some(list) = authorizations {
        drop(answer.insert(String::from("authorizationList"), json!(list)));
    }
}

/// The recovered sender and pending gas bid. Taking the transaction consumes its payload in
/// the signing message without copying its input, access list, or authorization list.
pub(crate) fn pending(transaction: TransactionV3) -> Result<Value, RpcError> {
    let (sig, price) = match &transaction {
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
    let mut fields = fields(&transaction, &transaction.hash(), None, &price);
    let message = match transaction {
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
    drop(
        fields.insert(
            String::from("from"),
            json!(H160::from(H256::from(sp_core::keccak_256(&public)))),
        ),
    );
    Ok(Value::Object(fields))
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
