use core::fmt;

use serde::de::{DeserializeSeed, Error, IgnoredAny, MapAccess, Visitor};
use serde::{Deserialize, Deserializer};
use sp_core::{H160, U256};

use crate::rpc::eth::wire::{self, AccessListItem, AuthorizationListItem, Bytes};

/// A transaction to execute against the selected Finney state.
pub(crate) struct TransactionRequest {
    pub from: Option<H160>,
    pub to: Option<H160>,
    pub value: Option<U256>,
    pub nonce: Option<U256>,
    pub gas: Option<U256>,
    pub gas_price: Option<U256>,
    pub max_fee_per_gas: Option<U256>,
    pub max_priority_fee_per_gas: Option<U256>,
    #[expect(dead_code, reason = "the decoder validates type before simulation")]
    pub transaction_type: Option<U256>,
    #[expect(dead_code, reason = "the decoder validates chainId before simulation")]
    pub chain_id: Option<u64>,
    pub data: Vec<u8>,
    pub access_list: Option<Vec<AccessListItem>>,
    pub authorization_list: Option<Vec<AuthorizationListItem>>,
}

#[derive(Clone, Copy)]
enum Field {
    From,
    To,
    Value,
    Nonce,
    Gas,
    GasPrice,
    MaxFeePerGas,
    MaxPriorityFeePerGas,
    Type,
    ChainId,
    Input,
    Data,
    AccessList,
    AuthorizationList,
}

struct FieldKey(Option<Field>);

struct FieldKeyVisitor;

impl Visitor<'_> for FieldKeyVisitor {
    type Value = FieldKey;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a transaction request field name")
    }

    fn visit_str<E: Error>(self, v: &str) -> Result<Self::Value, E> {
        let field = match v {
            "from" => Some(Field::From),
            "to" => Some(Field::To),
            "value" => Some(Field::Value),
            "nonce" => Some(Field::Nonce),
            "gas" => Some(Field::Gas),
            "gasPrice" => Some(Field::GasPrice),
            "maxFeePerGas" => Some(Field::MaxFeePerGas),
            "maxPriorityFeePerGas" => Some(Field::MaxPriorityFeePerGas),
            "type" => Some(Field::Type),
            "chainId" => Some(Field::ChainId),
            "input" => Some(Field::Input),
            "data" => Some(Field::Data),
            "accessList" => Some(Field::AccessList),
            "authorizationList" => Some(Field::AuthorizationList),
            _ => None,
        };
        Ok(FieldKey(field))
    }
}

impl<'de> Deserialize<'de> for FieldKey {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_identifier(FieldKeyVisitor)
    }
}

struct ChainId;

impl<'de> DeserializeSeed<'de> for ChainId {
    type Value = Option<u64>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        wire::chain_id(deserializer)
    }
}

#[derive(Default)]
enum FieldSlot<T> {
    #[default]
    Unset,
    Seen(Option<T>),
}

impl<T> FieldSlot<T> {
    fn set<E: Error>(&mut self, value: Option<T>, name: &'static str) -> Result<(), E> {
        if matches!(self, Self::Seen(_)) {
            return Err(E::duplicate_field(name));
        }
        *self = Self::Seen(value);
        Ok(())
    }

    fn into_option(self) -> Option<T> {
        match self {
            Self::Unset => None,
            Self::Seen(value) => value,
        }
    }
}

#[derive(Default)]
struct DecodedFields {
    from: FieldSlot<H160>,
    to: FieldSlot<H160>,
    value: FieldSlot<U256>,
    nonce: FieldSlot<U256>,
    gas: FieldSlot<U256>,
    gas_price: FieldSlot<U256>,
    max_fee_per_gas: FieldSlot<U256>,
    max_priority_fee_per_gas: FieldSlot<U256>,
    transaction_type: FieldSlot<U256>,
    chain_id: FieldSlot<u64>,
    input: FieldSlot<Bytes>,
    data: FieldSlot<Bytes>,
    access_list: FieldSlot<Vec<AccessListItem>>,
    authorization_list: FieldSlot<Vec<AuthorizationListItem>>,
}

impl DecodedFields {
    fn read_field<'de, A: MapAccess<'de>>(
        &mut self,
        field: Field,
        map: &mut A,
    ) -> Result<(), A::Error> {
        match field {
            Field::From => self.from.set(map.next_value()?, "from"),
            Field::To => self.to.set(map.next_value()?, "to"),
            Field::Value => self.value.set(map.next_value()?, "value"),
            Field::Nonce => self.nonce.set(map.next_value()?, "nonce"),
            Field::Gas => self.gas.set(map.next_value()?, "gas"),
            Field::GasPrice => self.gas_price.set(map.next_value()?, "gasPrice"),
            Field::MaxFeePerGas => self.max_fee_per_gas.set(map.next_value()?, "maxFeePerGas"),
            Field::MaxPriorityFeePerGas => {
                self.max_priority_fee_per_gas.set(map.next_value()?, "maxPriorityFeePerGas")
            }
            Field::Type => self.transaction_type.set(map.next_value()?, "type"),
            Field::ChainId => self.chain_id.set(map.next_value_seed(ChainId)?, "chainId"),
            Field::Input => self.input.set(map.next_value()?, "input"),
            Field::Data => self.data.set(map.next_value()?, "data"),
            Field::AccessList => self.access_list.set(map.next_value()?, "accessList"),
            Field::AuthorizationList => {
                self.authorization_list.set(map.next_value()?, "authorizationList")
            }
        }
    }

    fn finish<E: Error>(self) -> Result<TransactionRequest, E> {
        let input = self.input.into_option().map(Bytes::into_vec);
        let data = self.data.into_option().map(Bytes::into_vec);
        let data = match (input, data) {
            (Some(input), Some(data)) if input != data => {
                return Err(E::custom("Ambiguous value for `data` and `input`"));
            }
            (Some(bytes), _) | (None, Some(bytes)) => bytes,
            (None, None) => Vec::new(),
        };
        Ok(TransactionRequest {
            from: self.from.into_option(),
            to: self.to.into_option(),
            value: self.value.into_option(),
            nonce: self.nonce.into_option(),
            gas: self.gas.into_option(),
            gas_price: self.gas_price.into_option(),
            max_fee_per_gas: self.max_fee_per_gas.into_option(),
            max_priority_fee_per_gas: self.max_priority_fee_per_gas.into_option(),
            transaction_type: self.transaction_type.into_option(),
            chain_id: self.chain_id.into_option(),
            data,
            access_list: self.access_list.into_option(),
            authorization_list: self.authorization_list.into_option(),
        })
    }
}

struct TransactionRequestVisitor;

impl<'de> Visitor<'de> for TransactionRequestVisitor {
    type Value = TransactionRequest;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a transaction request object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut fields = DecodedFields::default();
        // Bound: consumes one map field per iteration until the JSON object closes.
        while let Some(FieldKey(field)) = map.next_key::<FieldKey>()? {
            match field {
                Some(known) => fields.read_field(known, &mut map)?,
                None => {
                    let _ = map.next_value::<IgnoredAny>()?;
                }
            }
        }
        fields.finish()
    }
}

impl<'de> Deserialize<'de> for TransactionRequest {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(TransactionRequestVisitor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transaction_request_skips_large_unknown_fields_without_ast_expansion() {
        let filler = "a".repeat(1 << 20);
        let json = format!(
            r#"{{"from":"0x0000000000000000000000000000000000000001","to":"0x0000000000000000000000000000000000000002","gas":"0x5208","value":"0x1","input":"0xdeadbeef","extra":{{"nested":["{filler}"]}}}}"#
        );
        let peak = shukuzo_test_utils::allocations::peak(1);
        let request: TransactionRequest = serde_json::from_str(&json).unwrap();
        let allocated = peak.bytes();
        drop(peak);
        assert_eq!(request.from, Some(H160::from_low_u64_be(1)));
        assert_eq!(request.to, Some(H160::from_low_u64_be(2)));
        assert_eq!(request.gas, Some(U256::from(21_000)));
        assert_eq!(request.data, vec![0xDE, 0xAD, 0xBE, 0xEF]);
        assert!(
            allocated < 64 << 10,
            "unknown 1 MiB field expanded to {allocated} heap bytes during deserialize"
        );
    }
}
