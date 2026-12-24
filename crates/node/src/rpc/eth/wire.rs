use serde::de::value::StringDeserializer;
use serde::de::{Error, MapAccess, Visitor};
use serde::{Deserialize, Deserializer};
use sp_core::{H160, H256, U256};

pub(crate) struct Bytes(Vec<u8>);

impl Bytes {
    pub(crate) fn into_vec(self) -> Vec<u8> {
        self.0
    }
}

impl<'de> Deserialize<'de> for Bytes {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        let Some(digits) = text.strip_prefix("0x").filter(|_| text.len().is_multiple_of(2)) else {
            return Err(D::Error::custom(
                "Invalid bytes format. Expected a 0x-prefixed hex string with even length",
            ));
        };
        rustc_hex::FromHex::from_hex(digits)
            .map(Self)
            .map_err(|error| D::Error::custom(format!("Invalid hex: {error}")))
    }
}

/// Length in bytes of a mining nonce.
const NONCE_LEN: usize = 8;

/// The mining nonce is parsed but has no work to identify on this node.
pub(crate) struct H64;

impl<'de> Deserialize<'de> for H64 {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        let hex = match text.strip_prefix("0x") {
            Some(hex) => hex,
            None => &text,
        };
        let mut bytes = [0; NONCE_LEN];
        hex::decode_to_slice(hex, &mut bytes).map_err(D::Error::custom)?;
        Ok(Self)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum BlockNumberOrHash {
    Number(u64),
    Hash {
        hash: H256,
        canonical: bool,
    },
    #[default]
    Latest,
    Earliest,
    Pending,
    Safe,
    Finalized,
}

impl<'de> Deserialize<'de> for BlockNumberOrHash {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(BlockNumberOrHashVisitor)
    }
}

struct BlockNumberOrHashVisitor;

impl<'de> Visitor<'de> for BlockNumberOrHashVisitor {
    type Value = BlockNumberOrHash;

    fn expecting(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter.write_str("a block number, block selector object or block tag")
    }

    fn visit_str<E: Error>(self, v: &str) -> Result<Self::Value, E> {
        match v {
            "latest" => Ok(BlockNumberOrHash::Latest),
            "earliest" => Ok(BlockNumberOrHash::Earliest),
            "pending" => Ok(BlockNumberOrHash::Pending),
            "safe" => Ok(BlockNumberOrHash::Safe),
            "finalized" => Ok(BlockNumberOrHash::Finalized),
            _ if v.starts_with("0x") => number(v)
                .map(BlockNumberOrHash::Number)
                .map_err(|error| E::custom(format_args!("Invalid block number: {error}"))),
            _ => {
                let Ok(block) = v.parse() else {
                    return Err(E::custom(
                        "Invalid block number: non-decimal or missing 0x prefix",
                    ));
                };
                Ok(BlockNumberOrHash::Number(block))
            }
        }
    }

    fn visit_u64<E: Error>(self, v: u64) -> Result<Self::Value, E> {
        Ok(BlockNumberOrHash::Number(v))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let (mut number, mut hash, mut canonical) = (None, None, None);
        // Bound: Consume one selector field per pass until the object ends.
        while let Some(field) = map.next_key::<String>()? {
            match field.as_str() {
                "blockNumber" => {
                    let text = map.next_value::<String>()?;
                    let Some(hex) = text.strip_prefix("0x") else {
                        return Err(A::Error::custom("Invalid block number: missing 0x prefix"));
                    };
                    let value = u64::from_str_radix(hex, 16).map_err(A::Error::custom)?;
                    if number.replace(value).is_some() {
                        return Err(A::Error::duplicate_field("blockNumber"));
                    }
                }
                "blockHash" => {
                    if hash.replace(map.next_value::<H256>()?).is_some() {
                        return Err(A::Error::duplicate_field("blockHash"));
                    }
                }
                "requireCanonical" => {
                    if canonical.replace(map.next_value::<bool>()?).is_some() {
                        return Err(A::Error::duplicate_field("requireCanonical"));
                    }
                }
                _ => {
                    return Err(A::Error::unknown_field(
                        &field,
                        &["blockNumber", "blockHash", "requireCanonical"],
                    ));
                }
            }
        }
        match (number, hash) {
            (Some(number), None) => Ok(BlockNumberOrHash::Number(number)),
            (None, Some(hash)) => {
                Ok(BlockNumberOrHash::Hash { hash, canonical: canonical.unwrap_or(false) })
            }
            (None, None) | (Some(_), Some(_)) => Err(A::Error::custom("Invalid block selector")),
        }
    }
}

fn number(text: &str) -> Result<u64, core::num::ParseIntError> {
    match text.strip_prefix("0x") {
        Some(hex) => u64::from_str_radix(hex, 16),
        None => text.parse(),
    }
}

pub(crate) struct Index(usize);

impl Index {
    pub(crate) fn get(&self) -> usize {
        self.0
    }
}

struct IndexVisitor;

impl<'de> Deserialize<'de> for Index {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(IndexVisitor)
    }
}

impl Visitor<'_> for IndexVisitor {
    type Value = Index;

    fn expecting(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter.write_str("a hex-encoded or decimal index")
    }

    fn visit_str<E: Error>(self, v: &str) -> Result<Index, E> {
        self.visit_u64(
            number(v).map_err(|error| E::custom(format_args!("Invalid index: {error}")))?,
        )
    }

    fn visit_u64<E: Error>(self, v: u64) -> Result<Index, E> {
        usize::try_from(v).map(Index).map_err(E::custom)
    }
}

#[derive(Deserialize)]
pub(crate) struct HashParams {
    pub hash: H256,
}

#[derive(Deserialize)]
pub(crate) struct NumberParams {
    pub number: BlockNumberOrHash,
}

#[derive(Deserialize)]
pub(crate) struct NumberOrHashParams {
    #[serde(alias = "numberOrHash")]
    pub number_or_hash: BlockNumberOrHash,
}

#[derive(Deserialize)]
pub(crate) struct HashIndexParams {
    pub hash: H256,
    pub index: Index,
}

#[derive(Deserialize)]
pub(crate) struct NumberIndexParams {
    #[serde(alias = "numberOrHash")]
    pub number_or_hash: BlockNumberOrHash,
    pub index: Index,
}

mod request;

pub(crate) use request::TransactionRequest;

fn chain_id<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<u64>, D::Error> {
    let Some(text) = Option::<String>::deserialize(deserializer)? else { return Ok(None) };
    let width = match text.strip_prefix("0x") {
        Some(hex) => hex.len(),
        None => text.len(),
    };
    if !(1..=16).contains(&width) {
        return Err(D::Error::custom("chainId must contain 1 to 16 hexadecimal digits"));
    }
    U256::deserialize(StringDeserializer::<D::Error>::new(text)).map(|value| Some(value.as_u64()))
}

#[derive(Deserialize, parity_scale_codec::Encode)]
pub(crate) struct AccessListItem {
    #[serde(rename = "address")]
    address: H160,
    #[serde(rename = "storageKeys")]
    storage_keys: Vec<H256>,
}

#[derive(Deserialize, parity_scale_codec::Encode)]
pub(crate) struct AuthorizationListItem {
    #[serde(rename = "chainId")]
    chain_id: u64,
    #[serde(rename = "address")]
    address: H160,
    #[serde(rename = "nonce")]
    nonce: U256,
    #[serde(rename = "yParity")]
    y_parity: bool,
    #[serde(rename = "r")]
    signature_r: H256,
    #[serde(rename = "s")]
    signature_s: H256,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn block_selector_parses_all_valid_spellings_and_rejects_malformed_inputs() {
        let hash = H256::repeat_byte(7);
        let hash_hex = format!("{hash:#x}");
        for (input, expected) in [
            (r#""latest""#.to_owned(), BlockNumberOrHash::Latest),
            (r#""earliest""#.to_owned(), BlockNumberOrHash::Earliest),
            (r#""pending""#.to_owned(), BlockNumberOrHash::Pending),
            (r#""safe""#.to_owned(), BlockNumberOrHash::Safe),
            (r#""finalized""#.to_owned(), BlockNumberOrHash::Finalized),
            ("0".to_owned(), BlockNumberOrHash::Number(0)),
            (u64::MAX.to_string(), BlockNumberOrHash::Number(u64::MAX)),
            (r#""42""#.to_owned(), BlockNumberOrHash::Number(42)),
            (r#""0x2a""#.to_owned(), BlockNumberOrHash::Number(42)),
            (r#"{"blockNumber":"0x2a"}"#.to_owned(), BlockNumberOrHash::Number(42)),
            (
                r#"{"blockNumber":"0x2a","requireCanonical":true}"#.to_owned(),
                BlockNumberOrHash::Number(42),
            ),
            (
                format!(r#"{{"blockHash":"{hash_hex}"}}"#),
                BlockNumberOrHash::Hash { hash, canonical: false },
            ),
            (
                format!(r#"{{"blockHash":"{hash_hex}","requireCanonical":true}}"#),
                BlockNumberOrHash::Hash { hash, canonical: true },
            ),
            (
                format!(r#"{{"requireCanonical":true,"blockHash":"{hash_hex}"}}"#),
                BlockNumberOrHash::Hash { hash, canonical: true },
            ),
        ] {
            let parsed: BlockNumberOrHash = serde_json::from_str(&input).unwrap();
            assert_eq!(parsed, expected, "{input}");
        }

        for (input, prefix) in [
            ("null", ""),
            ("-1", ""),
            ("1.5", ""),
            (r#""unknown""#, "Invalid block number"),
            ("{}", "Invalid block selector"),
            (r#"{"blockNumber":"42"}"#, "Invalid block number: missing 0x prefix"),
            (r#"{"unknown":"0x1"}"#, "unknown field `unknown`"),
            (r#"{"$serde_json::private::Number":"2"}"#, "unknown field"),
            (
                &format!(r#"{{"blockHash":"{hash_hex}","blockNumber":"0x1"}}"#),
                "Invalid block selector",
            ),
            (
                &format!(r#"{{"blockNumber":"0x1","blockHash":"{hash_hex}"}}"#),
                "Invalid block selector",
            ),
            (&format!(r#"{{"blockHash":"{hash_hex}","requireCanonical":"true"}}"#), "invalid type"),
            (r#"{"blockNumber":"0x1","blockNumber":"0x2"}"#, "duplicate field `blockNumber`"),
            (
                &format!(r#"{{"blockHash":"{hash_hex}","blockHash":"{hash_hex}"}}"#),
                "duplicate field `blockHash`",
            ),
            (
                &format!(
                    r#"{{"blockHash":"{hash_hex}","requireCanonical":false,"requireCanonical":true}}"#
                ),
                "duplicate field `requireCanonical`",
            ),
        ] {
            let error = serde_json::from_str::<BlockNumberOrHash>(input).unwrap_err().to_string();
            assert!(error.starts_with(prefix), "{input}: {error}");
        }

        // Invalid value on the first occurrence fails before the duplicate check runs.
        for input in [
            r#"{"blockNumber":"invalid","blockNumber":"0x1"}"#,
            r#"{"blockNumber":false,"blockNumber":"0x1"}"#,
            &format!(r#"{{"blockHash":"invalid","blockHash":"{hash_hex}"}}"#),
            &format!(
                r#"{{"blockHash":"{hash_hex}","requireCanonical":"invalid","requireCanonical":true}}"#
            ),
        ] {
            let error = serde_json::from_str::<BlockNumberOrHash>(input).unwrap_err().to_string();
            assert!(!error.starts_with("duplicate field"), "{input}: {error}");
        }
    }

    #[test]
    fn index_parses_decimal_and_hex_and_rejects_invalid_shapes() {
        for (input, expected) in [("0", 0), (r#""0""#, 0), (r#""0x0""#, 0), (r#""0x2a""#, 42)] {
            assert_eq!(serde_json::from_str::<Index>(input).unwrap().get(), expected, "{input}");
        }
        for input in [
            "-1",
            "1.5",
            r#""0xg""#,
            r#""bad""#,
            r#""0x10000000000000000""#,
            r#"{"$serde_json::private::Number":"1"}"#,
        ] {
            assert!(serde_json::from_str::<Index>(input).is_err(), "{input}");
        }
    }
}
