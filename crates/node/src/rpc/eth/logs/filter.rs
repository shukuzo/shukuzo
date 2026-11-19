use crate::rpc::RpcError;
use crate::rpc::eth::wire::BlockNumberOrHash;
use core::fmt;
use core::marker::PhantomData;
use jsonrpsee::types::ErrorObjectOwned;
use serde::de::{DeserializeOwned, Error as _, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;
use sp_core::{H160, H256};

/// Frontier accepts at most this many entries in each variadic filter argument.
const MAX_ENTRIES: usize = 1024;

/// A filter's range and positional predicate. Omitted and null fields both mean unrestricted.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Filter {
    from_block: Option<BlockNumberOrHash>,
    to_block: Option<BlockNumberOrHash>,
    block_hash: Option<H256>,
    address: Option<List<H160>>,
    topics: Option<List<Option<List<Option<H256>>>>>,
}

impl Filter {
    pub(crate) const ALL: Self =
        Self { from_block: None, to_block: None, block_hash: None, address: None, topics: None };

    pub(crate) fn lower_bound(&self) -> Option<&BlockNumberOrHash> {
        self.from_block.as_ref()
    }

    pub(crate) fn upper_bound(&self) -> Option<&BlockNumberOrHash> {
        self.to_block.as_ref()
    }

    pub(crate) fn block_hash(&self) -> Option<&H256> {
        self.block_hash.as_ref()
    }

    pub(crate) fn validate_selectors(&self) -> Result<(), RpcError> {
        if self.block_hash.is_some() && (self.from_block.is_some() || self.to_block.is_some()) {
            return Err(RpcError::Refuse(Box::new(ErrorObjectOwned::owned(
                -32602,
                "Invalid params",
                Some("blockHash cannot be combined with fromBlock or toBlock"),
            ))));
        }
        Ok(())
    }

    /// Capacity retained beyond the filter itself, including nested topic alternatives.
    pub(crate) fn allocated(&self) -> usize {
        let address = self.address.as_ref().map(List::allocation).unwrap_or(0);
        let Some(topics) = &self.topics else { return address };
        topics
            .entries()
            .iter()
            .flatten()
            .map(List::allocation)
            .fold(address + topics.allocation(), usize::saturating_add)
    }

    /// Every array element after the first has a comma. A growing vector may hold twice
    /// its populated slots, or its initial four slots. Count separators in borrowed input
    /// before allocating; separators in an invalid string can only increase this bound.
    pub(crate) fn decode_limit(input: &str) -> usize {
        let slots = input.bytes().fold(0_usize, |slots, byte| match byte {
            b'[' => slots.saturating_add(6),
            b',' => slots.saturating_add(2),
            _ => slots,
        });
        slots.saturating_mul(size_of::<Option<List<Option<H256>>>>())
    }

    pub(crate) fn matches(&self, address: &H160, topics: &[H256]) -> bool {
        if self.address.as_ref().is_some_and(|addresses| !addresses.entries().contains(address)) {
            return false;
        }
        let Some(positions) = &self.topics else { return true };
        // An empty alternative yields no flattened predicates in Frontier's direct matcher.
        if positions.entries().iter().flatten().any(|choices| choices.entries().is_empty()) {
            return true;
        }
        positions.entries().iter().enumerate().all(|(index, position)| {
            position.as_ref().is_none_or(|choices| {
                choices
                    .entries()
                    .iter()
                    .any(|choice| choice.is_none_or(|hash| topics.get(index) == Some(&hash)))
            })
        })
    }
}

/// One value or an array of them. Inspect the borrowed JSON token before decoding the branch,
/// so nested topic arrays allocate only their own elements.
enum List<T> {
    One(T),
    Many(Vec<T>),
}

impl<T> List<T> {
    fn allocation(&self) -> usize {
        match self {
            Self::One(_) => 0,
            Self::Many(items) => items.capacity() * size_of::<T>(),
        }
    }

    fn entries(&self) -> &[T] {
        match self {
            Self::One(item) => core::slice::from_ref(item),
            Self::Many(items) => items,
        }
    }
}

impl<'de, T: DeserializeOwned> Deserialize<'de> for List<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = <&RawValue>::deserialize(deserializer)?.get();
        if raw.starts_with('[') {
            let mut reader = serde_json::Deserializer::from_str(raw);
            return reader.deserialize_seq(Entries(PhantomData)).map_err(D::Error::custom);
        }
        serde_json::from_str(raw).map(|item| Self::One(item)).map_err(D::Error::custom)
    }
}

struct Entries<T>(PhantomData<T>);

impl<'de, T: Deserialize<'de>> Visitor<'de> for Entries<T> {
    type Value = List<T>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a filter array of at most 1024 entries")
    }

    fn visit_seq<S: SeqAccess<'de>>(self, mut seq: S) -> Result<Self::Value, S::Error> {
        let mut entries = Vec::new();
        while entries.len() < MAX_ENTRIES {
            let Some(entry) = seq.next_element()? else { return Ok(List::Many(entries)) };
            entries.push(entry);
        }
        if seq.next_element::<serde::de::IgnoredAny>()?.is_some() {
            return Err(S::Error::custom("Invalid variadic value type: too big array"));
        }
        Ok(List::Many(entries))
    }
}
