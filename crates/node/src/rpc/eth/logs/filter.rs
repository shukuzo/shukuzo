use core::fmt;
use core::marker::PhantomData;

use jsonrpsee::types::ErrorObjectOwned;
use serde::de::{DeserializeOwned, DeserializeSeed, Error as _, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;
use sp_core::{H160, H256};

use crate::rpc::RpcError;
use crate::rpc::eth::wire::BlockNumberOrHash;

/// Frontier accepts at most this many entries in each variadic filter argument (and in total
/// across all topic positions).
const MAX_ENTRIES: usize = 1024;

/// EVM logs (`LOG0`..`LOG4`) have at most four positional topics.
const MAX_TOPIC_POSITIONS: usize = 4;

/// Upper bound on memory a valid filter and its precomputed bloom can allocate while decoding.
const MAX_DECODE_BYTES: usize = 2
    * (MAX_ENTRIES * (size_of::<H160>() + size_of::<[u16; INPUT_BITS]>())
        + MAX_TOPIC_POSITIONS * size_of::<Option<List<Option<H256>>>>()
        + MAX_ENTRIES * (size_of::<Option<H256>>() + size_of::<[u16; INPUT_BITS]>()));

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RawFilter {
    from_block: Option<BlockNumberOrHash>,
    to_block: Option<BlockNumberOrHash>,
    block_hash: Option<H256>,
    address: Option<List<H160>>,
    topics: Option<Topics>,
}

/// A filter's range and positional predicate. Omitted and null fields both mean unrestricted.
pub(crate) struct Filter {
    from_block: Option<BlockNumberOrHash>,
    to_block: Option<BlockNumberOrHash>,
    block_hash: Option<H256>,
    address: Option<List<H160>>,
    topics: Option<Topics>,
    bloom: Bloom,
}

impl<'de> Deserialize<'de> for Filter {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = RawFilter::deserialize(deserializer)?;
        let bloom = compute_bloom(raw.address.as_ref(), raw.topics.as_ref());
        Ok(Self {
            from_block: raw.from_block,
            to_block: raw.to_block,
            block_hash: raw.block_hash,
            address: raw.address,
            topics: raw.topics,
            bloom,
        })
    }
}

impl Filter {
    pub(crate) const ALL: Self = Self {
        from_block: None,
        to_block: None,
        block_hash: None,
        address: None,
        topics: None,
        bloom: Bloom::EMPTY,
    };

    /// Every array element after the first has a comma. A growing vector may hold twice
    /// its populated slots, or its initial four slots. Count separators in borrowed input
    /// before allocating and clamp to the worst-case footprint of a valid bounded filter.
    pub(crate) fn decode_limit(input: &str) -> usize {
        let slots = input.bytes().fold(0_usize, |slots, byte| match byte {
            b'[' => slots.saturating_add(6),
            b',' => slots.saturating_add(2),
            _ => slots,
        });
        slots.saturating_mul(size_of::<Option<List<Option<H256>>>>()).min(MAX_DECODE_BYTES)
    }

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

    /// Capacity retained beyond the filter itself, including nested topic alternatives and bloom.
    pub(crate) fn allocated(&self) -> usize {
        let address = self.address.as_ref().map(List::allocation).unwrap_or(0);
        let topics = self.topics.as_ref().map(Topics::allocation).unwrap_or(0);
        address.saturating_add(topics).saturating_add(self.bloom.allocation())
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

    /// Precomputed bloom bits for this filter's addresses and constrained topic positions.
    pub(crate) const fn bloom(&self) -> &Bloom {
        &self.bloom
    }
}

fn compute_bloom(address: Option<&List<H160>>, topics: Option<&Topics>) -> Bloom {
    let addresses = address
        .map(|addresses| addresses.entries().iter().map(|entry| bits(entry.as_bytes())).collect());
    let Some(positions) = topics else { return Bloom { addresses, topics: Vec::new() } };
    let positions = positions.entries().iter().flatten();
    if positions.clone().any(|choices| choices.entries().is_empty()) {
        return Bloom { addresses, topics: Vec::new() };
    }
    let topic_bits = positions
        .filter_map(|choices| {
            choices
                .entries()
                .iter()
                .map(|choice| choice.map(|hash| bits(hash.as_bytes())))
                .collect::<Option<_>>()
        })
        .collect();
    Bloom { addresses, topics: topic_bits }
}

/// Length in bytes of an Ethereum logs bloom.
const BLOOM_BYTES: usize = 256;

/// Bits that Ethereum's M3:2048 bloom sets for one input: the low 11 bits of each of the first
/// three big-endian byte pairs of its Keccak-256 hash.
const INPUT_BITS: usize = 3;

fn bits(input: &[u8]) -> [u16; INPUT_BITS] {
    let [first, second, third, fourth, fifth, sixth, ..] = sp_core::keccak_256(input);
    [[first, second], [third, fourth], [fifth, sixth]].map(|pair| u16::from_be_bytes(pair) & 2047)
}

/// Whether `bloom` has every one of `bits` set, each counted from the last byte of the
/// big-endian bloom; `wrapping_shr` takes the bit within its byte modulo eight.
fn all_set(bloom: &[u8; BLOOM_BYTES], bits: [u16; INPUT_BITS]) -> bool {
    bits.iter().all(|&bit| {
        bloom
            .get(BLOOM_BYTES - 1 - usize::from(bit / 8))
            .is_some_and(|byte| byte.wrapping_shr(u32::from(bit)) & 1 == 1)
    })
}

/// A filter's addresses and constrained topic positions as their bloom bits.
pub(crate) struct Bloom {
    addresses: Option<Vec<[u16; INPUT_BITS]>>,
    topics: Vec<Vec<[u16; INPUT_BITS]>>,
}

impl Bloom {
    const EMPTY: Self = Self { addresses: None, topics: Vec::new() };

    /// Whether a block whose logs accrue to `bloom` may hold a log that the filter matches.
    pub(crate) fn admits(&self, bloom: &[u8; BLOOM_BYTES]) -> bool {
        self.addresses
            .as_ref()
            .is_none_or(|addresses| addresses.iter().any(|&bits| all_set(bloom, bits)))
            && self.topics.iter().all(|choices| choices.iter().any(|&bits| all_set(bloom, bits)))
    }

    fn allocation(&self) -> usize {
        let addresses = self
            .addresses
            .as_ref()
            .map(|items| items.capacity().saturating_mul(size_of::<[u16; INPUT_BITS]>()))
            .unwrap_or(0);
        let topics_outer =
            self.topics.capacity().saturating_mul(size_of::<Vec<[u16; INPUT_BITS]>>());
        let topics_inner: usize = self
            .topics
            .iter()
            .map(|items| items.capacity().saturating_mul(size_of::<[u16; INPUT_BITS]>()))
            .sum();
        addresses.saturating_add(topics_outer).saturating_add(topics_inner)
    }
}

/// Bounded positional topic filters: at most `MAX_TOPIC_POSITIONS` (4) outer positions and at most
/// `MAX_ENTRIES` (1024) total topic entries across all positions.
enum Topics {
    One(Option<List<Option<H256>>>),
    Many(Vec<Option<List<Option<H256>>>>),
}

impl Topics {
    fn allocation(&self) -> usize {
        match self {
            Self::One(item) => item.as_ref().map(List::allocation).unwrap_or(0),
            Self::Many(items) => items.iter().flatten().map(List::allocation).fold(
                items.capacity().saturating_mul(size_of::<Option<List<Option<H256>>>>()),
                usize::saturating_add,
            ),
        }
    }

    fn entries(&self) -> &[Option<List<Option<H256>>>] {
        match self {
            Self::One(item) => core::slice::from_ref(item),
            Self::Many(items) => items,
        }
    }
}

impl<'de> Deserialize<'de> for Topics {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = <&RawValue>::deserialize(deserializer)?.get();
        if raw.starts_with('[') {
            let mut reader = serde_json::Deserializer::from_str(raw);
            return reader.deserialize_seq(TopicPositions).map_err(D::Error::custom);
        }
        let mut remaining = MAX_ENTRIES;
        let mut reader = serde_json::Deserializer::from_str(raw);
        let item = TopicPosition { remaining: &mut remaining }
            .deserialize(&mut reader)
            .map_err(D::Error::custom)?;
        Ok(Self::One(item))
    }
}

struct TopicPositions;

impl<'de> Visitor<'de> for TopicPositions {
    type Value = Topics;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("at most 4 positional topic entries with at most 1024 total topics")
    }

    fn visit_seq<S: SeqAccess<'de>>(self, mut seq: S) -> Result<Self::Value, S::Error> {
        let mut positions = Vec::new();
        let mut remaining = MAX_ENTRIES;
        // Bound: reads at most `MAX_TOPIC_POSITIONS` positional entries.
        while positions.len() < MAX_TOPIC_POSITIONS {
            let Some(position) =
                seq.next_element_seed(TopicPosition { remaining: &mut remaining })?
            else {
                return Ok(Topics::Many(positions));
            };
            positions.push(position);
        }
        if seq.next_element::<serde::de::IgnoredAny>()?.is_some() {
            return Err(S::Error::custom("Invalid variadic value type: too big array"));
        }
        Ok(Topics::Many(positions))
    }
}

struct TopicPosition<'budget> {
    remaining: &'budget mut usize,
}

impl<'de> DeserializeSeed<'de> for TopicPosition<'_> {
    type Value = Option<List<Option<H256>>>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        let raw = <&RawValue>::deserialize(deserializer)?.get();
        if raw == "null" {
            return Ok(None);
        }
        if raw.starts_with('[') {
            let mut reader = serde_json::Deserializer::from_str(raw);
            let list = reader
                .deserialize_seq(BoundedTopicChoices { remaining: self.remaining })
                .map_err(D::Error::custom)?;
            return Ok(Some(list));
        }
        if *self.remaining == 0 {
            return Err(D::Error::custom("Invalid variadic value type: too big array"));
        }
        *self.remaining -= 1;
        serde_json::from_str::<Option<H256>>(raw)
            .map(|item| Some(List::One(item)))
            .map_err(D::Error::custom)
    }
}

struct BoundedTopicChoices<'budget> {
    remaining: &'budget mut usize,
}

impl<'de> Visitor<'de> for BoundedTopicChoices<'_> {
    type Value = List<Option<H256>>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a topic alternatives array within the 1024-entry filter bound")
    }

    fn visit_seq<S: SeqAccess<'de>>(self, mut seq: S) -> Result<Self::Value, S::Error> {
        let mut entries = Vec::new();
        // Bound: reads at most `*self.remaining` entries across all topic positions.
        while *self.remaining > 0 {
            let Some(entry) = seq.next_element::<Option<H256>>()? else {
                return Ok(List::Many(entries));
            };
            *self.remaining -= 1;
            entries.push(entry);
        }
        if seq.next_element::<serde::de::IgnoredAny>()?.is_some() {
            return Err(S::Error::custom("Invalid variadic value type: too big array"));
        }
        Ok(List::Many(entries))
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
        // Bound: Read one entry per pass until the array ends or MAX_ENTRIES is reached.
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filter_rejects_over_four_topic_positions_and_over_1024_total_entries() {
        let zero = format!("\"{:#x}\"", H256::zero());
        let five_positions = format!(r#"{{"topics":[{zero},{zero},{zero},{zero},{zero}]}}"#);
        assert!(serde_json::from_str::<Filter>(&five_positions).is_err());

        // 4 positions x 300 entries = 1200 > MAX_ENTRIES (1024).
        let row = vec![zero.as_str(); 300].join(",");
        let matrix = format!(r#"{{"topics":[[{row}],[{row}],[{row}],[{row}]]}}"#);
        assert!(serde_json::from_str::<Filter>(&matrix).is_err());

        // 4 positions x 256 entries = 1024 fits and precomputes bloom once on deserialize.
        let valid_row = vec![zero.as_str(); 256].join(",");
        let valid =
            format!(r#"{{"topics":[[{valid_row}],[{valid_row}],[{valid_row}],[{valid_row}]]}}"#);
        let filter: Filter = serde_json::from_str(&valid).unwrap();
        assert!(filter.bloom().admits(&[0xFF; BLOOM_BYTES]));
    }
}
