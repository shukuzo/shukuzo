//! Canonical Finney fee samples from the selected native ancestry.
use core::fmt;

use ethereum::BlockV3;
use jsonrpsee::core::RegisterMethodError;
use jsonrpsee::types::ErrorObjectOwned;
use jsonrpsee::{Extensions, RpcModule};
use serde::de::{Error as _, SeqAccess, Visitor};
use serde::ser::SerializeSeq as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use shukuzo_core::block::Header;
use sp_blockchain::HeaderBackend as _;
use sp_core::{H256, U256};

use crate::rpc::eth::fee::{self, Prices};
use crate::rpc::eth::wire::BlockNumberOrHash;
use crate::rpc::eth::{EthError, stored};
use crate::rpc::{RpcError, RuntimeCalls};

const MAX_BLOCKS: u32 = 1024;
const MAX_REWARD_PERCENTILES: usize = 100;
const PRIORITY_BLOCKS: u32 = 20;
const PRIORITY_PERCENTILE: f64 = 60.0;
const PERCENT: u64 = 100;
const F64_FRACTION_BITS: u32 = f64::MANTISSA_DIGITS - 1;
const F64_EXPONENT_BIAS: u64 = 1023;

#[cfg(test)]
mod tests;

#[derive(Deserialize)]
struct Request {
    #[serde(alias = "blockCount", deserialize_with = "count")]
    block_count: u32,
    #[serde(alias = "newestBlock")]
    newest_block: BlockNumberOrHash,
    #[serde(alias = "rewardPercentiles", default, deserialize_with = "optional_percentiles")]
    reward_percentiles: Option<Vec<f64>>,
}

struct BoundedPercentiles(Vec<f64>);

impl<'de> Deserialize<'de> for BoundedPercentiles {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_seq(PercentilesVisitor).map(Self)
    }
}

struct PercentilesVisitor;

impl<'de> Visitor<'de> for PercentilesVisitor {
    type Value = Vec<f64>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a sequence of at most 100 reward percentiles")
    }

    fn visit_seq<S: SeqAccess<'de>>(self, mut seq: S) -> Result<Self::Value, S::Error> {
        let mut points = Vec::new();
        // Bound: reads at most `MAX_REWARD_PERCENTILES` elements before rejecting.
        while points.len() < MAX_REWARD_PERCENTILES {
            let Some(point) = seq.next_element::<f64>()? else { return Ok(points) };
            points.push(point);
        }
        if seq.next_element::<serde::de::IgnoredAny>()?.is_some() {
            return Err(S::Error::custom("reward percentiles exceed 100 entries"));
        }
        Ok(points)
    }
}

fn optional_percentiles<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Vec<f64>>, D::Error> {
    Option::<BoundedPercentiles>::deserialize(deserializer)
        .map(|points| points.map(|BoundedPercentiles(points)| points))
}

#[derive(Deserialize)]
struct Bounded(#[serde(deserialize_with = "count")] u32);

#[derive(Deserialize)]
#[serde(untagged)]
enum Count {
    Integer(u64),
    Text(String),
}

fn count<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u32, D::Error> {
    let count = match Count::deserialize(deserializer)? {
        Count::Integer(number) => U256::from(number),
        Count::Text(text) => match text.parse::<u64>() {
            Ok(number) => U256::from(number),
            Err(_) => text.parse::<U256>().map_err(D::Error::custom)?,
        },
    };
    if count > U256::from(MAX_BLOCKS) {
        return Err(D::Error::custom("fee history exceeds 1024 blocks"));
    }
    Ok(count.low_u32())
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct History {
    oldest_block: U256,
    base_fee_per_gas: Vec<U256>,
    gas_used_ratio: Vec<f64>,
    reward: Option<Rewards>,
}

/// Empty and tip-free rows share the zeroes at the requested percentiles.
#[derive(Clone)]
struct Rewards {
    blocks: usize,
    points: Vec<f64>,
    weighted: Vec<(usize, Vec<Reward>)>,
}

struct RewardRow<'history> {
    points: &'history [f64],
    weights: &'history [Reward],
}

impl Serialize for RewardRow<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.points.iter().map(|&point| percentile(self.weights, point)))
    }
}

impl Serialize for Rewards {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut weighted = self.weighted.iter().rev().peekable();
        let mut sequence = serializer.serialize_seq(Some(self.blocks))?;
        for block in 0..self.blocks {
            let weights = weighted
                .next_if(|(index, _)| *index == block)
                .map(|(_, weights)| weights.as_slice())
                .unwrap_or(&[]);
            sequence.serialize_element(&RewardRow { points: &self.points, weights })?;
        }
        sequence.end()
    }
}

fn invalid(message: &'static str) -> RpcError {
    RpcError::Refuse(Box::new(ErrorObjectOwned::owned(-32602, "Invalid params", Some(message))))
}

pub(crate) fn register(module: &mut RpcModule<RuntimeCalls>) -> Result<(), RegisterMethodError> {
    let _ = module.register_async_method("eth_feeHistory", async |params, calls, ext| {
        let request: Request = crate::rpc::parameters(&params, |seq| {
            let Bounded(block_count) = seq.next().map_err(Box::new)?;
            let newest_block = seq.next().map_err(Box::new)?;
            let reward_percentiles = seq
                .optional_next::<BoundedPercentiles>()
                .map_err(Box::new)?
                .map(|BoundedPercentiles(points)| points);
            Ok(Request { block_count, newest_block, reward_percentiles })
        })?;
        if request.reward_percentiles.as_deref().is_some_and(|points| {
            points.iter().any(|point| !(0.0_f64..=100.0_f64).contains(point))
                || points.array_windows().any(|[lower, upper]| lower > upper)
        }) {
            return Err(invalid("reward percentiles must be ordered numbers in [0,100]"));
        }
        let newest = request.newest_block;
        let native = calls
            .read(&ext, move |calls| {
                let Some(native) = crate::rpc::eth::block::optional(&calls, &newest)? else {
                    return Err(RpcError::from(EthError::MissingHeader));
                };
                Ok(native)
            })
            .await?;
        history(&calls, &ext, &native, request.block_count, request.reward_percentiles).await
    })?;
    let _ = module.register_async_method("eth_maxPriorityFeePerGas", async |_, calls, ext| {
        priority(&calls, &ext, &calls.client.info().best_hash).await
    })?;
    Ok(())
}

async fn priority(calls: &RuntimeCalls, ext: &Extensions, native: &H256) -> Result<U256, RpcError> {
    let target = *native;
    let (_, count) =
        calls.read(ext, move |calls| interval(&calls, &target, PRIORITY_BLOCKS)).await?;
    let mut at = *native;
    let mut minimum = U256::MAX;
    for _ in 0..count {
        let block_hash = at;
        let header = calls.read(ext, move |calls| header(&calls, &block_hash)).await?;
        let prices = fee::producing(calls, ext, &header).await?;
        if !prices.charges_tip {
            return Ok(U256::zero());
        }
        let rewards = calls
            .read(ext, move |calls| {
                let block = current_block(&calls, &block_hash)?;
                weights(&calls, &block_hash, &block, &prices)
            })
            .await?;
        minimum = minimum.min(percentile(&rewards, PRIORITY_PERCENTILE));
        if minimum.is_zero() {
            return Ok(minimum);
        }
        at = header.parent_hash;
    }
    Ok(minimum)
}

fn header(calls: &RuntimeCalls, at: &H256) -> Result<Header, RpcError> {
    Ok(calls
        .client
        .header(*at)
        .map_err(crate::rpc::eth::runtime::error)?
        .ok_or(EthError::MissingHeader)?)
}

/// An immutable upper endpoint selects the ancestry once, even when native best advances.
fn interval(calls: &RuntimeCalls, native: &H256, count: u32) -> Result<(u32, u32), RpcError> {
    let number = calls
        .client
        .number(*native)
        .map_err(crate::rpc::eth::runtime::error)?
        .ok_or(EthError::MissingHeader)?;
    if calls.client.hash(number).map_err(crate::rpc::eth::runtime::error)? != Some(*native) {
        return Err(RpcError::from(EthError::Internal("fee history requires a canonical block")));
    }
    let first = number.saturating_sub(count.saturating_sub(1));
    Ok((first, number - first + 1))
}

async fn history(
    calls: &RuntimeCalls,
    ext: &Extensions,
    native: &H256,
    count: u32,
    points: Option<Vec<f64>>,
) -> Result<History, RpcError> {
    let target = *native;
    let (first, count) = calls.read(ext, move |calls| interval(&calls, &target, count)).await?;
    let count = usize::try_from(count).expect("the bounded history count fits usize");
    let maximum = crate::rpc::eth::logs::limit(ext).maximum();
    let percentiles = points.as_ref().map(Vec::len).unwrap_or(0);
    // A zero quantity costs five JSON bytes before its separator.
    if count.saturating_mul(percentiles).saturating_mul(5) > maximum {
        return Err(RpcError::Exceeded { maximum });
    }
    let mut fees = Vec::with_capacity(count + 1);
    let mut ratios = Vec::with_capacity(count);
    let mut reward = points.filter(|points| !points.is_empty()).map(|points| Rewards {
        blocks: count,
        points,
        weighted: Vec::new(),
    });
    let mut at = *native;
    for index in (0..count).rev() {
        let block_hash = at;
        let header = calls.read(ext, move |calls| header(&calls, &block_hash)).await?;
        let prices = fee::producing(calls, ext, &header).await?;
        let want_weights = reward.is_some() && prices.charges_tip;
        let base_fee = prices.base;
        let (used, limit, block_weights) = calls
            .read(ext, move |calls| {
                let block =
                    if want_weights { Some(current_block(&calls, &block_hash)?) } else { None };
                let (used, limit) = match &block {
                    Some(block) => (block.header.gas_used, block.header.gas_limit),
                    None => {
                        let stored = stored::header(&calls, &block_hash)?
                            .ok_or(EthError::Internal("Ethereum block is unavailable"))?;
                        (stored.gas_used, stored.gas_limit)
                    }
                };
                if limit.is_zero() || used > limit {
                    return Err(RpcError::from(EthError::Internal(
                        "invalid Ethereum block gas ratio",
                    )));
                }
                let block_weights = match &block {
                    Some(block) => Some(weights(&calls, &block_hash, block, &prices)?),
                    None => None,
                };
                Ok((used, limit, block_weights))
            })
            .await?;
        fees.push(base_fee);
        ratios.push(float(&used) / float(&limit));
        if let (Some(reward), Some(block_weights)) = (&mut reward, block_weights)
            && !block_weights.is_empty()
        {
            reward.weighted.push((index, block_weights));
        }
        at = header.parent_hash;
    }
    fees.reverse();
    ratios.reverse();
    fees.push(fee::quote(calls, ext, native).await?);
    Ok(History {
        oldest_block: U256::from(first),
        base_fee_per_gas: fees,
        gas_used_ratio: ratios,
        reward,
    })
}

fn current_block(calls: &RuntimeCalls, at: &H256) -> Result<BlockV3, RpcError> {
    Ok(stored::block(calls, at)?.ok_or(EthError::Internal("Ethereum block is unavailable"))?)
}

#[derive(Clone)]
struct Reward {
    tip: U256,
    gas: U256,
}

fn weights(
    calls: &RuntimeCalls,
    at: &H256,
    block: &BlockV3,
    prices: &Prices,
) -> Result<Vec<Reward>, RpcError> {
    if block.transactions.is_empty() {
        return Ok(Vec::new());
    }
    let receipts = stored::receipts(calls, at)?;
    let mut rewards = Vec::with_capacity(receipts.len());
    let mut prior = U256::zero();
    // reason: pallet-ethereum writes a receipt for each transaction in block order.
    for (transaction, receipt) in block.transactions.iter().zip(&receipts) {
        let gas = crate::rpc::eth::receipt::gas_used(receipt, &mut prior)?;
        if !gas.is_zero() {
            rewards
                .push(Reward { tip: prices.charged(transaction).saturating_sub(prices.base), gas });
        }
    }
    rewards.sort_unstable_by_key(|row| row.tip);
    let mut cumulative = U256::zero();
    for row in &mut rewards {
        // The sum telescopes to the final receipt's cumulative gas, in any order.
        cumulative += row.gas;
        row.gas = cumulative;
    }
    Ok(rewards)
}

fn percentile(rewards: &[Reward], point: f64) -> U256 {
    let [prefix @ .., last] = rewards else { return U256::zero() };
    if point <= 0.0_f64 {
        return prefix.first().unwrap_or(last).tip;
    }
    // A positive finite percentage is its binary significand divided by a power of two.
    let bits = point.to_bits();
    let exponent = bits >> F64_FRACTION_BITS;
    let leading = 1_u64 << F64_FRACTION_BITS;
    let fraction = bits & (leading - 1);
    let significand = if exponent == 0 { fraction } else { fraction | leading };
    let shift = F64_EXPONENT_BIAS + u64::from(F64_FRACTION_BITS) - exponent.max(1);
    let numerator = last.gas.full_mul(U256::from(significand));
    // The exclusive rank is ceil(total * point / 100) - 1, with no rounding of gas.
    // plainstyle-allow(runtime-shift): sp_core::U512 has no unbounded shift; an overwide rank must give zero
    let rank = ((numerator - sp_core::U512::one()) / sp_core::U512::from(PERCENT)) >> shift;
    let index = rewards.partition_point(|row| sp_core::U512::from(row.gas) <= rank);
    // reason: the rank is strictly below the last gas prefix for every percentage up to 100.
    rewards.get(index).expect("the rank is below total gas").tip
}

/// Only the wire gas-used ratio is floating point. Preserve every byte of each unsigned operand.
fn float(quantity: &U256) -> f64 {
    quantity
        .to_big_endian()
        .iter()
        .fold(0.0_f64, |value, byte| value * 256.0_f64 + f64::from(*byte))
}
