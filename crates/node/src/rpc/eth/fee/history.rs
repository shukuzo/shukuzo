//! Canonical Finney fee samples from the selected native ancestry.
use crate::rpc::answer::Response;
use crate::rpc::eth::block::{VERSION_FAILED, current, optional};
use crate::rpc::eth::fee::{Prices, producing, quote, unavailable};
use crate::rpc::eth::read::capture;
use crate::rpc::eth::receipt::GasAccounting;
use crate::rpc::eth::runtime::error;
use crate::rpc::eth::wire::BlockNumberOrHash;
use crate::rpc::eth::{EthError, receipt};
use crate::rpc::{Captured, RpcError, RuntimeCalls, parameters};
use either::Either;
use ethereum::BlockV3;
use jsonrpsee::core::RegisterMethodError;
use jsonrpsee::types::ErrorObjectOwned;
use jsonrpsee::{Extensions, RpcModule};
use serde::ser::SerializeSeq as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use shukuzo_core::block::Header;
use sp_blockchain::HeaderBackend as _;
use sp_core::{H256, U256, U512};

const MAX_BLOCKS: u32 = 1024;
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
    #[serde(alias = "rewardPercentiles")]
    reward_percentiles: Option<Vec<f64>>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Count {
    Integer(u64),
    Text(String),
}

fn count<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u32, D::Error> {
    use serde::de::Error as _;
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
        let request: Request = parameters(&params, |seq| {
            #[derive(Deserialize)]
            struct Bounded(#[serde(deserialize_with = "count")] u32);
            let Bounded(block_count) = seq.next().map_err(Box::new)?;
            Ok(Request {
                block_count,
                newest_block: seq.next().map_err(Box::new)?,
                reward_percentiles: seq.optional_next().map_err(Box::new)?,
            })
        })?;
        if request.reward_percentiles.as_deref().is_some_and(|points| {
            points.iter().any(|point| !(0.0_f64..=100.0_f64).contains(point))
                || points.array_windows().any(|[lower, upper]| lower > upper)
        }) {
            return Err(invalid("reward percentiles must be ordered numbers in [0,100]"));
        }
        let native = optional(&calls, &request.newest_block)?.ok_or(EthError::MissingHeader)?;
        history(&calls, &ext, &native, request.block_count, request.reward_percentiles).await
    })?;
    let _ = module.register_async_method("eth_maxPriorityFeePerGas", async |_, calls, ext| {
        priority(&calls, &ext, &calls.client.info().best_hash).await
    })?;
    Ok(())
}

async fn priority(calls: &RuntimeCalls, ext: &Extensions, native: &H256) -> Result<U256, RpcError> {
    let (_, count) = interval(calls, native, PRIORITY_BLOCKS)?;
    let mut at = *native;
    let mut minimum = U256::MAX;
    for _ in 0..count {
        let header = header(calls, &at)?;
        let prices = producing(calls, ext, &header).await?;
        if !prices.charges_tip {
            return Ok(U256::zero());
        }
        let state = capture(calls, &at, VERSION_FAILED)?;
        let (block, accounting) = current_block(calls, ext, &state).await?;
        let rewards = weights(calls, ext, &state, &block, accounting, &prices).await?;
        minimum = minimum.min(percentile(&rewards, PRIORITY_PERCENTILE));
        if minimum.is_zero() {
            return Ok(minimum);
        }
        at = header.parent_hash;
    }
    Ok(minimum)
}

fn header(calls: &RuntimeCalls, at: &H256) -> Result<Header, RpcError> {
    Ok(calls.client.header(*at).map_err(error)?.ok_or(EthError::MissingHeader)?)
}

/// An immutable upper endpoint selects the ancestry once, even when native best advances.
fn interval(calls: &RuntimeCalls, native: &H256, count: u32) -> Result<(u32, u32), RpcError> {
    let number = calls.client.number(*native).map_err(error)?.ok_or(EthError::MissingHeader)?;
    if calls.client.hash(number).map_err(error)? != Some(*native) {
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
    let (first, count) = interval(calls, native, count)?;
    let count = usize::try_from(count).expect("the bounded history count fits usize");
    let maximum = match ext.get::<Response>() {
        Some(response) => response.maximum(),
        None => usize::try_from(jsonrpsee::core::TEN_MB_SIZE_BYTES)
            .expect("the default RPC response limit fits usize"),
    };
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
        let header = header(calls, &at)?;
        let prices = producing(calls, ext, &header).await?;
        let state = capture(calls, &at, VERSION_FAILED)?;
        let (block, accounting) = current_block(calls, ext, &state).await?;
        let gas = &block.header;
        if gas.gas_limit.is_zero() || gas.gas_used > gas.gas_limit {
            return Err(RpcError::from(EthError::Internal("invalid Ethereum block gas ratio")));
        }
        fees.push(prices.base);
        ratios.push(float(&gas.gas_used) / float(&gas.gas_limit));
        if let Some(reward) = &mut reward
            && prices.charges_tip
        {
            let weights = weights(calls, ext, &state, &block, accounting, &prices).await?;
            if !weights.is_empty() {
                reward.weighted.push((index, weights));
            }
        }
        at = header.parent_hash;
    }
    fees.reverse();
    ratios.reverse();
    let newest = capture(calls, native, VERSION_FAILED).map_err(unavailable)?;
    fees.push(quote(calls, ext, &newest).await?);
    Ok(History {
        oldest_block: U256::from(first),
        base_fee_per_gas: fees,
        gas_used_ratio: ratios,
        reward,
    })
}

async fn current_block(
    calls: &RuntimeCalls,
    ext: &Extensions,
    at: &Captured,
) -> Result<(BlockV3, GasAccounting), RpcError> {
    let block = current(calls, ext, at)
        .await?
        .ok_or(EthError::Internal("Ethereum block is unavailable"))?;
    Ok(match block {
        Either::Left(block) => (BlockV3::from(block), GasAccounting::PerTransaction),
        Either::Right(block) => (block, GasAccounting::Cumulative),
    })
}

#[derive(Clone)]
struct Reward {
    tip: U256,
    gas: U256,
}

async fn weights(
    calls: &RuntimeCalls,
    ext: &Extensions,
    at: &Captured,
    block: &BlockV3,
    accounting: GasAccounting,
    prices: &Prices,
) -> Result<Vec<Reward>, RpcError> {
    if block.transactions.is_empty() {
        return Ok(Vec::new());
    }
    let receipts = receipt::read(calls, ext, at).await?;
    if receipts.len() != block.transactions.len() {
        return Err(RpcError::from(EthError::Internal(
            "Ethereum fee receipts do not match the committed block",
        )));
    }
    let mut rewards = Vec::with_capacity(receipts.len());
    let mut prior = U256::zero();
    for (index, transaction) in block.transactions.iter().enumerate() {
        let (gas, cumulative) = receipts.gas_used(index, &prior, accounting)?;
        prior = cumulative;
        if !gas.is_zero() {
            rewards
                .push(Reward { tip: prices.charged(transaction).saturating_sub(prices.base), gas });
        }
    }
    rewards.sort_unstable_by_key(|row| row.tip);
    let mut cumulative = U256::zero();
    for row in &mut rewards {
        cumulative = cumulative
            .checked_add(row.gas)
            .ok_or(EthError::Internal("Ethereum gas prefix overflow"))?;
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
    // claim(runtime-shift): U512 shifts at or beyond 512 to zero.
    let rank = ((numerator - U512::one()) / U512::from(PERCENT)) >> shift;
    let index = rewards.partition_point(|row| U512::from(row.gas) <= rank);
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
