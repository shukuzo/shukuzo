use core::time::Duration;
use std::sync::Arc;
use std::time::Instant;

pub(crate) use filter::{Bloom, Filter};
use jsonrpsee::core::RegisterMethodError;
use jsonrpsee::{Extensions, RpcModule};
use serde::Deserialize;
use serde_json::value::RawValue;
use shukuzo_core::block::Block;
use shukuzo_store::ethereum::{Scope, Target};
use sp_blockchain::{HeaderBackend as _, Info};
use sp_core::H256;

use crate::rpc::answer::{Response, ResponseLimit};
use crate::rpc::concurrency::Subscription;
use crate::rpc::eth::receipt::{self, LogInclusion};
use crate::rpc::eth::wire::BlockNumberOrHash;
use crate::rpc::eth::{EthError, block};
use crate::rpc::{RpcError, RuntimeCalls};

mod filter;

/// The shipped Subtensor log-query limit and timeout, for exact hashes and ranges alike.
pub(crate) const MAX_LOGS: usize = 10_000;
pub(crate) const TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Deserialize)]
struct Arguments {
    filter: Filter,
}

pub(crate) fn module(
    runtime_calls: RuntimeCalls,
    clock: fn() -> Instant,
) -> Result<RpcModule<()>, RegisterMethodError> {
    let mut module = RpcModule::new((runtime_calls, clock));
    let _ = module.register_blocking_method("eth_getLogs", |params, context, ext| {
        let (calls, now) = context.as_ref();
        let _filter_guard = ext
            .get::<crate::rpc::eth::filters::Owner>()
            .map(|owner| owner.budget.charge(Filter::decode_limit(params.as_str().unwrap_or(""))))
            .transpose()?;
        let named = crate::rpc::parameters(&params, |sequence| {
            Ok(Arguments { filter: sequence.next().map_err(Box::new)? })
        })?;
        query(calls, &ext, &named.filter, *now)
    })?;
    Ok(module.remove_context())
}

fn read(source: sp_blockchain::Error) -> EthError {
    EthError::Read { message: "Fetch log range header failed", source: Box::new(source) }
}

pub(crate) fn timed(start: Instant, current: Instant) -> Result<(), RpcError> {
    if current.saturating_duration_since(start) >= TIMEOUT {
        return Err(RpcError::from(EthError::Internal("query timeout of 10 seconds exceeded")));
    }
    Ok(())
}

pub(crate) fn bound(
    calls: &RuntimeCalls,
    tip: &Info<Block>,
    selector: Option<&BlockNumberOrHash>,
) -> Result<(u32, Option<H256>), RpcError> {
    match selector {
        None | Some(BlockNumberOrHash::Latest | BlockNumberOrHash::Pending) => {
            Ok((tip.best_number, Some(tip.best_hash)))
        }
        Some(BlockNumberOrHash::Earliest) => Ok((0, Some(tip.genesis_hash))),
        Some(BlockNumberOrHash::Safe | BlockNumberOrHash::Finalized) => {
            Ok((tip.finalized_number, Some(tip.finalized_hash)))
        }
        Some(BlockNumberOrHash::Number(number)) => {
            let Ok(number) = u32::try_from(*number) else {
                return Err(RpcError::from(EthError::BlockNumberOverflow));
            };
            Ok((number, None))
        }
        Some(BlockNumberOrHash::Hash { hash, canonical }) => {
            let scope = if *canonical { Scope::Canonical } else { Scope::Retained };
            let (native, _) = block::occurrence(calls, Target::Block, hash, scope)?
                .ok_or(EthError::MissingHeader)?;
            let number =
                calls.client.number(native).map_err(read)?.ok_or(EthError::MissingHeader)?;
            Ok((number, Some(native)))
        }
    }
}

/// A backwards traversal from one captured upper endpoint. A hash lower bound checks the
/// identity at which the traversal terminates.
struct Range {
    tip: H256,
    blocks: u64,
    first: Option<H256>,
}

fn range(calls: &RuntimeCalls, filter: &Filter) -> Result<Option<Range>, RpcError> {
    filter.validate_selectors()?;
    if let Some(hash) = filter.block_hash() {
        return Ok(block::occurrence(calls, Target::Block, hash, Scope::Retained)?
            .map(|(tip, _)| Range { tip, blocks: 1, first: None }));
    }
    let tip = calls.client.info();
    let (from, first) = bound(calls, &tip, filter.lower_bound())?;
    let (to, last) = bound(calls, &tip, filter.upper_bound())?;
    let to = if last.is_some() { to } else { to.min(tip.best_number) };
    if from > to {
        return Ok(None);
    }
    let hash = match last {
        Some(hash) => hash,
        None if to == tip.best_number => tip.best_hash,
        None => {
            let hash = calls.client.hash(to).map_err(read)?.ok_or(EthError::MissingHeader)?;
            if calls.client.hash(tip.best_number).map_err(read)? != Some(tip.best_hash) {
                return Err(RpcError::from(EthError::Internal(
                    "canonical head changed while selecting log range",
                )));
            }
            hash
        }
    };
    Ok(Some(Range { tip: hash, blocks: u64::from(to) - u64::from(from) + 1, first }))
}

pub(crate) fn query(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    filter: &Filter,
    clock: fn() -> Instant,
) -> Result<Vec<Box<RawValue>>, RpcError> {
    let mut output = Output::started(clock, filter);
    let Some(range) = range(calls, filter)? else { return Ok(output.rows) };
    let mut native = range.tip;
    for remaining in (1..=range.blocks).rev() {
        timed(output.start, clock())?;
        if remaining == 1 && range.first.is_some_and(|hash| hash != native) {
            return Err(RpcError::from(EthError::Internal(
                "log range endpoints have different ancestry",
            )));
        }
        let block_start = output.rows.len();
        // The parent chain is stable even across a reorg. Reverse each block's rows here,
        // then the whole result, to return ascending blocks with their original log order.
        native = output.block(calls, extensions, filter, &native, LogInclusion::Included)?;
        output
            .rows
            .get_mut(block_start..)
            .expect("the block appended to its starting rows")
            .reverse();
    }
    timed(output.start, clock())?;
    output.rows.reverse();
    Ok(output.rows)
}

/// The request's configured response byte limit, or the JSON-RPC default for direct callers.
pub(crate) fn limit(extensions: &Extensions) -> ResponseLimit {
    if let Some(response) = extensions.get::<Response>() {
        return response.limit();
    }
    if let Some(&limit) = extensions.get::<ResponseLimit>() {
        return limit;
    }
    let maximum = usize::try_from(jsonrpsee::core::TEN_MB_SIZE_BYTES)
        .expect("the JSON-RPC response default fits usize");
    ResponseLimit::new(maximum, 0)
}

/// The same incremental byte, time and result bounds apply to reads and filter polls.
pub(crate) struct Output {
    rows: Vec<Box<RawValue>>,
    bytes: usize,
    start: Instant,
    clock: fn() -> Instant,
    bloom: Bloom,
}

impl Output {
    pub(crate) fn started(clock: fn() -> Instant, filter: &Filter) -> Self {
        Self { rows: Vec::new(), bytes: 2, start: clock(), clock, bloom: filter.bloom() }
    }

    pub(crate) fn check(&self, extensions: &Extensions) -> Result<(), RpcError> {
        timed(self.start + wait_time(extensions.get::<Arc<Subscription>>()), (self.clock)())
    }

    /// Appends the logs of block `native` that `filter` matches and answers its parent,
    /// admitted as a subscription's read.
    pub(crate) async fn append(
        &mut self,
        calls: &RuntimeCalls,
        extensions: &Extensions,
        filter: &Arc<Filter>,
        native: &H256,
        presence: LogInclusion,
    ) -> Result<H256, RpcError> {
        let calls = calls.clone();
        let filter = Arc::clone(filter);
        let target = *native;
        let response = limit(extensions);
        let subscription = extensions.get::<Arc<Subscription>>().cloned();
        let placeholder = Self::started(self.clock, &Filter::ALL);
        let mut output = core::mem::replace(self, placeholder);
        let (updated, parent) = crate::rpc::concurrency::subscription_read(extensions, move || {
            let parent = output.block_with(
                &calls,
                response,
                subscription.as_ref(),
                &filter,
                &target,
                presence,
            )?;
            Ok((output, parent))
        })
        .await?;
        *self = updated;
        let current_subscription = extensions.get::<Arc<Subscription>>();
        if current_subscription.is_some() {
            timed(self.start + wait_time(current_subscription), (self.clock)())?;
        }
        Ok(parent)
    }

    pub(crate) fn into_rows(self) -> Vec<Box<RawValue>> {
        self.rows
    }

    /// Appends the logs of block `native` that `filter` matches and answers its parent.
    fn block(
        &mut self,
        calls: &RuntimeCalls,
        extensions: &Extensions,
        filter: &Filter,
        native: &H256,
        presence: LogInclusion,
    ) -> Result<H256, RpcError> {
        let response = limit(extensions);
        let subscription = extensions.get::<Arc<Subscription>>();
        self.block_with(calls, response, subscription, filter, native, presence)
    }

    fn block_with(
        &mut self,
        calls: &RuntimeCalls,
        response: ResponseLimit,
        subscription: Option<&Arc<Subscription>>,
        filter: &Filter,
        native: &H256,
        presence: LogInclusion,
    ) -> Result<H256, RpcError> {
        let maximum = response.maximum();
        let Self { rows, bytes, start, clock, bloom } = self;
        let mut adjusted = None;
        let header = calls.client.header(*native).map_err(read)?.ok_or(EthError::MissingHeader)?;
        receipt::logs(calls, native, &header, bloom, |log| {
            let start = adjusted.get_or_insert_with(|| *start + wait_time(subscription));
            timed(*start, clock())?;
            if !filter.matches(&log.source.address, &log.source.topics) {
                return Ok(());
            }
            if rows.len() == MAX_LOGS {
                return Err(RpcError::from(EthError::Internal(
                    "query returned more than 10000 results",
                )));
            }
            let payload = log
                .source
                .data
                .len()
                .saturating_mul(2)
                .saturating_add(log.source.topics.len().saturating_mul(2 * H256::len_bytes()));
            if (*bytes).saturating_add(payload) > maximum {
                return Err(RpcError::Exceeded { maximum });
            }
            let row =
                serde_json::value::to_raw_value(&log.json(presence)).map_err(RpcError::Encode)?;
            let next = (*bytes)
                .saturating_add(usize::from(!rows.is_empty()))
                .saturating_add(row.get().len());
            if !response.fits(next) {
                return Err(RpcError::Exceeded { maximum });
            }
            rows.push(row);
            *bytes = next;
            Ok(())
        })?;
        Ok(header.parent_hash)
    }
}

fn wait_time(subscription: Option<&Arc<Subscription>>) -> Duration {
    subscription.map(|subscription| subscription.wait_time()).unwrap_or(Duration::ZERO)
}

#[cfg(test)]
mod tests {
    use core::time::Duration;

    use jsonrpsee::types::ErrorObjectOwned;

    use crate::rpc::eth::logs;

    #[test]
    fn the_log_deadline_refuses_when_the_supplied_clock_reaches_it() {
        let start = crate::rpc::tests::clock();
        let deadline = start + logs::TIMEOUT;
        logs::timed(start, deadline - Duration::from_millis(1)).unwrap();
        let refused = ErrorObjectOwned::from(logs::timed(start, deadline).unwrap_err());
        assert_eq!(refused.code(), -32603);
        assert_eq!(refused.message(), "query timeout of 10 seconds exceeded");
    }
}
