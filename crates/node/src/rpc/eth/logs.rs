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
            .ok_or(EthError::Internal("filter owner is unavailable"))?
            .budget
            .charge(Filter::decode_limit(params.as_str().unwrap_or("")))?;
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
        Some(BlockNumberOrHash::Number(number)) => Ok((block::height(*number)?, None)),
        Some(selector @ BlockNumberOrHash::Hash { hash: _, canonical: _ }) => {
            let native = block::hash(calls, selector)?;
            let number =
                calls.client.number(native).map_err(read)?.ok_or(EthError::MissingHeader)?;
            Ok((number, Some(native)))
        }
    }
}

/// Resolves a live filter or subscription lower bound, pinning symbolic tags to `created`.
pub(crate) fn lower_bound(
    calls: &RuntimeCalls,
    tip: &Info<Block>,
    selector: Option<&BlockNumberOrHash>,
    created: u32,
) -> Result<u32, RpcError> {
    match selector {
        None | Some(BlockNumberOrHash::Earliest) => Ok(0),
        Some(
            BlockNumberOrHash::Latest
            | BlockNumberOrHash::Pending
            | BlockNumberOrHash::Finalized
            | BlockNumberOrHash::Safe,
        ) => Ok(created),
        Some(selector) => Ok(bound(calls, tip, Some(selector))?.0),
    }
}

/// Only numeric upper bounds clamp to the captured head. An explicit hash can name a fork.
pub(crate) fn upper(
    calls: &RuntimeCalls,
    tip: &Info<Block>,
    filter: &Filter,
) -> Result<(u32, Option<H256>), RpcError> {
    match bound(calls, tip, filter.upper_bound())? {
        (number, None) if number >= tip.best_number => Ok((tip.best_number, Some(tip.best_hash))),
        selected => Ok(selected),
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
    let (to, last) = upper(calls, &tip, filter)?;
    if from > to {
        return Ok(None);
    }
    let hash = if let Some(hash) = last {
        hash
    } else {
        let hash = calls.client.hash(to).map_err(read)?.ok_or(EthError::MissingHeader)?;
        if calls.client.hash(tip.best_number).map_err(read)? != Some(tip.best_hash) {
            return Err(RpcError::from(EthError::Internal(
                "canonical head changed while selecting log range",
            )));
        }
        hash
    };
    Ok(Some(Range { tip: hash, blocks: u64::from(to) - u64::from(from) + 1, first }))
}

pub(crate) fn query(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    filter: &Filter,
    clock: fn() -> Instant,
) -> Result<Vec<Box<RawValue>>, RpcError> {
    let mut output = Output::started(clock);
    let Some(range) = range(calls, filter)? else { return Ok(output.rows) };
    let response = limit(extensions);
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
        native = output.block(calls, response, None, filter, &native, LogInclusion::Included)?;
        output.rows.get_mut(block_start..).expect("a block only appends rows").reverse();
    }
    timed(output.start, clock())?;
    output.rows.reverse();
    Ok(output.rows)
}

/// Subscriptions keep only the limit after releasing the request account.
pub(crate) fn limit(extensions: &Extensions) -> ResponseLimit {
    match extensions.get::<Response>() {
        Some(response) => response.limit(),
        None => *extensions.get::<ResponseLimit>().expect("dispatch installs the response limit"),
    }
}

/// The same incremental byte, time and result bounds apply to reads and filter polls.
pub(crate) struct Output {
    rows: Vec<Box<RawValue>>,
    bytes: usize,
    start: Instant,
    clock: fn() -> Instant,
}

impl Output {
    pub(crate) fn started(clock: fn() -> Instant) -> Self {
        Self { rows: Vec::new(), bytes: 2, start: clock(), clock }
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
        let placeholder = Self::started(self.clock);
        let mut output = core::mem::replace(self, placeholder);
        let (updated, parent) = crate::rpc::concurrency::read(extensions, move || {
            let parent = output.block(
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
        if let Some(admission) = extensions.get::<Arc<Subscription>>() {
            timed(self.start + admission.wait_time(), (self.clock)())?;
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
        response: ResponseLimit,
        subscription: Option<&Arc<Subscription>>,
        filter: &Filter,
        native: &H256,
        presence: LogInclusion,
    ) -> Result<H256, RpcError> {
        let maximum = response.maximum();
        let Self { rows, bytes, start, clock } = self;
        let mut adjusted = None;
        let header = calls.client.header(*native).map_err(read)?.ok_or(EthError::MissingHeader)?;
        receipt::logs(calls, native, &header, filter.bloom(), |log| {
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
