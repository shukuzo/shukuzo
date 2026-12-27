//! The logs of a block or a range.

use core::ops::RangeInclusive;
use core::time::Duration;
use std::sync::Arc;
use std::time::Instant;

pub(crate) use filter::{BlockScope, Bloom, Filter, RawFilter};
use jsonrpsee::Extensions;
use serde::Deserialize;
use serde_json::value::RawValue;
use shukuzo_core::block::Block;
use shukuzo_store::ethereum::{Scope, Target};
use sp_blockchain::{HeaderBackend as _, Info};
use sp_core::H256;

use crate::boundary;
use crate::boundary::wire::EthLogsRequest;
use crate::rpc::answer::{Allocation, Producer, Response, ResponseLimit, Writer};
use crate::rpc::concurrency::Subscription;
use crate::rpc::eth::receipt::{self, LogInclusion};
use crate::rpc::eth::wire::BlockNumberOrHash;
use crate::rpc::eth::{EthError, block};
use crate::rpc::server::Entry;
use crate::rpc::{RpcError, RuntimeCalls};

pub mod filter;

/// The shipped Subtensor log-query limit and timeout, for exact hashes and ranges alike.
pub(crate) const MAX_LOGS: usize = 10_000;
pub(crate) const TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Deserialize)]
pub(crate) struct FilterParams {
    pub filter: RawFilter,
}

/// `eth_getLogs`, whose rows go into the answer as they were counted.
pub(crate) fn entry(calls: RuntimeCalls, clock: fn() -> Instant) -> (&'static str, Entry) {
    let producer: Arc<Producer> = Arc::new(move |params, ext, writer| {
        let _filter_guard = ext
            .get::<crate::rpc::eth::filters::Owner>()
            .ok_or(EthError::Internal("filter owner is unavailable"))?
            .budget
            .charge(Filter::decode_limit(params.as_str().unwrap_or("")))?;
        let named = crate::rpc::parameters(&params, |sequence| {
            Ok(FilterParams { filter: sequence.next().map_err(Box::new)? })
        })?;
        let filter = named.filter.into_filter()?;
        query(&calls, ext, &filter, clock)?.write(writer)
    });
    ("eth_getLogs", Entry::Native(producer))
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

/// The first height of a live filter or subscription where the selector fixes it without a read;
/// a symbolic tag stands for the height `created`.
pub(crate) fn pinned(selector: Option<&BlockNumberOrHash>, created: u32) -> Option<u32> {
    match selector {
        None | Some(BlockNumberOrHash::Earliest) => Some(0),
        Some(
            BlockNumberOrHash::Latest
            | BlockNumberOrHash::Pending
            | BlockNumberOrHash::Finalized
            | BlockNumberOrHash::Safe,
        ) => Some(created),
        Some(BlockNumberOrHash::Number(_) | BlockNumberOrHash::Hash { hash: _, canonical: _ }) => {
            None
        }
    }
}

pub(crate) fn lower_bound(
    calls: &RuntimeCalls,
    tip: &Info<Block>,
    selector: Option<&BlockNumberOrHash>,
    created: u32,
) -> Result<u32, RpcError> {
    match pinned(selector, created) {
        Some(first) => Ok(first),
        None => Ok(bound(calls, tip, selector)?.0),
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
    blocks: RangeInclusive<u32>,
    first: Option<H256>,
}

fn range(calls: &RuntimeCalls, filter: &Filter) -> Result<Option<Range>, RpcError> {
    let from_selector = match filter.scope() {
        BlockScope::BlockHash(hash) => {
            let Some((tip, _)) = block::occurrence(calls, Target::Block, hash, Scope::Retained)?
            else {
                return Ok(None);
            };
            let number = calls.client.number(tip).map_err(read)?.ok_or(EthError::MissingHeader)?;
            return Ok(Some(Range { tip, blocks: number..=number, first: None }));
        }
        BlockScope::Range { from, to: _ } => from.as_ref(),
    };
    let tip = calls.client.info();
    let (from, first) = bound(calls, &tip, from_selector)?;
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
    Ok(Some(Range { tip: hash, blocks: from..=to, first }))
}

pub(crate) fn query(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    filter: &Filter,
    clock: fn() -> Instant,
) -> Result<Output, RpcError> {
    let mut output = Output::started(extensions, clock)?;
    let Some(range) = range(calls, filter)? else { return Ok(output) };
    let Range { tip: mut native, blocks, first } = range;
    let from = *blocks.start();
    let finalized = calls.client.info().finalized_number;
    let mut walked = false;
    // Bound: each pass moves to the parent of a block above the first or ends with the range.
    for number in blocks.rev() {
        if !Response::of(extensions).is_awaited() {
            return Err(RpcError::Busy);
        }
        let block_start = output.rows.len();
        if !walked && number <= finalized {
            let canonical = calls.client.hash(number).map_err(read)? == Some(native);
            let joined = first.is_none() || calls.client.hash(from).map_err(read)? == first;
            walked = !(canonical
                && joined
                && output.stored(calls, extensions, filter, from..=number)?);
            if !walked {
                output.rows.get_mut(block_start..).expect("a range only appends rows").reverse();
                break;
            }
        }
        if number == from && first.is_some_and(|hash| hash != native) {
            return Err(RpcError::from(EthError::Internal(
                "log range endpoints have different ancestry",
            )));
        }
        // The parent chain is stable even across a reorg. Reverse each block's rows here,
        // then the whole result, to return ascending blocks with their original log order.
        native = output.block(calls, extensions, filter, &native, LogInclusion::Included)?;
        output.rows.get_mut(block_start..).expect("a block only appends rows").reverse();
    }
    timed(output.start, clock())?;
    output.rows.reverse();
    Ok(output)
}

/// Subscriptions keep only the limit after releasing the request account.
pub(crate) fn limit(extensions: &Extensions) -> ResponseLimit {
    match extensions.get::<Response>() {
        Some(response) => response.limit(),
        None => *extensions.get::<ResponseLimit>().expect("dispatch installs the response limit"),
    }
}

/// The time limit of one log subscription update, without its waits for admission.
pub(crate) struct Deadline {
    start: Instant,
    clock: fn() -> Instant,
}

impl Deadline {
    pub(crate) fn started(clock: fn() -> Instant) -> Self {
        Self { start: clock(), clock }
    }

    pub(crate) fn check(&self, extensions: &Extensions) -> Result<(), RpcError> {
        let wait = extensions
            .get::<Arc<Subscription>>()
            .map(|subscription| subscription.wait_time())
            .unwrap_or(Duration::ZERO);
        timed(self.start + wait, (self.clock)())
    }
}

/// The same incremental byte, time and result bounds apply to reads and filter polls.
pub(crate) struct Output {
    rows: Vec<Box<RawValue>>,
    /// The length of the rows as a JSON list.
    bytes: usize,
    room: Allocation,
    start: Instant,
    clock: fn() -> Instant,
}

impl Output {
    pub(crate) fn started(
        extensions: &Extensions,
        clock: fn() -> Instant,
    ) -> Result<Self, RpcError> {
        let room = Allocation::held(extensions, 0)?;
        Ok(Self { rows: Vec::new(), bytes: 2, room, start: clock(), clock })
    }

    /// Appends the logs of block `native` that `filter` matches and answers its parent.
    pub(crate) fn block(
        &mut self,
        calls: &RuntimeCalls,
        extensions: &Extensions,
        filter: &Filter,
        native: &H256,
        presence: LogInclusion,
    ) -> Result<H256, RpcError> {
        let response = Response::of(extensions);
        let maximum = response.maximum();
        let Self { rows, bytes, room, start, clock } = self;
        if !response.is_awaited() {
            return Err(RpcError::Busy);
        }
        timed(*start, clock())?;
        let header = block::read_header(calls, native, "Fetch log range header failed")?;
        receipt::logs(calls, native, &header, filter.bloom(), |log| {
            if !response.is_awaited() {
                return Err(RpcError::Busy);
            }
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
            room.hold(extensions, size_of::<Box<RawValue>>() + row.get().len())?;
            rows.push(row);
            *bytes = next;
            Ok(())
        })?;
        Ok(header.parent_hash)
    }

    /// The rows, their length as a JSON list and the room they hold.
    pub(crate) fn into_parts(self) -> (Vec<Box<RawValue>>, usize, Allocation) {
        (self.rows, self.bytes, self.room)
    }

    /// Writes the rows as a JSON list, each released once it is written.
    pub(crate) fn write(self, writer: &mut Writer<&[Extensions]>) -> Result<(), RpcError> {
        let Self { rows, bytes, room: _room, start: _, clock: _ } = self;
        // The brace that ends the response follows the result.
        writer.make_room(bytes + 1)?;
        writer.list(rows, |writer, row| writer.append(row.get().as_bytes()))
    }

    /// Appends the logs of the finalized `blocks` that `filter` matches, in ascending order.
    /// Answers false, and appends nothing, where the node's history does not cover them.
    fn stored(
        &mut self,
        calls: &RuntimeCalls,
        extensions: &Extensions,
        filter: &Filter,
        blocks: RangeInclusive<u32>,
    ) -> Result<bool, RpcError> {
        let before = (self.rows.len(), self.bytes, self.room.bytes());
        let mut next = Some(*blocks.start());
        // Bound: each step starts after the blocks of the one before and ends with the range.
        while let Some(first) = next {
            if !Response::of(extensions).is_awaited() {
                return Err(RpcError::Busy);
            }
            timed(self.start, (self.clock)())?;
            let last = boundary::step_end(first, *blocks.end());
            let request = EthLogsRequest { first, last, bloom: filter.bloom().clone() };
            let step = calls.client.backend().boundary().call(request);
            let Some(step) = step.map_err(|error| read(error.into_blockchain_error()))? else {
                self.rows.truncate(before.0);
                self.bytes = before.1;
                self.room.shrink(self.room.bytes() - before.2);
                return Ok(false);
            };
            for native in &step.blocks {
                let _ = self.block(calls, extensions, filter, native, LogInclusion::Included)?;
            }
            next = match step.next {
                Some(block) => Some(block),
                None if last < *blocks.end() => Some(last + 1),
                None => None,
            };
        }
        Ok(true)
    }
}
