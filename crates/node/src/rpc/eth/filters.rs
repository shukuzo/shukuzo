use std::sync::Arc;
use std::time::Instant;

use jsonrpsee::core::RegisterMethodError;
use jsonrpsee::core::server::ConnectionId;
use jsonrpsee::types::{ErrorObjectOwned, Params};
use jsonrpsee::{Extensions, RpcModule};
pub(crate) use registry::Owner;

/// Global maximum number of simultaneously active Ethereum filters across all clients.
pub(crate) const MAX_FILTERS: usize = 4_096;

/// Dedicated memory budget for Ethereum filter state and `eth_subscribe("logs")` filters.
pub(crate) const FILTER_BUDGET_BYTES: usize = 32 << 20;
use route::Head;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_store::ethereum::{Scope, Target};
use sp_blockchain::HeaderBackend as _;
use sp_core::{H256, U256};
use tokio::sync::broadcast;

use crate::rpc::answer::{Allocation, Held, Producer, Response};
use crate::rpc::eth::logs::{self, Filter};
use crate::rpc::eth::receipt::LogInclusion;
use crate::rpc::eth::wire::Index;
use crate::rpc::eth::{EthError, block, submit};
use crate::rpc::remote::services::{ReadyEvent, RemotePool};
use crate::rpc::server::Entry;
use crate::rpc::{RpcError, RuntimeCalls};

mod registry;
pub(crate) mod route;

pub(crate) enum Progress {
    Chain {
        created: u32,
        delivered: Option<u32>,
        previous: Option<Head>,
    },
    Pending {
        events: broadcast::Receiver<ReadyEvent>,
        waiting: Vec<ReadyEvent>,
        charge: Charge,
        lost: bool,
    },
}

#[derive(Deserialize)]
struct Selected {
    index: Index,
}

fn id(params: &Params<'_>) -> Result<u64, RpcError> {
    let selected = crate::rpc::parameters(params, |seq| {
        Ok(Selected { index: seq.next().map_err(Box::new)? })
    })?;
    Ok(crate::cast::widen_usize_to_u64(selected.index.get()))
}

struct Filters {
    calls: RuntimeCalls,
    pool: Arc<RemotePool>,
    leases: Arc<registry::Registry>,
    clock: fn() -> Instant,
}

pub(crate) fn module(
    calls: RuntimeCalls,
    pool: Arc<RemotePool>,
    spawner: sc_rpc::SubscriptionTaskExecutor,
    local: Owner,
    clock: fn() -> Instant,
    seed: [u64; 2],
) -> Result<(RpcModule<()>, (&'static str, Entry)), RegisterMethodError> {
    let context = Arc::new(Filters {
        calls,
        pool,
        leases: Arc::new(registry::Registry::new(spawner, seed)),
        clock,
    });
    let mut module = RpcModule::from_arc(Arc::clone(&context));
    let _ = module.extensions_mut().insert(local);
    let _ = module.register_method("eth_newFilter", |params, filters, ext| {
        filters.create(ext, params.as_str().unwrap_or(""), |_| {
            let named = crate::rpc::parameters(&params, |seq| {
                Ok(logs::FilterParams { filter: seq.next().map_err(Box::new)? })
            })?;
            let filter = named.filter.into_filter()?;
            Ok((Some(filter), filters.chain()))
        })
    })?;
    let _ = module.register_method("eth_newBlockFilter", |_, filters, ext| {
        filters.create(ext, "", |_| Ok((None, filters.chain())))
    })?;
    let _ = module.register_method("eth_newPendingTransactionFilter", |_, filters, ext| {
        filters.create(ext, "", |budget| {
            let progress = Progress::Pending {
                events: filters.pool.subscribe_ready(),
                waiting: Vec::new(),
                charge: budget.charge(0)?,
                lost: false,
            };
            Ok((None, progress))
        })
    })?;
    let _ = module.register_method("eth_uninstallFilter", |params, filters, _| {
        filters.leases.uninstall(id(&params)?)
    })?;
    polls(&mut module)?;
    let module =
        crate::rpc::answer::pool_exempt(module.remove_context(), &["eth_getFilterChanges"]);
    let logs: Arc<Producer> = Arc::new(move |params, ext, writer| {
        let id = id(&params)?;
        let lease = context.leases.lease(id)?;
        let Some(filter) = lease.filter() else {
            return Err(RpcError::Refuse(Box::new(ErrorObjectOwned::owned(
                -32603,
                format!("Filter id {id} is not a Log filter."),
                None::<()>,
            ))));
        };
        let rows = logs::query(&context.calls, ext, filter, context.clock)?;
        context.leases.renewed(id);
        rows.write(writer)
    });
    Ok((module, ("eth_getFilterLogs", Entry::Native(logs))))
}

fn polls(module: &mut RpcModule<Filters>) -> Result<(), RegisterMethodError> {
    let _ =
        module.register_async_method("eth_getFilterChanges", async |params, filters, ext| {
            let id = id(&params)?;
            let lease = filters.leases.lease(id)?;
            let mut progress = lease.progress().lock().await;
            let Ok(result) = tokio::time::timeout(
                logs::TIMEOUT,
                changes(&filters.calls, &ext, lease.filter(), &mut progress, filters.clock),
            )
            .await
            else {
                return Err(RpcError::from(EthError::Internal(
                    "query timeout of 10 seconds exceeded",
                )));
            };
            let rows = result?;
            filters.leases.renewed(id);
            Ok(rows)
        })?;
    Ok(())
}

impl Filters {
    fn chain(&self) -> Progress {
        Progress::Chain {
            created: self.calls.client.info().best_number,
            delivered: None,
            previous: None,
        }
    }

    fn create<F: FnOnce(&Arc<Budget>) -> Result<(Option<Filter>, Progress), RpcError>>(
        &self,
        ext: &Extensions,
        input: &str,
        make: F,
    ) -> Result<U256, RpcError> {
        let owner = ext.get::<Owner>().ok_or(EthError::Internal("filter owner is unavailable"))?;
        let base = size_of::<registry::Lease>() + 16 * size_of::<usize>();
        let decode = Filter::decode_limit(input);
        let mut charge = owner.budget.charge(base.checked_add(decode).ok_or(RpcError::Busy)?)?;
        let (filter, progress) = make(&owner.budget)?;
        let retained = filter.as_ref().map(Filter::allocated).unwrap_or(0);
        charge.resize(base.checked_add(retained).ok_or(RpcError::Busy)?)?;
        let client = *ext
            .get::<ConnectionId>()
            .ok_or(EthError::Internal("filter connection is unavailable"))?;
        self.leases.create(client, owner.maximum, charge, filter, progress)
    }
}

/// What a poll answers.
#[derive(Serialize)]
#[serde(untagged)]
enum Changes {
    Hashes(Vec<H256>),
    Logs(Vec<Box<RawValue>>),
}

async fn changes(
    calls: &RuntimeCalls,
    ext: &Extensions,
    filter: Option<&Arc<Filter>>,
    progress: &mut Progress,
    clock: fn() -> Instant,
) -> Result<Held<Changes>, RpcError> {
    match (progress, filter) {
        (Progress::Pending { events, waiting, lost, charge }, _) => {
            pending(calls, ext, events, waiting, lost, charge).await
        }
        (Progress::Chain { created, previous, delivered: _ }, None) => {
            let maximum = Response::of(ext).maximum();
            let best = Head::best(calls);
            let last_head = *previous;
            let floor = if last_head.is_none() { *created } else { 0 };
            let extensions = ext.clone();
            let (hashes, room) = calls
                .read(ext, move |calls| {
                    let route =
                        route::to(&calls, last_head.as_ref(), &best, floor, maximum, clock)?;
                    let count = route.enacted.len();
                    if hash_list(count) > maximum {
                        return Err(RpcError::Exceeded { maximum });
                    }
                    let bytes = count.saturating_mul(size_of::<Head>() + size_of::<H256>());
                    let room = Allocation::held(&extensions, bytes)?;
                    let hashes = read_enacted_hashes(&calls, &extensions, route.enacted)?;
                    Ok((hashes, room))
                })
                .await?;
            let length = hash_list(hashes.len());
            let answer = Held::admitted(ext, Changes::Hashes(hashes), length, room).await?;
            *previous = Some(best);
            Ok(answer)
        }
        (Progress::Chain { created, previous, delivered }, Some(filter)) => {
            log_changes(calls, ext, *created, previous, delivered, filter, clock).await
        }
    }
}

/// Reads the Ethereum hashes for each enacted block while the caller is still waiting.
fn read_enacted_hashes(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    enacted: Vec<Head>,
) -> Result<Vec<H256>, RpcError> {
    let response = Response::of(extensions);
    let mut hashes = Vec::with_capacity(enacted.len());
    for head in enacted {
        if !response.is_awaited() {
            return Err(RpcError::Busy);
        }
        hashes.push(block::ethereum_hash(calls, &head.hash)?);
    }
    Ok(hashes)
}

/// The length of a JSON list of `count` hashes: each takes 68 bytes, and all but the first a
/// separator.
fn hash_list(count: usize) -> usize {
    2 + count.saturating_mul(69).saturating_sub(1)
}

const LOST_PENDING: &str = "pending transaction filter lost readiness events";

async fn pending(
    calls: &RuntimeCalls,
    ext: &Extensions,
    events: &mut broadcast::Receiver<ReadyEvent>,
    waiting: &mut Vec<ReadyEvent>,
    lost: &mut bool,
    charge: &mut Charge,
) -> Result<Held<Changes>, RpcError> {
    if *lost {
        return Err(RpcError::from(EthError::Internal(LOST_PENDING)));
    }
    if waiting.is_empty() {
        let count = events.len();
        if count > logs::MAX_LOGS {
            *lost = true;
            return Err(RpcError::from(EthError::Internal(LOST_PENDING)));
        }
        // Probe once even when empty so a closed broadcast sender is observed.
        let probes = count.max(1);
        charge.reserve(waiting, probes)?;
        for _ in 0..probes {
            let item = match events.try_recv() {
                Ok(item) => item,
                Err(broadcast::error::TryRecvError::Empty) => break,
                Err(
                    broadcast::error::TryRecvError::Lagged(_)
                    | broadcast::error::TryRecvError::Closed,
                ) => {
                    *lost = true;
                    return Err(RpcError::from(EthError::Internal(LOST_PENDING)));
                }
            };
            waiting.push(item);
        }
    }
    // The filter answers at most one transaction for each extrinsic.
    let room = Allocation::admitted(ext, waiting.len() * size_of::<H256>()).await?;
    let mut hashes = Vec::with_capacity(waiting.len());
    let response = Response::of(ext);
    // The filter maps each extrinsic alone, so one call per block keeps the arrival order.
    for group in waiting.chunk_by(|left, right| left.at == right.at) {
        let Some(first) = group.first() else { continue };
        let extrinsics: Vec<_> = group.iter().map(|event| event.extrinsic.as_ref()).collect();
        let transactions = submit::filtered(calls, ext, &first.at, &extrinsics).await?;
        hashes.extend(transactions.iter().map(ethereum::TransactionV3::hash));
        if !response.fits(hash_list(hashes.len())) {
            return Err(RpcError::Exceeded { maximum: response.maximum() });
        }
    }
    let length = hash_list(hashes.len());
    let answer = Held::admitted(ext, Changes::Hashes(hashes), length, room).await?;
    waiting.clear();
    Ok(answer)
}

async fn log_changes(
    calls: &RuntimeCalls,
    ext: &Extensions,
    created: u32,
    previous: &mut Option<Head>,
    delivered: &mut Option<u32>,
    filter: &Arc<Filter>,
    clock: fn() -> Instant,
) -> Result<Held<Changes>, RpcError> {
    let extensions = ext.clone();
    let (last_head, first_delivered) = (*previous, *delivered);
    let filter = Arc::clone(filter);
    let (upper, next_floor, output) = calls
        .read(ext, move |calls| {
            let tip = calls.client.info();
            let floor = logs::lower_bound(&calls, &tip, filter.lower_bound(), created)?;
            let floor = if last_head.is_none() { floor.max(created) } else { floor };
            let (number, selected) = logs::upper(&calls, &tip, &filter)?;
            let hash = match selected {
                Some(hash) => hash,
                None => calls
                    .client
                    .hash(number)
                    .map_err(|source| EthError::Read {
                        message: "Fetch filter upper bound failed",
                        source: Box::new(source),
                    })?
                    .ok_or(EthError::MissingHeader)?,
            };
            let upper = Head { number, hash };
            let exact = if let Some(ethereum_hash) = filter.block_hash() {
                Some(
                    block::occurrence(&calls, Target::Block, ethereum_hash, Scope::Retained)?
                        .map(|(native, _)| native),
                )
            } else {
                None
            };
            let maximum = Response::of(&extensions).maximum();
            let route = route::to(&calls, last_head.as_ref(), &upper, floor, maximum, clock)?;
            let mut output = logs::Output::started(&extensions, clock)?;
            let retracted = route
                .retracted
                .iter()
                .filter(|head| first_delivered.is_some_and(|first| head.number >= first))
                .map(|head| (head, LogInclusion::Removed));
            let enacted = route.enacted.iter().map(|head| (head, LogInclusion::Included));
            for (head, presence) in retracted.chain(enacted) {
                if !Response::of(&extensions).is_awaited() {
                    return Err(RpcError::Busy);
                }
                if exact.is_none_or(|expected| expected == Some(head.hash)) {
                    let _ = output.block(&calls, &extensions, &filter, &head.hash, presence)?;
                }
            }
            Ok((upper, route.delivered(first_delivered), output))
        })
        .await?;
    let (rows, length, room) = output.into_parts();
    let answer = Held::admitted(ext, Changes::Logs(rows), length, room).await?;
    *previous = Some(upper);
    *delivered = next_floor;
    Ok(answer)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn empty_closed_pending_filter_reports_lost_readiness_events() {
        let node = crate::rpc::eth::tests::native();
        let calls = node.calls();
        let mut ext = Extensions::new();
        let _ = ext.insert(crate::rpc::answer::ResponseLimit::new(1 << 20, 0));
        let (tx, mut rx) = broadcast::channel(4);
        drop(tx);
        let mut waiting = Vec::new();
        let mut lost = false;
        let budget = Arc::new(Budget::try_new(1 << 20).unwrap());
        let mut charge = budget.charge(0).unwrap();

        for _ in 0..2 {
            let error = pending(&calls, &ext, &mut rx, &mut waiting, &mut lost, &mut charge)
                .await
                .err()
                .unwrap();
            let object = ErrorObjectOwned::from(error);
            assert_eq!(object.code(), -32603);
            assert_eq!(object.message(), LOST_PENDING);
            assert!(lost);
        }
    }
}
