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
use serde::Deserialize;
use serde_json::value::RawValue;
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_store::ethereum::{Scope, Target};
use sp_blockchain::HeaderBackend as _;
use sp_core::{H256, U256};
use tokio::sync::broadcast;

use crate::rpc::eth::logs::{self, Filter};
use crate::rpc::eth::receipt::LogInclusion;
use crate::rpc::eth::wire::Index;
use crate::rpc::eth::{EthError, block, submit};
use crate::rpc::remote::services::{ReadyEvent, RemotePool};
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
) -> Result<RpcModule<()>, RegisterMethodError> {
    let mut module = RpcModule::new(Filters {
        calls,
        pool,
        leases: Arc::new(registry::Registry::new(spawner, seed)),
        clock,
    });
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
    Ok(crate::rpc::answer::pool_exempt(module.remove_context(), &["eth_getFilterChanges"]))
}

fn polls(module: &mut RpcModule<Filters>) -> Result<(), RegisterMethodError> {
    let _ = module.register_blocking_method("eth_getFilterLogs", |params, filters, ext| {
        let id = id(&params)?;
        let lease = filters.leases.lease(id)?;
        let Some(filter) = lease.filter() else {
            return Err(RpcError::Refuse(Box::new(ErrorObjectOwned::owned(
                -32603,
                format!("Filter id {id} is not a Log filter."),
                None::<()>,
            ))));
        };
        let rows = logs::query(&filters.calls, &ext, filter, filters.clock)?;
        filters.leases.renewed(id);
        Ok(rows)
    })?;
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

async fn changes(
    calls: &RuntimeCalls,
    ext: &Extensions,
    filter: Option<&Arc<Filter>>,
    progress: &mut Progress,
    clock: fn() -> Instant,
) -> Result<Box<RawValue>, RpcError> {
    match (progress, filter) {
        (Progress::Pending { events, waiting, lost, charge }, _) => {
            let maximum = logs::limit(ext).maximum();
            pending(calls, ext, events, waiting, lost, charge, maximum).await
        }
        (Progress::Chain { created, previous, delivered: _ }, None) => {
            let maximum = logs::limit(ext).maximum();
            let best = Head::best(calls);
            let last_head = *previous;
            let floor = if last_head.is_none() { *created } else { 0 };
            let hashes = calls
                .read(ext, move |calls| {
                    let route =
                        route::to(&calls, last_head.as_ref(), &best, floor, maximum, clock)?;
                    let mut hashes = Vec::with_capacity(route.enacted.len());
                    for head in route.enacted {
                        push_hash(
                            &mut hashes,
                            &block::ethereum_hash(&calls, &head.hash)?,
                            maximum,
                        )?;
                    }
                    Ok(hashes)
                })
                .await?;
            let raw = encode(ext, &hashes)?;
            *previous = Some(best);
            Ok(raw)
        }
        (Progress::Chain { created, previous, delivered }, Some(filter)) => {
            log_changes(calls, ext, *created, previous, delivered, filter, clock).await
        }
    }
}

fn push_hash(hashes: &mut Vec<H256>, hash: &H256, maximum: usize) -> Result<(), RpcError> {
    // A quoted 32-byte hex hash occupies 68 bytes; add one separator per preceding hash.
    if 1 + (hashes.len() + 1).saturating_mul(69) > maximum {
        return Err(RpcError::Exceeded { maximum });
    }
    hashes.push(*hash);
    Ok(())
}

fn encode<S: serde::Serialize>(ext: &Extensions, result: &S) -> Result<Box<RawValue>, RpcError> {
    let raw = serde_json::value::to_raw_value(result).map_err(RpcError::Encode)?;
    let limit = logs::limit(ext);
    if !limit.fits(raw.get().len()) {
        return Err(RpcError::Exceeded { maximum: limit.maximum() });
    }
    Ok(raw)
}

const LOST_PENDING: &str = "pending transaction filter lost readiness events";

async fn pending(
    calls: &RuntimeCalls,
    ext: &Extensions,
    events: &mut broadcast::Receiver<ReadyEvent>,
    waiting: &mut Vec<ReadyEvent>,
    lost: &mut bool,
    charge: &mut Charge,
    maximum: usize,
) -> Result<Box<RawValue>, RpcError> {
    if *lost {
        return Err(RpcError::from(EthError::Internal(LOST_PENDING)));
    }
    if waiting.is_empty() {
        let count = events.len();
        if count > logs::MAX_LOGS {
            *lost = true;
            return Err(RpcError::from(EthError::Internal(LOST_PENDING)));
        }
        charge.reserve(waiting, count)?;
        // Probe once even when empty so a closed broadcast sender is observed.
        for _ in 0..count.max(1) {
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
            if waiting.len() == waiting.capacity()
                && let Err(error) = charge.reserve(waiting, 1)
            {
                *lost = true;
                return Err(RpcError::from(error));
            }
            waiting.push(item);
        }
    }
    let mut hashes = Vec::new();
    // The filter maps each extrinsic alone, so one call per block keeps the arrival order.
    for group in waiting.chunk_by(|left, right| left.at == right.at) {
        let Some(first) = group.first() else { continue };
        let extrinsics: Vec<_> = group.iter().map(|event| event.extrinsic.as_ref()).collect();
        for transaction in submit::filtered(calls, ext, &first.at, &extrinsics).await? {
            push_hash(&mut hashes, &transaction.hash(), maximum)?;
        }
    }
    let raw = encode(ext, &hashes)?;
    waiting.clear();
    Ok(raw)
}

async fn log_changes(
    calls: &RuntimeCalls,
    ext: &Extensions,
    created: u32,
    previous: &mut Option<Head>,
    delivered: &mut Option<u32>,
    filter: &Arc<Filter>,
    clock: fn() -> Instant,
) -> Result<Box<RawValue>, RpcError> {
    let response = logs::limit(ext);
    let (last_head, first_delivered) = (*previous, *delivered);
    let filter = Arc::clone(filter);
    let (upper, next_floor, rows) = calls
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
            let route =
                route::to(&calls, last_head.as_ref(), &upper, floor, response.maximum(), clock)?;
            let mut output = logs::Output::started(clock);
            let retracted = route
                .retracted
                .iter()
                .filter(|head| first_delivered.is_some_and(|first| head.number >= first))
                .map(|head| (head, LogInclusion::Removed));
            let enacted = route.enacted.iter().map(|head| (head, LogInclusion::Included));
            for (head, presence) in retracted.chain(enacted) {
                if exact.is_none_or(|expected| expected == Some(head.hash)) {
                    let _ = output.block(&calls, response, &filter, &head.hash, presence)?;
                }
            }
            Ok((upper, route.delivered(first_delivered), output.into_rows()))
        })
        .await?;
    let raw = encode(ext, &rows)?;
    *previous = Some(upper);
    *delivered = next_floor;
    Ok(raw)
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
            let error =
                pending(&calls, &ext, &mut rx, &mut waiting, &mut lost, &mut charge, 1 << 20)
                    .await
                    .unwrap_err();
            let object = ErrorObjectOwned::from(error);
            assert_eq!(object.code(), -32603);
            assert_eq!(object.message(), LOST_PENDING);
            assert!(lost);
        }
    }
}
