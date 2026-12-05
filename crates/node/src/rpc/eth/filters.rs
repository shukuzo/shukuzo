use crate::rpc::answer::Response;
use crate::rpc::eth::block::{self, VERSION_FAILED};
use crate::rpc::eth::logs::{self, Filter};
use crate::rpc::eth::read::capture;
use crate::rpc::eth::receipt::LogInclusion;
use crate::rpc::eth::wire::{BlockNumberOrHash, Index};
use crate::rpc::eth::{EthError, submit};
use crate::rpc::{RpcError, RuntimeCalls, parameters};
use crate::service::{TransactionPool, Valid};
use jsonrpsee::core::RegisterMethodError;
use jsonrpsee::core::server::ConnectionId;
use jsonrpsee::types::{ErrorObjectOwned, Params};
use jsonrpsee::{Extensions, RpcModule};
pub(crate) use registry::Owner;
use registry::Registry;
use route::Head;
use sc_transaction_pool_api::InPoolTransaction as _;
use serde::Deserialize;
use serde_json::value::RawValue;
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_store::ethereum::{Scope, Target};
use sp_blockchain::HeaderBackend as _;
use sp_core::{H256, U256};
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::broadcast;

mod registry;
pub(crate) mod route;

pub(crate) struct Cursor {
    filter: Option<Filter>,
    progress: Progress,
}

enum Progress {
    Chain {
        created: u32,
        delivered: Option<u32>,
        previous: Option<Head>,
    },
    Pending {
        events: broadcast::Receiver<(H256, Arc<Valid>)>,
        waiting: Vec<(H256, Arc<Valid>)>,
        charge: Charge,
        lost: bool,
    },
}

#[derive(Deserialize)]
struct Selected {
    index: Index,
}

#[derive(Deserialize)]
struct Predicate {
    filter: Filter,
}

fn id(params: &Params<'_>) -> Result<usize, RpcError> {
    let selected = parameters(params, |seq| Ok(Selected { index: seq.next().map_err(Box::new)? }))?;
    Ok(selected.index.get())
}

struct Filters {
    calls: RuntimeCalls,
    pool: Arc<TransactionPool>,
    leases: Arc<Registry>,
    local: Owner,
    clock: fn() -> Instant,
}

pub(crate) fn module(
    calls: RuntimeCalls,
    pool: Arc<TransactionPool>,
    spawner: sc_rpc::SubscriptionTaskExecutor,
    local: Owner,
    clock: fn() -> Instant,
    seed: [u64; 2],
) -> Result<RpcModule<()>, RegisterMethodError> {
    let mut module = RpcModule::new(Filters {
        calls,
        pool,
        leases: Arc::new(Registry::new(spawner, seed)),
        local,
        clock,
    });
    let _ = module.register_method("eth_newFilter", |params, filters, ext| {
        filters.create(ext, params.as_str().unwrap_or(""), |_| {
            let named =
                parameters(&params, |seq| Ok(Predicate { filter: seq.next().map_err(Box::new)? }))?;
            let filter = named.filter;
            filter.validate_selectors()?;
            Ok(filters.chain(Some(filter)))
        })
    })?;
    let _ = module.register_method("eth_newBlockFilter", |_, filters, ext| {
        filters.create(ext, "", |_| Ok(filters.chain(None)))
    })?;
    let _ = module.register_method("eth_newPendingTransactionFilter", |_, filters, ext| {
        filters.create(ext, "", |budget| {
            Ok(Cursor {
                filter: None,
                progress: Progress::Pending {
                    events: filters.pool.subscribe_ready(),
                    waiting: Vec::new(),
                    charge: budget.charge(0)?,
                    lost: false,
                },
            })
        })
    })?;
    let _ = module.register_method("eth_uninstallFilter", |params, filters, _| {
        filters.leases.uninstall(id(&params)?)
    })?;
    polls(&mut module)?;
    Ok(crate::rpc::answer::memo(
        module.remove_context(),
        &["eth_getFilterChanges", "eth_getFilterLogs"],
    ))
}

fn polls(module: &mut RpcModule<Filters>) -> Result<(), RegisterMethodError> {
    let _ = module.register_async_method("eth_getFilterLogs", async |params, filters, ext| {
        let id = id(&params)?;
        let lease = filters.leases.lease(id)?;
        let cursor = lease.cursor().lock().await;
        let Some(filter) = &cursor.filter else {
            return Err(RpcError::Refuse(Box::new(ErrorObjectOwned::owned(
                -32603,
                format!("Filter id {id} is not a Log filter."),
                None::<()>,
            ))));
        };
        let Ok(result) = tokio::time::timeout(
            logs::TIMEOUT,
            logs::query(&filters.calls, &ext, filter, filters.clock),
        )
        .await
        else {
            return Err(RpcError::from(EthError::Internal("query timeout of 10 seconds exceeded")));
        };
        let rows = result?;
        filters.leases.renewed(id);
        Ok(rows)
    })?;
    let _ =
        module.register_async_method("eth_getFilterChanges", async |params, filters, ext| {
            let id = id(&params)?;
            let lease = filters.leases.lease(id)?;
            let mut cursor = lease.cursor().lock().await;
            let Ok(result) = tokio::time::timeout(
                logs::TIMEOUT,
                changes(&filters.calls, &ext, &mut cursor, filters.clock),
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
    fn chain(&self, filter: Option<Filter>) -> Cursor {
        Cursor {
            filter,
            progress: Progress::Chain {
                created: self.calls.client.info().best_number,
                delivered: None,
                previous: None,
            },
        }
    }

    fn create(
        &self,
        ext: &Extensions,
        input: &str,
        make: impl FnOnce(&Arc<Budget>) -> Result<Cursor, RpcError>,
    ) -> Result<U256, RpcError> {
        let owner = ext.get::<Owner>().unwrap_or(&self.local);
        let base = size_of::<Cursor>() + 16 * size_of::<usize>();
        let decode = Filter::decode_limit(input);
        let mut charge = owner.budget.charge(base.checked_add(decode).ok_or(RpcError::Busy)?)?;
        let cursor = make(&owner.budget)?;
        let retained = cursor.filter.as_ref().map(Filter::allocated).unwrap_or(0);
        charge.resize(base.checked_add(retained).ok_or(RpcError::Busy)?)?;
        self.leases.create(ext.get::<ConnectionId>().copied(), owner.maximum, charge, cursor)
    }
}

async fn changes(
    calls: &RuntimeCalls,
    ext: &Extensions,
    cursor: &mut Cursor,
    clock: fn() -> Instant,
) -> Result<Box<RawValue>, RpcError> {
    match (&mut cursor.progress, &cursor.filter) {
        (Progress::Pending { events, waiting, lost, charge }, _) => {
            let maximum = logs::limit(ext).maximum();
            pending(calls, ext, events, waiting, lost, charge, maximum).await
        }
        (Progress::Chain { created, previous, delivered: _ }, None) => {
            let maximum = logs::limit(ext).maximum();
            let best = Head::best(calls);
            let route = route::to(
                calls,
                previous.as_ref(),
                &best,
                if previous.is_none() { *created } else { 0 },
                maximum,
                clock,
            )?;
            let mut hashes = Vec::new();
            for head in route.enacted {
                push_hash(
                    &mut hashes,
                    &block::ethereum_hash(calls, ext, &head.hash).await?,
                    maximum,
                )?;
            }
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

fn encode(ext: &Extensions, result: &impl serde::Serialize) -> Result<Box<RawValue>, RpcError> {
    let raw = serde_json::value::to_raw_value(result).map_err(RpcError::Encode)?;
    if let Some(response) = ext.get::<Response>()
        && !response.fits(raw.get().len())
    {
        return Err(RpcError::Exceeded { maximum: response.maximum() });
    }
    Ok(raw)
}

async fn pending(
    calls: &RuntimeCalls,
    ext: &Extensions,
    events: &mut broadcast::Receiver<(H256, Arc<Valid>)>,
    waiting: &mut Vec<(H256, Arc<Valid>)>,
    lost: &mut bool,
    charge: &mut Charge,
    maximum: usize,
) -> Result<Box<RawValue>, RpcError> {
    if *lost {
        return Err(RpcError::from(EthError::Internal(
            "pending transaction filter lost readiness events",
        )));
    }
    if waiting.is_empty() {
        let count = events.len();
        if count > logs::MAX_LOGS {
            *lost = true;
            return Err(RpcError::from(EthError::Internal(
                "pending transaction filter lost readiness events",
            )));
        }
        charge.reserve(waiting, count)?;
        for _ in 0..count {
            match events.try_recv() {
                Ok(item) => waiting.push(item),
                Err(broadcast::error::TryRecvError::Empty) => break,
                Err(
                    broadcast::error::TryRecvError::Lagged(_)
                    | broadcast::error::TryRecvError::Closed,
                ) => {
                    *lost = true;
                    return Err(RpcError::from(EthError::Internal(
                        "pending transaction filter lost readiness events",
                    )));
                }
            }
        }
    }
    let mut hashes = Vec::new();
    // The filter maps each extrinsic alone, so one call per block keeps the arrival order.
    for group in waiting.chunk_by(|(left, _), (right, _)| left == right) {
        let Some((native, _)) = group.first() else { continue };
        let at = capture(calls, native, VERSION_FAILED)?;
        let extrinsics: Vec<_> =
            group.iter().map(|(_, admitted)| admitted.data().as_ref()).collect();
        for transaction in submit::filtered(calls, ext, &at, &extrinsics).await? {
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
    filter: &Filter,
    clock: fn() -> Instant,
) -> Result<Box<RawValue>, RpcError> {
    let tip = calls.client.info();
    let best = Head { number: tip.best_number, hash: tip.best_hash };
    let floor = match filter.lower_bound() {
        None | Some(BlockNumberOrHash::Earliest) => 0,
        Some(
            BlockNumberOrHash::Latest
            | BlockNumberOrHash::Pending
            | BlockNumberOrHash::Finalized
            | BlockNumberOrHash::Safe,
        ) => created,
        Some(bound) => logs::bound(calls, &tip, Some(bound))?.0,
    };
    let floor = if previous.is_none() { floor.max(created) } else { floor };
    let (height, selected_hash) = logs::bound(calls, &tip, filter.upper_bound())?;
    let number = if selected_hash.is_some() { height } else { height.min(best.number) };
    let upper = if let Some(hash) = selected_hash {
        Head { number, hash }
    } else if number == best.number {
        best
    } else {
        let hash = calls
            .client
            .hash(number)
            .map_err(|source| EthError::Read {
                message: "Fetch filter upper bound failed",
                source: Box::new(source),
            })?
            .ok_or(EthError::MissingHeader)?;
        Head { number, hash }
    };
    let exact = if let Some(ethereum_hash) = filter.block_hash() {
        Some(
            block::occurrence(calls, Target::Block, ethereum_hash, Scope::Retained)?
                .map(|(native, _)| native),
        )
    } else {
        None
    };
    let route =
        route::to(calls, previous.as_ref(), &upper, floor, logs::limit(ext).maximum(), clock)?;
    let next_floor = route.delivered(*delivered);
    let mut output = logs::Output::started(clock, filter);
    for (presence, heads) in
        [(LogInclusion::Removed, route.retracted), (LogInclusion::Included, route.enacted)]
    {
        for head in heads {
            if presence.removed() && delivered.is_none_or(|first| head.number < first) {
                continue;
            }
            if exact.is_none_or(|expected| expected == Some(head.hash)) {
                let _ = output.append(calls, ext, filter, &head.hash, presence).await?;
            }
        }
    }
    let rows = output.into_rows();
    let raw = encode(ext, &rows)?;
    *previous = Some(upper);
    *delivered = next_floor;
    Ok(raw)
}
