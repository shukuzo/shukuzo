use std::sync::Arc;
use std::time::Instant;

use jsonrpsee::core::RegisterMethodError;
use jsonrpsee::core::server::{SubscriptionCloseResponse, SubscriptionMessage, SubscriptionSink};
use jsonrpsee::types::ErrorObjectOwned;
use jsonrpsee::{Extensions, RpcModule};
use sc_network_sync::SyncingService;
use sc_transaction_pool_api::InPoolTransaction as _;
use serde::{Deserialize, Serialize};
use shukuzo_core::block::Block;
use shukuzo_core::memory::Charge;
use sp_blockchain::HeaderBackend as _;
use sp_core::H256;
use tokio::sync::broadcast;

use crate::rpc::answer::{Response, Serialization};
use crate::rpc::concurrency::{self, Connection, Permits, Subscription};
use crate::rpc::eth::filters::route::{self, Head};
use crate::rpc::eth::logs::{self, Filter};
use crate::rpc::eth::receipt::LogInclusion;
use crate::rpc::eth::{EthError, block, submit};
use crate::rpc::{RpcError, RuntimeCalls};
use crate::service::{TransactionPool, Valid};
use crate::warp::syncing::Syncing;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
enum Kind {
    NewHeads,
    Logs,
    NewPendingTransactions,
    Syncing,
}

#[derive(Deserialize)]
struct Subscribe {
    kind: Kind,
    params: Option<Filter>,
}

struct Subscriptions {
    calls: RuntimeCalls,
    pool: Arc<TransactionPool>,
    sync: Arc<SyncingService<Block>>,
    transitions: Arc<Syncing>,
    starting: u32,
    local: crate::rpc::eth::filters::Owner,
    clock: fn() -> Instant,
}

enum Feed {
    Blocks { previous: Head, updates: broadcast::Receiver<(u32, H256)> },
    Pending(broadcast::Receiver<(H256, Arc<Valid>)>),
    Sync { initial: bool, updates: broadcast::Receiver<bool> },
}

enum SyncStatus {
    Syncing,
    Synced,
}

impl From<bool> for SyncStatus {
    fn from(major: bool) -> Self {
        if major { Self::Syncing } else { Self::Synced }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Progress {
    starting_block: u32,
    current_block: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    highest_block: Option<u32>,
}

pub(crate) fn module(
    calls: RuntimeCalls,
    pool: Arc<TransactionPool>,
    _spawner: sc_rpc::SubscriptionTaskExecutor,
    sync: Arc<SyncingService<Block>>,
    transitions: Arc<Syncing>,
    local: crate::rpc::eth::filters::Owner,
    clock: fn() -> Instant,
) -> Result<RpcModule<()>, RegisterMethodError> {
    let starting = calls.client.info().best_number;
    let mut module =
        RpcModule::new(Subscriptions { calls, pool, sync, transitions, starting, local, clock });
    let _ = module.register_subscription(
        "eth_subscribe",
        "eth_subscription",
        "eth_unsubscribe",
        async |params, pending, context, mut ext| {
            let owner = ext.get::<crate::rpc::eth::filters::Owner>().unwrap_or(&context.local);
            let decode = Filter::decode_limit(params.as_str().unwrap_or(""));
            let mut reservation = match owner.budget.charge(decode) {
                Ok(charge) => charge,
                Err(error) => {
                    pending.reject(ErrorObjectOwned::from(RpcError::ChargeAnswer(error))).await;
                    return SubscriptionCloseResponse::None;
                }
            };
            let request = crate::rpc::parameters(&params, |seq| {
                Ok(Subscribe {
                    kind: seq.next().map_err(Box::new)?,
                    params: seq.optional_next().map_err(Box::new)?,
                })
            });
            let feed = match request {
                Ok(request) => context.open(request),
                Err(error) => {
                    pending.reject(*error).await;
                    return SubscriptionCloseResponse::None;
                }
            };
            let (feed, filter) = match feed {
                Ok(feed) => feed,
                Err(error) => {
                    pending.reject(ErrorObjectOwned::from(error)).await;
                    return SubscriptionCloseResponse::None;
                }
            };
            let retained = filter.as_ref().map(Filter::allocated).unwrap_or(0);
            if retained > decode {
                pending.reject(ErrorObjectOwned::from(RpcError::Busy)).await;
                return SubscriptionCloseResponse::None;
            }
            reservation.shrink(decode - retained);
            let Ok(sink) = pending.accept().await else { return SubscriptionCloseResponse::None };
            drop(params);
            drop(ext.remove::<Arc<Charge>>());
            drop(ext.remove::<Serialization>());
            drop(ext.remove::<Permits>());
            if let Some(response) = ext.remove::<Response>() {
                let _ = ext.insert(response.limit());
            }
            let connection = ext.remove::<Connection>();
            let subscription =
                Subscription::new(connection, Arc::clone(context.calls.memo.serving()));
            let _ = ext.insert(Arc::new(subscription));
            let result = tokio::select! {
                () = sink.closed() => return SubscriptionCloseResponse::None,
                result = context.serve(feed, filter.as_ref(), &ext, &sink) => result,
            };
            match result {
                Ok(()) => SubscriptionCloseResponse::None,
                Err(error) => SubscriptionCloseResponse::NotifErr(SubscriptionMessage::from(
                    String::from(ErrorObjectOwned::from(error).message()),
                )),
            }
        },
    )?;
    Ok(module.remove_context())
}

impl Subscriptions {
    fn open(&self, request: Subscribe) -> Result<(Feed, Option<Filter>), RpcError> {
        if matches!(request.kind, Kind::Logs)
            && let Some(filter) = &request.params
        {
            filter.validate_selectors()?;
        }
        match request.kind {
            Kind::NewPendingTransactions => Ok((Feed::Pending(self.pool.subscribe_ready()), None)),
            Kind::NewHeads | Kind::Logs => {
                let ((number, hash), updates) = self.calls.store.subscribe_best_heads();
                let previous = Head { number, hash };
                let filter = match request.kind {
                    Kind::Logs => Some(request.params.unwrap_or(Filter::ALL)),
                    Kind::NewHeads | Kind::NewPendingTransactions | Kind::Syncing => None,
                };
                Ok((Feed::Blocks { previous, updates }, filter))
            }
            Kind::Syncing => {
                let (initial, updates) = self.transitions.subscribe();
                Ok((Feed::Sync { initial, updates }, None))
            }
        }
    }

    async fn serve(
        &self,
        feed: Feed,
        filter: Option<&Filter>,
        ext: &Extensions,
        sink: &SubscriptionSink,
    ) -> Result<(), RpcError> {
        match feed {
            Feed::Pending(mut updates) => {
                // Bound: One transaction per pass until a gap, closure or cancellation.
                loop {
                    let (native, valid) = updates.recv().await.map_err(|error| gap(&error))?;
                    let at = concurrency::subscription_read(ext, || {
                        crate::rpc::eth::read::capture(&self.calls, &native, block::VERSION_FAILED)
                    })
                    .await?;
                    for transaction in
                        submit::filtered(&self.calls, ext, &at, &[valid.data().as_ref()]).await?
                    {
                        send(sink, &transaction.hash()).await?;
                    }
                }
            }
            Feed::Sync { initial, mut updates } => {
                self.send_sync(ext, sink, SyncStatus::from(initial)).await?;
                // Bound: One sync transition per pass until a gap, closure or cancellation.
                loop {
                    let major = updates.recv().await.map_err(|error| gap(&error))?;
                    self.send_sync(ext, sink, SyncStatus::from(major)).await?;
                }
            }
            Feed::Blocks { mut previous, mut updates } => {
                let mut delivered = None;
                // Bound: One head per pass until a gap, closure or cancellation.
                loop {
                    let (number, hash) = updates.recv().await.map_err(|error| gap(&error))?;
                    let next = Head { number, hash };
                    delivered = self.blocks(&previous, &next, delivered, filter, ext, sink).await?;
                    previous = next;
                }
            }
        }
    }

    async fn blocks(
        &self,
        previous: &Head,
        next: &Head,
        delivered: Option<u32>,
        filter: Option<&Filter>,
        ext: &Extensions,
        sink: &SubscriptionSink,
    ) -> Result<Option<u32>, RpcError> {
        let rows = match filter {
            Some(filter) => {
                let subscription = ext
                    .get::<Arc<Subscription>>()
                    .expect("acceptance installs the subscription admission");
                subscription.start_update();
                Some((filter, logs::Output::started(self.clock, filter)))
            }
            None => None,
        };
        let maximum = logs::limit(ext).maximum();
        let old =
            if previous.number != 0 || !previous.hash.is_zero() { Some(previous) } else { None };
        let path = concurrency::subscription_read(ext, || {
            route::to(&self.calls, old, next, 0, maximum, self.clock)
        })
        .await?;
        let next_floor = path.delivered(delivered);
        let Some((log_filter, mut rows)) = rows else {
            for head in path.enacted {
                send(sink, &block::header(&self.calls, ext, &head.hash).await?).await?;
            }
            return Ok(next_floor);
        };
        let (first, last) = concurrency::subscription_read(ext, || {
            let info = self.calls.client.info();
            let first = if let Some(from) = log_filter.lower_bound() {
                logs::bound(&self.calls, &info, Some(from))?.0
            } else {
                0
            };
            let last = if let Some(to) = log_filter.upper_bound() {
                logs::bound(&self.calls, &info, Some(to))?.0
            } else {
                u32::MAX
            };
            Ok((first, last))
        })
        .await?;
        for (presence, heads) in
            [(LogInclusion::Removed, path.retracted), (LogInclusion::Included, path.enacted)]
        {
            for head in heads {
                rows.check(ext)?;
                if presence.removed() && delivered.is_none_or(|number| head.number < number) {
                    continue;
                }
                if !(first..=last).contains(&head.number) {
                    continue;
                }
                if let Some(hash) = log_filter.block_hash()
                    && block::ethereum_hash(&self.calls, ext, &head.hash).await? != *hash
                {
                    continue;
                }
                let _ = rows.append(&self.calls, ext, log_filter, &head.hash, presence).await?;
            }
        }
        rows.check(ext)?;
        for row in rows.into_rows() {
            send(sink, &row).await?;
        }
        Ok(next_floor)
    }

    async fn send_sync(
        &self,
        ext: &Extensions,
        sink: &SubscriptionSink,
        state: SyncStatus,
    ) -> Result<(), RpcError> {
        if matches!(state, SyncStatus::Synced) {
            return send(sink, &false).await;
        }
        let subscription =
            ext.get::<Arc<Subscription>>().expect("acceptance installs the subscription admission");
        let progress = {
            let _guard = subscription.admit().await;
            let Ok(status) = self.sync.status().await else {
                return Err(RpcError::from(EthError::Internal("fetch best_seen_block failed")));
            };
            Progress {
                starting_block: self.starting,
                current_block: self.calls.client.info().best_number,
                highest_block: status.best_seen_block,
            }
        };
        send(sink, &progress).await
    }
}

fn gap(error: &broadcast::error::RecvError) -> RpcError {
    match error {
        broadcast::error::RecvError::Closed => {
            RpcError::from(EthError::Internal("Ethereum notification source closed"))
        }
        broadcast::error::RecvError::Lagged(_) => {
            RpcError::from(EthError::Internal("Ethereum subscription lost notifications"))
        }
    }
}

async fn send<Value: Serialize>(sink: &SubscriptionSink, value: &Value) -> Result<(), RpcError> {
    let message = SubscriptionMessage::from_json(value).map_err(RpcError::Encode)?;
    let Ok(()) = sink.send_timeout(message, logs::TIMEOUT).await else {
        return Err(RpcError::from(EthError::Internal("Ethereum subscription delivery failed")));
    };
    Ok(())
}
