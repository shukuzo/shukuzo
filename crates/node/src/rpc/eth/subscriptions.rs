use std::sync::Arc;
use std::time::Instant;

use jsonrpsee::core::RegisterMethodError;
use jsonrpsee::core::server::{SubscriptionCloseResponse, SubscriptionMessage, SubscriptionSink};
use jsonrpsee::types::ErrorObjectOwned;
use jsonrpsee::{Extensions, RpcModule};
use serde::{Deserialize, Serialize};
use shukuzo_core::memory::Charge;
use sp_blockchain::HeaderBackend as _;
use sp_core::H256;
use tokio::sync::{broadcast, watch};

use crate::rpc::answer::Response;
use crate::rpc::concurrency::{self, Connection, Subscription};
use crate::rpc::eth::filters::route::{self, Head};
use crate::rpc::eth::logs::{self, Filter};
use crate::rpc::eth::receipt::LogInclusion;
use crate::rpc::eth::{EthError, block, submit};
use crate::rpc::remote::services::{ReadyEvent, RemotePool, RemoteSystem};
use crate::rpc::{RpcError, RuntimeCalls};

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
    pool: Arc<RemotePool>,
    system: Arc<RemoteSystem>,
    local: crate::rpc::eth::filters::Owner,
    clock: fn() -> Instant,
}

enum Feed {
    Blocks { previous: Head, updates: broadcast::Receiver<(u32, H256)> },
    Pending(broadcast::Receiver<ReadyEvent>),
    Sync(watch::Receiver<bool>),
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
    pool: Arc<RemotePool>,
    system: Arc<RemoteSystem>,
    local: crate::rpc::eth::filters::Owner,
    clock: fn() -> Instant,
) -> Result<RpcModule<()>, RegisterMethodError> {
    let mut module = RpcModule::new(Subscriptions { calls, pool, system, local, clock });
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
            if let Some(response) = ext.remove::<Response>() {
                let _ = ext.insert(response.limit());
            }
            let connection = ext.remove::<Connection>();
            let subscription =
                Subscription::new(connection, Arc::clone(context.calls.memo.serving()));
            let _ = ext.insert(Arc::new(subscription));
            let filter = filter.map(Arc::new);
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
                let ((number, hash), updates) = self.calls.client.subscribe_best_heads();
                let previous = Head { number, hash };
                let filter = match request.kind {
                    Kind::Logs => Some(request.params.unwrap_or(Filter::ALL)),
                    Kind::NewHeads | Kind::NewPendingTransactions | Kind::Syncing => None,
                };
                Ok((Feed::Blocks { previous, updates }, filter))
            }
            Kind::Syncing => Ok((Feed::Sync(self.system.subscribe_syncing()), None)),
        }
    }

    async fn serve(
        &self,
        feed: Feed,
        filter: Option<&Arc<Filter>>,
        ext: &Extensions,
        sink: &SubscriptionSink,
    ) -> Result<(), RpcError> {
        match feed {
            Feed::Pending(mut updates) => {
                // Bound: One transaction per pass until a gap, closure or cancellation.
                loop {
                    let event = updates.recv().await.map_err(|error| gap(&error))?;
                    for transaction in
                        submit::filtered(&self.calls, ext, &event.at, &[event.extrinsic.as_ref()])
                            .await?
                    {
                        send(sink, &transaction.hash()).await?;
                    }
                }
            }
            Feed::Sync(mut updates) => {
                let initial = *updates.borrow_and_update();
                self.send_sync(ext, sink, SyncStatus::from(initial)).await?;
                // Bound: One sync transition per pass until closure or cancellation.
                loop {
                    updates.changed().await.map_err(|_closed| {
                        RpcError::from(EthError::Internal("subscription event stream closed"))
                    })?;
                    let major = *updates.borrow_and_update();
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
        filter: Option<&Arc<Filter>>,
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
            if previous.number != 0 || !previous.hash.is_zero() { Some(*previous) } else { None };
        let calls = self.calls.clone();
        let target = *next;
        let clock = self.clock;
        let path = concurrency::subscription_read(ext, move || {
            route::to(&calls, old.as_ref(), &target, 0, maximum, clock)
        })
        .await?;
        let next_floor = path.delivered(delivered);
        let Some((log_filter, mut rows)) = rows else {
            for head in path.enacted {
                send(sink, &block::header(&self.calls, ext, &head.hash).await?).await?;
            }
            return Ok(next_floor);
        };
        let (first, last) = self.log_bounds(ext, log_filter).await?;
        for (presence, heads) in
            [(LogInclusion::Removed, path.retracted), (LogInclusion::Included, path.enacted)]
        {
            for head in heads {
                if presence.removed() && delivered.is_none_or(|kept| head.number < kept) {
                    continue;
                }
                if head.number < first || last.is_some_and(|upper| head.number > upper) {
                    continue;
                }
                if let Some(hash) = log_filter.block_hash()
                    && block::ethereum_hash(&self.calls, ext, &head.hash).await? != *hash
                {
                    continue;
                }
                rows.check(ext)?;
                let _ = rows.append(&self.calls, ext, log_filter, &head.hash, presence).await?;
            }
        }
        rows.check(ext)?;
        for row in rows.into_rows() {
            send(sink, &row).await?;
        }
        Ok(next_floor)
    }

    async fn log_bounds(
        &self,
        ext: &Extensions,
        log_filter: &Arc<Filter>,
    ) -> Result<(u32, Option<u32>), RpcError> {
        let bounds_calls = self.calls.clone();
        let filter_bounds = Arc::clone(log_filter);
        concurrency::subscription_read(ext, move || {
            let info = bounds_calls.client.info();
            let first = if let Some(from) = filter_bounds.lower_bound() {
                logs::bound(&bounds_calls, &info, Some(from))?.0
            } else {
                0
            };
            let last = if let Some(to) = filter_bounds.upper_bound() {
                let (height, hash) = logs::bound(&bounds_calls, &info, Some(to))?;
                if hash.is_some() { Some(height) } else { Some(height.min(info.best_number)) }
            } else {
                None
            };
            Ok((first, last))
        })
        .await
    }

    async fn send_sync(
        &self,
        ext: &Extensions,
        sink: &SubscriptionSink,
        status: SyncStatus,
    ) -> Result<(), RpcError> {
        match status {
            SyncStatus::Synced => send(sink, &false).await,
            SyncStatus::Syncing => {
                let subscription = ext
                    .get::<Arc<Subscription>>()
                    .expect("acceptance installs the subscription admission");
                let progress = {
                    let _guard = subscription.admit().await;
                    let state = self
                        .system
                        .sync_state()
                        .await
                        .map_err(|_error| EthError::Internal("fetch sync state failed"))?;
                    Progress {
                        starting_block: state.starting_block,
                        current_block: state.current_block,
                        highest_block: Some(state.highest_block),
                    }
                };
                send(sink, &progress).await
            }
        }
    }
}

fn gap(error: &broadcast::error::RecvError) -> RpcError {
    let message = match error {
        broadcast::error::RecvError::Lagged(_) => "subscription lagged behind chain events",
        broadcast::error::RecvError::Closed => "subscription event stream closed",
    };
    RpcError::from(EthError::Internal(message))
}

async fn send<T: Serialize>(sink: &SubscriptionSink, item: &T) -> Result<(), RpcError> {
    let message = SubscriptionMessage::from_json(item).map_err(RpcError::Encode)?;
    let Ok(()) = sink.send_timeout(message, logs::TIMEOUT).await else {
        return Err(RpcError::from(EthError::Internal("Ethereum subscription delivery failed")));
    };
    Ok(())
}
