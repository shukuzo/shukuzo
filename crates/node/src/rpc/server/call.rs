//! JSON-RPC over one connection's method table: the envelope parsed once from the request bytes,
//! each `MethodCallback` called by its kind, and single calls, notifications and batches answered
//! as jsonrpsee-server 0.24.11 answers them (`src/server.rs:1274-1353`,
//! `src/middleware/rpc/layer/rpc_service.rs:82-149`).

use core::cell::{Cell, RefCell, RefMut};
use core::hash::BuildHasherDefault;
use core::pin::Pin;
use core::task::{Context, Poll, Waker};
use core::time::Duration;
use std::collections::{HashMap, VecDeque};
use std::hash::DefaultHasher;
use std::sync::Arc;

use futures::stream::{FuturesOrdered, SelectAll};
use futures::{FutureExt as _, Stream, StreamExt as _};
use jsonrpsee::Extensions;
use jsonrpsee::core::server::{
    ConnectionId, MethodCallback, MethodResponse, MethodSink, Methods, ResponsePayload,
    SubscriptionMethod, SubscriptionState,
};
use jsonrpsee::core::traits::IdProvider;
use jsonrpsee::types::error::{self, ErrorCode};
use jsonrpsee::types::{ErrorObject, ErrorObjectOwned, Id, Params, SubscriptionId};
use parking_lot::Mutex;
use sc_service::config::RpcBatchRequestConfig;
use shukuzo_core::memory::{Budget, Charge, MemoryError};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc};

use crate::rpc::answer::{Answer, PoolExempt, Producer, Request, Response, Serialization, Writer};
use crate::rpc::point::{Found, PointStart, Prepared, Read};
use crate::rpc::remote::client::RemoteClient;
use crate::rpc::server::connection::Chunk;
use crate::rpc::server::envelope::{self, CallKind, Envelope};
use crate::rpc::server::input::Receipt;
use crate::rpc::server::metrics::{self, Limit, Limiter, Metrics, Outcome};
use crate::rpc::server::{CachedPoint, Entry};
use crate::rpc::subscriptions::{Feed, Notifications};
use crate::rpc::{RpcError, concurrency};

/// The bytes jsonrpsee reads to tell a single call from a batch (`http_helpers.rs:155-170`).
const SHAPE_BYTES: usize = 128;

/// Minimum retained capacity before shrinking per-connection reply tracking maps.
const MIN_MAP_CAPACITY: usize = 16;
/// What the task of a subscription holds.
pub(crate) const SUBSCRIPTION_BYTES: usize = 8 << 10;

/// What the task of a subscription holds.
pub(crate) const SUBSCRIPTION_BYTES: usize = 8 << 10;

/// Fixed JSON punctuation of a `jsonrpsee` `SubscriptionResponse` envelope:
/// `{"jsonrpc":"2.0","method":"","params":{"subscription":,"result":}}`.
const NOTIFICATION_ENVELOPE_BYTES: usize =
    br#"{"jsonrpc":"2.0","method":"","params":{"subscription":,"result":}}"#.len();

/// Maximum retained slack in a notification's `Vec<u8>` buffer before `poll_message` shrinks it.
const NOTIFICATION_SLACK_BYTES: usize = 64;

/// Whether a subscription method pre-admits every notification through `NotificationGate`.
#[derive(Clone, Copy)]
enum Delivery {
    Gated,
    Ungated,
}

fn subscription_delivery(name: &str) -> Delivery {
    if matches!(name, "state_subscribeStorage" | "eth_subscribe") {
        Delivery::Gated
    } else {
        Delivery::Ungated
    }
}

/// Exact UTF-8 wire length of `SubscriptionMessage::new(method, sub_id, &raw)`.
pub(crate) fn notification_wire_len(
    method: &str,
    sub_id: &SubscriptionId<'_>,
    result_len: usize,
) -> usize {
    let id_len = match sub_id {
        SubscriptionId::Num(number) => usize::try_from(number.checked_ilog10().unwrap_or(0) + 1)
            .expect("u64 decimal digit count fits usize"),
        SubscriptionId::Str(text) => match crate::rpc::answer::length(text) {
            Ok(len) => len,
            Err(_) => text.len().saturating_add(2),
        },
    };
    NOTIFICATION_ENVELOPE_BYTES
        .saturating_add(method.len())
        .saturating_add(id_len)
        .saturating_add(result_len)
}

/// Initial `Vec` capacity allocated by `serde_json::to_string`.
const SERDE_INITIAL_CAPACITY: usize = 128;

/// Upper bound on heap + metadata bytes charged for one queued notification of `wire_len` bytes.
///
/// `serde_json::to_string` starts at `SERDE_INITIAL_CAPACITY` bytes and doubles on growth, so a
/// queued `String` can retain up to `2 * wire_len` bytes of mapped capacity until `poll_message`
/// dequeues and trims it.
pub(crate) const fn notification_charge_bytes(wire_len: usize) -> usize {
    let doubled = wire_len.saturating_mul(2);
    let capacity = if doubled < SERDE_INITIAL_CAPACITY { SERDE_INITIAL_CAPACITY } else { doubled };
    capacity.saturating_add(Chunk::charged_metadata())
}

struct NotificationLedger {
    charge: Charge,
    gated: usize,
    closed: bool,
    stalled: bool,
    stalled_waker: Option<Waker>,
}

impl NotificationLedger {
    fn exceeds_per_conn(&self, bytes: usize) -> bool {
        let current = self.charge.bytes();
        current > 0
            && current.saturating_add(bytes) > crate::rpc::server::PER_CONN_NOTIFICATION_BYTES
    }

    fn reset(&mut self) {
        self.closed = true;
        self.gated = 0;
        let queued = self.charge.bytes();
        if queued > 0 {
            self.charge.shrink(queued);
        }
    }
}

/// Outcome of waiting for per-connection and root notification budget room.
pub(crate) enum AdmitOutcome<'gate> {
    Admitted(NotificationPermit<'gate>),
    Closed,
    TimedOut,
}

enum Step<'gate> {
    Admitted(NotificationPermit<'gate>),
    Closed,
    WaitLedger,
    WaitRoot { own: usize },
}

/// Byte budget gate for one WebSocket connection's outbound subscription notifications, backed by
/// the serving process's root `Budget`.
pub(crate) struct NotificationGate {
    root: Arc<Budget>,
    ledger: Mutex<NotificationLedger>,
    drained: Notify,
}

/// Reserved notification bytes held until the notification enters `MethodSink`.
#[clippy::has_significant_drop]
pub(crate) struct NotificationPermit<'gate> {
    gate: &'gate NotificationGate,
    bytes: usize,
}

impl NotificationGate {
    pub(crate) fn new(root: Arc<Budget>) -> Self {
        let charge = root.try_charge(0).expect("a zero-byte charge never fails");
        Self {
            root,
            ledger: Mutex::new(NotificationLedger {
                charge,
                gated: 0,
                closed: false,
                stalled: false,
                stalled_waker: None,
            }),
            drained: Notify::new(),
        }
    }

    pub(crate) const fn root(&self) -> &Arc<Budget> {
        &self.root
    }

    pub(crate) fn poll_stalled(&self, context: &Context<'_>) -> Poll<()> {
        let mut ledger = self.ledger.lock();
        if ledger.stalled {
            return Poll::Ready(());
        }
        let replace =
            ledger.stalled_waker.as_ref().is_none_or(|waiting| !waiting.will_wake(context.waker()));
        if replace {
            ledger.stalled_waker = Some(context.waker().clone());
        }
        Poll::Pending
    }

    /// Admits `bytes` for one queued notification on this connection, waiting up to `timeout` for
    /// either the connection's ledger to drain or `root` to have room.
    pub(crate) async fn admit(&self, bytes: usize, timeout: Duration) -> AdmitOutcome<'_> {
        if let Step::Admitted(permit) = self.try_step(bytes) {
            return AdmitOutcome::Admitted(permit);
        }
        let deadline = tokio::time::Instant::now() + timeout;
        // Bound: exits once admitted, closed, or `deadline` elapses.
        loop {
            let notified = self.drained.notified();
            tokio::pin!(notified);
            let _ = notified.as_mut().enable();
            match self.try_step(bytes) {
                Step::Admitted(permit) => return AdmitOutcome::Admitted(permit),
                Step::Closed => return AdmitOutcome::Closed,
                Step::WaitLedger => {
                    if tokio::time::timeout_at(deadline, notified).await.is_err() {
                        return AdmitOutcome::TimedOut;
                    }
                }
                Step::WaitRoot { own } => {
                    if let Some(outcome) =
                        self.wait_root_charge(own, bytes, deadline, notified).await
                    {
                        return outcome;
                    }
                }
            }
        }
    }

    /// Transfers `actual` bytes of charge from the queued notification account into an outbound
    /// `Output` chunk, releasing any excess back to `root` and clearing residual credit when the
    /// last gated notification drains.
    pub(crate) fn take_or_wait(&self, actual: usize, expected: usize) -> Taken {
        let mut ledger = self.ledger.lock();
        let current = ledger.charge.bytes();
        let from_queue = current.min(actual);
        let taken = ledger.charge.split(from_queue);
        ledger.gated = ledger.gated.saturating_sub(1);
        let excess = if ledger.gated == 0 {
            ledger.charge.bytes()
        } else {
            expected.saturating_sub(actual).min(ledger.charge.bytes())
        };
        if excess > 0 {
            ledger.charge.shrink(excess);
        }
        drop(ledger);
        if from_queue > 0 || excess > 0 {
            self.drained.notify_waiters();
        }
        let shortfall = actual - from_queue;
        if shortfall == 0 {
            return Taken::Ready(taken);
        }
        take_from_root(&self.root, current, shortfall, Some(taken))
    }

    /// Closes the gate and returns all queued notification credit immediately to `root`.
    pub(crate) fn close(&self) {
        self.ledger.lock().reset();
        self.drained.notify_waiters();
    }

    /// Closes the gate and signals the owning WebSocket connection to close as stalled.
    pub(crate) fn fail_connection(&self) {
        let waker = {
            let mut ledger = self.ledger.lock();
            ledger.reset();
            ledger.stalled = true;
            ledger.stalled_waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
        self.drained.notify_waiters();
    }

    fn try_step(&self, bytes: usize) -> Step<'_> {
        let mut ledger = self.ledger.lock();
        if ledger.closed {
            return Step::Closed;
        }
        if ledger.exceeds_per_conn(bytes) {
            return Step::WaitLedger;
        }
        let current = ledger.charge.bytes();
        if ledger.charge.try_grow(bytes).is_ok() {
            ledger.gated += 1;
            return Step::Admitted(NotificationPermit { gate: self, bytes });
        }
        Step::WaitRoot { own: current }
    }

    async fn wait_root_charge(
        &self,
        own: usize,
        bytes: usize,
        deadline: tokio::time::Instant,
        notified: Pin<&mut tokio::sync::futures::Notified<'_>>,
    ) -> Option<AdmitOutcome<'_>> {
        let waited = tokio::select! {
            biased;
            () = notified => return None,
            waited = tokio::time::timeout_at(deadline, self.root.charge_wait_for(own, bytes)) => {
                waited
            }
        };
        let Ok(Ok(added)) = waited else { return Some(AdmitOutcome::TimedOut) };
        let mut ledger = self.ledger.lock();
        if ledger.closed {
            return Some(AdmitOutcome::Closed);
        }
        if ledger.exceeds_per_conn(bytes) {
            drop((ledger, added));
            return None;
        }
        ledger.charge.absorb(added);
        ledger.gated += 1;
        Some(AdmitOutcome::Admitted(NotificationPermit { gate: self, bytes }))
    }

    fn trim(&self, bytes: usize) {
        let mut ledger = self.ledger.lock();
        let drop_bytes = ledger.charge.bytes().min(bytes);
        if drop_bytes > 0 {
            ledger.charge.shrink(drop_bytes);
        }
        drop(ledger);
        if drop_bytes > 0 {
            self.drained.notify_waiters();
        }
    }

    fn release(&self, bytes: usize) {
        let mut ledger = self.ledger.lock();
        ledger.gated = ledger.gated.saturating_sub(1);
        let drop_bytes = if ledger.gated == 0 {
            ledger.charge.bytes()
        } else {
            ledger.charge.bytes().min(bytes)
        };
        if drop_bytes > 0 {
            ledger.charge.shrink(drop_bytes);
        }
        drop(ledger);
        if drop_bytes > 0 {
            self.drained.notify_waiters();
        }
    }
}

impl NotificationPermit<'_> {
    pub(crate) fn trim(&mut self, bytes: usize) {
        let drop_bytes = self.bytes.min(bytes);
        if drop_bytes > 0 {
            self.bytes -= drop_bytes;
            self.gate.trim(drop_bytes);
        }
    }

    pub(crate) fn commit(mut self) {
        self.bytes = 0;
    }
}

impl Drop for NotificationPermit<'_> {
    fn drop(&mut self) {
        if self.bytes > 0 {
            self.gate.release(self.bytes);
        }
    }
}

fn take_from_root(root: &Arc<Budget>, own: usize, bytes: usize, taken: Option<Charge>) -> Taken {
    match root.try_charge_for(own, bytes) {
        Ok(added) => Taken::Ready(match taken {
            Some(mut base) => {
                base.absorb(added);
                base
            }
            None => added,
        }),
        Err(_) => {
            let taken = match taken {
                Some(base) => base,
                None => root.try_charge(0).expect("a zero-byte charge never fails"),
            };
            let root = Arc::clone(root);
            let wait = Box::pin(async move {
                let added = root.charge_wait_for(own, bytes);
                match tokio::time::timeout(crate::sockets::KEEPALIVE_TIMEOUT, added).await {
                    Ok(added) => added,
                    Err(_) => Err(MemoryError::Exhausted),
                }
            });
            Taken::Wait { taken, wait }
        }
    }
}

/// A request body, parsed point read, or finished inline answer awaiting async admission.
pub(crate) enum Shape {
    Single,
    Batch,
    Pending { id: Id<'static>, point: Box<PendingPoint> },
    Returned(Box<ReturnedAnswer>),
}

pub(crate) struct ReturnedAnswer {
    name: &'static str,
    started: Option<std::time::Instant>,
    request: Request,
    answer: crate::rpc::answer::PendingAnswer,
}

impl ReturnedAnswer {
    pub(crate) fn bytes_capacity(&self) -> usize {
        self.answer.bytes_capacity()
    }
}

pub(crate) struct PendingPoint {
    name: &'static str,
    prepared: Prepared,
}

const _: () = assert!(size_of::<PendingPoint>() <= 128, "a deferred point read stays compact");

/// jsonrpsee's single-or-batch rule over the first `SHAPE_BYTES` bytes, and the body from its
/// first JSON byte; `None` answers a parse error.
pub(crate) fn shape(body: &[u8]) -> Option<(Shape, &[u8])> {
    let first = body.iter().take(SHAPE_BYTES).position(|byte| !byte.is_ascii_whitespace())?;
    let rest = body.get(first..)?;
    let opening = rest.first()?;
    match opening {
        b'{' => Some((Shape::Single, rest)),
        b'[' => Some((Shape::Batch, rest)),
        _ => None,
    }
}

/// A request answered where it arrived, or one that must wait.
pub(crate) enum Inline {
    Answered(Option<Reply>),
    Deferred(Shape),
}

/// The answer to a request body that waited: a call's response, or a batch's answers joined.
pub(crate) enum Reply {
    Native(Answer),
    Subscription { bytes: bytes::Bytes, success: bool },
    Batch(bytes::Bytes),
    Refusal(Chunk),
}

impl Reply {
    pub(crate) fn into_bytes(self) -> bytes::Bytes {
        match self {
            Self::Native(answer) => answer.into_bytes(),
            Self::Batch(answers) | Self::Subscription { bytes: answers, success: _ } => answers,
            Self::Refusal(chunk) => bytes::Bytes::copy_from_slice(chunk.as_slice()),
        }
    }

    fn outcome(&self) -> Outcome {
        if self.is_success() { Outcome::Success } else { Outcome::Error }
    }

    fn is_success(&self) -> bool {
        match self {
            Self::Native(answer) => answer.is_success(),
            Self::Batch(_) => true,
            Self::Subscription { success, bytes: _ } => *success,
            Self::Refusal(_) => false,
        }
    }
}

fn error_refusal(error: ErrorObjectOwned) -> Reply {
    Reply::Refusal(Chunk::from(MethodResponse::error(Id::Null, error).into_result().into_bytes()))
}

async fn refuse(
    request: &Request,
    id: &Id<'_>,
    error: ErrorObjectOwned,
) -> Result<Reply, RpcError> {
    request.error(crate::rpc::answer::borrowed_id(id), error).await.map(Reply::Native)
}

/// Why a subscription message is not delivered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MessageError {
    /// The serving root budget refused outbound notification bytes.
    BudgetExhausted,
    /// The message is longer than the connection's response limit.
    TooLarge,
}

/// The subscription state of a WebSocket connection; an HTTP connection has none.
#[clippy::has_significant_drop]
pub(crate) struct Subscriptions {
    local: Arc<Semaphore>,
    max_per_conn: u32,
    /// The memory of the SDK's running subscriptions.
    #[expect(
        clippy::disallowed_types,
        reason = "the connection's one task reconciles the charge against its local semaphore"
    )]
    held: RefCell<Vec<Charge>>,
    ids: Arc<dyn IdProvider>,
    /// `--rpc-message-buffer-capacity-per-connection`.
    capacity: usize,
    max_response: usize,
    root: Arc<Budget>,
    /// Allocated lazily on the first subscription so idle WebSocket connections neither allocate a
    /// gate nor touch the root budget.
    #[expect(
        clippy::disallowed_types,
        reason = "the connection's one task initializes the gate through `&self`, never across an await"
    )]
    notifications: RefCell<Option<Arc<NotificationGate>>>,
    /// What the connection drains, made by its first subscription: a channel's first block is
    /// most of an idle connection's bytes.
    #[expect(
        clippy::disallowed_types,
        reason = "the connection's one task reads and writes the channel through `&self`, never across an await"
    )]
    channel: RefCell<Option<Box<Channel>>>,
    /// The connection's task while it waits for the channel or an SDK reply.
    #[expect(
        clippy::disallowed_types,
        reason = "the connection's one task takes and sets the waker through `&self`"
    )]
    waiting: Cell<Option<Waker>>,
    /// The connection's task while it waits for the lazy gate to be created so it can watch stalls.
    #[expect(
        clippy::disallowed_types,
        reason = "the connection's one task takes and sets the stall waker through `&self`"
    )]
    stalled_waiting: Cell<Option<Waker>>,
}

type ChargeFuture = Pin<Box<dyn Future<Output = Result<Charge, MemoryError>>>>;

struct PendingChunk {
    raw: Vec<u8>,
    taken: Charge,
    wait: ChargeFuture,
}

pub(crate) enum Taken {
    Ready(Charge),
    Wait { taken: Charge, wait: ChargeFuture },
}

struct Pipe {
    sink: MethodSink,
    receiver: mpsc::Receiver<String>,
}

impl Pipe {
    fn new(capacity: usize, max_response: usize) -> Self {
        let (sender, receiver) = mpsc::channel(capacity);
        let max_size = u32::try_from(max_response).unwrap_or(u32::MAX);
        Self { sink: MethodSink::new_with_limit(sender, max_size), receiver }
    }
}

/// What a subscription of the connection sends.
enum Message {
    Text {
        text: String,
        delivery: Delivery,
    },
    /// The reply that carries the id of a followed feed's subscription.
    Reply(bytes::Bytes),
}

/// A subscription to a [`Feed`]: its reply, then the feed's notifications under its id.
#[clippy::has_significant_drop]
struct Follow {
    feed: Feed,
    id: SubscriptionId<'static>,
    reply: Option<bytes::Bytes>,
    /// A notification up to its result.
    opening: String,
    /// None once the client has unsubscribed.
    live: Option<Live>,
    /// The connection's task while no notification is ready.
    waiting: Option<Waker>,
}

/// What a subscription has until its client ends it.
#[clippy::has_significant_drop]
struct Live {
    notifications: Notifications,
    #[expect(dead_code, reason = "the drop returns the connection's place")]
    permit: OwnedSemaphorePermit,
    #[expect(dead_code, reason = "the drop returns the subscription's memory")]
    held: Charge,
}

impl Follow {
    fn end(&mut self) {
        self.live = None;
        if let Some(waiting) = self.waiting.take() {
            waiting.wake();
        }
    }
}

impl Stream for Follow {
    type Item = Message;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Message>> {
        if let Some(reply) = self.reply.take() {
            return Poll::Ready(Some(Message::Reply(reply)));
        }
        let Some(live) = &mut self.live else { return Poll::Ready(None) };
        let Poll::Ready(result) = live.notifications.poll_next_unpin(cx) else {
            self.waiting = Some(cx.waker().clone());
            return Poll::Pending;
        };
        Poll::Ready(result.map(|result| Message::Text {
            text: [self.opening.as_str(), result.get(), "}}"].concat(),
            delivery: Delivery::Ungated,
        }))
    }
}

/// What the connection's subscriptions send, made by the first of them.
#[derive(Default)]
struct Channel {
    follows: SelectAll<Follow>,
    gated: Option<Pipe>,
    ungated: Option<Pipe>,
    prefer_gated: bool,
    // reason: a dequeued SDK clone must drop before the reservation that covers it.
    pending: Option<Message>,
    pending_chunk: Option<PendingChunk>,
    in_flight: HashMap<usize, Serialization, BuildHasherDefault<DefaultHasher>>,
    ready_replies:
        HashMap<bytes::Bytes, VecDeque<Option<Serialization>>, BuildHasherDefault<DefaultHasher>>,
}

impl Subscriptions {
    #[expect(
        clippy::disallowed_types,
        reason = "builds the cells of the fields above, which hold their reasons"
    )]
    pub(crate) fn new(
        max_per_conn: u32,
        ids: Arc<dyn IdProvider>,
        capacity: usize,
        max_response: usize,
        root: Arc<Budget>,
    ) -> Self {
        let local_permits = crate::cast::widen_u32_to_usize(max_per_conn);
        Self {
            local: Arc::new(Semaphore::new(local_permits)),
            max_per_conn,
            held: RefCell::new(Vec::new()),
            ids,
            capacity,
            max_response,
            root,
            notifications: RefCell::new(None),
            channel: RefCell::new(None),
            waiting: Cell::new(None),
            stalled_waiting: Cell::new(None),
        }
    }

    /// Returns the memory of the SDK's subscriptions that have ended on this connection.
    pub(crate) fn reconcile(&self) {
        let mut held = self.held.borrow_mut();
        if held.is_empty() {
            return;
        }
        let max = crate::cast::widen_u32_to_usize(self.max_per_conn);
        let channel = self.channel.borrow();
        let follows = channel.iter().flat_map(|channel| channel.follows.iter());
        let followed = follows.filter(|follow| follow.live.is_some()).count();
        held.truncate(max.saturating_sub(self.local.available_permits() + followed));
    }

    pub(crate) fn poll_stalled(&self, context: &Context<'_>) -> Poll<()> {
        if let Some(gate) = self.notifications.borrow().as_ref() {
            return gate.poll_stalled(context);
        }
        let waiting = match self.stalled_waiting.take() {
            Some(waiting) if waiting.will_wake(context.waker()) => waiting,
            _ => context.waker().clone(),
        };
        self.stalled_waiting.set(Some(waiting));
        Poll::Pending
    }

    /// The next SDK message; an oversized or unbudgeted one is rejected before delivery.
    pub(crate) fn poll_message(
        &self,
        context: &mut Context<'_>,
        maximum: usize,
    ) -> Poll<Option<Result<Chunk, MessageError>>> {
        self.reconcile();
        let mut owner = self.channel.borrow_mut();
        let Some(channel) = owner.as_mut() else { return self.pending(context) };
        if let Some(pending) = channel.pending_chunk.take() {
            drop(owner);
            return self.poll_pending_chunk(pending, context);
        }
        let message = match channel.pending.take() {
            Some(message) => message,
            None => match channel.poll_next(context) {
                Poll::Ready(message) => message,
                Poll::Pending => return self.pending(context),
            },
        };
        let (message, delivery) = match message {
            Message::Reply(reply) => return Poll::Ready(Some(Ok(Chunk::from(reply)))),
            Message::Text { text, delivery } => (text, delivery),
        };
        if message.len() > maximum {
            return Poll::Ready(Some(Err(MessageError::TooLarge)));
        }
        if message.starts_with(crate::rpc::answer::PREFIX) {
            let ReadyReply::Ready(reserved) = channel.take_ready_reply(message.as_bytes()) else {
                // reason: the SDK enqueues its clone before completing the callback's response.
                channel.pending = Some(Message::Text { text: message, delivery });
                return self.pending(context);
            };
            drop(owner);
            let encoded = crate::rpc::answer::encoded(message.into_bytes(), reserved)
                .map(Chunk::from)
                .map_err(|_error| MessageError::BudgetExhausted);
            return Poll::Ready(Some(encoded));
        }
        drop(owner);
        let wire_len = message.len();
        let mut raw = message.into_bytes();
        if raw.capacity() > raw.len().saturating_add(NOTIFICATION_SLACK_BYTES) {
            raw.shrink_to_fit();
        }
        let actual = raw.capacity().saturating_add(Chunk::charged_metadata());
        let outcome = match delivery {
            Delivery::Gated => {
                let expected = notification_charge_bytes(wire_len);
                self.gate().take_or_wait(actual, expected)
            }
            Delivery::Ungated => take_from_root(&self.root, 0, actual, None),
        };
        match outcome {
            Taken::Ready(charge) => Poll::Ready(Some(Ok(Chunk::charged(raw, charge)))),
            Taken::Wait { taken, wait } => {
                self.poll_pending_chunk(PendingChunk { raw, taken, wait }, context)
            }
        }
    }

    /// Keeps the connection's task for what a call of the connection adds to the channel.
    fn pending<T>(&self, context: &Context<'_>) -> Poll<T> {
        let waiting = match self.waiting.take() {
            Some(waiting) if waiting.will_wake(context.waker()) => waiting,
            _ => context.waker().clone(),
        };
        self.waiting.set(Some(waiting));
        Poll::Pending
    }

    fn channel(&self) -> RefMut<'_, Channel> {
        RefMut::map(self.channel.borrow_mut(), |owner| &mut **owner.get_or_insert_default())
    }

    /// A place among the subscriptions of the connection.
    fn admit(&self) -> Result<OwnedSemaphorePermit, Box<ErrorObjectOwned>> {
        self.reconcile();
        Arc::clone(&self.local)
            .try_acquire_owned()
            .map_err(|_error| Box::new(error::reject_too_many_subscriptions(self.max_per_conn)))
    }

    /// A subscription to `feed` that sends `notifications`, once its `reply` is set.
    async fn follow(
        &self,
        feed: Feed,
        notifications: Notifications,
        permit: OwnedSemaphorePermit,
    ) -> Result<Follow, RpcError> {
        let id = self.ids.next_id();
        let text = serde_json::to_string(&id).expect("a subscription's id is a number or a text");
        let opening = [
            r#"{"jsonrpc":"2.0","method":""#,
            feed.notification(),
            r#"","params":{"subscription":"#,
            &text,
            r#","result":"#,
        ]
        .concat();
        let bytes = size_of::<Follow>() + size_of_val(&*notifications) + opening.capacity();
        let held = self.root.charge_async(bytes).await.map_err(|_refused| RpcError::Busy)?;
        let live = Some(Live { notifications, permit, held });
        Ok(Follow { feed, id, reply: None, opening, live, waiting: None })
    }

    /// Ends the connection's subscription `id` to `feed`; false where it has none.
    fn unfollow(&self, feed: Feed, id: &SubscriptionId<'_>) -> bool {
        let mut channel = self.channel.borrow_mut();
        let Some(channel) = channel.as_mut() else { return false };
        channel
            .follows
            .iter_mut()
            .find(|follow| follow.feed == feed && follow.id == *id && follow.live.is_some())
            .map(Follow::end)
            .is_some()
    }

    /// Lazily initializes and returns this connection's notification gate on first subscription.
    fn gate(&self) -> Arc<NotificationGate> {
        let mut slot = self.notifications.borrow_mut();
        if let Some(gate) = slot.as_ref() {
            return Arc::clone(gate);
        }
        let gate = Arc::new(NotificationGate::new(Arc::clone(&self.root)));
        *slot = Some(Arc::clone(&gate));
        drop(slot);
        if let Some(waker) = self.stalled_waiting.take() {
            waker.wake();
        }
        gate
    }

    fn poll_pending_chunk(
        &self,
        mut pending: PendingChunk,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Chunk, MessageError>>> {
        match pending.wait.as_mut().poll(context) {
            Poll::Ready(Ok(added)) => {
                pending.taken.absorb(added);
                Poll::Ready(Some(Ok(Chunk::charged(pending.raw, pending.taken))))
            }
            Poll::Ready(Err(_)) => Poll::Ready(Some(Err(MessageError::BudgetExhausted))),
            Poll::Pending => {
                if let Some(channel) = self.channel.borrow_mut().as_mut() {
                    channel.pending_chunk = Some(pending);
                }
                Poll::Pending
            }
        }
    }

    /// The connection's sink for a gated or ungated subscription; the first wakes the connection
    /// to drain it.
    fn sink(&self, reservation: Serialization, delivery: Delivery) -> MethodSink {
        let mut channel = self.channel();
        let _ = channel.in_flight.insert(reservation.key(), reservation);
        let slot = match delivery {
            Delivery::Gated => &mut channel.gated,
            Delivery::Ungated => &mut channel.ungated,
        };
        let created = slot.is_none();
        let sink =
            slot.get_or_insert_with(|| Pipe::new(self.capacity, self.max_response)).sink.clone();
        drop(channel);
        if created && let Some(waiting) = self.waiting.take() {
            waiting.wake();
        }
        sink
    }

    async fn completed(
        &self,
        request: &Request,
        reservation: &Serialization,
        answer: MethodResponse,
        maximum: usize,
    ) -> Result<Reply, RpcError> {
        {
            let mut channel = self.channel();
            let _ = channel.in_flight.remove(&reservation.key());
            if channel.in_flight.is_empty() && channel.in_flight.capacity() > MIN_MAP_CAPACITY {
                channel.in_flight.shrink_to_fit();
            }
        }
        self.reconcile();
        if answer.as_result().len() > maximum {
            return Err(RpcError::Exceeded { maximum });
        }
        if !answer.is_subscription() {
            return request.returned_async(answer).await.map(Reply::Native);
        }
        let success = answer.is_success();
        let mut raw = answer.into_result().into_bytes();
        raw.shrink_to_fit();
        // An error may be longer than the reply the reservation was made for.
        let entry = size_of::<(bytes::Bytes, Serialization)>();
        let reserved = request.reserve(reservation, raw.capacity(), entry).await;
        let (bytes, queued) = match reserved {
            Ok(()) => {
                let queued = reservation.queued(raw.len(), entry)?;
                (crate::rpc::answer::encoded(raw, Some(reservation.clone()))?, Some(queued))
            }
            // The channel has its copy already and waits for this entry, so it gets one.
            Err(_) => (bytes::Bytes::from(raw), None),
        };
        let mut channel = self.channel();
        channel.ready_replies.entry(bytes.clone()).or_insert(VecDeque::new()).push_back(queued);
        drop(channel);
        if let Some(waiting) = self.waiting.take() {
            waiting.wake();
        }
        Ok(Reply::Subscription { bytes, success })
    }
}

enum ReadyReply {
    Ready(Option<Serialization>),
    Pending,
}

impl Channel {
    fn poll_next(&mut self, context: &mut Context<'_>) -> Poll<Message> {
        if let Poll::Ready(Some(message)) = self.follows.poll_next_unpin(context) {
            return Poll::Ready(message);
        }
        let order = if self.prefer_gated {
            [Delivery::Gated, Delivery::Ungated]
        } else {
            [Delivery::Ungated, Delivery::Gated]
        };
        for delivery in order {
            let slot = match delivery {
                Delivery::Gated => &mut self.gated,
                Delivery::Ungated => &mut self.ungated,
            };
            let Some(pipe) = slot.as_mut() else { continue };
            if let Poll::Ready(Some(message)) = pipe.receiver.poll_recv(context) {
                self.prefer_gated = matches!(delivery, Delivery::Ungated);
                return Poll::Ready(Message::Text { text: message, delivery });
            }
        }
        Poll::Pending
    }

    fn take_ready_reply(&mut self, key: &[u8]) -> ReadyReply {
        let Some(queue) = self.ready_replies.get_mut(key) else { return ReadyReply::Pending };
        let Some(reserved) = queue.pop_front() else { return ReadyReply::Pending };
        if queue.is_empty() {
            let _ = self.ready_replies.remove(key);
            if self.ready_replies.is_empty() && self.ready_replies.capacity() > MIN_MAP_CAPACITY {
                self.ready_replies.shrink_to_fit();
            }
        }
        ReadyReply::Ready(reserved)
    }
}

impl Drop for Subscriptions {
    fn drop(&mut self) {
        if let Some(gate) = self.notifications.get_mut().take() {
            gate.close();
        }
        *self.channel.get_mut() = None;
    }
}

/// Field order frees a decoded ID before returning its temporary allocation receipt.
struct InputId<'input> {
    value: Id<'input>,
    decoded: Option<Receipt>,
}

/// A method that [`Calls::inline`] can answer without yielding.
enum InlineMethod<'table> {
    CachedPoint { name: &'static str, point: &'table CachedPoint },
    Sdk { name: &'static str, callback: &'table MethodCallback },
}

/// One connection's calls: its method table, the extensions every call receives, its admission
/// and its limits.
pub(crate) struct Calls {
    pub methods: Arc<Methods>,
    /// The node's entries, consulted before `methods`.
    pub entries: Arc<crate::rpc::server::Entries>,
    /// What every call's extensions hold; a `Sync` call's come back in its answer and are kept.
    #[expect(
        clippy::disallowed_types,
        reason = "a `Sync` call takes the extensions and puts them back through `&self`, with no await between"
    )]
    pub extensions: RefCell<Extensions>,
    pub connection: concurrency::Connection,
    /// The most reads of one batch in flight, which is all the serving pool can run at once.
    pub width: usize,
    pub answers: Arc<Budget>,
    /// The names in `methods` that dispatch runs without acquiring a serving-pool permit.
    pub pool_exempt: Arc<PoolExempt>,
    pub id: ConnectionId,
    pub max_response: usize,
    pub batch: RpcBatchRequestConfig,
    pub subscriptions: Option<Subscriptions>,
    /// The node's runtime, entered while a callback runs so that what it spawns or times runs
    /// where it runs under the SDK's server.
    pub node: tokio::runtime::Handle,
    pub metrics: Option<Arc<Metrics>>,
    /// The SDK's metrics label of the connection's transport.
    pub transport: metrics::Transport,
}

impl Calls {
    /// The answer to one request body of `shape`; `None` for a notification or a batch of them.
    pub(crate) async fn answer(
        &self,
        shape: Shape,
        body: &[u8],
        limiter: Option<&Limiter>,
        input: Option<&mut Arc<Receipt>>,
    ) -> Option<Reply> {
        self.connection.ready().await;
        let (request, answer) = match shape {
            Shape::Returned(returned) => {
                let ReturnedAnswer { name, started, request, answer } = *returned;
                let returned_call = started.and_then(|at| {
                    self.metrics.as_deref().map(|metrics| metrics.resume(self.transport, name, at))
                });
                let replied = request.kept_async(answer).await.map(Reply::Native);
                let outcome = replied.as_ref().map(Reply::outcome).unwrap_or(Outcome::Error);
                finished(returned_call, outcome, Limit::Passed);
                (request, replied)
            }
            Shape::Pending { id, point } => {
                let request = match self.admit_request(body.len()).await {
                    Ok(request) => request,
                    Err(error) => return Some(error_refusal(ErrorObjectOwned::from(error))),
                };
                let answer = self
                    .call(
                        &request,
                        InputId { value: id, decoded: None },
                        Params::new(None),
                        Some(Method::Pending(point)),
                        limiter,
                        None,
                    )
                    .await;
                (request, answer)
            }
            Shape::Single => {
                let request = match self.admit_request(body.len()).await {
                    Ok(request) => request,
                    Err(error) => return Some(error_refusal(ErrorObjectOwned::from(error))),
                };
                let answer = match Envelope::parse(body) {
                    Some(envelope) => self.single(&request, envelope, limiter, input).await,
                    None => {
                        let (id, code) = Self::refused(body)?;
                        refuse(&request, &id, ErrorObjectOwned::from(code)).await
                    }
                };
                (request, answer)
            }
            Shape::Batch => {
                let request = match self.admit_request(body.len()).await {
                    Ok(request) => request,
                    Err(error) => return Some(error_refusal(ErrorObjectOwned::from(error))),
                };
                return self.batch(&request, body, limiter, input.as_deref()).await;
            }
        };
        Some(match answer {
            Ok(reply) => reply,
            Err(error) => {
                // The SDK consumed the decoded id. Recover it only on failed output admission.
                let id = envelope::invalid(body).unwrap_or(Id::Null);
                match refuse(&request, &id, ErrorObjectOwned::from(error)).await {
                    Ok(reply) => reply,
                    Err(fallback) => error_refusal(ErrorObjectOwned::from(fallback)),
                }
            }
        })
    }

    /// The answer to a single request that needs no wait: a refusal, a point entry, or a `Sync`
    /// or unsubscription callback admitted at once, each drawing on the shared answer account. A
    /// batch and every other call are `Deferred`.
    pub(crate) fn inline(&self, shape: Shape, body: &[u8], limiter: Option<&Limiter>) -> Inline {
        let Shape::Single = shape else { return Inline::Deferred(shape) };
        let Some(envelope) = Envelope::parse(body) else {
            return match Self::refused(body) {
                Some(_) => Inline::Deferred(Shape::Single),
                None => Inline::Answered(None),
            };
        };
        let found = match self.method(&envelope.method) {
            Some(Method::CachedPoint { name, point }) if !listed(envelope.params) => {
                Some(InlineMethod::CachedPoint { name, point })
            }
            Some(Method::Sdk {
                name,
                callback: callback @ (MethodCallback::Sync(_) | MethodCallback::Unsubscription(_)),
                admission: _,
            }) => Some(InlineMethod::Sdk { name, callback }),
            Some(_) => return Inline::Deferred(Shape::Single),
            None => None,
        };
        let Some(Ok(request)) = Request::admitted(
            self.max_response,
            body.len(),
            self.connection.clone(),
            &self.answers,
        )
        .now_or_never() else {
            return Inline::Deferred(Shape::Single);
        };
        match found {
            None => self.unknown(&request, envelope.id, limiter),
            Some(InlineMethod::CachedPoint { name, point }) => {
                self.cached_point(&request, envelope, name, point, limiter)
            }
            Some(InlineMethod::Sdk { name, callback }) => {
                self.inline_sdk(request, envelope, name, callback, limiter)
            }
        }
    }

    async fn admit_request(&self, body_len: usize) -> Result<Request, RpcError> {
        Request::admitted(self.max_response, body_len, self.connection.clone(), &self.answers).await
    }

    /// An inline `Sync` or unsubscription SDK callback, answered through the shared answer
    /// account without touching the serving pool.
    fn inline_sdk(
        &self,
        request: Request,
        envelope: Envelope<'_>,
        name: &'static str,
        callback: &MethodCallback,
        limiter: Option<&Limiter>,
    ) -> Inline {
        let Envelope { id, params, method: _ } = envelope;
        let extensions = match self.extensions(&request, None, &id, Called::Sdk(callback), None) {
            Ok(extensions) => extensions,
            Err(error) => {
                let answer = Self::error(&request, id, ErrorObjectOwned::from(error), limiter);
                if matches!(answer, Inline::Answered(_)) {
                    finished(self.started(name), Outcome::Error, Limit::Passed);
                }
                return answer;
            }
        };
        if !matches!(request.refusal(&id).now_or_never(), Some(Ok(())))
            || !limiter.is_none_or(Limiter::admits)
        {
            return self.deferred(callback, extensions);
        }
        let started = self.started(name);
        let answer = self.ready(&id, Params::new(params), callback, extensions);
        match request.try_returned(answer) {
            Ok(answer) => inline_answer(&request, &id, started, Ok(answer)),
            Err(pending) if self.answers.has_grower() => {
                Inline::Deferred(Shape::Returned(Box::new(ReturnedAnswer {
                    name,
                    started: started.map(|call| call.started_at()),
                    request,
                    answer: pending,
                })))
            }
            Err(pending) => {
                drop(pending);
                inline_answer(&request, &id, started, Err(RpcError::Busy))
            }
        }
    }

    /// The answer to one parsed single call, once its input credit is split from the body's.
    async fn single(
        &self,
        request: &Request,
        envelope: Envelope<'_>,
        limiter: Option<&Limiter>,
        mut input: Option<&mut Arc<Receipt>>,
    ) -> Result<Reply, RpcError> {
        let found = self.method(&envelope.method);
        let subscription = self.subscriptions.is_some()
            && matches!(
                found,
                Some(Method::Sdk {
                    callback: MethodCallback::Subscription(_),
                    name: _,
                    admission: _
                })
            );
        let kind = if subscription { CallKind::Subscription } else { CallKind::Plain };
        let (retained, temporary) = envelope.owned_bytes(kind);
        let Envelope { id, method, params } = envelope;
        drop(method);
        let mut decoded = None;
        if let Some(input) = input.as_deref_mut() {
            let charge = Arc::get_mut(input).expect("one call's input credit before SDK handoff");
            if temporary > 0 {
                decoded = Some(charge.split(temporary));
            }
            charge.shrink(
                charge
                    .bytes()
                    .checked_sub(retained + crate::rpc::server::input::OWNED_BYTES)
                    .expect("the input credit prepaid the decoded fields"),
            );
        }
        self.call(
            request,
            InputId { value: id, decoded },
            Params::new(params),
            found,
            limiter,
            input.as_deref(),
        )
        .await
    }

    /// A body that is not a request: a notification, or jsonrpsee's `prepare_error`.
    fn refused(body: &[u8]) -> Option<(Id<'_>, ErrorCode)> {
        if envelope::notification(body) {
            return None;
        }
        let (id, code) = match envelope::invalid(body) {
            Some(id) => (id, ErrorCode::InvalidRequest),
            None => (Id::Null, ErrorCode::ParseError),
        };
        Some((id, code))
    }

    /// A batch's answers, joined as jsonrpsee's `BatchResponseBuilder` joins them
    /// (`method_response.rs:285-327`); an element with a point entry is answered by it in place,
    /// as a single call is.
    async fn batch(
        &self,
        request: &Request,
        body: &[u8],
        limiter: Option<&Limiter>,
        input: Option<&Arc<Receipt>>,
    ) -> Option<Reply> {
        let limit = match self.batch {
            RpcBatchRequestConfig::Disabled => {
                return refused_batch(
                    request,
                    ErrorObject::borrowed(
                        error::BATCHES_NOT_SUPPORTED_CODE,
                        error::BATCHES_NOT_SUPPORTED_MSG,
                        None,
                    ),
                )
                .await;
            }
            RpcBatchRequestConfig::Limit(limit) => crate::cast::widen_u32_to_usize(limit),
            RpcBatchRequestConfig::Unlimited => usize::MAX,
        };
        let Some(batch) = envelope::batch(body) else {
            return refused_batch(request, ErrorObjectOwned::from(ErrorCode::ParseError)).await;
        };
        let count = batch.clone().count();
        if count > limit {
            return refused_batch(request, error::reject_too_big_batch_request(limit)).await;
        }
        if count == 0 {
            return refused_batch(request, ErrorObjectOwned::from(ErrorCode::InvalidRequest)).await;
        }
        match self.entries(request, batch, limiter, input).await {
            Ok(answers) => {
                let mut joined = answers?;
                joined.replace_last(b']');
                Some(Reply::Batch(joined.into_bytes()))
            }
            Err(error) => refused_batch(request, ErrorObjectOwned::from(error)).await,
        }
    }

    /// The answers of a batch's entries in their order. The reads its point entries wait for run
    /// at the same time and are written in their turn; any other entry begins after the answers
    /// before it, as it may need all the memory of the account they share.
    async fn entries<'body, Entries: Iterator<Item = &'body [u8]>>(
        &self,
        request: &Request,
        batch: Entries,
        limiter: Option<&Limiter>,
        input: Option<&Arc<Charge>>,
    ) -> Result<Option<Writer<[Extensions; 0]>>, RpcError> {
        let mut answers = None;
        let mut points = FuturesOrdered::new();
        for (index, entry) in batch.enumerate() {
            if index > 0 {
                // reason: consume cooperative task budget between batch elements so a large batch
                // of point or sync calls yields fairly without a driver poll on every element.
                tokio::task::consume_budget().await;
            }
            let envelope = Envelope::parse(entry);
            let method = envelope.as_ref().and_then(|envelope| self.method(&envelope.method));
            match (envelope, method) {
                // reason: an entry that has to wait here for the rate limit or a full output
                // would hold the permits of the reads before it.
                (
                    Some(Envelope { id, method: _, params }),
                    Some(Method::CachedPoint { name, point }),
                ) if !self.connection.is_paused() && limiter.is_none_or(Limiter::admits) => {
                    let begun = self.metrics.as_ref().map(|_| metrics::now());
                    let prepared = point.open(&Params::new(params));
                    let waits = match &prepared {
                        Ok(Prepared::Read(_)) => true,
                        Ok(Prepared::Found(_)) | Err(_) => !points.is_empty(),
                        Ok(_) => false,
                    };
                    let found = Pointed { id, name, begun, prepared };
                    if waits {
                        points.push_back(self.read(found));
                        self.written(request, &mut answers, &mut points, self.width).await?;
                    } else {
                        self.written(request, &mut answers, &mut points, 0).await?;
                        let answer = self.pointed(request, found).await?;
                        answers = Some(Self::joined(request, answers, answer).await?);
                    }
                }
                (envelope, method) => {
                    self.written(request, &mut answers, &mut points, 0).await?;
                    let answer =
                        self.member(request, entry, envelope, method, limiter, input).await?;
                    if let Some(answer) = answer {
                        answers = Some(Self::joined(request, answers, answer).await?);
                    }
                }
            }
        }
        self.written(request, &mut answers, &mut points, 0).await?;
        Ok(answers)
    }

    /// Writes the answers of the batch's oldest `points` until `left` of them remain.
    async fn written<'calls, F: Future<Output = Pointed<'calls>>>(
        &self,
        request: &Request,
        answers: &mut Option<Writer<[Extensions; 0]>>,
        points: &mut FuturesOrdered<F>,
        left: usize,
    ) -> Result<(), RpcError> {
        // Bound: each pass takes one of the points and stops at `left`.
        while points.len() > left
            && let Some(point) = points.next().await
        {
            let answer = self.pointed(request, point).await?;
            *answers = Some(Self::joined(request, answers.take(), answer).await?);
        }
        Ok(())
    }

    /// A batch's point entry with what its read found, where it has one to wait for.
    async fn read<'calls>(&'calls self, point: Pointed<'calls>) -> Pointed<'calls> {
        let Pointed { id, name, begun, prepared } = point;
        let prepared = match prepared {
            Ok(Prepared::Read(read)) => {
                let permits = self.connection.acquire().await;
                let future = core::pin::pin!(read.found(permits));
                Entered { node: &self.node, future }.await.map(Prepared::Found)
            }
            ready => ready,
        };
        Pointed { id, name, begun, prepared }
    }

    /// The bytes that answer a batch's point entry, which counts as a call once it has them.
    async fn pointed(
        &self,
        request: &Request,
        point: Pointed<'_>,
    ) -> Result<bytes::Bytes, RpcError> {
        request.trim().await?;
        let Pointed { id, name, begun, prepared } = point;
        let answer = self.resolve(request, &id, prepared).await.map(Reply::Native);
        if let Some(metrics) = &self.metrics
            && let Some(begun) = begun
        {
            let outcome = answer.as_ref().map(Reply::outcome).unwrap_or(Outcome::Error);
            metrics.started(self.transport, name, begun).finished(outcome, Limit::Passed);
        }
        answer.map(Reply::into_bytes)
    }

    /// The answer to one member of a batch, `None` for a notification, or the refusal that ends
    /// the whole batch.
    async fn member(
        &self,
        request: &Request,
        entry: &[u8],
        envelope: Option<Envelope<'_>>,
        found: Option<Method<'_>>,
        limiter: Option<&Limiter>,
        input: Option<&Arc<Receipt>>,
    ) -> Result<Option<bytes::Bytes>, RpcError> {
        request.trim().await?;
        match envelope {
            Some(envelope) => {
                self.element(request, envelope, found, limiter, input).await.map(Some)
            }
            None if envelope::notification(entry) => Ok(None),
            None => {
                let id = match envelope::invalid(entry) {
                    Some(id) => id,
                    None => Id::Null,
                };
                request
                    .error(id, ErrorObjectOwned::from(ErrorCode::InvalidRequest))
                    .await
                    .map(|answer| Some(answer.into_bytes()))
            }
        }
    }

    /// Appends `answer` to the batch's writer, opening it with `[` when `writer` is `None`.
    async fn joined(
        request: &Request,
        writer: Option<Writer<[Extensions; 0]>>,
        answer: bytes::Bytes,
    ) -> Result<Writer<[Extensions; 0]>, RpcError> {
        let mut writer = match writer {
            Some(writer) => writer,
            None => {
                let mut opened = request.writer().await?;
                opened.append_wait(b"[").await?;
                opened
            }
        };
        writer.append_wait(&answer).await?;
        writer.append_wait(b",").await?;
        Ok(writer)
    }

    /// The answer to one parsed element of a batch, or the refusal that ends the whole batch.
    async fn element(
        &self,
        request: &Request,
        envelope: Envelope<'_>,
        found: Option<Method<'_>>,
        limiter: Option<&Limiter>,
        input: Option<&Arc<Receipt>>,
    ) -> Result<bytes::Bytes, RpcError> {
        let Envelope { id, method, params } = envelope;
        drop(method);
        self.call(
            request,
            InputId { value: id, decoded: None },
            Params::new(params),
            found,
            limiter,
            input,
        )
        .await
        .map(Reply::into_bytes)
    }

    /// Defers a call whose extensions are built. A `Sync` callback holds the connection's own,
    /// which the deferred call takes again.
    fn deferred(&self, callback: &MethodCallback, mut extensions: Extensions) -> Inline {
        if matches!(callback, MethodCallback::Sync(_)) {
            drop(extensions.remove::<Response>());
            let _ = self.extensions.replace(extensions);
        }
        Inline::Deferred(Shape::Single)
    }

    /// The answer in place to a method that no table registers.
    fn unknown(&self, request: &Request, id: Id<'_>, limiter: Option<&Limiter>) -> Inline {
        let error = ErrorObjectOwned::from(ErrorCode::MethodNotFound);
        let answer = Self::error(request, id, error, limiter);
        if matches!(answer, Inline::Answered(_)) {
            finished(self.started(metrics::UNKNOWN), Outcome::Error, Limit::Passed);
        }
        answer
    }

    /// An error answered in place: the call takes rate credit once the answer is admitted.
    fn error(
        request: &Request,
        id: Id<'_>,
        error: ErrorObjectOwned,
        limiter: Option<&Limiter>,
    ) -> Inline {
        match request.error(id, error).now_or_never() {
            Some(Ok(answer)) if limiter.is_none_or(Limiter::admits) => {
                Inline::Answered(Some(Reply::Native(answer)))
            }
            Some(Ok(_) | Err(_)) | None => Inline::Deferred(Shape::Single),
        }
    }

    /// Pure in-memory point read; defers without consuming rate credit or call metrics on a miss.
    fn cached_point(
        &self,
        request: &Request,
        envelope: Envelope<'_>,
        name: &'static str,
        point: &CachedPoint,
        limiter: Option<&Limiter>,
    ) -> Inline {
        if !matches!(request.refusal(&envelope.id).now_or_never(), Some(Ok(()))) {
            return Inline::Deferred(Shape::Single);
        }
        let result = match point.open(&Params::new(envelope.params)) {
            Ok(prepared) => match prepared.try_answer(&envelope.id, self.max_response, request) {
                Some(result) => result,
                None => {
                    return Inline::Deferred(Shape::Pending {
                        id: envelope.id.into_owned(),
                        point: Box::new(PendingPoint { name, prepared }),
                    });
                }
            },
            Err(error) => Err(error),
        };
        if !limiter.is_none_or(Limiter::admits) {
            drop(result);
            return Inline::Deferred(Shape::Single);
        }
        inline_answer(request, &envelope.id, self.started(name), result)
    }

    async fn resolve(
        &self,
        request: &Request,
        id: &Id<'_>,
        prepared: Result<Prepared, RpcError>,
    ) -> Result<Answer, RpcError> {
        let result = match prepared {
            Ok(prepared) => {
                let permits = self.connection.acquire();
                let answer = prepared.answer(permits, id, self.max_response, request);
                Entered { node: &self.node, future: Box::pin(answer) }.await
            }
            Err(error) => Err(error),
        };
        point_result(request, id, result).await
    }

    /// The SDK's call metrics: a call starts.
    fn started(&self, method: &'static str) -> Option<metrics::Call<'_>> {
        self.metrics
            .as_deref()
            .map(|metrics| metrics.started(self.transport, method, metrics::now()))
    }

    /// The extensions of one call holding `permits`.
    fn extensions(
        &self,
        request: &Request,
        permits: Option<concurrency::Permits>,
        id: &Id<'_>,
        called: Called<'_>,
        input: Option<&Arc<Receipt>>,
    ) -> Result<Extensions, RpcError> {
        if matches!(called, Called::Sdk(MethodCallback::Unsubscription(_)))
            && self.subscriptions.is_none()
        {
            return Err(RpcError::NoSubscriptions);
        }
        let response = request.response(&crate::rpc::answer::borrowed_id(id))?;
        let mut extensions = if matches!(called, Called::Sdk(MethodCallback::Sync(_))) {
            self.extensions.take()
        } else {
            self.extensions.borrow().clone()
        };
        let _ = extensions.insert(response);
        if let Some(input) = input {
            let _ = extensions.insert(Arc::clone(input));
        }
        if let Some(permits) = permits {
            let _ = extensions.insert(permits);
        }
        Ok(extensions)
    }

    /// A `Sync` or unsubscription callback's answer; its caller holds its permits while it runs,
    /// which no method reads from a call answered in place, so they stay out of its extensions.
    fn ready(
        &self,
        id: &Id<'_>,
        params: Params<'_>,
        callback: &MethodCallback,
        extensions: Extensions,
    ) -> MethodResponse {
        let _node_guard = self.node.enter();
        match callback {
            MethodCallback::Sync(callback) => {
                let mut answer = callback(
                    crate::rpc::answer::borrowed_id(id),
                    params,
                    self.max_response,
                    extensions,
                );
                // reason: jsonrpsee's `register_method`, the one maker of a `Sync` callback, hands
                // the call's extensions back in its answer (`rpc_module.rs:589-591`), so they move
                // through the connection's calls instead of being cloned for each.
                let mut returned = core::mem::take(answer.extensions_mut());
                drop(returned.remove::<Response>());
                let _ = self.extensions.replace(returned);
                answer
            }
            MethodCallback::Unsubscription(unsubscribe) => {
                let answer = unsubscribe(
                    crate::rpc::answer::borrowed_id(id),
                    params,
                    self.id,
                    self.max_response,
                    extensions,
                );
                if let Some(subscriptions) = &self.subscriptions {
                    subscriptions.reconcile();
                }
                answer
            }
            // reason: `inline` and `call` hand only these two kinds here.
            MethodCallback::Async(_) | MethodCallback::Subscription(_) => {
                unreachable!("a callback answered at once")
            }
        }
    }

    /// The method `name` calls: the node's entry, or else the table's callback.
    fn method(&self, name: &str) -> Option<Method<'_>> {
        let found = self.entries.iter().find(|(entry, _)| *entry == name);
        if let Some((registered, entry)) = found {
            return Some(match entry {
                Entry::CachedPoint(point) => Method::CachedPoint { name: registered, point },
                Entry::Native(producer) => Method::Native { name: registered, producer },
                Entry::Follow { client, feed } => {
                    Method::Follow { name: registered, client, feed: *feed }
                }
                Entry::Unfollow(feed) => Method::Unfollow { name: registered, feed: *feed },
            });
        }
        let (name, callback) = self.methods.method_with_name(name)?;
        let admission = if self.pool_exempt.0.contains(name) {
            concurrency::Admission::Exempt
        } else {
            concurrency::Admission::Pool
        };
        Some(Method::Sdk { name, callback, admission })
    }

    /// One call by its callback's kind, after the rate limit and `concurrency` admit it.
    async fn call(
        &self,
        request: &Request,
        id: InputId<'_>,
        params: Params<'_>,
        method: Option<Method<'_>>,
        limiter: Option<&Limiter>,
        input: Option<&Arc<Receipt>>,
    ) -> Result<Reply, RpcError> {
        let started = self.started(method.as_ref().map(Method::name).unwrap_or(metrics::UNKNOWN));
        let limited = match limiter {
            Some(limiter) => match limiter.admit().await {
                Ok(limited) => limited,
                Err(refused) => {
                    let answer = refuse(request, &id.value, ErrorObjectOwned::from(refused)).await;
                    finished(started, Outcome::Error, Limit::Refused);
                    return answer;
                }
            },
            None => false,
        };
        let answer = match method {
            Some(method) => self.dispatch(request, id, params, method, input).await,
            None => {
                refuse(request, &id.value, ErrorObjectOwned::from(ErrorCode::MethodNotFound)).await
            }
        };
        let limit = if limited { Limit::Refused } else { Limit::Passed };
        finished(started, answer.as_ref().map(Reply::outcome).unwrap_or(Outcome::Error), limit);
        answer
    }

    /// One call of a registered method, admitted by `concurrency`.
    async fn dispatch(
        &self,
        request: &Request,
        id: InputId<'_>,
        params: Params<'_>,
        method: Method<'_>,
        input: Option<&Arc<Receipt>>,
    ) -> Result<Reply, RpcError> {
        let (callback, admission) = match method {
            Method::Sdk {
                name,
                callback: MethodCallback::Subscription(subscribe),
                admission: _,
            } => {
                return self.subscribed(request, id, params, name, subscribe, input).await;
            }
            Method::Sdk { name: _, callback, admission } => (callback, admission),
            Method::CachedPoint { name: _, point } => {
                self.connection.ready().await;
                let prepared = point.open(&params);
                return self.resolve(request, &id.value, prepared).await.map(Reply::Native);
            }
            Method::Pending(point) => {
                let prepared = Ok(point.prepared);
                return self.resolve(request, &id.value, prepared).await.map(Reply::Native);
            }
            Method::Native { name: _, producer } => {
                return self.native(request, id, params, producer, input).await;
            }
            Method::Follow { name: _, client, feed } => {
                return self.follow(request, &id.value, client, feed).await;
            }
            Method::Unfollow { name: _, feed } => {
                return self.unfollow(request, &id.value, &params, feed).await;
            }
        };
        let permits = self.connection.admit(callback, admission).await;
        let answer = if let MethodCallback::Async(asynchronous) = callback {
            let extensions =
                match self.extensions(request, permits, &id.value, Called::Sdk(callback), input) {
                    Ok(extensions) => extensions,
                    Err(error) => {
                        return refuse(request, &id.value, ErrorObjectOwned::from(error)).await;
                    }
                };
            let future = {
                let _node_guard = self.node.enter();
                // The public async SDK callback requires Params<'static>; its constructor
                // borrows raw JSON. This one owned copy uses the prepaid input credit
                // carried in the same extensions, including a worker handoff.
                asynchronous(
                    id.value.into_owned(),
                    params.into_owned(),
                    self.id,
                    self.max_response,
                    extensions,
                )
            };
            Entered { node: &self.node, future }.await
        } else {
            match self.extensions(request, None, &id.value, Called::Sdk(callback), None) {
                Ok(extensions) => {
                    let _permits_guard = permits;
                    self.ready(&id.value, params, callback, extensions)
                }
                Err(error) => {
                    drop(permits);
                    return refuse(request, &id.value, ErrorObjectOwned::from(error)).await;
                }
            }
        };
        request.returned_async(answer).await.map(Reply::Native)
    }

    /// A native method's call, holding its permits.
    async fn native(
        &self,
        request: &Request,
        id: InputId<'_>,
        params: Params<'_>,
        producer: &Arc<Producer>,
        input: Option<&Arc<Receipt>>,
    ) -> Result<Reply, RpcError> {
        let permits = Some(self.connection.acquire().await);
        let extensions = match self.extensions(request, permits, &id.value, Called::Native, input) {
            Ok(extensions) => extensions,
            Err(error) => {
                return refuse(request, &id.value, ErrorObjectOwned::from(error)).await;
            }
        };
        let response = extensions
            .get::<Response>()
            .expect("the admitted call's extensions hold its response")
            .clone();
        let future = {
            let _node_guard = self.node.enter();
            crate::rpc::answer::native(
                producer,
                id.value.into_owned(),
                params.into_owned(),
                response,
                extensions,
            )
        };
        Entered { node: &self.node, future }.await.map(Reply::Native)
    }

    /// One call that subscribes to a feed. Its reply is the first message of the subscription, so
    /// that nothing precedes the id it carries.
    async fn follow(
        &self,
        request: &Request,
        id: &Id<'_>,
        client: &Arc<RemoteClient>,
        feed: Feed,
    ) -> Result<Reply, RpcError> {
        let Some(subscriptions) = &self.subscriptions else {
            return refuse(request, id, ErrorObjectOwned::from(ErrorCode::InternalError)).await;
        };
        let permit = match subscriptions.admit() {
            Ok(permit) => permit,
            Err(error) => return refuse(request, id, *error).await,
        };
        let future = Box::pin(feed.open(client));
        let notifications = match (Entered { node: &self.node, future }).await {
            Ok(notifications) => notifications,
            Err(error) => return refuse(request, id, *error).await,
        };
        let mut follow = match subscriptions.follow(feed, notifications, permit).await {
            Ok(follow) => follow,
            Err(error) => return refuse(request, id, ErrorObjectOwned::from(error)).await,
        };
        let payload = ResponsePayload::success_borrowed(&follow.id);
        let id = crate::rpc::answer::borrowed_id(id);
        let answer = MethodResponse::response(id, payload, self.max_response);
        if !answer.is_success() {
            return request.returned_async(answer).await.map(Reply::Native);
        }
        let bytes = request.returned_async(answer).await?.into_bytes();
        follow.reply = Some(bytes.clone());
        subscriptions.channel().follows.push(follow);
        if let Some(waiting) = subscriptions.waiting.take() {
            waiting.wake();
        }
        Ok(Reply::Subscription { bytes, success: true })
    }

    /// One call that ends a subscription to a feed.
    async fn unfollow(
        &self,
        request: &Request,
        id: &Id<'_>,
        params: &Params<'_>,
        feed: Feed,
    ) -> Result<Reply, RpcError> {
        let Some(subscriptions) = &self.subscriptions else {
            return refuse(request, id, ErrorObjectOwned::from(RpcError::NoSubscriptions)).await;
        };
        let ended = params
            .one::<SubscriptionId<'_>>()
            .is_ok_and(|subscription| subscriptions.unfollow(feed, &subscription));
        let id = crate::rpc::answer::borrowed_id(id);
        let answer =
            MethodResponse::response(id, ResponsePayload::success(ended), self.max_response);
        request.returned_async(answer).await.map(Reply::Native)
    }

    /// One call of a subscription method: its sink, the SDK's constructor and the completed answer.
    async fn subscribed(
        &self,
        request: &Request,
        id: InputId<'_>,
        params: Params<'_>,
        name: &'static str,
        subscribe: &SubscriptionMethod<'static>,
        input: Option<&Arc<Receipt>>,
    ) -> Result<Reply, RpcError> {
        let Some(subscriptions) = &self.subscriptions else {
            return refuse(request, &id.value, ErrorObjectOwned::from(ErrorCode::InternalError))
                .await;
        };
        let permit = match subscriptions.admit() {
            Ok(permit) => permit,
            Err(error) => return refuse(request, &id.value, *error).await,
        };
        let delivery = subscription_delivery(name);
        let prepared =
            self.prepare_subscription(request, subscriptions, &id.value, delivery, input).await;
        let (reservation, extensions) = match prepared {
            Ok(prepared) => prepared,
            Err(error) => {
                drop(permit);
                return refuse(request, &id.value, ErrorObjectOwned::from(error)).await;
            }
        };
        let Ok(held) = subscriptions.root.charge_async(SUBSCRIPTION_BYTES).await else {
            drop((permit, reservation, extensions));
            return refuse(request, &id.value, ErrorObjectOwned::from(RpcError::Busy)).await;
        };
        subscriptions.held.borrow_mut().push(held);
        let permits = self.connection.acquire().await;
        let InputId { value, decoded } = id;
        let sink = subscriptions.sink(reservation.clone(), delivery);
        let future = {
            let _node_guard = self.node.enter();
            let state = SubscriptionState {
                conn_id: self.id,
                id_provider: &*subscriptions.ids,
                subscription_permit: permit,
            };
            subscribe(value, params, sink, state, extensions)
        };
        drop(permits);
        // The SDK's synchronous constructor has consumed the decoded original ID;
        // its two copies now live in the sink and response future's retained receipt.
        drop(decoded);
        let answer = Entered {
            node: &self.node,
            future: SubscriptionResponse { future: Some(future), node: self.node.clone() },
        }
        .await;
        subscriptions.completed(request, &reservation, answer, self.max_response).await
    }

    async fn prepare_subscription(
        &self,
        request: &Request,
        subscriptions: &Subscriptions,
        id: &Id<'_>,
        delivery: Delivery,
        input: Option<&Arc<Receipt>>,
    ) -> Result<(Serialization, Extensions), RpcError> {
        let borrowed = crate::rpc::answer::borrowed_id(id);
        let response = request.response(&borrowed)?;
        let entry = size_of::<(bytes::Bytes, Serialization)>();
        let reservation = response.subscription_reply(&borrowed, entry).await?;
        let mut extensions = self.extensions.borrow().clone();
        let _ = extensions.insert(response);
        if matches!(delivery, Delivery::Gated) {
            let _ = extensions.insert(subscriptions.gate());
        }
        if let Some(input) = input {
            let _ = extensions.insert(Arc::clone(input));
        }
        Ok((reservation, extensions))
    }
}

fn inline_answer(
    request: &Request,
    id: &Id<'_>,
    started: Option<metrics::Call<'_>>,
    answer: Result<Answer, RpcError>,
) -> Inline {
    let answer = match answer {
        Ok(answer) => Reply::Native(answer),
        Err(error) => {
            let reply = request
                .limited_error(crate::rpc::answer::borrowed_id(id), ErrorObjectOwned::from(error))
                .now_or_never();
            match reply {
                Some(Ok(refusal)) => Reply::Native(refusal),
                Some(Err(_)) | None => refuse(request, id, ErrorObjectOwned::from(RpcError::Busy))
                    .now_or_never()
                    .expect("an inline call has admitted refusal credit")
                    .expect("the inline refusal fits its credit"),
            }
        }
    };
    finished(started, answer.outcome(), Limit::Passed);
    Inline::Answered(Some(answer))
}

async fn point_result(
    request: &Request,
    id: &Id<'_>,
    result: Result<Answer, RpcError>,
) -> Result<Answer, RpcError> {
    match result {
        Ok(answer) => Ok(answer),
        Err(RpcError::Busy) => Err(RpcError::Busy),
        Err(error) => {
            request
                .limited_error(crate::rpc::answer::borrowed_id(id), ErrorObjectOwned::from(error))
                .await
        }
    }
}

fn finished(started: Option<metrics::Call<'_>>, outcome: Outcome, limit: Limit) {
    if let Some(started) = started {
        started.finished(outcome, limit);
    }
}

/// The answer that refuses a whole batch with `error`.
async fn refused_batch(request: &Request, error: ErrorObjectOwned) -> Option<Reply> {
    Some(match refuse(request, &Id::Null, error).await {
        Ok(reply) => reply,
        Err(fallback) => error_refusal(ErrorObjectOwned::from(fallback)),
    })
}

/// The one answer a method name reaches.
enum Method<'table> {
    Pending(Box<PendingPoint>),
    Sdk { name: &'static str, callback: &'table MethodCallback, admission: concurrency::Admission },
    CachedPoint { name: &'static str, point: &'table CachedPoint },
    Native { name: &'static str, producer: &'table Arc<Producer> },
    Follow { name: &'static str, client: &'table Arc<RemoteClient>, feed: Feed },
    Unfollow { name: &'static str, feed: Feed },
}

impl Method<'_> {
    fn name(&self) -> &'static str {
        match self {
            Self::Pending(point) => point.name,
            Self::Sdk { name, callback: _, admission: _ }
            | Self::CachedPoint { name, point: _ }
            | Self::Native { name, producer: _ }
            | Self::Follow { name, client: _, feed: _ }
            | Self::Unfollow { name, feed: _ } => name,
        }
    }
}

/// A batch's point entry until its turn to be written.
struct Pointed<'body> {
    id: Id<'body>,
    name: &'static str,
    begun: Option<std::time::Instant>,
    prepared: Result<Prepared, RpcError>,
}

/// What a call's extensions are built for.
#[derive(Clone, Copy)]
enum Called<'table> {
    Sdk(&'table MethodCallback),
    Native,
}

/// Whether `params` hold a list of block numbers, one lookup per element, which runs on the
/// blocking pool: a list whose first element is a list, or an object holding a list.
fn listed(params: Option<&str>) -> bool {
    let Some(params) = params else { return false };
    let mut bytes = params.bytes().filter(|byte| !byte.is_ascii_whitespace());
    match bytes.next() {
        Some(b'{') => params.contains('['),
        Some(b'[') => bytes.next() == Some(b'['),
        _ => false,
    }
}

/// A raw SDK callback can hand its pending sink to a worker without retaining Extensions.
/// Keep the response receipt until that sink accepts, rejects or ends, even after disconnect.
#[clippy::has_significant_drop]
struct SubscriptionResponse {
    future: Option<futures::future::BoxFuture<'static, MethodResponse>>,
    node: tokio::runtime::Handle,
}

impl Future for SubscriptionResponse {
    type Output = MethodResponse;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let answer =
            self.future.as_mut().expect("a pending subscription response").as_mut().poll(cx);
        if answer.is_ready() {
            drop(self.future.take());
        }
        answer
    }
}

impl Drop for SubscriptionResponse {
    // plainstyle-allow(recursion-limit): `drop` does not call itself; the field it drops is another type's drop, and nesting does not follow input.
    fn drop(&mut self) {
        if let Some(future) = self.future.take() {
            // Normal completion creates no task. Cancellation leaves the receipt with the
            // SDK worker's response on the already owned node runtime, until its IDs die.
            drop(self.node.spawn(async move {
                let _ = future.await;
            }));
        }
    }
}

/// A callback's future, polled with the node's runtime entered.
struct Entered<'node, F> {
    node: &'node tokio::runtime::Handle,
    future: F,
}

impl<F: Future + Unpin> Future for Entered<'_, F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let _node_guard = self.node.enter();
        Pin::new(&mut self.future).poll(cx)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use core::sync::atomic::{AtomicUsize, Ordering};

    use shukuzo_test_utils::allocations;
    use tokio::io::AsyncReadExt as _;
    use tokio::sync::watch;

    use super::*;
    use crate::rpc::answer::Rendering;
    use crate::rpc::server::connection::Output;

    pub(crate) const fn notification_chunk_metadata() -> usize {
        Chunk::charged_metadata()
    }

    pub(crate) fn try_admit(
        gate: &NotificationGate,
        bytes: usize,
    ) -> Option<NotificationPermit<'_>> {
        match gate.try_step(bytes) {
            Step::Admitted(permit) => Some(permit),
            Step::Closed | Step::WaitLedger | Step::WaitRoot { own: _ } => None,
        }
    }

    pub(crate) fn point_entry<
        F: Fn(Params<'_>, &mut Vec<u8>) -> Result<(), RpcError> + Send + Sync + 'static,
    >(
        render: F,
    ) -> Entry {
        Entry::CachedPoint(Arc::new(crate::rpc::point::Point::Render(Arc::new(render))))
    }

    const RESPONSE_BYTES: usize = 16 << 20;
    const SMALL_MAXIMUM: usize = 4096;
    const MEDIUM_MAXIMUM: usize = 8192;
    const LARGE_MAXIMUM: usize = 64 << 10;
    const MEGABYTE_MAXIMUM: usize = 1 << 20;
    const AVAILABLE: usize = 24 << 10;
    const REQUESTS: usize = 4;

    struct Wake(Arc<AtomicUsize>);

    impl std::task::Wake for Wake {
        fn wake(self: Arc<Self>) {
            let _ = self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    pub(crate) fn calls(
        mut module: jsonrpsee::RpcModule<()>,
        entries: crate::rpc::server::Entries,
        maximum: usize,
    ) -> Calls {
        let pool_exempt = module.extensions_mut().remove::<PoolExempt>().unwrap_or_default();
        Calls {
            pool_exempt: Arc::new(pool_exempt),
            methods: Arc::new(Methods::from(module)),
            entries: Arc::new(entries),
            extensions: RefCell::new(Extensions::new()),
            connection: concurrency::Connection::new(Arc::new(Semaphore::new(1)), 1),
            width: 1,
            answers: crate::rpc::server::tests::input().unwrap(),
            id: ConnectionId(0),
            max_response: maximum,
            batch: RpcBatchRequestConfig::Unlimited,
            subscriptions: None,
            node: tokio::runtime::Handle::current(),
            metrics: None,
            transport: metrics::Transport::Http,
        }
    }

    /// The native method `native` written by `producer`.
    fn native(producer: Arc<Producer>) -> crate::rpc::server::Entries {
        vec![("native", Entry::Native(producer))]
    }

    impl Subscriptions {
        pub(crate) fn limit(&self) -> crate::rpc::server::tests::BoundedLimit {
            crate::rpc::server::tests::BoundedLimit {
                permits: Arc::clone(&self.local),
                max: self.max_per_conn,
            }
        }
    }

    #[tokio::test]
    async fn deferring_when_answer_budget_is_busy_charges_only_one_rate_credit() {
        let mut module = jsonrpsee::RpcModule::new(());
        let _ = module.register_method("echo", |_, _, _| "ok").unwrap();
        let mut calls = calls(module, Vec::new(), 4096);
        let small_root = Arc::new(Budget::try_new(4096).unwrap());
        let held = small_root.charge(4096).unwrap();
        calls.answers = Arc::clone(&small_root);
        let limiter = Limiter::per_minute(core::num::NonZeroU32::new(2).unwrap());
        let request = br#"{"jsonrpc":"2.0","id":1,"method":"echo"}"#;
        assert!(matches!(
            calls.inline(Shape::Single, request, Some(&limiter)),
            Inline::Deferred(Shape::Single)
        ));
        drop(held);
        let answered = calls
            .answer(Shape::Single, request, Some(&limiter), None)
            .now_or_never()
            .expect("the first call has immediate credit")
            .unwrap();
        assert!(answered.is_success());
        drop(answered);

        let next = br#"{"jsonrpc":"2.0","id":2,"method":"echo"}"#;
        let answered = calls
            .answer(Shape::Single, next, Some(&limiter), None)
            .now_or_never()
            .expect("an independent call still has immediate credit")
            .unwrap();
        assert!(answered.is_success());
        assert!(!limiter.admits());
    }

    #[tokio::test]
    async fn a_call_deferred_for_rate_credit_keeps_the_connection_extensions() {
        let mut module = jsonrpsee::RpcModule::new(());
        let _ = module.register_method("echo", |_, _, _| "ok").unwrap();
        let calls = calls(module, Vec::new(), 4096);
        let _ = calls.extensions.borrow_mut().insert(sc_rpc_api::DenyUnsafe::Yes);
        let limiter = Limiter::per_minute(core::num::NonZeroU32::new(1).unwrap());
        let request = br#"{"jsonrpc":"2.0","id":1,"method":"echo"}"#;
        assert!(matches!(
            calls.inline(Shape::Single, request, Some(&limiter)),
            Inline::Answered(Some(_))
        ));
        assert!(matches!(
            calls.inline(Shape::Single, request, Some(&limiter)),
            Inline::Deferred(Shape::Single)
        ));
        assert!(calls.extensions.borrow().get::<sc_rpc_api::DenyUnsafe>().is_some());
    }

    #[tokio::test]
    async fn error_answer_admission_keeps_inline_unknown_method_output() {
        unknown_method_output(true).await;
    }

    #[tokio::test]
    async fn error_answer_admission_keeps_deferred_unknown_method_output() {
        unknown_method_output(false).await;
    }

    async fn unknown_method_output(inline: bool) {
        let calls = calls(jsonrpsee::RpcModule::new(()), Vec::new(), RESPONSE_BYTES);
        let root = Arc::clone(&calls.answers);
        let id = Id::Str("x".repeat(8 << 20).into());
        let request = serde_json::json!({
            "jsonrpc":"2.0", "id":id, "method":"does_not_exist",
        })
        .to_string();
        let expected = MethodResponse::error(id, ErrorCode::MethodNotFound);
        let answer = if inline {
            match calls.inline(Shape::Single, request.as_bytes(), None) {
                Inline::Answered(Some(answer)) => answer,
                Inline::Deferred(shape) => {
                    calls.answer(shape, request.as_bytes(), None, None).await.unwrap()
                }
                Inline::Answered(None) => {
                    panic!("an unknown method replies with an error")
                }
            }
        } else {
            calls.answer(Shape::Single, request.as_bytes(), None, None).await.unwrap()
        }
        .into_bytes();
        assert_eq!(answer.as_ref(), expected.as_result().as_bytes());
        let length = answer.len();
        let mut output = Output::default();
        output.push(Chunk::Owned(answer.clone()));
        let charged = root.limit() - root.remaining();
        assert!(
            charged >= length,
            "unknown method, inline={inline}: {length} queued bytes have only {charged} charged bytes"
        );
        assert!(charged <= length + 4096, "unused error credit stayed charged: {charged}");
        drop(output);
        assert!(
            root.limit() - root.remaining() >= length,
            "the last buffer owner keeps its charge"
        );
        drop(answer);
        assert_eq!(root.remaining(), root.limit());
    }

    #[tokio::test]
    async fn error_answer_admission_preserves_protocol_refusals_with_initial_credit() {
        let root =
            Arc::new(Budget::try_new(crate::rpc::answer::SMALL_BYTES + 9 * SMALL_MAXIMUM).unwrap());
        let held = root.charge(9 * SMALL_MAXIMUM).unwrap();
        let mut module = jsonrpsee::RpcModule::new(());
        let _ = module
            .register_async_method("work", async |_, _, _| {
                Err::<(), _>(ErrorObjectOwned::owned(-32123, "a refused call executed", None::<()>))
            })
            .unwrap();
        let _ = module
            .register_subscription("sub", "event", "unsub", async move |_, pending, _, _| {
                drop(pending);
            })
            .unwrap();
        let mut calls = calls(module, Vec::new(), 0);
        calls.answers = Arc::clone(&root);
        let id = Id::Str("quote\"\n\u{d55c}".into());
        for (method, code) in [
            (Some("absent"), ErrorCode::MethodNotFound),
            (None, ErrorCode::InvalidRequest),
            (Some("sub"), ErrorCode::InternalError),
            (Some("unsub"), ErrorCode::InternalError),
        ] {
            let mut body = serde_json::json!({"jsonrpc":"2.0", "id":id});
            if let Some(method) = method {
                body["method"] = method.into();
            }
            let body = body.to_string();
            let mut answering = Box::pin(calls.answer(Shape::Single, body.as_bytes(), None, None));
            let answer = answering
                .as_mut()
                .now_or_never()
                .expect("a small protocol refusal needs only initial credit")
                .unwrap()
                .into_bytes();
            let expected = MethodResponse::error(id.clone(), code);
            assert_eq!(answer.as_ref(), expected.as_result().as_bytes(), "method={method:?}");
            let charged = root.limit() - root.remaining() - held.bytes();
            assert!(charged >= answer.len(), "method={method:?}, charged={charged}");
            assert!(charged <= crate::rpc::answer::SMALL_BYTES);
            drop(answer);
            drop(answering);
            assert_eq!(root.remaining(), crate::rpc::answer::SMALL_BYTES);
        }
        drop(held);
        assert_eq!(root.remaining(), root.limit());
    }

    #[tokio::test]
    async fn small_sdk_answers_need_no_completion_credit() {
        for inline in [false, true] {
            for (size, spare, fits) in [(7, 0, true), (4096, 16 << 10, true), (8192, 0, false)] {
                let root = Arc::new(
                    Budget::try_new(crate::rpc::answer::SMALL_BYTES + 9 * LARGE_MAXIMUM).unwrap(),
                );
                let held = root.charge(9 * LARGE_MAXIMUM - spare).unwrap();
                let executed = Arc::new(AtomicUsize::new(0));
                let payload: Arc<str> =
                    if size == 7 { "Shukuzo".into() } else { "x".repeat(size).into() };
                let mut module =
                    jsonrpsee::RpcModule::new((Arc::clone(&executed), Arc::clone(&payload)));
                let _ = module
                    .register_method("system_name", |_, context, extensions| {
                        assert_eq!(
                            extensions.get::<Response>().unwrap().budget().remaining(),
                            extensions.get::<Response>().unwrap().budget().bytes()
                        );
                        let _ = context.0.fetch_add(1, Ordering::Relaxed);
                        Ok::<_, RpcError>(Arc::clone(&context.1))
                    })
                    .unwrap();
                let module = module.remove_context();
                let mut calls = calls(module, Vec::new(), LARGE_MAXIMUM);
                calls.answers = Arc::clone(&root);
                let body = br#"{"jsonrpc":"2.0","id":1,"method":"system_name"}"#;
                let mut answering = Box::pin(calls.answer(Shape::Single, body, None, None));
                let reply = if inline {
                    let Inline::Answered(Some(reply)) = calls.inline(Shape::Single, body, None)
                    else {
                        panic!(
                            "an SDK answer is admitted or refused without waiting for completion credit"
                        )
                    };
                    reply
                } else {
                    answering
            .as_mut()
            .now_or_never()
            .expect("an SDK answer is admitted or refused on return without waiting for completion credit")
            .unwrap()
                };
                assert_eq!(executed.load(Ordering::Relaxed), 1);
                let charged = root.limit() - root.remaining() - held.bytes();
                let answer = reply.into_bytes();
                let expected = if fits {
                    MethodResponse::response(
                        Id::Number(1),
                        ResponsePayload::success(payload.as_ref()),
                        LARGE_MAXIMUM,
                    )
                } else {
                    MethodResponse::error(Id::Number(1), ErrorObjectOwned::from(RpcError::Busy))
                };
                assert_eq!(answer.as_ref(), expected.as_result().as_bytes());
                assert!(charged >= answer.len());
                assert!(charged <= crate::rpc::answer::SMALL_BYTES + spare);
                if !fits {
                    assert!(
                        charged <= crate::rpc::answer::SMALL_BYTES,
                        "the refused SDK string was dropped before its error was returned"
                    );
                }
                drop(answer);
                drop(answering);
                assert_eq!(root.remaining(), crate::rpc::answer::SMALL_BYTES + spare);
                drop(held);
                assert_eq!(root.remaining(), root.limit());
            }
        }
    }

    #[tokio::test]
    async fn a_batch_keeps_a_timed_out_native_member_and_its_next_answer() {
        let entries =
            native(Arc::new(|params, _, writer| match params.one::<u32>().map_err(Box::new)? {
                0 => Err(RpcError::AnswerTimeout),
                value => writer.value(&value),
            }));
        let calls = calls(jsonrpsee::RpcModule::new(()), entries, 4096);
        let body = serde_json::to_vec(&serde_json::json!([
            {"jsonrpc":"2.0", "id":1, "method":"native", "params":[0]},
            {"jsonrpc":"2.0", "id":2, "method":"native", "params":[7]},
        ]))
        .unwrap();
        let reply = calls.answer(Shape::Batch, &body, None, None).await.unwrap().into_bytes();
        let busy = MethodResponse::error(Id::Number(1), ErrorObjectOwned::from(RpcError::Busy));
        let next = MethodResponse::response(Id::Number(2), ResponsePayload::success(7), 4096);
        assert_eq!(
            reply.as_ref(),
            format!("[{},{}]", busy.as_result(), next.as_result()).as_bytes()
        );
        drop(reply);
        assert_eq!(calls.answers.remaining(), calls.answers.limit());
    }

    /// A point read that waited answers in place, unless its params hold a list of block
    /// numbers, which runs on the blocking pool; both write the one entry's answer and return
    /// every permit.
    #[tokio::test]
    async fn waiting_point_reads_move_only_lists_to_the_blocking_pool() {
        let (sent, received) = std::sync::mpsc::channel();
        let point = point_entry(move |_, buffer: &mut Vec<u8>| {
            sent.send(std::thread::current().id()).unwrap();
            buffer.push(b'1');
            Ok(())
        });
        let calls = calls(jsonrpsee::RpcModule::new(()), vec![("point", point)], 4096);
        let here = std::thread::current().id();
        for (params, blocking) in [
            ("[]", false),
            ("[7]", false),
            ("[[7, 8]]", true),
            (r#"{"hash": [7]}"#, true),
            (r#"{"hash": 7}"#, false),
            ("[ [7]]", true),
        ] {
            let body = format!(r#"{{"jsonrpc":"2.0","id":1,"method":"point","params":{params}}}"#);
            let reply = calls.answer(Shape::Single, body.as_bytes(), None, None).await.unwrap();
            assert!(reply.is_success(), "{params}");
            assert_eq!(reply.into_bytes().as_ref(), br#"{"jsonrpc":"2.0","id":1,"result":1}"#);
            assert_eq!(received.try_recv().unwrap() != here, blocking, "{params}");
            assert_eq!(calls.connection.pool().available_permits(), 1);
            assert_eq!(calls.answers.remaining(), calls.answers.limit());
        }
    }

    #[tokio::test]
    async fn dropped_lists_hold_admission_and_panics_return_internal_errors() {
        let (entered, mut started) = mpsc::unbounded_channel();
        let (release, wait) = std::sync::mpsc::channel();
        let wait = Mutex::new(wait);
        let point = point_entry(move |_, _| {
            entered.send(()).unwrap();
            wait.lock().recv().unwrap();
            panic!("list lookup failed")
        });
        let calls = calls(jsonrpsee::RpcModule::new(()), vec![("point", point)], 4096);
        let body = br#"{"jsonrpc":"2.0","id":1,"method":"point","params":[[7]]}"#;
        let mut first = Box::pin(calls.answer(Shape::Single, body, None, None));
        assert!(futures::poll!(&mut first).is_pending());
        started.recv().await.unwrap();
        drop(first);
        assert_eq!(calls.connection.pool().available_permits(), 0);
        release.send(()).unwrap();
        release.send(()).unwrap();
        let reply = calls.answer(Shape::Single, body, None, None).await.unwrap();
        let answer: serde_json::Value = serde_json::from_slice(&reply.into_bytes()).unwrap();
        assert_eq!(answer["error"]["code"], -32603);
    }

    #[tokio::test]
    async fn sdk_batch_return_admission_drops_unsent_answers_before_refusal() {
        let root = Arc::new(Budget::try_new(9 * LARGE_MAXIMUM).unwrap());
        let held = root.charge(root.limit() - AVAILABLE).unwrap();
        let payload: Arc<str> = "x".repeat(4096).into();
        let mut module = jsonrpsee::RpcModule::new(payload);
        let _ = module
            .register_method("sdk", |_, payload, _| Ok::<_, RpcError>(Arc::clone(payload)))
            .unwrap();
        let native = native(Arc::new(|_, _, writer| writer.value(&"y".repeat(40 << 10))));
        let mut calls = calls(module.remove_context(), native, LARGE_MAXIMUM);
        calls.answers = Arc::clone(&root);
        for method in ["sdk", "native"] {
            let body = serde_json::to_vec(&[
                serde_json::json!({"jsonrpc":"2.0","id":1,"method":"sdk"}),
                serde_json::json!({"jsonrpc":"2.0","id":2,"method":method}),
                serde_json::json!({"jsonrpc":"2.0","id":3,"method":"sdk"}),
            ])
            .unwrap();
            let reply = tokio::time::timeout(
                Duration::from_secs(3),
                calls.answer(Shape::Batch, &body, None, None),
            )
            .await
            .expect("unsent SDK output cannot wait for completion credit")
            .unwrap();
            let answer = reply.into_bytes();
            let value: serde_json::Value = serde_json::from_slice(&answer).unwrap();
            assert!(value.get("result").is_none());
            if let Some(error) = value.get("error") {
                assert_eq!(value["id"], serde_json::Value::Null);
                assert_eq!(error["code"].as_i64(), Some(-32009));
            } else {
                let answers = value.as_array().unwrap();
                assert_eq!(answers.len(), 3);
                assert_eq!(answers[1]["id"], 2);
                assert_eq!(answers[1]["error"]["code"].as_i64(), Some(-32009));
            }
            let charged = root.limit() - root.remaining() - held.bytes();
            assert!(charged >= answer.len());
            assert!(charged <= AVAILABLE);
            drop(answer);
            assert_eq!(root.remaining(), AVAILABLE);
        }
        drop(held);
        assert_eq!(root.remaining(), root.limit());
    }

    #[tokio::test(start_paused = true)]
    async fn answer_releases_a_permit_waiting_on_a_batch_grant_at_the_deadline() {
        let large = "x".repeat(crate::rpc::answer::SMALL_BYTES);
        let batch_body = serde_json::to_vec(&serde_json::json!([
            {"jsonrpc":"2.0", "id":1, "method":"native", "params":[&large]},
            {"jsonrpc":"2.0", "id":2, "method":"native", "params":["small"]},
        ]))
        .unwrap();
        let single_body = serde_json::to_vec(
            &serde_json::json!({"jsonrpc":"2.0", "id":3, "method":"native", "params":[&large]}),
        )
        .unwrap();
        let grant = Request::allowance(SMALL_MAXIMUM, batch_body.len(), Rendering::Native);
        let root = Arc::new(Budget::try_new(2 * crate::rpc::answer::SMALL_BYTES + grant).unwrap());
        let pool = Arc::new(Semaphore::new(1));
        let (open, gate) = futures::channel::oneshot::channel::<()>();
        let gate = gate.map(|_| ()).shared();
        let batch_native = native(Arc::new(move |params, _, writer| {
            let value = params.one::<String>().map_err(Box::new)?;
            if value.len() >= crate::rpc::answer::SMALL_BYTES {
                futures::executor::block_on(gate.clone());
            }
            writer.value(&value)
        }));
        let mut batch = calls(jsonrpsee::RpcModule::new(()), batch_native, SMALL_MAXIMUM);
        batch.connection = concurrency::Connection::new(Arc::clone(&pool), 1);
        batch.answers = Arc::clone(&root);
        let single_native = native(Arc::new(|params, _, writer| {
            let value = params.one::<String>().map_err(Box::new)?;
            writer.value(&value)
        }));
        let mut single = calls(jsonrpsee::RpcModule::new(()), single_native, SMALL_MAXIMUM);
        single.connection = concurrency::Connection::new(Arc::clone(&pool), 1);
        single.answers = Arc::clone(&root);

        let mut batched = Box::pin(batch.answer(Shape::Batch, &batch_body, None, None));
        assert!(futures::poll!(batched.as_mut()).is_pending());
        assert_eq!(pool.available_permits(), 0);
        let mut called = Box::pin(single.answer(Shape::Single, &single_body, None, None));
        assert!(futures::poll!(called.as_mut()).is_pending());
        assert_eq!(single.connection.calls().available_permits(), 0);
        open.send(()).unwrap();
        shukuzo_test_utils::wait::completed(
            "the single call holds the permit and waits for the grant the batch holds",
            core::future::poll_fn(|context| {
                assert!(batched.as_mut().poll(context).is_pending());
                assert!(called.as_mut().poll(context).is_pending());
                if root.waiting() == 1 && root.remaining() > 0 {
                    Poll::Ready(())
                } else {
                    context.waker().wake_by_ref();
                    Poll::Pending
                }
            }),
        )
        .await;
        assert!(root.remaining() > 0 && root.remaining() < grant);

        let started = tokio::time::Instant::now();
        tokio::time::advance(concurrency::TARGET).await;
        let mut single_answer = None;
        let mut batch_answer = None;
        let single_done = async { single_answer = Some((called.await, started.elapsed())) };
        let batch_done = async { batch_answer = Some((batched.await, started.elapsed())) };
        let both = futures::future::join(single_done, batch_done);
        shukuzo_test_utils::wait::completed(
            "the single call times out and the batch finishes its second element",
            both,
        )
        .await;
        let answered =
            [&single_answer, &batch_answer].map(|answer| answer.as_ref().map(|(_, at)| *at));
        assert_eq!(answered, [Some(concurrency::TARGET); 2]);
        let single_reply = single_answer.unwrap().0.unwrap().into_bytes();
        let busy = MethodResponse::error(Id::Number(3), ErrorObjectOwned::from(RpcError::Busy));
        assert_eq!(single_reply.as_ref(), busy.as_result().as_bytes());
        let batch_reply = batch_answer.unwrap().0.unwrap().into_bytes();
        let first = MethodResponse::response(
            Id::Number(1),
            ResponsePayload::success(&large),
            SMALL_MAXIMUM,
        );
        let second = MethodResponse::response(
            Id::Number(2),
            ResponsePayload::success("small"),
            SMALL_MAXIMUM,
        );
        assert_eq!(
            batch_reply.as_ref(),
            format!("[{},{}]", first.as_result(), second.as_result()).as_bytes()
        );
        drop((single_reply, batch_reply));
        assert_eq!(root.remaining(), root.limit());
        assert_eq!(pool.available_permits(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_batch_holding_joined_bytes_refuses_busy_while_small_credit_waits() {
        let small = crate::rpc::answer::SMALL_BYTES;
        let payload = format!("\"{}\"", "a".repeat(2 * small));
        let point = point_entry(move |_, output: &mut Vec<u8>| {
            output.extend_from_slice(payload.as_bytes());
            Ok(())
        });
        let root = Arc::new(Budget::try_new(14 * small).unwrap());
        let held = root.charge(5 * small).unwrap();
        let mut calls = calls(jsonrpsee::RpcModule::new(()), vec![("point", point)], LARGE_MAXIMUM);
        calls.answers = Arc::clone(&root);
        let small_request =
            Request::admitted(LARGE_MAXIMUM, 10 * small, calls.connection.clone(), &root)
                .await
                .unwrap();
        let long_id = "x".repeat(10 * small);
        let body = br#"[{"jsonrpc":"2.0","id":1,"method":"point"},{"jsonrpc":"2.0","id":2,"method":"point"}]"#;
        let mut batched = Box::pin(calls.answer(Shape::Batch, body, None, None));
        let mut waiting = Box::pin(small_request.error(
            Id::Str(long_id.as_str().into()),
            ErrorObjectOwned::from(ErrorCode::InvalidRequest),
        ));
        shukuzo_test_utils::wait::completed(
            "both the growing batch and the small-credit waiter are queued on the answers root",
            core::future::poll_fn(|context| {
                assert!(batched.as_mut().poll(context).is_pending());
                assert!(waiting.as_mut().poll(context).is_pending());
                if root.waiting() == 2 {
                    Poll::Ready(())
                } else {
                    context.waker().wake_by_ref();
                    Poll::Pending
                }
            }),
        )
        .await;

        let started = tokio::time::Instant::now();
        let reply = tokio::time::timeout(2 * concurrency::TARGET, batched.as_mut())
            .await
            .expect("the growing batch refuses at the deadline")
            .unwrap();
        assert_eq!(started.elapsed(), concurrency::TARGET);
        let bytes = reply.into_bytes();
        assert_eq!(
            bytes.as_ref(),
            br#"{"jsonrpc":"2.0","id":null,"error":{"code":-32009,"message":"Server is busy, try again later"}}"#
        );
        drop(bytes);
        drop(batched);
        assert_eq!(root.remaining(), root.limit() - held.bytes() - small);

        // Both waiters are bounded by `TARGET` so holding input credit can never deadlock.
        assert!(matches!(waiting.await, Err(RpcError::Busy)));

        drop(held);
        let answer = small_request
            .error(
                Id::Str(long_id.as_str().into()),
                ErrorObjectOwned::from(ErrorCode::InvalidRequest),
            )
            .await
            .unwrap();
        drop((answer, small_request));
        assert_eq!(root.remaining(), root.limit());
    }

    #[tokio::test]
    async fn a_batch_answers_native_after_a_returned_sdk_element_past_small_credit() {
        let large = "a".repeat(crate::rpc::answer::SMALL_BYTES);
        let returned = large.clone();
        let entries = native(Arc::new(move |_, _, writer| writer.value(&returned)));
        let mut module = jsonrpsee::RpcModule::new(());
        let _ = module.register_method("system_name", |_, _, _| "node").unwrap();
        let calls = calls(module, entries, LARGE_MAXIMUM);
        let body = br#"[{"jsonrpc":"2.0","id":1,"method":"native"},{"jsonrpc":"2.0","id":2,"method":"system_name"},{"jsonrpc":"2.0","id":3,"method":"native"}]"#;
        let reply = calls.answer(Shape::Batch, body, None, None).await.unwrap().into_bytes();
        let first = MethodResponse::response(
            Id::Number(1),
            ResponsePayload::success(&large),
            LARGE_MAXIMUM,
        );
        let second = MethodResponse::response(
            Id::Number(2),
            ResponsePayload::success("node"),
            LARGE_MAXIMUM,
        );
        let third = MethodResponse::response(
            Id::Number(3),
            ResponsePayload::success(&large),
            LARGE_MAXIMUM,
        );
        assert_eq!(
            reply.as_ref(),
            format!("[{},{},{}]", first.as_result(), second.as_result(), third.as_result())
                .as_bytes()
        );
        drop(reply);
        assert_eq!(calls.answers.remaining(), calls.answers.limit());
    }

    #[tokio::test]
    async fn two_batched_native_elements_hold_only_two_native_allowances() {
        let small = crate::rpc::answer::SMALL_BYTES;
        let grant = Request::allowance(LARGE_MAXIMUM, 0, Rendering::Native);
        let root = Arc::new(Budget::try_new(2 * (small + grant)).unwrap());
        let pool = Arc::new(Semaphore::new(2));
        let entered = Arc::new(tokio::sync::Barrier::new(3));
        let (open, gate) = watch::channel(false);
        let payload = "a".repeat(2 * small);
        let producer =
            |entered: Arc<tokio::sync::Barrier>, gate: watch::Receiver<bool>, payload: String| {
                native(Arc::new(move |_, _, writer| {
                    let written = writer.value(&payload);
                    let _ = futures::executor::block_on(entered.wait());
                    let _ = futures::executor::block_on(gate.clone().wait_for(|open| *open));
                    written
                }))
            };
        let mut first = calls(
            jsonrpsee::RpcModule::new(()),
            producer(Arc::clone(&entered), gate.clone(), payload.clone()),
            LARGE_MAXIMUM,
        );
        first.connection = concurrency::Connection::new(Arc::clone(&pool), 1);
        first.answers = Arc::clone(&root);
        let mut second = calls(
            jsonrpsee::RpcModule::new(()),
            producer(Arc::clone(&entered), gate, payload.clone()),
            LARGE_MAXIMUM,
        );
        second.connection = concurrency::Connection::new(Arc::clone(&pool), 1);
        second.answers = Arc::clone(&root);

        let body = br#"[{"jsonrpc":"2.0","id":1,"method":"native"}]"#;
        let left = first.answer(Shape::Batch, body, None, None);
        let right = second.answer(Shape::Batch, body, None, None);
        let check = async {
            let _ = entered.wait().await;
            assert_eq!(pool.available_permits(), 0);
            assert_eq!(root.remaining(), 0);
            let _ = open.send_replace(true);
        };
        let (left, right, ()) = futures::future::join3(left, right, check).await;
        let expected = format!(
            "[{}]",
            MethodResponse::response(
                Id::Number(1),
                ResponsePayload::success(&payload),
                LARGE_MAXIMUM,
            )
            .as_result()
        );
        assert_eq!(left.unwrap().into_bytes().as_ref(), expected.as_bytes());
        assert_eq!(right.unwrap().into_bytes().as_ref(), expected.as_bytes());
        assert_eq!(root.remaining(), root.limit());
        assert_eq!(pool.available_permits(), 2);
    }

    #[tokio::test]
    async fn a_batched_subscription_reserves_only_its_reply_bytes() {
        let small = crate::rpc::answer::SMALL_BYTES;
        let large = "a".repeat(2 * small);
        let returned = large.clone();
        let sub_id = "x".repeat(small);
        let mut module = jsonrpsee::RpcModule::new(());
        let _ = module.register_method("health", move |_, _, _| returned.clone()).unwrap();
        let _ = module
            .register_subscription("sub", "item", "unsub", async |_, pending, _, _| {
                drop(pending.accept().await);
            })
            .unwrap();
        let root =
            Arc::new(Budget::try_new(small + 3 * SMALL_MAXIMUM + SUBSCRIPTION_BYTES).unwrap());
        let mut calls = calls(module, Vec::new(), SMALL_MAXIMUM);
        calls.answers = Arc::clone(&root);
        calls.subscriptions = Some(Subscriptions::new(
            1,
            Arc::new(sc_rpc_server::RandomStringIdProvider::new(16)),
            2,
            SMALL_MAXIMUM,
            Arc::clone(&root),
        ));
        let body = serde_json::to_vec(&serde_json::json!([
            {"jsonrpc":"2.0", "id":1, "method":"health"},
            {"jsonrpc":"2.0", "id":&sub_id, "method":"sub"},
        ]))
        .unwrap();
        let reply = calls.answer(Shape::Batch, &body, None, None).await.unwrap().into_bytes();
        let answers: Vec<serde_json::Value> = serde_json::from_slice(&reply).unwrap();
        assert_eq!(answers.len(), 2);
        assert_eq!(answers[0]["result"], large);
        assert_eq!(answers[1]["id"], sub_id);
        assert!(answers[1]["result"].is_string());
        drop(reply);
        let subscriptions = calls.subscriptions.as_ref().unwrap();
        let message = shukuzo_test_utils::wait::completed(
            "the subscription acknowledgement leaves its channel",
            core::future::poll_fn(|context| {
                subscriptions.poll_message(context, calls.max_response)
            }),
        )
        .await
        .unwrap()
        .unwrap();
        drop(message);
        drop(calls);
        assert_eq!(root.remaining(), root.limit());
    }

    #[tokio::test]
    async fn a_small_native_element_after_an_sdk_element_uses_batch_headroom() {
        let small = crate::rpc::answer::SMALL_BYTES;
        let large = "a".repeat(2 * small);
        let returned = large.clone();
        let mut module = jsonrpsee::RpcModule::new(());
        let _ = module.register_method("health", move |_, _, _| returned.clone()).unwrap();
        let entries = native(Arc::new(|_, _, writer| writer.value(&"ok")));
        let root = Arc::new(Budget::try_new(16 * small).unwrap());
        let mut calls = calls(module, entries, LARGE_MAXIMUM);
        calls.answers = Arc::clone(&root);
        let body = br#"[{"jsonrpc":"2.0","id":1,"method":"health"},{"jsonrpc":"2.0","id":2,"method":"native"}]"#;
        let reply = calls.answer(Shape::Batch, body, None, None).await.unwrap().into_bytes();
        let first = MethodResponse::response(
            Id::Number(1),
            ResponsePayload::success(&large),
            LARGE_MAXIMUM,
        );
        let second =
            MethodResponse::response(Id::Number(2), ResponsePayload::success("ok"), LARGE_MAXIMUM);
        assert_eq!(
            reply.as_ref(),
            format!("[{},{}]", first.as_result(), second.as_result()).as_bytes()
        );
        drop(reply);
        assert_eq!(root.remaining(), root.limit());
    }

    #[tokio::test]
    async fn a_batch_joins_an_sdk_element_whose_doubled_capacity_exceeds_three_maxima() {
        let payload = "a".repeat(SMALL_MAXIMUM - 160);
        let returned = payload.clone();
        let mut module = jsonrpsee::RpcModule::new(());
        let _ = module.register_method("big", move |_, _, _| returned.clone()).unwrap();
        let calls = calls(module, Vec::new(), SMALL_MAXIMUM);
        let body = br#"[{"jsonrpc":"2.0","id":1,"method":"big"}]"#;
        let reply = calls.answer(Shape::Batch, body, None, None).await.unwrap().into_bytes();
        let expected = format!(
            "[{}]",
            MethodResponse::response(
                Id::Number(1),
                ResponsePayload::success(&payload),
                SMALL_MAXIMUM,
            )
            .as_result()
        );
        assert_eq!(reply.as_ref(), expected.as_bytes());
        drop(reply);
        assert_eq!(calls.answers.remaining(), calls.answers.limit());
    }

    #[tokio::test]
    async fn a_second_small_native_element_charges_no_allowance() {
        let small = crate::rpc::answer::SMALL_BYTES;
        let mut module = jsonrpsee::RpcModule::new(());
        let _ = module.register_method("health", |_, _, _| "ok").unwrap();
        let exact = Arc::new(Budget::try_new(small).unwrap());
        let mut single = calls(module, Vec::new(), LARGE_MAXIMUM);
        single.answers = Arc::clone(&exact);
        let one = br#"[{"jsonrpc":"2.0","id":1,"method":"health"}]"#;
        let first =
            MethodResponse::response(Id::Number(1), ResponsePayload::success("ok"), LARGE_MAXIMUM);
        let reply = single
            .answer(Shape::Batch, one, None, None)
            .now_or_never()
            .expect("a batch of one does not admit headroom after its only element")
            .unwrap()
            .into_bytes();
        assert_eq!(reply.as_ref(), format!("[{}]", first.as_result()).as_bytes());
        drop(reply);
        assert_eq!(exact.remaining(), exact.limit());

        let entries = native(Arc::new(|_, _, writer| writer.value(&"ok")));
        let root = Arc::new(Budget::try_new(4 * small).unwrap());
        let mut calls = calls(jsonrpsee::RpcModule::new(()), entries, LARGE_MAXIMUM);
        calls.answers = Arc::clone(&root);
        let body = br#"[{"jsonrpc":"2.0","id":1,"method":"native"},{"jsonrpc":"2.0","id":2,"method":"native"}]"#;
        let reply = calls.answer(Shape::Batch, body, None, None).await.unwrap().into_bytes();
        let second =
            MethodResponse::response(Id::Number(2), ResponsePayload::success("ok"), LARGE_MAXIMUM);
        assert_eq!(
            reply.as_ref(),
            format!("[{},{}]", first.as_result(), second.as_result()).as_bytes()
        );
        drop(reply);
        assert_eq!(root.remaining(), root.limit());
    }

    #[tokio::test]
    async fn subscription_channel_matches_reused_ids_before_callback_completion() {
        let calls = calls(jsonrpsee::RpcModule::new(()), Vec::new(), SMALL_MAXIMUM);
        let subscriptions = Subscriptions::new(
            2,
            Arc::new(sc_rpc_server::RandomStringIdProvider::new(16)),
            2,
            SMALL_MAXIMUM,
            Arc::clone(&calls.answers),
        );
        let mut requests = Vec::new();
        let mut reservations = Vec::new();
        let mut sinks = Vec::new();
        for _ in 0..2 {
            let request =
                Request::admitted(SMALL_MAXIMUM, 0, calls.connection.clone(), &calls.answers)
                    .await
                    .unwrap();
            let reservation = request
                .response(&Id::Number(7))
                .unwrap()
                .subscription_reply(&Id::Number(7), size_of::<(bytes::Bytes, Serialization)>())
                .await
                .unwrap();
            sinks.push(subscriptions.sink(reservation.clone(), Delivery::Ungated));
            reservations.push(reservation);
            requests.push(request);
        }
        let large = MethodResponse::subscription_response(
            Id::Number(7),
            ResponsePayload::success("x".repeat(2048)),
            SMALL_MAXIMUM,
        );
        let small = MethodResponse::subscription_response(
            Id::Number(7),
            ResponsePayload::success("short"),
            SMALL_MAXIMUM,
        );
        let expected = [small.as_result().to_owned(), large.as_result().to_owned()];
        // reason: acceptance enqueues before the callback returns, and callbacks may finish
        // in a different order from both request arrival and the shared channel.
        sinks[1].send(expected[0].clone()).await.unwrap();
        sinks[0].send(expected[1].clone()).await.unwrap();
        let wakes = Arc::new(AtomicUsize::new(0));
        let waker = Arc::new(Wake(Arc::clone(&wakes))).into();
        let mut context = Context::from_waker(&waker);
        assert!(subscriptions.poll_message(&mut context, SMALL_MAXIMUM).is_pending());
        let large = subscriptions
            .completed(&requests[0], &reservations[0], large, SMALL_MAXIMUM)
            .await
            .unwrap();
        assert!(wakes.load(Ordering::SeqCst) > 0);
        assert!(subscriptions.poll_message(&mut context, SMALL_MAXIMUM).is_pending());
        let small = subscriptions
            .completed(&requests[1], &reservations[1], small, SMALL_MAXIMUM)
            .await
            .unwrap();
        let mut output = Vec::new();
        for expected in &expected {
            let Poll::Ready(Some(Ok(bytes))) =
                subscriptions.poll_message(&mut context, SMALL_MAXIMUM)
            else {
                panic!("the matching SDK response must release the queued acknowledgement")
            };
            assert_eq!(bytes.as_slice(), expected.as_bytes());
            output.push(bytes);
        }
        drop(reservations);
        drop(requests);
        drop(output);
        assert!(calls.answers.remaining() < calls.answers.limit());
        assert_eq!(small.into_bytes().as_ref(), expected[0].as_bytes());
        assert_eq!(large.into_bytes().as_ref(), expected[1].as_bytes());
        assert_eq!(calls.answers.remaining(), calls.answers.limit());
    }

    #[tokio::test]
    async fn oversized_subscription_rejection_releases_reply_entry() {
        let calls = calls(jsonrpsee::RpcModule::new(()), Vec::new(), SMALL_MAXIMUM);
        let subscriptions = Subscriptions::new(
            1,
            Arc::new(sc_rpc_server::RandomStringIdProvider::new(16)),
            1,
            SMALL_MAXIMUM,
            Arc::clone(&calls.answers),
        );
        let request = Request::admitted(SMALL_MAXIMUM, 0, calls.connection.clone(), &calls.answers)
            .await
            .unwrap();
        let reservation = request
            .response(&Id::Number(7))
            .unwrap()
            .subscription_reply(&Id::Number(7), size_of::<(bytes::Bytes, Serialization)>())
            .await
            .unwrap();
        let _sink = subscriptions.sink(reservation.clone(), Delivery::Ungated);
        let oversized = MethodResponse::subscription_response(
            Id::Number(7),
            ResponsePayload::<()>::error(ErrorObjectOwned::owned(
                1,
                "x".repeat(SMALL_MAXIMUM + 64),
                None::<()>,
            )),
            usize::MAX,
        );
        assert!(oversized.is_subscription());
        assert!(oversized.as_result().len() > SMALL_MAXIMUM);
        let reply = subscriptions.completed(&request, &reservation, oversized, SMALL_MAXIMUM).await;
        assert!(matches!(reply, Err(RpcError::Exceeded { maximum: SMALL_MAXIMUM })));
        drop(reservation);
        drop(request);
        drop(reply);
        assert_eq!(calls.answers.remaining(), calls.answers.limit());
    }

    #[tokio::test(start_paused = true)]
    async fn a_long_subscription_rejection_leaves_its_channel_with_and_without_room() {
        let calls = calls(jsonrpsee::RpcModule::new(()), Vec::new(), SMALL_MAXIMUM);
        let ids = Arc::new(sc_rpc_server::RandomStringIdProvider::new(16));
        let root = &Arc::new(Budget::try_new(1 << 20).unwrap());
        let subscriptions = Subscriptions::new(1, ids, 2, SMALL_MAXIMUM, Arc::clone(root));
        for room in [true, false] {
            let request =
                Request::admitted(SMALL_MAXIMUM, 0, calls.connection.clone(), root).await.unwrap();
            let id = Id::Number(1);
            let entry = size_of::<(bytes::Bytes, Serialization)>();
            let response = request.response(&id).unwrap();
            let reservation = response.subscription_reply(&id, entry).await.unwrap();
            let sink = subscriptions.sink(reservation.clone(), Delivery::Ungated);
            let error = ErrorObjectOwned::owned(1, "x".repeat(500), None::<()>);
            let payload = ResponsePayload::<()>::error(error);
            let answer = MethodResponse::subscription_response(id, payload, usize::MAX);
            let text = answer.as_result().to_owned();
            sink.send(text.clone()).await.unwrap();

            let filled = root.charge(root.remaining()).unwrap();
            let mut completed =
                Box::pin(subscriptions.completed(&request, &reservation, answer, SMALL_MAXIMUM));
            assert!(futures::poll!(&mut completed).is_pending());
            let filled = (!room).then_some(filled);
            let reply = completed.await.unwrap();
            drop((reservation, request));
            let sent = core::future::poll_fn(|cx| subscriptions.poll_message(cx, SMALL_MAXIMUM));
            assert_eq!(sent.await.unwrap().unwrap().as_slice(), text.as_bytes());
            assert_eq!(reply.into_bytes(), text);
            drop(filled);
        }
        assert_eq!(root.remaining(), root.limit());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shared_answer_admission_waits_for_queued_output() {
        shared_answers(false).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shared_answer_admission_cancellation_returns_every_byte() {
        shared_answers(true).await;
    }

    async fn shared_answers(cancel: bool) {
        let root = Arc::new(Budget::try_new(3 * LARGE_MAXIMUM).unwrap());
        let mut first = calls(
            jsonrpsee::RpcModule::new(()),
            crate::rpc::answer::tests::native_entries(),
            LARGE_MAXIMUM,
        );
        let mut second = calls(
            jsonrpsee::RpcModule::new(()),
            crate::rpc::answer::tests::native_entries(),
            LARGE_MAXIMUM,
        );
        first.answers = Arc::clone(&root);
        second.answers = Arc::clone(&root);
        let request = serde_json::json!({
            "jsonrpc": "2.0", "id": 1, "method": "native",
            "params": [{"Ok": "x".repeat(LARGE_MAXIMUM / 2)}]
        })
        .to_string();
        let expected = MethodResponse::response(
            Id::Number(1),
            ResponsePayload::success("x".repeat(LARGE_MAXIMUM / 2)),
            LARGE_MAXIMUM,
        );
        let reply = shukuzo_test_utils::wait::completed(
            "the first shared-account answer completes",
            first.answer(Shape::Single, request.as_bytes(), None, None),
        )
        .await
        .unwrap()
        .into_bytes();
        assert_eq!(reply.as_ref(), expected.as_result().as_bytes());
        let queued = root.limit() - root.remaining();
        assert!(queued >= reply.len(), "queued answer bytes bypassed shared admission: {queued}");
        let mut output = Output::default();
        output.push(Chunk::Owned(reply));
        let mut waiting = Box::pin(second.answer(Shape::Single, request.as_bytes(), None, None));
        let mut peak = queued;
        shukuzo_test_utils::wait::completed(
            "the second answer waits while the first remains queued",
            core::future::poll_fn(|context| {
                assert!(
                    waiting.as_mut().poll(context).is_pending(),
                    "answers exceeding the shared account must wait"
                );
                let charged = root.limit() - root.remaining();
                peak = peak.max(charged);
                assert!(peak <= root.limit());
                if charged > queued {
                    Poll::Ready(())
                } else {
                    context.waker().wake_by_ref();
                    Poll::Pending
                }
            }),
        )
        .await;
        if cancel {
            drop(waiting);
            shukuzo_test_utils::wait::completed(
                "cancelling the answer returns its partial allocation",
                core::future::poll_fn(|context| {
                    if root.limit() - root.remaining() == queued {
                        Poll::Ready(())
                    } else {
                        context.waker().wake_by_ref();
                        Poll::Pending
                    }
                }),
            )
            .await;
            drop(output);
        } else {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (client, accepted) = shukuzo_test_utils::wait::completed(
                "the output socket connects",
                futures::future::join(
                    tokio::net::TcpStream::connect(listener.local_addr().unwrap()),
                    listener.accept(),
                ),
            )
            .await;
            let (socket, _) = accepted.unwrap();
            let mut client = client.unwrap();
            let received = async {
                let mut bytes = vec![0; expected.as_result().len()];
                let _ = client.read_exact(&mut bytes).await.unwrap();
                assert_eq!(bytes, expected.as_result().as_bytes());
            };
            let written = async {
                while !output.is_empty() {
                    socket.writable().await.unwrap();
                    output.write(&socket).unwrap();
                }
            };
            shukuzo_test_utils::wait::completed(
                "the queued answer is written and releases its allocation",
                futures::future::join(written, received),
            )
            .await;
            let reply = shukuzo_test_utils::wait::completed(
                "the waiting answer resumes after output drains",
                waiting,
            )
            .await
            .unwrap()
            .into_bytes();
            assert_eq!(reply.as_ref(), expected.as_result().as_bytes());
            peak = peak.max(root.limit() - root.remaining());
            assert!(peak <= root.limit());
            drop(reply);
        }
        assert_eq!(root.remaining(), root.limit());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shared_answer_admission_completes_unfinished_answers() {
        let root = Arc::new(
            Budget::try_new(REQUESTS * crate::rpc::answer::SMALL_BYTES + 2 * MEDIUM_MAXIMUM)
                .unwrap(),
        );
        let started = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let (release, released) = futures::channel::oneshot::channel::<()>();
        let released = released.map(|_| ()).shared();
        let mut connections = Vec::new();
        for _ in 0..REQUESTS {
            let started = Arc::clone(&started);
            let peak = Arc::clone(&peak);
            let observed_root = Arc::clone(&root);
            let released = released.clone();
            let entries = native(Arc::new(move |_, _, writer| {
                writer.append(b"\"")?;
                writer.append(&[b'x'; 256])?;
                let _ = started.fetch_add(1, Ordering::Release);
                futures::executor::block_on(released.clone());
                writer.append(&[b'x'; 2048])?;
                let _ = peak.fetch_max(
                    observed_root.limit() - observed_root.remaining(),
                    Ordering::Relaxed,
                );
                writer.append(b"\"")
            }));
            let mut connection = calls(jsonrpsee::RpcModule::new(()), entries, MEDIUM_MAXIMUM);
            connection.answers = Arc::clone(&root);
            connections.push(connection);
        }
        let body = br#"{"jsonrpc":"2.0","id":1,"method":"native","params":[]}"#;
        let mut waiting = connections
            .iter()
            .map(|calls| calls.answer(Shape::Single, body, None, None))
            .collect::<futures::stream::FuturesUnordered<_>>();
        shukuzo_test_utils::wait::completed(
            "every answer owns only its unfinished prefix",
            core::future::poll_fn(|context| {
                assert!(Stream::poll_next(Pin::new(&mut waiting), context).is_pending());
                if started.load(Ordering::Acquire) == REQUESTS {
                    Poll::Ready(())
                } else {
                    context.waker().wake_by_ref();
                    Poll::Pending
                }
            }),
        )
        .await;
        assert_eq!(root.limit() - root.remaining(), REQUESTS * crate::rpc::answer::SMALL_BYTES);
        release.send(()).unwrap();
        let expected = MethodResponse::response(
            Id::Number(1),
            ResponsePayload::success("x".repeat(256 + 2048)),
            MEDIUM_MAXIMUM,
        );
        let mut completed = 0;
        while let Some(reply) = shukuzo_test_utils::wait::completed(
            "a completion grant finishes an answer",
            futures::StreamExt::next(&mut waiting),
        )
        .await
        {
            let bytes = reply.unwrap().into_bytes();
            assert_eq!(bytes.as_ref(), expected.as_result().as_bytes());
            drop(bytes);
            completed += 1;
        }
        assert_eq!(completed, REQUESTS);
        assert!(peak.load(Ordering::Relaxed) <= root.limit());
        assert_eq!(root.remaining(), root.limit());
    }

    #[tokio::test]
    async fn native_input_admission_retains_one_request_id() {
        let calls = calls(
            jsonrpsee::RpcModule::new(()),
            crate::rpc::answer::tests::native_entries(),
            MEGABYTE_MAXIMUM,
        );
        for text in ["x".repeat(64 << 10), "quote\"\\\n\u{d55c}".repeat(4096)] {
            let id = Id::Str(text.into());
            let body = serde_json::json!({"jsonrpc":"2.0", "id":id,
                "method":"native", "params":[{"Ok":"kept"}]})
            .to_string();
            let workspace = body.len() + crate::rpc::server::input::OWNED_BYTES;
            let root = Arc::new(Budget::try_new(workspace).unwrap());
            let mut input = crate::rpc::server::tests::receipt(&root, workspace).await;
            let answer = shukuzo_test_utils::wait::completed(
                "the native request fits HTTP's prepaid input workspace",
                calls.answer(Shape::Single, body.as_bytes(), None, Some(&mut input)),
            )
            .await
            .unwrap()
            .into_bytes();
            let expected =
                MethodResponse::response(id, ResponsePayload::success("kept"), MEGABYTE_MAXIMUM);
            assert_eq!(answer.as_ref(), expected.as_result().as_bytes());
            assert!(input.bytes() <= workspace);
            drop(answer);
            drop(input);
            assert_eq!(root.remaining(), root.limit());
        }
    }

    #[tokio::test]
    async fn native_dispatch_matches_sdk_bytes_status_and_ids() {
        let sdk = calls(crate::rpc::answer::tests::sdk_module(), Vec::new(), 4096);
        let native =
            calls(jsonrpsee::RpcModule::new(()), crate::rpc::answer::tests::native_entries(), 4096);
        for id in [
            serde_json::Value::Null,
            serde_json::json!(u64::MAX),
            serde_json::json!("quote\"\n\u{d55c}"),
            serde_json::json!(true),
            serde_json::json!([]),
            serde_json::json!({}),
            serde_json::json!(-1),
            serde_json::json!(1.5),
        ] {
            for value in [
                serde_json::json!({"Ok": null}),
                serde_json::json!({"Ok": [true, 3, "\u{d55c}"]}),
                serde_json::json!({"Ok": "x".repeat(4096)}),
                serde_json::json!({"Err": {"code": 4003, "message": "read\"\nfailed", "data": {"key": null}}}),
            ] {
                for method in ["native", "alias"] {
                    let request = serde_json::json!({"jsonrpc":"2.0", "id":id, "method":method, "params":[value]}).to_string();
                    let expected = sdk.answer(Shape::Single, request.as_bytes(), None, None).await;
                    let actual = native.answer(Shape::Single, request.as_bytes(), None, None).await;
                    match (actual, expected) {
                        (Some(actual), Some(expected)) => {
                            assert_eq!(actual.is_success(), expected.is_success(), "{request}");
                            assert_eq!(actual.into_bytes(), expected.into_bytes(), "{request}");
                        }
                        (None, None) => {
                            let _ = serde_json::from_str::<jsonrpsee::types::Request<'_>>(&request)
                                .unwrap_err();
                            let _ = serde_json::from_str::<
                                jsonrpsee::types::Notification<
                                    '_,
                                    Option<&serde_json::value::RawValue>,
                                >,
                            >(&request)
                            .unwrap();
                        }
                        (Some(_), None) | (None, Some(_)) => {
                            panic!("different response presence: {request}")
                        }
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn zero_limit_batches_preserve_notification_silence() {
        let invoked = Arc::new(AtomicUsize::new(0));
        let observed = Arc::clone(&invoked);
        let mut module = jsonrpsee::RpcModule::new(());
        let _ = module
            .register_method("system_name", move |_, _, _| {
                let _ = observed.fetch_add(1, Ordering::Relaxed);
                "Shukuzo"
            })
            .unwrap();
        let calls = calls(module, Vec::new(), 0);
        for body in [
            r#"[{"jsonrpc":"2.0","method":"system_name"}]"#,
            r#"[{"jsonrpc":"2.0","method":"system_name"},{"jsonrpc":"2.0","method":"absent"}]"#,
        ] {
            assert!(calls.answer(Shape::Batch, body.as_bytes(), None, None).await.is_none());
        }
        assert_eq!(invoked.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn zero_limit_empty_batches_preserve_the_sdk_invalid_request() {
        let calls = calls(jsonrpsee::RpcModule::new(()), Vec::new(), 0);
        let expected = MethodResponse::from_batch(
            jsonrpsee::core::server::BatchResponseBuilder::new_with_limit(0).finish(),
        );
        let answer = calls.answer(Shape::Batch, b"[]", None, None).await.unwrap();
        assert_eq!(answer.into_bytes().as_ref(), expected.as_result().as_bytes());
    }

    #[tokio::test]
    async fn native_batches_match_sdk_framing_and_keep_their_charge() {
        for maximum in [64, 4096] {
            let (sent, mut received) = mpsc::channel(8);
            let producer: Arc<Producer> = Arc::new(move |params, extensions, writer| {
                sent.try_send(Arc::clone(extensions.get::<Response>().unwrap().budget())).unwrap();
                writer.value(&params.one::<serde_json::Value>().map_err(Box::new)?)
            });
            let entries = vec![
                ("native", Entry::Native(Arc::clone(&producer))),
                ("alias", Entry::Native(producer)),
            ];
            let native = calls(jsonrpsee::RpcModule::new(()), entries, maximum);
            let rows = [
                (Id::Null, serde_json::json!(null)),
                (Id::Number(2), serde_json::json!([true, 3])),
                (Id::Str("quote\"\n".into()), serde_json::json!("value")),
            ];
            let requests: Vec<_> = rows.iter().map(|(id,value)| serde_json::json!({"jsonrpc":"2.0", "id":id, "method":"alias", "params":[value]})).collect();
            let mut expected =
                jsonrpsee::core::server::BatchResponseBuilder::new_with_limit(maximum);
            let mut refused = None;
            for (id, value) in &rows {
                if let Err(error) = expected.append(&MethodResponse::response(
                    id.clone(),
                    ResponsePayload::success(value),
                    maximum,
                )) {
                    refused = Some(error);
                    break;
                }
            }
            let expected = match refused {
                Some(error) => error,
                None => MethodResponse::from_batch(expected.finish()),
            };
            let request = serde_json::to_vec(&requests).unwrap();
            let answer = native.answer(Shape::Batch, &request, None, None).await.unwrap();
            assert_eq!(answer.into_bytes().as_ref(), expected.as_result().as_bytes());
            let budget = received.recv().await.unwrap();
            assert_eq!(budget.remaining(), budget.bytes());
            while let Ok(next) = received.try_recv() {
                drop(next);
            }
            let request = serde_json::to_vec(&requests).unwrap();
            let answer = native.answer(Shape::Batch, &request, None, None).await.unwrap();
            let budget = received.recv().await.unwrap();
            while let Ok(next) = received.try_recv() {
                drop(next);
            }
            let mut output = Output::default();
            let bytes = answer.into_bytes();
            assert_eq!(bytes.as_ref(), expected.as_result().as_bytes());
            if maximum == 4096 {
                assert!(budget.remaining() < budget.bytes());
            }
            output.push(Chunk::Owned(bytes));
            drop(output);
            assert_eq!(budget.remaining(), budget.bytes());
        }
        let native =
            calls(jsonrpsee::RpcModule::new(()), crate::rpc::answer::tests::native_entries(), 4096);
        for (request, expected) in [
            (
                "[]",
                MethodResponse::from_batch(
                    jsonrpsee::core::server::BatchResponseBuilder::new_with_limit(4096).finish(),
                )
                .into_result(),
            ),
            (r#"[{"jsonrpc":"2.0","method":"alias","params":[{"Ok":null}]}]"#, String::new()),
        ] {
            let answer = native.answer(Shape::Batch, request.as_bytes(), None, None).await;
            match answer {
                Some(answer) => assert_eq!(answer.into_bytes().as_ref(), expected.as_bytes()),
                None => assert_eq!(expected, ""),
            }
        }
    }

    #[tokio::test]
    async fn memo_property_and_aliases_share_registration() {
        let mut module = jsonrpsee::RpcModule::new(());
        let _ = module.register_method("native", |_, _, _| "old").unwrap();
        module.register_alias("inherited", "native").unwrap();
        crate::rpc::replace(
            &mut module,
            crate::rpc::answer::pool_exempt(crate::rpc::answer::tests::sdk_module(), &["native"]),
        )
        .unwrap();
        let replacement = crate::rpc::answer::pool_exempt(
            crate::rpc::answer::tests::sdk_module(),
            &["native", "alias"],
        );
        crate::rpc::replace(&mut module, replacement).unwrap();
        let mut assembled: Vec<_> =
            module.extensions_mut().get::<PoolExempt>().unwrap().0.iter().copied().collect();
        assembled.sort_unstable();
        assert_eq!(assembled, ["alias", "inherited", "native"]);
        let calls = calls(module, Vec::new(), 4096);
        for name in ["native", "alias", "inherited"] {
            assert!(matches!(
                calls.method(name),
                Some(Method::Sdk {
                    admission: concurrency::Admission::Exempt,
                    name: _,
                    callback: _
                })
            ));
        }
        let held = Arc::clone(calls.connection.pool()).acquire_owned().await.unwrap();
        for method in ["native", "alias", "inherited"] {
            let request = serde_json::json!({"jsonrpc":"2.0", "id":1, "method":method, "params":[{"Ok":"kept"}]}).to_string();
            let answer = tokio::time::timeout(
                Duration::from_secs(3),
                calls.answer(Shape::Single, request.as_bytes(), None, None),
            )
            .await
            .unwrap()
            .unwrap();
            assert!(answer.is_success());
        }
        drop(held);
    }

    const MAX_RESPONSE_BYTES: usize = 1 << 20;
    fn sdk_serialization_at_the_limit(exceeded: bool, longest_id: bool) {
        let request = |id: &Id<'_>| {
            serde_json::json!({"jsonrpc": "2.0", "id": id, "method": "system_name"}).to_string()
        };
        let id = if longest_id {
            let overhead = request(&Id::Str("".into())).len();
            Id::Str("x".repeat(MAX_RESPONSE_BYTES - overhead).into())
        } else {
            Id::Number(1)
        };
        let request = request(&id);
        assert!(request.len() <= MAX_RESPONSE_BYTES);
        if longest_id {
            assert_eq!(request.len(), MAX_RESPONSE_BYTES);
        }
        let empty = crate::rpc::answer::length(&jsonrpsee::types::Response::new(
            jsonrpsee::types::ResponsePayload::success(""),
            id.clone(),
        ))
        .unwrap();
        let payload: Arc<str> =
            "y".repeat(MAX_RESPONSE_BYTES - empty + usize::from(exceeded)).into();
        assert_eq!(
            crate::rpc::answer::length(&jsonrpsee::types::Response::new(
                jsonrpsee::types::ResponsePayload::success(payload.as_ref()),
                id.clone(),
            ))
            .unwrap(),
            MAX_RESPONSE_BYTES + usize::from(exceeded)
        );
        let refusal = MethodResponse::error(
            id.clone(),
            ErrorObjectOwned::owned(
                error::OVERSIZED_RESPONSE_CODE,
                error::OVERSIZED_RESPONSE_MSG,
                Some(format!("Exceeded max limit of {MAX_RESPONSE_BYTES}")),
            ),
        );
        let charged = Arc::new(AtomicUsize::new(usize::MAX));
        let mut module = jsonrpsee::RpcModule::new((Arc::clone(&payload), Arc::clone(&charged)));
        let _ = module
            .register_method("system_name", |_, context, extensions| {
                let budget = extensions.get::<Response>().unwrap().budget();
                context.1.store(budget.bytes() - budget.remaining(), Ordering::Relaxed);
                Ok::<_, RpcError>(Arc::clone(&context.0))
            })
            .unwrap();
        let calls = Calls {
            methods: Arc::new(Methods::from(module)),
            entries: Arc::new(Vec::new()),
            extensions: RefCell::new(Extensions::new()),
            connection: concurrency::Connection::new(Arc::new(Semaphore::new(1)), 1),
            width: 1,
            answers: crate::rpc::server::tests::input().unwrap(),
            pool_exempt: Arc::default(),
            id: ConnectionId(0),
            max_response: MAX_RESPONSE_BYTES,
            batch: RpcBatchRequestConfig::Unlimited,
            subscriptions: None,
            node: tokio::runtime::Handle::current(),
            metrics: None,
            transport: metrics::Transport::Http,
        };
        let (answer, peak) = allocations::peak(|| {
            let Inline::Answered(Some(Reply::Native(answer))) =
                calls.inline(Shape::Single, request.as_bytes(), None)
            else {
                panic!("the SDK callback must answer in place")
            };
            answer
        });
        let success = answer.is_success();
        let bytes = answer.into_bytes();
        if exceeded {
            assert_eq!(bytes.as_ref(), refusal.as_result().as_bytes());
        } else {
            assert!(success);
            let expected = serde_json::to_vec(&jsonrpsee::types::Response::new(
                jsonrpsee::types::ResponsePayload::success(payload.as_ref()),
                id,
            ))
            .unwrap();
            assert_eq!(bytes.as_ref(), expected);
        }
        let charged = charged.load(Ordering::Relaxed);
        assert_ne!(charged, usize::MAX, "the SDK callback must run");
        assert!(peak.unwrap() > 0);
        assert_eq!(charged, 0, "the SDK builds its string before return-time admission");
        let retained = calls.answers.limit() - calls.answers.remaining();
        assert!(retained >= bytes.len(), "SDK output is charged before copying or sending");
        drop(bytes);
        assert_eq!(calls.answers.remaining(), calls.answers.limit());
    }

    #[tokio::test]
    async fn sdk_serialization_at_the_exact_limit_is_charged_on_return() {
        sdk_serialization_at_the_limit(false, false);
    }

    #[tokio::test]
    async fn sdk_serialization_over_the_limit_is_charged_on_return() {
        sdk_serialization_at_the_limit(true, false);
    }

    #[tokio::test]
    async fn sdk_serialization_with_the_longest_request_id_is_charged_on_return() {
        sdk_serialization_at_the_limit(true, true);
    }

    #[tokio::test]
    async fn block_hash_list_stops_at_the_response_limit() {
        let entries = crate::rpc::point::entries(RemoteClient::point_client());
        let Some((_, Entry::CachedPoint(point))) =
            entries.iter().find(|(name, _)| *name == "chain_getBlockHash")
        else {
            panic!("chain_getBlockHash is a cached point entry");
        };
        let mut params = String::from("[[");
        for index in 0..100_000_usize {
            if index > 0 {
                params.push(',');
            }
            params.push('0');
        }
        params.push_str("]]");
        let calls = calls(jsonrpsee::RpcModule::new(()), Vec::new(), 1024);
        let request =
            Request::admitted(1024, params.len(), calls.connection.clone(), &calls.answers)
                .await
                .unwrap();
        let peak = allocations::peak(1);
        let list = point.open(&Params::new(Some(&params))).unwrap();
        let permits = calls.connection.acquire();
        let resolved = list.answer(permits, &Id::Number(1), 1024, &request).await;
        let peak_bytes = peak.bytes();
        drop(peak);
        let bytes = match resolved {
            Ok(answer) => {
                assert!(!answer.is_success());
                answer.into_bytes()
            }
            Err(error) => {
                assert_eq!(ErrorObjectOwned::from(error).code(), error::OVERSIZED_RESPONSE_CODE);
                bytes::Bytes::new()
            }
        };
        if !bytes.is_empty() {
            let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(value["error"]["code"], error::OVERSIZED_RESPONSE_CODE);
            drop(bytes);
        }
        // Streaming parse must not materialize a 100k `Vec<NumberOrHex>` (~2.4 MiB) before failing.
        assert!(peak_bytes < 512 << 10, "streaming block hash list allocated {peak_bytes} bytes");
        drop(request);
        assert_eq!(calls.answers.remaining(), calls.answers.limit());
    }

    #[tokio::test]
    async fn oversized_block_hash_list_reaches_the_client_as_oversized() {
        let entries = crate::rpc::point::entries(RemoteClient::point_client());
        let mut calls = calls(jsonrpsee::RpcModule::new(()), entries, SMALL_MAXIMUM);
        calls.answers =
            Arc::new(Budget::try_new(crate::rpc::answer::SMALL_BYTES + SMALL_MAXIMUM).unwrap());
        let mut request =
            String::from(r#"{"jsonrpc":"2.0","id":1,"method":"chain_getBlockHash","params":[["#);
        for index in 0..100_usize {
            if index > 0 {
                request.push(',');
            }
            request.push('0');
        }
        request.push_str("]]}");
        assert!(matches!(
            calls.inline(Shape::Single, request.as_bytes(), None),
            Inline::Deferred(Shape::Single)
        ));
        let reply = calls
            .answer(Shape::Single, request.as_bytes(), None, None)
            .await
            .expect("the oversized call answers");
        assert!(!reply.is_success());
        let bytes = reply.into_bytes();
        let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(value["error"]["code"], error::OVERSIZED_RESPONSE_CODE);
        assert_eq!(value["error"]["data"], format!("Exceeded max limit of {SMALL_MAXIMUM}"));
        let retained = calls.answers.limit() - calls.answers.remaining();
        assert!(
            retained <= crate::rpc::answer::SMALL_BYTES,
            "oversized refusal retained {retained} bytes in the answer budget"
        );
        drop(bytes);
        assert_eq!(calls.answers.remaining(), calls.answers.limit());
    }

    #[tokio::test]
    async fn inline_point_answers_charge_the_shared_answer_account() {
        let payload_len = 8 << 10;
        let point = point_entry(move |_, output: &mut Vec<u8>| {
            output.reserve_exact(payload_len + 3);
            output.push(b'"');
            output.resize(output.len() + payload_len, b'x');
            output.push(b'"');
            Ok(())
        });
        let root =
            Arc::new(Budget::try_new(payload_len + 4 * crate::rpc::answer::SMALL_BYTES).unwrap());
        let mut calls = calls(jsonrpsee::RpcModule::new(()), vec![("point", point)], LARGE_MAXIMUM);
        calls.answers = Arc::clone(&root);
        let request = br#"{"jsonrpc":"2.0","id":1,"method":"point","params":[]}"#;

        let Inline::Answered(Some(first)) = calls.inline(Shape::Single, request, None) else {
            panic!("the first point answer fits the shared answer account");
        };
        assert!(first.is_success());
        let first_bytes = first.into_bytes();
        let mut output = Output::default();
        output.push(Chunk::Owned(first_bytes));
        let charged = root.limit() - root.remaining();
        assert!(
            charged >= payload_len,
            "queued point answer retained {payload_len} bytes but charged only {charged}"
        );

        let second = calls.inline(Shape::Single, request, None);
        assert!(matches!(second, Inline::Deferred(Shape::Pending { id: _, point: _ })));
        assert_eq!(root.limit() - root.remaining(), charged, "the second answer waits for room");

        drop(output);
        assert_eq!(root.remaining(), root.limit());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_batch_of_point_and_sync_calls_yields_between_elements() {
        let mut module = jsonrpsee::RpcModule::new(());
        let _ = module.register_method("sync", |_, _, _| "s").unwrap();
        let point = point_entry(|_, output: &mut Vec<u8>| {
            output.extend_from_slice(br#""p""#);
            Ok(())
        });
        let calls = calls(module, vec![("point", point)], LARGE_MAXIMUM);
        let held = Arc::clone(calls.connection.pool()).acquire_owned().await.unwrap();
        // Exceed tokio's per-task coop budget (128) so a sibling task on the same current-thread
        // runtime must be scheduled before the batch finishes.
        let mut body = Vec::from(&b"["[..]);
        for index in 0..300_usize {
            if index > 0 {
                body.push(b',');
            }
            let method = if index % 2 == 0 { "point" } else { "sync" };
            body.extend_from_slice(
                format!(r#"{{"jsonrpc":"2.0","id":{index},"method":"{method}"}}"#).as_bytes(),
            );
        }
        body.push(b']');
        let ran = Arc::new(core::sync::atomic::AtomicBool::new(false));
        let sibling_ran = Arc::clone(&ran);
        let sibling = tokio::spawn(async move {
            sibling_ran.store(true, Ordering::Release);
        });
        let reply = calls.answer(Shape::Batch, &body, None, None).await.unwrap();
        assert!(
            ran.load(Ordering::Acquire),
            "sibling task on the same serving thread must run before a large batch finishes"
        );
        sibling.await.unwrap();
        let parsed: serde_json::Value =
            serde_json::from_slice(reply.into_bytes().as_ref()).unwrap();
        assert_eq!(parsed.as_array().unwrap().len(), 300);
        drop(held);
        assert_eq!(calls.answers.remaining(), calls.answers.limit());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cached_point_cold_miss_defers_without_blocking_or_double_charging_limiter() {
        let entries = crate::rpc::point::entries(RemoteClient::point_client());
        let calls = calls(jsonrpsee::RpcModule::new(()), entries, LARGE_MAXIMUM);
        let limiter = Limiter::per_minute(core::num::NonZeroU32::new(2).unwrap());
        let request = br#"{"jsonrpc":"2.0","id":1,"method":"chain_getHeader","params":[]}"#;

        let Inline::Deferred(pending @ Shape::Pending { id: _, point: _ }) =
            calls.inline(Shape::Single, request, Some(&limiter))
        else {
            panic!("the cold call carries its prepared lookup")
        };
        let answered = calls.answer(pending, request, Some(&limiter), None).await.unwrap();
        assert!(answered.is_success());
        drop(answered);

        // Warm hit answers inline on the serving thread, consuming the second (final) rate token.
        let Inline::Answered(Some(hit)) = calls.inline(Shape::Single, request, Some(&limiter))
        else {
            panic!("warm header must answer inline from serving cache");
        };
        assert!(hit.is_success());
        drop(hit);
        assert!(!limiter.admits(), "exactly two rate credits were charged across miss + hit");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn ungated_notification_does_not_steal_gated_credit() {
        let (tx_u, rx_u) = tokio::sync::oneshot::channel();
        let (tx_g, rx_g) = tokio::sync::oneshot::channel();
        let (tx_u, tx_g) = (Arc::new(Mutex::new(Some(tx_u))), Arc::new(Mutex::new(Some(tx_g))));
        let mut module = jsonrpsee::RpcModule::new(());
        let _ = module
            .register_subscription(
                "author_submitAndWatchExtrinsic",
                "author_extrinsicUpdate",
                "author_unwatchExtrinsic",
                move |_, pending, _, ext| {
                    let tx_u = Arc::clone(&tx_u);
                    async move {
                        assert!(ext.get::<Arc<NotificationGate>>().is_none());
                        let sink = pending.accept().await.unwrap();
                        tx_u.lock().take().unwrap().send(sink).ok().unwrap();
                    }
                },
            )
            .unwrap();
        let _ = module
            .register_subscription(
                "eth_subscribe",
                "eth_subscription",
                "eth_unsubscribe",
                move |_, pending, _, ext| {
                    let tx_g = Arc::clone(&tx_g);
                    async move {
                        let gate = ext.get::<Arc<NotificationGate>>().cloned().unwrap();
                        let sink = pending.accept().await.unwrap();
                        tx_g.lock().take().unwrap().send((sink, gate)).ok().unwrap();
                    }
                },
            )
            .unwrap();
        let root = Arc::new(Budget::try_new(4 << 20).unwrap());
        let mut calls = calls(module, Vec::new(), LARGE_MAXIMUM);
        calls.answers = Arc::clone(&root);
        calls.subscriptions = Some(Subscriptions::new(
            4,
            Arc::new(jsonrpsee::server::RandomIntegerIdProvider),
            8,
            LARGE_MAXIMUM,
            Arc::clone(&root),
        ));
        let reply_u = calls
            .answer(
                Shape::Single,
                br#"{"jsonrpc":"2.0","id":1,"method":"author_submitAndWatchExtrinsic","params":[]}"#,
                None,
                None,
            )
            .await
            .unwrap();
        let reply_g = calls
            .answer(
                Shape::Single,
                br#"{"jsonrpc":"2.0","id":2,"method":"eth_subscribe","params":[]}"#,
                None,
                None,
            )
            .await
            .unwrap();
        let (sink_u, (sink_g, gate)) = (rx_u.await.unwrap(), rx_g.await.unwrap());
        let subs = calls.subscriptions.as_ref().unwrap();
        let poll_next =
            || match subs.poll_message(&mut Context::from_waker(Waker::noop()), LARGE_MAXIMUM) {
                Poll::Ready(Some(Ok(chunk))) => chunk,
                other => panic!("expected ready chunk, got {:?}", other.is_ready()),
            };
        drop((poll_next(), poll_next(), reply_u, reply_g));

        // Queue both so the ungated message dequeues ahead of the large gated notification.
        let raw = serde_json::value::to_raw_value(&"x".repeat(8192)).unwrap();
        let expected = notification_charge_bytes(notification_wire_len(
            sink_g.method_name(),
            &sink_g.subscription_id(),
            raw.get().len(),
        ));
        let permit = try_admit(&gate, expected).unwrap();
        sink_g
            .send(
                jsonrpsee::core::server::SubscriptionMessage::new(
                    sink_g.method_name(),
                    sink_g.subscription_id(),
                    &raw,
                )
                .unwrap(),
            )
            .await
            .unwrap();
        permit.commit();
        sink_u
            .send(
                jsonrpsee::core::server::SubscriptionMessage::new(
                    sink_u.method_name(),
                    sink_u.subscription_id(),
                    &"ready",
                )
                .unwrap(),
            )
            .await
            .unwrap();

        let first = poll_next();
        assert!(core::str::from_utf8(first.as_slice()).unwrap().contains("author_extrinsicUpdate"));
        assert_eq!(gate.ledger.lock().gated, 1);
        assert_eq!(gate.ledger.lock().charge.bytes(), expected);
        let second = poll_next();
        assert!(core::str::from_utf8(second.as_slice()).unwrap().contains("eth_subscription"));
        assert_eq!(gate.ledger.lock().gated, 0);
        assert_eq!(gate.ledger.lock().charge.bytes(), 0);
        drop((first, second, sink_u, sink_g, gate, calls));
        assert_eq!(root.remaining(), root.limit());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn deferred_inline_sdk_answer_counts_once_and_runs_callback_once() {
        let invocations = Arc::new(AtomicUsize::new(0));
        let body = "x".repeat(64 << 10);
        let mut module = jsonrpsee::RpcModule::new(());
        let seen = Arc::clone(&invocations);
        let payload = body.clone();
        let _ = module
            .register_method("big_sync", move |_, _, _| {
                let _ = seen.fetch_add(1, Ordering::AcqRel);
                payload.clone()
            })
            .unwrap();
        let registry = substrate_prometheus_endpoint::Registry::new();
        let metrics = Arc::new(Metrics::try_new(&registry, ["big_sync"].into_iter()).unwrap());

        let root = Arc::new(
            Budget::with_account(
                256 << 10,
                |bytes| {
                    if bytes <= (16 << 10) { Ok(()) } else { Err(MemoryError::Exhausted) }
                },
                |_bytes| {},
            )
            .unwrap()
            .with_grower(),
        );
        let mut calls = calls(module, Vec::new(), 256 << 10);
        calls.answers = Arc::clone(&root);
        calls.metrics = Some(metrics);
        let request = br#"{"jsonrpc":"2.0","id":1,"method":"big_sync"}"#;

        let metric_values = |name: &str, is_error: Option<&str>| -> Vec<f64> {
            registry
                .gather()
                .iter()
                .filter(|family| family.get_name() == name)
                .flat_map(
                    substrate_prometheus_endpoint::prometheus::proto::MetricFamily::get_metric,
                )
                .filter(|metric| {
                    is_error.is_none_or(|expected| {
                        metric.get_label().iter().any(|label| {
                            label.get_name() == "is_error" && label.get_value() == expected
                        })
                    })
                })
                .map(|metric| metric.get_counter().get_value())
                .collect()
        };

        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        // 1. Success path: deferred when grower spare is exceeded, then admitted asynchronously.
        let Inline::Deferred(Shape::Returned(returned)) =
            calls.inline(Shape::Single, request, None)
        else {
            panic!("large inline answer should defer when grower spare is exceeded");
        };
        assert!(returned.started.is_some());
        let deferred = Shape::Returned(returned);
        assert_eq!(invocations.load(Ordering::Acquire), 1);
        assert_eq!(metric_values("substrate_rpc_calls_started", None), [1.0]);
        assert_eq!(metric_values("substrate_rpc_calls_finished", None), Vec::<f64>::new());

        let mut answering = core::pin::pin!(calls.answer(deferred, request, None, None));
        assert!(answering.as_mut().poll(&mut cx).is_pending());
        assert!(root.step_grower(|_target| true).is_some(), "grower received target");
        let reply = answering.await.unwrap();
        assert!(reply.is_success());
        drop(reply);
        assert_eq!(invocations.load(Ordering::Acquire), 1, "callback must not re-run");
        assert_eq!(metric_values("substrate_rpc_calls_started", None), [1.0]);
        assert_eq!(metric_values("substrate_rpc_calls_finished", Some("false")), [1.0]);
        assert_eq!(metric_values("substrate_rpc_calls_finished", Some("true")), Vec::<f64>::new());

        // 2. Refusal path: grower rejects, reply becomes Busy error, finished counts once as error.
        let Inline::Deferred(Shape::Returned(second_returned)) =
            calls.inline(Shape::Single, request, None)
        else {
            panic!("large inline answer should defer on second call");
        };
        assert!(second_returned.started.is_some());
        let second_deferred = Shape::Returned(second_returned);
        let mut answering = core::pin::pin!(calls.answer(second_deferred, request, None, None));
        assert!(answering.as_mut().poll(&mut cx).is_pending());
        assert!(root.step_grower(|_target| false).is_some(), "grower received target");
        let reply = answering.await.unwrap();
        assert!(!reply.is_success());
        drop(reply);
        assert_eq!(invocations.load(Ordering::Acquire), 2);
        assert_eq!(metric_values("substrate_rpc_calls_started", None), [2.0]);
        assert_eq!(metric_values("substrate_rpc_calls_finished", Some("false")), [1.0]);
        assert_eq!(metric_values("substrate_rpc_calls_finished", Some("true")), [1.0]);
        assert_eq!(root.remaining(), root.limit());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn eth_subscribe_error_close_keeps_sibling_gated_credit_intact() {
        let (fail_tx, fail_rx) = tokio::sync::oneshot::channel::<()>();
        let (live_tx, live_rx) = tokio::sync::oneshot::channel();
        let fail_rx = Arc::new(Mutex::new(Some(fail_rx)));
        let live_tx = Arc::new(Mutex::new(Some(live_tx)));
        let mut module = jsonrpsee::RpcModule::new(());
        let _ = module
            .register_subscription(
                "eth_subscribe",
                "eth_subscription",
                "eth_unsubscribe",
                move |params, pending, _, ext| {
                    let kind: String = params.one().unwrap();
                    let fail_rx = Arc::clone(&fail_rx);
                    let live_tx = Arc::clone(&live_tx);
                    async move {
                        let sink = pending.accept().await.unwrap();
                        if kind == "fail" {
                            let rx = fail_rx.lock().take().unwrap();
                            let _ = rx.await;
                            return crate::rpc::eth::subscriptions::close_with_error(
                                &sink,
                                &ext,
                                RpcError::Busy,
                                Duration::from_secs(1),
                            )
                            .await;
                        }
                        let gate = ext.get::<Arc<NotificationGate>>().cloned().unwrap();
                        live_tx.lock().take().unwrap().send((sink, gate)).ok().unwrap();
                        jsonrpsee::SubscriptionCloseResponse::None
                    }
                },
            )
            .unwrap();
        let root = Arc::new(Budget::try_new(4 << 20).unwrap());
        let mut calls = calls(module, Vec::new(), LARGE_MAXIMUM);
        calls.answers = Arc::clone(&root);
        calls.subscriptions = Some(Subscriptions::new(
            4,
            Arc::new(jsonrpsee::server::RandomIntegerIdProvider),
            8,
            LARGE_MAXIMUM,
            Arc::clone(&root),
        ));
        let reply_fail = calls
            .answer(
                Shape::Single,
                br#"{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["fail"]}"#,
                None,
                None,
            )
            .await
            .unwrap();
        let reply_live = calls
            .answer(
                Shape::Single,
                br#"{"jsonrpc":"2.0","id":2,"method":"eth_subscribe","params":["live"]}"#,
                None,
                None,
            )
            .await
            .unwrap();
        let (sink_live, gate) = live_rx.await.unwrap();
        let subs = calls.subscriptions.as_ref().unwrap();
        let poll_next =
            || match subs.poll_message(&mut Context::from_waker(Waker::noop()), LARGE_MAXIMUM) {
                Poll::Ready(Some(Ok(chunk))) => chunk,
                other => panic!("expected ready chunk, got {:?}", other.is_ready()),
            };
        drop((poll_next(), poll_next(), reply_fail, reply_live));

        // 1. Trigger failing eth_subscribe -> admits and enqueues NotifErr onto the gated pipe.
        fail_tx.send(()).unwrap();
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;

        // 2. Sibling live eth_subscribe queues a large gated notification behind it.
        let payload = serde_json::value::RawValue::from_string(format!(
            r#"{{"pad":"{}"}}"#,
            "a".repeat(32 << 10)
        ))
        .unwrap();
        let wire_len = notification_wire_len(
            sink_live.method_name(),
            &sink_live.subscription_id(),
            payload.get().len(),
        );
        let expected_live = notification_charge_bytes(wire_len);
        let permit = try_admit(&gate, expected_live).unwrap();
        let message = jsonrpsee::SubscriptionMessage::new(
            sink_live.method_name(),
            sink_live.subscription_id(),
            &payload,
        )
        .unwrap();
        sink_live.send(message).await.unwrap();
        permit.commit();

        // 3. Draining the error notification must keep the sibling's exact charge intact.
        let err_chunk = poll_next();
        assert!(core::str::from_utf8(err_chunk.as_slice()).unwrap().contains("\"error\""));
        assert_eq!(gate.ledger.lock().charge.bytes(), expected_live);
        assert_eq!(gate.ledger.lock().gated, 1);
        drop(err_chunk);

        // 4. Draining the live notification returns the ledger and root to zero.
        let live_chunk = poll_next();
        assert!(core::str::from_utf8(live_chunk.as_slice()).unwrap().contains("eth_subscription"));
        assert_eq!(gate.ledger.lock().charge.bytes(), 0);
        assert_eq!(gate.ledger.lock().gated, 0);
        drop((live_chunk, sink_live, gate, calls));
        assert_eq!(root.remaining(), root.limit());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn eth_subscribe_error_close_timeout_fails_connection() {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let tx = Arc::new(Mutex::new(Some(tx)));
        let mut module = jsonrpsee::RpcModule::new(());
        let _ = module
            .register_subscription(
                "eth_subscribe",
                "eth_subscription",
                "eth_unsubscribe",
                move |_, pending, _, ext| {
                    let tx = Arc::clone(&tx);
                    async move {
                        let sink = pending.accept().await.unwrap();
                        tx.lock().take().unwrap().send((sink, ext)).ok().unwrap();
                        jsonrpsee::SubscriptionCloseResponse::None
                    }
                },
            )
            .unwrap();
        let root = Arc::new(Budget::try_new(4 << 20).unwrap());
        let mut calls = calls(module, Vec::new(), LARGE_MAXIMUM);
        calls.answers = Arc::clone(&root);
        calls.subscriptions = Some(Subscriptions::new(
            4,
            Arc::new(jsonrpsee::server::RandomIntegerIdProvider),
            8,
            LARGE_MAXIMUM,
            Arc::clone(&root),
        ));
        let reply = calls
            .answer(
                Shape::Single,
                br#"{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":[]}"#,
                None,
                None,
            )
            .await
            .unwrap();
        let (sink, ext) = rx.await.unwrap();
        let gate = ext.get::<Arc<NotificationGate>>().cloned().unwrap();
        let subs = calls.subscriptions.as_ref().unwrap();
        let mut cx = Context::from_waker(Waker::noop());
        let _ = subs.poll_message(&mut cx, LARGE_MAXIMUM);
        drop(reply);

        // Fill the per-connection ledger so error-close admission times out.
        let full = try_admit(&gate, crate::rpc::server::PER_CONN_NOTIFICATION_BYTES).unwrap();
        full.commit();
        assert!(subs.poll_stalled(&cx).is_pending());

        let close = crate::rpc::eth::subscriptions::close_with_error(
            &sink,
            &ext,
            RpcError::Busy,
            Duration::from_millis(20),
        )
        .await;
        assert!(matches!(close, jsonrpsee::SubscriptionCloseResponse::None));
        assert!(subs.poll_stalled(&cx).is_ready());
        drop((sink, ext, gate, calls));
        assert_eq!(root.remaining(), root.limit());
    }

    #[tokio::test(start_paused = true)]
    async fn rate_limited_and_inline_unsubscription_refusals_record_metrics() {
        let mut module = jsonrpsee::RpcModule::new(());
        let _ = module.register_method("ok", |_, _, _| Ok::<_, RpcError>(1_u32)).unwrap();
        let _ =
            module.register_subscription("sub", "sub", "unsub", async |_, _, _, _| Ok(())).unwrap();
        let registry = substrate_prometheus_endpoint::Registry::new();
        let metrics =
            Arc::new(Metrics::try_new(&registry, ["ok", "sub", "unsub"].into_iter()).unwrap());
        let mut calls = calls(module, Vec::new(), SMALL_MAXIMUM);
        calls.metrics = Some(metrics);

        // Exhaust the per-minute limiter so Calls::call rejects with RateLimited.
        let limiter = Limiter::per_minute(core::num::NonZeroU32::new(1).unwrap());
        assert!(limiter.admits());
        let reply = calls
            .answer(
                Shape::Single,
                br#"{"jsonrpc":"2.0","id":1,"method":"ok","params":[]}"#,
                Some(&limiter),
                None,
            )
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&reply.into_bytes()).unwrap();
        assert_eq!(body["error"]["code"], -32999);

        // Unsubscription over HTTP (subscriptions: None) answers inline with an error and metrics.
        let Inline::Answered(Some(unsub)) = calls.inline(
            Shape::Single,
            br#"{"jsonrpc":"2.0","id":2,"method":"unsub","params":[1]}"#,
            None,
        ) else {
            panic!("HTTP unsubscription refusal should answer inline");
        };
        let unsub_body: serde_json::Value = serde_json::from_slice(&unsub.into_bytes()).unwrap();
        assert_eq!(unsub_body["error"]["code"], ErrorCode::InternalError.code());

        let count =
            |family_name: &str, method: &str, rate_limited: Option<&str>| -> Vec<f64> {
                registry
                    .gather()
                    .iter()
                    .filter(|family| family.get_name() == family_name)
                    .flat_map(
                        substrate_prometheus_endpoint::prometheus::proto::MetricFamily::get_metric,
                    )
                    .filter(|metric| {
                        metric.get_label().iter().any(|label| {
                            label.get_name() == "method" && label.get_value() == method
                        }) && rate_limited.is_none_or(|expected| {
                            metric.get_label().iter().any(|label| {
                                label.get_name() == "is_rate_limited"
                                    && label.get_value() == expected
                            })
                        })
                    })
                    .map(|metric| metric.get_counter().get_value())
                    .collect()
            };
        assert_eq!(count("substrate_rpc_calls_started", "ok", None), [1.0]);
        assert_eq!(count("substrate_rpc_calls_finished", "ok", Some("true")), [1.0]);
        assert_eq!(count("substrate_rpc_calls_started", "unsub", None), [1.0]);
        assert_eq!(count("substrate_rpc_calls_finished", "unsub", Some("false")), [1.0]);
    }
}
