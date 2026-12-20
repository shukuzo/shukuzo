//! JSON-RPC over one connection's method table: the envelope parsed once from the request bytes,
//! each `MethodCallback` called by its kind, and single calls, notifications and batches answered
//! as jsonrpsee-server 0.24.11 answers them (`src/server.rs:1274-1353`,
//! `src/middleware/rpc/layer/rpc_service.rs:82-149`).

use core::cell::{Cell, RefCell};
use core::pin::Pin;
use core::task::{Context, Poll, Waker};
use std::sync::Arc;

use futures::FutureExt as _;
use jsonrpsee::Extensions;
use jsonrpsee::core::server::{
    BoundedSubscriptions, ConnectionId, MethodCallback, MethodResponse, MethodSink, Methods,
    ResponsePayload, SubscriptionMethod, SubscriptionState,
};
use jsonrpsee::core::traits::IdProvider;
use jsonrpsee::types::error::{self, ErrorCode};
use jsonrpsee::types::{ErrorObject, ErrorObjectOwned, Id, Params};
use sc_service::config::RpcBatchRequestConfig;
use shukuzo_core::memory::{Budget, Charge};
use tokio::sync::mpsc;

use crate::rpc::answer::{Answer, PoolExempt, Producer, Request, Response, Serialization, Writer};
use crate::rpc::server::envelope::{self, CallKind, Envelope};
use crate::rpc::server::metrics::{self, Limit, Limiter, Metrics, Outcome};
use crate::rpc::server::{Entry, Point};
use crate::rpc::{RpcError, concurrency};

/// The bytes jsonrpsee reads to tell a single call from a batch (`http_helpers.rs:155-170`).
const SHAPE_BYTES: usize = 128;

/// What a request body holds, by its first byte that is not whitespace.
#[derive(Clone, Copy)]
pub(crate) enum Shape {
    Single,
    Batch,
}

/// jsonrpsee's single-or-batch rule over the first `SHAPE_BYTES` bytes, and the body from its
/// first JSON byte; `None` answers a parse error.
pub(crate) fn shape(body: &[u8]) -> Option<(Shape, &[u8])> {
    let first = body.iter().take(SHAPE_BYTES).position(|byte| !byte.is_ascii_whitespace())?;
    let rest = body.get(first..)?;
    match rest.first()? {
        b'{' => Some((Shape::Single, rest)),
        b'[' => Some((Shape::Batch, rest)),
        _ => None,
    }
}

/// A request answered where it arrived, or one that must wait.
pub(crate) enum Inline {
    Answered(Option<Reply>),
    Deferred,
}

/// The answer to a request body that waited: a call's response, or a batch's answers joined.
pub(crate) enum Reply {
    Call(MethodResponse),
    Native(Answer),
    Subscription { bytes: bytes::Bytes, success: bool },
    Batch(bytes::Bytes),
    Refused(ErrorObjectOwned),
}

impl Reply {
    pub(crate) fn into_bytes(self) -> bytes::Bytes {
        match self {
            Self::Call(answer) => bytes::Bytes::from(answer.into_result().into_bytes()),
            Self::Native(answer) => answer.into_bytes(),
            Self::Refused(_) => unreachable!("a refusal is encoded before output"),
            Self::Batch(answers) | Self::Subscription { bytes: answers, success: _ } => answers,
        }
    }

    fn is_success(&self) -> bool {
        match self {
            Self::Call(answer) => answer.is_success(),
            Self::Native(answer) => answer.is_success(),
            Self::Batch(_) => true,
            Self::Refused(_) => false,
            Self::Subscription { success, bytes: _ } => *success,
        }
    }
}

impl From<Result<Answer, RpcError>> for Reply {
    fn from(answer: Result<Answer, RpcError>) -> Self {
        match answer {
            Ok(answer) => Self::Native(answer),
            Err(failure) => Self::Refused(ErrorObjectOwned::from(failure)),
        }
    }
}

/// Why a subscription message is not delivered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MessageError {
    /// The message is longer than the connection's response limit.
    TooLarge,
}

/// The subscription state of a WebSocket connection; an HTTP connection has none.
pub(crate) struct Subscriptions {
    bounded: BoundedSubscriptions,
    ids: Arc<dyn IdProvider>,
    /// `--rpc-message-buffer-capacity-per-connection`.
    capacity: usize,
    /// The sink and the receiver the connection drains, made by its first subscription: a
    /// channel's first block is most of an idle connection's bytes.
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
}

struct Channel {
    sink: MethodSink,
    receiver: mpsc::Receiver<String>,
    // reason: a dequeued SDK clone must drop before the reservation that covers it.
    pending: Option<String>,
    replies: Vec<(Option<bytes::Bytes>, Serialization)>,
}

impl Subscriptions {
    #[expect(
        clippy::disallowed_types,
        reason = "builds the cells of the fields above, which hold their reasons"
    )]
    pub(crate) fn new(
        bounded: BoundedSubscriptions,
        ids: Arc<dyn IdProvider>,
        capacity: usize,
    ) -> Self {
        Self { bounded, ids, capacity, channel: RefCell::new(None), waiting: Cell::new(None) }
    }

    /// The next SDK message; an oversized one is dropped before its reservation is released.
    pub(crate) fn poll_message(
        &self,
        context: &mut Context<'_>,
        maximum: usize,
    ) -> Poll<Option<Result<bytes::Bytes, MessageError>>> {
        let mut owner = self.channel.borrow_mut();
        let Some(channel) = owner.as_mut() else {
            let waiting = match self.waiting.take() {
                Some(waiting) if waiting.will_wake(context.waker()) => waiting,
                _ => context.waker().clone(),
            };
            self.waiting.set(Some(waiting));
            return Poll::Pending;
        };
        let message = match channel.pending.take() {
            Some(message) => message,
            None => match channel.receiver.poll_recv(context) {
                Poll::Ready(Some(message)) => message,
                Poll::Ready(None) => return Poll::Ready(None),
                Poll::Pending => return Poll::Pending,
            },
        };
        if message.len() > maximum {
            return Poll::Ready(Some(Err(MessageError::TooLarge)));
        }
        let reservation = if message.starts_with(crate::rpc::answer::PREFIX) {
            let Some(index) = channel.replies.iter().position(|(expected, _)| {
                expected.as_ref().is_some_and(|expected| expected.as_ref() == message.as_bytes())
            }) else {
                // reason: the SDK enqueues its clone before completing the callback's response.
                channel.pending = Some(message);
                self.waiting.set(Some(context.waker().clone()));
                return Poll::Pending;
            };
            #[expect(
                clippy::disallowed_methods,
                reason = "the index came from position over these same replies"
            )]
            let (_, reserved) = channel.replies.remove(index);
            Some(reserved)
        } else {
            None
        };
        drop(owner);
        Poll::Ready(Some(Ok(crate::rpc::answer::encoded(message.into_bytes(), reservation))))
    }

    /// The connection's sink; the first wakes the connection to drain it.
    fn sink(&self, reservation: Serialization) -> MethodSink {
        let mut owner = self.channel.borrow_mut();
        if owner.is_none() {
            if let Some(waiting) = self.waiting.take() {
                waiting.wake();
            }
            let (sender, receiver) = mpsc::channel(self.capacity);
            // reason: subscription state is allocated only when needed, outside the idle
            // WebSocket's future.
            *owner = Some(Box::new(Channel {
                sink: MethodSink::new(sender),
                receiver,
                pending: None,
                replies: Vec::new(),
            }));
        }
        let channel = owner.as_mut().expect("the channel exists once its first sink is made");
        channel.replies.push((None, reservation));
        channel.sink.clone()
    }

    fn completed(
        &self,
        reservation: &Serialization,
        answer: MethodResponse,
        maximum: usize,
    ) -> Reply {
        if !answer.is_subscription() || answer.as_result().len() > maximum {
            self.channel
                .borrow_mut()
                .as_mut()
                .expect("a subscription call made the channel before its completion")
                .replies
                .retain(|(_, pending)| !pending.same(reservation));
            return Reply::Call(answer);
        }
        let queued = reservation
            .queued(answer.as_result().len(), size_of::<(Option<bytes::Bytes>, Serialization)>());
        let success = answer.is_success();
        let mut raw = answer.into_result().into_bytes();
        raw.shrink_to_fit();
        let bytes = crate::rpc::answer::encoded(raw, Some(reservation.clone()));
        let mut owner = self.channel.borrow_mut();
        let pending = owner
            .as_mut()
            .expect("a subscription call made the channel before its completion")
            .replies
            .iter_mut()
            .find(|(_, pending)| pending.same(reservation))
            .expect("a subscription's response reservation stays until its completion");
        *pending = (Some(bytes.clone()), queued);
        drop(owner);
        if let Some(waiting) = self.waiting.take() {
            waiting.wake();
        }
        Reply::Subscription { bytes, success }
    }
}

/// Field order frees a decoded ID before returning its temporary allocation receipt.
struct InputId<'input> {
    value: Id<'input>,
    decoded: Option<Charge>,
}

/// A method that [`Calls::inline`] can answer without yielding.
enum InlineMethod<'table> {
    Point { name: &'static str, point: &'table Point },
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
    pub answers: Arc<Budget>,
    pub answer_slots: Arc<tokio::sync::Semaphore>,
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
        input: Option<&mut Arc<Charge>>,
    ) -> Option<Reply> {
        let envelope = match shape {
            Shape::Single => Envelope::parse(body),
            Shape::Batch => None,
        };
        let method = envelope.as_ref().and_then(|envelope| self.method(&envelope.method));
        self.connection.ready().await;
        let request = match Request::admitted(
            self.max_response,
            body.len(),
            self.connection.clone(),
            &self.answers,
            &self.answer_slots,
        )
        .await
        {
            Ok(request) => request,
            Err(error) => return Some(Reply::Call(MethodResponse::error(Id::Null, error))),
        };
        let answer = match shape {
            Shape::Single => match envelope {
                Some(envelope) => {
                    Some(self.single(&request, envelope, method.as_ref(), limiter, input).await)
                }
                None => match Self::refused(body) {
                    Some((id, code)) => {
                        Some(Reply::from(request.error(id, ErrorObjectOwned::from(code)).await))
                    }
                    None => None,
                },
            },
            Shape::Batch => self.batch(&request, body, limiter, input.as_deref()).await,
        };
        match answer {
            Some(Reply::Refused(error)) => {
                // Recover only the refusal's ID; normal dispatch releases decoded fields
                // at the landed input-ownership boundary without retaining another copy.
                let id = match shape {
                    Shape::Single => match envelope::invalid(body) {
                        Some(id) => id,
                        None => Id::Null,
                    },
                    Shape::Batch => Id::Null,
                };
                Some(Reply::Native(
                    request
                        .error(id, error)
                        .await
                        .expect("released output leaves the request's refusal credit"),
                ))
            }
            _ => answer,
        }
    }

    /// The answer to a single request that needs no wait: a refusal, a point entry, or a `Sync`
    /// or unsubscription callback admitted at once, each drawing on the shared answer account. A
    /// batch and every other call are `Deferred`.
    pub(crate) fn inline(&self, shape: Shape, body: &[u8], limiter: Option<&Limiter>) -> Inline {
        let Shape::Single = shape else { return Inline::Deferred };
        let Some(envelope) = Envelope::parse(body) else {
            return match Self::refused(body) {
                Some(_) => Inline::Deferred,
                None => Inline::Answered(None),
            };
        };
        let found = match self.method(&envelope.method) {
            Some(Method::Point { name, point }) if !listed(envelope.params) => {
                Some(InlineMethod::Point { name, point })
            }
            Some(Method::Sdk {
                name,
                callback: callback @ (MethodCallback::Sync(_) | MethodCallback::Unsubscription(_)),
                admission: _,
            }) => Some(InlineMethod::Sdk { name, callback }),
            Some(_) => return Inline::Deferred,
            None => None,
        };
        let Some(Ok(request)) = Request::admitted(
            self.max_response,
            body.len(),
            self.connection.clone(),
            &self.answers,
            &self.answer_slots,
        )
        .now_or_never() else {
            return Inline::Deferred;
        };
        match found {
            None => self.unknown(&request, envelope.id, limiter),
            Some(InlineMethod::Point { name, point }) => {
                self.point(&request, &envelope, name, point, limiter)
            }
            Some(InlineMethod::Sdk { name, callback }) => {
                self.inline_sdk(&request, envelope, name, callback, limiter)
            }
        }
    }

    /// An inline `Sync` or unsubscription SDK callback, answered through the shared answer
    /// account without touching the serving pool.
    fn inline_sdk(
        &self,
        request: &Request,
        envelope: Envelope<'_>,
        name: &'static str,
        callback: &MethodCallback,
        limiter: Option<&Limiter>,
    ) -> Inline {
        let Envelope { id, params, method: _ } = envelope;
        let extensions = match self.extensions(request, None, &id, Called::Sdk(callback), None) {
            Ok(extensions) => extensions,
            Err(error) => {
                return Self::error(request, id, ErrorObjectOwned::from(error), limiter);
            }
        };
        if !matches!(request.refusal(&id).now_or_never(), Some(Ok(())))
            || !limiter.is_none_or(Limiter::admits)
        {
            return self.deferred(callback, extensions);
        }
        let started = self.started(name);
        let answer = self.ready(&id, Params::new(params), callback, extensions);
        let answer = match request.returned(answer) {
            Ok(answer) => answer,
            Err(error) => request
                .error(id, ErrorObjectOwned::from(error))
                .now_or_never()
                .expect("an inline callback has admitted refusal credit")
                .expect("the inline refusal fits its credit"),
        };
        if let Some(started) = started {
            let outcome = if answer.is_success() { Outcome::Success } else { Outcome::Error };
            started.finished(outcome, Limit::Passed);
        }
        Inline::Answered(Some(Reply::Native(answer)))
    }

    /// The answer to one parsed single call, once its input credit is split from the body's.
    async fn single(
        &self,
        request: &Request,
        envelope: Envelope<'_>,
        found: Option<&Method<'_>>,
        limiter: Option<&Limiter>,
        mut input: Option<&mut Arc<Charge>>,
    ) -> Reply {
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
        input: Option<&Arc<Charge>>,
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
            RpcBatchRequestConfig::Limit(limit) => {
                usize::try_from(limit).expect("a batch limit of 32 bits fits in usize")
            }
            RpcBatchRequestConfig::Unlimited => usize::MAX,
        };
        let Some(batch) = envelope::batch(body) else {
            return refused_batch(request, ErrorObjectOwned::from(ErrorCode::ParseError)).await;
        };
        if batch.clone().count() > limit {
            return refused_batch(request, error::reject_too_big_batch_request(limit)).await;
        }
        if batch.clone().next().is_none() {
            return refused_batch(request, ErrorObjectOwned::from(ErrorCode::InvalidRequest)).await;
        }
        let mut answers: Option<Writer<[Extensions; 0]>> = None;
        for (index, entry) in batch.enumerate() {
            if index > 0 {
                // reason: consume cooperative task budget between batch elements so a large batch
                // of point or sync calls yields fairly without a driver poll on every element.
                tokio::task::consume_budget().await;
            }
            if answers.is_some()
                && let Err(error) = request.trim().await
            {
                drop(answers);
                return refused_batch(request, ErrorObjectOwned::from(error)).await;
            }
            let answer = match self.member(request, entry, limiter, input).await {
                Ok(Some(answer)) => answer,
                Ok(None) => continue,
                Err(error) => {
                    drop(answers);
                    return refused_batch(request, ErrorObjectOwned::from(error)).await;
                }
            };
            answers = match Self::joined(request, answers.take(), answer).await {
                Ok(writer) => Some(writer),
                Err(error) => return refused_batch(request, ErrorObjectOwned::from(error)).await,
            };
        }
        let mut joined = answers?;
        joined.replace_last(b']');
        Some(Reply::Batch(joined.into_bytes()))
    }

    /// The answer to one member of a batch, `None` for a notification, or the refusal that ends
    /// the whole batch.
    async fn member(
        &self,
        request: &Request,
        entry: &[u8],
        limiter: Option<&Limiter>,
        input: Option<&Arc<Charge>>,
    ) -> Result<Option<bytes::Bytes>, RpcError> {
        match Envelope::parse(entry) {
            Some(envelope) => self.element(request, envelope, limiter, input).await.map(Some),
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

    /// The answer to one parsed element of a batch, or the refusal that ends the whole batch. A
    /// point read the limiter admits waits only for output room, then answers in place without
    /// queueing behind pool calls.
    async fn element(
        &self,
        request: &Request,
        envelope: Envelope<'_>,
        limiter: Option<&Limiter>,
        input: Option<&Arc<Charge>>,
    ) -> Result<bytes::Bytes, RpcError> {
        let found = self.method(&envelope.method);
        if let Some(Method::Point { name, point }) = found
            && !listed(envelope.params)
            && limiter.is_none_or(Limiter::admits)
        {
            let started = self.started(name);
            self.connection.ready().await;
            let (output, error) = {
                let _node_guard = self.node.enter();
                written(self.max_response, &envelope.id, envelope.params, point)
            };
            if let Some(started) = started {
                let outcome = if error.is_some() { Outcome::Error } else { Outcome::Success };
                started.finished(outcome, Limit::Passed);
            }
            return Ok(bytes::Bytes::from(output));
        }
        let Envelope { id, method, params } = envelope;
        drop(method);
        match self
            .call(
                request,
                InputId { value: id, decoded: None },
                Params::new(params),
                found.as_ref(),
                limiter,
                input,
            )
            .await
        {
            Reply::Refused(error) => Err(RpcError::Refuse(Box::new(error))),
            answer @ (Reply::Call(_)
            | Reply::Native(_)
            | Reply::Subscription { bytes: _, success: _ }
            | Reply::Batch(_)) => Ok(answer.into_bytes()),
        }
    }

    /// Defers a call whose extensions are built. A `Sync` callback holds the connection's own,
    /// which the deferred call takes again.
    fn deferred(&self, callback: &MethodCallback, mut extensions: Extensions) -> Inline {
        if matches!(callback, MethodCallback::Sync(_)) {
            drop(extensions.remove::<Response>());
            let _ = self.extensions.replace(extensions);
        }
        Inline::Deferred
    }

    /// The answer in place to a method that no table registers.
    fn unknown(&self, request: &Request, id: Id<'_>, limiter: Option<&Limiter>) -> Inline {
        let error = ErrorObjectOwned::from(ErrorCode::MethodNotFound);
        let answer = Self::error(request, id, error, limiter);
        if matches!(answer, Inline::Answered(_))
            && let Some(started) = self.started(metrics::UNKNOWN)
        {
            started.finished(Outcome::Error, Limit::Passed);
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
            Some(Ok(_) | Err(_)) | None => Inline::Deferred,
        }
    }

    /// A point read's call, rate limited, metered and charged to the shared answer account as a
    /// `Sync` callback's is. A single call takes no serving permit: its work is one hash, one
    /// header or one stored value, read and written on the serving thread, which a permit would
    /// not shorten but would queue behind executions it never waits for. The serving threads, one
    /// call at a time each, bound such calls.
    fn point(
        &self,
        request: &Request,
        envelope: &Envelope<'_>,
        name: &'static str,
        point: &Point,
        limiter: Option<&Limiter>,
    ) -> Inline {
        if !matches!(request.refusal(&envelope.id).now_or_never(), Some(Ok(())))
            || !limiter.is_none_or(Limiter::admits)
        {
            return Inline::Deferred;
        }
        let started = self.started(name);
        let (output, error) = {
            let _node_guard = self.node.enter();
            written(self.max_response, &envelope.id, envelope.params, point)
        };
        let answer = match request.kept(output, error, None) {
            Ok(answer) => answer,
            Err(error) => request
                .error(crate::rpc::answer::borrowed_id(&envelope.id), ErrorObjectOwned::from(error))
                .now_or_never()
                .expect("an inline point call has admitted refusal credit")
                .expect("the inline refusal fits its credit"),
        };
        if let Some(started) = started {
            let outcome = if answer.is_success() { Outcome::Success } else { Outcome::Error };
            started.finished(outcome, Limit::Passed);
        }
        Inline::Answered(Some(Reply::Native(answer)))
    }

    /// The SDK's call metrics: a call starts.
    fn started(&self, method: &'static str) -> Option<metrics::Call<'_>> {
        self.metrics.as_deref().map(|metrics| metrics.started(self.transport, method))
    }

    /// The extensions of one call holding `permits`.
    fn extensions(
        &self,
        request: &Request,
        permits: Option<concurrency::Permits>,
        id: &Id<'_>,
        called: Called<'_>,
        input: Option<&Arc<Charge>>,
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
            MethodCallback::Unsubscription(unsubscribe) => unsubscribe(
                crate::rpc::answer::borrowed_id(id),
                params,
                self.id,
                self.max_response,
                extensions,
            ),
            // reason: `inline` and `call` hand only these two kinds here.
            MethodCallback::Async(_) | MethodCallback::Subscription(_) => {
                unreachable!("a callback answered at once")
            }
        }
    }

    /// The method `name` calls: the node's entry, or else the table's callback.
    fn method(&self, name: &str) -> Option<Method<'_>> {
        if let Some((name, entry)) = self.entries.iter().find(|(entry, _)| *entry == name) {
            return Some(match entry {
                Entry::Point(point) => Method::Point { name, point },
                Entry::Native(producer) => Method::Native { name, producer },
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
        method: Option<&Method<'_>>,
        limiter: Option<&Limiter>,
        input: Option<&Arc<Charge>>,
    ) -> Reply {
        let started = self.started(method.map(Method::name).unwrap_or(metrics::UNKNOWN));
        let limited = match limiter {
            Some(limiter) => match limiter.admit().await {
                Ok(limited) => limited,
                Err(refused) => {
                    return Reply::from(
                        request
                            .error(
                                crate::rpc::answer::borrowed_id(&id.value),
                                ErrorObjectOwned::from(refused),
                            )
                            .await,
                    );
                }
            },
            None => false,
        };
        let mut answer = match method {
            Some(method) => self.dispatch(request, id, params, method, input).await,
            None => Reply::from(
                request
                    .error(
                        crate::rpc::answer::borrowed_id(&id.value),
                        ErrorObjectOwned::from(ErrorCode::MethodNotFound),
                    )
                    .await,
            ),
        };
        if let Reply::Call(answer) = &mut answer {
            drop(answer.extensions_mut().remove::<Arc<Charge>>());
        }
        if let Some(started) = started {
            let outcome = if answer.is_success() { Outcome::Success } else { Outcome::Error };
            let limit = if limited { Limit::Refused } else { Limit::Passed };
            started.finished(outcome, limit);
        }
        answer
    }

    /// One call of a registered method, admitted by `concurrency`.
    async fn dispatch(
        &self,
        request: &Request,
        id: InputId<'_>,
        params: Params<'_>,
        method: &Method<'_>,
        input: Option<&Arc<Charge>>,
    ) -> Reply {
        let (callback, admission) = match *method {
            Method::Sdk {
                name: _,
                callback: MethodCallback::Subscription(subscribe),
                admission: _,
            } => {
                return self.subscribed(request, id, params, subscribe, input).await;
            }
            Method::Sdk { name: _, callback, admission } => (callback, admission),
            Method::Point { name: _, point } => return self.read(request, id, params, point).await,
            Method::Native { name: _, producer } => {
                return self.native(request, id, params, producer, input).await;
            }
        };
        let permits = self.connection.admit(callback, admission).await;
        let answer = if let MethodCallback::Async(asynchronous) = callback {
            let extensions =
                match self.extensions(request, permits, &id.value, Called::Sdk(callback), input) {
                    Ok(extensions) => extensions,
                    Err(error) => {
                        return Reply::from(
                            request
                                .error(
                                    crate::rpc::answer::borrowed_id(&id.value),
                                    ErrorObjectOwned::from(error),
                                )
                                .await,
                        );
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
                    return Reply::from(
                        request
                            .error(
                                crate::rpc::answer::borrowed_id(&id.value),
                                ErrorObjectOwned::from(error),
                            )
                            .await,
                    );
                }
            }
        };
        Reply::from(request.returned(answer))
    }

    /// A point read's call that waited: answered in place as a single call is, except a list of
    /// block numbers, one lookup per element and bounded only by the request size, which runs on
    /// the blocking pool holding the call's permits.
    async fn read(
        &self,
        request: &Request,
        id: InputId<'_>,
        params: Params<'_>,
        point: &Point,
    ) -> Reply {
        let maximum = self.max_response;
        let (output, error) = if listed(params.as_str()) {
            let permits = self.connection.acquire().await;
            let point = Arc::clone(point);
            let answer_id = id.value.clone().into_owned();
            let params = params.as_str().map(String::from);
            // reason: the blocking work holds the call's permits to its end, whoever drops the
            // call; a failed join is answered with an internal error, as the SDK's blocking
            // registration answers it.
            let joined = tokio::task::spawn_blocking(move || {
                let _permits_guard = permits;
                written(maximum, &answer_id, params.as_deref(), &point)
            })
            .await;
            let Ok(answer) = joined else {
                return Reply::from(
                    request
                        .error(
                            crate::rpc::answer::borrowed_id(&id.value),
                            ErrorObjectOwned::from(ErrorCode::InternalError),
                        )
                        .await,
                );
            };
            answer
        } else {
            self.connection.ready().await;
            let _node_guard = self.node.enter();
            written(maximum, &id.value, params.as_str(), point)
        };
        Reply::from(request.kept(output, error, None))
    }

    /// A native method's call, holding its permits.
    async fn native(
        &self,
        request: &Request,
        id: InputId<'_>,
        params: Params<'_>,
        producer: &Arc<Producer>,
        input: Option<&Arc<Charge>>,
    ) -> Reply {
        let permits = Some(self.connection.acquire().await);
        let extensions = match self.extensions(request, permits, &id.value, Called::Native, input) {
            Ok(extensions) => extensions,
            Err(error) => {
                return Reply::from(
                    request
                        .error(
                            crate::rpc::answer::borrowed_id(&id.value),
                            ErrorObjectOwned::from(error),
                        )
                        .await,
                );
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
        Reply::from(Entered { node: &self.node, future }.await)
    }

    /// One call of a subscription method: its sink, the SDK's constructor and the completed answer.
    async fn subscribed(
        &self,
        request: &Request,
        id: InputId<'_>,
        params: Params<'_>,
        subscribe: &SubscriptionMethod<'static>,
        input: Option<&Arc<Charge>>,
    ) -> Reply {
        let Some(subscriptions) = &self.subscriptions else {
            return Reply::from(
                request
                    .error(
                        crate::rpc::answer::borrowed_id(&id.value),
                        ErrorObjectOwned::from(ErrorCode::InternalError),
                    )
                    .await,
            );
        };
        let Some(permit) = subscriptions.bounded.acquire() else {
            return Reply::from(
                request
                    .error(
                        crate::rpc::answer::borrowed_id(&id.value),
                        error::reject_too_many_subscriptions(subscriptions.bounded.max()),
                    )
                    .await,
            );
        };
        let prepared = self.prepare_subscription(request, &id.value, input).await;
        let (reservation, extensions) = match prepared {
            Ok(prepared) => prepared,
            Err(error) => {
                return Reply::from(
                    request
                        .error(
                            crate::rpc::answer::borrowed_id(&id.value),
                            ErrorObjectOwned::from(error),
                        )
                        .await,
                );
            }
        };
        let permits = self.connection.acquire().await;
        let InputId { value, decoded } = id;
        let sink = subscriptions.sink(reservation.clone());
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
        subscriptions.completed(&reservation, answer, self.max_response)
    }

    async fn prepare_subscription(
        &self,
        request: &Request,
        id: &Id<'_>,
        input: Option<&Arc<Charge>>,
    ) -> Result<(Serialization, Extensions), RpcError> {
        let borrowed = crate::rpc::answer::borrowed_id(id);
        let response = request.response(&borrowed)?;
        let entry = size_of::<(Option<bytes::Bytes>, Serialization)>();
        let reservation = response.subscription_reply(&borrowed, entry).await?;
        let mut extensions = self.extensions.borrow().clone();
        let _ = extensions.insert(response);
        if let Some(input) = input {
            let _ = extensions.insert(Arc::clone(input));
        }
        Ok((reservation, extensions))
    }
}

/// The answer that refuses a whole batch with `error`.
async fn refused_batch(request: &Request, error: ErrorObjectOwned) -> Option<Reply> {
    Some(Reply::from(request.error(Id::Null, error).await))
}

/// The one answer a method name reaches.
enum Method<'table> {
    Sdk { name: &'static str, callback: &'table MethodCallback, admission: concurrency::Admission },
    Point { name: &'static str, point: &'table Point },
    Native { name: &'static str, producer: &'table Arc<Producer> },
}

impl Method<'_> {
    fn name(&self) -> &'static str {
        match *self {
            Self::Sdk { name, callback: _, admission: _ }
            | Self::Point { name, point: _ }
            | Self::Native { name, producer: _ } => name,
        }
    }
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

/// Writes `point`'s answer to the call `id` with `params` as `MethodResponse::response` would
/// make it; returns the encoded bytes and the error code of a refusal.
fn written(
    maximum: usize,
    id: &Id<'_>,
    params: Option<&str>,
    point: &Point,
) -> (Vec<u8>, Option<i32>) {
    let mut output = Vec::new();
    output.extend_from_slice(br#"{"jsonrpc":"2.0","id":"#);
    // reason: an id serializes to memory without failing.
    serde_json::to_writer(&mut output, id).expect("an id serializes to memory without failing");
    output.extend_from_slice(br#","result":"#);
    // reason: an error answer is bounded as the generated wrapper bounds it, through
    // `MethodResponse::response` (`rpc_module.rs` `register_method`).
    let refusal = match point(Params::new(params), &mut output, maximum) {
        Ok(()) if output.len() < maximum => {
            output.push(b'}');
            return (output, None);
        }
        Ok(()) => MethodResponse::error(
            crate::rpc::answer::borrowed_id(id),
            ErrorObject::owned(
                error::OVERSIZED_RESPONSE_CODE,
                error::OVERSIZED_RESPONSE_MSG,
                Some(format!("Exceeded max limit of {maximum}")),
            ),
        ),
        Err(error) => MethodResponse::response(
            crate::rpc::answer::borrowed_id(id),
            ResponsePayload::<()>::error(error),
            maximum,
        ),
    };
    let code = refusal.as_error_code();
    (refusal.into_result().into_bytes(), code)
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

    use super::*;
    use crate::rpc::answer::Rendering;
    use crate::rpc::memo::{Key, Memo};
    use crate::rpc::server::connection::{Chunk, Output};

    const VALUE_BYTES: usize = 4 << 20;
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
            connection: concurrency::Connection::new(Arc::new(tokio::sync::Semaphore::new(1)), 1),
            answers: crate::rpc::server::answers().unwrap(),
            answer_slots: Arc::new(tokio::sync::Semaphore::new(8)),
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
        pub(crate) fn limit(&self) -> &BoundedSubscriptions {
            &self.bounded
        }
    }

    #[tokio::test]
    async fn deferring_at_the_answer_slot_charges_only_one_rate_credit() {
        let mut module = jsonrpsee::RpcModule::new(());
        let _ = module.register_method("echo", |_, _, _| "ok").unwrap();
        let mut calls = calls(module, Vec::new(), 4096);
        calls.answer_slots = Arc::new(tokio::sync::Semaphore::new(1));
        let held = calls.answer_slots.acquire().await.unwrap();
        let limiter = Limiter::per_minute(core::num::NonZeroU32::new(2).unwrap());
        let request = br#"{"jsonrpc":"2.0","id":1,"method":"echo"}"#;
        assert!(matches!(calls.inline(Shape::Single, request, Some(&limiter)), Inline::Deferred));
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
        assert!(matches!(calls.inline(Shape::Single, request, Some(&limiter)), Inline::Deferred));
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
                Inline::Deferred => {
                    calls.answer(Shape::Single, request.as_bytes(), None, None).await.unwrap()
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
        eprintln!(
            "unknown method, inline={inline}: {length} bytes, charged {charged}, all returned"
        );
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
                eprintln!(
                    "SDK return: inline={inline}, size={size}, fits={fits}, charged={charged}, initial credit={}",
                    crate::rpc::answer::SMALL_BYTES
                );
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
        let point = Entry::Point(Arc::new(move |_, buffer: &mut Vec<u8>, _| {
            sent.send(std::thread::current().id()).unwrap();
            buffer.push(b'1');
            Ok(())
        }));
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
                core::time::Duration::from_secs(3),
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
        let pool = Arc::new(tokio::sync::Semaphore::new(1));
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
        let point = Entry::Point(Arc::new(move |_, output: &mut Vec<u8>, _| {
            output.extend_from_slice(payload.as_bytes());
            Ok(())
        }));
        let root = Arc::new(Budget::try_new(14 * small).unwrap());
        let held = root.charge(5 * small).unwrap();
        let mut calls = calls(jsonrpsee::RpcModule::new(()), vec![("point", point)], LARGE_MAXIMUM);
        calls.answers = Arc::clone(&root);
        let small_request = Request::admitted(
            LARGE_MAXIMUM,
            10 * small,
            calls.connection.clone(),
            &root,
            &calls.answer_slots,
        )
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

        tokio::time::advance(2 * concurrency::TARGET).await;
        assert!(waiting.as_mut().now_or_never().is_none());

        drop(held);
        let answer = waiting.await.unwrap();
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
        let pool = Arc::new(tokio::sync::Semaphore::new(2));
        let entered = Arc::new(tokio::sync::Barrier::new(3));
        let (open, gate) = tokio::sync::watch::channel(false);
        let payload = "a".repeat(2 * small);
        let producer = |entered: Arc<tokio::sync::Barrier>,
                        gate: tokio::sync::watch::Receiver<bool>,
                        payload: String| {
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
        let root = Arc::new(Budget::try_new(small + 3 * SMALL_MAXIMUM).unwrap());
        let mut calls = calls(module, Vec::new(), SMALL_MAXIMUM);
        calls.answers = Arc::clone(&root);
        calls.subscriptions = Some(Subscriptions::new(
            BoundedSubscriptions::new(1),
            Arc::new(sc_rpc_server::RandomStringIdProvider::new(16)),
            2,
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
            BoundedSubscriptions::new(2),
            Arc::new(sc_rpc_server::RandomStringIdProvider::new(16)),
            2,
        );
        let mut requests = Vec::new();
        let mut reservations = Vec::new();
        let mut sinks = Vec::new();
        for _ in 0..2 {
            let request = Request::admitted(
                SMALL_MAXIMUM,
                0,
                calls.connection.clone(),
                &calls.answers,
                &calls.answer_slots,
            )
            .await
            .unwrap();
            let reservation = request
                .response(&Id::Number(7))
                .unwrap()
                .subscription_reply(
                    &Id::Number(7),
                    size_of::<(Option<bytes::Bytes>, Serialization)>(),
                )
                .await
                .unwrap();
            sinks.push(subscriptions.sink(reservation.clone()));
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
        let large = subscriptions.completed(&reservations[0], large, SMALL_MAXIMUM);
        assert!(wakes.load(Ordering::SeqCst) > 0);
        assert!(subscriptions.poll_message(&mut context, SMALL_MAXIMUM).is_pending());
        let small = subscriptions.completed(&reservations[1], small, SMALL_MAXIMUM);
        let mut output = Vec::new();
        for expected in &expected {
            let Poll::Ready(Some(Ok(bytes))) =
                subscriptions.poll_message(&mut context, SMALL_MAXIMUM)
            else {
                panic!("the matching SDK response must release the queued acknowledgement")
            };
            assert_eq!(bytes.as_ref(), expected.as_bytes());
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
            BoundedSubscriptions::new(1),
            Arc::new(sc_rpc_server::RandomStringIdProvider::new(16)),
            1,
        );
        let request = Request::admitted(
            SMALL_MAXIMUM,
            0,
            calls.connection.clone(),
            &calls.answers,
            &calls.answer_slots,
        )
        .await
        .unwrap();
        let reservation = request
            .response(&Id::Number(7))
            .unwrap()
            .subscription_reply(&Id::Number(7), size_of::<(Option<bytes::Bytes>, Serialization)>())
            .await
            .unwrap();
        let _sink = subscriptions.sink(reservation.clone());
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
        let reply = subscriptions.completed(&reservation, oversized, SMALL_MAXIMUM);
        drop(reservation);
        drop(request);
        drop(reply);
        assert_eq!(calls.answers.remaining(), calls.answers.limit());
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
        eprintln!(
            "queued answer: charged {queued}; peak {peak} <= root {}; cancel={cancel}",
            root.limit()
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shared_answer_admission_completes_unfinished_answers() {
        let root = Arc::new(
            Budget::try_new(REQUESTS * crate::rpc::answer::SMALL_BYTES + 2 * MEDIUM_MAXIMUM)
                .unwrap(),
        );
        let slots = Arc::new(tokio::sync::Semaphore::new(REQUESTS));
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
            connection.answer_slots = Arc::clone(&slots);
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
                assert!(futures::Stream::poll_next(Pin::new(&mut waiting), context).is_pending());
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
        assert_eq!(slots.available_permits(), REQUESTS);
        eprintln!(
            "unfinished answers: {REQUESTS} completed; peak {} <= root {}",
            peak.load(Ordering::Relaxed),
            root.limit()
        );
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
            let mut input = Arc::new(root.charge(workspace).unwrap());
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
                core::time::Duration::from_secs(3),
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
            connection: concurrency::Connection::new(Arc::new(tokio::sync::Semaphore::new(1)), 1),
            answers: crate::rpc::server::answers().unwrap(),
            answer_slots: Arc::new(tokio::sync::Semaphore::new(8)),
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
        let peak = peak.unwrap();
        assert_eq!(charged, 0, "the SDK builds its string before return-time admission");
        let retained = calls.answers.limit() - calls.answers.remaining();
        assert!(retained >= bytes.len(), "SDK output is charged before copying or sending");
        eprintln!(
            "SDK serialization: W={MAX_RESPONSE_BYTES}, exceeded={exceeded}, longest_id={longest_id}, peak={peak}, returned={retained}"
        );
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

    #[derive(Clone)]
    struct Observed {
        answer: bytes::Bytes,
        response: Response,
        charged: Arc<AtomicUsize>,
    }

    impl serde::Serialize for Observed {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            let before = allocations::thread().unwrap();
            let result = crate::rpc::memo::serialize_hex(&self.answer, serializer);
            let allocated = allocations::thread().unwrap().since(before).bytes;
            if allocated >= (2 * VALUE_BYTES) as u64 {
                let budget = self.response.budget();
                let _ =
                    self.charged.fetch_min(budget.bytes() - budget.remaining(), Ordering::Relaxed);
            }
            result
        }
    }

    #[tokio::test]
    async fn serialized_answers_are_charged_through_the_output_queue() {
        let pool = Arc::new(tokio::sync::Semaphore::new(1));
        let memo = Arc::new(Memo::new(
            64 << 20,
            Arc::clone(&pool),
            Arc::new(tokio::sync::Semaphore::new(7)),
            shukuzo_store::SeedableRandomState::fixed(),
        ));
        let key = || Key {
            block: sp_core::H256::repeat_byte(1),
            method: "large".to_owned(),
            arguments: Vec::new(),
        };
        drop(memo.call(key(), None, |_| Ok(vec![7; VALUE_BYTES].into())).await.unwrap());
        assert!(memo.resident_bytes() >= VALUE_BYTES);
        assert!(memo.resident_bytes() <= crate::rpc::memo::CALL_MEMO_BYTES);
        let charged = Arc::new(AtomicUsize::new(usize::MAX));
        let observed = Arc::clone(&charged);
        let (sent, mut received) = mpsc::channel(1);
        let mut module = jsonrpsee::RpcModule::new(memo);
        let _ = module
            .register_async_method("large", move |_, memo, extensions| {
                let sent = sent.clone();
                let charged = Arc::clone(&observed);
                async move {
                    let response = extensions.get::<Response>().unwrap().clone();
                    sent.send(Arc::clone(response.budget())).await.unwrap();
                    let answer = memo
                        .call(key(), Some(crate::rpc::memo::Output::Json(&response)), |_| {
                            panic!("a kept answer executed")
                        })
                        .await
                        .map_err(RpcError::Call)?;
                    Ok::<_, RpcError>(Observed { answer, response, charged })
                }
            })
            .unwrap();
        let calls = Calls {
            methods: Arc::new(Methods::from(module)),
            entries: Arc::new(Vec::new()),
            extensions: RefCell::new(Extensions::new()),
            connection: concurrency::Connection::new(pool, 1),
            answers: crate::rpc::server::answers().unwrap(),
            answer_slots: Arc::new(tokio::sync::Semaphore::new(8)),
            pool_exempt: Arc::default(),
            id: ConnectionId(0),
            max_response: RESPONSE_BYTES,
            batch: RpcBatchRequestConfig::Unlimited,
            subscriptions: None,
            node: tokio::runtime::Handle::current(),
            metrics: None,
            transport: metrics::Transport::Http,
        };
        let expected = MethodResponse::response(
            Id::Number(1),
            ResponsePayload::success(sp_core::Bytes(vec![7; VALUE_BYTES])),
            RESPONSE_BYTES,
        );
        let reply = calls
            .answer(
                Shape::Single,
                br#"{"jsonrpc":"2.0","id":1,"method":"large","params":[]}"#,
                None,
                None,
            )
            .await
            .unwrap();
        let budget = received.recv().await.unwrap();
        let bytes = reply.into_bytes();
        assert_eq!(bytes.as_ref(), expected.as_result().as_bytes());
        let capacity = bytes.len();
        assert!(
            budget.bytes() - budget.remaining() >= capacity,
            "SDK output is charged before it reaches the output queue"
        );
        let mut output = Output::default();
        output.push(Chunk::Owned(bytes));
        let queued = budget.bytes() - budget.remaining();
        drop(output);
        assert_eq!(budget.remaining(), budget.bytes());
        let charged = charged.load(Ordering::Relaxed);
        assert_ne!(charged, usize::MAX, "serialization must allocate its output");
        assert_eq!(charged, 0, "the SDK's construction precedes return-time charging");
        assert!(
            queued >= capacity,
            "queued output retained {capacity} allocated bytes but charged {queued} bytes"
        );
    }

    #[test]
    fn block_hash_list_stops_at_the_response_limit() {
        let (_directory, store, local_client, _finalized) =
            crate::rpc::tests::runtime_client_at_fork();
        let remote = crate::rpc::tests::RemoteFixture::new(store, local_client);
        let chain = Arc::new(sc_rpc::chain::new_full(
            Arc::clone(&remote.client),
            Arc::new(sp_core::testing::TaskExecutor::new()),
        ));
        let entries = crate::rpc::point::entries(chain, Arc::clone(&remote.client));
        let Some((_, Entry::Point(point))) =
            entries.iter().find(|(name, _)| *name == "chain_getBlockHash")
        else {
            panic!("chain_getBlockHash is a point entry");
        };
        let mut params = String::from("[[");
        for index in 0..10_000_usize {
            if index > 0 {
                params.push(',');
            }
            params.push('0');
        }
        params.push_str("]]");
        let mut raw = Vec::new();
        point(Params::new(Some(&params)), &mut raw, 1024).unwrap();
        assert!(
            raw.capacity() < 2 * 1024 + 128,
            "response buffer grew to {} bytes before refusing",
            raw.capacity()
        );
        let (output, code) = written(1024, &Id::Number(1), Some(&params), point);
        assert_eq!(code, Some(error::OVERSIZED_RESPONSE_CODE));
        let value: serde_json::Value = serde_json::from_slice(&output).unwrap();
        assert_eq!(value["error"]["code"], error::OVERSIZED_RESPONSE_CODE);
        assert!(
            output.capacity() <= crate::rpc::answer::SMALL_BYTES,
            "oversized refusal retained {} bytes of buffer capacity",
            output.capacity()
        );
    }

    #[tokio::test]
    async fn oversized_block_hash_list_reaches_the_client_as_oversized() {
        let (_directory, store, local_client, _finalized) =
            crate::rpc::tests::runtime_client_at_fork();
        let remote = crate::rpc::tests::RemoteFixture::new(store, local_client);
        let chain = Arc::new(sc_rpc::chain::new_full(
            Arc::clone(&remote.client),
            Arc::new(sp_core::testing::TaskExecutor::new()),
        ));
        let entries = crate::rpc::point::entries(chain, Arc::clone(&remote.client));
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
        assert!(matches!(calls.inline(Shape::Single, request.as_bytes(), None), Inline::Deferred));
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
        let point = Entry::Point(Arc::new(move |_, output: &mut Vec<u8>, _| {
            output.reserve_exact(payload_len + 3);
            output.push(b'"');
            output.resize(output.len() + payload_len, b'x');
            output.push(b'"');
            Ok(())
        }));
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

        let Inline::Answered(Some(second)) = calls.inline(Shape::Single, request, None) else {
            panic!("the second point answer refuses busy when the account is full");
        };
        assert!(!second.is_success());
        assert_eq!(
            second.into_bytes().as_ref(),
            MethodResponse::error(Id::Number(1), ErrorObjectOwned::from(RpcError::Busy))
                .as_result()
                .as_bytes()
        );
        assert_eq!(
            root.limit() - root.remaining(),
            charged,
            "refusing the second point answer drops its allocation before returning"
        );

        drop(output);
        assert_eq!(root.remaining(), root.limit());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_batch_of_point_and_sync_calls_yields_between_elements() {
        let mut module = jsonrpsee::RpcModule::new(());
        let _ = module.register_method("sync", |_, _, _| "s").unwrap();
        let point = Entry::Point(Arc::new(|_, output: &mut Vec<u8>, _| {
            output.extend_from_slice(br#""p""#);
            Ok(())
        }));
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
}
