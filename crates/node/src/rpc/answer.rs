use crate::rpc::RpcError;
use crate::rpc::concurrency::{Admission, Connection, Permits, TARGET};
use core::hash::BuildHasherDefault;
use core::task::{Context, Poll, Waker};
use futures::future::BoxFuture;
use jsonrpsee::core::server::{self, MethodCallback, MethodResponse, Methods};
use jsonrpsee::types::{ErrorObjectOwned, Id, Params, ResponsePayload};
use jsonrpsee::{Extensions, RpcModule};
use parking_lot::Mutex;
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_store::StoreError;
use std::borrow::Cow;
use std::collections::HashMap;
use std::hash::DefaultHasher;
use std::io::{self, Write as _};
use std::sync::Arc;

/// The data shared by the oversized-response error and its reservation calculation.
pub(crate) const EXCEEDED_DATA_PREFIX: &str = "Exceeded max limit of ";

/// A response builder borrows the request ID, including when the SDK clones its view.
pub(crate) fn borrowed_id<'request>(id: &'request Id<'_>) -> Id<'request> {
    match id {
        Id::Null => Id::Null,
        Id::Number(number) => Id::Number(*number),
        Id::Str(text) => Id::Str(Cow::Borrowed(text)),
    }
}

/// Field order releases decoded ID bytes before their input receipt.
struct NativeId {
    value: Id<'static>,
    _input: Option<Arc<Charge>>,
}

impl NativeId {
    const fn metadata() -> usize {
        size_of::<(Self, Allocation)>() + 2 * size_of::<usize>()
    }
}

type Producer = dyn Fn(Params<'_>, &Extensions, &mut Writer<&[Extensions]>) -> Result<(), RpcError>
    + Send
    + Sync;
type Callback = dyn Fn(
        Id<'static>,
        Params<'static>,
        Response,
        Extensions,
    ) -> BoxFuture<'static, Result<Answer, RpcError>>
    + Send
    + Sync;

pub(crate) struct Blocking {
    pub name: &'static str,
    pub producer: Arc<Producer>,
}

#[derive(Clone)]
pub(crate) struct Registration {
    pub sdk: MethodCallback,
    pub method: RegisteredMethod,
}

#[derive(Clone)]
pub(crate) struct RegisteredMethod {
    pub callback: Option<Arc<Callback>>,
    pub admission: Admission,
}

/// Metadata for SDK method names that need native dispatch or memo admission.
pub(crate) type RegisteredMethods =
    HashMap<&'static str, RegisteredMethod, BuildHasherDefault<DefaultHasher>>;

#[derive(Clone, Default)]
pub(crate) struct Registrations(pub Vec<Registration>);

impl Registrations {
    pub(crate) fn by_name(&self, methods: &Methods) -> RegisteredMethods {
        let mut registered =
            RegisteredMethods::with_capacity_and_hasher(self.0.len(), BuildHasherDefault::new());
        for name in methods.method_names() {
            let callback = methods.method(name).expect("the table lists its own methods");
            let handler = crate::rpc::handler(callback);
            if let Some(entry) =
                self.0.iter().find(|entry| crate::rpc::handler(&entry.sdk) == handler)
            {
                let _ = registered.insert(name, entry.method.clone());
            }
        }
        registered
    }
}

pub(crate) fn memo(mut module: RpcModule<()>, names: &[&str]) -> RpcModule<()> {
    for name in names {
        let sdk = module
            .method(name)
            .expect("every memo name is a declared method of the module")
            .clone();
        let registrations = module.extensions_mut().get_or_insert_default::<Registrations>();
        let handler = crate::rpc::handler(&sdk);
        match registrations.0.iter_mut().find(|entry| crate::rpc::handler(&entry.sdk) == handler) {
            Some(entry) => entry.method.admission = Admission::Memo,
            None => registrations.0.push(Registration {
                sdk,
                method: RegisteredMethod { callback: None, admission: Admission::Memo },
            }),
        }
    }
    module
}

impl TryFrom<Blocking> for RpcModule<()> {
    type Error = jsonrpsee::core::RegisterMethodError;

    fn try_from(blocking: Blocking) -> Result<Self, Self::Error> {
        let producer = blocking.producer;
        let callback: Arc<Callback> = Arc::new(move |id, params, response, extensions| {
            let producer = Arc::clone(&producer);
            let id = NativeId { value: id, _input: extensions.get::<Arc<Charge>>().cloned() };
            // reason: the future is built in its allocation, not copied into it.
            Box::into_pin(Box::write(
                Box::new_uninit(),
                run_native(producer, id, params, response, extensions),
            ))
        });
        let sdk = adapter(Arc::clone(&callback));
        let mut module = Self::new(());
        let _ = module.verify_and_insert(blocking.name, sdk.clone())?;
        let _ = module.extensions_mut().insert(Registrations(vec![Registration {
            sdk,
            method: RegisteredMethod { callback: Some(callback), admission: Admission::Pool },
        }]));
        Ok(module)
    }
}

async fn run_native(
    producer: Arc<Producer>,
    id: NativeId,
    params: Params<'static>,
    response: Response,
    extensions: Extensions,
) -> Result<Answer, RpcError> {
    let bytes = NativeId::metadata();
    if let Err(error) =
        response.budget.admit_with(bytes, || extensions.get::<Permits>().is_some()).await
    {
        drop(extensions);
        if error.kind() == io::ErrorKind::TimedOut {
            let refusal = Box::write(
                Box::new_uninit(),
                Request::write_error(
                    &response.budget,
                    borrowed_id(&id.value),
                    ErrorObjectOwned::from(RpcError::Busy),
                ),
            );
            return Box::into_pin(refusal).await;
        }
        return Err(RpcError::Busy);
    }
    let Ok(charge) = response.budget.charge(bytes) else { return Err(RpcError::Busy) };
    let failed_id = Arc::new((id, charge));
    let blocking_id = Arc::clone(&failed_id);
    let failed_response = response.clone();
    let joined = tokio::task::spawn_blocking(move || {
        render_blocking(&response, &blocking_id.0, producer.as_ref(), params, &extensions)
    })
    .await;
    let join_error = match joined {
        Ok(Err(RpcError::AnswerTimeout)) => {
            let refusal = Box::write(
                Box::new_uninit(),
                Request::write_error(
                    &failed_response.budget,
                    borrowed_id(&failed_id.0.value),
                    ErrorObjectOwned::from(RpcError::Busy),
                ),
            );
            return Box::into_pin(refusal).await;
        }
        Ok(answer) => return answer,
        Err(join_error) => join_error,
    };
    let (error, size) = limited_error(
        &failed_response,
        &failed_id.0.value,
        ErrorObjectOwned::from(RpcError::Task(join_error)),
    );
    let admitted = failed_response.budget.admit(2 * size + Writer::metadata()).await;
    let Ok(()) = admitted else { return Err(RpcError::Busy) };
    failure(&failed_response, &failed_id.0.value, error, &[])
}

fn adapter(native: Arc<Callback>) -> MethodCallback {
    MethodCallback::Async(Arc::new(move |id, params, _, maximum, extensions| {
        let native = Arc::clone(&native);
        let call = Box::write(Box::new_uninit(), async move {
            let response = match extensions.get::<Response>() {
                Some(response) => Ok(response.clone()),
                None => Request::new(
                    maximum,
                    length(&id).expect("a request id always serializes to JSON"),
                    Connection::new(Arc::new(tokio::sync::Semaphore::new(1)), 1),
                )
                .response(&id),
            };
            let response = match response {
                Ok(response) => response,
                Err(error) => {
                    return MethodResponse::error(id, ErrorObjectOwned::from(error))
                        .with_extensions(extensions);
                }
            };
            let answer =
                native(id.clone().into_owned(), params.into_owned(), response, extensions.clone())
                    .await;
            match answer {
                Ok(answer) => answer.sdk(id, maximum).with_extensions(extensions),
                Err(error) => MethodResponse::error(id, ErrorObjectOwned::from(error))
                    .with_extensions(extensions),
            }
        });
        Box::into_pin(call)
    }))
}

pub(crate) struct Answer {
    bytes: bytes::Bytes,
    error: Option<i32>,
    notify: Option<server::MethodResponseNotifyTx>,
}

impl Answer {
    pub(crate) fn into_bytes(self) -> bytes::Bytes {
        self.bytes
    }

    pub(crate) fn into_parts(self) -> (bytes::Bytes, Option<server::MethodResponseNotifyTx>) {
        (self.bytes, self.notify)
    }

    pub(crate) fn is_success(&self) -> bool {
        self.error.is_none()
    }

    fn sdk(&self, id: Id<'_>, maximum: usize) -> MethodResponse {
        #[derive(serde::Deserialize)]
        struct Success<'answer> {
            #[serde(borrow)]
            result: &'answer serde_json::value::RawValue,
        }
        #[derive(serde::Deserialize)]
        struct Failure {
            error: ErrorObjectOwned,
        }
        match self.error {
            None => {
                let encoded: Success<'_> = serde_json::from_slice(&self.bytes)
                    .expect("a success answer holds a rendered result object");
                MethodResponse::response(
                    id,
                    server::ResponsePayload::success(encoded.result),
                    maximum,
                )
            }
            Some(_) => {
                let encoded: Failure = serde_json::from_slice(&self.bytes)
                    .expect("an error answer holds a rendered error object");
                let payload = server::ResponsePayload::<()>::error(encoded.error);
                MethodResponse::response(id, payload, maximum)
            }
        }
    }
}

fn render_blocking(
    response: &Response,
    id: &NativeId,
    producer: &Producer,
    params: Params<'_>,
    extensions: &Extensions,
) -> Result<Answer, RpcError> {
    render(response, &id.value, core::slice::from_ref(extensions), |writer| {
        producer(params, extensions, writer)
    })
}

fn render(
    response: &Response,
    id: &Id<'_>,
    work: &[Extensions],
    write: impl FnOnce(&mut Writer<&[Extensions]>) -> Result<(), RpcError>,
) -> Result<Answer, RpcError> {
    let written = (|| {
        let mut writer = Writer::start(response, id, work)?;
        write(&mut writer)?;
        writer.append(b"}")?;
        Ok(writer)
    })();
    match written {
        Ok(writer) => Ok(Answer { bytes: writer.into_bytes(), error: None, notify: None }),
        Err(RpcError::AnswerTimeout) => Err(RpcError::AnswerTimeout),
        Err(error) => failure(response, id, ErrorObjectOwned::from(error), work),
    }
}

fn failure(
    response: &Response,
    id: &Id<'_>,
    error: ErrorObjectOwned,
    work: &[Extensions],
) -> Result<Answer, RpcError> {
    if response.budget.credit.lock().finished {
        return Ok(Answer { bytes: bytes::Bytes::new(), error: Some(error.code()), notify: None });
    }
    let (error, maximum) = limited_error(response, id, error);
    let payload = jsonrpsee::types::Response::new(
        ResponsePayload::<()>::error_borrowed(error.borrow()),
        borrowed_id(id),
    );
    let written = (|| {
        let mut writer = Writer::new(&response.budget, maximum, work)?;
        writer.value(&payload)?;
        Ok::<_, RpcError>(writer)
    })();
    match written {
        Ok(writer) => {
            Ok(Answer { bytes: writer.into_bytes(), error: Some(error.code()), notify: None })
        }
        Err(RpcError::AnswerTimeout) => Err(RpcError::AnswerTimeout),
        Err(_) => Err(RpcError::Busy),
    }
}

fn limited_error(
    response: &Response,
    id: &Id<'_>,
    error: ErrorObjectOwned,
) -> (ErrorObjectOwned, usize) {
    let measured = size(&error, id);
    if measured > response.maximum {
        let refusal = ErrorObjectOwned::from(RpcError::Exceeded { maximum: response.maximum });
        let refusal_size = size(&refusal, id);
        (refusal, refusal_size)
    } else {
        (error, measured)
    }
}

fn size(error: &ErrorObjectOwned, id: &Id<'_>) -> usize {
    length(&jsonrpsee::types::Response::new(
        ResponsePayload::<()>::error_borrowed(error.borrow()),
        Id::Null,
    ))
    .expect("an error object always serializes to JSON")
        - b"null".len()
        + length(id).expect("a request id always serializes to JSON")
}

// reason: subscription acceptance clones and sends inside the SDK callback. Its reservation
// covers the SDK's measured serialization workspace as well as the channel's retained copy.
const SDK: usize = 6;
pub(crate) const PREFIX: &str = r#"{"jsonrpc":"2.0","id":"#;
/// A success answer's bytes besides its id and result.
const ENVELOPE: usize = r#"{"jsonrpc":"2.0","result":,"id":}"#.len();

/// Includes construction bookkeeping and at least 512 bytes of native answer storage.
pub(crate) const SMALL_BYTES: usize = 1024;
const _: () = assert!(
    Account::metadata() + Writer::metadata() + NativeId::metadata() <= SMALL_BYTES / 2,
    "the initial answer credit includes 512 serialized bytes"
);

pub(crate) struct Account {
    root: Option<Arc<Budget>>,
    allowance: usize,
    credit: Mutex<Credit>,
    complete: tokio::sync::OnceCell<()>,
    cancelled: tokio::sync::Notify,
}

struct Credit {
    small: Charge,
    completion: Charge,
    used: usize,
    finished: bool,
    returned: bool,
}

impl Account {
    const fn metadata() -> usize {
        size_of::<Self>() + 2 * size_of::<usize>()
    }

    async fn completion(&self) -> io::Result<()> {
        let Some(root) = &self.root else { return Ok(()) };
        let _ = self
            .complete
            .get_or_try_init(async || {
                // reason: the initial credit admitted this plain root. Only a full root
                // needs a release listener and cancellation registration.
                {
                    let mut credit = self.credit.lock();
                    if credit.finished {
                        return Err(io::Error::other("answer cancelled"));
                    }
                    if let Ok(held) = root.charge(self.allowance) {
                        credit.completion = held;
                        return Ok(());
                    }
                }
                let cancelled = self.cancelled.notified();
                tokio::pin!(cancelled);
                let _ = cancelled.as_mut().enable();
                if self.credit.lock().finished {
                    return Err(io::Error::other("answer cancelled"));
                }
                let held = tokio::select! {
                    biased;
                    () = &mut cancelled => return Err(io::Error::other("answer cancelled")),
                    held = root.charge_wait(self.allowance) => held.map_err(StoreError::from).map_err(io::Error::other)?,
                };
                let mut credit = self.credit.lock();
                if credit.finished {
                    return Err(io::Error::other("answer cancelled"));
                }
                credit.completion = held;
                Ok(())
            })
            .await?;
        Ok(())
    }

    fn admit(&self, bytes: usize) -> impl Future<Output = io::Result<()>> {
        self.admit_with(bytes, || false)
    }

    async fn admit_with(
        &self,
        bytes: usize,
        holds_permits: impl FnOnce() -> bool,
    ) -> io::Result<()> {
        {
            let credit = self.credit.lock();
            let sum =
                credit.used.checked_add(bytes).and_then(|sum| sum.checked_add(Self::metadata()));
            let Some(required) = sum else { return Err(io::Error::other("answer size overflow")) };
            if required > SMALL_BYTES.saturating_add(self.allowance) {
                return Err(io::Error::other("answer workspace exceeds its allowance"));
            }
            if required <= SMALL_BYTES {
                return Ok(());
            }
            // A returned SDK string cannot wait while retaining bytes needed by another
            // construction. Native growth beside it either fits now or discards the answer.
            if credit.returned && credit.used + Self::metadata() > SMALL_BYTES {
                drop(credit);
                return self.grow_returned(bytes);
            }
            if credit.completion.bytes() != 0 {
                return Ok(());
            }
        }
        {
            let mut context = Context::from_waker(Waker::noop());
            let mut grant = core::pin::pin!(self.completion());
            if let Poll::Ready(result) = grant.as_mut().poll(&mut context) {
                return result;
            }
            // reason: OnceCell can yield before checking the root. One more poll
            // distinguishes a spent scheduling budget from a wait for workspace.
            if !tokio::task::coop::has_budget_remaining()
                && let Poll::Ready(result) =
                    core::pin::pin!(tokio::task::coop::unconstrained(grant)).poll(&mut context)
            {
                return result;
            }
        }
        // reason: the waiting state belongs only to a call that needs it. The root
        // checks for space again when registering, including releases between polls.
        let waiting = Box::write(Box::new_uninit(), async {
            if !holds_permits() {
                return self.completion().await;
            }
            tokio::task::coop::unconstrained(async {
                tokio::select! {
                    biased;
                    () = tokio::time::sleep(TARGET) => Err(io::Error::from(io::ErrorKind::TimedOut)),
                    admitted = self.completion() => admitted,
                }
            })
            .await
        });
        Box::into_pin(waiting).await
    }

    fn grow_returned(&self, bytes: usize) -> io::Result<()> {
        let mut credit = self.credit.lock();
        if credit.finished && self.root.is_some() {
            return Err(io::Error::other("answer cancelled"));
        }
        let sum = credit.used.checked_add(bytes).and_then(|sum| sum.checked_add(Self::metadata()));
        let Some(required) = sum else { return Err(io::Error::other("answer size overflow")) };
        if required > SMALL_BYTES.saturating_add(self.allowance) {
            return Err(io::Error::other("answer workspace exceeds its allowance"));
        }
        if self.root.is_some() {
            let extra = required.saturating_sub(credit.small.bytes() + credit.completion.bytes());
            credit.small.grow(extra).map_err(StoreError::from).map_err(io::Error::other)?;
        }
        Ok(())
    }

    fn returned(self: &Arc<Self>, bytes: usize) -> io::Result<Allocation> {
        self.grow_returned(bytes)?;
        let charge = self.charge(bytes)?;
        self.credit.lock().returned = true;
        Ok(charge)
    }

    fn charge(self: &Arc<Self>, bytes: usize) -> io::Result<Allocation> {
        let mut credit = self.credit.lock();
        if credit.finished && self.root.is_some() {
            return Err(io::Error::other("answer cancelled"));
        }
        let available = if self.root.is_some() {
            credit.small.bytes() + credit.completion.bytes()
        } else {
            SMALL_BYTES.saturating_add(self.allowance)
        };
        if credit.used + bytes + Self::metadata() > available {
            return Err(io::Error::other("answer allocation has no completion credit"));
        }
        credit.used += bytes;
        Ok(Allocation { account: Arc::clone(self), bytes })
    }

    fn release(&self, bytes: usize) {
        let mut credit = self.credit.lock();
        credit.used -= bytes;
        if credit.finished {
            Self::trim(&mut credit);
        } else if credit.returned {
            let unused = (credit.small.bytes() + credit.completion.bytes())
                .saturating_sub(credit.used + Self::metadata());
            let grown = unused.min(credit.small.bytes().saturating_sub(SMALL_BYTES));
            credit.small.shrink(grown);
        }
    }

    fn trim(credit: &mut Credit) {
        let retained = credit.used + Self::metadata();
        let unused = (credit.small.bytes() + credit.completion.bytes())
            .checked_sub(retained)
            .expect("owned answer allocations fit their credit");
        let completion = unused.min(credit.completion.bytes());
        credit.completion.shrink(completion);
        credit.small.shrink(unused - completion);
    }

    fn finish(&self) {
        let mut credit = self.credit.lock();
        credit.finished = true;
        Self::trim(&mut credit);
        drop(credit);
        self.cancelled.notify_waiters();
    }
}

#[clippy::has_significant_drop]
struct Allocation {
    account: Arc<Account>,
    bytes: usize,
}

impl Allocation {
    fn grow(&mut self, bytes: usize) -> io::Result<()> {
        let mut added = self.account.charge(bytes)?;
        self.bytes += core::mem::take(&mut added.bytes);
        Ok(())
    }

    fn shrink(&mut self, bytes: usize) {
        self.bytes -= bytes;
        self.account.release(bytes);
    }

    fn bytes(&self) -> usize {
        self.bytes
    }
}

impl Drop for Allocation {
    fn drop(&mut self) {
        self.account.release(self.bytes);
    }
}

/// Who writes the bytes of an answer.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Rendering {
    /// The SDK serializes the response.
    Sdk,
    /// A native producer writes the response.
    Native,
}

#[clippy::has_significant_drop]
pub(crate) struct Request {
    maximum: usize,
    budget: Arc<Account>,
    connection: Connection,
    _slot: Option<tokio::sync::OwnedSemaphorePermit>,
}

impl Drop for Request {
    fn drop(&mut self) {
        if self.budget.root.is_some() {
            self.budget.finish();
        }
    }
}

impl Request {
    pub(crate) fn allowance(maximum: usize, body: usize, rendering: Rendering) -> usize {
        let memory = maximum.max(body.saturating_add(exceeded_response_length(maximum)));
        // reason: native growth admits both the old allocation and its replacement;
        // an SDK batch can also hold its joining buffer beside the callback's workspace.
        memory.saturating_mul(match rendering {
            Rendering::Native => 2,
            Rendering::Sdk => SDK + 3,
        })
    }

    // reason: in-process SDK adapters do not admit remote input or acquire serving resources.
    fn new(maximum: usize, body: usize, connection: Connection) -> Self {
        Self::with_credit(maximum, body, connection, Charge::default(), None, Rendering::Sdk)
    }

    fn with_credit(
        maximum: usize,
        body: usize,
        connection: Connection,
        small: Charge,
        slot: Option<tokio::sync::OwnedSemaphorePermit>,
        rendering: Rendering,
    ) -> Self {
        let root = small.budget().map(Arc::clone);
        Self {
            maximum,
            budget: Arc::new(Account {
                root,
                allowance: Self::allowance(maximum, body, rendering),
                credit: Mutex::new(Credit {
                    small,
                    completion: Charge::default(),
                    used: 0,
                    finished: false,
                    returned: false,
                }),
                complete: tokio::sync::OnceCell::new(),
                cancelled: tokio::sync::Notify::new(),
            }),
            connection,
            _slot: slot,
        }
    }

    pub(crate) async fn admitted(
        maximum: usize,
        body: usize,
        connection: Connection,
        root: &Arc<Budget>,
        slots: &Arc<tokio::sync::Semaphore>,
        rendering: Rendering,
    ) -> Result<Self, RpcError> {
        let slot = Arc::clone(slots).acquire_owned().await.expect("answer admission stays open");
        let small = root.charge_wait(SMALL_BYTES).await?;
        Ok(Self::with_credit(maximum, body, connection, small, Some(slot), rendering))
    }

    pub(crate) fn response(&self, id: &Id<'_>) -> Result<Response, RpcError> {
        let envelope = ENVELOPE + length(id)?;
        Ok(Response {
            maximum: self.maximum,
            envelope,
            budget: Arc::clone(&self.budget),
            connection: self.connection.clone(),
        })
    }

    pub(crate) async fn writer(&self) -> Result<Writer<[Extensions; 0]>, RpcError> {
        let Ok(()) = self.budget.admit(Writer::metadata()).await else {
            return Err(RpcError::Exceeded { maximum: self.maximum });
        };
        Writer::new(&self.budget, self.maximum, [])
    }

    /// Protocol errors preserve the SDK's envelope, even above the success-response limit.
    pub(crate) fn error(
        &self,
        id: Id<'_>,
        error: impl Into<ErrorObjectOwned>,
    ) -> impl Future<Output = Result<Answer, RpcError>> {
        Self::write_error(&self.budget, id, error)
    }

    async fn write_error(
        budget: &Arc<Account>,
        id: Id<'_>,
        error: impl Into<ErrorObjectOwned>,
    ) -> Result<Answer, RpcError> {
        #[expect(
            clippy::disallowed_methods,
            reason = "callers pass both `ErrorObjectOwned` and `RpcError`, so the target is only named by the bound"
        )]
        let error = error.into();
        let code = error.code();
        let payload = jsonrpsee::types::Response::new(ResponsePayload::<()>::error(error), id);
        let length = length(&payload).expect("a protocol error serializes");
        // reason: the request allowance includes its input id and protocol refusal; one exact
        // reservation covers the complete serialized error before allocation.
        let Ok(()) = budget.admit(length + Writer::metadata()).await else {
            return Err(RpcError::Busy);
        };
        let mut writer = Writer::new(budget, length, [])?;
        let Ok(()) = writer.reserve(length) else { return Err(RpcError::Busy) };
        writer.value(&payload)?;
        Ok(Answer { bytes: writer.into_bytes(), error: Some(code), notify: None })
    }

    pub(crate) async fn refusal(&self, id: &Id<'_>) -> Result<(), RpcError> {
        let length = exceeded_response_length(self.maximum) - b"null".len() + length(id)?;
        let Ok(()) = self.budget.admit(length + Writer::metadata()).await else {
            return Err(RpcError::Busy);
        };
        Ok(())
    }

    pub(crate) fn returned(&self, answer: MethodResponse) -> Result<Answer, RpcError> {
        let error = answer.as_error_code();
        let (text, notify) = answer.into_parts();
        let Ok(charge) = self.budget.returned(text.capacity() + Writer::metadata()) else {
            drop(text);
            if let Some(notify) = notify {
                notify.notify(false);
            }
            return Err(RpcError::Busy);
        };
        let maximum = self.maximum.max(text.len());
        Ok(Answer {
            bytes: Writer {
                bytes: text.into_bytes(),
                charge: Arc::new(Mutex::new(charge)),
                maximum,
                work: [],
            }
            .into_bytes(),
            error,
            notify,
        })
    }
}

/// The encoded oversized-response error with a null ID, used to reserve its exact bytes.
fn exceeded_response_length(maximum: usize) -> usize {
    const FIXED: usize = br#"{"jsonrpc":"2.0","id":null,"error":{"code":,"message":"","data":""}}"#
        .len()
        + jsonrpsee::types::error::OVERSIZED_RESPONSE_MSG.len()
        + EXCEEDED_DATA_PREFIX.len();
    let code = jsonrpsee::types::error::OVERSIZED_RESPONSE_CODE;
    let digits = code.unsigned_abs().checked_ilog10().unwrap_or(0)
        + maximum.checked_ilog10().unwrap_or(0)
        + 2;
    FIXED
        + usize::from(code.is_negative())
        + usize::try_from(digits).expect("a response digit count fits usize")
}

/// One call's response allowance, including its serialized envelope and request-owned bytes.
#[derive(Clone)]
pub(crate) struct Response {
    maximum: usize,
    envelope: usize,
    budget: Arc<Account>,
    connection: Connection,
}

/// A response's size limit without its request's memory or serving account.
#[derive(Clone, Copy)]
pub(crate) struct ResponseLimit {
    maximum: usize,
    envelope: usize,
}

impl ResponseLimit {
    pub(crate) const fn new(maximum: usize, envelope: usize) -> Self {
        Self { maximum, envelope }
    }

    pub(crate) const fn maximum(self) -> usize {
        self.maximum
    }

    pub(crate) fn fits(self, bytes: usize) -> bool {
        bytes.checked_add(self.envelope).is_some_and(|total| total <= self.maximum)
    }
}

impl Response {
    pub(crate) const fn limit(&self) -> ResponseLimit {
        ResponseLimit::new(self.maximum, self.envelope)
    }

    pub(crate) fn nested(&self, bytes: usize) -> Self {
        Self {
            maximum: self.maximum,
            envelope: self.envelope.saturating_add(bytes),
            budget: Arc::clone(&self.budget),
            connection: self.connection.clone(),
        }
    }

    /// Whether a result of `bytes` fits the response limit beside the answer's envelope.
    pub(crate) fn fits(&self, bytes: usize) -> bool {
        self.limit().fits(bytes)
    }

    pub(crate) const fn maximum(&self) -> usize {
        self.maximum
    }

    pub(crate) async fn acquire(&self) -> Result<Permits, RpcError> {
        self.connection.acquire().await
    }

    pub(crate) async fn sdk(
        &self,
        id: &Id<'_>,
        work: Option<&Permits>,
    ) -> Result<Serialization, RpcError> {
        let refusal_bytes = length(&jsonrpsee::types::Response::new(
            ResponsePayload::<()>::error(RpcError::Exceeded { maximum: self.maximum }),
            Id::Null,
        ))? - b"null".len()
            + length(id)?;
        let product = self.maximum.max(refusal_bytes).checked_mul(SDK);
        let Some(bytes) = product else { return Err(RpcError::Exceeded { maximum: self.maximum }) };
        self.budget
            .admit_with(bytes, || work.is_some())
            .await
            .map_err(|error| workspace_error(error.kind(), self.maximum))?;
        let Ok(charge) = self.budget.charge(bytes) else {
            return Err(RpcError::Exceeded { maximum: self.maximum });
        };
        Ok(Serialization { charge: Arc::new(Mutex::new(charge)), maximum: self.maximum })
    }
}

#[derive(Clone)]
pub(crate) struct Serialization {
    charge: Arc<Mutex<Allocation>>,
    maximum: usize,
}

impl Serialization {
    pub(crate) fn same(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.charge, &other.charge)
    }

    pub(crate) fn queued(&self, bytes: usize, context: usize) -> Self {
        let bytes = bytes + context + Writer::metadata();
        let charge = {
            let mut workspace = self.charge.lock();
            workspace.bytes -= bytes;
            Allocation { account: Arc::clone(&workspace.account), bytes }
        };
        Self { charge: Arc::new(Mutex::new(charge)), maximum: self.maximum }
    }
}

pub(crate) fn encoded(bytes: Vec<u8>, reservation: Option<Serialization>) -> bytes::Bytes {
    match reservation {
        Some(reservation) => {
            let maximum = reservation.maximum.max(bytes.len());
            let retained = reservation.queued(bytes.capacity(), 0);
            let mut workspace = reservation.charge.lock();
            let unused = workspace.bytes();
            workspace.shrink(unused);
            drop(workspace);
            Writer { bytes, charge: retained.charge, maximum, work: [] }.into_bytes()
        }
        None => bytes::Bytes::from(bytes),
    }
}

fn workspace_error(kind: io::ErrorKind, maximum: usize) -> RpcError {
    if kind == io::ErrorKind::TimedOut {
        RpcError::AnswerTimeout
    } else {
        RpcError::Exceeded { maximum }
    }
}

pub(crate) struct Writer<W> {
    bytes: Vec<u8>,
    charge: Arc<Mutex<Allocation>>,
    maximum: usize,
    work: W,
}

impl<W: AsRef<[Extensions]>> Writer<W> {
    fn new(budget: &Arc<Account>, maximum: usize, work: W) -> Result<Self, RpcError> {
        let Ok(charge) = budget.charge(Writer::metadata()) else {
            return Err(RpcError::Exceeded { maximum });
        };
        Ok(Self { bytes: Vec::new(), charge: Arc::new(Mutex::new(charge)), maximum, work })
    }

    pub(crate) fn value(&mut self, value: &impl serde::Serialize) -> Result<(), RpcError> {
        match serde_json::to_writer(&mut *self, value) {
            Ok(()) => Ok(()),
            Err(error) if let Some(kind) = error.io_error_kind() => {
                Err(workspace_error(kind, self.maximum))
            }
            Err(error) => Err(RpcError::Encode(error)),
        }
    }

    pub(crate) fn append(&mut self, bytes: &[u8]) -> Result<(), RpcError> {
        self.write_all(bytes).map_err(|error| workspace_error(error.kind(), self.maximum))
    }

    pub(crate) fn bytes(&mut self, value: &[u8]) -> Result<(), RpcError> {
        let sum = value.len().checked_mul(2).and_then(|bytes| bytes.checked_add(4));
        let Some(length) = sum else { return Err(RpcError::Exceeded { maximum: self.maximum }) };
        self.reserve(length).map_err(|error| workspace_error(error.kind(), self.maximum))?;
        self.bytes.extend_from_slice(b"\"0x");
        hex(&mut self.bytes, value);
        self.bytes.push(b'"');
        Ok(())
    }

    pub(crate) fn replace_last(&mut self, byte: u8) {
        let last = self.bytes.last_mut().expect("every batch answer is followed by a separator");
        *last = byte;
    }

    pub(crate) async fn append_wait(&mut self, bytes: &[u8]) -> io::Result<()> {
        if let Some(capacity) = self.capacity(bytes.len())? {
            let account = Arc::clone(&self.charge.lock().account);
            account.admit(capacity).await?;
            self.grow(capacity)?;
        }
        self.bytes.extend_from_slice(bytes);
        Ok(())
    }

    fn capacity(&self, additional: usize) -> io::Result<Option<usize>> {
        let sum = self.bytes.len().checked_add(additional).filter(|length| *length <= self.maximum);
        let Some(length) = sum else { return Err(io::Error::other("response exceeds max limit")) };
        if length <= self.bytes.capacity() {
            return Ok(None);
        }
        let capacity = self
            .bytes
            .capacity()
            .max(SMALL_BYTES / 4)
            .saturating_mul(2)
            .max(length)
            .min(self.maximum);
        Ok(Some(capacity))
    }

    fn reserve(&mut self, additional: usize) -> io::Result<()> {
        let Some(capacity) = self.capacity(additional)? else { return Ok(()) };
        self.grow_blocking(capacity)
    }

    // reason: most native writes fit the existing capacity and skip the blocking executor.
    #[cold]
    // reason: inlining reserved the executor's 776-byte frame on every write to a native answer.
    #[inline(never)]
    fn grow_blocking(&mut self, capacity: usize) -> io::Result<()> {
        let account = Arc::clone(&self.charge.lock().account);
        match self.work.as_ref().first() {
            Some(extensions) => futures::executor::block_on(
                account.admit_with(capacity, || extensions.get::<Permits>().is_some()),
            ),
            None => futures::executor::block_on(account.admit(capacity)),
        }?;
        self.grow(capacity)
    }

    fn grow(&mut self, capacity: usize) -> io::Result<()> {
        let mut charge = self.charge.lock();
        charge.grow(capacity)?;
        if let Err(error) = self.bytes.try_reserve_exact(capacity - self.bytes.len()) {
            charge.shrink(capacity);
            return Err(io::Error::other(error));
        }
        let released = charge.bytes() - capacity - Writer::metadata();
        charge.shrink(released);
        Ok(())
    }

    fn start(response: &Response, id: &Id<'_>, work: W) -> Result<Self, RpcError> {
        let mut writer = Self::new(&response.budget, response.maximum, work)?;
        writer.append(PREFIX.as_bytes())?;
        writer.value(id)?;
        writer.append(b",\"result\":")?;
        Ok(writer)
    }

    pub(crate) fn into_bytes(self) -> bytes::Bytes {
        bytes::Bytes::from_owner(Writer {
            bytes: self.bytes,
            charge: self.charge,
            maximum: self.maximum,
            work: [],
        })
    }
}

impl Writer<[Extensions; 0]> {
    const fn metadata() -> usize {
        // reason: bytes::Bytes::from_owner adds one reference count; Arc adds two.
        size_of::<Self>() + size_of::<Mutex<Allocation>>() + 3 * size_of::<usize>()
    }
}

impl TryFrom<(Response, Id<'_>)> for Writer<[Extensions; 0]> {
    type Error = RpcError;

    fn try_from(parts: (Response, Id<'_>)) -> Result<Self, Self::Error> {
        let (response, id) = parts;
        Self::start(&response, &id, [])
    }
}

// claim(banned-trait-impl): `bytes::Bytes::from_owner` takes the writer as its owner and requires `AsRef<[u8]>`.
impl AsRef<[u8]> for Writer<[Extensions; 0]> {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl<W: AsRef<[Extensions]>> io::Write for Writer<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.write_all(buf)?;
        Ok(buf.len())
    }

    fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        self.reserve(buf.len())?;
        self.bytes.extend_from_slice(buf);
        Ok(())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Appends `value` to `out` as lowercase hex, two digits per byte.
pub(crate) fn hex(out: &mut Vec<u8>, value: &[u8]) {
    let start = out.len();
    out.resize(start + 2 * value.len(), 0);
    let (_, digits) =
        out.split_at_mut_checked(start).expect("start is the length before the resize");
    hex::encode_to_slice(value, digits).expect("two hex digits per byte");
}

pub(crate) fn length(value: &impl serde::Serialize) -> Result<usize, RpcError> {
    let mut length = Length(0);
    serde_json::to_writer(&mut length, value).map_err(RpcError::Measure)?;
    Ok(length.0)
}

struct Length(usize);

impl io::Write for Length {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let sum = self.0.checked_add(buf.len());
        let Some(total) = sum else { return Err(io::Error::other("response length overflow")) };
        self.0 = total;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use jsonrpsee::types::error::OVERSIZED_RESPONSE_CODE;
    use shukuzo_test_utils::allocations;

    #[test]
    fn oversized_response_reservation_matches_the_sdk_encoding() {
        for maximum in [0, 1, 9, 10, 99, 100, 1 << 20, usize::MAX] {
            let sdk = jsonrpsee::types::Response::new(
                ResponsePayload::<()>::error(RpcError::Exceeded { maximum }),
                Id::Null,
            );
            assert_eq!(exceeded_response_length(maximum), length(&sdk).unwrap());
        }
    }

    impl Account {
        pub(crate) fn bytes(&self) -> usize {
            SMALL_BYTES.saturating_add(self.allowance)
        }

        pub(crate) fn remaining(&self) -> usize {
            self.bytes() - self.credit.lock().used
        }
    }

    impl Response {
        pub(crate) fn new(
            maximum: usize,
            id: &Id<'_>,
            connection: Connection,
        ) -> Result<Self, RpcError> {
            Request::new(maximum, length(id)?, connection).response(id)
        }

        pub(crate) fn budget(&self) -> &Arc<Account> {
            &self.budget
        }

        fn admit(&self, bytes: usize) -> Result<(), RpcError> {
            if !self.fits(bytes) {
                return Err(RpcError::Exceeded { maximum: self.maximum });
            }
            Ok(())
        }
    }

    pub(crate) fn response(maximum: usize, id: &Id<'_>) -> Response {
        Response::new(maximum, id, Connection::new(Arc::new(tokio::sync::Semaphore::new(1)), 1))
            .unwrap()
    }

    fn argument(params: Params<'_>) -> Result<serde_json::Value, RpcError> {
        let argument =
            params.one::<Result<serde_json::Value, ErrorObjectOwned>>().map_err(Box::new)?;
        Ok(argument.map_err(Box::new)?)
    }

    pub(crate) fn native_module(memo: bool) -> RpcModule<()> {
        let mut module = RpcModule::try_from(Blocking {
            name: "native",
            producer: Arc::new(|params, _, writer| writer.value(&argument(params)?)),
        })
        .unwrap();
        module.register_alias("alias", "native").unwrap();
        if memo { super::memo(module, &["native"]) } else { module }
    }

    pub(crate) fn sdk_module() -> RpcModule<()> {
        let mut module = RpcModule::new(());
        let _ = module.register_blocking_method("native", |params, _, _| argument(params)).unwrap();
        module.register_alias("alias", "native").unwrap();
        module
    }

    #[test]
    fn native_answers_match_sdk_bytes_and_status() {
        let values = [
            serde_json::Value::Null,
            serde_json::json!(true),
            serde_json::json!(42),
            serde_json::json!(1.25),
            serde_json::json!("quote\" newline\n slash\\ \u{d55c}"),
            serde_json::json!([1, null, false]),
            serde_json::json!({"nested": [null, "value"]}),
            serde_json::json!("x".repeat(4096)),
        ];
        for id in [
            Id::Null,
            Id::Number(u64::MAX),
            Id::Str("quote\"\n\u{d55c}".into()),
            Id::Str("x".repeat(4096).into()),
        ] {
            for maximum in [64, 4096, 16384] {
                for value in &values {
                    let expected = MethodResponse::response(
                        id.clone(),
                        server::ResponsePayload::success(value),
                        maximum,
                    );
                    let actual =
                        render(&response(maximum, &id), &id, &[], |writer| writer.value(value))
                            .unwrap();
                    assert_eq!(actual.bytes.as_ref(), expected.as_result().as_bytes());
                    assert_eq!(actual.is_success(), expected.is_success());
                    assert_eq!(actual.error, expected.as_error_code());
                    let adapted = actual.sdk(id.clone(), maximum);
                    assert_eq!(adapted.as_result(), expected.as_result());
                    assert_eq!(adapted.is_success(), expected.is_success());
                }
                for error in [
                    ErrorObjectOwned::owned(4003, "read\"\nfailed", None::<()>),
                    ErrorObjectOwned::owned(
                        -32000,
                        "failed",
                        Some(serde_json::json!({"detail": [null, 3]})),
                    ),
                    ErrorObjectOwned::owned(-32603, "x".repeat(4096), Some(true)),
                ] {
                    let expected = MethodResponse::response(
                        id.clone(),
                        server::ResponsePayload::<()>::error(error.clone()),
                        maximum,
                    );
                    let actual = failure(&response(maximum, &id), &id, error, &[]).unwrap();
                    assert_eq!(actual.bytes.as_ref(), expected.as_result().as_bytes());
                    assert_eq!(actual.is_success(), expected.is_success());
                    assert_eq!(actual.error, expected.as_error_code());
                    let adapted = actual.sdk(id.clone(), maximum);
                    assert_eq!(adapted.as_result(), expected.as_result());
                    assert_eq!(adapted.is_success(), expected.is_success());
                }
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_available_grant_does_not_start_a_timer_after_a_cooperative_yield() {
        const MAXIMUM: usize = 4096;
        let root = Arc::new(Budget::new(SMALL_BYTES + 2 * MAXIMUM).unwrap());
        let slots = Arc::new(tokio::sync::Semaphore::new(1));
        let request = Request::admitted(
            MAXIMUM,
            0,
            response(MAXIMUM, &Id::Null).connection,
            &root,
            &slots,
            Rendering::Native,
        )
        .await
        .unwrap();
        tokio::spawn(async move {
            while tokio::task::coop::has_budget_remaining() {
                tokio::task::coop::consume_budget().await;
            }
            request
                .budget
                .admit_with(SMALL_BYTES, || panic!("an available grant needs no timer"))
                .await
                .unwrap();
        })
        .await
        .unwrap();
        assert_eq!(root.remaining_shared(), root.limit());
    }

    #[tokio::test(start_paused = true)]
    async fn a_grant_deadline_leaves_another_initializer_running() {
        const MAXIMUM: usize = 4096;
        let allowance = Request::allowance(MAXIMUM, 0, Rendering::Native);
        let root = Arc::new(Budget::new(SMALL_BYTES + allowance).unwrap());
        let slots = Arc::new(tokio::sync::Semaphore::new(1));
        let request = Request::admitted(
            MAXIMUM,
            0,
            response(MAXIMUM, &Id::Null).connection,
            &root,
            &slots,
            Rendering::Native,
        )
        .await
        .unwrap();
        let held = root.charge(allowance).unwrap();
        let mut owner = Box::pin(request.budget.admit(SMALL_BYTES));
        assert!(futures::poll!(owner.as_mut()).is_pending());
        let mut waiter = Box::pin(request.budget.admit_with(SMALL_BYTES, || true));
        assert!(futures::poll!(waiter.as_mut()).is_pending());
        tokio::time::advance(TARGET).await;
        assert_eq!(waiter.await.unwrap_err().kind(), io::ErrorKind::TimedOut);
        assert!(futures::poll!(owner.as_mut()).is_pending());
        drop(held);
        owner.await.unwrap();
        assert_eq!(root.remaining_shared(), 0);
        drop(request);
        assert_eq!(root.remaining_shared(), root.limit());
    }

    #[tokio::test(start_paused = true)]
    async fn a_serving_call_waits_for_answer_workspace_until_its_deadline() {
        const MAXIMUM: usize = 4096;
        let id = Id::Number(7);
        let connection = response(MAXIMUM, &id).connection;
        let allowance = Request::allowance(MAXIMUM, 0, Rendering::Sdk);
        let root = Arc::new(Budget::new(SMALL_BYTES + allowance).unwrap());
        let slots = Arc::new(tokio::sync::Semaphore::new(1));
        for released in [true, false] {
            let request =
                Request::admitted(MAXIMUM, 0, connection.clone(), &root, &slots, Rendering::Sdk)
                    .await
                    .unwrap();
            let view = request.response(&id).unwrap();
            let held = root.charge(allowance).unwrap();
            let work = connection.acquire().await.unwrap();
            let mut waiting = Box::pin(view.sdk(&id, Some(&work)));
            assert!(futures::poll!(waiting.as_mut()).is_pending());
            tokio::time::advance(TARGET / 2).await;
            assert!(futures::poll!(waiting.as_mut()).is_pending());
            if released {
                drop(held);
                drop(waiting.await.unwrap());
                assert_eq!(root.remaining_shared(), 0);
            } else {
                tokio::time::advance(TARGET / 2).await;
                let Err(error) = waiting.await else { panic!("held workspace was admitted") };
                assert_eq!(ErrorObjectOwned::from(error).code(), -32009);
                drop(held);
            }
            drop(request);
            drop(view);
            assert_eq!(root.remaining_shared(), root.limit());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_blocking_worker_observes_the_node_clock_for_its_grant() {
        const MAXIMUM: usize = 4096;
        let root = Arc::new(Budget::new(SMALL_BYTES + 2 * MAXIMUM).unwrap());
        let slots = Arc::new(tokio::sync::Semaphore::new(1));
        let connection = response(MAXIMUM, &Id::Null).connection;
        let request =
            Request::admitted(MAXIMUM, 0, connection.clone(), &root, &slots, Rendering::Native)
                .await
                .unwrap();
        let work = connection.acquire().await.unwrap();
        let held = root.charge(2 * MAXIMUM).unwrap();
        let (started, pending) = tokio::sync::oneshot::channel();
        let worker = tokio::task::spawn_blocking(move || {
            let mut grant = core::pin::pin!(request.budget.admit_with(SMALL_BYTES, || true));
            let mut started = Some(started);
            let result = futures::executor::block_on(core::future::poll_fn(|context| {
                let result = grant.as_mut().poll(context);
                if let Some(started) = started.take() {
                    assert!(result.is_pending());
                    started.send(()).unwrap();
                }
                result
            }));
            drop(work);
            result
        });
        pending.await.unwrap();
        tokio::time::advance(TARGET).await;
        assert_eq!(worker.await.unwrap().unwrap_err().kind(), io::ErrorKind::TimedOut);
        drop(held);
        assert_eq!(root.remaining_shared(), root.limit());
    }

    #[tokio::test(start_paused = true)]
    async fn a_busy_reply_with_a_long_id_waits_without_serving_permits() {
        const MAXIMUM: usize = 8192;
        let id = Id::Str("x".repeat(2 * SMALL_BYTES).into());
        let connection = response(MAXIMUM, &id).connection;
        let allowance = Request::allowance(MAXIMUM, 0, Rendering::Sdk);
        let root = Arc::new(Budget::new(SMALL_BYTES + allowance).unwrap());
        let slots = Arc::new(tokio::sync::Semaphore::new(1));
        let request =
            Request::admitted(MAXIMUM, 0, connection.clone(), &root, &slots, Rendering::Sdk)
                .await
                .unwrap();
        let view = request.response(&id).unwrap();
        let held = root.charge(allowance).unwrap();
        let error = {
            let work = connection.acquire().await.unwrap();
            let mut pending = Box::pin(view.sdk(&id, Some(&work)));
            assert!(futures::poll!(pending.as_mut()).is_pending());
            tokio::time::advance(TARGET).await;
            let Err(error) = pending.await else { panic!("held workspace was admitted") };
            error
        };
        let mut reply = Box::pin(request.error(borrowed_id(&id), error));
        assert!(futures::poll!(reply.as_mut()).is_pending());
        tokio::time::advance(TARGET * 2).await;
        assert!(futures::poll!(reply.as_mut()).is_pending());
        let next = connection.acquire().await.unwrap();
        drop(held);
        let reply = reply.await.unwrap();
        let expected = MethodResponse::error(id, ErrorObjectOwned::from(RpcError::Busy));
        assert_eq!(reply.bytes.as_ref(), expected.as_result().as_bytes());
        drop(next);
        drop(reply);
        drop(request);
        drop(view);
        assert_eq!(root.remaining_shared(), root.limit());
    }

    #[tokio::test]
    async fn shared_answer_admission_cancels_completion_credit() {
        const MAXIMUM: usize = 4096;
        let root = Arc::new(Budget::new(SMALL_BYTES + 2 * MAXIMUM).unwrap());
        let held = root.charge(2 * MAXIMUM).unwrap();
        let slots = Arc::new(tokio::sync::Semaphore::new(1));
        let connection = response(MAXIMUM, &Id::Null).connection;
        let rendering = Rendering::Native;
        let request =
            Request::admitted(MAXIMUM, 0, connection, &root, &slots, rendering).await.unwrap();
        let account = Arc::clone(&request.budget);
        let mut completing = Box::pin(account.completion());
        assert!(futures::FutureExt::now_or_never(completing.as_mut()).is_none());
        assert_eq!(root.remaining_shared(), 0);
        drop(request);
        assert!(completing.await.is_err());
        drop(account);
        assert_eq!(root.remaining_shared(), SMALL_BYTES);
        assert_eq!(slots.available_permits(), 1);
        drop(held);
        assert_eq!(root.remaining_shared(), root.limit());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shared_answer_admission_small_answers_use_only_initial_credit() {
        const MAXIMUM: usize = 4096;
        let root = Arc::new(Budget::new(SMALL_BYTES + 2 * MAXIMUM).unwrap());
        let observed = Arc::new(core::sync::atomic::AtomicUsize::new(0));
        let account = Arc::clone(&root);
        let peak = Arc::clone(&observed);
        let id = Id::Number(1);
        let envelope =
            length(&jsonrpsee::types::Response::new(ResponsePayload::success(""), id.clone()))
                .unwrap();
        let payload = "x".repeat(512 - envelope);
        let expected = serde_json::to_vec(&jsonrpsee::types::Response::new(
            ResponsePayload::success(&payload),
            id.clone(),
        ))
        .unwrap();
        let request = Request::admitted(
            MAXIMUM,
            0,
            response(MAXIMUM, &id).connection,
            &root,
            &Arc::new(tokio::sync::Semaphore::new(1)),
            Rendering::Native,
        )
        .await
        .unwrap();
        let view = request.response(&id).unwrap();
        let written = tokio::task::spawn_blocking(move || {
            render(&view, &id, &[], |writer| {
                writer.value(&payload)?;
                peak.store(
                    account.limit() - account.remaining_shared(),
                    core::sync::atomic::Ordering::Relaxed,
                );
                Ok(())
            })
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(written.bytes.as_ref(), expected);
        assert_eq!(observed.load(core::sync::atomic::Ordering::Relaxed), SMALL_BYTES);
        drop(request);
        drop(written);
        assert_eq!(root.remaining_shared(), root.limit());
    }

    #[test]
    fn response_views_share_the_request_account() {
        let first = response(4096, &Id::Number(1));
        let request = Request::new(4096, 256, first.connection.clone());
        let first = request.response(&Id::Number(1)).unwrap();
        let second = request.response(&Id::Str("two".into())).unwrap();
        assert!(Arc::ptr_eq(first.budget(), second.budget()));
        assert!(Arc::ptr_eq(first.budget(), second.nested(32).budget()));
        let charge = first.budget().charge(128).unwrap();
        assert_eq!(second.budget().remaining(), second.budget().bytes() - 128);
        drop(charge);
        assert_eq!(second.budget().remaining(), second.budget().bytes());
    }

    #[test]
    fn writer_growth_and_last_owner_hold_the_request_charge() {
        let id = Id::Str("quote\" newline\n \u{d55c}".into());
        let payload = "x".repeat(1 << 20);
        let expected = serde_json::to_vec(&jsonrpsee::types::Response::new(
            ResponsePayload::success(&payload),
            id.clone(),
        ))
        .unwrap();
        let maximum = expected.len();
        let response = response(maximum, &id);
        let budget = Arc::clone(response.budget());
        let mut writer = Writer::try_from((response, id)).unwrap();
        let (written, peak) = allocations::peak(|| {
            serde_json::to_writer(&mut writer, &payload).unwrap();
            writer.write_all(b"}")
        });
        written.unwrap();
        assert!(peak.unwrap() <= 3 * maximum);
        assert_eq!(writer.as_ref(), expected);
        assert_eq!(
            budget.bytes() - budget.remaining(),
            writer.bytes.capacity() + Writer::metadata()
        );
        assert!(budget.bytes() - budget.remaining() < 2 * maximum);
        let bytes = writer.into_bytes();
        let last = bytes.clone();
        drop(bytes);
        assert!(budget.remaining() < budget.bytes());
        assert_eq!(last.as_ref(), expected);
        let last =
            last.try_into_mut().expect_err("the allocation owner must stay with queued bytes");
        drop(last);
        assert_eq!(budget.remaining(), budget.bytes());
    }

    #[test]
    fn writer_refuses_large_appends_before_their_allocation() {
        for size in [1 << 20, 16 << 20] {
            let payload = vec![7; size];
            let id = Id::Number(1);
            let response = response(4096, &id);
            let budget = Arc::clone(response.budget());
            let mut writer = Writer::try_from((response, id)).unwrap();
            let capacity = writer.bytes.capacity();
            let remaining = budget.remaining();
            let (written, peak) = allocations::peak(|| writer.write_all(&payload));
            assert!(written.is_err());
            assert!(peak.unwrap() <= 1024);
            assert_eq!(writer.bytes.capacity(), capacity);
            assert_eq!(budget.remaining(), remaining);
            drop(writer);
            assert_eq!(budget.remaining(), budget.bytes());
        }
    }

    #[test]
    fn hex_bytes_match_sdk_and_refuse_before_allocation() {
        for value in [Vec::new(), vec![0, 1, 15, 16, 128, 255], vec![7; 4096]] {
            let id = Id::Number(1);
            let expected = serde_json::to_vec(&jsonrpsee::types::Response::new(
                ResponsePayload::success(sp_core::Bytes(value.clone())),
                id.clone(),
            ))
            .unwrap();
            let mut writer = Writer::try_from((response(expected.len(), &id), id)).unwrap();
            writer.bytes(&value).unwrap();
            writer.append(b"}").unwrap();
            assert_eq!(writer.as_ref(), expected);
        }
        for size in [1 << 20, 16 << 20] {
            let value = vec![7; size];
            let id = Id::Number(1);
            let response = response(4096, &id);
            let budget = Arc::clone(response.budget());
            let mut writer = Writer::try_from((response, id)).unwrap();
            let capacity = writer.bytes.capacity();
            let remaining = budget.remaining();
            let (result, peak) = allocations::peak(|| writer.bytes(&value));
            assert_eq!(ErrorObjectOwned::from(result.unwrap_err()).code(), OVERSIZED_RESPONSE_CODE);
            assert!(peak.unwrap() <= 1024);
            assert_eq!(writer.bytes.capacity(), capacity);
            assert_eq!(budget.remaining(), remaining);
        }
    }

    #[test]
    fn native_id_fallback_allocates_no_string_copy() {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        runtime.block_on(async {
            let mut module = native_module(false);
            let registrations = module.extensions_mut().remove::<Registrations>().unwrap();
            let callback = registrations.0[0].method.callback.as_ref().unwrap();
            for size in [0, 64 << 10, 256 << 10] {
                let id = Id::Str("x".repeat(size).into());
                let view = response(1 << 20, &id);
                let expected = MethodResponse::response(
                    id.clone(),
                    server::ResponsePayload::success("kept"),
                    1 << 20,
                );
                let mut future = callback(
                    id,
                    Params::new(Some(r#"[{"Ok":"kept"}]"#)).into_owned(),
                    view,
                    Extensions::new(),
                );
                let mut peak = 0;
                let answer = core::future::poll_fn(|context| {
                    let (answer, measured) = allocations::peak(|| future.as_mut().poll(context));
                    peak = peak.max(measured.unwrap());
                    answer
                })
                .await
                .unwrap();
                assert_eq!(answer.bytes.as_ref(), expected.as_result().as_bytes());
                if size > 0 {
                    assert!(
                        peak <= 4096,
                        "native ID of {size} bytes allocated {peak} bytes while dispatching"
                    );
                    eprintln!("native ID: length={size}, dispatch peak={peak}");
                }
            }
        });
    }

    #[test]
    fn sdk_returned_answers_follow_callbacks_and_their_aliases() {
        let mut module = RpcModule::new(());
        let _ = module.register_method("system_name", |_, _, _| "sdk").unwrap();
        module.register_alias("alias", "system_name").unwrap();
        let _ = module.register_method("state_call", |_, _, _| "replacement").unwrap();
        let mut replacement = RpcModule::new(());
        let _ = replacement.register_method("system_name", |_, _, _| "replacement").unwrap();
        crate::rpc::replace(&mut module, replacement).unwrap();
        assert_eq!(
            crate::rpc::handler(module.method("alias").unwrap()),
            crate::rpc::handler(module.method("system_name").unwrap())
        );
        for name in ["system_name", "alias", "state_call"] {
            let request = Request::new(4096, 0, response(4096, &Id::Null).connection);
            let MethodCallback::Sync(callback) = module.method(name).unwrap() else {
                panic!("the SDK callback is synchronous")
            };
            let expected = callback(Id::Null, Params::new(None), 4096, Extensions::new());
            let expected_bytes = expected.as_result().as_bytes().to_vec();
            let pointer = expected.as_result().as_ptr();
            let (answer, peak) = allocations::peak(|| request.returned(expected).unwrap());
            assert!(peak.unwrap() <= 4096, "return-time admission must not copy the SDK string");
            assert_eq!(answer.bytes.as_ptr(), pointer);
            assert_eq!(answer.bytes.as_ref(), expected_bytes);
            let charged = request.budget.bytes() - request.budget.remaining();
            assert!(charged >= answer.bytes.len());
            drop(answer);
            assert_eq!(request.budget.remaining(), request.budget.bytes());
        }
    }

    #[test]
    fn envelope_is_the_serialized_success_without_its_values() {
        let empty =
            length(&jsonrpsee::types::Response::new(ResponsePayload::success(()), Id::Null));
        assert_eq!(ENVELOPE, empty.unwrap() - 2 * b"null".len());
    }

    #[test]
    fn response_allowances_count_the_sdk_envelope_and_escaped_ids() {
        let value = sp_core::Bytes(vec![3; 64]);
        let size = length(&value).unwrap();
        for id in
            [Id::Null, Id::Number(u64::MAX), Id::Str("quote\" newline\n slash\\ \u{d55c}".into())]
        {
            let expected = serde_json::to_vec(&jsonrpsee::types::Response::new(
                ResponsePayload::success(value.clone()),
                id.clone(),
            ))
            .unwrap();
            let full = response(expected.len(), &id);
            full.admit(size).unwrap();
            assert_eq!(
                ErrorObjectOwned::from(full.admit(size + 1).unwrap_err()).code(),
                OVERSIZED_RESPONSE_CODE
            );
            let short = response(expected.len() - 1, &id);
            let error = ErrorObjectOwned::from(short.admit(size).unwrap_err());
            assert_eq!(error.code(), OVERSIZED_RESPONSE_CODE);
            let expected = MethodResponse::response(
                id.clone(),
                server::ResponsePayload::success(value.clone()),
                expected.len() - 1,
            );
            let actual = MethodResponse::response(
                id.clone(),
                server::ResponsePayload::<()>::error(error),
                short.maximum,
            );
            assert_eq!(actual.as_result(), expected.as_result());
        }
    }

    #[test]
    fn archive_call_allowances_count_the_success_object() {
        let value = crate::rpc::memo::Answer::Bytes(vec![7; 64].into());
        let success = crate::rpc::ArchiveCallSuccess { success: true, value: value.clone() };
        let empty = crate::rpc::ArchiveCallSuccess {
            success: true,
            value: crate::rpc::memo::Answer::Bytes(bytes::Bytes::new()),
        };
        let extra = length(&empty).unwrap() - b"\"0x\"".len();
        let id = Id::Str("archive\"\n".into());
        let expected = serde_json::to_vec(&jsonrpsee::types::Response::new(
            ResponsePayload::success(success),
            id.clone(),
        ))
        .unwrap();
        let full = response(expected.len(), &id).nested(extra);
        full.admit(length(&value).unwrap()).unwrap();
        let short = response(expected.len() - 1, &id).nested(extra);
        assert_eq!(
            ErrorObjectOwned::from(short.admit(length(&value).unwrap()).unwrap_err()).code(),
            OVERSIZED_RESPONSE_CODE
        );
    }
}
