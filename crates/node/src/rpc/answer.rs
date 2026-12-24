use core::hash::BuildHasherDefault;
use std::borrow::Cow;
use std::collections::HashSet;
use std::hash::DefaultHasher;
use std::io::{self, Write as _};
use std::sync::Arc;

use futures::future::BoxFuture;
use jsonrpsee::core::server::{self, MethodResponse};
use jsonrpsee::types::{ErrorObjectOwned, Id, Params, ResponsePayload};
use jsonrpsee::{Extensions, RpcModule};
use parking_lot::Mutex;
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_store::StoreError;

use crate::rpc::concurrency::{self, Connection, Permits};
use crate::rpc::{RpcError, memo};

pub(crate) fn call_error<F: FnOnce(Arc<sp_blockchain::Error>) -> RpcError>(
    failure: memo::Failure,
    execution: F,
) -> RpcError {
    match failure {
        memo::Failure::Execution(source) => execution(source),
        other @ (memo::Failure::Busy
        | memo::Failure::Exceeded { maximum: _ }
        | memo::Failure::Join(_)) => RpcError::Call(other),
    }
}

pub(crate) fn malformed(
    function: &'static str,
    bytes: &[u8],
    error: parity_scale_codec::Error,
) -> sp_api::ApiError {
    sp_api::ApiError::FailedToDecodeReturnValue { function, error, raw: Vec::from(bytes) }
}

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

/// Encoded JSON byte length of a request `Id` without allocating.
pub(crate) fn id_len(id: &Id<'_>) -> Result<usize, RpcError> {
    match id {
        Id::Null => Ok(b"null".len()),
        Id::Number(number) => Ok(usize::try_from(number.checked_ilog10().unwrap_or(0) + 1)
            .expect("u64 decimal digit count fits usize")),
        Id::Str(_) => length(id),
    }
}

/// Field order releases decoded ID bytes before their input receipt.
struct NativeId {
    value: Id<'static>,
    #[expect(
        dead_code,
        reason = "the drop releases the decoded id's input receipt after its bytes"
    )]
    input: Option<Arc<Charge>>,
}

impl NativeId {
    const fn metadata() -> usize {
        size_of::<(Self, Allocation)>() + 2 * size_of::<usize>()
    }
}

/// A native method: it parses its params and writes its JSON result through the answer's writer.
pub(crate) type Producer = dyn Fn(Params<'_>, &Extensions, &mut Writer<&[Extensions]>) -> Result<(), RpcError>
    + Send
    + Sync;

/// The methods that dispatch runs without acquiring a serving-pool permit, either because they
/// admit their own work or because they only query in-memory or actor state.
#[derive(Clone, Default)]
pub(crate) struct PoolExempt(pub HashSet<&'static str, BuildHasherDefault<DefaultHasher>>);

/// Marks the methods of `module` that dispatch runs without acquiring a serving-pool permit.
pub(crate) fn pool_exempt(mut module: RpcModule<()>, names: &[&'static str]) -> RpcModule<()> {
    for name in names {
        let _ = module.method(name).expect("every pool-exempt method is declared by the module");
    }
    module.extensions_mut().get_or_insert_default::<PoolExempt>().0.extend(names);
    module
}

/// `producer`'s answer to one call: admitted to the answer budget, then written on the blocking
/// pool while the call's permits are held.
pub(crate) fn native(
    producer: &Arc<Producer>,
    id: Id<'static>,
    params: Params<'static>,
    response: Response,
    extensions: Extensions,
) -> BoxFuture<'static, Result<Answer, RpcError>> {
    let id = NativeId { value: id, input: extensions.get::<Arc<Charge>>().cloned() };
    // reason: the future is built in its allocation, not copied into it.
    Box::into_pin(Box::write(
        Box::new_uninit(),
        run_native(Arc::clone(producer), id, params, response, extensions),
    ))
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
            return response.busy(&id.value).await;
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
            return failed_response.busy(&failed_id.0.value).await;
        }
        Ok(answer) => return answer,
        Err(join_error) => join_error,
    };
    let (error, size) = bounded_error(
        failed_response.maximum,
        &failed_id.0.value,
        ErrorObjectOwned::from(RpcError::Task(join_error)),
    );
    let admitted = failed_response.budget.admit(2 * size + Writer::metadata()).await;
    let Ok(()) = admitted else { return Err(RpcError::Busy) };
    failure(&failed_response, &failed_id.0.value, error, &[])
}

pub(crate) struct Answer {
    bytes: bytes::Bytes,
    error: Option<i32>,
    notify: Option<server::MethodResponseNotifyTx>,
}

impl Answer {
    pub(crate) fn is_success(&self) -> bool {
        self.error.is_none()
    }

    pub(crate) fn into_bytes(self) -> bytes::Bytes {
        self.bytes
    }

    pub(crate) fn into_parts(self) -> (bytes::Bytes, Option<server::MethodResponseNotifyTx>) {
        (self.bytes, self.notify)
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

pub(crate) fn render<F: FnOnce(&mut Writer<&[Extensions]>) -> Result<(), RpcError>>(
    response: &Response,
    id: &Id<'_>,
    work: &[Extensions],
    write: F,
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
    let (error, maximum) = bounded_error(response.maximum, id, error);
    let payload = jsonrpsee::types::Response::new(
        ResponsePayload::<()>::error_borrowed(error.borrow()),
        borrowed_id(id),
    );
    let written = (|| {
        let mut writer = Writer::try_new(&response.budget, maximum, work)?;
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

fn bounded_error(
    maximum: usize,
    id: &Id<'_>,
    error: ErrorObjectOwned,
) -> (ErrorObjectOwned, usize) {
    let measured = error_byte_len(&error, id);
    if measured > maximum {
        let refusal = ErrorObjectOwned::from(RpcError::Exceeded { maximum });
        let refusal_size = error_byte_len(&refusal, id);
        (refusal, refusal_size)
    } else {
        (error, measured)
    }
}

fn error_byte_len(error: &ErrorObjectOwned, id: &Id<'_>) -> usize {
    length(&jsonrpsee::types::Response::new(
        ResponsePayload::<()>::error_borrowed(error.borrow()),
        Id::Null,
    ))
    .expect("an error object always serializes to JSON")
        - b"null".len()
        + length(id).expect("a request id always serializes to JSON")
}

// reason: five copies of an SDK answer of W bytes are measured in jsonrpsee-core 0.24.11
// (`method_response.rs:150-180`, `helpers.rs:55,68`) and impl-serde 0.5.0 (`serialize.rs:158`):
// the value T in `Response`, its owned hex string (`to_hex_raw`), `BoundedWriter`'s old and new
// buffers during growth (3W: 3146062/3146065 at W=1048576), and on refusal `writer`, `id`,
// `id.clone()` and `serde_json::to_string`'s error `String` (5243238 B, two bytes under 5M for
// M=1048648). The sixth is margin over that 5M - 2 peak, keeping `answer_megabytes(15)` at 56 MiB
// under the one-third rule.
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
    root: Arc<Budget>,
    memory: usize,
    credit: Mutex<Credit>,
    cancelled: tokio::sync::Notify,
}

struct Credit {
    charge: Charge,
    used: usize,
    finished: bool,
    returned: bool,
    growing: bool,
}

#[clippy::has_significant_drop]
struct Growing<'account> {
    account: &'account Account,
    charge: Option<Charge>,
    granted: bool,
}

impl Growing<'_> {
    fn charge_mut(&mut self) -> &mut Charge {
        self.charge.as_mut().expect("the growing charge lives until drop")
    }
}

impl Drop for Growing<'_> {
    fn drop(&mut self) {
        if let Some(held) = self.charge.take() {
            let mut credit = self.account.credit.lock();
            credit.charge.absorb(held);
            credit.growing = false;
            if credit.finished {
                Account::trim(&mut credit, Account::metadata());
            } else if !self.granted && credit.returned {
                Account::trim(&mut credit, SMALL_BYTES);
            }
        }
    }
}

enum Returned {
    Admitted(Allocation),
    Need { own: usize, extra: usize },
    Refused,
}

fn cancelled() -> io::Error {
    // plainstyle-allow(io-error-constructor): `RpcError::Exceeded` would hide cancellation.
    io::Error::other("answer cancelled")
}

impl Account {
    pub(crate) const fn root(&self) -> &Arc<Budget> {
        &self.root
    }

    fn new(memory: usize, root: Arc<Budget>, charge: Charge) -> Self {
        Self {
            root,
            memory,
            credit: Mutex::new(Credit {
                charge,
                used: 0,
                finished: false,
                returned: false,
                growing: false,
            }),
            cancelled: tokio::sync::Notify::new(),
        }
    }

    const fn metadata() -> usize {
        size_of::<Self>() + 2 * size_of::<usize>()
    }

    fn allowance(&self) -> usize {
        self.memory.saturating_mul(Rendering::Native.factor())
    }

    fn ceiling(memory: usize) -> usize {
        SMALL_BYTES
            .saturating_add(memory)
            .saturating_add(memory.saturating_mul(Rendering::Sdk.factor()))
    }

    async fn completion(&self, extra: usize) -> io::Result<()> {
        let cancellation = self.cancelled.notified();
        tokio::pin!(cancellation);
        let _ = cancellation.as_mut().enable();
        let mut growing = {
            let mut credit = self.credit.lock();
            if credit.finished {
                return Err(cancelled());
            }
            if credit.growing {
                return Err(cancelled());
            }
            credit.growing = true;
            let own = credit.charge.bytes();
            Growing { account: self, charge: Some(credit.charge.split(own)), granted: false }
        };
        let result = tokio::select! {
            biased;
            () = &mut cancellation => Err(cancelled()),
            grown = growing.charge_mut().grow_wait(extra) => {
                grown.map_err(StoreError::from).map_err(io::Error::other)
            }
        };
        if result.is_ok() {
            growing.granted = true;
        }
        drop(growing);
        result?;
        if self.credit.lock().finished {
            return Err(cancelled());
        }
        Ok(())
    }

    fn admit(&self, bytes: usize) -> impl Future<Output = io::Result<()>> {
        self.admit_with(bytes, || false)
    }

    async fn admit_with<F: FnOnce() -> bool>(
        &self,
        bytes: usize,
        holds_permits: F,
    ) -> io::Result<()> {
        let extra = {
            let mut credit = self.credit.lock();
            let extra = self.extra(&credit, bytes)?;
            if extra == 0 {
                return Ok(());
            }
            if credit.finished {
                return Err(cancelled());
            }
            let holds_permits = holds_permits();
            let extra = if holds_permits {
                SMALL_BYTES
                    .saturating_add(self.allowance())
                    .saturating_sub(credit.charge.bytes())
                    .max(extra)
            } else {
                extra
            };
            if credit.charge.try_grow(extra).is_ok() {
                return Ok(());
            }
            extra
        };
        // reason: the waiting state belongs only to a call that needs it, and is always bounded
        // by `TARGET` so requests holding input credit on the shared root never deadlock.
        let waiting = Box::write(Box::new_uninit(), async {
            tokio::task::coop::unconstrained(async {
                tokio::select! {
                    biased;
                    () = tokio::time::sleep(concurrency::TARGET) => Err(io::Error::from(io::ErrorKind::TimedOut)),
                    admitted = self.completion(extra) => admitted,
                }
            })
            .await
        });
        Box::into_pin(waiting).await
    }

    fn extra(&self, credit: &Credit, bytes: usize) -> io::Result<usize> {
        let sum = credit.used.checked_add(bytes).and_then(|sum| sum.checked_add(Self::metadata()));
        // plainstyle-allow(io-error-constructor): `RpcError::Exceeded` would hide size overflow.
        let Some(required) = sum else { return Err(io::Error::other("answer size overflow")) };
        if required > Self::ceiling(self.memory) {
            // plainstyle-allow(io-error-constructor): `RpcError::Exceeded` would name the response limit instead of the workspace bound.
            return Err(io::Error::other("answer workspace exceeds its allowance"));
        }
        Ok(required.saturating_sub(credit.charge.bytes()))
    }

    fn try_returned_or_need(self: &Arc<Self>, bytes: usize) -> Returned {
        let mut credit = self.credit.lock();
        if credit.finished {
            return Returned::Refused;
        }
        let Ok(extra) = self.extra(&credit, bytes) else { return Returned::Refused };
        if extra == 0 || credit.charge.try_grow(extra).is_ok() {
            credit.returned = true;
            credit.used += bytes;
            return Returned::Admitted(Allocation { account: Arc::clone(self), bytes });
        }
        Returned::Need { own: credit.charge.bytes(), extra }
    }

    fn absorb_and_return(self: &Arc<Self>, added: Charge, bytes: usize) -> io::Result<Allocation> {
        let mut credit = self.credit.lock();
        if credit.finished {
            return Err(cancelled());
        }
        credit.charge.absorb(added);
        let extra = self.extra(&credit, bytes)?;
        if extra > 0 {
            // plainstyle-allow(io-error-constructor): another wrapper would change the writer's error source.
            credit.charge.try_grow(extra).map_err(StoreError::from).map_err(io::Error::other)?;
        }
        credit.returned = true;
        credit.used += bytes;
        Ok(Allocation { account: Arc::clone(self), bytes })
    }

    fn returned(self: &Arc<Self>, bytes: usize) -> io::Result<Allocation> {
        match self.try_returned_or_need(bytes) {
            Returned::Admitted(allocation) => Ok(allocation),
            Returned::Need { own: _, extra: _ } | Returned::Refused => Err(cancelled()),
        }
    }

    fn charge(self: &Arc<Self>, bytes: usize) -> io::Result<Allocation> {
        let mut credit = self.credit.lock();
        if credit.finished {
            return Err(cancelled());
        }
        let available = credit.charge.bytes();
        if credit.used + bytes + Self::metadata() > available {
            // plainstyle-allow(io-error-constructor): `RpcError::Exceeded` would hide the missing credit.
            return Err(io::Error::other("answer allocation has no completion credit"));
        }
        credit.used += bytes;
        Ok(Allocation { account: Arc::clone(self), bytes })
    }

    fn release(&self, bytes: usize) {
        let mut credit = self.credit.lock();
        credit.used -= bytes;
        if credit.finished {
            Self::trim(&mut credit, Self::metadata());
        } else if credit.returned {
            Self::trim(&mut credit, SMALL_BYTES);
        }
    }

    fn trim(credit: &mut Credit, headroom: usize) {
        let retained = credit.used + headroom;
        let held = credit.charge.bytes();
        if held > retained {
            credit.charge.shrink(held - retained);
        }
    }

    fn finish(&self) {
        let mut credit = self.credit.lock();
        credit.finished = true;
        Self::trim(&mut credit, Self::metadata());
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

impl Rendering {
    const fn factor(self) -> usize {
        // reason: native growth admits both the old allocation and its replacement.
        match self {
            Self::Native => 2,
            Self::Sdk => SDK,
        }
    }
}

/// A finished SDK answer whose body awaits async grant admission before being charged.
#[clippy::has_significant_drop]
pub(crate) struct PendingAnswer {
    request: Option<Request>,
    bytes: Vec<u8>,
    error: Option<i32>,
    notify: Option<server::MethodResponseNotifyTx>,
}

impl PendingAnswer {
    pub(crate) fn bytes_capacity(&self) -> usize {
        self.bytes.capacity()
    }

    pub(crate) fn take_request(&mut self) -> Option<Request> {
        self.request.take()
    }

    pub(crate) fn attach_request(&mut self, request: Request) {
        self.request = Some(request);
    }

    fn from_response(answer: MethodResponse) -> Self {
        let error = answer.as_error_code();
        let (text, notify) = answer.into_parts();
        Self { request: None, bytes: text.into_bytes(), error, notify }
    }
}

impl Drop for PendingAnswer {
    fn drop(&mut self) {
        if let Some(notify) = self.notify.take() {
            notify.notify(false);
        }
    }
}

#[clippy::has_significant_drop]
pub(crate) struct Request {
    maximum: usize,
    budget: Arc<Account>,
    connection: Connection,
}

impl Drop for Request {
    fn drop(&mut self) {
        self.budget.finish();
    }
}

impl Request {
    pub(crate) fn allowance(maximum: usize, body: usize, rendering: Rendering) -> usize {
        Self::memory(maximum, body).saturating_mul(rendering.factor())
    }

    pub(crate) async fn admitted(
        maximum: usize,
        body: usize,
        connection: Connection,
        root: &Arc<Budget>,
    ) -> Result<Self, RpcError> {
        let small = match root.try_charge(SMALL_BYTES) {
            Ok(small) => small,
            Err(_) => {
                match tokio::time::timeout(concurrency::TARGET, root.charge_wait(SMALL_BYTES)).await
                {
                    Ok(Ok(small)) => small,
                    Ok(Err(error)) => return Err(RpcError::from(error)),
                    Err(_) => return Err(RpcError::Busy),
                }
            }
        };
        Ok(Self {
            maximum,
            budget: Arc::new(Account::new(Self::memory(maximum, body), Arc::clone(root), small)),
            connection,
        })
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
            return Err(RpcError::Busy);
        };
        Writer::try_new(&self.budget, self.maximum, [])
    }

    /// Protocol errors preserve the SDK's envelope, even above the success-response limit.
    pub(crate) fn error(
        &self,
        id: Id<'_>,
        error: ErrorObjectOwned,
    ) -> impl Future<Output = Result<Answer, RpcError>> {
        Self::write_error(&self.budget, id, error)
    }

    /// Method errors respect `self.maximum`, replacing oversized errors with `RpcError::Exceeded`.
    pub(crate) fn limited_error(
        &self,
        id: Id<'_>,
        error: ErrorObjectOwned,
    ) -> impl Future<Output = Result<Answer, RpcError>> {
        let (error, _) = bounded_error(self.maximum, &id, error);
        Self::write_error(&self.budget, id, error)
    }

    pub(crate) async fn refusal(&self, id: &Id<'_>) -> Result<(), RpcError> {
        let length = exceeded_response_length(self.maximum) - b"null".len() + id_len(id)?;
        let Ok(()) = self.budget.admit(length + Writer::metadata()).await else {
            return Err(RpcError::Busy);
        };
        Ok(())
    }

    /// Charges a finished SDK answer immediately, returning it intact on refusal so an inline
    /// caller can defer async admission without re-running the callback.
    pub(crate) fn try_returned(
        &self,
        answer: MethodResponse,
    ) -> Result<Answer, Box<PendingAnswer>> {
        let pending = PendingAnswer::from_response(answer);
        match self.budget.returned(pending.bytes.capacity() + Writer::metadata()) {
            Ok(charge) => Ok(self.finish_answer(pending, charge)),
            Err(_) => Err(Box::new(pending)),
        }
    }

    /// Charges a finished SDK answer, awaiting the background grower asynchronously when needed
    /// without waiting on peer completion credit or blocking RPC threads on external grants.
    pub(crate) async fn returned_async(&self, answer: MethodResponse) -> Result<Answer, RpcError> {
        self.kept_async(PendingAnswer::from_response(answer)).await
    }

    /// Charges a previously computed [`PendingAnswer`], awaiting the background grower up to
    /// `TARGET` without waiting on peer completion credit.
    pub(crate) async fn kept_async(&self, pending: PendingAnswer) -> Result<Answer, RpcError> {
        let needed = pending.bytes.capacity().saturating_add(Writer::metadata());
        let (own, extra) = match self.budget.try_returned_or_need(needed) {
            Returned::Admitted(charge) => return Ok(self.finish_answer(pending, charge)),
            Returned::Need { own, extra } if self.budget.root().has_grower() => (own, extra),
            Returned::Need { own: _, extra: _ } | Returned::Refused => return Err(RpcError::Busy),
        };
        let Ok(Ok(added)) = tokio::time::timeout(
            concurrency::TARGET,
            self.budget.root().charge_async_for(own, extra),
        )
        .await
        else {
            return Err(RpcError::Busy);
        };
        let Ok(charge) = self.budget.absorb_and_return(added, needed) else {
            return Err(RpcError::Busy);
        };
        Ok(self.finish_answer(pending, charge))
    }

    /// Charges `total` bytes in one account lock, allocates exact capacity, and populates the
    /// answer through `write`.
    pub(crate) fn try_answer<F: FnOnce(&mut Vec<u8>)>(
        &self,
        total: usize,
        write: F,
    ) -> Result<Answer, RpcError> {
        let Ok(charge) = self.budget.returned(total.saturating_add(Writer::metadata())) else {
            return Err(RpcError::Busy);
        };
        let mut bytes = Vec::new();
        bytes.try_reserve_exact(total).map_err(|_error| RpcError::Busy)?;
        write(&mut bytes);
        Ok(self.finish_answer(
            PendingAnswer { request: None, bytes, error: None, notify: None },
            charge,
        ))
    }

    /// Admits `total` bytes asynchronously and writes the pre-sized answer in one allocation.
    pub(crate) async fn answer_async<F: FnOnce(&mut Vec<u8>)>(
        &self,
        total: usize,
        write: F,
    ) -> Result<Answer, RpcError> {
        self.budget
            .admit(total.saturating_add(Writer::metadata()))
            .await
            .map_err(|_error| RpcError::Busy)?;
        self.try_answer(total, write)
    }

    /// Restores small headroom and releases unused completion credit between batch elements.
    pub(crate) async fn trim(&self) -> Result<(), RpcError> {
        self.budget.credit.lock().returned = false;
        if self.budget.admit(SMALL_BYTES - Account::metadata()).await.is_err() {
            return Err(RpcError::Busy);
        }
        let mut credit = self.budget.credit.lock();
        Account::trim(&mut credit, SMALL_BYTES);
        Ok(())
    }

    fn finish_answer(&self, mut pending: PendingAnswer, charge: Allocation) -> Answer {
        let bytes = core::mem::take(&mut pending.bytes);
        let notify = pending.notify.take();
        let maximum = self.maximum.max(bytes.len());
        Answer {
            bytes: Writer { bytes, charge: Arc::new(Mutex::new(charge)), maximum, work: [] }
                .into_bytes(),
            error: pending.error,
            notify,
        }
    }

    fn memory(maximum: usize, body: usize) -> usize {
        maximum.max(body.saturating_add(exceeded_response_length(maximum)))
    }

    async fn write_error(
        budget: &Arc<Account>,
        id: Id<'_>,
        error: ErrorObjectOwned,
    ) -> Result<Answer, RpcError> {
        let code = error.code();
        let payload = jsonrpsee::types::Response::new(ResponsePayload::<()>::error(error), id);
        let length = length(&payload).expect("a protocol error serializes");
        // reason: the request allowance includes its input id and protocol refusal; one exact
        // reservation covers the complete serialized error before allocation.
        let Ok(()) = budget.admit(length + Writer::metadata()).await else {
            return Err(RpcError::Busy);
        };
        let mut writer = Writer::try_new(budget, length, [])?;
        let Ok(()) = writer.grow(length) else { return Err(RpcError::Busy) };
        writer.value(&payload)?;
        Ok(Answer { bytes: writer.into_bytes(), error: Some(code), notify: None })
    }
}

const FIXED: usize = br#"{"jsonrpc":"2.0","id":null,"error":{"code":,"message":"","data":""}}"#
    .len()
    + jsonrpsee::types::error::OVERSIZED_RESPONSE_MSG.len()
    + EXCEEDED_DATA_PREFIX.len();
/// The encoded oversized-response error with a null ID, used to reserve its exact bytes.
fn exceeded_response_length(maximum: usize) -> usize {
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

    pub(crate) fn find(extensions: &Extensions) -> Option<Self> {
        match extensions.get::<Response>() {
            Some(response) => Some(response.limit()),
            None => extensions.get::<Self>().copied(),
        }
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

    pub(crate) fn root(&self) -> &Arc<Budget> {
        self.budget.root()
    }

    pub(crate) const fn connection(&self) -> &Connection {
        &self.connection
    }

    pub(crate) async fn subscription_reply(
        &self,
        id: &Id<'_>,
        entry: usize,
    ) -> Result<Serialization, RpcError> {
        let reply = ENVELOPE + 2 + crate::rpc::server::SUBSCRIPTION_ID_BYTES + length(id)?;
        let bytes = reply
            .checked_add(Writer::metadata())
            .and_then(|one| one.checked_mul(2))
            .and_then(|two| two.checked_add(entry));
        let Some(bytes) = bytes else { return Err(RpcError::Exceeded { maximum: self.maximum }) };
        self.budget
            .admit(bytes)
            .await
            .map_err(|error| workspace_error(error.kind(), self.maximum))?;
        let Ok(charge) = self.budget.charge(bytes) else {
            return Err(RpcError::Exceeded { maximum: self.maximum });
        };
        Ok(Serialization { charge: Arc::new(Mutex::new(charge)), maximum: self.maximum })
    }

    async fn busy(&self, id: &Id<'_>) -> Result<Answer, RpcError> {
        let refusal = Request::write_error(
            &self.budget,
            borrowed_id(id),
            ErrorObjectOwned::from(RpcError::Busy),
        );
        Box::into_pin(Box::write(Box::new_uninit(), refusal)).await
    }
}

#[derive(Clone)]
pub(crate) struct Serialization {
    charge: Arc<Mutex<Allocation>>,
    maximum: usize,
}

impl Serialization {
    pub(crate) fn key(&self) -> usize {
        Arc::as_ptr(&self.charge).addr()
    }

    pub(crate) fn queued(&self, bytes: usize, context: usize) -> Result<Self, RpcError> {
        let needed = bytes
            .checked_add(context)
            .and_then(|sum| sum.checked_add(Writer::metadata()))
            .ok_or(RpcError::Busy)?;
        let charge = {
            let mut workspace = self.charge.lock();
            let taken = if needed <= workspace.bytes {
                workspace.bytes -= needed;
                needed
            } else {
                let shortfall = needed - workspace.bytes;
                let account = Arc::clone(&workspace.account);
                let mut extra = account.returned(shortfall).map_err(|_error| RpcError::Busy)?;
                let added = core::mem::take(&mut extra.bytes);
                core::mem::take(&mut workspace.bytes) + added
            };
            Allocation { account: Arc::clone(&workspace.account), bytes: taken }
        };
        Ok(Self { charge: Arc::new(Mutex::new(charge)), maximum: self.maximum })
    }
}

pub(crate) fn encoded(
    bytes: Vec<u8>,
    reservation: Option<Serialization>,
) -> Result<bytes::Bytes, RpcError> {
    match reservation {
        Some(reservation) => {
            let maximum = reservation.maximum.max(bytes.len());
            let retained = reservation.queued(bytes.capacity(), 0)?;
            let mut workspace = reservation.charge.lock();
            let unused = workspace.bytes();
            workspace.shrink(unused);
            drop(workspace);
            Ok(Writer { bytes, charge: retained.charge, maximum, work: [] }.into_bytes())
        }
        None => Ok(bytes::Bytes::from(bytes)),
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
    pub(crate) fn value<T: serde::Serialize>(&mut self, value: &T) -> Result<(), RpcError> {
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

    pub(crate) async fn append_wait(&mut self, bytes: &[u8]) -> Result<(), RpcError> {
        let Ok(capacity) = self.capacity(bytes.len()) else {
            return Err(RpcError::ExceededBatch { maximum: self.maximum });
        };
        if let Some(capacity) = capacity {
            let account = Arc::clone(&self.charge.lock().account);
            let Ok(()) = account.admit(capacity).await else { return Err(RpcError::Busy) };
            let Ok(()) = self.grow(capacity) else { return Err(RpcError::Busy) };
        }
        self.bytes.extend_from_slice(bytes);
        Ok(())
    }

    pub(crate) fn into_bytes(self) -> bytes::Bytes {
        bytes::Bytes::from_owner(Writer {
            bytes: self.bytes,
            charge: self.charge,
            maximum: self.maximum,
            work: [],
        })
    }

    fn try_new(budget: &Arc<Account>, maximum: usize, work: W) -> Result<Self, RpcError> {
        let Ok(charge) = budget.charge(Writer::metadata()) else {
            return Err(RpcError::Exceeded { maximum });
        };
        Ok(Self { bytes: Vec::new(), charge: Arc::new(Mutex::new(charge)), maximum, work })
    }

    fn capacity(&self, additional: usize) -> io::Result<Option<usize>> {
        let sum = self.bytes.len().checked_add(additional).filter(|length| *length <= self.maximum);
        // plainstyle-allow(io-error-constructor): moving this into `Write` would duplicate it in `append_wait`.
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

    // reason: inlining reserved the executor's 776-byte frame on every write to a native answer.
    #[cold]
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
            // plainstyle-allow(io-error-constructor): another wrapper would change the reservation error source.
            return Err(io::Error::other(error));
        }
        let released = charge.bytes() - capacity - Writer::metadata();
        charge.shrink(released);
        Ok(())
    }

    fn start(response: &Response, id: &Id<'_>, work: W) -> Result<Self, RpcError> {
        let mut writer = Self::try_new(&response.budget, response.maximum, work)?;
        writer.append(PREFIX.as_bytes())?;
        writer.value(id)?;
        writer.append(b",\"result\":")?;
        Ok(writer)
    }
}

impl Writer<[Extensions; 0]> {
    const fn metadata() -> usize {
        // reason: bytes::Bytes::from_owner adds one reference count; Arc adds two.
        size_of::<Self>() + size_of::<Mutex<Allocation>>() + 3 * size_of::<usize>()
    }
}

// plainstyle-allow(banned-trait-impl): `bytes::Bytes::from_owner` takes the writer as its owner and requires `AsRef<[u8]>`.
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

/// Appends `value` to `buffer` as lowercase hex, two digits per byte.
pub(crate) fn hex(buffer: &mut Vec<u8>, value: &[u8]) {
    let start = buffer.len();
    buffer.resize(start + 2 * value.len(), 0);
    let (_, digits) =
        buffer.split_at_mut_checked(start).expect("start is the length before the resize");
    hex::encode_to_slice(value, digits).expect("two hex digits per byte");
}

pub(crate) fn length<T: serde::Serialize>(value: &T) -> Result<usize, RpcError> {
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
    /// The retained byte overhead of one live `Account` after its `Request` finishes.
    pub(crate) const fn account_metadata() -> usize {
        Account::metadata()
    }
    use shukuzo_test_utils::allocations;

    use super::*;

    const TEST_MAXIMUM: usize = 4096;
    const LONG_ID_MAXIMUM: usize = 8192;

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
            Self::ceiling(self.memory)
        }

        pub(crate) fn remaining(&self) -> usize {
            self.bytes() - self.credit.lock().used
        }

        fn funded(maximum: usize, body: usize) -> Arc<Self> {
            let memory = Request::memory(maximum, body);
            let root = Arc::new(Budget::try_new(Self::ceiling(memory)).unwrap());
            let charge = root.charge(root.limit()).unwrap();
            Arc::new(Self::new(memory, root, charge))
        }
    }

    impl Request {
        fn new(maximum: usize, body: usize, connection: Connection) -> Self {
            Self { maximum, connection, budget: Account::funded(maximum, body) }
        }
    }

    impl Response {
        pub(crate) fn new(
            maximum: usize,
            id: &Id<'_>,
            connection: Connection,
        ) -> Result<Self, RpcError> {
            let body = length(id)?;
            Ok(Self {
                maximum,
                envelope: ENVELOPE + body,
                budget: Account::funded(maximum, body),
                connection,
            })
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

    /// A native method writing its one argument, under `native` and its alias `alias`.
    pub(crate) fn native_entries() -> crate::rpc::server::Entries {
        let producer: Arc<Producer> =
            Arc::new(|params, _, writer| writer.value(&argument(params)?));
        vec![
            ("native", crate::rpc::server::Entry::Native(Arc::clone(&producer))),
            ("alias", crate::rpc::server::Entry::Native(producer)),
        ]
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
                }
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_serving_call_waits_for_answer_workspace_until_its_deadline() {
        let id = Id::Number(7);
        let connection = response(TEST_MAXIMUM, &id).connection;
        let allowance = Request::allowance(TEST_MAXIMUM, 0, Rendering::Native);
        let root = Arc::new(Budget::try_new(SMALL_BYTES + allowance).unwrap());
        for released in [true, false] {
            let request =
                Request::admitted(TEST_MAXIMUM, 0, connection.clone(), &root).await.unwrap();
            let view = request.response(&id).unwrap();
            let held = root.charge(allowance).unwrap();
            let work = connection.acquire().await;
            let mut waiting = Box::pin(request.budget.admit_with(SMALL_BYTES, || true));
            assert!(futures::poll!(waiting.as_mut()).is_pending());
            tokio::time::advance(concurrency::TARGET / 2).await;
            assert!(futures::poll!(waiting.as_mut()).is_pending());
            if released {
                drop(held);
                waiting.await.unwrap();
                assert_eq!(root.remaining(), 0);
            } else {
                tokio::time::advance(concurrency::TARGET / 2).await;
                let Err(error) = waiting.await else { panic!("held workspace was admitted") };
                assert_eq!(error.kind(), io::ErrorKind::TimedOut);
                drop(held);
            }
            drop(work);
            drop(request);
            drop(view);
            assert_eq!(root.remaining(), root.limit());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_blocking_worker_observes_the_node_clock_for_its_grant() {
        let root = Arc::new(Budget::try_new(SMALL_BYTES + 2 * TEST_MAXIMUM).unwrap());
        let connection = response(TEST_MAXIMUM, &Id::Null).connection;
        let request = Request::admitted(TEST_MAXIMUM, 0, connection.clone(), &root).await.unwrap();
        let work = connection.acquire().await;
        let held = root.charge(2 * TEST_MAXIMUM).unwrap();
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
        tokio::time::advance(concurrency::TARGET).await;
        assert_eq!(worker.await.unwrap().unwrap_err().kind(), io::ErrorKind::TimedOut);
        drop(held);
        assert_eq!(root.remaining(), root.limit());
    }

    #[tokio::test(start_paused = true)]
    async fn a_busy_reply_with_a_long_id_waits_without_serving_permits() {
        let id = Id::Str("x".repeat(2 * SMALL_BYTES).into());
        let connection = response(LONG_ID_MAXIMUM, &id).connection;
        let allowance = Request::allowance(LONG_ID_MAXIMUM, 0, Rendering::Native);
        let root = Arc::new(Budget::try_new(SMALL_BYTES + allowance).unwrap());
        let request =
            Request::admitted(LONG_ID_MAXIMUM, 0, connection.clone(), &root).await.unwrap();
        let view = request.response(&id).unwrap();
        let held = root.charge(allowance).unwrap();
        let error = {
            let work = connection.acquire().await;
            let mut pending = Box::pin(request.budget.admit_with(SMALL_BYTES, || true));
            assert!(futures::poll!(pending.as_mut()).is_pending());
            tokio::time::advance(concurrency::TARGET).await;
            let Err(error) = pending.await else { panic!("held workspace was admitted") };
            assert_eq!(error.kind(), io::ErrorKind::TimedOut);
            drop(work);
            RpcError::Busy
        };
        let mut reply = Box::pin(request.error(borrowed_id(&id), ErrorObjectOwned::from(error)));
        assert!(futures::poll!(reply.as_mut()).is_pending());
        tokio::time::advance(concurrency::TARGET / 2).await;
        assert!(futures::poll!(reply.as_mut()).is_pending());
        let next = connection.acquire().await;
        drop(held);
        let reply = reply.await.unwrap();
        let expected = MethodResponse::error(id, ErrorObjectOwned::from(RpcError::Busy));
        assert_eq!(reply.bytes.as_ref(), expected.as_result().as_bytes());
        drop(next);
        drop(reply);
        drop(request);
        drop(view);
        assert_eq!(root.remaining(), root.limit());
    }

    #[tokio::test]
    async fn shared_answer_admission_cancels_completion_credit() {
        let root = Arc::new(Budget::try_new(SMALL_BYTES + 2 * TEST_MAXIMUM).unwrap());
        let held = root.charge(2 * TEST_MAXIMUM).unwrap();
        let connection = response(TEST_MAXIMUM, &Id::Null).connection;
        let request = Request::admitted(TEST_MAXIMUM, 0, connection, &root).await.unwrap();
        let account = Arc::clone(&request.budget);
        let mut completing = Box::pin(account.completion(2 * TEST_MAXIMUM));
        assert!(futures::FutureExt::now_or_never(completing.as_mut()).is_none());
        assert_eq!(root.remaining(), 0);
        drop(request);
        assert!(completing.await.is_err());
        drop(account);
        assert_eq!(root.remaining(), SMALL_BYTES);
        drop(held);
        assert_eq!(root.remaining(), root.limit());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shared_answer_admission_small_answers_use_only_initial_credit() {
        let root = Arc::new(Budget::try_new(SMALL_BYTES + 2 * TEST_MAXIMUM).unwrap());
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
        let request =
            Request::admitted(TEST_MAXIMUM, 0, response(TEST_MAXIMUM, &id).connection, &root)
                .await
                .unwrap();
        let view = request.response(&id).unwrap();
        let written = tokio::task::spawn_blocking(move || {
            render(&view, &id, &[], |writer| {
                writer.value(&payload)?;
                peak.store(
                    account.limit() - account.remaining(),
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
        assert_eq!(root.remaining(), root.limit());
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
        let mut writer = Writer::start(&response, &id, []).unwrap();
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
            let mut writer = Writer::start(&response, &id, []).unwrap();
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
            let mut writer = Writer::start(&response(expected.len(), &id), &id, []).unwrap();
            writer.bytes(&value).unwrap();
            writer.append(b"}").unwrap();
            assert_eq!(writer.as_ref(), expected);
        }
        for size in [1 << 20, 16 << 20] {
            let value = vec![7; size];
            let id = Id::Number(1);
            let response = response(4096, &id);
            let budget = Arc::clone(response.budget());
            let mut writer = Writer::start(&response, &id, []).unwrap();
            let capacity = writer.bytes.capacity();
            let remaining = budget.remaining();
            let (result, peak) = allocations::peak(|| writer.bytes(&value));
            assert_eq!(
                ErrorObjectOwned::from(result.unwrap_err()).code(),
                jsonrpsee::types::error::OVERSIZED_RESPONSE_CODE
            );
            assert!(peak.unwrap() <= 1024);
            assert_eq!(writer.bytes.capacity(), capacity);
            assert_eq!(budget.remaining(), remaining);
        }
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
            let server::MethodCallback::Sync(callback) = module.method(name).unwrap() else {
                panic!("the SDK callback is synchronous")
            };
            let expected = callback(Id::Null, Params::new(None), 4096, Extensions::new());
            let expected_bytes = expected.as_result().as_bytes().to_vec();
            let pointer = expected.as_result().as_ptr();
            let (answer, peak) = allocations::peak(|| match request.try_returned(expected) {
                Ok(answer) => answer,
                Err(_) => panic!("funded request must admit small SDK answer"),
            });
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
                jsonrpsee::types::error::OVERSIZED_RESPONSE_CODE
            );
            let short = response(expected.len() - 1, &id);
            let error = ErrorObjectOwned::from(short.admit(size).unwrap_err());
            assert_eq!(error.code(), jsonrpsee::types::error::OVERSIZED_RESPONSE_CODE);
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
        let value = crate::rpc::Hex(bytes::Bytes::from(vec![7; 64]));
        let success = crate::rpc::ArchiveCallSuccess { success: true, value: value.clone() };
        let empty = crate::rpc::ArchiveCallSuccess {
            success: true,
            value: crate::rpc::Hex(bytes::Bytes::new()),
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
            jsonrpsee::types::error::OVERSIZED_RESPONSE_CODE
        );
    }

    #[tokio::test]
    async fn batch_growth_succeeds_when_credit_is_released_during_wait() {
        let root = Arc::new(Budget::try_new(256 << 10).unwrap());
        let connection = Connection::new(Arc::new(tokio::sync::Semaphore::new(1)), 1);
        let request = Request::admitted(128 << 10, 64, connection, &root).await.unwrap();
        // Completing one element via `try_answer` sets `credit.returned = true`.
        let first = request.try_answer(1024, |output| output.resize(1024, b'a')).unwrap();
        let mut batch = request.writer().await.unwrap();
        // Saturate the remaining root so `append_wait` must block in `Account::completion`.
        let held = root.charge(root.remaining()).unwrap();
        let releaser = tokio::spawn(async move {
            tokio::time::sleep(core::time::Duration::from_millis(20)).await;
            drop(held);
        });
        let payload = vec![b'b'; 64 << 10];
        batch.append_wait(&payload).await.unwrap();
        releaser.await.unwrap();
        assert_eq!(batch.into_bytes().as_ref(), payload.as_slice());
        drop((first, request));
        assert_eq!(root.remaining(), root.limit());
    }

    #[tokio::test(start_paused = true)]
    async fn second_native_batch_element_admits_within_allowance() {
        let maximum = 64 << 10;
        let allowance = Request::allowance(maximum, 0, Rendering::Native);
        let root = Arc::new(Budget::try_new(SMALL_BYTES + allowance).unwrap());
        let connection = Connection::new(Arc::new(tokio::sync::Semaphore::new(1)), 1);
        let request = Request::admitted(maximum, 0, connection, &root).await.unwrap();
        let half = maximum / 2;
        let first = request.answer_async(half, |output| output.resize(half, b'a')).await.unwrap();
        request.trim().await.unwrap();
        request.budget.admit_with(SMALL_BYTES, || true).await.unwrap();
        assert_eq!(root.remaining(), 0);
        drop((first, request));
        assert_eq!(root.remaining(), root.limit());
    }
}
