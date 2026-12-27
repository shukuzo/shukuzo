//! The one way out of a connection for what its subscriptions write themselves: a text is charged
//! from before it is written until the socket has taken it.

use std::borrow::Cow;
use std::io;
use std::sync::Arc;

use jsonrpsee::Extensions;
use jsonrpsee::types::{SubscriptionId, SubscriptionPayload, SubscriptionResponse};
use serde::Serialize;
use shukuzo_core::memory::{Budget, Charge};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc};

use crate::rpc::answer;
use crate::rpc::server::connection::ChargedChunk;

/// What the queued texts of a connection take before the next one waits. A longer text is queued
/// alone.
pub(crate) const ROOM_BYTES: usize = 256 << 10;

/// The unused bytes a queued page may keep.
const SLACK_BYTES: usize = 64;

/// What a queued page takes beside its bytes.
const PAGE_BYTES: usize = size_of::<ChargedChunk>() + size_of::<Text>();

/// Where the subscriptions of one connection write.
pub(crate) struct Outlet {
    root: Arc<Budget>,
    room: Arc<Semaphore>,
    texts: mpsc::UnboundedSender<Text>,
    /// Told where a text can never have its memory, which ends the connection.
    refused: Arc<Notify>,
}

/// A whole notification; the last one of a page has the page's room until it leaves the queue.
#[clippy::has_significant_drop]
pub(crate) struct Text {
    pub bytes: bytes::Bytes,
    #[expect(dead_code, reason = "the drop returns the room")]
    pub room: Option<OwnedSemaphorePermit>,
}

/// The bytes that texts take alone, which do not fit a place.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct TooLong(pub usize);

/// Room for texts, charged before they are written.
#[clippy::has_significant_drop]
pub(crate) struct Place {
    outlet: Arc<Outlet>,
    page: Vec<u8>,
    ends: Vec<usize>,
    charge: Charge,
    room: OwnedSemaphorePermit,
}

impl Outlet {
    /// The outlet of a connection, and what it drains.
    pub(crate) fn new(
        root: Arc<Budget>,
        refused: Arc<Notify>,
    ) -> (Arc<Self>, mpsc::UnboundedReceiver<Text>) {
        let (texts, receiver) = mpsc::unbounded_channel();
        let outlet = Self { root, room: Arc::new(Semaphore::new(ROOM_BYTES)), texts, refused };
        (Arc::new(outlet), receiver)
    }

    pub(crate) const fn root(&self) -> &Arc<Budget> {
        &self.root
    }

    /// A place for `bytes` of texts, once the connection and the process have room for them and
    /// for the `beside` bytes they are written from; none where the connection is gone or ends.
    pub(crate) async fn reserve(self: &Arc<Self>, bytes: usize, beside: usize) -> Option<Place> {
        let reserved = async {
            let share = bytes.min(ROOM_BYTES);
            let room = Arc::clone(&self.room).acquire_many_owned(permits(share)).await;
            let room = room.expect("no path closes the room of an outlet");
            let others = ROOM_BYTES - share - self.room.available_permits();
            let held = bytes.saturating_add(PAGE_BYTES).saturating_add(beside);
            let Ok(charge) = self.root.charge_wait_beside(others, held).await else {
                self.refused.notify_one();
                return None;
            };
            let page = Vec::with_capacity(bytes);
            Some(Place { outlet: Arc::clone(self), page, ends: Vec::new(), charge, room })
        };
        tokio::select! {
            biased;
            () = self.texts.closed() => None,
            place = reserved => place,
        }
    }

    /// Completes once every text left the queue.
    pub(crate) async fn drained(&self) {
        let _whole_guard = self.room.acquire_many(permits(ROOM_BYTES)).await;
    }
}

impl Place {
    /// Adds the notifications of all `results`, or none where they do not fit.
    pub(crate) fn write<T: Serialize>(
        &mut self,
        method: &str,
        id: &SubscriptionId<'_>,
        results: &[T],
    ) -> Result<(), TooLong> {
        let (start, texts) = (self.page.len(), self.ends.len());
        let mut length = start;
        for result in results {
            let limit = self.page.capacity().saturating_sub(further_bytes(self.ends.len() + 1));
            let mut writer = Bounded { page: &mut self.page, length, limit };
            let payload = SubscriptionPayload { subscription: id.clone(), result };
            let notification = SubscriptionResponse::new(Cow::Borrowed(method), payload);
            serde_json::to_writer(&mut writer, &notification)
                .expect("every notification serializes to JSON");
            length = writer.length;
            self.ends.push(length);
        }
        if length > self.page.len() {
            self.page.truncate(start);
            self.ends.truncate(texts);
            return Err(TooLong(length - start + further_bytes(results.len())));
        }
        Ok(())
    }

    /// Queues the texts and returns the room they do not take; false where nobody takes them.
    pub(crate) fn send(self) -> bool {
        let Self { outlet, mut page, ends, mut charge, mut room } = self;
        drop(room.split(room.num_permits().saturating_sub(page.len())));
        let (mut room, last) = (Some(room), page.len());
        if page.capacity() > page.len() + SLACK_BYTES {
            page.shrink_to_fit();
        }
        let kept = page.capacity() + PAGE_BYTES + further_bytes(ends.len());
        charge.shrink(charge.bytes().saturating_sub(kept));
        let page = bytes::Bytes::from_owner(ChargedChunk { bytes: page, charge });
        let mut start = 0;
        for end in ends {
            let bytes = page.slice(start..end);
            start = end;
            let room = if end == last { room.take() } else { None };
            if outlet.texts.send(Text { bytes, room }).is_err() {
                return false;
            }
        }
        true
    }
}

fn permits(bytes: usize) -> u32 {
    u32::try_from(bytes).expect("the room is counted in 32 bits")
}

/// What the texts of a page take in the queue beside the first.
const fn further_bytes(texts: usize) -> usize {
    texts.saturating_sub(1) * size_of::<Text>()
}

/// Writes to a page up to `limit` and counts the rest.
struct Bounded<'page> {
    page: &'page mut Vec<u8>,
    length: usize,
    limit: usize,
}

impl io::Write for Bounded<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.length += buf.len();
        if self.length <= self.limit {
            self.page.extend_from_slice(buf);
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// The bytes of a notification of `method` to `id` beside its result.
pub(crate) fn envelope(method: &str, id: &SubscriptionId<'_>) -> usize {
    let empty = SubscriptionPayload { subscription: id.clone(), result: "" };
    let whole = answer::length(&SubscriptionResponse::new(Cow::Borrowed(method), empty));
    whole.expect("every subscription id serializes to JSON") - r#""""#.len()
}

/// The outlet of a subscription's caller.
pub(crate) fn of(extensions: &Extensions) -> Arc<Outlet> {
    Arc::clone(extensions.get().expect("every subscriber has an outlet"))
}

#[cfg(test)]
pub(crate) mod tests {
    use futures::FutureExt as _;
    use jsonrpsee::RpcModule;
    use jsonrpsee::core::server::MethodCallback;

    use super::*;

    /// Gives direct test calls to `name` an outlet that forwards texts to the caller's sink.
    pub(crate) fn serve(module: &mut RpcModule<()>, name: &'static str) {
        let Some(MethodCallback::Subscription(subscribe)) = module.remove_method(name) else {
            panic!("{name} is registered");
        };
        let wrapped = MethodCallback::Subscription(Arc::new(
            move |id, params, sink, state, mut extensions| {
                if extensions.get::<Arc<Outlet>>().is_none() {
                    let root = Arc::new(Budget::try_new(usize::MAX).unwrap());
                    let (outlet, mut texts) = Outlet::new(root, Arc::default());
                    let forward = sink.clone();
                    drop(tokio::spawn(async move {
                        // Bound: forwards until the subscriber or the outlet closes.
                        loop {
                            let text = tokio::select! {
                                biased;
                                () = forward.closed() => break,
                                text = texts.recv() => text,
                            };
                            let Some(text) = text else { break };
                            let raw = String::from_utf8(Vec::from(text.bytes.as_ref())).unwrap();
                            let sent = forward.send(raw).await;
                            drop(text);
                            if sent.is_err() {
                                break;
                            }
                        }
                    }));
                    let _ = extensions.insert(outlet);
                }
                subscribe(id, params, sink, state, extensions)
            },
        ));
        let _ = module.verify_and_insert(name, wrapped).unwrap();
    }

    #[tokio::test]
    async fn a_place_takes_the_text_it_was_made_for_and_charges_what_is_queued() {
        let root = Arc::new(Budget::try_new(4 << 20).unwrap());
        let (outlet, mut texts) = Outlet::new(Arc::clone(&root), Arc::default());
        for (id, result) in [
            (SubscriptionId::Num(u64::MAX), String::new()),
            (SubscriptionId::Num(0), "\"".repeat(200)),
            (SubscriptionId::from(String::from("0x\"")), "x".repeat(300 << 10)),
        ] {
            let bytes = envelope("item", &id) + answer::length(&result).unwrap();
            let mut place = outlet.reserve(bytes, 1 << 20).await.unwrap();
            assert_eq!(root.limit() - root.remaining(), bytes + PAGE_BYTES + (1 << 20));
            place.write("item", &id, &[&result]).unwrap();
            assert_eq!(place.write("item", &id, &[&result]), Err(TooLong(bytes)));
            assert!(place.send());
            assert_eq!(root.limit() - root.remaining(), bytes + PAGE_BYTES);
            let text = texts.recv().await.unwrap();
            let (id, result) = (serde_json::json!(id), serde_json::json!(result));
            let envelope = r#"{"jsonrpc":"2.0","method":"item","params":{"subscription":"#;
            assert_eq!(text.bytes, format!(r#"{envelope}{id},"result":{result}}}}}"#));
            drop(text);
            assert_eq!(root.remaining(), root.limit());
        }
    }

    #[tokio::test]
    async fn a_text_longer_than_the_budget_ends_its_connection() {
        let (root, refused) = (Arc::new(Budget::try_new(1 << 20).unwrap()), Arc::default());
        let (outlet, _texts) = Outlet::new(root, Arc::clone(&refused));
        assert!(outlet.reserve(2 << 20, 0).await.is_none());
        refused.notified().now_or_never().unwrap();
    }

    #[tokio::test]
    async fn a_connection_that_holds_texts_leaves_the_small_reserve_and_its_room_runs_out() {
        let root = crate::rpc::server::root_budget(32 << 20).unwrap();
        let (outlet, mut texts) = Outlet::new(Arc::clone(&root), Arc::default());
        let (id, result) = (SubscriptionId::Num(1), "x".repeat(ROOM_BYTES));
        let long = envelope("item", &id) + answer::length(&result).unwrap();
        assert!(outlet.reserve(long, 0).await.unwrap().send());
        let mut place = outlet.reserve(long, 0).await.unwrap();
        place.write("item", &id, &[result]).unwrap();
        assert!(place.send());
        let mut next = Box::pin(outlet.reserve(1, 0));
        assert!(futures::poll!(&mut next).is_pending(), "a long text fills the room");
        drop(texts.recv().await);
        let _next = next.await.unwrap();

        let held = outlet.reserve(crate::rpc::server::SMALL_CREDIT_BYTES, 0).await.unwrap();
        let reserve = shukuzo_workers::budget::SMALL_RESERVE_BYTES;
        let _others = root.charge(root.remaining() - reserve).unwrap();
        assert!(outlet.reserve(1, 0).now_or_never().is_none());
        drop(held);
        assert!(outlet.reserve(1, 0).now_or_never().unwrap().is_some());
    }

    #[tokio::test]
    async fn draining_or_sibling_room_waits_instead_of_ending_the_connection() {
        let (limit, refused) = (256 << 10, Arc::default());
        let root = Arc::new(Budget::try_new(limit).unwrap());
        let (outlet, mut texts) = Outlet::new(Arc::clone(&root), Arc::clone(&refused));
        let (id, payload) = (SubscriptionId::Num(1), "x".repeat(120 << 10));
        let bytes = envelope("item", &id) + answer::length(&payload).unwrap();
        let mut first = outlet.reserve(bytes, 0).await.unwrap();
        first.write("item", &id, &[&payload]).unwrap();
        assert!(first.send());
        let rest = root.charge(root.remaining()).unwrap();
        let mut second = Box::pin(outlet.reserve(64 << 10, 0));
        assert!(futures::poll!(&mut second).is_pending(), "waits for draining texts");
        assert!(refused.notified().now_or_never().is_none());
        drop(texts.recv().await);
        drop(rest);
        assert!(second.await.is_some());
    }
}
