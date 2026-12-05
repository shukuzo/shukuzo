//! The test support the node's tests share, checked where it runs: log capture and the
//! in-process network peer.

use core::sync::atomic::{AtomicUsize, Ordering};
use shukuzo_test_support::capture::scope;
use shukuzo_test_support::network::{died, peer};
use sp_core::H256;
use std::sync::Arc;
use tracing_subscriber::layer::SubscriberExt as _;

struct Counted(Arc<AtomicUsize>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Counted {
    fn on_event(&self, _: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        let _ = self.0.fetch_add(1, Ordering::Relaxed);
    }
}

fn event() {
    tracing::info!("probe");
}

#[test]
fn an_event_is_captured_when_another_thread_reaches_its_callsite_first() {
    shukuzo_test_utils::process::alone(|| {
        let seen = Arc::new(AtomicUsize::new(0));
        scope(tracing_subscriber::registry().with(Counted(Arc::clone(&seen))), || {
            std::thread::scope(|threads| threads.spawn(event).join().unwrap());
            event();
        });
        assert_eq!(seen.load(Ordering::Relaxed), 1);
    });
}

#[tokio::test]
async fn peer_wait_fails_when_an_essential_task_ends() {
    const END: core::time::Duration = core::time::Duration::from_secs(10);
    let peer = peer(&H256::zero());
    let (end, ended) = tokio::sync::oneshot::channel();
    peer.spawn("ending-peer", async move { ended.await.unwrap() });
    let waiting = died(&peer, []);
    futures::pin_mut!(waiting);
    assert!(futures::poll!(waiting.as_mut()).is_pending());
    end.send(()).unwrap();
    let error = tokio::time::timeout(END, waiting).await.unwrap();
    assert!(error.contains("Essential task failed"), "{error}");
    assert!(error.contains(&peer.network().local_peer_id().to_base58()), "{error}");
}
