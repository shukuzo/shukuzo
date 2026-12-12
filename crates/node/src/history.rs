//! History served to peers: the protocol that answers a file range's changes file in parts, its
//! name, the DHT key complete archives provide it under, and the one task that answers it.
//!
//! A request is SCALE `(range: u32, offset: u32)`. Its answer is the file's length as a
//! little-endian `u32`, 0 when this node does not hold the range whole, then the file's bytes from
//! `offset`, at most [`FILE_BYTES`] of them.

use core::hash::BuildHasherDefault;
use core::time::Duration;
use std::collections::HashSet;
use std::hash::DefaultHasher;
use std::sync::Arc;

use futures::channel::oneshot;
use futures::stream::FuturesUnordered;
use futures::{FutureExt as _, StreamExt as _};
use parity_scale_codec::DecodeAll as _;
use sc_network::request_responses::{IncomingRequest, OutgoingResponse};
use sc_network::service::traits::NetworkService;
use sc_network::{KademliaKey, Litep2pNetworkBackend, NetworkBackend, ProtocolName};
use shukuzo_core::block::Block;
use shukuzo_store::{Pin, Store, StoreError};
use sp_core::H256;

/// The most file bytes one answer carries.
const FILE_BYTES: u64 = 2 * 1024 * 1024;
/// The longest answer: the file's `u32` length, then the most file bytes.
const ANSWER_BYTES: u64 = 4 + FILE_BYTES;
/// A request's two `u32`s.
const REQUEST_BYTES: u64 = 8;
/// How long a requester waits for one answer.
const TIMEOUT: Duration = Duration::from_secs(10);

/// The protocol's name on the chain whose genesis is `genesis`, in the SDK's form.
pub(crate) fn protocol(genesis: &H256, fork: Option<&str>) -> ProtocolName {
    let genesis = hex::encode(genesis);
    ProtocolName::from(match fork {
        Some(fork) => format!("/{genesis}/{fork}/shukuzo/history/1"),
        None => format!("/{genesis}/shukuzo/history/1"),
    })
}

/// The DHT key under which complete archives provide `protocol`.
pub(crate) fn key(protocol: &ProtocolName) -> KademliaKey {
    KademliaKey::new(&sp_core::hashing::blake2_256(protocol.as_bytes()))
}

/// Starts providing `protocol` when `store` is a complete archive, one that keeps every state
/// and holds history from genesis on: the node peers look up to fetch history.
pub(crate) fn provide(
    store: &Store,
    network: &dyn NetworkService,
    protocol: &ProtocolName,
) -> Result<(), StoreError> {
    if store.pruning().states.is_none() && store.first_history_point()? == 0 {
        network.start_providing(key(protocol));
    }
    Ok(())
}

/// The protocol's configuration and the queue its requests arrive on, one place per peer as the
/// SDK block handler sizes its own.
pub(crate) fn config(
    protocol: ProtocolName,
    peer_places: usize,
) -> (
    <Litep2pNetworkBackend as NetworkBackend<Block, H256>>::RequestResponseProtocolConfig,
    async_channel::Receiver<IncomingRequest>,
) {
    let (queue, requests) = async_channel::bounded(peer_places.max(1));
    let config = <Litep2pNetworkBackend as NetworkBackend<Block, H256>>::request_response_config(
        protocol,
        Vec::new(),
        REQUEST_BYTES,
        ANSWER_BYTES,
        TIMEOUT,
        Some(queue),
    );
    (config, requests)
}

/// Answers requests until the network ends. A peer has at most one answer in flight: its next
/// request is refused until the network reports that answer written or dropped.
pub(crate) async fn serve(store: Arc<Store>, requests: async_channel::Receiver<IncomingRequest>) {
    let mut busy = HashSet::with_hasher(BuildHasherDefault::<DefaultHasher>::new());
    let mut written = FuturesUnordered::new();
    let mut warned = false;
    loop {
        tokio::select! {
            biased;
            Some(peer) = written.next() => {
                let _ = busy.remove(&peer);
            }
            request = requests.recv() => {
                let Ok(IncomingRequest { peer, payload, pending_response }) = request else {
                    return;
                };
                // reason: a dropped response refuses the request (sc-network
                // request_responses.rs:226-232).
                if busy.contains(&peer) {
                    continue;
                }
                let Ok((range, offset)) = <(u32, u32)>::decode_all(&mut payload.as_slice()) else {
                    continue;
                };
                let (result, sent_feedback) = match answer(&store, range, offset, &mut warned) {
                    Ok(answer) => {
                        let (sent, place) = oneshot::channel();
                        let _ = busy.insert(peer);
                        written.push(place.map(move |_| peer));
                        (Ok(answer), Some(sent))
                    }
                    Err(error) => {
                        tracing::debug!(
                            target: "shukuzo::serve", %peer, range, offset, %error, "History refused"
                        );
                        (Err(()), None)
                    }
                };
                let response = OutgoingResponse { result, reputation_changes: Vec::new(), sent_feedback };
                // reason: a requester that left no longer waits, and the dropped feedback frees
                // its place.
                pending_response.send(response).unwrap_or(());
            }
        }
    }
}

/// The answer to `(range, offset)`: the length of the range's changes file, then its bytes from
/// `offset`, as many as [`count`] gives.
fn answer(
    store: &Store,
    range: u32,
    offset: u32,
    warned: &mut bool,
) -> Result<Vec<u8>, StoreError> {
    let Some((file, length)) = held(store, range, warned) else {
        return Ok(Vec::from(0_u32.to_le_bytes()));
    };
    let mut answer = vec![0; size_of::<u32>() + count(length, offset)];
    // reason: the answer was sized to the length and the bytes after it.
    let (head, bytes) = answer.split_first_chunk_mut().expect("an answer holds its length");
    *head = length.to_le_bytes();
    file.read_at(u64::from(offset), bytes)?;
    Ok(answer)
}

/// The file bytes an answer from `offset` carries of a file of `length` bytes.
fn count(length: u32, offset: u32) -> usize {
    let count = u64::from(length.saturating_sub(offset)).min(FILE_BYTES);
    usize::try_from(count).expect("2 MiB fits in usize")
}

/// The range's changes file and its length, when this store holds it whole and the length fits
/// the answer's `u32`; a longer file is warned of once and answered as not held.
fn held(store: &Store, range: u32, warned: &mut bool) -> Option<(Pin<'static>, u32)> {
    let file = store.history_file(range)?;
    match u32::try_from(file.file().bytes()) {
        Ok(length) => Some((file, length)),
        Err(_) => {
            if !core::mem::replace(warned, true) {
                crate::cli::logging::event::Serving::Unserved { range, bytes: file.file().bytes() }
                    .emit();
            }
            None
        }
    }
}

#[cfg(test)]
mod tests;
