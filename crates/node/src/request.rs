use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use parity_scale_codec::Encode as _;
use prost_sdk::encoding::{self, DecodeContext, WireType};
use prost_sdk::{DecodeError, Message as _};
use sc_network::request_responses::OutboundFailure;
use sc_network::{PeerId, ProtocolName, ReputationChange, RequestFailure};
use sc_network_common::sync::message::{
    BlockAttributes, BlockData, BlockRequest, Direction, FromBlock,
};
use sc_network_sync::block_relay_protocol::{BlockDownloader, BlockResponseError};
use shukuzo_core::block::{Block, Header};
use shukuzo_core::memory::Budget;
use shukuzo_core::scale::{self, ScaleError};
use shukuzo_store::execution::Requests;
use sp_blockchain::HeaderBackend as _;

pub(crate) mod rep;

/// Sync's classification of a failed request: any reputation penalty, whether sync disconnects
/// its peer on the block-announce protocol (cacb431 engine.rs:995-1036), and whether the peer may
/// recover from the failure.
pub(crate) struct Penalty {
    pub change: Option<ReputationChange>,
    pub disconnect: bool,
    pub transient: bool,
}

pub(crate) fn failed(failure: &RequestFailure) -> Penalty {
    let change = match failure {
        RequestFailure::Network(OutboundFailure::Timeout) => Some(rep::TIMEOUT),
        RequestFailure::Refused => Some(rep::REFUSED),
        RequestFailure::Network(OutboundFailure::Io(_)) => Some(rep::IO),
        RequestFailure::Network(OutboundFailure::UnsupportedProtocols) => Some(rep::BAD_PROTOCOL),
        RequestFailure::Network(
            OutboundFailure::DialFailure | OutboundFailure::ConnectionClosed,
        )
        | RequestFailure::NotConnected
        | RequestFailure::UnknownProtocol
        | RequestFailure::Obsolete => None,
    };
    let disconnect = !matches!(failure, RequestFailure::UnknownProtocol | RequestFailure::Obsolete);
    let transient = matches!(
        failure,
        RequestFailure::Refused
            | RequestFailure::NotConnected
            | RequestFailure::Network(
                OutboundFailure::Timeout
                    | OutboundFailure::DialFailure
                    | OutboundFailure::ConnectionClosed
                    | OutboundFailure::Io(_)
            )
    );
    Penalty { change, disconnect, transient }
}

pub(crate) fn punish<R: FnOnce(PeerId, ReputationChange), D: FnOnce(PeerId)>(
    report: R,
    disconnect: D,
    peer: &PeerId,
    penalty: &Penalty,
) {
    if let Some(change) = penalty.change {
        report(*peer, change);
    }
    if penalty.disconnect {
        disconnect(*peer);
    }
}

/// What a connected peer's last answer says of it, the least asked first: a new peer is tried
/// once before those that served, and one whose last answer was empty or failed waits until no
/// other has room.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub enum Peer {
    #[default]
    Unasked,
    /// Its last answer was accepted after `latency`; `allowed` requests may be in flight to it at
    /// once, a number that no longer grows once it was `full`.
    Served {
        latency: Duration,
        allowed: usize,
        full: bool,
    },
    Failed,
}

impl Peer {
    /// Its answer after `elapsed` was accepted.
    pub(crate) fn accepted(&mut self, elapsed: Duration, timeout: Duration) {
        let full = matches!(self, Self::Served { latency: _, allowed: _, full: true });
        let held = self.allowed();
        let allowed = if full { held } else { allowed(held, elapsed, timeout) };
        *self = Self::Served { latency: elapsed, allowed, full };
    }

    /// It refused a request while `flying` others are in flight: they fill its queue. One more
    /// would be refused again, and each refusal spends one of the few sends a request has.
    pub(crate) fn full(&mut self, flying: usize) {
        if let Self::Served { latency: _, allowed, full } = self {
            *allowed = (*allowed).min(flying);
            *full = true;
        }
    }

    /// The requests that may be in flight to it at once.
    pub(crate) fn allowed(self) -> usize {
        match self {
            Self::Unasked | Self::Failed => 1,
            Self::Served { latency: _, allowed, full: _ } => allowed,
        }
    }

    /// Its place in the order with one more request beside the `flying` ones: a peer that served
    /// counts as its queue would answer the last of them.
    fn beside(self, flying: usize) -> Self {
        match self {
            Self::Served { latency, allowed, full } => {
                let due = u32::try_from(flying + 1).unwrap_or(u32::MAX);
                Self::Served { latency: latency.saturating_mul(due), allowed, full }
            }
            Self::Unasked | Self::Failed => self,
        }
    }
}

/// The requests that may be in flight at once to a peer `allowed` so many, once its answer after
/// `elapsed` was accepted: one more where that took less than an eighth of the protocol's
/// `timeout`. The answers under way at that point raise it too, so its queue takes up to a
/// quarter of the timeout, and a connection that becomes slower still answers in time.
pub(crate) fn allowed(allowed: usize, elapsed: Duration, timeout: Duration) -> usize {
    allowed + usize::from(elapsed < timeout / 8)
}

/// The peer of `connected` to ask first, of those `flying` gives the number of requests in flight
/// for: among the peers that served, the one whose queue would answer soonest.
pub(crate) fn select_peer<F: Fn(&PeerId, Peer) -> Option<usize>>(
    connected: &crate::fetch::Connected,
    flying: F,
) -> Option<PeerId> {
    connected
        .iter()
        .filter_map(|(id, &peer)| flying(id, peer).map(|flying| (peer.beside(flying), *id)))
        .min()
        .map(|(_, id)| id)
}

// The received bytes, protobuf fields and extracted blocks each have the SDK response budget:
// at most three times 16 MiB, or 48 MiB, while converting one response.
pub(crate) const RESPONSE_MEMORY: usize = 16 * 1024 * 1024;

const _: () = assert!(
    sc_network::MAX_RESPONSE_SIZE == 16 * 1024 * 1024,
    "the response memory budget matches the SDK maximum response size",
);

/// Transient holds belong to their requests; expiry never changes a durable send count.
pub(crate) struct Backoff<K> {
    until: BTreeMap<K, tokio::time::Instant>,
}

impl<K> Backoff<K> {
    const DEFAULT: Self = Self { until: BTreeMap::new() };
}

impl<K> Default for Backoff<K> {
    fn default() -> Self {
        Self::DEFAULT
    }
}

impl<K: Ord> Backoff<K> {
    pub(crate) fn held(&self) -> impl Iterator<Item = &K> {
        self.until.keys()
    }

    pub(crate) fn pending(&self) -> bool {
        !self.until.is_empty()
    }

    pub(crate) async fn lapsed(&self) {
        match self.until.values().min() {
            Some(until) => tokio::time::sleep_until(*until).await,
            None => core::future::pending().await,
        }
    }

    /// The caller supplies the configured timeout less the request's elapsed send time.
    pub(crate) fn hold(&mut self, key: K, remaining: Duration) {
        let now = tokio::time::Instant::now();
        let _ = self.until.insert(key, now + remaining);
    }

    pub(crate) fn expired(&mut self) -> Vec<K> {
        let now = tokio::time::Instant::now();
        self.until.extract_if(.., |_, until| *until <= now).map(|(key, _)| key).collect()
    }

    pub(crate) fn retain<F: FnMut(&K) -> bool>(&mut self, mut keep: F) {
        self.until.retain(|key, _| keep(key));
    }

    pub(crate) fn remove(&mut self, key: &K) {
        let _ = self.until.remove(key);
    }
}

/// One block decoded from a native block response under the response's shared memory budget.
pub(crate) struct Decoded {
    pub hash: Option<sp_core::H256>,
    pub header: Option<Header>,
    pub body: Vec<Vec<u8>>,
    pub justifications: Option<sp_runtime::Justifications>,
}

/// Descending headers linked to each other, with their sender and its response time. Their
/// connection to a trusted child and their bodies' commitments remain the consuming
/// `Ancestry::push` transition's work.
pub(crate) struct Linked {
    peer: PeerId,
    elapsed: Duration,
    blocks: BlockBodies,
}

type BlockBodies = Vec<(Header, Vec<Vec<u8>>)>;

impl Linked {
    pub(crate) fn try_new(
        peer: &PeerId,
        elapsed: Duration,
        blocks: Vec<Decoded>,
    ) -> Result<Self, ReputationChange> {
        let mut linked: Vec<(Header, Vec<Vec<u8>>)> = Vec::with_capacity(blocks.len());
        for block in blocks {
            let Some(header) = block.header else { return Err(rep::BAD_RESPONSE) };
            if let Some((child, _)) = linked.last()
                && (child.number.checked_sub(1) != Some(header.number)
                    || child.parent_hash != header.hash())
            {
                return Err(rep::VERIFICATION_FAIL);
            }
            linked.push((header, block.body));
        }
        Ok(Self { peer: *peer, elapsed, blocks: linked })
    }

    pub(crate) fn into_blocks(self) -> (PeerId, Duration, BlockBodies) {
        (self.peer, self.elapsed, self.blocks)
    }
}

fn response_budget() -> Budget {
    Budget::try_new(RESPONSE_MEMORY).expect("the SDK response budget is positive")
}

fn spend(memory: &mut Budget, bytes: usize) -> Result<(), BlockResponseError> {
    let Ok(()) = memory.spend(bytes) else {
        return Err(BlockResponseError::ExtractionFailed(String::from(
            "response decoding exceeds its memory budget",
        )));
    };
    Ok(())
}

fn scale_error(error: ScaleError) -> BlockResponseError {
    let message = match error {
        ScaleError::Decode(source) => format!("{source}"),
        ScaleError::UnexpectedBytes { count: _ } => String::from("trailing SCALE data"),
    };
    BlockResponseError::ExtractionFailed(message)
}

fn decode_prefix<T: parity_scale_codec::Decode>(
    bytes: &mut &[u8],
    memory: &mut Budget,
) -> Result<T, BlockResponseError> {
    scale::decode_prefix_with(bytes, |used| spend(memory, used), scale_error)
}

fn decode_retained<T: parity_scale_codec::Decode>(
    bytes: &[u8],
    memory: &mut Budget,
) -> Result<T, BlockResponseError> {
    scale::decode_all_with(bytes, |used| spend(memory, used), scale_error)
}

/// Decodes a native block response's requested fields under one response memory budget.
pub(crate) fn decode_blocks(
    bytes: &[u8],
    maximum: u32,
    fields: BlockAttributes,
) -> Result<Vec<Decoded>, ReputationChange> {
    let response = match block_response(bytes, maximum) {
        Ok(response) => response,
        Err(BlockResponseError::ExtractionFailed(_)) => return Err(rep::NOT_REQUESTED),
        Err(BlockResponseError::DecodeFailed(_)) => return Err(rep::BAD_MESSAGE),
    };
    let mut memory = response_budget();
    if spend(&mut memory, response.blocks.len() * size_of::<Decoded>()).is_err() {
        return Err(rep::BAD_MESSAGE);
    }
    let mut decoded = Vec::with_capacity(response.blocks.len());
    for mut block in response.blocks {
        let header = if fields.contains(BlockAttributes::HEADER) {
            if block.header.is_empty() {
                return Err(rep::BAD_RESPONSE);
            }
            let Ok(header) = decode_retained(&block.header, &mut memory) else {
                return Err(rep::BAD_MESSAGE);
            };
            Some(header)
        } else {
            None
        };
        let hash = if !fields.contains(BlockAttributes::HEADER)
            && fields.contains(BlockAttributes::JUSTIFICATION)
        {
            let Ok(hash) = decode_retained(&block.hash, &mut memory) else {
                return Err(rep::BAD_MESSAGE);
            };
            Some(hash)
        } else {
            None
        };
        let body = if fields.contains(BlockAttributes::BODY) {
            decode_body(&mut block, &mut memory)?
        } else {
            Vec::new()
        };
        let justifications = if fields.contains(BlockAttributes::JUSTIFICATION) {
            decode_justifications(&mut block, &mut memory)?
        } else {
            None
        };
        decoded.push(Decoded { hash, header, body, justifications });
    }
    Ok(decoded)
}

fn decode_body(
    block: &mut sc_network_sync::BlockData,
    memory: &mut Budget,
) -> Result<Vec<Vec<u8>>, ReputationChange> {
    if spend(memory, block.body.capacity() * size_of::<Vec<u8>>()).is_err() {
        return Err(rep::BAD_MESSAGE);
    }
    for extrinsic in &block.body {
        if spend(memory, extrinsic.capacity()).is_err() {
            return Err(rep::BAD_MESSAGE);
        }
    }
    Ok(core::mem::take(&mut block.body))
}

/// A served block's justifications, taken out of `block`; a peer that does not support multiple
/// justifications sends GRANDPA's alone, as sync maps it (`chain_sync.rs`
/// `legacy_justification_mapping`).
fn decode_justifications(
    block: &mut sc_network_sync::BlockData,
    memory: &mut Budget,
) -> Result<Option<sp_runtime::Justifications>, ReputationChange> {
    if !block.justifications.is_empty() {
        let Ok(multiple) = decode_retained(&block.justifications, memory) else {
            return Err(rep::BAD_MESSAGE);
        };
        return Ok(Some(multiple));
    }
    if !block.justification.is_empty() || block.is_empty_justification {
        let proof = core::mem::take(&mut block.justification);
        if spend(memory, proof.capacity()).is_err() {
            return Err(rep::BAD_MESSAGE);
        }
        return Ok(Some(sp_runtime::Justifications::from((
            sp_consensus_grandpa::GRANDPA_ENGINE_ID,
            proof,
        ))));
    }
    Ok(None)
}

pub(crate) fn state_response(bytes: &[u8]) -> Result<sc_network_sync::StateResponse, DecodeError> {
    let mut response = sc_network_sync::StateResponse::default();
    let mut remaining = bytes;
    // Bound: each pass decodes a protobuf key and skips or merges its field from `remaining` until empty or decoding fails.
    while !remaining.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut remaining)?;
        // reason: proof requests never use entries; decoding them would allocate records that
        // cannot contribute to the state root.
        if tag == 1 {
            encoding::check_wire_type(WireType::LengthDelimited, wire)?;
            encoding::skip_field(wire, tag, &mut remaining, DecodeContext::default())?;
        } else {
            response.merge_field(tag, wire, &mut remaining, DecodeContext::default())?;
        }
    }
    Ok(response)
}

pub(crate) fn block_response(
    bytes: &[u8],
    maximum: u32,
) -> Result<sc_network_sync::BlockResponse, BlockResponseError> {
    admit_blocks(bytes, maximum)?;
    sc_network_sync::BlockResponse::decode(bytes).map_err(|error| undecodable(&error))
}

fn undecodable(error: &DecodeError) -> BlockResponseError {
    BlockResponseError::DecodeFailed(format!("{error}"))
}

fn vector_bytes<T>(count: usize) -> usize {
    count.saturating_mul(2 * size_of::<T>())
}

/// Refuses a response of more than `maximum` blocks, or one whose decoded records would exceed
/// the response's memory, in one pass over its top-level fields before anything is decoded.
fn admit_blocks(bytes: &[u8], maximum: u32) -> Result<(), BlockResponseError> {
    let mut memory = response_budget();
    if bytes.len() > RESPONSE_MEMORY {
        return Err(BlockResponseError::ExtractionFailed(String::from(
            "response exceeds the SDK byte limit",
        )));
    }
    let mut count = 0;
    let mut remaining = bytes;
    // Bound: each pass decodes a protobuf key and consumes a block or skips a field from `remaining` until empty, `maximum` is exceeded, or decoding fails.
    while !remaining.is_empty() {
        let (tag, wire) =
            encoding::decode_key(&mut remaining).map_err(|error| undecodable(&error))?;
        if tag == 1 {
            encoding::check_wire_type(WireType::LengthDelimited, wire)
                .map_err(|error| undecodable(&error))?;
            count += 1;
            if count > maximum {
                return Err(BlockResponseError::ExtractionFailed(format!(
                    "more than {maximum} blocks"
                )));
            }
            let length = prost_sdk::decode_length_delimiter(&mut remaining)
                .map_err(|error| undecodable(&error))?;
            #[expect(
                clippy::disallowed_methods,
                reason = "the error owns a String, and a split is made for every block of a response"
            )]
            let (block, rest) = remaining
                .split_at_checked(length)
                .ok_or_else(|| undecodable(&DecodeError::new("buffer underflow")))?;
            remaining = rest;
            admit_block_fields(block, &mut memory)?;
        } else {
            encoding::skip_field(wire, tag, &mut remaining, DecodeContext::default())
                .map_err(|error| undecodable(&error))?;
        }
    }
    let count = usize::try_from(count).expect("a block count fits in the address space");
    spend(&mut memory, vector_bytes::<sc_network_sync::BlockData>(count))
}

/// The protobuf field number of a block's body in the SDK's block response.
const BODY_FIELD: u32 = 3;

/// The protobuf field number of a block's indexed body in the SDK's block response.
const INDEXED_BODY_FIELD: u32 = 9;

/// Charges the memory one block's fields keep, against the response's budget.
fn admit_block_fields(mut block: &[u8], memory: &mut Budget) -> Result<(), BlockResponseError> {
    let (mut body, mut indexed_body) = (0, 0);
    // Bound: each pass decodes a protobuf key and consumes or skips a field from `block` until empty, the response budget is exceeded, or decoding fails.
    while !block.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut block).map_err(|error| undecodable(&error))?;
        if matches!(tag, 1..=6 | 8..=9) {
            encoding::check_wire_type(WireType::LengthDelimited, wire)
                .map_err(|error| undecodable(&error))?;
            let length = prost_sdk::decode_length_delimiter(&mut block)
                .map_err(|error| undecodable(&error))?;
            #[expect(
                clippy::disallowed_methods,
                reason = "the error owns a String, and a split is made for every field of a block"
            )]
            let (_, rest) = block
                .split_at_checked(length)
                .ok_or_else(|| undecodable(&DecodeError::new("buffer underflow")))?;
            block = rest;
            // Duplicate scalar fields replace their bytes. Charging every occurrence also
            // covers their retained capacity when a later occurrence is shorter.
            spend(memory, length.max(8))?;
            body += usize::from(tag == BODY_FIELD);
            indexed_body += usize::from(tag == INDEXED_BODY_FIELD);
        } else {
            encoding::skip_field(wire, tag, &mut block, DecodeContext::default())
                .map_err(|error| undecodable(&error))?;
        }
    }
    spend(memory, vector_bytes::<Vec<u8>>(body))?;
    spend(memory, vector_bytes::<Vec<u8>>(indexed_body))
}

fn extract_blocks(
    request: &BlockRequest<Block>,
    response: sc_network_sync::BlockResponse,
) -> Result<Vec<BlockData<Block>>, BlockResponseError> {
    let mut memory = response_budget();
    spend(&mut memory, response.blocks.len() * size_of::<BlockData<Block>>())?;
    let mut blocks = Vec::with_capacity(response.blocks.len());
    for block in response.blocks {
        let hash = decode_prefix(&mut block.hash.as_slice(), &mut memory)?;
        let header = if block.header.is_empty() {
            None
        } else {
            Some(decode_prefix(&mut block.header.as_slice(), &mut memory)?)
        };
        let body = if request.fields.contains(BlockAttributes::BODY) {
            spend(&mut memory, block.body.len() * size_of::<sp_runtime::OpaqueExtrinsic>())?;
            let mut body = Vec::with_capacity(block.body.len());
            for extrinsic in &block.body {
                body.push(decode_prefix(&mut extrinsic.as_slice(), &mut memory)?);
            }
            Some(body)
        } else {
            None
        };
        let indexed_body = if request.fields.contains(BlockAttributes::INDEXED_BODY) {
            spend(&mut memory, block.indexed_body.capacity() * size_of::<Vec<u8>>())?;
            for item in &block.indexed_body {
                spend(&mut memory, item.capacity())?;
            }
            Some(block.indexed_body)
        } else {
            None
        };
        let receipt = if block.receipt.is_empty() {
            None
        } else {
            spend(&mut memory, block.receipt.capacity())?;
            Some(block.receipt)
        };
        let message_queue = if block.message_queue.is_empty() {
            None
        } else {
            spend(&mut memory, block.message_queue.capacity())?;
            Some(block.message_queue)
        };
        let justification = if !block.justification.is_empty() {
            spend(&mut memory, block.justification.capacity())?;
            Some(block.justification)
        } else if block.is_empty_justification {
            Some(Vec::new())
        } else {
            None
        };
        let justifications = if block.justifications.is_empty() {
            None
        } else {
            Some(decode_retained(&block.justifications, &mut memory)?)
        };
        blocks.push(BlockData::<Block> {
            hash,
            header,
            body,
            indexed_body,
            receipt,
            message_queue,
            justification,
            justifications,
        });
    }
    consecutive(request, &blocks)?;
    Ok(blocks)
}

/// The highest block number a peer is believed. Chain sync adds to the numbers peers give without
/// checking the sum, and no chain comes near this one.
pub(crate) const HIGHEST: u32 = u32::MAX / 2;

/// Checks that the headers of `blocks` start at the block `request` is from and go on in its
/// direction without a gap, none above `HIGHEST`.
pub(crate) fn consecutive(
    request: &BlockRequest<Block>,
    blocks: &[BlockData<Block>],
) -> Result<(), BlockResponseError> {
    let mut last = None::<u32>;
    for header in blocks.iter().filter_map(|block| block.header.as_ref()) {
        let number = header.number;
        let follows = match (last, &request.direction, &request.from) {
            (None, _, FromBlock::Hash(hash)) => header.hash() == *hash,
            (None, _, FromBlock::Number(first)) => number == *first,
            (Some(last), Direction::Ascending, _) => last + 1 == number,
            (Some(last), Direction::Descending, _) => last.checked_sub(1) == Some(number),
        };
        if !follows || number > HIGHEST {
            return Err(BlockResponseError::ExtractionFailed(format!(
                "block {number} is not the one asked for in its place"
            )));
        }
        last = Some(number);
    }
    Ok(())
}

#[derive(Debug)]
pub struct Downloader {
    inner: Arc<dyn BlockDownloader<Block>>,
    store: Arc<shukuzo_store::Store>,
    counts: Arc<Requests>,
    denied: parking_lot::Mutex<BTreeSet<PeerId>>,
}

/// A send whose exact identity has already passed admission. Its fields are private so a
/// caller cannot turn one reservation into another request or use it for a second send.
pub(crate) struct Reserved {
    inner: Arc<dyn BlockDownloader<Block>>,
    peer: PeerId,
    request: BlockRequest<Block>,
}

impl Reserved {
    pub(crate) async fn send(
        self,
    ) -> Result<Result<(Vec<u8>, ProtocolName), RequestFailure>, futures::channel::oneshot::Canceled>
    {
        self.inner.download_blocks(self.peer, self.request).await
    }
}

impl Downloader {
    /// Shares one durable ledger between SDK sync, warp targets and native backfill.
    pub fn new(
        inner: Arc<dyn BlockDownloader<Block>>,
        store: Arc<shukuzo_store::Store>,
        counts: Arc<Requests>,
    ) -> Arc<Self> {
        Arc::new(Self { inner, store, counts, denied: parking_lot::Mutex::default() })
    }

    pub(crate) async fn reserve(
        &self,
        peer: &PeerId,
        request: BlockRequest<Block>,
    ) -> Result<Option<Reserved>, crate::backfill::BackfillError> {
        if !self.admit(peer, &request).await? {
            spent(peer, &request);
            return Ok(None);
        }
        Ok(Some(Reserved { inner: Arc::clone(&self.inner), peer: *peer, request }))
    }

    /// One local cancellation per SDK peer with a download in flight. The strategy consumes
    /// these before scheduling again; native backfill handles refusal before creating a future.
    pub(crate) fn take_denied(&self) -> Vec<PeerId> {
        core::mem::take(&mut *self.denied.lock()).into_iter().collect()
    }

    pub(crate) fn take_denied_peer(&self, peer: &PeerId) -> bool {
        self.denied.lock().remove(peer)
    }

    /// Finality is already durable when sync calls this. Imported best alone is insufficient:
    /// fork recovery may ask for its range again. A finalized range with all required bodies
    /// held needs neither SDK download nor historical backfill. A hash-addressed row whose hash
    /// is unknown or off the canonical chain retires once finality passes the head recorded at
    /// reservation.
    pub(crate) fn retire_finalized(&self) -> Result<(), shukuzo_store::StoreError> {
        let shukuzo_store::Window { start: _, bodies, head } = self.store.window();
        let Some(head) = head else { return Ok(()) };
        self.counts.retire_blocks(|encoded, recorded| {
            let BlockKey { from, maximum, direction, fields, multiple: _ }: BlockKey<
                FromBlock<sp_core::H256, u32>,
            > = parity_scale_codec::DecodeAll::decode_all(&mut &*encoded)
                .expect("a counted block key is the encoding `block_key` writes");
            let fields = BlockAttributes::from_be_u32(fields)
                .expect("a counted block key encodes the attributes of a block request");
            let supported =
                BlockAttributes::HEADER | BlockAttributes::BODY | BlockAttributes::JUSTIFICATION;
            if !fields.difference(supported).is_empty() {
                return Ok(false);
            }
            let first = match from {
                FromBlock::Number(number) => number,
                FromBlock::Hash(hash) => {
                    let Some(number) = self.store.number(hash)? else {
                        return Ok(head > recorded);
                    };
                    if number > head {
                        return Ok(false);
                    }
                    if self.store.hash(number)? != Some(hash) {
                        return Ok(head > recorded);
                    }
                    number
                }
            };
            let (low, high) = match direction {
                Direction::Ascending => {
                    let Some(last) = first.checked_add(maximum - 1) else { return Ok(false) };
                    (first, last)
                }
                Direction::Descending => (first.saturating_sub(maximum - 1), first),
            };
            if high > head {
                return Ok(false);
            }
            for number in low..=high {
                let Some(hash) = self.store.hash(number)? else { return Ok(false) };
                let required = fields.contains(BlockAttributes::BODY) && number >= bodies;
                if required && !self.store.has_body(&hash)? {
                    return Ok(false);
                }
            }
            Ok(true)
        })
    }

    fn block_number(&self, request: &BlockRequest<Block>) -> u32 {
        match request.from {
            FromBlock::Number(number) => number,
            FromBlock::Hash(_) => self.store.head().map(|(head, _)| head).unwrap_or(0),
        }
    }

    async fn admit(
        &self,
        peer: &PeerId,
        request: &BlockRequest<Block>,
    ) -> Result<bool, crate::backfill::BackfillError> {
        // The remote handler treats HEADER/JUSTIFICATION-only requests as small; ancestry
        // probes remain possible after a BODY budget is spent.
        if request
            .fields
            .difference(BlockAttributes::HEADER | BlockAttributes::JUSTIFICATION)
            .is_empty()
        {
            return Ok(true);
        }
        Ok(reserve_block(Arc::clone(&self.counts), peer, self.block_number(request), request)
            .await??)
    }

    async fn reserve_sync(
        &self,
        peer: &PeerId,
        request: BlockRequest<Block>,
    ) -> Result<Option<BlockRequest<Block>>, crate::backfill::BackfillError> {
        if request.direction == Direction::Descending
            && request.fields.contains(BlockAttributes::BODY)
        {
            // reason: a store that holds import for code this binary cannot prepare refuses every
            // new block for the rest of the process, so the send waits before it spends its
            // peer's budget; a branch's hold ends with the next block, which this send may bring.
            let mut held = self.store.holding().watch();
            let released = held
                .wait_for(|hold| !matches!(hold, Some(shukuzo_store::ImportHold::Code(_))))
                .await;
            drop(released.expect("the store holds the sender"));
        }
        if self.admit(peer, &request).await? {
            return Ok(Some(request));
        }
        spent(peer, &request);
        if request.direction != Direction::Descending
            || !request.fields.contains(BlockAttributes::HEADER)
        {
            return Ok(None);
        }
        let counts = Arc::clone(&self.counts);
        let peer = peer.to_bytes();
        let number = self.block_number(&request);
        Ok(crate::blocking::run(move || replan(&counts, &peer, number, request)).await??)
    }
}

impl BlockDownloader<Block> for Downloader {
    fn protocol_name(&self) -> &ProtocolName {
        self.inner.protocol_name()
    }

    fn download_blocks<'receiver: 'future, 'future>(
        &'receiver self,
        who: PeerId,
        request: BlockRequest<Block>,
    ) -> futures::future::BoxFuture<
        'future,
        Result<
            Result<(Vec<u8>, ProtocolName), RequestFailure>,
            futures::channel::oneshot::Canceled,
        >,
    >
    where
        Self: 'future,
    {
        Box::pin(async move {
            match self.reserve_sync(&who, request).await {
                Ok(Some(request)) => self.inner.download_blocks(who, request).await,
                Ok(None) => {
                    let _ = self.denied.lock().insert(who);
                    Err(futures::channel::oneshot::Canceled)
                }
                Err(error) => {
                    let _ = self.store.end(shukuzo_store::End::Failed(Arc::new(error)));
                    Err(futures::channel::oneshot::Canceled)
                }
            }
        })
    }

    fn block_response_into_blocks(
        &self,
        request: &BlockRequest<Block>,
        response: Vec<u8>,
    ) -> Result<Vec<BlockData<Block>>, BlockResponseError> {
        extract_blocks(request, block_response(&response, maximum_blocks(request))?)
    }
}

fn spent(peer: &PeerId, request: &BlockRequest<Block>) {
    let from = match request.from {
        FromBlock::Number(number) => format!("{number}"),
        FromBlock::Hash(hash) => format!("{hash:#x}"),
    };
    crate::cli::logging::event::Diagnostic::Spent {
        peer: &format!("{peer}"),
        from: &from,
        max: maximum_blocks(request),
    }
    .emit();
}

fn replan(
    counts: &Requests,
    peer: &[u8],
    number: u32,
    mut request: BlockRequest<Block>,
) -> Result<Option<BlockRequest<Block>>, shukuzo_store::StoreError> {
    let maximum = maximum_blocks(&request);
    if maximum == 1 {
        // Both directions name exactly the same block when the maximum is one.
        request.direction = Direction::Ascending;
        let admitted = counts.reserve_block(peer, number, &block_key(&request))?;
        return Ok(if admitted { Some(request) } else { None });
    }
    // The SDK accepts a short descending reply and plans another request for its missing parent range.
    for blocks in (1..maximum).rev() {
        request.max = Some(blocks);
        if counts.reserve_block(peer, number, &block_key(&request))? {
            return Ok(Some(request));
        }
    }
    Ok(None)
}

fn maximum_blocks(request: &BlockRequest<Block>) -> u32 {
    let maximum = crate::cli::MAX_BLOCKS_PER_REQUEST;
    match request.max {
        None | Some(0) => maximum,
        Some(blocks) => blocks.min(maximum),
    }
}

/// The SDK block handler's duplicate key, whose SCALE encoding is that of its fields in order.
#[derive(parity_scale_codec::Decode, parity_scale_codec::Encode)]
struct BlockKey<F> {
    from: F,
    maximum: u32,
    direction: Direction,
    fields: u32,
    multiple: bool,
}

/// The SDK block handler's duplicate identity, independent of the local request id.
pub(crate) fn block_key(request: &BlockRequest<Block>) -> Vec<u8> {
    BlockKey {
        from: &request.from,
        maximum: maximum_blocks(request),
        direction: request.direction,
        fields: request.fields.to_be_u32(),
        multiple: true,
    }
    .encode()
}

pub(crate) async fn reserve_block(
    counts: Arc<Requests>,
    peer: &PeerId,
    number: u32,
    request: &BlockRequest<Block>,
) -> Result<Result<bool, shukuzo_store::StoreError>, tokio::task::JoinError> {
    let key = block_key(request);
    let peer = peer.to_bytes();
    crate::blocking::run(move || counts.reserve_block(&peer, number, &key)).await
}

#[cfg(test)]
mod tests;
