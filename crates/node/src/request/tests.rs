use core::assert_matches;
use core::cell::Cell;
use core::sync::atomic::{AtomicUsize, Ordering};
use std::collections::BTreeMap;
use std::sync::Arc;

use parity_scale_codec::{Compact, DecodeAll as _, Encode as _};
use parking_lot::Mutex;
use prost_sdk::Message as _;
use sc_network::PeerId;
use sc_network_common::sync::message::{BlockAttributes, BlockRequest, Direction, FromBlock};
use sc_network_sync::block_relay_protocol::{BlockDownloader, BlockResponseError};
use shukuzo_core::block::Block;
use shukuzo_store::execution::Requests;
use sp_core::H256;

use crate::execution::state::tests::starting;
use crate::request::{block_key, reserve_block};

thread_local! {
    static DECODED_BYTES: Cell<usize> = const { Cell::new(0) };
}

/// The bytes `decoding` requests from the allocator on this thread.
fn allocated<T>(decoding: impl FnOnce() -> T) -> (T, u64) {
    let before = shukuzo_test_utils::allocations::thread().unwrap();
    let decoded = decoding();
    (decoded, shukuzo_test_utils::allocations::thread().unwrap().since(before).bytes)
}

/// Fewer bytes than one decoded block record: a refusal that allocates less decoded no block.
const NO_BLOCK: u64 = size_of::<sc_network_sync::BlockData>() as u64;

fn decoding_input(bytes: &[u8]) -> impl bytes::Buf + '_ {
    struct Input<'a>(&'a [u8]);

    impl bytes::Buf for Input<'_> {
        fn remaining(&self) -> usize {
            self.0.len()
        }

        fn chunk(&self) -> &[u8] {
            self.0
        }

        fn advance(&mut self, cnt: usize) {
            bytes::Buf::advance(&mut self.0, cnt);
            DECODED_BYTES.with(|bytes| bytes.set(bytes.get() + cnt));
        }
    }

    Input(bytes)
}

#[derive(Debug)]
struct Decoding {
    protocol: sc_network::ProtocolName,
    sent: Mutex<Vec<Vec<u8>>>,
    calls: AtomicUsize,
    records: AtomicUsize,
}

#[jsonrpsee::core::async_trait]
impl BlockDownloader<Block> for Decoding {
    fn protocol_name(&self) -> &sc_network::ProtocolName {
        &self.protocol
    }

    async fn download_blocks(
        &self,
        _: PeerId,
        request: BlockRequest<Block>,
    ) -> Result<
        Result<(Vec<u8>, sc_network::ProtocolName), sc_network::RequestFailure>,
        futures::channel::oneshot::Canceled,
    > {
        self.sent.lock().push(block_key(&request));
        Ok(Err(sc_network::RequestFailure::NotConnected))
    }

    fn block_response_into_blocks(
        &self,
        _: &BlockRequest<Block>,
        response: Vec<u8>,
    ) -> Result<Vec<sc_network_common::sync::message::BlockData<Block>>, BlockResponseError> {
        let _ = self.calls.fetch_add(1, Ordering::Relaxed);
        let response = sc_network_sync::BlockResponse::decode(response.as_slice())
            .map_err(|error| BlockResponseError::DecodeFailed(error.to_string()))?;
        let _ = self.records.fetch_add(response.blocks.len(), Ordering::Relaxed);
        Ok(Vec::new())
    }
}

#[test]
fn sdk_downloader_admits_before_converting_blocks() {
    let decoder = Arc::new(Decoding {
        protocol: "/blocks/1".into(),
        sent: Mutex::default(),
        calls: AtomicUsize::new(0),
        records: AtomicUsize::new(0),
    });
    let mut request = request();
    let bytes = [0x0A, 0x00].repeat(4096);
    let _ = decoder.block_response_into_blocks(&request, bytes.clone()).unwrap();
    assert_eq!(decoder.records.load(Ordering::Relaxed), 4096);
    decoder.calls.store(0, Ordering::Relaxed);
    decoder.records.store(0, Ordering::Relaxed);
    let (_directory, store, _) = starting();
    let counts = Arc::new(
        Requests::open(Arc::clone(&store), crate::service::STATE_REQUEST_CACHE_BYTES).unwrap(),
    );
    let sdk = Arc::clone(&decoder);
    let bounded = super::Downloader::new(sdk, store, counts);
    assert_eq!(bounded.protocol_name(), decoder.protocol_name());
    for maximum in [Some(1), Some(128), None, Some(0), Some(129)] {
        request.max = maximum;
        assert!(matches!(
            bounded.block_response_into_blocks(&request, bytes.clone()),
            Err(BlockResponseError::ExtractionFailed(_))
        ));
        assert_eq!(decoder.calls.load(Ordering::Relaxed), 0);
        assert_eq!(decoder.records.load(Ordering::Relaxed), 0);
    }
    request.max = Some(1);
    let bytes = prost_sdk::Message::encode_to_vec(&sc_network_sync::BlockResponse {
        blocks: vec![sc_network_sync::BlockData { hash: vec![0; 32], ..Default::default() }],
    });
    let blocks = bounded.block_response_into_blocks(&request, bytes).unwrap();
    assert_eq!(blocks.len(), 1);
    assert_eq!(blocks[0].hash, H256::zero());
    assert_eq!(decoder.calls.load(Ordering::Relaxed), 0);
    assert_eq!(decoder.records.load(Ordering::Relaxed), 0);
}

#[tokio::test]
#[expect(
    clippy::disallowed_methods,
    reason = "the public SDK downloader boundary is exercised alongside native admission"
)]
async fn native_and_sdk_sends_share_one_reservation_each() {
    let (_directory, store, _) = starting();
    let counts = Arc::new(
        Requests::open(Arc::clone(&store), crate::service::STATE_REQUEST_CACHE_BYTES).unwrap(),
    );
    let inner = Arc::new(Decoding {
        protocol: "/blocks/1".into(),
        sent: Mutex::default(),
        calls: AtomicUsize::new(0),
        records: AtomicUsize::new(0),
    });
    let sdk = Arc::clone(&inner);
    let downloader = super::Downloader::new(sdk, Arc::clone(&store), Arc::clone(&counts));
    let request = || {
        let mut request = request();
        request.direction = Direction::Ascending;
        request
    };
    let peer = PeerId::random();
    let reserved = downloader.reserve(&peer, request()).await.unwrap().unwrap();
    assert_eq!(inner.sent.lock().len(), 0, "reservation precedes transmission");
    assert_matches!(reserved.send().await, Ok(Err(sc_network::RequestFailure::NotConnected)));
    assert_matches!(
        downloader.download_blocks(peer, request()).await,
        Ok(Err(sc_network::RequestFailure::NotConnected))
    );
    assert_matches!(
        downloader.download_blocks(peer, request()).await,
        Err(futures::channel::oneshot::Canceled)
    );
    assert_eq!(inner.sent.lock().len(), 2);
    assert_eq!(downloader.take_denied(), [peer]);

    let cancelled = PeerId::random();
    for _ in 0..2 {
        drop(downloader.reserve(&cancelled, request()).await.unwrap().unwrap());
    }
    assert_matches!(
        downloader.download_blocks(cancelled, request()).await,
        Err(futures::channel::oneshot::Canceled)
    );
    assert_eq!(inner.sent.lock().len(), 2, "cancellation never refunds a reservation");
    for _ in 0..4 {
        let mut ancestry = request();
        ancestry.fields = BlockAttributes::HEADER | BlockAttributes::JUSTIFICATION;
        assert_matches!(
            downloader.download_blocks(peer, ancestry).await,
            Ok(Err(sc_network::RequestFailure::NotConnected))
        );
    }
    let mut different = request();
    different.max = Some(127);
    assert_matches!(
        downloader.download_blocks(peer, different).await,
        Ok(Err(sc_network::RequestFailure::NotConnected))
    );
    assert_matches!(
        downloader.download_blocks(PeerId::random(), request()).await,
        Ok(Err(sc_network::RequestFailure::NotConnected))
    );
    assert_eq!(inner.sent.lock().len(), 8);
    let mut by_hash = request();
    by_hash.from = FromBlock::Hash(H256::repeat_byte(7));
    for _ in 0..2 {
        assert_matches!(
            downloader.download_blocks(peer, by_hash.clone()).await,
            Ok(Err(sc_network::RequestFailure::NotConnected))
        );
    }
    assert_matches!(
        downloader.download_blocks(peer, by_hash).await,
        Err(futures::channel::oneshot::Canceled)
    );
    assert_eq!(inner.sent.lock().len(), 10);
}

fn request() -> BlockRequest<Block> {
    BlockRequest::<Block> {
        id: 0,
        fields: BlockAttributes::HEADER | BlockAttributes::BODY | BlockAttributes::JUSTIFICATION,
        from: FromBlock::Number(10),
        direction: Direction::Descending,
        max: Some(128),
    }
}

#[tokio::test]
#[expect(
    clippy::disallowed_methods,
    reason = "the recorded restart schedule exercises the public SDK downloader boundary"
)]
async fn recorded_kill_ranges_never_send_a_body_identity_three_times() {
    let (_directory, store, _) = starting();
    let inner = Arc::new(Decoding {
        protocol: "/blocks/1".into(),
        sent: Mutex::default(),
        calls: AtomicUsize::new(0),
        records: AtomicUsize::new(0),
    });
    let peer = PeerId::random();
    // The reopened best and outgoing ranges of five interrupted follow sessions, including
    // the 27 requests for the spent range after the last restart.
    let sessions = [
        (8_867_448u32, 23u32),
        (8_867_903, 20),
        (8_868_353, 21),
        (8_868_864, 21),
        (8_869_376, 21),
        (8_869_888, 27),
    ];
    let mut cumulative = Vec::new();
    for (life, (best, windows)) in sessions.into_iter().enumerate() {
        let counts = Arc::new(
            Requests::open(Arc::clone(&store), crate::service::STATE_REQUEST_CACHE_BYTES).unwrap(),
        );
        let sdk = Arc::clone(&inner);
        let downloader = super::Downloader::new(sdk, Arc::clone(&store), counts);
        let mut requests = Vec::new();
        if life == 0 {
            let mut below = request();
            below.from = FromBlock::Number(best - 1);
            below.max = Some(56);
            requests.push(below);
        }
        for window in 0..windows {
            let mut range = request();
            let offset = if life == 5 { 1 } else { window + 1 };
            range.from = FromBlock::Number(best + 128 * offset);
            requests.push(range);
        }
        for request in requests {
            let key = block_key(&request);
            assert_matches!(
                downloader.download_blocks(peer, request).await,
                Ok(Err(sc_network::RequestFailure::NotConnected)),
                "planned request {key:?}"
            );
        }
        cumulative.push(inner.sent.lock().len());
    }
    assert_eq!(cumulative, [24, 44, 65, 86, 107, 134]);
    let mut sent = BTreeMap::<Vec<u8>, u8>::new();
    for key in inner.sent.lock().iter() {
        let count = sent.entry(key.clone()).or_default();
        *count += 1;
        assert!(*count <= 2, "a third BODY send reached the transport for {key:?}");
    }
    assert_eq!(sent.len(), 104);
    assert_eq!(sent.values().filter(|count| **count == 2).count(), 30);
    assert_eq!(sent.values().filter(|count| **count == 1).count(), 74);
    let mut banned = request();
    banned.from = FromBlock::Number(8_870_016);
    assert_eq!(sent[&block_key(&banned)], 2);
}

#[test]
fn block_identity_matches_the_sdk_handler_fields() {
    let original = request();
    let key = block_key(&original);
    let mut fields = original.from.encode();
    crate::request::maximum_blocks(&original).encode_to(&mut fields);
    original.direction.encode_to(&mut fields);
    original.fields.to_be_u32().encode_to(&mut fields);
    true.encode_to(&mut fields);
    assert_eq!(key, fields, "the key is the SDK handler's fields encoded in order");
    let mut changed = original.clone();
    changed.id = 99;
    assert_eq!(block_key(&changed), key);
    for maximum in [None, Some(0), Some(128), Some(129)] {
        changed.max = maximum;
        assert_eq!(block_key(&changed), key);
    }
    for maximum in [Some(1), Some(127)] {
        changed.max = maximum;
        assert_ne!(block_key(&changed), key);
    }
    let mut changed = original.clone();
    changed.from = FromBlock::Hash(H256::repeat_byte(7));
    assert_ne!(block_key(&changed), key);
    let mut changed = original.clone();
    changed.from = FromBlock::Number(11);
    assert_ne!(block_key(&changed), key);
    let mut changed = original.clone();
    changed.direction = Direction::Ascending;
    assert_ne!(block_key(&changed), key);
    let mut changed = original;
    changed.fields = BlockAttributes::JUSTIFICATION;
    assert_ne!(block_key(&changed), key);
}

#[test]
fn block_count_refusal_decodes_no_response_bytes() {
    let bytes = [0x0A, 0x00].repeat(4096);
    assert_eq!(
        sc_network_sync::BlockResponse::decode(bytes.as_slice()).unwrap().blocks.len(),
        4096
    );
    for maximum in [1, crate::cli::MAX_BLOCKS_PER_REQUEST] {
        let (refused, spent) = allocated(|| super::block_response(&bytes, maximum));
        assert!(matches!(refused, Err(BlockResponseError::ExtractionFailed(_))));
        assert!(spent < NO_BLOCK, "{spent} bytes allocated before the count refused");
    }
    let bytes = [0x0A, 0x00].repeat(crate::cli::MAX_BLOCKS_PER_REQUEST as usize);
    let decoded = super::block_response(&bytes, crate::cli::MAX_BLOCKS_PER_REQUEST).unwrap();
    assert_eq!(decoded.blocks.len(), crate::cli::MAX_BLOCKS_PER_REQUEST as usize);
}

#[test]
fn admitted_block_responses_match_the_sdk_decoder() {
    for blocks in 0..=2 {
        let response = sc_network_sync::BlockResponse {
            blocks: vec![sc_network_sync::BlockData::default(); blocks],
        };
        let mut bytes = response.encode_to_vec();
        bytes.extend_from_slice(&[0x12, 0x02, 0x0A, 0x00, 0x1B, 0x08, 0x01, 0x1C]);
        assert_eq!(
            super::block_response(&bytes, 2).unwrap(),
            sc_network_sync::BlockResponse::decode(bytes.as_slice()).unwrap()
        );
    }
    for bytes in [&[0x00][..], &[0x0A, 0x02, 0x00], &[0x08, 0x00]] {
        assert_matches!(sc_network_sync::BlockResponse::decode(bytes), Err(_));
        assert_matches!(super::block_response(bytes, 2), Err(_));
    }
}

#[test]
fn block_justifications_consume_their_entire_encoding() {
    let justifications = vec![(*b"FRNK", vec![1_u8, 2])].encode();
    let response = |bytes| sc_network_sync::BlockResponse {
        blocks: vec![sc_network_sync::BlockData {
            hash: H256::zero().encode(),
            justifications: bytes,
            ..Default::default()
        }],
    };
    let blocks = super::extract_blocks(&request(), response(justifications.clone())).unwrap();
    assert_eq!(blocks[0].justifications.as_ref().unwrap().encode(), justifications);
    let mut trailing = justifications;
    trailing.push(0);
    let error = super::extract_blocks(&request(), response(trailing)).unwrap_err();
    assert_matches!(error, BlockResponseError::ExtractionFailed(message) if message == "trailing SCALE data");
}

#[test]
fn protobuf_expansion_is_refused_before_block_decoding() {
    let items = super::RESPONSE_MEMORY / size_of::<Vec<u8>>() + 1;
    let block = [0x1A, 0x00].repeat(items);
    let mut bytes = vec![0x0A];
    prost_sdk::encode_length_delimiter(block.len(), &mut bytes).unwrap();
    bytes.extend(block);
    let ordinary = sc_network_sync::BlockResponse::decode(bytes.as_slice()).unwrap();
    assert!(ordinary.blocks[0].body.capacity() * size_of::<Vec<u8>>() > super::RESPONSE_MEMORY);
    drop(ordinary);
    let (refused, spent) = allocated(|| super::block_response(&bytes, 1));
    assert!(matches!(refused, Err(BlockResponseError::ExtractionFailed(_))));
    assert!(spent < NO_BLOCK, "{spent} bytes allocated before the expansion refused");
}

#[test]
fn scale_allocations_share_one_response_budget() {
    let items = super::RESPONSE_MEMORY / (2 * size_of::<sp_runtime::DigestItem>()) + 1;
    let mut header = shukuzo_test_support::generated::genesis().encode();
    assert_eq!(header.pop(), Some(0));
    header.extend(Compact(items as u32).encode());
    header.extend(sp_runtime::DigestItem::RuntimeEnvironmentUpdated.encode().repeat(items));
    let block = sc_network_sync::BlockData { hash: vec![0; 32], header, ..Default::default() };
    let response = sc_network_sync::BlockResponse { blocks: vec![block.clone()] };
    let peak = shukuzo_test_utils::allocations::peak(0);
    let _ = super::extract_blocks(&request(), response).unwrap();
    let one = peak.bytes();
    drop(peak);
    assert!(one > super::RESPONSE_MEMORY / 2);
    let response = sc_network_sync::BlockResponse { blocks: vec![block.clone(), block] };
    let peak = shukuzo_test_utils::allocations::peak(0);
    assert_matches!(super::extract_blocks(&request(), response), Err(_));
    let permitted = peak.bytes();
    drop(peak);
    assert!(permitted > one, "the second block reaches its allocation boundary");
    assert!(permitted < super::RESPONSE_MEMORY, "the exceeding allocation was permitted");
}

#[test]
fn failed_admission_cannot_hide_decoder_reads() {
    let bytes = [0x0A, 0x00].repeat(4096);
    DECODED_BYTES.with(|count| count.set(0));
    let decoded = sc_network_sync::BlockResponse::decode(decoding_input(&bytes)).unwrap();
    assert_eq!(decoded.blocks.len(), 4096);
    assert!(matches!(super::admit_blocks(&bytes, 1), Err(BlockResponseError::ExtractionFailed(_))));
    assert_eq!(DECODED_BYTES.with(Cell::get), bytes.len());
}

#[tokio::test]
async fn a_changed_block_request_id_does_not_restore_its_send_count() {
    let (_directory, store, _source) = starting();
    let counts = Arc::new(Requests::open(Arc::clone(&store), 1 << 20).unwrap());
    let peer = PeerId::random();
    let mut request = request();
    for id in 0..2 {
        request.id = id;
        assert!(reserve_block(Arc::clone(&counts), &peer, 10, &request).await.unwrap().unwrap());
    }
    drop(counts);
    let counts = Arc::new(Requests::open(store, 1 << 20).unwrap());
    request.id = 99;
    assert!(!reserve_block(Arc::clone(&counts), &peer, 10, &request).await.unwrap().unwrap());
    assert!(reserve_block(counts, &PeerId::random(), 10, &request).await.unwrap().unwrap());
}

#[test]
fn state_responses_decode_no_unrequested_entries() {
    let mut bytes = [0x0A, 0x00].repeat(4096);
    bytes.extend_from_slice(&[0x12, 0x03, 0x01, 0x02, 0x03]);
    assert_eq!(
        sc_network_sync::StateResponse::decode(bytes.as_slice()).unwrap().entries.len(),
        4096
    );
    let response = super::state_response(&bytes).unwrap();
    assert_eq!(response.entries.len(), 0);
    assert_eq!(response.proof, [1, 2, 3]);
}

#[test]
fn state_responses_skip_unrequested_entry_contents() {
    let bytes = [0x0A, 0x01, 0x80, 0x12, 0x03, 0x01, 0x02, 0x03];
    assert_matches!(sc_network_sync::StateResponse::decode(bytes.as_slice()), Err(_));
    let response = super::state_response(&bytes).unwrap();
    assert_eq!(response.entries, []);
    assert_eq!(response.proof, [1, 2, 3]);
}

#[test]
fn state_proofs_match_the_sdk_decoder() {
    for proof in [Vec::new(), vec![1, 2, 3]] {
        let expected = sc_network_sync::StateResponse { entries: Vec::new(), proof };
        let mut bytes = expected.encode_to_vec();
        bytes.extend_from_slice(&[0x1A, 0x02, 0x0A, 0x00, 0x23, 0x08, 0x01, 0x24]);
        assert_eq!(
            super::state_response(&bytes).unwrap(),
            sc_network_sync::StateResponse::decode(bytes.as_slice()).unwrap()
        );
    }
    for bytes in [&[0x00][..], &[0x12, 0x02, 0x00], &[0x08, 0x00], &[0x10, 0x00]] {
        assert_matches!(sc_network_sync::StateResponse::decode(bytes), Err(_));
        assert_matches!(super::state_response(bytes), Err(_));
    }
    let bytes = [0x12, 0x01, 0x01, 0x12, 0x01, 0x02];
    assert_eq!(
        super::state_response(&bytes).unwrap(),
        sc_network_sync::StateResponse::decode(bytes.as_slice()).unwrap()
    );
}

#[test]
fn scale_decoding_requires_one_complete_value() {
    for value in [Vec::<u8>::new(), vec![1, 2, 3]] {
        let mut encoded = parity_scale_codec::Encode::encode(&value);
        assert_eq!(
            super::decode_all::<Vec<u8>>(&encoded).unwrap(),
            Vec::<u8>::decode_all(&mut encoded.as_slice()).unwrap()
        );
        encoded.push(0);
        assert_matches!(Vec::<u8>::decode_all(&mut encoded.as_slice()), Err(_));
        assert_matches!(super::decode_all::<Vec<u8>>(&encoded), Err(_));
    }
}

#[test]
fn spent_warning_states_peer_from_and_max() {
    let peer = PeerId::random();
    let by_number = request();
    let mut by_hash = request();
    let hash = H256::repeat_byte(7);
    by_hash.from = FromBlock::Hash(hash);
    by_hash.max = Some(32);
    let written = crate::cli::logging::tests::capture(|| {
        super::spent(&peer, &by_number);
        super::spent(&peer, &by_hash);
    });
    assert_eq!(
        written,
        format!(
            " WARN shukuzo::sync: Spent peer=\"{peer}\" from=\"10\" max=128\n \
             WARN shukuzo::sync: Spent peer=\"{peer}\" from=\"{hash:#x}\" max=32\n"
        )
    );
}
