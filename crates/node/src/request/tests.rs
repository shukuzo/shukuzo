use core::assert_matches;
use core::sync::atomic::{AtomicUsize, Ordering};
use std::collections::BTreeMap;
use std::sync::Arc;

use parity_scale_codec::{Compact, Encode as _};
use parking_lot::Mutex;
use prost_sdk::Message as _;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use sc_network::PeerId;
use sc_network_common::sync::message::{BlockAttributes, BlockRequest, Direction, FromBlock};
use sc_network_sync::block_relay_protocol::{BlockDownloader, BlockResponseError};
use shukuzo_core::block::Block;
use shukuzo_core::memory::Budget;
use shukuzo_store::execution::Requests;
use sp_blockchain::HeaderBackend as _;
use sp_state_machine::Backend as _;

use crate::execution::state;
use crate::request;

/// The bytes `decoding` requests from the allocator on this thread.
fn allocated<T>(decoding: impl FnOnce() -> T) -> (T, u64) {
    let before = shukuzo_test_utils::allocations::thread().unwrap();
    let decoded = decoding();
    (decoded, shukuzo_test_utils::allocations::thread().unwrap().since(before).bytes)
}

/// Fewer bytes than one decoded block record: a refusal that allocates less decoded no block.
const NO_BLOCK: u64 = size_of::<sc_network_sync::BlockData>() as u64;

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
        self.sent.lock().push(request::block_key(&request));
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
    let (_directory, store, _) = state::tests::starting();
    let counts = Arc::new(
        Requests::open(Arc::clone(&store), crate::service::STATE_REQUEST_CACHE_BYTES).unwrap(),
    );
    let sdk = Arc::clone(&decoder);
    let bounded = request::Downloader::new(sdk, store, counts);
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
    assert_eq!(blocks[0].hash, sp_core::H256::zero());
    assert_eq!(decoder.calls.load(Ordering::Relaxed), 0);
    assert_eq!(decoder.records.load(Ordering::Relaxed), 0);
}

#[tokio::test]
#[expect(
    clippy::disallowed_methods,
    reason = "the public SDK downloader boundary is exercised alongside native admission"
)]
async fn native_and_sdk_sends_share_one_reservation_each() {
    let (_directory, store, _) = state::tests::starting();
    let inner = Arc::new(Decoding {
        protocol: "/blocks/1".into(),
        sent: Mutex::default(),
        calls: AtomicUsize::new(0),
        records: AtomicUsize::new(0),
    });
    let open = || {
        let counts =
            Requests::open(Arc::clone(&store), crate::service::STATE_REQUEST_CACHE_BYTES).unwrap();
        let sdk = Arc::clone(&inner);
        request::Downloader::new(sdk, Arc::clone(&store), Arc::new(counts))
    };
    let downloader = open();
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
    drop(downloader);
    let downloader = open();
    let mut changed = request();
    changed.id = 99;
    assert_matches!(
        downloader.download_blocks(peer, changed).await,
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
    by_hash.from = FromBlock::Hash(sp_core::H256::repeat_byte(7));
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
    let (_directory, store, _) = state::tests::starting();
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
        (8_867_448_u32, 23_u32),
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
        let downloader = request::Downloader::new(sdk, Arc::clone(&store), counts);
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
            let key = request::block_key(&request);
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
    assert_eq!(sent[&request::block_key(&banned)], 2);
}

#[test]
fn block_count_refusal_decodes_no_response_bytes() {
    let bytes = [0x0A, 0x00].repeat(4096);
    assert_eq!(
        sc_network_sync::BlockResponse::decode(bytes.as_slice()).unwrap().blocks.len(),
        4096
    );
    for maximum in [1, crate::cli::MAX_BLOCKS_PER_REQUEST] {
        let (refused, spent) = allocated(|| request::block_response(&bytes, maximum));
        assert!(matches!(refused, Err(BlockResponseError::ExtractionFailed(_))));
        assert!(spent < NO_BLOCK, "{spent} bytes allocated before the count refused");
    }
    let bytes = [0x0A, 0x00].repeat(crate::cli::MAX_BLOCKS_PER_REQUEST as usize);
    let decoded = request::block_response(&bytes, crate::cli::MAX_BLOCKS_PER_REQUEST).unwrap();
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
            request::block_response(&bytes, 2).unwrap(),
            sc_network_sync::BlockResponse::decode(bytes.as_slice()).unwrap()
        );
    }
    for bytes in [&[0x00][..], &[0x0A, 0x02, 0x00], &[0x08, 0x00]] {
        assert_matches!(sc_network_sync::BlockResponse::decode(bytes), Err(_));
        assert_matches!(request::block_response(bytes, 2), Err(_));
    }
}

fn numbered(numbers: &[u32]) -> sc_network_sync::BlockResponse {
    let mut header = shukuzo_test_support::generated::genesis();
    let blocks = numbers.iter().map(|number| {
        header.number = *number;
        sc_network_sync::BlockData {
            hash: header.hash().encode(),
            header: header.encode(),
            ..Default::default()
        }
    });
    sc_network_sync::BlockResponse { blocks: blocks.collect() }
}

#[test]
fn a_response_starts_at_the_block_asked_for() {
    let mut request = request();
    assert_eq!(request::extract_blocks(&request, numbered(&[10])).unwrap().len(), 1);
    assert_matches!(request::extract_blocks(&request, numbered(&[9])), Err(_));
    let block = request::extract_blocks(&request, numbered(&[10])).unwrap().remove(0);
    request.from = FromBlock::Hash(block.hash);
    assert_eq!(request::extract_blocks(&request, numbered(&[10, 9])).unwrap().len(), 2);
    assert_matches!(
        request::extract_blocks(&request, numbered(&[9, 8])),
        Err(BlockResponseError::ExtractionFailed(_))
    );
}

#[test]
fn a_response_numbers_its_blocks_without_a_gap() {
    let mut request = request();
    let highest = request::HIGHEST;
    for (direction, from, whole, others) in [
        (Direction::Descending, 10, [10, 9, 8], [[10, 9, 7], [10, 10, 9], [10, 11, 12]]),
        (Direction::Ascending, 10, [10, 11, 12], [[10, 11, 13], [10, 10, 11], [10, 9, 8]]),
        (Direction::Ascending, highest - 2, [highest - 2, highest - 1, highest], [[0; 3]; 3]),
    ] {
        request.direction = direction;
        request.from = FromBlock::Number(from);
        assert_eq!(request::extract_blocks(&request, numbered(&whole)).unwrap().len(), 3);
        for other in others {
            assert_matches!(
                request::extract_blocks(&request, numbered(&other)),
                Err(BlockResponseError::ExtractionFailed(_))
            );
        }
    }
    request.from = FromBlock::Number(highest + 1);
    assert_matches!(request::extract_blocks(&request, numbered(&[highest + 1])), Err(_));
}

#[test]
fn block_justifications_consume_their_entire_encoding() {
    let justifications = vec![(*b"FRNK", vec![1_u8, 2])].encode();
    let response = |bytes| sc_network_sync::BlockResponse {
        blocks: vec![sc_network_sync::BlockData {
            hash: sp_core::H256::zero().encode(),
            justifications: bytes,
            ..Default::default()
        }],
    };
    let blocks = request::extract_blocks(&request(), response(justifications.clone())).unwrap();
    assert_eq!(blocks[0].justifications.as_ref().unwrap().encode(), justifications);
    let mut trailing = justifications;
    trailing.push(0);
    let error = request::extract_blocks(&request(), response(trailing)).unwrap_err();
    assert_matches!(error, BlockResponseError::ExtractionFailed(message) if message == "trailing SCALE data");
}

#[test]
fn protobuf_expansion_is_refused_before_block_decoding() {
    let items = request::RESPONSE_MEMORY / size_of::<Vec<u8>>() + 1;
    let block = [0x1A, 0x00].repeat(items);
    let mut bytes = vec![0x0A];
    prost_sdk::encode_length_delimiter(block.len(), &mut bytes).unwrap();
    bytes.extend(block);
    let ordinary = sc_network_sync::BlockResponse::decode(bytes.as_slice()).unwrap();
    assert!(ordinary.blocks[0].body.capacity() * size_of::<Vec<u8>>() > request::RESPONSE_MEMORY);
    drop(ordinary);
    let (refused, spent) = allocated(|| request::block_response(&bytes, 1));
    assert!(matches!(refused, Err(BlockResponseError::ExtractionFailed(_))));
    assert!(spent < NO_BLOCK, "{spent} bytes allocated before the expansion refused");
}

#[test]
fn scale_allocations_share_one_response_budget() {
    let items = request::RESPONSE_MEMORY / (2 * size_of::<sp_runtime::DigestItem>()) + 1;
    let mut header = shukuzo_test_support::generated::genesis().encode();
    assert_eq!(header.pop(), Some(0));
    header.extend(Compact(items as u32).encode());
    header.extend(sp_runtime::DigestItem::RuntimeEnvironmentUpdated.encode().repeat(items));
    let block = sc_network_sync::BlockData { hash: vec![0; 32], header, ..Default::default() };
    let response = sc_network_sync::BlockResponse { blocks: vec![block.clone()] };
    let mut request = request();
    request.from = FromBlock::Number(0);
    let peak = shukuzo_test_utils::allocations::peak(0);
    let _ = request::extract_blocks(&request, response).unwrap();
    let one = peak.bytes();
    drop(peak);
    assert!(one > request::RESPONSE_MEMORY / 2);
    let response = sc_network_sync::BlockResponse { blocks: vec![block.clone(), block] };
    let peak = shukuzo_test_utils::allocations::peak(0);
    assert_matches!(request::extract_blocks(&request, response), Err(_));
    let permitted = peak.bytes();
    drop(peak);
    assert!(permitted > one, "the second block reaches its allocation boundary");
    assert!(permitted < request::RESPONSE_MEMORY, "the exceeding allocation was permitted");
}

#[test]
fn a_response_may_spend_its_whole_budget() {
    let mut memory = Budget::try_new(2).unwrap();
    let two = [8, 4, 4];
    assert_eq!(request::decode_retained::<Vec<u8>>(&two, &mut memory).unwrap(), [4, 4]);
    assert_eq!(memory.remaining(), 0);
    assert_eq!(request::decode_retained::<u8>(&[9], &mut memory).unwrap(), 9);
    let refused = request::decode_retained::<Vec<u8>>(&two, &mut memory);
    assert_matches!(refused, Err(BlockResponseError::ExtractionFailed(_)));
}

#[test]
fn state_responses_skip_unrequested_entry_contents() {
    for (mut bytes, expected) in
        [([0x0A, 0x00].repeat(4096), Some(4096)), (vec![0x0A, 0x01, 0x80], None)]
    {
        bytes.extend_from_slice(&[0x12, 0x03, 0x01, 0x02, 0x03]);
        let sdk = sc_network_sync::StateResponse::decode(bytes.as_slice());
        assert_eq!(sdk.ok().map(|state| state.entries.len()), expected);
        let response = request::state_response(&bytes).unwrap();
        assert_eq!(response.entries, []);
        assert_eq!(response.proof, [1, 2, 3]);
    }
}

#[test]
fn state_proofs_match_the_sdk_decoder() {
    for proof in [Vec::new(), vec![1, 2, 3]] {
        let expected = sc_network_sync::StateResponse { entries: Vec::new(), proof };
        let mut bytes = expected.encode_to_vec();
        bytes.extend_from_slice(&[0x1A, 0x02, 0x0A, 0x00, 0x23, 0x08, 0x01, 0x24]);
        assert_eq!(
            request::state_response(&bytes).unwrap(),
            sc_network_sync::StateResponse::decode(bytes.as_slice()).unwrap()
        );
    }
    for bytes in [&[0x00][..], &[0x12, 0x02, 0x00], &[0x08, 0x00], &[0x10, 0x00]] {
        assert_matches!(sc_network_sync::StateResponse::decode(bytes), Err(_));
        assert_matches!(request::state_response(bytes), Err(_));
    }
    let bytes = [0x12, 0x01, 0x01, 0x12, 0x01, 0x02];
    assert_eq!(
        request::state_response(&bytes).unwrap(),
        sc_network_sync::StateResponse::decode(bytes.as_slice()).unwrap()
    );
}

#[tokio::test]
async fn non_canonical_and_unknown_hash_requests_retire_after_finality() {
    let (_directory, store, _) = state::tests::starting();
    let genesis = store.chain().genesis();
    let canonical_one = shukuzo_test_support::history::child(genesis, genesis.state_root);
    let mut fork_one = canonical_one.clone();
    fork_one.digest.push(sp_runtime::DigestItem::Other(vec![1]));
    let canonical_two = shukuzo_test_support::history::child(&canonical_one, genesis.state_root);
    let mut fork_two = canonical_two.clone();
    fork_two.digest.push(sp_runtime::DigestItem::Other(vec![2]));

    let import = |header: &shukuzo_core::block::Header, state: NewBlockState| {
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, header.parent_hash).unwrap();
        let (_, transaction) = operation.state().unwrap().unwrap().storage_root(
            core::iter::empty::<(&[u8], Option<&[u8]>)>(),
            sp_storage::StateVersion::V1,
        );
        operation.update_db_storage(transaction).unwrap();
        operation.update_storage(Vec::new(), Vec::new()).unwrap();
        operation.set_block_data(header.clone(), Some(Vec::new()), None, None, state).unwrap();
        store.commit_operation(operation).unwrap();
    };
    import(&canonical_one, NewBlockState::Best);
    import(&fork_one, NewBlockState::Normal);
    import(&canonical_two, NewBlockState::Best);
    import(&fork_two, NewBlockState::Normal);

    let inner = Arc::new(Decoding {
        protocol: "/blocks/1".into(),
        sent: Mutex::default(),
        calls: AtomicUsize::new(0),
        records: AtomicUsize::new(0),
    });
    let counts = Arc::new(
        Requests::open(Arc::clone(&store), crate::service::STATE_REQUEST_CACHE_BYTES).unwrap(),
    );
    let downloader = request::Downloader::new(inner, Arc::clone(&store), Arc::clone(&counts));
    let peer = PeerId::random();
    let by_hash = |hash| BlockRequest::<Block> {
        id: 0,
        fields: BlockAttributes::HEADER | BlockAttributes::BODY | BlockAttributes::JUSTIFICATION,
        from: FromBlock::Hash(hash),
        direction: Direction::Descending,
        max: Some(1),
    };
    let unknown_at_zero = sp_core::H256::repeat_byte(7);
    let legacy_zero = sp_core::H256::repeat_byte(8);
    let unknown_at_one = sp_core::H256::repeat_byte(9);

    for hash in [unknown_at_zero, fork_one.hash(), fork_two.hash()] {
        for _ in 0..2 {
            assert!(downloader.reserve(&peer, by_hash(hash)).await.unwrap().is_some());
        }
        assert!(downloader.reserve(&peer, by_hash(hash)).await.unwrap().is_none());
    }
    let legacy_key = request::block_key(&by_hash(legacy_zero));
    for _ in 0..2 {
        assert!(counts.reserve_block(&peer.to_bytes(), 0, &legacy_key).unwrap());
    }
    assert!(downloader.reserve(&peer, by_hash(legacy_zero)).await.unwrap().is_none());

    let mut operation = store.begin_operation().unwrap();
    operation.mark_finalized(canonical_one.hash(), None).unwrap();
    store.commit_operation(operation).unwrap();
    assert_eq!(store.info().finalized_number, 1);

    for _ in 0..2 {
        assert!(downloader.reserve(&peer, by_hash(unknown_at_one)).await.unwrap().is_some());
    }
    assert!(downloader.reserve(&peer, by_hash(unknown_at_one)).await.unwrap().is_none());

    downloader.retire_finalized().unwrap();

    for hash in [unknown_at_zero, fork_one.hash(), legacy_zero] {
        assert!(
            downloader.reserve(&peer, by_hash(hash)).await.unwrap().is_some(),
            "hash {hash:#x} reserved before finality passed must retire"
        );
    }
    assert!(
        downloader.reserve(&peer, by_hash(unknown_at_one)).await.unwrap().is_none(),
        "hash reserved at current finalized head stays until finality passes it"
    );
    assert!(
        downloader.reserve(&peer, by_hash(fork_two.hash())).await.unwrap().is_none(),
        "non-best fork block above finality stays until finality reaches its height"
    );

    let mut operation = store.begin_operation().unwrap();
    operation.mark_finalized(canonical_two.hash(), None).unwrap();
    store.commit_operation(operation).unwrap();
    downloader.retire_finalized().unwrap();
    for hash in [unknown_at_one, fork_two.hash()] {
        assert!(
            downloader.reserve(&peer, by_hash(hash)).await.unwrap().is_some(),
            "hash {hash:#x} retires once finality passes its height"
        );
    }
}
