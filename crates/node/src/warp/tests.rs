use core::assert_matches;
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use futures::channel::oneshot;
use futures::{FutureExt as _, StreamExt as _};
use parity_scale_codec::{Decode as _, DecodeAll as _, Encode};
use parking_lot::Mutex;
use prost_sdk::Message as _;
use sc_client_api::backend::{
    Backend as _, BlockImportOperation as _, NewBlockState, TrieCacheContext,
};
use sc_network::request_responses::RequestFailure;
use sc_network::service::traits::RequestResponseConfig as _;
use sc_network::{PeerId, ProtocolName};
use sc_network_common::sync::message::{
    BlockAnnounce, BlockAttributes, BlockData, BlockRequest, BlockState, Direction, FromBlock,
};
use sc_network_sync::SyncingService;
use sc_network_sync::block_relay_protocol::{BlockDownloader, BlockResponseError};
use sc_network_sync::service::network::{NetworkServiceHandle, NetworkServiceProvider};
use sc_network_sync::service::syncing_service::ToServiceCommand;
use sc_network_sync::strategy::chain_sync::{ChainSync, ChainSyncMode};
use sc_network_sync::strategy::warp::{
    EncodedProof, VerificationResult, WarpProofRequest, WarpSync, WarpSyncConfig, WarpSyncPhase,
    WarpSyncProvider,
};
use sc_network_sync::strategy::{SyncingAction, SyncingStrategy as _};
use sc_network_sync::types::{ExtendedPeerInfo, SyncState};
use sc_utils::mpsc::TracingUnboundedReceiver;
use shukuzo_core::block::Block;
use sp_blockchain::HeaderBackend as _;
use sp_consensus_grandpa::{AuthorityList, SetId};
use sp_core::Pair as _;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::Backend as _;
use sp_storage::StateVersion;

use crate::warp::{Mode, Network, Proving, Strategy, Warping};

/// A downloader recording each block request chain sync starts, which it answers as for a peer
/// that has left.
#[derive(Debug)]
struct Recording {
    protocol: ProtocolName,
    requested: Mutex<Vec<(PeerId, BlockRequest<Block>)>>,
}

impl Recording {
    fn new() -> Arc<Self> {
        Arc::new(Self { protocol: "/blocks/1".into(), requested: Mutex::new(Vec::new()) })
    }
}

#[jsonrpsee::core::async_trait]
impl BlockDownloader<Block> for Recording {
    fn protocol_name(&self) -> &ProtocolName {
        &self.protocol
    }

    async fn download_blocks(
        &self,
        who: PeerId,
        request: BlockRequest<Block>,
    ) -> Result<Result<(Vec<u8>, ProtocolName), RequestFailure>, oneshot::Canceled> {
        self.requested.lock().push((who, request));
        Ok(Err(RequestFailure::NotConnected))
    }

    fn block_response_into_blocks(
        &self,
        _: &BlockRequest<Block>,
        _: Vec<u8>,
    ) -> Result<Vec<BlockData<Block>>, BlockResponseError> {
        Ok(Vec::new())
    }
}

/// An SDK client holding genesis alone until it imports the warp target `target` with its state,
/// as a warping node's store does.
struct Warped {
    genesis: sp_core::H256,
    target: shukuzo_core::block::Header,
    imported: AtomicBool,
}

impl Warped {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            genesis: sp_core::H256::repeat_byte(1),
            target: header(100, sp_core::H256::repeat_byte(2)),
            imported: AtomicBool::new(false),
        })
    }

    /// The target's header where it is imported and `hash` names it.
    fn held(&self, hash: sp_core::H256) -> Option<&shukuzo_core::block::Header> {
        if self.imported.load(Ordering::Relaxed) && hash == self.target.hash() {
            Some(&self.target)
        } else {
            None
        }
    }

    fn refused(&self) -> sp_blockchain::Error {
        sp_blockchain::Error::Backend("chain sync reads no more of a warping client".into())
    }
}

impl sp_blockchain::HeaderBackend<Block> for Warped {
    fn header(
        &self,
        hash: sp_core::H256,
    ) -> sp_blockchain::Result<Option<shukuzo_core::block::Header>> {
        Ok(self.held(hash).cloned())
    }

    fn info(&self) -> sp_blockchain::Info<Block> {
        let (number, hash) = if self.imported.load(Ordering::Relaxed) {
            (self.target.number, self.target.hash())
        } else {
            (0, self.genesis)
        };
        sp_blockchain::Info {
            best_hash: hash,
            best_number: number,
            genesis_hash: self.genesis,
            finalized_hash: hash,
            finalized_number: number,
            finalized_state: if number > 0 { Some((hash, number)) } else { None },
            number_leaves: 1,
            block_gap: None,
        }
    }

    fn status(&self, hash: sp_core::H256) -> sp_blockchain::Result<sp_blockchain::BlockStatus> {
        Ok(match self.held(hash) {
            Some(_) => sp_blockchain::BlockStatus::InChain,
            None => sp_blockchain::BlockStatus::Unknown,
        })
    }

    fn number(&self, hash: sp_core::H256) -> sp_blockchain::Result<Option<u32>> {
        Ok(self.held(hash).map(|header| header.number))
    }

    fn hash(&self, number: u32) -> sp_blockchain::Result<Option<sp_core::H256>> {
        if number == 0 {
            return Ok(Some(self.genesis));
        }
        Ok(self
            .held(self.target.hash())
            .filter(|header| header.number == number)
            .map(shukuzo_core::block::Header::hash))
    }
}

impl sc_client_api::BlockBackend<Block> for Warped {
    fn block_body(
        &self,
        _: sp_core::H256,
    ) -> sp_blockchain::Result<Option<Vec<<Block as sp_runtime::traits::Block>::Extrinsic>>> {
        Ok(None)
    }

    fn block_indexed_body(&self, _: sp_core::H256) -> sp_blockchain::Result<Option<Vec<Vec<u8>>>> {
        Ok(None)
    }

    fn block(
        &self,
        _: sp_core::H256,
    ) -> sp_blockchain::Result<Option<sp_runtime::generic::SignedBlock<Block>>> {
        Ok(None)
    }

    fn block_status(
        &self,
        hash: sp_core::H256,
    ) -> sp_blockchain::Result<sp_consensus::BlockStatus> {
        Ok(match self.held(hash) {
            Some(_) => sp_consensus::BlockStatus::InChainWithState,
            None => sp_consensus::BlockStatus::Unknown,
        })
    }

    fn justifications(
        &self,
        _: sp_core::H256,
    ) -> sp_blockchain::Result<Option<sp_runtime::Justifications>> {
        Ok(None)
    }

    fn block_hash(&self, number: u32) -> sp_blockchain::Result<Option<sp_core::H256>> {
        sp_blockchain::HeaderBackend::hash(self, number)
    }

    fn indexed_transaction(&self, _: sp_core::H256) -> sp_blockchain::Result<Option<Vec<u8>>> {
        Ok(None)
    }

    fn requires_full_sync(&self) -> bool {
        false
    }
}

impl sp_blockchain::HeaderMetadata<Block> for Warped {
    type Error = sp_blockchain::Error;

    fn header_metadata(
        &self,
        hash: sp_core::H256,
    ) -> sp_blockchain::Result<sp_blockchain::CachedHeaderMetadata<Block>> {
        match self.held(hash) {
            Some(header) => Ok(sp_blockchain::CachedHeaderMetadata::from(header)),
            None => Err(self.refused()),
        }
    }

    fn insert_header_metadata(
        &self,
        _: sp_core::H256,
        _: sp_blockchain::CachedHeaderMetadata<Block>,
    ) {
    }

    fn remove_header_metadata(&self, _: sp_core::H256) {}
}

impl sc_client_api::ProofProvider<Block> for Warped {
    fn read_proof(
        &self,
        _: sp_core::H256,
        _: &mut dyn Iterator<Item = &[u8]>,
    ) -> sp_blockchain::Result<sp_state_machine::StorageProof> {
        Err(self.refused())
    }

    fn read_child_proof(
        &self,
        _: sp_core::H256,
        _: &sp_storage::ChildInfo,
        _: &mut dyn Iterator<Item = &[u8]>,
    ) -> sp_blockchain::Result<sp_state_machine::StorageProof> {
        Err(self.refused())
    }

    fn execution_proof(
        &self,
        _: sp_core::H256,
        _: &str,
        _: &[u8],
    ) -> sp_blockchain::Result<(Vec<u8>, sp_state_machine::StorageProof)> {
        Err(self.refused())
    }

    fn read_proof_collection(
        &self,
        _: sp_core::H256,
        _: &[Vec<u8>],
        _: usize,
    ) -> sp_blockchain::Result<(sp_state_machine::CompactProof, u32)> {
        Err(self.refused())
    }

    fn storage_collection(
        &self,
        _: sp_core::H256,
        _: &[Vec<u8>],
        _: usize,
    ) -> sp_blockchain::Result<Vec<(sp_state_machine::KeyValueStorageLevel, bool)>> {
        Err(self.refused())
    }

    fn verify_range_proof(
        &self,
        _: sp_core::H256,
        _: sp_state_machine::CompactProof,
        _: &[Vec<u8>],
    ) -> sp_blockchain::Result<(sp_state_machine::KeyValueStates, usize)> {
        Err(self.refused())
    }
}

/// A header at `number` whose parent is `parent`.
fn header(number: u32, parent: sp_core::H256) -> shukuzo_core::block::Header {
    <shukuzo_core::block::Header as sp_runtime::traits::Header>::new(
        number,
        sp_core::H256::zero(),
        sp_core::H256::zero(),
        parent,
        Default::default(),
    )
}

/// SDK chain sync in full mode over `client`, built as a node's start builds it, with no peer.
fn chain_sync<D: BlockDownloader<Block> + 'static>(
    client: &Arc<Warped>,
    downloader: &Arc<D>,
) -> ChainSync<Block, Warped> {
    ChainSync::new(
        ChainSyncMode::Full,
        Arc::clone(client),
        5,
        64,
        "/state/2".into(),
        downloader.clone(),
        None,
        core::iter::empty(),
    )
    .unwrap()
}

#[derive(Debug)]
struct BlockResponses {
    decoder: Arc<dyn BlockDownloader<Block>>,
    response: Mutex<Vec<u8>>,
    requested: Mutex<Vec<(PeerId, BlockRequest<Block>)>>,
    conversions: AtomicUsize,
}

impl BlockResponses {
    fn new(client: &Arc<Warped>) -> Arc<Self> {
        let decoder =
            sc_network_sync::block_request_handler::BlockRequestHandler::<Block, Warped>::new::<
                sc_network::Litep2pNetworkBackend,
            >(
                NetworkServiceProvider::new().handle(),
                &sc_network::config::ProtocolId::from("block-bounds"),
                None,
                Arc::clone(client),
                1,
            )
            .downloader;
        Arc::new(Self {
            decoder,
            response: Mutex::new(Vec::new()),
            requested: Mutex::new(Vec::new()),
            conversions: AtomicUsize::new(0),
        })
    }
}

#[jsonrpsee::core::async_trait]
impl BlockDownloader<Block> for BlockResponses {
    fn protocol_name(&self) -> &ProtocolName {
        self.decoder.protocol_name()
    }

    async fn download_blocks(
        &self,
        who: PeerId,
        request: BlockRequest<Block>,
    ) -> Result<Result<(Vec<u8>, ProtocolName), RequestFailure>, oneshot::Canceled> {
        self.requested.lock().push((who, request));
        Ok(Ok((self.response.lock().clone(), self.protocol_name().clone())))
    }

    fn block_response_into_blocks(
        &self,
        request: &BlockRequest<Block>,
        response: Vec<u8>,
    ) -> Result<Vec<BlockData<Block>>, BlockResponseError> {
        let _ = self.conversions.fetch_add(1, Ordering::Relaxed);
        self.decoder.block_response_into_blocks(request, response)
    }
}

fn block_response(headers: &[shukuzo_core::block::Header]) -> Vec<u8> {
    sc_network_sync::BlockResponse {
        blocks: headers
            .iter()
            .map(|header| sc_network_sync::BlockData {
                hash: Encode::encode(&header.hash()),
                header: Encode::encode(header),
                ..Default::default()
            })
            .collect(),
    }
    .encode_to_vec()
}

fn downloads(
    store: &Arc<shukuzo_store::Store>,
    inner: Arc<dyn BlockDownloader<Block>>,
) -> Arc<crate::request::Downloader> {
    let counts = Arc::new(
        shukuzo_store::execution::Requests::open(
            Arc::clone(store),
            crate::service::STATE_REQUEST_CACHE_BYTES,
        )
        .unwrap(),
    );
    crate::request::Downloader::new(inner, Arc::clone(store), counts)
}

fn bounded_full_strategy(
    client: &Arc<Warped>,
    responses: &Arc<BlockResponses>,
    store: &Arc<shukuzo_store::Store>,
    maximum: u32,
) -> Strategy {
    let downloader = downloads(store, responses.clone());
    let chain = ChainSync::new(
        ChainSyncMode::Full,
        Arc::clone(client),
        1,
        maximum,
        "/state/2".into(),
        downloader.clone(),
        None,
        core::iter::empty(),
    )
    .unwrap();
    Strategy::new(Box::new(chain), Arc::clone(store), downloader, Mode::Full)
}

fn exhaust_alternate_requests(
    counts: &shukuzo_store::execution::Requests,
    peer: &PeerId,
    original: &BlockRequest<Block>,
) {
    let mut request = original.clone();
    let maximum = request.max.unwrap();
    if maximum == 1 {
        request.direction = Direction::Ascending;
        spend_request(counts, peer, &request);
    }
    for maximum in 1..maximum {
        request.max = Some(maximum);
        spend_request(counts, peer, &request);
    }
}

fn spend_request(
    counts: &shukuzo_store::execution::Requests,
    peer: &PeerId,
    request: &BlockRequest<Block>,
) {
    let key = crate::request::block_key(request);
    let number = match request.from {
        FromBlock::Number(number) => number,
        FromBlock::Hash(_) => 0,
    };
    for send in 0..2 {
        assert!(counts.reserve_block(&peer.to_bytes(), number, &key).unwrap(), "send {send}");
    }
}

#[tokio::test]
async fn chain_sync_never_sends_a_third_body_request_across_restarts() {
    tokio::time::timeout(core::time::Duration::from_secs(10), async {
        let (_directory, store, _) = crate::execution::state::tests::starting();
        let client = Warped::new();
        client.imported.store(true, Ordering::Relaxed);
        let responses = BlockResponses::new(&client);
        let peer = PeerId::random();
        let handle = NetworkServiceProvider::new().handle();
        let mut headers = vec![client.target.clone()];
        for _ in 0..128 {
            let parent = headers.last().unwrap();
            headers.push(shukuzo_test_support::history::child(
                parent,
                parent.state_root,
            ));
        }
        let body = block_response(&headers[1..].iter().rev().cloned().collect::<Vec<_>>());
        let mut sends = Vec::new();
        for life in 0..3 {
            let counts = Arc::new(
                shukuzo_store::execution::Requests::open(
                    Arc::clone(&store),
                    crate::service::STATE_REQUEST_CACHE_BYTES,
                )
                .unwrap(),
            );
            if life == 2 {
                let asked = responses.requested.lock();
                let spent = asked.iter().find(|(_, request)| request.fields.contains(BlockAttributes::BODY)).unwrap();
                exhaust_alternate_requests(&counts, &peer, &spent.1);
            }
            let downloader = crate::request::Downloader::new(
                responses.clone(),
                Arc::clone(&store),
                Arc::clone(&counts),
            );
            let chain = ChainSync::new(
                ChainSyncMode::Full,
                Arc::clone(&client),
                1,
                128,
                "/state/2".into(),
                downloader.clone(),
                None,
                core::iter::empty(),
            )
            .unwrap();
            let mut strategy = Strategy::new(Box::new(chain), Arc::clone(&store), downloader, Mode::Full);
            strategy.add_peer(peer, header(1000, client.target.hash()).hash(), 1000);
            *responses.response.lock() = block_response(core::slice::from_ref(&client.target));
            let ancestry = one_block_request(strategy.actions(&handle).unwrap());
            answer_block_request(&mut strategy, ancestry).await;
            *responses.response.lock() = body.clone();
            let SyncingAction::StartRequest { request, peer_id: _, key: _, remove_obsolete: _ } =
                one_block_request(strategy.actions(&handle).unwrap())
            else {
                unreachable!("one_block_request returns a request")
            };
            // The peer fulfilled the request, but its result never reaches this sync instance.
            let lost = request.await;
            if life == 2 {
                assert!(
                    matches!(lost, Err(oneshot::Canceled)),
                    "local exhaustion must reach the SDK engine as cancellation, never a penalized network failure"
                );
            } else {
                assert!(matches!(lost, Ok(Ok(_))));
            }
            sends.push(
                responses
                    .requested
                    .lock()
                    .iter()
                    .filter(|(_, request)| request.fields.contains(BlockAttributes::BODY))
                    .count(),
            );
            assert!(
                sends[life] <= 2,
                "a third identical BODY request reached the peer"
            );
            if life == 2 {
                let fresh = PeerId::random();
                strategy.add_peer(fresh, header(1000, client.target.hash()).hash(), 1000);
                *responses.response.lock() = block_response(core::slice::from_ref(&client.target));
                let ancestry = one_block_request(strategy.actions(&handle).unwrap());
                answer_block_request(&mut strategy, ancestry).await;
                *responses.response.lock() = body.clone();
                let next = one_block_request(strategy.actions(&handle).unwrap());
                answer_block_request(&mut strategy, next).await;
                let actions = strategy.actions(&handle).unwrap();
                assert!(actions.iter().any(|action| matches!(action,
                    SyncingAction::ImportBlocks { blocks, origin: _ }
                        if blocks.len() == 128 && blocks.last().unwrap().header.as_ref().unwrap().number > client.target.number
                )), "another connected peer resumes the range beyond the reopened best");
                assert!(!actions.iter().any(|action| matches!(action, SyncingAction::DropPeer(_))),
                    "the strategy forwards no reputation disconnect action for local exhaustion");
                assert_eq!(responses.requested.lock().iter().filter(|(sender, request)| *sender == fresh && request.fields.contains(BlockAttributes::BODY)).count(), 1);
            }
            drop(strategy);
            drop(counts);
        }
        assert_eq!(sends, [1, 2, 2]);
        let requested = responses.requested.lock();
        let body = requested
            .iter()
            .filter(|(sender, request)| *sender == peer && request.fields.contains(BlockAttributes::BODY))
            .collect::<Vec<_>>();
        assert_eq!(body[0].0, peer);
        assert_eq!(
            crate::request::block_key(&body[0].1),
            crate::request::block_key(&body[1].1)
        );
        assert_eq!(
            body[0].1.from,
            FromBlock::Number(client.target.number + 128)
        );
        assert_eq!(body[0].1.max, Some(128));
        assert_eq!(
            requested
                .iter()
                .filter(|(sender, request)| *sender == peer && !request.fields.contains(BlockAttributes::BODY))
                .count(),
            3,
            "ancestry probes remain possible after the BODY send budget is spent"
        );
    })
    .await
    .unwrap();
}

fn import_sync_blocks(
    store: &shukuzo_store::Store,
    strategy: &mut Strategy,
    actions: Vec<SyncingAction<Block>>,
    peer: PeerId,
) {
    let blocks = actions
        .into_iter()
        .find_map(|action| {
            if let SyncingAction::ImportBlocks { blocks, origin: _ } = action {
                Some(blocks)
            } else {
                None
            }
        })
        .expect("the range must reach the import queue");
    let count = blocks.len();
    let mut results = Vec::new();
    for block in blocks {
        assert_eq!(block.origin, Some(peer));
        let header = block.header.unwrap();
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, header.parent_hash).unwrap();
        let (root, transaction) = operation
            .state()
            .unwrap()
            .unwrap()
            .storage_root(core::iter::empty::<(&[u8], Option<&[u8]>)>(), StateVersion::V1);
        assert_eq!(root, header.state_root);
        operation.update_db_storage(transaction).unwrap();
        operation.update_storage(Vec::new(), Vec::new()).unwrap();
        operation
            .set_block_data(
                header.clone(),
                block.body,
                block.indexed_body,
                block.justifications,
                NewBlockState::Best,
            )
            .unwrap();
        store.commit_operation(operation).unwrap();
        results.push((
            Ok(sc_consensus::BlockImportStatus::ImportedUnknown(
                header.number,
                sc_consensus::ImportedAux::default(),
                None,
            )),
            header.hash(),
        ));
    }
    strategy.on_blocks_processed(count, count, results);
}

#[tokio::test]
async fn one_peer_advances_best_after_two_unapplied_block_responses() {
    shukuzo_test_utils::wait::completed("one peer advances from the reopened store", async {
        let (directory, store, _) = crate::execution::state::tests::starting();
        let chain = Arc::clone(store.chain());
        let genesis = chain.genesis().clone();
        let client = Arc::new(Warped {
            genesis: genesis.hash(),
            target: genesis.clone(),
            imported: AtomicBool::new(true),
        });
        let responses = BlockResponses::new(&client);
        let handle = NetworkServiceProvider::new().handle();
        let peer = PeerId::random();
        let mut headers = vec![genesis];
        let window = crate::cli::MAX_BLOCKS_PER_REQUEST;
        for _ in 0..=window {
            let parent = headers.last().unwrap();
            headers.push(shukuzo_test_support::history::child(parent, parent.state_root));
        }
        let best = headers.last().unwrap();
        for _ in 0..2 {
            let mut strategy = bounded_full_strategy(&client, &responses, &store, window);
            strategy.add_peer(peer, best.hash(), best.number);
            *responses.response.lock() = block_response(
                &headers[1..headers.len() - 1].iter().rev().cloned().collect::<Vec<_>>(),
            );
            let request = one_block_request(strategy.actions(&handle).unwrap());
            answer_block_request(&mut strategy, request).await;
        }
        assert_eq!(store.info().best_number, 0);
        let asked = responses.requested.lock()[0].1.clone();
        let original = crate::request::block_key(&asked);
        assert_eq!(asked.from, FromBlock::Number(window));
        assert_eq!(asked.max, Some(window));
        assert_eq!(crate::request::block_key(&responses.requested.lock()[1].1), original);
        let mut first = asked.clone();
        first.from = FromBlock::Number(1);
        first.max = Some(1);
        let counts = shukuzo_store::execution::Requests::open(
            Arc::clone(&store),
            crate::service::STATE_REQUEST_CACHE_BYTES,
        )
        .unwrap();
        spend_request(&counts, &peer, &first);
        drop(counts);

        let image = shukuzo_test_utils::directory::scratch();
        let path = image.path().join("store");
        shukuzo_test_utils::directory::copy(directory.path(), &path);
        let reopened = reopen_sync_store(&path, chain);
        let mut strategy = bounded_full_strategy(&client, &responses, &reopened, window);
        strategy.add_peer(peer, best.hash(), best.number);

        let mut requests = strategy.actions(&handle).unwrap();
        for (low, high) in [(2, headers.len() - 1), (1, 2), (headers.len() - 1, headers.len())] {
            *responses.response.lock() =
                block_response(&headers[low..high].iter().rev().cloned().collect::<Vec<_>>());
            answer_block_request(&mut strategy, one_block_request(requests)).await;
            let (imports, next): (Vec<_>, Vec<_>) =
                strategy.actions(&handle).unwrap().into_iter().partition(|action| {
                    matches!(action, SyncingAction::ImportBlocks { blocks, origin: _ } if !blocks.is_empty())
                });
            if !imports.is_empty() {
                import_sync_blocks(&reopened, &mut strategy, imports, peer);
            }
            requests = next;
        }
        let info = reopened.info();
        assert_eq!((info.best_number, info.best_hash), (best.number, best.hash()));
        assert_eq!(strategy.reputation_disconnects().borrow().0, 0);
        let requested = responses.requested.lock();
        assert!(requested.iter().all(|(sender, _)| *sender == peer));
        assert_eq!(requested[2].1.from, asked.from);
        assert_eq!(requested[2].1.max, Some(window - 1));
        assert_eq!(requested[3].1.from, first.from);
        assert_eq!(requested[3].1.max, first.max);
        assert_eq!(requested[3].1.direction, Direction::Ascending);
        assert_eq!(
            requested
                .iter()
                .filter(|(_, request)| crate::request::block_key(request) == original)
                .count(),
            2,
        );
    })
    .await;
}

/// `parent`'s child as the best block with `code` as its code, unexecuted, and the operation that
/// commits it.
fn code_operation(
    store: &shukuzo_store::Store,
    parent: &shukuzo_core::block::Header,
    code: &[u8],
) -> (shukuzo_core::block::Header, shukuzo_store::BlockImportOperation) {
    let key = sp_storage::well_known_keys::CODE;
    let mut operation = store.begin_operation().unwrap();
    store.begin_state_operation(&mut operation, parent.hash()).unwrap();
    let (root, transaction) = operation
        .state()
        .unwrap()
        .unwrap()
        .storage_root([(key, Some(code))].into_iter(), StateVersion::V1);
    let header = shukuzo_test_support::history::child(parent, root);
    operation.update_db_storage(transaction).unwrap();
    operation.update_storage(vec![(key.to_vec(), Some(code.to_vec()))], Vec::new()).unwrap();
    operation
        .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Best)
        .unwrap();
    (header, operation)
}

/// A block whose state holds code this binary cannot prepare does not enter the store, which
/// holds import for it; from then on every forward send chain sync starts waits at the park
/// before it reaches its peer, and chain sync keeps its peers and reports none of them.
#[tokio::test]
async fn code_this_binary_cannot_prepare_holds_requests_without_a_peer_report() {
    let (_directory, store, _) = crate::execution::state::tests::starting();
    let genesis = store.chain().genesis().clone();
    let missing = wat::parse_str(
        r#"(module (import "env" "ext_probe_missing_version_1" (func)) (memory (export "memory") 2) (global (export "__heap_base") i32 (i32.const 1024)))"#,
    )
    .unwrap();
    let (upgrade, operation) = code_operation(&store, &genesis, &missing);
    let client = Arc::new(Warped {
        genesis: genesis.hash(),
        target: genesis.clone(),
        imported: AtomicBool::new(true),
    });
    let responses = BlockResponses::new(&client);
    let mut strategy = bounded_full_strategy(&client, &responses, &store, 8);
    strategy.update_chain_info(&genesis.hash(), genesis.number);
    let handle = NetworkServiceProvider::new().handle();
    let (peer, other) = (PeerId::random(), PeerId::random());
    let mut headers = vec![upgrade.clone()];
    for _ in 0..4 {
        let parent = headers.last().unwrap();
        headers.push(shukuzo_test_support::history::child(parent, parent.state_root));
    }
    let announced = headers.last().unwrap().clone();
    strategy.add_peer(peer, announced.hash(), announced.number);
    let _ = one_block_request(strategy.actions(&handle).unwrap());

    assert!(store.holding().watch().borrow().is_none());
    let refused = store.commit_operation(operation).unwrap_err();
    assert!(store.header(upgrade.hash()).unwrap().is_none());
    assert_eq!(store.info().best_hash, genesis.hash());
    let Some(shukuzo_store::ImportHold::Code(held)) = store.holding().watch().borrow().clone()
    else {
        panic!("the refusal holds import")
    };
    assert_eq!(held.block, 2);
    assert_eq!(held.code.imports(), ["env:ext_probe_missing_version_1"]);
    assert_eq!(
        held.to_string(),
        "block #2 runs code that needs host function env:ext_probe_missing_version_1, which this Shukuzo lacks; a newer Shukuzo runs it"
    );
    strategy.on_blocks_processed(
        1,
        1,
        vec![(
            Err(sc_consensus::BlockImportError::Other(sp_consensus::Error::ClientImport(format!(
                "{refused}"
            )))),
            upgrade.hash(),
        )],
    );
    let later = shukuzo_test_support::history::child(&announced, announced.state_root);
    let _ = strategy.on_validated_block_announce(true, peer, &best(&later));
    strategy.add_peer(other, later.hash(), later.number);
    let requested = responses.requested.lock().len();
    let mut parked = 0;
    for _ in 0..3 {
        for action in strategy.actions(&handle).unwrap() {
            assert!(!matches!(action, SyncingAction::DropPeer(_)), "{action:?}");
            if let SyncingAction::StartRequest { request, peer_id: _, key: _, remove_obsolete: _ } =
                action
            {
                assert!(request.now_or_never().is_none(), "a forward send waits while held");
                parked += 1;
            }
        }
    }
    assert!(parked > 0, "chain sync starts its sends");
    assert_eq!(responses.requested.lock().len(), requested, "no send reaches a peer");
    assert_eq!(strategy.num_peers(), 2);
    assert_eq!(strategy.status().num_peers, 2);
    assert_eq!(strategy.reputation_disconnects().borrow().0, 0);
}

fn reopen_sync_store(
    path: &std::path::Path,
    chain: Arc<shukuzo_store::chain::Chain>,
) -> Arc<shukuzo_store::Store> {
    shukuzo_store::testing::open(
        path,
        shukuzo_store::chain::Request::from(chain),
        None,
        shukuzo_store::sync::testing::observed,
    )
}

#[tokio::test]
async fn twenty_restarts_at_the_head_recover_on_a_new_announcement() {
    shukuzo_test_utils::wait::completed(
        "twenty head restarts recover after a newer announcement",
        async {
            let (directory, store, _) = crate::execution::state::tests::starting();
            let chain = Arc::clone(store.chain());
            let genesis = chain.genesis().clone();
            let first = shukuzo_test_support::history::child(&genesis, genesis.state_root);
            let next = shukuzo_test_support::history::child(&first, first.state_root);
            let client = Arc::new(Warped {
                genesis: genesis.hash(),
                target: genesis.clone(),
                imported: AtomicBool::new(true),
            });
            let responses = BlockResponses::new(&client);
            let peer = PeerId::random();
            let handle = NetworkServiceProvider::new().handle();
            // Drop each store before the scratch directory that contains it.
            let mut live = (store, directory.path().to_path_buf(), directory);
            let mut cancellations = 0;
            for life in 0..=20 {
                let store = Arc::clone(&live.0);
                assert_eq!(store.info().best_number, 0);
                let counts = Arc::new(
                    shukuzo_store::execution::Requests::open(
                        Arc::clone(&store),
                        crate::service::STATE_REQUEST_CACHE_BYTES,
                    )
                    .unwrap(),
                );
                if life == 2 {
                    let spent = responses.requested.lock()[0].1.clone();
                    exhaust_alternate_requests(&counts, &peer, &spent);
                }
                let admitted = crate::request::Downloader::new(
                    responses.clone(),
                    Arc::clone(&store),
                    Arc::clone(&counts),
                );
                let mut strategy = Strategy::new(
                    Box::new(chain_sync(&client, &admitted)),
                    Arc::clone(&store),
                    Arc::clone(&admitted),
                    Mode::Full,
                );
                strategy.add_peer(peer, first.hash(), first.number);
                *responses.response.lock() = block_response(core::slice::from_ref(&first));
                if life < 20 {
                    let request = one_block_request(strategy.actions(&handle).unwrap());
                    if life < 2 {
                        answer_block_request(&mut strategy, request).await;
                        let actions = strategy.actions(&handle).unwrap();
                        import_sync_blocks(&store, &mut strategy, actions, peer);
                        assert_eq!(store.info().best_hash, first.hash());
                    } else {
                        let SyncingAction::StartRequest {
                            request,
                            peer_id: _,
                            key: _,
                            remove_obsolete: _,
                        } = request
                        else {
                            unreachable!("one_block_request returns a request")
                        };
                        assert!(matches!(request.await, Err(oneshot::Canceled)));
                        cancellations += 1;
                    }
                } else {
                    // Exercise the announcement on an idle SDK session, independently of its private
                    // disconnect clock; the earlier lives exercised cancellation of active downloads.
                    let spent = responses.requested.lock()[0].1.clone();
                    let canceled = admitted.download_blocks(peer, spent).await;
                    assert!(matches!(canceled, Err(oneshot::Canceled)));
                    cancellations += 1;
                    assert_eq!(cancellations, 19);
                    assert_eq!(responses.requested.lock().len(), 2);
                    assert_eq!(
                        strategy.on_validated_block_announce(true, peer, &best(&next)),
                        Some((next.hash(), next.number))
                    );
                    *responses.response.lock() = block_response(&[next.clone(), first.clone()]);
                    let request = one_block_request(strategy.actions(&handle).unwrap());
                    answer_block_request(&mut strategy, request).await;
                    let actions = strategy.actions(&handle).unwrap();
                    import_sync_blocks(&store, &mut strategy, actions, peer);
                    assert_eq!(
                        (store.info().best_hash, store.info().best_number),
                        (next.hash(), 2),
                        "recovery must import and advance the node's actual best"
                    );
                    assert_eq!(responses.requested.lock().len(), 3);
                }
                let image = shukuzo_test_utils::directory::scratch();
                let path = image.path().join("store");
                shukuzo_test_utils::directory::copy(&live.1, &path);
                let recovered = reopen_sync_store(&path, Arc::clone(&chain));
                assert_eq!(
                    recovered.info().best_number,
                    if life == 20 { 2 } else { 0 },
                    "only a completed multi-block input must survive the pre-drop kill image"
                );
                if life == 20 {
                    let state =
                        recovered.state_at(next.hash(), TrieCacheContext::Untrusted).unwrap();
                    assert_eq!(
                        state.storage_root(core::iter::empty(), StateVersion::V1).0,
                        next.state_root
                    );
                }
                drop(strategy);
                drop(admitted);
                drop(counts);
                drop(store);
                live = (recovered, path, image);
            }
            let requested = responses.requested.lock();
            let old = crate::request::block_key(&requested[0].1);
            assert_eq!(crate::request::block_key(&requested[1].1), old);
            assert_ne!(crate::request::block_key(&requested[2].1), old);
        },
    )
    .await;
}

#[tokio::test]
async fn a_new_announcement_releases_only_the_spent_request() {
    let run = async |(drain_first, restart_sdk)| {
        let (_directory, store, _) = crate::execution::state::tests::starting();
        let client = Warped::new();
        client.imported.store(true, Ordering::Relaxed);
        let responses = BlockResponses::new(&client);
        let counts = Arc::new(
            shukuzo_store::execution::Requests::open(
                Arc::clone(&store),
                crate::service::STATE_REQUEST_CACHE_BYTES,
            )
            .unwrap(),
        );
        let downloader = crate::request::Downloader::new(
            responses.clone(),
            Arc::clone(&store),
            Arc::clone(&counts),
        );
        let first = shukuzo_test_support::history::child(&client.target, client.target.state_root);
        let next = shukuzo_test_support::history::child(&first, first.state_root);
        let peer = PeerId::random();
        let spent = BlockRequest::<Block> {
            id: 0,
            fields: BlockAttributes::HEADER
                | BlockAttributes::BODY
                | BlockAttributes::JUSTIFICATION,
            from: FromBlock::Hash(first.hash()),
            direction: Direction::Descending,
            max: Some(1),
        };
        let key = crate::request::block_key(&spent);
        spend_request(&counts, &peer, &spent);
        exhaust_alternate_requests(&counts, &peer, &spent);
        let chain = || {
            ChainSync::new(
                ChainSyncMode::Full,
                Arc::clone(&client),
                1,
                128,
                "/state/2".into(),
                downloader.clone(),
                None,
                core::iter::empty(),
            )
            .unwrap()
        };
        let mut strategy =
            Strategy::new(Box::new(chain()), Arc::clone(&store), downloader.clone(), Mode::Full);
        let handle = NetworkServiceProvider::new().handle();
        strategy.add_peer(peer, first.hash(), first.number);
        *responses.response.lock() = block_response(core::slice::from_ref(&client.target));
        let ancestry = one_block_request(strategy.actions(&handle).unwrap());
        answer_block_request(&mut strategy, ancestry).await;
        if restart_sdk {
            let SyncingAction::StartRequest { request, peer_id: _, key: _, remove_obsolete: _ } =
                one_block_request(strategy.actions(&handle).unwrap())
            else {
                unreachable!("one_block_request returns a request")
            };
            assert!(matches!(request.await, Err(oneshot::Canceled)));
        } else {
            // Keep this live-session case idle at denial; the restart case above covers
            // cancellation during an active SDK download and its private std-clock hold.
            let canceled = downloader.download_blocks(peer, spent.clone()).await;
            assert!(matches!(canceled, Err(oneshot::Canceled)));
        }
        if drain_first {
            assert!(strategy.actions(&handle).unwrap().is_empty());
            assert_eq!(strategy.num_peers(), 0);

            // Repetition and non-best announcements must not retry the spent identity.
            assert_eq!(
                strategy.on_validated_block_announce(true, peer, &best(&first)),
                Some((first.hash(), first.number))
            );
            assert_eq!(
                strategy.on_validated_block_announce(false, peer, &best(&next)),
                Some((next.hash(), next.number))
            );
            assert!(strategy.actions(&handle).unwrap().is_empty());
            assert_eq!(strategy.num_peers(), 0);
        }
        assert_eq!(strategy.on_validated_block_announce(true, peer, &best(&next)), None);
        assert_eq!(
            strategy.num_peers(),
            1,
            "a fresh announced range needs no local progress or physical reconnect"
        );
        let ancestry = one_block_request(strategy.actions(&handle).unwrap());
        answer_block_request(&mut strategy, ancestry).await;
        assert_eq!(strategy.status().best_seen_block, Some(next.number));
        assert_eq!(
            strategy.reputation_disconnects().borrow().0,
            0,
            "a local cancellation must not produce a reputation disconnect"
        );
        if restart_sdk {
            assert!(strategy.actions(&handle).unwrap().is_empty());
            // A new SDK session has no busy-peer disconnect hold; request counts survive it.
            drop(strategy);
            strategy = Strategy::new(
                Box::new(chain()),
                Arc::clone(&store),
                downloader.clone(),
                Mode::Full,
            );
            strategy.add_peer(peer, next.hash(), next.number);
            let ancestry = one_block_request(strategy.actions(&handle).unwrap());
            answer_block_request(&mut strategy, ancestry).await;
        }
        let expected = [next.clone(), first];
        *responses.response.lock() = block_response(&expected);
        let range = one_block_request(strategy.actions(&handle).unwrap());
        answer_block_request(&mut strategy, range).await;
        let actions = strategy.actions(&handle).unwrap();
        assert!(
            !actions.iter().any(|action| matches!(action, SyncingAction::DropPeer(_))),
            "a local cancellation must not produce a reputation disconnect"
        );
        let imported = actions
            .into_iter()
            .find_map(|action| {
                if let SyncingAction::ImportBlocks { blocks, origin: _ } = action {
                    Some(blocks)
                } else {
                    None
                }
            })
            .expect("ChainSync must forward the recovered BODY response to import");
        assert_eq!(
            imported.iter().map(|block| block.hash).collect::<Vec<_>>(),
            [expected[1].hash(), expected[0].hash()]
        );
        assert!(imported.iter().all(|block| block.origin == Some(peer)));
        assert_eq!(strategy.reputation_disconnects().borrow().0, 0);
        let requests = responses.requested.lock();
        let bodies = requests
            .iter()
            .filter(|(_, request)| request.fields.contains(BlockAttributes::BODY))
            .collect::<Vec<_>>();
        assert_eq!(bodies.len(), 1);
        assert_eq!(bodies[0].0, peer);
        assert_eq!(bodies[0].1.from, FromBlock::Hash(next.hash()));
        assert_eq!(bodies[0].1.max, Some(2));
        assert!(
            !counts.reserve_block(&peer.to_bytes(), 101, &key).unwrap(),
            "the old identity stays spent"
        );
    };
    let _ = tokio::time::timeout(
        core::time::Duration::from_secs(5),
        futures::future::join_all(
            [(true, false), (false, false), (true, true), (false, true)].map(run),
        ),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn completed_import_batches_recover_their_best_state_bodies_and_consensus() {
    for (blocks, input) in [(1_u32, 128_usize), (128, 128), (3, 4)] {
        let (directory, store, _) = crate::execution::state::tests::starting();
        let chain = Arc::clone(store.chain());
        let mut parent = chain.genesis().hash();
        let mut imported = Vec::new();
        let mut results = Vec::new();
        let key = b"batch:height";
        for number in 1..=blocks {
            let value = Encode::encode(&number);
            let mut operation = store.begin_operation().unwrap();
            store.begin_state_operation(&mut operation, parent).unwrap();
            let (root, transaction) = operation.state().unwrap().unwrap().storage_root(
                core::iter::once((key.as_slice(), Some(value.as_slice()))),
                StateVersion::V1,
            );
            let body =
                vec![sp_runtime::OpaqueExtrinsic::from_bytes(&Encode::encode(&value)).unwrap()];
            let mut header = shukuzo_test_support::history::header(number, parent, root);
            header.extrinsics_root = BlakeTwo256::ordered_trie_root(
                body.iter().map(Encode::encode).collect(),
                StateVersion::V0,
            );
            operation.update_db_storage(transaction).unwrap();
            operation
                .update_storage(vec![(key.to_vec(), Some(value.clone()))], Vec::new())
                .unwrap();
            operation
                .set_block_data(header.clone(), Some(body.clone()), None, None, NewBlockState::Best)
                .unwrap();
            let consensus = format!("consensus:{number}").into_bytes();
            operation.insert_aux([(consensus.clone(), Some(value.clone()))]).unwrap();
            store.commit_operation(operation).unwrap();
            parent = header.hash();
            results.push((
                Ok(sc_consensus::BlockImportStatus::ImportedUnknown(
                    number,
                    sc_consensus::ImportedAux::default(),
                    None,
                )),
                parent,
            ));
            imported.push((header, body, consensus, value));
        }
        while results.len() < input {
            let failure = if results.len() == blocks as usize {
                sc_consensus::BlockImportError::UnknownParent
            } else {
                sc_consensus::BlockImportError::Cancelled
            };
            results.push((Err(failure), sp_core::H256::repeat_byte(7)));
        }
        let client = Warped::new();
        client.imported.store(true, Ordering::Relaxed);
        let downloader = Recording::new();
        let counts = Arc::new(
            shukuzo_store::execution::Requests::open(
                Arc::clone(&store),
                crate::service::STATE_REQUEST_CACHE_BYTES,
            )
            .unwrap(),
        );
        let peer = PeerId::random().to_bytes();
        let request = |from| BlockRequest::<Block> {
            id: 0,
            fields: BlockAttributes::HEADER
                | BlockAttributes::BODY
                | BlockAttributes::JUSTIFICATION,
            from,
            direction: Direction::Descending,
            max: Some(1),
        };
        let mut completed = imported
            .iter()
            .flat_map(|(header, _, _, _)| {
                [FromBlock::Number(header.number), FromBlock::Hash(header.hash())].map(|from| {
                    let number = match &from {
                        FromBlock::Number(number) => *number,
                        FromBlock::Hash(_) => 0,
                    };
                    (number, crate::request::block_key(&request(from)))
                })
            })
            .collect::<Vec<_>>();
        if blocks > 1 {
            for (from, direction) in [
                (FromBlock::Number(blocks), Direction::Descending),
                (FromBlock::Number(1), Direction::Ascending),
            ] {
                let mut range = request(from);
                range.max = Some(blocks);
                range.direction = direction;
                let number = match &range.from {
                    FromBlock::Number(number) => *number,
                    FromBlock::Hash(_) => 0,
                };
                completed.push((number, crate::request::block_key(&range)));
            }
        }
        let mut crossing = request(FromBlock::Number(blocks));
        crossing.direction = Direction::Ascending;
        crossing.max = Some(2);
        let mut indexed = request(FromBlock::Number(blocks));
        indexed.fields |= BlockAttributes::INDEXED_BODY;
        let unfinished = [
            (0, crate::request::block_key(&request(FromBlock::Number(blocks + 1)))),
            (
                blocks,
                crate::request::block_key(&request(FromBlock::Hash(sp_core::H256::repeat_byte(7)))),
            ),
            (0, crate::request::block_key(&crossing)),
            (0, crate::request::block_key(&indexed)),
        ];
        let retired_unknown =
            crate::request::block_key(&request(FromBlock::Hash(sp_core::H256::repeat_byte(8))));
        for (number, key) in completed
            .iter()
            .map(|(number, key)| (*number, key))
            .chain(unfinished.iter().map(|(number, key)| (*number, key)))
            .chain(core::iter::once((0, &retired_unknown)))
        {
            for _ in 0..2 {
                assert!(counts.reserve_block(&peer, number, key).unwrap());
            }
        }
        let genesis = store.chain().genesis_hash();
        for _ in 0..2 {
            assert!(counts.reserve(&peer, 0, genesis.as_bytes(), &[]).unwrap());
        }
        let admitted = crate::request::Downloader::new(
            downloader.clone(),
            Arc::clone(&store),
            Arc::clone(&counts),
        );
        let mut strategy = Strategy::new(
            Box::new(chain_sync(&client, &admitted)),
            Arc::clone(&store),
            admitted,
            Mode::Full,
        );
        strategy.on_blocks_processed(blocks as usize, input, results);
        for (number, key) in &completed {
            assert!(
                !counts.reserve_block(&peer, *number, key).unwrap(),
                "unfinalized imports still allow fork recovery to revisit a range"
            );
        }

        // Copy before either the strategy or store drops: close must not supply durability.
        let image = shukuzo_test_utils::directory::scratch();
        let path = image.path().join("store");
        shukuzo_test_utils::directory::copy(directory.path(), &path);
        let recovered = shukuzo_store::testing::open(
            &path,
            shukuzo_store::chain::Request::from(chain),
            None,
            shukuzo_store::sync::testing::observed,
        );
        let info = recovered.info();
        assert_eq!(
            (info.best_hash, info.best_number, info.finalized_number),
            (parent, blocks, 0),
            "batch completion must retain its imported prefix without finality or clean close"
        );
        for (header, body, consensus, value) in &imported {
            let hash = header.hash();
            assert_eq!(recovered.header(hash).unwrap(), Some(header.clone()));
            assert_eq!(
                sp_blockchain::Backend::body(&*recovered, hash).unwrap(),
                Some(body.clone())
            );
            let state = recovered.state_at(hash, TrieCacheContext::Untrusted).unwrap();
            assert_eq!(state.storage(key).unwrap(), Some(value.clone()));
            assert_eq!(recovered.get_aux(consensus).unwrap(), Some(value.clone()));
        }

        if blocks == 128 {
            let target = imported.last().unwrap().0.clone();
            let client = Arc::new(Warped {
                genesis: recovered.chain().genesis_hash(),
                target: target.clone(),
                imported: AtomicBool::new(true),
            });
            let responses = BlockResponses::new(&client);
            let counts = Arc::new(
                shukuzo_store::execution::Requests::open(
                    Arc::clone(&recovered),
                    crate::service::STATE_REQUEST_CACHE_BYTES,
                )
                .unwrap(),
            );
            let admitted =
                crate::request::Downloader::new(responses.clone(), Arc::clone(&recovered), counts);
            let sdk = ChainSync::new(
                ChainSyncMode::Full,
                Arc::clone(&client),
                1,
                128,
                "/state/2".into(),
                admitted.clone(),
                None,
                core::iter::empty(),
            )
            .unwrap();
            let mut following =
                Strategy::new(Box::new(sdk), Arc::clone(&recovered), admitted, Mode::Full);
            let remote = PeerId::from_bytes(&peer).unwrap();
            let mut headers = vec![target];
            for _ in 0..256 {
                let parent = headers.last().unwrap();
                headers.push(shukuzo_test_support::history::child(parent, parent.state_root));
            }
            let best = headers.last().unwrap();
            following.add_peer(remote, best.hash(), best.number);
            let handle = NetworkServiceProvider::new().handle();
            *responses.response.lock() = block_response(&headers[..1]);
            let ancestry = one_block_request(following.actions(&handle).unwrap());
            answer_block_request(&mut following, ancestry).await;
            *responses.response.lock() =
                block_response(&headers[1..=128].iter().rev().cloned().collect::<Vec<_>>());
            let range = one_block_request(following.actions(&handle).unwrap());
            answer_block_request(&mut following, range).await;
            assert!(following.actions(&handle).unwrap().iter().any(|action| matches!(action,
                SyncingAction::ImportBlocks { blocks: imported, origin: _ }
                    if imported.len() == 128 && imported[0].header.as_ref().unwrap().number == blocks + 1
            )));
            let requests = responses.requested.lock();
            let body = requests
                .iter()
                .find(|(_, request)| request.fields.contains(BlockAttributes::BODY))
                .unwrap();
            assert_eq!(body.1.from, FromBlock::Number(blocks + 128));
            assert_eq!(body.1.max, Some(128));
        }

        let mut operation = store.begin_operation().unwrap();
        for (header, _, _, _) in &imported {
            operation.mark_finalized(header.hash(), None).unwrap();
        }
        store.commit_operation(operation).unwrap();
        strategy.on_block_finalized(&parent, blocks);
        drop(strategy);
        drop(counts);
        let counts = shukuzo_store::execution::Requests::open(
            Arc::clone(&store),
            crate::service::STATE_REQUEST_CACHE_BYTES,
        )
        .unwrap();
        for (number, key) in &completed {
            assert!(
                counts.reserve_block(&peer, *number, key).unwrap(),
                "finalized, fully held ranges must leave both durable ledger tables"
            );
        }
        assert!(
            counts.reserve_block(&peer, 0, &retired_unknown).unwrap(),
            "unknown hash rows recorded before finality passed must retire"
        );
        for (number, key) in unfinished {
            assert!(
                !counts.reserve_block(&peer, number, &key).unwrap(),
                "finality cannot retire future, crossing, current-head unknown or unsupported requests"
            );
        }
        assert!(!counts.reserve(&peer, 0, genesis.as_bytes(), &[]).unwrap());
    }
}

fn one_block_request(actions: Vec<SyncingAction<Block>>) -> SyncingAction<Block> {
    let mut requests = actions.into_iter().filter(|action| {
        matches!(
            action,
            SyncingAction::StartRequest { peer_id: _, key: _, request: _, remove_obsolete: _ }
        )
    });
    let request = requests.next().expect("one SDK request");
    assert!(requests.next().is_none());
    request
}

async fn answer_block_request(strategy: &mut Strategy, action: SyncingAction<Block>) {
    let SyncingAction::StartRequest { peer_id, key, request, remove_obsolete: _ } = action else {
        panic!("expected an SDK request");
    };
    let (response, protocol) = request.await.unwrap().unwrap();
    strategy.on_generic_response(&peer_id, key, protocol, response);
}

#[tokio::test]
async fn a_connected_sdk_peer_is_released_after_count_rejection() {
    let client = Warped::new();
    client.imported.store(true, Ordering::Relaxed);
    let responses = BlockResponses::new(&client);
    let (_directory, store, _) = crate::execution::state::tests::starting();
    let mut strategy = bounded_full_strategy(&client, &responses, &store, 1);
    let peer = PeerId::random();
    let next = header(client.target.number + 1, client.target.hash());
    strategy.add_peer(peer, next.hash(), next.number);
    strategy.update_chain_info(&client.target.hash(), client.target.number);
    let handle = NetworkServiceProvider::new().handle();

    *responses.response.lock() = block_response(core::slice::from_ref(&client.target));
    let action = one_block_request(strategy.actions(&handle).unwrap());
    answer_block_request(&mut strategy, action).await;
    assert!(!responses.requested.lock()[0].1.fields.contains(BlockAttributes::BODY));
    *responses.response.lock() = block_response(&[next.clone(), client.target.clone()]);
    let action = one_block_request(strategy.actions(&handle).unwrap());
    let latest = header(next.number + 1, next.hash());
    assert_eq!(
        strategy.on_validated_block_announce(true, peer, &best(&latest)),
        Some((latest.hash(), latest.number))
    );
    assert_eq!(
        strategy.on_validated_block_announce(
            false,
            peer,
            &best(&header(latest.number + 1, latest.hash()))
        ),
        None
    );
    answer_block_request(&mut strategy, action).await;
    assert!(responses.requested.lock()[1].1.fields.contains(BlockAttributes::BODY));
    assert_eq!(responses.requested.lock()[1].1.max, Some(1));
    assert_eq!(strategy.num_peers(), 1);
    assert_eq!(strategy.status().best_seen_block, Some(latest.number));
    let actions = strategy.actions(&handle).unwrap();
    assert!(actions.iter().any(|action| matches!(action,
        SyncingAction::DropPeer(sc_network_sync::types::BadPeer(id, change))
            if *id == peer && *change == sc_network::ReputationChange::new(-(1 << 12), "Bad message")
    )));
    // reason: a reserved peer stays connected when the engine processes DropPeer.
    assert!(
        actions.iter().any(|action| matches!(
            action,
            SyncingAction::StartRequest { peer_id: _, key: _, request: _, remove_obsolete: _ }
        )),
        "the connected peer retained an unanswered download after count rejection"
    );
}

#[tokio::test]
async fn sdk_peer_reset_keeps_announcements_during_ancestry_search() {
    let client = Warped::new();
    client.imported.store(true, Ordering::Relaxed);
    let responses = BlockResponses::new(&client);
    let (_directory, store, _) = crate::execution::state::tests::starting();
    let mut strategy = bounded_full_strategy(&client, &responses, &store, 1);
    let handle = NetworkServiceProvider::new().handle();
    let peer = PeerId::random();
    let next = header(client.target.number + 1, client.target.hash());
    strategy.add_peer(peer, next.hash(), next.number);
    let ancestry = one_block_request(strategy.actions(&handle).unwrap());
    let latest = header(next.number + 1, next.hash());
    assert_eq!(
        strategy.on_validated_block_announce(true, peer, &best(&latest)),
        None,
        "SDK chain sync defers announcements during ancestry search"
    );
    *responses.response.lock() = vec![0];
    answer_block_request(&mut strategy, ancestry).await;
    assert_eq!(strategy.num_peers(), 1);
    assert_eq!(strategy.status().best_seen_block, Some(latest.number));
}

#[tokio::test]
async fn another_connected_peer_takes_over_a_rejected_sdk_download() {
    let client = Warped::new();
    client.imported.store(true, Ordering::Relaxed);
    let responses = BlockResponses::new(&client);
    let (_directory, store, _) = crate::execution::state::tests::starting();
    let mut strategy = bounded_full_strategy(&client, &responses, &store, 1);
    let handle = NetworkServiceProvider::new().handle();
    let [faulty, serving] = [PeerId::random(), PeerId::random()];
    let next = header(client.target.number + 1, client.target.hash());
    strategy.add_peer(faulty, next.hash(), next.number);
    *responses.response.lock() = block_response(core::slice::from_ref(&client.target));
    let ancestry = one_block_request(strategy.actions(&handle).unwrap());
    answer_block_request(&mut strategy, ancestry).await;
    let SyncingAction::StartRequest { peer_id, key, request, remove_obsolete: _ } =
        one_block_request(strategy.actions(&handle).unwrap())
    else {
        panic!("expected the body request");
    };
    assert_eq!(peer_id, faulty);
    *responses.response.lock() = block_response(&[next.clone(), client.target.clone()]);
    let (rejected, protocol) = request.await.unwrap().unwrap();
    assert!(responses.requested.lock().last().unwrap().1.fields.contains(BlockAttributes::BODY));

    strategy.add_peer(serving, next.hash(), next.number);
    *responses.response.lock() = block_response(core::slice::from_ref(&client.target));
    let ancestry = one_block_request(strategy.actions(&handle).unwrap());
    answer_block_request(&mut strategy, ancestry).await;
    assert!(
        strategy.actions(&handle).unwrap().is_empty(),
        "the one download slot is still occupied"
    );
    strategy.on_generic_response(&faulty, key, protocol, rejected);
    assert_eq!(strategy.num_peers(), 2);

    *responses.response.lock() = block_response(core::slice::from_ref(&next));
    let mut taken = false;
    for action in strategy.actions(&handle).unwrap() {
        if matches!(&action, SyncingAction::StartRequest { peer_id, key: _, request: _, remove_obsolete: _ } if *peer_id == serving)
        {
            answer_block_request(&mut strategy, action).await;
            let asked = responses.requested.lock();
            let (peer, request) = asked.last().unwrap();
            assert_eq!(*peer, serving);
            assert!(request.fields.contains(BlockAttributes::BODY));
            assert_eq!(request.from, FromBlock::Hash(next.hash()));
            taken = true;
        }
    }
    assert!(taken, "the connected peer never received the released download");
    assert_eq!(strategy.num_peers(), 2);
    assert!(strategy.actions(&handle).unwrap().iter().any(|action| matches!(action,
        SyncingAction::ImportBlocks { blocks, origin: _ }
            if blocks.iter().any(|block| block.hash == next.hash() && block.origin == Some(serving))
    )));
}

fn conversion_matches_sdk(
    ordinary: &dyn BlockDownloader<Block>,
    bounded: &dyn BlockDownloader<Block>,
    request: &BlockRequest<Block>,
    bytes: Vec<u8>,
) -> bool {
    match (
        ordinary.block_response_into_blocks(request, bytes.clone()),
        bounded.block_response_into_blocks(request, bytes),
    ) {
        (Ok(expected), Ok(actual)) => {
            assert_eq!(actual.encode(), expected.encode());
            false
        }
        (Err(BlockResponseError::DecodeFailed(_)), Err(BlockResponseError::DecodeFailed(_)))
        | (
            Err(BlockResponseError::ExtractionFailed(_)),
            Err(BlockResponseError::ExtractionFailed(_)),
        ) => true,
        (expected, actual) => {
            panic!("SDK conversion {expected:?} differs from bounded conversion {actual:?}")
        }
    }
}

fn all_block_fields() -> sc_network_sync::BlockData {
    let header = header(10, sp_core::H256::repeat_byte(7));
    sc_network_sync::BlockData {
        hash: header.hash().encode(),
        header: header.encode(),
        body: vec![Encode::encode(&vec![7_u8; 64]), Encode::encode(&vec![8_u8; 3])],
        indexed_body: vec![vec![1, 2], vec![3]],
        receipt: vec![4, 5],
        message_queue: vec![6, 7],
        justification: vec![8, 9],
        justifications: vec![
            (sp_consensus_grandpa::GRANDPA_ENGINE_ID, vec![10_u8, 11]),
            (*b"BABE", vec![12_u8]),
        ]
        .encode(),
        is_empty_justification: false,
    }
}

#[test]
fn bounded_block_conversion_matches_every_sdk_field_combination() {
    let responses = BlockResponses::new(&Warped::new());
    let (_directory, store, _) = crate::execution::state::tests::starting();
    let bounded = downloads(&store, responses.clone());
    let all = all_block_fields();
    for fields in 0..=BlockAttributes::all().bits() {
        let request = BlockRequest::<Block> {
            id: 0,
            fields: BlockAttributes::from_bits(fields).unwrap(),
            from: FromBlock::Number(10),
            direction: Direction::Descending,
            max: Some(1),
        };
        for present in 0..128_u8 {
            for empty in [false, true] {
                let mut block = all.clone();
                if present & 1 == 0 {
                    block.header.clear();
                }
                if present & 2 == 0 {
                    block.body.clear();
                }
                if present & 4 == 0 {
                    block.indexed_body.clear();
                }
                if present & 8 == 0 {
                    block.receipt.clear();
                }
                if present & 16 == 0 {
                    block.message_queue.clear();
                }
                if present & 32 == 0 {
                    block.justification.clear();
                }
                if present & 64 == 0 {
                    block.justifications.clear();
                }
                block.is_empty_justification = empty;
                assert!(!conversion_matches_sdk(
                    &*responses.decoder,
                    &*bounded,
                    &request,
                    sc_network_sync::BlockResponse { blocks: vec![block] }.encode_to_vec(),
                ));
            }
        }
    }
}

#[test]
fn bounded_block_conversion_keeps_sdk_error_classes() {
    let responses = BlockResponses::new(&Warped::new());
    let (_directory, store, _) = crate::execution::state::tests::starting();
    let bounded = downloads(&store, responses.clone());
    let request = BlockRequest::<Block> {
        id: 0,
        fields: BlockAttributes::all(),
        from: FromBlock::Number(10),
        direction: Direction::Descending,
        max: Some(1),
    };
    let block = all_block_fields();
    let bytes = sc_network_sync::BlockResponse { blocks: vec![block.clone()] }.encode_to_vec();
    let mut rejected = 0;
    for end in 0..bytes.len() {
        rejected += usize::from(conversion_matches_sdk(
            &*responses.decoder,
            &*bounded,
            &request,
            bytes[..end].to_vec(),
        ));
    }
    for index in 0..bytes.len() {
        for mask in [1, 0x80, 0xFF] {
            let mut changed = bytes.clone();
            changed[index] ^= mask;
            rejected += usize::from(conversion_matches_sdk(
                &*responses.decoder,
                &*bounded,
                &request,
                changed,
            ));
        }
    }
    for field in [1, 2, 3, 8] {
        let value = match field {
            1 => &block.hash,
            2 => &block.header,
            3 => &block.body[0],
            8 => &block.justifications,
            _ => unreachable!(),
        };
        for end in 0..value.len() {
            let mut changed = block.clone();
            match field {
                1 => changed.hash.truncate(end),
                2 => changed.header.truncate(end),
                3 => changed.body[0].truncate(end),
                8 => changed.justifications.truncate(end),
                _ => unreachable!(),
            }
            rejected += usize::from(conversion_matches_sdk(
                &*responses.decoder,
                &*bounded,
                &request,
                sc_network_sync::BlockResponse { blocks: vec![changed] }.encode_to_vec(),
            ));
        }
        let mut changed = block.clone();
        match field {
            1 => changed.hash.push(0),
            2 => changed.header.push(0),
            3 => changed.body[0].push(0),
            8 => changed.justifications.push(0),
            _ => unreachable!(),
        }
        rejected += usize::from(conversion_matches_sdk(
            &*responses.decoder,
            &*bounded,
            &request,
            sc_network_sync::BlockResponse { blocks: vec![changed] }.encode_to_vec(),
        ));
    }
    let mut overwritten = Vec::new();
    for tag in [1, 2, 4, 5, 6, 8] {
        prost_sdk::encoding::bytes::encode(tag, &vec![0_u8], &mut overwritten);
    }
    overwritten.extend(block.encode_to_vec());
    let mut raw = vec![0x0A];
    prost_sdk::encode_length_delimiter(overwritten.len(), &mut raw).unwrap();
    raw.extend(overwritten);
    assert!(!conversion_matches_sdk(&*responses.decoder, &*bounded, &request, raw));
    for depth in [99, 100, 101, 102] {
        let mut nested = vec![0x53; depth];
        nested.extend(vec![0x54; depth]);
        let mut raw = vec![0x0A];
        prost_sdk::encode_length_delimiter(nested.len(), &mut raw).unwrap();
        raw.extend(nested);
        rejected +=
            usize::from(conversion_matches_sdk(&*responses.decoder, &*bounded, &request, raw));
    }
    assert!(rejected > 100);
}

/// Starts each block request among `actions`, returning the peers and requests `downloader`
/// receives.
fn requested(
    actions: Vec<SyncingAction<Block>>,
    downloader: &Recording,
) -> Vec<(PeerId, FromBlock<sp_core::H256, u32>, Option<u32>)> {
    for action in actions {
        if let SyncingAction::StartRequest { request, peer_id: _, key: _, remove_obsolete: _ } =
            action
        {
            assert!(futures::FutureExt::now_or_never(request).is_some());
        }
    }
    core::mem::take(&mut *downloader.requested.lock())
        .into_iter()
        .map(|(peer, request)| (peer, request.from, request.max))
        .collect()
}

/// An announcement of `header` as its peer's best block.
fn best(header: &shukuzo_core::block::Header) -> BlockAnnounce<shukuzo_core::block::Header> {
    BlockAnnounce { header: header.clone(), state: Some(BlockState::Best), data: None }
}

#[test]
fn fork_requests_reach_chain_sync_only_when_idle() {
    let client = Warped::new();
    let (_directory, store, _) = crate::execution::state::tests::starting();
    let mut strategy = bounded_full_strategy(&client, &BlockResponses::new(&client), &store, 1);
    let target = &client.target;
    strategy.add_peer(PeerId::random(), target.hash(), target.number);
    strategy.update_chain_info(&target.hash(), target.number);
    let fork = header(target.number, sp_core::H256::repeat_byte(3));
    assert!(strategy.is_major_syncing());
    strategy.set_sync_fork_request(Vec::new(), &fork.hash(), fork.number);
    assert_eq!(strategy.num_sync_requests(), 0);

    client.imported.store(true, Ordering::Relaxed);
    assert!(!strategy.is_major_syncing());
    strategy.set_sync_fork_request(Vec::new(), &fork.hash(), fork.number);
    assert_eq!(strategy.num_sync_requests(), 1);
}

#[test]
fn announcements_keep_the_highest_claim_and_its_peer_after_it_leaves() {
    let client = Warped::new();
    client.imported.store(true, Ordering::Relaxed);
    let downloader = Recording::new();
    let mut sdk = chain_sync(&client, &downloader);
    let (_directory, store, _) = crate::execution::state::tests::starting();
    let admitted = downloads(&store, downloader.clone());
    let mut strategy =
        Strategy::new(Box::new(chain_sync(&client, &admitted)), store, admitted, Mode::Full);
    let mut announced = strategy.announcements();
    let peers = [(PeerId::random(), 110), (PeerId::random(), 120), (PeerId::random(), 180)];
    let claim = Some((peers[2].0, 180));
    let same_sync =
        |actual: &dyn sc_network_sync::strategy::SyncingStrategy<Block>,
         expected: &dyn sc_network_sync::strategy::SyncingStrategy<Block>| {
            let actual_status = actual.status();
            let expected_status = expected.status();
            assert_eq!(
                (
                    actual_status.state,
                    actual_status.best_seen_block,
                    actual_status.num_peers,
                    actual_status.queued_blocks
                ),
                (
                    expected_status.state,
                    expected_status.best_seen_block,
                    expected_status.num_peers,
                    expected_status.queued_blocks
                )
            );
            assert_eq!(actual.is_major_syncing(), expected.is_major_syncing());
            assert_eq!(actual.num_sync_requests(), expected.num_sync_requests());
            assert_eq!(actual.num_downloaded_blocks(), expected.num_downloaded_blocks());
        };
    for (peer, number) in peers {
        let hash = header(number, client.target.hash()).hash();
        sdk.add_peer(peer, hash, number);
        strategy.add_peer(peer, hash, number);
        same_sync(&strategy, &sdk);
    }
    assert_eq!(*announced.borrow_and_update(), claim);
    assert_eq!(strategy.status().best_seen_block, Some(120));
    for (peer, _) in peers.into_iter().rev() {
        sdk.remove_peer(&peer);
        strategy.remove_peer(&peer);
        assert_eq!(*announced.borrow(), claim);
        same_sync(&strategy, &sdk);
    }
    assert_eq!(strategy.status().best_seen_block, None);
    for number in [140, 180] {
        let hash = header(number, client.target.hash()).hash();
        sdk.update_chain_info(&hash, number);
        strategy.update_chain_info(&hash, number);
        assert_eq!(*announced.borrow(), claim);
        same_sync(&strategy, &sdk);
    }
    assert!(!announced.has_changed().unwrap());
    drop(strategy);
    assert_matches!(announced.has_changed(), Err(_));
}

#[test]
fn announced_target_uses_only_connected_best_announcements() {
    let client = Warped::new();
    let downloader = Recording::new();
    let (_directory, store, _) = crate::execution::state::tests::starting();
    let admitted = downloads(&store, downloader.clone());
    let mut strategy =
        Strategy::new(Box::new(chain_sync(&client, &admitted)), store, admitted, Mode::Warp);
    let announced = strategy.announcements();
    let peer = PeerId::random();
    strategy.add_peer(peer, header(40, client.genesis).hash(), 40);
    assert_eq!(*announced.borrow(), Some((peer, 40)));
    let unknown = PeerId::random();
    let announcement = header(200, client.genesis);
    assert_eq!(
        strategy.on_validated_block_announce(true, unknown, &best(&announcement)),
        Some((announcement.hash(), announcement.number))
    );
    assert_eq!(*announced.borrow(), Some((peer, 40)));
    assert_eq!(strategy.on_validated_block_announce(false, peer, &best(&announcement)), None);
    assert_eq!(*announced.borrow(), Some((peer, 40)));
    let announcement = header(90, client.genesis);
    assert_eq!(
        strategy.on_validated_block_announce(true, peer, &best(&announcement)),
        Some((announcement.hash(), announcement.number))
    );
    assert_eq!(*announced.borrow(), Some((peer, 90)));
    strategy.remove_peer(&peer);
    assert_eq!(*announced.borrow(), Some((peer, 90)));
    client.imported.store(true, Ordering::Relaxed);
    strategy.update_chain_info(&client.target.hash(), client.target.number);
    strategy.on_block_finalized(&client.target.hash(), client.target.number);
    assert_eq!(*announced.borrow(), Some((peer, 90)));
    strategy.add_peer(peer, header(99, client.target.hash()).hash(), 99);
    assert_eq!(*announced.borrow(), Some((peer, 99)));
    assert_eq!(
        strategy.on_validated_block_announce(true, peer, &best(&header(100, client.target.hash()))),
        None
    );
    assert_eq!(*announced.borrow(), Some((peer, 100)));
    assert_eq!(
        strategy.on_validated_block_announce(true, peer, &best(&header(110, client.target.hash()))),
        None
    );
    assert_eq!(*announced.borrow(), Some((peer, 110)));
}

#[test]
fn reputation_disconnect_observations_count_forwarded_sdk_actions_once() {
    let client = Warped::new();
    client.imported.store(true, Ordering::Relaxed);
    let downloader = Recording::new();
    let (_directory, store, _) = crate::execution::state::tests::starting();
    let admitted = downloads(&store, downloader.clone());
    let mut strategy =
        Strategy::new(Box::new(chain_sync(&client, &admitted)), store, admitted, Mode::Full);
    let announced = strategy.announcements();
    let mut disconnects = strategy.reputation_disconnects();
    let handle = NetworkServiceProvider::new().handle();
    assert_eq!(*disconnects.borrow_and_update(), (0, None));
    let peers = [PeerId::random(), PeerId::random()];
    for peer in peers {
        strategy.add_peer(peer, sp_core::H256::zero(), 0);
    }
    assert_eq!(*disconnects.borrow(), (0, None), "no disconnect action has been forwarded");
    let actions = strategy.actions(&handle).unwrap();
    let drops = actions
        .iter()
        .filter_map(|action| match action {
            SyncingAction::DropPeer(peer) => Some(peer.clone()),
            SyncingAction::StartRequest { peer_id: _, key: _, request: _, remove_obsolete: _ }
            | SyncingAction::CancelRequest { peer_id: _, key: _ }
            | SyncingAction::ImportBlocks { origin: _, blocks: _ }
            | SyncingAction::ImportJustifications {
                peer_id: _,
                hash: _,
                number: _,
                justifications: _,
            }
            | SyncingAction::Finished => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(drops.len(), 2);
    assert_eq!(*disconnects.borrow_and_update(), (2, drops.last().cloned()));
    assert!(strategy.actions(&handle).unwrap().is_empty());
    assert!(!disconnects.has_changed().unwrap());
    for peer in peers {
        strategy.remove_peer(&peer);
    }
    let peer = peers[1];
    for _ in 0..1000 {
        strategy.add_peer(peer, sp_core::H256::zero(), 0);
        let actions = strategy.actions(&handle).unwrap();
        assert!(matches!(actions.as_slice(), [SyncingAction::DropPeer(_)]));
        strategy.remove_peer(&peer);
    }
    assert_eq!(*disconnects.borrow_and_update(), (1002, drops.last().cloned()));
    assert!(!disconnects.has_changed().unwrap());
    drop(strategy);
    assert_matches!(announced.has_changed(), Err(_));
    assert_matches!(disconnects.has_changed(), Err(_));
}

/// SDK chain sync built at a warping start asks its peers for blocks from the first, below the
/// warp target. Under the warp's strategy it asks nothing while the warp runs; once the target
/// is the node's best block its peers join with their latest best blocks, as SDK sync's own warp
/// hands over, and the one whose best lies above the target is asked for the target's header, the
/// SDK's ancestor search from its best block. Nothing disconnects a peer, so a reserved peer, whose
/// disconnect the network backend ignores, joins as any other. A peer that connects later joins
/// chain sync at once.
#[test]
fn chain_sync_peers_join_at_the_warp_target() {
    let client = Warped::new();
    let downloader = Recording::new();
    let handle = NetworkServiceProvider::new().handle();
    let target = client.target.clone();
    let next = header(101, target.hash());
    let (at, ahead) = (PeerId::random(), PeerId::random());

    let mut sdk = chain_sync(&client, &downloader);
    sdk.add_peer(ahead, next.hash(), 101);
    let below = requested(sdk.actions(&handle).unwrap(), &downloader);
    assert_eq!(below, [(ahead, FromBlock::Number(64), Some(64))]);

    let (_directory, store, _) = crate::execution::state::tests::starting();
    let admitted = downloads(&store, downloader.clone());
    let mut strategy =
        Strategy::new(Box::new(chain_sync(&client, &admitted)), store, admitted, Mode::Warp);
    let leaving = PeerId::random();
    strategy.add_peer(ahead, sp_core::H256::repeat_byte(3), 90);
    assert_eq!(
        strategy.on_validated_block_announce(true, ahead, &best(&next)),
        Some((next.hash(), 101))
    );
    assert_eq!(
        strategy.on_validated_block_announce(false, ahead, &best(&header(102, next.hash()))),
        None
    );
    strategy.add_peer(leaving, next.hash(), 101);
    assert_eq!(strategy.num_peers(), 2);
    strategy.remove_peer(&leaving);
    assert_eq!(strategy.num_peers(), 1);
    assert_eq!(
        strategy.on_validated_block_announce(true, leaving, &best(&header(102, next.hash()))),
        Some((header(102, next.hash()).hash(), 102))
    );
    strategy.add_peer(at, target.hash(), target.number);
    for _ in 0..3 {
        assert_eq!(requested(strategy.actions(&handle).unwrap(), &downloader), []);
    }
    assert!(strategy.is_major_syncing());
    let (initial, mut transitions) = strategy.sync_transitions().subscribe();
    assert!(initial);
    assert_eq!(strategy.num_peers(), 2);
    let status = strategy.status();
    assert_eq!((status.state, status.num_peers), (SyncState::Downloading { target: 0 }, 2));

    client.imported.store(true, Ordering::Relaxed);
    strategy.update_chain_info(&target.hash(), target.number);
    strategy.on_block_finalized(&target.hash(), target.number);
    assert_eq!(
        requested(strategy.actions(&handle).unwrap(), &downloader),
        [(ahead, FromBlock::Number(target.number), Some(1))]
    );
    assert_eq!(strategy.num_peers(), 2);
    assert!(!strategy.is_major_syncing());
    assert!(!transitions.try_recv().unwrap());
    assert!(!strategy.is_major_syncing());
    assert!(matches!(
        transitions.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));

    let late = PeerId::random();
    strategy.add_peer(late, next.hash(), 101);
    assert_eq!(
        requested(strategy.actions(&handle).unwrap(), &downloader),
        [(late, FromBlock::Number(target.number), Some(1))]
    );
    assert_eq!(strategy.num_peers(), 3);
}

/// Every store-direct commit below the warp target moves the best block, which sync hears as a
/// new best; chain sync still knows no peer and asks nothing. The target's finalization hands the
/// peers over, and chain sync's search starts at the target.
#[test]
fn best_blocks_below_the_warp_target_keep_every_peer_held() {
    let client = Warped::new();
    let downloader = Recording::new();
    let handle = NetworkServiceProvider::new().handle();
    let target = client.target.clone();
    let next = header(101, target.hash());
    let (at, ahead) = (PeerId::random(), PeerId::random());
    let (_directory, store, _) = crate::execution::state::tests::starting();
    let admitted = downloads(&store, downloader.clone());
    let mut strategy =
        Strategy::new(Box::new(chain_sync(&client, &admitted)), store, admitted, Mode::Warp);
    strategy.add_peer(at, target.hash(), target.number);
    strategy.add_peer(ahead, next.hash(), next.number);
    let mut parent = client.genesis;
    for number in 1..target.number {
        let committed = header(number, parent);
        parent = committed.hash();
        strategy.update_chain_info(&parent, number);
        assert_eq!(requested(strategy.actions(&handle).unwrap(), &downloader), []);
        assert!(strategy.is_major_syncing());
        let status = strategy.status();
        assert_eq!((status.state, status.num_peers), (SyncState::Downloading { target: 0 }, 2));
    }
    client.imported.store(true, Ordering::Relaxed);
    strategy.on_block_finalized(&target.hash(), target.number);
    assert_eq!(
        requested(strategy.actions(&handle).unwrap(), &downloader),
        [(ahead, FromBlock::Number(target.number), Some(1))]
    );
    assert!(!strategy.is_major_syncing());
}

/// A connected peer whose identical-request counts are spent leaves the reception in typed
/// Waiting with nothing in flight; a newly eligible peer resumes the same target to its root, and
/// the spent peer is never sent its spent cursor.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn warp_target_exhausted_waits_for_peers() {
    for spent_first in [false, true] {
        tokio::time::timeout(core::time::Duration::from_secs(60), async {
            let (_directory, store, source) = crate::execution::state::tests::starting();
            let target = store.chain().genesis().clone();
            let genesis = target.hash();
            let (spent_config, spent_requests) = crate::execution::state::tests::config(genesis);
            let protocol = spent_config.protocol_name().clone();
            let spent = shukuzo_test_support::network::request_peer(&genesis, &[], spent_config);
            let (fresh_config, fresh_requests) = crate::execution::state::tests::config(genesis);
            let fresh = shukuzo_test_support::network::request_peer(&genesis, &[], fresh_config);
            let receiver = shukuzo_test_support::network::request_peer(&genesis, &[&spent, &fresh], crate::execution::state::tests::config(genesis).0);
            crate::execution::state::tests::connect(&receiver, &spent, &protocol, &spent_requests).await;
            crate::execution::state::tests::connect(&receiver, &fresh, &protocol, &fresh_requests).await;
            let requests = Arc::new(
                shukuzo_store::execution::Requests::open(
                    Arc::clone(&store),
                    crate::service::STATE_REQUEST_CACHE_BYTES,
                )
                .unwrap(),
            );
            let block = Encode::encode(&genesis);
            for _ in 0..2 {
                assert!(
                    requests
                        .reserve(&spent.network().local_peer_id().to_bytes(), 0, &block, &[])
                        .unwrap()
                );
            }
            let (commands, mut received) = sc_utils::mpsc::tracing_unbounded("warp-test", 16);
            let sync = Arc::new(SyncingService::<Block>::new(
                commands,
                Arc::new(AtomicUsize::new(0)),
                Arc::new(AtomicBool::new(true)),
            ));
            let info =
                ExtendedPeerInfo { roles: sc_network::Roles::FULL, best_hash: genesis, best_number: 0 };
            let peers = Arc::new(Mutex::new(Vec::<(PeerId, ExtendedPeerInfo<Block>)>::new()));
            let answering = Arc::clone(&peers);
            receiver.spawn("sync-peers", async move {
                while let Some(command) = futures::StreamExt::next(&mut received).await {
                    if let ToServiceCommand::PeersInfo(sender) = command {
                        sender.send(answering.lock().clone()).unwrap();
                    }
                }
            });
            let network = Network {
                sync,
                handle: NetworkServiceProvider::new().handle(),
                announce: "/announces/1".into(),
                service: Arc::clone(receiver.network()),
                state: (protocol, crate::execution::state::tests::config(genesis).0.request_timeout),
                parallel: 2,
                blocks: crate::request::Downloader::new(
                    Recording::new(),
                    Arc::clone(&store),
                    Arc::clone(&requests),
                ),
                requests,
                history: "/history/1".into(),
                fetch: (64, core::time::Duration::from_secs(10)),
            };
            let (status, mut shown) = tokio::sync::watch::channel(None);
            let receiving = crate::warp::receive(&store, target.clone(), &network, &status);
            tokio::pin!(receiving);
            let waiting = Warping::Waiting { number: 0, hash: genesis };
            tokio::select! {
                ended = &mut receiving => panic!("an unserved target ended its warp: {ended:?}"),
                seen = shown.wait_for(|status| status.as_ref() == Some(&waiting)) => { let _ = seen.unwrap(); }
            }
            if spent_first {
                // Only the spent peer joins: the reception wakes, finds every count spent, and must show
                // Waiting again with nothing in flight.
                peers.lock().push((spent.network().local_peer_id(), info));
                tokio::select! {
                    ended = &mut receiving => panic!("a spent peer ended its warp: {ended:?}"),
                    changed = shown.changed() => changed.unwrap(),
                }
                tokio::select! {
                    ended = &mut receiving => panic!("a spent peer ended its warp: {ended:?}"),
                    seen = shown.wait_for(|status| status.as_ref() == Some(&waiting)) => { let _ = seen.unwrap(); }
                }
            }
            peers.lock().push((fresh.network().local_peer_id(), info));
            let mut served = 0;
            let completed = loop {
                tokio::select! {
                    completed = &mut receiving => break completed.unwrap(),
                    request = fresh_requests.recv() => {
                        let request = request.unwrap();
                        let start = sc_network_sync::StateRequest::decode(request.payload.as_slice())
                            .unwrap()
                            .start;
                        if served == 0 {
                            assert!(start.is_empty(), "the new peer resumes the spent cursor");
                        }
                        served += 1;
                        crate::execution::state::tests::answer(request, Ok(crate::execution::state::tests::response(&source, &start, 1).encode_to_vec()));
                    }
                    // Counts are spent per cursor: the spent peer may be asked from later cursors,
                    // never from the first. It answers them, so no request waits out the SDK's 40 s
                    // state-request timeout.
                    request = spent_requests.recv() => {
                        assert!(spent_first);
                        let request = request.unwrap();
                        let start = sc_network_sync::StateRequest::decode(request.payload.as_slice())
                            .unwrap()
                            .start;
                        assert!(!start.is_empty(), "a spent count was sent again");
                        served += 1;
                        crate::execution::state::tests::answer(request, Ok(crate::execution::state::tests::response(&source, &start, 1).encode_to_vec()));
                    }
                }
            };
            assert!(served > 1);
            assert_eq!(completed.header().hash(), genesis);
            assert_eq!(
                network.requests.count(&spent.network().local_peer_id().to_bytes(), &block, &[]).unwrap(),
                2
            );
            assert_eq!(
                network.requests.count(&fresh.network().local_peer_id().to_bytes(), &block, &[]).unwrap(),
                1
            );
            let state = completed;
            assert_eq!(state.storage(&63_u32.to_be_bytes()).unwrap(), Some(vec![42; 128]));
        })
        .await
        .unwrap();
    }
}

/// An SDK client with no block beyond the genesis hash it names, so SDK warp sync waits for
/// peers.
struct Empty(sp_core::H256);

impl sp_blockchain::HeaderBackend<Block> for Empty {
    fn header(
        &self,
        _: sp_core::H256,
    ) -> sp_blockchain::Result<Option<shukuzo_core::block::Header>> {
        Ok(None)
    }

    fn info(&self) -> sp_blockchain::Info<Block> {
        sp_blockchain::Info {
            best_hash: self.0,
            best_number: 0,
            genesis_hash: self.0,
            finalized_hash: self.0,
            finalized_number: 0,
            finalized_state: None,
            number_leaves: 0,
            block_gap: None,
        }
    }

    fn status(&self, _: sp_core::H256) -> sp_blockchain::Result<sp_blockchain::BlockStatus> {
        Ok(sp_blockchain::BlockStatus::Unknown)
    }

    fn number(&self, _: sp_core::H256) -> sp_blockchain::Result<Option<u32>> {
        Ok(None)
    }

    fn hash(&self, _: u32) -> sp_blockchain::Result<Option<sp_core::H256>> {
        Ok(None)
    }
}

/// A warp proof provider reading each response as one step of a proof: `bad` fails verification,
/// `page` verifies one more authority set ending at the block named by the new set id, and `last`
/// completes the proof at `target`.
struct Steps {
    target: shukuzo_core::block::Header,
}

impl WarpSyncProvider<Block> for Steps {
    fn generate(
        &self,
        _: sp_core::H256,
    ) -> Result<EncodedProof, Box<dyn core::error::Error + Send + Sync>> {
        Err("the test serves its proofs itself".into())
    }

    fn verify(
        &self,
        proof: &EncodedProof,
        set_id: u64,
        authorities: AuthorityList,
    ) -> Result<VerificationResult<Block>, Box<dyn core::error::Error + Send + Sync>> {
        match proof.0.as_slice() {
            b"page" => {
                Ok(VerificationResult::Partial(set_id + 1, authorities, set_end(set_id + 1)))
            }
            b"last" => Ok(VerificationResult::Complete(set_id, authorities, self.target.clone())),
            _ => Err("bad warp proof".into()),
        }
    }

    fn current_authorities(&self) -> AuthorityList {
        Vec::new()
    }
}

/// The block the test's proofs end authority set `set_id` at.
fn set_end(set_id: u64) -> sp_core::H256 {
    sp_core::H256::from_low_u64_be(set_id)
}

/// A downloader serving the warp target block to whichever peer is asked, recording each.
#[derive(Debug)]
struct Target {
    header: shukuzo_core::block::Header,
    body: Mutex<Vec<sp_runtime::OpaqueExtrinsic>>,
    asked: Mutex<Vec<PeerId>>,
}

static TARGET_PROTOCOL: std::sync::LazyLock<ProtocolName> =
    std::sync::LazyLock::new(|| "/blocks/1".into());

#[jsonrpsee::core::async_trait]
impl BlockDownloader<Block> for Target {
    fn protocol_name(&self) -> &ProtocolName {
        &TARGET_PROTOCOL
    }

    async fn download_blocks(
        &self,
        who: PeerId,
        _: BlockRequest<Block>,
    ) -> Result<Result<(Vec<u8>, ProtocolName), RequestFailure>, oneshot::Canceled> {
        self.asked.lock().push(who);
        Ok(Ok((Vec::new(), self.protocol_name().clone())))
    }

    fn block_response_into_blocks(
        &self,
        _: &BlockRequest<Block>,
        _: Vec<u8>,
    ) -> Result<Vec<BlockData<Block>>, BlockResponseError> {
        Ok(vec![BlockData::<Block> {
            hash: self.header.hash(),
            header: Some(self.header.clone()),
            body: Some(self.body.lock().clone()),
            indexed_body: None,
            receipt: None,
            message_queue: None,
            justification: None,
            justifications: None,
        }])
    }
}

/// The peers the test's sync service lists, with their best blocks.
type Listed = Vec<(PeerId, ExtendedPeerInfo<Block>)>;

/// A requesting network and the SDK sync service whose peers the warp reads, listing `peers`.
struct Requester {
    receiver: shukuzo_test_support::network::Peer,
    network: Network,
    peers: Arc<Mutex<Listed>>,
    #[expect(dead_code, reason = "keeps the scratch directory alive for the requester store")]
    directory: shukuzo_test_utils::directory::Scratch,
    #[expect(dead_code, reason = "keeps the store open for the requester network services")]
    store: Arc<shukuzo_store::Store>,
}

fn listing(
    peer: &shukuzo_test_support::network::Peer,
    best: u32,
) -> (PeerId, ExtendedPeerInfo<Block>) {
    (
        peer.network().local_peer_id(),
        ExtendedPeerInfo {
            roles: sc_network::Roles::FULL,
            best_hash: sp_core::H256::zero(),
            best_number: best,
        },
    )
}

fn requester(
    genesis: sp_core::H256,
    peers: &[&shukuzo_test_support::network::Peer],
    config: <sc_network::Litep2pNetworkBackend as sc_network::NetworkBackend<
        Block,
        sp_core::H256,
    >>::RequestResponseProtocolConfig,
    directory: shukuzo_test_utils::directory::Scratch,
    store: Arc<shukuzo_store::Store>,
) -> Requester {
    let timeout = config.request_timeout;
    let receiver = shukuzo_test_support::network::request_peer(&genesis, peers, config);
    let (commands, mut received) = sc_utils::mpsc::tracing_unbounded("warp-test", 16);
    let sync = Arc::new(SyncingService::<Block>::new(
        commands,
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicBool::new(true)),
    ));
    let peers = Arc::new(Mutex::new(Vec::new()));
    let answering = Arc::clone(&peers);
    receiver.spawn("sync-peers", async move {
        while let Some(command) = futures::StreamExt::next(&mut received).await {
            if let ToServiceCommand::PeersInfo(sender) = command {
                sender.send(answering.lock().clone()).unwrap();
            }
        }
    });
    let provider = NetworkServiceProvider::new();
    let handle = provider.handle();
    receiver.spawn("network-service", provider.run(Arc::new(Arc::clone(receiver.network()))));
    let requests = Arc::new(
        shukuzo_store::execution::Requests::open(
            Arc::clone(&store),
            crate::service::STATE_REQUEST_CACHE_BYTES,
        )
        .unwrap(),
    );
    let network = Network {
        sync,
        handle,
        // reason: a disconnect from a protocol the peers do not share leaves them connected, as
        // the network backend leaves a reserved peer.
        announce: "/announces/1".into(),
        service: Arc::clone(receiver.network()),
        state: ("/state/2".into(), timeout),
        parallel: 1,
        blocks: crate::request::Downloader::new(
            Recording::new(),
            Arc::clone(&store),
            Arc::clone(&requests),
        ),
        requests,
        history: "/history/1".into(),
        fetch: (64, core::time::Duration::from_secs(10)),
    };
    Requester { receiver, network, peers, directory, store }
}

fn warp_config(
    genesis: sp_core::H256,
    timeout: core::time::Duration,
) -> (
    <sc_network::Litep2pNetworkBackend as sc_network::NetworkBackend<Block, sp_core::H256>>::RequestResponseProtocolConfig,
    async_channel::Receiver<sc_network::request_responses::IncomingRequest>,
){
    let (sender, requests) = async_channel::bounded(4);
    let name = sc_network_sync::warp_request_handler::generate_request_response_config::<
        _,
        Block,
        sc_network::Litep2pNetworkBackend,
    >(
        sc_network::config::ProtocolId::from("warp-test"),
        genesis,
        None,
        async_channel::bounded(1).0,
    )
    .protocol_name()
    .clone();
    (
        <sc_network::Litep2pNetworkBackend as sc_network::NetworkBackend<
            Block,
            sp_core::H256,
        >>::request_response_config(
            name,
            Vec::new(),
            32,
            sc_network::MAX_RESPONSE_SIZE,
            timeout,
            Some(sender),
        ),
        requests,
    )
}

/// The `begin` a warp proof request names.
fn begin(request: &sc_network::request_responses::IncomingRequest) -> sp_core::H256 {
    WarpProofRequest::<Block>::decode(&mut request.payload.as_slice()).unwrap().begin
}

/// The declared start the tests' warps ask from, standing for the checkpoint's parent.
fn declared() -> sp_core::H256 {
    sp_core::H256::repeat_byte(5)
}

/// `Steps`' warp from `declared` under set 2, waiting for `required` peers, and SDK warp sync
/// downloading its target block through `target`.
fn proving(
    required: usize,
    protocol: &ProtocolName,
    header: &shukuzo_core::block::Header,
    target: &Arc<Target>,
) -> (Proving, impl FnOnce(shukuzo_core::block::Header) -> WarpSync<Block, Empty> + use<>) {
    let genesis = shukuzo_test_support::generated::genesis().hash();
    let downloader: Arc<dyn BlockDownloader<Block>> = target.clone();
    let protocol = protocol.clone();
    (
        Proving {
            provider: Arc::new(Steps { target: header.clone() }),
            begin: declared(),
            set_id: 2,
            authorities: Vec::new(),
            protocol: protocol.clone(),
            required,
        },
        move |proven| {
            WarpSync::new(
                Arc::new(Empty(genesis)),
                WarpSyncConfig::WithTarget(proven),
                Some(protocol),
                downloader,
                None,
            )
        },
    )
}

/// The warp asks one peer at a time from the declared start, then from its last verified
/// authority set: a peer that refuses, one without the warp protocol and one whose proof fails
/// verification are each asked once and keep their reputation, and the peer whose proof failed
/// then serves the target block and answers a later request. With all three gone the warp waits through several
/// reads of the sync peers without asking any again, and says it waits for a peer that proves
/// finality; the serving peer listed then is asked once per page.
const PAGES: u64 = 3;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[expect(
    clippy::disallowed_methods,
    reason = "the test connects protocol peers before exercising the warp request path"
)]
async fn warp_asks_each_unusable_peer_once_and_keeps_it_as_a_sync_peer() {
    tokio::time::timeout(core::time::Duration::from_secs(60), async {
        let (directory, store, _) = crate::execution::state::tests::starting();
        let genesis = store.chain().genesis().hash();
        let timeout = core::time::Duration::from_secs(10);
        let (refusing_config, refusing_requests) = warp_config(genesis, timeout);
        let (bad_config, bad_requests) = warp_config(genesis, timeout);
        let (serving_config, serving_requests) = warp_config(genesis, timeout);
        // reason: the peer without the warp protocol serves state alone and is never asked for it.
        let (other_config, _other_requests) = crate::execution::state::tests::config(genesis);
        let protocol = serving_config.protocol_name().clone();
        let refusing = shukuzo_test_support::network::request_peer(&genesis, &[], refusing_config);
        let bad = shukuzo_test_support::network::request_peer(&genesis, &[], bad_config);
        let serving = shukuzo_test_support::network::request_peer(&genesis, &[], serving_config);
        let unsupported = shukuzo_test_support::network::request_peer(&genesis, &[], other_config);
        let requester = requester(
            genesis,
            &[&refusing, &bad, &serving, &unsupported],
            warp_config(genesis, timeout).0,
            directory,
            store,
        );
        let receiver = requester.receiver.network();
        crate::execution::state::tests::connect(&requester.receiver, &refusing, &protocol, &refusing_requests).await;
        crate::execution::state::tests::connect(&requester.receiver, &bad, &protocol, &bad_requests).await;
        crate::execution::state::tests::connect(&requester.receiver, &serving, &protocol, &serving_requests).await;
        // The network backend answers a request to a peer without the protocol as refused, and
        // the connection the request opened stays for the warp's own request.
        assert!(matches!(
            receiver
                .request(
                    unsupported.network().local_peer_id(),
                    protocol.clone(),
                    Vec::new(),
                    None,
                    sc_network::IfDisconnected::TryConnect,
                )
                .await,
            Err(RequestFailure::Refused)
        ));
        *requester.peers.lock() = vec![
            listing(&refusing, 0),
            listing(&bad, 1),
            listing(&unsupported, 0),
        ];
        let header = shukuzo_test_support::history::header(1, genesis, sp_core::H256::zero());
        let target = Arc::new(Target {
            header: header.clone(),
            body: Mutex::new(Vec::new()),
            asked: Mutex::new(Vec::new()),
        });
        let (proving, sdk) = proving(2, &protocol, &header, &target);
        let (status, shown) = tokio::sync::watch::channel(None);
        let proved = crate::warp::prove(proving, sdk, &requester.network, &status);
        tokio::pin!(proved);
        let (mut refused, mut bad_proofs, mut served) = (0, 0, Vec::new());
        let mut listed = false;
        let mut waited = core::pin::pin!(tokio::time::sleep(core::time::Duration::from_secs(3600)));
        let result = loop {
            tokio::select! {
                proved = &mut proved => break proved.unwrap(),
                request = refusing_requests.recv() => {
                    let request = request.unwrap();
                    assert_eq!(begin(&request), declared());
                    refused += 1;
                    crate::execution::state::tests::answer(request, Err(()));
                }
                request = bad_requests.recv() => {
                    let request = request.unwrap();
                    assert_eq!(begin(&request), declared());
                    bad_proofs += 1;
                    crate::execution::state::tests::answer(request, Ok(b"bad".to_vec()));
                }
                request = serving_requests.recv() => {
                    let request = request.unwrap();
                    served.push(begin(&request));
                    let page = served.len() as u64;
                    crate::execution::state::tests::answer(request, Ok(if page < PAGES { b"page".to_vec() } else { b"last".to_vec() }));
                }
                () = &mut waited => {
                    assert_eq!(*shown.borrow(), Some(Warping::Unproven));
                    requester.peers.lock().push(listing(&serving, 0));
                    waited.set(tokio::time::sleep(core::time::Duration::from_secs(3600)));
                }
            }
            // Each unusable peer answers; the warp then waits past several peer reads before the
            // serving peer is listed.
            if !listed && refused >= 1 && bad_proofs >= 1 {
                listed = true;
                waited.set(tokio::time::sleep(core::time::Duration::from_millis(3500)));
            }
        };
        assert_eq!((refused, bad_proofs), (1, 1));
        let expected = core::iter::once(declared())
            .chain((3..2 + PAGES).map(set_end))
            .collect::<Vec<_>>();
        assert_eq!(served, expected);
        assert_eq!(result.target_header, header);
        assert_eq!(*target.asked.lock(), vec![bad.network().local_peer_id()]);
        for peer in [&refusing, &bad, &unsupported] {
            assert_eq!(receiver.peer_reputation(&peer.network().local_peer_id()), 0);
        }
        let asking = receiver.request(
            bad.network().local_peer_id(),
            protocol.clone(),
            Vec::new(),
            None,
            sc_network::IfDisconnected::ImmediateError,
        );
        let answering = async {
            crate::execution::state::tests::answer(bad_requests.recv().await.unwrap(), Ok(Vec::new()));
            Ok::<_, RequestFailure>(())
        };
        let _ = futures::future::try_join(asking, answering).await.unwrap();
    })
    .await
    .unwrap();
}

/// A peer whose warp proof request timed out is reported as SDK sync reports a timeout, and is
/// asked again once the peers are read again while the disconnect leaves it connected, as the
/// network backend leaves a reserved peer: its next answer completes the warp.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn warp_asks_a_peer_that_timed_out_again_while_it_stays_connected() {
    tokio::time::timeout(core::time::Duration::from_secs(60), async {
        let (directory, store, _) = crate::execution::state::tests::starting();
        let genesis = store.chain().genesis().hash();
        let (serving_config, serving_requests) =
            warp_config(genesis, core::time::Duration::from_secs(10));
        let protocol = serving_config.protocol_name().clone();
        let serving = shukuzo_test_support::network::request_peer(&genesis, &[], serving_config);
        let (asking_config, _) = warp_config(genesis, core::time::Duration::from_millis(500));
        let requester = requester(genesis, &[&serving], asking_config, directory, store);
        crate::execution::state::tests::connect(
            &requester.receiver,
            &serving,
            &protocol,
            &serving_requests,
        )
        .await;
        *requester.peers.lock() = vec![listing(&serving, 1)];
        let header = shukuzo_test_support::history::header(1, genesis, sp_core::H256::zero());
        let target = Arc::new(Target {
            header: header.clone(),
            body: Mutex::new(Vec::new()),
            asked: Mutex::new(Vec::new()),
        });
        let (proving, sdk) = proving(1, &protocol, &header, &target);
        let (status, _shown) = tokio::sync::watch::channel(None);
        let proved = crate::warp::prove(proving, sdk, &requester.network, &status);
        tokio::pin!(proved);
        let mut held = Vec::new();
        let result = loop {
            tokio::select! {
                proved = &mut proved => break proved.unwrap(),
                request = serving_requests.recv() => {
                    let request = request.unwrap();
                    assert_eq!(begin(&request), declared());
                    if held.is_empty() {
                        held.push(request);
                    } else {
                        crate::execution::state::tests::answer(request, Ok(b"last".to_vec()));
                    }
                }
            }
        };
        assert_eq!((held.len(), result.target_header), (1, header));
        assert!(
            requester.receiver.network().peer_reputation(&serving.network().local_peer_id()) < 0
        );
    })
    .await
    .unwrap();
}

struct Unrecordable(fn() -> shukuzo_store::StoreError);

impl WarpSyncProvider<Block> for Unrecordable {
    fn generate(
        &self,
        _: sp_core::H256,
    ) -> Result<EncodedProof, Box<dyn core::error::Error + Send + Sync>> {
        unreachable!("this provider only verifies received proofs")
    }

    fn verify(
        &self,
        _: &EncodedProof,
        _: SetId,
        _: AuthorityList,
    ) -> Result<VerificationResult<Block>, Box<dyn core::error::Error + Send + Sync>> {
        Err(Box::new((self.0)()))
    }

    fn current_authorities(&self) -> AuthorityList {
        Vec::new()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_local_warp_proof_failure_is_returned_without_costing_its_peer() {
    tokio::time::timeout(core::time::Duration::from_secs(10), async {
        let (directory, store, _) = crate::execution::state::tests::starting();
        let genesis = store.chain().genesis_hash();
        let timeout = core::time::Duration::from_secs(1);
        let (configuration, incoming) = warp_config(genesis, timeout);
        let protocol = configuration.protocol_name().clone();
        let serving = shukuzo_test_support::network::request_peer(&genesis, &[], configuration);
        let requester =
            requester(genesis, &[&serving], warp_config(genesis, timeout).0, directory, store);
        crate::execution::state::tests::connect(&requester.receiver, &serving, &protocol, &incoming).await;
        *requester.peers.lock() = vec![listing(&serving, 1)];
        let failure: fn() -> shukuzo_store::StoreError =
            || shukuzo_store::StoreError::Write(std::io::Error::other("disk write failed"));
        let (status, _shown) = tokio::sync::watch::channel(None);
        let proving = crate::warp::proofs(
            Proving {
                provider: Arc::new(Unrecordable(failure)),
                begin: declared(),
                set_id: 2,
                authorities: Vec::new(),
                protocol,
                required: 1,
            },
            &requester.network,
            &status,
        );
        tokio::pin!(proving);
        let request = tokio::select! {
            result = &mut proving => panic!("proof verification preceded its response: {result:?}"),
            request = incoming.recv() => request.unwrap(),
        };
        crate::execution::state::tests::answer(request, Ok(b"last".to_vec()));
        let result = tokio::time::timeout(core::time::Duration::from_secs(1), &mut proving)
            .await
            .expect("a local verifier failure must not become waiting for another peer");
        let Err(crate::warp::WarpError::Store(error)) = result else {
            panic!("the proof must return its local store error: {result:?}");
        };
        assert_eq!(error.kind(), failure().kind());
        assert_eq!(error.to_string(), failure().to_string());
        assert!(
            matches!(&*error, shukuzo_store::StoreError::Write(source) if source.to_string() == "disk write failed"),
            "{error:?}"
        );
        assert_eq!(requester.receiver.network().peer_reputation(&serving.network().local_peer_id()), 0);
        assert_matches!(incoming.try_recv(), Err(_));
    })
    .await
    .unwrap();
}

/// A client whose chain input declares no checkpoint verifies a warp proof from genesis, set 0,
/// with the SDK's verifier over the chain's hard forks. A server whose chain declares one answers
/// with its checkpoint first, which the declared set signed: the client leaves that peer with one
/// line naming it and the verifier's own text.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_peer_proving_from_an_undeclared_checkpoint_is_refused_by_name() {
    let (_logging, written) = crate::cli::logging::tests::collecting();
    let (peer, refusal) = tokio::time::timeout(core::time::Duration::from_secs(10), async {
        let (directory, store, _) = crate::execution::state::tests::starting();
        assert!(store.chain().warp_start().1.is_none());
        let genesis = store.chain().genesis().clone();
        let timeout = core::time::Duration::from_secs(1);
        let (configuration, incoming) = warp_config(genesis.hash(), timeout);
        let protocol = configuration.protocol_name().clone();
        let serving =
            shukuzo_test_support::network::request_peer(&genesis.hash(), &[], configuration);
        let requester = requester(
            genesis.hash(),
            &[&serving],
            warp_config(genesis.hash(), timeout).0,
            directory,
            Arc::clone(&store),
        );
        crate::execution::state::tests::connect(
            &requester.receiver,
            &serving,
            &protocol,
            &incoming,
        )
        .await;
        *requester.peers.lock() = vec![listing(&serving, 1)];
        let [declared, next] =
            [11, 12].map(|seed| sp_consensus_grandpa::AuthorityPair::from_seed(&[seed; 32]));
        let mut checkpoint = shukuzo_test_support::history::child(&genesis, genesis.state_root);
        checkpoint.digest.push(sp_runtime::DigestItem::Consensus(
            sp_consensus_grandpa::GRANDPA_ENGINE_ID,
            sp_consensus_grandpa::ConsensusLog::<u32>::ScheduledChange(
                sp_consensus_grandpa::ScheduledChange {
                    next_authorities: vec![(next.public().into(), 1)],
                    delay: 0,
                },
            )
            .encode(),
        ));
        let proof = (
            vec![shukuzo_store::finality::WarpSyncFragment {
                justification: shukuzo_test_support::justification::justification(
                    &checkpoint,
                    core::slice::from_ref(&declared),
                    1,
                    1,
                ),
                header: checkpoint,
            }],
            true,
        )
            .encode();
        let forks = store.chain().extension().hard_forks();
        // reason: the SDK exposes its persisted set's codec, but its constructors are private.
        let set = (
            forks[0].authorities.clone(),
            0_u64,
            Vec::<u8>::new(),
            None::<u32>,
            Vec::<u8>::new(),
            Vec::<(u64, u32)>::new(),
        )
            .encode();
        let provider = Arc::new(sc_consensus_grandpa::warp_proof::NetworkProvider::new(
            Arc::clone(&store),
            sc_consensus_grandpa::AuthoritySet::<sp_core::H256, u32>::decode_all(
                &mut set.as_slice(),
            )
            .unwrap()
            .into(),
            sc_consensus_grandpa::warp_proof::HardForks::new_hard_forked_authorities(
                forks
                    .iter()
                    .map(|fork| sc_consensus_grandpa::AuthoritySetHardFork {
                        set_id: fork.set_id,
                        block: fork.block,
                        authorities: fork.authorities.clone(),
                        last_finalized: fork.last_finalized,
                    })
                    .collect(),
            ),
        ));
        let authorities = provider.current_authorities();
        let Err(refusal) = provider.verify(&EncodedProof(proof.clone()), 0, authorities.clone())
        else {
            panic!("the genesis set does not verify the checkpoint's justification");
        };
        let (status, mut shown) = tokio::sync::watch::channel(None);
        let proving = crate::warp::proofs(
            Proving {
                provider,
                begin: genesis.hash(),
                set_id: 0,
                authorities,
                protocol,
                required: 1,
            },
            &requester.network,
            &status,
        );
        tokio::pin!(proving);
        let request = tokio::select! {
            result = &mut proving => panic!("the warp ended before its request: {result:?}"),
            request = incoming.recv() => request.unwrap(),
        };
        assert_eq!(begin(&request), genesis.hash());
        crate::execution::state::tests::answer(request, Ok(proof));
        tokio::select! {
            result = &mut proving => panic!("a refused proof does not end the warp: {result:?}"),
            waited = shown.wait_for(|warp| warp == &Some(Warping::Unproven)) => {
                let _ = waited.unwrap();
            }
        }
        (serving.network().local_peer_id(), refusal.to_string())
    })
    .await
    .unwrap();
    let text = written();
    let line =
        format!("Debug shukuzo::sync: Refused finality proof peer=\"{peer}\" reason={refusal}");
    assert_eq!(text.matches(&line).count(), 1, "{text}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn warp_rejects_a_decodable_body_that_differs_from_the_proven_root() {
    tokio::time::timeout(core::time::Duration::from_secs(5), async {
        let (directory, store, _) = crate::execution::state::tests::starting();
        let genesis = store.chain().genesis().hash();
        let head = store.head();
        let requester = requester(
            genesis,
            &[],
            crate::execution::state::tests::config(genesis).0,
            directory,
            Arc::clone(&store),
        );
        let peer = PeerId::random();
        let header = shukuzo_test_support::history::header(1, genesis, sp_core::H256::zero());
        requester.peers.lock().push((
            peer,
            ExtendedPeerInfo {
                roles: sc_network::Roles::FULL,
                best_hash: header.hash(),
                best_number: header.number,
            },
        ));
        let encoded = Encode::encode(&vec![7_u8; 64]);
        for version in [StateVersion::V0, StateVersion::V1] {
            assert_ne!(
                BlakeTwo256::ordered_trie_root(vec![encoded.clone()], version),
                header.extrinsics_root
            );
        }
        let target = Arc::new(Target {
            header: header.clone(),
            body: Mutex::new(vec![sp_runtime::OpaqueExtrinsic::from_bytes(&encoded).unwrap()]),
            asked: Mutex::new(Vec::new()),
        });
        let mut warp = WarpSync::new(
            Arc::new(Empty(genesis)),
            WarpSyncConfig::WithTarget(header.clone()),
            None,
            target.clone(),
            None,
        );
        warp.add_peer(peer, header.hash(), header.number);
        let (status, shown) = tokio::sync::watch::channel(None);
        {
            let downloading =
                crate::warp::download(&header, &mut warp, &requester.network, &status);
            tokio::pin!(downloading);
            loop {
                tokio::select! {
                    result = &mut downloading => match result {
                        Ok(_) => panic!("warp accepted a body that differs from the proven root"),
                        Err(error) => panic!("a peer's invalid body failed the node: {error}"),
                    },
                    () = tokio::task::yield_now() => {
                        if requester.receiver.network().peer_reputation(&peer) < 0 {
                            break;
                        }
                    }
                }
            }
            assert_eq!(*target.asked.lock(), [peer]);
            assert_eq!(store.head(), head);
            assert_eq!(
                *shown.borrow(),
                Some(Warping::Proving(WarpSyncPhase::DownloadingTargetBlock))
            );
            let serving = PeerId::random();
            target.body.lock().clear();
            requester.peers.lock().push((
                serving,
                ExtendedPeerInfo {
                    roles: sc_network::Roles::FULL,
                    best_hash: header.hash(),
                    best_number: header.number,
                },
            ));
            let result = downloading.await.unwrap();
            assert_eq!(result.target_header, header);
            assert_eq!(result.target_body, Some(Vec::new()));
            assert_eq!(*target.asked.lock(), [peer, serving]);
            assert_eq!(requester.receiver.network().peer_reputation(&serving), 0);
        }
        assert_eq!(store.head(), head);
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn warp_accepts_a_body_matching_either_extrinsics_layout() {
    tokio::time::timeout(core::time::Duration::from_secs(5), async {
        let (directory, store, _) = crate::execution::state::tests::starting();
        let genesis = store.chain().genesis().hash();
        let requester = requester(
            genesis,
            &[],
            crate::execution::state::tests::config(genesis).0,
            directory,
            store,
        );
        let encoded = Encode::encode(&vec![3_u8; 64]);
        let roots = [StateVersion::V0, StateVersion::V1]
            .map(|version| BlakeTwo256::ordered_trie_root(vec![encoded.clone()], version));
        assert_ne!(roots[0], roots[1]);
        for root in roots {
            let peer = PeerId::random();
            let mut header =
                shukuzo_test_support::history::header(1, genesis, sp_core::H256::zero());
            header.extrinsics_root = root;
            *requester.peers.lock() = vec![(
                peer,
                ExtendedPeerInfo {
                    roles: sc_network::Roles::FULL,
                    best_hash: header.hash(),
                    best_number: header.number,
                },
            )];
            let target = Arc::new(Target {
                header: header.clone(),
                body: Mutex::new(vec![sp_runtime::OpaqueExtrinsic::from_bytes(&encoded).unwrap()]),
                asked: Mutex::new(Vec::new()),
            });
            let mut warp = WarpSync::new(
                Arc::new(Empty(genesis)),
                WarpSyncConfig::WithTarget(header.clone()),
                None,
                target.clone(),
                None,
            );
            warp.add_peer(peer, header.hash(), header.number);
            let (status, _shown) = tokio::sync::watch::channel(None);
            let result = crate::warp::download(&header, &mut warp, &requester.network, &status)
                .await
                .unwrap();
            assert_eq!(result.target_header, header);
            assert_eq!(result.target_body, Some(target.body.lock().clone()));
            assert_eq!(*target.asked.lock(), [peer]);
            assert_eq!(requester.receiver.network().peer_reputation(&peer), 0);
        }
    })
    .await
    .unwrap();
}

fn list(
    commands: &mut TracingUnboundedReceiver<ToServiceCommand<Block>>,
    peers: &[(PeerId, ExtendedPeerInfo<Block>)],
) {
    let command = commands.next().now_or_never().unwrap().unwrap();
    let ToServiceCommand::PeersInfo(reply) = command else {
        panic!("warp requests the sync peer list");
    };
    reply.send(peers.to_vec()).unwrap();
}

fn request(
    commands: &mut TracingUnboundedReceiver<sc_network_sync::service::network::ToServiceCommand>,
    expected: PeerId,
    begin: sp_core::H256,
) -> oneshot::Sender<Result<(Vec<u8>, ProtocolName), RequestFailure>> {
    let command = commands.next().now_or_never().unwrap().unwrap();
    let sc_network_sync::service::network::ToServiceCommand::StartRequest(
        peer,
        protocol,
        bytes,
        reply,
        connect,
    ) = command
    else {
        panic!("warp starts a proof request without penalizing peers");
    };
    assert_eq!(peer, expected);
    assert_eq!(protocol, ProtocolName::from("/warp/1"));
    assert!(matches!(connect, sc_network::IfDisconnected::ImmediateError));
    assert_eq!(WarpProofRequest::<Block>::decode(&mut bytes.as_slice()).unwrap().begin, begin,);
    reply
}

#[tokio::test(start_paused = true)]
async fn warp_proofs_wait_for_required_peers_then_follow_the_median_and_cursor() {
    let (_directory, store, _) = crate::tests::closing_store();
    let service = shukuzo_test_support::network::unbound_peer(&store.chain().genesis_hash());
    let (sync_commands, mut sync_received) = sc_utils::mpsc::tracing_unbounded("warp-peers", 16);
    let (network_commands, mut network_received) =
        sc_utils::mpsc::tracing_unbounded("warp-requests", 16);
    let requests = Arc::new(
        shukuzo_store::execution::Requests::open(
            Arc::clone(&store),
            crate::service::STATE_REQUEST_CACHE_BYTES,
        )
        .unwrap(),
    );
    let network = Network {
        sync: Arc::new(SyncingService::new(
            sync_commands,
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicBool::new(true)),
        )),
        handle: NetworkServiceHandle::new(network_commands),
        announce: "/announces/1".into(),
        service: Arc::clone(service.network()),
        state: (
            "/state/2".into(),
            crate::execution::state::tests::config(store.chain().genesis_hash()).0.request_timeout,
        ),
        parallel: 1,
        blocks: crate::request::Downloader::new(
            Recording::new(),
            Arc::clone(&store),
            Arc::clone(&requests),
        ),
        requests,
        history: "/history/1".into(),
        fetch: (64, core::time::Duration::from_secs(10)),
    };
    let mut peers = [PeerId::random(), PeerId::random(), PeerId::random()];
    peers.sort();
    let listed = peers
        .iter()
        .zip([10, 20, 30])
        .map(|(&peer, best_number)| {
            (
                peer,
                ExtendedPeerInfo {
                    roles: sc_network::Roles::FULL,
                    best_hash: sp_core::H256::zero(),
                    best_number,
                },
            )
        })
        .collect::<Vec<_>>();
    let target = header(100, sp_core::H256::repeat_byte(1));
    let (status, shown) = tokio::sync::watch::channel(None);
    let proving = crate::warp::proofs(
        Proving {
            provider: Arc::new(Steps { target: target.clone() }),
            begin: declared(),
            set_id: 2,
            authorities: Vec::new(),
            protocol: "/warp/1".into(),
            required: 3,
        },
        &network,
        &status,
    );
    tokio::pin!(proving);
    assert!(futures::poll!(&mut proving).is_pending());
    let ToServiceCommand::EventStream(_events) =
        sync_received.next().now_or_never().unwrap().unwrap()
    else {
        panic!("warp subscribes to sync peer events");
    };
    for count in 0..=3 {
        if count > 0 {
            tokio::time::advance(crate::warp::PEERS).await;
            assert!(futures::poll!(&mut proving).is_pending());
        }
        list(&mut sync_received, &listed[..count]);
        assert!(futures::poll!(&mut proving).is_pending());
        if count < 3 {
            assert_eq!(
                *shown.borrow(),
                Some(Warping::Proving(WarpSyncPhase::AwaitingPeers { required_peers: 3 })),
            );
            assert!(network_received.next().now_or_never().is_none());
        }
    }
    request(&mut network_received, peers[1], declared())
        .send(Ok((b"page".to_vec(), "/warp/1".into())))
        .unwrap();
    assert!(futures::poll!(&mut proving).is_pending());
    request(&mut network_received, peers[2], set_end(3))
        .send(Err(RequestFailure::Refused))
        .unwrap();
    assert!(futures::poll!(&mut proving).is_pending());
    let pending = request(&mut network_received, peers[1], set_end(3));

    tokio::time::advance(crate::warp::PEERS).await;
    assert!(futures::poll!(&mut proving).is_pending());
    list(&mut sync_received, &listed[..1]);
    assert!(futures::poll!(&mut proving).is_pending());
    assert!(network_received.next().now_or_never().is_none());
    pending.send(Ok((b"page".to_vec(), "/warp/1".into()))).unwrap();
    assert!(futures::poll!(&mut proving).is_pending());
    let pending = request(&mut network_received, peers[0], set_end(4));

    tokio::time::advance(crate::warp::PEERS).await;
    assert!(futures::poll!(&mut proving).is_pending());
    list(&mut sync_received, &[listed[0], listed[2]]);
    assert!(futures::poll!(&mut proving).is_pending());
    pending.send(Ok((b"page".to_vec(), "/warp/1".into()))).unwrap();
    assert!(futures::poll!(&mut proving).is_pending());
    request(&mut network_received, peers[0], set_end(5))
        .send(Ok((b"last".to_vec(), "/warp/1".into())))
        .unwrap();
    assert!(matches!(
        futures::poll!(&mut proving),
        core::task::Poll::Ready(Ok(header)) if header == target
    ));
    assert!(network_received.next().now_or_never().is_none());
}

/// Warp proof discovery wakes as soon as a peer connects instead of waiting for the next poll tick.
#[tokio::test(start_paused = true)]
async fn warp_proofs_wake_on_peer_connected_without_waiting_for_poll_interval() {
    let (_directory, store, _) = crate::tests::closing_store();
    let service = shukuzo_test_support::network::unbound_peer(&store.chain().genesis_hash());
    let (sync_commands, mut sync_received) = sc_utils::mpsc::tracing_unbounded("warp-peers", 16);
    let (network_commands, mut network_received) =
        sc_utils::mpsc::tracing_unbounded("warp-requests", 16);
    let requests = Arc::new(
        shukuzo_store::execution::Requests::open(
            Arc::clone(&store),
            crate::service::STATE_REQUEST_CACHE_BYTES,
        )
        .unwrap(),
    );
    let network = Network {
        sync: Arc::new(SyncingService::new(
            sync_commands,
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicBool::new(true)),
        )),
        handle: NetworkServiceHandle::new(network_commands),
        announce: "/announces/1".into(),
        service: Arc::clone(service.network()),
        state: (
            "/state/2".into(),
            crate::execution::state::tests::config(store.chain().genesis_hash()).0.request_timeout,
        ),
        parallel: 1,
        blocks: crate::request::Downloader::new(
            Recording::new(),
            Arc::clone(&store),
            Arc::clone(&requests),
        ),
        requests,
        history: "/history/1".into(),
        fetch: (64, core::time::Duration::from_secs(10)),
    };
    let peer = PeerId::random();
    let target = header(100, sp_core::H256::repeat_byte(1));
    let (status, shown) = tokio::sync::watch::channel(None);
    let proving = crate::warp::proofs(
        Proving {
            provider: Arc::new(Steps { target: target.clone() }),
            begin: declared(),
            set_id: 2,
            authorities: Vec::new(),
            protocol: "/warp/1".into(),
            required: 1,
        },
        &network,
        &status,
    );
    tokio::pin!(proving);
    assert!(futures::poll!(&mut proving).is_pending());
    let ToServiceCommand::EventStream(events) =
        sync_received.next().now_or_never().unwrap().unwrap()
    else {
        panic!("warp subscribes to sync peer events");
    };
    let ToServiceCommand::PeersInfo(initial) =
        sync_received.next().now_or_never().unwrap().unwrap()
    else {
        panic!("warp lists initial peers");
    };
    initial.send(Vec::new()).unwrap();
    assert!(futures::poll!(&mut proving).is_pending());
    assert_eq!(
        *shown.borrow(),
        Some(Warping::Proving(WarpSyncPhase::AwaitingPeers { required_peers: 1 })),
    );
    assert!(network_received.next().now_or_never().is_none());

    // Advance far less than the poll interval; peer connection alone must wake proof dispatch.
    tokio::time::advance(core::time::Duration::from_millis(10)).await;
    events.unbounded_send(sc_network_sync::SyncEvent::PeerConnected(peer)).unwrap();
    assert!(futures::poll!(&mut proving).is_pending());
    let ToServiceCommand::PeersInfo(after_connect) =
        sync_received.next().now_or_never().unwrap().unwrap()
    else {
        panic!("warp lists peers immediately after PeerConnected");
    };
    after_connect
        .send(vec![(
            peer,
            ExtendedPeerInfo {
                roles: sc_network::Roles::FULL,
                best_hash: target.hash(),
                best_number: target.number,
            },
        )])
        .unwrap();
    assert!(futures::poll!(&mut proving).is_pending());
    let sc_network_sync::service::network::ToServiceCommand::StartRequest(
        asked,
        protocol,
        _,
        reply,
        _,
    ) = network_received.next().now_or_never().unwrap().unwrap()
    else {
        panic!("warp sends a proof request immediately after PeerConnected");
    };
    assert_eq!(asked, peer);
    assert_eq!(protocol, ProtocolName::from("/warp/1"));
    reply.send(Ok((b"last".to_vec(), "/warp/1".into()))).unwrap();
    assert!(matches!(
        futures::poll!(&mut proving),
        core::task::Poll::Ready(Ok(proven)) if proven == target
    ));
}

/// Warp state reception wakes as soon as a serving peer connects instead of waiting for the poll tick.
#[tokio::test(start_paused = true)]
async fn warp_follow_wakes_on_peer_connected_without_waiting_for_poll_interval() {
    let (_directory, store, _) = crate::tests::closing_store();
    let service = shukuzo_test_support::network::unbound_peer(&store.chain().genesis_hash());
    let (sync_commands, mut sync_received) = sc_utils::mpsc::tracing_unbounded("warp-follow", 16);
    let requests = Arc::new(
        shukuzo_store::execution::Requests::open(
            Arc::clone(&store),
            crate::service::STATE_REQUEST_CACHE_BYTES,
        )
        .unwrap(),
    );
    let network = Network {
        sync: Arc::new(SyncingService::new(
            sync_commands,
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicBool::new(true)),
        )),
        handle: NetworkServiceProvider::new().handle(),
        announce: "/announces/1".into(),
        service: Arc::clone(service.network()),
        state: (
            "/state/2".into(),
            crate::execution::state::tests::config(store.chain().genesis_hash()).0.request_timeout,
        ),
        parallel: 1,
        blocks: crate::request::Downloader::new(
            Recording::new(),
            Arc::clone(&store),
            Arc::clone(&requests),
        ),
        requests,
        history: "/history/1".into(),
        fetch: (64, core::time::Duration::from_secs(10)),
    };
    let connected = Mutex::new(std::collections::BTreeMap::new());
    let (wake, mut woken) = tokio::sync::watch::channel(false);
    let (_progress_tx, shown) = tokio::sync::watch::channel(0);
    let (status, _status_rx) = tokio::sync::watch::channel(None);
    let following = crate::warp::follow(&network, 100, &connected, &wake, &shown, &status);
    tokio::pin!(following);
    assert!(futures::poll!(&mut following).is_pending());
    let ToServiceCommand::EventStream(events) =
        sync_received.next().now_or_never().unwrap().unwrap()
    else {
        panic!("follow subscribes to sync peer events");
    };
    let ToServiceCommand::PeersInfo(initial) =
        sync_received.next().now_or_never().unwrap().unwrap()
    else {
        panic!("follow lists initial peers");
    };
    initial.send(Vec::new()).unwrap();
    assert!(futures::poll!(&mut following).is_pending());
    assert!(connected.lock().is_empty());

    let peer = PeerId::random();
    tokio::time::advance(core::time::Duration::from_millis(10)).await;
    events.unbounded_send(sc_network_sync::SyncEvent::PeerConnected(peer)).unwrap();
    assert!(futures::poll!(&mut following).is_pending());
    let ToServiceCommand::PeersInfo(after_connect) =
        sync_received.next().now_or_never().unwrap().unwrap()
    else {
        panic!("follow refreshes peers immediately after PeerConnected");
    };
    after_connect
        .send(vec![(
            peer,
            ExtendedPeerInfo {
                roles: sc_network::Roles::FULL,
                best_hash: sp_core::H256::repeat_byte(2),
                best_number: 100,
            },
        )])
        .unwrap();
    assert!(futures::poll!(&mut following).is_pending());
    assert!(connected.lock().contains_key(&peer));
    assert!(woken.has_changed().unwrap());
    drop(woken.borrow_and_update());
}

#[tokio::test]
async fn failed_block_response_does_not_readd_budgeted_peer() {
    let (_directory, store, _) = crate::execution::state::tests::starting();
    let client = Warped::new();
    client.imported.store(true, Ordering::Relaxed);
    let responses = BlockResponses::new(&client);
    let counts = shukuzo_store::execution::Requests::open(
        Arc::clone(&store),
        crate::service::STATE_REQUEST_CACHE_BYTES,
    )
    .unwrap();
    let downloader =
        crate::request::Downloader::new(responses.clone(), Arc::clone(&store), Arc::new(counts));
    let next = header(client.target.number + 1, client.target.hash());
    let peer = PeerId::random();
    let chain = ChainSync::new(
        ChainSyncMode::Full,
        Arc::clone(&client),
        1,
        128,
        "/state/2".into(),
        downloader.clone(),
        None,
        core::iter::empty(),
    )
    .unwrap();
    let mut strategy =
        Strategy::new(Box::new(chain), Arc::clone(&store), downloader.clone(), Mode::Full);
    let handle = NetworkServiceProvider::new().handle();
    strategy.add_peer(peer, next.hash(), next.number);
    *responses.response.lock() = block_response(core::slice::from_ref(&client.target));
    let ancestry = one_block_request(strategy.actions(&handle).unwrap());
    answer_block_request(&mut strategy, ancestry).await;
    let SyncingAction::StartRequest { peer_id, key, request, remove_obsolete: _ } =
        one_block_request(strategy.actions(&handle).unwrap())
    else {
        panic!("expected the body request");
    };
    assert_eq!(peer_id, peer);
    *responses.response.lock() = block_response(&[next.clone(), client.target.clone()]);
    let (rejected, protocol) = request.await.unwrap().unwrap();
    let spent = responses.requested.lock().last().unwrap().1.clone();
    while downloader.download_blocks(peer, spent.clone()).await.is_ok() {}
    let _ = strategy.actions(&handle).unwrap();
    assert_eq!(strategy.num_peers(), 0);

    strategy.on_generic_response(&peer, key, protocol, rejected);
    assert_eq!(strategy.num_peers(), 0);
    assert!(!strategy.actions(&handle).unwrap().iter().any(|action| matches!(
        action,
        SyncingAction::StartRequest { peer_id: _, key: _, request: _, remove_obsolete: _ }
    )));
}
