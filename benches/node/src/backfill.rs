//! One completed backfill window through the node's downloader boundary, beside the same
//! ancestry verification, recording and settlement without scheduling, and response decoding.
use core::num::NonZeroU32;
use futures::StreamExt as _;
use futures::channel::oneshot;
use parity_scale_codec::Encode as _;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use sc_network::{PeerId, ProtocolName, RequestFailure};
use sc_network_common::sync::message::{BlockData, BlockRequest, Direction, FromBlock};
use sc_network_sync::SyncEvent;
use sc_network_sync::block_relay_protocol::{BlockDownloader, BlockResponseError};
use shukuzo_core::block::Block;
use shukuzo_node::backfill::Counts;
use shukuzo_node::service;
use shukuzo_store::Store;
use shukuzo_store::chain::Request;
use shukuzo_store::finality::WarpSyncProof;
use shukuzo_store::pruning::Pruning;
use shukuzo_test_support::justification::justification;
use shukuzo_test_support::{generated, history};
use shukuzo_test_utils::bench::bench;
use sp_blockchain::{Backend as _, HeaderBackend as _};
use sp_core::Pair as _;
use sp_storage::StateVersion;
use std::sync::Arc;

#[derive(Debug)]
struct Response {
    protocol: ProtocolName,
    bytes: Vec<u8>,
    blocks: u32,
}

#[jsonrpsee::core::async_trait]
impl BlockDownloader<Block> for Response {
    fn protocol_name(&self) -> &ProtocolName {
        &self.protocol
    }

    async fn download_blocks(
        &self,
        _: PeerId,
        request: BlockRequest<Block>,
    ) -> Result<Result<(Vec<u8>, ProtocolName), RequestFailure>, oneshot::Canceled> {
        assert_eq!(request.direction, Direction::Descending);
        assert_eq!(request.from, FromBlock::Number(self.blocks - 1));
        assert_eq!(request.max, Some(self.blocks));
        Ok(Ok((self.bytes.clone(), self.protocol.clone())))
    }

    fn block_response_into_blocks(
        &self,
        _: &BlockRequest<Block>,
        _: Vec<u8>,
    ) -> Result<Vec<BlockData<Block>>, BlockResponseError> {
        // reason: node backfill decodes protobuf responses directly, not through this SDK method.
        unreachable!("backfill decodes its response directly")
    }
}

pub(crate) fn run() {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let _entered = runtime.enter();
    let pools = shukuzo_store::Pools {
        state: Arc::new(rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
        closing: Arc::new(rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
        sync: shukuzo_store::sync::issue,
    };
    let executor = shukuzo_test_support::runtime::executor(sc_executor::DEFAULT_HEAP_ALLOC_PAGES);
    let (chain, storage) = Request::new(
        &generated::document(&[(generated::genesis().hash(), 0)]),
        &executor,
        NonZeroU32::new(256),
    )
    .unwrap();
    let (sender, _requests) = async_channel::bounded(1);
    let timeout = sc_network_sync::block_request_handler::generate_protocol_config::<
        _,
        Block,
        sc_network::Litep2pNetworkBackend,
    >(
        &sc_network::config::ProtocolId::from("backfill-bench"),
        chain.genesis_hash(),
        None,
        sender,
    )
    .request_timeout;
    let headers = history::chain(
        0,
        Default::default(),
        core::iter::repeat_n(generated::genesis().state_root, 129),
    );
    let signer = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
    let peer = PeerId::random();
    for count in [1_u32, 16, 128] {
        let target = &headers[count as usize];
        let fragments = [(target, justification(target, core::slice::from_ref(&signer), 1, 0))];
        let proof = (fragments.as_slice(), true).encode();
        let mut stores = Vec::new();
        bench(&format!("prepare backfill at block {count}"), 4, || {
            let directory = shukuzo_test_utils::directory::scratch();
            let store = Store::open(
                directory.path(),
                chain.clone(),
                Vec::new(),
                Some(Pruning::default()),
                shukuzo_store::Resources {
                    hasher: shukuzo_store::SeedableRandomState::fixed(),
                    pools: pools.clone(),
                    budgets: shukuzo_store::Budgets {
                        cache_bytes: service::CACHE_BYTES,
                        open_files: service::OPEN_FILES,
                    },
                },
                None,
                &crate::RANDOMNESS,
            )
            .unwrap();
            {
                let _import = store.import_lock().write();
                store.warp_encoded(WarpSyncProof::new(&proof).unwrap(), 0).unwrap();
                let mut operation = store.begin_operation().unwrap();
                let _ = operation.reset_storage(storage.clone(), StateVersion::V1).unwrap();
                operation
                    .set_block_data(
                        target.clone(),
                        Some(Vec::new()),
                        None,
                        None,
                        NewBlockState::Final,
                    )
                    .unwrap();
                store.commit_operation(operation).unwrap();
            }
            assert_eq!(store.lowest_block().unwrap(), Some(target.clone()));
            stores.push((store, directory));
        });
        let mut inputs = stores[..2].iter();
        let mut requests = Vec::with_capacity(2);
        bench(&format!("prepare downloader request counts at block {count}"), 1, || {
            let (store, _) = inputs.next().unwrap();
            requests.push(Arc::new(
                shukuzo_store::execution::Requests::open(
                    Arc::clone(store),
                    service::STATE_REQUEST_CACHE_BYTES,
                )
                .unwrap(),
            ));
        });
        assert_eq!(
            stores
                .iter()
                .filter(|(_, directory)| directory
                    .path()
                    .join("executions/requests.redb")
                    .is_file())
                .count(),
            2,
        );
        let blocks: Vec<_> = headers[..count as usize]
            .iter()
            .rev()
            .map(|header| (header.clone(), Vec::<Vec<u8>>::new()))
            .collect();
        let bytes = prost_sdk::Message::encode_to_vec(&sc_network_sync::BlockResponse {
            blocks: blocks
                .iter()
                .map(|(header, _)| sc_network_sync::BlockData {
                    hash: header.hash().encode(),
                    header: header.encode(),
                    ..Default::default()
                })
                .collect(),
        });
        let response: Arc<dyn BlockDownloader<Block>> = Arc::new(Response {
            protocol: ProtocolName::from("/sync/2"),
            bytes: bytes.clone(),
            blocks: count,
        });
        let mut node = stores[..2].iter().zip(&requests);
        bench(&format!("backfill one window of {count} blocks"), 1, || {
            let ((store, _), requests) = node.next().unwrap();
            let (counts, received) = tokio::sync::watch::channel(Counts::default());
            let connected = futures::stream::iter([SyncEvent::PeerConnected(peer)])
                .chain(futures::stream::pending())
                .boxed();
            runtime
                .block_on(shukuzo_node::backfill::backfill(
                    Arc::clone(store),
                    shukuzo_node::request::Downloader::new(
                        Arc::clone(&response),
                        Arc::clone(store),
                        Arc::clone(requests),
                    ),
                    move || connected,
                    shukuzo_node::backfill::Watches {
                        waiting: tokio::sync::watch::channel(None).0,
                        counts,
                    },
                    shukuzo_node::backfill::Limits {
                        blocks_per_request: count,
                        justifications: shukuzo_node::backfill::MAX_HELD_JUSTIFICATIONS,
                        timeout,
                    },
                    shukuzo_node::backfill::Handlers {
                        report: |peer, change| panic!("peer {peer} reported: {change:?}"),
                        disconnect: |peer| panic!("peer {peer} disconnected"),
                    },
                ))
                .unwrap();
            assert_eq!(received.borrow().requested, 1);
            assert_eq!(received.borrow().refused, 0);
        });
        drop(requests);
        let mut direct = stores[2..4].iter();
        bench(&format!("record and settle {count} ancestors directly"), 1, || {
            let (store, _) = direct.next().unwrap();
            let mut ancestry = store.ancestry(0).unwrap();
            ancestry.push(blocks.clone()).unwrap();
            let _ = ancestry.record().unwrap();
            if count > 1 {
                assert_eq!(
                    store.settle_justifications(1, &[]).unwrap(),
                    shukuzo_store::Settlement::Settled(1),
                );
            }
        });
        for (store, _) in &stores[..4] {
            assert_eq!(store.lowest_block().unwrap(), Some(headers[0].clone()));
            assert_eq!(store.justified().unwrap(), Some(1));
            for header in &headers[1..=count as usize] {
                assert_eq!(store.header(header.hash()).unwrap(), Some(header.clone()));
                assert_eq!(store.body(header.hash()).unwrap(), Some(Vec::new()));
            }
        }
        bench(&format!("authenticate {count} ancestors without recording"), 100, || {
            let mut ancestry = stores[4].0.ancestry(0).unwrap();
            ancestry.push(blocks.clone()).unwrap();
            assert_eq!(ancestry.lowest(), &headers[0]);
            ancestry
        });
        bench(&format!("decode a backfill response of {count} blocks"), 100, || {
            <sc_network_sync::BlockResponse as prost_sdk::Message>::decode(bytes.as_slice())
                .unwrap()
        });
    }
}
