use core::sync::atomic::{AtomicU64, Ordering};
use futures::StreamExt as _;
use jsonrpsee::client_transport::ws::WsTransportClientBuilder;
use jsonrpsee::core::client::{ClientBuilder, ClientT as _};
use jsonrpsee::rpc_params;
use jsonrpsee::server::ServerBuilder;
use sc_client_api::{
    BlockchainEvents as _, CallExecutor as _, ExecutorProvider as _, HeaderBackend as _,
};
use sc_consensus::{BlockImportStatus, ImportQueue as _, IncomingBlock};
use sc_rpc::state::StateApiServer as _;
use serde_json::json;
use shukuzo_core::block::Block;
use shukuzo_store::Store;
use sp_consensus::BlockOrigin;
use sp_consensus_grandpa::GRANDPA_ENGINE_ID;
use sp_core::traits::CallContext;
use sp_runtime::Justifications;
use std::sync::Arc;

/// Unfinalized generated blocks the queue imports while the clients call.
const BLOCKS: u32 = 32;

/// Sends one request over `client` and waits until the receiving client completes it.
async fn acknowledged(client: &tokio::sync::mpsc::Sender<tokio::sync::oneshot::Sender<()>>) {
    let (completed, receipt) = tokio::sync::oneshot::channel();
    client.send(completed).await.unwrap();
    receipt.await.unwrap();
}

/// While the import queue executes each of `BLOCKS` generated blocks, eight WebSocket clients each
/// complete two `state_call`s at the finalized parent inside that block's import, with the answer
/// the parent's executor gives; every imported block keeps its executed state, and one
/// justification of the last block finalizes them all.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn import_queue_with_generated_state_call_flood() {
    let directory = shukuzo_test_utils::directory::scratch();
    let first = shukuzo_test_support::generated::genesis();
    let document = shukuzo_test_support::generated::document(&[(first.hash(), 0)]);
    let (store, mut partial) = crate::client::start(directory.path(), &document);
    let parent = partial.parts.client.info();
    assert_eq!(parent.best_number, 0);
    assert_eq!(parent.best_hash, parent.finalized_hash);
    let expected = partial
        .parts
        .client
        .executor()
        .call(parent.best_hash, "Core_version", &[], CallContext::Offchain)
        .unwrap();
    let expected = json!(format!("0x{}", hex::encode(expected)));
    let (state, _) = sc_rpc::state::new_full::<Store, Block, _>(
        Arc::clone(&partial.parts.client),
        Arc::new(partial.task_manager.spawn_handle()),
    );
    let server = ServerBuilder::default().build("127.0.0.1:0").await.unwrap();
    let address = server.local_addr().unwrap();
    let server = server.start(state.into_rpc());
    let mut requests = Vec::new();
    let mut clients = tokio::task::JoinSet::new();
    let progress = Arc::new(core::array::from_fn::<_, 8, _>(|_| AtomicU64::new(0)));
    for index in 0..8 {
        let progress = Arc::clone(&progress);
        let (send, mut receive) = tokio::sync::mpsc::channel::<tokio::sync::oneshot::Sender<()>>(1);
        requests.push(send);
        let expected = expected.clone();
        let _ = clients.spawn(async move {
            let (sender, receiver) = WsTransportClientBuilder::default()
                .build(format!("ws://{address}").parse().unwrap())
                .await
                .unwrap();
            let client = ClientBuilder::default().build_with_tokio(sender, receiver);
            let mut calls = 0_u64;
            let mut mismatches = 0_u64;
            while let Some(completed) = receive.recv().await {
                for _ in 0..2 {
                    let response: serde_json::Value = client
                        .request("state_call", rpc_params!["Core_version", "0x", parent.best_hash])
                        .await
                        .unwrap();
                    mismatches += u64::from(response != expected);
                    calls += 1;
                    progress[index].store(calls, Ordering::Release);
                }
                completed.send(()).unwrap();
            }
            (calls, mismatches)
        });
    }
    let snapshot = || progress.each_ref().map(|count| count.load(Ordering::Acquire));
    let mut completions = Vec::new();
    let mut last = partial.parts.client.header(parent.best_hash).unwrap().unwrap();
    for number in 1..=BLOCKS {
        let header = crate::sync::aura(&last, u64::from(number), Vec::new());
        last = header.clone();
        let hash = header.hash();
        let root = header.state_root;
        let before = snapshot();
        let imported = crate::queue::import_while(
            &mut partial.task_manager,
            &mut partial.parts.import_queue,
            BlockOrigin::NetworkInitialSync,
            vec![IncomingBlock {
                hash,
                header: Some(header),
                body: Some(Vec::new()),
                indexed_body: None,
                justifications: None,
                origin: None,
                allow_missing_state: false,
                skip_execution: false,
                import_existing: false,
                state: None,
            }],
            async {
                let _ = futures::future::join_all(requests.iter().map(acknowledged)).await;
            },
        )
        .await;
        let after = snapshot();
        assert!(
            matches!(&imported[..], [(Ok(BlockImportStatus::ImportedUnknown(..)), imported_hash)] if *imported_hash == hash),
            "{imported:?}"
        );
        let state = partial.parts.client.state_at(hash);
        assert!(state.is_ok(), "imported block retains its executed state: {hash:?}");
        assert_eq!(state.unwrap().merkle().unwrap().root(), root);
        assert_eq!(partial.parts.client.info().best_hash, hash);
        assert_eq!(partial.parts.client.info().finalized_hash, parent.finalized_hash);
        let completed: [_; 8] = core::array::from_fn(|index| after[index] - before[index]);
        completions.push((number, completed));
    }
    drop(requests);
    let mut responses = 0;
    let mut mismatches = 0;
    while let Some(client) =
        shukuzo_test_utils::wait::completed("the state-call client finishes", clients.join_next())
            .await
    {
        let (calls, errors) = client.unwrap();
        responses += calls;
        mismatches += errors;
    }
    assert_eq!(responses, 8 * 2 * u64::from(BLOCKS));

    let best = partial.parts.client.info();
    assert_eq!(best.best_number - best.finalized_number, BLOCKS);
    {
        let proof = crate::sync::justify(&last, &shukuzo_test_support::generated::SEED, 0);
        let mut finality = partial.parts.client.finality_notification_stream();
        partial.parts.import_queue.service_ref().import_justifications(
            sc_network::PeerId::random(),
            best.best_hash,
            best.best_number,
            Justifications::from((GRANDPA_ENGINE_ID, proof)),
        );
        crate::node::alive(
            "the final imported block is finalized",
            &mut [("importing", &mut partial.task_manager)],
            async {
                while partial.parts.client.info().finalized_hash != best.best_hash {
                    let _ = finality
                        .next()
                        .await
                        .expect("the finality stream ended before its last block");
                }
            },
        )
        .await;
        assert_eq!(partial.parts.client.info().finalized_hash, best.best_hash);
        assert_eq!(store.head().unwrap().1, best.best_hash);
    }
    server.stop().unwrap();
    shukuzo_test_utils::wait::completed("the state-call server stops", server.stopped()).await;
    let tasks = partial.task_manager;
    drop((
        partial.parts.client,
        partial.parts.import_queue,
        partial.parts.transaction_pool,
        (partial.parts.link, partial.parts.serving, partial.parts.consensus, partial.parts.voter),
        partial.parts.backend,
        partial.parts.keystore_container,
        store,
    ));
    shukuzo_test_support::service::shutdown(tasks).await;
    assert_eq!(mismatches, 0);
    for (number, completed) in completions {
        assert_eq!(completed, [2; 8], "calls completed inside block {number}'s import");
    }
}
