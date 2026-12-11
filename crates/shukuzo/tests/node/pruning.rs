use parity_scale_codec::Encode as _;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use shukuzo_node::cli::pruning;
use std::sync::Arc;

/// A start without pruning flags creates a store keeping the SDK's own window, and every later
/// start without them keeps what the store recorded.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_store_keeps_the_sdk_window() {
    let directory = shukuzo_test_utils::directory::scratch();
    let document = shukuzo_test_support::generated::document(&[(
        shukuzo_test_support::generated::genesis().hash(),
        0,
    )]);
    for _ in 0..2 {
        let (config, command) =
            crate::node::configuration(&document, directory.path(), &["--sync=full"], 32);
        let (store, _) = crate::node::store(&config, &command, &document, 1).unwrap();
        assert_eq!(store.pruning().states, Some(pruning::sdk_window()));
        assert_eq!(store.pruning().blocks, None);
        let closed = store.closed();
        drop(store);
        shukuzo_test_support::service::closed(move |timeout| closed.wait(timeout)).await;
    }
}

/// A window store answers the SDK's block requests as an SDK node keeping the same window of
/// blocks answers them: `sc-client-db` under `BlocksPruning::Some(N)` removes a body and its
/// justifications only, so the headers of every finalized block stay (`lib.rs:1917-1990`). The
/// SDK's own handler serves both over one chain of empty blocks finalized one at a time, and
/// answers each request with the same blocks: headers below the window; for bodies, no block below
/// the window, so a request starting there is answered empty and one descending from inside the
/// window stops at its first block.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn block_requests_are_answered_as_a_block_pruned_sdk_node_answers_them() {
    block_requests_match_the_sdk(Some(WINDOW), [Vec::new(), Vec::new(), vec![11, 10, 9]]).await;
}

/// A store created without `--blocks-pruning` keeps every body beside its window of states, as
/// a default SDK node keeps every finalized block's, so it answers the body requests of a peer's
/// gap sync below its window of states as that node does: the first request of the earlier test
/// is answered from block 2, and one descending from the window does not stop at its first
/// block.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn block_requests_below_the_states_are_answered_as_a_default_sdk_node_answers_them() {
    block_requests_match_the_sdk(
        None,
        [vec![2, 3, 4], vec![7, 8, 9, 10, 11, 12], vec![11, 10, 9, 8, 7, 6]],
    )
    .await;
}

/// The window of states of the stores these tests compare.
const WINDOW: u32 = 4;

/// Follows twelve empty blocks in a store keeping [`WINDOW`] states and the last `bodies`
/// bodies, every one where none, and in an SDK backend keeping the same bodies, and compares
/// the SDK's own handler's answers over both. `below` holds the blocks answered to the three
/// body requests that reach below the window: ascending from 2, ascending from 7 and
/// descending from 11.
async fn block_requests_match_the_sdk(bodies: Option<u32>, below: [Vec<u32>; 3]) {
    use sc_network_common::sync::message::BlockAttributes;
    use sc_network_sync::block_request::FromBlock;
    use shukuzo_core::block::Header;
    use shukuzo_test_support::generated;

    let genesis = generated::genesis();
    let mut headers = vec![genesis.clone()];
    while headers.len() <= 12 {
        let parent = headers.last().unwrap();
        headers.push(shukuzo_test_support::history::child(parent, parent.state_root));
    }

    let document = generated::document(&[(genesis.hash(), 0)]);
    let directory = shukuzo_test_utils::directory::scratch();
    let states = format!("--state-pruning={WINDOW}");
    let bodies_flag = bodies.map(|count| format!("--blocks-pruning={count}"));
    let mut args = vec!["--sync=full", states.as_str()];
    args.extend(bodies_flag.as_deref());
    let (config, command) = crate::node::configuration(&document, directory.path(), &args, 32);
    let (store, built) = crate::node::store(&config, &command, &document, 1).unwrap();
    let shukuzo_node::service::Service {
        task_manager: _tasks,
        parts:
            shukuzo_node::service::Parts {
                client: ours,
                backend: _,
                genesis: _,
                keystore_container: _,
                import_queue: _,
                transaction_pool: _,
                link: _,
                serving: _,
                consensus: _,
                voter: _,
                head_executing: _,
            },
    } = shukuzo_node::service::new_partial(&config, Arc::clone(&store), built).unwrap();
    // reason: the client's `finalize_block` pins each block for its finality notification until a
    // task it spawned unpins it (`client.rs:290-304`), so both backends finalize directly, and an
    // undrained stream holds the notifications the store's own finality does not send.
    let _finality = sc_client_api::BlockchainEvents::finality_notification_stream(&*ours);

    let storage = sp_storage::Storage {
        top: [(sp_storage::well_known_keys::CODE.to_vec(), generated::code())].into(),
        children_default: Default::default(),
    };
    let kept = match bodies {
        Some(bodies) => sc_client_db::BlocksPruning::Some(bodies),
        None => sc_client_db::BlocksPruning::KeepFinalized,
    };
    let sdk = Arc::new(
        sc_client_db::Backend::<shukuzo_core::block::Block>::new_test_with_tx_storage(kept, 0),
    );
    let mut operation = sdk.begin_operation().unwrap();
    assert_eq!(
        operation.reset_storage(storage.clone(), sp_storage::StateVersion::V1).unwrap(),
        genesis.state_root
    );
    operation
        .set_block_data(genesis.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    sdk.commit_operation(operation).unwrap();
    let executor = shukuzo_test_support::runtime::executor();
    let theirs = Arc::new(
        sc_service::client::new_with_backend::<_, _, _, _, ()>(
            Arc::clone(&sdk),
            executor.clone(),
            sc_service::GenesisBlockBuilder::new_with_storage(
                storage,
                false,
                Arc::clone(&sdk),
                executor,
            )
            .unwrap(),
            Box::new(sp_core::testing::TaskExecutor::new()),
            None,
            None,
            sc_service::ClientConfig::default(),
        )
        .unwrap(),
    );

    for header in &headers[1..] {
        import(&*store, header);
        let _ = store.prune().unwrap();
        import(&*sdk, header);
    }
    assert_eq!(store.window().start, 12 - WINDOW + 1, "the window holds the last {WINDOW} blocks");

    let headers_only = BlockAttributes::HEADER;
    let whole = BlockAttributes::HEADER | BlockAttributes::BODY | BlockAttributes::JUSTIFICATION;
    let [lower, middle, descended] = below;
    let by_number = |number: u32| FromBlock::Number(number.encode());
    let ascending = sc_network_sync::Direction::Ascending;
    let descending = sc_network_sync::Direction::Descending;
    for (fields, from, direction, max, numbers) in [
        (headers_only, by_number(2), ascending, 3, vec![2_u32, 3, 4]),
        (
            headers_only,
            FromBlock::Hash(headers[6].hash().encode()),
            descending,
            4,
            vec![6, 5, 4, 3],
        ),
        (whole, by_number(2), ascending, 3, lower),
        (whole, by_number(7), ascending, 6, middle),
        (whole, by_number(11), descending, 6, descended),
        (whole, by_number(9), ascending, 6, vec![9, 10, 11, 12]),
    ] {
        let request = sc_network_sync::BlockRequest {
            fields: fields.to_be_u32(),
            from_block: Some(from),
            direction: direction as i32,
            max_blocks: max,
            support_multiple_justifications: false,
        };
        let ours = answer(Arc::clone(&ours), &request).await;
        let theirs = answer(Arc::clone(&theirs), &request).await;
        assert_eq!(ours, theirs, "{request:?}");
        let answered: Vec<u32> = ours
            .blocks
            .iter()
            .map(|block| {
                <Header as parity_scale_codec::DecodeAll>::decode_all(&mut block.header.as_slice())
                    .unwrap()
                    .number
            })
            .collect();
        assert_eq!(answered, numbers, "{request:?}");
    }
}

/// The SDK's block request handler's answer over `client` to `request`, from a peer of its own.
pub(crate) async fn answer<C>(
    client: Arc<C>,
    request: &sc_network_sync::BlockRequest,
) -> sc_network_sync::BlockResponse
where
    C: sp_blockchain::HeaderBackend<shukuzo_core::block::Block>
        + sc_client_api::BlockBackend<shukuzo_core::block::Block>
        + Send
        + Sync
        + 'static,
{
    let handler = sc_network_sync::block_request_handler::BlockRequestHandler::<
        shukuzo_core::block::Block,
        C,
    >::new::<sc_network::Litep2pNetworkBackend>(
        sc_network_sync::service::network::NetworkServiceProvider::new().handle(),
        &sc_network::config::ProtocolId::from("pruning"),
        None,
        client,
        1,
    );
    // reason: the handler's own protocol configuration holds the queue it was built with.
    let inbound = handler.request_response_config.inbound_queue.unwrap();
    let mut server = handler.server;
    let mut serving = tokio::task::JoinSet::new();
    let _ = serving.spawn(async move { server.run().await });
    let (response, received) = futures::channel::oneshot::channel();
    let bytes = shukuzo_test_utils::wait::value(
        "the block request handler answers",
        shukuzo_test_utils::wait::ANSWER,
        || format!("unanswered request: {request:?}"),
        async { format!("the block request handler ended: {:?}", serving.join_next().await) },
        async {
            inbound
                .send(sc_network::request_responses::IncomingRequest {
                    peer: sc_network::PeerId::random(),
                    payload: prost_sdk::Message::encode_to_vec(request),
                    pending_response: response,
                })
                .await
                .unwrap();
            received.await.unwrap().result.unwrap()
        },
    )
    .await;
    serving.abort_all();
    let stopped =
        shukuzo_test_utils::wait::completed("the block request handler stops", serving.join_next())
            .await
            .expect("the block request handler was spawned");
    assert!(stopped.unwrap_err().is_cancelled());
    prost_sdk::Message::decode(bytes.as_slice()).unwrap()
}

/// Imports `header`, an empty block over its parent's state, into `backend` and finalizes it.
fn import<B: sc_client_api::backend::Backend<shukuzo_core::block::Block>>(
    backend: &B,
    header: &shukuzo_core::block::Header,
) {
    let mut operation = backend.begin_operation().unwrap();
    backend.begin_state_operation(&mut operation, header.parent_hash).unwrap();
    operation.update_storage(Vec::new(), Vec::new()).unwrap();
    operation
        .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Best)
        .unwrap();
    backend.commit_operation(operation).unwrap();
    backend.finalize_block(header.hash(), None).unwrap();
}
