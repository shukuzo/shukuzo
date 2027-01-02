use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use std::collections::BTreeMap;
use std::os::fd::OwnedFd;
use std::sync::Arc;

use ethereum::{BlockV3, ReceiptV4};
use futures::StreamExt as _;
use jsonrpsee::RpcModule;
use jsonrpsee::core::client::{ReceivedMessage, TransportReceiverT, TransportSenderT};
use jsonrpsee::core::server::MethodsError;
use parity_scale_codec::{Decode as _, Encode as _};
use parking_lot::Mutex;
use sc_client_api::Finalizer as _;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, TrieCacheContext};
use sc_consensus::{
    BlockImport as _, BlockImportParams, ForkChoiceStrategy, ImportResult, StateAction,
    StorageChanges,
};
use sc_rpc::system::SyncState;
use sc_rpc_api::chain::ChainApiServer as _;
use sc_rpc_api::state::StateApiServer as _;
use serde_json::{Value, json};
use shukuzo_core::block::Header;
use shukuzo_store::frame::FrameError;
use shukuzo_test_support::{history, runtime};
use shukuzo_workers::shared_page::{SharedPageWriter, Snapshot, StoreStateUpdate};
use sp_blockchain::HeaderBackend as _;
use sp_consensus::BlockOrigin;
use sp_runtime::Digest;
use sp_state_machine::{Backend as _, StorageCollection};
use sp_storage::StateVersion;
use tokio::sync::Semaphore;

use crate::boundary::wire::{Request, ServiceCallReply};
use crate::boundary::{BoundaryClient, BoundaryError, BoundaryTransport, CallLane};
use crate::rpc::answer::ResponseLimit;
use crate::rpc::concurrency::Connection;
use crate::rpc::eth::tests::block::receipts::receipts;
use crate::rpc::eth::tests::{self, Native};
use crate::rpc::remote::backend::RemoteBackend;
use crate::rpc::remote::client::{HeadRole, ImportSync, RemoteClient};
use crate::rpc::remote::executor::RemoteCallExecutor;
use crate::rpc::remote::services::{RemotePool, RemoteSystem};
use crate::rpc::server::tests::{SubscriptionAccounting, SubscriptionProbe};
use crate::rpc::{RuntimeCalls, memo, remote};

const METHOD: &str = "eth_getLogs";

/// The M3:2048 bloom of `logs`, each accruing its address and topics as yellow paper section
/// 4.3.1 defines it.
fn accrued<'log>(logs: impl IntoIterator<Item = &'log ethereum::Log>) -> [u8; 256] {
    let mut bloom = [0; 256];
    for log in logs {
        let topics = log.topics.iter().map(sp_core::H256::as_bytes);
        for input in core::iter::once(log.address.as_bytes()).chain(topics) {
            let hash = sp_core::keccak_256(input);
            for pair in hash[..6].chunks(2) {
                let bit = usize::from(u16::from_be_bytes([pair[0], pair[1]]) & 2047);
                bloom[255 - bit / 8] |= 1 << (bit % 8);
            }
        }
    }
    bloom
}

/// A block of four transactions whose header bloom accrues the logs of `receipts`.
fn ethereum(seed: u8, receipts: Option<&[ReceiptV4]>) -> BlockV3 {
    let mut block = tests::block::number::populated(seed, 4);
    let logs = receipts
        .into_iter()
        .flatten()
        .flat_map(|receipt| &crate::rpc::eth::receipt::data(receipt).logs);
    block.header.logs_bloom.0 = accrued(logs);
    block
}

/// The block that `receipts(seed)` completes.
fn mined(seed: u8) -> BlockV3 {
    ethereum(seed, Some(&receipts(seed)))
}

fn code(seed: u8, receipts: Option<Vec<ReceiptV4>>) -> StorageCollection {
    let block = ethereum(seed, receipts.as_deref());
    tests::read::committing(
        runtime::checking(&tests::read::exports(seed, 6), &[]),
        &[
            (shukuzo_core::block::ethereum::CURRENT_BLOCK, Some(block.encode())),
            (
                shukuzo_core::block::ethereum::CURRENT_RECEIPTS,
                receipts.map(|stored| stored.encode()),
            ),
        ],
    )
}

fn installed(node: &Native, seed: u8, receipts: Option<Vec<ReceiptV4>>) -> u32 {
    tests::read::import_storage(node, code(seed, receipts)).number
}

#[tokio::test]
async fn ordered_logs_keep_their_original_indices_across_blocks_and_filters() {
    let node = tests::native();
    let first = installed(&node, 11, Some(receipts(11)));
    let second = installed(&node, 12, Some(receipts(12)));
    let lower = format!("{first:#x}");
    let upper = format!("{second:#x}");
    let all =
        tests::result(&node.module, METHOD, json!([{"fromBlock":lower,"toBlock":upper}])).await;
    let all = all.as_array().unwrap();
    assert_eq!(all.len(), 8);
    for (position, row) in all.iter().enumerate() {
        assert_eq!(row["blockNumber"], if position < 4 { "0xb" } else { "0xc" });
        assert_eq!(row["transactionIndex"], format!("{:#x}", position % 4));
        assert_eq!(row["logIndex"], format!("{:#x}", position % 4));
        assert_eq!(row["transactionLogIndex"], "0x0");
        assert_eq!(row["removed"], false);
    }
    let topics = json!([null, [sp_core::H256::repeat_byte(1), sp_core::H256::repeat_byte(3)]]);
    let selected = tests::result(
        &node.module,
        METHOD,
        json!({"filter":{
            "fromBlock":lower, "toBlock":"pending", "topics":topics
        }}),
    )
    .await;
    assert_eq!(selected, json!([all[1], all[3], all[5], all[7]]));
    let selected = tests::result(
        &node.module,
        METHOD,
        json!([{
            "fromBlock":lower,"address":sp_core::H160::repeat_byte(12),
            "topics":[[sp_core::H256::repeat_byte(9),null],null,null]
        }]),
    )
    .await;
    assert_eq!(selected, json!([all[1], all[4]]));
    let empty =
        tests::result(&node.module, METHOD, json!([{"fromBlock":lower,"address":[]}])).await;
    assert_eq!(empty, json!([]));
    let future =
        tests::result(&node.module, METHOD, json!([{"fromBlock":format!("{:#x}",second + 1)}]))
            .await;
    assert_eq!(future, json!([]));

    let block = tests::block::raw::typed(1);
    let mut original = receipts(1);
    let ReceiptV4::Legacy(first) = &mut original[0] else { unreachable!() };
    let extra = first.logs[0].clone();
    first.logs.push(extra);
    let ReceiptV4::EIP2930(second) = &mut original[1] else { unreachable!() };
    second.logs.clear();
    let _ = tests::read::import_storage(
        &node,
        tests::read::committing(
            runtime::checking(&tests::read::exports(1, 6), &[]),
            &[
                (shukuzo_core::block::ethereum::CURRENT_BLOCK, Some(block.encode())),
                (shukuzo_core::block::ethereum::CURRENT_RECEIPTS, Some(original.encode())),
            ],
        ),
    );
    let values =
        tests::result(&node.module, METHOD, json!([{"fromBlock":"latest","toBlock":"latest"}]))
            .await;
    let values = values.as_array().unwrap();
    assert_eq!(values.len(), 4);
    for (value, (tx, first, local)) in
        values.iter().zip([(0, 0, 0), (0, 1, 1), (2, 2, 0), (3, 3, 0)])
    {
        assert_eq!(value["blockHash"], json!(block.header.hash()));
        assert_eq!(value["blockNumber"], json!(block.header.number));
        assert_eq!(value["transactionHash"], json!(block.transactions[tx].hash()));
        assert_eq!(value["transactionIndex"], json!(sp_core::U256::from(tx)));
        assert_eq!(value["logIndex"], json!(sp_core::U256::from(first)));
        assert_eq!(value["transactionLogIndex"], json!(sp_core::U256::from(local)));
        assert_eq!(value["removed"], false);
    }
}

#[tokio::test]
async fn a_missing_middle_receipt_fails_the_whole_log_range() {
    let node = tests::native();
    let first = installed(&node, 11, Some(receipts(11)));
    let _ = installed(&node, 12, None);
    let _ = installed(&node, 13, Some(receipts(13)));
    let reply =
        tests::response(&node.module, METHOD, json!([{"fromBlock":format!("{first:#x}")}])).await;
    assert!(reply.get("result").is_none());
    assert_eq!(reply["error"]["code"], -32603);
}

#[tokio::test]
async fn a_finalized_range_answers_as_the_walk_and_skips_blocks_before_ethereum() {
    let node = tests::native();
    let first = installed(&node, 11, Some(receipts(11)));
    let _ = installed(&node, 12, Some(receipts(12)));
    let finalized = tests::read::import_storage(&node, code(13, Some(receipts(13))));
    let middle = finalized.number;
    let _ = installed(&node, 14, Some(receipts(14)));
    let topic = sp_core::H256::repeat_byte(2);
    let ranges = [
        json!([{"fromBlock":first,"toBlock":middle}]),
        json!([{"fromBlock":first,"toBlock":middle,"topics":[null,topic]}]),
        json!([{"fromBlock":first,"toBlock":middle,"address":sp_core::H160::repeat_byte(12)}]),
        json!([{"fromBlock":first,"toBlock":middle,"address":[]}]),
        json!([{"blockHash":mined(12).header.hash()}]),
        json!([{"fromBlock":first}]),
    ];
    let mut walked = Vec::new();
    for range in &ranges {
        walked.push(tests::response(&node.module, METHOD, range.clone()).await);
    }
    node.client.finalize_block(finalized.hash(), None, true).unwrap();
    node.remote.sync_chain();
    for (range, walked) in ranges.into_iter().zip(&walked) {
        assert_eq!(&tests::response(&node.module, METHOD, range).await, walked);
    }
    let whole = json!([{"fromBlock":"earliest","toBlock":middle}]);
    assert_eq!(&tests::response(&node.module, METHOD, whole).await, &walked[0]);
}

#[tokio::test]
async fn log_filters_reject_contradictory_selectors_and_overlong_alternatives() {
    let node = tests::native();
    let too_many = vec![sp_core::H256::zero(); 1025];
    for filter in [
        json!({"blockHash":sp_core::H256::zero(),"fromBlock":"latest"}),
        json!({"blockHash":sp_core::H256::zero(),"toBlock":"0x0"}),
        json!({"topics":[too_many]}),
        json!({"address":vec![sp_core::H160::zero(); 1025]}),
        json!({"unknown":null}),
    ] {
        let reply = tests::response(&node.module, METHOD, json!([filter])).await;
        assert_eq!(reply["error"]["code"], -32602, "{reply}");
    }
}

#[tokio::test]
async fn polling_a_fork_retracts_only_delivered_logs_and_enacts_the_new_branch_in_order() {
    let mut node = tests::native();
    let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
    let filters = node.filters(&tasks);
    node.module.merge(filters).unwrap();
    let common = tests::read::import_storage(&node, code(11, Some(receipts(11))));
    let _ = installed(&node, 12, Some(receipts(12)));
    let _ = installed(&node, 13, Some(receipts(13)));
    let blocks = tests::result(&node.module, "eth_newBlockFilter", json!([])).await;
    let logs = tests::result(
        &node.module,
        "eth_newFilter",
        json!([{"topics":[null,sp_core::H256::zero()]}]),
    )
    .await;
    let old = mined(13).header.hash();
    assert_eq!(
        tests::result(&node.module, "eth_getFilterChanges", json!([blocks])).await,
        json!([old])
    );
    let initial = tests::result(&node.module, "eth_getFilterChanges", json!([logs])).await;
    assert_eq!(initial.as_array().unwrap().len(), 1);
    assert_eq!(initial[0]["blockHash"], json!(old));
    assert_eq!(initial[0]["removed"], false);
    let side =
        tests::read::import_storage_at(&node, &common, code(22, Some(receipts(22))), Vec::new());
    let _ = tests::read::import_storage_at(&node, &side, code(23, Some(receipts(23))), Vec::new());
    let hashes = [mined(22).header.hash(), mined(23).header.hash()];
    let changed = tests::result(&node.module, "eth_getFilterChanges", json!([logs])).await;
    let changed = changed.as_array().unwrap();
    assert_eq!(changed.len(), 3);
    let mut retracted = initial[0].clone();
    retracted["removed"] = json!(true);
    assert_eq!(changed[0], retracted);
    for (row, hash) in changed[1..].iter().zip(hashes) {
        assert_eq!(row["blockHash"], json!(hash));
        assert_eq!(row["removed"], false);
    }
    assert_eq!(
        tests::result(&node.module, "eth_getFilterChanges", json!([blocks])).await,
        json!(hashes)
    );
    assert_eq!(tests::result(&node.module, "eth_getFilterChanges", json!([logs])).await, json!([]));
    let current = tests::result(&node.module, "eth_getFilterLogs", json!([logs])).await;
    assert_eq!(current, json!([changed[2]]));
    assert_eq!(tests::result(&node.module, "eth_uninstallFilter", json!([logs])).await, true);
    let missing = tests::response(&node.module, "eth_getFilterChanges", json!([logs])).await;
    assert_eq!(missing["error"]["code"], -32603);
}

#[tokio::test]
async fn an_import_sends_the_committed_ethereum_header_and_matching_logs_to_open_subscriptions() {
    let mut node = tests::native();
    let parent = tests::read::import_storage(&node, code(11, Some(receipts(11))));
    assert_eq!(node.client.info().best_hash, parent.hash());
    let _tasks = subscriptions(&mut node);
    let mut heads = node.module.subscribe("eth_subscribe", ["newHeads"], 2).await.unwrap();
    let mut logs = node
        .module
        .subscribe(
            "eth_subscribe",
            [json!("logs"), json!({"topics":[null,sp_core::H256::repeat_byte(2)]})],
            2,
        )
        .await
        .unwrap();
    let state = node.store.state_at(parent.hash(), TrieCacheContext::Untrusted).unwrap();
    let main_storage_changes = code(12, Some(receipts(12)));
    let (root, transaction) = state.storage_root(
        main_storage_changes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
        StateVersion::V1,
    );
    drop(state);
    let header = history::child(&parent, root);
    let hash = header.hash();
    let mut block = BlockImportParams::new(BlockOrigin::NetworkBroadcast, header);
    block.body = Some(Vec::new());
    block.fork_choice = Some(ForkChoiceStrategy::LongestChain);
    block.state_action =
        StateAction::ApplyChanges(StorageChanges::Changes(sp_state_machine::StorageChanges {
            main_storage_changes,
            transaction,
            transaction_storage_root: root,
            ..Default::default()
        }));
    assert_eq!(node.client.import_block(block).await.unwrap(), ImportResult::imported(true));
    assert_eq!(node.client.info().best_hash, hash);
    let head = next_json("the imported Ethereum head", &mut heads).await;
    let log = next_json("the matching Ethereum log", &mut logs).await;
    assert_eq!(head["number"], "0xc");
    let header = mined(12).header;
    let ethereum = crate::rpc::eth::block::ethereum_hash(&node.calls(), &hash).unwrap();
    assert_eq!(ethereum, header.hash());
    assert_eq!(head["hash"], json!(ethereum));
    assert_eq!(head["timestamp"], json!(sp_core::U256::from(header.timestamp / 1000)));
    assert_eq!(head["size"], json!(sp_core::U256::from(rlp::encode(&header).len())));
    let expected = tests::result(
        &node.module,
        METHOD,
        json!([{"topics":[null,sp_core::H256::repeat_byte(2)]}]),
    )
    .await;
    assert_eq!(expected, json!([log]));
    assert_eq!(log["transactionIndex"], "0x2");
    assert_eq!(log["removed"], false);

    // A direct store commit must wake the same subscriber without an SDK import.
    let _ = installed(&node, 13, Some(receipts(13)));
    let head = next_json("the committed Ethereum head", &mut heads).await;
    assert_eq!(head["number"], "0xd");
    assert_eq!(head["hash"], json!(mined(13).header.hash()));
}

fn subscriptions(node: &mut Native) -> sc_service::TaskManager {
    subscriptions_with(node, crate::rpc::tests::clock)
}

fn subscriptions_with(
    node: &mut Native,
    clock: fn() -> std::time::Instant,
) -> sc_service::TaskManager {
    let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
    let mut subscriptions = crate::rpc::eth::subscriptions::module(
        node.calls(),
        Arc::clone(&node.remote.pool),
        Arc::clone(&node.remote.system),
        crate::rpc::eth::filters::Owner {
            maximum: 4,
            budget: crate::rpc::server::tests::input().unwrap(),
        },
        clock,
    )
    .unwrap();
    crate::rpc::server::outlet::tests::serve(&mut subscriptions, "eth_subscribe");
    node.module.merge(subscriptions).unwrap();
    tasks
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_syncing_subscription_admits_the_status_request_and_samples_the_best_block() {
    let mut node = tests::native();
    let height = installed(&node, 11, Some(receipts(11)));
    let _tasks = subscriptions(&mut node);
    let held = node.pool.calls().try_acquire().unwrap();
    let mut subscription = node.module.subscribe("eth_subscribe", ["syncing"], 2).await.unwrap();
    let idle = next_json("initial syncing=false", &mut subscription).await;
    assert_eq!(idle, false);
    node.remote.publish_sync(true, false, 0);
    let _ = tokio::time::timeout(Duration::from_millis(50), async {
        drop(node.system_requests.as_mut().unwrap().next().await)
    })
    .await
    .unwrap_err();
    drop(held);

    let Some(sc_rpc::system::Request::SyncState(send)) = shukuzo_test_utils::wait::completed(
        "sync state request",
        node.system_requests.as_mut().unwrap().next(),
    )
    .await
    else {
        panic!("the admitted subscription queries sync status");
    };
    send.send(SyncState { starting_block: height, current_block: height, highest_block: 42 })
        .unwrap();
    let progress = next_json("sync progress", &mut subscription).await;
    assert_eq!(
        progress,
        json!({
            "startingBlock": height, "currentBlock": height, "highestBlock": 42
        })
    );
    assert_eq!(node.pool.calls().available_permits(), 1);
}

#[tokio::test]
async fn non_log_subscriptions_ignore_log_selector_conflicts() {
    let mut node = tests::native();
    let _tasks = subscriptions(&mut node);
    let filter = json!({"blockHash": sp_core::H256::zero(), "fromBlock": "latest"});
    for kind in ["newHeads", "syncing", "newPendingTransactions"] {
        let accepted =
            node.module.subscribe("eth_subscribe", [json!(kind), filter.clone()], 2).await;
        assert!(accepted.is_ok(), "{kind}: {:?}", accepted.err());
    }
    let refused = node.module.subscribe("eth_subscribe", [json!("logs"), filter], 2).await;
    let Err(MethodsError::JsonRpc(error)) = refused else {
        panic!("logs accepted contradictory selectors");
    };
    assert_eq!(
        serde_json::to_value(error).unwrap(),
        json!({
            "code": -32602,
            "message": "Invalid params",
            "data": "blockHash cannot be combined with fromBlock or toBlock"
        })
    );
}

/// Opened by the test that reads the gated clock once its log query waits on it.
static GATE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
static ENTERED: tokio::sync::Notify = tokio::sync::Notify::const_new();

/// The test clock, read once the gate opens.
fn gated() -> std::time::Instant {
    ENTERED.notify_one();
    drop(GATE.blocking_lock());
    crate::rpc::tests::clock()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_waiting_log_query_leaves_its_serving_thread_to_other_connections() {
    let node = tests::native();
    let number = installed(&node, 11, Some(receipts(11)));
    let pool = Arc::new(crate::rpc::concurrency::Pool::new(2, None));
    let mut module = RpcModule::new(());
    let _ = module.register_method("ping", |_, _, _| true).unwrap();
    let runtime = tokio::runtime::Handle::current();
    let configuration = crate::rpc::server::tests::configuration();
    let (server, _methods) = crate::rpc::tests::start_test_server(
        crate::rpc::server::bind(&configuration, core::num::NonZero::<usize>::MIN).unwrap(),
        &runtime,
        module,
        vec![crate::rpc::eth::logs::entry(node.calls(), gated)],
        Arc::clone(&pool),
    );
    let address = server.listen_addrs()[0];
    let post = |method: &str, params: Value| {
        let request = json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}).to_string();
        async move {
            let host = address.to_string();
            let body = bytes::Bytes::from(request);
            crate::rpc::server::tests::http(address, http::Method::POST, "/", &host, body).await
        }
    };
    let gate = GATE.lock().await;
    let block = format!("{number:#x}");
    let logs = tokio::spawn(post(METHOD, json!([{"fromBlock":block,"toBlock":block}])));
    tokio::time::timeout(tests::ANSWER, ENTERED.notified()).await.unwrap();
    assert_eq!(pool.calls().available_permits(), 1);
    let ping = tokio::time::timeout(tests::ANSWER, post("ping", json!([]))).await.unwrap();
    let ping: Value = serde_json::from_slice(ping.body()).unwrap();
    assert_eq!(ping["result"], true, "{ping}");
    assert!(!logs.is_finished());
    drop(gate);
    let logs = tokio::time::timeout(tests::ANSWER, logs).await.unwrap().unwrap();
    let logs: Value = serde_json::from_slice(logs.body()).unwrap();
    assert_eq!(logs["result"].as_array().map(Vec::len), Some(4), "{logs}");
}

/// Serves the Ethereum and SDK chain/state subscriptions on a connection with three call slots.
fn subscription_server(
    node: &Native,
    permits: usize,
) -> (crate::rpc::server::Server, Arc<jsonrpsee::Methods>) {
    let runtime = tokio::runtime::Handle::current();
    let mut config = crate::rpc::server::tests::configuration();
    config.max_subs_per_conn = 7;
    config.message_buffer_capacity = 3;
    node.pool.calls().add_permits(permits - 1);
    crate::rpc::tests::start_test_server(
        crate::rpc::server::bind(&config, core::num::NonZero::<usize>::MIN).unwrap(),
        &runtime,
        node.module.clone(),
        Vec::new(),
        Arc::clone(&node.pool),
    )
}

async fn socket(
    server: &crate::rpc::server::Server,
) -> (impl TransportSenderT, impl TransportReceiverT) {
    jsonrpsee::client_transport::ws::WsTransportClientBuilder::default()
        .build(format!("ws://{}", server.listen_addrs()[0]).parse().unwrap())
        .await
        .unwrap()
}

async fn item(receiver: &mut impl TransportReceiverT) -> Value {
    loop {
        match tokio::time::timeout(shukuzo_test_utils::wait::ANSWER, receiver.receive())
            .await
            .expect("the subscription sends a frame before the socket deadline")
            .unwrap()
        {
            ReceivedMessage::Text(text) => return serde_json::from_str(&text).unwrap(),
            ReceivedMessage::Pong => {}
            message => panic!("unexpected WebSocket message: {message:?}"),
        }
    }
}

async fn subscribe(
    socket: &mut (impl TransportSenderT, impl TransportReceiverT),
    id: u32,
    method: &str,
    params: Value,
) -> Value {
    socket
        .0
        .send(json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}).to_string())
        .await
        .unwrap();
    let answer = item(&mut socket.1).await;
    assert_eq!(answer["id"], id, "{answer}");
    assert!(answer["result"].is_string(), "{method}: {answer}");
    let digits = answer["result"].as_str().unwrap().strip_prefix("0x").unwrap();
    assert_eq!(digits.len(), 32, "{method}: {answer}");
    assert!(digits.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)));
    answer["result"].clone()
}

#[tokio::test]
async fn a_drained_subscription_reply_releases_the_request_answer_account() {
    let mut node = tests::native();
    let _tasks = subscriptions(&mut node);
    let mut connections = observe_connections(&mut node);
    let (server, _methods) = subscription_server(&node, 1);
    let mut ws = socket(&server).await;
    let answers = connections.recv().await.unwrap().answers;
    // reason: the session releases its upgrade's input credit before it writes a pong.
    ws.0.send_ping().await.unwrap();
    assert!(matches!(ws.1.receive().await.unwrap(), ReceivedMessage::Pong));
    let before = answers.remaining();
    let id = subscribe(&mut ws, 1, "eth_subscribe", json!(["newHeads"])).await;
    shukuzo_test_utils::wait::completed("the idle subscription releases its answer", async {
        while answers.remaining() != before - crate::rpc::server::call::SUBSCRIPTION_BYTES {
            tokio::task::yield_now().await;
        }
    })
    .await;
    ws.0.send(json!({"jsonrpc":"2.0","id":2,"method":"eth_unsubscribe","params":[id]}).to_string())
        .await
        .unwrap();
    assert_eq!(item(&mut ws.1).await["result"], true);
}

#[tokio::test(start_paused = true)]
async fn an_in_process_subscription_waits_while_the_serving_pool_is_busy() {
    let mut node = tests::native();
    let (_, mut heads) = node.remote.client.subscribe_best_heads();
    let first = installed(&node, 11, Some(receipts(11)));
    while heads.recv().await.unwrap().0 != first {}
    drop(heads);
    let _tasks = subscriptions(&mut node);
    let rpc = sc_service::RpcHandlers::new(Arc::new(node.module.clone()), Vec::new());
    let (answer, mut events) = rpc
        .rpc_query(r#"{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["newHeads"]}"#)
        .await
        .unwrap();
    let answer: Value = serde_json::from_str(&answer).unwrap();
    assert!(answer.get("result").is_some(), "{answer}");

    let held = node.pool.calls().try_acquire().unwrap();
    let _ = installed(&node, 12, Some(receipts(12)));
    let _ =
        tokio::time::timeout(2 * crate::rpc::concurrency::TARGET, events.recv()).await.unwrap_err();
    tokio::time::resume();
    drop(held);
    let event = shukuzo_test_utils::wait::completed("the in-process head arrives", events.recv())
        .await
        .unwrap();
    let event: Value = serde_json::from_str(&event).unwrap();
    assert_eq!(event["params"]["subscription"], answer["result"]);
    assert_eq!(event["params"]["result"]["hash"], json!(mined(12).header.hash()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subscribed_head_waits_for_its_own_connection_slots_only() {
    let mut node = tests::native();
    let _ = installed(&node, 11, Some(receipts(11)));
    let _tasks = subscriptions(&mut node);
    let mut connections = observe_connections(&mut node);
    let release = Arc::new(Semaphore::new(0));
    let _ = node
        .module
        .register_async_method("hold", {
            let release = Arc::clone(&release);
            move |_, _, _| {
                let release = Arc::clone(&release);
                async move { release.acquire().await.is_ok() }
            }
        })
        .unwrap();
    let (server, _methods) = subscription_server(&node, 4);
    let mut sub = socket(&server).await;
    let connection = connections.recv().await.unwrap().connection;
    let id = subscribe(&mut sub, 1, "eth_subscribe", json!(["newHeads"])).await;
    let mut other = socket(&server).await;
    for id in [2, 3, 4] {
        sub.0.send(json!({"jsonrpc":"2.0","id":id,"method":"hold"}).to_string()).await.unwrap();
    }
    wait_slots(&connection, 0).await;
    let _ = installed(&node, 12, Some(receipts(12)));

    other
        .0
        .send(
            json!({
                "jsonrpc":"2.0", "id":1, "method":"eth_getBlockTransactionCountByNumber", "params":["latest"]
            })
            .to_string(),
        )
        .await
        .unwrap();
    let answer = item(&mut other.1).await;
    assert_eq!(answer["id"], 1, "{answer}");
    assert_eq!(answer["result"], "0x4", "{answer}");
    assert_eq!(connection.calls().available_permits(), 0);
    release.add_permits(3);
    let mut events = Vec::new();
    for _ in 0..4 {
        let frame = item(&mut sub.1).await;
        if frame["method"] == "eth_subscription" {
            events.push(frame);
        } else {
            assert_eq!(frame["result"], true, "{frame}");
        }
    }
    let [event] = events.as_slice() else { panic!("one head event: {events:?}") };
    assert_eq!(event["params"]["subscription"], id, "{event}");
    assert_eq!(event["params"]["result"]["hash"], json!(mined(12).header.hash()));
}

static READINGS: core::sync::atomic::AtomicU32 = core::sync::atomic::AtomicU32::new(0);

/// The paused test clock, advanced by one second of work at each reading.
fn working() -> std::time::Instant {
    let readings = READINGS.fetch_add(1, Ordering::Relaxed);
    crate::rpc::tests::clock() + Duration::from_secs(1) * readings
}

#[tokio::test(start_paused = true)]
async fn one_log_update_counts_work_across_its_blocks_but_excludes_admission() {
    let mut node = tests::native();
    let common = tests::read::import_storage(&node, code(11, Some(receipts(11))));
    let old = tests::read::import_storage(&node, code(12, Some(receipts(12))));
    let side =
        tests::read::import_storage_at(&node, &common, code(22, Some(receipts(22))), Vec::new());
    let mut operation = node.store.begin_operation().unwrap();
    operation.mark_head(old.hash()).unwrap();
    node.store.commit_operation(operation).unwrap();

    let _tasks = subscriptions_with(&mut node, working);
    let rpc = sc_service::RpcHandlers::new(Arc::new(node.module.clone()), Vec::new());
    let (answer, mut events) = rpc
        .rpc_query(r#"{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["logs"]}"#)
        .await
        .unwrap();
    let answer: Value = serde_json::from_str(&answer).unwrap();
    assert!(answer.get("result").is_some(), "{answer}");

    let held = node.pool.calls().try_acquire().unwrap();
    let _ = tests::read::import_storage_at(&node, &side, code(23, Some(receipts(23))), Vec::new());
    let wait = crate::rpc::eth::logs::TIMEOUT + Duration::from_secs(1);
    let _ = tokio::time::timeout(wait, events.recv()).await.unwrap_err();
    drop(held);

    // Each enacted block reads four logs, each reading the clock once more: one block's work
    // stays within the deadline and the second block's crosses it.
    tokio::time::resume();
    let frame = shukuzo_test_utils::wait::completed("the cumulative log deadline", events.recv())
        .await
        .unwrap();
    let frame: Value = serde_json::from_str(&frame).unwrap();
    assert_eq!(frame["params"]["subscription"], answer["result"]);
    assert_eq!(frame["params"]["error"], "query timeout of 10 seconds exceeded");
}

fn observe_connections(node: &mut Native) -> tokio::sync::mpsc::Receiver<SubscriptionAccounting> {
    let (connections, receiver) = tokio::sync::mpsc::channel(2);
    let _ = node.module.extensions_mut().insert(SubscriptionProbe { connections });
    receiver
}

async fn wait_slots(connection: &Connection, free: usize) {
    shukuzo_test_utils::wait::completed(
        "the connection reaches its expected free call slots",
        async {
            while connection.calls().available_permits() != free {
                tokio::task::yield_now().await;
            }
        },
    )
    .await;
}

#[tokio::test]
async fn closing_a_socket_releases_an_accepted_subscription_waiting_to_read() {
    for accepted in [false, true] {
        let mut node = tests::native();
        if accepted {
            let _ = installed(&node, 11, Some(receipts(11)));
        }
        let _tasks = subscriptions(&mut node);
        let mut connections = observe_connections(&mut node);
        let (server, _methods) = subscription_server(&node, 1);
        let mut ws = socket(&server).await;
        let SubscriptionAccounting { connection, bounded, answers: _ } =
            connections.recv().await.unwrap();
        let free_subscriptions = || {
            let permits: Vec<_> = (0..bounded.max()).map_while(|_| bounded.acquire()).collect();
            permits.len()
        };
        if accepted {
            let _ = subscribe(&mut ws, 1, "eth_subscribe", json!(["newHeads"])).await;
            wait_slots(&connection, 3).await;
        }
        let held = connection.pool().calls().try_acquire().unwrap();
        if accepted {
            let _ = installed(&node, 12, Some(receipts(12)));
        } else {
            ws.0.send(
                r#"{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["newHeads"]}"#
                    .to_owned(),
            )
            .await
            .unwrap();
        }
        wait_slots(&connection, 2).await;
        assert_eq!(free_subscriptions(), 6);
        drop(ws);
        wait_slots(&connection, 3).await;
        shukuzo_test_utils::wait::completed(
            "the closed socket releases the subscription unit",
            async {
                while free_subscriptions() != 7 {
                    tokio::task::yield_now().await;
                }
            },
        )
        .await;
        assert_eq!(connection.pool().calls().available_permits(), 0);
        drop(held);
        assert_eq!(connection.pool().calls().available_permits(), 1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn more_subscriptions_than_call_slots_receive_each_ethereum_head() {
    for count in [3_u32, 4] {
        let mut node = tests::native();
        let _ = installed(&node, 11, Some(receipts(11)));
        let _tasks = subscriptions(&mut node);
        let (server, _methods) = subscription_server(&node, count as usize);
        let mut ws = socket(&server).await;
        let mut subscriptions = Vec::new();
        for id in 1..=count {
            subscriptions.push(subscribe(&mut ws, id, "eth_subscribe", json!(["newHeads"])).await);
        }
        for seed in [12, 13] {
            let _ = installed(&node, seed, Some(receipts(seed)));
            let mut pending = subscriptions.clone();
            for _ in 0..count {
                let update = item(&mut ws.1).await;
                assert_eq!(update["method"], "eth_subscription");
                let event = &update["params"];
                let subscriber =
                    pending.iter().position(|id| *id == event["subscription"]).unwrap();
                let _ = pending.remove(subscriber);
                assert_eq!(event["result"]["number"], format!("{seed:#x}"), "{update}");
                assert_eq!(event["result"]["hash"], json!(mined(seed).header.hash()), "{update}");
            }
            assert_eq!(pending.len(), 0);
        }
        let stopped = server.handle().clone();
        drop((ws, server));
        shukuzo_test_utils::wait::completed("the RPC server stops", stopped.stopped()).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_subscriptions_send_their_current_items_with_two_ethereum_subscriptions_idle() {
    let mut node = tests::native();
    let best = tests::read::import_storage(&node, code(11, Some(receipts(11))));
    let finalized = node.client.header(node.client.info().finalized_hash).unwrap().unwrap();
    let version = node.client.runtime_version_at(best.hash()).unwrap();
    let tasks = subscriptions(&mut node);
    let spawner: sc_rpc::SubscriptionTaskExecutor = Arc::new(tasks.spawn_handle());
    let chain = sc_rpc::chain::new_full(Arc::clone(&node.client), Arc::clone(&spawner)).into_rpc();
    let state = sc_rpc::state::new_full(Arc::clone(&node.client), spawner).0.into_rpc();
    node.module.merge(chain).unwrap();
    node.module.merge(state).unwrap();
    let (server, _methods) = subscription_server(&node, 2);
    let mut ws = socket(&server).await;
    let _ = subscribe(&mut ws, 1, "eth_subscribe", json!(["newHeads"])).await;
    let _ = subscribe(&mut ws, 2, "eth_subscribe", json!(["logs", {}])).await;
    for (id, method, params, notification, expected) in [
        (3, "chain_subscribeNewHeads", json!([]), "chain_newHead", json!(best)),
        (4, "chain_subscribeAllHeads", json!([]), "chain_allHead", json!(best)),
        (5, "chain_subscribeFinalizedHeads", json!([]), "chain_finalizedHead", json!(finalized)),
        (6, "state_subscribeRuntimeVersion", json!([]), "state_runtimeVersion", json!(version)),
        (
            7,
            "state_subscribeStorage",
            json!([["0x00"]]),
            "state_storage",
            json!({"block":best.hash(),"changes":[["0x00",null]]}),
        ),
    ] {
        let subscription = subscribe(&mut ws, id, method, params).await;
        assert_eq!(
            item(&mut ws.1).await,
            json!({"jsonrpc":"2.0","method":notification,
                "params":{"subscription":subscription,"result":expected}}),
        );
    }
    let stopped = server.handle().clone();
    drop((ws, server));
    shukuzo_test_utils::wait::completed("the RPC server stops", stopped.stopped()).await;
}

#[tokio::test]
async fn subscription_with_block_hash_delivers_only_matching_block() {
    let mut node = tests::native();
    let _ = installed(&node, 11, Some(receipts(11)));
    let _tasks = subscriptions(&mut node);
    let target = mined(13).header.hash();
    let mut matching = node
        .module
        .subscribe("eth_subscribe", [json!("logs"), json!({"blockHash": target})], 4)
        .await
        .unwrap();
    let mut all_logs =
        node.module.subscribe("eth_subscribe", [json!("logs"), json!({})], 8).await.unwrap();

    // Block 12 does not match `target`, so `matching` must suppress its logs while `all_logs` receives them.
    let _ = installed(&node, 12, Some(receipts(12)));
    let other_log = next_json("block 12 log on unfiltered feed", &mut all_logs).await;
    assert_eq!(other_log["blockNumber"], "0xc");

    // Block 13 matches `target`, so `matching` must deliver its logs first (proving block 12 was skipped).
    let _ = installed(&node, 13, Some(receipts(13)));
    let matched_log = next_json("block 13 log on blockHash feed", &mut matching).await;
    assert_eq!(matched_log["blockNumber"], "0xd");
    assert_eq!(matched_log["blockHash"], json!(target));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reorg_emits_removed_true_logs_and_canonical_replacement_to_multiple_subscribers() {
    let mut node = tests::native();
    let common = tests::read::import_storage(&node, code(11, Some(receipts(11))));
    let _tasks = subscriptions(&mut node);

    let mut subs = Vec::new();
    for _ in 0..8 {
        subs.push(
            node.module.subscribe("eth_subscribe", [json!("logs"), json!({})], 32).await.unwrap(),
        );
    }

    let _fork_a = tests::read::import_storage(&node, code(12, Some(receipts(12))));
    let fork_a_hash = json!(mined(12).header.hash());
    for sub in &mut subs {
        for _ in 0..4 {
            let log = next_json("fork A log", sub).await;
            assert_eq!(log["blockHash"], fork_a_hash);
            assert_eq!(log["removed"], false);
        }
    }

    let latest = json!({"fromBlock": "latest"});
    let mut late =
        node.module.subscribe("eth_subscribe", [json!("logs"), latest], 32).await.unwrap();

    let side =
        tests::read::import_storage_at(&node, &common, code(22, Some(receipts(22))), Vec::new());
    let _ = tests::read::import_storage_at(&node, &side, code(23, Some(receipts(23))), Vec::new());

    let b1_hash = json!(mined(22).header.hash());
    let b2_hash = json!(mined(23).header.hash());
    for sub in &mut subs {
        for _ in 0..4 {
            let log = next_json("retracted fork A log", sub).await;
            assert_eq!(log["blockHash"], fork_a_hash);
            assert_eq!(log["removed"], true);
        }
    }
    // The branch replaces the head the last subscription opened at, whose logs it was never sent.
    for sub in subs.iter_mut().chain([&mut late]) {
        for expected_hash in [&b1_hash, &b2_hash] {
            for _ in 0..4 {
                let log = next_json("enacted branch B log", sub).await;
                assert_eq!(log["blockHash"], *expected_hash);
                assert_eq!(log["removed"], false);
            }
        }
    }
    let _ =
        tokio::time::timeout(Duration::from_millis(30), subs[0].next::<Value>()).await.unwrap_err();
}

#[tokio::test]
async fn pool_exempt_reads_wait_for_serving_pool_permits() {
    let mut node = tests::native();
    let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
    let filters = node.filters(&tasks);
    crate::rpc::replace(&mut node.module, filters).unwrap();
    let _ = tests::read::import_storage(&node, tests::block::code(10, None));

    // `eth_getBlockReceipts` on a block with no Ethereum block runs only `RuntimeCalls::read`.
    let held = node.pool.calls().try_acquire().unwrap();
    let mut receipts_call =
        Box::pin(tests::result(&node.module, "eth_getBlockReceipts", json!(["latest"])));
    let _ = tokio::time::timeout(Duration::from_millis(50), &mut receipts_call).await.unwrap_err();
    drop(held);
    assert_eq!(receipts_call.await, Value::Null);
    assert_eq!(node.pool.calls().available_permits(), 1);

    // `eth_getFilterChanges` on a log filter runs both `RuntimeCalls::read` and `concurrency::read`.
    let _ = installed(&node, 11, Some(receipts(11)));
    let id = tests::result(&node.module, "eth_newFilter", json!([{}])).await;
    let held = node.pool.calls().try_acquire().unwrap();
    let mut filter_call =
        Box::pin(tests::result(&node.module, "eth_getFilterChanges", json!([id])));
    let _ = tokio::time::timeout(Duration::from_millis(50), &mut filter_call).await.unwrap_err();
    drop(held);
    assert_eq!(filter_call.await.as_array().unwrap().len(), 4);
    assert_eq!(node.pool.calls().available_permits(), 1);
}

#[tokio::test]
async fn log_subscription_with_symbolic_from_block_keeps_burst_blocks() {
    let mut node = tests::native();
    let _ = installed(&node, 11, Some(receipts(11)));
    let _tasks = subscriptions(&mut node);
    let mut sub = node
        .module
        .subscribe("eth_subscribe", [json!("logs"), json!({"fromBlock": "latest"})], 16)
        .await
        .unwrap();

    // Hold the serving permit while importing blocks 12 and 13 so best_number is already 13
    // before the subscriber processes block 12.
    let held = node.pool.calls().try_acquire().unwrap();
    let _ = installed(&node, 12, Some(receipts(12)));
    let _ = installed(&node, 13, Some(receipts(13)));
    drop(held);

    for (expected_number, expected_hash) in
        [("0xc", mined(12).header.hash()), ("0xd", mined(13).header.hash())]
    {
        for _ in 0..4 {
            let log = next_json("burst block log", &mut sub).await;
            assert_eq!(log["blockNumber"], expected_number);
            assert_eq!(log["blockHash"], json!(expected_hash));
            assert_eq!(log["removed"], false);
        }
    }
}

async fn next_json(label: &str, sub: &mut jsonrpsee::Subscription) -> Value {
    shukuzo_test_utils::wait::completed(label, sub.next::<Value>()).await.unwrap().unwrap().0
}

#[derive(Default)]
struct MockEthChain {
    headers: BTreeMap<sp_core::H256, Header>,
    storage: BTreeMap<(sp_core::H256, Vec<u8>), Vec<u8>>,
    sync_state: Option<SyncState<u32>>,
}

#[derive(Default)]
struct EthCounters {
    header: AtomicUsize,
    state_get: AtomicUsize,
    receipt_reads: AtomicUsize,
    sync_state: AtomicUsize,
}

struct CountingEthTransport {
    state: Arc<Mutex<MockEthChain>>,
    counters: Arc<EthCounters>,
}

impl BoundaryTransport for CountingEthTransport {
    fn exchange(&self, encoded_request: &[u8], _lane: CallLane) -> Result<Vec<u8>, BoundaryError> {
        let request = Request::decode(&mut &encoded_request[..])
            .map_err(|_error| BoundaryError::Frame(FrameError::Malformed))?;
        let state = self.state.lock();
        match request {
            Request::Header(op) => {
                let _ = self.counters.header.fetch_add(1, Ordering::Relaxed);
                Ok(remote::tests::unfinalized(state.headers.get(&op.block).cloned()))
            }
            Request::StateGet(op) => {
                let _ = self.counters.state_get.fetch_add(1, Ordering::Relaxed);
                if op.key == shukuzo_core::block::ethereum::CURRENT_RECEIPTS {
                    let _ = self.counters.receipt_reads.fetch_add(1, Ordering::Relaxed);
                }
                let value = state.storage.get(&(op.block, op.key)).cloned();
                Ok(remote::tests::unfinalized(value))
            }
            Request::ServiceCall(op) if op.method == "system_syncState" => {
                let _ = self.counters.sync_state.fetch_add(1, Ordering::Relaxed);
                let reply = state.sync_state.as_ref().expect("sync_state seeded");
                let raw = serde_json::to_string(reply).unwrap();
                Ok(ServiceCallReply::Result(raw).encode())
            }
            _ => Err(BoundaryError::Unsupported),
        }
    }

    fn exchange_with_fd(
        &self,
        _encoded_request: &[u8],
        _lane: CallLane,
    ) -> Result<(Vec<u8>, OwnedFd), BoundaryError> {
        Err(BoundaryError::Unsupported)
    }

    fn notify_fatal(&self, _error: &BoundaryError) {}
}

struct EthHarness {
    client: Arc<RemoteClient>,
    system: Arc<RemoteSystem>,
    serving: Arc<crate::rpc::concurrency::Pool>,
    rpc: RpcModule<()>,
    state: Arc<Mutex<MockEthChain>>,
    counters: Arc<EthCounters>,
    genesis: Header,
    writer: SharedPageWriter,
}

impl EthHarness {
    fn import_block(&self, seed: u8) -> sp_core::H256 {
        let header = history::child(&self.genesis, sp_core::H256::repeat_byte(seed));
        let hash = header.hash();
        let eth_block = mined(seed);
        let eth_hash = eth_block.header.hash();
        let block_receipts = receipts(seed);
        {
            let mut guard = self.state.lock();
            let _ = guard.headers.insert(hash, header.clone());
            let _ = guard.storage.insert(
                (hash, Vec::from(shukuzo_core::block::ethereum::CURRENT_BLOCK)),
                eth_block.encode(),
            );
            let _ = guard.storage.insert(
                (hash, Vec::from(shukuzo_core::block::ethereum::CURRENT_RECEIPTS)),
                block_receipts.encode(),
            );
        }
        self.writer.publish_store_state(&StoreStateUpdate {
            best_hash: hash.0,
            best_number: header.number,
            finalized_hash: self.genesis.hash().0,
            finalized_number: 0,
            number_leaves: 1,
            block_gap: None,
            has_finalized_state: true,
            first_kept_state: Some(0),
        });
        self.client
            .notify_block_import(
                header,
                BlockOrigin::NetworkBroadcast,
                HeadRole::NewBest,
                None,
                ImportSync::Live,
                None,
            )
            .unwrap();
        eth_hash
    }
}

fn eth_harness() -> EthHarness {
    let genesis = Header {
        parent_hash: sp_core::H256::zero(),
        number: 0,
        state_root: sp_core::H256::repeat_byte(1),
        extrinsics_root: sp_core::H256::repeat_byte(2),
        digest: Digest::default(),
    };
    let genesis_hash = genesis.hash();
    let state = Arc::new(Mutex::new(MockEthChain::default()));
    let _ = state.lock().headers.insert(genesis_hash, genesis.clone());
    let counters = Arc::new(EthCounters::default());
    let transport = Arc::new(CountingEthTransport {
        state: Arc::clone(&state),
        counters: Arc::clone(&counters),
    });
    let initial = Snapshot::initial(&genesis_hash.0, 0);
    let writer = SharedPageWriter::try_new(&initial).unwrap();
    let reader = Arc::new(writer.reader().unwrap());
    let boundary = BoundaryClient::new(transport);
    let backend = Arc::new(RemoteBackend::new(boundary.clone(), Arc::clone(&reader)));
    let executor = RemoteCallExecutor::try_new(
        Arc::clone(&backend),
        Arc::new(|_, _| panic!("unexpected form load")),
    )
    .unwrap();
    let client = Arc::new(RemoteClient::new(backend, executor, Arc::clone(&reader)));
    let pool =
        Arc::new(RemotePool::new(&remote::tests::memory(), boundary.clone(), Arc::clone(&reader)));
    let system = Arc::new(RemoteSystem::new(boundary, reader));
    let serving = Arc::new(crate::rpc::concurrency::Pool::new(8, None));
    let memo = Arc::new(memo::Memo::new(
        1 << 20,
        Arc::clone(&serving),
        Arc::new(Semaphore::new(4)),
        shukuzo_store::SeedableRandomState::fixed(),
    ));
    let calls =
        RuntimeCalls { client: Arc::clone(&client), memo, chain_spec_id: Arc::from("test") };
    let mut rpc = crate::rpc::eth::subscriptions::module(
        calls,
        pool,
        Arc::clone(&system),
        crate::rpc::eth::filters::Owner {
            maximum: 512,
            budget: crate::rpc::server::tests::input().unwrap(),
        },
        crate::rpc::tests::clock,
    )
    .unwrap();
    crate::rpc::server::outlet::tests::serve(&mut rpc, "eth_subscribe");
    let _ = rpc.extensions_mut().insert(ResponseLimit::new(10 << 20, 0));
    EthHarness { client, system, serving, rpc, state, counters, genesis, writer }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn narrow_bloom_and_mismatched_block_hash_skip_receipt_reads() {
    let harness = eth_harness();
    let mut wrong_addr = harness
        .rpc
        .subscribe(
            "eth_subscribe",
            [json!("logs"), json!({"address": sp_core::H160::repeat_byte(0xFE)})],
            4,
        )
        .await
        .unwrap();
    let mut wrong_hash = harness
        .rpc
        .subscribe(
            "eth_subscribe",
            [json!("logs"), json!({"blockHash": sp_core::H256::repeat_byte(0xEE)})],
            4,
        )
        .await
        .unwrap();

    let _ = harness.import_block(12);

    let _ = tokio::time::timeout(Duration::from_millis(80), wrong_addr.next::<Value>())
        .await
        .unwrap_err();
    let _ = tokio::time::timeout(Duration::from_millis(20), wrong_hash.next::<Value>())
        .await
        .unwrap_err();
    assert_eq!(
        harness.counters.receipt_reads.load(Ordering::Relaxed),
        0,
        "mismatched bloom and blockHash filters must skip CURRENT_RECEIPTS reads completely"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stalled_or_small_limit_subscriber_never_blocks_or_closes_siblings() {
    let harness = eth_harness();

    // Part 1: Tiny-limit subscriber fails on its own ResponseLimit without affecting healthy sibling.
    let mut tiny_rpc = harness.rpc.clone();
    let _ = tiny_rpc.extensions_mut().insert(ResponseLimit::new(64, 0));
    let mut tiny_head = tiny_rpc.subscribe("eth_subscribe", ["newHeads"], 4).await.unwrap();
    let mut tiny_logs =
        tiny_rpc.subscribe("eth_subscribe", [json!("logs"), json!({})], 4).await.unwrap();

    // Part 2: Stalled connection with 0 free call slots cannot block a healthy sibling.
    let stalled_conn = Connection::new(Arc::clone(&harness.serving), 1);
    let held_slot = stalled_conn.slot().await;
    let mut stalled_rpc = harness.rpc.clone();
    let _ = stalled_rpc.extensions_mut().insert(stalled_conn);
    let mut stalled_head = stalled_rpc.subscribe("eth_subscribe", ["newHeads"], 4).await.unwrap();

    let healthy_conn = Connection::new(Arc::clone(&harness.serving), 2);
    let mut healthy_rpc = harness.rpc.clone();
    let _ = healthy_rpc.extensions_mut().insert(healthy_conn);
    let mut healthy_head = healthy_rpc.subscribe("eth_subscribe", ["newHeads"], 4).await.unwrap();
    let mut healthy_logs =
        healthy_rpc.subscribe("eth_subscribe", [json!("logs"), json!({})], 8).await.unwrap();

    let expected_hash = json!(harness.import_block(15));

    // Healthy sibling receives head and all 4 logs immediately while stalled_conn holds its slot.
    let got_head = next_json("healthy eth head", &mut healthy_head).await;
    assert_eq!(got_head["hash"], expected_hash);
    for _ in 0..4 {
        let got_log = next_json("healthy eth log", &mut healthy_logs).await;
        assert_eq!(got_log["blockHash"], expected_hash);
    }

    // Tiny-limit subscribers received their own limit error (not normal items) and closed.
    let tiny_head_next =
        shukuzo_test_utils::wait::completed("tiny head closes", tiny_head.next::<Value>()).await;
    assert!(tiny_head_next.is_none() || tiny_head_next.unwrap().is_err());
    let tiny_logs_next =
        shukuzo_test_utils::wait::completed("tiny logs closes", tiny_logs.next::<Value>()).await;
    assert!(tiny_logs_next.is_none() || tiny_logs_next.unwrap().is_err());

    // Once the stalled connection frees its call slot, it receives the cached head with 0 extra IPCs.
    let state_gets_before = harness.counters.state_get.load(Ordering::Relaxed);
    drop(held_slot);
    let delayed_head =
        next_json("stalled head resumes after slot release", &mut stalled_head).await;
    assert_eq!(delayed_head["hash"], expected_hash);
    assert_eq!(harness.counters.state_get.load(Ordering::Relaxed), state_gets_before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_eth_head_and_log_subscribers_share_one_decode_and_encode() {
    let harness = eth_harness();
    let count = 16_usize;
    let mut head_subs = Vec::with_capacity(count);
    let mut log_subs = Vec::with_capacity(count);
    for index in 0..count {
        head_subs.push(harness.rpc.subscribe("eth_subscribe", ["newHeads"], 4).await.unwrap());
        let filter = if index % 2 == 0 {
            json!({"topics": [null, sp_core::H256::repeat_byte(2)]})
        } else {
            json!({})
        };
        log_subs.push(
            harness.rpc.subscribe("eth_subscribe", [json!("logs"), filter], 8).await.unwrap(),
        );
    }

    let expected_hash = json!(harness.import_block(12));

    for sub in &mut head_subs {
        let head = next_json("shared eth newHead", sub).await;
        assert_eq!(head["hash"], expected_hash);
        assert_eq!(head["number"], "0xc");
    }
    for (index, sub) in log_subs.iter_mut().enumerate() {
        let expected_count = if index % 2 == 0 { 1 } else { 4 };
        for _ in 0..expected_count {
            let log = next_json("shared eth log", sub).await;
            assert_eq!(log["blockHash"], expected_hash);
            assert_eq!(log["removed"], false);
        }
    }

    // Across concurrent subscribers (16 newHeads + 16 logs):
    // - `route::to` reads block1 header ONCE
    // - `newHeads` reads block1 header + CURRENT_BLOCK ONCE
    // - `logs` reads block1 header + CURRENT_BLOCK + CURRENT_RECEIPTS ONCE
    let state_gets = harness.counters.state_get.load(Ordering::Relaxed);
    let header_reads = harness.counters.header.load(Ordering::Relaxed);
    assert!(
        state_gets <= 3,
        "expected <= 3 StateGet IPCs across {count} subscriber pairs, got {state_gets}"
    );
    assert!(
        header_reads <= 3,
        "expected <= 3 Header IPCs across {count} subscriber pairs, got {header_reads}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_eth_syncing_subscribers_share_one_sync_state_ipc() {
    let harness = eth_harness();
    harness.state.lock().sync_state =
        Some(SyncState { starting_block: 1, current_block: 50, highest_block: 100 });

    let count = 16_usize;
    let mut subs = Vec::with_capacity(count);
    for _ in 0..count {
        subs.push(harness.rpc.subscribe("eth_subscribe", ["syncing"], 4).await.unwrap());
    }
    for sub in &mut subs {
        assert_eq!(next_json("initial syncing=false", sub).await, false);
    }

    let mut syncing_snap =
        Snapshot::initial(&[0; 32], shukuzo_workers::shared_page::IS_MAJOR_SYNCING);
    syncing_snap.sync_seq = 1;
    harness.system.notify_sync_update(&syncing_snap);

    for sub in &mut subs {
        assert_eq!(
            next_json("shared sync progress", sub).await,
            json!({"startingBlock": 1, "currentBlock": 50, "highestBlock": 100})
        );
    }
    assert_eq!(
        harness.counters.sync_state.load(Ordering::Relaxed),
        1,
        "{count} syncing subscribers must share exactly one system_syncState IPC"
    );
}

#[test]
fn stored_rollback_releases_room_held_for_earlier_steps() {
    let first_number = crate::boundary::step_end(0, u32::MAX);
    let second_number = first_number + 1;
    let first_header = Header {
        parent_hash: sp_core::H256::zero(),
        number: first_number,
        state_root: sp_core::H256::repeat_byte(1),
        extrinsics_root: sp_core::H256::repeat_byte(2),
        digest: Digest::default(),
    };
    let first_hash = first_header.hash();
    let second_header = Header {
        parent_hash: first_hash,
        number: second_number,
        state_root: sp_core::H256::repeat_byte(3),
        extrinsics_root: sp_core::H256::repeat_byte(4),
        digest: Digest::default(),
    };
    let second_hash = second_header.hash();
    let first_block_bytes = mined(11).encode();
    let first_receipt_bytes = receipts(11).encode();
    let second_block_bytes = ethereum(12, None).encode();
    let second_receipt_bytes = Vec::<ReceiptV4>::new().encode();
    let steps = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&steps);
    let transport = remote::tests::scripted(move |request, _| match request {
        Request::EthLogs(_) => match seen.fetch_add(1, Ordering::Relaxed) {
            0 => Ok(Some(crate::boundary::wire::EthLogsReply {
                blocks: vec![first_hash],
                next: None,
            })
            .encode()),
            _ => Ok(None::<crate::boundary::wire::EthLogsReply>.encode()),
        },
        Request::BlockHash(query) if query.number == second_number => {
            Ok(Some(second_hash).encode())
        }
        Request::Header(query) if query.block == first_hash => {
            Ok(remote::tests::unfinalized(Some(first_header.clone())))
        }
        Request::Header(query) if query.block == second_hash => {
            Ok(remote::tests::unfinalized(Some(second_header.clone())))
        }
        Request::StateGet(get)
            if get.block == first_hash
                && get.key == shukuzo_core::block::ethereum::CURRENT_BLOCK =>
        {
            Ok(remote::tests::unfinalized(Some(first_block_bytes.clone())))
        }
        Request::StateGet(get)
            if get.block == first_hash
                && get.key == shukuzo_core::block::ethereum::CURRENT_RECEIPTS =>
        {
            Ok(remote::tests::unfinalized(Some(first_receipt_bytes.clone())))
        }
        Request::StateGet(get)
            if get.block == second_hash
                && get.key == shukuzo_core::block::ethereum::CURRENT_BLOCK =>
        {
            Ok(remote::tests::unfinalized(Some(second_block_bytes.clone())))
        }
        Request::StateGet(get)
            if get.block == second_hash
                && get.key == shukuzo_core::block::ethereum::CURRENT_RECEIPTS =>
        {
            Ok(remote::tests::unfinalized(Some(second_receipt_bytes.clone())))
        }
        other => panic!("unexpected request: {other:?}"),
    });
    let mut snapshot = Snapshot::initial(&[0; 32], 0);
    snapshot.best_hash = second_hash.0;
    snapshot.best_number = second_number;
    snapshot.finalized_hash = second_hash.0;
    snapshot.finalized_number = second_number;
    let reader = remote::tests::make_reader(&snapshot);
    let backend = Arc::new(RemoteBackend::new(BoundaryClient::new(transport), Arc::clone(&reader)));
    let executor = RemoteCallExecutor::try_new(
        Arc::clone(&backend),
        Arc::new(|_, _| panic!("unexpected form")),
    )
    .unwrap();
    let client = Arc::new(RemoteClient::new(backend, executor, reader));
    let memo = Arc::new(memo::Memo::new(
        1 << 20,
        Arc::new(crate::rpc::concurrency::Pool::new(1, None)),
        Arc::new(Semaphore::new(1)),
        shukuzo_store::SeedableRandomState::fixed(),
    ));
    let calls = RuntimeCalls { client, memo, chain_spec_id: Arc::from("test") };
    let response = crate::rpc::answer::tests::response(1 << 20, &jsonrpsee::types::Id::Number(1));
    let mut ext = jsonrpsee::Extensions::new();
    let _ = ext.insert(response.clone());
    let filter = serde_json::from_value::<crate::rpc::eth::logs::RawFilter>(json!({
        "fromBlock": format!("{first_number:#x}"),
        "toBlock": format!("{second_number:#x}"),
    }))
    .unwrap()
    .into_filter()
    .unwrap();
    let output =
        crate::rpc::eth::logs::query(&calls, &ext, &filter, crate::rpc::tests::clock).unwrap();
    let (rows, _bytes, room) = output.into_parts();
    assert_eq!(steps.load(Ordering::Relaxed), 2);
    assert_eq!(rows.len(), 4);
    let expected: usize = rows
        .iter()
        .map(|row| size_of::<Box<serde_json::value::RawValue>>() + row.get().len())
        .sum();
    assert_eq!(room.bytes(), expected);
    drop(room);
    assert_eq!(response.budget().remaining(), response.budget().bytes());
}
