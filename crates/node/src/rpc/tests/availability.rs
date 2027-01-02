use core::assert_matches;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use jsonrpsee::RpcModule;
use jsonrpsee::types::Id;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use sc_rpc_api::DenyUnsafe;
use sc_rpc_api::state::StateApiServer as _;
use sc_rpc_spec_v2::archive::{Archive, ArchiveApiServer as _};
use serde_json::{Value, json};
use shukuzo_core::block::Block;
use shukuzo_core::memory::Budget;
use shukuzo_core::merkle::{Entry, MerkleValues, Row, StorageBytes};
use shukuzo_store::Store;
use shukuzo_test_support::{generated, history};
use shukuzo_test_utils::wait;
use sp_core::Pair as _;
use sp_storage::{StateVersion, Storage, well_known_keys};

use crate::cli::pruning;
use crate::rpc::{QueryStorage, StorageDiff, answer};
use crate::service;

async fn events(module: &RpcModule<()>, request: &str) -> Vec<Value> {
    let (_, mut notifications) = wait::completed(
        "the storage diff subscription is accepted",
        module.raw_json_request(request, 16),
    )
    .await
    .unwrap();
    let last = core::cell::RefCell::new(Value::Null);
    wait::value(
        "the storage diff subscription sends its done or error event",
        shukuzo_test_utils::process::PROGRESS,
        || format!("last event: {}", last.borrow()),
        core::future::pending(),
        async {
            let mut events = Vec::new();
            loop {
                let notification = notifications
                    .recv()
                    .await
                    .expect("storage diff subscription ended before its terminal event");
                let event =
                    serde_json::from_str::<Value>(&notification).unwrap()["params"]["result"]
                        .clone();
                let done =
                    event["event"] == "storageDiffDone" || event["event"] == "storageDiffError";
                let _ = last.replace(event.clone());
                events.push(event);
                if done {
                    return events;
                }
            }
        },
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rpc_missing_transitions_and_middle_state_answer_as_the_sdk() {
    let directory = shukuzo_test_utils::directory::scratch();
    let document = generated::document(&[(generated::genesis().hash(), 0)]);
    let path = directory.path().join("chain.json");
    std::fs::write(&path, &document).unwrap();
    let (run, mut config) = crate::tests::configured(
        &document,
        &[
            "--chain",
            path.to_str().unwrap(),
            "--base-path",
            directory.path().to_str().unwrap(),
            "--state-pruning=archive-canonical",
            "--listen-addr=/ip4/127.0.0.1/tcp/0",
            "--rpc-port=0",
            "--no-prometheus",
        ],
    );
    config.network.sync_mode = sc_network::config::SyncMode::Full;
    let (chain, genesis) = service::chain(
        &config,
        shukuzo_store::chain::input::Input::read(document.as_slice()).unwrap(),
        None,
        core::num::NonZeroU32::new(4096),
        None,
    )
    .unwrap();
    let pruning = pruning::parse(run.pruning, pruning::Existence::New);
    let (store, _) = service::open(
        &config,
        chain,
        pruning,
        service::resources(
            shukuzo_store::sync::testing::observed,
            shukuzo_store::SeedableRandomState::fixed(),
        ),
        &shukuzo_store::testing::RANDOMNESS,
    )
    .unwrap();
    let code = generated::code();
    let merkle = [None, Some(1), Some(2)].map(|value| {
        let mut rows = vec![Row {
            entry: Entry::of(well_known_keys::CODE).into_owned(),
            value: StorageBytes::hashed(sp_crypto_hashing::blake2_256(&code).to_vec()),
        }];
        if let Some(value) = value {
            rows.push(Row {
                entry: Entry::of(b"k").into_owned(),
                value: StorageBytes::inline(vec![value]),
            });
        }
        MerkleValues::try_new(rows).unwrap()
    });
    let headers =
        history::chain(0, generated::genesis().parent_hash, merkle.iter().map(MerkleValues::root));
    assert_eq!(headers[0], generated::genesis());
    let key = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
    let source_directory = shukuzo_test_utils::directory::scratch();
    let source = shukuzo_store::testing::open(
        source_directory.path(),
        shukuzo_store::chain::Request::from(Arc::clone(store.chain())),
        Some(shukuzo_store::pruning::Pruning::default()),
        shukuzo_store::sync::testing::observed,
    );
    let first = source.authority_set().advance(&headers[..1], None).unwrap().unwrap();
    let code_row = shukuzo_store::Row {
        child: None,
        key: well_known_keys::CODE.to_vec(),
        value: StorageBytes::hashed(code.clone()),
    };
    shukuzo_store::testing::bootstrap(&source, [code_row], &first);
    source.close_all().unwrap();
    store
        .warp(&[shukuzo_store::finality::WarpSyncFragment {
            header: headers[2].clone(),
            justification: shukuzo_test_support::justification::justification(
                &headers[2],
                &[key],
                1,
                0,
            ),
        }])
        .unwrap();
    let mut operation = store.begin_operation().unwrap();
    assert_eq!(
        operation
            .reset_storage(
                Storage {
                    top: BTreeMap::from([
                        (well_known_keys::CODE.to_vec(), code.clone()),
                        (b"k".to_vec(), vec![2])
                    ]),
                    children_default: HashMap::new(),
                },
                StateVersion::V1
            )
            .unwrap(),
        headers[2].state_root
    );
    operation
        .set_block_data(headers[2].clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();
    let service::Service {
        task_manager,
        parts:
            service::Parts {
                client,
                backend: _,
                keystore_container: _,
                import_queue: _,
                transaction_pool: _,
                link: _,
                consensus: _,
                head_executing: _,
                start: _,
            },
    } = service::new_partial(&config, Arc::clone(&store), genesis).unwrap();
    let executor = task_manager.spawn_handle();
    let remote = crate::rpc::tests::RemoteFixture::new(Arc::clone(&store), Arc::clone(&client));
    let mut replaced = crate::rpc::storage_diff_module(StorageDiff {
        client: Arc::clone(&remote.client),
        executor: executor.clone(),
    })
    .unwrap();
    crate::rpc::server::outlet::tests::serve(&mut replaced, "archive_v1_storageDiff");
    replaced
        .merge(answer::tests::serving(
            QueryStorage {
                client: Arc::clone(&remote.client),
                hasher: shukuzo_store::SeedableRandomState::fixed(),
                open: false,
            }
            .entries(),
        ))
        .unwrap();
    let _ = replaced.extensions_mut().insert(DenyUnsafe::No);
    let _ = replaced.extensions_mut().insert(answer::tests::response(1 << 20, &Id::Number(1)));
    let mut sdk = Archive::<Store, Block, _>::new(
        Arc::clone(&client),
        Arc::clone(&store),
        headers[0].hash(),
        Arc::new(executor.clone()),
    )
    .into_rpc()
    .remove_context();
    sdk.merge(
        sc_rpc::state::new_full::<Store, Block, _>(Arc::clone(&client), Arc::new(executor))
            .0
            .into_rpc(),
    )
    .unwrap();
    let _ = sdk.extensions_mut().insert(DenyUnsafe::No);
    let query_storage = async |keys: Value| {
        let params = json!([keys, headers[0].hash(), headers[2].hash()]);
        let request = json!({"jsonrpc":"2.0","id":1,"method":"state_queryStorage","params":params})
            .to_string();
        let [actual, expected] = [&replaced, &sdk].map(async |module| {
            wait::completed("the JSON-RPC request returns", module.raw_json_request(&request, 1))
                .await
                .unwrap()
                .0
        });
        let actual = actual.await;
        assert_eq!(actual, expected.await);
        serde_json::from_str::<Value>(&actual).unwrap()
    };
    // The parent of the received block has yet to be fetched.
    assert!(query_storage(json!([])).await["error"].is_object());
    let _ = shukuzo_store::testing::record_ancestry(
        &store,
        headers[..2].iter().rev().map(|header| (header.clone(), Vec::new())).collect(),
    )
    .unwrap();
    for kind in [
        shukuzo_store::file::Kind::Chain(shukuzo_store::file::Chain::Merkle),
        shukuzo_store::file::Kind::Storage(shukuzo_store::file::Storage::Snapshot(Entry::Main(
            Entry::of(well_known_keys::CODE).into_owned(),
        ))),
    ] {
        let _ = shukuzo_store::close::testing::copy_test(
            &source,
            &store,
            &kind,
            0,
            &Arc::new(Budget::try_new(32 << 20).unwrap()),
        )
        .unwrap();
    }
    // Files below the received state do not extend state coverage.
    assert_matches!(
        client.state_at(headers[0].hash()).unwrap_err(),
        sp_blockchain::Error::UnknownBlock(_)
    );
    let last = client.state_at(headers[2].hash()).unwrap();
    assert_matches!(
        client.state_at(headers[1].hash()).unwrap_err(),
        sp_blockchain::Error::UnknownBlock(_)
    );
    assert!(!shukuzo_store::testing::archive_history_complete(&store).unwrap());
    drop(last);
    // The public SDK endpoint owns the count; the backend owns exclusive continuation.
    for (prefix, expected) in [
        (
            json!("0x"),
            vec![
                json!(sp_core::storage::StorageKey(well_known_keys::CODE.to_vec())),
                json!("0x6b"),
            ],
        ),
        (json!("0x6b"), vec![json!("0x6b")]),
    ] {
        let mut start = json!("0x");
        for index in 0..=expected.len() {
            let request = json!({"jsonrpc":"2.0", "id":1, "method":"state_getKeysPaged", "params":[prefix,1,start,headers[2].hash()]}).to_string();
            let response =
                wait::completed("the JSON-RPC request returns", sdk.raw_json_request(&request, 1))
                    .await
                    .unwrap()
                    .0;
            let response: Value = serde_json::from_str(&response).unwrap();
            let page = response["result"].as_array().expect("SDK paged keys answer");
            let wanted = expected.get(index).cloned().into_iter().collect::<Vec<_>>();
            assert_eq!(*page, wanted, "SDK count/prefix/exclusive start across a page boundary");
            if let Some(key) = page.last() {
                start = key.clone();
            }
        }
    }
    for params in [
        json!([headers[2].hash(), [{"key":"0x6b","returnType":"value"}], headers[0].hash()]),
        json!([headers[0].hash(), [{"key":"0x6b","returnType":"value"}], headers[2].hash()]),
    ] {
        let request =
            json!({"jsonrpc":"2.0","id":1,"method":"archive_v1_storageDiff","params":params})
                .to_string();
        let expected = events(&sdk, &request).await;
        assert_eq!(expected.len(), 1);
        assert_eq!(expected[0]["event"], "storageDiffError");
        assert_eq!(events(&replaced, &request).await, expected);
    }
    assert!(query_storage(json!(["0x6b"])).await["error"].is_object());
    assert_eq!(query_storage(json!([])).await["result"], json!([]));
    drop((replaced, sdk, client, store));
    shukuzo_test_support::service::shutdown(task_manager).await;
}
