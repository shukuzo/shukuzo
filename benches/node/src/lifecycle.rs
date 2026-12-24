//! SDK networking and JSON-RPC startup through the public service functions, and completed
//! shutdown through the CLI stop, beside partial assembly, SDK client creation and direct teardown.
use std::path::Path;
use std::process::ExitCode;
use std::sync::Arc;

use bytes::Bytes;
use sc_service::{Configuration, TaskManager};
use shukuzo_node::cli::stop;
use shukuzo_node::service;
use shukuzo_store::genesis::Rooted;
use shukuzo_store::{Cause, End, Store};
use shukuzo_test_utils::directory::Scratch;
use tokio::runtime::Runtime;

use crate::{calls, network, rpc};

struct Prepared {
    runtime: Runtime,
    config: Configuration,
    signals: stop::Signals,
    directory: Scratch,
}

struct Opened {
    prepared: Prepared,
    store: Arc<Store>,
    storage: Rooted,
}

struct Running {
    runtime: Runtime,
    store: Arc<Store>,
    signals: stop::Signals,
    directory: Scratch,
    tasks: TaskManager,
    shutdown: service::consensus::Shutdown,
}

pub(crate) fn run() {
    let network::Serving { store, document, directory: image, .. } =
        network::build(network::Fixture::default());
    let closed = store.closed();
    drop(store);
    assert_eq!(closed.head().unwrap().unwrap().unwrap().0, network::LAST);
    for (name, image, head) in [
        ("an empty store".to_owned(), None, 0),
        (format!("{} finalized blocks", network::LAST + 1), Some(image.path()), network::LAST),
    ] {
        let prepared = || prepare(&document, image);
        measure(
            &format!("start SDK networking and RPC from {name}"),
            prepared,
            |prepared| start(prepared, &document, head),
            |running| drop(clean_stop(running)),
        );
        measure(
            &format!("stop the node after {name}"),
            || start(prepared(), &document, head),
            clean_stop,
            drop,
        );
        measure(
            &format!("SDK shutdown and direct teardown after {name}"),
            || start(prepared(), &document, head),
            |running| teardown(running, head),
            drop,
        );
        measure(
            &format!("assemble the node client over {name}"),
            || open(prepared(), &document),
            |opened| {
                let partial = {
                    let _entered = opened.prepared.runtime.enter();
                    service::new_partial(
                        &opened.prepared.config,
                        Arc::clone(&opened.store),
                        opened.storage.clone(),
                    )
                    .unwrap()
                };
                (partial, opened)
            },
            |(partial, opened)| {
                drop(partial);
                drop(close(opened, head));
            },
        );
        measure(
            &format!("construct the SDK client over {name}"),
            || open(prepared(), &document),
            |opened| {
                let _entered = opened.prepared.runtime.enter();
                let manager =
                    TaskManager::new(opened.prepared.runtime.handle().clone(), None).unwrap();
                let executor = opened.store.chain().executor().clone();
                let genesis = sc_service::GenesisBlockBuilder::new_with_storage(
                    opened.storage.pairs().clone(),
                    true,
                    Arc::clone(&opened.store),
                    executor.clone(),
                )
                .unwrap();
                let client: service::Client = sc_service::client::new_with_backend(
                    Arc::clone(&opened.store),
                    executor,
                    genesis,
                    Box::new(manager.spawn_handle()),
                    None,
                    None,
                    sc_service::ClientConfig::default(),
                )
                .unwrap();
                drop(_entered);
                (client, manager, opened)
            },
            |(client, manager, opened)| {
                drop(client);
                drop(manager);
                drop(close(opened, head));
            },
        );
    }
}

fn measure<I, O>(
    name: &str,
    mut prepare: impl FnMut() -> I,
    mut operation: impl FnMut(I) -> O,
    mut dispose: impl FnMut(O),
) {
    let mut input = Some(prepare());
    let mut output = None;
    let mut warming = true;
    shukuzo_test_utils::bench::bench(name, 1, || {
        let value = operation(input.take().unwrap());
        // reason: `bench` warms once before its window, so disposing that result and preparing
        // the next input here leaves only one operation inside the measured window.
        if warming {
            dispose(value);
            input = Some(prepare());
            warming = false;
        } else {
            output = Some(value);
        }
    });
    dispose(output.unwrap());
}

fn close(opened: Opened, head: u32) -> Scratch {
    let closed = opened.store.closed();
    drop(opened.store);
    drop(opened.prepared.signals);
    drop(opened.prepared.runtime);
    assert_eq!(closed.head().unwrap().unwrap().unwrap().0, head);
    opened.prepared.directory
}

fn teardown(running: Running, head: u32) -> Scratch {
    let Running { runtime, store, signals, directory, tasks, shutdown } = running;
    let _ = store.end(End::Stopping(Cause::Terminate));
    let registry = runtime.block_on(shutdown(tasks)).unwrap();
    let closed = store.closed();
    drop(store);
    drop(signals);
    drop(runtime);
    assert!(registry.running_tasks().is_empty());
    assert_eq!(closed.head().unwrap().unwrap().unwrap().0, head);
    directory
}

fn prepare(document: &[u8], image: Option<&Path>) -> Prepared {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let config = network::configuration(document, directory.path(), &runtime);
    if let Some(image) = image {
        let target = service::store_directory(&config.data_path);
        std::fs::create_dir_all(target.parent().unwrap()).unwrap();
        shukuzo_test_utils::directory::copy(image, &target);
    }
    let signals = {
        let _entered = runtime.enter();
        stop::Signals::capture().unwrap()
    };
    Prepared { runtime, config, signals, directory }
}

fn open(mut prepared: Prepared, document: &[u8]) -> Opened {
    let (chain, storage) = service::chain(
        &prepared.config,
        shukuzo_store::chain::input::Input::parse(document).unwrap(),
        Some(&prepared.config.data_path.join("executor")),
        core::num::NonZeroU32::new(64),
        None,
    )
    .unwrap();
    let (store, key) = service::open(
        &prepared.config,
        chain,
        shukuzo_store::pruning::Request::default(),
        service::resources(shukuzo_store::sync::issue, shukuzo_store::SeedableRandomState::fixed()),
        &shukuzo_store::testing::RANDOMNESS,
    )
    .unwrap();
    prepared.config.network.node_key = key;
    Opened { prepared, store, storage }
}

fn start(prepared: Prepared, document: &[u8], head: u32) -> Running {
    let listeners = {
        let _entered = prepared.runtime.enter();
        crate::rpc_listeners(&prepared.config)
    };
    let Opened { prepared, store, storage } = open(prepared, document);
    let Prepared { runtime, config, signals, directory } = prepared;
    let _entered = runtime.enter();
    let partial = service::new_partial(&config, Arc::clone(&store), storage).unwrap();
    let (service::Started { task_manager: tasks, network, shutdown }, serving) =
        crate::start_rpc(listeners, config, partial);
    let authority = serving.address().to_string();
    let answer = runtime.block_on(async {
        let request = Bytes::from_static(
            br#"{"jsonrpc":"2.0","id":1,"method":"chain_getHeader","params":[]}"#,
        );
        rpc::post(&mut rpc::connect(&authority).await, &authority, request).await
    });
    let answer: serde_json::Value = serde_json::from_slice(&answer).unwrap();
    assert_eq!(answer["result"]["number"], format!("0x{head:x}"));
    drop((network, serving));
    drop(_entered);
    Running { runtime, store, signals, directory, tasks, shutdown }
}

fn clean_stop(running: Running) -> Scratch {
    let Running { runtime, store, signals, directory, tasks, shutdown } = running;
    let _ = store.end(End::Stopping(Cause::Terminate));
    let stopped = stop::stop(runtime, &signals, shutdown(tasks), store, calls::deadline()).unwrap();
    assert_eq!(stopped.status, ExitCode::SUCCESS);
    directory
}
