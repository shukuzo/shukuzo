//! SDK networking and JSON-RPC startup through the public service functions, and completed
//! shutdown through the CLI stop, beside partial assembly, SDK client creation and direct teardown.
use crate::network;
use shukuzo_core::merkle::StorageBytes;

use bytes::Bytes;
use core::time::Duration;
use http_body_util::{BodyExt as _, Full};
use hyper_util::rt::TokioIo;
use parity_scale_codec::Encode as _;
use sc_service::{Configuration, TaskManager};
use shukuzo_node::cli::stop;
use shukuzo_node::service;
use shukuzo_store::chain::Request;
use shukuzo_store::pruning::Pruning;
use shukuzo_store::{Cause, End, Store, Unfinalized};
use shukuzo_test_support::justification::justification;
use shukuzo_test_support::{generated, history};
use shukuzo_test_utils::bench::bench;
use shukuzo_test_utils::directory::Scratch;
use sp_core::Pair as _;
use sp_storage::{StateVersion, Storage};
use std::io;
use std::path::Path;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Instant;
use tokio::runtime::Runtime;

const BLOCKS: u32 = 64;
const READINESS: Duration = Duration::from_secs(5);

struct Prepared {
    runtime: Runtime,
    config: Configuration,
    signals: stop::Signals,
    directory: Scratch,
}

struct Opened {
    prepared: Prepared,
    store: Arc<Store>,
    storage: Storage,
}

struct Running {
    runtime: Runtime,
    store: Arc<Store>,
    signals: stop::Signals,
    directory: Scratch,
    tasks: TaskManager,
    shutdown: service::Shutdown,
    _active: Arc<()>,
}

pub(crate) fn run() {
    check_readiness();
    let pools = shukuzo_store::Pools {
        state: Arc::new(rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
        closing: Arc::new(rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
        sync: shukuzo_store::sync::issue,
    };
    let genesis = generated::genesis();
    let document = generated::document(&[(genesis.hash(), 0)]);
    let executor = shukuzo_test_support::runtime::executor(sc_executor::DEFAULT_HEAP_ALLOC_PAGES);
    let (chain, storage) =
        Request::new(&document, &executor, core::num::NonZeroU32::new(64)).unwrap();
    let headers = history::chain(
        0,
        Default::default(),
        core::iter::repeat_n(genesis.state_root, BLOCKS as usize + 1),
    );
    let signer = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
    let mut images = Vec::with_capacity(2);
    bench("prepare a store of 64 finalized blocks", 1, || {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = Store::open(
            &directory.path().join("state"),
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
        let mut authorities = store.authority_set();
        for header in &headers {
            store.close_each(|| (), |(), _| {}).unwrap();
            let proof = justification(header, core::slice::from_ref(&signer), 1, 0).encode();
            let finalized =
                authorities.advance(core::slice::from_ref(header), Some(&proof)).unwrap().unwrap();
            let _import = store.import_lock().write();
            if header.number == 0 {
                let _ = store
                    .bootstrap(
                        storage.top.iter().map(|(key, value)| {
                            Ok(shukuzo_store::Row {
                                child: None,
                                key: key.clone(),
                                value: StorageBytes {
                                    hashed: value.len() >= 33,
                                    bytes: value.clone(),
                                },
                            })
                        }),
                        &finalized,
                        None,
                    )
                    .unwrap();
            } else {
                let _ = store
                    .commit(
                        shukuzo_store::Candidate {
                            changes: Unfinalized::new(
                                header.clone(),
                                Vec::new(),
                                Vec::new(),
                                StateVersion::V1,
                                shukuzo_store::Parents::seeded(
                                    shukuzo_store::SeedableRandomState::fixed(),
                                ),
                            ),
                            body: history::empty_body(),
                            version: StateVersion::V1,
                        },
                        &finalized,
                    )
                    .unwrap();
            }
        }
        store.close_each(|| (), |(), _| {}).unwrap();
        let closed = store.closed();
        drop(store);
        assert_eq!(closed.head().unwrap().unwrap().unwrap().0, BLOCKS);
        images.push(directory);
    });
    let image = images.pop().unwrap();
    drop(images);
    let active = Arc::new(());
    for (name, populated, head) in
        [("an empty store", false, 0), ("64 finalized blocks", true, BLOCKS)]
    {
        measure(
            &format!("start SDK networking and RPC from {name}"),
            || prepare(&document, if populated { Some(image.path()) } else { None }),
            |prepared| start(prepared, &document, &pools, head, &active),
            |running| drop(clean_stop(running, head)),
        );
        measure(
            &format!("stop the node after {name}"),
            || {
                start(
                    prepare(&document, if populated { Some(image.path()) } else { None }),
                    &document,
                    &pools,
                    head,
                    &active,
                )
            },
            |running| clean_stop(running, head),
            drop,
        );
        measure(
            &format!("SDK shutdown and direct teardown after {name}"),
            || {
                start(
                    prepare(&document, if populated { Some(image.path()) } else { None }),
                    &document,
                    &pools,
                    head,
                    &active,
                )
            },
            |running| teardown(running, head),
            drop,
        );
        measure(
            &format!("assemble the node client over {name}"),
            || {
                open(
                    prepare(&document, if populated { Some(image.path()) } else { None }),
                    &document,
                    &pools,
                )
            },
            |opened| {
                let partial = {
                    let _entered = opened.prepared.runtime.enter();
                    service::new_partial(
                        &opened.prepared.config,
                        Arc::clone(&opened.store),
                        opened.storage.clone(),
                        None,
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
            || {
                open(
                    prepare(&document, if populated { Some(image.path()) } else { None }),
                    &document,
                    &pools,
                )
            },
            |opened| {
                let _entered = opened.prepared.runtime.enter();
                let manager =
                    TaskManager::new(opened.prepared.runtime.handle().clone(), None).unwrap();
                let executor = opened.store.chain().executor().clone();
                let genesis = sc_service::GenesisBlockBuilder::new_with_storage(
                    opened.storage.clone(),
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
        assert_eq!(Arc::strong_count(&active), 1);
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
    bench(name, 1, || {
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
    let Running { runtime, store, signals, directory, tasks, shutdown, _active } = running;
    assert_eq!(Arc::strong_count(&_active), 2);
    let _ = store.end(End::Stopping(Cause::Terminate));
    let registry = runtime.block_on(shutdown(tasks)).unwrap();
    let closed = store.closed();
    drop(store);
    drop(signals);
    drop(runtime);
    assert!(registry.running_tasks().is_empty());
    assert!(matches!(closed.end(), Some(End::Stopping(Cause::Terminate))));
    assert_eq!(closed.head().unwrap().unwrap().unwrap().0, head);
    directory
}

fn prepare(document: &[u8], image: Option<&Path>) -> Prepared {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let config = network::configuration(document, directory.path(), &runtime);
    assert_eq!(config.network.boot_nodes, []);
    if let Some(image) = image {
        let target = service::store_directory(&config.data_path);
        std::fs::create_dir_all(target.parent().unwrap()).unwrap();
        shukuzo_test_utils::directory::copy(&image.join("state"), &target);
    }
    let signals = {
        let _entered = runtime.enter();
        stop::Signals::capture().unwrap()
    };
    Prepared { runtime, config, signals, directory }
}

fn open(mut prepared: Prepared, document: &[u8], pools: &shukuzo_store::Pools) -> Opened {
    let (chain, storage) = service::chain(
        &prepared.config,
        document,
        Some(&shukuzo_test_support::runtime::executor_cache()),
        core::num::NonZeroU32::new(64),
    )
    .unwrap();
    let (store, key) = service::open(
        &prepared.config,
        chain,
        shukuzo_store::pruning::Request::from(&Pruning::default()),
        service::resources(pools.clone(), shukuzo_store::SeedableRandomState::fixed()),
        &crate::RANDOMNESS,
    )
    .unwrap();
    prepared.config.network.node_key = key;
    Opened { prepared, store, storage }
}

fn start(
    prepared: Prepared,
    document: &[u8],
    pools: &shukuzo_store::Pools,
    head: u32,
    active: &Arc<()>,
) -> Running {
    assert_eq!(Arc::strong_count(active), 1, "one running node at a time");
    let listeners = {
        let _entered = prepared.runtime.enter();
        crate::rpc_listeners(&prepared.config)
    };
    let Opened { prepared, store, storage } = open(prepared, document, pools);
    let Prepared { runtime, config, mut signals, directory } = prepared;
    let _entered = runtime.enter();
    let partial = service::new_partial(&config, Arc::clone(&store), storage, None).unwrap();
    let service::Started { task_manager: tasks, network, rpc, shutdown } =
        service::start(listeners, config, partial, None).map_err(|failure| failure.error).unwrap();
    assert_ne!(rpc.listen_addresses(), []);
    let address = rpc.listen_addresses()[0].to_string();
    let parts: Vec<_> = address.split('/').collect();
    let [_, "ip4", ip, "tcp", port] = parts[..] else { panic!("{address}") };
    let authority = format!("{ip}:{port}");
    let answered = runtime.block_on(readiness(&mut signals, READINESS, async {
        let socket = tokio::net::TcpStream::connect(&authority).await?;
        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(socket))
            .await
            .map_err(io::Error::other)?;
        let query = async {
            let request = http::Request::builder()
                .method(http::Method::POST)
                .uri("/")
                .header(http::header::HOST, &authority)
                .header(http::header::CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from_static(
                    br#"{"jsonrpc":"2.0","id":1,"method":"chain_getHeader","params":[]}"#,
                )))
                .map_err(io::Error::other)?;
            let response = sender.send_request(request).await.map_err(io::Error::other)?;
            if response.status() != http::StatusCode::OK {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "RPC readiness HTTP status",
                ));
            }
            let bytes = response.into_body().collect().await.map_err(io::Error::other)?.to_bytes();
            drop(sender);
            let answer: serde_json::Value =
                serde_json::from_slice(&bytes).map_err(io::Error::other)?;
            if answer["id"] != 1 || answer["result"]["number"] != format!("0x{head:x}") {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "RPC readiness header"));
            }
            Ok::<_, io::Error>(())
        };
        futures::future::try_join(query, async { connection.await.map_err(io::Error::other) })
            .await
            .map(|_| ())
    }));
    drop((network, rpc));
    drop(_entered);
    let running = Running {
        runtime,
        store,
        signals,
        directory,
        tasks,
        shutdown,
        _active: Arc::clone(active),
    };
    if let Err(error) = answered {
        drop(clean_stop(running, head));
        panic!("RPC readiness: {error}");
    }
    running
}

async fn readiness<T>(
    signals: &mut stop::Signals,
    timeout: Duration,
    operation: impl Future<Output = io::Result<T>>,
) -> io::Result<T> {
    tokio::select! {
        biased;
        signal = signals.next() => {
            let _ = signal?;
            Err(io::Error::new(io::ErrorKind::Interrupted, "RPC readiness interrupted"))
        }
        result = tokio::time::timeout(timeout, operation) => {
            result.map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "RPC readiness deadline"))?
        }
    }
}

fn check_readiness() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap()
        .block_on(async {
            let mut signals = stop::Signals::capture().unwrap();
            let owned = Arc::new(());
            let held = Arc::clone(&owned);
            let waiting = async move {
                let _held = held;
                core::future::pending::<io::Result<()>>().await
            };
            let result =
                tokio::time::timeout(READINESS, readiness(&mut signals, Duration::ZERO, waiting))
                    .await
                    .unwrap();
            assert_eq!(result.unwrap_err().kind(), io::ErrorKind::TimedOut);
            assert_eq!(Arc::strong_count(&owned), 1);
            for signal in [nix::sys::signal::Signal::SIGINT, nix::sys::signal::Signal::SIGTERM] {
                nix::sys::signal::raise(signal).unwrap();
                let result = tokio::time::timeout(
                    READINESS,
                    readiness(&mut signals, READINESS, core::future::pending::<io::Result<()>>()),
                )
                .await
                .unwrap();
                assert_eq!(result.unwrap_err().kind(), io::ErrorKind::Interrupted);
                assert!(!signals.pending().unwrap());
            }
            assert_eq!(readiness(&mut signals, READINESS, async { Ok(7) }).await.unwrap(), 7);
            let failed = readiness(&mut signals, READINESS, async {
                Err::<(), _>(io::Error::new(io::ErrorKind::BrokenPipe, "RPC connection closed"))
            })
            .await;
            assert_eq!(failed.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
        });
}

fn clean_stop(running: Running, head: u32) -> Scratch {
    let Running { runtime, store, signals, directory, tasks, shutdown, _active } = running;
    assert_eq!(Arc::strong_count(&_active), 2);
    let _ = store.end(End::Stopping(Cause::Terminate));
    let stopped = stop::stop(runtime, &signals, shutdown(tasks), store, deadline()).unwrap();
    assert_eq!(stopped.status, ExitCode::SUCCESS);
    assert!(stopped.running.is_empty(), "{:?}", stopped.running);
    assert_eq!(stopped.head, Some(head));
    directory
}

#[expect(
    clippy::disallowed_methods,
    reason = "the caller supplies the public stop operation's required clock input"
)]
fn deadline() -> Instant {
    Instant::now() + stop::SHUTDOWN
}
