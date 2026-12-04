use core::future::Future as _;
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use core::task::{Context, Waker};
use std::sync::{Arc, mpsc};

use futures::FutureExt as _;
use sc_cli::SubstrateCli as _;
use sc_client_api::PreCommitActions as _;
use sc_consensus::{
    BlockImport as _, BlockImportParams, ForkChoiceStrategy, ImportResult, StateAction,
};
use sc_network::config::{NodeKeyConfig, Secret};
use shukuzo_store::{Cause, End};
use shukuzo_test_support::{generated, history, justification};
use shukuzo_test_utils::wait;
use sp_core::Pair as _;
use sp_core::traits::{SpawnEssentialNamed as _, SpawnNamed as _};

/// The SDK sets Queued before pre-commit actions. The private prepared importer returns that
/// result without execution while the client still owns its import lock.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prepared_import_skips_queued_without_import_existing() {
    fn no_root(_: &'static str, _: bool) {
        panic!("a queued import must not compute a state root");
    }

    let directory = shukuzo_test_utils::directory::scratch();
    let document = generated::document(&[(generated::genesis().hash(), 0)]);
    let path = directory.path().join("chain.json");
    std::fs::write(&path, &document).unwrap();
    let cli = crate::cli::Cli::try_from_iter([
        "shukuzo",
        "--chain",
        path.to_str().unwrap(),
        "--base-path",
        directory.path().to_str().unwrap(),
        "--no-prometheus",
        "--sync=full",
    ])
    .unwrap();
    let crate::cli::Subcommand::Run(run) = &cli.command else {
        panic!("service command");
    };
    let config = cli.create_configuration(run, tokio::runtime::Handle::current()).unwrap();
    let (store, storage) = open(&directory.path().join("store"));
    let partial = crate::service::new_partial(&config, Arc::clone(&store), storage, None).unwrap();
    let (grandpa, _) = sc_consensus_grandpa::block_import(
        Arc::clone(&partial.parts.client),
        crate::service::GRANDPA_JUSTIFICATION_PERIOD,
        &partial.parts.client,
        sc_consensus::LongestChain::new(Arc::clone(&store)),
        None,
        None,
    )
    .unwrap();
    let import = Arc::new(
        crate::prepared::Import::new(
            crate::service::client_config(&config, store.chain()),
            &store,
            Arc::clone(&partial.parts.client),
            grandpa,
        )
        .unwrap(),
    );
    let weak_import = Arc::downgrade(&import);
    let weak_client = Arc::downgrade(&partial.parts.client);
    let checked = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&checked);
    let owned = Arc::clone(&store);
    let header = history::child(store.chain().genesis(), store.chain().genesis().state_root);
    let queued = header.clone();
    partial.parts.client.register_import_action(Box::new(move |notification| {
        assert_eq!(notification.hash, queued.hash());
        let client = weak_client.upgrade().unwrap();
        assert_eq!(client.block_status(queued.hash()).unwrap(), sp_consensus::BlockStatus::Queued);
        let import = weak_import.upgrade().unwrap();
        for execute_if_possible in [false, true] {
            for body in [false, true] {
                let mut block = BlockImportParams::new(
                    sp_consensus::BlockOrigin::NetworkBroadcast,
                    queued.clone(),
                );
                block.state_action = if execute_if_possible {
                    StateAction::ExecuteIfPossible
                } else {
                    StateAction::Execute
                };
                block.body = body.then(Vec::new);
                block.fork_choice = Some(ForkChoiceStrategy::LongestChain);
                let before = owned.root_updates();
                shukuzo_store::Store::observe_roots(Some(no_root));
                let _observing = sp_core::defer::DeferGuard::new(|| {
                    shukuzo_store::Store::observe_roots(None);
                });
                assert_eq!(
                    import
                        .import_block(block)
                        .now_or_never()
                        .expect("a queued import completes without waiting")
                        .unwrap(),
                    ImportResult::AlreadyInChain
                );
                assert_eq!(owned.root_updates(), before);
                assert_eq!(owned.root_results_held(), 0);
                assert_eq!(owned.active_preparations(), 0);
            }
        }
        seen.store(true, Ordering::SeqCst);
        Vec::new()
    }));
    let mut block = BlockImportParams::new(sp_consensus::BlockOrigin::NetworkBroadcast, header);
    block.body = Some(Vec::new());
    block.fork_choice = Some(ForkChoiceStrategy::LongestChain);
    let _ = partial.parts.client.import_block(block).await.unwrap();
    assert!(checked.load(Ordering::SeqCst));
    drop(import);
    drop((
        partial.parts.client,
        partial.parts.backend,
        partial.parts.import_queue,
        partial.parts.keystore_container,
        partial.parts.transaction_pool,
        (partial.parts.link, partial.parts.serving, partial.parts.consensus, partial.parts.voter),
    ));
    shukuzo_test_support::service::shutdown(partial.task_manager).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_tasks_release_registered_and_stopped_owners() {
    let owner = Arc::new(());
    let mut manager =
        sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
    let startup = crate::service::Startup::new(&mut manager);
    let task = || {
        let held = Arc::clone(&owner);
        let (started, began) = tokio::sync::oneshot::channel();
        let future = async move {
            let _held = held;
            started.send(()).unwrap();
            core::future::pending::<()>().await;
        };
        (future.boxed(), began)
    };
    let (future, first) = task();
    startup.spawn("startup-async", None, future);
    let (future, second) = task();
    startup.spawn_blocking("startup-blocking", None, future);
    let (future, third) = task();
    startup.spawn_essential("startup-essential", None, future);
    let (future, fourth) = task();
    startup.spawn_essential_blocking("startup-essential-blocking", None, future);
    wait::completed("the first startup task starts", first).await.unwrap();
    wait::completed("the second startup task starts", second).await.unwrap();
    wait::completed("the third startup task starts", third).await.unwrap();
    wait::completed("the fourth startup task starts", fourth).await.unwrap();
    shukuzo_test_support::service::shutdown(manager).await;
    assert_eq!(Arc::strong_count(&owner), 1);
    let (future, began) = task();
    wait::completed("the stopped startup scope drops its future", startup.own(future)).await;
    assert!(
        wait::completed("the stopped startup future is dropped", began).await.is_err(),
        "a stopped scope drops its future"
    );
    assert_eq!(Arc::strong_count(&owner), 1);
}

#[test]
fn closing_task_reports_its_final_error_to_commits() {
    let (directory, store, finalized) = crate::tests::closing_store();
    let changed = store.changed().unwrap();
    crate::tests::store_mode(directory.path(), 0o555);
    let mut task = Box::pin(crate::service::closing(Arc::downgrade(&store)));
    let mut context = Context::from_waker(Waker::noop());
    assert!(task.as_mut().poll(&mut context).is_ready());
    assert!(
        matches!(futures::FutureExt::now_or_never(changed), Some(Err(_))),
        "closing must wake waiting commits with its failure"
    );
    let Some(End::Failed(failure)) = store.ended() else {
        panic!("closing's failure is the store's end");
    };
    assert!(failure.is::<shukuzo_store::StoreError>(), "{failure}");
    crate::tests::store_mode(directory.path(), 0o755);
    let held = |error: shukuzo_store::StoreError| {
        let shukuzo_store::StoreError::ProgressClosed(held) = error else {
            panic!("a commit returns the store's own failure: {error:?}");
        };
        core::ptr::addr_eq(Arc::as_ptr(&held), Arc::as_ptr(&failure))
    };
    assert!(held(crate::tests::closing_commit(&store, &finalized).unwrap_err()));
    drop(task);
    assert!(held(crate::tests::closing_commit(&store, &finalized).unwrap_err()));
}

#[test]
fn closing_task_cancellation_fails_waiting_commits() {
    for polled in [false, true] {
        let (_directory, store, finalized) = crate::tests::closing_store();
        let mut task = Box::pin(crate::service::closing(Arc::downgrade(&store)));
        if polled {
            assert!(task.as_mut().poll(&mut Context::from_waker(Waker::noop())).is_pending());
        }
        let changed = store.changed().unwrap();
        drop(task);
        assert!(
            matches!(futures::FutureExt::now_or_never(changed), Some(Err(_))),
            "a cancelled worker must wake waiting commits with its failure"
        );
        let error = crate::tests::closing_commit(&store, &finalized).unwrap_err();
        assert_eq!(error.kind(), shukuzo_store::ErrorKind::Backend);
        assert!(matches!(error, shukuzo_store::StoreError::MissingWorker), "{error:?}");
        let Some(End::Failed(failure)) = store.ended() else {
            panic!("the closing worker's failure is the store's end");
        };
        assert_eq!(
            failure.downcast_ref::<crate::closing::ClosingError>(),
            Some(&crate::closing::ClosingError)
        );
    }
}

#[test]
fn closing_task_shutdown_releases_a_queued_store() {
    let (directory, store, finalized) = crate::tests::closing_store();
    let weak = Arc::downgrade(&store);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    let (release, stopped) = mpsc::sync_channel::<()>(0);
    let (started, began) = mpsc::sync_channel(0);
    let occupied = runtime.spawn_blocking(move || {
        started.send(()).unwrap();
        // reason: disconnection also releases the worker if an assertion fails.
        let _stopped = wait::receive("the occupied blocking worker is released", &stopped);
    });
    wait::receive("the blocking worker starts", &began).unwrap();
    let mut tasks = sc_service::TaskManager::new(runtime.handle().clone(), None).unwrap();
    crate::service::spawn_closing(&mut tasks, store);
    assert!(weak.upgrade().is_some(), "the running node owns its store");
    let caller = weak.upgrade().unwrap();
    let registry = tasks.into_task_registry();
    assert!(registry.running_tasks().is_empty());
    assert!(
        matches!(crate::tests::closing_commit(&caller, &finalized), Err(error) if error.kind() == shukuzo_store::ErrorKind::Backend),
        "shutdown must fail commits before queued closing starts"
    );
    drop(caller);
    assert!(
        weak.upgrade().is_none(),
        "shutdown must drop the store even before its closing worker starts"
    );
    drop(redb::Database::open(directory.path().join("store.redb")).unwrap());
    drop(release);
    runtime.block_on(wait::completed("the occupied blocking worker ends", occupied)).unwrap();
}

/// An orderly stop set before closing is cancelled releases the waits on the store with the stop,
/// whether closing had not run, was waiting for a commit, or was queued behind a busy blocking
/// pool: the guard of a closing worker that ends without a result does not replace the stop, so no
/// closing failure is reported, and a commit admissible without closing still completes.
#[test]
fn a_stop_releases_waiting_commits_without_a_closing_failure() {
    let stopped = |store: &shukuzo_store::Store, finalized: &shukuzo_store::finality::Finalized| {
        crate::tests::closing_commit(store, finalized).unwrap();
        assert!(
            matches!(store.ended(), Some(End::Stopping(Cause::Interrupt))),
            "{:?}",
            store.ended()
        );
    };
    for polled in [false, true] {
        let (_directory, store, finalized) = crate::tests::closing_store();
        let mut task = Box::pin(crate::service::closing(Arc::downgrade(&store)));
        if polled {
            assert!(task.as_mut().poll(&mut Context::from_waker(Waker::noop())).is_pending());
        }
        let changed = store.changed().unwrap();
        let _ = store.end(End::Stopping(Cause::Interrupt));
        drop(task);
        assert!(matches!(
            futures::FutureExt::now_or_never(changed),
            Some(Err(error)) if error.kind() == shukuzo_store::ErrorKind::Ended
        ));
        stopped(&store, &finalized);
    }

    let (_directory, store, finalized) = crate::tests::closing_store();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    let (release, held) = mpsc::sync_channel::<()>(0);
    let (started, began) = mpsc::sync_channel(0);
    let occupied = runtime.spawn_blocking(move || {
        started.send(()).unwrap();
        // reason: disconnection also releases the worker if an assertion fails.
        let _held = held.recv();
    });
    began.recv().unwrap();
    let mut tasks = sc_service::TaskManager::new(runtime.handle().clone(), None).unwrap();
    crate::service::spawn_closing(&mut tasks, Arc::clone(&store));
    let changed = store.changed().unwrap();
    let _ = store.end(End::Stopping(Cause::Interrupt));
    drop(tasks.into_task_registry());
    assert!(matches!(
        futures::FutureExt::now_or_never(changed),
        Some(Err(error)) if error.kind() == shukuzo_store::ErrorKind::Ended
    ));
    stopped(&store, &finalized);
    drop(release);
    runtime.block_on(occupied).unwrap();
}

/// The binary owns rayon's global pool, which wasmtime's parallel compilation reaches from any
/// thread outside a pool (`rayon-core-1.13.0/src/registry.rs:162,324-334`): once `global_pool`
/// has built it, a second owner is refused, and a thread outside every pool sees its width, the
/// machine's available parallelism.
#[test]
fn global_pool_has_an_owner() {
    shukuzo_test_utils::process::alone(|| {
        crate::service::global_pool().unwrap();
        assert!(rayon::ThreadPoolBuilder::new().build_global().is_err());
        assert_eq!(
            rayon::current_num_threads(),
            std::thread::available_parallelism().unwrap().get()
        );
    });
}

#[tokio::test]
async fn sql_planning_uses_the_received_pool() {
    let (_directory, store, _) = crate::tests::closing_store();
    let pool = crate::service::planning_pool().unwrap();
    let threads = Arc::new(parking_lot::Mutex::new(std::collections::BTreeSet::new()));
    let named_calls = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&threads);
    let named = Arc::clone(&named_calls);
    let worker = shukuzo_sql::session::control::PlanningWorker::new(move |job| {
        let observed = Arc::clone(&observed);
        let named = Arc::clone(&named);
        pool.spawn(move || {
            let thread = std::thread::current();
            if let Some(name) = thread.name()
                && name.starts_with("sql-plan-")
            {
                let _ = named.fetch_add(1, Ordering::SeqCst);
                let _ = observed.lock().insert((String::from(name), rayon::current_num_threads()));
            }
            job();
        });
    });
    let head = shukuzo_sql::session::Head::new(store).with_planning_worker(worker);
    for sql in
        ["SELECT 7 AS value", "SELECT number FROM blocks", "EXPLAIN SELECT number FROM blocks"]
    {
        let before = named_calls.load(Ordering::SeqCst);
        let session = head.session(None, 64 << 20).await.unwrap().unwrap();
        let batches = session
            .execute(sql, shukuzo_sql::ParamValues::List(Vec::new()))
            .await
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert!(batches.iter().map(|batch| batch.num_rows()).sum::<usize>() > 0, "{sql}");
        assert!(named_calls.load(Ordering::SeqCst) > before, "{sql}");
    }
    let threads = threads.lock();
    assert!(!threads.is_empty(), "no planning ran on the received pool");
    let parallelism = crate::service::P().unwrap().get();
    for (name, width) in threads.iter() {
        assert_eq!(*width, parallelism, "{name}");
    }
}

/// A store's closing runs on the closing pool of the pools a node gives it, whose threads, like
/// the state pool's, are named by their role and index, so `top -H`, a sampler or a panic message
/// attributes closing's work to closing and the closing width bounds it.
#[test]
fn closing_runs_on_the_closing_pool() {
    let pools = crate::service::pools().unwrap();
    let names = |pool: &rayon::ThreadPool| {
        pool.broadcast(|context| {
            (context.index(), std::thread::current().name().map(str::to_owned))
        })
    };
    let (state, closing) = (names(&pools.state), names(&pools.closing));
    let (_directory, store, _) = crate::tests::closing_store_over(pools);
    let (named, name) = mpsc::sync_channel(1);
    shukuzo_store::testing::before_close(&store, move || {
        named.send(std::thread::current().name().map(str::to_owned)).unwrap();
    });
    assert!(store.close().unwrap().is_some());
    let name = wait::receive("the closing worker publishes its thread name", &name).unwrap();
    assert!(
        name.as_deref().is_some_and(|name| name.starts_with("closing-")),
        "closing ran on {name:?}"
    );
    for (role, threads) in [("state", state), ("closing", closing)] {
        for (index, name) in threads {
            assert_eq!(name, Some(format!("{role}-{index}")));
        }
    }
}

/// The single authority of set `set_id` over the generated chain `warped` changes: the generated
/// chain's own for set 0, then that of seed `10 + set_id`.
pub(crate) fn authority(set_id: u64) -> sp_consensus_grandpa::AuthorityPair {
    let seed = match set_id {
        0 => generated::SEED,
        _ => [10 + u8::try_from(set_id).unwrap(); 32],
    };
    sp_consensus_grandpa::AuthorityPair::from_seed(&seed)
}

/// `header`'s justification by set `set_id`.
pub(crate) fn justify(
    header: &shukuzo_core::block::Header,
    set_id: u64,
) -> sp_consensus_grandpa::GrandpaJustification<shukuzo_core::block::Header> {
    justification::justification(header, core::slice::from_ref(&authority(set_id)), 1, set_id)
}

/// The store at `directory` over the generated chain finalized from genesis, and that chain's
/// genesis storage.
pub(crate) fn open(
    directory: &std::path::Path,
) -> (Arc<shukuzo_store::Store>, sp_storage::Storage) {
    let (chain, storage) = shukuzo_store::chain::Request::new(
        &generated::document(&[(generated::genesis().hash(), 0)]),
        &crate::tests::executor(),
        core::num::NonZeroU32::new(32),
    )
    .unwrap();
    let store = shukuzo_store::Store::open(
        directory,
        chain,
        Vec::new(),
        None,
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            pools: crate::tests::pools(),
            budgets: shukuzo_store::Budgets {
                cache_bytes: crate::service::CACHE_BYTES,
                open_files: crate::service::OPEN_FILES,
            },
        },
        None,
        &crate::tests::RANDOMNESS,
    )
    .unwrap();
    (store, storage)
}

/// A machine whose pools hold more threads than the descriptor budget's own share still opens a
/// store: the budget gives each pool thread its descriptor beside that share.
#[test]
fn pool_threads_beyond_the_descriptor_share_open_a_store() {
    let pool =
        |threads| Arc::new(rayon::ThreadPoolBuilder::new().num_threads(threads).build().unwrap());
    let threads = usize::try_from(crate::service::OPEN_FILES.get()).unwrap();
    let pools = shukuzo_store::Pools {
        state: pool(threads),
        closing: pool(crate::service::CLOSING_WORKERS),
        sync: shukuzo_store::sync::testing::observed,
    };
    let resources = crate::service::resources(pools, shukuzo_store::SeedableRandomState::fixed());
    let directory = shukuzo_test_utils::directory::scratch();
    let (chain, _) = shukuzo_store::chain::Request::new(
        &generated::document(&[(generated::genesis().hash(), 0)]),
        &crate::tests::executor(),
        core::num::NonZeroU32::new(32),
    )
    .unwrap();
    let _store = shukuzo_store::Store::open(
        directory.path(),
        chain,
        Vec::new(),
        None,
        resources,
        None,
        &crate::tests::RANDOMNESS,
    )
    .unwrap();
}

#[test]
fn existing_node_keys_use_both_sdk_file_encodings() {
    let directory = shukuzo_test_utils::directory::scratch();
    let path = directory.path().join("key");
    let config = NodeKeyConfig::Ed25519(Secret::File(path.clone()));
    for encoded in
        [&[0xAB; 32][..], b"aBAbABabaBAbABabaBAbABabaBAbABabaBAbABabaBAbABabaBAbABabaBAbABab"]
    {
        std::fs::write(&path, encoded).unwrap();
        let expected = config.clone().into_keypair().unwrap().secret().to_bytes();
        let key = crate::service::existing_node_key(&config).unwrap().unwrap();
        let NodeKeyConfig::Ed25519(Secret::Input(secret)) = key else {
            panic!("the existing key remains an input");
        };
        assert_eq!(secret.to_bytes(), expected);
        assert_eq!(expected, [0xAB; 32]);
        assert_eq!(std::fs::read(&path).unwrap(), encoded);
    }
}

#[test]
fn checking_an_absent_node_key_leaves_its_path_absent() {
    let directory = shukuzo_test_utils::directory::scratch();
    let path = directory.path().join("key");
    let config = NodeKeyConfig::Ed25519(Secret::File(path.clone()));
    assert!(crate::service::existing_node_key(&config).unwrap().is_none());
    assert!(!path.exists());
}

#[cfg(unix)]
#[test]
fn an_unresolved_node_key_link_refuses_preflight() {
    let directory = shukuzo_test_utils::directory::scratch();
    let path = directory.path().join("key");
    let target = directory.path().join("absent");
    std::os::unix::fs::symlink(&target, &path).unwrap();
    let config = NodeKeyConfig::Ed25519(Secret::File(path.clone()));
    let expected = config.clone().into_keypair().unwrap_err();
    let actual = crate::service::existing_node_key(&config).unwrap_err();
    assert_eq!(actual.kind(), expected.kind());
    assert_eq!(std::fs::read_link(&path).unwrap(), target);
    assert!(!target.exists());
}

/// The names each synchronization of a directory under `root` found, in order, recorded from
/// the observed synchronizations as the power-loss tests model stable storage.
type Synced = Arc<
    parking_lot::Mutex<Vec<(std::path::PathBuf, std::collections::BTreeSet<std::ffi::OsString>)>>,
>;

fn recorded(root: &std::path::Path) -> (Synced, shukuzo_store::sync::testing::Observing) {
    let synced = Synced::default();
    let observer: shukuzo_store::sync::testing::Observer = {
        let synced = Arc::clone(&synced);
        Arc::new(move |file, path, _| {
            if file.metadata().unwrap().is_dir() {
                let names = std::fs::read_dir(path)
                    .unwrap()
                    .map(|entry| entry.unwrap().file_name())
                    .collect();
                synced.lock().push((path.to_path_buf(), names));
            }
        })
    };
    (synced, shukuzo_store::sync::testing::observe(root, observer))
}

/// Whether the name `name` in `directory` survives power loss: the last synchronization of
/// `directory` held it.
fn durable(synced: &Synced, directory: &std::path::Path, name: &str) -> bool {
    synced
        .lock()
        .iter()
        .rev()
        .find(|(held, _)| held == directory)
        .is_some_and(|(_, names)| names.contains(std::ffi::OsStr::new(name)))
}

/// A first start at a fresh base path makes the directories down to the store's, and once it
/// returns every name on the store's path survives the loss of what was not synchronized.
#[test]
fn a_fresh_base_path_and_its_store_survive_power_loss() {
    let directory = shukuzo_test_utils::directory::scratch();
    let root = std::fs::canonicalize(directory.path()).unwrap();
    let base = root.join("base");
    let data = base.join("chains").join("generated");
    let (synced, _observing) = recorded(&root);
    crate::service::data_directories(&base, &data, shukuzo_store::sync::testing::observed).unwrap();
    let (store, _) = open(&crate::service::store_directory(&data));
    drop(store);
    let mut parent = root;
    for name in ["base", "chains", "generated", "store", "store.redb"] {
        assert!(durable(&synced, &parent, name), "{name} in {}", parent.display());
        parent = parent.join(name);
    }
}

/// A start after one that made the directories and stopped before synchronizing them
/// synchronizes every directory below the base path, and leaves the existing base path's parent
/// alone.
#[test]
fn a_start_after_an_interrupted_one_synchronizes_every_directory() {
    let directory = shukuzo_test_utils::directory::scratch();
    let root = std::fs::canonicalize(directory.path()).unwrap();
    let base = root.join("base");
    let data = base.join("chains").join("generated");
    std::fs::create_dir_all(&data).unwrap();
    let (synced, _observing) = recorded(&root);
    crate::service::data_directories(&base, &data, shukuzo_store::sync::testing::observed).unwrap();
    assert!(durable(&synced, &base, "chains"));
    assert!(durable(&synced, &base.join("chains"), "generated"));
    assert!(synced.lock().iter().any(|(held, _)| *held == data));
    assert!(!synced.lock().iter().any(|(held, _)| *held == root), "the base path's parent");
}

/// A name below the base path that is a file is refused by its path, and nothing is made behind
/// it; one that is a link to a directory is followed, and each directory is synchronized by the
/// name the data path gives it. A base path that is a link is followed.
#[test]
fn a_data_path_component_is_followed_to_a_directory_and_otherwise_refused_by_its_path() {
    let directory = shukuzo_test_utils::directory::scratch();
    let root = std::fs::canonicalize(directory.path()).unwrap();
    let elsewhere = root.join("elsewhere");
    std::fs::create_dir(&elsewhere).unwrap();
    let base = root.join("base");
    std::fs::create_dir(&base).unwrap();
    let chains = base.join("chains");
    std::fs::write(&chains, b"file").unwrap();
    let data = chains.join("generated");
    let refused =
        crate::service::data_directories(&base, &data, shukuzo_store::sync::testing::observed)
            .unwrap_err();
    assert_eq!(refused.kind(), std::io::ErrorKind::NotADirectory);
    assert!(refused.to_string().contains(&chains.display().to_string()), "{refused}");
    std::fs::remove_file(&chains).unwrap();
    std::os::unix::fs::symlink(&elsewhere, &chains).unwrap();
    let (synced, _observing) = recorded(&root);
    crate::service::data_directories(&base, &data, shukuzo_store::sync::testing::observed).unwrap();
    assert!(elsewhere.join("generated").is_dir());
    assert!(durable(&synced, &chains, "generated"), "the link synchronized by its name");
    assert!(synced.lock().iter().any(|(held, _)| *held == data));
    assert!(!synced.lock().iter().any(|(held, _)| *held == elsewhere), "by the link's target");
    let linked = root.join("linked");
    std::os::unix::fs::symlink(&elsewhere, &linked).unwrap();
    crate::service::data_directories(
        &linked,
        &linked.join("chains"),
        shukuzo_store::sync::testing::observed,
    )
    .unwrap();
    assert!(elsewhere.join("chains").is_dir());
}

/// A data path that is not under the base path is refused before the missing base path is made.
#[test]
fn a_data_path_outside_the_base_path_leaves_the_base_path_missing() {
    let directory = shukuzo_test_utils::directory::scratch();
    let root = std::fs::canonicalize(directory.path()).unwrap();
    let base = root.join("base");
    let data = root.join("elsewhere").join("chains");
    let (synced, _observing) = recorded(&root);
    let refused =
        crate::service::data_directories(&base, &data, shukuzo_store::sync::testing::observed)
            .unwrap_err();
    assert_eq!(refused.kind(), std::io::ErrorKind::InvalidInput);
    assert!(refused.to_string().contains(&data.display().to_string()), "{refused}");
    assert!(!base.exists(), "{refused}");
    assert_eq!(std::fs::read_dir(&root).unwrap().count(), 0, "{refused}");
    assert!(synced.lock().is_empty(), "{:?}", synced.lock());
}

/// A data path that leaves the base path through a parent component is refused, and nothing in
/// or outside the base path is made or synchronized.
#[test]
fn a_data_path_with_a_parent_component_is_refused_before_anything_is_made() {
    let directory = shukuzo_test_utils::directory::scratch();
    let root = std::fs::canonicalize(directory.path()).unwrap();
    let base = root.join("base");
    let data = base.join("..").join("escape").join("chains");
    let (synced, _observing) = recorded(&root);
    let refused =
        crate::service::data_directories(&base, &data, shukuzo_store::sync::testing::observed)
            .unwrap_err();
    assert_eq!(refused.kind(), std::io::ErrorKind::InvalidInput);
    assert!(refused.to_string().contains(&data.display().to_string()), "{refused}");
    assert_eq!(std::fs::read_dir(&root).unwrap().count(), 0, "{refused}");
    assert!(synced.lock().is_empty(), "{:?}", synced.lock());
}

/// A level of the data path that is a link to nothing is refused by its name before anything is
/// made or synchronized.
#[test]
fn a_dangling_data_path_component_is_refused_before_anything_is_made() {
    let directory = shukuzo_test_utils::directory::scratch();
    let root = std::fs::canonicalize(directory.path()).unwrap();
    let base = root.join("base");
    std::fs::create_dir(&base).unwrap();
    let chains = base.join("chains");
    std::os::unix::fs::symlink(root.join("absent"), &chains).unwrap();
    let (synced, _observing) = recorded(&root);
    let refused = crate::service::data_directories(
        &base,
        &chains.join("generated"),
        shukuzo_store::sync::testing::observed,
    )
    .unwrap_err();
    let expected = format!("{} is a link whose target is missing", chains.display());
    assert!(refused.to_string().contains(&expected), "{refused}");
    assert!(!root.join("absent").exists(), "{refused}");
    assert!(synced.lock().is_empty(), "{:?}", synced.lock());
}

/// A fresh data path whose last level is spelled with a trailing `.` is made level by level.
#[test]
fn a_fresh_data_path_ending_in_a_dot_is_made() {
    let directory = shukuzo_test_utils::directory::scratch();
    let root = std::fs::canonicalize(directory.path()).unwrap();
    let base = root.join("base");
    let data = base.join("chains").join("generated").join(".");
    crate::service::data_directories(&base, &data, shukuzo_store::sync::testing::observed).unwrap();
    assert!(base.join("chains").join("generated").is_dir());
}

/// A base path that is a link to nothing is refused by its name however its spelling ends, by
/// the read-only check and before anything is made.
#[test]
fn a_dangling_base_path_is_refused_whatever_its_spelling_ends_with() {
    let directory = shukuzo_test_utils::directory::scratch();
    let root = std::fs::canonicalize(directory.path()).unwrap();
    let linked = root.join("base");
    std::os::unix::fs::symlink(root.join("absent"), &linked).unwrap();
    let (synced, _observing) = recorded(&root);
    for base in [root.join("base/"), root.join("base").join(".")] {
        let data = base.join("chains");
        let expected = format!("{} is a link whose target is missing", linked.display());
        let checked = crate::service::data_path(&base, &data).unwrap_err();
        assert!(checked.to_string().contains(&expected), "{}: {checked}", base.display());
        let refused =
            crate::service::data_directories(&base, &data, shukuzo_store::sync::testing::observed)
                .unwrap_err();
        assert!(refused.to_string().contains(&expected), "{}: {refused}", base.display());
    }
    assert!(!root.join("absent").exists());
    assert!(synced.lock().is_empty(), "{:?}", synced.lock());
}

/// A missing base path whose own parent is missing is refused by its path and its cause.
#[test]
fn a_base_path_without_a_parent_is_refused_by_its_path() {
    let directory = shukuzo_test_utils::directory::scratch();
    let base = directory.path().join("absent").join("base");
    let refused = crate::service::data_directories(
        &base,
        &base.join("chains"),
        shukuzo_store::sync::testing::observed,
    )
    .unwrap_err();
    assert_eq!(refused.kind(), std::io::ErrorKind::NotFound);
    assert!(refused.to_string().contains(&base.display().to_string()), "{refused}");
    assert!(!directory.path().join("absent").exists());
}

/// The configuration of a node of the generated chain at the base path `base`, whose chain
/// document is written in `directory`, and that document.
fn configured(
    directory: &std::path::Path,
    base: &std::path::Path,
) -> (sc_service::Configuration, Vec<u8>) {
    let document = generated::document(&[(generated::genesis().hash(), 0)]);
    (configured_over(directory, base, &document, "--sync=full"), document)
}

/// The configuration of a node of the chain `document`, written in `directory`, at the base path
/// `base` with the sync mode argument `sync`.
fn configured_over(
    directory: &std::path::Path,
    base: &std::path::Path,
    document: &[u8],
    sync: &str,
) -> sc_service::Configuration {
    let path = directory.join("chain.json");
    std::fs::write(&path, document).unwrap();
    let cli = crate::cli::Cli::try_from_iter([
        "shukuzo",
        "--chain",
        path.to_str().unwrap(),
        "--base-path",
        base.to_str().unwrap(),
        "--no-prometheus",
        sync,
    ])
    .unwrap();
    crate::cli::configuration(&cli, tokio::runtime::Handle::current()).unwrap()
}

/// The store a start under `config` opens or creates, or the text of its refusal.
fn started(
    config: &sc_service::Configuration,
    document: &[u8],
) -> Result<Arc<shukuzo_store::Store>, String> {
    started_over(config, document, crate::tests::pools())
}

/// The store a start under `config` opens or creates over `pools`, or the text of its refusal.
fn started_over(
    config: &sc_service::Configuration,
    document: &[u8],
    pools: shukuzo_store::Pools,
) -> Result<Arc<shukuzo_store::Store>, String> {
    let (chain, _) = crate::service::chain(config, document, None, None).unwrap();
    crate::service::open(
        config,
        chain,
        shukuzo_store::pruning::Request::default(),
        crate::service::resources(pools, shukuzo_store::SeedableRandomState::fixed()),
        &crate::tests::RANDOMNESS,
    )
    .map(|(store, _)| store)
    .map_err(|refused| refused.to_string())
}

/// A store moved out of the base path and reached again through a durable link at a lower
/// component of its data path starts.
#[tokio::test]
async fn a_store_behind_a_link_below_the_base_path_starts() {
    let directory = shukuzo_test_utils::directory::scratch();
    let root = std::fs::canonicalize(directory.path()).unwrap();
    let base = root.join("base");
    let (config, document) = configured(&root, &base);
    let head = started(&config, &document).unwrap().head();
    let chains = config.data_path.parent().unwrap().to_path_buf();
    let moved = root.join("moved");
    std::fs::rename(&chains, &moved).unwrap();
    std::os::unix::fs::symlink(&moved, &chains).unwrap();
    shukuzo_store::sync::directory(shukuzo_store::sync::issue, &base);
    let store = started(&config, &document).unwrap();
    assert_eq!(store.head(), head);
    assert!(std::fs::symlink_metadata(&chains).unwrap().is_symlink());
}

/// A creating start whose data path passes through a file below the base path is refused by that
/// file's path.
#[tokio::test]
async fn a_creating_start_names_the_data_path_file_by_its_path() {
    let directory = shukuzo_test_utils::directory::scratch();
    let root = std::fs::canonicalize(directory.path()).unwrap();
    let base = root.join("base");
    std::fs::create_dir(&base).unwrap();
    let (config, document) = configured(&root, &base);
    let chains = config.data_path.parent().unwrap();
    std::fs::write(chains, b"file").unwrap();
    let Err(refused) = started(&config, &document) else { panic!("a start through a file") };
    let expected = format!("{} is not a directory", chains.display());
    assert!(refused.to_string().contains(&expected), "{refused}");
}

/// A start whose runtime overrides cannot be read is refused before any directory is made.
#[tokio::test]
async fn unreadable_runtime_overrides_refuse_a_start_before_any_directory_is_made() {
    let directory = shukuzo_test_utils::directory::scratch();
    let root = std::fs::canonicalize(directory.path()).unwrap();
    let base = root.join("base");
    let (mut config, document) = configured(&root, &base);
    config.wasm_runtime_overrides = Some(root.join("absent"));
    let Err(refused) = started(&config, &document) else { panic!("a start without overrides") };
    assert!(!base.exists(), "{refused}");
}

/// A start whose runtime override does not compile, or whose two pools are one, is refused before
/// any directory is made.
#[tokio::test]
async fn refused_store_inputs_leave_no_directory() {
    let directory = shukuzo_test_utils::directory::scratch();
    let root = std::fs::canonicalize(directory.path()).unwrap();
    let base = root.join("base");
    let overrides = root.join("overrides");
    std::fs::create_dir(&overrides).unwrap();
    std::fs::write(overrides.join("broken.wasm"), b"not a runtime").unwrap();
    let (mut config, document) = configured(&root, &base);
    config.wasm_runtime_overrides = Some(overrides);
    let Err(refused) = started(&config, &document) else { panic!("a start over a broken runtime") };
    assert!(!base.exists(), "{refused}");
    let (config, document) = configured(&root, &base);
    let mut pools = crate::tests::pools();
    pools.closing = Arc::clone(&pools.state);
    let Err(refused) = started_over(&config, &document, pools) else { panic!("one pool twice") };
    assert!(!base.exists(), "{refused}");
}

/// A full-sync start of an existing store that holds no head, on a chain whose first hard fork is
/// not genesis, is refused before the store opens for writing or anything is synchronized.
#[tokio::test]
async fn a_full_sync_refusal_of_a_store_without_a_head_precedes_its_open() {
    let directory = shukuzo_test_utils::directory::scratch();
    let root = std::fs::canonicalize(directory.path()).unwrap();
    let base = root.join("base");
    let genesis = generated::genesis();
    let first = history::header(1, genesis.hash(), genesis.state_root);
    let document = generated::document(&[(first.hash(), 1)]);
    let config = configured_over(&root, &base, &document, "--sync=warp");
    drop(started(&config, &document).unwrap());
    let config = configured_over(&root, &base, &document, "--sync=full");
    let (synced, _observing) = recorded(&root);
    let Err(refused) = started(&config, &document) else { panic!("a full sync without a head") };
    assert!(refused.contains("--sync full follows GRANDPA from genesis"), "{refused}");
    assert!(synced.lock().is_empty(), "{:?}", synced.lock());
}

/// A start whose keystore path is a file, or holds the earlier generational layout, is refused
/// before any directory is made.
#[tokio::test]
async fn an_unusable_keystore_refuses_a_start_before_any_directory_is_made() {
    let directory = shukuzo_test_utils::directory::scratch();
    let root = std::fs::canonicalize(directory.path()).unwrap();
    let base = root.join("base");
    let file = root.join("keystore-file");
    std::fs::write(&file, b"file").unwrap();
    let layout = root.join("keystore");
    std::fs::create_dir(&layout).unwrap();
    std::fs::write(layout.join("HEAD"), b"").unwrap();
    for (path, expected) in
        [(file, "keystore path must be a directory"), (layout, "has the generational layout")]
    {
        let (mut config, document) = configured(&root, &base);
        config.keystore = sc_service::config::KeystoreConfig::Path { path, password: None };
        let Err(refused) = started(&config, &document) else { panic!("a start over the keystore") };
        assert!(refused.contains(expected), "{refused}");
        assert!(!base.exists(), "{refused}");
    }
}

/// A file where a new store's executor cache goes is refused before the store is created.
#[tokio::test]
async fn an_obstructed_executor_cache_refuses_a_start_before_the_store_is_created() {
    let directory = shukuzo_test_utils::directory::scratch();
    let root = std::fs::canonicalize(directory.path()).unwrap();
    let base = root.join("base");
    let (config, document) = configured(&root, &base);
    std::fs::create_dir_all(&config.data_path).unwrap();
    std::fs::write(config.data_path.join("executor"), b"file").unwrap();
    let Err(refused) = started(&config, &document) else { panic!("a start over the cache") };
    assert!(!crate::service::store_directory(&config.data_path).exists(), "{refused}");
}

/// A creating start whose base path cannot be made reports the node's own error for it, the path
/// and its cause, rather than a store's.
#[tokio::test]
async fn a_base_path_that_cannot_be_made_is_refused_by_the_node() {
    let directory = shukuzo_test_utils::directory::scratch();
    let root = std::fs::canonicalize(directory.path()).unwrap();
    let base = root.join("absent").join("base");
    let (config, document) = configured(&root, &base);
    let Err(refused) = started(&config, &document) else { panic!("a start without a parent") };
    assert!(refused.contains(&format!("{}: ", base.display())), "{refused}");
    assert!(!refused.contains("is not created"), "{refused}");
}

/// Head runtime warmup asks for the best block runtime under the cache key that opening the store
/// prepared, for both default and custom `:heappages`, skips genesis and substituted runtimes, and
/// releases its store reference before compilation.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn head_runtime_warmup_reuses_the_opened_cache_key_and_skips_genesis_or_substitutes() {
    use parity_scale_codec::Encode as _;
    use sc_client_api::{CallExecutor as _, ExecutorProvider as _};
    use sp_runtime::traits::{BlakeTwo256, Hash as _};
    use sp_storage::StateVersion;
    use sp_storage::well_known_keys::{CODE, HEAP_PAGES};
    use tracing_subscriber::layer::SubscriberExt as _;

    #[derive(Clone, Default)]
    struct PreparedCount(Arc<AtomicUsize>);

    impl tracing::field::Visit for PreparedCount {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn core::fmt::Debug) {
            if field.name() == "message"
                && format!("{value:?}").starts_with("Prepared new runtime version ")
            {
                let _ = self.0.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for PreparedCount {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _: tracing_subscriber::layer::Context<'_, S>,
        ) {
            if event.metadata().target() == "wasm-runtime" {
                event.record(&mut self.clone());
            }
        }
    }

    let second = generated::versioned(2, &[]);
    let first = generated::versioned(1, &[(CODE, &second)]);
    for heap_pages in [None, Some(1024_u64)] {
        let encoded_pages = heap_pages.map(|pages| pages.encode());
        let state = |code: &[u8]| {
            core::iter::once((CODE.to_vec(), code.to_vec()))
                .chain(encoded_pages.as_ref().map(|pages| (HEAP_PAGES.to_vec(), pages.clone())))
                .collect::<Vec<_>>()
        };
        let genesis = history::header(
            0,
            sp_core::H256::zero(),
            BlakeTwo256::trie_root(state(&first), StateVersion::V1),
        );
        let document = serde_json::to_vec(&shukuzo_test_support::spec::document(
            "warmup-test",
            state(&first),
            &[shukuzo_test_support::spec::fork(0, (genesis.hash(), 0))],
        ))
        .unwrap();
        let directory = shukuzo_test_utils::directory::scratch();
        let root = std::fs::canonicalize(directory.path()).unwrap();
        let base = root.join("base");
        let config = configured_over(&root, &base, &document, "--sync=full");
        let (chain, storage) =
            crate::service::chain(&config, &document, None, core::num::NonZeroU32::new(32))
                .unwrap();
        let (store, _) = crate::service::open(
            &config,
            chain,
            shukuzo_store::pruning::Request::default(),
            crate::service::resources(
                crate::tests::pools(),
                shukuzo_store::SeedableRandomState::fixed(),
            ),
            &crate::tests::RANDOMNESS,
        )
        .unwrap();
        let partial =
            crate::service::new_partial(&config, Arc::clone(&store), storage, None).unwrap();
        assert!(crate::service::head_runtime(&store).is_none(), "genesis is not warmed");
        assert!(partial.parts.genesis.top.contains_key(CODE));

        let header = history::header(
            1,
            genesis.hash(),
            BlakeTwo256::trie_root(state(&second), StateVersion::V1),
        );
        let mut block = BlockImportParams::new(sp_consensus::BlockOrigin::File, header.clone());
        block.body = Some(Vec::new());
        block.finalized = true;
        block.fork_choice = Some(ForkChoiceStrategy::Custom(true));
        let _ = partial.parts.client.import_block(block).await.unwrap();
        drop(partial.parts);
        shukuzo_test_support::service::shutdown(partial.task_manager).await;
        drop(store);

        // Reopen with a fresh executor. Opening prepares the code of the finalized head.
        let config = configured_over(&root, &base, &document, "--sync=full");
        let (chain, storage) =
            crate::service::chain(&config, &document, None, core::num::NonZeroU32::new(32))
                .unwrap();
        let (store, _) = crate::service::open(
            &config,
            chain,
            shukuzo_store::pruning::Request::default(),
            crate::service::resources(
                crate::tests::pools(),
                shukuzo_store::SeedableRandomState::fixed(),
            ),
            &crate::tests::RANDOMNESS,
        )
        .unwrap();
        let partial =
            crate::service::new_partial(&config, Arc::clone(&store), storage, None).unwrap();
        let prepared = PreparedCount::default();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_subscriber::EnvFilter::new("wasm-runtime=debug"))
            .with(prepared.clone());
        let dispatch = tracing::Dispatch::new(subscriber);
        let _tracing = tracing::dispatcher::set_default(&dispatch);

        let target = crate::service::head_runtime(&store).expect("head at height 1 is warmed");
        assert_eq!(target.heap_pages, heap_pages);
        crate::service::warm_runtime(target);
        assert_eq!(
            prepared.0.load(Ordering::Relaxed),
            0,
            "warmup finds the runtime opening prepared"
        );
        let version = partial.parts.client.executor().runtime_version(header.hash()).unwrap();
        assert_eq!(version.spec_version, 2);
        assert_eq!(
            prepared.0.load(Ordering::Relaxed),
            0,
            "the client runs the runtime opening prepared without recompiling"
        );
        drop(partial.parts);
        shukuzo_test_support::service::shutdown(partial.task_manager).await;
        drop(store);
    }

    // Substituted head code is already compiled by LocalCallExecutor and skipped by warmup.
    let state = |code: &[u8]| vec![(CODE.to_vec(), code.to_vec())];
    let genesis = history::header(
        0,
        sp_core::H256::zero(),
        BlakeTwo256::trie_root(state(&first), StateVersion::V1),
    );
    let mut document = shukuzo_test_support::spec::document(
        "warmup-sub",
        state(&first),
        &[shukuzo_test_support::spec::fork(0, (genesis.hash(), 0))],
    );
    document["codeSubstitutes"] = serde_json::json!({
        "1": format!("0x{}", hex::encode(&second)),
    });
    let document = serde_json::to_vec(&document).unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let root = std::fs::canonicalize(directory.path()).unwrap();
    let base = root.join("base");
    let config = configured_over(&root, &base, &document, "--sync=full");
    let (chain, storage) =
        crate::service::chain(&config, &document, None, core::num::NonZeroU32::new(32)).unwrap();
    let (store, _) = crate::service::open(
        &config,
        chain,
        shukuzo_store::pruning::Request::default(),
        crate::service::resources(
            crate::tests::pools(),
            shukuzo_store::SeedableRandomState::fixed(),
        ),
        &crate::tests::RANDOMNESS,
    )
    .unwrap();
    let partial = crate::service::new_partial(&config, Arc::clone(&store), storage, None).unwrap();
    let header = history::header(
        1,
        genesis.hash(),
        BlakeTwo256::trie_root(state(&second), StateVersion::V1),
    );
    let mut block = BlockImportParams::new(sp_consensus::BlockOrigin::File, header);
    block.body = Some(Vec::new());
    block.finalized = true;
    block.fork_choice = Some(ForkChoiceStrategy::Custom(true));
    let _ = partial.parts.client.import_block(block).await.unwrap();
    assert!(crate::service::head_runtime(&store).is_none(), "substituted head runtime is skipped");
    drop(partial.parts);
    shukuzo_test_support::service::shutdown(partial.task_manager).await;
}

/// A queued warmup task releases its weak reference so dropping the store does not wait on it.
#[test]
fn runtime_warmup_releases_store_when_queued() {
    let (_directory, store, _) = crate::tests::closing_store();
    let weak = Arc::downgrade(&store);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    let (release, stopped) = mpsc::sync_channel::<()>(0);
    let (started, began) = mpsc::sync_channel(0);
    let occupied = runtime.spawn_blocking(move || {
        started.send(()).unwrap();
        let _stopped = wait::receive("the occupied blocking worker is released", &stopped);
    });
    wait::receive("the blocking worker starts", &began).unwrap();
    let tasks = sc_service::TaskManager::new(runtime.handle().clone(), None).unwrap();
    crate::service::spawn_runtime_warmup(&tasks.spawn_handle(), &store);
    drop(store);
    assert!(weak.upgrade().is_none(), "queued warmup must not keep the store open");
    drop(tasks);
    drop(release);
    runtime.block_on(wait::completed("the occupied blocking worker ends", occupied)).unwrap();
}
