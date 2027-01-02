use core::future::Future as _;
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use core::task::{Context, Waker};
use std::sync::{Arc, mpsc};

use futures::{FutureExt as _, StreamExt as _};
use jsonrpsee::core::server::Subscription;
use parity_scale_codec::Encode as _;
use sc_client_api::{
    BlockBackend as _, CallExecutor as _, ExecutorProvider as _, Finalizer as _,
    HeaderBackend as _, PreCommitActions as _,
};
use sc_consensus::{
    BlockImport as _, BlockImportParams, ForkChoiceStrategy, ImportResult, StateAction,
};
use sc_network::config::{NodeKeyConfig, Secret, SyncMode};
use sc_rpc_spec_v2::chain_head::{ChainHead, ChainHeadApiServer as _};
use sc_rpc_spec_v2::transaction::{TransactionBroadcast, TransactionBroadcastApiServer as _};
use sc_transaction_pool_api::{ChainEvent, MaintainedTransactionPool as _, TransactionPool as _};
use serde_json::{Value, json};
use shukuzo_store::{Cause, End};
use shukuzo_test_support::{generated, history, justification};
use shukuzo_test_utils::wait;
use sp_consensus::{Environment as _, Proposer as _};
use sp_core::Pair as _;
use sp_core::traits::{SpawnEssentialNamed as _, SpawnNamed as _};
use sp_inherents::InherentDataProvider as _;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::Backend as _;
use sp_storage::{StateVersion, well_known_keys};
use tracing_subscriber::layer::SubscriberExt as _;

#[tokio::test]
async fn an_authority_can_follow_finality_without_voting() {
    let keys: sp_keystore::KeystorePtr = Arc::new(sp_keystore::testing::MemoryKeystore::new());
    for (flags, votes) in [(&["--validator"][..], true), (&["--validator", "--no-grandpa"], false)]
    {
        let (_, config) = crate::tests::configured(&generated::document(&[]), flags);
        assert!(config.role.is_authority());
        assert_eq!(crate::service::voter_keystore(&config, &keys).is_some(), votes);
    }
}

/// The SDK sets Queued before pre-commit actions. The private prepared importer returns that
/// result without execution while the client still owns its import lock.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prepared_import_skips_queued_without_import_existing() {
    let directory = shukuzo_test_utils::directory::scratch();
    let document = generated::document(&[(generated::genesis().hash(), 0)]);
    let path = directory.path().join("chain.json");
    std::fs::write(&path, &document).unwrap();
    let (_, mut config) = crate::tests::configured(
        &document,
        &[
            "--chain",
            path.to_str().unwrap(),
            "--base-path",
            directory.path().to_str().unwrap(),
            "--no-prometheus",
        ],
    );
    config.network.sync_mode = SyncMode::Full;
    let (store, storage) = open(&directory.path().join("store"));
    let partial = crate::service::new_partial(&config, Arc::clone(&store), storage).unwrap();
    let (grandpa, _) = sc_consensus_grandpa::block_import(
        Arc::clone(&partial.parts.client),
        crate::service::GRANDPA_JUSTIFICATION_PERIOD,
        &partial.parts.client,
        sc_consensus::LongestChain::new(Arc::clone(&store)),
        None,
        None,
    )
    .unwrap();
    let (import, _) = crate::prepared::Import::try_new(
        crate::service::client_config(&config, store.chain()),
        &store,
        Arc::clone(&partial.parts.client),
        grandpa,
    )
    .unwrap();
    let import = Arc::new(import);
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
                let before = shukuzo_store::sync::testing::counts(&owned);
                assert_eq!(
                    import
                        .import_block(block)
                        .now_or_never()
                        .expect("a queued import completes without waiting")
                        .unwrap(),
                    ImportResult::AlreadyInChain
                );
                let after = shukuzo_store::sync::testing::counts(&owned);
                assert_eq!(
                    (after.root_requests, after.root_updates),
                    (before.root_requests, before.root_updates),
                    "a queued import must not request or compute a state root"
                );
                assert_eq!(after.root_results_held, 0);
                assert_eq!(after.active_preparations, 0);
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
        (partial.parts.link, partial.parts.consensus),
    ));
    shukuzo_test_support::service::shutdown(partial.task_manager).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_tasks_release_registered_and_stopped_owners() {
    let owner = Arc::new(());
    let mut manager =
        sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
    let startup = crate::service::Startup::new(&mut manager, Arc::default());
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
    // The queue polls a pending commit again only after its waker fires.
    let mut commits = futures::stream::FuturesUnordered::new();
    commits.push(store.changed().unwrap());
    assert!(commits.next().now_or_never().is_none());
    crate::tests::store_mode(directory.path(), 0o555);
    let mut task = Box::pin(crate::service::closing(Arc::downgrade(&store)));
    let mut context = Context::from_waker(Waker::noop());
    assert!(task.as_mut().poll(&mut context).is_ready());
    assert!(
        matches!(commits.next().now_or_never(), Some(Some(Err(_)))),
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
    assert!(held(shukuzo_store::testing::commit_empty(&store, &finalized).unwrap_err()));
    drop(task);
    assert!(held(shukuzo_store::testing::commit_empty(&store, &finalized).unwrap_err()));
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
        let error = shukuzo_store::testing::commit_empty(&store, &finalized).unwrap_err();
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
        matches!(shukuzo_store::testing::commit_empty(&caller, &finalized), Err(error) if error.kind() == shukuzo_store::ErrorKind::Backend),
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
        shukuzo_store::testing::commit_empty(store, finalized).unwrap();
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

/// A thread outside any pool sees the width set by the binary, and a second owner is refused.
#[test]
fn global_pool_has_an_owner() {
    shukuzo_test_utils::process::alone(|| {
        #[expect(
            clippy::disallowed_methods,
            reason = "the isolated test process owns its global pool like the binary"
        )]
        let cpus = std::thread::available_parallelism().unwrap();
        crate::service::global_pool(cpus).unwrap();
        assert!(rayon::ThreadPoolBuilder::new().build_global().is_err());
        assert_eq!(rayon::current_num_threads(), cpus.get());
    });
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

/// `header`'s justification by set `set_id`, whose authority votes for a child of `header` too, as
/// block `number`.
pub(crate) fn justify_with_child(
    header: &shukuzo_core::block::Header,
    set_id: u64,
    number: u32,
) -> sp_consensus_grandpa::GrandpaJustification<shukuzo_core::block::Header> {
    let child = history::child(header, header.state_root);
    let mut proof = justify(header, set_id);
    let mut vote = proof.commit.precommits[0].clone();
    vote.precommit.target_hash = child.hash();
    vote.precommit.target_number = number;
    let payload = sp_consensus_grandpa::localized_payload(
        proof.round,
        set_id,
        &sp_consensus_grandpa::Message::<shukuzo_core::block::Header>::Precommit(
            vote.precommit.clone(),
        ),
    );
    vote.signature = authority(set_id).sign(&payload).into();
    proof.commit.precommits.push(vote);
    proof.votes_ancestries.push(child);
    proof
}

/// The store at `directory` over the generated chain finalized from genesis, and that chain's
/// genesis storage.
pub(crate) fn open(
    directory: &std::path::Path,
) -> (Arc<shukuzo_store::Store>, shukuzo_store::genesis::Rooted) {
    let document = generated::document(&[(generated::genesis().hash(), 0)]);
    let (chain, storage) = shukuzo_store::chain::Request::try_from_input(
        shukuzo_store::chain::input::Input::read(document.as_slice()).unwrap(),
        &shukuzo_test_support::runtime::executor(),
        core::num::NonZeroU32::new(32),
        None,
    )
    .unwrap();
    let store = shukuzo_store::testing::open(
        directory,
        chain,
        None,
        shukuzo_store::sync::testing::observed,
    );
    (store, storage)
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
    let mut parent = root.clone();
    for name in ["base", "chains", "generated", "store", "store.redb"] {
        assert!(durable(&synced, &parent, name), "{name} in {}", parent.display());
        parent = parent.join(name);
    }
    let dotted = root.join("dotted");
    let data = dotted.join("chains").join("generated");
    crate::service::data_directories(
        &dotted,
        &data.join("."),
        shukuzo_store::sync::testing::observed,
    )
    .unwrap();
    assert!(data.is_dir());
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
#[tokio::test]
async fn a_data_path_component_is_followed_to_a_directory_and_otherwise_refused_by_its_path() {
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
    let (config, document) = configured(&root, &base);
    let Err(refused) = started(&config, &document) else { panic!("a start through a file") };
    let expected = format!("{} is not a directory", chains.display());
    assert!(refused.clone().contains(&expected), "{refused}");
    std::fs::remove_file(&chains).unwrap();
    std::os::unix::fs::symlink(root.join("absent"), &chains).unwrap();
    let (synced, _observing) = recorded(&root);
    let refused =
        crate::service::data_directories(&base, &data, shukuzo_store::sync::testing::observed)
            .unwrap_err();
    let expected = format!("{} is a link whose target is missing", chains.display());
    assert!(refused.to_string().contains(&expected), "{refused}");
    assert!(!root.join("absent").exists(), "{refused}");
    assert!(synced.lock().is_empty(), "{:?}", synced.lock());
    std::fs::remove_file(&chains).unwrap();
    std::os::unix::fs::symlink(&elsewhere, &chains).unwrap();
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
#[tokio::test]
async fn a_base_path_without_a_parent_is_refused_by_its_path() {
    let directory = shukuzo_test_utils::directory::scratch();
    let root = std::fs::canonicalize(directory.path()).unwrap();
    let base = root.join("absent").join("base");
    let refused = crate::service::data_directories(
        &base,
        &base.join("chains"),
        shukuzo_store::sync::testing::observed,
    )
    .unwrap_err();
    assert_eq!(refused.kind(), std::io::ErrorKind::NotFound);
    assert!(refused.to_string().contains(&base.display().to_string()), "{refused}");
    assert!(!root.join("absent").exists());
    let (config, document) = configured(&root, &base);
    let Err(refused) = started(&config, &document) else { panic!("a start without a parent") };
    assert!(refused.contains(&format!("{}: ", base.display())), "{refused}");
    assert!(!refused.contains("is not created"), "{refused}");
}

/// A default base path whose parents do not exist yet creates and synchronizes every missing
/// directory from the nearest existing ancestor down, while still refusing files and dangling
/// links along the way.
#[test]
fn default_base_root_creates_missing_parents_and_refuses_bad_ancestors() {
    let directory = shukuzo_test_utils::directory::scratch();
    let root = std::fs::canonicalize(directory.path()).unwrap();
    let base = root.join(".local").join("share").join("shukuzo");
    let data = base.join("chains").join("generated");
    let (synced, _observing) = recorded(&root);
    let resolved = crate::service::default_base_root(&base).unwrap();
    assert_eq!(resolved, root.join(".local"));
    crate::service::data_path(&resolved, &data).unwrap();
    crate::service::data_directories(&resolved, &data, shukuzo_store::sync::testing::observed)
        .unwrap();
    let mut parent = root.clone();
    for name in [".local", "share", "shukuzo", "chains", "generated"] {
        assert!(durable(&synced, &parent, name), "{name} in {}", parent.display());
        parent = parent.join(name);
    }
    assert_eq!(crate::service::default_base_root(&base).unwrap(), base);

    let dangling = root.join("dangling");
    std::os::unix::fs::symlink(root.join("absent"), &dangling).unwrap();
    let refused =
        crate::service::default_base_root(&dangling.join("share").join("shukuzo")).unwrap_err();
    assert!(
        refused
            .to_string()
            .contains(&format!("{} is a link whose target is missing", dangling.display())),
        "{refused}"
    );

    let file = root.join("file");
    std::fs::write(&file, b"file").unwrap();
    let refused =
        crate::service::default_base_root(&file.join("share").join("shukuzo")).unwrap_err();
    assert_eq!(refused.kind(), std::io::ErrorKind::NotADirectory, "{refused}");
    assert!(
        refused.to_string().contains(&format!("{} is not a directory", file.display())),
        "{refused}"
    );
}

/// The configuration of a node of the generated chain at the base path `base`, whose chain
/// document is written in `directory`, and that document.
fn configured(
    directory: &std::path::Path,
    base: &std::path::Path,
) -> (sc_service::Configuration, Vec<u8>) {
    let document = generated::document(&[(generated::genesis().hash(), 0)]);
    (configured_over(directory, base, &document, SyncMode::Full), document)
}

/// The configuration of a node of the chain `document`, written in `directory`, at the base path
/// `base`, syncing in the mode `sync`.
fn configured_over(
    directory: &std::path::Path,
    base: &std::path::Path,
    document: &[u8],
    sync: SyncMode,
) -> sc_service::Configuration {
    let path = directory.join("chain.json");
    std::fs::write(&path, document).unwrap();
    let (_, mut config) = crate::tests::configured(
        document,
        &[
            "--chain",
            path.to_str().unwrap(),
            "--base-path",
            base.to_str().unwrap(),
            "--no-prometheus",
        ],
    );
    config.network.sync_mode = sync;
    config
}

/// The store a start under `config` opens or creates, or the text of its refusal.
fn started(
    config: &sc_service::Configuration,
    document: &[u8],
) -> Result<Arc<shukuzo_store::Store>, String> {
    let (chain, _) = crate::service::chain(
        config,
        shukuzo_store::chain::input::Input::read(document).unwrap(),
        None,
        None,
        None,
    )
    .unwrap();
    crate::service::open(
        config,
        chain,
        shukuzo_store::pruning::Request::default(),
        crate::service::resources(
            shukuzo_store::sync::testing::observed,
            shukuzo_store::SeedableRandomState::fixed(),
        ),
        &shukuzo_store::testing::RANDOMNESS,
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

/// A start whose keystore path is a file or dangling link is refused before any directory is made.
#[tokio::test]
async fn an_unusable_keystore_refuses_a_start_before_any_directory_is_made() {
    let directory = shukuzo_test_utils::directory::scratch();
    let root = std::fs::canonicalize(directory.path()).unwrap();
    let base = root.join("base");
    let file = root.join("keystore-file");
    std::fs::write(&file, b"file").unwrap();
    let dangling = root.join("keystore-link");
    std::os::unix::fs::symlink(root.join("missing-keystore"), &dangling).unwrap();
    for (path, expected) in
        [(file, "is not a directory"), (dangling, "is a link whose target is missing")]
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
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        if event.metadata().target() == "wasm-runtime" {
            event.record(&mut self.clone());
        }
    }
}

/// Opening the store prepares the head block runtime under the cache key the client asks for, for
/// both default and custom `:heappages`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn opening_prepares_the_head_runtime_the_client_runs() {
    let second = generated::versioned(2, &[]);
    let first = generated::versioned(1, &[(well_known_keys::CODE, &second)]);
    for heap_pages in [None, Some(1024_u64)] {
        let encoded_pages = heap_pages.map(|pages| pages.encode());
        let state = |code: &[u8]| {
            core::iter::once((well_known_keys::CODE.to_vec(), code.to_vec()))
                .chain(
                    encoded_pages
                        .as_ref()
                        .map(|pages| (well_known_keys::HEAP_PAGES.to_vec(), pages.clone())),
                )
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
        let config = configured_over(&root, &base, &document, SyncMode::Full);
        let (chain, storage) = crate::service::chain(
            &config,
            shukuzo_store::chain::input::Input::read(document.as_slice()).unwrap(),
            None,
            core::num::NonZeroU32::new(32),
            None,
        )
        .unwrap();
        let (store, _) = crate::service::open(
            &config,
            chain,
            shukuzo_store::pruning::Request::default(),
            crate::service::resources(
                shukuzo_store::sync::testing::observed,
                shukuzo_store::SeedableRandomState::fixed(),
            ),
            &shukuzo_store::testing::RANDOMNESS,
        )
        .unwrap();
        let partial = crate::service::new_partial(&config, Arc::clone(&store), storage).unwrap();
        assert!(
            partial
                .parts
                .client
                .state_at(genesis.hash())
                .unwrap()
                .storage(well_known_keys::CODE)
                .unwrap()
                .is_some()
        );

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
        let config = configured_over(&root, &base, &document, SyncMode::Full);
        let (chain, storage) = crate::service::chain(
            &config,
            shukuzo_store::chain::input::Input::read(document.as_slice()).unwrap(),
            None,
            core::num::NonZeroU32::new(32),
            None,
        )
        .unwrap();
        let (store, _) = crate::service::open(
            &config,
            chain,
            shukuzo_store::pruning::Request::default(),
            crate::service::resources(
                shukuzo_store::sync::testing::observed,
                shukuzo_store::SeedableRandomState::fixed(),
            ),
            &shukuzo_store::testing::RANDOMNESS,
        )
        .unwrap();
        let partial = crate::service::new_partial(&config, Arc::clone(&store), storage).unwrap();
        let prepared = PreparedCount::default();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_subscriber::EnvFilter::new("wasm-runtime=debug"))
            .with(prepared.clone());
        let dispatch = tracing::Dispatch::new(subscriber);
        let _tracing = tracing::dispatcher::set_default(&dispatch);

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
}

/// The development runtime traps on `Core_execute_block`. A second trie build would
/// still succeed, so count root updates across proposal and sealed import together.
#[tokio::test]
async fn only_the_matching_signed_proposal_consumes_its_prepared_update() {
    proposal(false).await;
}

#[tokio::test]
async fn a_peer_import_consumes_no_authoring_result() {
    proposal(true).await;
}

async fn follow(subscription: &mut Subscription) -> Value {
    wait::completed("chainHead follow event", subscription.next()).await.unwrap().unwrap().0
}

async fn build(
    builder: &mut crate::service::authoring::Builder,
    parent: &shukuzo_core::block::Header,
    slot: u64,
) -> BlockImportParams<shukuzo_core::block::Block> {
    let data = sp_timestamp::InherentDataProvider::new((slot * 6000).into())
        .create_inherent_data()
        .await
        .unwrap();
    let proposer = builder.init(parent).await.unwrap();
    let proposal = proposer.propose(data, history::digest(slot), wait::START, None).await.unwrap();
    let mut block = BlockImportParams::new(sp_consensus::BlockOrigin::Own, proposal.block.header);
    block
        .post_digests
        .push(sp_runtime::DigestItem::Seal(sp_consensus_aura::AURA_ENGINE_ID, vec![7; 64]));
    block.body = Some(proposal.block.extrinsics);
    block.fork_choice = Some(ForkChoiceStrategy::LongestChain);
    block.state_action =
        StateAction::ApplyChanges(sc_consensus::StorageChanges::Changes(proposal.storage_changes));
    block
}

async fn proposal(peer_first: bool) {
    let directory = shukuzo_test_utils::directory::scratch();
    let document = generated::development::document();
    let config = configured_over(
        directory.path(),
        &directory.path().join("base"),
        &document,
        SyncMode::Full,
    );
    let open = || {
        let (chain, storage) = crate::service::chain(
            &config,
            shukuzo_store::chain::input::Input::read(document.as_slice()).unwrap(),
            None,
            None,
            None,
        )
        .unwrap();
        let store = shukuzo_store::testing::open(
            &directory.path().join("store"),
            chain,
            None,
            shukuzo_store::sync::testing::observed,
        );
        crate::service::new_partial(&config, store, storage).unwrap()
    };
    let service = open();
    let parts = &service.parts;
    let store = &parts.backend;
    let parent = store.chain().genesis();
    let pool = &parts.transaction_pool;
    pool.maintain(ChainEvent::NewBestBlock { hash: parent.hash(), tree_route: None }).await;
    let (mut builder, import, handoff) = crate::service::authoring::Authoring {
        config: &config,
        client: &parts.client,
        store,
        pool,
        consensus: &parts.consensus,
        spawn: service.task_manager.spawn_handle(),
    }
    .builder(Arc::new(stc_shield::MemoryShieldKeystore::new()))
    .unwrap();
    let counts = || shukuzo_store::sync::testing::counts(store);
    if peer_first {
        let mut peer = build(&mut builder, parent, 1).await;
        peer.origin = sp_consensus::BlockOrigin::NetworkBroadcast;
        let before = counts().root_updates;
        let block = build(&mut builder, parent, 1).await;
        assert_eq!(peer.post_hash(), block.post_hash());
        assert!(matches!(
            parts.consensus.import_block(peer).await.unwrap(),
            ImportResult::Imported(_)
        ));
        assert!(handoff.try_lock().unwrap().is_some());
        assert_eq!(import.import_block(block).await.unwrap(), ImportResult::AlreadyInChain);
        assert_eq!(counts().root_updates - before, 2);
        assert!(handoff.try_lock().unwrap().is_none());
        assert_eq!(counts().root_results_held, 0);
        assert_eq!(counts().active_preparations, 0);
        drop((builder, import, handoff, service.parts));
        shukuzo_test_support::service::shutdown(service.task_manager).await;
        return;
    }
    let value = 37_u32;
    let call = generated::development::extrinsic(value);
    let remote = crate::rpc::tests::RemoteFixture::with_parts(
        Arc::clone(store),
        Arc::clone(&parts.client),
        Some(Arc::clone(pool)),
        None,
        None,
        None,
        crate::boundary::UnsafeGate::Allow,
    );
    let spawn = || Arc::new(service.task_manager.spawn_handle());
    let mut rpc =
        ChainHead::new(Arc::clone(&parts.client), Arc::clone(store), spawn(), Default::default())
            .into_rpc();
    rpc.merge(
        TransactionBroadcast::new(Arc::clone(&remote.client), Arc::clone(&remote.pool), spawn(), 1)
            .into_rpc(),
    )
    .unwrap();
    let mut heads = rpc.subscribe_unbounded("chainHead_v1_follow", [false]).await.unwrap();
    assert_eq!(
        follow(&mut heads).await,
        json!({"event": "initialized", "finalizedBlockHashes": [parent.hash()]})
    );
    let mut submitted = pool.import_notification_stream();
    let operation: String =
        rpc.call("transaction_v1_broadcast", [sp_core::Bytes(call.encode())]).await.unwrap();
    assert_eq!(
        wait::completed("broadcast reaches the pool", submitted.next()).await,
        Some(pool.hash_of(&call))
    );
    // On this single-thread runtime the managed waiter cannot start until we yield.
    let before = counts().root_updates;
    assert!(build(&mut builder, parent, 1).now_or_never().is_none());
    assert!(
        matches!(builder.init(parent).await, Err(sp_blockchain::Error::Backend(reason)) if reason.contains("still draining"))
    );
    assert!(wait::completed("the abandoned proposal drains", handoff.lock()).await.is_none());
    assert_eq!(counts().root_updates - before, 1);
    let abandoned = build(&mut builder, parent, 1).await;
    drop(builder.init(parent).await.unwrap());
    assert!(
        matches!(import.import_block(abandoned).await, Err(sp_consensus::Error::ClientImport(message)) if message.contains("no matching proposal"))
    );
    let mut wrong = build(&mut builder, parent, 1).await;
    wrong.header.number += 1;
    assert!(
        matches!(import.import_block(wrong).await, Err(sp_consensus::Error::ClientImport(message)) if message.contains("no matching proposal"))
    );
    assert!(handoff.try_lock().unwrap().is_none());
    assert_eq!(parts.client.info().best_hash, parent.hash());

    let before = counts().root_updates;
    let block = build(&mut builder, parent, 1).await;
    let hash = block.post_hash();
    assert_ne!(hash, block.header.hash());
    assert_eq!(block.body.as_ref().unwrap().last(), Some(&call));
    assert!(matches!(import.import_block(block).await.unwrap(), ImportResult::Imported(_)));
    assert_eq!(counts().root_updates - before, 1);
    assert_eq!(parts.client.info().best_hash, hash);
    assert_eq!(parts.client.block_body(hash).unwrap().unwrap().last(), Some(&call));
    let state = parts.client.state_at(hash).unwrap();
    assert_eq!(state.storage(generated::development::VALUE).unwrap(), Some(value.encode()));
    drop(state);
    let new_block = |block, previous| json!({"event": "newBlock", "blockHash": block, "parentBlockHash": previous});
    let best = |block| json!({"event": "bestBlockChanged", "bestBlockHash": block});
    assert_eq!(follow(&mut heads).await, new_block(hash, parent.hash()));
    assert_eq!(follow(&mut heads).await, best(hash));
    let fork = build(&mut builder, parent, 2).await;
    let sibling = fork.post_header();
    assert!(matches!(import.import_block(fork).await.unwrap(), ImportResult::Imported(_)));
    assert_eq!(follow(&mut heads).await, new_block(sibling.hash(), parent.hash()));
    assert_eq!(parts.client.info().best_hash, hash);
    let child = build(&mut builder, &sibling, 3).await;
    let tip = child.post_header();
    assert!(matches!(import.import_block(child).await.unwrap(), ImportResult::Imported(_)));
    assert_eq!(follow(&mut heads).await, new_block(tip.hash(), sibling.hash()));
    assert_eq!(follow(&mut heads).await, best(tip.hash()));
    rpc.call::<_, ()>("transaction_v1_stop", [operation]).await.unwrap();
    parts.client.finalize_block(tip.hash(), None, true).unwrap();
    assert_eq!(
        follow(&mut heads).await,
        json!({"event":"finalized", "finalizedBlockHashes":[sibling.hash(), tip.hash()], "prunedBlockHashes":[hash]})
    );
    let id = serde_json::to_string(heads.subscription_id()).unwrap();
    let header: sp_core::Bytes = rpc.call("chainHead_v1_header", (&id, tip.hash())).await.unwrap();
    assert_eq!(header.0, tip.encode());
    rpc.call::<_, ()>("chainHead_v1_unpin", (&id, [hash, sibling.hash(), tip.hash()]))
        .await
        .unwrap();
    drop((heads, rpc, remote));
    assert!(handoff.try_lock().unwrap().is_none());
    assert_eq!(counts().root_results_held, 0);
    assert_eq!(counts().active_preparations, 0);
    let closed = store.closed();
    drop((builder, import, handoff, service.parts));
    shukuzo_test_support::service::shutdown(service.task_manager).await;
    shukuzo_test_support::service::closed(move |timeout| closed.wait(timeout)).await;
    let reopened = open();
    assert_eq!(reopened.parts.client.info().best_hash, tip.hash());
    assert_eq!(reopened.parts.client.info().finalized_hash, tip.hash());
    assert_eq!(
        reopened
            .parts
            .client
            .state_at(tip.hash())
            .unwrap()
            .storage(generated::development::TIMESTAMP)
            .unwrap(),
        Some(18000_u64.encode())
    );
    drop(reopened.parts);
    shukuzo_test_support::service::shutdown(reopened.task_manager).await;
}
