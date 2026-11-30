use core::num::NonZeroU32;
use core::slice;
use core::task::Context;
use core::time::Duration;
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;

use either::Either;
use futures::task::{ArcWake, waker};
use futures::{Future as _, FutureExt as _};
use parity_scale_codec::Encode;
use rayon::ThreadPoolBuilder;
use sc_client_api::backend::{
    Backend as _, BlockImportOperation as _, NewBlockState, TrieCacheContext,
};
use sc_consensus_grandpa::AuthoritySetHardFork;
use shukuzo_core::block::Header;
use shukuzo_core::merkle::{EMPTY_TRIE_ROOT, StorageBytes};
use shukuzo_store::chain::Request;
use shukuzo_store::finality::Finalized;
use shukuzo_store::pruning::Pruning;
use shukuzo_store::{Row, Store};
use shukuzo_test_support::runtime;
use shukuzo_test_utils::{allocations, wait};
use sp_core::ed25519;
use sp_runtime::OpaqueExtrinsic;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_runtime_interface::Externalities as _;
use sp_state_machine::{Backend as _, Ext, OverlayedChanges};
use sp_storage::well_known_keys::CODE;
use sp_storage::{ChildInfo, StateVersion};
use sp_trie::{LayoutV0, LayoutV1, PrefixedMemoryDB};

use crate::archive::Db;
use crate::archive::tests::{header, key, nodes, open, put, sample_archive};
use crate::archive::trie::Diff;
use crate::import;
use crate::tests::chain;

/// Thirty initial blocks and a full 32-block batch each flush once, after checking every root.
#[test]
fn archive_finalizes_once_per_batch() {
    let directory = shukuzo_test_utils::directory::scratch();
    let mut layouts = vec![StateVersion::V1; 62];
    layouts[0] = StateVersion::V0;
    let (_, finalized, rows, document) = source(directory.path(), &layouts);
    let chain =
        Request::new(&document, &crate::tests::executor(), NonZeroU32::new(4096)).unwrap().0;
    let secondary = shukuzo_test_utils::directory::scratch();
    let source = Db::open(directory.path(), secondary.path(), &chain).unwrap();
    let destination = shukuzo_test_utils::directory::scratch();
    let registry = substrate_prometheus_endpoint::Registry::new();
    let store = Store::open(
        destination.path(),
        chain,
        Vec::new(),
        Some(Pruning::default()),
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            pools: shukuzo_store::Pools {
                state: Arc::new(ThreadPoolBuilder::new().num_threads(2).build().unwrap()),
                closing: Arc::new(ThreadPoolBuilder::new().num_threads(2).build().unwrap()),
                sync: shukuzo_store::sync::testing::observed,
            },
            budgets: shukuzo_store::Budgets {
                cache_bytes: 64 << 20,
                open_files: crate::service::OPEN_FILES,
            },
        },
        Some(&registry),
        &crate::tests::RANDOMNESS,
    )
    .unwrap();
    {
        let _import = store.import_lock().write();
        let _ = store.bootstrap(rows.into_iter().map(Ok), &finalized[0], None).unwrap();
    }
    store.close_all().unwrap();
    for blob in [code(1, 1), code(2, 2)] {
        let _ = store.runtime(&blob).unwrap().metadata().unwrap();
    }
    let flushed = || {
        registry
            .gather()
            .into_iter()
            .find(|family| family.get_name() == "shukuzo_commits_total")
            .unwrap()
            .get_metric()
            .iter()
            .find(|metric| {
                metric
                    .get_label()
                    .iter()
                    .any(|label| label.get_name() == "file" && label.get_value() == "database")
                    && metric
                        .get_label()
                        .iter()
                        .any(|label| label.get_name() == "flush" && label.get_value() == "true")
            })
            .unwrap()
            .get_counter()
            .get_value()
    };
    let before = flushed();
    let semaphore = Arc::new(tokio::sync::Semaphore::new(import::READ_AHEAD_BYTES));
    let (send, read) = std::sync::mpsc::sync_channel(63);
    import::blocks(
        &source,
        store.authority_set(),
        1..=63,
        &finalized[0].header().state_root,
        &send,
        &semaphore,
        shukuzo_store::SeedableRandomState::fixed(),
    )
    .unwrap();
    drop(send);
    let (wake, _woken) = std::sync::mpsc::sync_channel(1);
    let (running, _stopped) = tokio::sync::oneshot::channel();
    let _ = import::commit(&store, read, &wake, &running, &semaphore).unwrap();
    assert_eq!(store.head(), Some((63, finalized.last().unwrap().hash())));
    assert_eq!(*store.state().unwrap().root(), finalized.last().unwrap().header().state_root);
    assert_eq!(flushed() - before, 2.0, "archive flushed per block instead of per batch");
}

/// Cancellation after checked staging keeps the finalized head at the preceding complete batch.
#[test]
fn archive_cancellation_leaves_partial_batch_unfinalized() {
    shukuzo_test_utils::process::alone(|| {
        let directory = shukuzo_test_utils::directory::scratch();
        let (chain, blocks, rows, _) =
            source(directory.path(), &[StateVersion::V0, StateVersion::V1, StateVersion::V1]);
        let secondary = shukuzo_test_utils::directory::scratch();
        let source = Db::open(directory.path(), secondary.path(), &chain).unwrap();
        let destination = shukuzo_test_utils::directory::scratch();
        let store = store(destination.path(), chain);
        {
            let _import = store.import_lock().write();
            let _ = store.bootstrap(rows.into_iter().map(Ok), &blocks[0], None).unwrap();
        }
        store.close_all().unwrap();
        cancel_after_two_blocks(&store, &source);
        assert_eq!(store.head(), Some((1, blocks[0].hash())));
        assert_eq!(*store.state().unwrap().root(), blocks[0].header().state_root);
    });
}

fn cancel_after_two_blocks(store: &Arc<Store>, source: &Db) {
    let semaphore = Arc::new(tokio::sync::Semaphore::new(import::READ_AHEAD_BYTES));
    let (send, read) = std::sync::mpsc::sync_channel(3);
    import::blocks(
        source,
        store.authority_set(),
        1..=4,
        store.state().unwrap().root(),
        &send,
        &semaphore,
        shukuzo_store::SeedableRandomState::fixed(),
    )
    .unwrap();
    drop(send);
    let (send, receiving) = std::sync::mpsc::sync_channel(2);
    send.send(wait::receive("the archive reader supplies its next block", &read).unwrap()).unwrap();
    send.send(wait::receive("the archive reader supplies its next block", &read).unwrap()).unwrap();
    let (wake, _woken) = std::sync::mpsc::sync_channel(1);
    let (running, stopped) = tokio::sync::oneshot::channel();
    #[expect(
        clippy::disallowed_methods,
        reason = "the test owns and joins the archive committer while cancelling between two channel deliveries"
    )]
    std::thread::scope(|scope| {
        let (finished, finish) = futures::channel::oneshot::channel();
        let committing = scope.spawn(|| {
            let result = import::commit(store, receiving, &wake, &running, &semaphore);
            let ending = match &result {
                Ok(staged) => format!("the committer ended with {} staged blocks", staged.len()),
                Err(error) => format!("the committer failed: {error}"),
            };
            let _delivered = finished.send(ending);
            result
        });
        let staged = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
            wait::block_on("the archive committer stages block 3", async {
                tokio::select! {
                    ending = finish => panic!("archive staging ended: {ending:?}"),
                    () = async {
                        loop {
                            let changed = store.changed().unwrap();
                            let guard = store.import_lock().read();
                            let staged = sp_blockchain::HeaderBackend::info(store.as_ref()).best_number == 3;
                            drop(guard);
                            if staged {
                                break;
                            }
                            changed.await.unwrap();
                        }
                    } => {}
                }
            });
        }));
        drop(stopped);
        if staged.is_ok() {
            send.send(wait::receive("the archive reader supplies its next block", &read).unwrap())
                .unwrap();
        }
        drop(send);
        assert!(committing.join().unwrap().unwrap().is_empty());
        if let Err(panic) = staged {
            std::panic::resume_unwind(panic);
        }
    });
    assert!(semaphore.is_closed());
}

/// An import stopped mid-batch keeps its staged tail, which no SDK verifier imported: the live
/// node's start drops it back to the finalized head, so live consensus continues from the head
/// its consensus state covers, and the next start finds nothing to drop.
#[test]
fn live_start_drops_the_staged_tail_of_a_stopped_import() {
    shukuzo_test_utils::process::alone(|| {
        let directory = shukuzo_test_utils::directory::scratch();
        let input = directory.path().join("source");
        let mut layouts = vec![StateVersion::V1; 62];
        layouts[0] = StateVersion::V0;
        let (_, blocks, rows, document) = source(&input, &layouts);
        {
            let db = open(&input);
            put(&db, "col0", b"final", &key(blocks.last().unwrap().header()));
        }
        let chain =
            Request::new(&document, &crate::tests::executor(), NonZeroU32::new(4096)).unwrap().0;
        let secondary = shukuzo_test_utils::directory::scratch();
        let source = Db::open(&input, secondary.path(), &chain).unwrap();
        let destination = shukuzo_test_utils::directory::scratch();
        let stopped = store(destination.path(), chain.clone());
        {
            let _import = stopped.import_lock().write();
            let _ = stopped.bootstrap(rows.into_iter().map(Ok), &blocks[0], None).unwrap();
        }
        cancel_after_two_blocks(&stopped, &source);
        let closed = stopped.closed();
        drop(stopped);
        assert!(closed.wait(Duration::ZERO));
        let resumed = store(destination.path(), chain.clone());
        assert_eq!(sp_blockchain::HeaderBackend::info(&*resumed).best_number, 3);
        assert_eq!(resumed.continue_live().unwrap(), 2);
        let info = sp_blockchain::HeaderBackend::info(&*resumed);
        assert_eq!((info.best_number, info.best_hash), (1, blocks[0].hash()));
        assert_eq!(resumed.continue_live().unwrap(), 0);
    });
}

/// A clean cancellation keeps its staged tail; replay adds only the required finality batches.
#[test]
fn archive_cancellation_reopens_and_resumes_without_extra_flushes() {
    shukuzo_test_utils::process::alone(|| {
        use substrate_prometheus_endpoint::Registry;
        let directory = shukuzo_test_utils::directory::scratch();
        let input = directory.path().join("source");
        let mut layouts = vec![StateVersion::V1; 62];
        layouts[0] = StateVersion::V0;
        let (_, blocks, rows, document) = source(&input, &layouts);
        {
            let db = open(&input);
            put(&db, "col0", b"final", &key(blocks.last().unwrap().header()));
        }
        let chain =
            Request::new(&document, &crate::tests::executor(), NonZeroU32::new(4096)).unwrap().0;
        let secondary = shukuzo_test_utils::directory::scratch();
        let source = Db::open(&input, secondary.path(), &chain).unwrap();
        let destination = shukuzo_test_utils::directory::scratch();
        let reopen = |registry: &Registry| {
            Store::open(
                destination.path(),
                chain.clone(),
                Vec::new(),
                Some(Pruning::default()),
                shukuzo_store::Resources {
                    hasher: shukuzo_store::SeedableRandomState::fixed(),
                    pools: shukuzo_store::Pools {
                        state: Arc::new(ThreadPoolBuilder::new().num_threads(2).build().unwrap()),
                        closing: Arc::new(ThreadPoolBuilder::new().num_threads(2).build().unwrap()),
                        sync: shukuzo_store::sync::testing::observed,
                    },
                    budgets: shukuzo_store::Budgets {
                        cache_bytes: 64 << 20,
                        open_files: crate::service::OPEN_FILES,
                    },
                },
                Some(registry),
                &crate::tests::RANDOMNESS,
            )
            .unwrap()
        };
        let commits = |registry: &Registry| {
            let family = registry
                .gather()
                .into_iter()
                .find(|family| family.get_name() == "shukuzo_commits_total")
                .unwrap();
            ["true", "false"].map(|flush| {
                family
                    .get_metric()
                    .iter()
                    .find(|metric| {
                        metric.get_label().iter().any(|label| {
                            label.get_name() == "file" && label.get_value() == "database"
                        }) && metric
                            .get_label()
                            .iter()
                            .any(|label| label.get_name() == "flush" && label.get_value() == flush)
                    })
                    .unwrap()
                    .get_counter()
                    .get_value()
            })
        };
        let registry = Registry::new();
        let original = reopen(&registry);
        {
            let _import = original.import_lock().write();
            let _ = original.bootstrap(rows.into_iter().map(Ok), &blocks[0], None).unwrap();
        }
        original.close_all().unwrap();
        for blob in [code(1, 1), code(2, 2)] {
            let _ = original.runtime(&blob).unwrap().metadata().unwrap();
        }
        let before = commits(&registry);
        cancel_after_two_blocks(&original, &source);
        assert_eq!(commits(&registry), [before[0], before[1] + 2.0]);
        let closed = original.closed();
        drop(original);
        assert!(closed.wait(Duration::ZERO));
        assert_eq!(closed.head().unwrap().unwrap(), Some((1, blocks[0].hash())));
        assert_eq!(commits(&registry), [before[0] + 1.0, before[1] + 2.0]);

        let registry = Registry::new();
        let resumed = reopen(&registry);
        let held = || {
            assert_eq!(sp_blockchain::HeaderBackend::info(&*resumed).best_number, 3);
            assert_eq!(resumed.head(), Some((1, blocks[0].hash())));
            for block in &blocks[1..3] {
                assert_eq!(
                    sp_blockchain::Backend::body(&*resumed, block.hash()).unwrap(),
                    Some(shukuzo_core::scale::decode_all(&body(&source, block)).unwrap())
                );
                assert_eq!(
                    *resumed.state_at(block.hash(), TrieCacheContext::Untrusted).unwrap().root(),
                    block.header().state_root
                );
            }
        };
        held();
        let before = commits(&registry);
        let semaphore = Arc::new(tokio::sync::Semaphore::new(import::READ_AHEAD_BYTES));
        let (send, read) = std::sync::mpsc::sync_channel(2);
        import::blocks(
            &source,
            resumed.authority_set(),
            1..=3,
            resumed.state().unwrap().root(),
            &send,
            &semaphore,
            shukuzo_store::SeedableRandomState::fixed(),
        )
        .unwrap();
        drop(send);
        let (wake, _woken) = std::sync::mpsc::sync_channel(1);
        let (running, _stopped) = tokio::sync::oneshot::channel();
        let pending = import::commit(&resumed, read, &wake, &running, &semaphore).unwrap();
        assert_eq!(pending.len(), 2);
        assert_eq!(
            commits(&registry)[0],
            before[0],
            "re-staging identical held blocks added a flush"
        );
        held();
        drop(pending);

        let semaphore = Arc::new(tokio::sync::Semaphore::new(import::READ_AHEAD_BYTES));
        let (send, read) = std::sync::mpsc::sync_channel(63);
        import::blocks(
            &source,
            resumed.authority_set(),
            1..=63,
            resumed.state().unwrap().root(),
            &send,
            &semaphore,
            shukuzo_store::SeedableRandomState::fixed(),
        )
        .unwrap();
        drop(send);
        assert!(import::commit(&resumed, read, &wake, &running, &semaphore).unwrap().is_empty());
        assert_eq!(
            commits(&registry)[0] - before[0],
            2.0,
            "resume added a flush beyond the two finality batches"
        );
        let reference = shukuzo_test_utils::directory::scratch();
        let uninterrupted = store(reference.path(), chain.clone());
        import::import(&uninterrupted, &source, sp_storage::Storage::default(), &running).unwrap();
        assert_eq!(resumed.head(), uninterrupted.head());
        assert_eq!(*resumed.state().unwrap().root(), *uninterrupted.state().unwrap().root());
        assert_eq!(
            resumed.state().unwrap().merkle().unwrap().encode(0),
            uninterrupted.state().unwrap().merkle().unwrap().encode(0)
        );
        assert_eq!(resumed.head(), Some((63, blocks.last().unwrap().hash())));
    });
}

/// A staged proof names the held block whose body was checked, not a later SDK replacement.
#[test]
fn archive_staged_block_refuses_replacement() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (chain, blocks, rows, _) = source(directory.path(), &[StateVersion::V0]);
    let secondary = shukuzo_test_utils::directory::scratch();
    let source = Db::open(directory.path(), secondary.path(), &chain).unwrap();
    let destination = shukuzo_test_utils::directory::scratch();
    let store = store(destination.path(), chain);
    let _import = store.import_lock().write();
    let _ = store.bootstrap(rows.into_iter().map(Ok), &blocks[0], None).unwrap();
    let mut diff = Diff::new(
        &source,
        &blocks[0].header().state_root,
        &blocks[1].header().state_root,
        shukuzo_store::SeedableRandomState::fixed(),
    );
    let changes = import::changes(&mut diff, 2).unwrap().0;
    let (main, children) = (changes.main.clone(), changes.children.clone());
    let candidate =
        import::block(&store.state().unwrap(), changes, &blocks[1], body(&source, &blocks[1]))
            .unwrap();
    let staged = store.stage(candidate, &blocks[1]).unwrap();
    let mut operation = store.begin_operation().unwrap();
    store.begin_state_operation(&mut operation, blocks[0].hash()).unwrap();
    operation.update_storage(main, children).unwrap();
    operation
        .set_block_data(
            blocks[1].header().clone(),
            Some(Vec::new()),
            None,
            None,
            NewBlockState::Best,
        )
        .unwrap();
    store.commit_operation(operation).unwrap();
    let error = store.finalize(&[staged]).unwrap_err();
    assert_eq!(error.kind(), shukuzo_store::ErrorKind::Request);
    assert_eq!(store.head(), Some((1, blocks[0].hash())));
    assert_eq!(
        *store.state_at(blocks[1].hash(), TrieCacheContext::Untrusted).unwrap().root(),
        blocks[1].header().state_root
    );
}

#[test]
fn read_ahead_empty_charge_keeps_one_reservation() {
    let semaphore = Arc::new(tokio::sync::Semaphore::new(import::READ_AHEAD_BYTES));
    let permit =
        wait::block_on("the archive operation returns", Arc::clone(&semaphore).acquire_owned())
            .unwrap();
    let permit =
        wait::block_on("the archive operation returns", import::acquire(permit, 0)).unwrap();
    assert_eq!(semaphore.available_permits(), import::READ_AHEAD_BYTES - 1);
    drop(permit);
    assert_eq!(semaphore.available_permits(), import::READ_AHEAD_BYTES);
}

#[test]
fn read_ahead_bytes_wait_for_owned_blocks() {
    let semaphore = Arc::new(tokio::sync::Semaphore::new(import::READ_AHEAD_BYTES));
    let reserve = || {
        wait::block_on("the archive operation returns", Arc::clone(&semaphore).acquire_owned())
            .unwrap()
    };
    let first = wait::block_on(
        "the archive operation returns",
        import::acquire(reserve(), import::READ_AHEAD_BYTES / 2),
    )
    .unwrap();
    let second = wait::block_on(
        "the archive operation returns",
        import::acquire(reserve(), import::READ_AHEAD_BYTES / 2),
    )
    .unwrap();
    assert_eq!(semaphore.available_permits(), 0);
    let mut next = Box::pin(Arc::clone(&semaphore).acquire_owned());
    assert!(next.as_mut().now_or_never().is_none());
    drop(first);
    let next = next.as_mut().now_or_never().unwrap().unwrap();
    assert_eq!(semaphore.available_permits(), import::READ_AHEAD_BYTES / 2 - 1);
    drop((second, next));
    assert_eq!(semaphore.available_permits(), import::READ_AHEAD_BYTES);
}

#[test]
fn read_ahead_oversize_drains_older_blocks() {
    let semaphore = Arc::new(tokio::sync::Semaphore::new(import::READ_AHEAD_BYTES));
    let reserve = || {
        wait::block_on("the archive operation returns", Arc::clone(&semaphore).acquire_owned())
            .unwrap()
    };
    let older =
        wait::block_on("the archive operation returns", import::acquire(reserve(), 1024)).unwrap();
    let mut oversized = Box::pin(import::acquire(reserve(), usize::MAX));
    assert!(oversized.as_mut().now_or_never().is_none());
    drop(older);
    let oversized = oversized.as_mut().now_or_never().unwrap().unwrap();
    assert_eq!(semaphore.available_permits(), 0);
    let mut next = Box::pin(Arc::clone(&semaphore).acquire_owned());
    assert!(next.as_mut().now_or_never().is_none());
    drop(oversized);
    let next = next.as_mut().now_or_never().unwrap().unwrap();
    drop(next);
    assert_eq!(semaphore.available_permits(), import::READ_AHEAD_BYTES);
}

#[test]
fn read_ahead_close_wakes_byte_acquisition() {
    let semaphore = Arc::new(tokio::sync::Semaphore::new(import::READ_AHEAD_BYTES));
    let reserve = || {
        wait::block_on("the archive operation returns", Arc::clone(&semaphore).acquire_owned())
            .unwrap()
    };
    let older =
        wait::block_on("the archive operation returns", import::acquire(reserve(), 1024)).unwrap();
    let mut blocked = Box::pin(import::acquire(reserve(), import::READ_AHEAD_BYTES));
    assert!(blocked.as_mut().now_or_never().is_none());
    semaphore.close();
    let _ = blocked.as_mut().now_or_never().unwrap().unwrap_err();
    drop(older);
    let _ = Arc::clone(&semaphore).acquire_owned().now_or_never().unwrap().unwrap_err();
}

#[test]
fn read_ahead_blocks_charge_owned_body() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (chain, blocks, _, _) = source(directory.path(), &[StateVersion::V0]);
    let secondary = shukuzo_test_utils::directory::scratch();
    let source = Db::open(directory.path(), secondary.path(), &chain).unwrap();
    let destination = shukuzo_test_utils::directory::scratch();
    let store = store(destination.path(), chain);
    let mut authorities = store.authority_set();
    let _ = authorities.advance(slice::from_ref(blocks[0].header()), None).unwrap().unwrap();
    let before = blocks[0].header().state_root;
    let mut diff = Diff::new(
        &source,
        &before,
        &blocks[1].header().state_root,
        shukuzo_store::SeedableRandomState::fixed(),
    );
    let (_, changes_bytes) = import::changes(&mut diff, 2).unwrap();
    let semaphore = Arc::new(tokio::sync::Semaphore::new(import::READ_AHEAD_BYTES));
    let (send, read) = std::sync::mpsc::sync_channel(1);
    import::blocks(
        &source,
        authorities,
        1..=2,
        &before,
        &send,
        &semaphore,
        shukuzo_store::SeedableRandomState::fixed(),
    )
    .unwrap();
    let import::ReadBlock { body, permit, .. } =
        wait::receive("the archive reader supplies its next block", &read).unwrap();
    assert_ne!(body, Vec::<u8>::new());
    assert_eq!(
        permit.num_permits(),
        size_of::<import::ReadBlock>() + changes_bytes + body.capacity()
    );
}

#[test]
fn read_ahead_defers_unfinalized_bodies() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (chain, blocks, _, _) = source(directory.path(), &[StateVersion::V0]);
    {
        let db = open(directory.path());
        put(&db, "col5", &key(blocks[1].header()), &[255]);
    }
    let minting = shukuzo_test_utils::directory::scratch();
    let first = blocks[0].header();
    let first_only = crate::tests::chain(&[AuthoritySetHardFork {
        set_id: 0,
        block: (first.hash(), first.number),
        authorities: vec![(ed25519::Public::from_raw([1; 32]).into(), 1)],
        last_finalized: None,
    }]);
    let store = store(minting.path(), first_only);
    let mut authorities = store.authority_set();
    let _ = authorities.advance(slice::from_ref(first), None).unwrap().unwrap();
    let secondary = shukuzo_test_utils::directory::scratch();
    let source = Db::open(directory.path(), secondary.path(), &chain).unwrap();
    assert_eq!(source.header_with_proof(3).unwrap(), None);
    assert_eq!(source.header_with_proof(2).unwrap().unwrap().0, *blocks[1].header());
    let semaphore = Arc::new(tokio::sync::Semaphore::new(import::READ_AHEAD_BYTES));
    let (send, read) = std::sync::mpsc::sync_channel(1);
    let _ = crate::archive::tests::READS.take();
    import::blocks(
        &source,
        authorities,
        1..=2,
        &first.state_root,
        &send,
        &semaphore,
        shukuzo_store::SeedableRandomState::fixed(),
    )
    .unwrap();
    assert!(read.try_recv().is_err());
    assert!(!crate::archive::tests::READS.take().contains_key("col5"));
    assert_eq!(source.body(&blocks[1]).unwrap().unwrap(), [255]);
}

#[test]
fn changes_groups_multiple_child_tries_in_key_order() {
    let rows = |entries: &[(&[u8], Option<&[u8]>)]| {
        entries
            .iter()
            .map(|(key, value)| (key.to_vec(), value.map(<[u8]>::to_vec)))
            .collect::<Vec<_>>()
    };
    let child_a = ChildInfo::new_default(b"a");
    let child_aa = ChildInfo::new_default(b"aa");
    let child_b = ChildInfo::new_default(b"b");
    let mut before = sp_state_machine::new_in_mem::<BlakeTwo256>();
    before.insert(
        [
            (None, rows(&[(b"!before", Some(b"old")), (b"zafter", Some(b"gone"))])),
            (Some(child_a.clone()), rows(&[(b"a", Some(b"old")), (b"b", Some(b"gone"))])),
            (Some(child_aa.clone()), rows(&[(b"a", Some(b"gone"))])),
        ],
        StateVersion::V1,
    );
    let after = before.update(
        [
            (None, rows(&[(b"!before", Some(b"new")), (b"zafter", None)])),
            (
                Some(child_a.clone()),
                rows(&[(b"a", Some(b"new")), (b"b", None), (b"c", Some(b"added"))]),
            ),
            (Some(child_aa.clone()), rows(&[(b"a", None)])),
            (Some(child_b.clone()), rows(&[(b"d", Some(b"new")), (b"e", Some(b"new"))])),
        ],
        StateVersion::V1,
    );
    let directory = shukuzo_test_utils::directory::scratch();
    let chain = chain(&[shukuzo_test_support::spec::small_genesis()]);
    let _ = sample_archive(directory.path(), &chain);
    {
        let db = open(directory.path());
        nodes(&db, before.clone().into_storage());
        nodes(&db, after.clone().into_storage());
    }
    let secondary = shukuzo_test_utils::directory::scratch();
    let source = Db::open(directory.path(), secondary.path(), &chain).unwrap();
    let walked = Diff::new(
        &source,
        before.root(),
        after.root(),
        shukuzo_store::SeedableRandomState::fixed(),
    )
    .map(Result::unwrap)
    .collect::<Vec<_>>();
    assert_eq!(
        walked.iter().map(|row| row.child.as_ref().map(ChildInfo::storage_key)).collect::<Vec<_>>(),
        [
            None,
            None,
            Some(child_a.storage_key()),
            Some(child_a.storage_key()),
            Some(child_a.storage_key()),
            None,
            Some(child_aa.storage_key()),
            None,
            Some(child_b.storage_key()),
            Some(child_b.storage_key()),
            None
        ]
    );
    let mut diff = Diff::new(
        &source,
        before.root(),
        after.root(),
        shukuzo_store::SeedableRandomState::fixed(),
    );
    let (import::Transition { main, children, .. }, _bytes) =
        import::changes(&mut diff, 1).unwrap();
    let root_change = |child: &ChildInfo| {
        let key = child.prefixed_storage_key().to_vec();
        let value = after.storage(&key).unwrap();
        (key, value)
    };
    assert_eq!(
        main,
        [
            (b"!before".to_vec(), Some(b"new".to_vec())),
            root_change(&child_a),
            root_change(&child_aa),
            root_change(&child_b),
            (b"zafter".to_vec(), None),
        ]
    );
    assert_eq!(
        children,
        [
            (
                child_a.storage_key().to_vec(),
                rows(&[(b"a", Some(b"new")), (b"b", None), (b"c", Some(b"added"))])
            ),
            (child_aa.storage_key().to_vec(), rows(&[(b"a", None)])),
            (child_b.storage_key().to_vec(), rows(&[(b"d", Some(b"new")), (b"e", Some(b"new"))])),
        ]
    );
    let applied = before.update(
        core::iter::once((None, main)).chain(
            children
                .into_iter()
                .map(|(identity, rows)| (Some(ChildInfo::new_default(&identity)), rows)),
        ),
        StateVersion::V1,
    );
    assert_eq!(applied.root(), after.root());
}

#[test]
fn child_changes_allocate_per_group() {
    const ROWS: u32 = 128;
    // reason: the bound covers map and vector growth, but no key copy for each row.
    const GROUP_ALLOCATIONS: u64 = 16;

    let directory = shukuzo_test_utils::directory::scratch();
    let chain = chain(&[shukuzo_test_support::spec::small_genesis()]);
    let _ = sample_archive(directory.path(), &chain);
    let child = ChildInfo::new_default(b"child");
    let values = (0..ROWS)
        .map(|number| (number.to_be_bytes().to_vec(), vec![number as u8; 80]))
        .collect::<Vec<_>>();
    let mut memory = PrefixedMemoryDB::<BlakeTwo256>::default();
    let child_root = sp_trie::child_delta_trie_root::<LayoutV1<BlakeTwo256>, _, _, _, _, _, _>(
        child.keyspace(),
        &mut memory,
        EMPTY_TRIE_ROOT,
        values.iter().map(|(key, value)| (key.as_slice(), Some(value.as_slice()))),
        None,
        None,
    )
    .unwrap();
    let root = sp_trie::delta_trie_root::<LayoutV1<BlakeTwo256>, _, _, _, _, _>(
        &mut memory,
        EMPTY_TRIE_ROOT,
        [(child.prefixed_storage_key().to_vec(), Some(child_root.as_bytes().to_vec()))],
        None,
        None,
    )
    .unwrap();
    {
        let db = open(directory.path());
        nodes(&db, memory);
    }
    let secondary = shukuzo_test_utils::directory::scratch();
    let source = Db::open(directory.path(), secondary.path(), &chain).unwrap();
    let mut warm =
        Diff::new(&source, &EMPTY_TRIE_ROOT, &root, shukuzo_store::SeedableRandomState::fixed());
    drop(import::changes(&mut warm, 1).unwrap());

    let mut scan =
        Diff::new(&source, &EMPTY_TRIE_ROOT, &root, shukuzo_store::SeedableRandomState::fixed());
    let before = allocations::thread().unwrap();
    let mut visited = 0;
    for row in scan.by_ref() {
        drop(row.unwrap());
        visited += 1;
    }
    drop(scan.parents());
    let walked = allocations::thread().unwrap().since(before);
    assert_eq!(visited, ROWS + 1);

    let mut diff =
        Diff::new(&source, &EMPTY_TRIE_ROOT, &root, shukuzo_store::SeedableRandomState::fixed());
    let before = allocations::thread().unwrap();
    let (import::Transition { main, children, .. }, _bytes) =
        import::changes(&mut diff, 1).unwrap();
    let grouped = allocations::thread().unwrap().since(before);
    assert_eq!(
        main,
        vec![(child.prefixed_storage_key().to_vec(), Some(child_root.as_bytes().to_vec()))]
    );
    assert_eq!(children.len(), 1);
    assert_eq!(children[0].0, child.storage_key());
    assert_eq!(
        children[0].1,
        values.into_iter().map(|(key, value)| (key, Some(value))).collect::<Vec<_>>()
    );
    assert!(
        grouped.allocations <= walked.allocations + GROUP_ALLOCATIONS,
        "grouped {grouped:?}; walked {walked:?}"
    );
}

#[test]
fn read_ahead_changes_charge_owned_capacities() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (chain, blocks, _, _) = source(directory.path(), &[StateVersion::V0]);
    let secondary = shukuzo_test_utils::directory::scratch();
    let source = Db::open(directory.path(), secondary.path(), &chain).unwrap();
    let mut diff = Diff::new(
        &source,
        &blocks[0].header().state_root,
        &blocks[1].header().state_root,
        shukuzo_store::SeedableRandomState::fixed(),
    );
    let (changes, bytes) = import::changes(&mut diff, 2).unwrap();
    assert!(!changes.main.is_empty() && !changes.children.is_empty());
    let rows_bytes = |rows: &sp_state_machine::StorageCollection| {
        rows.capacity() * size_of::<(Vec<u8>, Option<Vec<u8>>)>()
            + rows
                .iter()
                .map(|(key, value)| key.capacity() + value.iter().map(Vec::capacity).sum::<usize>())
                .sum::<usize>()
    };
    let mut parents = changes.parents.clone();
    let parents = parents.drain();
    assert!(!parents.is_empty());
    let actual = rows_bytes(&changes.main)
        + changes.children.capacity() * size_of::<(Vec<u8>, sp_state_machine::StorageCollection)>()
        + changes
            .children
            .iter()
            .map(|(key, rows)| key.capacity() + rows_bytes(rows))
            .sum::<usize>()
        + parents.capacity() * size_of::<(sp_core::H256, (Vec<u8>, i32))>()
        + parents.values().map(|(bytes, _)| bytes.capacity()).sum::<usize>();
    assert!(bytes >= actual);
}

#[test]
fn read_ahead_commit_keeps_permit_and_closes_on_error() {
    shukuzo_test_utils::process::alone(|| {
        struct Notify(std::sync::mpsc::SyncSender<()>);
        impl ArcWake for Notify {
            fn wake_by_ref(arc_self: &Arc<Self>) {
                let _sent = arc_self.0.try_send(());
            }
        }
        let directory = shukuzo_test_utils::directory::scratch();
        let (chain, blocks, rows, _) = source(directory.path(), &[StateVersion::V0]);
        let secondary = shukuzo_test_utils::directory::scratch();
        let source = Db::open(directory.path(), secondary.path(), &chain).unwrap();
        let destination = shukuzo_test_utils::directory::scratch();
        let store = store(destination.path(), chain);
        {
            let _import = store.import_lock().write();
            let _ = store.bootstrap(rows.into_iter().map(Ok), &blocks[0], None).unwrap();
        }
        store.close_all().unwrap();
        let mut diff = Diff::new(
            &source,
            &blocks[0].header().state_root,
            &blocks[1].header().state_root,
            shukuzo_store::SeedableRandomState::fixed(),
        );
        let changes = import::changes(&mut diff, 2).unwrap().0;
        let semaphore = Arc::new(tokio::sync::Semaphore::new(import::READ_AHEAD_BYTES));
        let permit =
            wait::block_on("the archive operation returns", Arc::clone(&semaphore).acquire_owned())
                .unwrap();
        let permit = wait::block_on(
            "the archive operation returns",
            import::acquire(permit, import::READ_AHEAD_BYTES),
        )
        .unwrap();
        let (send, read) = std::sync::mpsc::sync_channel(1);
        // The empty body makes this commit fail after it acquires the held import guard.
        let block = import::ReadBlock {
            finalized: blocks[1].clone(),
            body: Vec::new(),
            transition: changes,
            permit,
        };
        send.send(block).unwrap();
        drop(send);
        let (notify, notified) = std::sync::mpsc::sync_channel(1);
        let waker = waker(Arc::new(Notify(notify)));
        let mut next = Box::pin(Arc::clone(&semaphore).acquire_owned());
        assert!(next.as_mut().poll(&mut Context::from_waker(&waker)).is_pending());
        let (wake, _woken) = std::sync::mpsc::sync_channel(1);
        let (running, _stopped) = tokio::sync::oneshot::channel();
        #[expect(
            clippy::disallowed_methods,
            reason = "The test blocks the real commit under its import guard and observes the native semaphore wake, without a product hook."
        )]
        let (early, result) = std::thread::scope(|scope| {
            let held = store.import_lock().write();
            let (started, starting) = std::sync::mpsc::sync_channel(1);
            let committed = scope.spawn({
                let store = &store;
                let wake = &wake;
                let running = &running;
                let semaphore = &semaphore;
                move || {
                    started.send(()).unwrap();
                    import::commit(store, read, wake, running, semaphore)
                }
            });
            wait::receive("the archive committer starts", &starting).unwrap();
            let early = notified.recv_timeout(Duration::from_secs(1));
            drop(held);
            (early, committed.join().unwrap())
        });
        assert!(
            matches!(early, Err(std::sync::mpsc::RecvTimeoutError::Timeout)),
            "permit released before commit left its import guard"
        );
        assert!(matches!(result, Err(import::ImportError::Commit { block: 2, .. })));
        assert!(semaphore.is_closed(), "failed commit must wake a blocked producer");
        assert!(next.as_mut().poll(&mut Context::from_waker(&waker)).is_ready());
    });
}

/// A runtime exporting its version and empty metadata, which closing types storage with.
fn code(spec_version: u32, system_version: u8) -> Vec<u8> {
    runtime::metadata_code(spec_version, system_version, runtime::empty_metadata())
}

/// The parent post-state of the sample archive's bootstrap at block 1: its initial runtime only.
fn source(path: &Path, layouts: &[StateVersion]) -> (Request, Vec<Finalized>, Vec<Row>, Vec<u8>) {
    let child = ChildInfo::new_default(b"child");
    let mut memory = PrefixedMemoryDB::<BlakeTwo256>::default();
    let mut child_root = sp_trie::child_delta_trie_root::<LayoutV0<BlakeTwo256>, _, _, _, _, _, _>(
        child.keyspace(),
        &mut memory,
        EMPTY_TRIE_ROOT,
        [(b"a".as_slice(), Some(vec![3; 80].as_slice()))],
        None,
        None,
    )
    .unwrap();
    let initial = vec![
        (CODE.to_vec(), code(1, 1)),
        (b"same".to_vec(), vec![7; 80]),
        (vec![8; 33], vec![8; 80]),
        (child.prefixed_storage_key().to_vec(), child_root.as_bytes().to_vec()),
    ];
    let root = sp_trie::delta_trie_root::<LayoutV0<BlakeTwo256>, _, _, _, _, _>(
        &mut memory,
        EMPTY_TRIE_ROOT,
        initial.iter().map(|(key, value)| (key.as_slice(), Some(value.as_slice()))),
        None,
        None,
    )
    .unwrap();
    let mut memories = vec![memory.clone()];
    let bodies = core::iter::once(Vec::new())
        .chain((0..layouts.len()).map(|index| {
            vec![
                OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&vec![index as u8 + 1; 80]))
                    .unwrap(),
            ]
        }))
        .collect::<Vec<_>>();
    let mut headers = vec![Header {
        number: 1,
        parent_hash: sp_core::H256::zero(),
        state_root: root,
        extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V0),
        digest: Default::default(),
    }];
    for (index, &version) in layouts.iter().enumerate() {
        child_root = sp_trie::child_delta_trie_root::<LayoutV1<BlakeTwo256>, _, _, _, _, _, _>(
            child.keyspace(),
            &mut memory,
            child_root,
            [(b"a".as_slice(), (if index == 0 { Some(vec![4; 80]) } else { None }).as_deref())],
            None,
            None,
        )
        .unwrap();
        let mut changes = vec![
            (b"same".to_vec(), Some(vec![7; 80])),
            (vec![8; 33], (index == 0).then_some(vec![9; 80])),
            (
                child.prefixed_storage_key().to_vec(),
                (index == 0).then_some(child_root.as_bytes().to_vec()),
            ),
        ];
        if index == 0 {
            changes.push((CODE.to_vec(), Some(code(2, 2))));
        }
        if index == 1 {
            changes.push((b"later".to_vec(), Some(vec![5; 80])));
        }
        let root = sp_trie::delta_trie_root::<LayoutV1<BlakeTwo256>, _, _, _, _, _>(
            &mut memory,
            headers.last().unwrap().state_root,
            changes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
            None,
            None,
        )
        .unwrap();
        headers.push(Header {
            number: index as u32 + 2,
            parent_hash: headers.last().unwrap().hash(),
            state_root: root,
            extrinsics_root: BlakeTwo256::ordered_trie_root(
                bodies[index + 1].iter().map(Encode::encode).collect(),
                version,
            ),
            digest: Default::default(),
        });
        memories.push(memory.clone());
    }
    // reason: every block's hard fork restates the one set, so the store adopts each without a
    // justification and the client's import of one crosses none.
    let forks: Vec<_> = headers
        .iter()
        .map(|header| AuthoritySetHardFork::<shukuzo_core::block::Block> {
            set_id: 0,
            block: (header.hash(), header.number),
            authorities: vec![(ed25519::Public::from_raw([1; 32]).into(), 1)],
            last_finalized: None,
        })
        .collect();
    let document = shukuzo_test_support::spec::small(&forks);
    let chain = chain(&forks);
    let minting = shukuzo_test_utils::directory::scratch();
    let mut authorities = store(minting.path(), crate::tests::chain(&forks)).authority_set();
    let finalized = headers
        .iter()
        .map(|header| authorities.advance(slice::from_ref(header), None).unwrap().unwrap())
        .collect::<Vec<_>>();
    let _ = sample_archive(path, &chain);
    {
        let db = open(path);
        for ((block, memory), body) in headers.iter().zip(memories).zip(&bodies) {
            header(&db, block);
            nodes(&db, memory);
            put(&db, "col5", &key(block), &body.encode());
        }
    }
    let mut rows = initial
        .into_iter()
        .map(|(key, value)| Row { child: None, key, value: StorageBytes::inline(value) })
        .collect::<Vec<_>>();
    rows.push(Row {
        child: Some(child.clone()),
        key: b"a".to_vec(),
        value: StorageBytes::inline(vec![3; 80]),
    });
    (chain, finalized, rows, document)
}

#[test]
fn import_uses_parent_runtime_and_preserves_values() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (chain, finalized, rows, _document) =
        source(directory.path(), &[StateVersion::V0, StateVersion::V1]);
    let headers = finalized.iter().map(|value| value.header().clone()).collect::<Vec<_>>();
    let child = ChildInfo::new_default(b"child");
    let secondary = shukuzo_test_utils::directory::scratch();
    let source = Db::open(directory.path(), secondary.path(), &chain).unwrap();
    let destination = shukuzo_test_utils::directory::scratch();
    let store = store(destination.path(), chain);
    let _ = {
        let _import = store.import_lock().write();
        store.bootstrap(rows.into_iter().map(Ok), &finalized[0], None)
    }
    .unwrap();
    let point = finalized[0].header().number;
    {
        let _closing = store.import_lock().upgradable_read();
        store.close().map(|closed| assert_eq!(closed, Some(point..=point)))
    }
    .unwrap();
    for index in 1..headers.len() {
        let import = store.import_lock().write();
        let state = store.state().unwrap();
        assert_eq!(state.merkle().unwrap().root(), headers[index - 1].state_root);
        let mut diff = Diff::new(
            &source,
            &state.merkle().unwrap().root(),
            &headers[index].state_root,
            shukuzo_store::SeedableRandomState::fixed(),
        );
        let changes = import::changes(&mut diff, headers[index].number).unwrap().0;
        if index == 1 {
            assert!(
                changes
                    .main
                    .iter()
                    .any(|(key, value)| key == b"same" && value == &Some(vec![7; 80]))
            );
        }
        let candidate =
            import::block(&state, changes, &finalized[index], body(&source, &finalized[index]))
                .unwrap();
        let version = candidate.version;
        assert_eq!(version, if index == 1 { StateVersion::V0 } else { StateVersion::V1 });
        // reason: history begins after the bootstrap block, whose successor closes first.
        let _ = store.close().unwrap();
        let proven = store.commit(candidate, &finalized[index]).unwrap();
        drop(import);
        assert_eq!(
            proven.merkle(proven.blocks()[0].1.header().number).unwrap().0.root(),
            headers[index].state_root
        );
        assert_eq!(store.state().unwrap().merkle().unwrap().root(), headers[index].state_root);
    }
    assert_eq!(store.state().unwrap().storage(b"same").unwrap(), Some(vec![7; 80]));
    assert_eq!(store.state().unwrap().child_storage(&child, b"a").unwrap(), None);
}

/// Each short key that is a byte prefix of another key beside `:code` and a FRAME key, or that
/// `:code` prefixes: written hashed, rewritten inline and deleted by blocks executed through `Ext`
/// over the `BlockTrie` at their parent, imported from an archive whose roots the SDK computed, and
/// proven at each block; and held by the archive state the store bootstraps from.
#[test]
fn prefix_keys_match_sdk_roots() {
    let frame =
        [sp_crypto_hashing::twox_128(b"System"), sp_crypto_hashing::twox_128(b"Number")].concat();
    let writes = [Some(vec![1; 40]), Some(vec![2; 3]), None];
    for short in [b":cod".to_vec(), b":code_old".to_vec(), Vec::new(), frame[..16].to_vec()] {
        for held in [false, true] {
            let directory = shukuzo_test_utils::directory::scratch();
            let mut initial = vec![
                (CODE.to_vec(), code(1, 1)),
                (frame.clone(), vec![7; 4]),
                ([&frame[..], &[1; 8]].concat(), vec![8; 40]),
            ];
            if held {
                initial.push((short.clone(), vec![3; 5]));
            }
            let mut memory = PrefixedMemoryDB::<BlakeTwo256>::default();
            let mut roots = vec![
                sp_trie::delta_trie_root::<LayoutV0<BlakeTwo256>, _, _, _, _, _>(
                    &mut memory,
                    EMPTY_TRIE_ROOT,
                    initial.iter().map(|(key, value)| (key.as_slice(), Some(value.as_slice()))),
                    None,
                    None,
                )
                .unwrap(),
            ];
            let mut memories = vec![memory.clone()];
            for value in &writes {
                let root = sp_trie::delta_trie_root::<LayoutV1<BlakeTwo256>, _, _, _, _, _>(
                    &mut memory,
                    *roots.last().unwrap(),
                    [(short.as_slice(), value.as_deref())],
                    None,
                    None,
                )
                .unwrap();
                roots.push(root);
                memories.push(memory.clone());
            }
            let mut headers: Vec<Header> = Vec::new();
            for (index, root) in roots.into_iter().enumerate() {
                headers.push(Header {
                    number: index as u32 + 1,
                    #[expect(
                        clippy::disallowed_methods,
                        reason = "a test chain's first header has the zero parent, as the SDK's genesis block builder sets genesis's"
                    )]
                    parent_hash: headers.last().map(Header::hash).unwrap_or_default(),
                    state_root: root,
                    extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V0),
                    digest: Default::default(),
                });
            }
            let forks: Vec<_> = headers
                .iter()
                .enumerate()
                .map(|(index, header)| AuthoritySetHardFork::<shukuzo_core::block::Block> {
                    set_id: index as u64,
                    block: (header.hash(), header.number),
                    authorities: vec![(ed25519::Public::from_raw([1; 32]).into(), 1)],
                    last_finalized: None,
                })
                .collect();
            let chain = chain(&forks);
            let _ = sample_archive(directory.path(), &chain);
            {
                let db = open(directory.path());
                for (block, memory) in headers.iter().zip(memories) {
                    header(&db, block);
                    nodes(&db, memory);
                    put(&db, "col5", &key(block), &Vec::<OpaqueExtrinsic>::new().encode());
                }
            }
            let secondary = shukuzo_test_utils::directory::scratch();
            let source = Db::open(directory.path(), secondary.path(), &chain).unwrap();
            let destination = shukuzo_test_utils::directory::scratch();
            let store = store(destination.path(), chain);
            let mut authorities = store.authority_set();
            let finalized = headers
                .iter()
                .map(|header| authorities.advance(slice::from_ref(header), None).unwrap().unwrap())
                .collect::<Vec<_>>();
            let _ = {
                let _import = store.import_lock().write();
                let rows = Diff::new(
                    &source,
                    &EMPTY_TRIE_ROOT,
                    &headers[0].state_root,
                    shukuzo_store::SeedableRandomState::fixed(),
                )
                .map(|row| {
                    let row = row.unwrap();
                    let value = row.value.unwrap();
                    Ok(Row { child: row.child, key: row.key, value })
                });
                store.bootstrap(rows, &finalized[0], None)
            }
            .map_err(|error| format!("bootstrap holding {short:?}: {error:?}"))
            .unwrap();
            let _ = {
                let _closing = store.import_lock().upgradable_read();
                store.close()
            }
            .unwrap();
            let keys = BTreeSet::from([
                short.clone(),
                CODE.to_vec(),
                frame.clone(),
                b":code_older".to_vec(),
            ]);
            for (index, value) in writes.iter().enumerate() {
                let finalized = &finalized[index + 1];
                let header = finalized.header();
                let import = store.import_lock().write();
                let state = store.state().unwrap();
                {
                    let mut overlay = OverlayedChanges::<BlakeTwo256>::default();
                    let mut ext = Ext::new(&mut overlay, &state, None);
                    ext.place_storage(short.clone(), value.clone());
                    assert_eq!(
                        ext.storage_root(StateVersion::V1),
                        header.state_root.as_bytes(),
                        "executed write of {short:?} at block {}",
                        header.number
                    );
                }
                let mut rows = Diff::new(
                    &source,
                    &state.merkle().unwrap().root(),
                    &header.state_root,
                    shukuzo_store::SeedableRandomState::fixed(),
                );
                let candidate = import::block(
                    &state,
                    import::changes(&mut rows, header.number).unwrap().0,
                    finalized,
                    body(&source, finalized),
                )
                .unwrap();
                let _ = store.close().unwrap();
                let _ = store
                    .commit(candidate, finalized)
                    .map_err(|error| format!("import of {short:?}: {error:?}"))
                    .unwrap();
                drop(import);
                assert_eq!(store.state().unwrap().merkle().unwrap().root(), header.state_root);
                let proof =
                    shukuzo_store::proof::produce::point(&store, header.number, None, &keys, None)
                        .unwrap();
                let Either::Left(read) = proof
                    .verify(
                        store.chain(),
                        &Arc::new(shukuzo_core::memory::Budget::new(256 << 20).unwrap()),
                    )
                    .unwrap()
                else {
                    panic!("point proof")
                };
                assert_eq!(read.values()[&short], *value);
                assert_eq!(read.values()[CODE], Some(code(1, 1)));
                assert_eq!(read.values()[b":code_older".as_slice()], None);
            }
        }
    }
}

/// A keep-all store at `path`, as the import command opens one.
pub(crate) fn store(path: &Path, chain: Request) -> Arc<Store> {
    Store::open(
        path,
        chain,
        Vec::new(),
        Some(Pruning::default()),
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            pools: shukuzo_store::Pools {
                state: Arc::new(ThreadPoolBuilder::new().num_threads(2).build().unwrap()),
                closing: Arc::new(ThreadPoolBuilder::new().num_threads(2).build().unwrap()),
                sync: shukuzo_store::sync::testing::observed,
            },
            budgets: shukuzo_store::Budgets {
                cache_bytes: 64 << 20,
                open_files: crate::service::OPEN_FILES,
            },
        },
        None,
        &crate::tests::RANDOMNESS,
    )
    .unwrap()
}

/// A block's body, read as the import loop reads it.
pub(crate) fn body(source: &Db, finalized: &Finalized) -> Vec<u8> {
    source.body(finalized).unwrap().unwrap()
}

mod indexed;
mod refusal;
mod resume;
mod start;

#[test]
fn import_runtime_follows_hash_and_substitute() {
    let directory = shukuzo_test_utils::directory::scratch();
    let layouts = [StateVersion::V0, StateVersion::V1, StateVersion::V0, StateVersion::V0];
    let (_chain, finalized, rows, document) = source(directory.path(), &layouts);
    let mut document: serde_json::Value = serde_json::from_slice(&document).unwrap();
    document["codeSubstitutes"] =
        serde_json::json!({"3": format!("0x{}", hex::encode(code(2, 1)))});
    let chain = Request::new(
        &serde_json::to_vec(&document).unwrap(),
        &crate::tests::executor(),
        NonZeroU32::new(32),
    )
    .unwrap()
    .0;
    let secondary = shukuzo_test_utils::directory::scratch();
    let source = Db::open(directory.path(), secondary.path(), &chain).unwrap();
    let destination = shukuzo_test_utils::directory::scratch();
    let store = store(destination.path(), chain);
    let _ = {
        let _import = store.import_lock().write();
        store.bootstrap(rows.into_iter().map(Ok), &finalized[0], None)
    }
    .unwrap();
    let point = finalized[0].header().number;
    {
        let _closing = store.import_lock().upgradable_read();
        store.close().map(|closed| assert_eq!(closed, Some(point..=point)))
    }
    .unwrap();
    for (index, &layout) in layouts.iter().enumerate() {
        let parent = finalized[index].header();
        let target = &finalized[index + 1];

        let mut diff = Diff::new(
            &source,
            &parent.state_root,
            &target.header().state_root,
            shukuzo_store::SeedableRandomState::fixed(),
        );
        let import = store.import_lock().write();
        let candidate = import::block(
            &store.state().unwrap(),
            import::changes(&mut diff, target.header().number).unwrap().0,
            target,
            body(&source, target),
        )
        .unwrap();
        assert_eq!(candidate.version, layout);
        {
            let state = store.state().unwrap();
            let selected = state.code(sp_core::traits::CallContext::Onchain).unwrap();
            let expected = match index {
                0 => code(1, 1),
                1 => code(2, 2),
                _ => code(2, 1),
            };
            assert_eq!(selected.code().hash(), sp_crypto_hashing::blake2_256(&expected));
            assert_eq!(selected.substitute(), (index >= 2).then_some(3));
        }
        // reason: history begins after the bootstrap block, whose successor closes first.
        let _ = store.close().unwrap();
        let proven = store.commit(candidate, target).unwrap();
        drop(import);
        assert_eq!(
            proven.merkle(proven.blocks()[0].1.header().number).unwrap().0.root(),
            target.header().state_root
        );
        if index == 2 {
            let state = store.state().unwrap();
            assert_eq!(state.storage(CODE).unwrap(), Some(code(2, 2)));
        }
    }
}

mod unfinalized;

#[test]
fn closing_thread_reports_its_final_error_to_commits() {
    let (directory, store, finalized) = crate::tests::closing_store();
    let changed = store.changed().unwrap();
    crate::tests::store_mode(directory.path(), 0o555);
    let (wake, woken) = std::sync::mpsc::sync_channel(1);
    wake.send(()).unwrap();
    drop(wake);
    let super::ImportError::Close(error) = super::close(&store, &woken).unwrap_err() else {
        panic!("closing failed with another error");
    };
    let shukuzo_store::StoreError::ProgressClosed(failure) = &*error else {
        panic!("a failed close is the store's own failure: {error:?}");
    };
    crate::tests::store_mode(directory.path(), 0o755);
    assert!(
        matches!(futures::FutureExt::now_or_never(changed), Some(Err(_))),
        "closing must wake waiting commits with its failure"
    );
    let commit = crate::tests::closing_commit(&store, &finalized).unwrap_err();
    let shukuzo_store::StoreError::ProgressClosed(held) = commit else {
        panic!("a commit returns the store's own failure: {commit:?}");
    };
    assert!(Arc::ptr_eq(&held, failure));
}

#[test]
fn closing_thread_finishes_normally_without_failing_commits() {
    let (_directory, store, finalized) = crate::tests::closing_store();
    let (wake, woken) = std::sync::mpsc::sync_channel(1);
    drop(wake);
    super::close(&store, &woken).unwrap();
    crate::tests::closing_commit(&store, &finalized).unwrap();
}

#[test]
fn closing_worker_panic_fails_waiting_commits() {
    let (_directory, store, finalized) = crate::tests::closing_store();
    let changed = store.changed().unwrap();
    let (wake, woken) = std::sync::mpsc::sync_channel(1);
    wake.send(()).unwrap();
    drop(wake);
    let head = store.head();
    shukuzo_store::testing::before_close(&store, || panic!("closing worker panic"));
    let panic =
        std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| super::close(&store, &woken)));
    let _ = panic.unwrap_err();
    assert!(
        matches!(futures::FutureExt::now_or_never(changed), Some(Err(_))),
        "a panicking worker must wake waiting commits with its failure"
    );
    let error = crate::tests::closing_commit(&store, &finalized).unwrap_err();
    assert_eq!(error.kind(), shukuzo_store::ErrorKind::Backend);
    assert!(matches!(error, shukuzo_store::StoreError::MissingWorker), "{error:?}");
    let Some(shukuzo_store::End::Failed(failure)) = store.ended() else {
        panic!("the closing worker's failure is the store's end");
    };
    assert_eq!(
        failure.downcast_ref::<crate::closing::ClosingError>(),
        Some(&crate::closing::ClosingError)
    );
    assert_eq!(store.head(), head);
}
