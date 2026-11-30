use std::path::Path;
use std::sync::Arc;

use parity_scale_codec::Encode as _;
use shukuzo_store::chain::Request;
use shukuzo_store::finality::Finalized;
use shukuzo_store::verify::Proven;
use shukuzo_store::{ErrorKind, Store, Unfinalized};
use sp_runtime::OpaqueExtrinsic;
use sp_state_machine::Backend as _;
use sp_storage::{ChildInfo, StateVersion};

use crate::archive::Db;
use crate::archive::tests::{key, open, put};
use crate::archive::trie::Diff;
use crate::import::tests::source;
use crate::{archive, import};

fn store(path: &Path, document: &[u8]) -> Arc<Store> {
    import::tests::store(
        path,
        Request::new(document, &crate::tests::executor(), core::num::NonZeroU32::new(32))
            .unwrap()
            .0,
    )
}

fn snapshot(store: &Store) -> Vec<Vec<u8>> {
    let state = store.state().unwrap();
    let mut main = Vec::new();
    let mut key = Vec::new();
    while let Some(next) = state.next_storage_key(&key).unwrap() {
        main.push((next.clone(), state.storage(&next).unwrap().unwrap()));
        key = next;
    }
    let child = ChildInfo::new_default(b"child");
    let mut children = Vec::new();
    let mut key = Vec::new();
    while let Some(next) = state.next_child_storage_key(&child, &key).unwrap() {
        children.push((next.clone(), state.child_storage(&child, &next).unwrap().unwrap()));
        key = next;
    }
    vec![main.encode(), children.encode(), state.merkle().unwrap().encode(0), store.head().encode()]
}

fn attempt(
    store: &Store,
    source: &Db,
    finalized: &Finalized,
    fault: &str,
) -> Result<Proven, Box<dyn core::error::Error + Send + Sync>> {
    let number = finalized.header().number;
    let body = source.body(finalized)?.ok_or(archive::ReadError::Missing(archive::BODY))?;
    let _ = {
        let _closing = store.import_lock().upgradable_read();
        store.close()
    }?;
    let _import = store.import_lock().write();
    let state = store.state()?;
    let mut rows = Diff::new(
        source,
        &state.merkle().unwrap().root(),
        &finalized.header().state_root,
        shukuzo_store::SeedableRandomState::fixed(),
    );
    let mut candidate =
        import::block(&state, import::changes(&mut rows, number)?.0, finalized, body)?;
    if fault == "root" {
        candidate.changes = Unfinalized::new(
            finalized.header().clone(),
            Vec::new(),
            Vec::new(),
            StateVersion::V1,
            shukuzo_store::Parents::seeded(shukuzo_store::SeedableRandomState::fixed()),
        );
    }
    Ok(store.commit(candidate, finalized)?)
}

#[test]
fn import_resumes_without_gap() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (chain, finalized, rows, document) =
        source(directory.path(), &[StateVersion::V0, StateVersion::V1]);
    let secondary = shukuzo_test_utils::directory::scratch();
    let original = Db::open(directory.path(), secondary.path(), &chain).unwrap();
    let destination = shukuzo_test_utils::directory::scratch();
    let uninterrupted = store(destination.path(), &document);
    assert_eq!(uninterrupted.head(), None);
    let _ = {
        let _import = uninterrupted.import_lock().write();
        uninterrupted.bootstrap(rows.clone().into_iter().map(Ok), &finalized[0], None)
    }
    .unwrap();
    let initial = snapshot(&uninterrupted);
    assert!(matches!(
        attempt(&uninterrupted, &original, &finalized[2], "").unwrap_err().downcast_ref(),
        Some(error @ shukuzo_store::StoreError::ParentMismatch { block: 3 }) if error.kind() == ErrorKind::Source
    ));
    assert_eq!(snapshot(&uninterrupted), initial);
    for target in &finalized[1..] {
        let next = uninterrupted.head().unwrap().0.checked_add(1).unwrap();
        assert_eq!(next, target.header().number);
        let _ = attempt(&uninterrupted, &original, target, "").unwrap();
    }
    let complete = snapshot(&uninterrupted);

    for fault in ["missing", "malformed", "count", "body", "root", "drop"] {
        let directory = shukuzo_test_utils::directory::scratch();
        let (_, _, _, input) = source(directory.path(), &[StateVersion::V0, StateVersion::V1]);
        assert_eq!(input, document);
        {
            let db = open(directory.path());
            let key = key(finalized[2].header());
            match fault {
                "missing" => db.delete_cf(db.cf_handle("col5").unwrap(), key).unwrap(),
                "malformed" => put(&db, "col5", &key, &[255]),
                "count" => put(&db, "col5", &key, &parity_scale_codec::Compact(u32::MAX).encode()),
                "body" => put(&db, "col5", &key, &Vec::<OpaqueExtrinsic>::new().encode()),
                _ => {}
            }
        }
        let secondary = shukuzo_test_utils::directory::scratch();
        let source = Db::open(directory.path(), secondary.path(), &chain).unwrap();
        let destination = shukuzo_test_utils::directory::scratch();
        let interrupted = store(destination.path(), &document);
        let _ = {
            let _import = interrupted.import_lock().write();
            interrupted.bootstrap(rows.clone().into_iter().map(Ok), &finalized[0], None)
        }
        .unwrap();
        let _ = attempt(&interrupted, &source, &finalized[1], "").unwrap();
        let position = interrupted.head();
        assert_eq!(position, Some((2, finalized[1].hash())));
        let previous = snapshot(&interrupted);
        if fault == "drop" {
            let _import = interrupted.import_lock().write();
            let state = interrupted.state().unwrap();
            let previous = state.merkle().unwrap().root();
            let mut diff = Diff::new(
                &source,
                &previous,
                &finalized[2].header().state_root,
                shukuzo_store::SeedableRandomState::fixed(),
            );
            let candidate = import::block(
                &state,
                import::changes(&mut diff, finalized[2].header().number).unwrap().0,
                &finalized[2],
                import::tests::body(&source, &finalized[2]),
            )
            .unwrap();
            drop(candidate);
        } else {
            let error = attempt(&interrupted, &source, &finalized[2], fault).unwrap_err();
            match fault {
                "missing" => {
                    assert!(matches!(error.downcast_ref(), Some(archive::ReadError::Missing(5))))
                }
                "malformed" => assert!(matches!(
                    error.downcast_ref(),
                    Some(error @ shukuzo_store::StoreError::MalformedBody)
                        if error.kind() == ErrorKind::Source
                )),
                "count" => assert!(matches!(
                    error.downcast_ref(),
                    Some(error @ shukuzo_store::StoreError::MalformedBody)
                        if error.kind() == ErrorKind::Source
                )),
                "body" => assert!(matches!(
                    error.downcast_ref(),
                    Some(error @ shukuzo_store::StoreError::ExtrinsicsRootMismatch { block: 3, found: _ }) if error.kind() == ErrorKind::Source
                )),
                "root" => assert!(matches!(
                    error.downcast_ref(),
                    Some(error @ shukuzo_store::StoreError::StateRootMismatch { block: 3, found: _ }) if error.kind() == ErrorKind::Source
                )),
                _ => panic!("fault"),
            }
        }
        assert_eq!(interrupted.head(), position, "{fault}");
        assert_eq!(snapshot(&interrupted), previous, "{fault}");
        drop(interrupted);
        drop(source);

        let resumed = store(destination.path(), &document);
        assert_eq!(resumed.head(), position, "{fault}");
        assert_eq!(snapshot(&resumed), previous, "{fault}");
        let next = resumed.head().unwrap().0.checked_add(1).unwrap();
        assert_eq!(next, 3);
        let _ = attempt(&resumed, &original, &finalized[next as usize - 1], "").unwrap();
        assert_eq!(resumed.head(), Some((3, finalized[2].hash())));
        assert_eq!(snapshot(&resumed), complete, "{fault}");
        assert_eq!(
            resumed.state().unwrap().merkle().unwrap().root(),
            finalized[2].header().state_root
        );
        assert!(matches!(
            attempt(&resumed, &original, &finalized[2], "").unwrap_err().downcast_ref(),
            Some(error @ shukuzo_store::StoreError::ParentMismatch { block: 3 }) if error.kind() == ErrorKind::Source
        ));
        assert_eq!(snapshot(&resumed), complete, "{fault} repeated successor");
    }
}

/// A kill loses only the unfinalized tail; the completed archive batch remains root-identical.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test re-runs its own binary as the child that is killed, and the variable is how the child knows it is the child"
)]
fn archive_batch_finality_survives_kill() {
    if let Some(directory) = std::env::var_os("SHUKUZO_ARCHIVE_BATCH_CHILD") {
        archive_batch_child(Path::new(&directory));
    }
    let directory = shukuzo_test_utils::directory::scratch();
    let input = directory.path().join("source");
    let mut layouts = vec![StateVersion::V1; 34];
    layouts[0] = StateVersion::V0;
    let (chain, blocks, rows, document) = source(&input, &layouts);
    {
        let db = open(&input);
        put(&db, "col0", b"final", &key(blocks.last().unwrap().header()));
    }
    std::fs::write(directory.path().join("chain.json"), &document).unwrap();
    let destination = directory.path().join("store");
    let initial = store(&destination, &document);
    {
        let _import = initial.import_lock().write();
        let _ = initial.bootstrap(rows.into_iter().map(Ok), &blocks[0], None).unwrap();
    }
    initial.close_all().unwrap();
    let closed = initial.closed();
    drop(initial);
    assert!(closed.wait(core::time::Duration::ZERO));
    let _ = closed.head().unwrap().unwrap();
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "import::tests::resume::archive_batch_finality_survives_kill",
            "--nocapture",
        ])
        .env("SHUKUZO_ARCHIVE_BATCH_CHILD", directory.path())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    shukuzo_test_utils::wait::stdout(
        &mut child,
        "the archive committer stages its batch",
        shukuzo_test_utils::process::PROGRESS,
        |line| line.contains("ARCHIVE_BATCH_READY"),
    );
    child.kill().unwrap();
    assert!(!shukuzo_test_utils::wait::exit(&mut child, shukuzo_test_utils::wait::STOP).success());
    let resumed = store(&destination, &document);
    assert_eq!(resumed.head(), Some((31, blocks[30].hash())));
    assert_eq!(*resumed.state().unwrap().root(), blocks[30].header().state_root);
    let secondary = shukuzo_test_utils::directory::scratch();
    let source = Db::open(&input, secondary.path(), &chain).unwrap();
    let (running, _stopped) = tokio::sync::oneshot::channel();
    import::import(&resumed, &source, sp_storage::Storage::default(), &running).unwrap();
    let target = blocks.last().unwrap();
    assert_eq!(resumed.head(), Some((35, target.hash())));
    assert_eq!(*resumed.state().unwrap().root(), target.header().state_root);
    let reference = shukuzo_test_utils::directory::scratch();
    let uninterrupted = store(reference.path(), &document);
    import::import(&uninterrupted, &source, sp_storage::Storage::default(), &running).unwrap();
    assert_eq!(snapshot(&resumed), snapshot(&uninterrupted));
}

fn archive_batch_child(directory: &Path) -> ! {
    use std::io::Write as _;
    let document = std::fs::read(directory.join("chain.json")).unwrap();
    let store = store(&directory.join("store"), &document);
    let secondary = directory.join("secondary-child");
    std::fs::create_dir(&secondary).unwrap();
    let source = Db::open(&directory.join("source"), &secondary, store.chain()).unwrap();
    let semaphore = Arc::new(tokio::sync::Semaphore::new(import::READ_AHEAD_BYTES));
    let (send, read) = std::sync::mpsc::sync_channel(34);
    import::blocks(
        &source,
        store.authority_set(),
        1..=35,
        store.state().unwrap().root(),
        &send,
        &semaphore,
        *store.hasher(),
    )
    .unwrap();
    drop(send);
    let (wake, _woken) = std::sync::mpsc::sync_channel(1);
    let (running, _stopped) = tokio::sync::oneshot::channel();
    let pending = import::commit(&store, read, &wake, &running, &semaphore).unwrap();
    assert_eq!(pending.len(), 4);
    assert_eq!(store.head().unwrap().0, 31);
    println!("ARCHIVE_BATCH_READY");
    std::io::stdout().flush().unwrap();
    let (_hold, killed) = std::sync::mpsc::sync_channel::<()>(0);
    shukuzo_test_utils::wait::receive("the parent kills the archive child", &killed).unwrap();
    panic!("the parent did not kill the archive child");
}
