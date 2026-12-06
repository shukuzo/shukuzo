use crate::archive::Db;
use crate::archive::tests::{header, key, open, put};
use crate::import;
use crate::import::ImportError;
use crate::import::tests::{source, store};
use shukuzo_store::Store;
use shukuzo_store::finality::Finalized;
use sp_core::H256;
use sp_storage::{StateVersion, Storage};
use std::sync::Arc;

fn setup(
    layouts: &[StateVersion],
    bootstrapped: bool,
    prepare: impl FnOnce(&rocksdb::DB, &shukuzo_store::chain::Request, &[Finalized]),
) -> (shukuzo_test_utils::directory::Scratch, Vec<Finalized>, Db, Arc<Store>) {
    let directory = shukuzo_test_utils::directory::scratch();
    let path = directory.path().join("source");
    let (chain, blocks, rows, _) = source(&path, layouts);
    {
        let db = open(&path);
        put(&db, "col0", b"final", &key(blocks.last().unwrap().header()));
        prepare(&db, &chain, &blocks);
    }
    let secondary = directory.path().join("secondary");
    std::fs::create_dir(&secondary).unwrap();
    let source = Db::open(&path, &secondary, &chain).unwrap();
    let store = store(&directory.path().join("store"), chain);
    if bootstrapped {
        let _import = store.import_lock().write();
        let _ = store.bootstrap(rows.into_iter().map(Ok), &blocks[0], None).unwrap();
    }
    (directory, blocks, source, store)
}

fn attempt(store: &Arc<Store>, source: &Db) -> Result<(), ImportError> {
    let (running, _stopped) = tokio::sync::oneshot::channel();
    import::import(store, source, Storage::default(), &running)
}

#[test]
fn before_fork_refuses_without_state() {
    let (_directory, _, source, store) = setup(&[], false, |db, chain, _| {
        put(db, "col0", b"final", &key(chain.genesis()));
    });
    assert!(matches!(attempt(&store, &source), Err(ImportError::BeforeFork)));
    assert_eq!(store.head(), None);
}

#[test]
fn behind_refuses_without_committing() {
    let (directory, blocks, source, store) = setup(&[StateVersion::V0], false, |_, _, _| {});
    attempt(&store, &source).unwrap();
    drop(source);
    let path = directory.path().join("source");
    {
        let db = open(&path);
        put(&db, "col0", b"final", &key(blocks[0].header()));
    }
    let secondary = directory.path().join("secondary-again");
    std::fs::create_dir(&secondary).unwrap();
    let source = Db::open(&path, &secondary, store.chain()).unwrap();
    assert!(matches!(attempt(&store, &source), Err(ImportError::Behind(2))));
    assert_eq!(store.head(), Some((2, blocks[1].hash())));
}

#[test]
fn mismatch_refuses_without_committing() {
    let (_directory, blocks, source, store) = setup(&[StateVersion::V0], true, |db, _, blocks| {
        let mut other = blocks[0].header().clone();
        other.state_root = H256::repeat_byte(42);
        header(db, &other);
    });
    assert!(matches!(attempt(&store, &source), Err(ImportError::Mismatch(1))));
    assert_eq!(store.head(), Some((1, blocks[0].hash())));
}

#[test]
fn finality_without_state_refuses_archive_resume() {
    let (_directory, blocks, source, store) = setup(&[], false, |_, _, _| {});
    let mut authorities = store.authority_set();
    assert_eq!(import::resume(&source, 1, None, &authorities).unwrap(), None);
    let _ = authorities.advance(core::slice::from_ref(blocks[0].header()), None).unwrap().unwrap();
    assert!(matches!(
        import::resume(&source, 1, None, &authorities),
        Err(ImportError::FinalityWithoutState)
    ));
}

#[test]
fn missing_archive_rows_refuse_before_committing() {
    for bootstrapped in [false, true] {
        let (_directory, blocks, source, store) =
            setup(&[StateVersion::V0], bootstrapped, |db, _, blocks| {
                let key = if bootstrapped {
                    2u32.to_be_bytes().to_vec()
                } else {
                    blocks[0].hash().as_bytes().to_vec()
                };
                db.delete_cf(db.cf_handle("col3").unwrap(), key).unwrap();
            });
        let error = attempt(&store, &source).unwrap_err();
        assert!(matches!(
            (bootstrapped, error),
            (false, ImportError::MissingFork) | (true, ImportError::MissingBlock(2))
        ));
        assert_eq!(store.head(), bootstrapped.then_some((1, blocks[0].hash())));
    }
}

/// Reader completion alone permits the final partial batch, including an empty resume.
#[test]
fn archive_eof_finalizes_partial_batches_and_resumes_empty() {
    for count in [0, 1, 30, 34, 63] {
        let mut layouts = vec![StateVersion::V1; count];
        if let Some(first) = layouts.first_mut() {
            *first = StateVersion::V0;
        }
        let (directory, blocks, source, original) = setup(&layouts, true, |_, _, _| {});
        attempt(&original, &source).unwrap();
        let target = blocks.last().unwrap();
        assert_eq!(original.head(), Some((target.header().number, target.hash())));
        assert_eq!(*original.state().unwrap().root(), target.header().state_root);
        attempt(&original, &source).unwrap();
        let chain = original.chain().clone();
        let closed = original.closed();
        drop(original);
        assert!(closed.wait(core::time::Duration::ZERO));
        assert_eq!(closed.head().unwrap().unwrap(), Some((target.header().number, target.hash())));
        let reopened = store(&directory.path().join("store"), chain.into());
        assert_eq!(reopened.head(), Some((target.header().number, target.hash())));
        assert_eq!(*reopened.state().unwrap().root(), target.header().state_root);
    }
}

/// A failed reader or invalid body leaves only complete batches finalized; restart re-stages the tail.
#[test]
fn archive_failure_does_not_finalize_partial_batch() {
    let mut layouts = vec![StateVersion::V1; 34];
    layouts[0] = StateVersion::V0;
    for fault in ["missing", "malformed", "body"] {
        let (directory, blocks, source, original) = setup(&layouts, true, |db, _, blocks| {
            let key = key(blocks.last().unwrap().header());
            match fault {
                "missing" => db.delete_cf(db.cf_handle("col5").unwrap(), key).unwrap(),
                "malformed" => put(db, "col5", &key, &[255]),
                "body" => put(db, "col5", &key, &[0]),
                _ => unreachable!(),
            }
        });
        let error = attempt(&original, &source).unwrap_err();
        match (fault, error) {
            ("missing", ImportError::Archive(crate::archive::ReadError::Missing(5)))
            | ("malformed" | "body", ImportError::Commit { block: 35, .. }) => {}
            (_, error) => panic!("{fault}: {error:?}"),
        }
        assert_eq!(original.head(), Some((31, blocks[30].hash())), "{fault}");
        let chain = original.chain().clone();
        let closed = original.closed();
        drop(original);
        assert!(closed.wait(core::time::Duration::ZERO));
        let _ = closed.head().unwrap().unwrap();
        let reopened = store(&directory.path().join("store"), chain.into());
        assert_eq!(reopened.head(), Some((31, blocks[30].hash())), "{fault}");
        assert_eq!(*reopened.state().unwrap().root(), blocks[30].header().state_root);
    }
}
