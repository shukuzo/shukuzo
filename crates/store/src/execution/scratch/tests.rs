use core::sync::atomic::{AtomicBool, Ordering};
use std::fs;
use std::io::{self, BufRead as _, Write as _};
use std::os::unix::fs::FileExt as _;
use std::sync::Arc;

use parity_scale_codec::{DecodeAll as _, Encode as _};
use parking_lot::Mutex;
use redb::backends::InMemoryBackend;
use redb::{
    ReadableDatabase as _, ReadableTable as _, ReadableTableMetadata as _, StorageBackend,
    TableHandle as _,
};
use sc_client_api::backend::{
    Backend as _, BlockImportOperation as _, NewBlockState, TrieCacheContext,
};
use shukuzo_core::merkle::Entry;
use sp_core::traits::{CallContext, CodeExecutor as _, RuntimeCode, WrappedRuntimeCode};
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::backend::AsTrieBackend as _;
use sp_state_machine::{Backend as _, Ext, OverlayedChanges};
use sp_storage::well_known_keys::CODE;
use sp_storage::{ChildInfo, StateVersion};
use trie_db::NodeCodec as _;

use crate::execution::scratch::{
    AUX, METADATA, NODES, PREVIOUS_VERSION, Scratch, Seeding, VERSION, View,
};

type PhysicalRows = std::collections::BTreeMap<Vec<u8>, (Vec<u8>, i32)>;

impl View {
    pub(crate) fn rows(&self) -> PhysicalRows {
        let mut rows = PhysicalRows::new();
        for table in [&self.nodes, &self.working] {
            for row in table.iter().unwrap() {
                let (key, value) = row.unwrap();
                let (bytes, count) = value.value();
                if count == 0_i32 {
                    let _ = rows.remove(key.value());
                } else {
                    let _ = rows.insert(Vec::from(key.value()), (Vec::from(bytes), count));
                }
            }
        }
        rows
    }

    pub(crate) fn raw(
        &self,
        hash: &sp_core::H256,
        prefix: &hash_db::Prefix<'_>,
    ) -> Option<(Vec<u8>, i32)> {
        let key = sp_trie::prefixed_key::<BlakeTwo256>(hash, *prefix);
        let found = self
            .working
            .get(key.as_slice())
            .unwrap()
            .or_else(|| self.nodes.get(key.as_slice()).unwrap())?;
        let (bytes, count) = found.value();
        if count == 0_i32 { None } else { Some((Vec::from(bytes), count)) }
    }

    pub(crate) fn checkpoint_keys(&self) -> std::collections::BTreeSet<Vec<u8>> {
        self.working.iter().unwrap().map(|row| Vec::from(row.unwrap().0.value())).collect()
    }
}

impl sp_state_machine::TrieBackendStorage<BlakeTwo256> for View {
    fn get(
        &self,
        key: &sp_core::H256,
        prefix: hash_db::Prefix<'_>,
    ) -> Result<Option<Vec<u8>>, sp_state_machine::DefaultError> {
        self.node(key, &prefix).map_err(|error| shukuzo_core::error::report(&error))
    }
}

impl Seeding {
    fn copy(&self, nodes: &View) {
        let write = self.db.begin_write().unwrap();
        {
            let mut table = write.open_table(NODES).unwrap();
            for (key, (bytes, rc)) in nodes.rows() {
                assert!(rc > 0_i32);
                let _ = table.insert(key.as_slice(), (bytes.as_slice(), rc)).unwrap();
            }
        }
        crate::sync::commit_unflushed(write, &self.writes).unwrap();
    }
}

impl crate::execution::Backend {
    pub(crate) fn clear_nodes(&self) {
        let start = self.start.lock();
        let Some(crate::execution::Start::Positioned { seeding, inventory: _ }) = start.as_ref()
        else {
            panic!("a fresh genesis execution still owns its seed");
        };
        let write = seeding.db.begin_write().unwrap();
        write.open_table(NODES).unwrap().retain(|_, _| false).unwrap();
        crate::sync::commit_unflushed(write, &seeding.writes).unwrap();
        self.blockchain.execution.write().nodes = seeding.view().unwrap();
    }
}

impl Scratch {
    fn seed(
        store: &Arc<crate::Store>,
        execution: &crate::execution::Execution,
        cache: usize,
    ) -> Result<(Self, crate::execution::trie::Inventory), crate::StoreError> {
        let header = store
            .finalized(Some(&sp_runtime::generic::BlockId::Number(execution.number)))?
            .unwrap()
            .header()
            .clone();
        let seeding = Seeding::new(store, header, cache)?;
        seeding.copy(&execution.nodes);
        let inventory = seeding.inventory(&execution.root)?;
        Ok((seeding.accept(execution)?, inventory))
    }

    fn load(
        store: &Arc<crate::Store>,
        directory: &std::path::Path,
        cache: usize,
    ) -> Result<(Self, crate::execution::Execution), crate::StoreError> {
        Self::inspect(Arc::clone(store), directory, cache)?
            .state()
            .map(|(scratch, execution, _)| (scratch, execution))
    }
}

/// One trie's changes.
type Changes = Vec<(Vec<u8>, Option<Vec<u8>>)>;
/// One block's main-trie changes and its changes to each named child trie.
type Block = (Changes, Vec<(Vec<u8>, Changes)>);

/// The child trie whose value nodes share physical keys with main values under `space`.
fn space() -> ChildInfo {
    ChildInfo::new_default(b"space")
}

/// Changes to the child trie `space`.
fn in_space(changes: Changes) -> Vec<(Vec<u8>, Changes)> {
    vec![(space().storage_key().to_vec(), changes)]
}

/// The root and node transaction of `block` over `state`.
fn block_root<S: sp_state_machine::Backend<BlakeTwo256>>(
    state: &S,
    (main, children): &Block,
) -> (sp_core::H256, sp_state_machine::BackendTransaction<BlakeTwo256>) {
    let infos: Vec<_> = children.iter().map(|(name, _)| ChildInfo::new_default(name)).collect();
    state.full_storage_root(
        main.iter().map(|(key, value)| (&key[..], value.as_deref())),
        infos.iter().zip(children).map(|(info, (_, rows))| {
            (info, rows.iter().map(|(key, value)| (&key[..], value.as_deref())))
        }),
        StateVersion::V1,
    )
}

/// Execution and request flushes have their own samples, separate from the head database.
#[test]
fn flush_times_follow_database_files() {
    let (_directory, store, backend) = crate::execution::tests::starting();
    let writes = store.core().writes.clone();
    let registry = substrate_prometheus_endpoint::Registry::new();
    writes.register(&registry).unwrap();
    let head = writes.flush.get_sample_count();
    let requests = crate::execution::Requests::open(Arc::clone(&store), 1 << 20).unwrap();
    let scratch = Scratch::seed(&store, &backend.blockchain.execution.read(), 1 << 20).unwrap().0;
    let samples = registry
        .gather()
        .into_iter()
        .find(|family| family.get_name() == "shukuzo_flush_seconds")
        .unwrap()
        .get_metric()
        .iter()
        .map(|metric| {
            let file = metric
                .get_label()
                .iter()
                .find(|label| label.get_name() == "file")
                .expect("flush histogram must name its database");
            (file.get_value().to_owned(), metric.get_histogram().get_sample_count())
        })
        .collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(samples["database"], head);
    assert_eq!(samples["state_requests"], 1);
    assert_eq!(samples["execution"], 1);
    drop((scratch, requests));
}

/// The accepted name opens only a complete typed seed, and physical damage requires action; a
/// trie the saved record does not reach discards the checkpoint when it is restored.
#[test]
fn scratch_open_refuses_damage_on_second_start() {
    for damage in ["root", "metadata", "rc", "physical", "hash", "order"] {
        let (_directory, store, backend) = crate::execution::tests::starting();
        if damage == "order" {
            prepare_crash_head(&store);
        }
        let state = backend.blockchain.execution.read();
        let scratch = Scratch::seed(&store, &state, 1 << 20).unwrap().0;
        let directory = scratch.directory().to_owned();
        let write = scratch.db.begin_write().unwrap();
        match damage {
            "root" => {
                let _ = write.open_table(NODES).unwrap().remove(state.root.as_bytes()).unwrap();
            }
            "metadata" => {
                let _ = write
                    .open_table(METADATA)
                    .unwrap()
                    .insert((), [1, 0, 0, 0, b'b', b'a', b'd'].as_slice())
                    .unwrap();
            }
            "rc" => {
                let mut table = write.open_table(NODES).unwrap();
                let value = table.get(state.root.as_bytes()).unwrap().unwrap().value().0.to_vec();
                let _ = table.insert(state.root.as_bytes(), (value.as_slice(), 0)).unwrap();
            }
            "hash" | "order" => {
                let mut table = write.open_table(METADATA).unwrap();
                let bytes = table.get(()).unwrap().unwrap().value().to_vec();
                let mut saved = <(
                    u32,
                    shukuzo_core::block::Header,
                    u32,
                    sp_core::H256,
                    sp_core::H256,
                )>::decode_all(&mut bytes.as_slice())
                .unwrap();
                if damage == "hash" {
                    saved.3 = sp_core::H256::repeat_byte(0xFF);
                } else {
                    saved.1 = store
                        .finalized(Some(&sp_runtime::generic::BlockId::Number(3)))
                        .unwrap()
                        .unwrap()
                        .header()
                        .clone();
                }
                let _ = table.insert((), saved.encode().as_slice()).unwrap();
            }
            "physical" => {}
            _ => unreachable!(),
        }
        crate::sync::commit(write, &store.core().writes.database("execution")).unwrap();
        drop(state);
        drop((scratch, backend));
        if damage == "physical" {
            let file =
                fs::OpenOptions::new().write(true).open(directory.join("state.redb")).unwrap();
            file.write_all_at(&[0; 16], 0).unwrap();
            crate::sync::file(store.core().writes.effects, &file, &directory.join("state.redb"));
        }
        let error = match Scratch::inspect(Arc::clone(&store), &directory, 1 << 20) {
            Ok(saved) if matches!(damage, "root" | "rc") => {
                let crate::execution::Restored::Discarded(discarded) = saved.restore().unwrap()
                else {
                    panic!("damaged {damage} scratch restored")
                };
                assert!(!directory.exists());
                *discarded.cause
            }
            Ok(_) => panic!("damaged {damage} scratch was accepted"),
            Err(error) => {
                assert!(directory.join("state.redb").exists());
                error
            }
        };
        match damage {
            "physical" => {
                assert!(
                    matches!(
                        &error,
                        crate::StoreError::AccessDatabase(source)
                            if matches!(
                                **source,
                                redb::Error::Io(ref io) if io.kind() == io::ErrorKind::InvalidData
                            )
                    ),
                    "{damage}: {error:?}"
                );
            }
            "root" | "rc" => {
                assert!(
                    matches!(error, crate::StoreError::InvalidMerkle(_)),
                    "{damage}: {error:?}"
                );
            }
            _ => {
                assert!(
                    matches!(error, crate::StoreError::MalformedScratch),
                    "{damage}: {error:?}"
                );
            }
        }
    }
}

/// A floor advancing after the typed check makes restoration retire, never fail the node.
#[test]
fn checked_scratch_below_a_new_floor_is_retired() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, backend) = crate::execution::tests::starting_pruned_at(
        directory.path(),
        core::num::NonZeroU32::new(1),
    );
    let state = backend.blockchain.execution.read();
    let scratch = Scratch::seed(&store, &state, 1 << 20).unwrap().0;
    let path = scratch.directory().to_owned();
    drop(state);
    drop(scratch);
    let saved = Scratch::inspect(Arc::clone(&store), &path, 1 << 20).unwrap();
    prepare_crash_head(&store);
    assert_eq!(store.window().start, 3);
    drop(backend);
    assert!(matches!(saved.restore().unwrap(), crate::execution::Restored::Obsolete));
    assert!(!path.exists());
}

/// Two checked directories cannot silently compete for the same saved block.
#[test]
fn duplicate_scratch_ends_are_refused() {
    let (_directory, store, backend) = crate::execution::tests::starting();
    let state = backend.blockchain.execution.read();
    let scratch = Scratch::seed(&store, &state, 1 << 20).unwrap().0;
    let source = scratch.directory().to_owned();
    let number = state.number;
    drop(state);
    drop((scratch, backend));
    let duplicate = source.parent().unwrap().join("duplicate");
    fs::create_dir(&duplicate).unwrap();
    let _ = fs::copy(source.join("state.redb"), duplicate.join("state.redb")).unwrap();
    let error = match crate::execution::Backend::stored(&store, 1 << 20) {
        Ok(_) => panic!("duplicate saved ends were accepted"),
        Err(error) => error,
    };
    assert!(
        matches!(error, crate::StoreError::DuplicateScratch { block } if block == number),
        "{error:?}"
    );
    assert!(source.exists() && duplicate.exists());
}

/// A checkpoint whose database fails its check when the execution restores it is discarded
/// under the retirement rename, leaving no copy, so the execution starts it again.
#[test]
fn damaged_checkpoint_is_discarded_at_restore() {
    let (_directory, store, backend) = crate::execution::tests::starting();
    let state = backend.blockchain.execution.read();
    let scratch = Scratch::seed(&store, &state, 1 << 20).unwrap().0;
    let path = scratch.directory().to_owned();
    drop(state);
    drop((scratch, backend));
    let saved = crate::execution::Backend::stored(&store, 1 << 20).unwrap().stored.pop().unwrap();
    let database = path.join("state.redb");
    let length = usize::try_from(fs::metadata(&database).unwrap().len()).unwrap();
    fs::write(&database, vec![0; length]).unwrap();
    let crate::execution::Restored::Discarded(discarded) = saved.restore().unwrap() else {
        panic!("a damaged checkpoint restored")
    };
    assert_eq!(discarded.path, path);
    assert!(!path.exists());
    let root = path.parent().unwrap();
    assert_eq!(
        fs::read_dir(root)
            .unwrap()
            .filter_map(Result::ok)
            .filter(|entry| entry.path().is_dir())
            .count(),
        0
    );
}

/// A cleanly closed checkpoint whose page fails its checksum passes the admission that the open
/// and `check-store` run, both of which read it as a writable open would, and the start keeps
/// it; restoring it checks every checksum and discards it.
#[test]
fn checksum_damage_passes_admission_and_is_discarded_at_restore() {
    let (_directory, store, backend) = crate::execution::tests::starting();
    let state = backend.blockchain.execution.read();
    let scratch = Scratch::seed(&store, &state, 1 << 20).unwrap().0;
    let path = scratch.directory().to_owned();
    drop(state);
    drop((scratch, backend));
    let database = path.join("state.redb");
    let value = (0..64_u8).collect::<Vec<_>>();
    let db = redb::Database::open(&database).unwrap();
    let write = db.begin_write().unwrap();
    let _ = write
        .open_table(NODES)
        .unwrap()
        .insert(b"probe".as_slice(), (value.as_slice(), 1))
        .unwrap();
    crate::sync::commit(write, &store.core().writes.database("execution")).unwrap();
    drop(db);
    let mut bytes = fs::read(&database).unwrap();
    let offsets = bytes
        .windows(value.len())
        .enumerate()
        .filter_map(|(at, window)| if window == value { Some(at) } else { None })
        .collect::<Vec<_>>();
    let [offset] = offsets.as_slice() else { panic!("one copy of the value: {offsets:?}") };
    bytes[*offset] ^= 1;
    fs::write(&database, bytes).unwrap();

    let directory = &store.core().directory;
    for roots in [crate::store::Roots::Opening, crate::store::Roots::Verified] {
        let checkpoints = crate::execution::admit_directory(directory, roots).unwrap();
        assert!(checkpoints.is_empty(), "{roots:?}: {checkpoints:?}");
    }
    let saved = crate::execution::Backend::stored(&store, 1 << 20).unwrap().stored.pop().unwrap();
    let crate::execution::Restored::Discarded(discarded) = saved.restore().unwrap() else {
        panic!("a checkpoint with checksum damage restored")
    };
    assert_eq!(discarded.path, path);
    assert!(
        matches!(&*discarded.cause, crate::StoreError::AccessDatabase(source) if source.to_string() == "DB corrupted: Primary is corrupted despite 2-phase commit"),
        "{:?}",
        discarded.cause
    );
    assert!(!path.exists());
}

/// A checkpoint of an older format version does not refuse the store: opening admits the
/// directory, starting the execution discards and removes the checkpoint without resync advice,
/// and `check-store` reports that the next start discards and recomputes it.
#[test]
fn checkpoint_of_an_older_version_is_discarded() {
    let (_directory, store, backend) = crate::execution::tests::starting();
    let state = backend.blockchain.execution.read();
    let scratch = Scratch::seed(&store, &state, 1 << 20).unwrap().0;
    let path = scratch.directory().to_owned();
    drop(state);
    drop((scratch, backend));
    let database = path.join("state.redb");
    let db = redb::Database::open(&database).unwrap();
    let write = db.begin_write().unwrap();
    let _ = write.open_table(METADATA).unwrap().insert((), [0, 0, 0, 0, 255].as_slice()).unwrap();
    write.commit().unwrap();
    drop(db);

    let fact = "execution checkpoint version 0 is not version 1, the one this binary opens";
    let expected = format!(
        "execution checkpoint {} is damaged: {fact}; the next start discards and recomputes it",
        database.display()
    );
    let directory = &store.core().directory;
    let roots = crate::store::Roots::Opening;
    let checkpoints = crate::execution::admit_directory(directory, roots).unwrap();
    let [error] = checkpoints.as_slice() else { panic!("{checkpoints:?}") };
    let crate::StoreError::MalformedCheckpoint { path: damaged, cause } = error else {
        panic!("{error:?}");
    };
    assert_eq!(*damaged, database);
    assert_eq!(format!("{}", core::fmt::from_fn(|out| cause.fmt_fact(out))), fact);
    assert_eq!(error.to_string(), expected);
    assert_eq!(shukuzo_core::error::report(error), expected);
    let kept = crate::execution::Backend::stored(&store, 1 << 20).unwrap();
    assert!(kept.stored.is_empty());
    let [discarded] = kept.discarded.as_slice() else { panic!("{:?}", kept.discarded) };
    assert_eq!(discarded.path, path);
    assert_eq!(format!("{}", core::fmt::from_fn(|out| discarded.cause.fmt_fact(out))), fact);
    assert!(!path.exists());
}

/// A checkpoint whose redb table has another layout is discarded and recomputed without store
/// resync advice even though a table-layout mismatch is `Damaged` on the store's own databases.
#[test]
fn checkpoint_with_wrong_table_layout_is_discarded_without_resync_advice() {
    let (_directory, store, backend) = crate::execution::tests::starting();
    let state = backend.blockchain.execution.read();
    let scratch = Scratch::seed(&store, &state, 1 << 20).unwrap().0;
    let path = scratch.directory().to_owned();
    drop(state);
    drop((scratch, backend));
    let database = path.join("state.redb");
    fs::remove_file(&database).unwrap();
    let wrong: redb::TableDefinition<'_, u64, u64> = redb::TableDefinition::new("metadata");
    let db = redb::Database::create(&database).unwrap();
    let write = db.begin_write().unwrap();
    let _ = write.open_table(wrong).unwrap().insert(0, 1).unwrap();
    write.commit().unwrap();
    drop(db);

    let directory = &store.core().directory;
    let roots = crate::store::Roots::Opening;
    let checkpoints = crate::execution::admit_directory(directory, roots).unwrap();
    let [error] = checkpoints.as_slice() else { panic!("{checkpoints:?}") };
    let crate::StoreError::MalformedCheckpoint { path: damaged, cause } = error else {
        panic!("{error:?}");
    };
    assert_eq!(*damaged, database);
    assert_eq!(cause.kind(), crate::ErrorKind::Damaged);
    let expected = format!(
        "execution checkpoint {} is damaged: database table has another store layout; \
         the next start discards and recomputes it",
        database.display()
    );
    assert_eq!(error.to_string(), expected);
    let reported = shukuzo_core::error::report(error);
    assert!(reported.starts_with(&expected), "{reported}");
    assert!(!reported.contains("sync into a new base path"), "{reported}");
    let kept = crate::execution::Backend::stored(&store, 1 << 20).unwrap();
    assert!(kept.stored.is_empty());
    let [discarded] = kept.discarded.as_slice() else { panic!("{:?}", kept.discarded) };
    assert_eq!(discarded.path, path);
    assert_eq!(
        format!("{}", core::fmt::from_fn(|out| discarded.cause.fmt_fact(out))),
        "database table has another store layout"
    );
    assert!(!path.exists());
}

/// An interrupted recursive deletion is swept only after retirement's atomic rename.
#[test]
fn retired_scratch_cleanup_restarts_without_an_operator() {
    let contents = |read: redb::ReadTransaction| {
        macro_rules! rows {
            ($table:expr) => {
                read.open_table($table)
                    .unwrap()
                    .iter()
                    .unwrap()
                    .map(|row| {
                        let (key, value) = row.unwrap();
                        (key.value().encode(), value.value().encode())
                    })
                    .collect::<Vec<_>>()
            };
        }
        (rows!(NODES), rows!(METADATA)).encode()
    };
    for partial in [false, true] {
        let (_directory, store, backend) = crate::execution::tests::starting();
        let state = backend.blockchain.execution.read();
        let scratch = Scratch::seed(&store, &state, 1 << 20).unwrap().0;
        let path = scratch.directory().to_owned();
        drop(state);
        drop((scratch, backend));
        let saved = Scratch::inspect(Arc::clone(&store), &path, 1 << 20).unwrap();
        let db = redb::ReadOnlyDatabase::open(path.join("state.redb")).unwrap();
        let expected = contents(db.begin_read().unwrap());
        drop(db);
        let root = path.parent().unwrap().to_owned();
        let retired = root.join(format!("retired-{}", path.file_name().unwrap().to_str().unwrap()));
        assert!(path.join("state.redb").is_file());
        assert!(!retired.exists());
        let observed = Arc::new(AtomicBool::new(false));
        let observer: crate::sync::testing::Observer = Arc::new({
            let root = root.clone();
            let path = path.clone();
            let retired = retired.clone();
            let observed = Arc::clone(&observed);
            move |_, at, _| {
                if at == root {
                    assert!(!path.exists());
                    let database = redb::Database::open(retired.join("state.redb")).unwrap();
                    assert_eq!(contents(database.begin_read().unwrap()), expected);
                    drop(database);
                    observed.store(true, Ordering::Relaxed);
                    panic!("retirement interrupted before recursive deletion");
                }
            }
        });
        let observing = crate::sync::testing::observe(&root, observer);
        assert!(
            std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| saved.retire().unwrap()))
                .is_err()
        );
        drop(observing);
        assert!(observed.load(Ordering::Relaxed));
        assert!(!path.exists());
        assert!(retired.join("state.redb").is_file());
        if partial {
            fs::remove_file(retired.join("state.redb")).unwrap();
        }
        assert!(crate::execution::Backend::stored(&store, 1 << 20).unwrap().stored.is_empty());
        assert!(!retired.exists());
        fs::create_dir(&path).unwrap();
        let directory = &store.core().directory;
        let roots = crate::store::Roots::Opening;
        let checkpoints = crate::execution::admit_directory(directory, roots).unwrap();
        let [error] = checkpoints.as_slice() else { panic!("{checkpoints:?}") };
        assert!(
            matches!(error, crate::StoreError::MalformedCheckpoint { path: damaged, cause: _ } if *damaged == path.join("state.redb")),
            "{error:?}"
        );
        assert!(
            error.to_string().ends_with("; the next start discards and recomputes it"),
            "{error}"
        );
        let kept = crate::execution::Backend::stored(&store, 1 << 20).unwrap();
        assert!(kept.stored.is_empty());
        let [discarded] = kept.discarded.as_slice() else { panic!("{:?}", kept.discarded) };
        assert_eq!(discarded.path, path);
        assert_eq!(discarded.cause.kind(), crate::ErrorKind::Backend);
        assert!(!path.exists(), "a damaged checkpoint is discarded without an operator");
        assert!(!retired.exists());
    }
}

/// A completed span can continue after an unserved upper state without losing changed nodes.
#[test]
fn continued_scratch_checkpoints_only_recorded_changes() {
    let (_directory, store, backend) = crate::execution::tests::starting();
    prepare_crash_head(&store);
    let mut run = crate::execution::Run::new(Arc::clone(&backend), 1 << 20).unwrap();
    apply_crash_blocks(&mut run, &backend, 1);
    assert!(
        matches!(run.checkpoint(), Err(crate::StoreError::MissingHistory { block: 3 })),
        "unrecorded history cannot advance the scratch"
    );
    run.record_history().unwrap();
    assert_eq!(backend.scratch.lock().as_ref().unwrap().commits.load(Ordering::Relaxed), 1);
    run.checkpoint().unwrap();
    assert_eq!(backend.scratch.lock().as_ref().unwrap().commits.load(Ordering::Relaxed), 2);
    drop((run, backend));
    let saved = crate::execution::Backend::stored(&store, 1 << 20).unwrap().stored.pop().unwrap();
    assert_eq!(saved.number(), 3);
    let backend = saved.restore().unwrap().backend().unwrap();
    assert_eq!(backend.state_at_current().storage(b"crash").unwrap(), Some(vec![3; 64]));
}

/// A version 1 checkpoint, whose row ends with BABE metadata and which keeps an `aux` table, is
/// admitted and rewritten as the current format by the transaction that opens it; a copy of the
/// file taken before that transaction and one taken after it, before the next flush, each open as
/// the same execution.
#[test]
fn version_one_checkpoint_upgrades_when_opened() {
    let (_directory, store, backend) = crate::execution::tests::starting();
    let run = crate::execution::Run::new(Arc::clone(&backend), 1 << 20).unwrap();
    let (root, number) = {
        let execution = backend.blockchain.execution.read();
        (execution.root, execution.number)
    };
    drop((run, backend));
    let saved = crate::execution::Backend::stored(&store, 1 << 20).unwrap().stored.pop().unwrap();
    let path = saved.directory().join("state.redb");
    drop(saved);
    let current = {
        let db = redb::Database::open(&path).unwrap();
        let read = db.begin_read().unwrap();
        let row = read.open_table(METADATA).unwrap().get(()).unwrap().unwrap().value().to_vec();
        assert_eq!(u32::decode_all(&mut &row[..4]).unwrap(), VERSION);
        assert!(read.list_tables().unwrap().all(|table| table.name() != "aux"));
        row
    };
    {
        let db = redb::Database::open(&path).unwrap();
        let write = db.begin_write().unwrap();
        let mut row = PREVIOUS_VERSION.encode();
        row.extend_from_slice(&current[4..]);
        (Some(vec![1_u8, 2, 3]), Some(vec![4_u8, 5])).encode_to(&mut row);
        let _ = write.open_table(METADATA).unwrap().insert((), row.as_slice()).unwrap();
        let _ =
            write.open_table(AUX).unwrap().insert(b"key".as_slice(), b"value".as_slice()).unwrap();
        write.commit().unwrap();
    }
    let previous = fs::read(&path).unwrap();

    let opened = |bytes: Option<&[u8]>| {
        if let Some(bytes) = bytes {
            fs::write(&path, bytes).unwrap();
        }
        let mut stored = crate::execution::Backend::stored(&store, 1 << 20).unwrap().stored;
        assert_eq!(stored.len(), 1);
        let restored = stored.pop().unwrap().restore().unwrap().backend().unwrap();
        assert_eq!(restored.blockchain.execution.read().root, root);
        assert_eq!(restored.blockchain.execution.read().number, number);
        restored
    };
    let restored = opened(None);
    let unflushed = fs::read(&path).unwrap();
    drop(restored);
    for bytes in [None, Some(previous.as_slice()), Some(unflushed.as_slice())] {
        drop(opened(bytes));
        let db = redb::Database::open(&path).unwrap();
        let read = db.begin_read().unwrap();
        let row = read.open_table(METADATA).unwrap().get(()).unwrap().unwrap().value().to_vec();
        assert_eq!(row, current, "the opened checkpoint holds the current row");
        assert!(read.list_tables().unwrap().all(|table| table.name() != "aux"));
    }
}

/// A seed's positive rc and bytes survive a cold open with no flat pairs or writes to select it.
#[test]
fn scratch_restart_keeps_refcounts_and_mixed_representation() {
    let shared = vec![(b"key".to_vec(), Some(vec![7; 64]))];
    let chain = crate::store::tests::Signed::bootstrapped(vec![
        (None, vec![(b"spacekey".to_vec(), Some(vec![7; 64]))]),
        (Some(ChildInfo::new_default(b"space")), shared.clone()),
        (Some(ChildInfo::new_default(b"alias")), shared),
    ]);
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let source = store.state().unwrap();
    let (proof, _) = sp_state_machine::prove_range_read_with_child_with_size_on_trie_backend(
        source.as_trie_backend(),
        usize::MAX,
        &[],
    )
    .unwrap();
    drop(source);
    let backend = crate::execution::Backend::received(Arc::clone(&store), chain.headers[0].number)
        .unwrap()
        .unwrap()
        .position_nodes(&proof.into_memory_db::<BlakeTwo256>())
        .unwrap();
    let child = ChildInfo::new_default(b"a");
    let alias = ChildInfo::new_default(b"b");
    let main = vec![(b"inline".to_vec(), Some(vec![7; 64]))];
    let values = vec![(b"shared".to_vec(), Some(vec![9; 64]))];
    let state = backend.state_at_current();
    let (root, transaction) = state.full_storage_root(
        main.iter().map(|(key, value)| (&key[..], value.as_deref())),
        [&child, &alias]
            .into_iter()
            .map(|child| (child, values.iter().map(|(key, value)| (&key[..], value.as_deref())))),
        StateVersion::V0,
    );
    drop(state);
    let parent = chain.headers[0].clone();
    let header = shukuzo_test_support::history::child(&parent, root);
    let children = [&child, &alias]
        .into_iter()
        .map(|child| (child.storage_key().to_vec(), values.clone()))
        .collect();
    let proof = chain.justify(&header);
    let finalized = store
        .authority_set()
        .advance(core::slice::from_ref(&header), Some(&proof))
        .unwrap()
        .unwrap();
    let _import = store.import_lock().write();
    store
        .commit(
            crate::Materialized::new(
                &store.state().unwrap(),
                crate::Unfinalized::new(header.clone(), main, children, StateVersion::V0),
            )
            .unwrap(),
            shukuzo_test_support::history::empty_body(),
            finalized.justification(),
        )
        .unwrap();
    drop(_import);
    let run = crate::execution::Run::new(Arc::clone(&backend), 1 << 20).unwrap();
    backend.commit(&header.hash(), &root, transaction).unwrap();
    let rows = backend.blockchain.execution.read().nodes.rows();
    assert!(
        rows.values().any(|(_, rc)| *rc >= 2_i32),
        "a main/child value shares its native physical key"
    );
    let saved = backend.scratch_directory().unwrap();
    {
        let scratch = backend.scratch.lock();
        let scratch = scratch.as_ref().unwrap();
        let mut execution = backend.blockchain.execution.write();
        execution.nodes = scratch.record(&execution).unwrap();
        assert_eq!(scratch.commits.load(Ordering::Relaxed), 2);
    }
    drop((run, backend));
    let (scratch, restored) = Scratch::load(&store, &saved, 1 << 20).unwrap();
    assert_eq!(restored.root, root);
    assert_eq!(restored.nodes.rows(), rows);
    let trie = sp_state_machine::TrieBackendBuilder::new(restored.nodes, restored.root).build();
    assert_eq!(trie.storage(b"inline").unwrap(), Some(vec![7; 64]));
    for child in [&child, &alias] {
        assert_eq!(trie.child_storage(child, b"shared").unwrap(), Some(vec![9; 64]));
    }
    assert_eq!(scratch.commits.load(Ordering::Relaxed), 0);
}

/// Each block updates the unflushed view; its recorded end flushes exactly once.
#[test]
fn scratch_commits_once_per_recorded_range() {
    let (_directory, store, backend) = crate::execution::tests::starting();
    let mut run = crate::execution::Run::new(Arc::clone(&backend), 1 << 20).unwrap();
    let writes = backend.scratch.lock().as_ref().unwrap().writes.clone();
    let commits = || (writes.flushed.get(), writes.unflushed.get());
    let before = backend
        .scratch
        .lock()
        .as_ref()
        .unwrap()
        .db
        .begin_read()
        .unwrap()
        .open_table(NODES)
        .unwrap()
        .len()
        .unwrap();
    let mut parent = store.chain().genesis().clone();
    for value in [Some(vec![1; 64]), Some(vec![2; 64]), None] {
        let main = vec![(b"value".to_vec(), value)];
        let state = backend.state_at_current();
        let (root, transaction) = state.full_storage_root(
            main.iter().map(|(key, value)| (&key[..], value.as_deref())),
            core::iter::empty::<(&ChildInfo, core::iter::Empty<(&[u8], Option<&[u8]>)>)>(),
            StateVersion::V1,
        );
        drop(state);
        let header = shukuzo_test_support::history::child(&parent, root);
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, parent.hash()).unwrap();
        operation.update_db_storage(transaction.clone()).unwrap();
        operation.update_storage(main.clone(), Vec::new()).unwrap();
        operation
            .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();
        let before_apply = commits();
        run.apply_raw(
            header.hash(),
            sp_state_machine::StorageChanges {
                main_storage_changes: main,
                child_storage_changes: Vec::new(),
                offchain_storage_changes: Default::default(),
                transaction,
                transaction_storage_root: root,
                transaction_index_changes: Vec::new(),
            },
            StateVersion::V1,
        )
        .unwrap();
        assert_eq!(commits(), (before_apply.0, before_apply.1 + 1));
        assert_eq!(backend.scratch.lock().as_ref().unwrap().commits.load(Ordering::Relaxed), 1);
        parent = header;
    }
    let before_record = commits();
    run.record().unwrap();
    assert_eq!(commits(), (before_record.0 + 1, before_record.1 + 1));
    let scratch = backend.scratch.lock();
    let scratch = scratch.as_ref().unwrap();
    assert_eq!(scratch.commits.load(Ordering::Relaxed), 2);
    let read = scratch.db.begin_read().unwrap();
    let nodes = read.open_table(NODES).unwrap();
    assert_eq!(nodes.len().unwrap(), before);
    assert!(nodes.iter().unwrap().all(|row| row.unwrap().1.value().1 > 0));
}

/// Blocks 1..=3 each rewrite one value.
fn crash_blocks() -> Vec<Block> {
    (1u8..=3)
        .map(|number| (vec![(b"crash".to_vec(), Some(vec![number; 64]))], Vec::new()))
        .collect()
}

fn prepare_crash_head(store: &Arc<crate::Store>) {
    // Finality flushes all authenticated inputs before the child is killed.
    prepare_head(store, &crash_blocks());
}

fn apply_crash_blocks(
    run: &mut crate::execution::Run,
    backend: &crate::execution::Backend,
    from: u32,
) {
    apply_blocks(run, backend, &crash_blocks(), from..=3);
}

/// A checkpoint writes the nodes whose counts differ from the saved scratch, never the
/// nodes a block wrote and a later block of the same range removed again. After each
/// checkpoint and after a restore, the scratch rows are exactly the trie's live rows: through
/// a transient value, one physical value node whose count goes 1, 2, 1 across checkpoints while
/// it stays live (a main value and a child value at the same prefixed position), saved nodes
/// deleted for good, and a saved node deleted and written again inside one range, which
/// nets to no change.
#[test]
fn checkpoint_writes_only_net_node_changes() {
    let value = |key: &[u8], byte: Option<u8>| (key.to_vec(), byte.map(|byte| vec![byte; 64]));
    let blocks: [Block; 7] = [
        (
            vec![value(b"crash", Some(1)), value(b"keep", Some(7)), value(b"spacekey", Some(9))],
            Vec::new(),
        ),
        (vec![value(b"crash", Some(2))], Vec::new()),
        (
            vec![value(b"crash", Some(3)), value(b"keep", None)],
            in_space(vec![value(b"key", Some(9))]),
        ),
        (vec![value(b"crash", Some(2)), value(b"keep", Some(7))], Vec::new()),
        (vec![value(b"keep", None)], in_space(vec![value(b"key", Some(8))])),
        (vec![value(b"crash", Some(4))], Vec::new()),
        (vec![value(b"crash", Some(2))], Vec::new()),
    ];
    let (_directory, store, backend) = crate::execution::tests::starting();
    prepare_head(&store, &blocks);
    let rows = |backend: &crate::execution::Backend| {
        let scratch = backend.scratch.lock();
        let read = scratch.as_ref().unwrap().db.begin_read().unwrap();
        read.open_table(NODES)
            .unwrap()
            .iter()
            .unwrap()
            .map(|row| {
                let (key, value) = row.unwrap();
                let (bytes, rc) = value.value();
                (key.value().to_vec(), (bytes.to_vec(), rc))
            })
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    let live = |backend: &crate::execution::Backend| {
        let execution = backend.blockchain.execution.read();
        execution
            .nodes
            .rows()
            .into_iter()
            .filter(|(_, (_, rc))| *rc > 0_i32)
            .collect::<PhysicalRows>()
    };
    let mut run = crate::execution::Run::new(Arc::clone(&backend), 1 << 20).unwrap();
    assert_eq!(rows(&backend), live(&backend));
    // The shared value node's count after each range; blocks 6 and 7 return the state to block
    // 5's, so that range nets to no change.
    let shared = |rows: &std::collections::BTreeMap<Vec<u8>, (Vec<u8>, i32)>| {
        let counts = rows
            .values()
            .filter(|(bytes, _)| *bytes == vec![9; 64])
            .map(|(_, rc)| *rc)
            .collect::<Vec<_>>();
        assert_eq!(counts.len(), 1, "one physical row holds the shared value");
        counts[0]
    };
    for (numbers, changes, count) in
        [(1..=2u32, true, 1), (3..=4, true, 2), (5..=5, true, 1), (6..=7, false, 1)]
    {
        let saved = rows(&backend);
        apply_blocks(&mut run, &backend, &blocks, numbers);
        let current = live(&backend);
        let differing = saved
            .keys()
            .chain(current.keys())
            .filter(|key| saved.get(*key) != current.get(*key))
            .cloned()
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(!differing.is_empty(), changes);
        assert_eq!(run.checkpoint_keys(), differing);
        run.record_history().unwrap();
        run.checkpoint().unwrap();
        assert_eq!(rows(&backend), current);
        assert_eq!(shared(&current), count);
    }
    let expected = live(&backend);
    drop((run, backend));
    let saved = crate::execution::Backend::stored(&store, 1 << 20).unwrap().stored.pop().unwrap();
    assert_eq!(saved.number(), 7);
    let backend = saved.restore().unwrap().backend().unwrap();
    assert_eq!(live(&backend), expected);
    assert_eq!(rows(&backend), expected);
    let state = backend.state_at_current();
    assert_eq!(state.storage(b"crash").unwrap(), Some(vec![2; 64]));
    assert_eq!(state.storage(b"keep").unwrap(), None);
    assert_eq!(state.storage(b"spacekey").unwrap(), Some(vec![9; 64]));
    assert_eq!(state.child_storage(&space(), b"key").unwrap(), Some(vec![8; 64]));
}

/// Executes `blocks`, checkpoints them and restores the saved scratch, whose restart check
/// walks every node the trie reaches and refuses rows it does not. Returns the restored backend
/// with the directory that holds it.
fn checkpointed(
    blocks: &[Block],
) -> (shukuzo_test_utils::directory::Scratch, Arc<crate::execution::Backend>) {
    let (directory, store, backend) = crate::execution::tests::starting();
    prepare_head(&store, blocks);
    let mut run = crate::execution::Run::new(Arc::clone(&backend), 1 << 20).unwrap();
    let last = u32::try_from(blocks.len()).unwrap();
    apply_blocks(&mut run, &backend, blocks, 1..=last);
    run.record_history().unwrap();
    run.checkpoint().unwrap();
    drop((run, backend));
    let saved = crate::execution::Backend::stored(&store, 1 << 20).unwrap().stored.pop().unwrap();
    assert_eq!(saved.number(), last);
    (directory, saved.restore().unwrap().backend().unwrap())
}

/// A removal of an absent key that takes the hashed value of a longer key (trie-db 0.30's
/// `remove_inspector`, triedbmut.rs:1372-1375) retires that value's node, so the checkpoint holds
/// only nodes the committed trie reaches and restores.
#[test]
fn a_taken_value_leaves_no_unreachable_node() {
    let key = |suffix: &[u8]| [&[0x42; 32][..], suffix].concat();
    let blocks: [Block; 2] = [
        (
            vec![
                (key(&[0x12, 0x34]), Some(vec![1; 40])),
                (key(&[0x12, 0x34, 0x56]), Some(vec![2; 4])),
                (key(&[0x12, 0x34, 0x78]), Some(vec![3; 4])),
                (key(&[0x15, 0x00]), Some(vec![4; 4])),
            ],
            Vec::new(),
        ),
        (vec![(key(&[0x12]), None)], Vec::new()),
    ];
    let (_directory, backend) = checkpointed(&blocks);
    let state = backend.state_at_current();
    assert_eq!(state.storage(&key(&[0x12, 0x34])).unwrap(), None);
    assert_eq!(state.storage(&key(&[0x12, 0x34, 0x56])).unwrap(), Some(vec![2; 4]));
}

/// A removal of an absent main key that takes a child's root row leaves that child unreachable;
/// each of its nodes and value nodes is retired, so the checkpoint restores.
#[test]
fn a_lost_child_leaves_no_unreachable_node() {
    let child = |name: &[u8], value: u8| {
        (
            name.to_vec(),
            vec![
                (b"key".to_vec(), Some(vec![value; 4])),
                (b"other".to_vec(), Some(vec![value; 40])),
            ],
        )
    };
    let blocks: [Block; 2] = [
        (Vec::new(), vec![child(b"a", 1), child(b"a0", 2), child(b"ap", 3)]),
        (vec![(b":ch".to_vec(), None)], Vec::new()),
    ];
    let (_directory, backend) = checkpointed(&blocks);
    let state = backend.state_at_current();
    let info = |name: &[u8]| ChildInfo::new_default(name);
    assert_eq!(state.child_storage(&info(b"a"), b"key").unwrap(), None);
    assert_eq!(state.child_storage(&info(b"a0"), b"other").unwrap(), Some(vec![2; 40]));
}

/// Imports `blocks` as finalized head blocks 1.., one per element.
fn prepare_head(store: &Arc<crate::Store>, blocks: &[Block]) {
    let mut parent = store.chain().genesis().clone();
    for block in blocks {
        let state = store.state_at(parent.hash(), TrieCacheContext::Untrusted).unwrap();
        let (root, transaction) = block_root(&state, block);
        drop(state);
        let header = shukuzo_test_support::history::child(&parent, root);
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, parent.hash()).unwrap();
        operation.update_db_storage(transaction).unwrap();
        operation.update_storage(block.0.clone(), block.1.clone()).unwrap();
        operation
            .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();
        parent = header;
    }
}

/// Executes `numbers` of `blocks` (block n is `blocks[n - 1]`) over the run's trie.
fn apply_blocks(
    run: &mut crate::execution::Run,
    backend: &crate::execution::Backend,
    blocks: &[Block],
    numbers: core::ops::RangeInclusive<u32>,
) {
    for number in numbers {
        let block = &blocks[usize::try_from(number - 1).unwrap()];
        let state = backend.state_at_current();
        let (root, transaction) = block_root(&state, block);
        drop(state);
        let header = backend
            .blockchain
            .store
            .finalized(Some(&sp_runtime::generic::BlockId::Number(number)))
            .unwrap()
            .unwrap();
        assert_eq!(header.header().state_root, root);
        run.apply_raw(
            header.header().hash(),
            sp_state_machine::StorageChanges {
                main_storage_changes: block.0.clone(),
                child_storage_changes: block.1.clone(),
                offchain_storage_changes: Default::default(),
                transaction,
                transaction_storage_root: root,
                transaction_index_changes: Vec::new(),
            },
            StateVersion::V1,
        )
        .unwrap();
    }
}

#[test]
fn execution_accounts_for_entries_without_copying_changed_keys() {
    const ROWS: usize = 64;
    // Distinguish complete storage keys from entry keys and physical node keys in the count.
    const KEY_BYTES: usize = 193;
    const CHILD_BYTES: usize = 113;
    for child in [None, Some(vec![b's'; CHILD_BYTES])] {
        let blocks = [false, true].map(|remove| {
            let main = (0..ROWS)
                .map(|index| {
                    let mut key = vec![0x42 + (index % 2) as u8; KEY_BYTES];
                    key[KEY_BYTES - 4..].copy_from_slice(&(index as u32).to_be_bytes());
                    let value = match (remove, index % 2) {
                        (true, 0) => None,
                        (true, _) => Some(vec![2; 4]),
                        (false, _) if index < 2 => Some(vec![1; 16]),
                        (false, _) => Some(vec![1; 8]),
                    };
                    (key, value)
                })
                .collect();
            match &child {
                None => (main, Vec::new()),
                Some(child) => (Vec::new(), vec![(child.clone(), main)]),
            }
        });
        let (_directory, store, backend) = crate::execution::tests::starting();
        prepare_head(&store, &blocks);
        let mut run = crate::execution::Run::new(Arc::clone(&backend), 1 << 20).unwrap();
        for (index, block) in blocks.into_iter().enumerate() {
            let scope = backend.scope();
            let state = backend.state_at_current();
            let _ = block_root(&state, &block);
            let prepared = scope.finish().unwrap();
            drop(state);
            let point = store
                .finalized(Some(&sp_runtime::generic::BlockId::Number(index as u32 + 1)))
                .unwrap()
                .unwrap();
            let (result, [copies, names]) =
                crate::tests::allocations_of_each([KEY_BYTES, CHILD_BYTES], || {
                    run.apply(&point.header().hash(), prepared)
                });
            result.unwrap();
            let counts = match &child {
                None => vec![
                    (
                        Entry::Main(Entry::of(&[0x42; 32]).into_owned()),
                        if index == 0 { 32 } else { 0 },
                    ),
                    (Entry::Main(Entry::of(&[0x43; 32]).into_owned()), 32),
                ],
                Some(child) => vec![(
                    Entry::Child(child.clone().into_boxed_slice()),
                    if index == 0 { 64 } else { 32 },
                )],
            };
            for (entry, count) in counts {
                assert_eq!(run.live.get(&entry), Some(&count));
            }
            assert!(copies <= 2 * ROWS, "block {}: {copies} key allocations", index + 1);
            if child.is_some() {
                // Verification owns one name, each changed row one, and the inventory owns one.
                assert!(names <= ROWS + 2, "block {}: {names} child-name allocations", index + 1);
            }
        }
    }
}

#[test]
fn historical_inventory_effects_install_only_after_commit() {
    let key = |suffix: &[u8]| [&[0x42; 32][..], suffix].concat();
    let child = |name: &[u8], value| {
        (
            name.to_vec(),
            vec![
                (b"key".to_vec(), Some(vec![value; 4])),
                (b"other".to_vec(), Some(vec![value; 40])),
            ],
        )
    };
    let blocks: [Block; 4] = [
        (
            vec![
                (key(&[0x12, 0x34]), Some(vec![1; 40])),
                (key(&[0x12, 0x34, 0x56]), Some(vec![2; 4])),
                (key(&[0x12, 0x34, 0x78]), Some(vec![3; 4])),
                (key(&[0x15, 0x00]), Some(vec![4; 4])),
            ],
            Vec::new(),
        ),
        (vec![(key(&[0x12]), None)], Vec::new()),
        (
            vec![
                (key(&[0x12, 0x34, 0x56]), None),
                (key(&[0x12, 0x34, 0x78]), None),
                (key(&[0x15, 0x00]), None),
            ],
            vec![child(b"a", 1), child(b"a0", 2), child(b"ap", 3)],
        ),
        (vec![(b":ch".to_vec(), None)], Vec::new()),
    ];
    let (_directory, store, backend) = crate::execution::tests::starting();
    prepare_head(&store, &blocks);
    let mut run = crate::execution::Run::new(Arc::clone(&backend), 1 << 20).unwrap();
    for (index, block) in blocks.iter().enumerate() {
        let number = index as u32 + 1;
        let parent = run.number();
        let before = (run.live.clone(), run.merkle.clone(), run.checkpoint_keys());
        let stored = crate::store::tests::finalization::snapshot(&store);
        let state = backend.state_at_current();
        let (root, transaction) = block_root(&state, block);
        drop(state);
        let error = run
            .apply_raw(
                sp_core::H256::repeat_byte(0xFF),
                sp_state_machine::StorageChanges {
                    main_storage_changes: block.0.clone(),
                    child_storage_changes: block.1.clone(),
                    offchain_storage_changes: Default::default(),
                    transaction,
                    transaction_storage_root: root,
                    transaction_index_changes: Vec::new(),
                },
                StateVersion::V1,
            )
            .unwrap_err();
        assert!(matches!(
            crate::availability::tests::cause_of::<sp_blockchain::Error>(&error),
            Some(sp_blockchain::Error::UnknownBlock(_))
        ));
        assert_eq!(run.number(), parent);
        assert_eq!(sc_client_api::backend::AuxStore::get_aux(&*backend, b"refused").unwrap(), None);
        assert_eq!((run.live.clone(), run.merkle.clone(), run.checkpoint_keys(),), before);
        assert!(run.records.is_empty());
        assert_eq!(crate::store::tests::finalization::snapshot(&store), stored);
        apply_blocks(&mut run, &backend, &blocks, number..=number);
        let execution = backend.blockchain.execution.read();
        let crate::execution::trie::Inventory { merkle, live } =
            execution.nodes.inventory(&execution.root).unwrap();
        assert_eq!(run.merkle, merkle);
        assert_eq!(
            run.live
                .iter()
                .filter(|(_, count)| **count != 0)
                .map(|(entry, count)| (entry.clone(), *count))
                .collect::<std::collections::BTreeMap<_, _>>(),
            live.into_iter().filter(|(_, count)| *count != 0).collect()
        );
        let entry = Entry::Main(Entry::of(&[0x42; 32]).into_owned());
        assert_eq!(run.live.get(&entry), Some(&[4, 3, 0, 0][index]));

        if number >= 3 {
            let entry = Entry::Child(b"a".to_vec().into_boxed_slice());
            assert_eq!(run.live.get(&entry), Some(&if number == 3 { 2 } else { 0 }));
        }
    }
    run.record().unwrap();
    assert_eq!(run.parent(), 4);
}

/// The parent kills this process while production scratch/store owners are still alive.
#[test]
fn scratch_process() {
    #[expect(
        clippy::disallowed_methods,
        reason = "the parent test starts this process with the crash directory in its environment"
    )]
    let Some(directory) = std::env::var_os("SHUKUZO_SCRATCH_CRASH") else {
        return;
    };
    #[expect(
        clippy::disallowed_methods,
        reason = "the parent test starts this process with the crash point in its environment"
    )]
    let point = std::env::var("SHUKUZO_SCRATCH_POINT").unwrap();
    let (store, backend) = crate::execution::tests::starting_at(std::path::Path::new(&directory));
    prepare_crash_head(&store);
    let mut run = crate::execution::Run::new(Arc::clone(&backend), 1 << 20).unwrap();
    if point != "seed" {
        apply_crash_blocks(&mut run, &backend, 1);
        if point == "spill" || point == "store" {
            run.spill().unwrap();
            assert_eq!(run.records.len(), 2);
        }
        if point == "store" {
            crate::close::execution(&run).unwrap();
        } else if point == "scratch" {
            run.record().unwrap();
        }
    }
    println!("SCRATCH_READY");
    io::stdout().flush().unwrap();
    loop {
        std::thread::park();
    }
}

/// SIGKILL cannot advance the scratch beyond the last flushed range or duplicate its recording.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "a separate reader lets the parent bound readiness before killing and reaping the child"
)]
fn scratch_restart_reexecutes_only_the_unfinished_range() {
    let mut expected = None;
    for point in ["seed", "spill", "store", "scratch"] {
        let directory = shukuzo_test_utils::directory::scratch();
        let mut process = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "execution::scratch::tests::scratch_process", "--nocapture"])
            .env("SHUKUZO_SCRATCH_CRASH", directory.path())
            .env("SHUKUZO_SCRATCH_POINT", point)
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let output = process.stdout.take().unwrap();
        let (entered, entering) = std::sync::mpsc::sync_channel(1);
        let output = std::thread::spawn(move || {
            for line in io::BufReader::new(output).lines() {
                if line.unwrap().contains("SCRATCH_READY") {
                    entered.send(()).unwrap();
                    return;
                }
            }
        });
        let ready = entering.recv_timeout(core::time::Duration::from_secs(10));
        process.kill().unwrap();
        assert!(!process.wait().unwrap().success());
        output.join().unwrap();
        assert!(ready.is_ok(), "child did not reach {point}: {ready:?}");
        let (store, unused) = crate::execution::tests::starting_at(directory.path());
        drop(unused);
        let saved =
            crate::execution::Backend::stored(&store, 1 << 20).unwrap().stored.pop().unwrap();
        let at = saved.number();
        assert_eq!(at, if point == "scratch" { 3 } else { 0 });
        let spill = saved.directory().join("spill");
        let directories =
            fs::read_dir(&spill).unwrap().map(|entry| entry.unwrap().path()).collect::<Vec<_>>();
        assert_eq!(directories.len(), 1, "{point}");
        let files = fs::read_dir(&directories[0])
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect::<Vec<_>>();
        let pending = directories[0].join("pending");
        assert_eq!(pending.is_dir(), point != "seed", "{point}");
        if point != "seed" {
            assert!(fs::read_dir(&pending).unwrap().next().is_none());
        }
        assert_eq!(
            files.len(),
            usize::from(point != "seed") + if point == "spill" || point == "store" { 2 } else { 0 },
            "{point}"
        );
        for file in &files {
            if *file != pending {
                let metadata = fs::metadata(file).unwrap();
                assert!(metadata.is_file() && metadata.len() > 0, "{file:?}");
            }
        }
        assert!(!spill.join("unfinished").exists());
        let backend = saved.restore().unwrap().backend().unwrap();
        assert!(!spill.exists(), "{point}: restore left {directories:?}, {files:?}");
        assert!(!backend.scratch_directory().unwrap().join("spill/unfinished").exists());
        let mut run = crate::execution::Run::new(Arc::clone(&backend), 1 << 20).unwrap();
        apply_crash_blocks(&mut run, &backend, at.checked_add(1).unwrap());
        run.record().unwrap();
        let files = store
            .capture()
            .unwrap()
            .records()
            .map(|crate::testing::RecordEntry { kind, from, record }| {
                ((kind.clone(), from), record.file)
            })
            .collect::<std::collections::BTreeMap<_, _>>();
        if let Some(expected) = &expected {
            assert_eq!(&files, expected, "{point}");
        } else {
            expected = Some(files);
        }
        assert_eq!(backend.blockchain.execution.read().number, 3);
        assert_eq!(store.head().unwrap().0, 3);
    }
}

/// The head's close signal cannot precede the execution database's final writes.
#[test]
fn execution_scratch_closes_before_the_head() {
    let (_directory, store, backend) = crate::execution::tests::starting();
    drop(crate::execution::Run::new(Arc::clone(&backend), 1 << 20).unwrap());
    let scratch = backend.scratch_directory().unwrap();
    let path = scratch.join("state.redb");
    let closed = store.closed();
    let observed = Arc::new(AtomicBool::new(false));
    let checked = Arc::clone(&observed);
    let pending = closed.clone();
    let observer: crate::sync::testing::Observer = Arc::new(move |_, at, _| {
        if at == path {
            checked.store(true, Ordering::Relaxed);
            assert!(
                !pending.wait(core::time::Duration::ZERO),
                "scratch writes followed the head's close signal"
            );
        }
    });
    let observing = crate::sync::testing::observe(&scratch, observer);
    drop(store);
    drop(backend);
    drop(observing);
    assert!(observed.load(Ordering::Relaxed));
    assert!(closed.wait(core::time::Duration::ZERO));
}

#[test]
fn execution_refuses_a_changed_scratch_input_before_recording() {
    for (length, damaged) in [(4, false), (4, true), (40, false), (40, true)] {
        let code = shukuzo_test_support::generated::copying(b"input", b"output");
        let mut input = vec![1, 2, 3, 4];
        input.resize(length, 7);
        let chain = crate::store::tests::Signed::bootstrapped(vec![(
            None,
            vec![(CODE.to_vec(), Some(code.clone())), (b"input".to_vec(), Some(input.clone()))],
        )]);
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let parent = &chain.headers[0];
        let (header, changes) = chain.child(&store, parent, (b"output", input[..4].to_vec()), &[]);
        crate::store::tests::import(&store, &header, changes, Vec::new(), NewBlockState::Best)
            .unwrap();
        crate::store::tests::finalize(&store, &[&header], chain.justify(&header), Vec::new())
            .unwrap();
        let storage = chain.storage();
        let seeding = Seeding::new(&store, parent.clone(), 1 << 20).unwrap();
        let root = crate::execution::seed::genesis(&storage, StateVersion::V1, &seeding).unwrap();
        assert_eq!(root, parent.state_root);
        let execution = crate::execution::Execution {
            nodes: seeding.view().unwrap(),
            root,
            number: parent.number,
            hash: parent.hash(),
            errors: Default::default(),
            _store: Arc::clone(&store),
        };
        let scratch = seeding.accept(&execution).unwrap();
        let path = scratch.directory().to_owned();
        if damaged {
            let write = scratch.db.begin_write().unwrap();
            {
                let mut table = write.open_table(NODES).unwrap();
                let key = if length == 4 {
                    root.as_bytes().to_vec()
                } else {
                    sp_trie::prefixed_key::<BlakeTwo256>(
                        &BlakeTwo256::hash(&input),
                        (b"input", None),
                    )
                };
                let (mut bytes, count) = {
                    let row = table.get(key.as_slice()).unwrap().unwrap();
                    let (bytes, count) = row.value();
                    (bytes.to_vec(), count)
                };
                let expected = sp_core::H256::from_slice(&key[key.len() - 32..]);
                assert_eq!(BlakeTwo256::hash(&bytes), expected);
                let at = bytes.windows(input.len()).position(|bytes| bytes == input).unwrap();
                bytes[at] ^= 1;
                assert_ne!(BlakeTwo256::hash(&bytes), expected);
                if length == 4 {
                    let _ = sp_trie::NodeCodec::<BlakeTwo256>::decode_plan(&bytes).unwrap();
                }
                let _ = table.insert(key.as_slice(), (bytes.as_slice(), count)).unwrap();
            }
            crate::sync::commit(write, &store.core().writes.database("execution")).unwrap();
        }
        drop((scratch, execution));
        let restored = Scratch::inspect(Arc::clone(&store), &path, 1 << 20)
            .unwrap()
            .restore()
            .unwrap()
            .backend()
            .unwrap();
        let mut run = crate::execution::Run::new(Arc::clone(&restored), 1 << 20).unwrap();
        let before = crate::store::tests::finalization::snapshot(&store);
        let scope = restored.scope();
        let state = restored.state_at_current();
        let mut overlay = OverlayedChanges::default();
        let runtime = RuntimeCode {
            code_fetcher: &WrappedRuntimeCode(code.as_slice().into()),
            heap_pages: None,
            hash: sp_core::hashing::blake2_256(&code).to_vec(),
        };
        {
            let mut ext = Ext::new(&mut overlay, &state, None);
            let _ = shukuzo_test_support::runtime::executor()
                .call(
                    &mut ext,
                    &runtime,
                    "Core_execute_block",
                    &shukuzo_core::block::Block { header: header.clone(), extrinsics: Vec::new() }
                        .encode(),
                    CallContext::Onchain,
                )
                .0
                .unwrap();
        }
        let changes = overlay.drain_storage_changes(&state, StateVersion::V1).unwrap();
        let mut expected = input[..4].to_vec();
        if damaged {
            expected[0] ^= 1;
            assert_ne!(changes.transaction_storage_root, header.state_root);
        } else {
            assert_eq!(changes.transaction_storage_root, header.state_root);
        }
        assert_eq!(changes.main_storage_changes, [(b"output".to_vec(), Some(expected))]);
        let prepared = scope.finish().unwrap();
        drop(state);
        let result = run.apply(&header.hash(), prepared);
        if damaged {
            let error = result.unwrap_err();
            assert_eq!(error.kind(), crate::ErrorKind::Source);
            assert!(matches!(
                crate::availability::tests::cause_of::<sp_blockchain::Error>(&error),
                Some(sp_blockchain::Error::InvalidStateRoot)
            ));
            assert_eq!(crate::store::tests::finalization::snapshot(&store), before);
            assert_eq!(run.number(), parent.number);
            assert!(run.records.is_empty());
            assert!(run.checkpoint_keys().is_empty());
        } else {
            result.unwrap();
            assert_eq!(run.number(), header.number);
        }
    }
}

#[test]
fn positioning_preserves_local_read_and_seed_errors() {
    #[derive(Debug)]
    struct ReadFailure {
        bytes: InMemoryBackend,
        armed: Arc<AtomicBool>,
        fired: Arc<AtomicBool>,
    }

    impl StorageBackend for ReadFailure {
        fn len(&self) -> io::Result<u64> {
            self.bytes.len()
        }

        fn read(&self, offset: u64, out: &mut [u8]) -> io::Result<()> {
            if self.armed.swap(false, Ordering::Relaxed) {
                self.fired.store(true, Ordering::Relaxed);
                return Err(io::Error::other("reception read refused"));
            }
            self.bytes.read(offset, out)
        }

        fn set_len(&self, len: u64) -> io::Result<()> {
            self.bytes.set_len(len)
        }

        fn sync_data(&self) -> io::Result<()> {
            self.bytes.sync_data()
        }

        fn write(&self, offset: u64, data: &[u8]) -> io::Result<()> {
            self.bytes.write(offset, data)
        }
    }

    let (_directory, store, _backend) = crate::execution::tests::starting();
    let mut source = sp_state_machine::new_in_mem::<BlakeTwo256>();
    source.insert(
        [(None, (0_u32..512).map(|key| (key.to_be_bytes().to_vec(), Some(vec![7; 64]))).collect())],
        StateVersion::V1,
    );
    let response =
        crate::execution::Response::whole(source.backend_storage(), source.root()).unwrap();
    let header = shukuzo_test_support::history::child(store.chain().genesis(), *source.root());
    for reading in [true, false] {
        let armed = Arc::new(AtomicBool::new(false));
        let fired = Arc::new(AtomicBool::new(false));
        let mut builder = redb::Database::builder();
        let _ = builder.set_cache_size(0);
        let db = builder
            .create_with_backend(ReadFailure {
                bytes: InMemoryBackend::new(),
                armed: Arc::clone(&armed),
                fired: Arc::clone(&fired),
            })
            .unwrap();
        let pool = crate::execution::pool::tests::with_database(&store, header.clone(), db);
        pool.insert(&response).unwrap();
        let completed = pool.complete().unwrap();
        let seeding = Seeding::new(&store, header.clone(), 1 << 20).unwrap();
        let expected = if reading {
            armed.store(true, Ordering::Relaxed);
            None
        } else {
            let write = seeding.db.begin_write().unwrap();
            let _ = write.delete_table(NODES).unwrap();
            drop(write.open_table(redb::TableDefinition::<u32, u32>::new("nodes")).unwrap());
            let error = write.open_table(NODES).err().unwrap();
            crate::sync::commit_unflushed(write, &seeding.writes).unwrap();
            Some(shukuzo_core::error::report(&crate::StoreError::from(error)))
        };
        let directory = seeding.directory.clone();
        let temporary = seeding.temporary.path().to_owned();
        let before = crate::store::tests::finalization::snapshot(&store);
        let error = crate::execution::seed::position(&completed, &seeding)
            .map_err(sp_blockchain::Error::from)
            .expect_err("a local storage failure cannot position a state");
        armed.store(false, Ordering::Relaxed);
        let sp_blockchain::Error::Backend(message) = error else {
            panic!("local storage failure lost its backend classification: {error}")
        };
        if let Some(expected) = expected {
            assert_eq!(message, expected);
        } else {
            assert!(fired.load(Ordering::Relaxed));
            assert!(message.contains("the database refused the operation"), "{message}");
            assert!(message.contains("reception read refused"), "{message}");
            assert_eq!(seeding.view().unwrap().nodes.len().unwrap(), 0);
        }
        assert_eq!(crate::store::tests::finalization::snapshot(&store), before);
        assert!(!directory.exists());
        drop(seeding);
        assert!(!temporary.exists());
    }
}

#[test]
fn seed_publication_recovers_at_its_synchronization_boundaries() {
    #[derive(Default)]
    struct Synced {
        bytes: Vec<u8>,
        published: bool,
        file_syncs: usize,
        expected_syncs: Option<usize>,
        cuts: Vec<(bool, Vec<u8>)>,
    }

    let (_directory, store, backend) = crate::execution::tests::starting();
    let root = store.core().directory.join("executions");
    fs::create_dir_all(&root).unwrap();
    let accepted = root.join(hex::encode(store.chain().genesis_hash()));
    let synced = Arc::new(Mutex::new(Synced::default()));
    let observer: crate::sync::testing::Observer = Arc::new({
        let synced = Arc::clone(&synced);
        let root = root.clone();
        let accepted = accepted.clone();
        move |file, path, _| {
            let mut synced = synced.lock();
            let before = (synced.published, synced.bytes.clone());
            synced.cuts.push(before);
            let metadata = file.metadata().unwrap();
            if metadata.is_dir() {
                assert_eq!(path, root);
                assert!(accepted.join("state.redb").is_file());
                assert_eq!(Some(synced.file_syncs), synced.expected_syncs);
                synced.published = true;
            } else {
                assert_eq!(path, accepted.join("state.redb"));
                assert!(!accepted.exists(), "the seed is flushed before its rename");
                let mut bytes = vec![0; usize::try_from(metadata.len()).unwrap()];
                file.read_exact_at(&mut bytes, 0).unwrap();
                synced.bytes = bytes;
                synced.file_syncs += 1;
            }
            let after = (synced.published, synced.bytes.clone());
            synced.cuts.push(after);
        }
    });
    let observing = crate::sync::testing::observe(&root, observer);
    let state = backend.blockchain.execution.read();
    let seeding = Seeding::new(&store, store.chain().genesis().clone(), 1 << 20).unwrap();
    seeding.copy(&state.nodes);
    {
        let mut synced = synced.lock();
        synced.expected_syncs = Some(synced.file_syncs + 2);
        let before = (synced.published, synced.bytes.clone());
        synced.cuts.push(before);
    }
    let expected = state.root;
    let scratch = seeding.accept(&state).unwrap();
    drop(state);
    drop(observing);
    let mut synced = synced.lock();
    assert!(synced.published, "the accepted name must be synchronized");
    assert_eq!(Some(synced.file_syncs), synced.expected_syncs);
    let cuts = core::mem::take(&mut synced.cuts);
    drop(synced);
    assert!(cuts.iter().any(|(published, _)| !published));
    assert!(cuts.last().unwrap().0);
    drop(scratch);
    fs::remove_dir_all(&accepted).unwrap();

    for (cut, (published, bytes)) in cuts.into_iter().enumerate() {
        let path = if published { accepted.clone() } else { root.join(format!("seed-{cut}")) };
        fs::create_dir(&path).unwrap();
        fs::write(path.join("state.redb"), bytes).unwrap();
        let mut recovered = crate::execution::Backend::stored(&store, 1 << 20).unwrap().stored;
        if published {
            assert_eq!(recovered.len(), 1);
            let restored = recovered.pop().unwrap().restore().unwrap().backend().unwrap();
            assert_eq!(restored.blockchain.execution.read().root, expected);
            assert_eq!(restored.blockchain.execution.read().number, store.chain().genesis().number);
            drop(restored);
            fs::remove_dir_all(path).unwrap();
        } else {
            assert!(recovered.is_empty());
            assert!(!path.exists(), "the unfinished seed at cut {cut} was not removed");
        }
    }
}

#[test]
fn recovery_required_future_checkpoint_leaves_all_accepted_and_disposable_state_unchanged() {
    for recovery_required in [false, true] {
        let (_directory, store, backend) = crate::execution::tests::starting();
        let state = backend.blockchain.execution.read();
        let scratch = Scratch::seed(&store, &state, 1 << 20).unwrap().0;
        let accepted = scratch.directory().to_owned();
        let root = accepted.parent().unwrap();
        let previous = accepted.join("state.redb");
        let file = scratch.db.begin_write().unwrap();
        let _ = file
            .open_table(crate::execution::scratch::WORKING)
            .unwrap()
            .insert(b"unfinished".as_slice(), (b"node".as_slice(), 1))
            .unwrap();
        crate::sync::commit(file, &scratch.writes).unwrap();
        drop(state);
        drop((scratch, backend));

        let spill = accepted.join("spill");
        let disposable = root.join("seed-disposable");
        let foreign = root.join("z-foreign");
        for directory in [&spill, &disposable, &foreign] {
            fs::create_dir(directory).unwrap();
        }
        let spill = spill.join("segment");
        let disposable = disposable.join("state.redb");
        fs::write(&spill, b"working spill").unwrap();
        fs::write(&disposable, b"unpublished seed").unwrap();

        let foreign = foreign.join("state.redb");
        let db = redb::Database::create(&foreign).unwrap();
        let write = db.begin_write().unwrap();
        let _ =
            write.open_table(METADATA).unwrap().insert((), [3, 0, 0, 0, 255].as_slice()).unwrap();
        write.commit().unwrap();
        drop(db);
        if recovery_required {
            let mut bytes = fs::read(&foreign).unwrap();
            bytes[9] = (bytes[9] | 2) & !4;
            fs::write(&foreign, bytes).unwrap();
            assert!(matches!(
                redb::ReadOnlyDatabase::open(&foreign),
                Err(redb::DatabaseError::RepairAborted)
            ));
        }

        let files = [&previous, &foreign, &spill, &disposable];
        let before = files.map(|path| fs::read(path).unwrap());
        let expected = "execution checkpoint version 3 is not version 2, the one this binary opens; \
         keep the store as it is and open it with a Shukuzo at least as new as the one that wrote it";
        let error = crate::execution::admit_directory(
            &store.core().directory,
            crate::store::Roots::Opening,
        )
        .unwrap_err();
        let crate::StoreError::ExecutionEntry { path: refused, cause } = error else {
            panic!("{error}");
        };
        assert_eq!(refused, foreign);
        assert_eq!(cause.to_string(), expected);
        let error = crate::execution::Backend::stored(&store, 1 << 20).unwrap_err();
        assert_eq!(error.to_string(), expected);
        for (path, bytes) in files.into_iter().zip(before) {
            assert_eq!(fs::read(path).unwrap(), bytes, "{}", path.display());
        }
        fs::remove_dir_all(foreign.parent().unwrap()).unwrap();
        let saved =
            crate::execution::Backend::stored(&store, 1 << 20).unwrap().stored.pop().unwrap();
        let end = saved.number();
        assert_eq!(end, 0);
        let restored = saved.restore().unwrap().backend().unwrap();
        assert_eq!(restored.blockchain.execution.read().number, end);
        assert!(!spill.exists());
        assert!(!disposable.exists());
    }
}

#[test]
fn checkpoint_preserves_the_complete_metadata_encoding() {
    let start = shukuzo_core::block::Header {
        parent_hash: sp_core::H256::repeat_byte(0x11),
        number: 42,
        state_root: sp_core::H256::repeat_byte(0x22),
        extrinsics_root: sp_core::H256::repeat_byte(0x33),
        digest: Default::default(),
    };
    let bytes = [
        &[2, 0, 0, 0][..],
        &[0x11; 32],
        &[168],
        &[0x22; 32],
        &[0x33; 32],
        &[0, 43, 0, 0, 0],
        &[0x44; 32],
        &[0x55; 32],
    ]
    .concat();
    let recorded = crate::execution::scratch::recorded_bytes(
        &start,
        43,
        &sp_core::H256::repeat_byte(0x44),
        &sp_core::H256::repeat_byte(0x55),
    );
    assert_eq!(recorded, bytes);
}
