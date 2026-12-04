use core::sync::atomic::{AtomicU64, Ordering};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use redb::{ReadableDatabase as _, StorageBackend as _};
use sc_client_api::backend::{AuxStore as _, NewBlockState};
use substrate_prometheus_endpoint::Registry;

use crate::store::backend::tests::{Signed, finalize, import, settle};
use crate::sync::testing::Observer;

/// Each count of `registry`'s written bytes and synchronizations, by its metric and file.
type Counts = BTreeMap<(&'static str, String), u64>;

fn counted(registry: &Registry) -> Counts {
    let mut counts = Counts::new();
    for family in registry.gather() {
        let name = match family.get_name() {
            "shukuzo_written_bytes_total" => "bytes",
            "shukuzo_syncs_total" => "syncs",
            _ => continue,
        };
        for metric in family.get_metric() {
            let file = metric.get_label()[0].get_value().to_owned();
            let _ = counts.insert((name, file), metric.get_counter().get_value() as u64);
        }
    }
    counts
}

/// `counts` without the two databases' bytes, which only their writes observe.
fn synchronized(mut counts: Counts) -> Counts {
    let _ = counts.remove(&("bytes", "database".to_owned()));
    let _ = counts.remove(&("bytes", "state".to_owned()));
    counts
}

fn drained(store: &crate::Store) -> f64 {
    f64::from(crate::metrics::Status::capture(store).drained)
}

/// What `crate::sync` observes under a directory while installed: each synchronization by the file it
/// synchronizes, each history and node file's bytes as it is synchronized, and each directory.
struct Observed {
    _observing: crate::sync::testing::Observing,
    counts: Arc<parking_lot::Mutex<Counts>>,
    directories: Arc<parking_lot::Mutex<Vec<PathBuf>>>,
}

impl Observed {
    fn install(root: &Path) -> Self {
        let counts = Arc::new(parking_lot::Mutex::new(Counts::new()));
        let directories = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let (seen, named) = (Arc::clone(&counts), Arc::clone(&directories));
        let observer: Observer = Arc::new(move |file, path, _| {
            let metadata = file.metadata().unwrap();
            let file = if metadata.is_dir() {
                named.lock().push(path.to_owned());
                "directory"
            } else if path.file_name() == Some("store.redb".as_ref()) {
                "database"
            } else if path.file_name() == Some(crate::store::view::FILE.as_ref()) {
                "state"
            } else if path.parent().and_then(Path::file_name)
                == Some(crate::nodes::file::DIRECTORY.as_ref())
            {
                "nodes"
            } else {
                "history"
            };
            let mut seen = seen.lock();
            *seen.entry(("syncs", file.to_owned())).or_default() += 1;
            if matches!(file, "history" | "nodes") {
                *seen.entry(("bytes", file.to_owned())).or_default() += metadata.len();
            }
        });
        Self { _observing: crate::sync::testing::observe(root, observer), counts, directories }
    }

    /// The observed counts, each file's synchronizations and the history and node bytes
    /// present.
    fn counts(&self) -> Counts {
        let mut counts = self.counts.lock().clone();
        for file in ["database", "state", "history", "nodes", "directory"] {
            let _ = counts.entry(("syncs", file.to_owned())).or_default();
        }
        for file in ["history", "nodes"] {
            let _ = counts.entry(("bytes", file.to_owned())).or_default();
        }
        counts
    }
}

fn open(
    path: &Path,
    chain: &Signed,
    registry: Option<&Registry>,
) -> Result<Arc<crate::Store>, crate::StoreError> {
    crate::Store::open(
        path,
        chain.chain(),
        Vec::new(),
        Some(crate::pruning::Pruning::default()),
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: crate::store::tests::pools(),
            budgets: crate::Budgets {
                cache_bytes: 64 << 20,
                open_files: crate::store::tests::OPEN_FILES,
            },
        },
        registry,
        &crate::testing::RANDOMNESS,
    )
}

/// The store counts each synchronization where it calls the owner and each history and node
/// file's bytes as it synchronizes it: through creation and bootstrap, two imported and
/// finalized blocks, a read, their drain into kept segments and their range's closing, the
/// counts equal what `crate::sync` observed at each synchronization, by the file it
/// synchronized. Import and finality write no history file, a read writes nothing, and the drain
/// writes a Changes and a Merkle segment of the bytes its catalogue records and one node file,
/// syncs the store's and the node directory once each and flushes the chain database, leaving the
/// state database to the range's close. The drained watermark the registry reports is the
/// store's at each step.
#[test]
fn are_counted_where_their_files_are_written() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let observed = Observed::install(directory.path());
    let registry = Registry::new();
    // reason: a store created with its directory synchronizes that directory's parent, which the
    // observer then sees.
    let store = open(&directory.path().join("store"), &chain, Some(&registry)).unwrap();
    chain.bootstrap(&store);
    let bootstrapped = counted(&registry);
    assert_eq!(synchronized(bootstrapped.clone()), observed.counts());
    assert!(
        bootstrapped.iter().all(|((_, file), count)| (*count > 0) == (file != "nodes")),
        "{bootstrapped:?}"
    );
    let bootstrap = chain.headers[0].number;
    assert_eq!(store.core.published.load().published.drained(), bootstrap);
    assert_eq!(drained(&store), f64::from(bootstrap));

    let mut parent = chain.headers[0].clone();
    let mut headers = Vec::new();
    while !store.chain().is_file_range_end(parent.number) {
        let (header, changes) =
            chain.child(&store, &parent, (&[b'k', headers.len() as u8][..], vec![1; 40]), &[]);
        import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
        let _import = store.import_lock().write();
        finalize(&store, &[&header], chain.justify(&header), Vec::new()).unwrap();
        headers.push(header.clone());
        parent = header;
    }
    assert_eq!(headers.len(), 2);
    let finalized = counted(&registry);
    assert_eq!(synchronized(finalized.clone()), observed.counts());
    let unchanged = |key: (&'static str, &str)| {
        let key = (key.0, key.1.to_owned());
        finalized[&key] == bootstrapped[&key]
    };
    assert!(unchanged(("bytes", "history")) && unchanged(("syncs", "history")));
    assert!(unchanged(("syncs", "directory")));
    assert_eq!(drained(&store), f64::from(bootstrap));

    let state = store.state().unwrap();
    assert_eq!(sp_state_machine::Backend::storage(&state, &[b'k', 1]).unwrap(), Some(vec![1; 40]));
    drop(state);
    assert_eq!(counted(&registry), finalized);

    let segments = |store: &crate::Store| {
        store
            .core
            .published
            .load()
            .published
            .catalogue
            .iter()
            .filter(|((kind, from), _)| crate::close::tests::segment(store, kind, *from))
            .map(|(_, record)| (record.record().file.hash(), record.record().file.bytes()))
            .collect::<BTreeMap<_, _>>()
    };
    assert!(segments(&store).is_empty());
    assert!(store.drain(&store.closing.lock(), None).unwrap());
    let drained_counts = counted(&registry);
    assert_eq!(synchronized(drained_counts.clone()), observed.counts());
    let delta = |key: (&'static str, &str)| {
        let key = (key.0, key.1.to_owned());
        drained_counts[&key] - finalized[&key]
    };
    let written = segments(&store);
    assert_eq!(written.len(), 2, "the drain records one Changes and one Merkle segment");
    assert_eq!(delta(("bytes", "history")), written.values().sum::<u64>());
    assert_eq!(delta(("syncs", "history")), 2);
    assert_eq!(delta(("syncs", "nodes")), 1);
    assert!(delta(("bytes", "nodes")) > 0);
    assert_eq!(delta(("syncs", "directory")), 2);
    assert!(delta(("syncs", "database")) > 0 && delta(("bytes", "database")) > 0);
    assert_eq!((delta(("syncs", "state")), delta(("bytes", "state"))), (0, 0));
    assert_eq!(store.core.published.load().published.drained(), parent.number);
    assert_eq!(drained(&store), f64::from(parent.number));

    settle(&store).unwrap();
    let closed = counted(&registry);
    assert_eq!(synchronized(closed.clone()), observed.counts());
    let grew = |key: (&'static str, &str)| {
        let key = (key.0, key.1.to_owned());
        closed[&key] > drained_counts[&key]
    };
    assert!(grew(("syncs", "history")) && grew(("syncs", "state")));
    assert_eq!(drained(&store), f64::from(parent.number));
}

/// A refused open leaves nothing in its registry, so a retry with the same registry opens the
/// store and reports every write of its open.
#[test]
fn a_refused_open_leaves_its_registry_to_a_retry() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let observed = Observed::install(directory.path());
    let held = open(directory.path(), &chain, None).unwrap();
    let registry = Registry::new();
    let Err(refused) = open(directory.path(), &chain, Some(&registry)) else {
        panic!("a held store refuses a second open");
    };
    assert!(matches!(&refused, crate::StoreError::StoreBusy), "{refused:?}");
    assert_eq!(registry.gather(), []);
    drop(held);
    let before = observed.counts();
    let store = open(directory.path(), &chain, Some(&registry)).unwrap();
    let retried = synchronized(counted(&registry));
    assert!(retried[&("syncs", "database".to_owned())] > 0, "{retried:?}");
    for (key, count) in observed.counts() {
        assert_eq!(before[&key] + retried[&key], count, "{key:?}");
    }
    assert_eq!(drained(&store), f64::from(store.core.published.load().published.drained()));
}

/// A store refused while it loads, after its open's checks, leaves its registry to a retry, and
/// the retry's registered histograms hold one sample of each timed open phase.
#[test]
fn a_store_refused_while_loading_leaves_its_registry_to_a_retry() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    drop(open(directory.path(), &chain, None).unwrap());
    let database = || redb::Database::open(directory.path().join("store.redb")).unwrap();
    let pruning = {
        let database = database();
        let read = database.begin_read().unwrap();
        let pruning = read
            .open_table(crate::store::PRUNING)
            .unwrap()
            .get(0)
            .unwrap()
            .unwrap()
            .value()
            .to_vec();
        drop(read);
        let write = database.begin_write().unwrap();
        let _ = write.open_table(crate::store::PRUNING).unwrap().remove(0).unwrap();
        write.commit().unwrap();
        pruning
    };
    let registry = Registry::new();
    let Err(refused) = open(directory.path(), &chain, Some(&registry)) else {
        panic!("a store without its pruning refuses to load");
    };
    assert!(matches!(&refused, crate::StoreError::MissingRecord), "{refused:?}");
    assert_eq!(registry.gather(), []);
    {
        let database = database();
        let write = database.begin_write().unwrap();
        let _ =
            write.open_table(crate::store::PRUNING).unwrap().insert(0, pruning.as_slice()).unwrap();
        write.commit().unwrap();
    }
    let _store = open(directory.path(), &chain, Some(&registry)).unwrap();
    let samples: BTreeMap<_, _> = registry
        .gather()
        .into_iter()
        .filter(|family| family.get_name().starts_with("shukuzo_open_"))
        .filter(|family| family.get_name().ends_with("_time"))
        .map(|family| {
            (
                family.get_name().to_owned(),
                family.get_metric()[0].get_histogram().get_sample_count(),
            )
        })
        .collect();
    assert_eq!(
        samples,
        BTreeMap::from(
            ["recovery", "prune"].map(|phase| (format!("shukuzo_open_{phase}_time"), 1))
        )
    );
}

/// Creating a store names its directory by synchronizing the directory's parent once, and
/// counts each synchronization.
#[test]
fn created_directories_are_counted() {
    let root = shukuzo_test_utils::directory::scratch();
    let observed = Observed::install(root.path());
    let registry = Registry::new();
    let store = open(&root.path().join("store"), &Signed::new(), Some(&registry)).unwrap();
    assert_eq!(synchronized(counted(&registry)), observed.counts());
    let root = fs::canonicalize(root.path()).unwrap();
    let directories = observed.directories.lock().clone();
    assert_eq!(directories.iter().filter(|named| **named == root).count(), 1, "{directories:?}");
    drop(store);
}

/// A store is created only in a directory that exists: a path whose parent is missing is
/// refused and nothing is made.
#[test]
fn a_store_is_created_only_where_its_parent_exists() {
    let root = shukuzo_test_utils::directory::scratch();
    let refused = open(&root.path().join("a").join("b"), &Signed::new(), None).map(drop);
    assert!(
        matches!(
            refused,
            Err(crate::StoreError::Create(ref error)) if error.kind() == std::io::ErrorKind::NotFound
        ),
        "{refused:?}"
    );
    assert!(!root.path().join("a").exists());
}

/// A path found absent and made empty by another creator before this one consumes its admission
/// still has its parent synchronized, since the other creator may have stopped before doing so.
#[test]
fn a_path_another_creator_made_empty_syncs_its_parent() {
    let parent = shukuzo_test_utils::directory::scratch();
    let root = parent.path().join("store");
    let absent = crate::Store::admit_directory(&root, 64 << 20).unwrap();
    assert!(!absent.exists());
    fs::create_dir(&root).unwrap();
    let observed = Observed::install(parent.path());
    let chain = Signed::new();
    let store = absent
        .accept(
            crate::chain::Request::from(chain.chain()),
            Vec::new(),
            crate::pruning::Request::from(&crate::pruning::Pruning::default()),
            crate::Resources {
                hasher: crate::SeedableRandomState::fixed(),
                pools: crate::store::tests::pools(),
                budgets: crate::Budgets {
                    cache_bytes: 64 << 20,
                    open_files: crate::store::tests::OPEN_FILES,
                },
            },
            None,
            &crate::testing::RANDOMNESS,
        )
        .and_then(crate::Accepted::open)
        .unwrap();
    let parent = fs::canonicalize(parent.path()).unwrap();
    let directories = observed.directories.lock().clone();
    assert_eq!(directories.iter().filter(|named| **named == parent).count(), 1, "{directories:?}");
    drop(store);
}

/// An interrupted creation whose published state is gone and whose staged main remains is
/// discarded with the store directory synchronized first, so the state's absence is durable before
/// the staged main that proved it goes, whatever this process saw of the state.
#[test]
fn an_interrupted_creation_syncs_its_directory_before_its_staged_main_goes() {
    let parent = shukuzo_test_utils::directory::scratch();
    let root = parent.path().join("store");
    let pending = root.join("pending");
    fs::create_dir_all(pending.join(crate::store::admission::CREATING)).unwrap();
    fs::write(pending.join("store.redb"), b"staged").unwrap();
    let observed = Observed::install(parent.path());
    let store = open(&root, &Signed::new(), None).unwrap();
    let root = fs::canonicalize(&root).unwrap();
    let directories = observed.directories.lock().clone();
    let first = |directory: &Path| directories.iter().position(|named| named == directory);
    assert!(
        first(&root)
            .is_some_and(|at| first(&root.join("pending")).is_some_and(|staged| at < staged)),
        "{directories:?}"
    );
    drop(store);
}

/// A store created in a directory that exists and is empty names its directory by synchronizing
/// its parent, as one created with its directory does.
#[test]
fn a_store_created_in_an_empty_directory_syncs_its_parent() {
    let parent = shukuzo_test_utils::directory::scratch();
    let root = parent.path().join("store");
    fs::create_dir(&root).unwrap();
    let observed = Observed::install(parent.path());
    let store = open(&root, &Signed::new(), None).unwrap();
    let parent = fs::canonicalize(parent.path()).unwrap();
    let directories = observed.directories.lock().clone();
    assert_eq!(directories.iter().filter(|named| **named == parent).count(), 1, "{directories:?}");
    drop(store);
}

/// The database's backend counts each byte redb writes through it and each synchronization.
#[test]
fn database_backend_counts_every_write() {
    let directory = shukuzo_test_utils::directory::scratch();
    let path = directory.path().join("store.redb");
    let registry = Registry::new();
    let writes = crate::metrics::Writes::build(crate::sync::testing::observed).unwrap();
    writes.register(&registry).unwrap();
    let backend =
        crate::store::FileBackend { file: fs::File::create_new(&path).unwrap(), path, writes };
    backend.write(0, &[1; 100]).unwrap();
    backend.write(4096, &[2; 28]).unwrap();
    backend.sync_data().unwrap();
    let counts = counted(&registry);
    assert_eq!(counts[&("bytes", "database".to_owned())], 128);
    assert_eq!(counts[&("syncs", "database".to_owned())], 1);
    assert_eq!(counts.values().sum::<u64>(), 129, "only the database counts: {counts:?}");
}

/// A new store's open commits only its creation.
#[test]
fn a_new_store_commits_only_its_creation() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &Signed::new(), None).unwrap();
    assert_eq!(store.core.writes.flushed.get(), 1);
    assert_eq!(store.core.writes.unflushed.get(), 0);
}

/// Runtime facts are derived from their code, so their commits do not flush: a prepared
/// runtime and an exact call commit unflushed, and the facts read back within the process.
#[test]
fn runtime_facts_commit_unflushed() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &Signed::new(), None).unwrap();
    let blob = shukuzo_test_support::runtime::metadata_code(
        99,
        1,
        shukuzo_test_support::runtime::empty_metadata(),
    );
    let writes = &store.core.writes;
    let before = (writes.flushed.get(), writes.unflushed.get());
    let code = store.runtime(&blob).unwrap();
    let _ = code.metadata().unwrap();
    let _ = code
        .serialized_call(crate::runtime::Call::parse("Metadata_metadata", &[]).unwrap())
        .unwrap();
    assert_eq!(writes.flushed.get(), before.0);
    assert!(writes.unflushed.get() > before.1);
    let read = store.core.db.begin_read().unwrap();
    let facts = read.open_table(crate::runtime::PREPARED).unwrap();
    assert!(facts.get(sp_core::blake2_256(&blob)).unwrap().is_some());
}

#[test]
fn database_growth_does_not_flush_held_blocks() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let mut parent = chain.headers[0].clone();
    // Close the first point and range, so the next block has no closing to flush it.
    for value in [1, 2] {
        let (header, changes) = chain.child(&store, &parent, (b"key", vec![value]), &[]);
        import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
        finalize(&store, &[&header], chain.justify(&header), Vec::new()).unwrap();
        store.close_all().unwrap();
        parent = header;
    }
    let finalized = store.finalized(None).unwrap().unwrap();
    assert!(!store.core.unflushed.load(Ordering::SeqCst), "completed closing flush");
    assert_eq!(store.state().unwrap().merkle().unwrap().root(), finalized.header().state_root);
    let database = directory.path().join("store.redb").canonicalize().unwrap();
    let before = fs::metadata(&database).unwrap().len();
    assert!(before < 32 << 20, "bounded small regression database");
    let synchronized = Arc::new(AtomicU64::new(0));
    let observer: Observer = {
        let (database, synchronized) = (database.clone(), Arc::clone(&synchronized));
        Arc::new(move |_, path, _| {
            if path == database {
                let _ = synchronized.fetch_add(1, Ordering::SeqCst);
            }
        })
    };
    let observing = crate::sync::testing::observe(directory.path(), observer);
    let (header, changes) = chain.child(&store, &parent, (b"key", vec![3]), &[]);
    import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
    store
        .insert_aux(
            &[(b"grow".as_slice(), vec![0; usize::try_from(before).unwrap() + 4096].as_slice())],
            &[],
        )
        .unwrap();
    store.close_all().unwrap();
    assert!(fs::metadata(&database).unwrap().len() > before, "actual redb growth");
    assert!(synchronized.load(Ordering::SeqCst) > 0, "growth reached backend sync");
    let finalized = store.finalized(None).unwrap().unwrap();
    assert_eq!(finalized.header(), &parent);
    assert!(store.core.unflushed.load(Ordering::SeqCst), "growth sync is not a flushed commit");
    finalize(&store, &[&header], chain.justify(&header), Vec::new()).unwrap();
    let finalized = store.finalized(None).unwrap().unwrap();
    assert_eq!(finalized.header(), &header);
    assert!(!store.core.unflushed.load(Ordering::SeqCst), "the finality batch is flushed");
    assert_eq!(store.state().unwrap().merkle().unwrap().root(), finalized.header().state_root);
    drop(observing);
}
